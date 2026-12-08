//! `ExplorerQuery.TransactionDetail` handler.
//!
//! Reads one transaction through `WalletQuery.Transaction` and surfaces the
//! status location alongside
//! the cross-cutting [`ExplorerFreshness`] envelope. The handler owns the
//! conversion between the `zinder_core::TransactionPublicFacts` shape and
//! its proto mirror; the source-side parser is the single source of truth
//! for everything else.

use std::collections::{HashMap, HashSet};

use tonic::{Request, Response, Status};
use zinder_core::{
    BlockHeight, ChainEpoch, ConsensusBranchId, LockTime as CoreLockTime,
    NetworkUpgradeActivations, TransactionId, TransactionPublicFacts as CoreFacts,
    TransactionVersion as CoreTransactionVersion, TransparentOutPoint, TransparentOutputFact,
    explorer_reasons::TRANSPARENT_OUTPUT_SPEND_STATUS_NOT_INDEXED,
    wire::{
        decode_rpc_transaction_id_hex, encode_branch_id_hex, encode_rpc_auth_digest_hex,
        encode_rpc_transaction_id_hex, encode_rpc_wtxid_hex,
    },
    zip317_conventional_fee_zat,
};
use zinder_proto::capabilities::EXPLORER_TRANSACTION_DETAIL_V5;
use zinder_proto::wire::{TRANSPARENT_OUTPUT_SPENT_BY_FIELD_PATH, encode_privacy_shape};

use zinder_materialized_views::MaterializedViewRead;
use zinder_materialized_views::{
    MaterializedViewState, MaterializedViewStore, TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME,
    TransactionFeesConsumer, TransparentOutpointSpendConsumer,
};
use zinder_proto::v1::{
    explorer::{
        LockTime as WireLockTime, LockTimeUnlocked, PostQuantumInput, PostQuantumOutput,
        TransactionComponentCounts, TransactionDetailRequest, TransactionDetailResponse,
        TransactionFeesRecord, TransactionPublicFacts as WireFacts,
        TransactionVersion as WireVersion, TransactionVersionKind,
        TransparentOutput as WireTransparentOutput, UnavailableField, UnavailableReason,
        lock_time as wire_lock_time,
    },
    wallet::{
        self, TransactionLocation as WireTransactionLocation,
        transaction_location as wire_location, wallet_query_client::WalletQueryClient,
    },
};
use zinder_runtime::AuthenticatedChannel;
use zinder_source::TransactionPublicFactSet;
use zinder_store::{chain_epoch_from_message, transparent_spend_message};

use super::canonical_read::encode_intrinsic_value_balances;
use super::error::ExplorerError;
use super::freshness::{
    UpstreamObservationCache, attach_upstream_observation, build_explorer_freshness,
    withhold_view_freshness,
};
use super::mempool::{next_block_height, pending_paid_fee_zat};
use super::post_quantum_parts::{encode_post_quantum_inputs, encode_post_quantum_outputs};
use super::transparent_input::encode_unresolved_transparent_inputs;

/// Read backends the `TransactionDetail` handler needs from the adapter.
///
/// Bundled into one struct so the handler signature stays under the
/// workspace's clippy `too-many-arguments` threshold and so adding a new
/// shared dependency does not ripple through every call site.
pub(crate) struct TransactionDetailContext<'context> {
    pub(crate) include_intrinsic_value_balances: bool,
    pub(crate) materialized_view_store: Option<&'context MaterializedViewStore>,
    pub(crate) network_upgrade_activations: &'context NetworkUpgradeActivations,
    pub(crate) upstream_observation_cache: &'context UpstreamObservationCache,
}

/// Executes one `ExplorerQuery.TransactionDetail` request.
pub(crate) async fn query_transaction_detail(
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    context: TransactionDetailContext<'_>,
    request: Request<TransactionDetailRequest>,
) -> Result<Response<TransactionDetailResponse>, Status> {
    let TransactionDetailContext {
        include_intrinsic_value_balances,
        materialized_view_store,
        network_upgrade_activations,
        upstream_observation_cache,
    } = context;
    let inner = request.into_inner();
    let transaction_id = decode_rpc_transaction_id_hex(&inner.transaction_id)
        .map_err(|error| ExplorerError::invalid_request(error.to_string()))?;

    let status_response = wallet_client
        .transaction(Request::new(wallet::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(transaction_id),
            at_epoch_id: inner.at_epoch_id,
        }))
        .await?
        .into_inner();
    let chain_epoch = status_response
        .chain_view
        .and_then(|chain_view| chain_view.chain_epoch)
        .ok_or_else(|| ExplorerError::internal("WalletQuery.Transaction missing chain_epoch"))?;
    let location = status_response
        .location
        .and_then(|location| location.location)
        .ok_or_else(|| {
            ExplorerError::internal("WalletQuery.Transaction response missing location")
        })?;

    // A view read that fails leaves out the views' parts; only the
    // canonical facts can fail the response.
    let mut response = transaction_detail_response(
        materialized_view_store,
        network_upgrade_activations,
        transaction_id,
        chain_epoch.clone(),
        location.clone(),
    )
    .or_else(|error| {
        if materialized_view_store.is_some() {
            transaction_detail_response(
                None,
                network_upgrade_activations,
                transaction_id,
                chain_epoch,
                location,
            )
        } else {
            Err(error)
        }
    })?;
    if !include_intrinsic_value_balances {
        response.intrinsic_value_balances = None;
    }
    let freshness = response.freshness.take().unwrap_or_default();
    response.freshness =
        Some(attach_upstream_observation(upstream_observation_cache, freshness).await);
    Ok(Response::new(response))
}

/// Builds the detail response for one wallet-plane transaction, before the
/// upstream observation is attached to its freshness envelope.
fn transaction_detail_response(
    materialized_view_store: Option<&MaterializedViewStore>,
    network_upgrade_activations: &NetworkUpgradeActivations,
    transaction_id: TransactionId,
    chain_epoch: wallet::ChainEpoch,
    location: wire_location::Location,
) -> Result<TransactionDetailResponse, Status> {
    let is_mined = matches!(location, wire_location::Location::Mined(_));
    let next_block_height = next_block_height(&chain_epoch);
    let transaction = resolve_facts_and_location(
        network_upgrade_activations,
        transaction_id,
        location,
        next_block_height,
    )?;

    let fees = resolve_fee_record(materialized_view_store, &transaction)?;
    let transparent_rows = resolve_transparent_rows(
        &transaction,
        &chain_epoch,
        fees.as_ref(),
        materialized_view_store,
    )?;
    let mut freshness = build_explorer_freshness(
        materialized_view_store,
        EXPLORER_TRANSACTION_DETAIL_V5,
        Some(chain_epoch),
        0,
    )?;
    if !transparent_rows.output_spends_known {
        freshness
            .unavailable
            .push(transparent_output_spend_status_unavailable());
    }
    let stated_fee_zat = stated_paid_fee_zat(&transaction.facts);
    let (paid_fee_zat, prevout_resolution_status) = match fees.as_ref() {
        Some(record) => (
            stated_fee_zat.or(record.paid_fee_zat),
            record.prevout_resolution_status,
        ),
        None if is_mined => (stated_fee_zat, 0),
        None => (pending_paid_fee_zat(&transaction.fact_set), 0),
    };
    let zip317_conventional_fee_zat = transaction.fee_height.and_then(|fee_height| {
        zip317_conventional_fee_zat(
            &transaction.facts,
            network_upgrade_activations.network(),
            fee_height,
        )
    });
    Ok(TransactionDetailResponse {
        freshness: Some(freshness),
        facts: Some(encode_public_facts(&transaction.facts)),
        location: Some(transaction.location),
        paid_fee_zat,
        prevout_resolution_status,
        transparent_inputs: transparent_rows.inputs,
        transparent_outputs: transparent_rows.outputs,
        intrinsic_value_balances: is_mined.then(|| {
            encode_intrinsic_value_balances(transaction.fact_set.intrinsic_value_balances)
        }),
        zip317_conventional_fee_zat,
        post_quantum_inputs: transparent_rows.post_quantum_inputs,
        post_quantum_outputs: transparent_rows.post_quantum_outputs,
    })
}

/// Returns the fee a version 7 transaction states.
///
/// The fee is part of the transaction's own bytes, so a mined transaction
/// reports it whether or not the fee view has a record for it.
fn stated_paid_fee_zat(facts: &CoreFacts) -> Option<u64> {
    (facts.version == CoreTransactionVersion::V7 && !facts.is_coinbase)
        .then_some(facts.explicit_fee_zat)
        .flatten()
}

/// Returns whether `facts` describe a version 7 transaction that is not a
/// coinbase, whose paid fee is the fee it states rather than a view part.
fn wire_facts_state_the_fee(facts: Option<&WireFacts>) -> bool {
    facts.is_some_and(|facts| {
        !facts.is_coinbase
            && facts
                .version
                .as_ref()
                .is_some_and(|version| version.kind == TransactionVersionKind::V7 as i32)
    })
}

struct ResolvedTransactionDetail {
    facts: CoreFacts,
    location: WireTransactionLocation,
    fact_set: TransactionPublicFactSet,
    /// Height whose ZIP 317 marginal fee prices the transaction: its block
    /// height when mined, the next block height when pending.
    fee_height: Option<BlockHeight>,
}

struct ResolvedTransparentRows {
    inputs: Vec<zinder_proto::v1::explorer::TransparentInput>,
    outputs: Vec<WireTransparentOutput>,
    post_quantum_inputs: Vec<PostQuantumInput>,
    post_quantum_outputs: Vec<PostQuantumOutput>,
    /// `false` when the outputs' `spent_by` relations are unknown rather than
    /// absent because unspent.
    output_spends_known: bool,
}

/// Canonical spend relations of a transaction's transparent outputs, keyed by
/// outpoint, or `None` when the spend view does not cover the response epoch.
type TransparentOutputSpends = Option<HashMap<TransparentOutPoint, wallet::TransparentSpend>>;

fn resolve_transparent_rows(
    transaction: &ResolvedTransactionDetail,
    chain_epoch: &wallet::ChainEpoch,
    fees: Option<&TransactionFeesRecord>,
    materialized_view_store: Option<&MaterializedViewStore>,
) -> Result<ResolvedTransparentRows, Status> {
    let fact_set = &transaction.fact_set;
    let inputs = encode_unresolved_transparent_inputs(&fact_set.transparent_inputs, fees);
    let output_spends =
        resolve_transparent_output_spends(chain_epoch, transaction, materialized_view_store)?;
    let output_spends_known = output_spends.is_some();
    let output_spends = output_spends.unwrap_or_default();
    let transaction_id = fact_set.public_facts.transaction_id;
    let outputs = encode_transparent_output_facts(
        transaction_id,
        &fact_set.transparent_outputs,
        &output_spends,
    );
    let post_quantum_values: HashMap<u32, u64> = fees
        .into_iter()
        .flat_map(|record| &record.post_quantum_inputs)
        .filter_map(|input| Some((input.input_index, input.value_zat?)))
        .collect();
    Ok(ResolvedTransparentRows {
        inputs,
        outputs,
        post_quantum_inputs: encode_post_quantum_inputs(&fact_set.post_quantum_inputs, |input| {
            post_quantum_values.get(&input.input_index).copied()
        }),
        post_quantum_outputs: encode_post_quantum_outputs(
            transaction_id,
            &fact_set.transparent_outputs,
            &output_spends,
        ),
        output_spends_known,
    })
}

/// Removes from `response` what it read from the views.
///
/// That is the fee record's paid fee, prevout resolution, and input values,
/// and the outputs' spends, which it then names unavailable. A mempool
/// transaction's paid fee and the fee a version 7 transaction states come
/// from the transaction's own bytes, not a view, so they stay.
pub(crate) fn withhold_transaction_detail_view_parts(response: &mut TransactionDetailResponse) {
    let mined = matches!(
        response
            .location
            .as_ref()
            .and_then(|location| location.location.as_ref()),
        Some(wire_location::Location::Mined(_))
    );
    if mined && !wire_facts_state_the_fee(response.facts.as_ref()) {
        response.paid_fee_zat = None;
    }
    response.prevout_resolution_status = 0;
    for input in &mut response.transparent_inputs {
        input.value_zat = None;
    }
    for output in &mut response.transparent_outputs {
        output.spent_by = None;
    }
    for input in &mut response.post_quantum_inputs {
        input.value_zat = None;
    }
    for output in &mut response.post_quantum_outputs {
        output.spent_by = None;
    }
    let spends_withheld = mined
        && !(response.transparent_outputs.is_empty() && response.post_quantum_outputs.is_empty());
    if let Some(freshness) = response.freshness.as_mut() {
        withhold_view_freshness(freshness);
        let named = freshness
            .unavailable
            .iter()
            .any(|field| field.field_path == TRANSPARENT_OUTPUT_SPENT_BY_FIELD_PATH);
        if spends_withheld && !named {
            freshness
                .unavailable
                .push(transparent_output_spend_status_unavailable());
        }
    }
}

fn transparent_output_spend_status_unavailable() -> UnavailableField {
    UnavailableField {
        field_path: TRANSPARENT_OUTPUT_SPENT_BY_FIELD_PATH.to_owned(),
        reason: UnavailableReason::UnavailableStale as i32,
        human_reason: TRANSPARENT_OUTPUT_SPEND_STATUS_NOT_INDEXED.to_owned(),
    }
}

/// Resolves the parsed public facts and the wire location for one transaction.
///
/// The `location` oneof is carried through verbatim so the explorer detail
/// returns the same `{ mined, in_mempool }` shape the wallet plane answered
/// with. Facts come from the raw transaction bytes the wallet plane returns.
/// `next_block_height` prices a mempool transaction's conventional fee.
fn resolve_facts_and_location(
    network_upgrade_activations: &NetworkUpgradeActivations,
    transaction_id: zinder_core::TransactionId,
    location: wire_location::Location,
    next_block_height: Option<BlockHeight>,
) -> Result<ResolvedTransactionDetail, Status> {
    let (facts, inner, fact_set, fee_height) = match location {
        wire_location::Location::Mined(mined) => {
            let branch_id = mined_consensus_branch_id(&mined)?;
            let raw_transaction_bytes =
                mined.raw_transaction_bytes.as_deref().ok_or_else(|| {
                    ExplorerError::not_materialized(format!(
                        "raw transaction bytes are not available for {transaction_id:?}"
                    ))
                })?;
            let block_height = BlockHeight::new(
                mined
                    .location
                    .as_ref()
                    .ok_or_else(|| {
                        ExplorerError::internal("MinedTransaction missing block location")
                    })?
                    .block_height,
            );
            let fact_set = zinder_source::parse_transaction_public_fact_set(
                raw_transaction_bytes,
                Some(block_height),
                network_upgrade_activations,
            )
            .map_err(|error| ExplorerError::internal(error.to_string()))?;
            if fact_set.public_facts.transaction_id != transaction_id {
                return Err(ExplorerError::internal(
                    "WalletQuery.Transaction mined payload transaction id mismatch",
                )
                .into());
            }
            let mut facts = fact_set.public_facts.clone();
            facts.consensus_branch_id = Some(branch_id);
            (
                facts,
                wire_location::Location::Mined(mined),
                fact_set,
                Some(block_height),
            )
        }
        wire_location::Location::InMempool(mempool) => {
            // The transaction is pending, but ingest kept it opaque, so the
            // explorer has no facts to describe it with.
            if mempool.compact_transaction_data.is_none() {
                return Err(ExplorerError::unsatisfied_precondition(
                    "the indexer keeps this pending transaction opaque",
                )
                .into());
            }
            let fact_set = zinder_source::parse_transaction_public_fact_set(
                &mempool.raw_transaction_bytes,
                None,
                network_upgrade_activations,
            )
            .map_err(|error| ExplorerError::internal(error.to_string()))?;
            if fact_set.public_facts.transaction_id != transaction_id {
                return Err(ExplorerError::internal(
                    "WalletQuery.Transaction mempool payload transaction id mismatch",
                )
                .into());
            }
            (
                fact_set.public_facts.clone(),
                wire_location::Location::InMempool(mempool),
                fact_set,
                next_block_height,
            )
        }
    };
    Ok(ResolvedTransactionDetail {
        facts,
        location: WireTransactionLocation {
            location: Some(inner),
        },
        fact_set,
        fee_height,
    })
}

/// Reads the fee view's record for a mined, non-coinbase transaction.
///
/// The view is keyed by transaction ID and keeps the fee a transaction had
/// in the block that mined it, so a pending transaction, which may be one a
/// reorg returned to the mempool, never reads it.
fn resolve_fee_record(
    materialized_view_store: Option<&MaterializedViewStore>,
    transaction: &ResolvedTransactionDetail,
) -> Result<Option<TransactionFeesRecord>, Status> {
    let mined = matches!(
        transaction.location.location,
        Some(wire_location::Location::Mined(_))
    );
    if !mined || transaction.facts.is_coinbase {
        return Ok(None);
    }
    let Some(materialized_view_store) = materialized_view_store else {
        return Ok(None);
    };

    TransactionFeesConsumer::read_fees_record(
        materialized_view_store,
        transaction.facts.transaction_id,
    )
    .map_err(|error| ExplorerError::internal(error.to_string()).into())
}

fn resolve_transparent_output_spends(
    chain_epoch: &wallet::ChainEpoch,
    transaction: &ResolvedTransactionDetail,
    materialized_view_store: Option<&MaterializedViewStore>,
) -> Result<TransparentOutputSpends, Status> {
    if matches!(
        transaction.location.location,
        Some(wire_location::Location::InMempool(_))
    ) {
        return Ok(Some(HashMap::new()));
    }
    let requested_outpoints: Vec<TransparentOutPoint> = transaction
        .fact_set
        .transparent_outputs
        .iter()
        .map(|output| {
            TransparentOutPoint::new(transaction.facts.transaction_id, output.output_index)
        })
        .collect();
    if requested_outpoints.is_empty() {
        return Ok(Some(HashMap::new()));
    }
    let requested_outpoint_set: HashSet<TransparentOutPoint> =
        requested_outpoints.iter().copied().collect();
    if requested_outpoint_set.len() != requested_outpoints.len() {
        return Err(ExplorerError::internal(
            "TransactionDetail transaction artifact contains duplicate transparent output indexes",
        )
        .into());
    }

    // Without the views the spends are unknown, which the response names.
    let Some(materialized_view_store) = materialized_view_store else {
        return Ok(None);
    };
    resolve_materialized_transparent_output_spends(
        materialized_view_store,
        chain_epoch,
        transaction,
        &requested_outpoints,
    )
}

fn resolve_materialized_transparent_output_spends(
    materialized_view_store: &MaterializedViewStore,
    chain_epoch: &wallet::ChainEpoch,
    transaction: &ResolvedTransactionDetail,
    requested_outpoints: &[TransparentOutPoint],
) -> Result<TransparentOutputSpends, Status> {
    let expected_epoch = chain_epoch_from_message(chain_epoch.clone())
        .map_err(|error| ExplorerError::internal(error.to_string()))?;
    let mined_height = transaction
        .location
        .location
        .as_ref()
        .and_then(|location| match location {
            wire_location::Location::Mined(mined) => mined
                .location
                .as_ref()
                .map(|location| location.block_height),
            wire_location::Location::InMempool(_) => None,
        })
        .map(BlockHeight::new)
        .ok_or_else(|| ExplorerError::internal("MinedTransaction missing block location"))?;
    let spends = {
        let snapshot = materialized_view_store.read_snapshot();
        // Spends are optional: unless this snapshot proves replay is not
        // stopped, they stay unavailable.
        if !matches!(snapshot.replay_stop(), Ok(None)) {
            return Ok(None);
        }
        let state = snapshot
            .consumer_state(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)
            .map_err(|error| ExplorerError::internal(error.to_string()))?;
        if !state.is_some_and(|state| spend_view_covers(&state, &expected_epoch, mined_height)) {
            return Ok(None);
        }
        let spends = TransparentOutpointSpendConsumer::read_spends_by_outpoints(
            &snapshot,
            requested_outpoints,
        )
        .map_err(|error| ExplorerError::internal(error.to_string()))?;
        drop(snapshot);
        spends
    };
    Ok(Some(
        spends
            .into_iter()
            .map(|(outpoint, spend)| (outpoint, transparent_spend_message(&spend)))
            .collect(),
    ))
}

/// Returns whether the spend view has recorded every spend of an output mined
/// at `mined_height`, through exactly the epoch's visible tip.
///
/// Only then does an absent spend row mean unspent at that epoch. A view that
/// trails, leads, or sits on another branch than the epoch answers nothing.
fn spend_view_covers(
    state: &MaterializedViewState,
    epoch: &ChainEpoch,
    mined_height: BlockHeight,
) -> bool {
    let state_matches_epoch = state.chain_epoch_id == epoch.id
        && state.tip_height == epoch.visible_tip_height
        && state.tip_hash == epoch.visible_tip_hash;
    state_matches_epoch
        && state.coverage.is_some_and(|coverage| {
            coverage.complete_from_height <= mined_height
                && coverage.complete_through_height >= epoch.visible_tip_height
                && coverage.complete_through_hash == epoch.visible_tip_hash
        })
}

fn encode_transparent_output_facts(
    transaction_id: TransactionId,
    outputs: &[TransparentOutputFact],
    spends: &HashMap<TransparentOutPoint, wallet::TransparentSpend>,
) -> Vec<WireTransparentOutput> {
    // Post-quantum outputs have no script; `post_quantum_outputs` lists them.
    outputs
        .iter()
        .filter_map(|output| {
            let outpoint = TransparentOutPoint::new(transaction_id, output.output_index);
            Some(WireTransparentOutput {
                output_index: output.output_index,
                output: Some(wallet::TransparentOutput {
                    value_zat: output.value_zat,
                    script_pub_key: output.script_pub_key()?.to_vec(),
                }),
                spent_by: spends.get(&outpoint).cloned(),
            })
        })
        .collect()
}

fn mined_consensus_branch_id(
    mined: &wallet::MinedTransaction,
) -> Result<ConsensusBranchId, Status> {
    let chain_context = mined
        .chain_context
        .as_ref()
        .ok_or_else(|| ExplorerError::internal("MinedTransaction missing chain context"))?;
    Ok(ConsensusBranchId::new(chain_context.consensus_branch_id))
}

pub(crate) fn encode_public_facts(facts: &CoreFacts) -> WireFacts {
    WireFacts {
        transaction_id: encode_rpc_transaction_id_hex(facts.transaction_id),
        auth_digest: facts.auth_digest.map_or_default(encode_rpc_auth_digest_hex),
        wtxid: facts.wtxid.map_or_default(encode_rpc_wtxid_hex),
        version: Some(encode_transaction_version(facts.version)),
        consensus_branch_id_hex: facts
            .consensus_branch_id
            .map_or_default(encode_branch_id_hex),
        lock_time: Some(encode_lock_time(facts.lock_time)),
        expiry_height: facts.expiry_height.map_or(0, BlockHeight::value),
        size_bytes: facts.size_bytes,
        counts: Some(encode_component_counts(facts.counts)),
        privacy_shape: encode_privacy_shape(facts.privacy_shape) as i32,
        is_coinbase: facts.is_coinbase,
    }
}

/// Encodes the public component counts shared by transaction and mempool rows.
pub(crate) fn encode_component_counts(
    counts: zinder_core::TransactionComponentCounts,
) -> TransactionComponentCounts {
    TransactionComponentCounts {
        transparent_input_count: counts.transparent_input_count,
        transparent_output_count: counts.transparent_output_count,
        sapling_spend_count: counts.sapling_spend_count,
        sapling_output_count: counts.sapling_output_count,
        orchard_action_count: counts.orchard_action_count,
        ironwood_action_count: counts.ironwood_action_count,
        sprout_joinsplit_count: counts.sprout_joinsplit_count,
    }
}

fn encode_transaction_version(version: CoreTransactionVersion) -> WireVersion {
    let (kind, version_group_id) = match version {
        CoreTransactionVersion::V1 => (TransactionVersionKind::V1, None),
        CoreTransactionVersion::V2 => (TransactionVersionKind::V2, None),
        CoreTransactionVersion::V3 => (TransactionVersionKind::V3, None),
        CoreTransactionVersion::V4 => (TransactionVersionKind::V4, None),
        CoreTransactionVersion::V5 => (TransactionVersionKind::V5, None),
        CoreTransactionVersion::V6 => (TransactionVersionKind::V6, None),
        CoreTransactionVersion::V7 => (TransactionVersionKind::V7, None),
        CoreTransactionVersion::Unsupported {
            version_group_id, ..
        } => (TransactionVersionKind::Unsupported, version_group_id),
    };
    WireVersion {
        kind: kind as i32,
        effective_version: version.effective_version(),
        version_group_id,
    }
}

fn encode_lock_time(lock_time: CoreLockTime) -> WireLockTime {
    let kind = match lock_time {
        CoreLockTime::Unlocked => wire_lock_time::Kind::Unlocked(LockTimeUnlocked {}),
        CoreLockTime::Height(height) => wire_lock_time::Kind::Height(height.value()),
        CoreLockTime::UnixSeconds(seconds) => wire_lock_time::Kind::UnixSeconds(seconds),
    };
    WireLockTime { kind: Some(kind) }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use prost::Message as _;
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, ChainEpochId, ChainTipMetadata,
        MAX_RAW_TRANSACTION_BYTES, Network, TransactionId, TransparentInputFact, TransparentLock,
        TransparentLockHash, TransparentOutPoint, TransparentSpendFact, UnixTimestampMillis,
    };
    use zinder_materialized_views::{MaterializedViewCoverage, MaterializedViewStoreOptions};
    use zinder_proto::MAX_EXPLORER_TRANSACTION_DETAIL_RESPONSE_BYTES;
    use zinder_proto::v1::explorer::TransparentInputValueRecord;
    use zinder_store::{RocksDbResourceBudget, chain_epoch_message};
    use zinder_testkit::{Nu8RegtestChain, seed_transparent_outpoint_spends};

    use super::*;

    #[test]
    fn spend_view_covers_only_the_exact_epoch_from_the_mined_height() {
        let epoch = chain_epoch_at(100);
        let current = spend_view_state(100, 1, 100);
        assert!(spend_view_covers(&current, &epoch, BlockHeight::new(50)));
        assert!(
            !spend_view_covers(&current, &epoch, BlockHeight::new(0)),
            "an output mined below the verified coverage has unrecorded spends"
        );

        let trailing = spend_view_state(99, 1, 99);
        assert!(!spend_view_covers(&trailing, &epoch, BlockHeight::new(50)));
        let leading = spend_view_state(101, 1, 101);
        assert!(!spend_view_covers(&leading, &epoch, BlockHeight::new(50)));
        let replaying = spend_view_state(100, 1, 40);
        assert!(!spend_view_covers(&replaying, &epoch, BlockHeight::new(50)));
        let other_branch = MaterializedViewState {
            tip_hash: block_hash(7),
            ..current
        };
        assert!(!spend_view_covers(
            &other_branch,
            &epoch,
            BlockHeight::new(50)
        ));
        let unverified = MaterializedViewState {
            coverage: None,
            ..current
        };
        assert!(!spend_view_covers(
            &unverified,
            &epoch,
            BlockHeight::new(50)
        ));
    }

    #[test]
    fn mined_outputs_are_served_with_unknown_spends_before_the_spend_view_covers_the_epoch()
    -> eyre::Result<()> {
        let tempdir = tempfile::tempdir()?;
        let materialized_view_store = open_spend_view_store(tempdir.path())?;
        let transaction = resolve_mined_transparent_transaction()?;
        let chain_epoch = chain_epoch_message(chain_epoch_at(1));

        let rows = resolve_transparent_rows(
            &transaction,
            &chain_epoch,
            None,
            Some(&materialized_view_store),
        )?;

        assert!(!rows.output_spends_known);
        assert_eq!(rows.inputs.len(), 1);
        assert_eq!(rows.outputs.len(), 2);
        assert!(rows.outputs.iter().all(|output| output.spent_by.is_none()));
        Ok(())
    }

    #[test]
    fn unknown_output_spend_status_names_the_spent_by_field_as_stale() {
        let unavailable = transparent_output_spend_status_unavailable();

        assert_eq!(unavailable.field_path, "transparent_outputs.spent_by");
        assert_eq!(
            unavailable.reason,
            UnavailableReason::UnavailableStale as i32
        );
        assert_eq!(
            unavailable.human_reason,
            TRANSPARENT_OUTPUT_SPEND_STATUS_NOT_INDEXED
        );
    }

    #[test]
    fn detail_withholds_recorded_spends_while_the_spend_view_misses_the_epoch() -> eyre::Result<()>
    {
        let not_started = None;
        let trailing = Some(spend_view_state(1, 1, 1));
        let leading = Some(spend_view_state(3, 1, 3));
        for spend_view in [not_started, trailing, leading] {
            let tempdir = tempfile::tempdir()?;
            let materialized_view_store = open_spend_view_store(tempdir.path())?;
            if let Some(state) = spend_view {
                materialized_view_store
                    .put_consumer_state(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME, state)?;
            }
            let (transaction_id, location) = mined_transparent_location()?;
            seed_transparent_outpoint_spends(
                &materialized_view_store,
                &[spend_of_first_output(transaction_id)],
            )?;

            let response = transaction_detail_response(
                Some(&materialized_view_store),
                &NetworkUpgradeActivations::empty(Network::ZcashRegtest),
                transaction_id,
                chain_epoch_message(chain_epoch_at(2)),
                location,
            )?;

            assert!(response.facts.is_some());
            assert!(response.location.is_some());
            assert_eq!(response.transparent_inputs.len(), 1);
            assert_eq!(response.transparent_outputs.len(), 2);
            assert!(
                response
                    .transparent_outputs
                    .iter()
                    .all(|output| output.spent_by.is_none()),
                "{spend_view:?}: a spend view off the epoch must not report spend relations"
            );
            assert_eq!(
                spent_by_markers(&response),
                vec![transparent_output_spend_status_unavailable()],
                "{spend_view:?}: unknown spend status must be marked stale"
            );
        }
        Ok(())
    }

    #[test]
    fn detail_reports_spent_and_unspent_outputs_when_the_spend_view_covers_the_epoch()
    -> eyre::Result<()> {
        let tempdir = tempfile::tempdir()?;
        let materialized_view_store = open_spend_view_store(tempdir.path())?;
        materialized_view_store.put_consumer_state(
            TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME,
            spend_view_state(2, 1, 2),
        )?;
        let (transaction_id, location) = mined_transparent_location()?;
        seed_transparent_outpoint_spends(
            &materialized_view_store,
            &[spend_of_first_output(transaction_id)],
        )?;

        let response = transaction_detail_response(
            Some(&materialized_view_store),
            &NetworkUpgradeActivations::empty(Network::ZcashRegtest),
            transaction_id,
            chain_epoch_message(chain_epoch_at(2)),
            location,
        )?;

        assert_eq!(response.transparent_outputs.len(), 2);
        assert_eq!(
            response.transparent_outputs[0]
                .spent_by
                .as_ref()
                .map(|spend| spend.spending_transaction_id.clone()),
            Some(encode_rpc_transaction_id_hex(spending_transaction_id()))
        );
        assert!(response.transparent_outputs[1].spent_by.is_none());
        assert_eq!(
            spent_by_markers(&response),
            [] as [zinder_proto::v1::explorer::UnavailableField; 0]
        );
        Ok(())
    }

    fn spent_by_markers(response: &TransactionDetailResponse) -> Vec<UnavailableField> {
        response
            .freshness
            .iter()
            .flat_map(|freshness| freshness.unavailable.iter())
            .filter(|unavailable| unavailable.field_path == TRANSPARENT_OUTPUT_SPENT_BY_FIELD_PATH)
            .cloned()
            .collect()
    }

    fn open_spend_view_store(path: &Path) -> eyre::Result<MaterializedViewStore> {
        Ok(MaterializedViewStore::open_explorer_views(
            path,
            MaterializedViewStoreOptions {
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                ..MaterializedViewStoreOptions::default()
            },
        )?)
    }

    fn spending_transaction_id() -> TransactionId {
        TransactionId::from_bytes([9; 32])
    }

    /// Spend of output 0 mined at height 2 by [`spending_transaction_id`].
    fn spend_of_first_output(transaction_id: TransactionId) -> TransparentSpendFact {
        TransparentSpendFact::new(
            TransparentOutPoint::new(transaction_id, 0),
            0,
            spending_transaction_id(),
            1,
            BlockHeight::new(2),
            block_hash(2),
            1_000,
            TransparentLockHash::of_script_pub_key(&[0x51]),
            BlockHeight::new(1),
            block_hash(1),
        )
    }

    fn chain_epoch_at(height: u32) -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(u64::from(height)),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(height),
            visible_tip_hash: block_hash(height),
            settled_tip_height: BlockHeight::new(0),
            settled_tip_hash: Network::ZcashRegtest.genesis_hash(),
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(u64::from(height)),
        }
    }

    /// Spend-view state at `tip_height`, with verified coverage from
    /// `complete_from` through `complete_through`.
    fn spend_view_state(
        tip_height: u32,
        complete_from: u32,
        complete_through: u32,
    ) -> MaterializedViewState {
        MaterializedViewState {
            chain_epoch_id: ChainEpochId::new(u64::from(tip_height)),
            tip_height: BlockHeight::new(tip_height),
            tip_hash: block_hash(tip_height),
            revision: 1,
            coverage: Some(MaterializedViewCoverage {
                complete_from_height: BlockHeight::new(complete_from),
                complete_through_height: BlockHeight::new(complete_through),
                complete_through_hash: block_hash(complete_through),
            }),
        }
    }

    fn block_hash(height: u32) -> BlockHash {
        let mut bytes = [0xC3; 32];
        bytes[..4].copy_from_slice(&height.to_be_bytes());
        BlockHash::from_bytes(bytes)
    }

    #[test]
    fn mempool_detail_omits_intrinsic_value_balances() -> eyre::Result<()> {
        let tempdir = tempfile::tempdir()?;
        let materialized_view_store = open_spend_view_store(tempdir.path())?;
        let payload_bytes = transparent_transaction_bytes();
        let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        let parsed =
            zinder_source::parse_transaction_public_fact_set(&payload_bytes, None, &activations)?;
        let transaction_id = parsed.public_facts.transaction_id;

        let mempool_response = transaction_detail_response(
            Some(&materialized_view_store),
            &activations,
            transaction_id,
            chain_epoch_message(chain_epoch_at(2)),
            wire_location::Location::InMempool(wallet::MempoolEntry {
                raw_transaction_bytes: payload_bytes,
                compact_transaction_data: Some(wallet::CompactTransactionData::default()),
                first_seen_unix_millis: 1_700_000_000_000,
                ..Default::default()
            }),
        )?;
        assert!(mempool_response.intrinsic_value_balances.is_none());

        let (mined_txid, mined_loc) = mined_transparent_location()?;
        let mined_response = transaction_detail_response(
            Some(&materialized_view_store),
            &activations,
            mined_txid,
            chain_epoch_message(chain_epoch_at(2)),
            mined_loc,
        )?;
        assert!(mined_response.intrinsic_value_balances.is_some());
        Ok(())
    }

    #[test]
    fn opaque_mempool_detail_is_an_unsatisfied_precondition_not_absence() -> eyre::Result<()> {
        let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);

        let outcome = resolve_facts_and_location(
            &activations,
            zinder_core::TransactionId::from_bytes([0xEE; 32]),
            wire_location::Location::InMempool(wallet::MempoolEntry {
                raw_transaction_bytes: vec![0xFF; 4],
                compact_transaction_data: None,
                ..Default::default()
            }),
            None,
        );

        let Err(status) = outcome else {
            return Err(eyre::eyre!(
                "an opaque mempool entry has no facts to describe"
            ));
        };
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let reason = tonic_types::StatusExt::get_error_details(&status)
            .error_info()
            .map(|error_info| error_info.reason.clone());
        assert_eq!(
            reason.as_deref(),
            Some(zinder_proto::v1::ops::ErrorReason::ExplorerPreconditionUnsatisfied.as_str_name())
        );
        Ok(())
    }

    #[test]
    fn mempool_detail_ignores_a_fee_view_record_for_the_same_transaction() -> eyre::Result<()> {
        let tempdir = tempfile::tempdir()?;
        let materialized_view_store = open_spend_view_store(tempdir.path())?;
        let payload_bytes = transparent_transaction_bytes();
        let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        let parsed =
            zinder_source::parse_transaction_public_fact_set(&payload_bytes, None, &activations)?;
        let transaction_id = parsed.public_facts.transaction_id;
        seed_stale_fee_record(&materialized_view_store, transaction_id)?;
        let location = wire_location::Location::InMempool(wallet::MempoolEntry {
            raw_transaction_bytes: payload_bytes,
            compact_transaction_data: Some(wallet::CompactTransactionData::default()),
            first_seen_unix_millis: 1_700_000_000_000,
            ..Default::default()
        });

        let resolved = resolve_facts_and_location(
            &activations,
            transaction_id,
            location.clone(),
            Some(BlockHeight::new(3)),
        )?;
        assert!(matches!(
            resolve_fee_record(Some(&materialized_view_store), &resolved),
            Ok(None)
        ));

        let mut response = transaction_detail_response(
            Some(&materialized_view_store),
            &activations,
            transaction_id,
            chain_epoch_message(chain_epoch_at(2)),
            location,
        )?;
        assert_eq!(response.paid_fee_zat, None);
        assert_eq!(response.prevout_resolution_status, 0);
        assert!(
            response
                .transparent_inputs
                .iter()
                .all(|input| input.value_zat.is_none())
        );
        withhold_transaction_detail_view_parts(&mut response);
        assert_eq!(response.paid_fee_zat, None);
        Ok(())
    }

    #[test]
    fn mempool_detail_keeps_a_fee_from_its_own_bytes_when_views_are_withheld() -> eyre::Result<()> {
        let tempdir = tempfile::tempdir()?;
        let materialized_view_store = open_spend_view_store(tempdir.path())?;
        // A version 1 transaction with no inputs or outputs pays a zero fee
        // that its bytes alone determine.
        let payload_bytes = vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        let parsed =
            zinder_source::parse_transaction_public_fact_set(&payload_bytes, None, &activations)?;
        let transaction_id = parsed.public_facts.transaction_id;
        seed_stale_fee_record(&materialized_view_store, transaction_id)?;

        let mut response = transaction_detail_response(
            Some(&materialized_view_store),
            &activations,
            transaction_id,
            chain_epoch_message(chain_epoch_at(2)),
            wire_location::Location::InMempool(wallet::MempoolEntry {
                raw_transaction_bytes: payload_bytes,
                compact_transaction_data: Some(wallet::CompactTransactionData::default()),
                first_seen_unix_millis: 1_700_000_000_000,
                ..Default::default()
            }),
        )?;
        assert_eq!(response.paid_fee_zat, Some(0));
        withhold_transaction_detail_view_parts(&mut response);
        assert_eq!(response.paid_fee_zat, Some(0));
        Ok(())
    }

    #[test]
    fn mempool_detail_prices_its_conventional_fee_at_the_block_after_the_visible_tip()
    -> eyre::Result<()> {
        let payload_bytes = transparent_transaction_bytes();
        let activations = NetworkUpgradeActivations::empty(Network::ZcashMainnet);
        let parsed =
            zinder_source::parse_transaction_public_fact_set(&payload_bytes, None, &activations)?;
        let transaction_id = parsed.public_facts.transaction_id;

        // Mainnet lowers the marginal fee from 5,000 to 1,000 zatoshis per
        // logical action at height 3,590,000. The transaction is billed the
        // two-action grace floor.
        for (visible_tip_height, fee_zat) in [(3_589_998, 10_000), (3_589_999, 2_000)] {
            let response = transaction_detail_response(
                None,
                &activations,
                transaction_id,
                chain_epoch_message(mainnet_chain_epoch_at(visible_tip_height)),
                wire_location::Location::InMempool(wallet::MempoolEntry {
                    raw_transaction_bytes: payload_bytes.clone(),
                    compact_transaction_data: Some(wallet::CompactTransactionData::default()),
                    first_seen_unix_millis: 1_700_000_000_000,
                    ..Default::default()
                }),
            )?;

            assert_eq!(
                response.zip317_conventional_fee_zat,
                Some(fee_zat),
                "visible tip {visible_tip_height}"
            );
        }
        Ok(())
    }

    #[test]
    fn mined_detail_prices_its_conventional_fee_at_its_block_height() -> eyre::Result<()> {
        let activations = NetworkUpgradeActivations::empty(Network::ZcashMainnet);

        for (block_height, fee_zat) in [(3_589_999, 10_000), (3_590_000, 2_000)] {
            let (transaction_id, location) = mined_transparent_location_at(block_height)?;
            let response = transaction_detail_response(
                None,
                &activations,
                transaction_id,
                chain_epoch_message(mainnet_chain_epoch_at(3_590_000)),
                location,
            )?;

            assert_eq!(
                response.zip317_conventional_fee_zat,
                Some(fee_zat),
                "block height {block_height}"
            );
        }
        Ok(())
    }

    fn mainnet_chain_epoch_at(height: u32) -> ChainEpoch {
        ChainEpoch {
            network: Network::ZcashMainnet,
            settled_tip_hash: Network::ZcashMainnet.genesis_hash(),
            ..chain_epoch_at(height)
        }
    }

    #[test]
    fn mined_detail_reads_the_fee_view_record() -> eyre::Result<()> {
        let tempdir = tempfile::tempdir()?;
        let materialized_view_store = open_spend_view_store(tempdir.path())?;
        let (transaction_id, location) = mined_transparent_location()?;
        seed_stale_fee_record(&materialized_view_store, transaction_id)?;

        let mut response = transaction_detail_response(
            Some(&materialized_view_store),
            &NetworkUpgradeActivations::empty(Network::ZcashRegtest),
            transaction_id,
            chain_epoch_message(chain_epoch_at(2)),
            location,
        )?;
        assert_eq!(response.paid_fee_zat, Some(77_000));
        assert_eq!(
            response
                .transparent_inputs
                .first()
                .and_then(|input| input.value_zat),
            Some(80_500)
        );
        withhold_transaction_detail_view_parts(&mut response);
        assert_eq!(response.paid_fee_zat, None);
        assert!(
            response
                .transparent_inputs
                .iter()
                .all(|input| input.value_zat.is_none())
        );
        Ok(())
    }

    #[test]
    fn mined_version_7_detail_reports_its_stated_fee_whatever_the_fee_view_holds()
    -> eyre::Result<()> {
        let chain = Nu8RegtestChain::load()?;
        let tempdir = tempfile::tempdir()?;
        let materialized_view_store = open_spend_view_store(tempdir.path())?;
        // Block 112 holds a version 7 spend of a post-quantum coin, block 116
        // a version 7 coinbase without a coinbase input.
        for (height, index) in [(112, 1), (116, 0)] {
            let height = BlockHeight::new(height);
            let oracle = chain
                .oracles(height)
                .get(index)
                .ok_or_else(|| eyre::eyre!("fixture block {height:?} lacks transaction {index}"))?;
            let location =
                mined_location_of(chain.transaction_bytes(height, index)?, height, &chain)?;
            let detail = |view_store| {
                transaction_detail_response(
                    view_store,
                    chain.activations(),
                    oracle.transaction_id,
                    chain_epoch_message(chain_epoch_at(120)),
                    location.clone(),
                )
            };

            let without_view = detail(None)?;
            let lagging_view = detail(Some(&materialized_view_store))?;
            seed_stale_fee_record(&materialized_view_store, oracle.transaction_id)?;
            let mut with_record = detail(Some(&materialized_view_store))?;
            let mut paid_fees = vec![
                without_view.paid_fee_zat,
                lagging_view.paid_fee_zat,
                with_record.paid_fee_zat,
            ];
            withhold_transaction_detail_view_parts(&mut with_record);
            paid_fees.push(with_record.paid_fee_zat);

            let expected = (!oracle.is_coinbase).then_some(oracle.explicit_fee_zat);
            assert_eq!(paid_fees, vec![expected.flatten(); 4], "{height:?}");
        }
        Ok(())
    }

    #[test]
    fn near_block_limit_detail_with_spend_records_fits_the_response_limit() -> eyre::Result<()> {
        let chain = Nu8RegtestChain::load()?;
        // Start above the variable-width count and bundle length boundaries.
        let sample = chain.with_extra_post_quantum_outputs(2_000)?;
        let room = MAX_RAW_TRANSACTION_BYTES - sample.len() - 2_048;
        let payload = chain.with_extra_post_quantum_outputs(2_000 + room / 42)?;
        assert!(payload.len() >= MAX_RAW_TRANSACTION_BYTES - 2_090);
        assert!(payload.len() <= MAX_RAW_TRANSACTION_BYTES - 2_048);
        let mined_height = BlockHeight::new(112);
        let parsed = zinder_source::parse_transaction_public_fact_set(
            &payload,
            Some(mined_height),
            chain.activations(),
        )?;
        let transaction_id = parsed.public_facts.transaction_id;
        let spending_height = BlockHeight::new(113);
        let spends: Vec<_> = parsed
            .transparent_outputs
            .iter()
            .filter(|output| matches!(output.lock, TransparentLock::PostQuantum { .. }))
            .map(|output| {
                TransparentSpendFact::new(
                    TransparentOutPoint::new(transaction_id, output.output_index),
                    output.output_index,
                    spending_transaction_id(),
                    1,
                    spending_height,
                    block_hash(spending_height.value()),
                    output.value_zat,
                    output.lock_hash(),
                    mined_height,
                    block_hash(mined_height.value()),
                )
            })
            .collect();
        let tempdir = tempfile::tempdir()?;
        let store = open_spend_view_store(tempdir.path())?;
        store.put_consumer_state(
            TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME,
            spend_view_state(120, 1, 120),
        )?;
        seed_transparent_outpoint_spends(&store, &spends)?;
        let response = transaction_detail_response(
            Some(&store),
            chain.activations(),
            transaction_id,
            chain_epoch_message(chain_epoch_at(120)),
            mined_location_of(payload, mined_height, &chain)?,
        )?;

        assert_eq!(response.post_quantum_outputs.len(), spends.len());
        assert!(
            response
                .post_quantum_outputs
                .iter()
                .all(|output| output.spent_by.is_some())
        );
        let encoded_size = response.encoded_len();
        assert!(encoded_size > 4 * 1_024 * 1_024, "{encoded_size} bytes");
        assert!(
            encoded_size <= MAX_EXPLORER_TRANSACTION_DETAIL_RESPONSE_BYTES,
            "{encoded_size} bytes"
        );
        Ok(())
    }

    fn mined_location_of(
        payload_bytes: Vec<u8>,
        block_height: BlockHeight,
        chain: &Nu8RegtestChain,
    ) -> eyre::Result<wire_location::Location> {
        let parsed = zinder_source::parse_transaction_public_fact_set(
            &payload_bytes,
            Some(block_height),
            chain.activations(),
        )?;
        Ok(wire_location::Location::Mined(wallet::MinedTransaction {
            location: Some(wallet::MinedBlockLocation {
                transaction_id: encode_rpc_transaction_id_hex(parsed.public_facts.transaction_id),
                block_height: block_height.value(),
                block_hash: "00".repeat(32),
                tx_index_in_block: 0,
            }),
            chain_context: Some(wallet::MinedTransactionChainContext {
                consensus_branch_id: 0xAABB_CCDD,
                block_time: 1_700_000_000,
                confirmations: 1,
            }),
            raw_transaction_bytes: Some(payload_bytes),
        }))
    }

    /// Seeds the fee record a block once gave `transaction_id`, as the view
    /// keeps it after a reorg returns the transaction to the mempool.
    fn seed_stale_fee_record(
        materialized_view_store: &MaterializedViewStore,
        transaction_id: TransactionId,
    ) -> eyre::Result<()> {
        let record = TransactionFeesRecord {
            paid_fee_zat: Some(77_000),
            prevout_resolution_status: zinder_proto::v1::explorer::PrevoutResolutionStatus::Resolved
                as i32,
            transparent_inputs: vec![TransparentInputValueRecord {
                input_index: 0,
                value_zat: Some(80_500),
            }],
            logical_actions: 2,
            post_quantum_inputs: Vec::new(),
        };
        materialized_view_store.put_consumer(
            zinder_materialized_views::TRANSACTION_FEES_COLUMN_FAMILY,
            &zinder_core::wire::encode_internal_transaction_id(transaction_id),
            &prost::Message::encode_to_vec(&record),
        )?;
        Ok(())
    }

    #[test]
    fn mempool_detail_preserves_ordered_transparent_rows_from_payload() -> eyre::Result<()> {
        let payload_bytes = transparent_transaction_bytes();
        let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        let parsed =
            zinder_source::parse_transaction_public_fact_set(&payload_bytes, None, &activations)?;
        let transaction_id = parsed.public_facts.transaction_id;

        let resolved = resolve_facts_and_location(
            &activations,
            transaction_id,
            wire_location::Location::InMempool(wallet::MempoolEntry {
                raw_transaction_bytes: payload_bytes,
                compact_transaction_data: Some(wallet::CompactTransactionData::default()),
                first_seen_unix_millis: 1_700_000_000_000,
                ..Default::default()
            }),
            Some(BlockHeight::new(11)),
        )?;
        assert_eq!(resolved.fee_height, Some(BlockHeight::new(11)));
        let fact_set = resolved.fact_set;
        let inputs = encode_unresolved_transparent_inputs(&fact_set.transparent_inputs, None);
        let outputs = encode_transparent_output_facts(
            transaction_id,
            &fact_set.transparent_outputs,
            &HashMap::new(),
        );

        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].input_index, 0);
        assert_eq!(outputs.len(), 2);
        assert_eq!(outputs[0].output_index, 0);
        assert_eq!(
            outputs[0].output.as_ref().map(|output| output.value_zat),
            Some(1_000)
        );
        assert_eq!(outputs[1].output_index, 1);
        assert_eq!(
            outputs[1].output.as_ref().map(|output| output.value_zat),
            Some(2_500)
        );
        assert!(outputs.iter().all(|output| output.spent_by.is_none()));
        Ok(())
    }

    #[test]
    fn post_quantum_outputs_are_listed_apart_from_script_outputs() {
        let transaction_id = TransactionId::from_bytes([0x81; 32]);
        let script_pub_key = vec![0x51];
        let outputs = [
            TransparentOutputFact::script(0, 1_000, script_pub_key.clone()),
            TransparentOutputFact::post_quantum(1, 9_000, 1, 1, [0x5a; 32]),
        ];
        let spend = wallet::TransparentSpend {
            input_index: 2,
            ..Default::default()
        };
        let spends = HashMap::from([(TransparentOutPoint::new(transaction_id, 1), spend.clone())]);

        let script_outputs = encode_transparent_output_facts(transaction_id, &outputs, &spends);
        let post_quantum_outputs = encode_post_quantum_outputs(transaction_id, &outputs, &spends);

        assert_eq!(
            script_outputs
                .iter()
                .map(|output| (
                    output.output_index,
                    output
                        .output
                        .as_ref()
                        .map(|output| output.script_pub_key.clone())
                ))
                .collect::<Vec<_>>(),
            [(0, Some(script_pub_key))]
        );
        assert_eq!(post_quantum_outputs.len(), 1);
        assert_eq!(post_quantum_outputs[0].output_index, 1);
        assert_eq!(post_quantum_outputs[0].value_zat, 9_000);
        assert_eq!(
            post_quantum_outputs[0].lock,
            Some(zinder_proto::wire::post_quantum_lock_message(
                1,
                1,
                &[0x5a; 32]
            ))
        );
        assert_eq!(post_quantum_outputs[0].spent_by, Some(spend));
    }

    #[test]
    fn mined_detail_parses_wallet_transaction_bytes() -> eyre::Result<()> {
        let resolved = resolve_mined_transparent_transaction()?;

        assert_eq!(
            resolved.facts.transaction_id,
            resolved.fact_set.public_facts.transaction_id
        );
        assert_eq!(
            resolved.facts.consensus_branch_id,
            Some(ConsensusBranchId::new(0xAABB_CCDD))
        );
        assert_eq!(resolved.fee_height, Some(BlockHeight::new(1)));
        Ok(())
    }

    #[test]
    fn fee_record_stays_behind_the_materialized_view_store() -> eyre::Result<()> {
        let resolved = resolve_mined_transparent_transaction()?;

        let outcome = resolve_fee_record(None, &resolved);

        assert!(matches!(outcome, Ok(None)));
        Ok(())
    }

    #[test]
    fn transparent_input_keeps_projected_value_without_a_parent_script() {
        let parent_transaction_id = TransactionId::from_bytes([7; 32]);
        let inputs = [TransparentInputFact::new(
            0,
            TransparentOutPoint::new(parent_transaction_id, 3),
        )];
        let fees = TransactionFeesRecord {
            transparent_inputs: vec![TransparentInputValueRecord {
                input_index: 0,
                value_zat: Some(42_000),
            }],
            ..Default::default()
        };

        let encoded = encode_unresolved_transparent_inputs(&inputs, Some(&fees));

        assert_eq!(encoded.len(), 1);
        assert_eq!(encoded[0].value_zat, Some(42_000));
        assert_eq!(encoded[0].script_pub_key, None);
    }

    #[test]
    fn malformed_non_coinbase_sentinel_is_not_exposed_as_a_transparent_input() {
        let inputs = [TransparentInputFact::new(
            0,
            TransparentOutPoint::COINBASE_SENTINEL,
        )];

        let encoded = encode_unresolved_transparent_inputs(&inputs, None);

        assert_eq!(
            encoded,
            [] as [zinder_proto::v1::explorer::TransparentInput; 0]
        );
    }

    fn resolve_mined_transparent_transaction() -> eyre::Result<ResolvedTransactionDetail> {
        let (transaction_id, location) = mined_transparent_location()?;
        Ok(resolve_facts_and_location(
            &NetworkUpgradeActivations::empty(Network::ZcashRegtest),
            transaction_id,
            location,
            Some(BlockHeight::new(99)),
        )?)
    }

    /// The two-output transparent transaction mined at height 1.
    fn mined_transparent_location() -> eyre::Result<(TransactionId, wire_location::Location)> {
        mined_transparent_location_at(1)
    }

    fn mined_transparent_location_at(
        block_height: u32,
    ) -> eyre::Result<(TransactionId, wire_location::Location)> {
        let payload_bytes = transparent_transaction_bytes();
        let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        let parsed = zinder_source::parse_transaction_public_fact_set(
            &payload_bytes,
            Some(BlockHeight::new(block_height)),
            &activations,
        )?;
        let transaction_id = parsed.public_facts.transaction_id;

        Ok((
            transaction_id,
            wire_location::Location::Mined(wallet::MinedTransaction {
                location: Some(wallet::MinedBlockLocation {
                    transaction_id: encode_rpc_transaction_id_hex(transaction_id),
                    block_height,
                    block_hash: "00".repeat(32),
                    tx_index_in_block: 0,
                }),
                chain_context: Some(wallet::MinedTransactionChainContext {
                    consensus_branch_id: 0xAABB_CCDD,
                    block_time: 1_700_000_000,
                    confirmations: 1,
                }),
                raw_transaction_bytes: Some(payload_bytes),
            }),
        ))
    }

    fn transparent_transaction_bytes() -> Vec<u8> {
        let mut bytes = vec![1, 0, 0, 0, 1];
        bytes.extend_from_slice(&[0xA5; 32]);
        bytes.extend_from_slice(&0_u32.to_le_bytes());
        bytes.push(0);
        bytes.extend_from_slice(&u32::MAX.to_le_bytes());
        bytes.push(2);
        for (value_zat, script_pub_key) in [(1_000_u64, 0x51_u8), (2_500_u64, 0x52_u8)] {
            bytes.extend_from_slice(&value_zat.to_le_bytes());
            bytes.extend_from_slice(&[1, script_pub_key]);
        }
        bytes.extend_from_slice(&0_u32.to_le_bytes());
        bytes
    }
}
