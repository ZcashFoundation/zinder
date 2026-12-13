//! `ExplorerQuery.BlockTransactions` handler.

use std::collections::{BTreeMap, HashMap};

use tokio_stream::StreamExt as _;
use tonic::{Request, Response, Status};
use zinder_core::{
    BlockFinalNoteCommitmentRoots as CoreFinalRoots, BlockHash, BlockHeight, BlockHeightRange,
    BlockId, CanonicalBlockFacts, CanonicalTransactionFacts, ChainEpoch, NetworkUpgradeActivations,
    TransactionId, TransactionLocation, TransparentLock, TransparentOutPoint,
    block_spent_outpoints,
    wire::{decode_rpc_block_hash_hex, encode_height_key_ascending, encode_rpc_transaction_id_hex},
};
use zinder_materialized_views::MaterializedViewRead;
use zinder_materialized_views::{BLOCK_SUMMARY_COLUMN_FAMILY, MaterializedViewStore};
use zinder_proto::MAX_EXPLORER_TRANSACTION_DETAIL_RESPONSE_BYTES;
use zinder_proto::capabilities::EXPLORER_BLOCK_TRANSACTIONS_V2;
use zinder_proto::v1::{
    chain,
    explorer::{
        BlockDetailRequest, BlockFinalNoteCommitmentRoots as WireFinalRoots, BlockSummary,
        BlockTransaction, BlockTransactionsResponse, TransparentInput, block_detail_request,
    },
};
use zinder_query::CanonicalReader;
use zinder_store::{BlockHashLookup, chain_epoch_message};

use super::block_paid_fees::BlockFeeInputs;
use super::canonical_read::{
    ExplorerCanonicalSource, internal_storage_error, join_block_summary_with_header,
};
use super::error::ExplorerError;
use super::freshness::{
    UpstreamObservationCache, attach_upstream_observation, build_explorer_freshness,
};
use super::post_quantum_parts::{encode_post_quantum_inputs, encode_post_quantum_outputs};
use super::transaction_detail::encode_public_facts;

/// Bounded request-wide parent-block replay budget matching block-production fee hydration.
const DEFAULT_MAX_PARENT_REPLAYS: usize = 256;
/// Maximum distinct historical parent heights replayed under one canonical read guard.
const PARENT_REPLAY_SUBBATCH_HEIGHTS: usize = 64;

/// Most previous-output script bytes one `BlockTransactions` response copies.
///
/// The block's own facts, which its size bounds, keep the other half of the
/// encoding limit. An input whose script does not fit keeps only its value.
const MAX_PREVOUT_SCRIPT_RESPONSE_BYTES: usize = MAX_EXPLORER_TRANSACTION_DETAIL_RESPONSE_BYTES / 2;

/// Resolved prevout amount and script for one non-coinbase input. The script
/// is `None` for the post-quantum output a post-quantum input spends.
type ResolvedPrevout = (u64, Option<Vec<u8>>);

/// Shared dependencies for `BlockTransactions`.
pub(crate) struct BlockTransactionsContext<'store> {
    pub(crate) canonical_store: &'store ExplorerCanonicalSource,
    pub(crate) materialized_view_store: &'store MaterializedViewStore,
    pub(crate) network_upgrade_activations: Option<&'store NetworkUpgradeActivations>,
    pub(crate) upstream_observation_cache: &'store UpstreamObservationCache,
}

enum ParsedBlockSelector {
    Height(BlockHeight),
    Hash {
        block_hash: BlockHash,
        raw_hex: String,
    },
}

struct BlockTransactionsQuery<'scope> {
    at_epoch_id: Option<u64>,
    selector: &'scope ParsedBlockSelector,
    fallback_activations: Option<&'scope NetworkUpgradeActivations>,
    max_parent_replays: usize,
}

struct InitialBlockTransactionsRead {
    epoch: ChainEpoch,
    height: BlockHeight,
    facts: CanonicalBlockFacts,
    final_roots: Option<WireFinalRoots>,
    /// Every output the block spends, when its spent-output record exists.
    recorded_prevouts: Option<HashMap<TransparentOutPoint, ResolvedPrevout>>,
    location_by_txid: HashMap<TransactionId, TransactionLocation>,
    first_retained: BlockHeight,
}

struct BlockTransactionsOutcome {
    epoch: ChainEpoch,
    summary: BlockSummary,
    transactions: Vec<BlockTransaction>,
    final_roots: Option<WireFinalRoots>,
}

/// Serves `ExplorerQuery.BlockTransactions`.
pub(crate) async fn query_block_transactions(
    context: BlockTransactionsContext<'_>,
    request: Request<BlockDetailRequest>,
) -> Result<Response<BlockTransactionsResponse>, Status> {
    let inner = request.into_inner();
    let selector = parse_block_selector(inner.selector)?;
    let query = BlockTransactionsQuery {
        at_epoch_id: inner.at_epoch_id,
        selector: &selector,
        fallback_activations: context.network_upgrade_activations,
        max_parent_replays: DEFAULT_MAX_PARENT_REPLAYS,
    };
    let outcome = read_block_transactions_with_budget(
        context.canonical_store,
        context.materialized_view_store,
        &query,
    )
    .await?;

    let freshness = attach_upstream_observation(
        context.upstream_observation_cache,
        build_explorer_freshness(
            Some(context.materialized_view_store),
            EXPLORER_BLOCK_TRANSACTIONS_V2,
            Some(chain_epoch_message(outcome.epoch)),
            0,
        )?,
    )
    .await;

    Ok(Response::new(BlockTransactionsResponse {
        freshness: Some(freshness),
        summary: Some(outcome.summary),
        transactions: outcome.transactions,
        final_note_commitment_roots: outcome.final_roots,
    }))
}

fn parse_block_selector(
    selector: Option<block_detail_request::Selector>,
) -> Result<ParsedBlockSelector, Status> {
    match selector
        .ok_or_else(|| ExplorerError::invalid_request("BlockDetailRequest.selector is required"))?
    {
        block_detail_request::Selector::BlockHeight(height) => {
            Ok(ParsedBlockSelector::Height(BlockHeight::new(height)))
        }
        block_detail_request::Selector::BlockHash(raw_hex) => {
            let block_hash = decode_rpc_block_hash_hex(&raw_hex)
                .map_err(|error| ExplorerError::invalid_request(error.to_string()))?;
            Ok(ParsedBlockSelector::Hash {
                block_hash,
                raw_hex,
            })
        }
    }
}

async fn read_block_transactions_with_budget(
    canonical_store: &ExplorerCanonicalSource,
    mv_store: &MaterializedViewStore,
    query: &BlockTransactionsQuery<'_>,
) -> Result<BlockTransactionsOutcome, Status> {
    let mut initial = read_initial_block_transactions(canonical_store, query).await?;
    let mv_store_owned = mv_store.clone();
    let height = initial.height;
    let block_header = initial.facts.block_header.clone();
    let visible_tip = initial.epoch.visible_tip_height.value();
    let mut summary = tokio::task::spawn_blocking(move || {
        read_validated_block_summary(&mv_store_owned, height, &block_header, visible_tip)
    })
    .await
    .map_err(|error| {
        ExplorerError::internal(format!("materialized view read task failed: {error}"))
    })??;

    let (prevouts, parent_budget_exhausted) =
        if let Some(prevouts) = initial.recorded_prevouts.take() {
            (prevouts, false)
        } else {
            let (intra_block_needed, external_by_height) = partition_needed_prevouts(
                &initial.facts.transactions,
                &initial.location_by_txid,
                initial.height,
                initial.epoch.visible_tip_height,
                initial.first_retained,
            );
            resolve_block_prevouts_bounded(
                canonical_store,
                &initial,
                intra_block_needed,
                &external_by_height,
                query.max_parent_replays,
            )
            .await?
        };

    summary.paid_fees_collected_zat = (!parent_budget_exhausted)
        .then(|| {
            BlockFeeInputs::from_transactions(&initial.facts.transactions).and_then(|fee_inputs| {
                fee_inputs.compute_paid_fees(|outpoint| {
                    prevouts.get(outpoint).map(|(amount_zat, _)| *amount_zat)
                })
            })
        })
        .flatten();
    let transactions = encode_block_transactions(
        &initial.facts.transactions,
        &prevouts,
        MAX_PREVOUT_SCRIPT_RESPONSE_BYTES,
    )?;

    Ok(BlockTransactionsOutcome {
        epoch: initial.epoch,
        summary,
        transactions,
        final_roots: initial.final_roots,
    })
}

async fn read_initial_block_transactions(
    canonical_store: &ExplorerCanonicalSource,
    query: &BlockTransactionsQuery<'_>,
) -> Result<InitialBlockTransactionsRead, Status> {
    let (reader, epoch) = canonical_store
        .resolve_pinned_reader(query.at_epoch_id)
        .await?;
    let height = resolve_canonical_height(reader.as_ref(), epoch, query.selector).await?;
    let facts = reader
        .block_replay_facts_at(height)
        .await
        .map_err(internal_storage_error)?
        .ok_or_else(|| {
            ExplorerError::not_materialized(format!(
                "canonical replay facts are unavailable at height {}",
                height.value(),
            ))
        })?;
    let final_roots =
        read_block_final_roots(reader.as_ref(), height, query.fallback_activations).await?;
    let recorded_prevouts = read_recorded_block_prevouts(reader.as_ref(), &facts).await?;
    let parent_txids = if recorded_prevouts.is_some() {
        Vec::new()
    } else {
        collect_unique_parent_txids(&facts.transactions)
    };
    let location_by_txid = if parent_txids.is_empty() {
        HashMap::new()
    } else {
        let locations = reader
            .transaction_locations(&parent_txids)
            .await
            .map_err(internal_storage_error)?;
        parent_txids
            .into_iter()
            .zip(locations)
            .filter_map(|(txid, maybe_loc)| maybe_loc.map(|loc| (txid, loc)))
            .collect()
    };
    let first_retained = reader.history_bounds().first_available_height();

    Ok(InitialBlockTransactionsRead {
        epoch,
        height,
        facts,
        final_roots,
        recorded_prevouts,
        location_by_txid,
        first_retained,
    })
}

/// Reads every output `facts` spends from the block's spent-output record, or
/// `None` when the reader holds no complete record for the block.
async fn read_recorded_block_prevouts(
    reader: &dyn CanonicalReader,
    facts: &CanonicalBlockFacts,
) -> Result<Option<HashMap<TransparentOutPoint, ResolvedPrevout>>, Status> {
    let header = &facts.block_header;
    let Some(record) = reader
        .block_spent_outputs_at_heights(&[header.height])
        .await
        .map_err(internal_storage_error)?
        .pop()
        .flatten()
    else {
        return Ok(None);
    };
    let outpoints: Vec<TransparentOutPoint> = block_spent_outpoints(facts)
        .map(|(outpoint, _)| outpoint)
        .collect();
    if record.block != BlockId::new(header.height, header.block_hash)
        || record.spent_outputs.len() != outpoints.len()
    {
        return Err(ExplorerError::unsatisfied_precondition(
            "canonical spent-output record disagrees with its block",
        )
        .into());
    }
    Ok(Some(
        outpoints
            .into_iter()
            .zip(record.spent_outputs)
            .map(|(outpoint, spent)| {
                let script_pub_key = match spent.lock {
                    TransparentLock::Script { script_pub_key } => Some(script_pub_key),
                    TransparentLock::PostQuantum { .. } => None,
                };
                (outpoint, (spent.value_zat, script_pub_key))
            })
            .collect(),
    ))
}

fn read_validated_block_summary(
    mv_store: &MaterializedViewStore,
    height: BlockHeight,
    block_header: &zinder_core::BlockHeaderArtifact,
    visible_tip_height: u32,
) -> Result<BlockSummary, Status> {
    let summary_payload = mv_store
        .get_consumer(
            BLOCK_SUMMARY_COLUMN_FAMILY,
            &encode_height_key_ascending(height),
        )
        .map_err(|error| ExplorerError::internal(error.to_string()))?
        .ok_or_else(|| {
            ExplorerError::not_materialized(format!(
                "BlockSummary is not materialized for height {}",
                height.value(),
            ))
        })?;
    join_block_summary_with_header(&summary_payload, block_header, visible_tip_height)?.ok_or_else(
        || {
            ExplorerError::unsatisfied_precondition(format!(
                "materialized BlockSummary at height {} disagrees with canonical block header",
                height.value(),
            ))
            .into()
        },
    )
}

async fn resolve_canonical_height(
    reader: &dyn CanonicalReader,
    epoch: ChainEpoch,
    selector: &ParsedBlockSelector,
) -> Result<BlockHeight, Status> {
    match selector {
        ParsedBlockSelector::Height(height) => {
            if *height > epoch.visible_tip_height
                || reader.history_bounds().intentionally_excludes(*height)
            {
                return Err(ExplorerError::not_materialized(format!(
                    "canonical block {} is absent at visible tip {}",
                    height.value(),
                    epoch.visible_tip_height.value(),
                ))
                .into());
            }
            if reader
                .block_header_at(*height)
                .await
                .map_err(internal_storage_error)?
                .is_none()
            {
                return Err(ExplorerError::not_materialized(format!(
                    "canonical block {} is not present in the secondary store",
                    height.value(),
                ))
                .into());
            }
            Ok(*height)
        }
        ParsedBlockSelector::Hash {
            block_hash,
            raw_hex,
        } => match reader
            .block_hash_lookup(*block_hash)
            .await
            .map_err(internal_storage_error)?
        {
            BlockHashLookup::Resolved(block_id) if block_id.height <= epoch.visible_tip_height => {
                Ok(block_id.height)
            }
            BlockHashLookup::Resolved(_)
            | BlockHashLookup::NotInBestChain
            | BlockHashLookup::NotIndexed => Err(ExplorerError::not_materialized(format!(
                "block hash {raw_hex} is absent from the canonical chain",
            ))
            .into()),
        },
    }
}

async fn resolve_block_prevouts_bounded(
    canonical_store: &ExplorerCanonicalSource,
    initial: &InitialBlockTransactionsRead,
    intra_block_needed: Vec<NeededOutpoint>,
    external_by_height: &ExternalOutpointsByHeight,
    max_parent_replays: usize,
) -> Result<(HashMap<TransparentOutPoint, ResolvedPrevout>, bool), Status> {
    let mut external_heights: Vec<BlockHeight> = external_by_height.keys().copied().collect();
    let parent_budget_exhausted = external_heights.len() > max_parent_replays;
    external_heights.truncate(max_parent_replays);
    let budgeted_external_outpoints: usize = external_heights
        .iter()
        .filter_map(|parent_height| external_by_height.get(parent_height).map(Vec::len))
        .sum();
    let mut resolved =
        HashMap::with_capacity(intra_block_needed.len() + budgeted_external_outpoints);

    for (block_hash, txid, tx_idx, out_idx) in intra_block_needed {
        if initial.facts.block_header.block_hash == block_hash {
            insert_prevout_from_facts(&initial.facts, txid, tx_idx, out_idx, &mut resolved);
        }
    }

    for height_chunk in external_heights.chunks(PARENT_REPLAY_SUBBATCH_HEIGHTS) {
        let (sub_reader, _) = canonical_store
            .resolve_pinned_reader(Some(initial.epoch.id.value()))
            .await?;
        let mut stream = sub_reader.stream_block_replay_facts_at_heights(height_chunk.to_vec());
        while let Some(next_facts) = stream.next().await {
            let (parent_height, maybe_parent_facts) = next_facts.map_err(internal_storage_error)?;
            let Some(parent_facts) = maybe_parent_facts else {
                continue;
            };
            if let Some(height_outpoints) = external_by_height.get(&parent_height) {
                for &(block_hash, txid, tx_idx, out_idx) in height_outpoints {
                    if parent_facts.block_header.block_hash == block_hash {
                        insert_prevout_from_facts(
                            &parent_facts,
                            txid,
                            tx_idx,
                            out_idx,
                            &mut resolved,
                        );
                    }
                }
            }
        }
    }

    Ok((resolved, parent_budget_exhausted))
}

type NeededOutpoint = (BlockHash, TransactionId, u32, u32);
type ExternalOutpointsByHeight = BTreeMap<BlockHeight, Vec<NeededOutpoint>>;

fn partition_needed_prevouts(
    transactions: &[CanonicalTransactionFacts],
    location_by_txid: &HashMap<TransactionId, zinder_core::TransactionLocation>,
    current_height: BlockHeight,
    visible_tip_height: BlockHeight,
    first_retained: BlockHeight,
) -> (Vec<NeededOutpoint>, ExternalOutpointsByHeight) {
    let mut intra_block_needed = Vec::new();
    let mut external_by_height: ExternalOutpointsByHeight = BTreeMap::new();
    for tx in transactions {
        for input in tx.transparent_inputs.iter().chain(&tx.post_quantum_inputs) {
            if input.spent_outpoint.is_coinbase_sentinel() {
                continue;
            }
            let Some(loc) = location_by_txid.get(&input.spent_outpoint.transaction_id) else {
                continue;
            };
            if loc.block_height > visible_tip_height || loc.block_height < first_retained {
                continue;
            }
            let entry = (
                loc.block_hash,
                loc.transaction_id,
                loc.tx_index_in_block,
                input.spent_outpoint.output_index,
            );
            if loc.block_height == current_height {
                intra_block_needed.push(entry);
            } else {
                external_by_height
                    .entry(loc.block_height)
                    .or_default()
                    .push(entry);
            }
        }
    }
    (intra_block_needed, external_by_height)
}

fn collect_unique_parent_txids(transactions: &[CanonicalTransactionFacts]) -> Vec<TransactionId> {
    let mut txids = Vec::new();
    for tx in transactions {
        for input in tx.transparent_inputs.iter().chain(&tx.post_quantum_inputs) {
            if !input.spent_outpoint.is_coinbase_sentinel() {
                txids.push(input.spent_outpoint.transaction_id);
            }
        }
    }
    txids.sort_unstable_by_key(|txid| encode_rpc_transaction_id_hex(*txid));
    txids.dedup();
    txids
}

fn insert_prevout_from_facts(
    parent_facts: &CanonicalBlockFacts,
    txid: TransactionId,
    tx_idx: u32,
    out_idx: u32,
    resolved: &mut HashMap<TransparentOutPoint, ResolvedPrevout>,
) {
    let tx_opt = usize::try_from(tx_idx)
        .ok()
        .and_then(|pos| parent_facts.transactions.get(pos))
        .filter(|tx| tx.public_facts.transaction_id == txid)
        .or_else(|| {
            parent_facts
                .transactions
                .iter()
                .find(|tx| tx.public_facts.transaction_id == txid)
        });
    let Some(parent_tx) = tx_opt else {
        return;
    };
    let out_opt = usize::try_from(out_idx)
        .ok()
        .and_then(|pos| parent_tx.transparent_outputs.get(pos))
        .filter(|out| out.output_index == out_idx)
        .or_else(|| {
            parent_tx
                .transparent_outputs
                .iter()
                .find(|out| out.output_index == out_idx)
        });
    if let Some(output) = out_opt {
        resolved.insert(
            TransparentOutPoint::new(txid, out_idx),
            (
                output.value_zat,
                output.script_pub_key().map(<[u8]>::to_vec),
            ),
        );
    }
}

fn encode_block_transactions(
    transactions: &[CanonicalTransactionFacts],
    prevouts: &HashMap<TransparentOutPoint, ResolvedPrevout>,
    max_prevout_script_bytes: usize,
) -> Result<Vec<BlockTransaction>, Status> {
    let mut remaining_script_bytes = max_prevout_script_bytes;
    let mut rows = Vec::with_capacity(transactions.len());
    for (idx, tx) in transactions.iter().enumerate() {
        let transaction_index = u32::try_from(idx)
            .map_err(|_| ExplorerError::internal("block transaction index exceeds u32"))?;
        // Post-quantum outputs have no script; `post_quantum_outputs` lists
        // them.
        let transparent_outputs = tx
            .transparent_outputs
            .iter()
            .filter_map(|output| {
                Some(chain::TransparentOutput {
                    value_zat: output.value_zat,
                    script_pub_key: output.script_pub_key()?.to_vec(),
                })
            })
            .collect();
        let transparent_inputs = tx
            .transparent_inputs
            .iter()
            .filter(|input| !input.spent_outpoint.is_coinbase_sentinel())
            .map(|input| {
                let spent = prevouts.get(&input.spent_outpoint);
                let script_pub_key = spent
                    .and_then(|(_, script)| script.as_deref())
                    .filter(|script| script.len() <= remaining_script_bytes)
                    .map(<[u8]>::to_vec);
                if let Some(script) = &script_pub_key {
                    remaining_script_bytes -= script.len();
                }
                TransparentInput {
                    input_index: input.input_index,
                    spent_outpoint: Some(chain::OutPoint {
                        transaction_id: encode_rpc_transaction_id_hex(
                            input.spent_outpoint.transaction_id,
                        ),
                        output_index: input.spent_outpoint.output_index,
                    }),
                    value_zat: spent.map(|(zat_amount, _)| *zat_amount),
                    script_pub_key,
                }
            })
            .collect();
        rows.push(BlockTransaction {
            transaction_index,
            transaction_id: encode_rpc_transaction_id_hex(tx.public_facts.transaction_id),
            public_facts: Some(encode_public_facts(&tx.public_facts)),
            transparent_outputs,
            transparent_inputs,
            post_quantum_outputs: encode_post_quantum_outputs(
                tx.public_facts.transaction_id,
                &tx.transparent_outputs,
                &HashMap::new(),
            ),
            post_quantum_inputs: encode_post_quantum_inputs(&tx.post_quantum_inputs, |input| {
                prevouts
                    .get(&input.spent_outpoint)
                    .map(|(zat_amount, _)| *zat_amount)
            }),
        });
    }
    Ok(rows)
}

async fn read_block_final_roots(
    reader: &dyn CanonicalReader,
    height: BlockHeight,
    fallback_activations: Option<&NetworkUpgradeActivations>,
) -> Result<Option<WireFinalRoots>, Status> {
    let Some(activations) = reader
        .network_upgrade_activations()
        .or(fallback_activations)
    else {
        return Ok(None);
    };
    let range = BlockHeightRange::inclusive(height, height);
    let roots = reader
        .stored_final_note_commitment_roots_in_range(range, activations)
        .await
        .map_err(internal_storage_error)?
        .and_then(|entries| entries.into_iter().next().flatten());
    Ok(roots.map(encode_final_roots))
}

fn encode_final_roots(roots: CoreFinalRoots) -> WireFinalRoots {
    WireFinalRoots {
        sapling: roots.sapling.map(|root| root.as_bytes().to_vec()),
        orchard: roots.orchard.map(|root| root.as_bytes().to_vec()),
        ironwood: roots.ironwood.map(|root| root.as_bytes().to_vec()),
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use std::sync::Arc;

    use parking_lot::RwLock;
    use prost::Message as _;
    use tempfile::TempDir;
    use zinder_core::{
        LockTime, Network, PrivacyShape, TransactionComponentCounts, TransactionLocation,
        TransactionPublicFacts, TransactionVersion, TransparentLockHash, TransparentOutPoint,
        TransparentSpendFact, TransparentUnspentOutput, wire::encode_rpc_block_hash_hex,
    };
    use zinder_materialized_views::{
        BlockSummaryConsumer, MaterializedViewStore, MaterializedViewStoreOptions,
    };
    use zinder_proto::v1::explorer::BlockSummaryRecord;
    use zinder_store::RocksDbResourceBudget;
    use zinder_testkit::{
        ChainFixture, FixtureTransactionRows, WalletServingStoreFixture,
        sample_regtest_upgrade_activations,
    };

    use super::*;

    struct ManyParentTransactionsFixture {
        _store_guard: WalletServingStoreFixture,
        _mv_dir: TempDir,
        canonical_store: ExplorerCanonicalSource,
        mv_store: MaterializedViewStore,
        target_height: BlockHeight,
    }

    fn supported_tx_facts(txid: TransactionId, is_coinbase: bool) -> TransactionPublicFacts {
        TransactionPublicFacts {
            transaction_id: txid,
            auth_digest: None,
            wtxid: None,
            version: TransactionVersion::V4,
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: 120,
            counts: TransactionComponentCounts::EMPTY,
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            privacy_shape: if is_coinbase {
                PrivacyShape::Coinbase
            } else {
                PrivacyShape::TransparentOnly
            },
            is_coinbase,
            unsupported_sections: Vec::new(),
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        }
    }

    fn build_many_parent_fixture()
    -> Result<ManyParentTransactionsFixture, Box<dyn std::error::Error>> {
        build_parent_fixture(false)
    }

    /// Builds a block whose four spends each name a different parent block,
    /// recording the outputs it spends when `record_spent_outputs` is set.
    fn build_parent_fixture(
        record_spent_outputs: bool,
    ) -> Result<ManyParentTransactionsFixture, Box<dyn std::error::Error>> {
        let mut chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(5);
        let blocks = chain.blocks().to_vec();
        let script = vec![0x76, 0xa9, 0x14];
        let script_hash = TransparentLockHash::of_script_pub_key(&script);

        for (idx, block) in blocks.iter().enumerate() {
            let cb_tag = u8::try_from(idx + 1)?;
            let coinbase_txid = TransactionId::from_bytes([cb_tag; 32]);
            chain = chain
                .with_transaction_rows(FixtureTransactionRows::from_public_facts(
                    TransactionLocation::new(coinbase_txid, block.height, block.hash, 0),
                    supported_tx_facts(coinbase_txid, true),
                ))
                .with_address_output_index(TransparentUnspentOutput::new(
                    script.clone(),
                    TransparentOutPoint::new(coinbase_txid, 0),
                    100_000,
                    block.height,
                    block.hash,
                ));
        }

        let target_block = &blocks[4];
        for (parent_idx, parent_block) in blocks.iter().take(4).enumerate() {
            chain = append_parent_spend(
                chain,
                parent_block,
                target_block,
                parent_idx,
                (&script, script_hash),
            )?;
        }

        let writer = zinder_testkit::CanonicalWriterFixture::publish(
            &zinder_testkit::CanonicalBaseline::new(&chain),
            &sample_regtest_upgrade_activations(),
        )?;
        if record_spent_outputs {
            writer.record_spent_outputs()?;
        }
        let mut store_guard = writer.into_serving_store_fixture()?;
        let (canonical_reader, _wallet_reader) = store_guard.take_readers()?;
        let (mv_dir, mv_store) = open_test_summary_mv_store(target_block)?;

        Ok(ManyParentTransactionsFixture {
            _store_guard: store_guard,
            _mv_dir: mv_dir,
            canonical_store: ExplorerCanonicalSource::from_rocksdb_secondary(Arc::new(
                RwLock::new(canonical_reader),
            )),
            mv_store,
            target_height: target_block.height,
        })
    }

    fn append_parent_spend(
        chain: ChainFixture,
        parent_block: &zinder_testkit::FixtureBlock,
        target_block: &zinder_testkit::FixtureBlock,
        parent_idx: usize,
        script_parts: (&[u8], TransparentLockHash),
    ) -> Result<ChainFixture, Box<dyn std::error::Error>> {
        let (script, script_hash) = script_parts;
        let prev_txid = TransactionId::from_bytes([u8::try_from(parent_idx + 1)?; 32]);
        let tx_index = u32::try_from(parent_idx + 1)?;
        let spend_txid = TransactionId::from_bytes([u8::try_from(0x50 + parent_idx + 1)?; 32]);
        Ok(chain
            .with_transaction_rows(FixtureTransactionRows::from_public_facts(
                TransactionLocation::new(
                    spend_txid,
                    target_block.height,
                    target_block.hash,
                    tx_index,
                ),
                supported_tx_facts(spend_txid, false),
            ))
            .with_transparent_spend_fact(TransparentSpendFact::new(
                TransparentOutPoint::new(prev_txid, 0),
                0,
                spend_txid,
                tx_index,
                target_block.height,
                target_block.hash,
                100_000,
                script_hash,
                parent_block.height,
                parent_block.hash,
            ))
            .with_address_output_index(TransparentUnspentOutput::new(
                script.to_vec(),
                TransparentOutPoint::new(spend_txid, 0),
                95_000,
                target_block.height,
                target_block.hash,
            )))
    }

    fn open_test_summary_mv_store(
        target_block: &zinder_testkit::FixtureBlock,
    ) -> Result<(TempDir, MaterializedViewStore), Box<dyn std::error::Error>> {
        let mv_dir = TempDir::new()?;
        let mv_primary_path = mv_dir.path().join("mv-primary");
        let mv_secondary_path = mv_dir.path().join("mv-secondary");
        let mv_opts = || MaterializedViewStoreOptions {
            sync_writes: false,
            consumers: MaterializedViewStore::bundled_consumers(),
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            reorg_policy: None,
        };
        let mv_primary = MaterializedViewStore::open(&mv_primary_path, mv_opts())?;
        let record = BlockSummaryRecord {
            summary: Some(BlockSummary {
                block_height: target_block.height.value(),
                block_hash: encode_rpc_block_hash_hex(target_block.hash),
                previous_block_hash: encode_rpc_block_hash_hex(target_block.parent_hash),
                block_time_unix_seconds: i64::from(target_block.block_time_seconds),
                transaction_count: 5,
                total_size_bytes: u64::try_from(target_block.raw_block_bytes.len())?,
                confirmations: 1,
                is_canonical: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        mv_primary.put_consumer(
            BLOCK_SUMMARY_COLUMN_FAMILY,
            &BlockSummaryConsumer::key_for_height(target_block.height),
            &record.encode_to_vec(),
        )?;
        let mv_store =
            MaterializedViewStore::open_secondary(&mv_primary_path, &mv_secondary_path, mv_opts())?;
        mv_store.try_catch_up()?;
        Ok((mv_dir, mv_store))
    }

    #[tokio::test]
    async fn many_parent_block_bounds_parent_replays_and_omits_unresolved_prevouts_and_paid_fees()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = build_many_parent_fixture()?;
        let selector = ParsedBlockSelector::Height(fixture.target_height);

        let bounded = read_block_transactions_with_budget(
            &fixture.canonical_store,
            &fixture.mv_store,
            &BlockTransactionsQuery {
                at_epoch_id: None,
                selector: &selector,
                fallback_activations: None,
                max_parent_replays: 2,
            },
        )
        .await?;
        assert_eq!(bounded.summary.paid_fees_collected_zat, None);
        assert_eq!(bounded.transactions.len(), 5);
        assert_eq!(
            bounded.transactions[1].transparent_inputs[0].value_zat,
            Some(100_000)
        );
        assert!(
            bounded.transactions[1].transparent_inputs[0]
                .script_pub_key
                .is_some()
        );
        assert_eq!(
            bounded.transactions[2].transparent_inputs[0].value_zat,
            Some(100_000)
        );
        assert!(
            bounded.transactions[2].transparent_inputs[0]
                .script_pub_key
                .is_some()
        );
        assert_eq!(
            bounded.transactions[3].transparent_inputs[0].value_zat,
            None
        );
        assert_eq!(
            bounded.transactions[3].transparent_inputs[0].script_pub_key,
            None
        );
        assert_eq!(
            bounded.transactions[4].transparent_inputs[0].value_zat,
            None
        );
        assert_eq!(
            bounded.transactions[4].transparent_inputs[0].script_pub_key,
            None
        );

        let unbounded = read_block_transactions_with_budget(
            &fixture.canonical_store,
            &fixture.mv_store,
            &BlockTransactionsQuery {
                at_epoch_id: None,
                selector: &selector,
                fallback_activations: None,
                max_parent_replays: 4,
            },
        )
        .await?;
        assert_eq!(unbounded.summary.paid_fees_collected_zat, Some(20_000));
        for tx_row in unbounded.transactions.iter().skip(1) {
            assert_eq!(tx_row.transparent_inputs[0].value_zat, Some(100_000));
            assert!(tx_row.transparent_inputs[0].script_pub_key.is_some());
        }
        Ok(())
    }

    #[tokio::test]
    async fn prevout_scripts_past_the_response_budget_keep_their_values()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = build_parent_fixture(true)?;
        let selector = ParsedBlockSelector::Height(fixture.target_height);
        let initial = read_initial_block_transactions(
            &fixture.canonical_store,
            &BlockTransactionsQuery {
                at_epoch_id: None,
                selector: &selector,
                fallback_activations: None,
                max_parent_replays: 0,
            },
        )
        .await?;
        let prevouts = initial
            .recorded_prevouts
            .ok_or("the target block has a spent-output record")?;

        // Each spent script is 3 bytes, so a 7-byte budget copies two.
        let rows = encode_block_transactions(&initial.facts.transactions, &prevouts, 7)?;
        let inputs: Vec<&TransparentInput> = rows
            .iter()
            .skip(1)
            .flat_map(|row| &row.transparent_inputs)
            .collect();
        assert_eq!(
            inputs
                .iter()
                .map(|input| input.value_zat)
                .collect::<Vec<_>>(),
            [Some(100_000); 4]
        );
        assert_eq!(
            inputs
                .iter()
                .map(|input| input.script_pub_key.is_some())
                .collect::<Vec<_>>(),
            [true, true, false, false]
        );
        Ok(())
    }

    #[tokio::test]
    async fn recorded_spent_outputs_resolve_every_input_without_parent_replays()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = build_parent_fixture(true)?;
        let selector = ParsedBlockSelector::Height(fixture.target_height);

        let outcome = read_block_transactions_with_budget(
            &fixture.canonical_store,
            &fixture.mv_store,
            &BlockTransactionsQuery {
                at_epoch_id: None,
                selector: &selector,
                fallback_activations: None,
                max_parent_replays: 0,
            },
        )
        .await?;
        assert_eq!(outcome.summary.paid_fees_collected_zat, Some(20_000));
        for tx_row in outcome.transactions.iter().skip(1) {
            assert_eq!(tx_row.transparent_inputs[0].value_zat, Some(100_000));
            assert_eq!(
                tx_row.transparent_inputs[0].script_pub_key.as_deref(),
                Some([0x76, 0xa9, 0x14].as_slice())
            );
        }
        Ok(())
    }
}
