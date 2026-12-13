//! `ExplorerQuery.BlockTransactions` handler.

use std::collections::HashMap;

use tonic::{Request, Response, Status};
use zinder_core::{
    BlockFinalNoteCommitmentRoots as CoreFinalRoots, BlockHash, BlockHeight, BlockHeightRange,
    BlockId, CanonicalBlockFacts, CanonicalTransactionFacts, ChainEpoch, NetworkUpgradeActivations,
    TransparentLock, TransparentOutPoint, block_spent_outpoints,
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

/// Most previous-output script bytes one `BlockTransactions` response copies.
///
/// The block's own facts, which its size bounds, keep the other half of the
/// encoding limit. Scripts are read in block order, and from the first one
/// that does not fit, inputs keep only their values.
const MAX_PREVOUT_SCRIPT_RESPONSE_BYTES: u64 =
    (MAX_EXPLORER_TRANSACTION_DETAIL_RESPONSE_BYTES / 2) as u64;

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
    max_prevout_script_bytes: u64,
}

struct InitialBlockTransactionsRead {
    epoch: ChainEpoch,
    height: BlockHeight,
    facts: CanonicalBlockFacts,
    final_roots: Option<WireFinalRoots>,
    /// Every output the block spends, when its spent-output record exists.
    recorded_prevouts: Option<HashMap<TransparentOutPoint, ResolvedPrevout>>,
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
        max_prevout_script_bytes: MAX_PREVOUT_SCRIPT_RESPONSE_BYTES,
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

    // A block above the recorded heights reports no previous output, so
    // only fees that need none are known.
    let prevouts = initial.recorded_prevouts.take().unwrap_or_default();
    summary.paid_fees_collected_zat =
        BlockFeeInputs::from_transactions(&initial.facts.transactions).and_then(|fee_inputs| {
            fee_inputs.compute_paid_fees(|outpoint| {
                prevouts.get(outpoint).map(|(amount_zat, _)| *amount_zat)
            })
        });
    let transactions = encode_block_transactions(&initial.facts.transactions, &prevouts)?;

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
    let recorded_prevouts =
        read_recorded_block_prevouts(reader.as_ref(), &facts, query.max_prevout_script_bytes)
            .await?;

    Ok(InitialBlockTransactionsRead {
        epoch,
        height,
        facts,
        final_roots,
        recorded_prevouts,
    })
}

/// Reads every output `facts` spends from the block's spent-output record,
/// with scripts while they fit `max_script_bytes`, or `None` when the reader
/// holds no complete record for the block.
async fn read_recorded_block_prevouts(
    reader: &dyn CanonicalReader,
    facts: &CanonicalBlockFacts,
    max_script_bytes: u64,
) -> Result<Option<HashMap<TransparentOutPoint, ResolvedPrevout>>, Status> {
    let header = &facts.block_header;
    let Some(record) = reader
        .block_spent_outputs_within_budget(header.height, max_script_bytes)
        .await
        .map_err(internal_storage_error)?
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
                    Some(TransparentLock::Script { script_pub_key }) => Some(script_pub_key),
                    Some(TransparentLock::PostQuantum { .. }) | None => None,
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

fn encode_block_transactions(
    transactions: &[CanonicalTransactionFacts],
    prevouts: &HashMap<TransparentOutPoint, ResolvedPrevout>,
) -> Result<Vec<BlockTransaction>, Status> {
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
                TransparentInput {
                    input_index: input.input_index,
                    spent_outpoint: Some(chain::OutPoint {
                        transaction_id: encode_rpc_transaction_id_hex(
                            input.spent_outpoint.transaction_id,
                        ),
                        output_index: input.spent_outpoint.output_index,
                    }),
                    value_zat: spent.map(|(zat_amount, _)| *zat_amount),
                    script_pub_key: spent.and_then(|(_, script)| script.clone()),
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
        LockTime, Network, PrivacyShape, TransactionComponentCounts, TransactionId,
        TransactionLocation, TransactionPublicFacts, TransactionVersion, TransparentLockHash,
        TransparentOutPoint, TransparentSpendFact, TransparentUnspentOutput,
        wire::encode_rpc_block_hash_hex,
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

    /// Reads the fixture's target block with `max_prevout_script_bytes`.
    async fn read_target_block(
        fixture: &ManyParentTransactionsFixture,
        max_prevout_script_bytes: u64,
    ) -> Result<BlockTransactionsOutcome, Status> {
        let selector = ParsedBlockSelector::Height(fixture.target_height);
        read_block_transactions_with_budget(
            &fixture.canonical_store,
            &fixture.mv_store,
            &BlockTransactionsQuery {
                at_epoch_id: None,
                selector: &selector,
                fallback_activations: None,
                max_prevout_script_bytes,
            },
        )
        .await
    }

    #[tokio::test]
    async fn a_block_above_the_recorded_heights_reports_no_prevouts_or_paid_fee()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = build_parent_fixture(false)?;
        let outcome = read_target_block(&fixture, MAX_PREVOUT_SCRIPT_RESPONSE_BYTES).await?;
        assert_eq!(outcome.summary.paid_fees_collected_zat, None);
        assert_eq!(outcome.transactions.len(), 5);
        for tx_row in outcome.transactions.iter().skip(1) {
            assert_eq!(tx_row.transparent_inputs[0].value_zat, None);
            assert_eq!(tx_row.transparent_inputs[0].script_pub_key, None);
        }
        Ok(())
    }

    #[tokio::test]
    async fn prevout_scripts_past_the_response_budget_keep_their_values()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = build_parent_fixture(true)?;
        // Each spent script is 3 bytes, so a 7-byte budget copies two.
        let outcome = read_target_block(&fixture, 7).await?;
        let inputs: Vec<&TransparentInput> = outcome
            .transactions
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
        assert_eq!(outcome.summary.paid_fees_collected_zat, Some(20_000));
        Ok(())
    }

    #[tokio::test]
    async fn recorded_spent_outputs_resolve_every_input() -> Result<(), Box<dyn std::error::Error>>
    {
        let fixture = build_parent_fixture(true)?;
        let outcome = read_target_block(&fixture, MAX_PREVOUT_SCRIPT_RESPONSE_BYTES).await?;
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
