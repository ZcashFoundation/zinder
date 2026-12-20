//! Shared engine-neutral canonical read source and projection helpers for `ExplorerQuery`.

use std::{collections::HashMap, future::Future, pin::Pin, sync::Arc};

use arc_swap::ArcSwapOption;
use parking_lot::RwLock;
use prost::Message as _;
use tonic::Status;
use zinder_canonical_facts::CanonicalBlockFacts;
use zinder_core::{
    BlockHeaderArtifact, BlockHeight, CanonicalHistoryBounds, ChainCoverage, ChainEpoch,
    ChainEpochId, TransactionIntrinsicValueBalances, TransparentOutputFact,
    wire::{decode_rpc_block_hash_hex, encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex},
};
use zinder_proto::v1::{
    chain,
    explorer::{
        BlockSummary, BlockSummaryRecord, CoinbaseTransactionSummary,
        DisplacedBlockCanonicalCounterpart, DisplacedBlockCoinbaseOutput,
        TransactionIntrinsicValueBalances as WireIntrinsicValueBalances,
    },
};
use zinder_query::{
    CanonicalReader, RocksDbLockedCanonicalReader, StorageReadError, canonical_chain_coverage_at,
};
use zinder_store::RocksDbCanonicalSecondary;

use super::error::ExplorerError;
use super::post_quantum_parts::{
    encode_displaced_post_quantum_coinbase_outputs, encode_post_quantum_outputs,
};

/// Shared lock-protected `RocksDB` canonical secondary handle.
pub(crate) type SharedCanonicalSecondary = Arc<RwLock<RocksDbCanonicalSecondary>>;

/// Lock-free replaceable canonical reader slot for engine-neutral runtimes.
pub type SharedCanonicalReaderSlot = Arc<ArcSwapOption<Arc<dyn CanonicalReader>>>;

/// Asynchronous hook that refreshes a reader slot toward the latest writer state.
pub type CanonicalCatchupFn =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<(), Status>> + Send>> + Send + Sync>;

/// Engine-neutral canonical source backing `ExplorerQuery` handlers.
#[derive(Clone)]
pub struct ExplorerCanonicalSource {
    backing: CanonicalSourceBacking,
}

#[derive(Clone)]
enum CanonicalSourceBacking {
    ReaderSlot {
        slot: SharedCanonicalReaderSlot,
        catch_up: Option<CanonicalCatchupFn>,
    },
    RocksDbSecondary(SharedCanonicalSecondary),
}

impl ExplorerCanonicalSource {
    /// Builds a source pinned permanently to a single admitted [`CanonicalReader`].
    #[must_use]
    pub fn from_reader(reader: Arc<dyn CanonicalReader>) -> Self {
        let slot = Arc::new(ArcSwapOption::from_pointee(reader));
        Self {
            backing: CanonicalSourceBacking::ReaderSlot {
                slot,
                catch_up: None,
            },
        }
    }

    /// Builds a source backed by an asynchronously refreshed [`CanonicalReader`] slot.
    #[must_use]
    pub fn from_reader_slot(
        slot: SharedCanonicalReaderSlot,
        catch_up: Option<CanonicalCatchupFn>,
    ) -> Self {
        Self {
            backing: CanonicalSourceBacking::ReaderSlot { slot, catch_up },
        }
    }

    /// Adapts a shared `RocksDB` canonical secondary without breaking existing callers/tests.
    #[must_use]
    pub(crate) fn from_rocksdb_secondary(secondary: SharedCanonicalSecondary) -> Self {
        Self {
            backing: CanonicalSourceBacking::RocksDbSecondary(secondary),
        }
    }

    /// Best-effort non-blocking snapshot of current history bounds and visible epoch.
    pub(crate) fn try_snapshot_bounds_and_epoch(
        &self,
    ) -> Option<(CanonicalHistoryBounds, ChainEpoch)> {
        match &self.backing {
            CanonicalSourceBacking::ReaderSlot { slot, .. } => {
                let guard = slot.load();
                guard
                    .as_ref()
                    .map(|reader| (reader.history_bounds(), reader.chain_epoch()))
            }
            CanonicalSourceBacking::RocksDbSecondary(secondary) => {
                let guard = secondary.try_read()?;
                if !guard.has_admitted_view() {
                    return None;
                }
                let bounds = guard.history_bounds();
                let epoch = guard.chain_epoch().ok()?;
                drop(guard);
                Some((bounds, epoch))
            }
        }
    }

    /// Reports whether canonical storage holds a writer-admitted activation schedule.
    pub(crate) async fn has_local_network_upgrade_schedule(&self) -> Result<bool, Status> {
        match &self.backing {
            CanonicalSourceBacking::ReaderSlot { slot, .. } => Ok(slot
                .load()
                .as_ref()
                .is_some_and(|reader| reader.network_upgrade_schedule().is_some())),
            CanonicalSourceBacking::RocksDbSecondary(secondary) => {
                let store = Arc::clone(secondary);
                tokio::task::spawn_blocking(move || {
                    let guard = store.read();
                    if !guard.has_admitted_view() {
                        return Err(ExplorerError::unsatisfied_precondition(
                            "canonical secondary has no admitted READY view",
                        )
                        .into());
                    }
                    Ok(guard.network_upgrade_schedule().is_some())
                })
                .await
                .map_err(|error| {
                    Status::from(ExplorerError::internal(format!(
                        "canonical read task failed: {error}"
                    )))
                })?
            }
        }
    }

    /// Resolves a canonical reader guaranteed valid for `at_epoch_id` (or the current
    /// visible epoch when `None`), failing with `FAILED_PRECONDITION` when absent or displaced.
    pub(crate) async fn resolve_pinned_reader(
        &self,
        at_epoch_id: Option<u64>,
    ) -> Result<(Arc<dyn CanonicalReader>, ChainEpoch), Status> {
        let reader = self.load_or_catch_up_reader(at_epoch_id).await?;
        let epoch = resolve_pinned_epoch_on_reader(reader.as_ref(), at_epoch_id).await?;
        Ok((reader, epoch))
    }

    /// Resolves a pinned reader for best-effort enrichment, returning `Ok(None)` instead of
    /// failing when the requested epoch is not yet visible, evicted, or superseded.
    pub(crate) async fn try_resolve_pinned_reader(
        &self,
        at_epoch_id: u64,
    ) -> Result<Option<(Arc<dyn CanonicalReader>, ChainEpoch)>, Status> {
        let reader = self.load_or_catch_up_reader(Some(at_epoch_id)).await?;
        let current_epoch = reader.chain_epoch();
        if current_epoch.id.value() < at_epoch_id {
            return Ok(None);
        }
        if current_epoch.id.value() == at_epoch_id {
            return Ok(Some((reader, current_epoch)));
        }
        let Some(pinned) = reader
            .chain_epoch_at(ChainEpochId::new(at_epoch_id))
            .await
            .map_err(internal_storage_error)?
        else {
            return Ok(None);
        };
        if pinned.visible_tip_height == BlockHeight::new(0) {
            return Ok(Some((reader, pinned)));
        }
        let matches_tip = reader
            .block_header_at(pinned.visible_tip_height)
            .await
            .map_err(internal_storage_error)?
            .is_some_and(|header| header.block_hash == pinned.visible_tip_hash);
        if matches_tip {
            Ok(Some((reader, pinned)))
        } else {
            Ok(None)
        }
    }

    /// Returns the coverage the canonical reader states for a response at
    /// `chain_epoch`. Returns `None` when the reader does not hold exactly that
    /// epoch or cannot be loaded.
    pub(crate) async fn coverage_at(&self, chain_epoch: &ChainEpoch) -> Option<ChainCoverage> {
        let reader = self
            .load_or_catch_up_reader(Some(chain_epoch.id.value()))
            .await
            .ok()?;
        canonical_chain_coverage_at(reader.as_ref(), chain_epoch)
    }

    async fn load_or_catch_up_reader(
        &self,
        at_epoch_id: Option<u64>,
    ) -> Result<Arc<dyn CanonicalReader>, Status> {
        match &self.backing {
            CanonicalSourceBacking::ReaderSlot { slot, catch_up } => {
                load_slot_reader(slot, catch_up.as_ref(), at_epoch_id).await
            }
            CanonicalSourceBacking::RocksDbSecondary(secondary) => {
                load_rocksdb_locked_reader(Arc::clone(secondary), at_epoch_id).await
            }
        }
    }
}

async fn load_slot_reader(
    slot: &SharedCanonicalReaderSlot,
    catch_up: Option<&CanonicalCatchupFn>,
    at_epoch_id: Option<u64>,
) -> Result<Arc<dyn CanonicalReader>, Status> {
    let mut reader = slot.load_full().ok_or_else(|| {
        ExplorerError::upstream_unreachable("canonical reader is not admitted yet")
    })?;
    if let Some(requested_id) = at_epoch_id
        && requested_id > reader.chain_epoch().id.value()
        && let Some(catch_up_fn) = catch_up
    {
        catch_up_fn().await?;
        reader = slot.load_full().ok_or_else(|| {
            ExplorerError::upstream_unreachable(
                "canonical reader became unavailable after catch-up",
            )
        })?;
    }
    Ok(Arc::clone(&*reader))
}

async fn load_rocksdb_locked_reader(
    secondary: SharedCanonicalSecondary,
    at_epoch_id: Option<u64>,
) -> Result<Arc<dyn CanonicalReader>, Status> {
    tokio::task::spawn_blocking(move || {
        let guard = secondary.read();
        if !guard.has_admitted_view() {
            return Err(ExplorerError::unsatisfied_precondition(
                "canonical secondary has no admitted READY view",
            )
            .into());
        }
        let locked = RocksDbLockedCanonicalReader::from_guard_for_epoch(
            Arc::clone(&secondary),
            &guard,
            at_epoch_id.map(ChainEpochId::new),
        )
        .map_err(internal_storage_error)?;
        drop(guard);
        Ok::<Arc<dyn CanonicalReader>, Status>(Arc::new(locked))
    })
    .await
    .map_err(|error| ExplorerError::internal(format!("canonical read task failed: {error}")))?
}

async fn resolve_pinned_epoch_on_reader(
    reader: &dyn CanonicalReader,
    at_epoch_id: Option<u64>,
) -> Result<ChainEpoch, Status> {
    let current_epoch = reader.chain_epoch();
    let Some(requested_id) = at_epoch_id else {
        return Ok(current_epoch);
    };
    if requested_id == current_epoch.id.value() {
        return Ok(current_epoch);
    }
    if requested_id > current_epoch.id.value() {
        return Err(ExplorerError::unsatisfied_precondition(format!(
            "requested chain epoch {requested_id} is not yet visible (visible epoch {})",
            current_epoch.id.value(),
        ))
        .into());
    }
    let pinned_epoch = reader
        .chain_epoch_at(ChainEpochId::new(requested_id))
        .await
        .map_err(internal_storage_error)?
        .ok_or_else(|| {
            ExplorerError::unsatisfied_precondition(format!(
                "requested chain epoch {requested_id} is no longer retained",
            ))
        })?;
    if pinned_epoch.visible_tip_height == BlockHeight::new(0) {
        return Ok(pinned_epoch);
    }
    let tip_matches = reader
        .block_header_at(pinned_epoch.visible_tip_height)
        .await
        .map_err(internal_storage_error)?
        .is_some_and(|header| header.block_hash == pinned_epoch.visible_tip_hash);
    if !tip_matches {
        return Err(ExplorerError::unsatisfied_precondition(format!(
            "requested chain epoch {requested_id} was superseded by a canonical reorg",
        ))
        .into());
    }
    Ok(pinned_epoch)
}

/// Fails a handler when the explorer binary or test adapter was built without
/// a canonical store source.
pub(crate) fn canonical_store_not_configured(method: &'static str) -> Status {
    ExplorerError::dependency_not_configured(format!(
        "{method} requires canonical-store reads, which are not configured on this explorer",
    ))
    .into()
}

/// Converts an engine-neutral [`StorageReadError`] into a boundary `Status`.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "StorageReadError is non-exhaustive; all non-client/non-invalidation errors map to internal"
)]
pub(crate) fn internal_storage_error(error: StorageReadError) -> Status {
    match error {
        StorageReadError::InvalidRequest { reason } => {
            ExplorerError::invalid_request(reason).into()
        }
        StorageReadError::ReaderInvalidated { .. } => ExplorerError::unsatisfied_precondition(
            "canonical epoch was superseded by a concurrent reorg",
        )
        .into(),
        _ => ExplorerError::internal(format!("canonical store read failed: {error}")).into(),
    }
}

/// Validates that a materialized `BlockSummaryRecord` agrees on height, hash,
/// and block time with the canonical `BlockHeaderArtifact` and sets
/// epoch-bound request-time fields.
pub(crate) fn join_block_summary_with_header(
    payload: &[u8],
    header: &BlockHeaderArtifact,
    visible_tip_height: u32,
) -> Result<Option<BlockSummary>, Status> {
    let record = BlockSummaryRecord::decode(payload).map_err(|error| {
        ExplorerError::internal(format!("BlockSummaryRecord decode failed: {error}"))
    })?;
    let Some(mut summary) = record.summary else {
        return Err(ExplorerError::internal("BlockSummaryRecord.summary missing").into());
    };
    let summary_hash = decode_rpc_block_hash_hex(&summary.block_hash)
        .map_err(|error| ExplorerError::internal(error.to_string()))?;
    if summary.block_height != header.height.value()
        || summary_hash != header.block_hash
        || summary.block_time_unix_seconds != header.block_time
    {
        return Ok(None);
    }
    summary.confirmations = visible_tip_height
        .saturating_sub(summary.block_height)
        .saturating_add(1);
    summary.is_canonical = summary.block_height <= visible_tip_height;
    Ok(Some(summary))
}

/// Builds a wire `CoinbaseTransactionSummary` from canonical replay facts.
pub(crate) fn encode_coinbase_summary(
    facts: &CanonicalBlockFacts,
) -> Result<Option<CoinbaseTransactionSummary>, Status> {
    let Some(coinbase) = facts.transactions.first() else {
        return Ok(None);
    };
    if !coinbase.public_facts.is_coinbase {
        return Err(ExplorerError::internal(
            "canonical block replay transaction[0] is not coinbase",
        )
        .into());
    }
    // Post-quantum outputs have no script; `post_quantum_outputs` lists them.
    let transparent_outputs = coinbase
        .transparent_outputs
        .iter()
        .filter_map(|output| {
            Some(chain::TransparentOutput {
                value_zat: output.value_zat,
                script_pub_key: output.script_pub_key()?.to_vec(),
            })
        })
        .collect();
    let has_shielded_outputs = (coinbase.public_facts.version.is_supported()
        && coinbase.public_facts.unsupported_sections.is_empty())
    .then_some(coinbase.public_facts.counts.has_shielded_output());
    Ok(Some(CoinbaseTransactionSummary {
        transaction_id: encode_rpc_transaction_id_hex(coinbase.public_facts.transaction_id),
        transparent_outputs,
        has_shielded_outputs,
        post_quantum_outputs: encode_post_quantum_outputs(
            coinbase.public_facts.transaction_id,
            &coinbase.transparent_outputs,
            &HashMap::new(),
        ),
    }))
}

/// Builds a `DisplacedBlockCanonicalCounterpart` from canonical replay facts.
pub(crate) fn encode_canonical_counterpart(
    facts: &CanonicalBlockFacts,
) -> Result<DisplacedBlockCanonicalCounterpart, Status> {
    let coinbase = facts.transactions.first().ok_or_else(|| {
        ExplorerError::internal("canonical block replay has no coinbase transaction")
    })?;
    if !coinbase.public_facts.is_coinbase {
        return Err(ExplorerError::internal(
            "canonical block replay transaction[0] is not coinbase",
        )
        .into());
    }
    let transaction_count = u32::try_from(facts.transactions.len())
        .map_err(|_| ExplorerError::internal("canonical block transaction count exceeds u32"))?;
    Ok(DisplacedBlockCanonicalCounterpart {
        block_height: facts.block_header.height.value(),
        block_hash: encode_rpc_block_hash_hex(facts.block_header.block_hash),
        previous_block_hash: encode_rpc_block_hash_hex(facts.block_header.parent_hash),
        block_time_unix_seconds: facts.block_header.block_time,
        total_size_bytes: facts.block_header.block_size_bytes,
        difficulty_bits: facts.block_header.bits,
        transaction_count,
        coinbase_outputs: encode_displaced_script_coinbase_outputs(&coinbase.transparent_outputs),
        post_quantum_coinbase_outputs: encode_displaced_post_quantum_coinbase_outputs(
            &coinbase.transparent_outputs,
        ),
    })
}

/// Encodes the script outputs among a coinbase's `outputs` for a displaced
/// block or its canonical counterpart.
pub(super) fn encode_displaced_script_coinbase_outputs(
    outputs: &[TransparentOutputFact],
) -> Vec<DisplacedBlockCoinbaseOutput> {
    outputs
        .iter()
        .filter_map(|output| {
            Some(DisplacedBlockCoinbaseOutput {
                output_index: output.output_index,
                value_zat: output.value_zat,
                script_pub_key: output.script_pub_key()?.to_vec(),
            })
        })
        .collect()
}

/// Encodes domain `TransactionIntrinsicValueBalances` into its protobuf shape.
pub(crate) const fn encode_intrinsic_value_balances(
    balances: TransactionIntrinsicValueBalances,
) -> WireIntrinsicValueBalances {
    WireIntrinsicValueBalances {
        sprout_zat: balances.sprout_zat,
        sapling_zat: balances.sapling_zat,
        orchard_zat: balances.orchard_zat,
        ironwood_zat: balances.ironwood_zat,
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;
    use tokio_stream::StreamExt as _;
    use zinder_core::{BlockHeight, Network, TransactionId};
    use zinder_store::{
        CanonicalReorgPolicy, CanonicalStoreRequirements, RocksDbCanonicalSecondary,
        RocksDbCanonicalStore, RocksDbResourceBudget,
    };
    use zinder_testkit::{
        CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
        sample_regtest_upgrade_activations,
    };

    use super::*;

    fn post_quantum_coinbase_block() -> CanonicalBlockFacts {
        let transaction_id = TransactionId::from_bytes([0x81; 32]);
        let script_pub_key = vec![0x51];
        CanonicalBlockFacts {
            block_header: zinder_core::BlockHeaderArtifact::new(
                BlockHeight::new(110),
                zinder_core::BlockHash::from_bytes([0x11; 32]),
                zinder_core::BlockHash::from_bytes([0x10; 32]),
                [0; 32],
                [0; 32],
                0,
                0,
                [0; 32],
                4,
                0,
            ),
            serialized_bytes_digest:
                zinder_canonical_facts::SerializedBytesDigest::from_serialized_bytes(&[]),
            transactions: vec![zinder_canonical_facts::CanonicalTransactionFacts {
                public_facts: zinder_core::TransactionPublicFacts {
                    is_coinbase: true,
                    ..zinder_testkit::synthetic_transaction_public_facts(transaction_id, 0)
                },
                serialized_bytes_digest:
                    zinder_canonical_facts::SerializedBytesDigest::from_serialized_bytes(&[]),
                intrinsic_value_balances: zinder_core::TransactionIntrinsicValueBalances::default(),
                transparent_inputs: Vec::new(),
                transparent_outputs: vec![
                    zinder_core::TransparentOutputFact::post_quantum(0, 9_000, 1, 1, [0x5a; 32]),
                    zinder_core::TransparentOutputFact::script(1, 1_000, script_pub_key),
                ],
                post_quantum_inputs: Vec::new(),
                lockbox_deposits: Vec::new(),
            }],
        }
    }

    #[test]
    fn post_quantum_coinbase_outputs_are_listed_apart_from_script_outputs()
    -> Result<(), Box<dyn std::error::Error>> {
        let block = post_quantum_coinbase_block();

        let summary = encode_coinbase_summary(&block)?.ok_or("the block has a coinbase")?;
        assert_eq!(
            summary
                .transparent_outputs
                .iter()
                .map(|output| (output.value_zat, output.script_pub_key.clone()))
                .collect::<Vec<_>>(),
            [(1_000, vec![0x51])]
        );
        assert_eq!(
            summary
                .post_quantum_outputs
                .iter()
                .map(|output| (output.output_index, output.value_zat))
                .collect::<Vec<_>>(),
            [(0, 9_000)]
        );
        let counterpart = encode_canonical_counterpart(&block)?;
        assert_eq!(
            counterpart
                .coinbase_outputs
                .iter()
                .map(|output| output.output_index)
                .collect::<Vec<_>>(),
            [1]
        );
        assert_eq!(
            counterpart.post_quantum_coinbase_outputs,
            [
                zinder_proto::v1::explorer::DisplacedBlockPostQuantumCoinbaseOutput {
                    output_index: 0,
                    value_zat: 9_000,
                    lock: Some(zinder_proto::wire::post_quantum_lock_message(
                        1,
                        1,
                        &[0x5a; 32]
                    )),
                }
            ]
        );
        Ok(())
    }

    fn chain_with_coinbase_at_tip(base: ChainFixture, tx_byte: u8) -> Result<ChainFixture, String> {
        let height = base.tip_height().ok_or("missing tip height")?;
        let hash = base.tip_hash().ok_or("missing tip hash")?;
        Ok(base.with_transaction_rows(FixtureTransactionRows::coinbase(
            TransactionId::from_bytes([tx_byte; 32]),
            height,
            hash,
            b"cb".to_vec(),
        )))
    }

    #[tokio::test]
    async fn failed_catch_up_across_reorg_invalidates_readers_and_refuses_reads()
    -> Result<(), Box<dyn std::error::Error>> {
        let h1 = chain_with_coinbase_at_tip(
            ChainFixture::new(Network::ZcashRegtest).extend_blocks(1),
            0x11,
        )?;
        let chain = chain_with_coinbase_at_tip(h1.extend_blocks(1), 0x22)?;
        let activations = sample_regtest_upgrade_activations();
        let mut fixture = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(1)),
            &activations,
        )?;
        let secondary_dir = tempdir()?;
        let secondary = RocksDbCanonicalSecondary::open_ready(
            fixture.canonical_primary_path(),
            secondary_dir.path(),
            &activations,
            CanonicalStoreRequirements::for_blob_retention(chain.raw_blob_retention()),
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let shared = Arc::new(RwLock::new(secondary));
        let source = ExplorerCanonicalSource::from_rocksdb_secondary(Arc::clone(&shared));
        let (locked_reader, _) = source.resolve_pinned_reader(None).await?;

        let fork_chain =
            chain_with_coinbase_at_tip(chain.fork_at(BlockHeight::new(2))?.extend_blocks(1), 0x33)?;
        fixture.replace_live_blocks(&fork_chain, BlockHeight::new(2))?;
        drop(fixture.take_canonical_primary()?);
        let _raised_primary = RocksDbCanonicalStore::open_ready_with_network_upgrade_schedule(
            fixture.canonical_primary_path(),
            &activations,
            chain.raw_blob_retention(),
            CanonicalReorgPolicy::new(200)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;

        assert!(shared.write().try_catch_up().is_err());
        assert!(!shared.read().has_admitted_view());
        assert!(source.try_snapshot_bounds_and_epoch().is_none());
        assert!(source.has_local_network_upgrade_schedule().await.is_err());
        assert!(matches!(
            locked_reader.block_header_at(BlockHeight::new(2)).await,
            Err(StorageReadError::ReaderInvalidated { .. })
        ));
        let mut stream =
            locked_reader.stream_block_replay_facts_at_heights(vec![BlockHeight::new(1)]);
        assert!(matches!(
            stream.next().await,
            Some(Err(StorageReadError::ReaderInvalidated { .. }))
        ));
        assert!(source.resolve_pinned_reader(None).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn future_at_epoch_id_never_triggers_try_catch_up()
    -> Result<(), Box<dyn std::error::Error>> {
        let h1 = chain_with_coinbase_at_tip(
            ChainFixture::new(Network::ZcashRegtest).extend_blocks(1),
            0x11,
        )?;
        let h2 = chain_with_coinbase_at_tip(h1.extend_blocks(1), 0x22)?;
        let activations = sample_regtest_upgrade_activations();
        let mut fixture = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&h2).with_settled_tip(BlockHeight::new(1)),
            &activations,
        )?;
        let secondary_dir = tempdir()?;
        let secondary = RocksDbCanonicalSecondary::open_ready(
            fixture.canonical_primary_path(),
            secondary_dir.path(),
            &activations,
            CanonicalStoreRequirements::for_blob_retention(h2.raw_blob_retention()),
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let initial_epoch = secondary.chain_epoch()?;
        let shared = Arc::new(RwLock::new(secondary));
        let source = ExplorerCanonicalSource::from_rocksdb_secondary(Arc::clone(&shared));

        // Advance the primary to a newer epoch that try_catch_up() would expose.
        let h3 = chain_with_coinbase_at_tip(h2.extend_blocks(1), 0x33)?;
        fixture.append_live_block(&h3)?;
        let future_epoch_id = initial_epoch.id.value() + 1;

        // Hold a shared read guard on a helper thread across all three read paths:
        // any attempt to acquire an exclusive write guard for try_catch_up() would
        // deadlock.
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let reader_thread = std::thread::spawn({
            let shared = Arc::clone(&shared);
            move || {
                let _held_read = shared.read();
                let _ = locked_tx.send(());
                let _ = release_rx.recv();
            }
        });
        locked_rx.recv()?;

        let Err(err) = source.resolve_pinned_reader(Some(future_epoch_id)).await else {
            let _ = release_tx.send(());
            let _ = reader_thread.join();
            return Err("future epoch must fail without triggering catch-up".into());
        };
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(
            err.message().contains("not yet visible"),
            "unexpected status message: {}",
            err.message()
        );
        assert!(
            source
                .try_resolve_pinned_reader(future_epoch_id)
                .await?
                .is_none()
        );
        let future_epoch = ChainEpoch {
            id: ChainEpochId::new(future_epoch_id),
            ..initial_epoch
        };
        assert!(source.coverage_at(&future_epoch).await.is_none());
        let _ = release_tx.send(());
        let _ = reader_thread.join();
        assert_eq!(shared.read().chain_epoch()?.id, initial_epoch.id);

        // Background catch-up still advances the secondary normally.
        shared.write().try_catch_up()?;
        let (_, resolved) = source.resolve_pinned_reader(Some(future_epoch_id)).await?;
        assert_eq!(resolved.id.value(), future_epoch_id);
        Ok(())
    }
}
