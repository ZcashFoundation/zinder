//! Direct in-process single-host serving readers and epoch publisher.
//!
//! Used by single-process `zinder serve` (`light-wallet` and `wallet` presets)
//! so listeners read directly from the single canonical and optional wallet
//! primary `RocksDB` instances through bounded short-lived snapshots and direct
//! `tokio::sync::watch` / `ArcSwap` publication, opening zero secondary
//! `RocksDB` instances.

use std::{
    num::{NonZeroU16, NonZeroU32},
    sync::{Arc, atomic::AtomicBool},
};

use async_trait::async_trait;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use zinder_canonical_facts::{
    BlockSpentOutputValues, BlockSpentOutputsWithinBudget, CanonicalBlockFacts,
};
use zinder_core::{
    BlockBlobArtifact, BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight,
    BlockHeightRange, BlockId, BlockSelector, CanonicalHistoryBounds, ChainEpoch, ChainEpochId,
    CompactBlock, DisplacedBlock, DisplacedBlockArchiveCoverage, FinalNoteCommitmentRoot, Network,
    NetworkUpgradeActivations, SubtreeRootArtifact, SubtreeRootRange, TransactionId,
    TransactionLocation, TransparentLockHash, TransparentOutPoint, TransparentOutpointSpendStatus,
};
use zinder_store::{
    BlockHashLookup, BoundedIoExecutor, CanonicalActivationSchedule, CanonicalEventFence,
    CanonicalPrimaryShare, CanonicalStoreError, ChainEventEnvelope, ChainEventHistoryRequest,
    ChainEventStreamFamily, ChainEventStreamResume, ChainEventsResumePoint,
    CompactBlockSpliceSelection, DisplacedBlockCursor, DisplacedBlockSummaryPage,
    DisplacedFinalRootPage, DisplacedRootCursor, EncodedCompactBlockRange,
    EncodedCompactBlockRangeRequest, EventStreamStartPosition, HeightOrder, RawBlobRetention,
    RocksDbCanonicalPrimarySnapshot, ServedTreeState, StreamCursorTokenV1, TreeStateLookup,
    TreeStateReplay, TreeStateReplayOutcome,
};
use zinder_wallet_projection::{
    WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletProjectionReadyEvidence,
};
use zinder_wallet_rocksdb::{RocksDbWalletError, RocksDbWalletPrimarySnapshot, WalletPrimaryShare};

use crate::{
    CanonicalReader, CanonicalReplayFactsStream, EncodedCompactBlockLookup, IndexedTransaction,
    SpendStatusReadEnd, StorageReadError, WalletProjectionReader, WalletServingPairSlot,
    WalletServingPairUpdater, WalletServingReadPair, map_canonical_store_error,
    serving_readers::drives_blocking_read,
};

/// A [`CanonicalReader`] backed directly by one immutable epoch snapshot of
/// the single in-process primary `RocksDbCanonicalStore`.
#[derive(Clone)]
pub struct RocksDbCanonicalPrimaryReader {
    snapshot: Arc<RocksDbCanonicalPrimarySnapshot>,
    io_executor: BoundedIoExecutor,
    chain_epoch: ChainEpoch,
}

const MAX_TRANSIENT_APPEND_RETRIES: u32 = 4;

impl RocksDbCanonicalPrimaryReader {
    /// Creates a reader bound to `snapshot` using `io_executor` to bound
    /// concurrent blocking `RocksDB` reads.
    #[must_use]
    pub fn new(snapshot: RocksDbCanonicalPrimarySnapshot, io_executor: BoundedIoExecutor) -> Self {
        let chain_epoch = snapshot.chain_epoch();
        Self {
            snapshot: Arc::new(snapshot),
            io_executor,
            chain_epoch,
        }
    }

    /// Returns the underlying primary snapshot handle.
    #[must_use]
    pub fn snapshot(&self) -> &RocksDbCanonicalPrimarySnapshot {
        &self.snapshot
    }

    /// Reads where the served chain mines `transaction_id`, answering `None`
    /// only for a proven absence.
    pub async fn mined_transaction_location(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<TransactionLocation>, StorageReadError> {
        self.read(move |snapshot| snapshot.transaction_location_or_proven_absence(transaction_id))
            .await
    }

    async fn read<Output>(
        &self,
        operation: impl Fn(&RocksDbCanonicalPrimarySnapshot) -> Result<Output, CanonicalStoreError>
        + Send
        + 'static,
    ) -> Result<Output, StorageReadError>
    where
        Output: Send + 'static,
    {
        let snapshot = Arc::clone(&self.snapshot);
        let run = move |snapshot: &RocksDbCanonicalPrimarySnapshot| {
            let mut attempt = 0_u32;
            loop {
                match operation(snapshot) {
                    Ok(output) => return Ok(output),
                    Err(CanonicalStoreError::ReaderInvalidated { .. })
                        if attempt < MAX_TRANSIENT_APPEND_RETRIES
                            && !snapshot.share().publication().is_poisoned() =>
                    {
                        attempt = attempt.saturating_add(1);
                        std::thread::yield_now();
                    }
                    Err(error) => return Err(map_canonical_store_error(error)),
                }
            }
        };
        if drives_blocking_read() {
            return run(&snapshot);
        }
        self.io_executor
            .run_blocking(move || run(&snapshot))
            .await
            .unwrap_or_else(|join_error| {
                Err(StorageReadError::ReadTaskFailed {
                    reason: join_error.to_string(),
                })
            })
    }
}

#[async_trait]
impl CanonicalReader for RocksDbCanonicalPrimaryReader {
    fn network(&self) -> Network {
        self.snapshot.network()
    }

    fn network_upgrade_schedule(&self) -> Option<&CanonicalActivationSchedule> {
        self.snapshot.network_upgrade_schedule()
    }

    fn raw_blob_retention(&self) -> RawBlobRetention {
        self.snapshot.raw_blob_retention()
    }

    fn reorg_window_blocks(&self) -> Option<u32> {
        Some(self.snapshot.reorg_policy().reorg_window_blocks())
    }

    fn history_read_mode(&self) -> Option<crate::HistoryReadMode> {
        self.snapshot
            .light_client_proofs()
            .then_some(crate::HistoryReadMode::Blocking)
    }

    fn event_fence(&self) -> CanonicalEventFence {
        self.snapshot.event_fence()
    }

    fn chain_epoch(&self) -> ChainEpoch {
        self.chain_epoch
    }

    fn history_bounds(&self) -> CanonicalHistoryBounds {
        self.snapshot.history_bounds()
    }

    fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
        Some(self.snapshot.history_predecessor_digest())
    }

    fn sealed_tip_at_or_below(&self, height: BlockHeight) -> Option<BlockId> {
        self.snapshot.sealed_tip_at_or_below(height)
    }

    fn oldest_retained_event_sequence(&self) -> u64 {
        self.snapshot.oldest_retained_event_sequence()
    }

    fn stream_token_authenticator(&self) -> Option<zinder_store::StreamTokenAuthenticator> {
        Some(self.snapshot.stream_token_authenticator())
    }

    async fn chain_epoch_at(
        &self,
        epoch_id: ChainEpochId,
    ) -> Result<Option<ChainEpoch>, StorageReadError> {
        let fence_epoch_id = self.chain_epoch.id;
        self.read(move |snapshot| {
            if epoch_id > fence_epoch_id {
                return Ok(None);
            }
            match snapshot.chain_epoch_at(epoch_id) {
                Ok(epoch) => Ok(Some(epoch)),
                Err(CanonicalStoreError::CanonicalEpochNotRetained { .. }) => Ok(None),
                Err(error) => Err(error),
            }
        })
        .await
    }

    async fn block_header_by_hash(
        &self,
        hash: BlockHash,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
        self.read(move |snapshot| match snapshot.block_hash_lookup(hash)? {
            BlockHashLookup::Resolved(block_id) => snapshot.block_header_at(block_id.height),
            BlockHashLookup::NotInBestChain | BlockHashLookup::NotIndexed => Ok(None),
        })
        .await
    }

    async fn consensus_header_by_selector(
        &self,
        selector: BlockSelector,
    ) -> Result<Option<(BlockHeaderArtifact, Vec<u8>)>, StorageReadError> {
        match selector {
            BlockSelector::Height(height) => {
                self.read(move |snapshot| snapshot.consensus_header_at(height))
                    .await
            }
            BlockSelector::Hash(hash) => {
                self.read(move |snapshot| match snapshot.block_hash_lookup(hash)? {
                    BlockHashLookup::Resolved(block_id) => {
                        snapshot.consensus_header_at(block_id.height)
                    }
                    BlockHashLookup::NotInBestChain | BlockHashLookup::NotIndexed => Ok(None),
                })
                .await
            }
            _ => Ok(None),
        }
    }

    async fn history_proof(
        &self,
        plan: &zinder_store::light_client_proofs::HistoryProofPlan,
    ) -> Result<Option<zinder_core::history::HistoryProof>, StorageReadError> {
        let plan = plan.clone();
        self.read(move |snapshot| snapshot.history_proof(&plan))
            .await
    }

    async fn history_leaves(
        &self,
        range: BlockHeightRange,
    ) -> Result<Option<Vec<Vec<u8>>>, StorageReadError> {
        self.read(move |snapshot| snapshot.history_leaves(range))
            .await
    }

    async fn block_header_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
        self.read(move |snapshot| snapshot.block_header_at(height))
            .await
    }

    async fn block_headers_at(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockHeaderArtifact>>, StorageReadError> {
        let heights = heights.to_vec();
        self.read(move |snapshot| snapshot.block_headers_at(&heights))
            .await
    }

    async fn block_hash_lookup(
        &self,
        hash: BlockHash,
    ) -> Result<BlockHashLookup, StorageReadError> {
        self.read(move |snapshot| snapshot.block_hash_lookup(hash))
            .await
    }

    async fn compact_block_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CompactBlock>, StorageReadError> {
        self.read(move |snapshot| snapshot.compact_block_at(height))
            .await
    }

    async fn compact_block_by_hash(
        &self,
        hash: BlockHash,
    ) -> Result<Option<CompactBlock>, StorageReadError> {
        self.read(move |snapshot| snapshot.compact_block_by_hash(hash))
            .await
    }

    async fn encoded_compact_block_at(
        &self,
        height: BlockHeight,
        selection: CompactBlockSpliceSelection,
    ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
        self.read(move |snapshot| {
            Ok(snapshot
                .encoded_compact_block_at(height, selection)?
                .map_or(EncodedCompactBlockLookup::NotFound, |block| {
                    EncodedCompactBlockLookup::Block(block)
                }))
        })
        .await
    }

    async fn encoded_compact_block_by_hash(
        &self,
        hash: BlockHash,
        selection: CompactBlockSpliceSelection,
    ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
        self.read(move |snapshot| {
            Ok(snapshot
                .encoded_compact_block_by_hash(hash, selection)?
                .map_or(EncodedCompactBlockLookup::NotFound, |block| {
                    EncodedCompactBlockLookup::Block(block)
                }))
        })
        .await
    }

    async fn compact_blocks_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        self.read(move |snapshot| snapshot.compact_blocks_in_range(range))
            .await
    }

    async fn compact_blocks_in_range_up_to(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        self.read(move |snapshot| snapshot.compact_blocks_in_range_up_to(range, order, max_bytes))
            .await
    }

    async fn encoded_compact_block_range_up_to(
        &self,
        request: EncodedCompactBlockRangeRequest,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<EncodedCompactBlockRange>, StorageReadError> {
        self.read(move |snapshot| {
            snapshot.encoded_compact_block_range_up_to(request, cancel.as_deref())
        })
        .await
    }

    fn try_read_cached_encoded_compact_block_range(
        &self,
        request: EncodedCompactBlockRangeRequest,
    ) -> Option<Result<EncodedCompactBlockRange, StorageReadError>> {
        self.snapshot
            .try_read_encoded_compact_block_range_without_waiting(request)
            .map(|outcome| outcome.map_err(map_canonical_store_error))
    }

    async fn block_blob_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockBlobArtifact>, StorageReadError> {
        self.read(move |snapshot| snapshot.block_blob_at(height))
            .await
    }

    async fn block_blobs_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<Option<BlockBlobArtifact>>, StorageReadError> {
        self.read(move |snapshot| snapshot.block_blobs_in_range(range))
            .await
    }

    async fn mined_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<IndexedTransaction>, StorageReadError> {
        self.read(move |snapshot| {
            let Some((location, transaction_blob)) =
                snapshot.transaction_location_and_blob_or_proven_absence(transaction_id)?
            else {
                return Ok(None);
            };
            let block_header = snapshot.block_header_at(location.block_height)?;
            Ok(Some(IndexedTransaction {
                location,
                block_header,
                transaction_blob,
            }))
        })
        .await
    }

    async fn mined_transaction_without_body(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<IndexedTransaction>, StorageReadError> {
        self.read(move |snapshot| {
            let Some(location) = snapshot.transaction_location_or_proven_absence(transaction_id)?
            else {
                return Ok(None);
            };
            let block_header = snapshot.block_header_at(location.block_height)?;
            Ok(Some(IndexedTransaction {
                location,
                block_header,
                transaction_blob: None,
            }))
        })
        .await
    }

    async fn mined_transactions(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<IndexedTransaction>>, StorageReadError> {
        let transaction_ids = transaction_ids.to_vec();
        self.read(move |snapshot| {
            let rows = snapshot.transaction_locations_and_blobs(&transaction_ids)?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                match row {
                    Some((location, transaction_blob)) => {
                        let block_header = snapshot.block_header_at(location.block_height)?;
                        out.push(Some(IndexedTransaction {
                            location,
                            block_header,
                            transaction_blob,
                        }));
                    }
                    None => out.push(None),
                }
            }
            Ok(out)
        })
        .await
    }

    async fn tree_state_checkpoint_at_or_before(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, StorageReadError> {
        self.read(move |snapshot| snapshot.tree_state_checkpoint_at_or_before(height))
            .await
    }

    async fn stored_tree_state_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, StorageReadError> {
        self.read(move |snapshot| snapshot.stored_tree_state_at(height))
            .await
    }

    async fn tree_state_lookup(
        &self,
        height: BlockHeight,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<TreeStateLookup>, StorageReadError> {
        let Some(activations) = self
            .snapshot
            .network_upgrade_schedule()
            .map(|s| s.activations().clone())
        else {
            return Err(StorageReadError::AdmissionRefused {
                reason: "canonical reader carries no writer-admitted network-upgrade schedule"
                    .to_owned(),
            });
        };
        self.read(move |snapshot| {
            cancel.as_ref().map_or_else(
                || snapshot.tree_state_lookup(height, &activations),
                |flag| {
                    snapshot.tree_state_lookup_until_cancelled(height, &activations, || {
                        flag.load(std::sync::atomic::Ordering::Acquire)
                    })
                },
            )
        })
        .await
    }

    async fn replay_tree_state(
        &self,
        replay: TreeStateReplay,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<TreeStateReplayOutcome>, StorageReadError> {
        let Some(activations) = self
            .snapshot
            .network_upgrade_schedule()
            .map(|s| s.activations().clone())
        else {
            return Err(StorageReadError::AdmissionRefused {
                reason: "canonical reader carries no writer-admitted network-upgrade schedule"
                    .to_owned(),
            });
        };
        self.read(move |snapshot| {
            cancel.as_ref().map_or_else(
                || snapshot.replay_tree_state(&replay, &activations),
                |flag| {
                    snapshot.replay_tree_state_until_cancelled(&replay, &activations, || {
                        flag.load(std::sync::atomic::Ordering::Acquire)
                    })
                },
            )
        })
        .await
    }

    async fn subtree_roots(
        &self,
        range: SubtreeRootRange,
    ) -> Result<Vec<SubtreeRootArtifact>, StorageReadError> {
        self.read(move |snapshot| snapshot.subtree_roots(range))
            .await
    }

    async fn transaction_locations(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, StorageReadError> {
        let transaction_ids = transaction_ids.to_vec();
        self.read(move |snapshot| snapshot.transaction_locations(&transaction_ids))
            .await
    }

    async fn block_replay_facts_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CanonicalBlockFacts>, StorageReadError> {
        self.read(move |snapshot| snapshot.block_replay_facts_at(height))
            .await
    }

    fn stream_block_replay_facts_at_heights(
        &self,
        heights: Vec<BlockHeight>,
    ) -> CanonicalReplayFactsStream<'_> {
        let reader = self.clone();
        Box::pin(futures_util::stream::unfold(
            (reader, heights.into_iter()),
            |(reader, mut iter)| async move {
                let height = iter.next()?;
                let entry = reader
                    .block_replay_facts_at(height)
                    .await
                    .map(|facts| (height, facts));
                Some((entry, (reader, iter)))
            },
        ))
    }

    async fn block_spent_outputs_within_budget(
        &self,
        height: BlockHeight,
        max_bytes: u64,
    ) -> Result<Option<BlockSpentOutputsWithinBudget>, StorageReadError> {
        self.read(move |snapshot| snapshot.block_spent_outputs_within_budget(height, max_bytes))
            .await
    }

    async fn block_spent_output_values_at_heights(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockSpentOutputValues>>, StorageReadError> {
        let heights = heights.to_vec();
        self.read(move |snapshot| snapshot.block_spent_output_values_at_heights(&heights))
            .await
    }

    async fn stored_final_note_commitment_roots_in_range(
        &self,
        range: BlockHeightRange,
        activations: &NetworkUpgradeActivations,
    ) -> Result<Option<Vec<Option<BlockFinalNoteCommitmentRoots>>>, StorageReadError> {
        let activations = activations.clone();
        self.read(move |snapshot| {
            snapshot
                .stored_final_note_commitment_roots_in_range(range, &activations)
                .map(Some)
        })
        .await
    }

    async fn displaced_block_summary_page(
        &self,
        after: Option<DisplacedBlockCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedBlockSummaryPage, StorageReadError> {
        self.read(move |snapshot| snapshot.displaced_block_summary_page(after.as_ref(), limit))
            .await
    }

    async fn displaced_block_count(&self) -> Result<u64, StorageReadError> {
        self.read(RocksDbCanonicalPrimarySnapshot::displaced_block_count)
            .await
    }

    async fn displaced_block_archive_coverage(
        &self,
    ) -> Result<Option<DisplacedBlockArchiveCoverage>, StorageReadError> {
        self.read(RocksDbCanonicalPrimarySnapshot::displaced_block_archive_coverage)
            .await
    }

    async fn displaced_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<DisplacedBlock>, StorageReadError> {
        self.read(move |snapshot| snapshot.displaced_block_by_hash(block_hash))
            .await
    }

    async fn search_displaced_final_note_commitment_roots_page(
        &self,
        root: FinalNoteCommitmentRoot,
        after: Option<DisplacedRootCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedFinalRootPage, StorageReadError> {
        self.read(move |snapshot| {
            snapshot.search_displaced_final_note_commitment_roots_page(root, after.as_ref(), limit)
        })
        .await
    }

    async fn wallet_chain_event_history(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
        family: ChainEventStreamFamily,
        max_events: NonZeroU32,
    ) -> Result<Vec<ChainEventEnvelope>, StorageReadError> {
        self.read(move |snapshot| {
            snapshot.wallet_chain_event_history(ChainEventHistoryRequest::new_for_family(
                from_cursor.as_ref(),
                family,
                max_events,
            ))
        })
        .await
    }

    async fn resolve_wallet_chain_event_stream_start(
        &self,
        start: EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, StorageReadError> {
        self.read(move |snapshot| {
            snapshot.resolve_wallet_chain_event_stream_start(&start, requested_family)
        })
        .await
    }

    async fn wallet_chain_event_resume_point(
        &self,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventsResumePoint, StorageReadError> {
        self.read(move |snapshot| snapshot.wallet_chain_event_resume_point(family))
            .await
    }
}

/// A [`WalletProjectionReader`] backed directly by one immutable epoch snapshot
/// of the single in-process primary `RocksDbWalletStore`.
#[derive(Clone)]
pub struct RocksDbWalletPrimaryReader {
    snapshot: Arc<RocksDbWalletPrimarySnapshot>,
    io_executor: BoundedIoExecutor,
}

impl RocksDbWalletPrimaryReader {
    /// Creates a wallet reader bound to `snapshot` using `io_executor`.
    #[must_use]
    pub fn new(snapshot: RocksDbWalletPrimarySnapshot, io_executor: BoundedIoExecutor) -> Self {
        Self {
            snapshot: Arc::new(snapshot),
            io_executor,
        }
    }

    async fn read<Output>(
        &self,
        operation: impl FnOnce(&RocksDbWalletPrimarySnapshot) -> Result<Output, RocksDbWalletError>
        + Send
        + 'static,
    ) -> Result<Output, StorageReadError>
    where
        Output: Send + 'static,
    {
        let snapshot = Arc::clone(&self.snapshot);
        if drives_blocking_read() {
            return operation(&snapshot).map_err(map_wallet_primary_error);
        }
        self.io_executor
            .run_blocking(move || operation(&snapshot).map_err(map_wallet_primary_error))
            .await
            .unwrap_or_else(|join_error| {
                Err(StorageReadError::ReadTaskFailed {
                    reason: join_error.to_string(),
                })
            })
    }
}

fn map_wallet_primary_error(error: RocksDbWalletError) -> StorageReadError {
    if error.is_missing_table_file()
        || matches!(
            error,
            RocksDbWalletError::ReaderInvalidated { .. }
                | RocksDbWalletError::SnapshotExpired { .. }
        )
    {
        StorageReadError::ReaderInvalidated {
            source: Box::new(error),
        }
    } else {
        StorageReadError::Unavailable {
            source: Box::new(error),
        }
    }
}

#[async_trait]
impl WalletProjectionReader for RocksDbWalletPrimaryReader {
    fn network(&self) -> Network {
        self.snapshot.network()
    }

    fn ready_evidence(&self) -> &WalletProjectionReadyEvidence {
        self.snapshot.ready_evidence()
    }

    fn serves_post_quantum_addresses(&self) -> bool {
        true
    }

    async fn address_unspent_outputs_page_from_height(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, StorageReadError> {
        self.read(move |snapshot| {
            snapshot.address_unspent_outputs_page_from_height(
                lock_hash,
                start_height,
                after,
                page_size,
            )
        })
        .await
    }

    async fn address_transaction_history_range_page(
        &self,
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, StorageReadError> {
        self.read(move |snapshot| {
            snapshot.address_transaction_history_range_page(
                lock_hash,
                height_range,
                after,
                page_size,
            )
        })
        .await
    }

    async fn total_address_balance(
        &self,
        addresses: Vec<TransparentLockHash>,
    ) -> Result<u64, StorageReadError> {
        self.read(move |snapshot| {
            Ok(snapshot
                .address_balances(&addresses)?
                .into_iter()
                .fold(0_u64, u64::saturating_add))
        })
        .await
    }

    async fn outpoint_spend_statuses(
        &self,
        outpoints: Vec<TransparentOutPoint>,
        end: SpendStatusReadEnd,
    ) -> Result<Vec<TransparentOutpointSpendStatus>, StorageReadError> {
        self.read(move |snapshot| {
            snapshot.outpoint_spend_statuses(&outpoints, end == SpendStatusReadEnd::FirstNotFound)
        })
        .await
    }
}

/// Publishes converged single-process [`WalletServingReadPair`] generations
/// directly from `tokio::sync::watch` notifications on the canonical and
/// optional wallet primary shares.
///
/// Keeps the last coherent pair admitted across ordinary canonical appends
/// while lag remains within `staleness_ceiling`. Withdraws readiness to
/// `ReplicaLagging` if the active pair is invalidated by a reorg, no coherent
/// pair has been published yet, or lag persists past `staleness_ceiling`.
/// Propagates hard admission and publish errors to `SupervisedRuntime`.
#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "explicit arguments avoid a single-use wrapper struct at the single-process composition root"
)]
pub async fn run_in_process_pair_publisher(
    canonical: CanonicalPrimaryShare,
    wallet: Option<WalletPrimaryShare>,
    updater: WalletServingPairUpdater,
    io_executor: BoundedIoExecutor,
    staleness_ceiling: std::time::Duration,
    tip_wake: watch::Sender<u64>,
    serving_readiness: crate::WalletServingReadiness,
    cancel: CancellationToken,
) -> Result<(), crate::QueryError> {
    let mut canonical_rx = canonical.subscribe();
    let mut wallet_rx = wallet.as_ref().map(WalletPrimaryShare::subscribe);
    let mut last_published: Option<(BlockId, u64)> = None;
    let mut stale_since: Option<tokio::time::Instant> = None;

    loop {
        if let Some(pair) = try_build_in_process_pair(&canonical, wallet.as_ref(), &io_executor)? {
            let epoch = pair.chain_epoch();
            let epoch_id = epoch.id.value();
            let tip_height = epoch.visible_tip_height;
            let tip_hash = epoch.visible_tip_hash;
            let event_seq = pair.canonical_fence().chain_event_sequence();
            updater.publish(Arc::new(pair)).map_err(|error| {
                crate::QueryError::WalletProjectionRead {
                    source: Box::new(std::io::Error::other(error.to_string())),
                }
            })?;
            last_published = Some((BlockId::new(tip_height, tip_hash), event_seq));
            stale_since = None;
            serving_readiness.publish_in_process_pair_state(zinder_runtime::ReadinessState::ready(
                Some(tip_height.value()),
            ));
            tip_wake.send_replace(epoch_id);
        } else {
            let canonical_epoch = canonical.current_epoch();
            let canonical_tip = canonical_epoch.chain_epoch.visible_tip_height.value();
            let lag_epochs = wallet.as_ref().map_or(0, |wallet_share| {
                canonical_epoch
                    .chain_epoch
                    .id
                    .value()
                    .saturating_sub(
                        wallet_share
                            .current_epoch()
                            .ready_evidence
                            .source_position
                            .chain_epoch_id
                            .value(),
                    )
                    .max(1)
            });
            let reorg_displaced = last_published.is_some_and(|(last_tip, last_seq)| {
                let snap = canonical.current_snapshot();
                let header_mismatch = snap
                    .block_header_at(last_tip.height)
                    .ok()
                    .flatten()
                    .is_none_or(|header| header.block_hash != last_tip.hash);
                let saw_reorg = snap
                    .canonical_event_history(zinder_store::CanonicalEventHistoryRequest::new(
                        None,
                        NonZeroU32::MIN.saturating_add(63),
                    ))
                    .is_ok_and(|events| {
                        events.into_iter().any(|event| {
                            event.resulting_fence().chain_event_sequence() > last_seq
                                && event.reverted_range().is_some()
                        })
                    });
                header_mismatch || saw_reorg
            });
            let started = *stale_since.get_or_insert_with(tokio::time::Instant::now);
            let expired = started.elapsed() >= staleness_ceiling;
            if let Some((last_tip, _)) = last_published
                && !reorg_displaced
                && !expired
            {
                serving_readiness.publish_in_process_pair_state(
                    zinder_runtime::ReadinessState::ready_with_target(
                        Some(last_tip.height.value()),
                        Some(canonical_tip),
                    ),
                );
            } else {
                serving_readiness.publish_in_process_pair_state(
                    zinder_runtime::ReadinessState::replica_lagging(
                        lag_epochs,
                        Some(canonical_tip),
                    ),
                );
            }
        }
        let stale_deadline = stale_since.map(|started| started + staleness_ceiling);
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(()),
            () = updater.invalidated_pair_reported() => {}
            () = async {
                match stale_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => {}
            changed = canonical_rx.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
            }
            changed = async {
                match wallet_rx.as_mut() {
                    Some(rx) => rx.changed().await,
                    None => std::future::pending().await,
                }
            } => {
                if changed.is_err() {
                    return Ok(());
                }
            }
        }
    }
}

fn try_build_in_process_pair(
    canonical: &CanonicalPrimaryShare,
    wallet: Option<&WalletPrimaryShare>,
    io_executor: &BoundedIoExecutor,
) -> Result<Option<WalletServingReadPair>, crate::QueryError> {
    let canonical_reader: Arc<dyn CanonicalReader> = Arc::new(RocksDbCanonicalPrimaryReader::new(
        canonical.current_snapshot(),
        io_executor.clone(),
    ));
    match wallet {
        Some(wallet_share) => {
            let wallet_reader: Arc<dyn WalletProjectionReader> =
                Arc::new(RocksDbWalletPrimaryReader::new(
                    wallet_share.current_snapshot(),
                    io_executor.clone(),
                ));
            match WalletServingReadPair::try_new(canonical_reader, wallet_reader) {
                Ok(pair) => Ok(Some(pair)),
                Err(crate::WalletServingAdmissionError::WalletSourceMismatch { .. }) => Ok(None),
                Err(other) => Err(crate::wallet_serving_pair::pair_admission_query_error(
                    &other,
                )),
            }
        }
        None => WalletServingReadPair::canonical_only(canonical_reader).map(Some),
    }
}

/// Builds the initial [`WalletServingPairSlot`] and [`WalletServingPairUpdater`]
/// directly from in-process primary shares with zero secondary `RocksDB` opens.
pub fn initial_in_process_pair_slot(
    canonical: &CanonicalPrimaryShare,
    wallet: Option<&WalletPrimaryShare>,
    io_executor: &BoundedIoExecutor,
    epoch_pin_retention: crate::EpochPinRetention,
) -> Result<(WalletServingPairSlot, WalletServingPairUpdater), crate::QueryError> {
    let canonical_reader: Arc<dyn CanonicalReader> = Arc::new(RocksDbCanonicalPrimaryReader::new(
        canonical.current_snapshot(),
        io_executor.clone(),
    ));
    let pair = match wallet {
        Some(wallet_share) => {
            let wallet_reader: Arc<dyn WalletProjectionReader> =
                Arc::new(RocksDbWalletPrimaryReader::new(
                    wallet_share.current_snapshot(),
                    io_executor.clone(),
                ));
            WalletServingReadPair::new(canonical_reader, wallet_reader)?
        }
        None => WalletServingReadPair::canonical_only(canonical_reader)?,
    };
    Ok(WalletServingPairSlot::with_updater(
        Arc::new(pair),
        epoch_pin_retention,
    ))
}

/// Waits until `canonical` and optional `wallet` primary shares converge on
/// the same epoch/source identity or `cancel` fires.
///
/// Only `WalletServingAdmissionError::WalletSourceMismatch` is retried; hard
/// admission errors (`NetworkMismatch`, `CanonicalFenceMismatch`, and missing
/// upgrade schedules) fail closed immediately.
pub async fn wait_for_in_process_pair_slot(
    canonical: &CanonicalPrimaryShare,
    wallet: Option<&WalletPrimaryShare>,
    io_executor: &BoundedIoExecutor,
    epoch_pin_retention: crate::EpochPinRetention,
    cancel: &CancellationToken,
) -> Result<Option<(WalletServingPairSlot, WalletServingPairUpdater)>, crate::QueryError> {
    let mut canonical_rx = canonical.subscribe();
    let mut wallet_rx = wallet.map(WalletPrimaryShare::subscribe);
    loop {
        if let Some(pair) = try_build_in_process_pair(canonical, wallet, io_executor)? {
            return Ok(Some(WalletServingPairSlot::with_updater(
                Arc::new(pair),
                epoch_pin_retention,
            )));
        }
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(None),
            changed = canonical_rx.changed() => {
                if changed.is_err() {
                    return Ok(None);
                }
            }
            changed = async {
                match wallet_rx.as_mut() {
                    Some(rx) => rx.changed().await,
                    None => std::future::pending().await,
                }
            } => {
                if changed.is_err() {
                    return Ok(None);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroU32,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use tokio_util::sync::CancellationToken;
    use zinder_canonical_facts::{
        CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
        CanonicalTransactionFacts, SerializedBytesDigest, encode_canonical_block_replay,
    };
    use zinder_core::{
        BlockHash, BlockHeaderArtifact, BlockHeight, BlockId, ChainTipMetadata,
        CommitmentTreeCheckpoint, CommitmentTreeFrontier, CommitmentTreeFrontiers, CompactBlock,
        CompactChainMetadata, LockTime, Network, PrivacyShape, ShieldedProtocol,
        TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
        TransactionPublicFacts, TransactionVersion, UnixTimestampMillis, UnsupportedSection,
    };
    use zinder_runtime::{Readiness, ReadinessState};
    use zinder_store::{
        BoundedIoExecutor, CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalLiveAppend,
        CanonicalReorgPolicy, CanonicalStoreBuildPlan, ChainEventStreamFamily,
        EventStreamStartPosition, RawBlobRetention, RocksDbCanonicalBuilder, RocksDbResourceBudget,
    };
    use zinder_wallet_rocksdb::{RocksDbWalletBuildOptions, build_wallet_from_canonical_primary};

    use super::{
        RocksDbCanonicalPrimaryReader, run_in_process_pair_publisher, wait_for_in_process_pair_slot,
    };
    use crate::{CanonicalReader, EpochPinRetention, StorageReadError};

    fn test_frontiers(height: u32) -> Result<CommitmentTreeFrontiers, Box<dyn std::error::Error>> {
        Ok(CommitmentTreeFrontiers::from_validated_parts(
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Sapling)),
            (height >= 2).then(|| CommitmentTreeFrontier::empty(ShieldedProtocol::Orchard)),
            None,
        )?)
    }

    fn test_block(
        height: u32,
        parent: BlockHash,
        hash: [u8; 32],
    ) -> Result<CanonicalBuildBlock, Box<dyn std::error::Error>> {
        let h = BlockHeight::new(height);
        let bh = BlockHash::from_bytes(hash);
        let block_id = BlockId::new(h, bh);
        let tx = CanonicalTransactionFacts {
            public_facts: TransactionPublicFacts {
                transaction_id: TransactionId::from_bytes(hash),
                auth_digest: None,
                wtxid: None,
                version: TransactionVersion::Unsupported {
                    effective_version: 0,
                    version_group_id: None,
                },
                consensus_branch_id: None,
                lock_time: LockTime::Unlocked,
                expiry_height: None,
                size_bytes: 1,
                counts: TransactionComponentCounts::EMPTY,
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                privacy_shape: PrivacyShape::Unclassified,
                is_coinbase: true,
                unsupported_sections: vec![UnsupportedSection::FutureVersionHeader],
                explicit_fee_zat: None,
                zip233_amount_zat: None,
            },
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&hash),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs: Vec::new(),
            transparent_outputs: Vec::new(),
            lockbox_deposits: Vec::new(),
            post_quantum_inputs: Vec::new(),
        };
        let facts = CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                h,
                bh,
                parent,
                [0; 32],
                [0; 32],
                i64::from(height),
                0,
                [0; 32],
                0,
                0,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&bh.as_bytes()),
            transactions: vec![tx],
        };
        let replay_envelope = encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        Ok(CanonicalBuildBlock {
            proof_input: None,
            facts,
            replay_envelope,
            compact_block: CompactBlock::empty(
                block_id,
                parent,
                height,
                CompactChainMetadata {
                    sapling_commitment_tree_size: 0,
                    orchard_commitment_tree_size: 0,
                    ironwood_commitment_tree_size: 0,
                },
            ),
            tip_metadata: ChainTipMetadata::empty(),
            tree_state_checkpoint: Some(CommitmentTreeCheckpoint::new(
                block_id,
                height,
                test_frontiers(height)?,
            )),
            transaction_blobs: Vec::new(),
            block_blob: None,
        })
    }

    #[tokio::test]
    async fn an_abandoned_tree_state_lookup_stops_before_it_reads()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let chain = zinder_testkit::ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
        let baseline = zinder_testkit::CanonicalBaseline::new(&chain);
        let mut writer = zinder_testkit::CanonicalWriterFixture::publish(&baseline, &activations)?;
        let mut store = writer.take_canonical_primary()?;
        let share = store.enable_primary_publication(Duration::from_secs(30))?;
        let reader =
            RocksDbCanonicalPrimaryReader::new(share.current_snapshot(), BoundedIoExecutor::new(1));
        let height = BlockHeight::new(2);

        let cancel = Arc::new(AtomicBool::new(false));
        let wanted = reader
            .tree_state_lookup(height, Some(Arc::clone(&cancel)))
            .await?;
        assert!(wanted.is_some());

        cancel.store(true, Ordering::Release);
        let abandoned = reader.tree_state_lookup(height, Some(cancel)).await;
        assert!(
            matches!(abandoned, Err(StorageReadError::Cancelled)),
            "{abandoned:?}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end test exercises real chain-event reads, pair convergence, readiness transition, and live append"
    )]
    async fn in_process_canonical_reader_serves_real_chain_events_and_pair_waiter_converges()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let b1 = test_block(1, Network::ZcashRegtest.genesis_hash(), [0x11; 32])?;
        let b1_id = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x11; 32]));
        let plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            b1_id,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(2)?,
        )?;
        let mut builder = RocksDbCanonicalBuilder::create_fresh(
            dir.path().join("canonical"),
            plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        builder.bulk_load_blocks(&activations, [Ok::<_, std::convert::Infallible>(b1)])?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
            b1_id,
            1,
            test_frontiers(1)?,
        ))?;
        let validated = builder.prepare_cold_certified_publication()?;
        let pub_req = validated.prepare_baseline(CanonicalBaselinePublication::new(
            b1_id,
            UnixTimestampMillis::new(1),
        ))?;
        let mut canonical = validated.publish_baseline(pub_req)?;
        let share = canonical.enable_primary_publication(Duration::from_secs(30))?;

        let built = build_wallet_from_canonical_primary(
            &share,
            dir.path().join("wallet"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: 2,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
            || false,
        )?;
        let mut wallet = built.store;
        let wallet_share = wallet.enable_primary_publication_with_tracker_and_retention(
            share.snapshot_tracker().clone(),
            Duration::from_secs(30),
            8,
        )?;

        let io = BoundedIoExecutor::new(4);
        let reader = RocksDbCanonicalPrimaryReader::new(share.current_snapshot(), io.clone());
        let resume = reader
            .wallet_chain_event_resume_point(ChainEventStreamFamily::Visible)
            .await?;
        let start = reader
            .resolve_wallet_chain_event_stream_start(
                EventStreamStartPosition::EarliestRetained,
                ChainEventStreamFamily::Visible,
            )
            .await?;
        let history = reader
            .wallet_chain_event_history(
                start.cursor,
                ChainEventStreamFamily::Visible,
                NonZeroU32::new(8).ok_or("nonzero")?,
            )
            .await?;
        assert_ne!(history.len(), 0);
        assert_eq!(resume.chain_epoch.visible_tip_height, BlockHeight::new(1));

        let cancel = CancellationToken::new();
        let (slot, updater) = wait_for_in_process_pair_slot(
            &share,
            Some(&wallet_share),
            &io,
            EpochPinRetention::default(),
            &cancel,
        )
        .await?
        .ok_or("expected initial converged slot")?;
        let _ = slot;

        let runtime_readiness = Readiness::new(ReadinessState::starting());
        let serving_readiness =
            crate::WalletServingReadiness::for_in_process(runtime_readiness.clone());
        serving_readiness.canonical_admission().publish_input(
            zinder_runtime::ReadinessInput::NodeSource,
            zinder_runtime::ReadinessCause::Ready,
        );
        let (tip_tx, mut tip_rx) = tokio::sync::watch::channel(0_u64);
        let publisher = tokio::spawn(run_in_process_pair_publisher(
            share.clone(),
            Some(wallet_share),
            updater,
            io,
            Duration::from_millis(80),
            tip_tx,
            serving_readiness,
            cancel.clone(),
        ));
        tokio::time::timeout(Duration::from_secs(2), tip_rx.changed()).await??;
        assert!(runtime_readiness.report().is_ready);

        // An ordinary 1-block canonical append stays Ready on the last coherent pair
        // while lag remains within the staleness ceiling, then withdraws once expired.
        let b2 = test_block(2, BlockHash::from_bytes([0x11; 32]), [0x22; 32])?;
        let fence = canonical.event_fence();
        let (canonical, _) = canonical.commit_live_append(
            CanonicalLiveAppend::new(fence, b2, Vec::new(), b1_id, UnixTimestampMillis::new(2)),
            &activations,
        )?;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            runtime_readiness.report().is_ready,
            "ordinary 1-block append must keep serving ready within staleness ceiling"
        );
        assert_eq!(runtime_readiness.report().current_height, Some(1));
        assert_eq!(runtime_readiness.report().target_height, Some(2));
        tokio::time::timeout(Duration::from_secs(2), async {
            while runtime_readiness.report().is_ready {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        assert!(matches!(
            runtime_readiness.report().cause,
            zinder_runtime::ReadinessCause::ReplicaLagging { .. }
        ));

        let reader2 =
            RocksDbCanonicalPrimaryReader::new(share.current_snapshot(), BoundedIoExecutor::new(4));
        let history2 = reader2
            .wallet_chain_event_history(
                None,
                ChainEventStreamFamily::Visible,
                NonZeroU32::new(8).ok_or("nonzero")?,
            )
            .await?;
        assert!(history2.len() > history.len());

        cancel.cancel();
        publisher.await??;
        drop(canonical);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end test verifies hard publish error propagation plus Ready to ReplicaLagging to Ready reorg recovery"
    )]
    async fn in_process_pair_publisher_propagates_hard_publish_error_and_recovers_after_reorg()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let b1 = test_block(1, Network::ZcashRegtest.genesis_hash(), [0x11; 32])?;
        let b1_id = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x11; 32]));
        let plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            b1_id,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(4)?,
        )?;
        let mut builder = RocksDbCanonicalBuilder::create_fresh(
            dir.path().join("canonical"),
            plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        builder.bulk_load_blocks(&activations, [Ok::<_, std::convert::Infallible>(b1)])?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
            b1_id,
            1,
            test_frontiers(1)?,
        ))?;
        let validated = builder.prepare_cold_certified_publication()?;
        let pub_req = validated.prepare_baseline(CanonicalBaselinePublication::new(
            b1_id,
            UnixTimestampMillis::new(1),
        ))?;
        let mut canonical = validated.publish_baseline(pub_req)?;
        let share = canonical.enable_primary_publication(Duration::from_secs(30))?;

        let built = build_wallet_from_canonical_primary(
            &share,
            dir.path().join("wallet"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: 4,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
            || false,
        )?;
        let mut wallet = built.store;
        let wallet_share = wallet.enable_primary_publication_with_tracker_and_retention(
            share.snapshot_tracker().clone(),
            Duration::from_secs(30),
            8,
        )?;

        let io = BoundedIoExecutor::new(4);
        let cancel = CancellationToken::new();
        let (_slot, updater) = wait_for_in_process_pair_slot(
            &share,
            Some(&wallet_share),
            &io,
            EpochPinRetention::default(),
            &cancel,
        )
        .await?
        .ok_or("expected initial converged slot")?;

        let runtime_readiness = Readiness::new(ReadinessState::starting());
        let serving_readiness =
            crate::WalletServingReadiness::for_in_process(runtime_readiness.clone());
        serving_readiness.canonical_admission().publish_input(
            zinder_runtime::ReadinessInput::NodeSource,
            zinder_runtime::ReadinessCause::Ready,
        );
        let (tip_tx, mut tip_rx) = tokio::sync::watch::channel(0_u64);
        let publisher = tokio::spawn(run_in_process_pair_publisher(
            share.clone(),
            Some(wallet_share.clone()),
            updater,
            io.clone(),
            Duration::from_secs(30),
            tip_tx,
            serving_readiness,
            cancel.clone(),
        ));
        tokio::time::timeout(Duration::from_secs(2), tip_rx.changed()).await??;
        assert!(runtime_readiness.report().is_ready);

        // Build a second unrelated canonical store so updater.publish returns a hard mismatch error.
        let other_plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            b1_id,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(4)?,
        )?;
        let mut other_builder = RocksDbCanonicalBuilder::create_fresh(
            dir.path().join("other"),
            other_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let mut other_b1 = test_block(1, Network::ZcashRegtest.genesis_hash(), [0x11; 32])?;
        other_b1
            .transaction_blobs
            .push(zinder_core::TransactionBlobArtifact::new(
                zinder_core::TransactionLocation::new(
                    zinder_core::TransactionId::from_bytes([0x11; 32]),
                    BlockHeight::new(1),
                    BlockHash::from_bytes([0x11; 32]),
                    0,
                ),
                vec![0x11; 32],
            ));
        other_b1.block_blob = Some(zinder_core::BlockBlobArtifact::new(
            BlockHeight::new(1),
            BlockHash::from_bytes([0x11; 32]),
            Network::ZcashRegtest.genesis_hash(),
            vec![0x11; 32],
        ));
        other_builder
            .bulk_load_blocks(&activations, [Ok::<_, std::convert::Infallible>(other_b1)])?;
        other_builder.load_subtree_roots(std::iter::empty())?;
        other_builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
            b1_id,
            1,
            test_frontiers(1)?,
        ))?;
        let other_validated = other_builder.prepare_cold_certified_publication()?;
        let other_req = other_validated.prepare_baseline(CanonicalBaselinePublication::new(
            b1_id,
            UnixTimestampMillis::new(1),
        ))?;
        let mut other_canonical = other_validated.publish_baseline(other_req)?;
        let other_share = other_canonical.enable_primary_publication(Duration::from_secs(30))?;

        let (other_slot, mismatch_updater) = wait_for_in_process_pair_slot(
            &other_share,
            None,
            &io,
            EpochPinRetention::default(),
            &cancel,
        )
        .await?
        .ok_or("expected other canonical-only slot")?;
        let _ = other_slot;
        let (err_tx, _err_rx) = tokio::sync::watch::channel(0_u64);
        let err_readiness = crate::WalletServingReadiness::for_in_process(Readiness::new(
            ReadinessState::starting(),
        ));
        let err_result = run_in_process_pair_publisher(
            share.clone(),
            None,
            mismatch_updater,
            io,
            Duration::from_secs(30),
            err_tx,
            err_readiness,
            cancel.clone(),
        )
        .await;
        assert!(
            err_result.is_err(),
            "hard updater.publish error must propagate"
        );

        // Trigger a reorg on canonical; wallet is still at block 1 so readiness withdraws.
        let b2 = test_block(2, BlockHash::from_bytes([0x11; 32]), [0x22; 32])?;
        let fence = canonical.event_fence();
        let (canonical, _) = canonical.commit_live_append(
            CanonicalLiveAppend::new(fence, b2, Vec::new(), b1_id, UnixTimestampMillis::new(2)),
            &activations,
        )?;
        let fence = canonical.event_fence();
        let (canonical, _) = canonical.commit_live_replacement(
            zinder_store::CanonicalLiveReplacement::new(
                fence,
                vec![zinder_store::CanonicalReplacementBlock::new(
                    test_block(2, BlockHash::from_bytes([0x11; 32]), [0x92; 32])?,
                    Vec::new(),
                )],
                UnixTimestampMillis::new(3),
            ),
            &activations,
        )?;
        tokio::time::timeout(Duration::from_secs(2), async {
            while runtime_readiness.report().is_ready {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        assert!(matches!(
            runtime_readiness.report().cause,
            zinder_runtime::ReadinessCause::ReplicaLagging { .. }
        ));

        // Reconverge wallet directly from the canonical replacement events and confirm Ready returns.
        let snap = share.current_snapshot();
        let wallet_source =
            zinder_wallet_projection::WalletCanonicalSourceIdentity::from_ready_evidence(
                wallet.ready_evidence(),
            );
        let from_cursor = wallet_source.source_position().event_cursor.as_bytes();
        let events =
            snap.canonical_event_history(zinder_store::CanonicalEventHistoryRequest::new(
                Some(&from_cursor),
                NonZeroU32::new(8).ok_or("nonzero")?,
            ))?;
        let sequence: Vec<_> = events
            .into_iter()
            .filter(|event| {
                event.resulting_fence().chain_event_sequence()
                    > wallet_source.source_position().event_sequence
            })
            .collect();
        let target_fence = sequence
            .last()
            .ok_or("expected canonical replacement event")?
            .resulting_fence();
        let target_epoch = snap.chain_epoch_at(target_fence.chain_epoch_id())?;
        let target_settled = BlockId::new(
            target_epoch.settled_tip_height,
            target_epoch.settled_tip_hash,
        );
        let replay_range = zinder_core::BlockHeightRange::inclusive(
            BlockHeight::new(2),
            target_fence.visible_tip().height,
        );
        let replay_rows = snap.collect_canonical_replay_range(replay_range)?;
        wallet.reconcile_canonical_event_sequence_cancellable(
            wallet_source,
            &sequence,
            target_fence,
            target_settled,
            None,
            replay_range,
            std::num::NonZeroU64::new(64 * 1024 * 1024).ok_or("nonzero")?,
            replay_rows.into_iter().map(Ok),
            || false,
        )?;
        wallet.sync_published_transitions()?;
        tokio::time::timeout(Duration::from_secs(2), async {
            while !runtime_readiness.report().is_ready {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        assert!(runtime_readiness.report().is_ready);
        assert_eq!(runtime_readiness.report().current_height, Some(2));

        cancel.cancel();
        publisher.await??;
        drop(other_canonical);
        drop(canonical);
        Ok(())
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end single-blocking-thread inline live-tail cache regression test"
    )]
    fn warm_inline_live_tail_range_completes_with_sole_blocking_thread_occupied()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let b1 = test_block(1, Network::ZcashRegtest.genesis_hash(), [0x21; 32])?;
        let b1_id = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x21; 32]));
        let b2 = test_block(2, b1_id.hash, [0x22; 32])?;
        let plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            b1_id,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(2)?,
        )?;
        let mut builder = RocksDbCanonicalBuilder::create_fresh(
            dir.path().join("canonical"),
            plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        builder.bulk_load_blocks(&activations, [Ok::<_, std::convert::Infallible>(b1)])?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
            b1_id,
            1,
            test_frontiers(1)?,
        ))?;
        let validated = builder.prepare_cold_certified_publication()?;
        let pub_req = validated.prepare_baseline(CanonicalBaselinePublication::new(
            b1_id,
            UnixTimestampMillis::new(1),
        ))?;
        let mut canonical = validated.publish_baseline(pub_req)?;
        let share = canonical.enable_primary_publication(Duration::from_secs(30))?;
        let fence = canonical.event_fence();
        let (canonical, _) = canonical.commit_live_append(
            CanonicalLiveAppend::new(fence, b2, Vec::new(), b1_id, UnixTimestampMillis::new(2)),
            &activations,
        )?;
        let tracker = share.publication().snapshot_tracker();
        let io = BoundedIoExecutor::new(1);
        let reader = RocksDbCanonicalPrimaryReader::new(share.current_snapshot(), io);
        let request = zinder_store::EncodedCompactBlockRangeRequest {
            range: zinder_core::BlockHeightRange::inclusive(
                BlockHeight::new(1),
                BlockHeight::new(2),
            ),
            order: zinder_store::HeightOrder::Ascending,
            selection: zinder_store::ShieldedProjectionSelection::DEFAULT_SHIELDED,
            include_transparent: false,
            include_pq_transparent: false,
            output: zinder_store::EncodedCompactBlockOutput::Blocks,
            max_bytes: usize::MAX,
            enforce_wire_fee_limit: true,
        };

        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()?;
        rt.block_on(async {
            let warmed = reader
                .encoded_compact_block_range_up_to(request, None)
                .await?
                .ok_or("blocking warm read must return frames")?;
            assert_eq!(warmed.block_count, 2);

            let (occupy_tx, occupy_rx) = tokio::sync::oneshot::channel::<()>();
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = entered_tx.send(());
                let _ = occupy_rx.blocking_recv();
            });
            entered_rx.await?;

            let before_snapshots = tracker.acquired_count();
            let inline = tokio::time::timeout(Duration::from_secs(2), async {
                reader.try_read_cached_encoded_compact_block_range(request)
            })
            .await?
            .ok_or("warm inline live-tail range must succeed without blocking pool")??;
            assert_eq!(inline.block_count, 2);
            let (
                zinder_store::EncodedCompactBlockPayload::Blocks(inline_blocks),
                zinder_store::EncodedCompactBlockPayload::Blocks(warmed_blocks),
            ) = (&inline.payload, &warmed.payload)
            else {
                return Err("expected Blocks payload for encoded range".into());
            };
            let inline_bytes: Vec<_> = inline_blocks
                .iter()
                .map(zinder_proto::compat::lightwalletd::EncodedBlock::as_length_prefixed)
                .collect();
            let warmed_bytes: Vec<_> = warmed_blocks
                .iter()
                .map(zinder_proto::compat::lightwalletd::EncodedBlock::as_length_prefixed)
                .collect();
            assert_eq!(inline_bytes, warmed_bytes);
            assert_eq!(tracker.acquired_count(), before_snapshots);
            assert_eq!(tracker.active_count(), 0);

            let _ = occupy_tx.send(());
            blocker.await?;
            Ok::<(), Box<dyn std::error::Error>>(())
        })?;
        drop(canonical);
        Ok(())
    }
}
