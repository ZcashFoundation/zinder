//! A canonical reader for tests that delegates to the `RocksDB` reader and
//! counts the storage reads made through it.
//!
//! It can hold its tree-state replays and checkpoint loads until the test
//! releases them, and can report its snapshot replaced as a `PostgreSQL`
//! reorg does.

use std::{
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::{Notify, Semaphore};
use zinder_canonical_facts::{
    BlockSpentOutputValues, BlockSpentOutputsWithinBudget, CanonicalBlockFacts,
};
use zinder_core::{
    BlockBlobArtifact, BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight,
    BlockHeightRange, BlockSelector, CanonicalHistoryBounds, ChainEpoch, ChainEpochId,
    CompactBlock, DisplacedBlock, DisplacedBlockArchiveCoverage, FinalNoteCommitmentRoot, Network,
    NetworkUpgradeActivations, SubtreeRootArtifact, SubtreeRootRange, TransactionId,
    TransactionLocation,
};
use zinder_store::{
    ArtifactFamily, BlockHashLookup, CanonicalActivationSchedule, CanonicalEventFence,
    ChainEventEnvelope, ChainEventStreamFamily, ChainEventStreamResume, ChainEventsResumePoint,
    CompactBlockSpliceSelection, DisplacedBlockCursor, DisplacedBlockSummaryPage,
    DisplacedFinalRootPage, DisplacedRootCursor, EncodedCompactBlockRange,
    EncodedCompactBlockRangeRequest, EventStreamStartPosition, HeightOrder, RawBlobRetention,
    ServedTreeState, StreamCursorTokenV1, TreeStateLookup, TreeStateReplay, TreeStateReplayOutcome,
};

use crate::{
    ArtifactKey, CanonicalReader, CanonicalReplayFactsStream, EncodedCompactBlockLookup,
    IndexedTransaction, RocksDbCanonicalReader, StorageReadError,
};

/// A [`CanonicalReader`] that counts its storage reads and can hold replays.
pub(crate) struct ObservedCanonicalReader {
    inner: RocksDbCanonicalReader,
    reads: AtomicUsize,
    current_range_reads: AtomicUsize,
    pinned_range_reads: AtomicUsize,
    fail_latest_checkpoint: AtomicBool,
    fail_mined_transaction: AtomicBool,
    fail_header_read: AtomicBool,
    replays: Arc<ReplayGate>,
    checkpoint_loads: Mutex<Option<Arc<ReplayGate>>>,
    snapshot_replaced: AtomicBool,
    encoded_ranges: bool,
    after_header_read: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// Holds the tree-state replays or checkpoint loads of an
/// [`ObservedCanonicalReader`] until [`ReplayGate::release`].
pub(crate) struct ReplayGate {
    open: Semaphore,
    started: Notify,
    pub(crate) runs: AtomicUsize,
    pub(crate) seed_lookups: AtomicUsize,
}

impl ReplayGate {
    fn held() -> Self {
        Self {
            open: Semaphore::new(0),
            started: Notify::new(),
            runs: AtomicUsize::new(0),
            seed_lookups: AtomicUsize::new(0),
        }
    }

    /// Notes that a read started and waits until the gate is released.
    async fn hold(&self) {
        self.started.notify_one();
        // A released gate is closed, so it refuses the permit at once.
        let _released = self.open.acquire().await;
    }

    /// Waits until a replay has started and is held.
    pub(crate) async fn replay_started(&self) {
        self.started.notified().await;
    }

    /// Lets every held and later replay run.
    pub(crate) fn release(&self) {
        self.open.close();
    }
}

impl ObservedCanonicalReader {
    /// Observes `inner`, letting its replays run.
    pub(crate) fn new(inner: RocksDbCanonicalReader) -> Self {
        let replays = ReplayGate::held();
        replays.release();
        Self {
            inner,
            reads: AtomicUsize::new(0),
            current_range_reads: AtomicUsize::new(0),
            pinned_range_reads: AtomicUsize::new(0),
            fail_latest_checkpoint: AtomicBool::new(false),
            fail_mined_transaction: AtomicBool::new(false),
            fail_header_read: AtomicBool::new(false),
            replays: Arc::new(replays),
            checkpoint_loads: Mutex::new(None),
            snapshot_replaced: AtomicBool::new(false),
            encoded_ranges: true,
            after_header_read: Mutex::new(None),
        }
    }

    /// Returns `(current_range_reads, pinned_range_reads)` observed so far.
    pub(crate) fn range_read_counts(&self) -> (usize, usize) {
        (
            self.current_range_reads.load(Ordering::Relaxed),
            self.pinned_range_reads.load(Ordering::Relaxed),
        )
    }

    /// Observes `inner`, holding every replay until the returned gate
    /// releases it.
    pub(crate) fn holding_replays(inner: RocksDbCanonicalReader) -> (Self, Arc<ReplayGate>) {
        let replays = Arc::new(ReplayGate::held());
        (
            Self {
                inner,
                reads: AtomicUsize::new(0),
                current_range_reads: AtomicUsize::new(0),
                pinned_range_reads: AtomicUsize::new(0),
                fail_latest_checkpoint: AtomicBool::new(false),
                fail_mined_transaction: AtomicBool::new(false),
                fail_header_read: AtomicBool::new(false),
                replays: Arc::clone(&replays),
                checkpoint_loads: Mutex::new(None),
                snapshot_replaced: AtomicBool::new(false),
                encoded_ranges: true,
                after_header_read: Mutex::new(None),
            },
            replays,
        )
    }

    /// Exercises structured range reads by making the wire projection unavailable.
    pub(crate) fn without_encoded_ranges(mut self) -> Self {
        self.encoded_ranges = false;
        self
    }

    /// Forces the next `tree_state_checkpoint_at_or_before` call to fail with
    /// [`StorageReadError::ReaderInvalidated`].
    pub(crate) fn fail_next_latest_checkpoint(&self) {
        self.fail_latest_checkpoint.store(true, Ordering::Release);
    }

    /// Holds every later `tree_state_checkpoint_at_or_before` call until the
    /// returned gate releases it.
    pub(crate) fn hold_latest_checkpoints(&self) -> Arc<ReplayGate> {
        let gate = Arc::new(ReplayGate::held());
        *self.checkpoint_loads.lock() = Some(Arc::clone(&gate));
        gate
    }

    /// Makes every later snapshot validation fail with
    /// [`StorageReadError::ReaderInvalidated`], as a `PostgreSQL` reader does
    /// once a reorg replaces the tip of its snapshot.
    pub(crate) fn replace_snapshot(&self) {
        self.snapshot_replaced.store(true, Ordering::Release);
    }

    /// Forces the next mined-transaction read to report an invalidated reader.
    pub(crate) fn fail_next_mined_transaction(&self) {
        self.fail_mined_transaction.store(true, Ordering::Release);
    }

    /// Forces the next header read to report its header unavailable, a
    /// failure that keeps the reader.
    pub(crate) fn fail_next_header_read(&self) {
        self.fail_header_read.store(true, Ordering::Release);
    }

    /// Runs the callback after the next header read finishes.
    pub(crate) fn after_next_header_read(&self, publish: impl FnOnce() + Send + 'static) {
        *self.after_header_read.lock() = Some(Box::new(publish));
    }

    /// Returns how many storage reads were made through this reader.
    pub(crate) fn reads(&self) -> usize {
        self.reads.load(Ordering::Acquire)
    }

    fn count(&self) -> &RocksDbCanonicalReader {
        self.reads.fetch_add(1, Ordering::AcqRel);
        &self.inner
    }
}

#[async_trait]
impl CanonicalReader for ObservedCanonicalReader {
    fn network(&self) -> Network {
        self.inner.network()
    }

    fn network_upgrade_schedule(&self) -> Option<&CanonicalActivationSchedule> {
        self.inner.network_upgrade_schedule()
    }

    async fn validate_snapshot(&self) -> Result<(), StorageReadError> {
        if self.snapshot_replaced.load(Ordering::Acquire) {
            let chain_epoch = self.inner.chain_epoch();
            return Err(StorageReadError::ReaderInvalidated {
                source: Box::new(zinder_postgres::PostgresStoreError::SnapshotInvalidated {
                    epoch_id: chain_epoch.id.value(),
                    reason: zinder_postgres::PostgresSnapshotInvalidation::TipReplaced {
                        pinned_height: chain_epoch.visible_tip_height,
                    },
                }),
            });
        }
        self.inner.validate_snapshot().await
    }

    async fn chain_epoch_at(
        &self,
        epoch_id: ChainEpochId,
    ) -> Result<Option<ChainEpoch>, StorageReadError> {
        self.count().chain_epoch_at(epoch_id).await
    }

    fn is_postgres(&self) -> bool {
        self.inner.is_postgres()
    }

    fn raw_blob_retention(&self) -> RawBlobRetention {
        self.inner.raw_blob_retention()
    }

    fn reorg_window_blocks(&self) -> Option<u32> {
        self.inner.reorg_window_blocks()
    }

    fn event_fence(&self) -> CanonicalEventFence {
        self.inner.event_fence()
    }

    fn chain_epoch(&self) -> ChainEpoch {
        self.inner.chain_epoch()
    }

    fn history_bounds(&self) -> CanonicalHistoryBounds {
        self.inner.history_bounds()
    }

    fn sealed_tip_at_or_below(
        &self,
        height: zinder_core::BlockHeight,
    ) -> Option<zinder_core::BlockId> {
        self.inner.sealed_tip_at_or_below(height)
    }

    fn oldest_retained_event_sequence(&self) -> u64 {
        self.inner.oldest_retained_event_sequence()
    }

    fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
        self.inner.history_predecessor_digest()
    }

    fn stream_token_authenticator(&self) -> Option<zinder_store::StreamTokenAuthenticator> {
        self.inner.stream_token_authenticator()
    }

    fn history_read_mode(&self) -> Option<crate::HistoryReadMode> {
        self.inner.history_read_mode()
    }

    async fn consensus_header_by_selector(
        &self,
        selector: BlockSelector,
    ) -> Result<Option<(BlockHeaderArtifact, Vec<u8>)>, StorageReadError> {
        self.count().consensus_header_by_selector(selector).await
    }

    async fn history_proof(
        &self,
        plan: &zinder_store::light_client_proofs::HistoryProofPlan,
    ) -> Result<Option<zinder_core::history::HistoryProof>, StorageReadError> {
        self.count().history_proof(plan).await
    }

    async fn history_leaves(
        &self,
        range: zinder_core::BlockHeightRange,
    ) -> Result<Option<Vec<Vec<u8>>>, StorageReadError> {
        self.count().history_leaves(range).await
    }

    async fn block_header_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
        let reader = self.count();
        if self.fail_header_read.swap(false, Ordering::AcqRel) {
            return Err(StorageReadError::ArtifactUnavailable {
                family: ArtifactFamily::BlockHeader,
                key: ArtifactKey::BlockHeight(height),
            });
        }
        let header = reader.block_header_at(height).await?;
        let publish = self.after_header_read.lock().take();
        if let Some(publish) = publish {
            publish();
        }
        Ok(header)
    }

    async fn block_headers_at(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockHeaderArtifact>>, StorageReadError> {
        self.count().block_headers_at(heights).await
    }

    async fn block_hashes_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<BlockHash>, StorageReadError> {
        self.count().block_hashes_in_range(range).await
    }

    async fn block_hash_lookup(
        &self,
        block_hash: BlockHash,
    ) -> Result<BlockHashLookup, StorageReadError> {
        self.count().block_hash_lookup(block_hash).await
    }

    async fn block_header_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
        self.count().block_header_by_hash(block_hash).await
    }

    async fn compact_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<CompactBlock>, StorageReadError> {
        self.count().compact_block_by_hash(block_hash).await
    }

    async fn compact_block_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CompactBlock>, StorageReadError> {
        self.count().compact_block_at(height).await
    }

    async fn encoded_compact_block_at(
        &self,
        height: BlockHeight,
        selection: CompactBlockSpliceSelection,
    ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
        self.count()
            .encoded_compact_block_at(height, selection)
            .await
    }

    async fn encoded_compact_block_by_hash(
        &self,
        block_hash: BlockHash,
        selection: CompactBlockSpliceSelection,
    ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
        self.count()
            .encoded_compact_block_by_hash(block_hash, selection)
            .await
    }

    async fn compact_blocks_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        self.count().compact_blocks_in_range(range).await
    }

    async fn compact_blocks_in_range_up_to(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        self.pinned_range_reads.fetch_add(1, Ordering::Relaxed);
        self.count()
            .compact_blocks_in_range_up_to(range, order, max_bytes)
            .await
    }

    async fn compact_blocks_in_range_up_to_current(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        self.current_range_reads.fetch_add(1, Ordering::Relaxed);
        self.count()
            .compact_blocks_in_range_up_to_current(range, order, max_bytes)
            .await
    }

    async fn encoded_compact_block_range_up_to(
        &self,
        request: EncodedCompactBlockRangeRequest,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<EncodedCompactBlockRange>, StorageReadError> {
        self.pinned_range_reads.fetch_add(1, Ordering::Relaxed);
        if self.encoded_ranges {
            self.count()
                .encoded_compact_block_range_up_to(request, cancel)
                .await
        } else {
            Ok(None)
        }
    }

    async fn encoded_compact_block_range_up_to_current(
        &self,
        request: EncodedCompactBlockRangeRequest,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<EncodedCompactBlockRange>, StorageReadError> {
        self.current_range_reads.fetch_add(1, Ordering::Relaxed);
        if self.encoded_ranges {
            self.count()
                .encoded_compact_block_range_up_to_current(request, cancel)
                .await
        } else {
            Ok(None)
        }
    }

    fn try_read_cached_encoded_compact_block_range(
        &self,
        request: EncodedCompactBlockRangeRequest,
    ) -> Option<Result<EncodedCompactBlockRange, StorageReadError>> {
        if self.encoded_ranges {
            self.inner
                .try_read_cached_encoded_compact_block_range(request)
        } else {
            None
        }
    }

    async fn block_blob_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockBlobArtifact>, StorageReadError> {
        self.count().block_blob_at(height).await
    }

    async fn block_blobs_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<Option<BlockBlobArtifact>>, StorageReadError> {
        self.count().block_blobs_in_range(range).await
    }

    async fn mined_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<IndexedTransaction>, StorageReadError> {
        let reader = self.count();
        if self.fail_mined_transaction.swap(false, Ordering::AcqRel) {
            return Err(StorageReadError::ReaderInvalidated {
                source: Box::new(std::io::Error::other(
                    "simulated missing transaction table file",
                )),
            });
        }
        reader.mined_transaction(transaction_id).await
    }

    async fn mined_transaction_without_body(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<IndexedTransaction>, StorageReadError> {
        self.count()
            .mined_transaction_without_body(transaction_id)
            .await
    }

    async fn mined_transactions(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<IndexedTransaction>>, StorageReadError> {
        self.count().mined_transactions(transaction_ids).await
    }

    async fn tree_state_checkpoint_at_or_before(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, StorageReadError> {
        if self.fail_latest_checkpoint.swap(false, Ordering::AcqRel) {
            self.reads.fetch_add(1, Ordering::AcqRel);
            return Err(StorageReadError::ReaderInvalidated {
                source: Box::new(std::io::Error::other("simulated missing table file")),
            });
        }
        let gate = self.checkpoint_loads.lock().clone();
        if let Some(gate) = gate {
            gate.hold().await;
        }
        self.count()
            .tree_state_checkpoint_at_or_before(height)
            .await
    }

    async fn stored_tree_state_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, StorageReadError> {
        self.count().stored_tree_state_at(height).await
    }

    async fn tree_state_lookup(
        &self,
        height: BlockHeight,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<TreeStateLookup>, StorageReadError> {
        if cancel
            .as_ref()
            .is_some_and(|cancelled| cancelled.load(Ordering::Relaxed))
        {
            return Ok(None);
        }
        self.replays.seed_lookups.fetch_add(1, Ordering::Relaxed);
        self.count().tree_state_lookup(height, cancel).await
    }

    async fn replay_tree_state(
        &self,
        replay: TreeStateReplay,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<TreeStateReplayOutcome>, StorageReadError> {
        self.replays.runs.fetch_add(1, Ordering::Relaxed);
        if let Some(cancelled) = &cancel {
            self.replays.started.notify_one();
            while !self.replays.open.is_closed() && !cancelled.load(Ordering::Relaxed) {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        } else {
            self.replays.hold().await;
        }
        self.count().replay_tree_state(replay, cancel).await
    }

    async fn subtree_roots(
        &self,
        range: SubtreeRootRange,
    ) -> Result<Vec<SubtreeRootArtifact>, StorageReadError> {
        self.count().subtree_roots(range).await
    }

    async fn transaction_locations(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, StorageReadError> {
        self.count().transaction_locations(transaction_ids).await
    }

    async fn block_replay_facts_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CanonicalBlockFacts>, StorageReadError> {
        self.count().block_replay_facts_at(height).await
    }

    fn stream_block_replay_facts_at_heights(
        &self,
        heights: Vec<BlockHeight>,
    ) -> CanonicalReplayFactsStream<'_> {
        self.count().stream_block_replay_facts_at_heights(heights)
    }

    async fn block_spent_outputs_within_budget(
        &self,
        height: BlockHeight,
        max_script_bytes: u64,
    ) -> Result<Option<BlockSpentOutputsWithinBudget>, StorageReadError> {
        self.count()
            .block_spent_outputs_within_budget(height, max_script_bytes)
            .await
    }

    async fn block_spent_output_values_at_heights(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockSpentOutputValues>>, StorageReadError> {
        self.count()
            .block_spent_output_values_at_heights(heights)
            .await
    }

    async fn stored_final_note_commitment_roots_in_range(
        &self,
        range: BlockHeightRange,
        activations: &NetworkUpgradeActivations,
    ) -> Result<Option<Vec<Option<BlockFinalNoteCommitmentRoots>>>, StorageReadError> {
        self.count()
            .stored_final_note_commitment_roots_in_range(range, activations)
            .await
    }

    async fn displaced_block_summary_page(
        &self,
        after: Option<DisplacedBlockCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedBlockSummaryPage, StorageReadError> {
        self.count()
            .displaced_block_summary_page(after, limit)
            .await
    }

    async fn displaced_block_count(&self) -> Result<u64, StorageReadError> {
        self.count().displaced_block_count().await
    }

    async fn displaced_block_archive_coverage(
        &self,
    ) -> Result<Option<DisplacedBlockArchiveCoverage>, StorageReadError> {
        self.count().displaced_block_archive_coverage().await
    }

    async fn displaced_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<DisplacedBlock>, StorageReadError> {
        self.count().displaced_block_by_hash(block_hash).await
    }

    async fn search_displaced_final_note_commitment_roots_page(
        &self,
        root: FinalNoteCommitmentRoot,
        after: Option<DisplacedRootCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedFinalRootPage, StorageReadError> {
        self.count()
            .search_displaced_final_note_commitment_roots_page(root, after, limit)
            .await
    }

    async fn wallet_chain_event_history(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
        family: ChainEventStreamFamily,
        max_events: NonZeroU32,
    ) -> Result<Vec<ChainEventEnvelope>, StorageReadError> {
        self.count()
            .wallet_chain_event_history(from_cursor, family, max_events)
            .await
    }

    async fn resolve_wallet_chain_event_stream_start(
        &self,
        start: EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, StorageReadError> {
        self.count()
            .resolve_wallet_chain_event_stream_start(start, requested_family)
            .await
    }

    async fn wallet_chain_event_resume_point(
        &self,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventsResumePoint, StorageReadError> {
        self.count().wallet_chain_event_resume_point(family).await
    }
}
