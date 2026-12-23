//! Unified engine-neutral canonical serving reader enum across `RocksDB` and
//! `PostgreSQL` backends.

use std::{
    num::NonZeroU32,
    sync::{Arc, atomic::AtomicBool},
};

use async_trait::async_trait;
use zinder_canonical_facts::{
    BlockSpentOutputValues, BlockSpentOutputsWithinBudget, CanonicalBlockFacts,
};
use zinder_core::{
    BlockBlobArtifact, BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight,
    BlockHeightRange, BlockId, BlockSelector, CanonicalHistoryBounds, ChainEpoch, ChainEpochId,
    CompactBlock, DisplacedBlock, DisplacedBlockArchiveCoverage, FinalNoteCommitmentRoot, Network,
    NetworkUpgradeActivations, SubtreeRootArtifact, SubtreeRootRange, TransactionId,
    TransactionLocation,
};
use zinder_store::{
    BlockHashLookup, CanonicalActivationSchedule, CanonicalEventFence, ChainEventEnvelope,
    ChainEventStreamFamily, ChainEventStreamResume, ChainEventsResumePoint,
    CompactBlockSpliceSelection, DisplacedBlockCursor, DisplacedBlockSummaryPage,
    DisplacedFinalRootPage, DisplacedRootCursor, EncodedCompactBlockRange,
    EncodedCompactBlockRangeRequest, EventStreamStartPosition, HeightOrder, RawBlobRetention,
    ServedTreeState, StreamCursorTokenV1, TreeStateLookup, TreeStateReplay, TreeStateReplayOutcome,
};

use crate::{
    CanonicalReader, CanonicalReplayFactsStream, EncodedCompactBlockLookup, IndexedTransaction,
    PostgresSnapshotReader, RocksDbCanonicalReader, StorageReadError,
};

/// Canonical reader enum unifying `RocksDB` secondary, single-process primary
/// snapshot, and `PostgreSQL` snapshot readers behind [`CanonicalReader`].
#[derive(Clone)]
pub enum ServedCanonicalReader {
    /// Local `RocksDB` secondary reader.
    RocksDb(Arc<RocksDbCanonicalReader>),
    /// Direct single-process `RocksDB` primary snapshot reader.
    RocksDbPrimary(Arc<crate::RocksDbCanonicalPrimaryReader>),
    /// Shared `PostgreSQL` snapshot + object-store reader.
    Postgres(Arc<PostgresSnapshotReader>),
}

/// Converts a concrete or wrapped canonical reader handle into
/// `Arc<ServedCanonicalReader>`.
pub trait IntoArcServedReader {
    /// Converts `self` into an `Arc<ServedCanonicalReader>`.
    fn into_arc_served_reader(self) -> Arc<ServedCanonicalReader>;
}

impl IntoArcServedReader for Arc<ServedCanonicalReader> {
    fn into_arc_served_reader(self) -> Arc<ServedCanonicalReader> {
        self
    }
}

impl IntoArcServedReader for ServedCanonicalReader {
    fn into_arc_served_reader(self) -> Arc<ServedCanonicalReader> {
        Arc::new(self)
    }
}

impl IntoArcServedReader for Arc<RocksDbCanonicalReader> {
    fn into_arc_served_reader(self) -> Arc<ServedCanonicalReader> {
        Arc::new(ServedCanonicalReader::RocksDb(self))
    }
}

impl IntoArcServedReader for Arc<crate::RocksDbCanonicalPrimaryReader> {
    fn into_arc_served_reader(self) -> Arc<ServedCanonicalReader> {
        Arc::new(ServedCanonicalReader::RocksDbPrimary(self))
    }
}

impl From<Arc<crate::RocksDbCanonicalPrimaryReader>> for ServedCanonicalReader {
    fn from(reader: Arc<crate::RocksDbCanonicalPrimaryReader>) -> Self {
        Self::RocksDbPrimary(reader)
    }
}

impl IntoArcServedReader for Arc<PostgresSnapshotReader> {
    fn into_arc_served_reader(self) -> Arc<ServedCanonicalReader> {
        Arc::new(ServedCanonicalReader::Postgres(self))
    }
}

impl From<Arc<RocksDbCanonicalReader>> for ServedCanonicalReader {
    fn from(reader: Arc<RocksDbCanonicalReader>) -> Self {
        Self::RocksDb(reader)
    }
}

impl From<Arc<PostgresSnapshotReader>> for ServedCanonicalReader {
    fn from(reader: Arc<PostgresSnapshotReader>) -> Self {
        Self::Postgres(reader)
    }
}

macro_rules! delegate_served_reader {
    ($self:expr, $method:ident ( $($arg:expr),* )) => {
        match $self {
            Self::RocksDb(reader) => reader.$method($($arg),*),
            Self::RocksDbPrimary(reader) => reader.$method($($arg),*),
            Self::Postgres(reader) => reader.$method($($arg),*),
        }
    };
}

impl ServedCanonicalReader {
    /// Returns the allocation address of the underlying concrete reader
    /// generation for replay-cache and in-flight coalescing keys.
    #[must_use]
    pub(crate) fn generation_addr(&self) -> usize {
        match self {
            Self::RocksDb(reader) => Arc::as_ptr(reader).addr(),
            Self::RocksDbPrimary(reader) => Arc::as_ptr(reader).addr(),
            Self::Postgres(reader) => Arc::as_ptr(reader).addr(),
        }
    }

    /// Captures a tracked [`crate::tree_state_replay_limit::ReaderGeneration`]
    /// pinned to the underlying concrete reader allocation.
    pub(crate) fn live_generation(
        &self,
        is_current: impl Fn() -> bool + Send + Sync + 'static,
    ) -> crate::tree_state_replay_limit::ReaderGeneration {
        match self {
            Self::RocksDb(reader) => {
                let weak = Arc::downgrade(reader);
                crate::tree_state_replay_limit::ReaderGeneration::live(&weak, is_current)
            }
            Self::RocksDbPrimary(reader) => {
                let weak = Arc::downgrade(reader);
                crate::tree_state_replay_limit::ReaderGeneration::live(&weak, is_current)
            }
            Self::Postgres(reader) => {
                let weak = Arc::downgrade(reader);
                crate::tree_state_replay_limit::ReaderGeneration::live(&weak, is_current)
            }
        }
    }

    /// Captures a weak handle to the underlying concrete reader generation.
    #[must_use]
    pub(crate) fn downgrade_generation(&self) -> WeakServedReader {
        match self {
            Self::RocksDb(reader) => WeakServedReader::RocksDb(Arc::downgrade(reader)),
            Self::RocksDbPrimary(reader) => {
                WeakServedReader::RocksDbPrimary(Arc::downgrade(reader))
            }
            Self::Postgres(reader) => WeakServedReader::Postgres(Arc::downgrade(reader)),
        }
    }

    /// Returns whether `self` and `other` point to the exact same underlying
    /// reader generation allocation.
    #[must_use]
    pub fn same_generation(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::RocksDb(lhs), Self::RocksDb(rhs)) => Arc::ptr_eq(lhs, rhs),
            (Self::RocksDbPrimary(lhs), Self::RocksDbPrimary(rhs)) => Arc::ptr_eq(lhs, rhs),
            (Self::Postgres(lhs), Self::Postgres(rhs)) => Arc::ptr_eq(lhs, rhs),
            _ => false,
        }
    }

    /// Returns the underlying `RocksDB` canonical reader when backed by
    /// `RocksDB`.
    #[must_use]
    pub fn as_rocksdb(&self) -> Option<&RocksDbCanonicalReader> {
        match self {
            Self::RocksDb(reader) => Some(reader.as_ref()),
            Self::RocksDbPrimary(_) | Self::Postgres(_) => None,
        }
    }

    /// Returns the underlying `PostgreSQL` canonical reader when backed by
    /// `PostgreSQL`.
    #[must_use]
    pub fn as_postgres(&self) -> Option<&PostgresSnapshotReader> {
        match self {
            Self::RocksDb(_) | Self::RocksDbPrimary(_) => None,
            Self::Postgres(reader) => Some(reader.as_ref()),
        }
    }

    /// Returns whether this reader is backed by `PostgreSQL`.
    #[must_use]
    pub const fn is_postgres(&self) -> bool {
        matches!(self, Self::Postgres(_))
    }

    /// Reads where the served chain mines `transaction_id`, answering `None`
    /// only for a proven absence.
    ///
    /// # Errors
    ///
    /// Returns [`StorageReadError::CanonicalHistoryUnavailable`] for a miss
    /// below a checkpointed store's history floor.
    pub async fn mined_transaction_location(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<TransactionLocation>, StorageReadError> {
        match self {
            Self::RocksDb(reader) => reader.mined_transaction_location(transaction_id).await,
            Self::RocksDbPrimary(reader) => reader.mined_transaction_location(transaction_id).await,
            Self::Postgres(reader) => reader.mined_transaction_location(transaction_id).await,
        }
    }
}

/// Weak handle matching one concrete [`ServedCanonicalReader`] generation.
#[derive(Clone)]
pub(crate) enum WeakServedReader {
    RocksDb(std::sync::Weak<RocksDbCanonicalReader>),
    RocksDbPrimary(std::sync::Weak<crate::RocksDbCanonicalPrimaryReader>),
    Postgres(std::sync::Weak<PostgresSnapshotReader>),
}

impl WeakServedReader {
    pub(crate) fn same_generation(&self, reader: &ServedCanonicalReader) -> bool {
        match (self, reader) {
            (Self::RocksDb(weak), ServedCanonicalReader::RocksDb(arc)) => {
                std::sync::Weak::ptr_eq(weak, &Arc::downgrade(arc))
            }
            (Self::RocksDbPrimary(weak), ServedCanonicalReader::RocksDbPrimary(arc)) => {
                std::sync::Weak::ptr_eq(weak, &Arc::downgrade(arc))
            }
            (Self::Postgres(weak), ServedCanonicalReader::Postgres(arc)) => {
                std::sync::Weak::ptr_eq(weak, &Arc::downgrade(arc))
            }
            _ => false,
        }
    }
}

#[async_trait]
impl CanonicalReader for ServedCanonicalReader {
    async fn published_standard_fee(&self) -> Option<zinder_core::StandardFee> {
        match self {
            Self::Postgres(reader) => reader.published_standard_fee().await,
            Self::RocksDb(_) | Self::RocksDbPrimary(_) => None,
        }
    }

    fn network(&self) -> Network {
        delegate_served_reader!(self, network())
    }

    fn network_upgrade_schedule(&self) -> Option<&CanonicalActivationSchedule> {
        delegate_served_reader!(self, network_upgrade_schedule())
    }

    async fn chain_epoch_at(
        &self,
        epoch_id: ChainEpochId,
    ) -> Result<Option<ChainEpoch>, StorageReadError> {
        delegate_served_reader!(self, chain_epoch_at(epoch_id)).await
    }

    async fn validate_snapshot(&self) -> Result<(), StorageReadError> {
        delegate_served_reader!(self, validate_snapshot()).await
    }

    fn is_postgres(&self) -> bool {
        Self::is_postgres(self)
    }

    fn raw_blob_retention(&self) -> RawBlobRetention {
        delegate_served_reader!(self, raw_blob_retention())
    }

    fn reorg_window_blocks(&self) -> Option<u32> {
        delegate_served_reader!(self, reorg_window_blocks())
    }

    fn event_fence(&self) -> CanonicalEventFence {
        delegate_served_reader!(self, event_fence())
    }

    fn chain_epoch(&self) -> ChainEpoch {
        delegate_served_reader!(self, chain_epoch())
    }

    fn history_bounds(&self) -> CanonicalHistoryBounds {
        delegate_served_reader!(self, history_bounds())
    }

    fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
        delegate_served_reader!(self, history_predecessor_digest())
    }

    fn sealed_tip_at_or_below(&self, height: BlockHeight) -> Option<BlockId> {
        delegate_served_reader!(self, sealed_tip_at_or_below(height))
    }

    fn oldest_retained_event_sequence(&self) -> u64 {
        delegate_served_reader!(self, oldest_retained_event_sequence())
    }

    fn stream_token_authenticator(&self) -> Option<zinder_store::StreamTokenAuthenticator> {
        delegate_served_reader!(self, stream_token_authenticator())
    }

    fn history_read_mode(&self) -> Option<crate::HistoryReadMode> {
        delegate_served_reader!(self, history_read_mode())
    }

    async fn consensus_header_by_selector(
        &self,
        selector: BlockSelector,
    ) -> Result<Option<(BlockHeaderArtifact, Vec<u8>)>, StorageReadError> {
        delegate_served_reader!(self, consensus_header_by_selector(selector)).await
    }

    async fn history_proof(
        &self,
        plan: &zinder_store::light_client_proofs::HistoryProofPlan,
    ) -> Result<Option<zinder_core::history::HistoryProof>, StorageReadError> {
        delegate_served_reader!(self, history_proof(plan)).await
    }

    async fn history_leaves(
        &self,
        range: zinder_core::BlockHeightRange,
    ) -> Result<Option<Vec<Vec<u8>>>, StorageReadError> {
        delegate_served_reader!(self, history_leaves(range)).await
    }

    async fn block_header_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
        delegate_served_reader!(self, block_header_at(height)).await
    }

    async fn block_headers_at(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockHeaderArtifact>>, StorageReadError> {
        delegate_served_reader!(self, block_headers_at(heights)).await
    }

    async fn block_hashes_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<BlockHash>, StorageReadError> {
        delegate_served_reader!(self, block_hashes_in_range(range)).await
    }

    async fn block_hash_lookup(
        &self,
        block_hash: BlockHash,
    ) -> Result<BlockHashLookup, StorageReadError> {
        delegate_served_reader!(self, block_hash_lookup(block_hash)).await
    }

    async fn block_header_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
        delegate_served_reader!(self, block_header_by_hash(block_hash)).await
    }

    async fn compact_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<CompactBlock>, StorageReadError> {
        delegate_served_reader!(self, compact_block_by_hash(block_hash)).await
    }

    async fn compact_block_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CompactBlock>, StorageReadError> {
        delegate_served_reader!(self, compact_block_at(height)).await
    }

    async fn encoded_compact_block_at(
        &self,
        height: BlockHeight,
        selection: CompactBlockSpliceSelection,
    ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
        delegate_served_reader!(self, encoded_compact_block_at(height, selection)).await
    }

    async fn encoded_compact_block_by_hash(
        &self,
        block_hash: BlockHash,
        selection: CompactBlockSpliceSelection,
    ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
        delegate_served_reader!(self, encoded_compact_block_by_hash(block_hash, selection)).await
    }

    async fn compact_blocks_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        delegate_served_reader!(self, compact_blocks_in_range(range)).await
    }

    async fn compact_blocks_in_range_up_to(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        delegate_served_reader!(self, compact_blocks_in_range_up_to(range, order, max_bytes)).await
    }

    async fn compact_blocks_in_range_up_to_current(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        delegate_served_reader!(
            self,
            compact_blocks_in_range_up_to_current(range, order, max_bytes)
        )
        .await
    }

    async fn encoded_compact_block_range_up_to(
        &self,
        request: EncodedCompactBlockRangeRequest,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<EncodedCompactBlockRange>, StorageReadError> {
        delegate_served_reader!(self, encoded_compact_block_range_up_to(request, cancel)).await
    }

    async fn encoded_compact_block_range_up_to_current(
        &self,
        request: EncodedCompactBlockRangeRequest,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<EncodedCompactBlockRange>, StorageReadError> {
        delegate_served_reader!(
            self,
            encoded_compact_block_range_up_to_current(request, cancel)
        )
        .await
    }

    fn try_read_cached_encoded_compact_block_range(
        &self,
        request: EncodedCompactBlockRangeRequest,
    ) -> Option<Result<EncodedCompactBlockRange, StorageReadError>> {
        match self {
            Self::RocksDb(reader) => reader.try_read_cached_encoded_compact_block_range(request),
            Self::RocksDbPrimary(reader) => {
                reader.try_read_cached_encoded_compact_block_range(request)
            }
            Self::Postgres(_) => None,
        }
    }

    async fn block_blob_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockBlobArtifact>, StorageReadError> {
        delegate_served_reader!(self, block_blob_at(height)).await
    }

    async fn block_blobs_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<Option<BlockBlobArtifact>>, StorageReadError> {
        delegate_served_reader!(self, block_blobs_in_range(range)).await
    }

    async fn mined_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<IndexedTransaction>, StorageReadError> {
        delegate_served_reader!(self, mined_transaction(transaction_id)).await
    }

    async fn mined_transaction_without_body(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<IndexedTransaction>, StorageReadError> {
        delegate_served_reader!(self, mined_transaction_without_body(transaction_id)).await
    }

    async fn mined_transactions(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<IndexedTransaction>>, StorageReadError> {
        delegate_served_reader!(self, mined_transactions(transaction_ids)).await
    }

    async fn tree_state_checkpoint_at_or_before(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, StorageReadError> {
        delegate_served_reader!(self, tree_state_checkpoint_at_or_before(height)).await
    }

    async fn stored_tree_state_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, StorageReadError> {
        delegate_served_reader!(self, stored_tree_state_at(height)).await
    }

    async fn tree_state_lookup(
        &self,
        height: BlockHeight,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<TreeStateLookup>, StorageReadError> {
        delegate_served_reader!(self, tree_state_lookup(height, cancel)).await
    }

    async fn replay_tree_state(
        &self,
        replay: TreeStateReplay,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<TreeStateReplayOutcome>, StorageReadError> {
        delegate_served_reader!(self, replay_tree_state(replay, cancel)).await
    }

    async fn subtree_roots(
        &self,
        range: SubtreeRootRange,
    ) -> Result<Vec<SubtreeRootArtifact>, StorageReadError> {
        delegate_served_reader!(self, subtree_roots(range)).await
    }

    async fn transaction_locations(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, StorageReadError> {
        delegate_served_reader!(self, transaction_locations(transaction_ids)).await
    }

    async fn block_replay_facts_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CanonicalBlockFacts>, StorageReadError> {
        delegate_served_reader!(self, block_replay_facts_at(height)).await
    }

    fn stream_block_replay_facts_at_heights(
        &self,
        heights: Vec<BlockHeight>,
    ) -> CanonicalReplayFactsStream<'_> {
        delegate_served_reader!(self, stream_block_replay_facts_at_heights(heights))
    }

    async fn block_spent_outputs_within_budget(
        &self,
        height: BlockHeight,
        max_script_bytes: u64,
    ) -> Result<Option<BlockSpentOutputsWithinBudget>, StorageReadError> {
        delegate_served_reader!(
            self,
            block_spent_outputs_within_budget(height, max_script_bytes)
        )
        .await
    }

    async fn block_spent_output_values_at_heights(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockSpentOutputValues>>, StorageReadError> {
        delegate_served_reader!(self, block_spent_output_values_at_heights(heights)).await
    }

    async fn stored_final_note_commitment_roots_in_range(
        &self,
        range: BlockHeightRange,
        activations: &NetworkUpgradeActivations,
    ) -> Result<Option<Vec<Option<BlockFinalNoteCommitmentRoots>>>, StorageReadError> {
        delegate_served_reader!(
            self,
            stored_final_note_commitment_roots_in_range(range, activations)
        )
        .await
    }

    async fn displaced_block_summary_page(
        &self,
        after: Option<DisplacedBlockCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedBlockSummaryPage, StorageReadError> {
        delegate_served_reader!(self, displaced_block_summary_page(after, limit)).await
    }

    async fn displaced_block_count(&self) -> Result<u64, StorageReadError> {
        delegate_served_reader!(self, displaced_block_count()).await
    }

    async fn displaced_block_archive_coverage(
        &self,
    ) -> Result<Option<DisplacedBlockArchiveCoverage>, StorageReadError> {
        delegate_served_reader!(self, displaced_block_archive_coverage()).await
    }

    async fn displaced_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<DisplacedBlock>, StorageReadError> {
        delegate_served_reader!(self, displaced_block_by_hash(block_hash)).await
    }

    async fn search_displaced_final_note_commitment_roots_page(
        &self,
        root: FinalNoteCommitmentRoot,
        after: Option<DisplacedRootCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedFinalRootPage, StorageReadError> {
        delegate_served_reader!(
            self,
            search_displaced_final_note_commitment_roots_page(root, after, limit)
        )
        .await
    }

    async fn wallet_chain_event_history(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
        family: ChainEventStreamFamily,
        max_events: NonZeroU32,
    ) -> Result<Vec<ChainEventEnvelope>, StorageReadError> {
        delegate_served_reader!(
            self,
            wallet_chain_event_history(from_cursor, family, max_events)
        )
        .await
    }

    async fn resolve_wallet_chain_event_stream_start(
        &self,
        start: EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, StorageReadError> {
        delegate_served_reader!(
            self,
            resolve_wallet_chain_event_stream_start(start, requested_family)
        )
        .await
    }

    async fn wallet_chain_event_resume_point(
        &self,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventsResumePoint, StorageReadError> {
        delegate_served_reader!(self, wallet_chain_event_resume_point(family)).await
    }
}
