//! `PostgreSQL` implementation of the canonical serving reader boundary.
//!
//! Each [`PostgresCanonicalReader`] owns an immutable [`PostgresCanonicalSnapshot`]
//! captured at one committed epoch/event fence and serves all canonical reads
//! from PostgreSQL and its external settled-segment object store without blocking
//! the Tokio reactor.

use std::{
    borrow::Borrow,
    collections::VecDeque,
    num::NonZeroU32,
    sync::{Arc, atomic::AtomicBool},
};

use async_trait::async_trait;
use zinder_core::{
    BlockBlobArtifact, BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight,
    BlockHeightRange, BlockId, BlockSelector, BlockSpentOutputValues,
    BlockSpentOutputsWithinBudget, CanonicalBlockFacts, CanonicalHistoryBounds, ChainEpoch,
    ChainEpochId, CompactBlock, DisplacedBlock, DisplacedBlockArchiveCoverage,
    FinalNoteCommitmentRoot, Network, NetworkUpgradeActivations, SubtreeRootArtifact,
    SubtreeRootIndex, SubtreeRootRange, TransactionId, TransactionLocation,
};
use zinder_postgres::{
    PostgresCanonicalSnapshot, PostgresPoolConfig, PostgresSslMode, PostgresStoreError,
};
use zinder_runtime::{
    PostgresSslModeSetting, ResolvedPostgresPoolSettings, ResolvedSegmentStoreSettings,
    S3AddressingStyleSetting,
};
use zinder_segment_store::{
    FsSegmentBlobStore, HttpRangeSegmentBlobStore, HttpRangeSegmentBlobStoreConfig,
    S3AddressingStyle, S3SegmentBlobStore, S3SegmentBlobStoreConfig, SegmentBlobError,
    SegmentBlobStore,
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
    IndexedTransaction, StorageReadError,
};

const POSTGRES_REPLAY_FACT_BATCH_SIZE: usize = 8;

/// A pinned [`CanonicalReader`] backed by one immutable `PostgreSQL` snapshot.
#[derive(Clone)]
pub struct PostgresCanonicalReader {
    snapshot: PostgresCanonicalSnapshot,
}

impl PostgresCanonicalReader {
    /// Wraps one admitted immutable `PostgreSQL` canonical snapshot.
    #[must_use]
    pub const fn new(snapshot: PostgresCanonicalSnapshot) -> Self {
        Self { snapshot }
    }

    /// Returns the underlying immutable `PostgreSQL` canonical snapshot.
    #[must_use]
    pub const fn snapshot(&self) -> &PostgresCanonicalSnapshot {
        &self.snapshot
    }

    /// Reads the mined canonical location of `transaction_id`, returning `None`
    /// only for a proven absence from canonical history.
    ///
    /// # Errors
    ///
    /// Returns [`StorageReadError::CanonicalHistoryUnavailable`] when a miss
    /// falls below a checkpointed store's history floor.
    pub async fn mined_transaction_location(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<TransactionLocation>, StorageReadError> {
        let mut locations = self
            .snapshot
            .transaction_locations(&[transaction_id])
            .await
            .map_err(map_postgres_store_error)?;
        Ok(locations.pop().flatten())
    }

    fn stream_replay_facts(&self, heights: Vec<BlockHeight>) -> CanonicalReplayFactsStream<'_> {
        if heights.is_empty() {
            return Box::pin(futures_util::stream::empty());
        }
        let snapshot = self.snapshot.clone();
        Box::pin(futures_util::stream::unfold(
            (heights, 0_usize, VecDeque::new()),
            move |(heights, mut offset, mut buffered)| {
                let snapshot = snapshot.clone();
                async move {
                    if let Some(next_item) = buffered.pop_front() {
                        return Some((Ok(next_item), (heights, offset, buffered)));
                    }
                    if offset >= heights.len() {
                        return None;
                    }
                    let end = offset
                        .saturating_add(POSTGRES_REPLAY_FACT_BATCH_SIZE)
                        .min(heights.len());
                    let chunk = &heights[offset..end];
                    offset = end;
                    match snapshot.block_replay_facts_batch(chunk).await {
                        Ok(batch) => {
                            for (&height, facts) in chunk.iter().zip(batch) {
                                buffered.push_back((height, facts));
                            }
                            buffered
                                .pop_front()
                                .map(|first| (Ok(first), (heights, offset, buffered)))
                        }
                        Err(error) => {
                            let mapped = map_postgres_store_error(error);
                            offset = heights.len();
                            Some((Err(mapped), (heights, offset, buffered)))
                        }
                    }
                }
            },
        ))
    }
}

#[async_trait]
impl CanonicalReader for PostgresCanonicalReader {
    async fn published_standard_fee(&self) -> Option<zinder_core::StandardFee> {
        match self.snapshot.published_standard_fee().await {
            Ok(fee) => fee,
            Err(error) => {
                tracing::warn!(%error, "could not read postgres standard fee");
                None
            }
        }
    }

    fn network(&self) -> Network {
        self.snapshot.network()
    }

    fn network_upgrade_schedule(&self) -> Option<&CanonicalActivationSchedule> {
        self.snapshot.network_upgrade_schedule()
    }

    fn reorg_window_blocks(&self) -> Option<u32> {
        Some(self.snapshot.reorg_window_blocks())
    }

    async fn validate_snapshot(&self) -> Result<(), StorageReadError> {
        self.snapshot
            .validate_pin()
            .await
            .map_err(map_postgres_store_error)
    }

    async fn chain_epoch_at(
        &self,
        epoch_id: ChainEpochId,
    ) -> Result<Option<ChainEpoch>, StorageReadError> {
        self.snapshot
            .chain_epoch_at(epoch_id)
            .await
            .map_err(map_postgres_store_error)
    }

    fn raw_blob_retention(&self) -> RawBlobRetention {
        self.snapshot.raw_blob_retention()
    }

    fn event_fence(&self) -> CanonicalEventFence {
        self.snapshot.event_fence()
    }

    fn chain_epoch(&self) -> ChainEpoch {
        self.snapshot.chain_epoch()
    }

    fn history_bounds(&self) -> CanonicalHistoryBounds {
        self.snapshot.history_bounds()
    }

    fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
        self.snapshot.history_predecessor_digest()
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

    fn history_read_mode(&self) -> Option<crate::HistoryReadMode> {
        self.snapshot
            .light_client_proofs()
            .then_some(crate::HistoryReadMode::Async)
    }

    async fn consensus_header_by_selector(
        &self,
        selector: BlockSelector,
    ) -> Result<Option<(BlockHeaderArtifact, Vec<u8>)>, StorageReadError> {
        self.snapshot
            .consensus_header_by_selector(selector)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn history_proof(
        &self,
        plan: &zinder_store::light_client_proofs::HistoryProofPlan,
    ) -> Result<Option<zinder_core::history::HistoryProof>, StorageReadError> {
        self.snapshot
            .history_proof(plan)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn history_leaves(
        &self,
        range: zinder_core::BlockHeightRange,
    ) -> Result<Option<Vec<Vec<u8>>>, StorageReadError> {
        self.snapshot
            .history_leaves(range)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn block_header_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
        let mut headers = self
            .snapshot
            .block_headers_at(&[height])
            .await
            .map_err(map_postgres_store_error)?;
        Ok(headers.pop().flatten())
    }

    async fn block_headers_at(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockHeaderArtifact>>, StorageReadError> {
        self.snapshot
            .block_headers_at(heights)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn block_hashes_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<BlockHash>, StorageReadError> {
        self.snapshot
            .block_hashes_in_range(range)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn block_hash_lookup(
        &self,
        block_hash: BlockHash,
    ) -> Result<BlockHashLookup, StorageReadError> {
        self.snapshot
            .block_hash_lookup(block_hash)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn block_header_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
        self.snapshot
            .block_header_by_hash(block_hash)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn compact_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<CompactBlock>, StorageReadError> {
        self.snapshot
            .compact_block_by_hash(block_hash)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn compact_block_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CompactBlock>, StorageReadError> {
        self.snapshot
            .compact_block_at(height)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn encoded_compact_block_at(
        &self,
        height: BlockHeight,
        selection: CompactBlockSpliceSelection,
    ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
        let maybe_block = self
            .snapshot
            .encoded_compact_block_at(height, selection)
            .await
            .map_err(map_postgres_store_error)?;
        Ok(maybe_block.map_or(
            EncodedCompactBlockLookup::NotFound,
            EncodedCompactBlockLookup::Block,
        ))
    }

    async fn encoded_compact_block_by_hash(
        &self,
        block_hash: BlockHash,
        selection: CompactBlockSpliceSelection,
    ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
        let maybe_block = self
            .snapshot
            .encoded_compact_block_by_hash(block_hash, selection)
            .await
            .map_err(map_postgres_store_error)?;
        Ok(maybe_block.map_or(
            EncodedCompactBlockLookup::NotFound,
            EncodedCompactBlockLookup::Block,
        ))
    }

    async fn compact_blocks_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        self.snapshot
            .compact_blocks_in_range(range)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn compact_blocks_in_range_up_to(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        self.snapshot
            .compact_blocks_in_range_up_to(range, order, max_bytes)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn encoded_compact_block_range_up_to(
        &self,
        request: EncodedCompactBlockRangeRequest,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<EncodedCompactBlockRange>, StorageReadError> {
        self.snapshot
            .encoded_compact_block_range_up_to(request, cancel.as_deref())
            .await
            .map_err(map_postgres_store_error)
    }

    async fn block_blob_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockBlobArtifact>, StorageReadError> {
        self.snapshot
            .block_blob_at(height)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn block_blobs_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<Option<BlockBlobArtifact>>, StorageReadError> {
        self.snapshot
            .block_blobs_in_range(range)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn mined_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<IndexedTransaction>, StorageReadError> {
        let mut rows = self
            .snapshot
            .mined_transactions(&[transaction_id])
            .await
            .map_err(map_postgres_store_error)?;
        Ok(rows.pop().flatten().map(into_indexed_transaction))
    }

    async fn mined_transaction_without_body(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<IndexedTransaction>, StorageReadError> {
        let mut rows = self
            .snapshot
            .mined_transactions_without_body(&[transaction_id])
            .await
            .map_err(map_postgres_store_error)?;
        Ok(rows.pop().flatten().map(into_indexed_transaction))
    }

    async fn mined_transactions(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<IndexedTransaction>>, StorageReadError> {
        if transaction_ids.is_empty() {
            return Ok(Vec::new());
        }
        let rows = self
            .snapshot
            .mined_transactions_in_retained_history(transaction_ids)
            .await
            .map_err(map_postgres_store_error)?;
        Ok(rows
            .into_iter()
            .map(|row| row.map(into_indexed_transaction))
            .collect())
    }

    async fn tree_state_checkpoint_at_or_before(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, StorageReadError> {
        self.snapshot
            .tree_state_checkpoint_at_or_before(height)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn stored_tree_state_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, StorageReadError> {
        self.snapshot
            .stored_tree_state_at(height)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn tree_state_lookup(
        &self,
        height: BlockHeight,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<TreeStateLookup>, StorageReadError> {
        self.snapshot
            .tree_state_lookup(height, cancel.as_deref())
            .await
            .map_err(map_postgres_store_error)
    }

    async fn replay_tree_state(
        &self,
        replay: TreeStateReplay,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<TreeStateReplayOutcome>, StorageReadError> {
        self.snapshot
            .replay_tree_state(&replay, cancel)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn subtree_roots(
        &self,
        range: SubtreeRootRange,
    ) -> Result<Vec<SubtreeRootArtifact>, StorageReadError> {
        self.snapshot
            .subtree_roots(range)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn transaction_locations(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, StorageReadError> {
        if transaction_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.snapshot
            .transaction_locations_in_retained_history(transaction_ids)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn block_replay_facts_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CanonicalBlockFacts>, StorageReadError> {
        let mut batch = self
            .snapshot
            .block_replay_facts_batch(&[height])
            .await
            .map_err(map_postgres_store_error)?;
        Ok(batch.pop().flatten())
    }

    fn stream_block_replay_facts_at_heights(
        &self,
        heights: Vec<BlockHeight>,
    ) -> CanonicalReplayFactsStream<'_> {
        self.stream_replay_facts(heights)
    }

    async fn block_spent_outputs_within_budget(
        &self,
        height: BlockHeight,
        max_script_bytes: u64,
    ) -> Result<Option<BlockSpentOutputsWithinBudget>, StorageReadError> {
        self.snapshot
            .block_spent_outputs_within_budget(height, max_script_bytes)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn block_spent_output_values_at_heights(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockSpentOutputValues>>, StorageReadError> {
        if heights.is_empty() {
            return Ok(Vec::new());
        }
        self.snapshot
            .block_spent_output_values_at_heights(heights)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn stored_final_note_commitment_roots_in_range(
        &self,
        range: BlockHeightRange,
        activations: &NetworkUpgradeActivations,
    ) -> Result<Option<Vec<Option<BlockFinalNoteCommitmentRoots>>>, StorageReadError> {
        self.snapshot
            .stored_final_note_commitment_roots_in_range(range, activations)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn displaced_block_summary_page(
        &self,
        after: Option<DisplacedBlockCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedBlockSummaryPage, StorageReadError> {
        self.snapshot
            .displaced_block_summary_page(after, limit)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn displaced_block_count(&self) -> Result<u64, StorageReadError> {
        self.snapshot
            .displaced_block_count()
            .await
            .map_err(map_postgres_store_error)
    }

    async fn displaced_block_archive_coverage(
        &self,
    ) -> Result<Option<DisplacedBlockArchiveCoverage>, StorageReadError> {
        self.snapshot
            .displaced_block_archive_coverage()
            .await
            .map_err(map_postgres_store_error)
    }

    async fn displaced_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<DisplacedBlock>, StorageReadError> {
        self.snapshot
            .displaced_block_by_hash(block_hash)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn search_displaced_final_note_commitment_roots_page(
        &self,
        root: FinalNoteCommitmentRoot,
        after: Option<DisplacedRootCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedFinalRootPage, StorageReadError> {
        self.snapshot
            .search_displaced_final_note_commitment_roots_page(root, after, limit)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn wallet_chain_event_history(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
        family: ChainEventStreamFamily,
        max_events: NonZeroU32,
    ) -> Result<Vec<ChainEventEnvelope>, StorageReadError> {
        self.snapshot
            .wallet_chain_event_history(from_cursor, family, max_events)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn resolve_wallet_chain_event_stream_start(
        &self,
        start: EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, StorageReadError> {
        self.snapshot
            .resolve_wallet_chain_event_stream_start(start, requested_family)
            .await
            .map_err(map_postgres_store_error)
    }

    async fn wallet_chain_event_resume_point(
        &self,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventsResumePoint, StorageReadError> {
        self.snapshot
            .wallet_chain_event_resume_point(family)
            .await
            .map_err(map_postgres_store_error)
    }
}

fn into_indexed_transaction(
    located: zinder_postgres::LocatedMinedTransaction,
) -> IndexedTransaction {
    IndexedTransaction {
        location: located.location,
        block_header: located.block_header,
        transaction_blob: located.transaction_blob,
    }
}

/// Builds a [`PostgresPoolConfig`] from validated runtime `[storage.postgres]` settings.
#[must_use]
pub fn build_postgres_pool_config(settings: &ResolvedPostgresPoolSettings) -> PostgresPoolConfig {
    let ssl_mode = match settings.ssl_mode {
        PostgresSslModeSetting::Disable => PostgresSslMode::Disable,
        PostgresSslModeSetting::Require => PostgresSslMode::Require,
        PostgresSslModeSetting::VerifyCa => PostgresSslMode::VerifyCa,
        PostgresSslModeSetting::VerifyFull => PostgresSslMode::VerifyFull,
    };
    PostgresPoolConfig {
        database_url: settings.database_url.clone(),
        schema_name: settings.schema_name.clone(),
        ssl_mode,
        ca_cert_pem: settings.ca_cert_pem.clone(),
        max_connections: settings.max_connections,
        connect_timeout: settings.connect_timeout,
        acquire_timeout: settings.connect_timeout,
        statement_timeout: settings.statement_timeout,
    }
}

/// Instantiates a [`SegmentBlobStore`] from validated `[storage.segment_store]` settings.
///
/// # Errors
///
/// Returns [`SegmentBlobError`] if filesystem initialization or S3/HTTP client construction fails.
pub fn build_segment_blob_store(
    settings: &ResolvedSegmentStoreSettings,
) -> Result<Arc<dyn SegmentBlobStore>, SegmentBlobError> {
    match settings {
        ResolvedSegmentStoreSettings::Fs { path } => Ok(Arc::new(FsSegmentBlobStore::open(path)?)),
        ResolvedSegmentStoreSettings::Http {
            public_base_url,
            prefix,
            request_timeout,
        } => {
            let mut config = HttpRangeSegmentBlobStoreConfig::new(public_base_url.clone());
            config.prefix.clone_from(prefix);
            config.request_timeout = *request_timeout;
            Ok(Arc::new(HttpRangeSegmentBlobStore::new(config)?))
        }
        ResolvedSegmentStoreSettings::S3 {
            endpoint,
            bucket,
            region,
            prefix,
            addressing_style,
            access_key_id,
            secret_access_key,
            request_timeout,
        } => {
            let mut config = S3SegmentBlobStoreConfig::cloudflare_r2(
                endpoint.clone(),
                bucket.clone(),
                access_key_id.clone(),
                secret_access_key.clone(),
            );
            config.region.clone_from(region);
            config.prefix.clone_from(prefix);
            config.addressing = match addressing_style {
                S3AddressingStyleSetting::Path => S3AddressingStyle::PathStyle,
                S3AddressingStyleSetting::VirtualHosted => S3AddressingStyle::VirtualHosted,
            };
            config.request_timeout = *request_timeout;
            Ok(Arc::new(S3SegmentBlobStore::new(config)?))
        }
    }
}

/// Converts a [`PostgresStoreError`] into the backend-neutral
/// [`StorageReadError`] boundary.
#[must_use]
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "only a spent-output record failure needs its owned source; every other failure maps the same owned or shared"
)]
pub fn map_postgres_store_error(error: PostgresStoreError) -> StorageReadError {
    match error {
        PostgresStoreError::SpentOutputRecord { source } => {
            crate::map_canonical_store_error(source)
        }
        other => map_shared_postgres_store_error(other),
    }
}

/// Converts a [`PostgresStoreError`], owned or shared through an
/// [`Arc`], into the backend-neutral [`StorageReadError`] boundary.
///
/// A shared failure keeps its classification, so every holder of one
/// failure reports the same error. A spent-output record failure, which
/// only an owned spent-output read returns, reports as unavailable here.
#[must_use]
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "PostgresStoreError is non-exhaustive; unmapped transport or store errors surface as StorageReadError::Unavailable"
)]
pub(crate) fn map_shared_postgres_store_error<E>(error: E) -> StorageReadError
where
    E: Borrow<PostgresStoreError> + std::error::Error + Send + Sync + 'static,
{
    match error.borrow() {
        PostgresStoreError::SnapshotInvalidated { .. } => StorageReadError::ReaderInvalidated {
            source: Box::new(error),
        },
        PostgresStoreError::ArtifactUnavailable { family, height } => {
            StorageReadError::ArtifactUnavailable {
                family: *family,
                key: ArtifactKey::BlockHeight(*height),
            }
        }
        PostgresStoreError::SubtreeRootUnavailable {
            protocol,
            subtree_index,
        } => StorageReadError::ArtifactUnavailable {
            family: ArtifactFamily::SubtreeRoot,
            key: ArtifactKey::SubtreeRootIndex {
                protocol: *protocol,
                index: SubtreeRootIndex::new(*subtree_index),
            },
        },
        PostgresStoreError::CanonicalHistoryUnavailable {
            first_available_height,
        } => StorageReadError::CanonicalHistoryUnavailable {
            first_available_height: *first_available_height,
        },
        PostgresStoreError::EventCursorExpired {
            event_sequence,
            oldest_retained_sequence,
        } => StorageReadError::ChainEventCursorExpired {
            event_sequence: *event_sequence,
            oldest_retained_sequence: *oldest_retained_sequence,
        },
        PostgresStoreError::EventCursorInvalid { reason } => {
            StorageReadError::ChainEventCursorInvalid { reason }
        }
        PostgresStoreError::EventCursorStoreReplaced { reason } => {
            StorageReadError::ChainEventStoreReplaced { reason }
        }
        PostgresStoreError::ArtifactCorrupt { family, reason } => {
            StorageReadError::ArtifactCorrupt {
                family: *family,
                reason: reason.clone(),
            }
        }
        PostgresStoreError::AdmissionRefused { reason } => StorageReadError::AdmissionRefused {
            reason: reason.clone(),
        },
        PostgresStoreError::InvalidRequest { reason } => StorageReadError::InvalidRequest {
            reason: reason.clone(),
        },
        PostgresStoreError::Cancelled => StorageReadError::Cancelled,
        _ => StorageReadError::Unavailable {
            source: Box::new(error),
        },
    }
}
