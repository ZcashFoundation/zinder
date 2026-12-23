//! Canonical chain storage contracts for Zinder.
//!
//! `zinder-store` exposes domain-shaped commit and read APIs while keeping
//! `RocksDB` handles, column families, and write batches private to the adapter.

mod block_hash_index;
mod canonical_store;
pub use canonical_store::edge_snapshot;
mod cgroup_memory;
mod chain_event;
mod event_stream;
mod event_stream_wire;
pub mod family_backfill;
mod format;
pub mod header_admission;
mod kv;
pub mod light_client_proofs;
mod mempool_event;
mod mempool_event_store;
#[cfg(all(test, target_os = "linux"))]
#[path = "../tests/common/payload_page_probe.rs"]
mod payload_page_probe;
#[cfg(test)]
mod perf;
mod positional_source;
mod proto_codec;
mod raw_blob_retention;
mod rocksdb_resource_budget;
pub mod schema_admission;
mod segment_verity;
mod settled_raw_block_segment;
mod settled_segment_metrics;
mod settled_shielded_segment;
mod settled_supplement_segment;
pub mod store_directory;
mod store_error;
pub mod store_header_file;

pub use block_hash_index::BlockHashLookup;
pub use canonical_store::settled_segments::layout::{
    RAW_BLOCK_SEGMENT_DIR, SEGMENTS_DIR_NAME, SEGMENTS_MANIFEST_FILE_NAME,
    SEGMENTS_STAGING_DIR_NAME, SHIELDED_SEGMENT_DIR, SUPPLEMENT_SEGMENT_DIR,
    validate_settled_segment_filename,
};
pub use canonical_store::settled_segments::sealer::core_block_split_metrics;
pub use canonical_store::{
    ArchivedDisplacedBlockSummary, CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION,
    CANONICAL_STORE_IDENTITY, CANONICAL_STORE_SCHEMA_VERSION, CURRENT_ARTIFACT_SCHEMA_VERSION,
    CanonicalActivationSchedule, CanonicalAppendAnchor, CanonicalBaselinePublication,
    CanonicalBlockLoadEvidence, CanonicalBuildBlock, CanonicalBuildLock, CanonicalBuildSubtreeRoot,
    CanonicalCheckpointBlock, CanonicalConstructionManifestBinding, CanonicalEventCursor,
    CanonicalEventFence, CanonicalEventHeadSubscription, CanonicalEventHistoryRequest,
    CanonicalEventKind, CanonicalEventRetentionReport, CanonicalEventRetentionStepBudget,
    CanonicalEventRetentionStepOutcome, CanonicalEventRetentionStepStop, CanonicalLiveAppend,
    CanonicalLiveReplacement, CanonicalMempoolEventStreamStart, CanonicalMempoolSnapshotStart,
    CanonicalOwnerCheckpointAdmission, CanonicalOwnerCheckpointEvidence,
    CanonicalPrimaryPublication, CanonicalPrimaryShare, CanonicalPublishedEpoch,
    CanonicalReadyStoreSummary, CanonicalReorgPolicy, CanonicalReplacementBlock,
    CanonicalReplayRangeScan, CanonicalReplayScan, CanonicalReplaySliceScan,
    CanonicalReplaySliceSource, CanonicalRetainedEvent, CanonicalSecondaryCatchupOutcome,
    CanonicalSequenceCheckpoint, CanonicalStoreBuildError, CanonicalStoreBuildPlan,
    CanonicalStoreBuildPlanError, CanonicalStoreBuildState, CanonicalStoreDamage,
    CanonicalStoreDamageSite, CanonicalStoreError, CanonicalStoreReadyEvidence,
    CanonicalStoreRequirements, CanonicalStoredData, CanonicalStoredSet,
    CanonicalSubtreeRootLoadCoverage, CanonicalSubtreeRootLoadEvidence,
    ConstructionTreeStateCheckpointPolicy, DEFAULT_CANONICAL_EVENT_RETENTION_MAX_DELETED_EVENTS,
    DEFAULT_CANONICAL_EVENT_RETENTION_MAX_INSPECTED_EVENTS, DEFAULT_REORG_WINDOW_BLOCKS,
    DEFAULT_SETTLED_SEGMENT_BLOCKS, DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS,
    DEFAULT_SPENT_OUTPUT_RUN_MAX_BYTES, DensifiedTreeStateStride, DisplacedBlockCursor,
    DisplacedBlockSummaryPage, DisplacedFinalRootPage, DisplacedRootCursor,
    EncodedCompactBlockLink, EncodedCompactBlockOutput, EncodedCompactBlockPayload,
    EncodedCompactBlockRange, EncodedCompactBlockRangeRequest, EncodedSpentOutputRecord,
    HeightOrder, InadmissibleActivationSchedule, LocatedTransactionBlob,
    MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS, MAX_SPENT_OUTPUT_RUN_BLOCKS,
    MAX_TREE_STATE_STRIDE_SCAN_READS, MempoolEventHeadSubscription, MempoolEventReadCounts,
    ObservedCanonicalReplaySequence, PreparedCanonicalBaselinePublication, ProjectionBuildAnchor,
    ProjectionBuildLease, ProjectionBuildLeaseId, RocksDbCanonicalBuilder,
    RocksDbCanonicalPrimarySnapshot, RocksDbCanonicalSecondary, RocksDbCanonicalStore,
    RocksDbTreeStateVerifier, SPENT_OUTPUT_READ_BATCH_BLOCKS, SchemaUpgrade, ServedTreeState,
    SpentOutputBlockVisitor, SpentOutputCommit, SpentOutputRecordRow, SpentOutputResolutionCounts,
    SpentOutputResolver, SpentOutputRun, SpentOutputSource, StoredCheckpointFrontier,
    StoredTreeStateCheckpoint, TREE_STATE_CHECKPOINT_STRIDE, TreeStateCheckpointMismatch,
    TreeStateCheckpointMismatchKind, TreeStateCheckpointRowVerification,
    TreeStateCheckpointSelection, TreeStateCheckpointVerification, TreeStateLookup,
    TreeStateReplay, TreeStateReplayOutcome, TreeStateStride, TreeStateStrideCommit,
    TreeStateStrideScan, TreeStateVerificationError, ValidatedRocksDbCanonicalBuild,
    next_spent_output_run_range, spent_output_run_start, verify_stored_tree_state_checkpoint,
};
pub use cgroup_memory::{
    CgroupMemorySnapshot, container_memory_budget_bytes, container_memory_snapshot,
};
pub use chain_event::{
    ChainEpochCommitted, ChainEvent, ChainEventEnvelope, ChainEventHistoryRequest,
    ChainEventsResumePoint, ChainRangeReverted, DEFAULT_MAX_CHAIN_EVENT_HISTORY_EVENTS,
    chain_event_family_tip,
};
pub use event_stream::{
    ChainEventStreamResume, EventEnvelope, EventStreamStartPosition, run_event_stream,
};
pub use event_stream_wire::{
    chain_event_stream_family_from_request, event_stream_start_from_request,
};
pub use format::{
    AddressOutputCursorPayload, CHAIN_EVENT_LOCATOR_MAX, ChainEventCursorAnchor,
    ChainEventCursorPayload, ChainEventLocator, ChainEventStreamFamily, MempoolEventCursorPayload,
    SNAPSHOT_PAGE_CURSOR_LEN, STORE_LINEAGE_ID_LEN, STREAM_CURSOR_TOKEN_V1_LEN,
    SnapshotPageCursorAnchor, SnapshotPageCursorPayload, StoreLineageId, StreamCursorError,
    StreamCursorTokenV1, StreamTokenAuthenticator, decode_mempool_entry,
    decode_mempool_event_envelope_for_sequence, encode_mempool_entry,
    encode_mempool_event_envelope,
};
pub use kv::{
    BoundedIoExecutor, BoundedReadSnapshot, BoundedRocksDbOpen, DEFAULT_MAX_READ_SNAPSHOT_LIFETIME,
    ReadSnapshotTracker, ResourceGaugeThrottle, RocksDbInstanceMemory, RocksDbIoMode,
    RocksDbOpenResources, RocksDbOpenRole, RocksDbResourceGaugeInputs, SharedBlockCache,
    SharedSecondaryResources, StoreRole, build_block_based_table_factory,
    build_point_lookup_block_based_table_factory, is_missing_table_file_error,
    keep_blocks_of_dropped_table_files, open_bounded_rocksdb, open_bounded_rocksdb_read_only_probe,
    record_instance_memory_gauges, record_rocksdb_resource_gauges,
    record_shared_block_cache_gauges,
};
pub use mempool_event::{MempoolEvent, MempoolEventEnvelope, MempoolEventPosition};
pub use mempool_event_store::{
    DEFAULT_MAX_MEMPOOL_EVENT_HISTORY_EVENTS, MempoolEventHistoryRequest,
    MempoolEventRetentionConfig, MempoolEventRetentionReport, MempoolEventRetentionStepBudget,
    MempoolEventRetentionStepOutcome, MempoolEventRetentionStepStop,
};
pub use positional_source::{ByteRange, PositionalByteSource};
pub use proto_codec::{
    ChainEventEncodeError, MempoolDecodeError, block_tip_message, chain_epoch_from_message,
    chain_epoch_message, chain_event_envelope_message, chain_event_stream_family_from_message,
    chain_value_pools_at_tip_message, chain_view_message, compact_block_from_message,
    compact_block_message, decode_compact_block_artifact, encode_compact_block_artifact,
    event_stream_start_from_message, event_stream_start_message, mempool_entry_from_message,
    mempool_entry_message, mempool_event_envelope_from_message, mempool_event_envelope_message,
    outpoint_message, stream_cursor_from_message_bytes, transparent_spend_message,
};
pub use raw_blob_retention::RawBlobRetention;
pub use rocksdb_resource_budget::{RocksDbResourceBudget, RocksDbStatisticsLevel};
pub use settled_raw_block_segment::{
    RawBlockSegmentIdentity, SettledRawBlockSegmentError, SettledRawBlockSegmentIndex,
    SettledRawBlockSegmentOpenOptions, SettledRawBlockSegmentReader, SettledRawBlockSegmentWriter,
};
pub use settled_segment_metrics::{SettledSegmentIntegrity, SettledShieldedFrameCheckMetrics};
pub use settled_shielded_segment::{
    SettledShieldedSegmentError, SettledShieldedSegmentIndex, SettledShieldedSegmentOpenOptions,
    SettledShieldedSegmentReader, SettledShieldedSegmentWriter, ShieldedProjectionSelection,
    ShieldedSegmentIdentity,
};
pub use settled_supplement_segment::{
    CompactBlockSpliceSelection, SettledSupplementSegmentError, SettledSupplementSegmentIndex,
    SettledSupplementSegmentOpenOptions, SettledSupplementSegmentReader,
    SettledSupplementSegmentWriteOptions, SettledSupplementSegmentWriter,
    SupplementSegmentIdentity,
};
pub use store_error::ArtifactFamily;
pub(crate) use store_error::StoreError;

/// Returns cached point-read `RocksDB` options for serving and primary readers.
#[must_use]
pub fn cached_point_read_options() -> rust_rocksdb::ReadOptions {
    canonical_store::settled_segments::store_access::cached_read_options()
}
