//! Canonical writer, artifact builders, and ingest-side workers for Zinder.
//!
//! This crate owns deterministic conversion from upstream node source values into
//! canonical artifacts and the writer that constructs and follows the canonical
//! store. Node I/O belongs to `zinder-source`; durable writes belong to
//! `zinder-store`.

mod artifact_builder;
mod background_pass;
mod chain_ingest;
mod memory_pressure;
mod mempool;
mod node_failover;
mod phase;
mod retained_history;
pub mod runtime;
mod runtime_config;
mod source_recovery;
mod source_tip_wake;
mod spent_output_recording;
mod subtree_verification;
mod tree_state_densification;
mod tree_state_verification;
mod upstream_health_probe;
mod writer;

pub use artifact_builder::{
    BlockMismatchField, CanonicalBlockConstructionError, CommitmentTreeSizes,
    PositionedCanonicalBlock, PreparedCanonicalBlock, RawBlobPolicy, RetainedRawBlobs,
    position_canonical_block, prepare_canonical_block,
};
pub use chain_ingest::{IngestError, NodeSourceKind};
pub use memory_pressure::{
    DEFAULT_RUNTIME_MEMORY_METRICS_INTERVAL, spawn_runtime_memory_metrics_task,
};
pub use mempool::{
    DEFAULT_RECONCILIATION_BATCH_TARGET_RAW_TRANSACTION_BYTES, LiveMempoolOwner,
    LiveMempoolSnapshotPage, MempoolApplyOutcome, MempoolEntryBuildError, MempoolIndex,
    MempoolReadyGate, MempoolReadySignal, MempoolRetentionSettings, MempoolSnapshotPage,
    ObservedNodeEndpoint, build_mempool_entry, mempool_ready_channel, run_live_mempool_owner,
    run_mempool_retention,
};
pub use node_failover::{
    AdmittedEndpoint, EndpointAdmission, EndpointExclusion, FailoverReadiness, IneligibleReason,
    NoNodeEndpointAdmitted, NodeEndpointAdmissions, NodeEndpointMonitor, NodeEndpointState,
    NodeEndpointSwitch, NodeFailover, NodeFailoverPolicy, REQUIRED_INGEST_NODE_CAPABILITIES,
    check_single_endpoint_genesis, check_single_endpoint_retained_history,
    missing_required_capability, spawn_node_endpoint_monitor,
};
pub use phase::classify_phase;
pub use retained_history::{
    RetainedHistoryRequirement, RetainedHistoryShortfall, RetainedHistoryVerdict,
    required_recovery_floor,
};
pub use runtime_config::{
    CanonicalConstructionSettings, CanonicalFollowSettings, CanonicalRunOverrides,
    DEFAULT_TIP_FOLLOW_LAG_THRESHOLD_BLOCKS, HistoricalWorkGate, IngestRuntimeConfig,
    MempoolIngestSettings, PhaseClassificationConfig,
};
pub use source_tip_wake::{
    SOURCE_TIP_RESUBSCRIBE_MAX_BACKOFF, SOURCE_TIP_RESUBSCRIBE_MIN_BACKOFF,
    SourceTipResubscribeBackoff, SourceTipWake, spawn_source_tip_subscription,
};
pub use spent_output_recording::{
    SpentOutputRecordingContext, SpentOutputRunWriteError, SpentOutputRunWriter,
    spawn_spent_output_recording_task,
};
pub use tree_state_densification::{
    DEFAULT_TREE_STATE_COMMITMENT_BUDGET, DEFAULT_TREE_STATE_DENSIFICATION_MAX_BLOCKS_PER_SECOND,
    DEFAULT_TREE_STATE_DENSIFICATION_WORKERS, TREE_STATE_DENSIFICATION_WATERMARK_FILE,
    TreeStateDensificationConfig, TreeStateDensificationContext, TreeStateStrideWriteError,
    TreeStateStrideWriter, spawn_tree_state_densification_task,
};
pub use tree_state_verification::{
    CanonicalStoreDamage, CanonicalStoreDamageSignal, CanonicalStoreDamageSite,
    DEFAULT_TREE_STATE_VERIFICATION_MAX_ROWS_PER_SECOND, TREE_STATE_VERIFICATION_WATERMARK_FILE,
    TreeStateVerificationConfig, TreeStateVerificationContext, spawn_tree_state_verification_task,
};
pub use upstream_health_probe::spawn_upstream_health_probe_task;
pub use writer::construction::{
    CanonicalBlockLoadOutcome, CanonicalConstructionConfig, CanonicalConstructionError,
    CanonicalPipelineLimits, CanonicalPipelineLimitsError, CanonicalSourceLoadOutcome,
    load_fresh_canonical, load_fresh_canonical_blocks, load_fresh_canonical_source_families,
};
pub use writer::control::{
    CANONICAL_CONTROL_COMMAND_CAPACITY, CanonicalCheckpointStagingRoot, CanonicalControlCommand,
    CanonicalControlGrpcAdapter, CanonicalControlHandle, CanonicalProbeReply,
    canonical_control_channel,
};
pub use writer::follow::{
    CanonicalFollowConfig, CanonicalFollowError, CanonicalFollower, CanonicalReorgWindowExceeded,
    CheckpointComponent, DEFAULT_MAX_REPLACEMENT_BYTES, follow_canonical_tip,
    follow_canonical_tip_with_control,
};
pub use writer::ingest_control::{
    CanonicalIngestControlGrpcAdapter,
    MAX_MEMPOOL_SNAPSHOT_PAGE_SIZE as CANONICAL_WRITER_MAX_MEMPOOL_SNAPSHOT_PAGE_SIZE,
    MAX_MEMPOOL_SNAPSHOT_RESPONSE_BYTES as CANONICAL_WRITER_MAX_MEMPOOL_SNAPSHOT_RESPONSE_BYTES,
};
pub use writer::upgrade_park::DEFAULT_UPGRADE_PARK_RECHECK_INTERVAL;
pub use writer::{
    CanonicalWriterConfig, CanonicalWriterError, admit_canonical_store,
    configured_first_available_height, follow_admitted_canonical_store, read_ready_store_summary,
    run_canonical_writer, run_canonical_writer_with_control, upgrade_store_schema,
};
pub use zinder_runtime::container_memory_budget_bytes;
