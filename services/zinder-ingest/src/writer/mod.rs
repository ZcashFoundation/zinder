//! Canonical construction, admission, and follower handoff.

pub(crate) mod construction;
pub(crate) mod control;
pub(crate) mod follow;
pub(crate) mod freshness;
pub(crate) mod ingest_control;
pub(crate) mod postgres_writer;
pub(crate) mod upgrade_park;

use std::{ffi::OsString, path::PathBuf, sync::Arc, time::Duration};

use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, BlockId, NetworkUpgradeActivations, UnixTimestampMillis};
use zinder_runtime::{ComposedReadiness, IngestPhase, ReadinessState};
use zinder_source::{NodeSource, SourceError};
use zinder_store::{
    CanonicalActivationSchedule, CanonicalBaselinePublication, CanonicalBuildLock,
    CanonicalReadyStoreSummary, CanonicalReorgPolicy, CanonicalStoreBuildPlan,
    CanonicalStoreBuildPlanError, CanonicalStoreError, RawBlobRetention, RocksDbCanonicalBuilder,
    RocksDbCanonicalStore, RocksDbResourceBudget, TreeStateCheckpointSelection,
    store_header_file::{self, StoreLocationError},
};

use crate::{
    CanonicalConstructionConfig, CanonicalConstructionError, CanonicalControlCommand,
    CanonicalFollowConfig, CanonicalFollowError, CanonicalFollower, follow_canonical_tip,
    follow_canonical_tip_with_control,
};
use construction::{
    load_fresh_canonical_until_cancelled, progress::ConstructionProgress,
    record_construction_cancelled, record_construction_phase,
};

/// Complete concrete configuration for the first `RocksDB` single-host writer.
#[derive(Clone, Debug)]
pub struct CanonicalWriterConfig {
    /// Final canonical store path.
    pub storage_path: PathBuf,
    /// Bounded `RocksDB` resources for construction, following, and reopen.
    pub resource_budget: RocksDbResourceBudget,
    /// Bounded source and preparation settings for fresh construction.
    pub construction: CanonicalConstructionConfig,
    /// Optional authenticated predecessor for a checkpointed build.
    pub checkpoint_height: Option<BlockHeight>,
    /// Immutable raw-byte retention contract for fresh construction and reopen.
    pub raw_blob_retention: RawBlobRetention,
    /// Whether the store keeps consensus headers and history-proof rows.
    ///
    /// Fixed when the store is built from genesis; reopening a store built
    /// with the other setting fails instead of rebuilding it.
    pub light_client_proofs: bool,
    /// Reorg window depth, which also places fresh construction's build tip,
    /// and so the baseline settled tip, this far below the node's tip.
    pub reorg_window_blocks: u32,
    /// Optional checkpoints beyond the 100-block cadence and the build tip.
    pub tree_state_checkpoint_selection: Option<TreeStateCheckpointSelection>,
    /// Continuous follower policy.
    pub follow: CanonicalFollowConfig,
}

/// Failure while opening or constructing the canonical writer.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CanonicalWriterError {
    /// The configured store path could not be inspected.
    #[error("canonical writer path {path:?} is unavailable: {source}")]
    PathUnavailable {
        /// Path being inspected or changed.
        path: PathBuf,
        /// Underlying filesystem failure.
        #[source]
        source: std::io::Error,
    },
    /// The source could not provide an identity needed before construction.
    #[error(transparent)]
    Source(#[from] SourceError),
    /// The fixed construction range was invalid.
    #[error(transparent)]
    BuildPlan(#[from] CanonicalStoreBuildPlanError),
    /// Fresh canonical loading or validation failed.
    #[error(transparent)]
    Construction(#[from] CanonicalConstructionError),
    /// Canonical store admission, publication, or readback failed.
    #[error(transparent)]
    Store(#[from] CanonicalStoreError),
    /// PostgreSQL canonical writer admission, construction, or publish failed.
    #[error(transparent)]
    PostgresStore(#[from] zinder_postgres::PostgresStoreError),
    /// External settled-segment object store initialization or upload failed.
    #[error(transparent)]
    SegmentStore(#[from] zinder_segment_store::SegmentBlobError),
    /// The checkpoint cannot yet have a retained successor at the observed source tip.
    #[error(
        "source tip {source_tip:?} has not advanced beyond canonical checkpoint {checkpoint_height:?}"
    )]
    CheckpointNotBehindSource {
        /// Configured authenticated predecessor height.
        checkpoint_height: BlockHeight,
        /// Latest atomic source observation.
        source_tip: BlockId,
    },
    /// A READY store omits canonical history required by this invocation.
    #[error(
        "canonical READY store starts at height {actual_first_available_height:?}, after configured required height {required_first_available_height:?}"
    )]
    InsufficientRetainedHistory {
        /// Earliest height the current configuration requires.
        required_first_available_height: BlockHeight,
        /// Earliest height retained by the admitted READY store.
        actual_first_available_height: BlockHeight,
    },
    /// No READY store exists and the node does not report archive storage,
    /// so nothing shows it can supply every block construction reads.
    #[error(
        "constructing a canonical store needs a node that reports archive storage, but the node reports {storage_mode:?}"
    )]
    ConstructionSourceNotArchive {
        /// Storage the node reported.
        storage_mode: zinder_source::NodeStorageMode,
    },
    /// Continuous following failed after READY admission.
    #[error(transparent)]
    Follow(#[from] CanonicalFollowError),
    /// A staged READY store changed identity while it was installed and cold-reopened.
    #[error("installed canonical READY fence differs from staged publication")]
    InstalledFenceMismatch,
    /// The writer opened a store without admitting a network-upgrade schedule.
    #[error("canonical writer did not admit a network-upgrade schedule")]
    NetworkUpgradeScheduleNotAdmitted,
    /// The private canonical-control server stopped while the writer was still running.
    #[error("canonical control server failed: {reason}")]
    ControlServer {
        /// Redacted tonic transport failure and its causes.
        reason: String,
    },
    /// The live mempool owner stopped while the canonical writer was still running.
    #[error("live mempool owner failed: {reason}")]
    MempoolOwner {
        /// Bounded task-completion diagnostic.
        reason: String,
    },
    /// Durable mempool-event retention stopped while the canonical writer was
    /// still running.
    #[error("mempool retention task failed: {reason}")]
    MempoolRetention {
        /// Bounded task-completion diagnostic.
        reason: String,
    },
    /// A required ingest background worker stopped while the canonical writer was still running.
    #[error("ingest background worker '{worker}' failed: {reason}")]
    BackgroundWorker {
        /// Name of the background worker task that stopped.
        worker: &'static str,
        /// Why the worker stopped or panicked.
        reason: String,
    },
    /// The blocking task that publishes a freshly constructed store failed.
    #[error("canonical publication task failed: {reason}")]
    PublicationTaskFailed {
        /// Tokio blocking-task failure.
        reason: String,
    },
    /// The blocking task that upgrades the store's schema failed.
    #[error("canonical schema upgrade task failed: {reason}")]
    SchemaUpgradeTaskFailed {
        /// Tokio blocking-task failure.
        reason: String,
    },
    /// Shutdown was requested before the writer admitted a READY store.
    ///
    /// This is a clean stop. An unpublished construction restarts on the next
    /// start, and a staged READY store is installed then.
    #[error("canonical writer was cancelled before admitting a READY store")]
    Cancelled,
}

/// Opens or freshly constructs the canonical store, then follows Zebra.
///
/// The writer publishes its construction and follow observations as the
/// admission state of `readiness`. Other readiness owners, such as the
/// upstream health probe, publish separate inputs that these writes cannot
/// clear.
pub async fn run_canonical_writer<Source>(
    source: &Source,
    network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    config: CanonicalWriterConfig,
    readiness: &ComposedReadiness,
    cancel: &CancellationToken,
) -> Result<RocksDbCanonicalStore, CanonicalWriterError>
where
    Source: NodeSource + Clone,
{
    Box::pin(run_canonical_writer_with_control(
        source,
        network_upgrade_activations,
        config,
        readiness,
        cancel,
        None,
    ))
    .await
}

/// Opens or constructs the one canonical primary, then follows while serving
/// commands from the private canonical-control channel.
#[expect(
    clippy::too_many_arguments,
    reason = "the controlled variant preserves the established writer dependency boundary while adding only the optional owner command receiver"
)]
pub async fn run_canonical_writer_with_control<Source>(
    source: &Source,
    network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    config: CanonicalWriterConfig,
    readiness: &ComposedReadiness,
    cancel: &CancellationToken,
    control_commands: Option<mpsc::Receiver<CanonicalControlCommand>>,
) -> Result<RocksDbCanonicalStore, CanonicalWriterError>
where
    Source: NodeSource + Clone,
{
    let build_lock = CanonicalBuildLock::acquire(&config.storage_path)?;
    let store = admit_canonical_store_with_lock(
        source,
        network_upgrade_activations,
        &config,
        readiness,
        cancel,
        &build_lock,
    )
    .await?;
    Box::pin(follow_admitted_canonical_store(
        store,
        source,
        config.follow,
        readiness,
        cancel,
        control_commands,
    ))
    .await
}

/// Admits the READY canonical primary, first recovering a staged build or
/// constructing a fresh store when none exists.
///
/// Acquires the canonical [`CanonicalBuildLock`] before reading store or
/// staging state or deleting anything, and holds it through recovery,
/// construction, publication, installation, and cold reopen.
///
/// Returns [`CanonicalWriterError::Cancelled`] when `cancel` fires before
/// admission. Construction stops at its next block boundary, except that SST
/// finalization and publication, which cannot be interrupted, finish first.
/// When it returns, no construction work is still using `RocksDB`.
pub async fn admit_canonical_store<Source>(
    source: &Source,
    network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    config: &CanonicalWriterConfig,
    readiness: &ComposedReadiness,
    cancel: &CancellationToken,
) -> Result<RocksDbCanonicalStore, CanonicalWriterError>
where
    Source: NodeSource + Clone,
{
    let build_lock = CanonicalBuildLock::acquire(&config.storage_path)?;
    admit_canonical_store_with_lock(
        source,
        network_upgrade_activations,
        config,
        readiness,
        cancel,
        &build_lock,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "shares admission across execute_ingest, run_canonical_writer_with_control, and admit_canonical_store under one held build lock"
)]
pub(crate) async fn admit_canonical_store_with_lock<Source>(
    source: &Source,
    network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    config: &CanonicalWriterConfig,
    readiness: &ComposedReadiness,
    cancel: &CancellationToken,
    build_lock: &CanonicalBuildLock,
) -> Result<RocksDbCanonicalStore, CanonicalWriterError>
where
    Source: NodeSource + Clone,
{
    if let Some(store) = open_existing_store(network_upgrade_activations.as_ref(), config)? {
        return Ok(store);
    }
    let staging_path = construction_staging_path(&config.storage_path);
    if let Some(store) = recover_staged_store(
        &staging_path,
        network_upgrade_activations.as_ref(),
        config,
        build_lock,
    )? {
        return Ok(store);
    }
    cancel
        .run_until_cancelled(require_archive_construction_source(
            source,
            config.construction.request_timeout,
        ))
        .await
        .ok_or(CanonicalWriterError::Cancelled)??;
    construct_fresh_store(
        source,
        network_upgrade_activations.as_ref(),
        config,
        readiness,
        cancel,
        build_lock,
    )
    .await
}

/// Refuses to construct a store from a node that does not report archive
/// storage.
///
/// Construction reads every block from genesis, so only an archive node can
/// build a store. This check holds the rule for every caller that reaches
/// construction, runtime admission or not: a pruned node, a contradictory
/// report, and a node that reports no storage mode are all refused.
///
/// The read is bounded by `request_timeout`, and a read that times out fails
/// like an unavailable node.
pub(crate) async fn require_archive_construction_source<Source>(
    source: &Source,
    request_timeout: Duration,
) -> Result<(), CanonicalWriterError>
where
    Source: NodeSource,
{
    let storage_mode = tokio::time::timeout(request_timeout, source.fetch_storage_mode())
        .await
        .map_err(|_| SourceError::NodeUnavailable {
            reason: format!("node storage-mode read exceeded {request_timeout:?}"),
        })??;
    if storage_mode == zinder_source::NodeStorageMode::Archive {
        Ok(())
    } else {
        Err(CanonicalWriterError::ConstructionSourceNotArchive { storage_mode })
    }
}

/// Reads the READY store [`admit_canonical_store`] will admit, without
/// opening its primary.
///
/// That is the store at `storage_path` or, when none exists, a published
/// construction staged beside it, which admission recovers first. Returns
/// `None` when admission will construct a fresh store. The writer checks node
/// endpoints against it before choosing one to start on.
pub fn read_ready_store_summary(
    storage_path: &std::path::Path,
) -> Result<Option<CanonicalReadyStoreSummary>, CanonicalWriterError> {
    let build_lock = CanonicalBuildLock::acquire(storage_path)?;
    read_ready_store_summary_with_lock(storage_path, &build_lock)
}

pub(crate) fn read_ready_store_summary_with_lock(
    storage_path: &std::path::Path,
    _build_lock: &CanonicalBuildLock,
) -> Result<Option<CanonicalReadyStoreSummary>, CanonicalWriterError> {
    if path_exists(storage_path)? {
        return Ok(RocksDbCanonicalStore::read_ready_summary(storage_path)?);
    }
    let staging_path = construction_staging_path(storage_path);
    if !path_exists(&staging_path)? || staging_is_empty(&staging_path)? {
        return Ok(None);
    }
    Ok(RocksDbCanonicalStore::read_ready_summary(&staging_path)?)
}

/// Upgrades the store [`read_ready_store_summary`] will read to this binary's
/// schema, in place.
///
/// Acquires the canonical [`CanonicalBuildLock`] before inspecting paths,
/// upgrading, or removing unpublished staging. A staged construction that
/// never finished is removed instead, and admission constructs it again.
///
/// # Errors
///
/// Returns [`CanonicalWriterError::Cancelled`] when `stop` ends the upgrade
/// early. The next start continues it.
pub fn upgrade_store_schema(
    storage_path: &std::path::Path,
    network: zinder_core::Network,
    resource_budget: zinder_store::RocksDbResourceBudget,
    stop: impl Fn() -> bool,
) -> Result<(), CanonicalWriterError> {
    let build_lock = CanonicalBuildLock::acquire(storage_path)?;
    upgrade_store_schema_with_lock(storage_path, network, resource_budget, &build_lock, stop)
}

pub(crate) fn upgrade_store_schema_with_lock(
    storage_path: &std::path::Path,
    network: zinder_core::Network,
    resource_budget: zinder_store::RocksDbResourceBudget,
    build_lock: &CanonicalBuildLock,
    stop: impl Fn() -> bool,
) -> Result<(), CanonicalWriterError> {
    let staging_path = construction_staging_path(storage_path);
    let staged = !path_exists(storage_path)?;
    if !staged {
        sync_installed_store(storage_path)?;
    }
    let path = if staged { &staging_path } else { storage_path };
    match RocksDbCanonicalStore::upgrade_schema_with_lock(
        path,
        network,
        resource_budget,
        build_lock,
        stop,
    ) {
        Ok(zinder_store::SchemaUpgrade::Stopped) => Err(CanonicalWriterError::Cancelled),
        Err(CanonicalStoreError::StoreNotReady { .. }) if staged => {
            remove_unpublished_staging(path, build_lock)
        }
        Ok(_) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Reports whether construction stopped before it created a database.
fn staging_is_empty(staging_path: &std::path::Path) -> Result<bool, CanonicalWriterError> {
    store_header_file::holds_no_database(staging_path).map_err(
        |StoreLocationError { path, source }| CanonicalWriterError::PathUnavailable {
            path,
            source,
        },
    )
}

/// Follows the node from an admitted READY store until `cancel` fires,
/// serving canonical-control commands when a receiver is supplied.
#[expect(
    clippy::too_many_arguments,
    reason = "following keeps the writer dependency boundary of run_canonical_writer_with_control after admission"
)]
pub async fn follow_admitted_canonical_store<Source>(
    store: RocksDbCanonicalStore,
    source: &Source,
    follow: CanonicalFollowConfig,
    readiness: &ComposedReadiness,
    cancel: &CancellationToken,
    control_commands: Option<mpsc::Receiver<CanonicalControlCommand>>,
) -> Result<RocksDbCanonicalStore, CanonicalWriterError>
where
    Source: NodeSource + Clone,
{
    let admitted_activations = admitted_network_upgrade_activations(&store)?;
    let follower = CanonicalFollower::new(source, admitted_activations, follow, readiness, cancel);
    let store = match control_commands {
        Some(control_commands) => {
            follow_canonical_tip_with_control(store, follower, control_commands).await?
        }
        None => follow_canonical_tip(store, follower).await?,
    };
    Ok(store)
}

fn admitted_network_upgrade_activations(
    store: &RocksDbCanonicalStore,
) -> Result<Arc<NetworkUpgradeActivations>, CanonicalWriterError> {
    store
        .network_upgrade_activations()
        .cloned()
        .map(Arc::new)
        .ok_or(CanonicalWriterError::NetworkUpgradeScheduleNotAdmitted)
}

fn open_existing_store(
    network_upgrade_activations: &NetworkUpgradeActivations,
    config: &CanonicalWriterConfig,
) -> Result<Option<RocksDbCanonicalStore>, CanonicalWriterError> {
    if !path_exists(&config.storage_path)? {
        return Ok(None);
    }
    sync_installed_store(&config.storage_path)?;
    let mut store = open_writer_store(&config.storage_path, network_upgrade_activations, config)?;
    validate_retained_history_coverage(&store, config)?;
    store.accept_admission();
    tracing::info!(
        target: "zinder::ingest",
        event = "canonical_ready_store_reopened",
        storage_path = %config.storage_path.display(),
        visible_tip_height = store.event_fence().visible_tip().height.value(),
        chain_epoch = store.event_fence().chain_epoch_id().value(),
        chain_event_sequence = store.event_fence().chain_event_sequence(),
        network_upgrade_schedule_revision = store
            .network_upgrade_schedule()
            .map_or(0, CanonicalActivationSchedule::revision),
        "reopened the authenticated canonical fence"
    );
    Ok(Some(store))
}

fn recover_staged_store(
    staging_path: &std::path::Path,
    network_upgrade_activations: &NetworkUpgradeActivations,
    config: &CanonicalWriterConfig,
    build_lock: &CanonicalBuildLock,
) -> Result<Option<RocksDbCanonicalStore>, CanonicalWriterError> {
    if !path_exists(staging_path)? {
        discard_unpublished_block_load_staging(staging_path, build_lock)?;
        return Ok(None);
    }
    if remove_empty_construction_staging(staging_path, build_lock)? {
        return Ok(None);
    }
    match open_writer_store(staging_path, network_upgrade_activations, config) {
        Ok(staged_ready) => {
            validate_retained_history_coverage(&staged_ready, config)?;
            drop(staged_ready);
            install_staged_store(staging_path, &config.storage_path, build_lock)?;
            let mut store =
                open_writer_store(&config.storage_path, network_upgrade_activations, config)?;
            validate_retained_history_coverage(&store, config)?;
            store.accept_admission();
            Ok(Some(store))
        }
        Err(CanonicalWriterError::Store(CanonicalStoreError::StoreNotReady { .. })) => {
            remove_unpublished_staging(staging_path, build_lock)?;
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn open_writer_store(
    path: &std::path::Path,
    network_upgrade_activations: &NetworkUpgradeActivations,
    config: &CanonicalWriterConfig,
) -> Result<RocksDbCanonicalStore, CanonicalWriterError> {
    Ok(RocksDbCanonicalStore::open_ready_for_writer(
        path,
        network_upgrade_activations,
        config.raw_blob_retention,
        CanonicalReorgPolicy::new(config.reorg_window_blocks)?,
        config.resource_budget,
        config.light_client_proofs,
    )?)
}

fn remove_empty_construction_staging(
    staging_path: &std::path::Path,
    build_lock: &CanonicalBuildLock,
) -> Result<bool, CanonicalWriterError> {
    if !staging_is_empty(staging_path)? {
        return Ok(false);
    }
    discard_unpublished_block_load_staging(staging_path, build_lock)?;
    std::fs::remove_dir_all(staging_path).map_err(|source| {
        CanonicalWriterError::PathUnavailable {
            path: staging_path.to_path_buf(),
            source,
        }
    })?;
    tracing::warn!(
        target: "zinder::ingest",
        event = "canonical_empty_construction_staging_removed",
        staging_path = %staging_path.display(),
        "removed an empty writer-owned construction staging directory"
    );
    Ok(true)
}

fn remove_unpublished_staging(
    staging_path: &std::path::Path,
    build_lock: &CanonicalBuildLock,
) -> Result<(), CanonicalWriterError> {
    discard_unpublished_block_load_staging(staging_path, build_lock)?;
    std::fs::remove_dir_all(staging_path).map_err(|source| {
        CanonicalWriterError::PathUnavailable {
            path: staging_path.to_path_buf(),
            source,
        }
    })?;
    tracing::warn!(
        target: "zinder::ingest",
        event = "canonical_unpublished_construction_restarted",
        staging_path = %staging_path.display(),
        "removed an unpublished writer-owned construction staging directory"
    );
    Ok(())
}

fn discard_unpublished_block_load_staging(
    staging_path: &std::path::Path,
    build_lock: &CanonicalBuildLock,
) -> Result<(), CanonicalWriterError> {
    if RocksDbCanonicalBuilder::discard_unpublished_block_load_staging_with_lock(
        staging_path,
        build_lock,
    )? {
        tracing::warn!(
            target: "zinder::ingest",
            event = "canonical_unpublished_block_load_staging_discarded",
            canonical_build_path = %staging_path.display(),
            "discarded unpublished writer-owned canonical block-load staging"
        );
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "fresh construction keeps the caller's held canonical build lock across build, publication, installation, and cold reopen"
)]
async fn construct_fresh_store<Source>(
    source: &Source,
    network_upgrade_activations: &NetworkUpgradeActivations,
    config: &CanonicalWriterConfig,
    readiness: &ComposedReadiness,
    cancel: &CancellationToken,
    build_lock: &CanonicalBuildLock,
) -> Result<RocksDbCanonicalStore, CanonicalWriterError>
where
    Source: NodeSource + Clone,
{
    let staging_path = construction_staging_path(&config.storage_path);
    let staging_path = staging_path.as_path();
    readiness.publish_admission(
        ReadinessState::syncing(None, None, None).with_phase(IngestPhase::BulkCatchup),
    );
    let range_started_at = std::time::Instant::now();
    let Some(construction_range) = cancel
        .run_until_cancelled(resolve_construction_range(
            source,
            network_upgrade_activations,
            config,
        ))
        .await
    else {
        record_construction_cancelled("construction_range");
        return Err(CanonicalWriterError::Cancelled);
    };
    let ResolvedConstructionRange {
        build_plan,
        build_tip,
        source_tip,
    } = construction_range?;
    record_construction_phase("construction_range", range_started_at);
    let progress = ConstructionProgress::start(&build_plan, Some(readiness.clone()));
    let builder = create_fresh_canonical_builder(staging_path, build_plan, config, build_lock)?;
    tracing::info!(
        target: "zinder::ingest",
        event = "canonical_fresh_construction_started",
        staging_path = %staging_path.display(),
        fixed_tip_height = build_tip.height.value(),
        tree_state_checkpoint_selection = ?config.tree_state_checkpoint_selection,
        "started canonical construction"
    );
    warn_if_every_block_construction_lacks_qualified_cpus(config.tree_state_checkpoint_selection);
    let loaded = Box::pin(load_fresh_canonical_until_cancelled(
        builder,
        source,
        &config.construction,
        construction::FreshCanonicalLoadOptions {
            cancel,
            progress: Some(progress),
            known_source_tip_height: Some(source_tip.height),
            node_failover: config.follow.node_failover.as_ref(),
        },
    ))
    .await
    .map_err(|error| {
        if matches!(error, CanonicalConstructionError::Cancelled) {
            CanonicalWriterError::Cancelled
        } else {
            CanonicalWriterError::Construction(error)
        }
    })?;
    let published_fence =
        publish_constructed_baseline(loaded, build_tip, staging_path.to_owned(), cancel).await?;
    install_staged_store(staging_path, &config.storage_path, build_lock)?;
    let mut store = open_writer_store(&config.storage_path, network_upgrade_activations, config)?;
    validate_retained_history_coverage(&store, config)?;
    if store.event_fence() != published_fence {
        return Err(CanonicalWriterError::InstalledFenceMismatch);
    }
    store.accept_admission();
    tracing::info!(
        target: "zinder::ingest",
        event = "canonical_fresh_construction_ready",
        storage_path = %config.storage_path.display(),
        visible_tip_height = published_fence.visible_tip().height.value(),
        chain_epoch = published_fence.chain_epoch_id().value(),
        chain_event_sequence = published_fence.chain_event_sequence(),
        construction_tree_state_checkpoint_policy = ?store.construction_tree_state_checkpoint_policy(),
        "published and cold-reopened the canonical baseline"
    );
    Ok(store)
}

fn create_fresh_canonical_builder(
    staging_path: &std::path::Path,
    build_plan: CanonicalStoreBuildPlan,
    config: &CanonicalWriterConfig,
    build_lock: &CanonicalBuildLock,
) -> Result<RocksDbCanonicalBuilder, CanonicalStoreError> {
    let builder = RocksDbCanonicalBuilder::create_fresh_with_lock(
        staging_path,
        build_plan,
        config.resource_budget,
        build_lock,
    )?;
    if let Some(selection) = config.tree_state_checkpoint_selection {
        builder.with_tree_state_checkpoint_selection(selection)
    } else {
        Ok(builder)
    }
}

/// Validates and publishes the staged build on the blocking pool.
///
/// Publication flushes and reopens `RocksDB` and cannot be interrupted, so the
/// writer waits for it even after shutdown and then returns
/// [`CanonicalWriterError::Cancelled`]. The staged READY store it leaves is
/// installed on the next start.
async fn publish_constructed_baseline(
    loaded: crate::CanonicalSourceLoadOutcome,
    settled_tip: BlockId,
    staging_path: PathBuf,
    cancel: &CancellationToken,
) -> Result<zinder_store::CanonicalEventFence, CanonicalWriterError> {
    let publication = tokio::task::spawn_blocking(move || {
        let started_at = std::time::Instant::now();
        let selection = loaded.builder.tree_state_checkpoint_selection();
        let validated = loaded.builder.prepare_trusted_fresh_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            settled_tip,
            UnixTimestampMillis::now(),
        ))?;
        let staged_ready = validated.publish_baseline(publication)?;
        if let Some(selection) = selection {
            crate::tree_state_densification::record_construction_coverage(
                &staging_path,
                &staged_ready,
                selection,
            );
        }
        crate::tree_state_verification::record_construction_verification(
            &staging_path,
            &staged_ready,
        );
        record_construction_phase("publication", started_at);
        Ok::<_, CanonicalStoreError>(staged_ready.event_fence())
    });
    let published = publication.await;
    if cancel.is_cancelled() {
        record_construction_cancelled("publication");
        return Err(CanonicalWriterError::Cancelled);
    }
    published
        .map_err(|source| CanonicalWriterError::PublicationTaskFailed {
            reason: source.to_string(),
        })?
        .map_err(CanonicalWriterError::from)
}

fn validate_retained_history_coverage(
    store: &RocksDbCanonicalStore,
    config: &CanonicalWriterConfig,
) -> Result<(), CanonicalWriterError> {
    validate_first_available_height(
        store.history_bounds().first_available_height(),
        configured_first_available_height(config.checkpoint_height),
    )
}

/// Returns the first block a store must retain to satisfy a writer configured
/// with `checkpoint_height`: genesis's successor, or the checkpoint's successor.
#[must_use]
pub fn configured_first_available_height(checkpoint_height: Option<BlockHeight>) -> BlockHeight {
    checkpoint_height.map_or(BlockHeight::new(1), |checkpoint_height| {
        BlockHeight::new(checkpoint_height.value().saturating_add(1))
    })
}

pub(crate) fn validate_first_available_height(
    actual_first_available_height: BlockHeight,
    required_first_available_height: BlockHeight,
) -> Result<(), CanonicalWriterError> {
    if actual_first_available_height > required_first_available_height {
        return Err(CanonicalWriterError::InsufficientRetainedHistory {
            required_first_available_height,
            actual_first_available_height,
        });
    }
    Ok(())
}

pub(crate) struct ResolvedConstructionRange {
    pub(crate) build_plan: CanonicalStoreBuildPlan,
    pub(crate) build_tip: BlockId,
    pub(crate) source_tip: BlockId,
}

/// Fixes the build tip and returns the build plan with that tip.
///
/// The build tip is also the baseline's settled tip, so without a lower run
/// target construction publishes the settled height that building to the
/// node's tip would, and leaves the unsettled newest blocks to the follower.
pub(crate) async fn resolve_construction_range<Source>(
    source: &Source,
    network_upgrade_activations: &NetworkUpgradeActivations,
    config: &CanonicalWriterConfig,
) -> Result<ResolvedConstructionRange, CanonicalWriterError>
where
    Source: NodeSource,
{
    let source_tip = source.tip_id().await?;
    let build_tip_height = construction_build_tip_height(
        source_tip.height,
        config.follow.target_height,
        config.reorg_window_blocks,
        config.checkpoint_height,
    );
    let build_tip = if build_tip_height == source_tip.height {
        source_tip
    } else {
        let block = source.fetch_block_at(build_tip_height).await?;
        BlockId::new(build_tip_height, block.hash)
    };
    let build_plan =
        resolve_build_plan(source, network_upgrade_activations, config, build_tip).await?;
    Ok(ResolvedConstructionRange {
        build_plan,
        build_tip,
        source_tip,
    })
}

/// Returns the height construction builds to: one reorg window below the
/// node's tip, so a reorg of the node's newest blocks cannot orphan the build.
///
/// A lower run target wins. The result never falls below the first retained
/// block or rises above the node's tip.
fn construction_build_tip_height(
    source_tip_height: BlockHeight,
    target_height: Option<BlockHeight>,
    reorg_window_blocks: u32,
    checkpoint_height: Option<BlockHeight>,
) -> BlockHeight {
    let first_retained_height = configured_first_available_height(checkpoint_height);
    let settled_on_source = source_tip_height
        .value()
        .saturating_sub(reorg_window_blocks)
        .max(first_retained_height.value())
        .min(source_tip_height.value());
    BlockHeight::new(target_height.map_or(settled_on_source, |target_height| {
        target_height.value().min(settled_on_source)
    }))
}

async fn resolve_build_plan<Source>(
    source: &Source,
    network_upgrade_activations: &NetworkUpgradeActivations,
    config: &CanonicalWriterConfig,
    fixed_tip: BlockId,
) -> Result<CanonicalStoreBuildPlan, CanonicalWriterError>
where
    Source: NodeSource,
{
    if let Some(checkpoint_height) = config.checkpoint_height {
        if fixed_tip.height <= checkpoint_height {
            return Err(CanonicalWriterError::CheckpointNotBehindSource {
                checkpoint_height,
                source_tip: fixed_tip,
            });
        }
        if checkpoint_height != BlockHeight::new(0) {
            let checkpoint = source
                .fetch_chain_checkpoint(checkpoint_height, network_upgrade_activations)
                .await?;
            return CanonicalStoreBuildPlan::checkpointed(
                network_upgrade_activations,
                checkpoint,
                fixed_tip,
                config.raw_blob_retention,
                CanonicalReorgPolicy::new(config.reorg_window_blocks)?,
            )
            .and_then(|plan| plan.with_light_client_proofs(config.light_client_proofs))
            .map_err(CanonicalWriterError::from);
        }
    }

    let genesis = source.fetch_block_at(BlockHeight::new(0)).await?;
    CanonicalStoreBuildPlan::complete(
        network_upgrade_activations,
        genesis.block_time_seconds,
        fixed_tip,
        config.raw_blob_retention,
        CanonicalReorgPolicy::new(config.reorg_window_blocks)?,
    )
    .and_then(|plan| plan.with_light_client_proofs(config.light_client_proofs))
    .map_err(CanonicalWriterError::from)
}

fn construction_staging_path(storage_path: &std::path::Path) -> PathBuf {
    let mut staging_path = OsString::from(storage_path.as_os_str());
    staging_path.push(".building");
    PathBuf::from(staging_path)
}

fn path_exists(path: &std::path::Path) -> Result<bool, CanonicalWriterError> {
    path.try_exists()
        .map_err(|source| CanonicalWriterError::PathUnavailable {
            path: path.to_path_buf(),
            source,
        })
}

/// Syncs the directory that names the installed store at `storage_path`.
///
/// A stop between the install rename and its parent sync leaves a visible
/// store that is not yet durable. Every path that upgrades, admits, or writes
/// an existing store calls this first, so a restart completes that install.
fn sync_installed_store(storage_path: &std::path::Path) -> Result<(), CanonicalWriterError> {
    zinder_store::store_directory::sync_containing_directory(storage_path).map_err(|error| {
        CanonicalWriterError::PathUnavailable {
            path: error.path,
            source: error.source,
        }
    })
}

/// Installs the staged READY store at `storage_path` and syncs the directory
/// entry before the store is reopened, so a power loss cannot revert an
/// install the writer already acted on.
fn install_staged_store(
    staging_path: &std::path::Path,
    storage_path: &std::path::Path,
    _build_lock: &CanonicalBuildLock,
) -> Result<(), CanonicalWriterError> {
    zinder_store::store_directory::install_staged_directory(staging_path, storage_path).map_err(
        |error| CanonicalWriterError::PathUnavailable {
            path: error.path,
            source: error.source,
        },
    )
}

/// Logical CPUs of the measured run in which every-block construction reached
/// Mainnet READY within the three-hour budget of ADR-0009: 8 physical cores
/// with one thread per core.
const EVERY_BLOCK_CONSTRUCTION_QUALIFIED_CPUS: usize = 8;

/// Warns when a fresh construction stores every block's checkpoint on fewer
/// logical CPUs than its Mainnet READY measurement used, or cannot count them.
fn warn_if_every_block_construction_lacks_qualified_cpus(
    selection: Option<TreeStateCheckpointSelection>,
) {
    let Ok(available_logical_cpus) =
        std::thread::available_parallelism().map(std::num::NonZeroUsize::get)
    else {
        if selection.is_some() {
            tracing::warn!(
                target: "zinder::ingest",
                event = "construction_cpu_count_unavailable",
                "could not detect the logical CPU count; construction hashes commitment trees on one thread unless ingest.construction.tree_hashing_workers is set"
            );
        }
        return;
    };
    if every_block_construction_below_qualified_cpus(selection, available_logical_cpus) {
        tracing::warn!(
            target: "zinder::ingest",
            event = "every_block_construction_below_qualified_cpus",
            available_logical_cpus,
            qualified_logical_cpus = EVERY_BLOCK_CONSTRUCTION_QUALIFIED_CPUS,
            "every-block construction reached Mainnet READY within three hours when measured with 6 hashing workers on 8 physical cores, one thread per core; this host reports fewer logical CPUs and will take longer; set ingest.tree_state_densification.selection = \"commitment-budget\" or during_construction = false for a faster first sync"
        );
    }
}

/// Whether a fresh construction stores every block's checkpoint on fewer
/// logical CPUs than that measurement used.
fn every_block_construction_below_qualified_cpus(
    selection: Option<TreeStateCheckpointSelection>,
    available_logical_cpus: usize,
) -> bool {
    selection == Some(TreeStateCheckpointSelection::EveryBlock)
        && available_logical_cpus < EVERY_BLOCK_CONSTRUCTION_QUALIFIED_CPUS
}

#[cfg(test)]
mod tests {
    use std::{error::Error, path::PathBuf, sync::Arc, time::Duration};

    use async_trait::async_trait;
    use tempfile::tempdir;
    use zinder_canonical_facts::{
        CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
        SerializedBytesDigest, encode_canonical_block_replay,
    };
    use zinder_core::{
        BlockHash, BlockHeaderArtifact, BlockHeight, BlockId, ChainTipMetadata,
        CommitmentTreeCheckpoint, CommitmentTreeFrontier, CommitmentTreeFrontiers,
        CommitmentTreeFrontiersError, CompactBlock, CompactChainMetadata, ConsensusBranchId,
        Network, NetworkUpgradeActivation, NetworkUpgradeActivations, ShieldedProtocol,
        UnixTimestampMillis,
    };
    use zinder_source::{
        NodeCapabilities, NodeSource, SourceBlock, SourceBlockHeader, SourceError,
    };
    use zinder_testkit::sample_regtest_upgrade_activations;

    use super::{
        CanonicalWriterConfig, CanonicalWriterError, admitted_network_upgrade_activations,
        construction_build_tip_height, construction_staging_path,
        discard_unpublished_block_load_staging, open_existing_store, read_ready_store_summary,
        remove_empty_construction_staging, remove_unpublished_staging, resolve_build_plan,
        resolve_construction_range, validate_first_available_height,
    };
    use crate::{CanonicalConstructionConfig, CanonicalFollowConfig};
    use zinder_store::{
        CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalBuildLock,
        CanonicalReorgPolicy, CanonicalStoreError, RawBlobRetention, RocksDbCanonicalBuilder,
        RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget,
    };

    #[derive(Clone)]
    struct GenesisSource;

    #[cfg(unix)]
    #[test]
    fn existing_store_syncs_its_parent_before_upgrade_or_admission() -> Result<(), Box<dyn Error>> {
        use std::os::unix::fs::PermissionsExt;

        let temporary = tempdir()?;
        let parent = temporary.path().join("stores");
        let store_path = parent.join("canonical");
        std::fs::create_dir_all(&store_path)?;
        // Without read permission the parent cannot be opened for its sync,
        // while the store path below it still resolves. This stands in for an
        // install whose post-rename sync failed before the restart.
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o300))?;
        if std::fs::File::open(&parent).is_ok() {
            // A privileged user ignores the mode, so the failure cannot be injected.
            std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700))?;
            return Ok(());
        }
        let activations = sample_regtest_upgrade_activations();
        let admission =
            open_existing_store(&activations, &writer_config(&store_path, &activations));
        let upgrade = super::upgrade_store_schema(
            &store_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
            || false,
        );
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700))?;

        // Both stop on the parent sync before they read the store, which here
        // holds no header and would otherwise fail on the store path.
        assert!(matches!(
            admission,
            Err(CanonicalWriterError::PathUnavailable { ref path, .. }) if *path == parent
        ));
        assert!(matches!(
            upgrade,
            Err(CanonicalWriterError::PathUnavailable { ref path, .. }) if *path == parent
        ));
        Ok(())
    }

    #[test]
    fn ready_store_rejects_narrower_history_than_configured() {
        let outcome =
            validate_first_available_height(BlockHeight::new(4_189_466), BlockHeight::new(280_000));

        assert!(matches!(
            outcome,
            Err(CanonicalWriterError::InsufficientRetainedHistory {
                required_first_available_height,
                actual_first_available_height,
            }) if required_first_available_height == BlockHeight::new(280_000)
                && actual_first_available_height == BlockHeight::new(4_189_466)
        ));
    }

    #[test]
    fn ready_store_accepts_equal_or_broader_history() -> Result<(), CanonicalWriterError> {
        validate_first_available_height(BlockHeight::new(280_000), BlockHeight::new(280_000))?;
        validate_first_available_height(BlockHeight::new(1), BlockHeight::new(280_000))?;
        Ok(())
    }

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "one writer restart lifecycle checks future admission and immutable history together"
    )]
    fn writer_admits_future_schedule_and_rejects_historical_change_without_mutation()
    -> Result<(), Box<dyn Error>> {
        let temporary = tempdir()?;
        let store_path = temporary.path().join("canonical");
        let baseline = sample_regtest_upgrade_activations();
        publish_ready_store(&store_path, &baseline)?;
        let baseline_fingerprint =
            baseline.fingerprint(zinder_core::NetworkUpgradeActivationsFingerprintVersion::V1);
        let manifest_before =
            RocksDbCanonicalStore::read_construction_manifest_binding(&store_path)?;

        let mut entries = baseline.activations().to_vec();
        entries.push(NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(0x1234_5678),
            activation_height: BlockHeight::new(704),
            name: "Future writer test activation".to_owned(),
        });
        let extended = NetworkUpgradeActivations::new(Network::ZcashRegtest, entries)?;
        let config = writer_config(&store_path, &baseline);
        let store = open_existing_store(&extended, &config)?
            .ok_or("published canonical store should reopen")?;

        assert_eq!(
            store.build_plan().network_upgrade_activations_fingerprint(),
            baseline_fingerprint
        );
        assert_eq!(
            store
                .network_upgrade_schedule()
                .map(zinder_store::CanonicalActivationSchedule::revision),
            Some(2)
        );
        assert_eq!(store.network_upgrade_activations(), Some(&extended));
        assert_eq!(
            admitted_network_upgrade_activations(&store)?.as_ref(),
            &extended
        );
        assert_eq!(
            RocksDbCanonicalStore::read_construction_manifest_binding(&store_path)?,
            manifest_before
        );

        let fence = store.event_fence();
        let settled_tip = fence.visible_tip();
        let next_height = BlockHeight::new(fence.visible_tip().height.value() + 1);
        let block = canonical_build_block(
            next_height,
            [3; 32],
            fence.visible_tip().hash.as_bytes(),
            &extended,
        )?;
        let (store, _) = store.commit_live_append(
            zinder_store::CanonicalLiveAppend::new(
                fence,
                block,
                Vec::new(),
                settled_tip,
                UnixTimestampMillis::new(1_750_000_001_000),
            ),
            &extended,
        )?;
        assert_eq!(store.network_upgrade_activations(), Some(&extended));
        assert_eq!(
            store
                .network_upgrade_schedule()
                .map(zinder_store::CanonicalActivationSchedule::revision),
            Some(2)
        );
        assert_eq!(store.event_fence().visible_tip().height, next_height);
        assert_eq!(
            RocksDbCanonicalStore::read_construction_manifest_binding(&store_path)?,
            manifest_before
        );
        let fence_before_rejection = store.event_fence();
        drop(store);

        let mut historical_entries = extended.activations().to_vec();
        historical_entries[0].name = "Rewritten historical activation".to_owned();
        let historical = NetworkUpgradeActivations::new(Network::ZcashRegtest, historical_entries)?;
        let error = open_existing_store(&historical, &writer_config(&store_path, &extended))
            .err()
            .ok_or("writer must reject an activation change at the locked tip")?;
        assert!(matches!(error, CanonicalWriterError::Store(_)));
        assert_eq!(
            RocksDbCanonicalStore::read_construction_manifest_binding(&store_path)?,
            manifest_before
        );

        let reopened = open_existing_store(&extended, &writer_config(&store_path, &extended))?
            .ok_or("canonical store should remain available after rejected admission")?;
        assert_eq!(reopened.event_fence(), fence_before_rejection);
        assert_eq!(
            reopened
                .network_upgrade_schedule()
                .map(zinder_store::CanonicalActivationSchedule::revision),
            Some(2)
        );
        assert_eq!(reopened.network_upgrade_activations(), Some(&extended));

        let secondary = RocksDbCanonicalSecondary::open_ready(
            &store_path,
            temporary.path().join("canonical-secondary"),
            &extended,
            zinder_store::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
            CanonicalReorgPolicy::new(1)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(secondary.network_upgrade_activations(), Some(&extended));
        assert_eq!(
            secondary
                .network_upgrade_schedule()
                .map(zinder_store::CanonicalActivationSchedule::revision),
            Some(2)
        );
        Ok(())
    }

    const NU7_BRANCH_ID: u32 = 0x7719_0ad9;
    /// Mainnet tip on 2026-10-27, before NU7 activates at 3,543,405.
    const MAINNET_PRE_NU7_TIP: u32 = 3_532_453;
    /// Last Testnet block a pre-NU7 parser can ingest; NU7 activates at 4,465,026.
    const TESTNET_PRE_NU7_TIP: u32 = 4_465_025;

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "one restart lifecycle per network covers refusal, admission, restart, and reader convergence"
    )]
    fn writer_admits_the_zebra_seven_nu7_row_on_a_store_built_against_zebra_six()
    -> Result<(), Box<dyn Error>> {
        for (network, store_tip) in [
            (Network::ZcashMainnet, MAINNET_PRE_NU7_TIP),
            (Network::ZcashTestnet, TESTNET_PRE_NU7_TIP),
        ] {
            let temporary = tempdir()?;
            let store_path = temporary.path().join("canonical");
            let zebra_six = zebra_upgrade_activations(network, false)?;
            let zebra_seven = zebra_upgrade_activations(network, true)?;
            publish_checkpointed_store(&store_path, &zebra_six, BlockHeight::new(store_tip))?;
            let manifest_before =
                RocksDbCanonicalStore::read_construction_manifest_binding(&store_path)?;

            let reader = RocksDbCanonicalSecondary::open_ready(
                &store_path,
                temporary.path().join("initial-secondary"),
                &zebra_seven,
                zinder_store::CanonicalStoreRequirements::for_blob_retention(
                    RawBlobRetention::None,
                ),
                CanonicalReorgPolicy::new(1)?,
                RocksDbResourceBudget::for_local_tests(),
            )?;
            assert_eq!(reader.network_upgrade_activations(), Some(&zebra_six));
            drop(reader);

            for rejected in [
                swap_historical_upgrades(&zebra_seven)?,
                move_historical_upgrade(&zebra_seven)?,
            ] {
                let error = open_existing_store(
                    &rejected,
                    &checkpointed_writer_config(&store_path, &rejected, store_tip),
                )
                .err()
                .ok_or("a historical activation change must be refused")?;
                assert!(
                    error.to_string().contains("at or below canonical tip"),
                    "{network:?}: {error}"
                );
            }

            let store = open_existing_store(
                &zebra_seven,
                &checkpointed_writer_config(&store_path, &zebra_seven, store_tip),
            )?
            .ok_or("published canonical store should reopen")?;
            assert_eq!(
                store.build_plan().network_upgrade_activations_fingerprint(),
                zebra_six.fingerprint(zinder_core::NetworkUpgradeActivationsFingerprintVersion::V1)
            );
            let schedule = store
                .network_upgrade_schedule()
                .ok_or("writer must admit the Zebra 7 schedule")?;
            assert_eq!(schedule.revision(), 2);
            assert_eq!(schedule.activations(), &zebra_seven);
            let admitted = admitted_network_upgrade_activations(&store)?;
            let nu7_height = admitted
                .activation_height_by_name("NU7")
                .ok_or("admitted schedule must carry NU7")?;
            assert!(nu7_height.value() > store_tip);
            let last_pre_nu7 = BlockHeight::new(nu7_height.value() - 1);
            assert_eq!(
                admitted.consensus_branch_id_at(last_pre_nu7),
                zebra_six.consensus_branch_id_at(last_pre_nu7)
            );
            assert_eq!(
                admitted.consensus_branch_id_at(nu7_height),
                ConsensusBranchId::new(NU7_BRANCH_ID)
            );
            drop(store);

            let reopened = open_existing_store(
                &zebra_seven,
                &checkpointed_writer_config(&store_path, &zebra_seven, store_tip),
            )?
            .ok_or("admitted canonical store should reopen")?;
            assert_eq!(
                reopened
                    .network_upgrade_schedule()
                    .map(zinder_store::CanonicalActivationSchedule::revision),
                Some(2),
                "{network:?}: restarting with the same table must not add a revision"
            );
            drop(reopened);

            for rejected in [
                swap_historical_upgrades(&zebra_seven)?,
                move_historical_upgrade(&zebra_seven)?,
            ] {
                let error = open_existing_store(
                    &rejected,
                    &checkpointed_writer_config(&store_path, &rejected, store_tip),
                )
                .err()
                .ok_or("a historical change after admission must be refused")?;
                assert!(
                    error.to_string().contains("at or below canonical tip"),
                    "{network:?}: {error}"
                );
            }

            for reader_table in [&zebra_seven, &zebra_six] {
                let secondary = RocksDbCanonicalSecondary::open_ready(
                    &store_path,
                    temporary
                        .path()
                        .join(format!("secondary-{}", reader_table.activations().len())),
                    reader_table,
                    zinder_store::CanonicalStoreRequirements::for_blob_retention(
                        RawBlobRetention::None,
                    ),
                    CanonicalReorgPolicy::new(1)?,
                    RocksDbResourceBudget::for_local_tests(),
                )?;
                assert_eq!(secondary.network_upgrade_activations(), Some(&zebra_seven));
            }
            assert_eq!(
                RocksDbCanonicalStore::read_construction_manifest_binding(&store_path)?,
                manifest_before
            );
        }
        Ok(())
    }

    #[test]
    fn writer_refuses_nu7_when_the_store_tip_already_reached_its_activation_height()
    -> Result<(), Box<dyn Error>> {
        let temporary = tempdir()?;
        let store_path = temporary.path().join("canonical");
        let zebra_six = zebra_upgrade_activations(Network::ZcashTestnet, false)?;
        let zebra_seven = zebra_upgrade_activations(Network::ZcashTestnet, true)?;
        publish_checkpointed_store(
            &store_path,
            &zebra_six,
            BlockHeight::new(TESTNET_PRE_NU7_TIP + 1),
        )?;

        let error = open_existing_store(
            &zebra_seven,
            &checkpointed_writer_config(&store_path, &zebra_seven, TESTNET_PRE_NU7_TIP + 1),
        )
        .err()
        .ok_or("NU7 at or below the stored tip must be refused")?;
        assert!(
            error.to_string().contains("at or below canonical tip"),
            "{error}"
        );
        let unchanged = open_existing_store(
            &zebra_six,
            &checkpointed_writer_config(&store_path, &zebra_six, TESTNET_PRE_NU7_TIP + 1),
        )?
        .ok_or("the refused store must remain available")?;
        assert_eq!(
            unchanged.network_upgrade_activations(),
            Some(&zebra_six),
            "a refused revision must not be persisted"
        );
        Ok(())
    }

    /// The NU8 consensus branch this build decodes.
    const NU8_BRANCH_ID: u32 = 0x42e1_3092;
    /// A test fork copied from public Testnet at block 4,714,775 keeps the
    /// Testnet genesis and activates NU8 here.
    const TESTNET_FORK_NU8_HEIGHT: u32 = 4_714_777;

    /// The writer refuses a Testnet fork that activates NU8 by the store tip.
    ///
    /// The refusal comes when the writer opens the store, so it never holds a
    /// handle that could commit a fork block. Above the store's tip, the
    /// fork's table is indistinguishable from a node release that announces
    /// NU8, so it is admitted as a future-only revision; such a fork needs its
    /// own store.
    #[test]
    fn writer_refuses_a_testnet_fork_that_activates_nu8_at_or_below_the_store_tip()
    -> Result<(), Box<dyn Error>> {
        let public = zebra_upgrade_activations(Network::ZcashTestnet, true)?;
        let fork = with_activation(&public, NU8_BRANCH_ID, "NU8", TESTNET_FORK_NU8_HEIGHT)?;
        for store_tip in [TESTNET_FORK_NU8_HEIGHT, TESTNET_FORK_NU8_HEIGHT + 1_000] {
            let temporary = tempdir()?;
            let store_path = temporary.path().join("canonical");
            publish_checkpointed_store(&store_path, &public, BlockHeight::new(store_tip))?;
            let public_config = checkpointed_writer_config(&store_path, &public, store_tip);
            let fence_before = open_existing_store(&public, &public_config)?
                .ok_or("published canonical store should reopen")?
                .event_fence();

            // The refused open requests a larger window, which it must not
            // persist either.
            let error = open_existing_store(
                &fork,
                &CanonicalWriterConfig {
                    reorg_window_blocks: 1_000,
                    ..checkpointed_writer_config(&store_path, &fork, store_tip)
                },
            )
            .err()
            .ok_or("a fork activating NU8 at or below the store tip must be refused")?;
            assert!(
                matches!(
                    &error,
                    CanonicalWriterError::Store(
                        CanonicalStoreError::NetworkUpgradeScheduleConflict {
                            admitted_revision: 1,
                            canonical_tip_height,
                            ..
                        }
                    ) if canonical_tip_height.value() == store_tip
                ),
                "{error}"
            );

            let unchanged = open_existing_store(&public, &public_config)?
                .ok_or("the refused store must remain available")?;
            assert_eq!(unchanged.event_fence(), fence_before);
            assert_eq!(unchanged.reorg_policy(), CanonicalReorgPolicy::new(1)?);
            assert_eq!(unchanged.network_upgrade_activations(), Some(&public));
            assert_eq!(
                unchanged
                    .network_upgrade_schedule()
                    .map(zinder_store::CanonicalActivationSchedule::revision),
                Some(1)
            );
        }

        let temporary = tempdir()?;
        let store_path = temporary.path().join("canonical");
        let store_tip = TESTNET_FORK_NU8_HEIGHT - 1;
        publish_checkpointed_store(&store_path, &public, BlockHeight::new(store_tip))?;
        let admitted = open_existing_store(
            &fork,
            &checkpointed_writer_config(&store_path, &fork, store_tip),
        )?
        .ok_or("published canonical store should reopen")?;
        assert_eq!(admitted.network_upgrade_activations(), Some(&fork));
        assert_eq!(
            admitted
                .network_upgrade_schedule()
                .map(zinder_store::CanonicalActivationSchedule::revision),
            Some(2)
        );
        Ok(())
    }

    /// Returns `table` with `name` activating `branch_id` at `height`.
    fn with_activation(
        table: &NetworkUpgradeActivations,
        branch_id: u32,
        name: &str,
        height: u32,
    ) -> Result<NetworkUpgradeActivations, zinder_core::NetworkUpgradeActivationsError> {
        let mut entries = table.activations().to_vec();
        entries.push(NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(branch_id),
            activation_height: BlockHeight::new(height),
            name: name.to_owned(),
        });
        NetworkUpgradeActivations::new(table.network(), entries)
    }

    fn checkpointed_writer_config(
        storage_path: &std::path::Path,
        activations: &NetworkUpgradeActivations,
        tip: u32,
    ) -> CanonicalWriterConfig {
        CanonicalWriterConfig {
            checkpoint_height: Some(BlockHeight::new(tip - 1)),
            ..writer_config(storage_path, activations)
        }
    }

    /// `getblockchaininfo.upgrades` as Zebra 6.2.2 advertises it, optionally
    /// with the NU7 row Zebra 7.0.0 appends.
    fn zebra_upgrade_activations(
        network: Network,
        with_nu7: bool,
    ) -> Result<NetworkUpgradeActivations, zinder_core::NetworkUpgradeActivationsError> {
        let (heights, nu7_height): ([u32; 10], u32) = if network == Network::ZcashMainnet {
            (
                [
                    347_500, 419_200, 653_600, 903_000, 1_046_400, 1_687_104, 2_726_400, 3_146_400,
                    3_364_600, 3_428_143,
                ],
                3_543_405,
            )
        } else {
            (
                [
                    207_500, 280_000, 584_000, 903_800, 1_028_500, 1_842_420, 2_976_000, 3_536_500,
                    4_052_000, 4_134_000,
                ],
                4_465_026,
            )
        };
        let upgrades = [
            (0x5ba8_1b19, "Overwinter"),
            (0x76b8_09bb, "Sapling"),
            (0x2bb4_0e60, "Blossom"),
            (0xf5b9_230b, "Heartwood"),
            (0xe9ff_75a6, "Canopy"),
            (0xc2d6_d0b4, "NU5"),
            (0xc8e7_1055, "NU6"),
            (0x4dec_4df0, "NU6.1"),
            (0x5437_f330, "NU6.2"),
            (0x37a5_165b, "NU6.3"),
        ];
        let mut entries: Vec<_> = upgrades
            .into_iter()
            .zip(heights)
            .map(|((branch_id, name), height)| NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(branch_id),
                activation_height: BlockHeight::new(height),
                name: name.to_owned(),
            })
            .collect();
        if with_nu7 {
            entries.push(NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(NU7_BRANCH_ID),
                activation_height: BlockHeight::new(nu7_height),
                name: "NU7".to_owned(),
            });
        }
        NetworkUpgradeActivations::new(network, entries)
    }

    /// Reorders NU6.2 and NU6.3 by exchanging their activation heights.
    fn swap_historical_upgrades(
        activations: &NetworkUpgradeActivations,
    ) -> Result<NetworkUpgradeActivations, Box<dyn Error>> {
        let mut entries = activations.activations().to_vec();
        let nu6_2 = entries
            .iter()
            .position(|entry| entry.name == "NU6.2")
            .ok_or("table must carry NU6.2")?;
        let nu6_3 = entries
            .iter()
            .position(|entry| entry.name == "NU6.3")
            .ok_or("table must carry NU6.3")?;
        let nu6_2_height = entries[nu6_2].activation_height;
        entries[nu6_2].activation_height = entries[nu6_3].activation_height;
        entries[nu6_3].activation_height = nu6_2_height;
        Ok(NetworkUpgradeActivations::new(
            activations.network(),
            entries,
        )?)
    }

    /// Moves the already-crossed NU6.3 activation one block later.
    fn move_historical_upgrade(
        activations: &NetworkUpgradeActivations,
    ) -> Result<NetworkUpgradeActivations, Box<dyn Error>> {
        let mut entries = activations.activations().to_vec();
        let nu6_3 = entries
            .iter_mut()
            .find(|entry| entry.name == "NU6.3")
            .ok_or("table must carry NU6.3")?;
        nu6_3.activation_height = BlockHeight::new(nu6_3.activation_height.value() + 1);
        Ok(NetworkUpgradeActivations::new(
            activations.network(),
            entries,
        )?)
    }

    /// Publishes a READY store whose retained history is the single block at
    /// `tip`, checkpointed at its parent.
    fn publish_checkpointed_store(
        path: &std::path::Path,
        activations: &NetworkUpgradeActivations,
        tip: BlockHeight,
    ) -> Result<(), Box<dyn Error>> {
        let parent = BlockId::new(
            BlockHeight::new(tip.value() - 1),
            BlockHash::from_bytes([1; 32]),
        );
        let build_tip = BlockId::new(tip, BlockHash::from_bytes([2; 32]));
        let build_plan = zinder_store::CanonicalStoreBuildPlan::checkpointed(
            activations,
            CommitmentTreeCheckpoint::new(
                parent,
                1_700_000_000,
                test_frontiers(activations, parent.height)?,
            ),
            build_tip,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(1)?,
        )?;
        let mut builder = RocksDbCanonicalBuilder::create_fresh(
            path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let block = canonical_build_block(tip, [2; 32], [1; 32], activations)?;
        builder.bulk_load_blocks(activations, [Ok::<_, std::io::Error>(block)])?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
            build_tip,
            tip.value(),
            test_frontiers(activations, tip)?,
        ))?;
        let validated = builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            build_tip,
            UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        drop(validated.publish_baseline(publication)?);
        Ok(())
    }

    fn writer_config(
        storage_path: &std::path::Path,
        activations: &NetworkUpgradeActivations,
    ) -> CanonicalWriterConfig {
        CanonicalWriterConfig {
            storage_path: storage_path.to_path_buf(),
            resource_budget: RocksDbResourceBudget::for_local_tests(),
            construction: CanonicalConstructionConfig::for_local_tests(
                Duration::from_secs(1),
                Arc::new(activations.clone()),
            ),
            checkpoint_height: None,
            raw_blob_retention: RawBlobRetention::None,
            light_client_proofs: false,
            reorg_window_blocks: 1,
            tree_state_checkpoint_selection: None,
            follow: CanonicalFollowConfig {
                request_timeout: Duration::from_secs(1),
                poll_interval: Duration::from_millis(1),
                lag_threshold_blocks: 0,
                target_height: None,
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate: None,
                max_replacement_bytes: crate::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: None,
                retained_history_check_interval: None,
                source_tip_wake: None,
            },
        }
    }

    fn publish_ready_store(
        path: &std::path::Path,
        activations: &NetworkUpgradeActivations,
    ) -> Result<(), Box<dyn Error>> {
        let build_tip = BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32]));
        let reorg_policy = CanonicalReorgPolicy::new(1)?;
        let build_plan = zinder_store::CanonicalStoreBuildPlan::complete(
            activations,
            1_700_000_000,
            build_tip,
            RawBlobRetention::None,
            reorg_policy,
        )?;
        let mut builder = RocksDbCanonicalBuilder::create_fresh(
            path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let first = canonical_build_block(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashRegtest.genesis_hash().as_bytes(),
            activations,
        )?;
        let tip = canonical_build_block(BlockHeight::new(2), [2; 32], [1; 32], activations)?;
        builder.bulk_load_blocks(activations, [Ok::<_, std::io::Error>(first), Ok(tip)])?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
            build_tip,
            2,
            test_frontiers(activations, BlockHeight::new(2))?,
        ))?;
        let validated = builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        drop(validated.publish_baseline(publication)?);
        Ok(())
    }

    fn canonical_build_block(
        height: BlockHeight,
        block_hash: [u8; 32],
        parent_hash: [u8; 32],
        activations: &NetworkUpgradeActivations,
    ) -> Result<CanonicalBuildBlock, Box<dyn std::error::Error>> {
        let facts = CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                height,
                BlockHash::from_bytes(block_hash),
                BlockHash::from_bytes(parent_hash),
                [3; 32],
                [4; 32],
                i64::from(height.value()),
                0x1d00_ffff,
                [5; 32],
                4,
                128,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
            transactions: Vec::new(),
        };
        let replay_envelope = encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        let tree_state_checkpoint = (height.value() >= 2)
            .then(|| {
                test_frontiers(activations, height).map(|frontiers| {
                    CommitmentTreeCheckpoint::new(
                        BlockId::new(height, facts.block_header.block_hash),
                        height.value(),
                        frontiers,
                    )
                })
            })
            .transpose()?;
        Ok(CanonicalBuildBlock {
            proof_input: None,
            compact_block: CompactBlock::empty(
                BlockId::new(height, facts.block_header.block_hash),
                facts.block_header.parent_hash,
                height.value(),
                CompactChainMetadata {
                    sapling_commitment_tree_size: 0,
                    orchard_commitment_tree_size: 0,
                    ironwood_commitment_tree_size: 0,
                },
            ),
            replay_envelope,
            tip_metadata: ChainTipMetadata::new(0, 0, 0),
            tree_state_checkpoint,
            transaction_blobs: Vec::new(),
            block_blob: None,
            facts,
        })
    }

    fn test_frontiers(
        activations: &NetworkUpgradeActivations,
        height: BlockHeight,
    ) -> Result<CommitmentTreeFrontiers, CommitmentTreeFrontiersError> {
        let frontier = |protocol: ShieldedProtocol| {
            activations
                .activation_height_by_name(protocol.activation_upgrade_name())
                .is_some_and(|activation_height| activation_height <= height)
                .then(|| CommitmentTreeFrontier::empty(protocol))
        };
        CommitmentTreeFrontiers::from_validated_parts(
            frontier(ShieldedProtocol::Sapling),
            frontier(ShieldedProtocol::Orchard),
            frontier(ShieldedProtocol::Ironwood),
        )
    }

    #[async_trait]
    impl NodeSource for GenesisSource {
        async fn fetch_storage_mode(
            &self,
        ) -> Result<zinder_source::NodeStorageMode, zinder_source::SourceError> {
            Ok(zinder_source::NodeStorageMode::Archive)
        }

        fn capabilities(&self) -> NodeCapabilities {
            NodeCapabilities::new([]).unwrap_or_default()
        }

        async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
            if height != BlockHeight::new(0) {
                return Err(SourceError::BlockUnavailable {
                    height,
                    reason: "genesis source exposes only height zero".to_owned(),
                });
            }
            Ok(SourceBlock::new(
                SourceBlockHeader {
                    network: Network::ZcashRegtest,
                    height,
                    hash: BlockHash::from_bytes([0; 32]),
                    parent_hash: BlockHash::from_bytes([0; 32]),
                    block_time_seconds: 1_700_000_000,
                },
                Vec::new(),
            ))
        }

        async fn tip_id(&self) -> Result<BlockId, SourceError> {
            Ok(BlockId::new(
                BlockHeight::new(2),
                BlockHash::from_bytes([2; 32]),
            ))
        }
    }

    #[tokio::test]
    async fn genesis_predecessor_selects_complete_history_without_genesis_artifact()
    -> Result<(), Box<dyn Error>> {
        let activations = sample_regtest_upgrade_activations();
        let config = CanonicalWriterConfig {
            storage_path: PathBuf::new(),
            resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
            construction: CanonicalConstructionConfig::for_local_tests(
                Duration::from_secs(1),
                Arc::new(activations.clone()),
            ),
            checkpoint_height: Some(BlockHeight::new(0)),
            raw_blob_retention: zinder_store::RawBlobRetention::None,
            light_client_proofs: false,
            reorg_window_blocks: 100,
            tree_state_checkpoint_selection: None,
            follow: CanonicalFollowConfig {
                request_timeout: Duration::from_secs(1),
                poll_interval: Duration::from_millis(1),
                lag_threshold_blocks: 0,
                target_height: None,
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate: None,
                max_replacement_bytes: crate::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: None,
                retained_history_check_interval: None,
                source_tip_wake: None,
            },
        };
        let plan = resolve_build_plan(
            &GenesisSource,
            &activations,
            &config,
            BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32])),
        )
        .await?;

        assert_eq!(
            plan.history_bounds().first_available_height(),
            BlockHeight::new(1)
        );
        assert_eq!(
            plan.history_predecessor().block_id.height,
            BlockHeight::new(0)
        );
        Ok(())
    }

    #[tokio::test]
    async fn genesis_build_plan_carries_the_light_client_proof_setting()
    -> Result<(), Box<dyn Error>> {
        let activations = sample_regtest_upgrade_activations();
        for light_client_proofs in [false, true] {
            let config = CanonicalWriterConfig {
                checkpoint_height: Some(BlockHeight::new(0)),
                light_client_proofs,
                ..writer_config(std::path::Path::new(""), &activations)
            };
            let plan = resolve_build_plan(
                &GenesisSource,
                &activations,
                &config,
                BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32])),
            )
            .await?;
            assert_eq!(plan.light_client_proofs(), light_client_proofs);
        }
        Ok(())
    }

    #[test]
    fn writer_refuses_a_store_built_under_another_proof_setting() -> Result<(), Box<dyn Error>> {
        let temporary = tempdir()?;
        let store_path = temporary.path().join("canonical");
        let activations = sample_regtest_upgrade_activations();
        publish_ready_store(&store_path, &activations)?;
        let manifest_before =
            RocksDbCanonicalStore::read_construction_manifest_binding(&store_path)?;

        let with_proofs = CanonicalWriterConfig {
            light_client_proofs: true,
            ..writer_config(&store_path, &activations)
        };
        let error = open_existing_store(&activations, &with_proofs)
            .err()
            .ok_or("a store without proofs was admitted for a proof writer")?;
        assert!(matches!(error, CanonicalWriterError::Store(_)), "{error}");
        assert_eq!(
            RocksDbCanonicalStore::read_construction_manifest_binding(&store_path)?,
            manifest_before
        );
        let reopened =
            open_existing_store(&activations, &writer_config(&store_path, &activations))?
                .ok_or("the refused store should stay available")?;
        assert!(!reopened.light_client_proofs());
        Ok(())
    }

    /// A node that reports pruned storage, horizon zero included.
    #[derive(Clone, Copy)]
    struct PrunedSource(zinder_source::NodeStorageMode);

    #[async_trait]
    impl NodeSource for PrunedSource {
        fn capabilities(&self) -> NodeCapabilities {
            NodeCapabilities::new([]).unwrap_or_default()
        }

        async fn fetch_storage_mode(&self) -> Result<zinder_source::NodeStorageMode, SourceError> {
            Ok(self.0)
        }

        async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
            GenesisSource.fetch_block_at(height).await
        }

        async fn tip_id(&self) -> Result<BlockId, SourceError> {
            GenesisSource.tip_id().await
        }
    }

    /// Every caller that reaches fresh construction refuses a node that does
    /// not report archive storage, a pruned one with horizon zero included,
    /// before it creates staging.
    #[tokio::test]
    async fn fresh_construction_refuses_a_node_that_does_not_report_archive_storage()
    -> Result<(), Box<dyn Error>> {
        let activations = Arc::new(sample_regtest_upgrade_activations());
        let directory = tempfile::tempdir()?;
        let storage_path = directory.path().join("canonical");
        for storage_mode in [
            zinder_source::NodeStorageMode::Pruned {
                earliest_retained_height: BlockHeight::new(0),
            },
            zinder_source::NodeStorageMode::PrunedHorizonUnverifiable,
            zinder_source::NodeStorageMode::Unreported,
        ] {
            let config = CanonicalWriterConfig {
                storage_path: storage_path.clone(),
                resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
                construction: CanonicalConstructionConfig::for_local_tests(
                    Duration::from_secs(1),
                    Arc::clone(&activations),
                ),
                checkpoint_height: None,
                raw_blob_retention: zinder_store::RawBlobRetention::None,
                light_client_proofs: false,
                reorg_window_blocks: 100,
                tree_state_checkpoint_selection: None,
                follow: CanonicalFollowConfig {
                    request_timeout: Duration::from_secs(1),
                    poll_interval: Duration::from_millis(1),
                    lag_threshold_blocks: 0,
                    target_height: None,
                    event_retention_window: None,
                    event_retention_check_interval: Duration::from_secs(1),
                    mempool_ready_gate: None,
                    max_replacement_bytes: crate::DEFAULT_MAX_REPLACEMENT_BYTES,
                    node_failover: None,
                    retained_history_check_interval: None,
                    source_tip_wake: None,
                },
            };
            let readiness =
                zinder_runtime::ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);

            let refusal = super::admit_canonical_store(
                &PrunedSource(storage_mode),
                Arc::clone(&activations),
                &config,
                &readiness,
                &tokio_util::sync::CancellationToken::new(),
            )
            .await;

            assert!(
                matches!(
                    refusal,
                    Err(CanonicalWriterError::ConstructionSourceNotArchive { storage_mode: reported })
                        if reported == storage_mode
                ),
                "{storage_mode:?}"
            );
            assert!(!storage_path.exists());
            assert!(!super::construction_staging_path(&storage_path).exists());
        }
        Ok(())
    }

    /// A node whose storage-mode read never answers.
    #[derive(Clone, Copy)]
    struct SilentStorageSource;

    #[async_trait]
    impl NodeSource for SilentStorageSource {
        fn capabilities(&self) -> NodeCapabilities {
            NodeCapabilities::new([]).unwrap_or_default()
        }

        async fn fetch_storage_mode(&self) -> Result<zinder_source::NodeStorageMode, SourceError> {
            std::future::pending().await
        }

        async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
            GenesisSource.fetch_block_at(height).await
        }

        async fn tip_id(&self) -> Result<BlockId, SourceError> {
            GenesisSource.tip_id().await
        }
    }

    /// A storage-mode read that never answers fails admission at the
    /// configured request timeout, as an unavailable node.
    #[tokio::test]
    async fn an_unanswered_archive_check_times_out_as_an_unavailable_node()
    -> Result<(), Box<dyn Error>> {
        let activations = Arc::new(sample_regtest_upgrade_activations());
        let directory = tempfile::tempdir()?;
        let config = CanonicalWriterConfig {
            storage_path: directory.path().join("canonical"),
            resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
            construction: CanonicalConstructionConfig::for_local_tests(
                Duration::from_millis(50),
                Arc::clone(&activations),
            ),
            checkpoint_height: None,
            raw_blob_retention: zinder_store::RawBlobRetention::None,
            light_client_proofs: false,
            reorg_window_blocks: 100,
            tree_state_checkpoint_selection: None,
            follow: CanonicalFollowConfig {
                request_timeout: Duration::from_secs(1),
                poll_interval: Duration::from_millis(1),
                lag_threshold_blocks: 0,
                target_height: None,
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate: None,
                max_replacement_bytes: crate::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: None,
                retained_history_check_interval: None,
                source_tip_wake: None,
            },
        };
        let readiness =
            zinder_runtime::ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);

        let admission = tokio::time::timeout(
            Duration::from_secs(5),
            super::admit_canonical_store(
                &SilentStorageSource,
                Arc::clone(&activations),
                &config,
                &readiness,
                &tokio_util::sync::CancellationToken::new(),
            ),
        )
        .await?;

        assert!(
            matches!(
                admission,
                Err(CanonicalWriterError::Source(
                    SourceError::NodeUnavailable { .. }
                ))
            ),
            "{:?}",
            admission.err()
        );
        Ok(())
    }

    /// Shutdown ends admission while the archive check waits on a node that
    /// does not answer.
    #[tokio::test]
    async fn cancellation_ends_admission_during_the_archive_check() -> Result<(), Box<dyn Error>> {
        let activations = Arc::new(sample_regtest_upgrade_activations());
        let directory = tempfile::tempdir()?;
        let config = CanonicalWriterConfig {
            storage_path: directory.path().join("canonical"),
            resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
            construction: CanonicalConstructionConfig::for_local_tests(
                Duration::from_secs(1),
                Arc::clone(&activations),
            ),
            checkpoint_height: None,
            raw_blob_retention: zinder_store::RawBlobRetention::None,
            light_client_proofs: false,
            reorg_window_blocks: 100,
            tree_state_checkpoint_selection: None,
            follow: CanonicalFollowConfig {
                request_timeout: Duration::from_secs(1),
                poll_interval: Duration::from_millis(1),
                lag_threshold_blocks: 0,
                target_height: None,
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate: None,
                max_replacement_bytes: crate::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: None,
                retained_history_check_interval: None,
                source_tip_wake: None,
            },
        };
        let readiness =
            zinder_runtime::ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
        let cancel = tokio_util::sync::CancellationToken::new();
        let stop = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            stop.cancel();
        });

        let admission = tokio::time::timeout(
            Duration::from_secs(5),
            super::admit_canonical_store(
                &SilentStorageSource,
                Arc::clone(&activations),
                &config,
                &readiness,
                &cancel,
            ),
        )
        .await?;

        assert!(matches!(admission, Err(CanonicalWriterError::Cancelled)));
        Ok(())
    }

    /// A chain whose block at height `h` has hash bytes `h` (little-endian)
    /// followed by zeros, up to a fixed tip.
    #[derive(Clone)]
    struct LinearSource {
        tip_height: u32,
    }

    fn linear_block_hash(height: u32) -> BlockHash {
        let mut hash = [0; 32];
        hash[..4].copy_from_slice(&height.to_le_bytes());
        BlockHash::from_bytes(hash)
    }

    #[async_trait]
    impl NodeSource for LinearSource {
        async fn fetch_storage_mode(
            &self,
        ) -> Result<zinder_source::NodeStorageMode, zinder_source::SourceError> {
            Ok(zinder_source::NodeStorageMode::Archive)
        }

        fn capabilities(&self) -> NodeCapabilities {
            NodeCapabilities::new([]).unwrap_or_default()
        }

        async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
            if height.value() > self.tip_height {
                return Err(SourceError::BlockUnavailable {
                    height,
                    reason: "linear source has no block above its tip".to_owned(),
                });
            }
            Ok(SourceBlock::new(
                SourceBlockHeader {
                    network: Network::ZcashRegtest,
                    height,
                    hash: linear_block_hash(height.value()),
                    parent_hash: linear_block_hash(height.value().saturating_sub(1)),
                    block_time_seconds: 1_700_000_000 + height.value(),
                },
                Vec::new(),
            ))
        }

        async fn tip_id(&self) -> Result<BlockId, SourceError> {
            Ok(BlockId::new(
                BlockHeight::new(self.tip_height),
                linear_block_hash(self.tip_height),
            ))
        }
    }

    #[test]
    fn construction_builds_one_reorg_window_below_the_node_tip() {
        let build_tip = |source_tip: u32, target: Option<u32>, checkpoint: Option<u32>| {
            construction_build_tip_height(
                BlockHeight::new(source_tip),
                target.map(BlockHeight::new),
                1_000,
                checkpoint.map(BlockHeight::new),
            )
            .value()
        };

        assert_eq!(build_tip(1_500, None, None), 500);
        assert_eq!(build_tip(1_500, None, Some(0)), 500);
        // A lower run target wins; a higher one waits for following.
        assert_eq!(build_tip(1_500, Some(300), None), 300);
        assert_eq!(build_tip(1_500, Some(800), None), 500);
        // Construction never builds below the first retained block, nor above
        // the node's tip.
        assert_eq!(build_tip(50, None, None), 1);
        assert_eq!(build_tip(1_200, None, Some(400)), 401);
        assert_eq!(build_tip(300, None, Some(400)), 300);
        assert_eq!(build_tip(0, None, None), 0);
    }

    #[tokio::test]
    async fn construction_settles_at_its_build_tip_below_the_node_tip() -> Result<(), Box<dyn Error>>
    {
        let activations = sample_regtest_upgrade_activations();
        let mut config = writer_config(std::path::Path::new(""), &activations);
        config.reorg_window_blocks = 1_000;
        let source = LinearSource { tip_height: 1_500 };

        let super::ResolvedConstructionRange {
            build_plan: plan,
            build_tip: settled_tip,
            source_tip,
        } = resolve_construction_range(&source, &activations, &config).await?;

        let expected_build_tip = BlockId::new(BlockHeight::new(500), linear_block_hash(500));
        assert_eq!(plan.build_tip(), expected_build_tip);
        assert_eq!(settled_tip, expected_build_tip);
        assert_eq!(
            source_tip,
            BlockId::new(BlockHeight::new(1_500), linear_block_hash(1_500))
        );
        Ok(())
    }

    #[test]
    fn empty_construction_staging_is_removed() -> Result<(), Box<dyn Error>> {
        let tempdir = tempdir()?;
        let storage_path = tempdir.path().join("store");
        let staging_path = construction_staging_path(&storage_path);
        let build_lock = CanonicalBuildLock::acquire(&storage_path)?;
        std::fs::create_dir(&staging_path)?;

        assert!(remove_empty_construction_staging(
            &staging_path,
            &build_lock
        )?);
        assert!(!staging_path.exists());
        Ok(())
    }

    /// A build records its header before its database, so a crash between the
    /// two must not block the next start.
    #[test]
    fn construction_staging_with_only_a_header_is_removed() -> Result<(), Box<dyn Error>> {
        let tempdir = tempdir()?;
        let storage_path = tempdir.path().join("store");
        let staging_path = construction_staging_path(&storage_path);
        for name in ["store-header.v1.bin", "store-header.v1.bin.tmp"] {
            std::fs::create_dir(&staging_path)?;
            std::fs::write(staging_path.join(name), b"header")?;

            assert!(read_ready_store_summary(&storage_path)?.is_none());
            let build_lock = CanonicalBuildLock::acquire(&storage_path)?;
            assert!(remove_empty_construction_staging(
                &staging_path,
                &build_lock
            )?);
            assert!(!staging_path.exists());
        }
        Ok(())
    }

    #[test]
    fn populated_construction_staging_is_preserved() -> Result<(), Box<dyn Error>> {
        let tempdir = tempdir()?;
        let storage_path = tempdir.path().join("store");
        let staging_path = construction_staging_path(&storage_path);
        let build_lock = CanonicalBuildLock::acquire(&storage_path)?;
        std::fs::create_dir(&staging_path)?;
        std::fs::write(staging_path.join("CURRENT"), b"MANIFEST-000001\n")?;

        assert!(!remove_empty_construction_staging(
            &staging_path,
            &build_lock
        )?);
        assert!(staging_path.exists());
        Ok(())
    }

    #[test]
    fn unpublished_construction_removes_block_load_staging() -> Result<(), Box<dyn Error>> {
        let tempdir = tempdir()?;
        let storage_path = tempdir.path().join("store");
        let staging_path = construction_staging_path(&storage_path);
        let block_load_staging_path = tempdir.path().join("store.building.block-load-staging");
        let build_lock = CanonicalBuildLock::acquire(&storage_path)?;
        std::fs::create_dir(&staging_path)?;
        std::fs::create_dir(&block_load_staging_path)?;
        std::fs::write(block_load_staging_path.join("partial.sst"), b"partial")?;

        remove_unpublished_staging(&staging_path, &build_lock)?;

        assert!(!staging_path.exists());
        assert!(!block_load_staging_path.exists());
        Ok(())
    }

    #[test]
    fn orphaned_block_load_staging_is_discarded() -> Result<(), Box<dyn Error>> {
        let tempdir = tempdir()?;
        let storage_path = tempdir.path().join("store");
        let staging_path = construction_staging_path(&storage_path);
        let block_load_staging_path = tempdir.path().join("store.building.block-load-staging");
        let build_lock = CanonicalBuildLock::acquire(&storage_path)?;
        std::fs::create_dir(&block_load_staging_path)?;
        std::fs::write(block_load_staging_path.join("partial.sst"), b"partial")?;

        discard_unpublished_block_load_staging(&staging_path, &build_lock)?;

        assert!(!staging_path.exists());
        assert!(!block_load_staging_path.exists());
        Ok(())
    }

    #[test]
    fn missing_block_load_staging_is_accepted() -> Result<(), Box<dyn Error>> {
        let tempdir = tempdir()?;
        let storage_path = tempdir.path().join("store");
        let build_lock = CanonicalBuildLock::acquire(&storage_path)?;

        discard_unpublished_block_load_staging(
            &construction_staging_path(&storage_path),
            &build_lock,
        )?;

        Ok(())
    }

    #[test]
    fn only_every_block_construction_on_fewer_than_eight_cpus_warns() {
        use zinder_store::TreeStateCheckpointSelection::{CommitmentBudget, EveryBlock};

        let budget = std::num::NonZeroU32::new(256).map(CommitmentBudget);
        for (selection, cpus, warns) in [
            (Some(EveryBlock), 2, true),
            (Some(EveryBlock), 7, true),
            (Some(EveryBlock), 8, false),
            (budget, 2, false),
            (None, 2, false),
        ] {
            assert_eq!(
                super::every_block_construction_below_qualified_cpus(selection, cpus),
                warns,
                "{selection:?} on {cpus} CPUs"
            );
        }
    }
}
