//! Background densification of settled tree-state checkpoints.
//!
//! Fresh construction can write the selected checkpoints and record the
//! settled strides it covered. The background pass checks coverage beyond
//! that watermark and fills gaps. A canonical secondary replays
//! incomplete strides on a bounded number of blocking threads, and the writer
//! commits the rows through its command queue between live commits. The pass
//! runs only while historical work may run. It records its progress as a
//! watermark in [`TREE_STATE_DENSIFICATION_WATERMARK_FILE`] in the canonical
//! store directory, bound to the store's construction manifest and the
//! selection. A restart resumes at that watermark once the stride ending there
//! still satisfies the selection, and otherwise scans from the first stride. A
//! stride skipped as an integrity failure holds the watermark below it, so the
//! next run examines it again.

use std::{
    collections::VecDeque,
    future::Future,
    num::NonZeroU32,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use parking_lot::RwLock;
use thiserror::Error;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, NetworkUpgradeActivations};
use zinder_store::{
    CanonicalPrimaryShare, CanonicalReorgPolicy, CanonicalStoreError, DensifiedTreeStateStride,
    MAX_TREE_STATE_STRIDE_SCAN_READS, RawBlobRetention, RocksDbCanonicalSecondary,
    RocksDbCanonicalStore, RocksDbResourceBudget, TREE_STATE_CHECKPOINT_STRIDE,
    TreeStateCheckpointSelection, TreeStateStride, TreeStateStrideCommit, TreeStateStrideScan,
};

use crate::{
    background_pass::{BackgroundSecondary, SecondaryOpening, write_progress_record},
    runtime_config::{
        HistoricalWorkGate, sleep_or_cancel, wait_until_historical_work_or_cancelled,
    },
    writer::control::CanonicalControlHandle,
};

const COVERAGE_COMPLETE_METRIC: &str = "zinder_ingest_tree_state_densification_complete";

/// Default number of strides replayed at once.
pub const DEFAULT_TREE_STATE_DENSIFICATION_WORKERS: u32 = 2;
/// Default average ceiling on stored blocks the pass replays per second.
///
/// Replaying a block reads its compact block and header, and a scan is
/// charged for every checkpoint row and compact block it reads, so this also
/// bounds the pass's reads, and the rows it writes, which never exceed the
/// blocks it replays.
pub const DEFAULT_TREE_STATE_DENSIFICATION_MAX_BLOCKS_PER_SECOND: u32 = 500;
/// Default commitment budget of the budgeted selection, which is not the
/// default selection.
pub const DEFAULT_TREE_STATE_COMMITMENT_BUDGET: u32 = 1_024;

/// How long the pass waits before looking for newly settled strides once every
/// settled stride satisfies the selection.
const CAUGHT_UP_POLL_INTERVAL: Duration = Duration::from_mins(5);
/// How long the pass waits before retrying after a store or writer error.
const RETRY_INTERVAL: Duration = Duration::from_secs(30);
/// File, inside the canonical store directory, in which the pass records its
/// progress.
pub const TREE_STATE_DENSIFICATION_WATERMARK_FILE: &str = "tree-state-densification-watermark.json";
const WATERMARK_VERSION: u32 = 1;
/// Least time between two progress records while strides are committed.
const WATERMARK_WRITE_INTERVAL: Duration = Duration::from_secs(10);
/// Scan reads charged as one replayed block against the replay rate.
///
/// A replay reads a compact block and a header for each block, and a scan
/// counts each checkpoint row it visits and each compact block it reads.
const SCAN_READS_PER_BLOCK: u32 = 2;
/// Reads one scan chunk makes before the pass paces it, the reads of one
/// densified stride, so a scan bursts no more than a replay does.
const SCAN_CHUNK_READS: u32 = SCAN_READS_PER_BLOCK * TREE_STATE_CHECKPOINT_STRIDE;
/// Replayed blocks charged for a scan chunk that failed, so its reads are
/// unknown.
///
/// A chunk stops only after the stride that reaches [`SCAN_CHUNK_READS`], so
/// it makes up to that many reads less one, plus the most one more stride
/// adds.
const FAILED_SCAN_CHARGE_BLOCKS: u32 =
    (SCAN_CHUNK_READS + MAX_TREE_STATE_STRIDE_SCAN_READS).div_ceil(SCAN_READS_PER_BLOCK);

/// Resolved `[ingest.tree_state_densification]` settings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TreeStateDensificationConfig {
    /// Whether the pass runs.
    pub enabled: bool,
    /// Whether the selected densification policy also applies during fresh construction.
    pub during_construction: bool,
    /// Which blocks of a stride receive a stored checkpoint.
    pub selection: TreeStateCheckpointSelection,
    /// Strides replayed at once, each on one blocking thread.
    pub workers: NonZeroU32,
    /// Ceiling on stored blocks replayed per second, which bounds the pass's
    /// reads and writes.
    pub max_blocks_per_second: NonZeroU32,
}

impl TreeStateDensificationConfig {
    /// Returns the optional selection applied in addition to the fresh
    /// construction cadence and build tip.
    #[must_use]
    pub fn construction_selection(&self) -> Option<TreeStateCheckpointSelection> {
        (self.during_construction && self.enabled).then_some(self.selection)
    }
}

impl Default for TreeStateDensificationConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            during_construction: false,
            selection: TreeStateCheckpointSelection::EveryBlock,
            workers: NonZeroU32::new(DEFAULT_TREE_STATE_DENSIFICATION_WORKERS)
                .unwrap_or(NonZeroU32::MIN),
            max_blocks_per_second: NonZeroU32::new(
                DEFAULT_TREE_STATE_DENSIFICATION_MAX_BLOCKS_PER_SECOND,
            )
            .unwrap_or(NonZeroU32::MIN),
        }
    }
}

/// The canonical writer the pass hands densified strides to.
pub trait TreeStateStrideWriter: Send + Sync + 'static {
    /// Commits `stride` between live commits and returns what it wrote.
    fn commit_tree_state_stride(
        &self,
        stride: DensifiedTreeStateStride,
    ) -> impl Future<Output = Result<TreeStateStrideCommit, TreeStateStrideWriteError>> + Send;
}

/// Why the writer did not commit a densified stride.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TreeStateStrideWriteError {
    /// The stored checkpoints contradict the stride's replay, so the stride is
    /// skipped and reported.
    #[error("tree-state stride contradicts stored checkpoints: {reason}")]
    Integrity {
        /// Exact check that failed.
        reason: String,
    },
    /// The writer could not commit now, so the pass retries later.
    #[error("canonical writer did not commit the tree-state stride: {reason}")]
    Unavailable {
        /// Why the writer refused or did not answer.
        reason: String,
    },
}

impl TreeStateStrideWriter for CanonicalControlHandle {
    async fn commit_tree_state_stride(
        &self,
        stride: DensifiedTreeStateStride,
    ) -> Result<TreeStateStrideCommit, TreeStateStrideWriteError> {
        Self::commit_tree_state_stride(self, stride)
            .await
            .map_err(|status| {
                let reason = status.message().to_owned();
                if status.code() == tonic::Code::DataLoss {
                    TreeStateStrideWriteError::Integrity { reason }
                } else {
                    TreeStateStrideWriteError::Unavailable { reason }
                }
            })
    }
}

/// Everything the pass needs to open its canonical secondary and reach the
/// writer.
pub struct TreeStateDensificationContext<Writer> {
    /// Path of the canonical primary the writer publishes.
    pub canonical_primary_path: PathBuf,
    /// Path of this pass's own canonical secondary.
    pub secondary_path: PathBuf,
    /// Node-observed activations used to admit the store and replay strides.
    pub network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    /// Raw-blob retention the canonical store was built with.
    pub raw_blob_retention: RawBlobRetention,
    /// Reorg policy the canonical store was built with.
    pub reorg_policy: CanonicalReorgPolicy,
    /// `RocksDB` budget of the secondary.
    pub resource_budget: RocksDbResourceBudget,
    /// Writer that commits densified strides.
    pub writer: Writer,
    /// Gate that admits historical work while the writer follows the tip.
    pub gate: HistoricalWorkGate,
    /// Resolved pass settings.
    pub config: TreeStateDensificationConfig,
}

/// Spawns the densification pass, which returns once `cancel` fires or at once
/// when the pass is disabled.
#[must_use]
pub fn spawn_tree_state_densification_task<Writer: TreeStateStrideWriter>(
    context: TreeStateDensificationContext<Writer>,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(run_tree_state_densification(context, cancel))
}

async fn run_tree_state_densification<Writer: TreeStateStrideWriter>(
    context: TreeStateDensificationContext<Writer>,
    cancel: CancellationToken,
) {
    if !context.config.enabled {
        tracing::info!(
            target: "zinder::ingest",
            event = "tree_state_densification_disabled",
            "tree-state densification is disabled by configuration"
        );
        return;
    }
    let coverage_complete = metrics::gauge!(COVERAGE_COMPLETE_METRIC);
    coverage_complete.set(0.0);
    let background = BackgroundSecondary {
        canonical_primary_path: &context.canonical_primary_path,
        secondary_path: &context.secondary_path,
        network_upgrade_activations: &context.network_upgrade_activations,
        raw_blob_retention: context.raw_blob_retention,
        reorg_policy: context.reorg_policy,
        resource_budget: context.resource_budget,
    };
    let opening = background.secondary_opening();
    let Some(secondary) = background
        .open_when_published(
            || context.gate.record_open_metric(),
            &cancel,
            "tree_state_densification_secondary_unavailable",
        )
        .await
    else {
        return;
    };
    let store = SecondaryDensificationStore::new(opening, secondary);
    run_densification_pass(
        store,
        context.canonical_primary_path,
        context.writer,
        context.network_upgrade_activations,
        context.config,
        context.gate,
        coverage_complete,
        cancel,
    )
    .await;
}

/// Runs the densification pass directly against a shared primary store without
/// opening secondary `RocksDB` instances.
#[expect(
    clippy::too_many_arguments,
    reason = "primary entrypoint mirrors the explicit runtime dependencies of the shared pass"
)]
pub(crate) async fn run_primary_tree_state_densification<Writer: TreeStateStrideWriter>(
    canonical: CanonicalPrimaryShare,
    canonical_primary_path: PathBuf,
    writer: Writer,
    activations: Arc<NetworkUpgradeActivations>,
    config: TreeStateDensificationConfig,
    gate: HistoricalWorkGate,
    cancel: CancellationToken,
) {
    if !config.enabled {
        tracing::info!(
            target: "zinder::ingest",
            event = "tree_state_densification_disabled",
            "tree-state densification is disabled by configuration"
        );
        return;
    }
    let coverage_complete = metrics::gauge!(COVERAGE_COMPLETE_METRIC);
    coverage_complete.set(0.0);
    let store = PrimaryDensificationStore::new(canonical);
    run_densification_pass(
        store,
        canonical_primary_path,
        writer,
        activations,
        config,
        gate,
        coverage_complete,
        cancel,
    )
    .await;
}

#[expect(
    clippy::too_many_arguments,
    reason = "shared runner threads the store, writer, config, gate, and cancellation token into one loop"
)]
async fn run_densification_pass<Store: DensificationStore, Writer: TreeStateStrideWriter>(
    store: Store,
    canonical_primary_path: PathBuf,
    writer: Writer,
    activations: Arc<NetworkUpgradeActivations>,
    config: TreeStateDensificationConfig,
    gate: HistoricalWorkGate,
    coverage_complete: metrics::Gauge,
    cancel: CancellationToken,
) {
    tracing::info!(
        target: "zinder::ingest",
        event = "tree_state_densification_started",
        selection = ?config.selection,
        workers = config.workers.get(),
        max_blocks_per_second = config.max_blocks_per_second.get(),
        "tree-state densification started"
    );
    let mut pass = DensificationPass::resume(
        store,
        canonical_primary_path,
        activations,
        config,
        coverage_complete,
    )
    .await;
    loop {
        if !gate.is_open() {
            pass.release_idle_reader();
        }
        if wait_until_historical_work_or_cancelled(&gate, &cancel).await {
            pass.release_idle_reader();
            return;
        }
        let pause = match pass.step(&writer, &cancel).await {
            Ok(StepOutcome::Progressed) => continue,
            Ok(StepOutcome::Cancelled) => {
                pass.release_idle_reader();
                return;
            }
            Ok(StepOutcome::CaughtUp(settled_tip)) => {
                pass.release_idle_reader();
                pass.record_coverage(settled_tip);
                CAUGHT_UP_POLL_INTERVAL
            }
            Err(reason) => {
                pass.release_idle_reader();
                metrics::counter!("zinder_ingest_tree_state_densification_retries_total")
                    .increment(1);
                tracing::warn!(
                    target: "zinder::ingest",
                    event = "tree_state_densification_retry",
                    reason = %reason,
                    retry_interval_seconds = RETRY_INTERVAL.as_secs(),
                    "tree-state densification stopped on a transient error and will retry"
                );
                RETRY_INTERVAL
            }
        };
        if sleep_or_cancel(pause, &cancel).await {
            return;
        }
    }
}

fn is_retryable_snapshot_error(error: &CanonicalStoreError) -> bool {
    matches!(
        error,
        CanonicalStoreError::ReaderInvalidated { .. } | CanonicalStoreError::SnapshotExpired { .. }
    )
}

/// Where the densification pass verifies its watermark, scans strides, and
/// replays incomplete strides.
trait DensificationStore: Send + Sync + 'static {
    fn predecessor_height(&self) -> BlockHeight;

    fn expected_manifest(&self) -> [u8; 32];

    fn release_idle_reader(&mut self) {}

    fn verify_watermark(
        &self,
        file: WatermarkFile,
    ) -> impl Future<Output = Result<Option<DensificationWatermark>, String>> + Send;

    fn scan_chunk(
        &mut self,
        from: BlockHeight,
        selection: TreeStateCheckpointSelection,
        read_budget: NonZeroU32,
    ) -> impl Future<Output = Result<(TreeStateStrideScan, BlockHeight), String>> + Send;

    fn replay(
        &mut self,
        strides: &[TreeStateStride],
        selection: TreeStateCheckpointSelection,
        activations: &Arc<NetworkUpgradeActivations>,
    ) -> impl Future<
        Output = Result<Vec<Result<DensifiedTreeStateStride, CanonicalStoreError>>, String>,
    > + Send;
}

/// A `RocksDB` canonical secondary opened on demand and dropped while idle.
struct SecondaryDensificationStore {
    opening: SecondaryOpening,
    expected_manifest: [u8; 32],
    predecessor_height: BlockHeight,
    secondary: Option<Arc<RwLock<RocksDbCanonicalSecondary>>>,
}

impl SecondaryDensificationStore {
    fn new(opening: SecondaryOpening, secondary: RocksDbCanonicalSecondary) -> Self {
        let predecessor_height = secondary.build_plan().history_predecessor().block_id.height;
        let expected_manifest = secondary.ready_evidence().construction_manifest_sha256;
        Self {
            opening,
            expected_manifest,
            predecessor_height,
            secondary: Some(Arc::new(RwLock::new(secondary))),
        }
    }

    async fn ensure_secondary_caught_up(
        &mut self,
    ) -> Result<Arc<RwLock<RocksDbCanonicalSecondary>>, String> {
        if let Some(existing) = &self.secondary {
            let secondary = Arc::clone(existing);
            tokio::task::spawn_blocking(move || secondary.write().try_catch_up().map(drop))
                .await
                .map_err(|error| error.to_string())?
                .map_err(|error| error.to_string())?;
            return Ok(Arc::clone(existing));
        }
        let opening = self.opening.clone();
        let expected_manifest = self.expected_manifest;
        let opened = tokio::task::spawn_blocking(move || {
            let secondary = opening
                .open_ready::<RocksDbCanonicalSecondary>()
                .map_err(|error| error.to_string())?;
            if secondary.ready_evidence().construction_manifest_sha256 != expected_manifest {
                return Err(
                    "canonical store construction manifest changed while tree-state densification was idle"
                        .to_owned(),
                );
            }
            Ok(secondary)
        })
        .await
        .map_err(|error| error.to_string())??;
        let shared = Arc::new(RwLock::new(opened));
        self.secondary = Some(Arc::clone(&shared));
        Ok(shared)
    }
}

impl DensificationStore for SecondaryDensificationStore {
    fn predecessor_height(&self) -> BlockHeight {
        self.predecessor_height
    }

    fn expected_manifest(&self) -> [u8; 32] {
        self.expected_manifest
    }

    fn release_idle_reader(&mut self) {
        self.secondary = None;
    }

    async fn verify_watermark(
        &self,
        file: WatermarkFile,
    ) -> Result<Option<DensificationWatermark>, String> {
        let Some(secondary) = self.secondary.as_ref().map(Arc::clone) else {
            return Err("secondary handle missing while verifying watermark".to_owned());
        };
        tokio::task::spawn_blocking(move || {
            file.verified(|end, selection| {
                secondary.read().tree_state_stride_satisfied(end, selection)
            })
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())
    }

    async fn scan_chunk(
        &mut self,
        from: BlockHeight,
        selection: TreeStateCheckpointSelection,
        read_budget: NonZeroU32,
    ) -> Result<(TreeStateStrideScan, BlockHeight), String> {
        let secondary = self.ensure_secondary_caught_up().await?;
        tokio::task::spawn_blocking(move || {
            let admitted = secondary.read();
            let scan = admitted.scan_tree_state_strides(from, selection, read_budget)?;
            let settled_tip = admitted
                .ready_evidence()
                .sequence_checkpoint
                .through()
                .height;
            drop(admitted);
            Ok::<_, CanonicalStoreError>((scan, settled_tip))
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())
    }

    async fn replay(
        &mut self,
        strides: &[TreeStateStride],
        selection: TreeStateCheckpointSelection,
        activations: &Arc<NetworkUpgradeActivations>,
    ) -> Result<Vec<Result<DensifiedTreeStateStride, CanonicalStoreError>>, String> {
        let secondary = self.ensure_secondary_caught_up().await?;
        let replays = strides.iter().map(|stride| {
            let secondary = Arc::clone(&secondary);
            let activations = Arc::clone(activations);
            let stride = *stride;
            tokio::task::spawn_blocking(move || {
                let started_at = Instant::now();
                let replay =
                    secondary
                        .read()
                        .densify_tree_state_stride(stride, selection, &activations);
                metrics::histogram!(
                    "zinder_ingest_tree_state_densification_stride_duration_seconds"
                )
                .record(started_at.elapsed());
                replay
            })
        });
        futures_util::future::join_all(replays)
            .await
            .into_iter()
            .map(|joined| joined.map_err(|error| error.to_string()))
            .collect()
    }
}

/// Primary-backed densification reader that uses ephemeral bounded snapshots
/// on the shared single-process canonical store without opening secondaries.
struct PrimaryDensificationStore {
    canonical: CanonicalPrimaryShare,
    expected_manifest: [u8; 32],
    predecessor_height: BlockHeight,
}

impl PrimaryDensificationStore {
    fn new(canonical: CanonicalPrimaryShare) -> Self {
        let predecessor_height = canonical
            .history_bounds()
            .preceding_checkpoint()
            .map_or(BlockHeight::new(0), |checkpoint| checkpoint.height);
        let expected_manifest = canonical
            .current_snapshot()
            .ready_evidence()
            .construction_manifest_sha256;
        Self {
            canonical,
            expected_manifest,
            predecessor_height,
        }
    }
}

impl DensificationStore for PrimaryDensificationStore {
    fn predecessor_height(&self) -> BlockHeight {
        self.predecessor_height
    }

    fn expected_manifest(&self) -> [u8; 32] {
        self.expected_manifest
    }

    async fn verify_watermark(
        &self,
        file: WatermarkFile,
    ) -> Result<Option<DensificationWatermark>, String> {
        let canonical = self.canonical.clone();
        tokio::task::spawn_blocking(move || {
            file.verified(|end, selection| {
                let first = canonical
                    .current_snapshot()
                    .tree_state_stride_satisfied(end, selection);
                if matches!(&first, Err(error) if is_retryable_snapshot_error(error)) {
                    return canonical
                        .current_snapshot()
                        .tree_state_stride_satisfied(end, selection);
                }
                first
            })
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())
    }

    async fn scan_chunk(
        &mut self,
        from: BlockHeight,
        selection: TreeStateCheckpointSelection,
        read_budget: NonZeroU32,
    ) -> Result<(TreeStateStrideScan, BlockHeight), String> {
        let canonical = self.canonical.clone();
        tokio::task::spawn_blocking(move || {
            for attempt in 0..2 {
                let snap = canonical.current_snapshot();
                match snap.scan_tree_state_strides(from, selection, read_budget) {
                    Ok(scan) => {
                        let settled_tip =
                            snap.ready_evidence().sequence_checkpoint.through().height;
                        return Ok((scan, settled_tip));
                    }
                    Err(error) if attempt == 0 && is_retryable_snapshot_error(&error) => {}
                    Err(error) => return Err(error),
                }
            }
            Err(CanonicalStoreError::ReaderInvalidated {
                reason: "tree-state stride scan exhausted snapshot retries".to_owned(),
            })
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())
    }

    async fn replay(
        &mut self,
        strides: &[TreeStateStride],
        selection: TreeStateCheckpointSelection,
        activations: &Arc<NetworkUpgradeActivations>,
    ) -> Result<Vec<Result<DensifiedTreeStateStride, CanonicalStoreError>>, String> {
        let replays = strides.iter().map(|stride| {
            let canonical = self.canonical.clone();
            let activations = Arc::clone(activations);
            let stride = *stride;
            tokio::task::spawn_blocking(move || {
                let started_at = Instant::now();
                let mut replay = canonical.current_snapshot().densify_tree_state_stride(
                    stride,
                    selection,
                    &activations,
                );
                if matches!(&replay, Err(error) if is_retryable_snapshot_error(error)) {
                    replay = canonical.current_snapshot().densify_tree_state_stride(
                        stride,
                        selection,
                        &activations,
                    );
                }
                metrics::histogram!(
                    "zinder_ingest_tree_state_densification_stride_duration_seconds"
                )
                .record(started_at.elapsed());
                replay
            })
        });
        futures_util::future::join_all(replays)
            .await
            .into_iter()
            .map(|joined| joined.map_err(|error| error.to_string()))
            .collect()
    }
}

enum StepOutcome {
    Progressed,
    CaughtUp(BlockHeight),
    Cancelled,
}

/// Resumable state of one run of the pass.
///
/// A run resumes at its verified watermark, or at the first stride when there
/// is none, and scans forward in bounded chunks. Later scans start where the
/// previous one ended, so only newly settled strides are examined again. A
/// stride skipped as an integrity failure holds the watermark below it, so the
/// next run examines it again.
struct DensificationPass<Store> {
    store: Store,
    activations: Arc<NetworkUpgradeActivations>,
    config: TreeStateDensificationConfig,
    watermark_file: WatermarkFile,
    /// Strides found by scanning and not yet committed or skipped.
    queue: VecDeque<TreeStateStride>,
    /// Height the next scan chunk starts from.
    scan_from: BlockHeight,
    /// Settled tip observed when the scan reached the first unsettled stride.
    scanned_settled_tip: Option<BlockHeight>,
    /// Height of the history predecessor, below every stride end.
    predecessor_height: BlockHeight,
    /// Lowest seed of a stride skipped as an integrity failure in this run.
    damaged_floor: Option<BlockHeight>,
    /// Height the watermark file records for this run's selection.
    watermark: Option<DensificationWatermark>,
    last_watermark_write: Instant,
    coverage_complete: metrics::Gauge,
    /// Whether completion was confirmed since the last discovery of incomplete coverage.
    coverage_confirmed: bool,
}

impl<Store: DensificationStore> DensificationPass<Store> {
    /// Starts a run at the recorded watermark when the stored rows confirm it.
    async fn resume(
        store: Store,
        canonical_primary_path: PathBuf,
        activations: Arc<NetworkUpgradeActivations>,
        config: TreeStateDensificationConfig,
        coverage_complete: metrics::Gauge,
    ) -> Self {
        let predecessor_height = store.predecessor_height();
        let expected_manifest = store.expected_manifest();
        let watermark_file =
            WatermarkFile::new(&canonical_primary_path, expected_manifest, config.selection);
        let watermark = store
            .verify_watermark(watermark_file.clone())
            .await
            .unwrap_or_else(|reason| {
                tracing::warn!(
                    target: "zinder::ingest",
                    event = "tree_state_densification_resume_failed",
                    reason = %reason,
                    "tree-state densification could not check its recorded progress and scans every settled stride"
                );
                None
            });
        if let Some(watermark) = watermark {
            metrics::gauge!("zinder_ingest_tree_state_densification_watermark_height")
                .set(f64::from(watermark.through.value()));
        }
        Self {
            store,
            activations,
            config,
            watermark_file,
            queue: VecDeque::new(),
            scan_from: watermark.map_or(BlockHeight::new(0), |watermark| watermark.through),
            scanned_settled_tip: None,
            predecessor_height,
            damaged_floor: None,
            watermark,
            last_watermark_write: Instant::now(),
            coverage_complete,
            coverage_confirmed: watermark.is_some_and(|watermark| watermark.complete),
        }
    }

    /// Drops any idle secondary handle so quiet periods retain no `RocksDB`
    /// table readers or replay memory.
    fn release_idle_reader(&mut self) {
        self.store.release_idle_reader();
    }

    /// Densifies and commits up to one queued stride per worker, or scans one
    /// bounded chunk for strides when none are queued.
    async fn step(
        &mut self,
        writer: &impl TreeStateStrideWriter,
        cancel: &CancellationToken,
    ) -> Result<StepOutcome, String> {
        if self.queue.is_empty() {
            if let Some(settled_tip) = self.scanned_settled_tip.take() {
                self.record_watermark(true).await;
                return Ok(StepOutcome::CaughtUp(settled_tip));
            }
            let reads = match self.scan_chunk().await {
                Ok(reads) => reads,
                Err(reason) => {
                    // A failed chunk loses its read count, so the retry is
                    // charged the most a chunk can read.
                    if self.pace(FAILED_SCAN_CHARGE_BLOCKS, cancel).await {
                        return Ok(StepOutcome::Cancelled);
                    }
                    return Err(reason);
                }
            };
            self.record_watermark(false).await;
            if self
                .pace(reads.div_ceil(SCAN_READS_PER_BLOCK), cancel)
                .await
            {
                return Ok(StepOutcome::Cancelled);
            }
            return Ok(StepOutcome::Progressed);
        }
        let workers = usize::try_from(self.config.workers.get()).unwrap_or(usize::MAX);
        let batch = self
            .queue
            .drain(..workers.min(self.queue.len()))
            .collect::<Vec<_>>();
        let replays = match self
            .store
            .replay(&batch, self.config.selection, &self.activations)
            .await
        {
            Ok(replays) => replays,
            Err(reason) => {
                for retried in batch.iter().rev() {
                    self.queue.push_front(*retried);
                }
                return Err(reason);
            }
        };
        let mut committed = 0;
        for (stride, replay) in batch.iter().zip(replays) {
            match self.commit(writer, *stride, replay).await {
                Ok(()) => {
                    committed += 1;
                    record_remaining(self.queue.len() + batch.len() - committed);
                    if self.pace(replayed_blocks(*stride), cancel).await {
                        return Ok(StepOutcome::Cancelled);
                    }
                }
                Err(reason) => {
                    // This stride and the rest of the batch are retried first.
                    // Their replays are discarded but were already made, so
                    // they count against the rate before the retry.
                    let discarded = &batch[committed..];
                    for retried in discarded.iter().rev() {
                        self.queue.push_front(*retried);
                    }
                    let discarded_blocks = discarded.iter().copied().map(replayed_blocks).sum();
                    if self.pace(discarded_blocks, cancel).await {
                        return Ok(StepOutcome::Cancelled);
                    }
                    return Err(reason);
                }
            }
        }
        self.record_watermark(false).await;
        Ok(StepOutcome::Progressed)
    }

    /// Examines one chunk of settled strides, up to [`SCAN_CHUNK_READS`] reads,
    /// returning the reads it made.
    async fn scan_chunk(&mut self) -> Result<u32, String> {
        let selection = self.config.selection;
        let from = self.scan_from;
        let read_budget = NonZeroU32::new(SCAN_CHUNK_READS).unwrap_or(NonZeroU32::MIN);
        let (scan, settled_tip) = self.store.scan_chunk(from, selection, read_budget).await?;
        if !scan.incomplete.is_empty() || !scan.damaged.is_empty() {
            self.coverage_complete.set(0.0);
            self.coverage_confirmed = false;
        }
        for (stride, reason) in &scan.damaged {
            self.record_damaged(*stride, reason);
        }
        self.queue.extend(scan.incomplete);
        self.scan_from = scan.next_from;
        self.scanned_settled_tip = scan.reached_unsettled.then_some(settled_tip);
        record_remaining(self.queue.len());
        Ok(scan.reads)
    }

    /// Commits one replayed stride, returning the rows written.
    ///
    /// A stride whose replay contradicts the stored checkpoints is recorded
    /// as an integrity failure and skipped. Any other error is returned for
    /// a retry.
    async fn commit(
        &mut self,
        writer: &impl TreeStateStrideWriter,
        stride: TreeStateStride,
        replay: Result<DensifiedTreeStateStride, CanonicalStoreError>,
    ) -> Result<(), String> {
        let densified = match replay {
            Ok(densified) => densified,
            Err(error @ CanonicalStoreError::TreeStateStrideMismatch { .. }) => {
                self.record_damaged(stride, &error.to_string());
                return Ok(());
            }
            Err(error) => return Err(error.to_string()),
        };
        let replayed_commitments = densified.replayed_commitment_count();
        match writer.commit_tree_state_stride(densified).await {
            Ok(commit) => {
                metrics::counter!(
                    "zinder_ingest_tree_state_densification_strides_total",
                    "outcome" => "densified"
                )
                .increment(1);
                metrics::counter!("zinder_ingest_tree_state_densification_rows_written_total")
                    .increment(u64::from(commit.rows_written));
                metrics::counter!(
                    "zinder_ingest_tree_state_densification_replayed_commitments_total"
                )
                .increment(replayed_commitments);
                Ok(())
            }
            Err(TreeStateStrideWriteError::Integrity { reason }) => {
                self.record_damaged(stride, &reason);
                Ok(())
            }
            Err(error) => Err(error.to_string()),
        }
    }

    /// Holds the pass so the blocks it replays, and the blocks a scan is
    /// charged for, stay under the configured rate on average.
    async fn pace(&self, blocks: u32, cancel: &CancellationToken) -> bool {
        let pause = Duration::from_secs_f64(
            f64::from(blocks) / f64::from(self.config.max_blocks_per_second.get()),
        );
        cancel.is_cancelled() || (!pause.is_zero() && sleep_or_cancel(pause, cancel).await)
    }

    fn record_damaged(&mut self, stride: TreeStateStride, reason: &str) {
        record_integrity_failure(stride.seed_height(), stride.end_height(), reason);
        let seed_height = stride.seed_height();
        self.damaged_floor = Some(
            self.damaged_floor
                .map_or(seed_height, |floor| floor.min(seed_height)),
        );
    }

    /// Records the highest height below which every settled stride is known
    /// to satisfy the selection, at most every
    /// [`WATERMARK_WRITE_INTERVAL`] unless `now` is set.
    ///
    /// Every stride below the lowest queued stride, the lowest damaged
    /// stride, and the next scan start was committed or found satisfied, and
    /// commits are synced before they return, so the file never claims a
    /// stride whose rows are not durable.
    async fn record_watermark(&mut self, now: bool) {
        let candidate = [
            self.queue.front().map(|stride| stride.seed_height()),
            self.damaged_floor,
            Some(self.scan_from),
        ]
        .into_iter()
        .flatten()
        .min()
        .filter(|height| {
            height.value().is_multiple_of(TREE_STATE_CHECKPOINT_STRIDE)
                && *height > self.predecessor_height
        });
        let Some(candidate) = candidate else {
            return;
        };
        let next = DensificationWatermark {
            through: candidate,
            complete: self.coverage_confirmed || (now && self.damaged_floor.is_none()),
        };
        if self
            .watermark
            .is_some_and(|watermark| watermark.through > candidate || watermark == next)
            || (!now && self.last_watermark_write.elapsed() < WATERMARK_WRITE_INTERVAL)
        {
            return;
        }
        let watermark_file = self.watermark_file.clone();
        let written = tokio::task::spawn_blocking(move || watermark_file.write(next))
            .await
            .map_err(|error| error.to_string())
            .and_then(|written| written.map_err(|error| error.to_string()));
        match written {
            Ok(()) => {
                self.watermark = Some(next);
                self.last_watermark_write = Instant::now();
                metrics::gauge!("zinder_ingest_tree_state_densification_watermark_height")
                    .set(f64::from(candidate.value()));
            }
            Err(reason) => tracing::warn!(
                target: "zinder::ingest",
                event = "tree_state_densification_watermark_write_failed",
                reason = %reason,
                "could not record tree-state densification progress; a restart rescans from the last recorded height"
            ),
        }
    }

    fn record_coverage(&mut self, settled_tip: BlockHeight) {
        let covered = settled_strides_covered(
            self.predecessor_height,
            self.scan_from,
            self.damaged_floor,
            self.watermark
                .filter(|watermark| watermark.complete)
                .map(|watermark| watermark.through),
        );
        self.coverage_complete.set(f64::from(u8::from(covered)));
        if !covered || std::mem::replace(&mut self.coverage_confirmed, true) {
            return;
        }
        tracing::info!(
            target: "zinder::ingest",
            event = "tree_state_densification_caught_up",
            selection = ?self.config.selection,
            through_height = self.scan_from.value(),
            settled_tip_height = settled_tip.value(),
            "every settled stride holds the selected tree-state checkpoints"
        );
    }
}

fn settled_strides_covered(
    predecessor: BlockHeight,
    scanned_through: BlockHeight,
    damaged_floor: Option<BlockHeight>,
    watermark: Option<BlockHeight>,
) -> bool {
    damaged_floor.is_none()
        && (scanned_through == predecessor
            || watermark.is_some_and(|height| height >= scanned_through))
}

/// Only a freshly published build proves that the loader just validated the
/// selected checkpoints. A reopened store still needs its own progress record.
pub(crate) fn record_construction_coverage(
    staging_path: &std::path::Path,
    store: &RocksDbCanonicalStore,
    selection: TreeStateCheckpointSelection,
) {
    let ready = store.ready_evidence();
    let settled = ready.sequence_checkpoint.through().height.value();
    let through = BlockHeight::new(settled - settled % TREE_STATE_CHECKPOINT_STRIDE);
    if through <= store.build_plan().history_predecessor().block_id.height {
        return;
    }

    let file = WatermarkFile::new(staging_path, ready.construction_manifest_sha256, selection);
    if let Err(reason) = file.write(DensificationWatermark {
        through,
        complete: true,
    }) {
        tracing::warn!(
            target: "zinder::ingest",
            event = "tree_state_densification_watermark_write_failed",
            reason = %reason,
            "could not record construction coverage, so densification will scan the settled strides"
        );
    }
}

/// The pass's progress file inside the canonical store directory.
///
/// It records the store's construction manifest digest and the selection
/// the progress was made under, so a rebuilt store or a changed selection
/// starts over instead of trusting it.
#[derive(Clone)]
struct WatermarkFile {
    path: PathBuf,
    construction_manifest_sha256: String,
    selection: TreeStateCheckpointSelection,
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct DensificationWatermark {
    through: BlockHeight,
    complete: bool,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct WatermarkRecord {
    version: u32,
    construction_manifest_sha256: String,
    selection: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    commitment_budget: Option<u32>,
    through_height: u32,
    #[serde(default)]
    complete: bool,
}

impl WatermarkFile {
    fn new(
        canonical_primary_path: &std::path::Path,
        construction_manifest_sha256: [u8; 32],
        selection: TreeStateCheckpointSelection,
    ) -> Self {
        Self {
            path: canonical_primary_path.join(TREE_STATE_DENSIFICATION_WATERMARK_FILE),
            construction_manifest_sha256: hex::encode(construction_manifest_sha256),
            selection,
        }
    }

    /// Names the selection as the file records it, or `None` for a
    /// selection the file format does not know, whose progress is then
    /// neither recorded nor trusted.
    fn selection_fields(&self) -> Option<(String, Option<u32>)> {
        match self.selection {
            TreeStateCheckpointSelection::EveryBlock => Some(("every-block".to_owned(), None)),
            TreeStateCheckpointSelection::CommitmentBudget(budget) => {
                Some(("commitment-budget".to_owned(), Some(budget.get())))
            }
            _ => None,
        }
    }

    /// Returns the recorded progress when it was made for this store and
    /// selection and the stride that ends at it still satisfies the
    /// selection in the stored rows.
    fn verified(
        &self,
        mut is_stride_satisfied: impl FnMut(
            BlockHeight,
            TreeStateCheckpointSelection,
        ) -> Result<bool, CanonicalStoreError>,
    ) -> Result<Option<DensificationWatermark>, CanonicalStoreError> {
        let Ok(encoded) = std::fs::read(&self.path) else {
            return Ok(None);
        };
        let Some((selection, commitment_budget)) = self.selection_fields() else {
            return Ok(None);
        };
        let Some(record) = serde_json::from_slice::<WatermarkRecord>(&encoded)
            .ok()
            .filter(|record| {
                record.version == WATERMARK_VERSION
                    && record.construction_manifest_sha256 == self.construction_manifest_sha256
                    && record.selection == selection
                    && record.commitment_budget == commitment_budget
            })
        else {
            self.log_discarded("it was recorded for another store or selection");
            return Ok(None);
        };
        let height = BlockHeight::new(record.through_height);
        let satisfied = height.value().is_multiple_of(TREE_STATE_CHECKPOINT_STRIDE)
            && height.value() > 0
            && match is_stride_satisfied(height, self.selection) {
                Ok(satisfied) => satisfied,
                Err(CanonicalStoreError::PublicationRefused { .. }) => false,
                Err(error) => return Err(error),
            };
        if !satisfied {
            self.log_discarded("the stored rows do not satisfy the stride it ends");
            return Ok(None);
        }
        tracing::info!(
            target: "zinder::ingest",
            event = "tree_state_densification_resumed",
            through_height = height.value(),
            "tree-state densification resumes from its recorded progress"
        );
        Ok(Some(DensificationWatermark {
            through: height,
            complete: record.complete,
        }))
    }

    fn log_discarded(&self, reason: &'static str) {
        tracing::warn!(
            target: "zinder::ingest",
            event = "tree_state_densification_watermark_discarded",
            path = %self.path.display(),
            reason,
            "tree-state densification ignores its recorded progress and scans every settled stride"
        );
    }

    /// Replaces the file atomically with the latest progress and completion flag.
    fn write(&self, watermark: DensificationWatermark) -> std::io::Result<()> {
        let Some((selection, commitment_budget)) = self.selection_fields() else {
            return Ok(());
        };
        write_progress_record(
            &self.path,
            &WatermarkRecord {
                version: WATERMARK_VERSION,
                construction_manifest_sha256: self.construction_manifest_sha256.clone(),
                selection,
                commitment_budget,
                through_height: watermark.through.value(),
                complete: watermark.complete,
            },
        )
    }
}

/// Blocks a replay of `stride` appends, which the pass charges against its
/// rate.
const fn replayed_blocks(stride: TreeStateStride) -> u32 {
    stride.end_height().value() - stride.seed_height().value()
}

fn record_remaining(remaining: usize) {
    #[allow(
        clippy::cast_precision_loss,
        reason = "a stride count stays far below 2^52"
    )]
    metrics::gauge!("zinder_ingest_tree_state_densification_remaining_strides")
        .set(remaining as f64);
}

fn record_integrity_failure(seed_height: BlockHeight, end_height: BlockHeight, reason: &str) {
    metrics::counter!(
        "zinder_ingest_tree_state_densification_strides_total",
        "outcome" => "integrity_failure"
    )
    .increment(1);
    tracing::error!(
        target: "zinder::ingest",
        event = "tree_state_densification_integrity_failure",
        seed_height = seed_height.value(),
        end_height = end_height.value(),
        reason,
        "a settled tree-state stride does not replay to its stored checkpoints; it was not densified and reads there keep replaying"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coverage_requires_a_durable_watermark_and_no_damaged_stride() {
        let predecessor = BlockHeight::new(5);
        let first_end = BlockHeight::new(TREE_STATE_CHECKPOINT_STRIDE);
        let second_end = BlockHeight::new(2 * TREE_STATE_CHECKPOINT_STRIDE);
        assert!(settled_strides_covered(
            predecessor,
            predecessor,
            None,
            None
        ));
        assert!(!settled_strides_covered(predecessor, first_end, None, None));
        assert!(settled_strides_covered(
            predecessor,
            first_end,
            None,
            Some(first_end)
        ));
        assert!(!settled_strides_covered(
            predecessor,
            second_end,
            None,
            Some(first_end)
        ));
        assert!(!settled_strides_covered(
            predecessor,
            second_end,
            Some(first_end),
            Some(first_end)
        ));
    }

    #[test]
    fn a_failed_scan_is_charged_the_worst_case_reads_of_a_mixed_density_chunk() {
        // Strides of 99 and 100 reads leave the chunk under its budget, so a
        // third stride that reads the most any stride can still runs.
        let chunk_reads = (SCAN_CHUNK_READS - 1).max(99 + 100) + MAX_TREE_STATE_STRIDE_SCAN_READS;
        let charged_reads = FAILED_SCAN_CHARGE_BLOCKS * SCAN_READS_PER_BLOCK;

        assert!(
            charged_reads >= chunk_reads,
            "charged {charged_reads} reads for a chunk that can make {chunk_reads}"
        );
        assert!(charged_reads > SCAN_CHUNK_READS);
    }
}
