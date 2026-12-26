//! Background verification of stored tree-state checkpoints.
//!
//! A stored tree-state read serves a checkpoint row after checking only its
//! framing, so this pass reads every settled row again and checks it as a
//! writer does: it re-derives each frontier's root, compares it with the
//! stored root, requires a frontier for exactly the pools active at the row's
//! height, and requires the block time of the canonical block at that height.
//! On `RocksDB` a [`RocksDbTreeStateVerifier`] reads the rows from disk on a
//! blocking thread. On PostgreSQL a [`PostgresTreeStateVerifier`] reads them
//! in bounded pages on a connection of its own. The pass holds itself to a
//! configured average number of rows per second, and runs only while
//! historical work may run.
//!
//! The pass works in cycles. Each cycle verifies every row from the history
//! predecessor through the settled tip, including rows that densification or
//! live following added since the previous cycle, so a damaged row is found
//! within one cycle of the time it became settled or damaged. The pass records
//! the height its current cycle continues from, so a restart resumes the cycle
//! there. On `RocksDB` the record is
//! [`TREE_STATE_VERIFICATION_WATERMARK_FILE`] in the canonical store
//! directory, bound to the store's construction manifest. On PostgreSQL it is
//! the store's `tree_state_verification` row, written under the writer fence.
//!
//! A row that fails is store damage. The pass first reports it through
//! [`CanonicalStoreDamageSignal`], which every `CanonicalControl.WriterStatus`
//! answer carries to a `RocksDB` store's readers, and parks ingest readiness
//! with `canonical_store_damaged` unless another terminal cause already parks
//! it. Only then does it record the damage, retrying until the record is
//! durable, and it ends. The report never waits on the record. PostgreSQL
//! readers have no writer-status channel: they read the record with the
//! writer fence and refuse traffic once it names damage.
//!
//! A restart reports the recorded damage from the first writer status it
//! answers and checks it again as soon as the store is published, without
//! waiting for historical work. Damage recorded at a row clears only once
//! that row is stored and passes; a row that is gone stays damage. A record
//! the pass cannot read is damage at an unknown height, which clears only once
//! a full cycle from the history predecessor passes.

use std::{
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, NetworkUpgradeActivations, ShieldedProtocol};
use zinder_postgres::{PostgresTreeStateVerificationRecord, PostgresTreeStateVerifier};
use zinder_runtime::{ReadinessCause, ReadinessState};
use zinder_store::{
    CanonicalPrimaryShare, CanonicalReorgPolicy, CanonicalStoreError, RawBlobRetention,
    RocksDbResourceBudget, RocksDbTreeStateVerifier, TREE_STATE_CHECKPOINT_STRIDE,
    TreeStateCheckpointMismatch, TreeStateCheckpointMismatchKind,
    TreeStateCheckpointRowVerification, TreeStateCheckpointVerification,
};
pub use zinder_store::{CanonicalStoreDamage, CanonicalStoreDamageSite};

use crate::{
    background_pass::{BackgroundSecondary, SecondaryOpening, write_progress_record},
    runtime_config::{HistoricalWorkGate, sleep_or_cancel, wait_for_work_or_cancelled},
};

/// Default average ceiling on stored checkpoint rows the pass verifies per
/// second.
///
/// Verifying a row re-derives one root per pool it holds, about 4.3 ms of CPU
/// for a row with three pools, so the default holds the pass near a tenth of
/// one CPU.
pub const DEFAULT_TREE_STATE_VERIFICATION_MAX_ROWS_PER_SECOND: u32 = 25;

/// File, inside the canonical store directory, in which the pass records the
/// height its current cycle continues from and any damage it found.
pub const TREE_STATE_VERIFICATION_WATERMARK_FILE: &str = "tree-state-verification-watermark.json";
const WATERMARK_VERSION: u32 = 1;

/// Rows one verification step reads before the pass paces it: one cadence
/// stride of rows at every-block density.
const STEP_ROWS: NonZeroU32 = match NonZeroU32::new(TREE_STATE_CHECKPOINT_STRIDE) {
    Some(rows) => rows,
    None => NonZeroU32::MIN,
};
/// How long the pass waits after a cycle before it starts the next.
const CYCLE_INTERVAL: Duration = Duration::from_hours(24);
/// How long the pass waits before retrying after a store error, and the
/// longest it waits before writing a damage record again.
const RETRY_INTERVAL: Duration = Duration::from_secs(30);
/// How long the pass waits before it first writes a damage record again.
const DAMAGE_RECORD_FIRST_RETRY: Duration = Duration::from_secs(1);
/// Least time between two progress records within a cycle.
const WATERMARK_WRITE_INTERVAL: Duration = Duration::from_mins(1);

/// Resolved `[ingest.tree_state_verification]` settings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TreeStateVerificationConfig {
    /// Whether the pass runs.
    pub enabled: bool,
    /// Ceiling on stored checkpoint rows verified per second, on average.
    pub max_rows_per_second: NonZeroU32,
}

impl Default for TreeStateVerificationConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_rows_per_second: NonZeroU32::new(
                DEFAULT_TREE_STATE_VERIFICATION_MAX_ROWS_PER_SECOND,
            )
            .unwrap_or(NonZeroU32::MIN),
        }
    }
}

/// Returns the readiness cause that reports `damage`.
pub(crate) const fn damage_readiness_cause(damage: CanonicalStoreDamage) -> ReadinessCause {
    ReadinessCause::canonical_store_damaged(damage.height(), damage.pool)
}

/// Store damage ingest reports to the canonical store's readers.
///
/// The verification pass sets it when it finds a damaged row, and the
/// canonical control plane adds it to every `WriterStatus` answer, so readers
/// refuse traffic on their next writer-status read. Clones share one report.
#[derive(Clone, Debug, Default)]
pub struct CanonicalStoreDamageSignal {
    damage: Arc<Mutex<Option<CanonicalStoreDamage>>>,
}

impl CanonicalStoreDamageSignal {
    /// Returns a signal that reports the damage the verification pass last
    /// recorded in the canonical store directory at `canonical_primary_path`,
    /// damage at an unknown height when the pass cannot read that record, or
    /// no damage when there is no record.
    ///
    /// Ingest creates it before its control plane answers, so a restart over
    /// a store it found damaged does not attest that store to its readers
    /// before the pass has checked the damage again. The pass discards the
    /// report when the record names another store.
    #[must_use]
    pub fn recorded_in(canonical_primary_path: &Path) -> Self {
        let signal = Self::default();
        let recorded = match read_watermark_record(
            &canonical_primary_path.join(TREE_STATE_VERIFICATION_WATERMARK_FILE),
        ) {
            WatermarkRead::Absent => None,
            WatermarkRead::Unreadable(reason) => {
                log_unreadable_record(
                    &canonical_primary_path
                        .join(TREE_STATE_VERIFICATION_WATERMARK_FILE)
                        .display()
                        .to_string(),
                    &reason,
                );
                Some(CanonicalStoreDamage::UNKNOWN)
            }
            WatermarkRead::Recorded(record) => record.damage,
        };
        if let Some(damage) = recorded {
            tracing::warn!(
                target: "zinder::ingest",
                event = "tree_state_verification_recorded_damage_reported",
                height = damage.height().map(BlockHeight::value),
                pool = damage.pool.map_or("none", ShieldedProtocol::rpc_pool_name),
                "ingest reports canonical store damage from before it stopped until tree-state verification checks the store again"
            );
            signal.report(damage);
        }
        signal
    }

    /// Returns the damage reported now.
    #[must_use]
    pub fn current(&self) -> Option<CanonicalStoreDamage> {
        *self.damage.lock()
    }

    pub(crate) fn report(&self, damage: CanonicalStoreDamage) {
        *self.damage.lock() = Some(damage);
    }

    pub(crate) fn clear(&self) {
        *self.damage.lock() = None;
    }
}

/// Everything the pass needs to open its canonical secondary and report
/// store damage.
pub struct TreeStateVerificationContext {
    /// Path of the canonical primary the writer publishes.
    pub canonical_primary_path: PathBuf,
    /// Path of this pass's own canonical secondary.
    pub secondary_path: PathBuf,
    /// Node-observed activations that decide which pools each row carries.
    pub network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    /// Raw-blob retention the canonical store was built with.
    pub raw_blob_retention: RawBlobRetention,
    /// Reorg policy the canonical store was built with.
    pub reorg_policy: CanonicalReorgPolicy,
    /// `RocksDB` budget of the secondary.
    pub resource_budget: RocksDbResourceBudget,
    /// Gate that admits historical work while the writer follows the tip,
    /// whose readiness the pass parks on store damage.
    pub gate: HistoricalWorkGate,
    /// Signal through which the pass reports store damage to the canonical
    /// control plane, usually from [`CanonicalStoreDamageSignal::recorded_in`].
    pub store_damage: CanonicalStoreDamageSignal,
    /// Resolved pass settings.
    pub config: TreeStateVerificationConfig,
}

/// What a pass over either storage engine needs besides its store.
pub(crate) struct PassSettings {
    /// Node-observed activations that decide which pools each row carries.
    pub(crate) network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    /// Gate that admits historical work while the writer follows the tip,
    /// whose readiness the pass parks on store damage.
    pub(crate) gate: HistoricalWorkGate,
    /// Signal through which the pass reports store damage.
    pub(crate) store_damage: CanonicalStoreDamageSignal,
    /// Resolved pass settings.
    pub(crate) config: TreeStateVerificationConfig,
}

/// Spawns the verification pass, which returns once `cancel` fires, once it
/// finds store damage and has recorded it, or at once when the pass is
/// disabled.
#[must_use]
pub fn spawn_tree_state_verification_task(
    context: TreeStateVerificationContext,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(run_tree_state_verification(context, cancel))
}

async fn run_tree_state_verification(
    context: TreeStateVerificationContext,
    cancel: CancellationToken,
) {
    if !context.config.enabled {
        log_disabled(context.store_damage.current());
        return;
    }
    // A store reported as damaged is checked again as soon as it is
    // published: its readers are refused until then.
    let rechecks_recorded_damage = context.store_damage.current().is_some();
    let background = BackgroundSecondary {
        canonical_primary_path: &context.canonical_primary_path,
        secondary_path: &context.secondary_path,
        network_upgrade_activations: &context.network_upgrade_activations,
        raw_blob_retention: context.raw_blob_retention,
        reorg_policy: context.reorg_policy,
        resource_budget: context.resource_budget,
    };
    let opening = background.secondary_opening();
    let Some(verifier) = background
        .open_when_published::<RocksDbTreeStateVerifier>(
            || rechecks_recorded_damage || context.gate.record_open_metric(),
            &cancel,
            "tree_state_verification_secondary_unavailable",
        )
        .await
    else {
        return;
    };
    let expected_manifest = verifier.ready_evidence().construction_manifest_sha256;
    let watermark_file = WatermarkFile::new(&context.canonical_primary_path, expected_manifest);
    let recorded = watermark_file.recorded();
    let store = RocksDbCheckpointStore {
        opening,
        expected_manifest,
        verifier: Arc::new(Mutex::new(Some(verifier))),
        watermark_file,
    };
    let settings = PassSettings {
        network_upgrade_activations: context.network_upgrade_activations,
        gate: context.gate,
        store_damage: context.store_damage,
        config: context.config,
    };
    VerificationPass::resume(store, recorded, settings)
        .run(&cancel)
        .await;
}

/// Runs the verification pass directly against a shared primary store without
/// opening secondary `RocksDB` instances.
pub(crate) async fn run_primary_tree_state_verification(
    canonical: CanonicalPrimaryShare,
    canonical_primary_path: PathBuf,
    settings: PassSettings,
    cancel: CancellationToken,
) {
    if !settings.config.enabled {
        log_disabled(settings.store_damage.current());
        return;
    }
    let expected_manifest = canonical
        .current_snapshot()
        .ready_evidence()
        .construction_manifest_sha256;
    let watermark_file = WatermarkFile::new(&canonical_primary_path, expected_manifest);
    let recorded = watermark_file.recorded();
    let store = PrimaryCheckpointStore {
        canonical,
        watermark_file,
    };
    VerificationPass::resume(store, recorded, settings)
        .run(&cancel)
        .await;
}

/// Runs the verification pass over a PostgreSQL canonical store until
/// `cancel` fires or it finds store damage and has recorded it.
///
/// The writer starts it once it holds the store. The pass checks damage
/// recorded in the store again at once, and otherwise waits for historical
/// work.
pub(crate) async fn run_postgres_tree_state_verification(
    verifier: PostgresTreeStateVerifier,
    settings: PassSettings,
    cancel: CancellationToken,
) {
    if !settings.config.enabled {
        log_disabled(None);
        return;
    }
    // Cancellation drops whatever database call is in flight, so shutdown
    // never waits on one. A dropped transaction discards its connection; a
    // record write cut off at its commit may or may not have landed, and the
    // next start reads whichever record the store holds.
    cancel
        .run_until_cancelled(run_postgres_pass(verifier, settings, &cancel))
        .await;
}

async fn run_postgres_pass(
    verifier: PostgresTreeStateVerifier,
    settings: PassSettings,
    cancel: &CancellationToken,
) {
    let recorded = loop {
        match verifier.recorded().await {
            Ok(recorded) => break RecordedProgress::from(recorded),
            Err(error) => {
                log_retry(&error.to_string());
                if sleep_or_cancel(RETRY_INTERVAL, cancel).await {
                    return;
                }
            }
        }
    };
    VerificationPass::resume(verifier, recorded, settings)
        .run(cancel)
        .await;
}

impl From<PostgresTreeStateVerificationRecord> for RecordedProgress {
    fn from(recorded: PostgresTreeStateVerificationRecord) -> Self {
        match recorded {
            PostgresTreeStateVerificationRecord::Absent => Self::Absent,
            PostgresTreeStateVerificationRecord::Unreadable(reason) => Self::Unreadable(reason),
            PostgresTreeStateVerificationRecord::Recorded {
                next_height,
                damage,
                last_completed_at_unix_secs,
            } => Self::ThisStore {
                next_height,
                damage,
                last_completed_at_unix_secs,
            },
        }
    }
}

fn log_disabled(recorded_damage: Option<CanonicalStoreDamage>) {
    if let Some(damage) = recorded_damage {
        tracing::warn!(
            target: "zinder::ingest",
            event = "tree_state_verification_disabled",
            recorded_damage_height = damage.height().map(BlockHeight::value),
            "tree-state verification is disabled by configuration, so the canonical store damage it recorded stays reported until the store is rebuilt"
        );
    } else {
        tracing::info!(
            target: "zinder::ingest",
            event = "tree_state_verification_disabled",
            "tree-state verification is disabled by configuration"
        );
    }
}

fn log_retry(reason: &str) {
    metrics::counter!("zinder_ingest_tree_state_verification_retries_total").increment(1);
    tracing::warn!(
        target: "zinder::ingest",
        event = "tree_state_verification_retry",
        reason = %reason,
        retry_interval_seconds = RETRY_INTERVAL.as_secs(),
        "tree-state verification stopped on a store error and will retry"
    );
}

fn log_unreadable_record(record: &str, reason: &str) {
    tracing::error!(
        target: "zinder::ingest",
        event = "tree_state_verification_record_unreadable",
        path = %record,
        reason = %reason,
        "tree-state verification cannot read its record, so ingest reports canonical store damage at an unknown height until a full verification cycle passes"
    );
}

fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Returns how long to defer the next cycle after one completed at
/// `completed_at_unix_secs`, capping backwards clock jumps at `interval`.
fn remaining_cycle_delay(
    completed_at_unix_secs: u64,
    now_unix_secs: u64,
    interval: Duration,
) -> Duration {
    if now_unix_secs < completed_at_unix_secs {
        return interval;
    }
    let elapsed = Duration::from_secs(now_unix_secs.saturating_sub(completed_at_unix_secs));
    interval.saturating_sub(elapsed)
}

/// Records that a freshly constructed store has already verified all
/// checkpoints written during construction so restart waits one
/// [`CYCLE_INTERVAL`] before beginning its first background verification sweep.
pub(crate) fn record_construction_verification(
    staging_path: &Path,
    store: &zinder_store::RocksDbCanonicalStore,
) {
    let file = WatermarkFile::new(
        staging_path,
        store.ready_evidence().construction_manifest_sha256,
    );
    if let Err(reason) = file.write(BlockHeight::new(0), None, Some(unix_now_secs())) {
        tracing::warn!(
            target: "zinder::ingest",
            event = "tree_state_verification_watermark_write_failed",
            reason = %reason,
            "could not record construction verification watermark, so verification will start immediately on restart"
        );
    }
}

/// Records the construction verification watermark for a PostgreSQL store.
///
/// A freshly constructed store has already verified all checkpoints written
/// during construction, so restart waits one [`CYCLE_INTERVAL`] before
/// beginning its first background verification sweep.
pub(crate) async fn record_postgres_construction_verification(
    verifier: &PostgresTreeStateVerifier,
) {
    if let Err(reason) = verifier.record(BlockHeight::new(0), None).await {
        tracing::warn!(
            target: "zinder::ingest",
            event = "tree_state_verification_watermark_write_failed",
            reason = %reason,
            "could not record PostgreSQL construction verification watermark, so verification will start immediately on restart"
        );
    }
}

/// Where a pass reads checkpoint rows and records its progress.
trait CheckpointStore: Send + Sync + 'static {
    /// Names the progress record in logs.
    fn record_location(&self) -> String;

    /// Synchronizes the reader once before starting a verification cycle.
    fn prepare_cycle(&self) -> impl Future<Output = Result<(), String>> + Send {
        std::future::ready(Ok(()))
    }

    /// Releases any idle secondary handle so quiet periods hold no `RocksDB`
    /// table readers or replay memory.
    fn release_idle_reader(&self) {}

    /// Verifies up to [`STEP_ROWS`] settled rows from `from`.
    fn verify_from(
        &self,
        from: BlockHeight,
        activations: &Arc<NetworkUpgradeActivations>,
    ) -> impl Future<Output = Result<TreeStateCheckpointVerification, StepFailure>> + Send;

    /// Verifies the row stored at exactly `height`.
    fn verify_at(
        &self,
        height: BlockHeight,
        activations: &Arc<NetworkUpgradeActivations>,
    ) -> impl Future<Output = Result<TreeStateCheckpointRowVerification, String>> + Send;

    /// Records that the cycle continues from `next_from`, with `damage` and
    /// optional completion timestamp.
    fn write_record(
        &self,
        next_from: BlockHeight,
        damage: Option<CanonicalStoreDamage>,
        last_completed_at_unix_secs: Option<u64>,
    ) -> impl Future<Output = Result<(), String>> + Send;
}

/// A `RocksDB` canonical secondary opened on demand and dropped while idle,
/// paired with the watermark file beside its primary.
struct RocksDbCheckpointStore {
    opening: SecondaryOpening,
    expected_manifest: [u8; 32],
    verifier: Arc<Mutex<Option<RocksDbTreeStateVerifier>>>,
    watermark_file: WatermarkFile,
}

impl RocksDbCheckpointStore {
    fn open_if_needed<'guard>(
        guard: &'guard mut Option<RocksDbTreeStateVerifier>,
        opening: &SecondaryOpening,
        expected_manifest: [u8; 32],
    ) -> Result<&'guard mut RocksDbTreeStateVerifier, String> {
        if guard.is_none() {
            let opened = opening
                .open_ready::<RocksDbTreeStateVerifier>()
                .map_err(|error| error.to_string())?;
            let actual_manifest = opened.ready_evidence().construction_manifest_sha256;
            if actual_manifest != expected_manifest {
                return Err(
                    "canonical store construction manifest changed while tree-state verification was idle"
                        .to_owned(),
                );
            }
            *guard = Some(opened);
        }
        guard
            .as_mut()
            .ok_or_else(|| "tree-state verifier handle missing after open".to_owned())
    }
}

impl CheckpointStore for RocksDbCheckpointStore {
    fn record_location(&self) -> String {
        self.watermark_file.path.display().to_string()
    }

    fn release_idle_reader(&self) {
        *self.verifier.lock() = None;
    }

    async fn prepare_cycle(&self) -> Result<(), String> {
        let verifier = Arc::clone(&self.verifier);
        let opening = self.opening.clone();
        let expected_manifest = self.expected_manifest;
        tokio::task::spawn_blocking(move || {
            let mut guard = verifier.lock();
            let was_open = guard.is_some();
            let outcome =
                Self::open_if_needed(&mut guard, &opening, expected_manifest).and_then(|active| {
                    if was_open {
                        active.try_catch_up().map_err(|error| error.to_string())?;
                    }
                    Ok(())
                });
            drop(guard);
            outcome
        })
        .await
        .map_err(|error| error.to_string())?
    }

    async fn verify_from(
        &self,
        from: BlockHeight,
        activations: &Arc<NetworkUpgradeActivations>,
    ) -> Result<TreeStateCheckpointVerification, StepFailure> {
        let verifier = Arc::clone(&self.verifier);
        let opening = self.opening.clone();
        let expected_manifest = self.expected_manifest;
        let activations = Arc::clone(activations);
        tokio::task::spawn_blocking(move || {
            let mut guard = verifier.lock();
            let active = Self::open_if_needed(&mut guard, &opening, expected_manifest)
                .map_err(StepFailure::before_any_row)?;
            let mut checked = active.verify_tree_state_checkpoints(from, STEP_ROWS, &activations);
            if matches!(&checked, Err(error) if error.verified_rows == 0) {
                active.try_catch_up().map_err(StepFailure::before_any_row)?;
                checked = active.verify_tree_state_checkpoints(from, STEP_ROWS, &activations);
            }
            active.record_resource_gauges();
            drop(guard);
            checked.map_err(|error| StepFailure {
                verified_rows: error.verified_rows,
                next_from: Some(error.next_from),
                reason: error.to_string(),
            })
        })
        .await
        .map_err(StepFailure::before_any_row)?
    }

    async fn verify_at(
        &self,
        height: BlockHeight,
        activations: &Arc<NetworkUpgradeActivations>,
    ) -> Result<TreeStateCheckpointRowVerification, String> {
        let verifier = Arc::clone(&self.verifier);
        let opening = self.opening.clone();
        let expected_manifest = self.expected_manifest;
        let activations = Arc::clone(activations);
        tokio::task::spawn_blocking(move || {
            let mut guard = verifier.lock();
            let was_open = guard.is_some();
            let outcome =
                Self::open_if_needed(&mut guard, &opening, expected_manifest).and_then(|active| {
                    if was_open {
                        active.try_catch_up().map_err(|error| error.to_string())?;
                    }
                    let checked = active
                        .verify_tree_state_checkpoint_at(height, &activations)
                        .map_err(|error: CanonicalStoreError| error.to_string());
                    active.record_resource_gauges();
                    checked
                });
            drop(guard);
            outcome
        })
        .await
        .map_err(|error| error.to_string())?
    }

    async fn write_record(
        &self,
        next_from: BlockHeight,
        damage: Option<CanonicalStoreDamage>,
        last_completed_at_unix_secs: Option<u64>,
    ) -> Result<(), String> {
        write_watermark_file(
            self.watermark_file.clone(),
            next_from,
            damage,
            last_completed_at_unix_secs,
        )
        .await
    }
}

fn is_retryable_snapshot_error(error: &CanonicalStoreError) -> bool {
    matches!(
        error,
        CanonicalStoreError::ReaderInvalidated { .. } | CanonicalStoreError::SnapshotExpired { .. }
    )
}

async fn write_watermark_file(
    watermark_file: WatermarkFile,
    next_from: BlockHeight,
    damage: Option<CanonicalStoreDamage>,
    last_completed_at_unix_secs: Option<u64>,
) -> Result<(), String> {
    tokio::task::spawn_blocking(move || {
        watermark_file.write(next_from, damage, last_completed_at_unix_secs)
    })
    .await
    .map_err(|error| error.to_string())
    .and_then(|written| written.map_err(|error| error.to_string()))
}

/// Primary-backed verifier using ephemeral bounded snapshots on the shared
/// single-process canonical store, paired with the watermark file beside it.
struct PrimaryCheckpointStore {
    canonical: CanonicalPrimaryShare,
    watermark_file: WatermarkFile,
}

impl CheckpointStore for PrimaryCheckpointStore {
    fn record_location(&self) -> String {
        self.watermark_file.path.display().to_string()
    }

    async fn verify_from(
        &self,
        from: BlockHeight,
        activations: &Arc<NetworkUpgradeActivations>,
    ) -> Result<TreeStateCheckpointVerification, StepFailure> {
        let canonical = self.canonical.clone();
        let activations = Arc::clone(activations);
        tokio::task::spawn_blocking(move || {
            let mut checked = canonical.current_snapshot().verify_tree_state_checkpoints(
                from,
                STEP_ROWS,
                &activations,
            );
            if matches!(
                &checked,
                Err(error)
                    if error.verified_rows == 0 && is_retryable_snapshot_error(&error.source)
            ) {
                checked = canonical.current_snapshot().verify_tree_state_checkpoints(
                    from,
                    STEP_ROWS,
                    &activations,
                );
            }
            checked.map_err(|error| StepFailure {
                verified_rows: error.verified_rows,
                next_from: Some(error.next_from),
                reason: error.to_string(),
            })
        })
        .await
        .map_err(StepFailure::before_any_row)?
    }

    async fn verify_at(
        &self,
        height: BlockHeight,
        activations: &Arc<NetworkUpgradeActivations>,
    ) -> Result<TreeStateCheckpointRowVerification, String> {
        let canonical = self.canonical.clone();
        let activations = Arc::clone(activations);
        tokio::task::spawn_blocking(move || {
            let mut checked = canonical
                .current_snapshot()
                .verify_tree_state_checkpoint_at(height, &activations);
            if matches!(&checked, Err(error) if is_retryable_snapshot_error(error)) {
                checked = canonical
                    .current_snapshot()
                    .verify_tree_state_checkpoint_at(height, &activations);
            }
            checked.map_err(|error: CanonicalStoreError| error.to_string())
        })
        .await
        .map_err(|error| error.to_string())?
    }

    async fn write_record(
        &self,
        next_from: BlockHeight,
        damage: Option<CanonicalStoreDamage>,
        last_completed_at_unix_secs: Option<u64>,
    ) -> Result<(), String> {
        write_watermark_file(
            self.watermark_file.clone(),
            next_from,
            damage,
            last_completed_at_unix_secs,
        )
        .await
    }
}

impl CheckpointStore for PostgresTreeStateVerifier {
    fn record_location(&self) -> String {
        "tree_state_verification table".to_owned()
    }

    async fn verify_from(
        &self,
        from: BlockHeight,
        activations: &Arc<NetworkUpgradeActivations>,
    ) -> Result<TreeStateCheckpointVerification, StepFailure> {
        self.verify_tree_state_checkpoints(from, STEP_ROWS, Arc::clone(activations))
            .await
            .map_err(StepFailure::before_any_row)
    }

    async fn verify_at(
        &self,
        height: BlockHeight,
        activations: &Arc<NetworkUpgradeActivations>,
    ) -> Result<TreeStateCheckpointRowVerification, String> {
        self.verify_tree_state_checkpoint_at(height, Arc::clone(activations))
            .await
            .map_err(|error| error.to_string())
    }

    async fn write_record(
        &self,
        next_from: BlockHeight,
        damage: Option<CanonicalStoreDamage>,
        _last_completed_at_unix_secs: Option<u64>,
    ) -> Result<(), String> {
        self.record(next_from, damage)
            .await
            .map_err(|error| error.to_string())
    }
}

enum StepOutcome {
    Progressed,
    CycleCompleted,
    Cancelled,
    Damaged(TreeStateCheckpointMismatch),
    /// A store error stopped the step after the rows the progress already
    /// counts.
    Interrupted(String),
}

/// How far the current cycle has come.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct CycleProgress {
    /// Height the next step verifies from.
    next_from: BlockHeight,
    /// Rows the cycle has verified.
    rows: u64,
}

impl CycleProgress {
    const fn starting_at(next_from: BlockHeight) -> Self {
        Self { next_from, rows: 0 }
    }

    /// Counts `verified_rows` that passed and moves to `next_from`, whether
    /// the step that verified them ended normally or on a store error, so
    /// rows a failed step verified are not verified again.
    fn advance(&mut self, verified_rows: u32, next_from: Option<BlockHeight>) {
        self.rows = self.rows.saturating_add(u64::from(verified_rows));
        if let Some(next_from) = next_from {
            self.next_from = next_from;
        }
        metrics::counter!("zinder_ingest_tree_state_verification_rows_total")
            .increment(u64::from(verified_rows));
    }
}

/// How long the pass waits after reading `rows` so it stays under
/// `max_rows_per_second` on average.
fn pacing_pause(rows: u32, max_rows_per_second: NonZeroU32) -> Duration {
    Duration::from_secs_f64(f64::from(rows) / f64::from(max_rows_per_second.get()))
}

/// How long the pass waits before it writes a damage record again after
/// `failed_attempts` writes failed: doubling from
/// [`DAMAGE_RECORD_FIRST_RETRY`] up to [`RETRY_INTERVAL`].
fn damage_record_retry_delay(failed_attempts: u32) -> Duration {
    DAMAGE_RECORD_FIRST_RETRY
        .saturating_mul(2_u32.saturating_pow(failed_attempts.saturating_sub(1)))
        .min(RETRY_INTERVAL)
}

/// A step that stopped on a store error, with the rows it verified first.
struct StepFailure {
    verified_rows: u32,
    next_from: Option<BlockHeight>,
    reason: String,
}

impl StepFailure {
    fn before_any_row(reason: impl std::fmt::Display) -> Self {
        Self {
            verified_rows: 0,
            next_from: None,
            reason: reason.to_string(),
        }
    }
}

/// Resumable state of the pass.
struct VerificationPass<Store> {
    store: Store,
    settings: PassSettings,
    progress: CycleProgress,
    /// Damage the pass reports and records, which a restart checks again.
    recorded_damage: Option<CanonicalStoreDamage>,
    /// Height the progress record holds.
    recorded: Option<BlockHeight>,
    /// Unix timestamp when the last completed cycle finished.
    last_completed_at_unix_secs: Option<u64>,
    /// Remaining delay before the initial cycle starts on restart.
    initial_cycle_delay: Option<Duration>,
    last_watermark_write: Instant,
    cycle_started_at: Instant,
}

impl<Store: CheckpointStore> VerificationPass<Store> {
    /// Starts at the recorded height when the record names this store, and
    /// keeps reporting the damage it records. A record the pass cannot read
    /// is damage at an unknown height, checked by a cycle from the start.
    /// Damage reported from a record that names another store is cleared.
    fn resume(store: Store, recorded: RecordedProgress, settings: PassSettings) -> Self {
        let (next_from, recorded, recorded_damage, last_completed_at_unix_secs) = match recorded {
            RecordedProgress::Absent => (BlockHeight::new(0), None, None, None),
            RecordedProgress::Unreadable(reason) => {
                // `recorded_in` has logged the record it could not read.
                if settings.store_damage.current() != Some(CanonicalStoreDamage::UNKNOWN) {
                    log_unreadable_record(&store.record_location(), &reason);
                }
                (
                    BlockHeight::new(0),
                    None,
                    Some(CanonicalStoreDamage::UNKNOWN),
                    None,
                )
            }
            RecordedProgress::OtherStore => {
                tracing::warn!(
                    target: "zinder::ingest",
                    event = "tree_state_verification_watermark_discarded",
                    path = %store.record_location(),
                    "tree-state verification ignores progress recorded for another store and starts a new cycle"
                );
                (BlockHeight::new(0), None, None, None)
            }
            RecordedProgress::ThisStore {
                next_height,
                damage,
                last_completed_at_unix_secs,
            } => (
                next_height,
                Some(next_height),
                damage,
                last_completed_at_unix_secs,
            ),
        };
        let initial_cycle_delay = if recorded_damage.is_none() && next_from == BlockHeight::new(0) {
            last_completed_at_unix_secs.map(|completed_at| {
                remaining_cycle_delay(completed_at, unix_now_secs(), CYCLE_INTERVAL)
            })
        } else {
            None
        };
        match recorded_damage {
            Some(damage) => settings.store_damage.report(damage),
            None if settings.store_damage.current().is_some() => {
                tracing::warn!(
                    target: "zinder::ingest",
                    event = "tree_state_verification_recorded_damage_discarded",
                    "the recorded canonical store damage names another store, so ingest no longer reports it"
                );
                settings.store_damage.clear();
            }
            None => {}
        }
        record_watermark_metric(next_from);
        Self {
            store,
            settings,
            progress: CycleProgress::starting_at(next_from),
            recorded_damage,
            recorded,
            last_completed_at_unix_secs,
            initial_cycle_delay,
            last_watermark_write: Instant::now(),
            cycle_started_at: Instant::now(),
        }
    }

    /// Checks recorded damage again, then verifies cycle after cycle while
    /// historical work may run, until `cancel` fires or a row fails.
    async fn run(mut self, cancel: &CancellationToken) {
        tracing::info!(
            target: "zinder::ingest",
            event = "tree_state_verification_started",
            from_height = self.progress.next_from.value(),
            max_rows_per_second = self.settings.config.max_rows_per_second.get(),
            "tree-state verification started"
        );
        if let Some(damage) = self.recorded_damage {
            if !self.recheck_recorded_damage(damage, cancel).await {
                self.store.release_idle_reader();
                return;
            }
        } else if let Some(delay) = self.initial_cycle_delay.take()
            && !delay.is_zero()
        {
            self.store.release_idle_reader();
            if sleep_or_cancel(delay, cancel).await {
                return;
            }
        }
        let mut prepare_cycle = true;
        loop {
            if !self.settings.gate.is_open() {
                self.store.release_idle_reader();
            }
            if wait_for_work_or_cancelled(|| self.settings.gate.record_open_metric(), cancel).await
            {
                self.store.release_idle_reader();
                return;
            }
            if prepare_cycle {
                if let Err(reason) = self.store.prepare_cycle().await {
                    self.store.release_idle_reader();
                    log_retry(&reason);
                    if sleep_or_cancel(RETRY_INTERVAL, cancel).await {
                        return;
                    }
                    continue;
                }
                prepare_cycle = false;
            }
            let pause = match self.step(cancel).await {
                StepOutcome::Progressed => continue,
                StepOutcome::Cancelled => {
                    self.store.release_idle_reader();
                    return;
                }
                StepOutcome::CycleCompleted => {
                    self.store.release_idle_reader();
                    prepare_cycle = true;
                    CYCLE_INTERVAL
                }
                StepOutcome::Damaged(mismatch) => {
                    self.store.release_idle_reader();
                    self.record_damage(&mismatch, cancel).await;
                    return;
                }
                StepOutcome::Interrupted(reason) => {
                    self.store.release_idle_reader();
                    log_retry(&reason);
                    RETRY_INTERVAL
                }
            };
            if sleep_or_cancel(pause, cancel).await {
                return;
            }
        }
    }

    /// Checks recorded damage again before the pass waits for historical
    /// work, retrying store errors, and returns whether the pass continues:
    /// `false` once the damage is confirmed or `cancel` fires.
    ///
    /// Damage recorded at a row clears only once a row stored at that height
    /// passes. Damage at or above a height clears once the step from it
    /// passes, and damage at an unknown height once a full cycle passes.
    async fn recheck_recorded_damage(
        &mut self,
        damage: CanonicalStoreDamage,
        cancel: &CancellationToken,
    ) -> bool {
        loop {
            let outcome = match damage.site {
                CanonicalStoreDamageSite::Row(height) => self.recheck_row(height).await,
                CanonicalStoreDamageSite::AtOrAbove(_) => self.step(cancel).await,
                CanonicalStoreDamageSite::Unknown => match self.step(cancel).await {
                    StepOutcome::Progressed => continue,
                    outcome @ (StepOutcome::CycleCompleted
                    | StepOutcome::Cancelled
                    | StepOutcome::Damaged(_)
                    | StepOutcome::Interrupted(_)) => outcome,
                },
            };
            match outcome {
                StepOutcome::Damaged(mismatch) => {
                    self.record_damage(&mismatch, cancel).await;
                    return false;
                }
                StepOutcome::Cancelled => return false,
                StepOutcome::Progressed | StepOutcome::CycleCompleted => {
                    tracing::warn!(
                        target: "zinder::ingest",
                        event = "tree_state_verification_recorded_damage_cleared",
                        height = damage.height().map(BlockHeight::value),
                        "the canonical store damage ingest reported passes verification again; ingest attests the canonical store again"
                    );
                    self.settings.store_damage.clear();
                    self.recorded_damage = None;
                    self.record_watermark(true).await;
                    return true;
                }
                StepOutcome::Interrupted(reason) => {
                    self.store.release_idle_reader();
                    log_retry(&reason);
                    if sleep_or_cancel(RETRY_INTERVAL, cancel).await {
                        return false;
                    }
                }
            }
        }
    }

    /// Verifies the row stored at exactly `height`. A missing row is
    /// damage there, because the store never drops a settled row.
    async fn recheck_row(&self, height: BlockHeight) -> StepOutcome {
        match self
            .store
            .verify_at(height, &self.settings.network_upgrade_activations)
            .await
        {
            Ok(TreeStateCheckpointRowVerification::Intact) => StepOutcome::Progressed,
            Ok(TreeStateCheckpointRowVerification::Absent) => {
                StepOutcome::Damaged(TreeStateCheckpointMismatch {
                    height,
                    kind: TreeStateCheckpointMismatchKind::Row,
                    pool: self.recorded_damage.and_then(|damage| damage.pool),
                    reason: "the tree-state checkpoint recorded as damaged is no longer stored"
                        .to_owned(),
                })
            }
            Ok(TreeStateCheckpointRowVerification::Mismatch(mismatch)) => {
                StepOutcome::Damaged(mismatch)
            }
            Err(reason) => StepOutcome::Interrupted(reason),
        }
    }

    /// Verifies up to [`STEP_ROWS`] rows and paces the pass by the rows read,
    /// including rows a step that fails verified before it failed.
    async fn step(&mut self, cancel: &CancellationToken) -> StepOutcome {
        let verification = match self
            .store
            .verify_from(
                self.progress.next_from,
                &self.settings.network_upgrade_activations,
            )
            .await
        {
            Ok(verification) => verification,
            Err(failure) => {
                self.progress
                    .advance(failure.verified_rows, failure.next_from);
                if self.pace(failure.verified_rows, cancel).await {
                    return StepOutcome::Cancelled;
                }
                self.record_watermark(false).await;
                return StepOutcome::Interrupted(failure.reason);
            }
        };
        if let Some(mismatch) = verification.mismatch {
            self.progress.advance(verification.verified_rows, None);
            return StepOutcome::Damaged(mismatch);
        }
        self.progress
            .advance(verification.verified_rows, Some(verification.next_from));
        if self.pace(verification.verified_rows, cancel).await {
            return StepOutcome::Cancelled;
        }
        if verification.reached_settled_tip {
            self.complete_cycle().await;
            return StepOutcome::CycleCompleted;
        }
        self.record_watermark(false).await;
        StepOutcome::Progressed
    }

    /// Holds the pass so the rows it verifies stay under the configured rate
    /// on average, returning whether it was cancelled.
    async fn pace(&self, rows: u32, cancel: &CancellationToken) -> bool {
        let pause = pacing_pause(rows, self.settings.config.max_rows_per_second);
        cancel.is_cancelled() || (!pause.is_zero() && sleep_or_cancel(pause, cancel).await)
    }

    /// Starts the next cycle from the history predecessor. Damage at an
    /// unknown height is not recorded with it: the cycle that just passed
    /// cleared it.
    async fn complete_cycle(&mut self) {
        metrics::counter!("zinder_ingest_tree_state_verification_cycles_total").increment(1);
        tracing::info!(
            target: "zinder::ingest",
            event = "tree_state_verification_cycle_completed",
            rows_verified = self.progress.rows,
            duration_seconds = self.cycle_started_at.elapsed().as_secs(),
            "every settled tree-state checkpoint passed verification"
        );
        self.progress = CycleProgress::starting_at(BlockHeight::new(0));
        self.cycle_started_at = Instant::now();
        self.last_completed_at_unix_secs = Some(unix_now_secs());
        if self.recorded_damage == Some(CanonicalStoreDamage::UNKNOWN) {
            self.recorded_damage = None;
        }
        self.record_watermark(true).await;
    }

    /// Reports `mismatch` to the store's readers and ingest readiness, and
    /// then records it as the pass's progress, so a restart reports and
    /// checks the damage again.
    ///
    /// The report comes first and never depends on the record: recording
    /// waits on a durable write, readers must not attest the store
    /// meanwhile, and a write that fails is retried, with backoff, until it
    /// is durable or `cancel` fires.
    async fn record_damage(
        &mut self,
        mismatch: &TreeStateCheckpointMismatch,
        cancel: &CancellationToken,
    ) {
        let damage = CanonicalStoreDamage::from(mismatch);
        report_damage(&self.settings, damage, &mismatch.reason);
        self.recorded_damage = Some(damage);
        self.progress.next_from = mismatch.height;
        let mut failed_attempts: u32 = 0;
        while let Err(error) = self.write_watermark().await {
            failed_attempts = failed_attempts.saturating_add(1);
            let retry_in = damage_record_retry_delay(failed_attempts);
            tracing::error!(
                target: "zinder::ingest",
                event = "tree_state_verification_damage_record_failed",
                reason = %error,
                failed_attempts,
                retry_in_seconds = retry_in.as_secs(),
                "could not record canonical store damage; ingest keeps reporting it and writes the record again"
            );
            if sleep_or_cancel(retry_in, cancel).await {
                return;
            }
        }
    }

    /// Records where the cycle continues from and any damage found, at most
    /// every [`WATERMARK_WRITE_INTERVAL`] unless `now` is set. A record that
    /// fails is left to the next one.
    async fn record_watermark(&mut self, now: bool) {
        record_watermark_metric(self.progress.next_from);
        if !now
            && (self.recorded == Some(self.progress.next_from)
                || self.last_watermark_write.elapsed() < WATERMARK_WRITE_INTERVAL
                || (self.progress.next_from == BlockHeight::new(0)
                    && self.recorded_damage.is_none()
                    && self.last_completed_at_unix_secs.is_none()))
        {
            return;
        }
        if let Err(error) = self.write_watermark().await {
            tracing::warn!(
                target: "zinder::ingest",
                event = "tree_state_verification_watermark_write_failed",
                reason = %error,
                "could not record tree-state verification progress; a restart resumes from the last recorded height"
            );
        }
    }

    /// Writes where the cycle continues from and any damage found.
    async fn write_watermark(&mut self) -> Result<(), String> {
        let next_from = self.progress.next_from;
        record_watermark_metric(next_from);
        self.store
            .write_record(
                next_from,
                self.recorded_damage,
                self.last_completed_at_unix_secs,
            )
            .await?;
        self.recorded = Some(next_from);
        self.last_watermark_write = Instant::now();
        Ok(())
    }
}

/// Reports `damage` through the store-damage signal and parks ingest
/// readiness with it, unless another terminal cause, such as a writer parked
/// on a reorg deeper than its window, already parks it.
fn report_damage(settings: &PassSettings, damage: CanonicalStoreDamage, reason: &str) {
    settings.store_damage.report(damage);
    let readiness = settings.gate.readiness();
    let admission = readiness.admission_state();
    let parked = readiness.park_admission_unless_parked(ReadinessState {
        current_height: admission.current_height,
        target_height: admission.target_height,
        ..ReadinessState::not_ready(damage_readiness_cause(damage))
    });
    metrics::counter!("zinder_ingest_tree_state_verification_mismatches_total").increment(1);
    tracing::error!(
        target: "zinder::ingest",
        event = "tree_state_verification_mismatch",
        height = damage.height().map(BlockHeight::value),
        pool = damage.pool.map_or("none", ShieldedProtocol::rpc_pool_name),
        reason = %reason,
        readiness_parked = parked,
        "a stored tree-state checkpoint failed verification; ingest reports canonical_store_damaged until the canonical store is rebuilt"
    );
}

fn record_watermark_metric(height: BlockHeight) {
    metrics::gauge!("zinder_ingest_tree_state_verification_watermark_height")
        .set(f64::from(height.value()));
}

/// The pass's progress file inside the canonical store directory.
///
/// It records the store's construction manifest digest, so a rebuilt store
/// starts a new cycle instead of trusting it.
#[derive(Clone)]
pub(crate) struct WatermarkFile {
    path: PathBuf,
    construction_manifest_sha256: String,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct WatermarkRecord {
    version: u32,
    construction_manifest_sha256: String,
    next_height: u32,
    /// The damage the pass found, absent while it has found none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    damaged: Option<RecordedDamage>,
    /// Unix seconds when the last full verification cycle completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_completed_at_unix_secs: Option<u64>,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct RecordedDamage {
    site: RecordedSite,
    /// Height of the row, or the first height the damage may cover; absent
    /// for damage at an unknown height.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    height: Option<u32>,
    /// Node RPC name of the pool whose frontier failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pool: Option<String>,
}

#[derive(Clone, Copy, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum RecordedSite {
    Row,
    AtOrAbove,
    Unknown,
}

impl RecordedDamage {
    fn new(damage: CanonicalStoreDamage) -> Self {
        let (site, height) = match damage.site {
            CanonicalStoreDamageSite::Row(height) => (RecordedSite::Row, Some(height.value())),
            CanonicalStoreDamageSite::AtOrAbove(height) => {
                (RecordedSite::AtOrAbove, Some(height.value()))
            }
            CanonicalStoreDamageSite::Unknown => (RecordedSite::Unknown, None),
        };
        Self {
            site,
            height,
            pool: damage.pool.map(|pool| pool.rpc_pool_name().to_owned()),
        }
    }

    /// Returns the recorded damage, or `None` when the record names a row
    /// or a first height without that height.
    fn damage(&self) -> Option<CanonicalStoreDamage> {
        let site = match (self.site, self.height.map(BlockHeight::new)) {
            (RecordedSite::Row, Some(height)) => CanonicalStoreDamageSite::Row(height),
            (RecordedSite::AtOrAbove, Some(height)) => CanonicalStoreDamageSite::AtOrAbove(height),
            (RecordedSite::Unknown, _) => CanonicalStoreDamageSite::Unknown,
            (RecordedSite::Row | RecordedSite::AtOrAbove, None) => return None,
        };
        Some(CanonicalStoreDamage {
            site,
            pool: self
                .pool
                .as_deref()
                .and_then(ShieldedProtocol::from_rpc_pool_name),
        })
    }
}

/// A watermark record this release reads.
struct ReadableWatermark {
    construction_manifest_sha256: String,
    next_height: BlockHeight,
    damage: Option<CanonicalStoreDamage>,
    last_completed_at_unix_secs: Option<u64>,
}

/// What reading the watermark file found.
enum WatermarkRead {
    /// No file: the pass has never recorded progress for this directory.
    Absent,
    /// A file the pass cannot use, for this reason.
    Unreadable(String),
    /// A record this release reads, for whichever store wrote it.
    Recorded(ReadableWatermark),
}

/// Reads the record at `path`, telling a missing file apart from one that
/// cannot be read, does not parse, carries another version, or names damage
/// without its height.
fn read_watermark_record(path: &Path) -> WatermarkRead {
    let encoded = match std::fs::read(path) {
        Ok(encoded) => encoded,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return WatermarkRead::Absent,
        Err(error) => return WatermarkRead::Unreadable(error.to_string()),
    };
    let record = match serde_json::from_slice::<WatermarkRecord>(&encoded) {
        Ok(record) => record,
        Err(error) => return WatermarkRead::Unreadable(error.to_string()),
    };
    if record.version != WATERMARK_VERSION {
        return WatermarkRead::Unreadable(format!(
            "record version {} differs from {WATERMARK_VERSION}",
            record.version
        ));
    }
    let damage = match record.damaged.as_ref().map(RecordedDamage::damage) {
        None => None,
        Some(Some(damage)) => Some(damage),
        Some(None) => {
            return WatermarkRead::Unreadable("recorded damage names no height".to_owned());
        }
    };
    WatermarkRead::Recorded(ReadableWatermark {
        construction_manifest_sha256: record.construction_manifest_sha256,
        next_height: BlockHeight::new(record.next_height),
        damage,
        last_completed_at_unix_secs: record.last_completed_at_unix_secs,
    })
}

/// What a watermark file records for the store the pass verifies.
enum RecordedProgress {
    /// No file.
    Absent,
    /// A file the pass cannot read, for this reason.
    Unreadable(String),
    /// A record written for another store.
    OtherStore,
    /// A record written for this store.
    ThisStore {
        next_height: BlockHeight,
        damage: Option<CanonicalStoreDamage>,
        last_completed_at_unix_secs: Option<u64>,
    },
}

impl WatermarkFile {
    pub(crate) fn new(
        canonical_primary_path: &Path,
        construction_manifest_sha256: [u8; 32],
    ) -> Self {
        Self {
            path: canonical_primary_path.join(TREE_STATE_VERIFICATION_WATERMARK_FILE),
            construction_manifest_sha256: hex::encode(construction_manifest_sha256),
        }
    }

    /// Returns what the file records about this store.
    fn recorded(&self) -> RecordedProgress {
        match read_watermark_record(&self.path) {
            WatermarkRead::Absent => RecordedProgress::Absent,
            WatermarkRead::Unreadable(reason) => RecordedProgress::Unreadable(reason),
            WatermarkRead::Recorded(record)
                if record.construction_manifest_sha256 == self.construction_manifest_sha256 =>
            {
                RecordedProgress::ThisStore {
                    next_height: record.next_height,
                    damage: record.damage,
                    last_completed_at_unix_secs: record.last_completed_at_unix_secs,
                }
            }
            WatermarkRead::Recorded(_) => RecordedProgress::OtherStore,
        }
    }

    pub(crate) fn write(
        &self,
        next_height: BlockHeight,
        damage: Option<CanonicalStoreDamage>,
        last_completed_at_unix_secs: Option<u64>,
    ) -> std::io::Result<()> {
        write_progress_record(
            &self.path,
            &WatermarkRecord {
                version: WATERMARK_VERSION,
                construction_manifest_sha256: self.construction_manifest_sha256.clone(),
                next_height: next_height.value(),
                damaged: damage.map(RecordedDamage::new),
                last_completed_at_unix_secs,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows a step verified before a store error stopped it are counted and
    /// skipped, and the pass paces them as it paces a step that succeeded.
    #[test]
    fn a_failed_step_keeps_its_verified_rows_and_charges_them_to_the_rate() {
        let mut progress = CycleProgress::starting_at(BlockHeight::new(0));

        progress.advance(60, Some(BlockHeight::new(60)));

        assert_eq!(
            progress,
            CycleProgress {
                next_from: BlockHeight::new(60),
                rows: 60,
            }
        );
        let rate = NonZeroU32::new(25).unwrap_or(NonZeroU32::MIN);
        assert_eq!(pacing_pause(60, rate), Duration::from_millis(2_400));

        // A step that failed before any row keeps the cycle where it was.
        progress.advance(0, None);
        assert_eq!(progress.next_from, BlockHeight::new(60));
    }

    #[test]
    fn a_failed_damage_record_is_retried_with_capped_backoff() {
        let delays = (1..=7)
            .map(damage_record_retry_delay)
            .map(|delay| delay.as_secs())
            .collect::<Vec<_>>();

        assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30]);
        assert_eq!(damage_record_retry_delay(u32::MAX), RETRY_INTERVAL);
    }

    /// A record tells a missing file apart from one ingest cannot use, so
    /// only a missing file reads as a store never found damaged.
    #[test]
    fn a_record_that_cannot_be_used_is_unreadable_rather_than_absent()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory
            .path()
            .join(TREE_STATE_VERIFICATION_WATERMARK_FILE);
        assert!(matches!(
            read_watermark_record(&path),
            WatermarkRead::Absent
        ));

        for unusable in [
            &b"{\"version\": 1, \"construction"[..],
            br#"{"version": 2, "construction_manifest_sha256": "00", "next_height": 0}"#,
            br#"{"version": 1, "construction_manifest_sha256": "00", "next_height": 0, "damaged": {"site": "row"}}"#,
        ] {
            std::fs::write(&path, unusable)?;
            assert!(
                matches!(read_watermark_record(&path), WatermarkRead::Unreadable(_)),
                "{}",
                String::from_utf8_lossy(unusable)
            );
        }
        std::fs::remove_file(&path)?;
        std::fs::create_dir(&path)?;
        assert!(matches!(
            read_watermark_record(&path),
            WatermarkRead::Unreadable(_)
        ));
        Ok(())
    }

    #[test]
    fn recorded_damage_keeps_its_site_through_the_record() -> Result<(), Box<dyn std::error::Error>>
    {
        let directory = tempfile::tempdir()?;
        let file = WatermarkFile::new(directory.path(), [7; 32]);
        for damage in [
            CanonicalStoreDamage {
                site: CanonicalStoreDamageSite::Row(BlockHeight::new(200)),
                pool: Some(ShieldedProtocol::Sapling),
            },
            CanonicalStoreDamage {
                site: CanonicalStoreDamageSite::AtOrAbove(BlockHeight::new(41)),
                pool: None,
            },
            CanonicalStoreDamage::UNKNOWN,
        ] {
            file.write(BlockHeight::new(41), Some(damage), Some(1_700_000_000))?;
            let RecordedProgress::ThisStore {
                next_height,
                damage: recorded,
                last_completed_at_unix_secs,
            } = file.recorded()
            else {
                return Err("a record written for this store must read back".into());
            };
            assert_eq!(
                (next_height, recorded, last_completed_at_unix_secs),
                (BlockHeight::new(41), Some(damage), Some(1_700_000_000))
            );
        }
        Ok(())
    }

    #[test]
    fn remaining_cycle_delay_clamps_elapsed_and_backwards_clocks() {
        let interval = CYCLE_INTERVAL;
        assert_eq!(interval, Duration::from_hours(24));
        assert_eq!(remaining_cycle_delay(1_000, 1_000, interval), interval);
        assert_eq!(
            remaining_cycle_delay(1_000, 1_000 + 2 * 3_600, interval),
            Duration::from_hours(22)
        );
        assert_eq!(
            remaining_cycle_delay(1_000, 1_000 + 25 * 3_600, interval),
            Duration::ZERO
        );
        assert_eq!(remaining_cycle_delay(2_000, 1_500, interval), interval);
    }

    #[test]
    fn postgres_recorded_progress_preserves_completion_timestamp() {
        let completed = RecordedProgress::from(PostgresTreeStateVerificationRecord::Recorded {
            next_height: BlockHeight::new(0),
            damage: None,
            last_completed_at_unix_secs: Some(1_700_000_000),
        });
        assert!(matches!(
            completed,
            RecordedProgress::ThisStore {
                next_height,
                damage: None,
                last_completed_at_unix_secs: Some(1_700_000_000),
            } if next_height == BlockHeight::new(0)
        ));

        let mid_cycle = RecordedProgress::from(PostgresTreeStateVerificationRecord::Recorded {
            next_height: BlockHeight::new(42),
            damage: None,
            last_completed_at_unix_secs: None,
        });
        assert!(matches!(
            mid_cycle,
            RecordedProgress::ThisStore {
                next_height,
                damage: None,
                last_completed_at_unix_secs: None,
            } if next_height == BlockHeight::new(42)
        ));
    }
}
