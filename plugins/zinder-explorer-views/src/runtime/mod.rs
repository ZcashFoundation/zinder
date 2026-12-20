//! Runtime entrypoints and CLI parsing for `zinder-explorer-views`.

pub mod config;

use std::{
    ffi::OsString, future::Future, net::SocketAddr, path::PathBuf, process::ExitCode, sync::Arc,
};

use crate::MaterializedViewStore;
use clap::{Parser, Subcommand};
use parking_lot::RwLock;
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;
use zinder_core::{NetworkUpgradeActivations, wire::encode_zinder_native_chain_name};
use zinder_runtime::{
    ComposedReadiness, ErrorChain, MergedConfig, OpsHealthcheckArgs, OpsServerError, Readiness,
    ReadinessCause, ReadinessState, RoleCommand, RoleProcess, ServiceIdentity, StartupPhase,
    cancel_on_terminating_signal, install_metrics_recorder_for_service, load_role_config,
    run_role_process, spawn_ops_endpoint_for,
};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreRequirements, RocksDbCanonicalSecondary,
    RocksDbCanonicalStore,
};

use crate::{
    DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL, MaterializedViewReplayConfig,
    MaterializedViewTailer, MaterializerError, SettledBackfillConfig, SettledBackfillContext,
    ViewBackfillGate, VolumeSpaceGuard, open_primary_materialized_view_store,
    require_genesis_complete_history, seed_backfill_owned_consumer_cursors,
    spawn_conventional_fee_distribution_backfill_task,
    spawn_materialized_view_replay_budget_metrics_task, spawn_materialized_view_tailer_task,
    spawn_transaction_component_backfill_task, spawn_undo_index_pruning_task,
    spawn_writer_phase_observer, wait_for_view_work_admission,
};

pub use config::{
    MaterializerConfig, MaterializerConfigOverrides, MaterializerRunError,
    load_materializer_config, load_materializer_config_with_env, materializer_config_toml,
    resolve_materializer_config_from_raw,
};

const CANONICAL_SECONDARY_OPEN_RETRY_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(5);
const MATERIALIZED_VIEW_REPLAY_BUDGET_SAMPLE_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(5);
const UNDO_INDEX_PRUNING_WORKER: &str = "materialized_view_undo_index_pruning";

/// Command-line interface for the `zinder-explorer-views` materializer runtime.
#[derive(Debug, Parser)]
#[command(name = "zinder-explorer-views")]
#[command(about = "Zinder materialized-view writer")]
#[command(version)]
pub struct Cli {
    /// TOML configuration file loaded before environment variables and CLI overrides.
    #[arg(long = "config", global = true)]
    pub config_path: Option<PathBuf>,
    /// Print the resolved configuration without opening storage or binding.
    #[arg(long = "print-config", global = true)]
    pub print_config: bool,
    /// Network name, such as zcash-regtest.
    #[arg(long)]
    pub network: Option<String>,
    /// Canonical primary path. The view store lives in its `materialized-views` child.
    #[arg(long = "storage-path")]
    pub storage_path: Option<PathBuf>,
    /// Process-owned canonical secondary metadata path.
    #[arg(long = "secondary-path")]
    pub secondary_path: Option<PathBuf>,
    /// Canonical writer `IngestControl` endpoint, such as `http://127.0.0.1:9100`.
    #[arg(long = "ingest-control-addr")]
    pub ingest_control_addr: Option<String>,
    /// Operational HTTP endpoint listen address for /healthz, /readyz, and /metrics.
    #[arg(long = "ops-listen-addr")]
    pub ops_listen_addr: Option<SocketAddr>,
    /// Optional operational subcommand.
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Subcommands supported by `zinder-explorer-views`.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Probe the operational endpoint once and exit 0 only when it answers
    /// HTTP 200. Reads only `[ops] listen_addr` from the `--config` file.
    Healthcheck(OpsHealthcheckArgs),
}

impl From<Cli> for MaterializerConfigOverrides {
    fn from(cli: Cli) -> Self {
        Self {
            network: cli.network,
            storage_path: cli.storage_path,
            secondary_path: cli.secondary_path,
            ingest_control_addr: cli.ingest_control_addr,
            ops_listen_addr: cli.ops_listen_addr,
        }
    }
}

/// How the shared runtime names this service and reports its fatal failure.
pub const SERVICE: ServiceIdentity = ServiceIdentity {
    name: "explorer-materializer",
    default_ops_listen_addr: "127.0.0.1:9111",
    log_run_failure,
};

fn log_run_failure(error: &ErrorChain<'_>) {
    tracing::error!(
        target: "zinder::materializer",
        event = "materializer_run_failed",
        error = %error,
        "materialized-view writer run failed"
    );
}

struct MaterializerRole;

impl RoleProcess for MaterializerRole {
    type Cli = Cli;
    type Subcommand = ();
    type Error = MaterializerRunError;

    const SERVICE: ServiceIdentity = SERVICE;

    fn classify(mut cli: Cli) -> RoleCommand<Cli> {
        if let Some(Command::Healthcheck(args)) = cli.command.take() {
            return RoleCommand::Healthcheck {
                args,
                config_path: cli.config_path,
            };
        }
        if cli.print_config {
            return RoleCommand::PrintConfig(cli);
        }
        let config_path = cli.config_path.clone();
        RoleCommand::Serve { cli, config_path }
    }

    fn render_config(cli: Cli) -> Result<String, MaterializerRunError> {
        let config_path = cli.config_path.clone();
        load_materializer_config(config_path, cli.into())
            .and_then(|config| materializer_config_toml(&config))
    }

    async fn serve(cli: Cli, merged: MergedConfig) -> Result<(), MaterializerRunError> {
        let config =
            load_role_config(|| config::load_materializer_config_from_merged(merged, cli.into()))?;
        run_materializer(config).await
    }
}

/// Runs this role as the process entry point, owning its tracing subscriber.
pub async fn run_process_from_args<I, T>(binary_name: &str, args: I) -> ExitCode
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    run_role_process::<MaterializerRole, _, _>(binary_name, args).await
}

/// Runs the materializer until a terminating signal or a fatal error.
///
/// The process is not ready while it waits for a published canonical store,
/// and ready once it holds the view store primary. View lag is reported in the
/// view status record and metrics, not as a readiness cause.
pub async fn run_materializer(config: MaterializerConfig) -> Result<(), MaterializerRunError> {
    prefer_materializer_as_oom_victim();
    let network_name = encode_zinder_native_chain_name(config.network);
    if config.ops_listen_addr.is_some() {
        install_metrics_recorder_for_service(SERVICE.name, env!("CARGO_PKG_VERSION"), network_name)
            .map_err(OpsServerError::from)?;
    }
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[]);
    composed.publish_admission(ReadinessState::not_ready(
        ReadinessCause::StorageUnavailable,
    ));
    let ops_handle = spawn_ops_endpoint_for(
        SERVICE.name,
        config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        network_name,
        readiness.clone(),
        Arc::from([]),
    )
    .await?;
    let cancel = CancellationToken::new();
    let signal = cancel_on_terminating_signal(cancel.clone());
    let mut workers = MaterializerWorkers::default();
    workers.register(
        "writer_phase_observer",
        spawn_writer_phase_observer(
            config.ingest_control.addr.clone(),
            config.ingest_control.bearer_token.clone(),
            composed.clone(),
            cancel.clone(),
        ),
    );
    StartupPhase::Ready.start().complete();
    tracing::info!(
        target: "zinder::materializer",
        event = "materializer_started",
        network = network_name,
        storage_path = %config.storage_path.display(),
        secondary_path = %config.secondary_path.display(),
        "materialized-view writer started"
    );
    let outcome = materialize(&config, &readiness, &composed, &cancel, &mut workers).await;
    composed.publish_shutting_down();
    cancel.cancel();
    signal.abort();
    workers.shutdown().await;
    if let Some(handle) = ops_handle {
        handle.shutdown().await?;
    }
    tracing::info!(
        target: "zinder::materializer",
        event = "materializer_stopped",
        "materialized-view writer stopped"
    );
    outcome
}

/// Canonical and view stores the materializer admitted at startup.
struct AdmittedStores {
    canonical: RocksDbCanonicalSecondary,
    activations: Arc<NetworkUpgradeActivations>,
    reorg_policy: CanonicalReorgPolicy,
    materialized_view_store: MaterializedViewStore,
}

/// Waits for a published canonical store, then admits it and opens the view
/// store primary. Returns `None` once the runtime is cancelled.
async fn admit_stores(
    config: &MaterializerConfig,
    cancel: &CancellationToken,
) -> Result<Option<AdmittedStores>, MaterializerRunError> {
    let Some(canonical) = open_canonical_secondary_when_published(config, cancel).await else {
        return Ok(None);
    };
    require_genesis_complete_history(&canonical)?;
    let activations = Arc::new(
        canonical
            .network_upgrade_activations()
            .cloned()
            .ok_or_else(|| MaterializerRunError::ActivationScheduleMissing {
                path: config.storage_path.clone(),
            })?,
    );
    let reorg_policy = canonical.reorg_policy();
    let materialized_view_store = open_primary_materialized_view_store(
        &config.storage_path,
        config.network,
        config.materialized_view_rocksdb_budget,
        reorg_policy,
    )
    .map_err(MaterializerError::from)?;
    Ok(Some(AdmittedStores {
        canonical,
        activations,
        reorg_policy,
        materialized_view_store,
    }))
}

/// Opens the stores, then builds and follows every bundled view until cancelled
/// or until any supervised background worker exits unexpectedly.
async fn materialize(
    config: &MaterializerConfig,
    readiness: &Readiness,
    composed: &ComposedReadiness,
    cancel: &CancellationToken,
    workers: &mut MaterializerWorkers,
) -> Result<(), MaterializerRunError> {
    record_explorer_views_admitted(false);
    let Some(AdmittedStores {
        canonical,
        activations,
        reorg_policy,
        materialized_view_store,
    }) = workers
        .race_startup(admit_stores(config, cancel), cancel)
        .await??
    else {
        return Ok(());
    };
    publish_admitted(readiness, composed, &materialized_view_store);
    let volume_space_guard =
        VolumeSpaceGuard::new(&config.storage_path, config.min_free_bytes).map(Arc::new);
    // Pruning only deletes undo below the reorg window and frees space, so it
    // is exempt from the view-work gates and starts before the wait below.
    workers.register_finite(
        UNDO_INDEX_PRUNING_WORKER,
        spawn_undo_index_pruning_task(materialized_view_store.clone(), cancel.clone()),
    );
    // Cursor seeding writes view rows, so it waits for the same writer-phase,
    // memory, and free-space gates as replay.
    if !workers
        .race_startup(
            wait_for_view_work_admission(
                composed.runtime_readiness(),
                volume_space_guard.clone(),
                DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL,
                cancel,
            ),
            cancel,
        )
        .await?
    {
        return Ok(());
    }
    if let Err(error) =
        seed_backfill_owned_consumer_cursors(&canonical, &activations, &materialized_view_store)
    {
        tracing::warn!(
            target: "zinder::materializer",
            event = "materialized_view_backfill_cursor_seed_failed",
            error = %error,
            "failed to seed backfill-owned consumer cursors; those consumers replay retained history instead"
        );
    }
    let backfill_gate = ViewBackfillGate::new(composed.clone());
    register_view_workers(
        ViewWorkerInputs {
            config,
            readiness,
            canonical,
            activations,
            reorg_policy,
            materialized_view_store,
            volume_space_guard,
            backfill_gate,
            cancel,
        },
        workers,
    );
    workers.supervise(cancel).await
}

struct ViewWorkerInputs<'a> {
    config: &'a MaterializerConfig,
    readiness: &'a Readiness,
    canonical: RocksDbCanonicalSecondary,
    activations: Arc<NetworkUpgradeActivations>,
    reorg_policy: CanonicalReorgPolicy,
    materialized_view_store: MaterializedViewStore,
    volume_space_guard: Option<Arc<VolumeSpaceGuard>>,
    backfill_gate: ViewBackfillGate,
    cancel: &'a CancellationToken,
}

fn register_view_workers(inputs: ViewWorkerInputs<'_>, workers: &mut MaterializerWorkers) {
    let ViewWorkerInputs {
        config,
        readiness,
        canonical,
        activations,
        reorg_policy,
        materialized_view_store,
        volume_space_guard,
        backfill_gate,
        cancel,
    } = inputs;
    workers.register(
        "materialized_view_replay_budget_metrics",
        spawn_materialized_view_replay_budget_metrics_task(
            MaterializedViewReplayConfig::DEFAULT,
            volume_space_guard.clone(),
            MATERIALIZED_VIEW_REPLAY_BUDGET_SAMPLE_INTERVAL,
            readiness.clone(),
            cancel.clone(),
        ),
    );
    let canonical = Arc::new(RwLock::new(canonical));
    workers.register(
        "materialized_view_tailer",
        spawn_materialized_view_tailer_task(
            MaterializedViewTailer {
                canonical: Arc::clone(&canonical),
                materialized_view_store: materialized_view_store.clone(),
                config: MaterializedViewReplayConfig::DEFAULT,
                activations: Arc::clone(&activations),
                reorg_window_blocks: reorg_policy.reorg_window_blocks(),
                chain_event_retention_window: config.retention.chain_event_window(),
                cursor_at_risk_warning: config.retention.cursor_at_risk_warning(),
                volume_space_guard,
            },
            DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL,
            backfill_gate.clone(),
            cancel.clone(),
        ),
    );
    let backfill_context =
        SettledBackfillContext::new(canonical, activations, materialized_view_store);
    workers.register(
        "conventional_fee_distribution_backfill",
        spawn_conventional_fee_distribution_backfill_task(
            SettledBackfillConfig::DEFAULT,
            backfill_context.clone(),
            backfill_gate.clone(),
            cancel.clone(),
        ),
    );
    workers.register(
        "transaction_component_backfill",
        spawn_transaction_component_backfill_task(
            SettledBackfillConfig::DEFAULT,
            backfill_context,
            backfill_gate,
            cancel.clone(),
        ),
    );
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum WorkerLifetime {
    Persistent,
    Finite,
}

type SupervisedWorkerOutcome = (&'static str, WorkerLifetime, Result<(), JoinError>);

/// Supervises the materializer's background tasks so an unexpected early exit
/// or panic cancels sibling tasks and returns a typed error, while finite
/// one-shot tasks may complete cleanly.
#[derive(Default)]
struct MaterializerWorkers {
    tasks: JoinSet<SupervisedWorkerOutcome>,
}

impl MaterializerWorkers {
    fn register(&mut self, worker: &'static str, handle: JoinHandle<()>) {
        self.register_with_lifetime(worker, WorkerLifetime::Persistent, handle);
    }

    fn register_finite(&mut self, worker: &'static str, handle: JoinHandle<()>) {
        self.register_with_lifetime(worker, WorkerLifetime::Finite, handle);
    }

    fn register_with_lifetime(
        &mut self,
        worker: &'static str,
        lifetime: WorkerLifetime,
        handle: JoinHandle<()>,
    ) {
        self.tasks
            .spawn(async move { (worker, lifetime, handle.await) });
    }

    /// Runs a startup future while watching already-registered workers for an
    /// unexpected early exit or panic.
    async fn race_startup<T>(
        &mut self,
        startup: impl Future<Output = T>,
        cancel: &CancellationToken,
    ) -> Result<T, MaterializerRunError> {
        tokio::pin!(startup);
        loop {
            tokio::select! {
                outcome = &mut startup => return Ok(outcome),
                Some(exited) = self.tasks.join_next() => {
                    check_worker_exit(exited, cancel)?;
                }
            }
        }
    }

    /// Waits until shutdown is requested or any supervised worker exits early.
    async fn supervise(&mut self, cancel: &CancellationToken) -> Result<(), MaterializerRunError> {
        loop {
            tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                exited = self.tasks.join_next() => {
                    let Some(outcome) = exited else {
                        return Ok(());
                    };
                    check_worker_exit(outcome, cancel)?;
                }
            }
        }
    }

    /// Waits for every remaining worker to stop after cancellation.
    async fn shutdown(mut self) {
        while let Some(outcome) = self.tasks.join_next().await {
            match outcome {
                Ok((_worker, _lifetime, Ok(()))) => {}
                Ok((worker, _lifetime, Err(join_error))) => {
                    tracing::warn!(
                        target: "zinder::materializer",
                        event = "materializer_worker_join_failed",
                        worker,
                        error = %join_error,
                        "materializer worker task did not shut down cleanly"
                    );
                }
                Err(wrapper_error) => {
                    tracing::warn!(
                        target: "zinder::materializer",
                        event = "materializer_worker_join_failed",
                        worker = "supervisor_wrapper",
                        error = %wrapper_error,
                        "materializer worker supervisor task did not shut down cleanly"
                    );
                }
            }
        }
    }
}

fn check_worker_exit(
    outcome: Result<SupervisedWorkerOutcome, JoinError>,
    cancel: &CancellationToken,
) -> Result<(), MaterializerRunError> {
    if cancel.is_cancelled() {
        return Ok(());
    }
    if matches!(outcome, Ok((_worker, WorkerLifetime::Finite, Ok(())))) {
        return Ok(());
    }
    let error = unexpected_worker_exit(outcome);
    cancel.cancel();
    Err(error)
}

fn unexpected_worker_exit(
    outcome: Result<SupervisedWorkerOutcome, JoinError>,
) -> MaterializerRunError {
    let (worker, reason) = match outcome {
        Ok((worker, _lifetime, Ok(()))) => {
            (worker, "exited before shutdown was requested".to_owned())
        }
        Ok((worker, _lifetime, Err(join_error))) => (worker, join_error.to_string()),
        Err(wrapper_error) => ("supervisor_wrapper", wrapper_error.to_string()),
    };
    tracing::error!(
        target: "zinder::materializer",
        event = "materializer_worker_exited_unexpectedly",
        worker,
        reason = %reason,
        "materializer background worker exited unexpectedly; stopping materializer so supervisor can restart it"
    );
    MaterializerRunError::WorkerExitedUnexpectedly { worker, reason }
}

/// Highest Linux `oom_score_adj`: the kernel's out-of-memory killer picks this
/// process before any other in the same memory cgroup.
const MATERIALIZER_OOM_SCORE_ADJ: &str = "1000";

/// Linux path through which a process sets its own out-of-memory score.
#[cfg(target_os = "linux")]
const OWN_OOM_SCORE_ADJ_PATH: &str = "/proc/self/oom_score_adj";

/// Makes the materializer the first process the out-of-memory killer picks.
///
/// Under a unified supervisor the roles share one container memory limit.
/// Raising the score needs no privilege, and it keeps an out-of-memory kill on
/// the optional view writer instead of ingest or wallet serving. Where the
/// host forbids the write, the materializer logs it and keeps the default
/// score; nothing else changes.
fn prefer_materializer_as_oom_victim() {
    #[cfg(target_os = "linux")]
    if let Err(error) = write_oom_score_adj(std::path::Path::new(OWN_OOM_SCORE_ADJ_PATH)) {
        tracing::warn!(
            target: "zinder::materializer",
            event = "materializer_oom_score_unchanged",
            error = %error,
            "could not raise the materializer's out-of-memory score; it keeps the kernel's default victim choice"
        );
    }
}

/// Writes [`MATERIALIZER_OOM_SCORE_ADJ`] to an `oom_score_adj` file.
#[cfg_attr(
    not(target_os = "linux"),
    allow(
        dead_code,
        reason = "only Linux exposes oom_score_adj; the test covers the write"
    )
)]
fn write_oom_score_adj(path: &std::path::Path) -> std::io::Result<()> {
    std::fs::write(path, MATERIALIZER_OOM_SCORE_ADJ)
}

/// Retries the canonical secondary open until the writer publishes a READY
/// primary, or returns `None` once the runtime is cancelled.
///
/// The view store nests inside the canonical directory, so it is opened
/// strictly after a successful secondary open; creating it earlier would make
/// the canonical path exist and route the writer's fresh construction into a
/// reopen it cannot satisfy.
async fn open_canonical_secondary_when_published(
    config: &MaterializerConfig,
    cancel: &CancellationToken,
) -> Option<RocksDbCanonicalSecondary> {
    let mut waiting_logged = false;
    loop {
        match open_canonical_secondary(config) {
            Ok(canonical) => {
                tracing::info!(
                    target: "zinder::materializer",
                    event = "materialized_view_canonical_secondary_opened",
                    storage_path = %config.storage_path.display(),
                    secondary_path = %config.secondary_path.display(),
                    "materializer opened its canonical secondary"
                );
                return Some(canonical);
            }
            Err(error) if !waiting_logged => {
                waiting_logged = true;
                tracing::info!(
                    target: "zinder::materializer",
                    event = "materialized_view_canonical_secondary_unavailable",
                    error = %error,
                    retry_interval_seconds = CANONICAL_SECONDARY_OPEN_RETRY_INTERVAL.as_secs(),
                    "waiting for the canonical writer to publish a ready store before building materialized views"
                );
            }
            Err(_) => {}
        }
        tokio::select! {
            () = cancel.cancelled() => return None,
            () = tokio::time::sleep(CANONICAL_SECONDARY_OPEN_RETRY_INTERVAL) => {}
        }
    }
}

fn open_canonical_secondary(
    config: &MaterializerConfig,
) -> Result<RocksDbCanonicalSecondary, zinder_store::CanonicalStoreError> {
    let summary =
        RocksDbCanonicalStore::read_ready_summary(&config.storage_path)?.ok_or_else(|| {
            zinder_store::CanonicalStoreError::PathUnavailable {
                path: config.storage_path.clone(),
                source: std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "canonical store is not READY",
                ),
            }
        })?;
    RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
        &config.storage_path,
        &config.secondary_path,
        config.network,
        CanonicalStoreRequirements::default(),
        summary.reorg_policy(),
        config.canonical_rocksdb_budget,
    )
}

/// Reports the admitted view manifest and turns readiness ready, keeping the
/// writer phase the observer stamped.
fn publish_admitted(
    readiness: &Readiness,
    composed: &ComposedReadiness,
    materialized_view_store: &MaterializedViewStore,
) {
    readiness.set_materialized_view_identities(
        materialized_view_store
            .consumer_identities()
            .map(|identity| identity.as_str().to_owned())
            .collect(),
    );
    composed.update_admission(|admission| {
        let phase = admission.phase;
        *admission = ReadinessState::ready(None);
        admission.phase = phase;
    });
    record_explorer_views_admitted(true);
    tracing::info!(
        target: "zinder::materializer",
        event = "explorer_views_admitted",
        "materialized-view store admitted"
    );
}

fn record_explorer_views_admitted(admitted: bool) {
    metrics::gauge!("zinder_explorer_views_admitted").set(if admitted { 1.0 } else { 0.0 });
}

#[cfg(test)]
mod tests {
    use tokio_util::sync::CancellationToken;

    use super::{
        MATERIALIZER_OOM_SCORE_ADJ, MaterializerRunError, MaterializerWorkers, write_oom_score_adj,
    };

    #[test]
    fn the_oom_score_write_sets_the_highest_adjustment() -> std::io::Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("oom_score_adj");
        std::fs::write(&path, "0")?;

        write_oom_score_adj(&path)?;

        assert_eq!(std::fs::read_to_string(&path)?, MATERIALIZER_OOM_SCORE_ADJ);
        Ok(())
    }

    #[test]
    fn a_forbidden_oom_score_write_reports_an_error_instead_of_failing_startup()
    -> std::io::Result<()> {
        let directory = tempfile::tempdir()?;
        let unwritable = directory.path().join("missing").join("oom_score_adj");

        assert!(write_oom_score_adj(&unwritable).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn supervisor_cancels_siblings_when_a_worker_exits_early() {
        let cancel = CancellationToken::new();
        let mut workers = MaterializerWorkers::default();
        let sibling_cancel = cancel.clone();
        workers.register(
            "sibling_worker",
            tokio::spawn(async move { sibling_cancel.cancelled().await }),
        );
        workers.register("writer_phase_observer", tokio::spawn(async {}));

        let err = workers.supervise(&cancel).await;
        assert!(cancel.is_cancelled());
        assert!(matches!(
            err,
            Err(MaterializerRunError::WorkerExitedUnexpectedly {
                worker: "writer_phase_observer",
                ..
            })
        ));
        workers.shutdown().await;
    }

    #[tokio::test]
    async fn supervisor_detects_worker_failure_during_startup() {
        let cancel = CancellationToken::new();
        let mut workers = MaterializerWorkers::default();
        workers.register("writer_phase_observer", tokio::spawn(async {}));

        let err = workers
            .race_startup(std::future::pending::<()>(), &cancel)
            .await;
        assert!(cancel.is_cancelled());
        assert!(matches!(
            err,
            Err(MaterializerRunError::WorkerExitedUnexpectedly {
                worker: "writer_phase_observer",
                ..
            })
        ));
        workers.shutdown().await;
    }

    #[tokio::test]
    async fn supervisor_shuts_down_cleanly_on_cancellation() -> Result<(), MaterializerRunError> {
        let cancel = CancellationToken::new();
        let mut workers = MaterializerWorkers::default();
        let worker_cancel = cancel.clone();
        workers.register(
            "materialized_view_tailer",
            tokio::spawn(async move { worker_cancel.cancelled().await }),
        );
        cancel.cancel();

        workers.supervise(&cancel).await?;
        workers.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn supervisor_allows_finite_worker_to_complete_cleanly()
    -> Result<(), MaterializerRunError> {
        let cancel = CancellationToken::new();
        let mut workers = MaterializerWorkers::default();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        workers.register_finite(
            "materialized_view_undo_index_pruning",
            tokio::spawn(async move {
                let _ = done_tx.send(());
            }),
        );
        let sibling_cancel = cancel.clone();
        workers.register(
            "materialized_view_tailer",
            tokio::spawn(async move {
                sibling_cancel.cancelled().await;
            }),
        );

        let cancel_for_test = cancel.clone();
        let stopper = tokio::spawn(async move {
            let _ = done_rx.await;
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            assert!(!cancel_for_test.is_cancelled());
            cancel_for_test.cancel();
        });

        workers.supervise(&cancel).await?;
        let _ = stopper.await;
        workers.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn supervisor_cancels_siblings_when_finite_worker_aborts() {
        let cancel = CancellationToken::new();
        let mut workers = MaterializerWorkers::default();
        let sibling_cancel = cancel.clone();
        workers.register(
            "materialized_view_tailer",
            tokio::spawn(async move { sibling_cancel.cancelled().await }),
        );
        let aborted = tokio::spawn(std::future::pending::<()>());
        aborted.abort();
        workers.register_finite("materialized_view_undo_index_pruning", aborted);

        let err = workers.supervise(&cancel).await;
        assert!(cancel.is_cancelled());
        assert!(matches!(
            err,
            Err(MaterializerRunError::WorkerExitedUnexpectedly {
                worker: "materialized_view_undo_index_pruning",
                ..
            })
        ));
        workers.shutdown().await;
    }
}
