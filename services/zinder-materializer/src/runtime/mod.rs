//! Runtime entrypoints and CLI parsing for `zinder-materializer`.

pub mod config;

use std::{
    ffi::OsString, net::SocketAddr, path::Path, path::PathBuf, process::ExitCode, sync::Arc,
};

use clap::{Parser, Subcommand};
use parking_lot::RwLock;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_core::{NetworkUpgradeActivations, wire::encode_zinder_native_chain_name};
use zinder_materialized_views::MaterializedViewStore;
use zinder_runtime::{
    ComposedReadiness, OpsHealthcheckArgs, OpsServerError, Readiness, ReadinessCause,
    ReadinessState, RuntimeService, StartupPhase, TracingSubscriberError,
    cancel_on_terminating_signal, host_cpu_meets_compiled_baseline,
    host_cpu_meets_pasta_backend_baseline, install_metrics_recorder_for_service,
    install_tracing_subscriber, section_defaults::default_ops_listen_addr, spawn_ops_endpoint_for,
};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreRequirements, RocksDbCanonicalSecondary,
    RocksDbCanonicalStore,
};

use crate::{
    ConventionalFeeDistributionBackfillConfig, ConventionalFeeDistributionBackfillContext,
    DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL, MaterializedViewReplayConfig,
    MaterializedViewTailer, MaterializerError, ReplayPrevoutCaches,
    TransactionComponentBackfillConfig, TransactionComponentBackfillContext, ViewBackfillGate,
    VolumeSpaceGuard, open_primary_materialized_view_store, require_genesis_complete_history,
    seed_backfill_owned_consumer_cursors, spawn_conventional_fee_distribution_backfill_task,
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

/// Command-line interface for the `zinder-materializer` runtime.
#[derive(Debug, Parser)]
#[command(name = "zinder-materializer")]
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

/// Subcommands supported by `zinder-materializer`.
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

/// Runs the standalone `zinder-materializer` CLI from process arguments.
pub async fn main_from_env(binary_name: &str) -> ExitCode {
    dispatch_cli(binary_name, Cli::try_parse()).await
}

/// Runs this role as the process entry point, owning its tracing subscriber.
pub async fn run_process_from_args<I, T>(binary_name: &str, args: I) -> ExitCode
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    dispatch_cli(binary_name, Cli::try_parse_from(args)).await
}

async fn dispatch_cli(binary_name: &str, parsed: Result<Cli, clap::Error>) -> ExitCode {
    let cli = match parsed {
        Ok(cli) => cli,
        Err(error) => return print_clap_error(&error),
    };
    if let Some(Command::Healthcheck(healthcheck)) = &cli.command {
        return run_healthcheck(binary_name, healthcheck, cli.config_path.as_deref());
    }
    if cli.print_config {
        if let Err(error) = install_tracing_subscriber() {
            return emit_tracing_subscriber_error(binary_name, &error);
        }
        return run_print_config(cli);
    }
    let tracing = match zinder_runtime::install_runtime_tracing_subscriber(
        RuntimeService::Materializer,
        cli.config_path.as_deref(),
    ) {
        Ok(tracing) => tracing,
        Err(error) => return emit_tracing_subscriber_error(binary_name, &error),
    };
    let exit = run_parsed_cli(cli).await;
    tracing.shutdown().await;
    exit
}

async fn run_parsed_cli(cli: Cli) -> ExitCode {
    if !host_cpu_meets_compiled_baseline() || !host_cpu_meets_pasta_backend_baseline() {
        return ExitCode::FAILURE;
    }
    let load_config_phase = StartupPhase::LoadConfig.start();
    let config_path = cli.config_path.clone();
    let config = match load_materializer_config(config_path, cli.into()) {
        Ok(config) => {
            load_config_phase.complete();
            config
        }
        Err(error) => {
            load_config_phase.fail(&error);
            return emit_runtime_error(&error);
        }
    };
    match run_materializer(config).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => emit_runtime_error(&error),
    }
}

#[allow(
    clippy::print_stdout,
    reason = "--print-config is a structured TOML data dump, not a log event"
)]
fn run_print_config(cli: Cli) -> ExitCode {
    let config_path = cli.config_path.clone();
    match load_materializer_config(config_path, cli.into())
        .and_then(|config| materializer_config_toml(&config))
    {
        Ok(rendered_toml) => {
            println!("{rendered_toml}");
            ExitCode::SUCCESS
        }
        Err(error) => emit_runtime_error(&error),
    }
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
        install_metrics_recorder_for_service(
            RuntimeService::Materializer,
            env!("CARGO_PKG_VERSION"),
            network_name,
        )
        .map_err(OpsServerError::from)?;
    }
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[]);
    composed.publish_admission(ReadinessState::not_ready(
        ReadinessCause::StorageUnavailable,
    ));
    let ops_handle = spawn_ops_endpoint_for(
        RuntimeService::Materializer,
        config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        network_name,
        readiness.clone(),
        Arc::from([]),
    )
    .await?;
    let cancel = CancellationToken::new();
    let signal = cancel_on_terminating_signal(cancel.clone());
    let writer_phase = spawn_writer_phase_observer(
        config.ingest_control.addr.clone(),
        config.ingest_control.bearer_token.clone(),
        composed.clone(),
        cancel.clone(),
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
    let outcome = materialize(&config, &readiness, &composed, &cancel).await;
    composed.publish_shutting_down();
    cancel.cancel();
    signal.abort();
    await_worker_task("writer_phase_observer", writer_phase).await;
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

/// Opens the stores, then builds and follows every bundled view until cancelled.
async fn materialize(
    config: &MaterializerConfig,
    readiness: &Readiness,
    composed: &ComposedReadiness,
    cancel: &CancellationToken,
) -> Result<(), MaterializerRunError> {
    record_explorer_views_admitted(false);
    let Some(AdmittedStores {
        canonical,
        activations,
        reorg_policy,
        materialized_view_store,
    }) = admit_stores(config, cancel).await?
    else {
        return Ok(());
    };
    publish_admitted(readiness, composed, &materialized_view_store);
    let volume_space_guard =
        VolumeSpaceGuard::new(&config.storage_path, config.min_free_bytes).map(Arc::new);
    // Pruning only deletes undo below the reorg window and frees space, so it
    // is exempt from the view-work gates and starts before the wait below.
    let undo_index_pruning =
        spawn_undo_index_pruning_task(materialized_view_store.clone(), cancel.clone());
    // Cursor seeding writes view rows, so it waits for the same writer-phase,
    // memory, and free-space gates as replay.
    if !wait_for_view_work_admission(
        composed.runtime_readiness(),
        volume_space_guard.clone(),
        DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL,
        cancel,
    )
    .await
    {
        await_worker_task(UNDO_INDEX_PRUNING_WORKER, undo_index_pruning).await;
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
    let budget_metrics = spawn_materialized_view_replay_budget_metrics_task(
        MaterializedViewReplayConfig::DEFAULT,
        volume_space_guard.clone(),
        MATERIALIZED_VIEW_REPLAY_BUDGET_SAMPLE_INTERVAL,
        readiness.clone(),
        cancel.clone(),
    );
    let canonical = Arc::new(RwLock::new(canonical));
    let tailer = spawn_materialized_view_tailer_task(
        MaterializedViewTailer {
            canonical: Arc::clone(&canonical),
            materialized_view_store: materialized_view_store.clone(),
            config: MaterializedViewReplayConfig::DEFAULT,
            activations: Arc::clone(&activations),
            reorg_window_blocks: reorg_policy.reorg_window_blocks(),
            chain_event_retention_window: config.retention.chain_event_window(),
            cursor_at_risk_warning: config.retention.cursor_at_risk_warning(),
            prevout_caches: ReplayPrevoutCaches::default(),
            volume_space_guard,
        },
        DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL,
        backfill_gate.clone(),
        cancel.clone(),
    );
    await_view_workers(
        ViewWorkers {
            canonical,
            activations,
            materialized_view_store,
            undo_index_pruning,
            budget_metrics,
            tailer,
        },
        backfill_gate,
        cancel.clone(),
    )
    .await;
    Ok(())
}

struct ViewWorkers {
    canonical: Arc<RwLock<RocksDbCanonicalSecondary>>,
    activations: Arc<NetworkUpgradeActivations>,
    materialized_view_store: MaterializedViewStore,
    undo_index_pruning: JoinHandle<()>,
    budget_metrics: JoinHandle<()>,
    tailer: JoinHandle<()>,
}

async fn await_view_workers(
    workers: ViewWorkers,
    backfill_gate: ViewBackfillGate,
    cancel: CancellationToken,
) {
    let ViewWorkers {
        canonical,
        activations,
        materialized_view_store,
        undo_index_pruning,
        budget_metrics,
        tailer,
    } = workers;
    let conventional_fee_distribution_backfill = spawn_conventional_fee_distribution_backfill_task(
        ConventionalFeeDistributionBackfillConfig::DEFAULT,
        ConventionalFeeDistributionBackfillContext::new(
            Arc::clone(&canonical),
            Arc::clone(&activations),
            materialized_view_store.clone(),
        ),
        backfill_gate.clone(),
        cancel.clone(),
    );
    let transaction_component_backfill = spawn_transaction_component_backfill_task(
        TransactionComponentBackfillConfig::DEFAULT,
        TransactionComponentBackfillContext::new(canonical, activations, materialized_view_store),
        backfill_gate,
        cancel,
    );
    await_worker_task("materialized_view_tailer", tailer).await;
    await_worker_task(UNDO_INDEX_PRUNING_WORKER, undo_index_pruning).await;
    await_worker_task("materialized_view_replay_budget_metrics", budget_metrics).await;
    await_worker_task(
        "conventional_fee_distribution_backfill",
        conventional_fee_distribution_backfill,
    )
    .await;
    await_worker_task(
        "transaction_component_backfill",
        transaction_component_backfill,
    )
    .await;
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

async fn await_worker_task(worker: &'static str, handle: JoinHandle<()>) {
    if let Err(join_error) = handle.await {
        tracing::warn!(
            target: "zinder::materializer",
            event = "materializer_worker_join_failed",
            worker,
            error = %join_error,
            "materializer worker task did not shut down cleanly"
        );
    }
}

#[allow(
    clippy::print_stderr,
    reason = "healthcheck runs without a tracing subscriber and reports through its exit code and stderr"
)]
fn run_healthcheck(
    binary_name: &str,
    healthcheck: &OpsHealthcheckArgs,
    config_path: Option<&Path>,
) -> ExitCode {
    match healthcheck.run(
        config_path,
        default_ops_listen_addr(RuntimeService::Materializer),
    ) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{binary_name}: healthcheck failed: {error}");
            ExitCode::FAILURE
        }
    }
}

#[allow(
    clippy::print_stderr,
    reason = "no tracing subscriber is installed, so stderr is the only channel left"
)]
fn emit_tracing_subscriber_error(binary_name: &str, error: &TracingSubscriberError) -> ExitCode {
    eprintln!("{binary_name}: {error}");
    ExitCode::FAILURE
}

fn print_clap_error(error: &clap::Error) -> ExitCode {
    let exit_code = if error.exit_code() == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(u8::try_from(error.exit_code()).unwrap_or(2))
    };
    let _ = error.print();
    exit_code
}

fn emit_runtime_error(error: &MaterializerRunError) -> ExitCode {
    tracing::error!(
        target: "zinder::materializer",
        event = "materializer_run_failed",
        error = %error,
        "materialized-view writer run failed"
    );
    ExitCode::FAILURE
}

#[cfg(test)]
mod tests {
    use super::{MATERIALIZER_OOM_SCORE_ADJ, write_oom_score_adj};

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
}
