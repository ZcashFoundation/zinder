//! Runtime entrypoints and CLI parsing for `zinder-materializer`.

pub mod config;

use std::{ffi::OsString, net::SocketAddr, path::PathBuf, process::ExitCode, sync::Arc};

use clap::{Parser, Subcommand};
use parking_lot::RwLock;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_core::{NetworkUpgradeActivations, wire::encode_zinder_native_chain_name};
use zinder_materialized_views::{MaterializedViewStore, MaterializedViewStoreError};
use zinder_runtime::{
    ComposedReadiness, MergedConfig, OpsHealthcheckArgs, OpsServerError, Readiness, ReadinessCause,
    ReadinessInput, ReadinessState, RoleCommand, RoleProcess, RuntimeService, StartupPhase,
    cancel_on_terminating_signal, install_metrics_recorder_for_service, load_role_config,
    run_role_process, spawn_ops_endpoint_for,
};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreError, CanonicalStoreRequirements,
    RocksDbCanonicalSecondary, RocksDbCanonicalStore,
};

use crate::{
    DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL, MaterializedViewReplayConfig,
    MaterializedViewTailer, MaterializerError, ReplayPrevoutCaches, SettledBackfillConfig,
    SettledBackfillContext, ViewBackfillGate, VolumeSpaceGuard,
    materialized_view_replay::{
        PreparedViews, fatal_canonical_refusal, prepare_view_store, publish_canonical_refusal,
    },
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

struct MaterializerRole;

impl RoleProcess for MaterializerRole {
    type Cli = Cli;
    type Subcommand = ();
    type Error = MaterializerRunError;

    const SERVICE: RuntimeService = RuntimeService::Materializer;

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
    if let Err(MaterializerRunError::Materializer(MaterializerError::CanonicalStore(
        error @ CanonicalStoreError::PathUnavailable { .. },
    ))) = &outcome
    {
        tracing::error!(
            target: "zinder::materializer",
            event = "materializer_canonical_path_unavailable",
            reason = zinder_proto::v1::ops::ErrorReason::StorageUnavailable.as_str_name(),
            %error,
            "cannot read the selected canonical generation"
        );
    }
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
    rebuild: Option<zinder_store::DerivedStoreRebuild>,
}

async fn prepare_views_off_thread(
    cancel: &CancellationToken,
    prepare: impl FnOnce() -> Result<PreparedViews, MaterializedViewStoreError> + Send + 'static,
) -> Result<Option<PreparedViews>, MaterializerError> {
    // Finish any in-flight repair and release its reservation on the blocking
    // thread before acknowledging shutdown.
    let cancel = cancel.clone();
    tokio::task::spawn_blocking(move || {
        if cancel.is_cancelled() {
            return Ok(None);
        }
        let views = prepare()?;
        Ok((!cancel.is_cancelled()).then_some(views))
    })
    .await
    .map_err(|error| MaterializerError::BlockingTaskFailed {
        reason: format!("view store preparation: {error}"),
    })?
}

/// Waits for a published canonical store, then admits it and opens the view
/// store primary. Returns `None` once the runtime is cancelled.
async fn admit_stores(
    config: &MaterializerConfig,
    composed: &ComposedReadiness,
    cancel: &CancellationToken,
) -> Result<Option<AdmittedStores>, MaterializerRunError> {
    let Some(canonical) = open_canonical_secondary_when_published(config, composed, cancel).await?
    else {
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
    let path = config.storage_path.clone();
    let budget = config.materialized_view_rocksdb_budget;
    let Some((materialized_view_store, rebuild)) = prepare_views_off_thread(cancel, move || {
        prepare_view_store(&path, budget, reorg_policy)
    })
    .await?
    else {
        return Ok(None);
    };
    Ok(Some(AdmittedStores {
        canonical,
        activations,
        reorg_policy,
        materialized_view_store,
        rebuild,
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
        rebuild,
    }) = admit_stores(config, composed, cancel).await?
    else {
        return Ok(());
    };
    if rebuild.is_some() {
        publish_rebuilding(composed);
    } else {
        publish_admitted(readiness, composed, &materialized_view_store);
    }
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
    seed_backfills(&canonical, &activations, &materialized_view_store);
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
        rebuild,
    )
    .await
    .map_err(MaterializerRunError::from)
}

fn seed_backfills(
    canonical: &RocksDbCanonicalSecondary,
    activations: &NetworkUpgradeActivations,
    materialized_view_store: &MaterializedViewStore,
) {
    if let Err(error) =
        seed_backfill_owned_consumer_cursors(canonical, activations, materialized_view_store)
    {
        tracing::warn!(
            target: "zinder::materializer",
            event = "materialized_view_backfill_cursor_seed_failed",
            error = %error,
            "failed to seed backfill-owned consumer cursors; those consumers replay retained history instead"
        );
    }
}

async fn publish_rebuilt_views(
    mut rebuild: zinder_store::DerivedStoreRebuild,
    views: &MaterializedViewStore,
    canonical: &Arc<RwLock<RocksDbCanonicalSecondary>>,
    gate: &ViewBackfillGate,
    cancel: &CancellationToken,
) -> Result<(), MaterializerError> {
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(()),
            () = gate.wait_for_replay() => {}
        }
        let store = views.clone();
        let canonical = Arc::clone(canonical);
        let publication_gate = gate.clone();
        let publication_cancel = cancel.clone();
        let retry = tokio::task::spawn_blocking(move || {
            // The writer can advance after a replay notification but before
            // the tailer's next poll. Refresh and pin the fence through cutover.
            let mut guard = canonical.write();
            if !guard.has_admitted_view() {
                publication_gate.set_materialized_views_caught_up(false);
                return Ok(Some(rebuild));
            }
            if let Err(error) = guard.try_catch_up() {
                publish_canonical_refusal(&publication_gate, &error);
                if fatal_canonical_refusal(&error) {
                    return Err(error.into());
                }
                return Ok(Some(rebuild));
            }
            if publication_cancel.is_cancelled() {
                return Ok(Some(rebuild));
            }
            let outcome = store.try_publish_rebuild(rebuild, &guard.chain_epoch()?)?;
            if outcome.is_some() {
                publication_gate.set_materialized_views_caught_up(false);
            }
            drop(guard);
            Ok::<_, MaterializerError>(outcome)
        })
        .await
        .map_err(|error| MaterializerError::BlockingTaskFailed {
            reason: error.to_string(),
        })??;
        let Some(reservation) = retry else { break };
        rebuild = reservation;
    }
    let composed = gate.readiness();
    publish_admitted(&composed.runtime_readiness(), &composed, views);
    Ok(())
}

struct ViewWorkers {
    canonical: Arc<RwLock<RocksDbCanonicalSecondary>>,
    activations: Arc<NetworkUpgradeActivations>,
    materialized_view_store: MaterializedViewStore,
    undo_index_pruning: JoinHandle<()>,
    budget_metrics: JoinHandle<()>,
    tailer: JoinHandle<Result<(), MaterializerError>>,
}

async fn await_view_workers(
    workers: ViewWorkers,
    backfill_gate: ViewBackfillGate,
    cancel: CancellationToken,
    rebuild: Option<zinder_store::DerivedStoreRebuild>,
) -> Result<(), MaterializerError> {
    let ViewWorkers {
        canonical,
        activations,
        materialized_view_store,
        undo_index_pruning,
        budget_metrics,
        tailer,
    } = workers;
    let publish_and_backfill = async {
        if let Some(rebuild) = rebuild {
            publish_rebuilt_views(
                rebuild,
                &materialized_view_store,
                &canonical,
                &backfill_gate,
                &cancel,
            )
            .await?;
        }
        if cancel.is_cancelled() {
            return Ok(());
        }
        let context = SettledBackfillContext::new(canonical, activations, materialized_view_store);
        let fees = spawn_conventional_fee_distribution_backfill_task(
            SettledBackfillConfig::DEFAULT,
            context.clone(),
            backfill_gate.clone(),
            cancel.clone(),
        );
        let components = spawn_transaction_component_backfill_task(
            SettledBackfillConfig::DEFAULT,
            context,
            backfill_gate,
            cancel.clone(),
        );
        await_worker_task("conventional_fee_distribution_backfill", fees).await;
        await_worker_task("transaction_component_backfill", components).await;
        Ok(())
    };
    let replay = async {
        tailer
            .await
            .map_err(|error| MaterializerError::BlockingTaskFailed {
                reason: format!("materialized-view tailer: {error}"),
            })??;
        if !cancel.is_cancelled() {
            return Err(MaterializerError::MaterializedViewDispatch(
                "materialized-view tailer exited before shutdown".to_owned(),
            ));
        }
        Ok(())
    };
    // Finish both futures so an in-flight blocking cutover or backfill is never detached.
    tokio::pin!(publish_and_backfill, replay);
    let outcome = tokio::select! {
        biased;
        stopped = &mut replay => {
            cancel.cancel();
            stopped.and(publish_and_backfill.await)
        }
        published = &mut publish_and_backfill => {
            cancel.cancel();
            published.and(replay.await)
        }
    };
    await_worker_task(UNDO_INDEX_PRUNING_WORKER, undo_index_pruning).await;
    await_worker_task("materialized_view_replay_budget_metrics", budget_metrics).await;
    outcome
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
    composed: &ComposedReadiness,
    cancel: &CancellationToken,
) -> Result<Option<RocksDbCanonicalSecondary>, MaterializerError> {
    let mut previous = None;
    loop {
        let open_config = config.clone();
        let outcome = tokio::task::spawn_blocking(move || open_canonical_secondary(&open_config))
            .await
            .map_err(|error| MaterializerError::BlockingTaskFailed {
                reason: error.to_string(),
            })?;
        if let Ok(Some(canonical)) = outcome {
            tracing::info!(
                target: "zinder::materializer",
                event = "materialized_view_canonical_secondary_opened",
                storage_path = %config.storage_path.display(),
                secondary_path = %config.secondary_path.display(),
                "materializer opened its canonical secondary"
            );
            return Ok(Some(canonical));
        }
        let cause = match &outcome {
            Err(CanonicalStoreError::Header(refusal)) => (*refusal).into(),
            _ => ReadinessCause::StorageUnavailable,
        };
        if previous.as_ref() != Some(&cause) {
            composed.publish_admission(ReadinessState::not_ready(cause.clone()));
            previous = Some(cause);
            tracing::info!(
                target: "zinder::materializer",
                event = "materialized_view_canonical_secondary_unavailable",
                error = ?outcome.as_ref().err(),
                storage_path = %config.storage_path.display(),
                "canonical store unavailable for materialized views"
            );
        }
        if let Err(error) = outcome
            && fatal_canonical_refusal(&error)
        {
            return Err(error.into());
        }
        tokio::select! {
            () = cancel.cancelled() => return Ok(None),
            () = tokio::time::sleep(CANONICAL_SECONDARY_OPEN_RETRY_INTERVAL) => {}
        }
    }
}

fn open_canonical_secondary(
    config: &MaterializerConfig,
) -> Result<Option<RocksDbCanonicalSecondary>, CanonicalStoreError> {
    let Some(summary) = RocksDbCanonicalStore::read_ready_summary(&config.storage_path)? else {
        return Ok(None);
    };
    RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
        &config.storage_path,
        &config.secondary_path,
        config.network,
        CanonicalStoreRequirements::default(),
        summary.reorg_policy(),
        config.canonical_rocksdb_budget,
    )
    .map(Some)
}

// Gate on the staging store separately so a canonical refusal still reaches
// the operational probes before cutover.
fn publish_rebuilding(composed: &ComposedReadiness) {
    composed.publish_input(
        ReadinessInput::MaterializedViewCatchup,
        ReadinessCause::StorageUnavailable,
    );
    composed.publish_admission(ReadinessState::ready(None));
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
    composed.publish_input(
        ReadinessInput::MaterializedViewCatchup,
        ReadinessCause::Ready,
    );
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

#[cfg(test)]
mod tests {
    use super::{MATERIALIZER_OOM_SCORE_ADJ, write_oom_score_adj};

    #[tokio::test]
    async fn canonical_startup_refusals_distinguish_missing_publication_from_missing_generation()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let config = super::load_materializer_config_with_env(
            None,
            super::MaterializerConfigOverrides {
                network: Some("zcash-regtest".into()),
                storage_path: Some(directory.path().join("canonical")),
                secondary_path: Some(directory.path().join("secondary")),
                ..Default::default()
            },
            [],
        )?;
        assert!(super::open_canonical_secondary(&config)?.is_none());
        let runtime = super::Readiness::default();
        let composed = super::ComposedReadiness::new(runtime.clone(), &[]);
        let cancel = super::CancellationToken::new();
        std::fs::write(
            directory.path().join("canonical.active"),
            br#"{"current":7,"retained":[0],"migration":null}"#,
        )?;
        let admission = tokio::time::timeout(
            super::CANONICAL_SECONDARY_OPEN_RETRY_INTERVAL,
            super::open_canonical_secondary_when_published(&config, &composed, &cancel),
        )
        .await?;
        assert!(matches!(
            admission,
            Err(super::MaterializerError::CanonicalStore(
                super::CanonicalStoreError::PathUnavailable { .. }
            ))
        ));
        assert_eq!(
            runtime.report().cause,
            super::ReadinessCause::StorageUnavailable
        );
        assert!(!config.storage_path.exists());
        Ok(())
    }

    #[test]
    fn a_single_mismatched_entry_in_a_complete_manifest_is_replaced()
    -> Result<(), Box<dyn std::error::Error>> {
        use prost::Message as _;
        use zinder_core::{BlockHash, BlockHeight, BlockId, wire::encode_rpc_block_hash_hex};
        use zinder_materialized_views::{
            BLOCK_SUMMARY_COLUMN_FAMILY, BlockSummaryConsumer, MaterializedViewConsumerSchema,
            MaterializedViewRead, MaterializedViewStore, MaterializedViewStoreOptions,
        };
        use zinder_proto::v1::explorer::{BlockSummary, BlockSummaryRecord};
        const BUNDLED: &[MaterializedViewConsumerSchema] =
            MaterializedViewStore::bundled_consumers();
        const OLD: [MaterializedViewConsumerSchema; BUNDLED.len()] = {
            let mut schemas = [BUNDLED[0]; BUNDLED.len()];
            let mut index = 0;
            while index < BUNDLED.len() {
                schemas[index] = BUNDLED[index];
                index += 1;
            }
            schemas[0].schema_version = 0;
            schemas
        };
        let temporary = tempfile::tempdir()?;
        let root = MaterializedViewStore::path_for_canonical(temporary.path());
        let policy = zinder_store::CanonicalReorgPolicy::new(3)?;
        let budget = zinder_store::RocksDbResourceBudget::for_local_tests();
        let old = MaterializedViewStore::open(
            &root,
            MaterializedViewStoreOptions {
                consumers: &OLD,
                rocksdb_resource_budget: budget,
                ..Default::default()
            },
        )?;
        let stale = OLD[0].column_families[0];
        let tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([7; 32]));
        let key = BlockSummaryConsumer::key_for_height(tip.height);
        let row = BlockSummaryRecord {
            summary: Some(BlockSummary {
                block_height: tip.height.value(),
                block_hash: encode_rpc_block_hash_hex(tip.hash),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec();
        old.put_consumer(stale, b"old", b"data")?;
        old.put_consumer(BLOCK_SUMMARY_COLUMN_FAMILY, &key, &row)?;
        drop(old);
        let (writer, rebuild) = super::prepare_view_store(temporary.path(), budget, policy)?;
        assert!(rebuild.is_none());
        assert_eq!(writer.get_consumer(stale, b"old")?, None);
        assert_eq!(writer.replay_head()?, Some(tip));
        assert_eq!(
            writer.get_consumer(BLOCK_SUMMARY_COLUMN_FAMILY, &key)?,
            Some(row)
        );
        Ok(())
    }

    #[test]
    fn partial_manifest_preserves_the_matching_view_and_resets_only_the_changed_schema()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_materialized_views::{
            MEMPOOL_EVENT_COUNTS_COLUMN_FAMILY, MEMPOOL_EVENT_COUNTS_SCHEMA, MaterializedViewRead,
            MaterializedViewStore, MaterializedViewStoreOptions, REORG_INCIDENTS_COLUMN_FAMILY,
            REORG_INCIDENTS_SCHEMA,
        };
        use zinder_store::{CanonicalReorgPolicy, RocksDbResourceBudget};
        const OLD: &[zinder_materialized_views::MaterializedViewConsumerSchema] =
            &[REORG_INCIDENTS_SCHEMA, {
                let mut old = MEMPOOL_EVENT_COUNTS_SCHEMA;
                old.schema_version = 0;
                old
            }];
        let temporary = tempfile::tempdir()?;
        let root = MaterializedViewStore::path_for_canonical(temporary.path());
        let policy = CanonicalReorgPolicy::new(3)?;
        let budget = RocksDbResourceBudget::for_local_tests();
        let old = MaterializedViewStore::open(
            &root,
            MaterializedViewStoreOptions {
                consumers: OLD,
                rocksdb_resource_budget: budget,
                ..Default::default()
            },
        )?;
        old.put_consumer(REORG_INCIDENTS_COLUMN_FAMILY, b"saved", b"incident")?;
        old.put_chain_event_cursor(REORG_INCIDENTS_SCHEMA.name, b"cursor")?;
        old.put_consumer(MEMPOOL_EVENT_COUNTS_COLUMN_FAMILY, b"old", b"invalid")?;
        drop(old);
        let (store, rebuild) = super::prepare_view_store(temporary.path(), budget, policy)?;
        assert!(rebuild.is_none());
        assert!(store.has_explorer_view_manifest());
        assert_eq!(
            store
                .get_consumer(REORG_INCIDENTS_COLUMN_FAMILY, b"saved")?
                .as_deref(),
            Some(b"incident".as_slice())
        );
        assert_eq!(
            store
                .get_chain_event_cursor(REORG_INCIDENTS_SCHEMA.name)?
                .as_deref(),
            Some(b"cursor".as_slice())
        );
        assert_eq!(
            store.get_consumer(MEMPOOL_EVENT_COUNTS_COLUMN_FAMILY, b"old")?,
            None
        );
        drop(store);
        assert!(
            super::prepare_view_store(temporary.path(), budget, policy)?
                .1
                .is_none()
        );
        Ok(())
    }

    fn legacy_view_root(canonical: &std::path::Path) -> eyre::Result<std::path::PathBuf> {
        let root = zinder_materialized_views::MaterializedViewStore::path_for_canonical(canonical);
        let old = zinder_store::open_bounded_rocksdb(
            zinder_store::RocksDbOpenRole::Primary { path: &root },
            zinder_store::RocksDbResourceBudget::for_local_tests(),
            |_, _| Vec::new(),
        )?;
        old.db.put(b"legacy", b"unmodified")?;
        Ok(root)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancellation_during_view_preparation_leaves_the_reservation_reusable()
    -> eyre::Result<()> {
        use zinder_store::{CanonicalReorgPolicy, DerivedStoreRebuild, RocksDbResourceBudget};
        let temporary = tempfile::tempdir()?;
        let path = temporary.path().to_owned();
        let root = legacy_view_root(&path)?;
        let policy = CanonicalReorgPolicy::new(3)?;
        let cancel = super::CancellationToken::new();
        let (started, waiting) = tokio::sync::oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let preparation = super::prepare_views_off_thread(&cancel, move || {
            let views =
                super::prepare_view_store(&path, RocksDbResourceBudget::for_local_tests(), policy)?;
            let _ = started.send(views.1.as_ref().map(|r| r.staging_path().to_owned()));
            assert!(
                resume
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .is_ok(),
                "preparation blocked the only runtime worker"
            );
            Ok(views)
        });
        let shutdown = async {
            let staging = waiting
                .await?
                .ok_or_else(|| eyre::eyre!("missing reservation"))?;
            cancel.cancel();
            release.send(())?;
            Ok::<_, eyre::Report>(staging)
        };
        let (prepared, staging) = tokio::join!(preparation, shutdown);
        assert!(prepared?.is_none());
        assert_eq!(DerivedStoreRebuild::active_path(&root)?, root);
        assert_eq!(
            DerivedStoreRebuild::begin(&root, &root)?.staging_path(),
            staging?
        );
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_view_staging_restarts_only_on_rebuild_required() -> eyre::Result<()> {
        use zinder_materialized_views::{
            MATERIALIZED_VIEW_STORE_SUBDIR, MaterializedViewStoreError,
        };
        use zinder_store::{
            CanonicalReorgPolicy, DerivedStoreRebuild, RocksDbOpenRole, RocksDbResourceBudget,
            StoreAdmissionError, StoreHeader, open_bounded_rocksdb,
        };
        let policy = CanonicalReorgPolicy::new(3)?;
        let budget = RocksDbResourceBudget::for_local_tests();
        for refusal in [
            StoreAdmissionError::MigrationInProgress,
            StoreAdmissionError::StoreNewerThanBinary,
            StoreAdmissionError::RebuildRequired,
        ] {
            let temporary = tempfile::tempdir()?;
            let root = legacy_view_root(temporary.path())?;
            let pending = DerivedStoreRebuild::begin(&root, &root)?;
            let staging = pending.staging_path().to_owned();
            let interrupted = open_bounded_rocksdb(
                RocksDbOpenRole::Primary { path: &staging },
                budget,
                |_, _| Vec::new(),
            )?;
            if refusal == StoreAdmissionError::MigrationInProgress {
                interrupted
                    .db
                    .put(zinder_store::MIGRATION_JOURNAL_KEY, b"pending")?;
            } else if refusal == StoreAdmissionError::StoreNewerThanBinary {
                let mut writes = rust_rocksdb::WriteBatch::default();
                StoreHeader {
                    identity: MATERIALIZED_VIEW_STORE_SUBDIR.as_bytes(),
                    schema_version: 2,
                    compat_floor: 2,
                }
                .initialize(&mut writes);
                interrupted.db.write(&writes)?;
            }
            drop(interrupted);
            drop(pending);
            let path = temporary.path().to_owned();
            let opened =
                super::prepare_views_off_thread(&super::CancellationToken::new(), move || {
                    super::prepare_view_store(&path, budget, policy)
                })
                .await;
            if refusal == StoreAdmissionError::RebuildRequired {
                let (store, rebuild) = opened?.ok_or_else(|| eyre::eyre!("unexpected shutdown"))?;
                assert!(store.has_explorer_view_manifest());
                assert_eq!(
                    rebuild
                        .ok_or_else(|| eyre::eyre!("missing rebuild"))?
                        .staging_path(),
                    staging
                );
            } else {
                assert!(
                    matches!(opened, Err(super::MaterializerError::MaterializedViewStore(MaterializedViewStoreError::Header(error))) if error == refusal)
                );
                assert!(staging.join("CURRENT").exists());
            }
            assert_eq!(DerivedStoreRebuild::active_path(&root)?, root);
        }
        Ok(())
    }

    fn publication_source(
        dir: &std::path::Path,
    ) -> eyre::Result<(
        zinder_testkit::CanonicalWriterFixture,
        super::Arc<super::RwLock<super::RocksDbCanonicalSecondary>>,
    )> {
        let chain =
            zinder_testkit::ChainFixture::new(zinder_core::Network::ZcashRegtest).extend_blocks(2);
        let writer = zinder_testkit::CanonicalWriterFixture::publish(
            &zinder_testkit::CanonicalBaseline::new(&chain),
            &zinder_testkit::sample_regtest_upgrade_activations(),
        )?;
        let reader = super::RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
            writer.canonical_primary_path(),
            dir.join("reader"),
            zinder_core::Network::ZcashRegtest,
            super::CanonicalStoreRequirements::for_blob_retention(
                zinder_store::RawBlobRetention::None,
            ),
            super::CanonicalReorgPolicy::new(100)?,
            zinder_store::RocksDbResourceBudget::for_local_tests(),
        )?;
        Ok((writer, super::Arc::new(super::RwLock::new(reader))))
    }

    #[tokio::test]
    async fn aborted_tailer_cancels_workers_before_rebuild_publication() -> eyre::Result<()> {
        let temporary = tempfile::tempdir()?;
        let root = legacy_view_root(temporary.path())?;
        let (store, rebuild) = super::prepare_view_store(
            temporary.path(),
            zinder_store::RocksDbResourceBudget::for_local_tests(),
            zinder_store::CanonicalReorgPolicy::new(3)?,
        )?;
        let reservation = rebuild.ok_or_else(|| eyre::eyre!("missing rebuild"))?;
        let staging = reservation.staging_path().to_owned();
        let (_writer, canonical) = publication_source(temporary.path())?;
        let gate = super::ViewBackfillGate::new(super::ComposedReadiness::new(
            super::Readiness::default(),
            &[],
        ));
        let cancel = super::CancellationToken::new();
        let tailer = tokio::spawn(std::future::pending());
        tailer.abort();
        let mut workers = Vec::new();
        let mut spawn_worker = || {
            let worker = tokio::spawn(cancel.clone().cancelled_owned());
            workers.push(worker.abort_handle());
            worker
        };
        let waiting = super::await_view_workers(
            super::ViewWorkers {
                canonical,
                activations: super::Arc::new(zinder_testkit::sample_regtest_upgrade_activations()),
                materialized_view_store: store,
                undo_index_pruning: spawn_worker(),
                budget_metrics: spawn_worker(),
                tailer,
            },
            gate.clone(),
            cancel.clone(),
            Some(reservation),
        );
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(3), waiting).await?;
        assert!(matches!(
            outcome,
            Err(super::MaterializerError::BlockingTaskFailed { .. })
        ));
        assert!(cancel.is_cancelled());
        assert!(workers.iter().all(tokio::task::AbortHandle::is_finished));
        assert!(!gate.is_open());
        assert_eq!(zinder_store::DerivedStoreRebuild::active_path(&root)?, root);
        let retry = zinder_store::DerivedStoreRebuild::begin(&root, &root)?;
        assert_eq!(retry.staging_path(), staging);
        Ok(())
    }

    #[tokio::test]
    async fn a_stop_after_gate_notification_prevents_view_publication() -> eyre::Result<()> {
        let temporary = tempfile::tempdir()?;
        let root = legacy_view_root(temporary.path())?;
        let (store, rebuild) = super::prepare_view_store(
            temporary.path(),
            zinder_store::RocksDbResourceBudget::for_local_tests(),
            zinder_store::CanonicalReorgPolicy::new(3)?,
        )?;
        let gate = super::ViewBackfillGate::new(super::ComposedReadiness::new(
            super::Readiness::default(),
            &[],
        ));
        gate.set_materialized_views_caught_up(true);
        store.record_replay_stop(
            zinder_materialized_views::MaterializedViewReplayStop::TransitionReplaced,
        )?;
        let result = super::publish_rebuilt_views(
            rebuild.ok_or_else(|| eyre::eyre!("missing rebuild"))?,
            &store,
            &publication_source(temporary.path())?.1,
            &gate,
            &super::CancellationToken::new(),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(zinder_store::DerivedStoreRebuild::active_path(&root)?, root);
        Ok(())
    }

    #[tokio::test]
    async fn a_canonical_refusal_during_rebuild_stays_visible_and_prevents_cutover()
    -> eyre::Result<()> {
        let temporary = tempfile::tempdir()?;
        let root = legacy_view_root(temporary.path())?;
        let (store, rebuild) = super::prepare_view_store(
            temporary.path(),
            zinder_store::RocksDbResourceBudget::for_local_tests(),
            zinder_store::CanonicalReorgPolicy::new(3)?,
        )?;
        let runtime = super::Readiness::default();
        let composed = super::ComposedReadiness::new(runtime.clone(), &[]);
        super::publish_rebuilding(&composed);
        assert!(!runtime.report().is_ready);
        composed.publish_input(
            super::ReadinessInput::CanonicalCatchup,
            super::ReadinessCause::MigrationInProgress,
        );
        assert_eq!(
            runtime.report().cause,
            super::ReadinessCause::MigrationInProgress
        );
        composed.publish_input(
            super::ReadinessInput::CanonicalCatchup,
            super::ReadinessCause::Ready,
        );
        assert!(!runtime.report().is_ready);
        let gate = super::ViewBackfillGate::new(composed);
        let cancel = super::CancellationToken::new();
        cancel.cancel();
        super::publish_rebuilt_views(
            rebuild.ok_or_else(|| eyre::eyre!("missing rebuild"))?,
            &store,
            &publication_source(temporary.path())?.1,
            &gate,
            &cancel,
        )
        .await?;
        assert_eq!(zinder_store::DerivedStoreRebuild::active_path(&root)?, root);
        Ok(())
    }

    fn record_replay_tip(
        store: &super::MaterializedViewStore,
        canonical: &super::RwLock<super::RocksDbCanonicalSecondary>,
    ) -> eyre::Result<()> {
        let epoch = canonical.read().chain_epoch()?;
        store.put_consumer_state(
            zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME,
            zinder_materialized_views::MaterializedViewState {
                chain_epoch_id: epoch.id,
                tip_height: epoch.visible_tip_height,
                tip_hash: epoch.visible_tip_hash,
                revision: 1,
                coverage: None,
            },
        )?;
        Ok(())
    }

    #[test]
    fn missing_published_views_refuse_writers_and_readers_until_restored() -> eyre::Result<()> {
        use zinder_materialized_views::{
            MaterializedViewRead, MaterializedViewStore, MaterializedViewStoreError,
            MaterializedViewStoreOptions, REORG_INCIDENTS_COLUMN_FAMILY,
        };
        use zinder_store::{CanonicalReorgPolicy, RocksDbResourceBudget};

        let temp = tempfile::tempdir()?;
        let root = legacy_view_root(temp.path())?;
        let policy = CanonicalReorgPolicy::new(3)?;
        let budget = RocksDbResourceBudget::for_local_tests();
        let prepare = || super::prepare_view_store(temp.path(), budget, policy);
        let (writer, rebuild) = prepare()?;
        let rebuild = rebuild.ok_or_else(|| eyre::eyre!("missing reservation"))?;
        let selected = rebuild.staging_path().to_owned();
        writer.put_consumer(REORG_INCIDENTS_COLUMN_FAMILY, b"saved", b"incident")?;
        drop(writer);
        rebuild.publish()?;

        let metadata = temp.path().join("reader");
        let open_reader = || {
            MaterializedViewStore::open_explorer_views_secondary(
                &root,
                &metadata,
                MaterializedViewStoreOptions {
                    rocksdb_resource_budget: budget,
                    ..Default::default()
                },
            )
        };
        let hidden = temp.path().join("hidden");
        for missing in [&selected, &selected.join("CURRENT")] {
            std::fs::rename(missing, &hidden)?;
            for error in [
                prepare().err(),
                MaterializedViewStore::exists_at_path(&root).err(),
                open_reader().err(),
            ] {
                let Some(MaterializedViewStoreError::Generation(error)) = error else {
                    return Err(eyre::eyre!("missing generation was not refused"));
                };
                assert!(error.to_string().contains("STORAGE_UNAVAILABLE"), "{error}");
                assert!(error.to_string().contains("CURRENT"), "{error}");
            }
            assert!(!missing.try_exists()?);
            assert!(!metadata.try_exists()?);
            std::fs::rename(&hidden, missing)?;
        }
        let (_writer, rebuild) = prepare()?;
        assert!(rebuild.is_none());
        let reader = open_reader()?;
        assert_eq!(
            reader
                .get_consumer(REORG_INCIDENTS_COLUMN_FAMILY, b"saved")?
                .as_deref(),
            Some(b"incident".as_slice())
        );
        Ok(())
    }

    #[tokio::test]
    async fn incompatible_views_wait_for_replay_before_readers_switch()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_materialized_views::MaterializedViewStore;
        use zinder_store::{
            CanonicalReorgPolicy, DerivedStoreRebuild, RocksDbOpenRole, RocksDbResourceBudget,
            open_bounded_rocksdb,
        };

        let temporary = tempfile::tempdir()?;
        let root = legacy_view_root(temporary.path())?;
        let policy = CanonicalReorgPolicy::new(3)?;
        let budget = RocksDbResourceBudget::for_local_tests();
        let (store, rebuild) = super::prepare_view_store(temporary.path(), budget, policy)?;
        let rebuild = rebuild.ok_or("no rebuild")?;
        let staging = rebuild.staging_path().to_owned();
        let gate = super::ViewBackfillGate::new(super::ComposedReadiness::new(
            super::Readiness::default(),
            &[],
        ));
        let cancel = super::CancellationToken::new();
        super::publish_rebuilding(&gate.readiness());
        let (mut writer, canonical) = publication_source(temporary.path())?;
        let notified = canonical.read().chain_epoch()?.id;
        record_replay_tip(&store, &canonical)?;
        let publication = super::publish_rebuilt_views(rebuild, &store, &canonical, &gate, &cancel);
        tokio::pin!(publication);
        tokio::select! {
            biased;
            outcome = &mut publication => return Err(format!("published before replay: {outcome:?}").into()),
            () = tokio::task::yield_now() => {}
        }
        assert_eq!(DerivedStoreRebuild::active_path(&root)?, root);
        gate.readiness().update_admission(|state| {
            state.phase = Some(zinder_runtime::IngestPhase::FollowingTip);
        });
        gate.set_materialized_views_caught_up(true);
        assert!(gate.is_open());
        writer.append_live_block(
            &zinder_testkit::ChainFixture::new(zinder_core::Network::ZcashRegtest).extend_blocks(3),
        )?;
        tokio::select! {
            biased;
            outcome = &mut publication => return Err(format!("published a stale replay notification: {outcome:?}").into()),
            () = async { while gate.is_open() { tokio::task::yield_now().await; } } => {}
        }
        assert_eq!(DerivedStoreRebuild::active_path(&root)?, root);
        assert_ne!(canonical.read().chain_epoch()?.id, notified);
        record_replay_tip(&store, &canonical)?;
        gate.set_materialized_views_caught_up(true);
        publication.await?;
        assert!(gate.readiness().runtime_readiness().report().is_ready);
        assert_eq!(DerivedStoreRebuild::active_path(&root)?, staging);
        assert!(MaterializedViewStore::exists_at_path(&root)?);
        let secondary = MaterializedViewStore::open_explorer_views_secondary(
            &root,
            temporary.path().join("secondary"),
            zinder_materialized_views::MaterializedViewStoreOptions {
                rocksdb_resource_budget: budget,
                ..Default::default()
            },
        )?;
        assert!(secondary.has_explorer_view_manifest());
        let old = open_bounded_rocksdb(
            RocksDbOpenRole::ReadOnlyProbe { path: &root },
            budget,
            |_, _| Vec::new(),
        )?;
        assert_eq!(
            old.db.get(b"legacy")?.as_deref(),
            Some(b"unmodified".as_slice())
        );
        Ok(())
    }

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
