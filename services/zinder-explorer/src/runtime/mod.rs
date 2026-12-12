//! Reusable runtime entrypoints and CLI parsing for `zinder-explorer`.

pub mod config;
mod postgres;
mod secondaries;

use std::{
    ffi::OsString, net::SocketAddr, path::PathBuf, process::ExitCode, sync::Arc, time::Duration,
};

use clap::{Parser, Subcommand};
use parking_lot::RwLock;
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use zinder_core::wire::encode_zinder_native_chain_name;
use zinder_proto::v1::explorer::explorer_query_server::SERVICE_NAME;
use zinder_runtime::{
    ComposedReadiness, MergedConfig, OpsEndpointHandle, OpsHealthcheckArgs, OpsServerError,
    Readiness, ReadinessInput, ReadinessState, RoleCommand, RoleProcess, RuntimeService,
    RuntimeSupervisionError, StartupPhase, SupervisedRuntime, SupervisedTasks,
    guard_public_grpc_bind, install_metrics_recorder_for_service, load_role_config,
    run_role_process, spawn_ops_endpoint_for,
};
use zinder_source::{NodeTarget, ZebraJsonRpcSource, ZebraJsonRpcSourceOptions};
use zinder_store::{
    CanonicalStoreError, CanonicalStoreRequirements, RocksDbCanonicalSecondary,
    RocksDbCanonicalStore,
};

use zinder_materialized_views::MaterializedViewStoreError;

use crate::{ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings, describe_request_metrics};

use secondaries::{
    CatchUpWorkerThreads, ViewAttachment, ViewRefresh, spawn_secondary_catchup_task,
};

/// How long shutdown waits for a secondary catch-up call in flight to return
/// before it leaves the call to end with the process.
const SECONDARY_WORKER_SHUTDOWN_WAIT: Duration = Duration::from_secs(1);

pub use config::{
    ExplorerConfig, ExplorerConfigError, ExplorerConfigOverrides, explorer_config_toml,
    load_explorer_config, load_explorer_config_with_env, resolve_explorer_config_from_raw,
};

type SharedCanonicalSecondary = Arc<RwLock<RocksDbCanonicalSecondary>>;

/// Default cadence for the upstream-observation probe.
///
/// Used when the resolved [`NodeTarget`] does not pin a `[node.health]`
/// `poll_interval`. Mirrors the source plane's default so an
/// explorer-side operator sees the same cadence as the ingest-side
/// probe.
const DEFAULT_UPSTREAM_OBSERVATION_POLL_INTERVAL: Duration =
    Duration::from_millis(zinder_source::DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS);

/// Command-line interface for the `zinder-explorer` gRPC server.
#[derive(Debug, Parser)]
#[command(name = "zinder-explorer")]
#[command(about = "Zinder explorer-plane gRPC server")]
#[command(version)]
pub struct Cli {
    /// TOML configuration file loaded before environment variables and CLI overrides.
    #[arg(long = "config", global = true)]
    pub config_path: Option<PathBuf>,
    /// Print the resolved command configuration without opening storage or binding.
    #[arg(long = "print-config", global = true)]
    pub print_config: bool,
    /// Network name, such as zcash-regtest.
    #[arg(long)]
    pub network: Option<String>,
    /// Canonical storage root containing the explorer materialized-view store.
    #[arg(long = "storage-path")]
    pub storage_path: Option<PathBuf>,
    /// Process-unique metadata root for explorer `RocksDB` secondaries.
    #[arg(long = "secondary-path")]
    pub secondary_path: Option<PathBuf>,
    /// `ExplorerQuery` gRPC listen address, such as 127.0.0.1:9068.
    #[arg(long = "listen-addr")]
    pub listen_addr: Option<SocketAddr>,
    /// Path to a file containing the shared-secret bearer token enforced by
    /// the `ExplorerQuery` endpoint.
    #[arg(long = "bearer-token-path")]
    pub bearer_token_path: Option<PathBuf>,
    /// Operational HTTP endpoint listen address for /healthz, /readyz, /metrics.
    #[arg(long = "ops-listen-addr")]
    pub ops_listen_addr: Option<SocketAddr>,
    /// `WalletQuery` gRPC endpoint that backs the federated read paths.
    /// Empty/unset disables every capability that needs upstream reads.
    #[arg(long = "wallet-query-endpoint")]
    pub wallet_query_endpoint: Option<String>,
    /// Optional operational subcommand.
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Subcommands supported by `zinder-explorer`.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Probe the operational endpoint once and exit 0 only when it answers
    /// HTTP 200. Reads only `[ops] listen_addr` from the `--config` file.
    Healthcheck(OpsHealthcheckArgs),
}

struct ExplorerRole;

impl RoleProcess for ExplorerRole {
    type Cli = Cli;
    type Subcommand = ();
    type Error = ExplorerConfigError;

    const SERVICE: RuntimeService = RuntimeService::Explorer;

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

    fn render_config(cli: Cli) -> Result<String, ExplorerConfigError> {
        let config_path = cli.config_path.clone();
        config::load_explorer_config(config_path, cli.into())
            .and_then(|explorer_config| config::explorer_config_toml(&explorer_config))
    }

    async fn serve(cli: Cli, merged: MergedConfig) -> Result<(), ExplorerConfigError> {
        Box::pin(run_explorer(cli, merged)).await
    }
}

/// Runs this role as the process entry point, owning its tracing subscriber.
pub async fn run_process_from_args<I, T>(binary_name: &str, args: I) -> ExitCode
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    run_role_process::<ExplorerRole, _, _>(binary_name, args).await
}

/// Supervises the explorer server inside a parent runtime such as `zinder serve`.
///
/// The caller provides a bound gRPC listener and owns the operational HTTP
/// endpoint, metrics recorder, CPU checks, and terminating-signal handling. `readiness` receives explorer readiness
/// updates and `cancel` triggers bounded shutdown.
pub async fn serve_supervised(
    mut explorer_config: ExplorerConfig,
    readiness: Readiness,
    cancel: CancellationToken,
    listener: TcpListener,
) -> Result<(), ExplorerConfigError> {
    explorer_config.listen_addr = listener
        .local_addr()
        .map_err(|source| RuntimeSupervisionError::GrpcServer { source })?;
    guard_public_grpc_bind(
        "explorer.listen_addr",
        explorer_config.listen_addr,
        explorer_config.allow_public_bind,
        explorer_config.tls.as_ref(),
    )?;
    explorer_config.ops_listen_addr = None;
    let runtime = SupervisedRuntime::new(RuntimeService::Explorer);
    let shutdown = runtime.shutdown_request();
    let cancel_bridge = tokio::spawn(async move {
        cancel.cancelled().await;
        shutdown.request();
    });
    let outcome = Box::pin(serve_explorer(
        explorer_config,
        runtime,
        readiness,
        Some(listener),
    ))
    .await;
    cancel_bridge.abort();
    outcome
}

async fn run_explorer(cli: Cli, merged: MergedConfig) -> Result<(), ExplorerConfigError> {
    let explorer_config =
        load_role_config(|| config::load_explorer_config_from_merged(merged, cli.into()))?;
    let runtime = SupervisedRuntime::new(RuntimeService::Explorer);
    let _signal_handle = runtime.request_shutdown_on_terminating_signal();
    serve_explorer(explorer_config, runtime, Readiness::default(), None).await
}

// RocksDB creates only the leaf directory of a secondary, so the shared parent must exist.
// Callers invoke this only once a primary store is present, so an explorer that serves without
// stores never touches the path.
fn ensure_secondary_directory(explorer_config: &ExplorerConfig) -> Result<(), ExplorerConfigError> {
    let path = &explorer_config.storage.secondary_path;
    std::fs::create_dir_all(path).map_err(|source| ExplorerConfigError::SecondaryDirectoryCreate {
        path: path.clone(),
        source,
    })
}

/// Keeps both secondaries current and attaches the view store once it is
/// admissible. Only the canonical catch-up decides readiness.
fn spawn_secondary_refresh(
    explorer_config: &ExplorerConfig,
    canonical_secondary: Option<SharedCanonicalSecondary>,
    view_attachment: ViewAttachment,
    composed_readiness: &ComposedReadiness,
    stopping: CancellationToken,
) -> (
    JoinHandle<Result<(), zinder_store::StoreAdmissionError>>,
    CatchUpWorkerThreads,
) {
    let readiness = composed_readiness.runtime_readiness();
    let canonical = canonical_secondary.map(|store| {
        move || {
            let outcome = store.write().try_catch_up().map(drop).map_err(|source| {
                MaterializedViewStoreError::CanonicalSecondary {
                    operation: "catch up canonical secondary",
                    source,
                }
            });
            publish_served_epoch(&readiness, Some(&store));
            outcome
        }
    });
    let attached = view_attachment.attached();
    spawn_secondary_catchup_task(
        canonical,
        ViewRefresh {
            catch_up: move || view_attachment.catch_up(),
            attached,
        },
        composed_readiness.clone(),
        explorer_config.storage.secondary_catchup_interval,
        stopping,
    )
}

#[allow(
    clippy::too_many_lines,
    reason = "the linear startup sequence keeps operator-visible failure ordering auditable"
)]
async fn serve_explorer(
    explorer_config: ExplorerConfig,
    runtime: SupervisedRuntime,
    readiness: Readiness,
    listener: Option<TcpListener>,
) -> Result<(), ExplorerConfigError> {
    if explorer_config.storage_engine == zinder_runtime::StorageEngine::Postgres {
        return Box::pin(postgres::serve_postgres_explorer(
            explorer_config,
            runtime,
            readiness,
            listener,
        ))
        .await;
    }
    let start_api_phase = StartupPhase::StartApi.start();

    if let Some(tls) = &explorer_config.tls {
        tls.prepare_reload_signal()?;
    }
    if explorer_config.ops_listen_addr.is_some()
        && let Err(error) = install_metrics_recorder_for_service(
            RuntimeService::Explorer,
            env!("CARGO_PKG_VERSION"),
            encode_zinder_native_chain_name(explorer_config.network),
        )
        .map_err(OpsServerError::from)
    {
        start_api_phase.fail(&error);
        return Err(error.into());
    }

    let mut ops_handle = spawn_ops_endpoint_for(
        RuntimeService::Explorer,
        explorer_config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(explorer_config.network),
        readiness.clone(),
        Arc::from([]),
    )
    .await?;
    let startup_cancel = runtime.shutdown_requested();
    let canonical_secondary = loop {
        match open_canonical_secondary(&explorer_config) {
            Ok(secondary) => break secondary,
            Err(error) => {
                if let ExplorerConfigError::Store(
                    MaterializedViewStoreError::CanonicalSecondary {
                        source: CanonicalStoreError::Header(refusal),
                        ..
                    },
                ) = &error
                {
                    readiness.set(ReadinessState::not_ready((*refusal).into()));
                    if refusal.is_retryable() {
                        tokio::select! {
                            error = OpsEndpointHandle::startup_failure(ops_handle.as_mut()) => return Err(error.into()),
                            () = startup_cancel.cancelled() => return Ok(()),
                            () = tokio::time::sleep(explorer_config.storage.secondary_catchup_interval) => continue,
                        }
                    }
                }
                start_api_phase.fail(&error);
                return Err(error);
            }
        }
    };
    publish_served_epoch(&readiness, canonical_secondary.as_ref());
    // A view fault never makes the Explorer unready: it serves its canonical
    // methods and reports the views as a degraded dependency.
    let required_inputs: &[ReadinessInput] = match (
        canonical_secondary.is_some(),
        explorer_config.wallet_query_endpoint.is_some(),
    ) {
        (true, true) => &[
            ReadinessInput::CanonicalCatchup,
            ReadinessInput::WalletQueryTip,
        ],
        (true, false) => &[ReadinessInput::CanonicalCatchup],
        (false, _) => &[],
    };
    let composed_readiness = ComposedReadiness::with_required_and_dependency_inputs(
        readiness.clone(),
        required_inputs,
        &[ReadinessInput::MaterializedViewCatchup],
    );

    let grpc_adapter = build_grpc_adapter(&explorer_config, canonical_secondary.clone());
    // The first attempt to attach the views runs in the refresh task, after
    // the listeners serve, so a slow view store never delays startup.
    let view_attachment = ViewAttachment::new(
        explorer_config.clone(),
        grpc_adapter.clone(),
        readiness.clone(),
    );
    let advertised_capabilities = grpc_adapter.advertised_capabilities();
    let router = runtime.public_grpc_router_with_transport(
        (
            grpc_adapter.clone().into_server(),
            zinder_proto::ZINDER_V1_FILE_DESCRIPTOR_SET,
        ),
        explorer_config.client_address_source,
        &readiness,
        |server| {
            server
                .with_tls(explorer_config.tls.clone())
                .with_grpc_web_transport(
                    explorer_config.grpc_web,
                    &explorer_config.cors_origins,
                    SERVICE_NAME,
                )
        },
    )?;
    if let Some(ops) = &ops_handle {
        ops.publish_startup_capabilities(&advertised_capabilities);
    }
    describe_request_metrics();
    let upstream_observation =
        spawn_upstream_observation_probe(&explorer_config, &grpc_adapter, runtime.stopping())?;
    let (secondary_refresh, secondary_workers) = spawn_secondary_refresh(
        &explorer_config,
        canonical_secondary,
        view_attachment,
        &composed_readiness,
        runtime.stopping(),
    );
    // The RocksDB Explorer has no channel to the canonical writer, so it
    // learns the writer's upgrade hold from the `WalletQuery` it composes.
    let wallet_upgrade_hold = grpc_adapter
        .spawn_wallet_upgrade_hold_follower(composed_readiness.clone(), runtime.stopping());
    let tasks = supervised_tasks(
        ops_handle,
        upstream_observation,
        Some(secondary_refresh),
        wallet_upgrade_hold,
    );

    start_api_phase.complete();
    StartupPhase::Ready.start().complete();
    composed_readiness.publish_admission(ReadinessState::ready(None));

    tracing::info!(
        target: "zinder::explorer",
        event = "explorer_started",
        network = encode_zinder_native_chain_name(explorer_config.network),
        listen_addr = %explorer_config.listen_addr,
        storage_path = %explorer_config.storage.path.display(),
        "explorer query gRPC server started"
    );

    let shutdown = runtime.grpc_server_shutdown();
    let server = async move {
        if let Some(listener) = listener {
            router
                .serve_with_incoming_shutdown(listener, shutdown)
                .await
        } else {
            router
                .serve_with_shutdown(explorer_config.listen_addr, shutdown)
                .await
        }
    };
    let supervised = runtime
        .supervise(server, tasks, || composed_readiness.publish_shutting_down())
        .await;
    if !secondary_workers
        .join_within(SECONDARY_WORKER_SHUTDOWN_WAIT)
        .await
    {
        tracing::warn!(
            target: "zinder::explorer",
            event = "secondary_catchup_worker_detached",
            "a secondary catch-up call is still running at shutdown; leaving it to end with the process"
        );
    }
    supervised?;

    tracing::info!(
        target: "zinder::explorer",
        event = "explorer_stopped",
        "explorer query gRPC server stopped"
    );
    Ok(())
}

fn publish_served_epoch(
    readiness: &Readiness,
    canonical_secondary: Option<&SharedCanonicalSecondary>,
) {
    if let Some(epoch) = canonical_secondary.and_then(|store| store.read().chain_epoch().ok()) {
        readiness.set_served_chain_epoch(&epoch);
    }
}

fn supervised_tasks(
    operations: Option<OpsEndpointHandle>,
    upstream_observation: Option<JoinHandle<()>>,
    secondary_refresh: Option<JoinHandle<Result<(), zinder_store::StoreAdmissionError>>>,
    wallet_upgrade_hold: Option<JoinHandle<()>>,
) -> SupervisedTasks {
    let mut tasks = SupervisedTasks::new().with_operations_endpoint(operations);
    if let Some(handle) = upstream_observation {
        tasks = tasks.with("upstream-observation probe", handle);
    }
    if let Some(handle) = secondary_refresh {
        tasks = tasks.with_fallible("secondary catch-up", handle);
    }
    if let Some(handle) = wallet_upgrade_hold {
        tasks = tasks.with("wallet upgrade-hold follower", handle);
    }
    tasks
}

pub(super) fn spawn_upstream_observation_probe(
    explorer_config: &ExplorerConfig,
    grpc_adapter: &ExplorerQueryGrpcAdapter,
    cancel: CancellationToken,
) -> Result<Option<JoinHandle<()>>, ExplorerConfigError> {
    let Some(node) = explorer_config.node.as_ref() else {
        tracing::info!(
            target: "zinder::explorer",
            event = "upstream_observation_probe_skipped",
            reason = "no [node] section configured; ExplorerFreshness.chain_view.upstream_tip stays unset",
        );
        return Ok(None);
    };
    let source = build_zebra_json_rpc_source(node)?;
    let poll_interval = node
        .health
        .as_ref()
        .map_or(DEFAULT_UPSTREAM_OBSERVATION_POLL_INTERVAL, |health| {
            health.poll_interval
        });
    tracing::info!(
        target: "zinder::explorer",
        event = "upstream_observation_probe_started",
        json_rpc_addr = node.json_rpc_addr.as_str(),
        poll_interval_ms = u64::try_from(poll_interval.as_millis()).unwrap_or(u64::MAX),
        "upstream observation probe started",
    );
    Ok(Some(grpc_adapter.spawn_upstream_observation_probe(
        Arc::new(source),
        poll_interval,
        cancel,
    )))
}

fn build_zebra_json_rpc_source(
    node: &NodeTarget,
) -> Result<ZebraJsonRpcSource, ExplorerConfigError> {
    let source = ZebraJsonRpcSource::with_options(
        node.network,
        &node.json_rpc_addr,
        node.node_auth.clone(),
        ZebraJsonRpcSourceOptions {
            request_timeout: node.request_timeout,
            max_response_bytes: node.max_response_bytes,
            broadcast_timeout: node.broadcast_timeout,
            max_concurrent_requests: node.max_concurrent_requests,
        },
    )?;
    Ok(source.with_health_config(node.health.clone()))
}

fn open_canonical_secondary(
    explorer_config: &ExplorerConfig,
) -> Result<Option<SharedCanonicalSecondary>, ExplorerConfigError> {
    let primary_path = &explorer_config.storage.path;
    let current_exists = RocksDbCanonicalStore::active_path(primary_path)
        .map_err(|error| canonical_secondary_error("resolve canonical generation", error))?
        .join("CURRENT")
        .try_exists()
        .map_err(|source| {
            canonical_secondary_error(
                "probe canonical primary",
                CanonicalStoreError::PathUnavailable {
                    path: primary_path.clone(),
                    source,
                },
            )
        })?;
    if !current_exists {
        tracing::info!(
            target: "zinder::explorer",
            event = "canonical_secondary_unavailable",
            "canonical primary store is absent; canonical-backed explorer capabilities disabled"
        );
        return Ok(None);
    }

    let open_storage_phase = StartupPhase::OpenStorage.start();
    let summary = match RocksDbCanonicalStore::read_ready_summary(primary_path) {
        Ok(Some(summary)) => summary,
        Ok(None) => {
            tracing::info!(
                target: "zinder::explorer",
                event = "canonical_secondary_unavailable",
                "canonical primary store is not READY; canonical-backed explorer capabilities disabled"
            );
            open_storage_phase.complete();
            return Ok(None);
        }
        Err(source) => {
            let wrapped = canonical_secondary_error("read canonical store ready summary", source);
            open_storage_phase.fail(&wrapped);
            return Err(wrapped);
        }
    };

    if let Err(error) = ensure_secondary_directory(explorer_config) {
        open_storage_phase.fail(&error);
        return Err(error);
    }
    let secondary_path = explorer_config.storage.secondary_path.join("canonical");
    match RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
        primary_path,
        &secondary_path,
        explorer_config.network,
        CanonicalStoreRequirements::default(),
        summary.reorg_policy(),
        explorer_config.storage.canonical_rocksdb_budget,
    ) {
        Ok(secondary) => {
            tracing::info!(
                target: "zinder::explorer",
                event = "canonical_secondary_opened",
                storage_path = %primary_path.display(),
                secondary_path = %secondary_path.display(),
                visible_tip_height = summary.visible_tip().height.value(),
                "canonical secondary store opened"
            );
            open_storage_phase.complete();
            Ok(Some(Arc::new(RwLock::new(secondary))))
        }
        Err(source) => {
            let wrapped = canonical_secondary_error("open canonical secondary", source);
            open_storage_phase.fail(&wrapped);
            Err(wrapped)
        }
    }
}

fn canonical_secondary_error(
    operation: &'static str,
    source: CanonicalStoreError,
) -> ExplorerConfigError {
    ExplorerConfigError::Store(MaterializedViewStoreError::CanonicalSecondary { operation, source })
}

pub(super) fn build_grpc_adapter(
    explorer_config: &ExplorerConfig,
    canonical_secondary: Option<SharedCanonicalSecondary>,
) -> ExplorerQueryGrpcAdapter {
    let server_info = ExplorerServerInfoSettings {
        network: explorer_config.network,
    };
    // The fee capability also needs attached, current views, which the
    // adapter checks per response; the store may attach after startup.
    let mut grpc_adapter = ExplorerQueryGrpcAdapter::new(server_info)
        .with_prevout_resolution_online(true)
        .with_response_compression(explorer_config.response_compression);
    if let Some(canonical_secondary) = canonical_secondary {
        grpc_adapter = grpc_adapter.with_canonical_store(canonical_secondary);
    }
    if let Some(endpoint) = explorer_config.wallet_query_endpoint.clone() {
        grpc_adapter = grpc_adapter.with_wallet_query_endpoint(endpoint);
    }
    if let Some(token) = explorer_config.bearer_token.clone() {
        grpc_adapter = grpc_adapter.with_bearer_token(token);
    }
    grpc_adapter
}

impl From<Cli> for ExplorerConfigOverrides {
    fn from(cli: Cli) -> Self {
        Self {
            network: cli.network,
            storage_path: cli.storage_path,
            secondary_path: cli.secondary_path,
            listen_addr: cli.listen_addr,
            ops_listen_addr: cli.ops_listen_addr,
            bearer_token_path: cli.bearer_token_path,
            wallet_query_endpoint: cli.wallet_query_endpoint,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use parking_lot::RwLock;
    use tokio_util::sync::CancellationToken;
    use zinder_core::{BlockHeight, Network};
    use zinder_materialized_views::MaterializedViewStore;
    use zinder_runtime::{
        ComposedReadiness, Readiness, ReadinessCause, ReadinessInput, ReadinessState,
    };
    use zinder_store::{
        CanonicalReorgPolicy, CanonicalStoreRequirements, RawBlobRetention,
        RocksDbCanonicalSecondary, RocksDbResourceBudget,
    };
    use zinder_testkit::{
        CanonicalBaseline, CanonicalWriterFixture, ChainFixture, sample_regtest_upgrade_activations,
    };

    use super::secondaries::{ViewStoreOpen, try_open_materialized_view_store};
    use super::{
        ExplorerConfigOverrides, ViewRefresh, load_explorer_config, open_canonical_secondary,
        spawn_secondary_catchup_task,
    };
    use zinder_materialized_views::{MaterializedViewStoreError, MaterializedViewStoreOptions};

    async fn wait_for(readiness: &Readiness, condition: impl Fn(&Readiness) -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !condition(readiness) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn degraded_views(readiness: &Readiness) -> Option<ReadinessCause> {
        readiness
            .report()
            .degraded
            .into_iter()
            .find(|dependency| dependency.input == ReadinessInput::MaterializedViewCatchup)
            .map(|dependency| dependency.cause)
    }

    fn explorer_readiness() -> (Readiness, ComposedReadiness) {
        let readiness = Readiness::default();
        let composed = ComposedReadiness::with_required_and_dependency_inputs(
            readiness.clone(),
            &[ReadinessInput::CanonicalCatchup],
            &[ReadinessInput::MaterializedViewCatchup],
        );
        composed.publish_admission(ReadinessState::ready(None));
        composed.publish_input(ReadinessInput::CanonicalCatchup, ReadinessCause::Ready);
        (readiness, composed)
    }

    #[tokio::test]
    async fn view_repair_degrades_only_the_affected_explorer_dependency() -> eyre::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = load_explorer_config(
            None,
            ExplorerConfigOverrides {
                network: Some("zcash-regtest".to_owned()),
                storage_path: Some(dir.path().join("store")),
                secondary_path: Some(dir.path().join("secondary")),
                ..ExplorerConfigOverrides::default()
            },
        )?;
        let root = MaterializedViewStore::path_for_canonical(&config.storage.path);
        let options = MaterializedViewStoreOptions {
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        };
        drop(MaterializedViewStore::open(
            &root,
            MaterializedViewStoreOptions {
                consumers: &[zinder_materialized_views::REORG_INCIDENTS_SCHEMA],
                ..options
            },
        )?);
        let writer = MaterializedViewStore::repair_explorer_views(&root, options)?;
        let pending = writer
            .consumer_identities()
            .find(|name| !writer.has_consumer(*name))
            .ok_or_else(|| eyre::eyre!("missing pending consumer"))?;
        let (readiness, composed) = explorer_readiness();
        let adapter =
            crate::ExplorerQueryGrpcAdapter::new(crate::ExplorerServerInfoSettings::default());
        let attachment = super::ViewAttachment::new(config, adapter, readiness.clone());
        let cancel = CancellationToken::new();
        let (handle, workers) = spawn_secondary_catchup_task(
            Some(|| Ok(())),
            ViewRefresh {
                attached: attachment.attached(),
                catch_up: move || attachment.catch_up(),
            },
            composed,
            Duration::from_millis(10),
            cancel.clone(),
        );
        let expected = ReadinessCause::view_rebuilding(pending.as_str(), None, None);
        wait_for(&readiness, |state| {
            degraded_views(state).as_ref() == Some(&expected)
        })
        .await;
        cancel.cancel();
        handle.await??;
        workers.join();
        assert_eq!(degraded_views(&readiness), Some(expected));
        assert!(readiness.report().is_ready);
        assert!(
            readiness
                .report()
                .materialized_view_identities
                .iter()
                .any(|name| name == "reorg_incidents")
        );
        Ok(())
    }

    #[tokio::test]
    async fn view_container_rebuild_reports_the_consumer_the_call_needs() -> eyre::Result<()> {
        use tonic_types::StatusExt as _;
        use zinder_proto::v1::explorer::{
            BlockSummariesInRangeRequest, explorer_query_server::ExplorerQuery as _,
        };

        let dir = tempfile::tempdir()?;
        let config = load_explorer_config(
            None,
            ExplorerConfigOverrides {
                network: Some("zcash-regtest".to_owned()),
                storage_path: Some(dir.path().join("store")),
                secondary_path: Some(dir.path().join("secondary")),
                ..ExplorerConfigOverrides::default()
            },
        )?;
        let root = MaterializedViewStore::path_for_canonical(&config.storage.path);
        std::fs::create_dir_all(&root)?;
        drop(zinder_store::open_bounded_rocksdb(
            zinder_store::RocksDbOpenRole::Primary { path: &root },
            RocksDbResourceBudget::for_local_tests(),
            |_, _| Vec::new(),
        )?);
        let adapter =
            crate::ExplorerQueryGrpcAdapter::new(crate::ExplorerServerInfoSettings::default());
        let mut reservation = None;
        for pending in [false, true] {
            if pending {
                reservation = Some(zinder_store::DerivedStoreRebuild::begin(&root, &root)?);
            }
            let attachment =
                super::ViewAttachment::new(config.clone(), adapter.clone(), Readiness::default());
            let fault = attachment
                .catch_up()
                .and_then(Result::err)
                .ok_or_else(|| eyre::eyre!("missing view refusal"))?;
            let status = adapter
                .block_summaries_in_range(tonic::Request::new(
                    BlockSummariesInRangeRequest::default(),
                ))
                .await
                .err()
                .ok_or_else(|| eyre::eyre!("served unavailable view"))?;
            let details = status.get_error_details();
            let info = details
                .error_info()
                .ok_or_else(|| eyre::eyre!("missing ErrorInfo"))?;
            if pending {
                assert!(matches!(
                    fault,
                    MaterializedViewStoreError::ConsumerRebuilding { .. }
                ));
                assert_eq!(info.reason, "SERVICE_NOT_READY");
                assert_eq!(info.metadata["readiness_cause"], "derived_store_rebuilding");
                assert_eq!(info.metadata["store"], "view:block_summary");
            } else {
                assert!(matches!(
                    fault,
                    MaterializedViewStoreError::Header(
                        zinder_store::StoreAdmissionError::RebuildRequired
                    )
                ));
                assert_eq!(info.reason, "REBUILD_REQUIRED");
            }
        }
        drop(reservation);
        Ok(())
    }

    #[test]
    fn retired_view_secondary_withdraws_and_attaches_the_selected_generation() -> eyre::Result<()> {
        use zinder_materialized_views::MaterializedViewRead;
        use zinder_store::DerivedStoreRebuild;

        let dir = tempfile::tempdir()?;
        let config = load_explorer_config(
            None,
            ExplorerConfigOverrides {
                network: Some("zcash-regtest".to_owned()),
                storage_path: Some(dir.path().join("store")),
                secondary_path: Some(dir.path().join("secondary")),
                ..ExplorerConfigOverrides::default()
            },
        )?;
        let root = MaterializedViewStore::path_for_canonical(&config.storage.path);
        let options = MaterializedViewStoreOptions {
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        };
        let original = MaterializedViewStore::open_explorer_views(&root, options)?;
        let adapter =
            crate::ExplorerQueryGrpcAdapter::new(crate::ExplorerServerInfoSettings::default());
        let attachment = super::ViewAttachment::new(config, adapter.clone(), Readiness::default());
        let before = attachment
            .store()
            .ok_or_else(|| eyre::eyre!("missing initial attachment"))?;
        let rebuild = DerivedStoreRebuild::begin(&root, &root)?;
        let replacement =
            MaterializedViewStore::open_explorer_views(rebuild.staging_path(), options)?;
        replacement.put_materialized_view_status(b"current")?;
        drop(original);
        rebuild.publish()?;
        assert!(matches!(
            attachment.catch_up(),
            Some(Err(MaterializedViewStoreError::GenerationChanged))
        ));
        assert!(!adapter.has_materialized_view_store());
        assert!(before.replay_stop_watch().stopped());
        let prune = || DerivedStoreRebuild::prune(&root, |_| Ok(true));
        assert!(prune().is_err());
        assert!(matches!(attachment.catch_up(), Some(Ok(()))));
        assert!(adapter.has_materialized_view_store());
        let after = attachment
            .store()
            .ok_or_else(|| eyre::eyre!("missing replacement"))?;
        assert_eq!(after.storage_path(), replacement.storage_path());
        assert_eq!(
            after.get_materialized_view_status()?.as_deref(),
            Some(b"current".as_slice())
        );
        drop(before);
        assert_eq!(prune()?, 1);
        Ok(())
    }

    #[test]
    fn storeless_start_never_touches_an_uncreatable_secondary_path() -> eyre::Result<()> {
        let dir = tempfile::tempdir()?;
        let blocked = dir.path().join("secondary");
        std::fs::write(&blocked, "not a directory")?;
        let config = load_explorer_config(
            None,
            ExplorerConfigOverrides {
                network: Some("zcash-regtest".to_owned()),
                storage_path: Some(dir.path().join("store")),
                secondary_path: Some(blocked),
                ..ExplorerConfigOverrides::default()
            },
        )?;

        assert!(open_canonical_secondary(&config)?.is_none());
        assert!(matches!(
            try_open_materialized_view_store(&config)?,
            ViewStoreOpen::Unavailable(_)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn a_failing_view_catch_up_degrades_the_explorer_without_making_it_unready()
    -> Result<(), tokio::task::JoinError> {
        let (readiness, composed) = explorer_readiness();
        let schema_mismatch = Arc::new(AtomicBool::new(true));
        let cancel = CancellationToken::new();
        let (handle, workers) = spawn_secondary_catchup_task(
            Some(|| Ok(())),
            ViewRefresh {
                catch_up: {
                    let schema_mismatch = Arc::clone(&schema_mismatch);
                    move || {
                        Some(if schema_mismatch.load(Ordering::SeqCst) {
                            Err(MaterializedViewStoreError::Header(
                                zinder_store::StoreAdmissionError::RebuildRequired,
                            ))
                        } else {
                            Ok(())
                        })
                    }
                },
                attached: || true,
            },
            composed,
            Duration::from_millis(1),
            cancel.clone(),
        );

        wait_for(&readiness, |readiness| degraded_views(readiness).is_some()).await;
        let faulted = readiness.report();
        schema_mismatch.store(false, Ordering::SeqCst);
        wait_for(&readiness, |readiness| degraded_views(readiness).is_none()).await;
        let recovered = degraded_views(&readiness);
        cancel.cancel();
        assert!(handle.await?.is_ok());
        workers.join();

        assert!(
            faulted.is_ready,
            "a view fault must not take the Explorer out of rotation"
        );
        assert!(faulted.degraded.iter().any(|dependency| dependency.input
            == ReadinessInput::MaterializedViewCatchup
            && dependency.cause == ReadinessCause::RebuildRequired));
        assert_eq!(recovered, None);
        assert!(readiness.report().is_ready);
        Ok(())
    }

    #[tokio::test]
    async fn canonical_catch_up_retries_a_journal_and_exits_on_an_incompatible_header()
    -> eyre::Result<()> {
        use zinder_store::{CanonicalStoreError, StoreAdmissionError};
        let (readiness, composed) = explorer_readiness();
        let migrating = Arc::new(AtomicBool::new(true));
        let (handle, workers) = spawn_secondary_catchup_task(
            Some({
                let migrating = Arc::clone(&migrating);
                move || {
                    let refusal = if migrating.load(Ordering::SeqCst) {
                        StoreAdmissionError::MigrationInProgress
                    } else {
                        StoreAdmissionError::RebuildRequired
                    };
                    Err(MaterializedViewStoreError::CanonicalSecondary {
                        operation: "catch up canonical secondary",
                        source: CanonicalStoreError::Header(refusal),
                    })
                }
            }),
            ViewRefresh {
                catch_up: || None,
                attached: || false,
            },
            composed,
            Duration::from_millis(1),
            CancellationToken::new(),
        );
        wait_for(&readiness, |status| {
            status.report().cause == ReadinessCause::MigrationInProgress
        })
        .await;
        assert_eq!(
            readiness.report().cause,
            ReadinessCause::MigrationInProgress
        );
        assert!(!handle.is_finished());
        migrating.store(false, Ordering::SeqCst);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), handle).await??,
            Err(StoreAdmissionError::RebuildRequired)
        );
        assert_eq!(readiness.report().cause, ReadinessCause::RebuildRequired);
        workers.join();
        Ok(())
    }

    #[tokio::test]
    async fn a_failing_canonical_catch_up_lowers_readiness_with_typed_cause()
    -> Result<(), tokio::task::JoinError> {
        let (readiness, composed) = explorer_readiness();
        let failing = Arc::new(AtomicBool::new(true));
        let cancel = CancellationToken::new();
        let (handle, workers) = spawn_secondary_catchup_task(
            Some({
                let failing = Arc::clone(&failing);
                move || {
                    if failing.load(Ordering::SeqCst) {
                        Err(MaterializedViewStoreError::ConsumerManifest {
                            operation: "read",
                            reason: "unreadable".to_owned(),
                        })
                    } else {
                        Ok(())
                    }
                }
            }),
            ViewRefresh {
                catch_up: || None,
                attached: || true,
            },
            composed,
            Duration::from_millis(1),
            cancel.clone(),
        );

        wait_for(&readiness, |readiness| !readiness.report().is_ready).await;
        let faulted = readiness.report();
        failing.store(false, Ordering::SeqCst);
        wait_for(&readiness, |readiness| readiness.report().is_ready).await;
        cancel.cancel();
        assert!(handle.await?.is_ok());
        workers.join();

        assert!(!faulted.is_ready);
        assert_eq!(faulted.cause, ReadinessCause::StorageUnavailable);
        assert!(readiness.report().is_ready);
        Ok(())
    }

    #[tokio::test]
    async fn a_view_store_removed_under_the_explorer_leaves_canonical_reads_ready()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempfile::tempdir()?;
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
        let activations = sample_regtest_upgrade_activations();
        let mut writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).through(BlockHeight::new(1)),
            &activations,
        )?;
        let canonical_secondary = Arc::new(RwLock::new(
            RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
                writer.canonical_primary_path(),
                temp.path().join("canonical-secondary"),
                Network::ZcashRegtest,
                CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
                CanonicalReorgPolicy::new(100)?,
                RocksDbResourceBudget::for_local_tests(),
            )?,
        ));
        let mv_primary_path = temp.path().join("mv-primary");
        let mv_primary = MaterializedViewStore::open_explorer_views(
            &mv_primary_path,
            MaterializedViewStoreOptions {
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        let mv_secondary = MaterializedViewStore::open_explorer_views_secondary(
            &mv_primary_path,
            temp.path().join("mv-secondary"),
            MaterializedViewStoreOptions {
                sync_writes: false,
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        drop(mv_primary);
        std::fs::remove_dir_all(&mv_primary_path)?;
        writer.append_live_block(&chain)?;

        let (readiness, composed) = explorer_readiness();
        let cancel = CancellationToken::new();
        let (handle, workers) = spawn_secondary_catchup_task(
            Some({
                let canonical_secondary = Arc::clone(&canonical_secondary);
                move || {
                    canonical_secondary
                        .write()
                        .try_catch_up()
                        .map(drop)
                        .map_err(|source| MaterializedViewStoreError::CanonicalSecondary {
                            operation: "catch up canonical secondary",
                            source,
                        })
                }
            }),
            ViewRefresh {
                catch_up: {
                    let mv_secondary = mv_secondary.clone();
                    move || Some(mv_secondary.try_catch_up())
                },
                attached: || true,
            },
            composed,
            Duration::from_millis(1),
            cancel.clone(),
        );
        wait_for(&readiness, |readiness| degraded_views(readiness).is_some()).await;
        cancel.cancel();
        assert!(handle.await?.is_ok());
        workers.join();

        assert!(readiness.report().is_ready);
        assert!(degraded_views(&readiness).is_some());
        assert!(
            mv_secondary.replay_stop_watch().stopped(),
            "views the secondary cannot refresh are withdrawn"
        );
        assert_eq!(
            canonical_secondary.read().chain_epoch()?.visible_tip_height,
            BlockHeight::new(2)
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_view_open_holds_back_neither_canonical_catch_up_nor_shutdown()
    -> Result<(), Box<dyn std::error::Error>> {
        let (readiness, composed) = explorer_readiness();
        let canonical_catch_ups = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let release = Arc::new(AtomicBool::new(false));
        let cancel = CancellationToken::new();
        let (handle, workers) = spawn_secondary_catchup_task(
            Some({
                let canonical_catch_ups = Arc::clone(&canonical_catch_ups);
                move || {
                    canonical_catch_ups.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            }),
            ViewRefresh {
                catch_up: {
                    let release = Arc::clone(&release);
                    // A view open that does not return until the test ends.
                    move || {
                        while !release.load(Ordering::SeqCst) {
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        None
                    }
                },
                attached: || false,
            },
            composed,
            Duration::from_millis(1),
            cancel.clone(),
        );

        wait_for(&readiness, |_| {
            canonical_catch_ups.load(Ordering::SeqCst) >= 5
        })
        .await;
        assert!(canonical_catch_ups.load(Ordering::SeqCst) >= 5);
        assert!(readiness.report().is_ready);
        cancel.cancel();
        let stopped = tokio::time::timeout(Duration::from_secs(2), handle).await;
        release.store(true, Ordering::SeqCst);
        workers.join();
        assert!(
            matches!(stopped, Ok(Ok(Ok(())))),
            "shutdown must not wait for the stalled view open"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_view_catch_up_degrades_the_views_until_it_returns()
    -> Result<(), tokio::task::JoinError> {
        let (readiness, composed) = explorer_readiness();
        let release = Arc::new(AtomicBool::new(false));
        let view_catch_ups = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let cancel = CancellationToken::new();
        let (handle, workers) = spawn_secondary_catchup_task(
            Some(|| Ok(())),
            ViewRefresh {
                catch_up: {
                    let release = Arc::clone(&release);
                    let view_catch_ups = Arc::clone(&view_catch_ups);
                    // A catch-up of attached views that returns once released.
                    move || {
                        view_catch_ups.fetch_add(1, Ordering::SeqCst);
                        while !release.load(Ordering::SeqCst) {
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        Some(Ok(()))
                    }
                },
                attached: || true,
            },
            composed,
            Duration::from_millis(1),
            cancel.clone(),
        );

        wait_for(&readiness, |readiness| degraded_views(readiness).is_some()).await;
        let stalled = readiness.report();
        let stalled_cause = degraded_views(&readiness);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let calls_while_stalled = view_catch_ups.load(Ordering::SeqCst);
        release.store(true, Ordering::SeqCst);
        wait_for(&readiness, |readiness| degraded_views(readiness).is_none()).await;
        let recovered = degraded_views(&readiness);
        cancel.cancel();
        assert!(handle.await?.is_ok());
        workers.join();

        assert!(
            stalled.is_ready,
            "a stalled view catch-up degrades the Explorer without making it unready"
        );
        assert_eq!(stalled_cause, Some(ReadinessCause::StorageUnavailable));
        assert_eq!(
            calls_while_stalled, 1,
            "the loop waits on the stalled call instead of starting more"
        );
        assert_eq!(recovered, None, "the cause clears once the call returns");
        assert!(readiness.report().is_ready);
        Ok(())
    }

    #[test]
    fn an_explorer_without_views_reports_no_view_dependency() {
        let (readiness, _composed) = explorer_readiness();

        assert!(readiness.report().is_ready);
        assert_eq!(degraded_views(&readiness), None);
    }
}

#[cfg(test)]
mod supervision_tests;
