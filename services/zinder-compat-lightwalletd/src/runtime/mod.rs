//! Reusable runtime entrypoints and CLI parsing for `zinder-compat-lightwalletd`.

mod config;
mod light_wallet_serving;
pub(crate) mod listener;
mod postgres_serving;
mod supervision;

pub(crate) use listener::unary_deadline::UnaryResponseDeadline;

use std::{ffi::OsString, net::SocketAddr, path::PathBuf, process::ExitCode, sync::Arc};

use clap::{Parser, Subcommand};
use tokio_util::sync::CancellationToken;
use zinder_core::wire::encode_zinder_native_chain_name;
use zinder_query::{
    AdmittedIngestControl, CanonicalReader as _, ForwardedReadConfigSection, ForwardedReadLimit,
    OrderedBroadcaster, WalletServingPairConfig, WalletServingPairPublisher, WalletServingQuery,
    WalletServingReadiness, spawn_wallet_ingest_control_readiness_probe,
};
use zinder_runtime::{
    ChainEventWake, ErrorChain, MergedConfig, OpsHealthcheckArgs, OpsServerError, Readiness,
    RoleCommand, RoleProcess, ServiceIdentity, StartupPhase, SupervisedRuntime,
    install_metrics_recorder_for_service, load_role_config, run_role_process,
    spawn_ops_endpoint_for,
};
use zinder_source::{DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS, NodeTarget, ZebraJsonRpcSource};

use crate::{
    CanonicalReaderSlot, IngestControlMempoolSurface, LightwalletdGrpcAdapter, LightwalletdPing,
    NodeTipWitness, SharedTipChangeWatcher, TipWait, mempool::spawn_ingest_control_tip_change_feed,
    spawn_node_tip_witness,
};

pub use config::{
    CompatServing, LightwalletdConfig, LightwalletdConfigError, LightwalletdConfigOverrides,
    PublicRoutes, TipPublication, lightwalletd_config_toml, load_lightwalletd_config,
    load_lightwalletd_config_from_merged, load_lightwalletd_config_with_env,
    resolve_lightwalletd_config_from_raw,
};
pub use light_wallet_serving::LightWalletServingError;
use supervision::{LightWalletServingTasks, WalletServingTasks};

/// Command-line interface for the `zinder-compat-lightwalletd` gRPC server.
#[derive(Parser)]
#[command(name = "zinder-compat-lightwalletd")]
#[command(about = "Zinder lightwalletd-compatible gRPC server")]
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
    /// Compatibility serving mode: wallet or light-wallet.
    #[arg(long)]
    pub serving: Option<CompatServing>,
    /// Canonical primary path replicated only through an immutable secondary.
    #[arg(long = "canonical-primary-path")]
    pub canonical_primary_path: Option<PathBuf>,
    /// Root for the canonical secondary generations used by this process.
    #[arg(long = "canonical-secondary-root")]
    pub canonical_secondary_root: Option<PathBuf>,
    /// Wallet primary path replicated only through an immutable secondary.
    #[arg(long = "wallet-primary-path")]
    pub wallet_primary_path: Option<PathBuf>,
    /// Root containing this process's two wallet secondary generations.
    #[arg(long = "wallet-secondary-root")]
    pub wallet_secondary_root: Option<PathBuf>,
    /// Private `zinder-ingest` control `gRPC` endpoint.
    #[arg(long = "ingest-control-addr")]
    pub ingest_control_addr: Option<String>,
    /// Path to a file containing the shared-secret bearer token used by the
    /// `IngestControl` writer. Required when the writer enforces auth.
    #[arg(long = "ingest-control-token-path")]
    pub ingest_control_token_path: Option<PathBuf>,
    /// Lightwalletd-compatible `gRPC` listen address, such as `127.0.0.1:9067`.
    #[arg(long = "listen-addr")]
    pub listen_addr: Option<SocketAddr>,
    /// Exact canonical replacement-depth identity expected from the writer.
    #[arg(long = "reorg-window-blocks")]
    pub reorg_window_blocks: Option<u32>,
    /// Operational HTTP endpoint listen address for `/healthz`, `/readyz`, `/metrics`.
    #[arg(long = "ops-listen-addr")]
    pub ops_listen_addr: Option<SocketAddr>,
    /// Node JSON-RPC address used for transaction broadcast and the recommended fee. Omit to disable both.
    #[arg(long = "node-json-rpc-addr")]
    pub node_json_rpc_addr: Option<String>,
    /// Advertise this network’s Zcash Unified Address for operator donations in `GetLightdInfo`.
    #[arg(long)]
    pub donation_address: Option<String>,
    /// Answer the `Ping` load-testing RPC, as `lightwalletd --ping-very-insecure` does.
    #[arg(long = "ping-very-insecure")]
    pub ping_very_insecure: bool,
    /// Optional operational subcommand.
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Subcommands supported by `zinder-compat-lightwalletd`.
#[derive(Subcommand)]
pub enum Command {
    /// Probe the operational endpoint once and exit 0 only when it answers
    /// HTTP 200. Reads only `[ops] listen_addr` from the `--config` file.
    Healthcheck(OpsHealthcheckArgs),
}

/// How the shared runtime names this service and reports its fatal failure.
pub const SERVICE: ServiceIdentity = ServiceIdentity {
    name: "zinder-compat-lightwalletd",
    default_ops_listen_addr: "127.0.0.1:9107",
    log_run_failure,
};

fn log_run_failure(error: &ErrorChain<'_>) {
    tracing::error!(
        target: "zinder::compat_lightwalletd",
        event = "compat_run_failed",
        error = %error,
        "compat run failed"
    );
}

struct CompatLightwalletdRole;

impl RoleProcess for CompatLightwalletdRole {
    type Cli = Cli;
    type Subcommand = ();
    type Error = LightwalletdConfigError;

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

    fn render_config(cli: Cli) -> Result<String, LightwalletdConfigError> {
        let config_path = cli.config_path.clone();
        load_lightwalletd_config(config_path, cli.into())
            .and_then(|cfg| lightwalletd_config_toml(&cfg))
    }

    async fn serve(cli: Cli, merged: MergedConfig) -> Result<(), LightwalletdConfigError> {
        Box::pin(run_lightwalletd(cli, merged)).await
    }
}

/// Runs this role as the process entry point, owning its tracing subscriber.
pub async fn run_process_from_args<I, T>(binary_name: &str, args: I) -> ExitCode
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    run_role_process::<CompatLightwalletdRole, _, _>(binary_name, args).await
}

async fn run_lightwalletd(cli: Cli, merged: MergedConfig) -> Result<(), LightwalletdConfigError> {
    let lightwalletd_config =
        load_role_config(|| config::load_lightwalletd_config_from_merged(merged, cli.into()))?;
    if let Some(tls) = &lightwalletd_config.tls {
        tls.prepare_reload_signal()?;
    }
    if lightwalletd_config.ops_listen_addr.is_some() {
        install_metrics_recorder_for_service(
            SERVICE.name,
            env!("CARGO_PKG_VERSION"),
            encode_zinder_native_chain_name(lightwalletd_config.network),
        )
        .map_err(OpsServerError::from)?;
    }
    let runtime = SupervisedRuntime::new(SERVICE.name)
        .with_grpc_drain_timeout(lightwalletd_config.grpc_drain_timeout)
        .with_grpc_close_timeout(lightwalletd_config.grpc_close_timeout);
    let readiness = Readiness::default();
    execute_lightwalletd(lightwalletd_config, runtime, readiness, true).await
}

async fn execute_lightwalletd(
    lightwalletd_config: LightwalletdConfig,
    runtime: SupervisedRuntime,
    readiness: Readiness,
    handle_signals: bool,
) -> Result<(), LightwalletdConfigError> {
    tracing::info!(
        target: "zinder::compat_lightwalletd",
        event = "compat_config_resolved",
        requested_serving = lightwalletd_config.serving.as_str(),
        "resolved compatibility serving configuration"
    );
    match lightwalletd_config.serving {
        CompatServing::Wallet => {
            execute_wallet(lightwalletd_config, runtime, readiness, handle_signals).await
        }
        CompatServing::LightWallet => {
            execute_light_wallet(lightwalletd_config, runtime, readiness, handle_signals).await
        }
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "lightwalletd bootstrap composes readiness, storage, and serving in startup order"
)]
async fn execute_wallet(
    lightwalletd_config: LightwalletdConfig,
    runtime: SupervisedRuntime,
    readiness: Readiness,
    handle_signals: bool,
) -> Result<(), LightwalletdConfigError> {
    let Some(wallet_primary_path) = lightwalletd_config.wallet_primary_path.clone() else {
        return Err(LightwalletdConfigError::Config(
            zinder_runtime::ConfigError::invalid("wallet serving requires wallet.path"),
        ));
    };
    let Some(wallet_secondary_root) = lightwalletd_config.wallet_secondary_root.clone() else {
        return Err(LightwalletdConfigError::Config(
            zinder_runtime::ConfigError::invalid("wallet serving requires wallet.secondary_path"),
        ));
    };
    let Some(wallet_rocksdb_budget) = lightwalletd_config.wallet_rocksdb_budget else {
        return Err(LightwalletdConfigError::Config(
            zinder_runtime::ConfigError::invalid("wallet serving requires wallet.rocksdb"),
        ));
    };
    let serving_readiness = WalletServingReadiness::new(readiness.clone());
    // The first serving pair can wait for the writer and the projector without
    // a deadline, so startup stops on a terminating signal too.
    let _signal_handle = handle_signals.then(|| runtime.request_shutdown_on_terminating_signal());
    let startup_cancel = runtime.shutdown_requested();
    let admit_ingest_control_phase = StartupPhase::AdmitIngestControl.start();
    let ingest_control = tokio::select! {
        outcome = AdmittedIngestControl::connect(
            &lightwalletd_config.ingest_control_addr,
            lightwalletd_config.ingest_control_bearer_token.as_ref(),
            lightwalletd_config.network,
        ) => match outcome {
            Ok(ingest_control) => {
                admit_ingest_control_phase.complete();
                ingest_control
            }
            Err(error) => {
                admit_ingest_control_phase.fail(&error);
                return Err(error.into());
            }
        },
        () = startup_cancel.cancelled() => {
            admit_ingest_control_phase.complete();
            return Ok(());
        }
    };
    let start_api_phase = StartupPhase::StartApi.start();

    let node_broadcast = match build_node_broadcast(
        lightwalletd_config.broadcaster.as_ref(),
        &lightwalletd_config.node_fallbacks,
    ) {
        Ok(node_broadcast) => node_broadcast,
        Err(error) => {
            start_api_phase.fail(&error);
            return Err(error);
        }
    };
    let open_storage_phase = StartupPhase::OpenStorage.start();
    let bootstrap = WalletServingPairPublisher::bootstrap_with_admitted_ingest_control(
        WalletServingPairConfig {
            canonical_primary_path: lightwalletd_config.storage.path.clone(),
            canonical_secondary_root: lightwalletd_config.storage.secondary_path.clone(),
            wallet_primary_path,
            wallet_secondary_root,
            network: lightwalletd_config.network,
            canonical_requirements: lightwalletd_config.canonical_requirements(),
            canonical_reorg_policy: lightwalletd_config.canonical_reorg_policy,
            canonical_resource_budget: lightwalletd_config.storage.canonical_rocksdb_budget,
            wallet_resource_budget: wallet_rocksdb_budget,
            catchup_interval: lightwalletd_config.storage.secondary_catchup_interval,
            convergence_timeout: lightwalletd_config.storage.initial_catchup_timeout,
            convergence_attempts: lightwalletd_config.pair_convergence_attempts,
            replica_lag_threshold_chain_epochs: lightwalletd_config
                .storage
                .secondary_replica_lag_threshold_chain_epochs,
            // No lightwalletd response exposes an epoch, so only a running
            // request reads by one again.
            epoch_pin_retention: zinder_query::EpochPinRetention::default().request_scoped(),
            serving_pair_staleness_ceiling: lightwalletd_config
                .storage
                .serving_pair_staleness_ceiling,
        },
        serving_readiness.clone(),
        &ingest_control,
    );
    let (serving_pair_publisher, serving_pair_slot) = tokio::select! {
        outcome = bootstrap => outcome?,
        () = startup_cancel.cancelled() => {
            open_storage_phase.complete();
            start_api_phase.complete();
            return Ok(());
        }
    };
    let chain_view = if lightwalletd_config.tip_publication == TipPublication::ChainViewFirst {
        let bootstrap = Box::pin(bootstrap_chain_view(
            &lightwalletd_config,
            &ingest_control,
            &startup_cancel,
        ))
        .await?;
        let Some(chain_view) = bootstrap else {
            open_storage_phase.complete();
            start_api_phase.complete();
            return Ok(());
        };
        Some(chain_view)
    } else {
        None
    };
    let visible_height = Some(
        serving_pair_slot
            .capture_ephemeral()
            .canonical_fence()
            .visible_tip()
            .height
            .value(),
    );
    open_storage_phase.complete();

    let tree_state_replay_wait = lightwalletd_config.tree_state_replay_wait;
    let tree_state_replay_waiters_per_slot = lightwalletd_config.tree_state_replay_waiters_per_slot;
    let forwarded_reads = ForwardedReadLimit::new(lightwalletd_config.forwarded_reads);
    let wallet_query = WalletServingQuery::from_serving_pair_slot(serving_pair_slot)
        .with_node_broadcast(node_broadcast)
        .with_verified_cold_transactions(forwarded_reads.clone())
        .with_tree_state_replay_wait(tree_state_replay_wait)
        .with_tree_state_replay_waiters_per_slot(tree_state_replay_waiters_per_slot);
    let grpc_adapter =
        LightwalletdGrpcAdapter::from_admitted_compatibility_query(wallet_query.clone())?;
    let (incoming, listen_addr) = listener::bind(lightwalletd_config.listen_addr)?;
    let cancel = runtime.stopping();
    let (node_tip_witness, node_tip_witness_handle) =
        spawn_configured_node_tip_witness(&lightwalletd_config, &cancel);
    let grpc_adapter = grpc_adapter
        .with_max_concurrent_block_range_streams(
            lightwalletd_config.max_concurrent_block_range_streams,
        )
        .with_stale_tip_limit(lightwalletd_config.stale_tip_limit)
        .with_tip_wait(configured_tip_wait(&lightwalletd_config, &cancel))
        .with_node_tip_witness(node_tip_witness)
        .with_serving_readiness(serving_readiness.runtime_readiness())
        .with_donation_address(lightwalletd_config.donation_address.as_deref())
        .with_ping(configured_ping(&lightwalletd_config, &cancel))
        .with_response_compression(lightwalletd_config.response_compression);
    let ops_handle = spawn_ops_endpoint_for(
        SERVICE.name,
        lightwalletd_config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(lightwalletd_config.network),
        serving_readiness.runtime_readiness(),
        Arc::from([]),
    )
    .await?;
    let node_readiness_handle = wallet_query.spawn_node_readiness_probe(
        serving_readiness.clone(),
        lightwalletd_config
            .broadcaster
            .as_ref()
            .and_then(|target| target.health.as_ref())
            .map_or_else(
                || std::time::Duration::from_millis(DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS),
                |health| health.poll_interval,
            ),
        cancel.clone(),
    );
    drop(wallet_query);
    // Health and serving-pair refresh observe the same ingest control plane, so
    // they intentionally share one configured freshness cadence.
    let ingest_control_readiness_handle = spawn_wallet_ingest_control_readiness_probe(
        ingest_control.clone(),
        serving_readiness.clone(),
        lightwalletd_config.storage.secondary_catchup_interval,
        cancel.clone(),
    );
    // The publisher refreshes on the commit events the mempool surface
    // already subscribes to, so a new tip is published without waiting for
    // the next catch-up tick.
    let (tip_change_watcher, chain_event_wake, tip_publisher_handle) =
        spawn_tip_change_feed(&ingest_control, &cancel);
    let (grpc_adapter, chain_view_publisher_handle) = match chain_view {
        Some((chain_view_publisher, chain_view_slot, chain_view_admission)) => (
            grpc_adapter.with_chain_view(chain_view_slot, chain_view_admission),
            Some(
                chain_view_publisher
                    .with_chain_event_wake(chain_event_wake.clone())
                    .spawn(cancel.clone(), runtime.serving_drained()),
            ),
        ),
        None => (grpc_adapter, None),
    };
    let serving_pair_publisher_handle = serving_pair_publisher
        .with_chain_event_wake(chain_event_wake)
        .spawn(cancel.clone(), runtime.serving_drained());
    metrics::gauge!("zinder_compat_serving_info", "serving" => "wallet").set(1.0);
    let grpc_adapter = with_ingest_mempool(grpc_adapter, &ingest_control, tip_change_watcher);

    tracing::info!(
        target: "zinder::compat_lightwalletd",
        event = "compat_started",
        serving = "wallet",
        network = encode_zinder_native_chain_name(lightwalletd_config.network),
        %listen_addr,
        visible_height = ?visible_height,
        max_concurrent_block_range_streams =
            lightwalletd_config.max_concurrent_block_range_streams.get(),
        stale_tip_limit_secs = ?lightwalletd_config
            .stale_tip_limit
            .limit()
            .map(|limit| limit.as_secs()),
        tip_wait_ms = lightwalletd_config.tip_wait.as_millis(),
        tip_wait_max_blocks = lightwalletd_config.tip_wait_max_blocks.get(),
        tip_wait_max_waiters = lightwalletd_config.tip_wait_max_waiters.get(),
        tree_state_replay_wait_ms = tree_state_replay_wait.as_millis(),
        tree_state_replay_waiters_per_slot = tree_state_replay_waiters_per_slot.get(),
        ping_very_insecure = lightwalletd_config.ping_very_insecure,
        "lightwalletd-compatible gRPC server started"
    );

    let server = listener::serve(
        &runtime,
        grpc_adapter.into_server(),
        incoming,
        &lightwalletd_config,
        &readiness,
    )?;
    let (forwarded_read_warnings, _stop_forwarded_read_warnings) = forwarded_reads
        .spawn_refusal_warnings(
            ForwardedReadConfigSection::Compat,
            &runtime.serving_drained(),
        );

    start_api_phase.complete();
    StartupPhase::Ready.start().complete();

    let tasks = WalletServingTasks {
        serving_pair_publisher: serving_pair_publisher_handle,
        chain_view_publisher: chain_view_publisher_handle,
        node_readiness_probe: node_readiness_handle,
        forwarded_read_warnings,
        ingest_control_readiness_probe: ingest_control_readiness_handle,
        tip_change_publisher: tip_publisher_handle,
        node_tip_witness: node_tip_witness_handle,
        operations: ops_handle,
    }
    .supervised();
    let runtime_outcome = runtime
        .supervise(server, tasks, || serving_readiness.publish_shutting_down())
        .await;

    tracing::info!(
        target: "zinder::compat_lightwalletd",
        event = "compat_stopped",
        serving = "wallet",
        "lightwalletd-compatible gRPC server stopped"
    );
    Ok(runtime_outcome?)
}

/// Opens the canonical-only publisher behind `compat.chain_view_fast_publication`.
///
/// It follows the same canonical primary as the serving pair, in its own
/// secondary generations under `<storage.secondary_path>/chain-view`, and
/// admits each writer commit by the same persisted evidence, without the
/// wallet projection. Its readiness is detached from the runtime's, and its
/// canonical admission, returned beside its slot, only decides whether the
/// adapter reads the chain view: a chain view that stalls or loses admission
/// stops being read, so the chain-only methods fall back to the pair, while a
/// publisher that fails stops the server as the pair publisher's failure
/// does. Returns `None` once `shutdown` is cancelled.
async fn bootstrap_chain_view(
    lightwalletd_config: &LightwalletdConfig,
    ingest_control: &AdmittedIngestControl,
    shutdown: &CancellationToken,
) -> Result<
    Option<(
        light_wallet_serving::LightWalletPublisher,
        CanonicalReaderSlot,
        zinder_runtime::ComposedReadiness,
    )>,
    LightwalletdConfigError,
> {
    let readiness = light_wallet_serving::LightWalletServingReadiness::new(Readiness::default());
    let admission = readiness.dependencies().canonical_admission().clone();
    let bootstrapped = light_wallet_serving::LightWalletPublisher::bootstrap(
        light_wallet_serving::LightWalletServingConfig {
            canonical_primary_path: lightwalletd_config.storage.path.clone(),
            canonical_secondary_root: lightwalletd_config
                .storage
                .secondary_path
                .join(CHAIN_VIEW_SECONDARY_DIRECTORY),
            network: lightwalletd_config.network,
            requirements: lightwalletd_config.canonical_requirements(),
            reorg_policy: lightwalletd_config.canonical_reorg_policy,
            resource_budget: lightwalletd_config.storage.canonical_rocksdb_budget,
            catchup_interval: lightwalletd_config.storage.secondary_catchup_interval,
            convergence_timeout: lightwalletd_config.storage.initial_catchup_timeout,
            convergence_attempts: lightwalletd_config.pair_convergence_attempts.get(),
            staleness_ceiling: lightwalletd_config.storage.serving_pair_staleness_ceiling,
            lag_threshold: lightwalletd_config
                .storage
                .secondary_replica_lag_threshold_chain_epochs,
            exports_serving_gauges: false,
        },
        readiness,
        zinder_runtime::CanonicalWriterStatusClient::from_channel(ingest_control.channel()),
        shutdown,
    )
    .await
    .map_err(LightwalletdConfigError::LightWalletServing)?;
    Ok(bootstrapped.map(|(publisher, slot)| (publisher, slot, admission)))
}

/// Directory under the canonical secondary root that holds the chain view's
/// own secondary generations.
const CHAIN_VIEW_SECONDARY_DIRECTORY: &str = "chain-view";

/// Subscribes to the writer's commit events once, for both the mempool
/// surface's tip-change watcher and the publisher's chain-event wake.
fn spawn_tip_change_feed(
    ingest_control: &AdmittedIngestControl,
    cancel: &CancellationToken,
) -> (
    SharedTipChangeWatcher,
    ChainEventWake,
    tokio::task::JoinHandle<()>,
) {
    spawn_ingest_control_tip_change_feed(ingest_control, cancel.clone())
}

fn with_ingest_mempool<Query>(
    grpc_adapter: LightwalletdGrpcAdapter<Query>,
    ingest_control: &AdmittedIngestControl,
    tip_change_watcher: SharedTipChangeWatcher,
) -> LightwalletdGrpcAdapter<Query> {
    let mempool_surface = Arc::new(IngestControlMempoolSurface::admitted(ingest_control));
    grpc_adapter
        .with_mempool_surface(mempool_surface)
        .with_tip_change_watcher(tip_change_watcher)
}

#[allow(
    clippy::too_many_lines,
    reason = "The light-wallet serving branch keeps admission, readiness, server startup, and shutdown ordering auditable in one linear composition root."
)]
async fn execute_light_wallet(
    lightwalletd_config: LightwalletdConfig,
    runtime: SupervisedRuntime,
    readiness: Readiness,
    handle_signals: bool,
) -> Result<(), LightwalletdConfigError> {
    if lightwalletd_config.storage_engine == zinder_runtime::StorageEngine::Postgres {
        return Box::pin(postgres_serving::run_postgres_canonical(
            lightwalletd_config,
            runtime,
            readiness,
            handle_signals,
        ))
        .await;
    }
    let target = lightwalletd_config.broadcaster.as_ref().ok_or_else(|| {
        zinder_runtime::ConfigError::invalid("light-wallet serving requires [node]")
    })?;
    let source = ZebraJsonRpcSource::from_node_target(target)
        .map_err(|error| LightwalletdConfigError::Source(Box::new(error)))?;
    // The first generation can wait for the canonical writer without a
    // deadline, so startup stops on a terminating signal too.
    let _signal_handle = handle_signals.then(|| runtime.request_shutdown_on_terminating_signal());
    let startup_cancel = runtime.shutdown_requested();
    let ingest = tokio::select! {
        outcome = AdmittedIngestControl::connect(
            &lightwalletd_config.ingest_control_addr,
            lightwalletd_config.ingest_control_bearer_token.as_ref(),
            lightwalletd_config.network,
        ) => outcome?,
        () = startup_cancel.cancelled() => return Ok(()),
    };
    let poll_interval = target.health.as_ref().map_or_else(
        || std::time::Duration::from_millis(DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS),
        |health| health.poll_interval,
    );
    let serving_readiness =
        light_wallet_serving::LightWalletServingReadiness::new(readiness.clone());
    let start_api_phase = StartupPhase::StartApi.start();
    let open_storage_phase = StartupPhase::OpenStorage.start();
    let bootstrap = Box::pin(light_wallet_serving::LightWalletPublisher::bootstrap(
        light_wallet_serving::LightWalletServingConfig {
            canonical_primary_path: lightwalletd_config.storage.path.clone(),
            canonical_secondary_root: lightwalletd_config.storage.secondary_path.clone(),
            network: lightwalletd_config.network,
            requirements: lightwalletd_config.canonical_requirements(),
            reorg_policy: lightwalletd_config.canonical_reorg_policy,
            resource_budget: lightwalletd_config.storage.canonical_rocksdb_budget,
            catchup_interval: lightwalletd_config.storage.secondary_catchup_interval,
            convergence_timeout: lightwalletd_config.storage.initial_catchup_timeout,
            convergence_attempts: lightwalletd_config.pair_convergence_attempts.get(),
            staleness_ceiling: lightwalletd_config.storage.serving_pair_staleness_ceiling,
            lag_threshold: lightwalletd_config
                .storage
                .secondary_replica_lag_threshold_chain_epochs,
            exports_serving_gauges: true,
        },
        serving_readiness.clone(),
        zinder_runtime::CanonicalWriterStatusClient::from_channel(ingest.channel()),
        &startup_cancel,
    ))
    .await
    .map_err(LightwalletdConfigError::LightWalletServing)?;
    // Bootstrap closes any candidate it opened before it reports shutdown.
    let Some((publisher, slot)) = bootstrap else {
        open_storage_phase.complete();
        start_api_phase.complete();
        return Ok(());
    };
    let visible_height = Some(slot.capture().event_fence().visible_tip().height.value());
    open_storage_phase.complete();
    let (incoming, listen_addr) = listener::bind(lightwalletd_config.listen_addr)?;
    let cancel = runtime.stopping();
    let (node_tip_witness, node_tip_witness_handle) =
        spawn_configured_node_tip_witness(&lightwalletd_config, &cancel);
    let ops_handle = spawn_ops_endpoint_for(
        SERVICE.name,
        lightwalletd_config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(lightwalletd_config.network),
        serving_readiness.runtime(),
        Arc::from([]),
    )
    .await?;
    let forwarded_reads = ForwardedReadLimit::new(lightwalletd_config.forwarded_reads);
    let adapter = LightwalletdGrpcAdapter::for_light_wallet(
        slot,
        source,
        lightwalletd_config.tree_state_replay_wait,
        lightwalletd_config.tree_state_replay_waiters_per_slot,
        forwarded_reads.clone(),
    )
    .with_max_concurrent_block_range_streams(lightwalletd_config.max_concurrent_block_range_streams)
    .with_stale_tip_limit(lightwalletd_config.stale_tip_limit)
    .with_tip_wait(configured_tip_wait(&lightwalletd_config, &cancel))
    .with_node_tip_witness(node_tip_witness)
    .with_serving_readiness(serving_readiness.runtime())
    .with_donation_address(lightwalletd_config.donation_address.as_deref())
    .with_ping(configured_ping(&lightwalletd_config, &cancel))
    .with_response_compression(lightwalletd_config.response_compression);
    let (tip_change_watcher, chain_event_wake, tip_publisher) =
        spawn_tip_change_feed(&ingest, &cancel);
    let adapter = with_ingest_mempool(adapter, &ingest, tip_change_watcher);
    let node_probe = adapter.spawn_node_readiness_probe(
        serving_readiness.dependencies(),
        poll_interval,
        cancel.clone(),
    );
    let ingest_probe = spawn_wallet_ingest_control_readiness_probe(
        ingest,
        serving_readiness.dependencies(),
        lightwalletd_config.storage.secondary_catchup_interval,
        cancel.clone(),
    );
    let server = listener::serve(
        &runtime,
        adapter.into_server(),
        incoming,
        &lightwalletd_config,
        &readiness,
    )?;
    let (forwarded_read_warnings, _stop_forwarded_read_warnings) = forwarded_reads
        .spawn_refusal_warnings(
            ForwardedReadConfigSection::Compat,
            &runtime.serving_drained(),
        );
    let tasks = LightWalletServingTasks {
        canonical_publisher: publisher
            .with_chain_event_wake(chain_event_wake)
            .spawn(cancel.clone(), runtime.serving_drained()),
        node_readiness_probe: node_probe,
        forwarded_read_warnings,
        ingest_control_readiness_probe: ingest_probe,
        tip_change_publisher: tip_publisher,
        node_tip_witness: node_tip_witness_handle,
        operations: ops_handle,
    }
    .supervised();
    metrics::gauge!("zinder_compat_serving_info", "serving" => lightwalletd_config.serving.as_str()).set(1.0);
    tracing::info!(
        target: "zinder::compat_lightwalletd",
        event = "compat_started",
        serving = lightwalletd_config.serving.as_str(),
        network = encode_zinder_native_chain_name(lightwalletd_config.network),
        %listen_addr,
        visible_height = ?visible_height,
        max_concurrent_block_range_streams =
            lightwalletd_config.max_concurrent_block_range_streams.get(),
        stale_tip_limit_secs = ?lightwalletd_config
            .stale_tip_limit
            .limit()
            .map(|limit| limit.as_secs()),
        tip_wait_ms = lightwalletd_config.tip_wait.as_millis(),
        tip_wait_max_blocks = lightwalletd_config.tip_wait_max_blocks.get(),
        tip_wait_max_waiters = lightwalletd_config.tip_wait_max_waiters.get(),
        ping_very_insecure = lightwalletd_config.ping_very_insecure,
        "lightwalletd-compatible gRPC server started"
    );
    start_api_phase.complete();
    StartupPhase::Ready.start().complete();
    let runtime_outcome = runtime
        .supervise(server, tasks, || serving_readiness.publish_shutting_down())
        .await;
    tracing::info!(
        target: "zinder::compat_lightwalletd",
        event = "compat_stopped",
        serving = lightwalletd_config.serving.as_str(),
        "lightwalletd-compatible gRPC server stopped"
    );
    Ok(runtime_outcome?)
}

/// Builds the broadcast endpoints from `[node]` and `[node_fallbacks.N]`
/// without contacting any node, or `None` when no node is configured.
fn build_node_broadcast(
    node_target: Option<&NodeTarget>,
    node_fallbacks: &[NodeTarget],
) -> Result<Option<OrderedBroadcaster<ZebraJsonRpcSource>>, LightwalletdConfigError> {
    let Some(node_target) = node_target else {
        tracing::info!(
            target: "zinder::compat_lightwalletd",
            event = "transaction_broadcast_disabled",
            "transaction broadcast disabled because [node] is not configured"
        );
        return Ok(None);
    };
    let nodes = OrderedBroadcaster::connect(node_target, node_fallbacks)
        .map_err(|source| LightwalletdConfigError::Source(Box::new(source)))?;
    tracing::info!(
        target: "zinder::compat_lightwalletd",
        event = "transaction_broadcast_enabled",
        endpoint_count = nodes.endpoint_count(),
        "transaction broadcast enabled through each node endpoint once it passes first-contact verification"
    );
    Ok(Some(nodes))
}

impl From<Cli> for LightwalletdConfigOverrides {
    fn from(cli: Cli) -> Self {
        Self {
            network: cli.network,
            serving: cli.serving,
            canonical_primary_path: cli.canonical_primary_path,
            canonical_secondary_root: cli.canonical_secondary_root,
            wallet_primary_path: cli.wallet_primary_path,
            wallet_secondary_root: cli.wallet_secondary_root,
            ingest_control_addr: cli.ingest_control_addr,
            ingest_control_bearer_token_path: cli.ingest_control_token_path,
            listen_addr: cli.listen_addr,
            ops_listen_addr: cli.ops_listen_addr,
            node_json_rpc_addr: cli.node_json_rpc_addr,
            reorg_window_blocks: cli.reorg_window_blocks,
            donation_address: cli.donation_address,
            ping_very_insecure: cli.ping_very_insecure,
        }
    }
}

/// Starts reading the writer's report of its node from ingest control, at
/// the cadence the reader already observes ingest control with.
fn spawn_configured_node_tip_witness(
    lightwalletd_config: &LightwalletdConfig,
    cancel: &CancellationToken,
) -> (NodeTipWitness, tokio::task::JoinHandle<()>) {
    spawn_node_tip_witness(
        lightwalletd_config.ingest_control_addr.clone(),
        lightwalletd_config.ingest_control_bearer_token.clone(),
        lightwalletd_config.network,
        lightwalletd_config.storage.secondary_catchup_interval,
        cancel.clone(),
    )
}

/// Builds the tip wait from configuration, ended by a graceful shutdown. A
/// zero wait disables it.
pub(super) fn configured_tip_wait(
    lightwalletd_config: &LightwalletdConfig,
    shutdown: &CancellationToken,
) -> TipWait {
    if lightwalletd_config.tip_wait.is_zero() {
        return TipWait::disabled();
    }
    TipWait::new(
        lightwalletd_config.tip_wait,
        lightwalletd_config.tip_wait_max_blocks,
        lightwalletd_config.tip_wait_max_waiters,
    )
    .with_shutdown(shutdown.clone())
}

pub(super) fn configured_ping(
    lightwalletd_config: &LightwalletdConfig,
    shutdown: &CancellationToken,
) -> LightwalletdPing {
    if lightwalletd_config.ping_very_insecure {
        LightwalletdPing::enabled(shutdown.clone())
    } else {
        LightwalletdPing::default()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use zinder_core::Network;
    use zinder_source::{DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES, NodeAuth};

    use super::*;

    fn node_target(json_rpc_addr: &str, node_auth: NodeAuth) -> NodeTarget {
        NodeTarget::new(
            Network::ZcashRegtest,
            json_rpc_addr.to_owned(),
            node_auth,
            Duration::from_secs(5),
            DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES,
        )
    }

    /// The node writes its cookie file when it starts, so a compatibility
    /// server that starts first keeps an unverified broadcast endpoint
    /// instead of exiting.
    #[test]
    fn a_missing_node_cookie_file_leaves_broadcast_unverified()
    -> Result<(), Box<dyn std::error::Error>> {
        let cookie_dir = tempfile::tempdir()?;
        let node = node_target(
            "http://127.0.0.1:1",
            NodeAuth::cookie_file(cookie_dir.path().join(".cookie")),
        );

        let node_broadcast = build_node_broadcast(Some(&node), &[])?;

        assert!(node_broadcast.is_some_and(|node| node.verified_capabilities().is_none()));
        Ok(())
    }

    /// Each endpoint's node writes its own cookie file, so a missing fallback
    /// cookie leaves that endpoint unverified instead of failing startup.
    #[test]
    fn a_missing_fallback_cookie_file_leaves_broadcast_unverified()
    -> Result<(), Box<dyn std::error::Error>> {
        let cookie_dir = tempfile::tempdir()?;
        let node = node_target("http://127.0.0.1:1", NodeAuth::None);
        let fallback = node_target(
            "http://127.0.0.1:2",
            NodeAuth::cookie_file(cookie_dir.path().join(".cookie")),
        );

        let node_broadcast = build_node_broadcast(Some(&node), &[fallback])?;

        assert!(node_broadcast.is_some_and(|nodes| {
            nodes.endpoint_count() == 2 && nodes.verified_capabilities().is_none()
        }));
        Ok(())
    }

    #[test]
    fn a_malformed_fallback_node_address_fails_startup() {
        let node = node_target("http://127.0.0.1:1", NodeAuth::None);
        let fallback = node_target("not a node address", NodeAuth::None);

        assert!(matches!(
            build_node_broadcast(Some(&node), &[fallback]),
            Err(LightwalletdConfigError::Source(_))
        ));
    }

    #[test]
    fn a_malformed_node_address_fails_startup() {
        let node = node_target("not a node address", NodeAuth::None);

        assert!(matches!(
            build_node_broadcast(Some(&node), &[]),
            Err(LightwalletdConfigError::Source(_))
        ));
    }
}
