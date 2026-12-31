//! Reusable runtime entrypoints and CLI parsing for `zinder-query`.

pub mod config;
mod grpc_healthcheck;
mod listener;
mod postgres;

use std::{ffi::OsString, net::SocketAddr, path::PathBuf, process::ExitCode};

use clap::{Parser, Subcommand};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use zinder_core::wire::encode_zinder_native_chain_name;
use zinder_runtime::{
    ErrorChain, MergedConfig, OpsHealthcheckArgs, OpsServerError, Readiness, RoleCommand,
    RoleProcess, RuntimeSupervisionError, ServiceIdentity, StartupPhase, SupervisedRuntime,
    SupervisedTasks, guard_public_grpc_bind, install_metrics_recorder_for_service,
    load_role_config, run_role_process, spawn_ops_endpoint_for,
};
use zinder_source::{DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS, ZebraJsonRpcSource};

use self::listener::{QueryListener, bind_before_traffic, bind_listener, serve_listener};
use crate::{
    AdmittedIngestControl, ForwardedReadConfigSection, ForwardedReadLimit, NativeIndexGrpcAdapter,
    OrderedBroadcaster, WalletEndpointMetadata, WalletQueryApi, WalletServingPairConfig,
    WalletServingPairPublisher, WalletServingQuery, WalletServingReadiness,
    spawn_wallet_ingest_control_readiness_probe,
};

pub use config::{
    PublicRoutes, QueryConfig, QueryConfigError, QueryConfigOverrides, QueryPostgresStorage,
    load_query_config, load_query_config_with_env, query_config_toml,
    resolve_query_config_from_raw,
};

/// Command-line interface for the native `ChainIndex` and `WalletIndex` gRPC server.
#[derive(Debug, Parser)]
#[command(name = "zinder-query")]
#[command(about = "Zinder native ChainIndex and WalletIndex gRPC server")]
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
    /// Canonical primary path replicated only through an immutable secondary.
    #[arg(long = "canonical-primary-path")]
    pub canonical_primary_path: Option<PathBuf>,
    /// Root containing this process's canonical secondary generations.
    #[arg(long = "canonical-secondary-root")]
    pub canonical_secondary_root: Option<PathBuf>,
    /// Canonical raw-blob retention expected from the writer.
    #[arg(
        long = "raw-blob-policy",
        value_parser = ["none", "all"]
    )]
    pub raw_blob_policy: Option<String>,
    /// Wallet primary path replicated only through an immutable secondary.
    #[arg(long = "wallet-primary-path")]
    pub wallet_primary_path: Option<PathBuf>,
    /// Root containing this process's wallet secondary generations.
    #[arg(long = "wallet-secondary-root")]
    pub wallet_secondary_root: Option<PathBuf>,
    /// Private `zinder-ingest` control gRPC endpoint.
    #[arg(long = "ingest-control-addr")]
    pub ingest_control_addr: Option<String>,
    /// File containing the shared-secret bearer token used by `IngestControl`.
    #[arg(long = "ingest-control-token-path")]
    pub ingest_control_token_path: Option<PathBuf>,
    /// Native `ChainIndex` and `WalletIndex` gRPC listen address.
    #[arg(long = "listen-addr")]
    pub listen_addr: Option<SocketAddr>,
    /// Exact canonical replacement-depth identity expected from the writer.
    #[arg(long = "reorg-window-blocks")]
    pub reorg_window_blocks: Option<u32>,
    /// Operational HTTP endpoint listen address for health and metrics.
    #[arg(long = "ops-listen-addr")]
    pub ops_listen_addr: Option<SocketAddr>,
    /// Node JSON-RPC address used for transaction broadcast. Omit to disable broadcast.
    #[arg(long = "node-json-rpc-addr")]
    pub node_json_rpc_addr: Option<String>,
    /// Optional operational subcommand.
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Subcommands supported by `zinder-query`.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Probe the operational endpoint once and exit 0 only when it answers
    /// HTTP 200. Reads only `[ops] listen_addr` from the `--config` file.
    Healthcheck(OpsHealthcheckArgs),
    /// Probe the gRPC listener. Exit 0 if serving, 3 if it reports non-serving,
    /// or 1 if the health check fails.
    GrpcHealthcheck {
        /// Plaintext listener socket. An unspecified IP probes loopback.
        addr: SocketAddr,
    },
}

/// How the shared runtime names this service and reports its fatal failure.
pub const SERVICE: ServiceIdentity = ServiceIdentity {
    name: "query",
    default_ops_listen_addr: "127.0.0.1:9106",
    log_run_failure,
};

fn log_run_failure(error: &ErrorChain<'_>) {
    tracing::error!(
        target: "zinder::query",
        event = "query_run_failed",
        error = %error,
        "native query run failed"
    );
}

struct QueryRole;

impl RoleProcess for QueryRole {
    type Cli = Cli;
    type Subcommand = SocketAddr;
    type Error = QueryConfigError;

    const SERVICE: ServiceIdentity = SERVICE;

    fn classify(mut cli: Cli) -> RoleCommand<Cli, SocketAddr> {
        match cli.command.take() {
            Some(Command::Healthcheck(args)) => RoleCommand::Healthcheck {
                args,
                config_path: cli.config_path,
            },
            Some(Command::GrpcHealthcheck { addr }) => RoleCommand::CustomNoTracing(addr),
            None if cli.print_config => RoleCommand::PrintConfig(cli),
            None => {
                let config_path = cli.config_path.clone();
                RoleCommand::Serve { cli, config_path }
            }
        }
    }

    fn render_config(cli: Cli) -> Result<String, QueryConfigError> {
        let config_path = cli.config_path.clone();
        config::load_query_config(config_path, cli.into())
            .and_then(|query_config| config::query_config_toml(&query_config))
    }

    async fn run_custom_no_tracing(addr: SocketAddr) -> ExitCode {
        grpc_healthcheck::run(addr).await
    }

    async fn serve(cli: Cli, merged: MergedConfig) -> Result<(), QueryConfigError> {
        run_query(cli, merged).await
    }
}

/// Runs this role as the process entry point, owning its tracing subscriber.
pub async fn run_process_from_args<I, T>(binary_name: &str, args: I) -> ExitCode
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    run_role_process::<QueryRole, _, _>(binary_name, args).await
}

/// Supervises the native `ChainIndex` and `WalletIndex` server inside a parent runtime such as `zinder serve`.
///
/// The caller provides a bound gRPC listener and owns the operational HTTP
/// endpoint, metrics recorder, CPU checks, and terminating-signal handling. `readiness` receives readiness updates and
/// `cancel` triggers bounded shutdown.
pub async fn serve_supervised(
    mut query_config: QueryConfig,
    readiness: Readiness,
    cancel: CancellationToken,
    listener: TcpListener,
) -> Result<(), QueryConfigError> {
    query_config.listen_addr = listener
        .local_addr()
        .map_err(|source| RuntimeSupervisionError::GrpcServer { source })?;
    guard_public_grpc_bind(
        "query.listen_addr",
        query_config.listen_addr,
        query_config.allow_public_bind,
        query_config.tls.as_ref(),
    )?;
    query_config.ops_listen_addr = None;
    let runtime = SupervisedRuntime::new(SERVICE.name);
    let shutdown = runtime.shutdown_request();
    let cancel_bridge = tokio::spawn(async move {
        cancel.cancelled().await;
        shutdown.request();
    });
    let outcome = serve_query(query_config, runtime, readiness, Some(listener)).await;
    cancel_bridge.abort();
    outcome
}

async fn run_query(cli: Cli, merged: MergedConfig) -> Result<(), QueryConfigError> {
    let query_config =
        load_role_config(|| config::load_query_config_from_merged(merged, cli.into()))?;

    if let Some(tls) = &query_config.tls {
        tls.prepare_reload_signal()?;
    }
    if query_config.ops_listen_addr.is_some() {
        install_metrics_recorder_for_service(
            SERVICE.name,
            env!("CARGO_PKG_VERSION"),
            encode_zinder_native_chain_name(query_config.network),
        )
        .map_err(OpsServerError::from)?;
    }

    let runtime = SupervisedRuntime::new(SERVICE.name);
    let _signal_handle = runtime.request_shutdown_on_terminating_signal();
    serve_query(query_config, runtime, Readiness::default(), None).await
}

#[allow(
    clippy::too_many_lines,
    reason = "the linear startup sequence keeps operator-visible failure ordering auditable"
)]
async fn serve_query(
    query_config: QueryConfig,
    runtime: SupervisedRuntime,
    readiness: Readiness,
    listener: Option<TcpListener>,
) -> Result<(), QueryConfigError> {
    if query_config.postgres.is_some() {
        return Box::pin(postgres::serve_postgres_query(
            query_config,
            runtime,
            readiness,
            listener,
        ))
        .await;
    }
    let startup_cancel = runtime.shutdown_requested();
    let serving_readiness = WalletServingReadiness::new(readiness.clone());
    let admit_ingest_control_phase = StartupPhase::AdmitIngestControl.start();
    let ingest_control = tokio::select! {
        outcome = AdmittedIngestControl::connect(
            &query_config.ingest_control_addr,
            query_config.ingest_control_bearer_token.as_ref(),
            query_config.network,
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
    let node_broadcast =
        build_node_broadcast(query_config.node.as_ref(), &query_config.node_fallbacks)?;

    let open_storage_phase = StartupPhase::OpenStorage.start();
    let pair_config = WalletServingPairConfig {
        canonical_primary_path: query_config.storage.path.clone(),
        canonical_secondary_root: query_config.storage.secondary_path.clone(),
        wallet_primary_path: query_config.wallet_primary_path.clone(),
        wallet_secondary_root: query_config.wallet_secondary_root.clone(),
        network: query_config.network,
        canonical_requirements: query_config.canonical_requirements(),
        canonical_reorg_policy: query_config.canonical_reorg_policy,
        canonical_resource_budget: query_config.storage.canonical_rocksdb_budget,
        wallet_resource_budget: query_config.wallet_rocksdb_budget,
        catchup_interval: query_config.storage.secondary_catchup_interval,
        convergence_timeout: query_config.storage.initial_catchup_timeout,
        convergence_attempts: query_config.pair_convergence_attempts,
        replica_lag_threshold_chain_epochs: query_config
            .storage
            .secondary_replica_lag_threshold_chain_epochs,
        serving_pair_staleness_ceiling: query_config.storage.serving_pair_staleness_ceiling,
        epoch_pin_retention: query_config.epoch_pin_retention,
    };
    let (pair_publisher, pair_slot) = tokio::select! {
        outcome = WalletServingPairPublisher::bootstrap_with_admitted_ingest_control(
            pair_config,
            serving_readiness.clone(),
            &ingest_control,
        ) => outcome?,
        () = startup_cancel.cancelled() => {
            open_storage_phase.complete();
            return Ok(());
        }
    };
    let visible_height = pair_slot
        .capture_ephemeral()
        .canonical_fence()
        .visible_tip()
        .height
        .value();
    open_storage_phase.complete();

    let forwarded_reads = ForwardedReadLimit::new(query_config.forwarded_reads);
    let query =
        WalletServingQuery::from_admitted_native_serving_pair(pair_slot, ingest_control.clone())
            .with_node_broadcast(node_broadcast)
            .with_verified_cold_transactions(forwarded_reads.clone())
            .with_tree_state_replay_wait(query_config.tree_state_replay_wait)
            .with_tree_state_replay_waiters_per_slot(
                query_config.tree_state_replay_waiters_per_slot,
            );
    let endpoint_metadata = endpoint_metadata(&query_config);
    // `/healthz` keeps the capabilities it starts with, so a store without
    // transaction bodies takes its first archive sample of the byte node
    // before the snapshot. `ServerInfo` follows later samples.
    if !take_first_byte_sample(query.refresh_transaction_byte_evidence(), &startup_cancel).await {
        return Ok(());
    }
    let native_endpoint_capabilities = query.native_endpoint_capabilities().clone();
    let advertised_capabilities = native_endpoint_capabilities.shared_identifiers();
    let start_api_phase = StartupPhase::StartApi.start();
    let ops_handle = spawn_ops_endpoint_for(
        SERVICE.name,
        query_config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(query_config.network),
        readiness.clone(),
        advertised_capabilities,
    )
    .await?;
    let cancel = runtime.stopping();
    let (incoming, node_readiness_handle) =
        bind_before_traffic(listener, query_config.listen_addr, || {
            query.spawn_node_readiness_probe(
                serving_readiness.clone(),
                node_poll_interval(&query_config),
                cancel.clone(),
            )
        })
        .await?;
    let grpc_adapter = NativeIndexGrpcAdapter::new(query, endpoint_metadata)
        .with_traffic_readiness(readiness.clone())
        .with_shutdown(cancel.clone())
        .with_response_compression(query_config.response_compression);

    // Health and serving-pair refresh observe the same ingest control plane, so
    // they intentionally share one configured freshness cadence.
    let ingest_control_health_poll_interval = query_config.storage.secondary_catchup_interval;
    let ingest_control_readiness_handle = spawn_wallet_ingest_control_readiness_probe(
        ingest_control,
        serving_readiness.clone(),
        ingest_control_health_poll_interval,
        cancel.clone(),
    );
    let publisher_handle = pair_publisher.spawn(cancel, runtime.serving_drained());
    let servers = grpc_adapter.into_servers();
    let server = serve_listener(
        &runtime,
        (servers.chain, Some(servers.wallet)),
        incoming,
        &QueryListener::new(&query_config, &readiness),
        &readiness,
    )?;
    let (forwarded_read_warnings, _stop_forwarded_read_warnings) = forwarded_reads
        .spawn_refusal_warnings(
            ForwardedReadConfigSection::Query,
            &runtime.serving_drained(),
        );

    tracing::info!(
        target: "zinder::query",
        event = "query_started",
        network = encode_zinder_native_chain_name(query_config.network),
        listen_addr = %query_config.listen_addr,
        visible_height,
        "native ChainIndex and WalletIndex gRPC server started"
    );
    start_api_phase.complete();
    StartupPhase::Ready.start().complete();
    runtime
        .supervise(
            server,
            SupervisedTasks::new()
                .with_fallible("serving-pair publisher", publisher_handle)
                .with("node-readiness probe", node_readiness_handle)
                .with("forwarded-read refusal warnings", forwarded_read_warnings)
                .with(
                    "ingest-control readiness probe",
                    ingest_control_readiness_handle,
                )
                .with_operations_endpoint(ops_handle),
            || serving_readiness.publish_shutting_down(),
        )
        .await?;
    Ok(())
}

/// Server future and background task handles returned by
/// [`build_in_process_query_server`].
pub struct InProcessQueryServer {
    /// Future serving the native gRPC listener until `runtime.stopping()`.
    pub server: std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>> + Send>>,
    /// Forwarded-read refusal warning task handle.
    pub forwarded_read_warnings: tokio::task::JoinHandle<()>,
    /// Node readiness and evidence probe task handle.
    pub node_readiness_probe: tokio::task::JoinHandle<()>,
}

/// Builds a native `ChainIndex` (and optional `WalletIndex`) gRPC server
/// backed directly by an in-process [`crate::WalletServingPairSlot`].
///
/// Serves without opening secondary `RocksDB` instances or calling loopback
/// `IngestControl`. Set `enable_wallet_serving` to `false` for canonical-only
/// `light-wallet` deployments so `WalletIndex` capabilities and service are
/// never exposed.
///
/// Binds `query.listen_addr` before it starts the node readiness probe, so a
/// bind failure is returned here while readiness is still held.
#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "single composition-root entrypoint keeps serving readiness, writer backend, and profile gating explicit"
)]
pub async fn build_in_process_query_server(
    query_config: &QueryConfig,
    runtime: &SupervisedRuntime,
    pair_slot: crate::WalletServingPairSlot,
    serving_readiness: WalletServingReadiness,
    writer_backend: Option<crate::InProcessWriter>,
    enable_wallet_serving: bool,
) -> Result<InProcessQueryServer, QueryConfigError> {
    guard_public_grpc_bind(
        "query.listen_addr",
        query_config.listen_addr,
        query_config.allow_public_bind,
        query_config.tls.as_ref(),
    )?;
    let node_broadcast =
        build_node_broadcast(query_config.node.as_ref(), &query_config.node_fallbacks)?;
    // Every arm below starts the node probe, which can release the last hold
    // on readiness, so the port is bound first.
    let incoming = bind_listener(query_config.listen_addr).await?;
    let forwarded_reads = ForwardedReadLimit::new(query_config.forwarded_reads);
    let cancel = runtime.stopping();
    let readiness = serving_readiness.runtime_readiness();
    let poll_interval = node_poll_interval(query_config);
    let listener = QueryListener::new(query_config, &readiness);
    let (server, node_readiness_probe) = match (writer_backend, enable_wallet_serving) {
        (Some(writer), true) => {
            let query = WalletServingQuery::in_process_wallet_index(pair_slot, writer)
                .with_node_broadcast(node_broadcast)
                .with_verified_cold_transactions(forwarded_reads.clone())
                .with_tree_state_replay_wait(query_config.tree_state_replay_wait)
                .with_tree_state_replay_waiters_per_slot(
                    query_config.tree_state_replay_waiters_per_slot,
                );
            let probe =
                query.spawn_node_readiness_probe(serving_readiness, poll_interval, cancel.clone());
            let servers = NativeIndexGrpcAdapter::new(query, endpoint_metadata(query_config))
                .with_traffic_readiness(readiness.clone())
                .with_shutdown(cancel)
                .with_response_compression(query_config.response_compression)
                .into_servers();
            let server = serve_listener(
                runtime,
                (servers.chain, Some(servers.wallet)),
                incoming,
                &listener,
                &readiness,
            )?;
            (
                Box::pin(server)
                    as std::pin::Pin<
                        Box<dyn std::future::Future<Output = std::io::Result<()>> + Send>,
                    >,
                probe,
            )
        }
        (Some(writer), false) => {
            let query = WalletServingQuery::in_process_chain_index(pair_slot, writer)
                .with_node_broadcast(node_broadcast)
                .with_verified_cold_transactions(forwarded_reads.clone())
                .with_tree_state_replay_wait(query_config.tree_state_replay_wait)
                .with_tree_state_replay_waiters_per_slot(
                    query_config.tree_state_replay_waiters_per_slot,
                );
            let probe =
                query.spawn_node_readiness_probe(serving_readiness, poll_interval, cancel.clone());
            let servers = NativeIndexGrpcAdapter::new(query, endpoint_metadata(query_config))
                .with_traffic_readiness(readiness.clone())
                .with_shutdown(cancel)
                .with_response_compression(query_config.response_compression)
                .into_servers();
            let server = serve_listener(
                runtime,
                (servers.chain, false.then_some(servers.wallet)),
                incoming,
                &listener,
                &readiness,
            )?;
            (
                Box::pin(server)
                    as std::pin::Pin<
                        Box<dyn std::future::Future<Output = std::io::Result<()>> + Send>,
                    >,
                probe,
            )
        }
        (None, true) => {
            let query = WalletServingQuery::from_serving_pair_slot(pair_slot)
                .with_node_broadcast(node_broadcast)
                .with_verified_cold_transactions(forwarded_reads.clone())
                .with_tree_state_replay_wait(query_config.tree_state_replay_wait)
                .with_tree_state_replay_waiters_per_slot(
                    query_config.tree_state_replay_waiters_per_slot,
                );
            let probe =
                query.spawn_node_readiness_probe(serving_readiness, poll_interval, cancel.clone());
            let servers = NativeIndexGrpcAdapter::new(query, endpoint_metadata(query_config))
                .with_traffic_readiness(readiness.clone())
                .with_shutdown(cancel)
                .with_response_compression(query_config.response_compression)
                .into_servers();
            let server = serve_listener(
                runtime,
                (servers.chain, Some(servers.wallet)),
                incoming,
                &listener,
                &readiness,
            )?;
            (
                Box::pin(server)
                    as std::pin::Pin<
                        Box<dyn std::future::Future<Output = std::io::Result<()>> + Send>,
                    >,
                probe,
            )
        }
        (None, false) => {
            let query = WalletServingQuery::chain_index_only(pair_slot)
                .with_node_broadcast(node_broadcast)
                .with_verified_cold_transactions(forwarded_reads.clone())
                .with_tree_state_replay_wait(query_config.tree_state_replay_wait)
                .with_tree_state_replay_waiters_per_slot(
                    query_config.tree_state_replay_waiters_per_slot,
                );
            let probe =
                query.spawn_node_readiness_probe(serving_readiness, poll_interval, cancel.clone());
            let servers = NativeIndexGrpcAdapter::new(query, endpoint_metadata(query_config))
                .with_traffic_readiness(readiness.clone())
                .with_shutdown(cancel)
                .with_response_compression(query_config.response_compression)
                .into_servers();
            let server = serve_listener(
                runtime,
                (servers.chain, false.then_some(servers.wallet)),
                incoming,
                &listener,
                &readiness,
            )?;
            (
                Box::pin(server)
                    as std::pin::Pin<
                        Box<dyn std::future::Future<Output = std::io::Result<()>> + Send>,
                    >,
                probe,
            )
        }
    };
    let (forwarded_read_warnings, stop_forwarded_read_warnings) = forwarded_reads
        .spawn_refusal_warnings(
            ForwardedReadConfigSection::Query,
            &runtime.serving_drained(),
        );
    let server = Box::pin(async move {
        let _stop_forwarded_read_warnings = stop_forwarded_read_warnings;
        server.await
    });
    Ok(InProcessQueryServer {
        server,
        forwarded_read_warnings,
        node_readiness_probe,
    })
}

fn endpoint_metadata(query_config: &QueryConfig) -> WalletEndpointMetadata {
    WalletEndpointMetadata {
        network: encode_zinder_native_chain_name(query_config.network).to_owned(),
        service_version: env!("CARGO_PKG_VERSION").to_owned(),
        schema_version: u32::from(zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION.value()),
        reorg_window_blocks: query_config.canonical_reorg_policy.reorg_window_blocks(),
        ..WalletEndpointMetadata::default()
    }
}

fn node_poll_interval(query_config: &QueryConfig) -> std::time::Duration {
    query_config
        .node
        .as_ref()
        .and_then(|node| node.health.as_ref())
        .map_or_else(
            || std::time::Duration::from_millis(DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS),
            |health| health.poll_interval,
        )
}

/// Takes the byte provider's first archive sample, or returns `false` as soon
/// as startup is cancelled.
///
/// The sample's node calls, discovery, the served-tip check, and the storage
/// read, can each wait for their request timeout on a node that stalls, so
/// shutdown does not wait for them.
async fn take_first_byte_sample(
    sample: impl std::future::Future<Output = bool>,
    startup_cancel: &CancellationToken,
) -> bool {
    startup_cancel.run_until_cancelled(sample).await.is_some()
}

/// Builds the broadcast endpoints from `[node]` and `[node_fallbacks.N]`
/// without contacting any node, or `None` when no node is configured.
fn build_node_broadcast(
    node: Option<&zinder_source::NodeTarget>,
    node_fallbacks: &[zinder_source::NodeTarget],
) -> Result<Option<OrderedBroadcaster<ZebraJsonRpcSource>>, QueryConfigError> {
    let Some(node) = node else {
        tracing::info!(
            target: "zinder::query",
            event = "transaction_broadcast_disabled",
            "transaction broadcast disabled because [node] is not configured"
        );
        return Ok(None);
    };
    let nodes = OrderedBroadcaster::connect(node, node_fallbacks)
        .map_err(|error| QueryConfigError::Source(Box::new(error)))?;
    tracing::info!(
        target: "zinder::query",
        event = "transaction_broadcast_enabled",
        endpoint_count = nodes.endpoint_count(),
        "transaction broadcast enabled through each node endpoint once it passes first-contact verification"
    );
    Ok(Some(nodes.without_build_identity()))
}

impl From<Cli> for QueryConfigOverrides {
    fn from(cli: Cli) -> Self {
        Self {
            network: cli.network,
            canonical_primary_path: cli.canonical_primary_path,
            canonical_secondary_root: cli.canonical_secondary_root,
            raw_blob_policy: cli.raw_blob_policy,
            wallet_primary_path: cli.wallet_primary_path,
            wallet_secondary_root: cli.wallet_secondary_root,
            ingest_control_addr: cli.ingest_control_addr,
            ingest_control_bearer_token_path: cli.ingest_control_token_path,
            listen_addr: cli.listen_addr,
            ops_listen_addr: cli.ops_listen_addr,
            node_json_rpc_addr: cli.node_json_rpc_addr,
            reorg_window_blocks: cli.reorg_window_blocks,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use zinder_core::Network;
    use zinder_source::{DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES, NodeAuth, NodeTarget};

    fn node_target(json_rpc_addr: &str, node_auth: NodeAuth) -> NodeTarget {
        NodeTarget::new(
            Network::ZcashRegtest,
            json_rpc_addr.to_owned(),
            node_auth,
            Duration::from_secs(5),
            DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES,
        )
    }

    /// Cancelling startup ends the first byte sample at once, even while the
    /// node that supplies omitted bodies accepts the connection and never
    /// answers.
    #[tokio::test]
    async fn cancellation_ends_the_first_byte_sample_on_a_stalled_node()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_store::RawBlobRetention;
        use zinder_testkit::{ChainFixture, WalletServingStoreFixture};

        let stalled = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let stalled_url = format!("http://{}", stalled.local_addr()?);
        let held = tokio::spawn(async move {
            while let Ok((connection, _)) = stalled.accept().await {
                // Holding the connection open without answering stalls every
                // call on it.
                tokio::spawn(async move {
                    let _connection = connection;
                    std::future::pending::<()>().await;
                });
            }
        });
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(1);
        let mut store = WalletServingStoreFixture::from_chain(
            &chain,
            &zinder_testkit::sample_regtest_upgrade_activations(),
        )?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = std::sync::Arc::new(crate::WalletServingReadPair::new(
            std::sync::Arc::new(crate::RocksDbCanonicalReader::new(canonical)?),
            std::sync::Arc::new(crate::RocksDbWalletReader::new(wallet)),
        )?);
        let source = ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            stalled_url,
            NodeAuth::None,
            Duration::from_mins(1),
        )?;
        let query =
            WalletServingQuery::from_serving_pair_slot(crate::WalletServingPairSlot::new(pair))
                .with_node_broadcast(Some(OrderedBroadcaster::new(source, [])))
                .with_verified_cold_transactions(ForwardedReadLimit::default());
        assert!(query.has_verified_cold_tx_source());
        let startup_cancel = CancellationToken::new();
        let stop = startup_cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            stop.cancel();
        });

        let sampled = tokio::time::timeout(
            Duration::from_secs(5),
            take_first_byte_sample(query.refresh_transaction_byte_evidence(), &startup_cancel),
        )
        .await?;

        held.abort();
        assert!(!sampled, "a cancelled startup reported a finished sample");
        Ok(())
    }

    /// The node writes its cookie file when it starts, so a query that starts
    /// first keeps an unverified broadcast endpoint instead of exiting.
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
            Err(QueryConfigError::Source(_))
        ));
    }

    #[test]
    fn a_malformed_node_address_fails_startup() {
        let node = node_target("not a node address", NodeAuth::None);

        assert!(matches!(
            build_node_broadcast(Some(&node), &[]),
            Err(QueryConfigError::Source(_))
        ));
    }
}
