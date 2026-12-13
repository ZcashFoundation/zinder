//! Reusable runtime entrypoints and CLI parsing for `zinder-compat-cipherscan`.

pub mod config;

use std::{ffi::OsString, net::SocketAddr, path::PathBuf, process::ExitCode, sync::Arc};

use clap::Parser;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use zinder_core::wire::encode_zinder_native_chain_name;
use zinder_runtime::{
    ComposedReadiness, ErrorChain, HttpListenerLimits, MergedConfig, OpsEndpointHandle, Readiness,
    ReadinessInput, ReadinessState, RoleCommand, RoleProcess, ServiceIdentity, StartupPhase,
    cancel_on_terminating_signal, connect_zinder_grpc_at_startup, load_role_config,
    run_role_process, serve_http, spawn_ops_endpoint_for,
};
use zinder_source::redact_endpoint_url;

use crate::CipherscanRestAdapter;

pub use config::{
    CipherscanConfig, CipherscanConfigError, CipherscanConfigOverrides, cipherscan_config_toml,
    load_cipherscan_config, load_cipherscan_config_with_env, resolve_cipherscan_config_from_raw,
};

/// Command-line interface for the `zinder-compat-cipherscan` adapter.
#[derive(Debug, Parser)]
#[command(name = "zinder-compat-cipherscan")]
#[command(about = "Cipherscan-compatible REST adapter over Zinder native gRPC services")]
#[command(version)]
pub struct Cli {
    /// TOML configuration file loaded before environment variables and CLI overrides.
    #[arg(long = "config", global = true)]
    pub config_path: Option<PathBuf>,
    /// Print the resolved command configuration without opening network listeners.
    #[arg(long = "print-config", global = true)]
    pub print_config: bool,
    /// Network name, such as zcash-regtest.
    #[arg(long)]
    pub network: Option<String>,
    /// Cipherscan-compatible REST listen address, such as 127.0.0.1:9070.
    #[arg(long = "listen-addr")]
    pub listen_addr: Option<SocketAddr>,
    /// Operational HTTP endpoint listen address for /healthz, /readyz, /metrics.
    #[arg(long = "ops-listen-addr")]
    pub ops_listen_addr: Option<SocketAddr>,
    /// Zinder `ExplorerQuery` gRPC endpoint backing Cipherscan REST reads.
    #[arg(long = "explorer-query-endpoint")]
    pub explorer_query_endpoint: Option<String>,
    /// Zinder `WalletQuery` gRPC endpoint backing Cipherscan REST reads and broadcast.
    #[arg(long = "wallet-query-endpoint")]
    pub wallet_query_endpoint: Option<String>,
    /// External endpoint serving the current ZEC/USD market price.
    #[arg(long = "current-price-endpoint")]
    pub current_price_endpoint: Option<String>,
    /// External historical ZEC/USD endpoint template containing `{date}`.
    #[arg(long = "historical-price-endpoint-template")]
    pub historical_price_endpoint_template: Option<String>,
    /// Path to a file containing the shared-secret bearer token used by Zinder gRPC services.
    #[arg(long = "bearer-token-path")]
    pub bearer_token_path: Option<PathBuf>,
}

/// How the shared runtime names this service and reports its fatal failure.
pub const SERVICE: ServiceIdentity = ServiceIdentity {
    name: "zinder-compat-cipherscan",
    default_ops_listen_addr: "127.0.0.1:9108",
    log_run_failure,
};

fn log_run_failure(error: &ErrorChain<'_>) {
    tracing::error!(
        target: "zinder::compat::cipherscan",
        event = "cipherscan_adapter_run_failed",
        error = %error,
        "Cipherscan-compatible REST adapter failed"
    );
}

struct CompatCipherscanRole;

impl RoleProcess for CompatCipherscanRole {
    type Cli = Cli;
    type Subcommand = ();
    type Error = CipherscanConfigError;

    const SERVICE: ServiceIdentity = SERVICE;

    fn classify(cli: Cli) -> RoleCommand<Cli> {
        if cli.print_config {
            return RoleCommand::PrintConfig(cli);
        }
        let config_path = cli.config_path.clone();
        RoleCommand::Serve { cli, config_path }
    }

    fn render_config(cli: Cli) -> Result<String, CipherscanConfigError> {
        let config_path = cli.config_path.clone();
        config::load_cipherscan_config(config_path, cli.into())
            .and_then(|cipherscan_config| config::cipherscan_config_toml(&cipherscan_config))
    }

    async fn serve(cli: Cli, merged: MergedConfig) -> Result<(), CipherscanConfigError> {
        run_standalone_cipherscan(cli, merged).await
    }
}

/// Runs this role as the process entry point, owning its tracing subscriber.
pub async fn run_process_from_args<I, T>(binary_name: &str, args: I) -> ExitCode
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    run_role_process::<CompatCipherscanRole, _, _>(binary_name, args).await
}

/// Supervises the Cipherscan REST adapter inside a parent runtime such as `zinder serve`.
///
/// The caller owns the operational HTTP endpoint, metrics recorder, and signal
/// handling. `readiness` receives startup, ready, and draining transitions, and
/// `cancel` triggers shutdown.
pub async fn serve_supervised(
    mut config: CipherscanConfig,
    readiness: Readiness,
    cancel: CancellationToken,
) -> Result<(), CipherscanConfigError> {
    config.ops_listen_addr = None;
    serve_adapter_with_ops(config, None, readiness, cancel).await
}

async fn run_standalone_cipherscan(
    cli: Cli,
    merged: MergedConfig,
) -> Result<(), CipherscanConfigError> {
    let cipherscan_config =
        load_role_config(|| config::load_cipherscan_config_from_merged(merged, cli.into()))?;

    let readiness = Readiness::default();
    readiness.set(ReadinessState::starting());
    let ops_handle = spawn_ops_endpoint_for(
        SERVICE.name,
        cipherscan_config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(cipherscan_config.network),
        readiness.clone(),
        Arc::from([]),
    )
    .await?;

    let cancel = CancellationToken::new();
    let _signal_handle = cancel_on_terminating_signal(cancel.clone());
    serve_adapter_with_ops(cipherscan_config, ops_handle, readiness, cancel).await
}

async fn serve_adapter_with_ops(
    cipherscan_config: CipherscanConfig,
    ops_handle: Option<OpsEndpointHandle>,
    readiness: Readiness,
    cancel: CancellationToken,
) -> Result<(), CipherscanConfigError> {
    readiness.set(ReadinessState::starting());
    let start_api_phase = StartupPhase::StartApi.start();

    let Some(explorer_channel) = connect_zinder_grpc_at_startup(
        &cipherscan_config.explorer_query_endpoint,
        cipherscan_config.bearer_token.as_ref(),
        &cancel,
    )
    .await?
    else {
        return shut_down_ops_endpoint(ops_handle).await;
    };
    let Some(wallet_channel) = connect_zinder_grpc_at_startup(
        &cipherscan_config.wallet_query_endpoint,
        cipherscan_config.bearer_token.as_ref(),
        &cancel,
    )
    .await?
    else {
        return shut_down_ops_endpoint(ops_handle).await;
    };
    let listener = TcpListener::bind(cipherscan_config.listen_addr)
        .await
        .map_err(|source| CipherscanConfigError::Bind {
            listen_addr: cipherscan_config.listen_addr,
            source,
        })?;

    let adapter = CipherscanRestAdapter::new(
        cipherscan_config.network,
        explorer_channel,
        wallet_channel,
        cipherscan_config.market_price_endpoints.clone(),
        cancel.clone(),
    )?;
    let app = adapter.clone().router();

    start_api_phase.complete();
    StartupPhase::Ready.start().complete();
    // The adapter stores nothing and forwards every call, so an unconfirmed
    // tip that its `WalletQuery` reports degrades it without refusing traffic.
    let composed_readiness = ComposedReadiness::with_required_and_dependency_inputs(
        readiness,
        &[],
        &[ReadinessInput::WalletQueryTip],
    );
    composed_readiness.publish_admission(ReadinessState::ready(None));
    // The adapter has no channel to the canonical writer, so it learns the
    // writer's upgrade hold from the `WalletQuery` it calls.
    let wallet_upgrade_hold =
        adapter.spawn_wallet_upgrade_hold_follower(composed_readiness.clone(), cancel.clone());
    log_adapter_started(&cipherscan_config);

    let serve_outcome = serve_http(
        listener,
        app,
        HttpListenerLimits::default(),
        drain_readiness_on_cancel(cancel, composed_readiness),
    )
    .await;
    wallet_upgrade_hold.abort();
    adapter.shutdown_realtime().await;

    tracing::info!(
        target: "zinder::compat::cipherscan",
        event = "cipherscan_adapter_stopped",
        "Cipherscan-compatible REST adapter stopped"
    );

    finish_adapter_shutdown(serve_outcome, ops_handle).await
}

async fn finish_adapter_shutdown(
    serve_outcome: Result<(), std::io::Error>,
    ops_handle: Option<OpsEndpointHandle>,
) -> Result<(), CipherscanConfigError> {
    let ops_shutdown = shut_down_ops_endpoint(ops_handle).await;
    match serve_outcome {
        Err(error) => {
            if let Err(ops_error) = ops_shutdown {
                tracing::warn!(
                    target: "zinder::compat::cipherscan",
                    event = "ops_endpoint_shutdown_failed",
                    error = %ops_error,
                    "operational endpoint shutdown also failed"
                );
            }
            Err(CipherscanConfigError::Serve(error))
        }
        Ok(()) => ops_shutdown,
    }
}

/// Logs the adapter's start. Endpoint URLs are redacted, because their user
/// information or query may carry a credential.
fn log_adapter_started(cipherscan_config: &CipherscanConfig) {
    let market_price_endpoints = &cipherscan_config.market_price_endpoints;
    tracing::info!(
        target: "zinder::compat::cipherscan",
        event = "cipherscan_adapter_started",
        network = encode_zinder_native_chain_name(cipherscan_config.network),
        listen_addr = %cipherscan_config.listen_addr,
        explorer_query_endpoint = %redact_endpoint_url(&cipherscan_config.explorer_query_endpoint),
        wallet_query_endpoint = %redact_endpoint_url(&cipherscan_config.wallet_query_endpoint),
        current_price_endpoint = %redact_endpoint_url(market_price_endpoints.current.as_str()),
        historical_price_endpoint_template = %redact_endpoint_url(&market_price_endpoints.historical_template),
        "Cipherscan-compatible REST adapter started"
    );
}

async fn shut_down_ops_endpoint(
    ops_handle: Option<OpsEndpointHandle>,
) -> Result<(), CipherscanConfigError> {
    match ops_handle {
        Some(handle) => handle.shutdown().await.map_err(CipherscanConfigError::from),
        None => Ok(()),
    }
}

async fn drain_readiness_on_cancel(cancel: CancellationToken, readiness: ComposedReadiness) {
    cancel.cancelled().await;
    readiness.publish_shutting_down();
}

impl From<Cli> for CipherscanConfigOverrides {
    fn from(cli: Cli) -> Self {
        Self {
            network: cli.network,
            listen_addr: cli.listen_addr,
            ops_listen_addr: cli.ops_listen_addr,
            explorer_query_endpoint: cli.explorer_query_endpoint,
            wallet_query_endpoint: cli.wallet_query_endpoint,
            current_price_endpoint: cli.current_price_endpoint,
            historical_price_endpoint_template: cli.historical_price_endpoint_template,
            bearer_token_path: cli.bearer_token_path,
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio_util::sync::CancellationToken;
    use zinder_core::Network;
    use zinder_runtime::{ComposedReadiness, Readiness, ReadinessCause, ReadinessState};
    use zinder_testkit::log_capture::LogCapture;

    use super::{CipherscanConfig, drain_readiness_on_cancel, log_adapter_started};
    use crate::CipherscanMarketPriceEndpoints;

    #[test]
    fn the_started_event_redacts_endpoint_credentials() -> Result<(), Box<dyn std::error::Error>> {
        let cipherscan_config = CipherscanConfig {
            network: Network::ZcashRegtest,
            listen_addr: "127.0.0.1:9070".parse()?,
            ops_listen_addr: None,
            observability: zinder_runtime::ObservabilityConfig::default(),
            allow_public_bind: false,
            explorer_query_endpoint: "http://reader:hunter2@127.0.0.1:9068/?token=s3cret"
                .to_owned(),
            wallet_query_endpoint: "http://reader:hunter2@127.0.0.1:9102/?token=s3cret".to_owned(),
            market_price_endpoints: CipherscanMarketPriceEndpoints::new(
                reqwest::Url::parse("https://prices.test/simple?api_key=s3cret")?,
                "https://prices.test/history?date={date}&api_key=s3cret".to_owned(),
            )?,
            bearer_token_path: None,
            bearer_token: None,
        };
        let capture = LogCapture::install_for_target("zinder::compat::cipherscan");

        log_adapter_started(&cipherscan_config);

        let events = capture.events();
        let started = events
            .iter()
            .find(|event| event.field("event") == Some("cipherscan_adapter_started"))
            .ok_or("the started event must be logged")?;
        for (field, logged) in &started.fields {
            assert!(
                !logged.contains("hunter2") && !logged.contains("s3cret"),
                "{field} carries a credential: {logged}"
            );
        }
        assert!(
            started
                .field("explorer_query_endpoint")
                .is_some_and(|endpoint| endpoint.contains("127.0.0.1:9068")),
            "{started:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_drains_readiness_before_server_shutdown() {
        let readiness = Readiness::new(ReadinessState::ready(None));
        let composed = ComposedReadiness::new(readiness.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(None));
        let cancel = CancellationToken::new();
        cancel.cancel();

        drain_readiness_on_cancel(cancel, composed.clone()).await;
        // A late hold report from the WalletQuery follower keeps the drain.
        composed.publish_writer_upgrade_park(None);

        let report = readiness.report();
        assert_eq!(report.cause, ReadinessCause::ShuttingDown);
        assert!(!report.is_ready);
    }
}
