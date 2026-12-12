//! Operational HTTP endpoints shared by services.

use std::{
    net::SocketAddr,
    sync::{Arc, OnceLock},
};

use axum::{
    Json, Router,
    http::StatusCode,
    response::{IntoResponse as _, Response},
    routing::get,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::{
    net::TcpListener,
    task::{AbortHandle, JoinHandle},
};
use tokio_util::sync::CancellationToken;

use crate::{
    BUILD_GIT_COMMIT, HttpListenerLimits, MetricsHandle, MetricsInstallError, Readiness,
    install_metrics_recorder, sections::RuntimeService, serve_http,
};

/// The operational routes are body-less `GET`s, so a small cap is ample.
const OPS_MAX_REQUEST_BODY_BYTES: usize = 4 * 1024;

/// A handful of scrapers and probes use the operational endpoint. The small
/// cap keeps it from competing with the gRPC listener and the stores for
/// file descriptors.
const OPS_MAX_CONNECTIONS: usize = 64;

/// Service identity surfaced by `/metrics` for build-time labeling.
#[derive(Clone, Debug)]
pub struct OpsServer {
    /// Service name (`zinder-ingest`, `zinder-query`, ...).
    pub service_name: &'static str,
    /// Service version, typically `env!("CARGO_PKG_VERSION")`.
    pub service_version: &'static str,
    /// Network this binary is operating on.
    pub network_name: &'static str,
    /// Immutable capability snapshot shared with the serving boundary.
    ///
    /// Surfaced verbatim through the `/healthz` JSON for discoverability so
    /// dashboards and `curl` probes can branch without a gRPC round trip.
    /// A runtime that opens operations before storage can supply an empty
    /// list and publish the snapshot once through
    /// [`OpsEndpointHandle::publish_startup_capabilities`]. Each
    /// capability string must come from
    /// `zinder_proto::capabilities`.
    pub advertised_capabilities: Arc<[&'static str]>,
}

/// Error returned by the operational HTTP server.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum OpsServerError {
    /// Failed to bind the operational listen address.
    #[error("failed to bind operational endpoint at {listen_addr}: {source}")]
    Bind {
        /// Address that failed to bind.
        listen_addr: SocketAddr,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },

    /// Underlying axum/hyper transport failed.
    #[error("operational endpoint server failed: {source}")]
    Transport {
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },

    /// Failed to install the metrics recorder used by `/metrics`.
    #[error(transparent)]
    Metrics(#[from] MetricsInstallError),

    /// The server exited before the runtime could finish admission.
    #[error("operations endpoint stopped during startup")]
    StoppedDuringStartup,

    /// The spawned operational endpoint task could not be joined.
    #[error("operational endpoint task failed: {source}")]
    TaskJoin {
        /// Underlying task failure.
        #[source]
        source: tokio::task::JoinError,
    },
}

/// Handle for a spawned operational HTTP server.
///
/// Use [`OpsEndpointHandle::wait`] to supervise unexpected exit or
/// [`OpsEndpointHandle::shutdown`] for graceful shutdown.
/// Dropping the handle requests cancellation so later startup failures cannot
/// orphan the endpoint, but only `wait` or `shutdown` can report task errors.
pub struct OpsEndpointHandle {
    capabilities: Arc<OnceLock<Vec<String>>>,
    cancel: CancellationToken,
    join: Option<JoinHandle<Result<(), OpsServerError>>>,
}

impl OpsEndpointHandle {
    /// Publishes the immutable health-check capabilities after storage admission.
    /// A snapshot supplied when binding the endpoint takes precedence.
    pub fn publish_startup_capabilities(&self, capabilities: &[&'static str]) {
        self.capabilities
            .get_or_init(|| capabilities.iter().map(|name| (*name).to_owned()).collect());
    }

    /// Watches the optional endpoint while a reader waits for store admission.
    ///
    /// Select this alongside startup and shutdown. Without an endpoint this
    /// stays pending. Any server exit during admission fails startup.
    pub async fn startup_failure(endpoint: Option<&mut Self>) -> OpsServerError {
        let Some(endpoint) = endpoint else {
            return std::future::pending().await;
        };
        match endpoint.wait().await {
            Ok(()) => OpsServerError::StoppedDuringStartup,
            Err(error) => error,
        }
    }

    /// Waits for the operational server task to exit.
    ///
    /// This method is cancellation-safe. A caller may select on it alongside
    /// another server future and still call [`Self::shutdown`] if the other
    /// future completes first.
    pub async fn wait(&mut self) -> Result<(), OpsServerError> {
        let Some(join) = self.join.as_mut() else {
            return Ok(());
        };
        let joined = join.await;
        self.join = None;
        joined.map_err(|source| OpsServerError::TaskJoin { source })?
    }

    /// Cancels the operational server and awaits its task to completion.
    pub async fn shutdown(mut self) -> Result<(), OpsServerError> {
        self.cancel.cancel();
        self.wait().await
    }

    /// A handle that tells whether the operational server's task has ended,
    /// or `None` once [`Self::wait`] has observed it end.
    pub(crate) fn server_task(&self) -> Option<AbortHandle> {
        self.join.as_ref().map(JoinHandle::abort_handle)
    }

    /// A handle for `join`, a task that stands in for the operational server
    /// and stops once `cancel` is cancelled.
    #[cfg(test)]
    pub(crate) fn for_task(
        cancel: CancellationToken,
        join: JoinHandle<Result<(), OpsServerError>>,
    ) -> Self {
        Self {
            cancel,
            join: Some(join),
            capabilities: Arc::default(),
        }
    }
}

impl Drop for OpsEndpointHandle {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Spawns the operational HTTP server for a known runtime service when
/// `listen_addr` is populated.
///
/// Returns `Ok(None)` when the operator opted out (empty string in
/// `ops.listen_addr` resolves to `None` before this function is called).
/// Otherwise binds the endpoint and returns the spawned handle, identical to
/// [`spawn_ops_endpoint`] but with `service_name` filled in from the
/// [`RuntimeService`] table so each binary cannot drift its own label.
#[must_use = "drop the returned handle only on graceful shutdown"]
#[allow(
    clippy::too_many_arguments,
    reason = "runtime service, listen address, version, network, readiness, and capability snapshot are all binding-time inputs; bundling them into a struct would only push the field count one layer out"
)]
pub async fn spawn_ops_endpoint_for(
    service: RuntimeService,
    listen_addr: Option<SocketAddr>,
    service_version: &'static str,
    network_name: &'static str,
    readiness: Readiness,
    advertised_capabilities: Arc<[&'static str]>,
) -> Result<Option<OpsEndpointHandle>, OpsServerError> {
    let Some(listen_addr) = listen_addr else {
        return Ok(None);
    };
    spawn_ops_endpoint(
        listen_addr,
        OpsServer {
            service_name: service.binary_name(),
            service_version,
            network_name,
            advertised_capabilities,
        },
        readiness,
    )
    .await
    .map(Some)
}

/// Binds and spawns the operational HTTP server on a tokio task.
///
/// The returned handle proves that the listen address was reserved and the
/// process-wide metrics recorder was installed successfully. Use this from
/// binary `main` paths; for tests that need direct access to the future, call
/// [`serve_ops_endpoint`] instead.
#[must_use = "the returned handle owns the spawned task; drop only on graceful shutdown"]
pub async fn spawn_ops_endpoint(
    listen_addr: SocketAddr,
    server: OpsServer,
    readiness: Readiness,
) -> Result<OpsEndpointHandle, OpsServerError> {
    let listener = bind_ops_listener(listen_addr).await?;
    let metrics = install_metrics_recorder(&server)?;
    let cancel = CancellationToken::new();
    let capabilities = Arc::default();
    let app = build_router(&server, readiness, metrics, Arc::clone(&capabilities));
    let join = tokio::spawn(serve_ops_endpoint_on_listener(
        listener,
        app,
        cancel.clone(),
    ));

    Ok(OpsEndpointHandle {
        capabilities,
        cancel,
        join: Some(join),
    })
}

/// Serves `/healthz`, `/readyz`, `/status`, and `/metrics` until `cancel` fires.
///
/// `readiness` is shared with the runtime so updates are visible to HTTP
/// handlers without copying.
pub async fn serve_ops_endpoint(
    listen_addr: SocketAddr,
    server: OpsServer,
    readiness: Readiness,
    cancel: CancellationToken,
) -> Result<(), OpsServerError> {
    let listener = bind_ops_listener(listen_addr).await?;
    let metrics = install_metrics_recorder(&server)?;
    let app = build_router(&server, readiness, metrics, Arc::default());
    serve_ops_endpoint_on_listener(listener, app, cancel).await
}

async fn bind_ops_listener(listen_addr: SocketAddr) -> Result<TcpListener, OpsServerError> {
    TcpListener::bind(listen_addr)
        .await
        .map_err(|source| OpsServerError::Bind {
            listen_addr,
            source,
        })
}

async fn serve_ops_endpoint_on_listener(
    listener: TcpListener,
    app: Router,
    cancel: CancellationToken,
) -> Result<(), OpsServerError> {
    let listen_addr = listener.local_addr().map_or_else(
        |error| format!("unknown ({error})"),
        |listen_addr| listen_addr.to_string(),
    );

    tracing::info!(
        target: "zinder::runtime",
        event = "ops_endpoint_started",
        listen_addr = %listen_addr,
        "operational endpoint started"
    );

    let limits = HttpListenerLimits {
        max_request_body_bytes: OPS_MAX_REQUEST_BODY_BYTES,
        max_connections: OPS_MAX_CONNECTIONS,
        ..HttpListenerLimits::default()
    };
    let serve_result = serve_http(listener, app, limits, cancel.cancelled_owned()).await;

    tracing::info!(
        target: "zinder::runtime",
        event = "ops_endpoint_stopped",
        "operational endpoint stopped"
    );

    serve_result.map_err(|source| OpsServerError::Transport { source })
}

fn build_router(
    server: &OpsServer,
    readiness: Readiness,
    metrics: MetricsHandle,
    capabilities: Arc<OnceLock<Vec<String>>>,
) -> Router {
    let metrics_state = MetricsState {
        service_name: server.service_name,
        service_version: server.service_version,
        build_git_commit: BUILD_GIT_COMMIT,
        network_name: server.network_name,
        readiness: readiness.clone(),
        metrics,
    };
    let status = PublicStatus::new(readiness.clone(), server.clone());
    let service = server.service_name;
    let healthz_readiness = readiness.clone();
    let healthz_body = HealthzBody {
        status: "alive",
        reason: None,
        service: server.service_name,
        version: server.service_version,
        git_commit: BUILD_GIT_COMMIT,
        network: server.network_name,
        capabilities: Vec::new(),
    };
    if !server.advertised_capabilities.is_empty() {
        let _ = capabilities.set(
            server
                .advertised_capabilities
                .iter()
                .map(|name| (*name).to_owned())
                .collect(),
        );
    }

    Router::new()
        .route(
            "/healthz",
            get(move || {
                let mut body = healthz_body.clone();
                body.reason = storage_reason(service, &healthz_readiness.report().cause);
                body.capabilities = capabilities.get().cloned().unwrap_or_default();
                async move { (StatusCode::OK, Json(body)) }
            }),
        )
        .route(
            "/readyz",
            get(move || {
                let readiness = readiness.clone();
                async move { readyz_handler(service, &readiness) }
            }),
        )
        .route(
            "/status",
            get(move || {
                let response = status.response();
                async move { response }
            }),
        )
        .route(
            "/metrics",
            get(move || {
                let metrics_state = metrics_state.clone();
                async move { metrics_handler(&metrics_state) }
            }),
        )
}

/// The `GET /status` summary of one runtime, which its operational endpoint
/// serves and which a public gRPC listener can also serve
/// ([`crate::PublicGrpcServer::with_public_status`]).
#[derive(Clone, Debug)]
pub struct PublicStatus {
    readiness: Readiness,
    server: OpsServer,
}

impl PublicStatus {
    /// The status of the runtime that `server` identifies, as `readiness`
    /// reports it.
    #[must_use]
    pub const fn new(readiness: Readiness, server: OpsServer) -> Self {
        Self { readiness, server }
    }

    /// The JSON response, HTTP 200 whether or not the runtime is ready.
    pub(crate) fn response(&self) -> Response {
        Json(self.readiness.ops_status(&self.server)).into_response()
    }
}

/// Public operational status shared by standalone roles and the supervisor.
///
/// Identity and cause strings come from compiled role, build, network, and
/// readiness labels. The schema carries only those labels and numeric chain
/// observations, so callers must never substitute raw diagnostics.
#[derive(Debug, Serialize)]
pub struct OpsStatus {
    /// Whether the process is admitting traffic, as `ready` or `not_ready`.
    pub status: &'static str,
    /// Role or supervisor label.
    pub service: &'static str,
    /// Release version.
    pub version: &'static str,
    /// Build commit.
    pub git_commit: &'static str,
    /// Canonical network name.
    pub network: &'static str,
    /// Closed readiness cause or supervisor startup-stage label.
    pub cause: &'static str,
    /// Supervisor execution mode, when supervising a preset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<&'static str>,
    /// Supervisor preset, when supervising a preset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preset: Option<&'static str>,
    /// Public chain observations, omitted until a serving reader publishes an epoch.
    #[serde(flatten)]
    pub served_chain: ServedChainStatus,
}

/// Heights and age from one published serving epoch.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct ServedChainStatus {
    /// Height of the last visible block in the served epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub served_visible_tip_height: Option<u32>,
    /// Height of the last settled block in the served epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub served_settled_tip_height: Option<u32>,
    /// Seconds since the writer committed the served epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub served_epoch_age_seconds: Option<u64>,
}

#[derive(Clone)]
struct MetricsState {
    service_name: &'static str,
    service_version: &'static str,
    build_git_commit: &'static str,
    network_name: &'static str,
    readiness: Readiness,
    metrics: MetricsHandle,
}

#[derive(Clone, Serialize)]
struct HealthzBody {
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
    service: &'static str,
    version: &'static str,
    git_commit: &'static str,
    network: &'static str,
    capabilities: Vec<String>,
}

#[derive(Serialize)]
struct ReadinessResponseBody {
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    phase: Option<crate::IngestPhase>,
    cause: crate::ReadinessCause,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_height: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_height: Option<u32>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    materialized_view_identities: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    served_epoch_age_seconds: Option<u64>,
    // Serialized after `cause`, so a shell parser that takes the first
    // `"cause":` key of the body reads the runtime's own cause.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    degraded: Vec<crate::ReadinessDependency>,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_node: Option<crate::ActiveNodeEndpoint>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::readiness::serialize_upgrade_hold"
    )]
    upgrade_hold: Option<zinder_proto::v1::ops::UpgradeNotDecodableDetail>,
}

fn storage_reason(service: &str, cause: &crate::ReadinessCause) -> Option<&'static str> {
    if service == RuntimeService::Materializer.binary_name()
        && *cause == crate::ReadinessCause::StorageUnavailable
    {
        return Some(zinder_proto::v1::ops::ErrorReason::StorageUnavailable.as_str_name());
    }
    cause
        .store_admission_reason()
        .map(|reason| reason.as_str_name())
}

fn readyz_handler(
    service: &str,
    readiness: &Readiness,
) -> (StatusCode, Json<ReadinessResponseBody>) {
    let report = readiness.report();
    let status_code = if report.is_ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let body = ReadinessResponseBody {
        status: if report.is_ready {
            "ready"
        } else {
            "not_ready"
        },
        reason: storage_reason(service, &report.cause),
        phase: report.phase,
        cause: report.cause,
        current_height: report.current_height,
        target_height: report.target_height,
        materialized_view_identities: report.materialized_view_identities,
        served_epoch_age_seconds: report.served_epoch_age_seconds,
        degraded: report.degraded,
        active_node: report.active_node,
        upgrade_hold: report.upgrade_hold,
    };

    (status_code, Json(body))
}

fn metrics_handler(state: &MetricsState) -> (StatusCode, String) {
    metrics::gauge!(
        "zinder_build_info",
        "service" => state.service_name,
        "version" => state.service_version,
        "git_commit" => state.build_git_commit,
        "network" => state.network_name
    )
    .set(1.0);
    record_readiness_metrics(state);
    (StatusCode::OK, state.metrics.render())
}

fn record_readiness_metrics(state: &MetricsState) {
    let report = state.readiness.report();
    for materialized_view_identity in &report.materialized_view_identities {
        metrics::gauge!(
            "zinder_materialized_view_identity_info",
            "service" => state.service_name,
            "network" => state.network_name,
            "identity" => materialized_view_identity.clone(),
        )
        .set(1.0);
    }
    let active_cause = report.cause.metric_label();
    for cause in crate::ReadinessCause::ALL_METRIC_LABELS {
        metrics::gauge!(
            "zinder_readiness_state",
            "service" => state.service_name,
            "network" => state.network_name,
            "cause" => *cause
        )
        .set(if *cause == active_cause { 1.0 } else { 0.0 });
    }

    for dependency in state.readiness.dependencies() {
        let dependency_cause = dependency.cause.metric_label();
        for cause in crate::ReadinessCause::ALL_METRIC_LABELS {
            metrics::gauge!(
                "zinder_readiness_dependency_state",
                "service" => state.service_name,
                "network" => state.network_name,
                "input" => dependency.input.wire_label(),
                "cause" => *cause
            )
            .set(if *cause == dependency_cause { 1.0 } else { 0.0 });
        }
    }
    if let Some(served_epoch_age_seconds) = report.served_epoch_age_seconds {
        metrics::gauge!(
            "zinder_readiness_served_epoch_age_seconds",
            "service" => state.service_name,
            "network" => state.network_name
        )
        .set(u64_to_f64(served_epoch_age_seconds));
    }

    let active_failure_class = report.cause.node_failure_class_label();
    for class_label in zinder_source::SourceFailureClass::ALL_LABELS {
        metrics::gauge!(
            "zinder_readiness_node_failure_class",
            "service" => state.service_name,
            "network" => state.network_name,
            "class" => *class_label
        )
        .set(if Some(*class_label) == active_failure_class {
            1.0
        } else {
            0.0
        });
    }

    metrics::gauge!(
        "zinder_readiness_sync_lag_blocks",
        "service" => state.service_name,
        "network" => state.network_name
    )
    .set(readiness_sync_lag_blocks(&report.cause));

    metrics::gauge!(
        "zinder_readiness_upgrade_not_decodable_height",
        "service" => state.service_name,
        "network" => state.network_name
    )
    .set(
        report
            .upgrade_hold
            .map_or(0.0, |hold| f64::from(hold.height)),
    );

    metrics::gauge!(
        "zinder_readiness_replica_lag_chain_epochs",
        "service" => state.service_name,
        "network" => state.network_name
    )
    .set(readiness_replica_lag_chain_epochs(&report.cause));
}

fn readiness_sync_lag_blocks(cause: &crate::ReadinessCause) -> f64 {
    match cause {
        crate::ReadinessCause::Syncing {
            lag_blocks: Some(lag_blocks),
            ..
        } => u64_to_f64(*lag_blocks),
        crate::ReadinessCause::Starting
        | crate::ReadinessCause::Syncing {
            lag_blocks: None, ..
        }
        | crate::ReadinessCause::Ready
        | crate::ReadinessCause::NodeUnavailable(_)
        | crate::ReadinessCause::NodeCapabilityMissing { .. }
        | crate::ReadinessCause::StorageUnavailable
        | crate::ReadinessCause::SchemaMismatch
        | crate::ReadinessCause::MigrationRequired
        | crate::ReadinessCause::RebuildRequired
        | crate::ReadinessCause::StoreNewerThanBinary
        | crate::ReadinessCause::MigrationInProgress
        | crate::ReadinessCause::MaterializedViewRebuilding { .. }
        | crate::ReadinessCause::ReorgWindowExceeded { .. }
        | crate::ReadinessCause::WalletTransitionLimitExceeded { .. }
        | crate::ReadinessCause::ReplicaLagging { .. }
        | crate::ReadinessCause::ServingPairStale { .. }
        | crate::ReadinessCause::WriterStatusUnavailable
        | crate::ReadinessCause::IngestControlUnavailable
        | crate::ReadinessCause::CanonicalTipUnconfirmed
        | crate::ReadinessCause::CursorAtRisk { .. }
        | crate::ReadinessCause::CanonicalStoreDamaged { .. }
        | crate::ReadinessCause::NodeRetainedHistoryInsufficient { .. }
        | crate::ReadinessCause::UpgradeNotDecodable { .. }
        | crate::ReadinessCause::ShuttingDown
        | crate::ReadinessCause::UpstreamNotReady(_) => 0.0,
    }
}

fn readiness_replica_lag_chain_epochs(cause: &crate::ReadinessCause) -> f64 {
    match cause {
        crate::ReadinessCause::ReplicaLagging { lag_chain_epochs }
        | crate::ReadinessCause::ServingPairStale {
            lag_chain_epochs, ..
        } => u64_to_f64(*lag_chain_epochs),
        crate::ReadinessCause::Starting
        | crate::ReadinessCause::Syncing { .. }
        | crate::ReadinessCause::Ready
        | crate::ReadinessCause::NodeUnavailable(_)
        | crate::ReadinessCause::NodeCapabilityMissing { .. }
        | crate::ReadinessCause::StorageUnavailable
        | crate::ReadinessCause::SchemaMismatch
        | crate::ReadinessCause::MigrationRequired
        | crate::ReadinessCause::RebuildRequired
        | crate::ReadinessCause::StoreNewerThanBinary
        | crate::ReadinessCause::MigrationInProgress
        | crate::ReadinessCause::MaterializedViewRebuilding { .. }
        | crate::ReadinessCause::ReorgWindowExceeded { .. }
        | crate::ReadinessCause::WalletTransitionLimitExceeded { .. }
        | crate::ReadinessCause::WriterStatusUnavailable
        | crate::ReadinessCause::IngestControlUnavailable
        | crate::ReadinessCause::CanonicalTipUnconfirmed
        | crate::ReadinessCause::CursorAtRisk { .. }
        | crate::ReadinessCause::CanonicalStoreDamaged { .. }
        | crate::ReadinessCause::NodeRetainedHistoryInsufficient { .. }
        | crate::ReadinessCause::UpgradeNotDecodable { .. }
        | crate::ReadinessCause::ShuttingDown
        | crate::ReadinessCause::UpstreamNotReady(_) => 0.0,
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Prometheus gauges use f64 samples; readiness lag is diagnostic"
)]
fn u64_to_f64(sample: u64) -> f64 {
    sample as f64
}

#[cfg(test)]
mod tests {
    use super::{OpsEndpointHandle, OpsServerError, readyz_handler};
    use crate::{ActiveNodeEndpoint, Readiness, ReadinessState};
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn readyz_names_the_active_node_only_once_it_is_set() -> Result<(), serde_json::Error> {
        let readiness = Readiness::new(ReadinessState::ready(Some(7)));
        let (_, single_endpoint) = readyz_handler("zinder-test", &readiness);
        let single_endpoint = serde_json::to_value(&single_endpoint.0)?;
        assert!(single_endpoint.get("active_node").is_none());

        readiness.set_active_node(Some(ActiveNodeEndpoint { position: 1 }));
        let (_, with_fallbacks) = readyz_handler("zinder-test", &readiness);
        let with_fallbacks = serde_json::to_value(&with_fallbacks.0)?;
        assert_eq!(
            with_fallbacks["active_node"],
            serde_json::json!({ "position": 1 })
        );
        Ok(())
    }

    #[tokio::test]
    async fn admission_fails_if_the_ops_task_exits_successfully() {
        let mut handle =
            OpsEndpointHandle::for_task(CancellationToken::new(), tokio::spawn(async { Ok(()) }));
        assert!(matches!(
            OpsEndpointHandle::startup_failure(Some(&mut handle)).await,
            OpsServerError::StoppedDuringStartup
        ));
    }

    #[tokio::test]
    async fn wait_surfaces_unexpected_server_exit() -> Result<(), Box<dyn std::error::Error>> {
        let join = tokio::spawn(async {
            Err(OpsServerError::Transport {
                source: std::io::Error::other("synthetic server failure"),
            })
        });
        let mut handle = OpsEndpointHandle {
            cancel: CancellationToken::new(),
            join: Some(join),
            capabilities: Arc::default(),
        };

        let error = handle
            .wait()
            .await
            .err()
            .ok_or("unexpected server exit must be observable")?;

        assert!(matches!(error, OpsServerError::Transport { .. }));
        Ok(())
    }

    #[tokio::test]
    async fn wait_surfaces_task_join_failure_once() -> Result<(), Box<dyn std::error::Error>> {
        let join = tokio::spawn(std::future::pending::<Result<(), OpsServerError>>());
        join.abort();
        let mut handle = OpsEndpointHandle {
            cancel: CancellationToken::new(),
            join: Some(join),
            capabilities: Arc::default(),
        };

        let error = handle
            .wait()
            .await
            .err()
            .ok_or("task join failure must be observable")?;

        assert!(matches!(
            error,
            OpsServerError::TaskJoin { source } if source.is_cancelled()
        ));
        assert!(handle.wait().await.is_ok());
        Ok(())
    }

    #[tokio::test]
    async fn dropping_handle_requests_server_cancellation() -> Result<(), Box<dyn std::error::Error>>
    {
        let cancel = CancellationToken::new();
        let cancel_for_task = cancel.clone();
        let (stopped_tx, stopped_rx) = tokio::sync::oneshot::channel();
        let join = tokio::spawn(async move {
            cancel_for_task.cancelled().await;
            let _ = stopped_tx.send(());
            Ok(())
        });
        let handle = OpsEndpointHandle {
            cancel,
            join: Some(join),
            capabilities: Arc::default(),
        };

        drop(handle);

        tokio::time::timeout(std::time::Duration::from_secs(1), stopped_rx).await??;
        Ok(())
    }
}
