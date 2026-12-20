//! T=0 operational HTTP server (`/healthz`, `/readyz`, `/metrics`) for `zinder`.

use std::{
    collections::{BTreeSet, HashSet},
    fmt::Write as _,
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use axum::{Json, Router, body::Bytes, extract::State, http::StatusCode, routing::get};
use http_body_util::{BodyExt, Empty, LengthLimitError, Limited};
use hyper::Request;
use hyper_util::rt::TokioIo;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use zinder_runtime::{
    BUILD_GIT_COMMIT, HttpListenerLimits, MetricsHandle, MetricsInstallError, OpsServer, OpsStatus,
    ServedChainStatus, install_metrics_recorder, serve_http,
};
use zinder_segments::SETTLED_SHIELDED_SEGMENT_MAGIC;
use zinder_store::CANONICAL_STORE_SCHEMA_VERSION;
use zinder_wallet_rocksdb::WALLET_ROCKSDB_SCHEMA_VERSION;

use crate::{cli::BUILD_GIT_SHA, roles::ServiceRole};

const SHIELDED_SEGMENT_MAGIC_LABEL: &str = match std::str::from_utf8(SETTLED_SHIELDED_SEGMENT_MAGIC)
{
    Ok(magic) => magic,
    Err(_) => "invalid",
};

const OPS_MAX_REQUEST_BODY_BYTES: usize = 4 * 1024;
const OPS_MAX_CONNECTIONS: usize = 64;
const CHILD_SCRAPE_TIMEOUT: Duration = Duration::from_millis(750);
const MAX_CHILD_READYZ_BODY_BYTES: usize = 64 * 1024;
const MAX_CHILD_HEALTHZ_BODY_BYTES: usize = 64 * 1024;
const MAX_CHILD_STATUS_BODY_BYTES: usize = 256 * 1024;
const MAX_CHILD_METRICS_BODY_BYTES: usize = 16 * 1024 * 1024;
const MAX_CHILD_DEFAULT_BODY_BYTES: usize = 256 * 1024;

/// High-level startup and readiness stage reported by the supervisor `/readyz` endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StartupStage {
    /// Initializing canonical primary storage and catching up tip ingestion.
    BootstrappingCanonical,
    /// Catching up wallet projection from the canonical store.
    CatchingUpWalletProjection,
    /// Waiting for public serving listeners to transition ready.
    WaitingForServingListeners,
    /// All required roles are healthy and serving.
    Ready,
    /// Draining supervised child processes on shutdown.
    ShuttingDown,
    /// A supervised role failed unexpectedly.
    Failed,
}

impl StartupStage {
    /// Returns the `snake_case` wire string for this stage.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BootstrappingCanonical => "bootstrapping_canonical",
            Self::CatchingUpWalletProjection => "catching_up_wallet_projection",
            Self::WaitingForServingListeners => "waiting_for_serving_listeners",
            Self::Ready => "ready",
            Self::ShuttingDown => "shutting_down",
            Self::Failed => "failed",
        }
    }
}

/// Live snapshot of one supervised child role tracked by the operational server.
#[derive(Clone, Debug, Serialize)]
pub struct RoleOpsSnapshot {
    /// Role name (`ingest`, `projector`, `query`, etc.).
    pub role: &'static str,
    /// Whether this role must report ready before `/readyz` returns HTTP 200.
    pub required: bool,
    /// Current lifecycle state (`starting`, `ready`, `not_ready`,
    /// `restarting`, `exited`, or `stopped`).
    pub state: String,
    /// Whether `/readyz` on this role returned HTTP 200 on the latest poll.
    pub ready: bool,
    /// Readiness cause the child role reported, as it serialized it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<serde_json::Value>,
    /// Optional startup phase reported by the child role.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    /// Current chain height reported by the child role.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_height: Option<u32>,
    /// Target chain height reported by the child role.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_height: Option<u32>,
    /// Diagnostic detail when exited or unavailable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// How many times the supervisor has restarted the role.
    pub restarts: u32,
    /// The restart, counted within the current run of failures, that the
    /// supervisor makes next while the role is `restarting`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restart_attempt: Option<u32>,
    /// How the role last stopped, kept after the supervisor restarts it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_exit: Option<String>,
    #[serde(skip)]
    pub(crate) last_exit_code: Option<i32>,
    #[serde(skip)]
    pub(crate) ops_addr: Option<SocketAddr>,
    #[serde(skip)]
    pub(crate) role_kind: ServiceRole,
    #[serde(skip)]
    pub(crate) capabilities: Vec<String>,
    #[serde(skip)]
    pub(crate) capabilities_loaded: bool,
    #[serde(skip)]
    pub(crate) served_chain: Option<ServedChainStatus>,
}

impl RoleOpsSnapshot {
    /// Creates an initial `starting` snapshot for a role.
    #[must_use]
    pub fn starting(role: ServiceRole, required: bool, ops_addr: Option<SocketAddr>) -> Self {
        Self {
            role: role.label(),
            required,
            state: "starting".to_owned(),
            ready: false,
            cause: None,
            phase: None,
            current_height: None,
            target_height: None,
            detail: None,
            restarts: 0,
            restart_attempt: None,
            last_exit: None,
            last_exit_code: None,
            ops_addr,
            role_kind: role,
            capabilities: Vec::new(),
            capabilities_loaded: false,
            served_chain: None,
        }
    }
}

/// Shared operational state updated by the supervisor and served over HTTP.
#[derive(Clone, Debug)]
pub struct SharedOpsState {
    inner: Arc<RwLock<OpsStateInner>>,
}

#[derive(Debug)]
struct OpsStateInner {
    mode: &'static str,
    preset: &'static str,
    network_name: &'static str,
    stage: StartupStage,
    roles: Vec<RoleOpsSnapshot>,
}

impl OpsStateInner {
    fn readiness_status(&self) -> &'static str {
        if self.stage == StartupStage::Ready
            && !self.roles.is_empty()
            && self
                .roles
                .iter()
                .all(|snapshot| !snapshot.required || snapshot.ready)
        {
            "ready"
        } else {
            "not_ready"
        }
    }
}

impl SharedOpsState {
    /// Constructs initial operational state prior to launching child roles.
    #[must_use]
    pub fn new(
        mode: &'static str,
        preset: &'static str,
        network_name: &'static str,
        roles: Vec<RoleOpsSnapshot>,
    ) -> Self {
        Self {
            inner: Arc::new(RwLock::new(OpsStateInner {
                mode,
                preset,
                network_name,
                stage: StartupStage::BootstrappingCanonical,
                roles,
            })),
        }
    }

    /// Replaces the tracked startup stage and role snapshots.
    pub fn update(&self, stage: StartupStage, roles: Vec<RoleOpsSnapshot>) {
        let mut guard = self.inner.write();
        guard.stage = stage;
        guard.roles = roles;
    }

    /// Updates only the startup stage while preserving existing role snapshots.
    pub fn set_stage(&self, stage: StartupStage) {
        self.inner.write().stage = stage;
    }

    /// Snapshots all child internal operational addresses currently alive.
    #[must_use]
    pub fn scrape_targets(&self) -> Vec<(ServiceRole, SocketAddr)> {
        let guard = self.inner.read();
        guard
            .roles
            .iter()
            .filter_map(|snapshot| {
                matches!(snapshot.state.as_str(), "starting" | "ready" | "not_ready")
                    .then_some(snapshot.ops_addr.map(|addr| (snapshot.role_kind, addr)))
                    .flatten()
            })
            .collect()
    }

    fn network_name(&self) -> &'static str {
        self.inner.read().network_name
    }

    fn mode(&self) -> &'static str {
        self.inner.read().mode
    }

    fn preset(&self) -> &'static str {
        self.inner.read().preset
    }

    fn capabilities_snapshot(&self) -> Vec<String> {
        let guard = self.inner.read();
        let mut unique = BTreeSet::new();
        for snapshot in &guard.roles {
            for capability in &snapshot.capabilities {
                unique.insert(capability.clone());
            }
        }
        drop(guard);
        unique.into_iter().collect()
    }

    fn public_status(&self) -> OpsStatus {
        let guard = self.inner.read();
        // The role table's order decides which reader's chain the
        // supervisor reports when several report one.
        let served_chain = ServiceRole::ALL
            .iter()
            .filter(|role| role.definition().reports_served_chain)
            .find_map(|role| {
                guard
                    .roles
                    .iter()
                    .find(|snapshot| snapshot.role_kind == *role)?
                    .served_chain
            });
        OpsStatus {
            status: guard.readiness_status(),
            service: "zinder",
            version: env!("CARGO_PKG_VERSION"),
            git_commit: BUILD_GIT_COMMIT,
            network: guard.network_name,
            cause: guard.stage.as_str(),
            mode: Some(guard.mode),
            preset: Some(guard.preset),
            served_chain: served_chain.unwrap_or_default(),
        }
    }

    fn ready_summary(&self) -> ReadyzResponseBody {
        let guard = self.inner.read();
        let current_height = guard
            .roles
            .iter()
            .filter(|snapshot| snapshot.required)
            .filter_map(|snapshot| snapshot.current_height)
            .min();
        let target_height = guard
            .roles
            .iter()
            .filter(|snapshot| snapshot.required)
            .filter_map(|snapshot| snapshot.target_height)
            .max();
        ReadyzResponseBody {
            status: guard.readiness_status(),
            mode: guard.mode,
            preset: guard.preset,
            network: guard.network_name,
            phase: guard.stage,
            current_height,
            target_height,
            roles: guard.roles.clone(),
        }
    }
}

/// Errors returned while binding or serving the supervisor operational endpoint.
#[derive(Debug, Error)]
pub enum SupervisorOpsError {
    /// Failed to bind the operational socket address.
    #[error("failed to bind operational endpoint at {listen_addr}: {source}")]
    Bind {
        /// Requested bind address.
        listen_addr: SocketAddr,
        /// Underlying OS bind error.
        #[source]
        source: std::io::Error,
    },
    /// Failed to install the process-wide metrics recorder.
    #[error(transparent)]
    Metrics(#[from] MetricsInstallError),
    /// HTTP listener serving failed.
    #[error("operational endpoint HTTP server failed: {source}")]
    Transport {
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
}

/// Owned handle to the running T=0 supervisor operational HTTP server.
pub struct SupervisorOpsHandle {
    local_addr: Result<SocketAddr, std::io::ErrorKind>,
    cancel: CancellationToken,
    join: Option<JoinHandle<Result<(), SupervisorOpsError>>>,
}

impl SupervisorOpsHandle {
    /// Returns the bound address, including the port assigned when binding to port zero.
    ///
    /// # Errors
    ///
    /// Returns the OS error kind if the address lookup failed at startup.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.local_addr.map_err(Into::into)
    }

    /// Requests shutdown of the operational HTTP server and awaits exit.
    pub async fn shutdown(mut self) -> Result<(), SupervisorOpsError> {
        self.cancel.cancel();
        if let Some(join) = self.join.take()
            && let Ok(outcome) = join.await
        {
            return outcome;
        }
        Ok(())
    }
}

impl Drop for SupervisorOpsHandle {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[derive(Clone, Serialize)]
struct HealthzBody {
    status: &'static str,
    service: &'static str,
    mode: &'static str,
    preset: &'static str,
    version: &'static str,
    git_commit: &'static str,
    network: &'static str,
    capabilities: Vec<String>,
}

#[derive(Serialize)]
struct ReadyzResponseBody {
    status: &'static str,
    mode: &'static str,
    preset: &'static str,
    network: &'static str,
    phase: StartupStage,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_height: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_height: Option<u32>,
    roles: Vec<RoleOpsSnapshot>,
}

#[derive(Clone)]
struct SupervisorHttpState {
    healthz: HealthzBody,
    shared: SharedOpsState,
    metrics: MetricsHandle,
}

/// Child `/readyz` response payload fields extracted by supervisor polling.
#[derive(Debug, Default, Deserialize)]
pub struct ChildReadyzPayload {
    /// Child readiness string (`ready` / `not_ready`).
    pub status: Option<String>,
    /// Child readiness cause as the child serialized its
    /// `zinder_runtime::ReadinessCause`: a label, or an object whose one key
    /// names the cause and whose value carries its detail.
    pub cause: Option<serde_json::Value>,
    /// Child startup phase label.
    pub phase: Option<String>,
    /// Current synced chain height.
    pub current_height: Option<u32>,
    /// Target upstream height.
    pub target_height: Option<u32>,
}

/// Binds the supervisor’s operational HTTP listener at startup.
///
/// When binding to port zero, read the assigned address from
/// [`SupervisorOpsHandle::local_addr`].
pub async fn spawn_supervisor_ops(
    listen_addr: SocketAddr,
    shared: SharedOpsState,
) -> Result<SupervisorOpsHandle, SupervisorOpsError> {
    let listener =
        TcpListener::bind(listen_addr)
            .await
            .map_err(|source| SupervisorOpsError::Bind {
                listen_addr,
                source,
            })?;
    let local_addr = listener.local_addr().map_err(|error| error.kind());
    let server_descriptor = OpsServer {
        service_name: "zinder",
        service_version: env!("CARGO_PKG_VERSION"),
        network_name: shared.network_name(),
        advertised_capabilities: Arc::from([]),
    };
    let metrics = install_metrics_recorder(&server_descriptor)?;
    let healthz = HealthzBody {
        status: "alive",
        service: "zinder",
        mode: shared.mode(),
        preset: shared.preset(),
        version: env!("CARGO_PKG_VERSION"),
        git_commit: BUILD_GIT_COMMIT,
        network: shared.network_name(),
        capabilities: Vec::new(),
    };
    let state = SupervisorHttpState {
        healthz,
        shared,
        metrics,
    };
    let cancel = CancellationToken::new();
    let task_cancel = cancel.clone();
    let join = tokio::spawn(async move { serve_loop(listener, state, task_cancel).await });
    Ok(SupervisorOpsHandle {
        local_addr,
        cancel,
        join: Some(join),
    })
}

async fn serve_loop(
    listener: TcpListener,
    state: SupervisorHttpState,
    cancel: CancellationToken,
) -> Result<(), SupervisorOpsError> {
    let bound_addr = listener.local_addr().map_or_else(
        |error| format!("unknown ({error})"),
        |addr| addr.to_string(),
    );
    let app = Router::new()
        .route("/healthz", get(handle_healthz))
        .route("/readyz", get(handle_readyz))
        .route("/status", get(handle_status))
        .route("/metrics", get(handle_metrics))
        .with_state(state);

    tracing::info!(
        target: "zinder::supervisor",
        event = "supervisor_ops_started",
        listen_addr = %bound_addr,
        "supervisor operational endpoint listening"
    );
    let limits = HttpListenerLimits {
        max_request_body_bytes: OPS_MAX_REQUEST_BODY_BYTES,
        max_connections: OPS_MAX_CONNECTIONS,
        ..HttpListenerLimits::default()
    };
    let outcome = serve_http(listener, app, limits, cancel.cancelled_owned()).await;
    outcome.map_err(|source| SupervisorOpsError::Transport { source })
}

async fn handle_status(State(state): State<SupervisorHttpState>) -> Json<OpsStatus> {
    Json(state.shared.public_status())
}

async fn handle_healthz(
    State(state): State<SupervisorHttpState>,
) -> (StatusCode, Json<HealthzBody>) {
    let mut body = state.healthz;
    body.capabilities = state.shared.capabilities_snapshot();
    (StatusCode::OK, Json(body))
}

async fn handle_readyz(
    State(state): State<SupervisorHttpState>,
) -> (StatusCode, Json<ReadyzResponseBody>) {
    let summary = state.shared.ready_summary();
    let code = if summary.status == "ready" {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(summary))
}

async fn handle_metrics(State(state): State<SupervisorHttpState>) -> (StatusCode, String) {
    let summary = state.shared.ready_summary();
    let ready_gauge = if summary.status == "ready" { 1.0 } else { 0.0 };
    let canonical_schema_version = CANONICAL_STORE_SCHEMA_VERSION.to_string();
    let wallet_schema_version = WALLET_ROCKSDB_SCHEMA_VERSION.to_string();
    metrics::gauge!(
        "zinder_build_info",
        "service" => "zinder",
        "version" => env!("CARGO_PKG_VERSION"),
        "git_commit" => BUILD_GIT_COMMIT,
        "git_sha" => BUILD_GIT_SHA,
        "canonical_schema_version" => canonical_schema_version,
        "wallet_schema_version" => wallet_schema_version,
        "shielded_segment_magic" => SHIELDED_SEGMENT_MAGIC_LABEL,
        "network" => summary.network
    )
    .set(1.0);
    metrics::gauge!(
        "zinder_supervisor_ready",
        "mode" => summary.mode,
        "preset" => summary.preset,
        "network" => summary.network
    )
    .set(ready_gauge);
    for role_snap in &summary.roles {
        metrics::gauge!(
            "zinder_supervisor_role_ready",
            "role" => role_snap.role,
            "network" => summary.network
        )
        .set(if role_snap.ready { 1.0 } else { 0.0 });
        metrics::counter!(
            "zinder_supervisor_role_restarts_total",
            "role" => role_snap.role,
            "network" => summary.network
        )
        .absolute(u64::from(role_snap.restarts));
        if let Some(code) = role_snap.last_exit_code {
            metrics::gauge!(
                "zinder_supervisor_role_last_exit_code",
                "role" => role_snap.role,
                "network" => summary.network
            )
            .set(f64::from(code));
        }
    }

    let local_metrics = state.metrics.render();
    let targets = state.shared.scrape_targets();
    let combined = aggregate_prometheus_metrics(&local_metrics, &targets).await;
    (StatusCode::OK, combined)
}

async fn aggregate_prometheus_metrics(
    local_metrics: &str,
    targets: &[(ServiceRole, SocketAddr)],
) -> String {
    let mut output = String::with_capacity(local_metrics.len() + targets.len() * 2048);
    let mut seen_headers = HashSet::new();
    append_prometheus_section(&mut output, local_metrics, "zinder", &mut seen_headers);

    for &(role, addr) in targets {
        if let Ok((StatusCode::OK, body)) = http_get_localhost(addr, "/metrics").await {
            let _ = writeln!(output, "# child_role: {}", role.label());
            append_prometheus_section(&mut output, &body, role.service_name(), &mut seen_headers);
        }
    }
    output
}

fn append_prometheus_section(
    output: &mut String,
    rendered: &str,
    service_label: &str,
    seen_headers: &mut HashSet<String>,
) {
    for line in rendered.lines() {
        if (line.starts_with("# HELP ") || line.starts_with("# TYPE "))
            && !seen_headers.insert(line.to_owned())
        {
            continue;
        }
        inject_service_label(output, line, service_label);
        output.push('\n');
    }
}

fn inject_service_label(output: &mut String, line: &str, service_label: &str) {
    let trimmed = line.trim_start();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        output.push_str(line);
        return;
    }
    if let Some((brace_open, brace_close)) = find_metric_label_braces(line) {
        let inside = &line[brace_open + 1..brace_close];
        if labels_contain_service(inside) {
            output.push_str(line);
            return;
        }
        output.push_str(&line[..=brace_open]);
        output.push_str("service=\"");
        output.push_str(service_label);
        output.push('"');
        if !inside.trim().is_empty() {
            output.push(',');
        }
        output.push_str(&line[brace_open + 1..]);
        return;
    }
    if let Some(ws_idx) = line.find(char::is_whitespace) {
        output.push_str(&line[..ws_idx]);
        output.push_str("{service=\"");
        output.push_str(service_label);
        output.push_str("\"}");
        output.push_str(&line[ws_idx..]);
    } else {
        output.push_str(line);
    }
}

fn find_metric_label_braces(line: &str) -> Option<(usize, usize)> {
    let mut brace_open = None;
    for (idx, ch) in line.char_indices() {
        if ch == '{' {
            brace_open = Some(idx);
            break;
        }
        if ch.is_whitespace() {
            return None;
        }
    }
    let open = brace_open?;
    let mut in_quotes = false;
    let mut escaped = false;
    for (rel_idx, ch) in line[open + 1..].char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_quotes => escaped = true,
            '"' => in_quotes = !in_quotes,
            '}' if !in_quotes => return Some((open, open + 1 + rel_idx)),
            _ => {}
        }
    }
    None
}

fn labels_contain_service(labels: &str) -> bool {
    let mut in_quotes = false;
    let mut escaped = false;
    let mut key_start = 0usize;
    for (idx, ch) in labels.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_quotes => escaped = true,
            '"' => in_quotes = !in_quotes,
            ',' if !in_quotes => {
                if segment_has_service_key(&labels[key_start..idx]) {
                    return true;
                }
                key_start = idx + 1;
            }
            _ => {}
        }
    }
    segment_has_service_key(&labels[key_start..])
}

fn segment_has_service_key(segment: &str) -> bool {
    segment
        .split_once('=')
        .is_some_and(|(key, _)| key.trim() == "service")
}

#[derive(Debug, Default, Deserialize)]
struct ChildHealthzPayload {
    #[serde(default)]
    capabilities: Vec<String>,
}

/// One poll of a child's operational `/readyz` endpoint.
#[derive(Debug)]
pub enum ChildReadyz {
    /// The child did not answer.
    Unreachable,
    /// The child answered with a body the supervisor reads.
    Answered {
        /// Whether the child answered HTTP 200.
        ready: bool,
        /// Fields read from the body.
        payload: ChildReadyzPayload,
    },
    /// The child answered with a body the supervisor cannot read.
    Unreadable {
        /// Whether the child answered HTTP 200.
        ready: bool,
        /// Why the body did not parse.
        error: String,
    },
}

impl ChildReadyz {
    /// Whether the child's operational endpoint answered.
    #[must_use]
    pub const fn answered(&self) -> bool {
        !matches!(self, Self::Unreachable)
    }
}

/// Fetches a child operational `/readyz` endpoint over loopback HTTP/1.1.
///
/// The HTTP status alone decides readiness, so a body the supervisor cannot
/// read still reports the child's verdict.
pub async fn fetch_child_readyz(addr: SocketAddr) -> ChildReadyz {
    let Ok((status, body)) = http_get_localhost(addr, "/readyz").await else {
        return ChildReadyz::Unreachable;
    };
    let ready = status == StatusCode::OK;
    match serde_json::from_str::<ChildReadyzPayload>(&body) {
        Ok(payload) => ChildReadyz::Answered { ready, payload },
        Err(error) => ChildReadyz::Unreadable {
            ready,
            error: error.to_string(),
        },
    }
}

pub(crate) async fn fetch_child_served_chain(addr: SocketAddr) -> Option<ServedChainStatus> {
    let (status, body) = http_get_localhost(addr, "/status").await.ok()?;
    if status != StatusCode::OK {
        return None;
    }
    let chain: ServedChainStatus = serde_json::from_str(&body).ok()?;
    chain.served_visible_tip_height.map(|_| chain)
}

/// Fetches a child operational `/healthz` capability list over loopback HTTP/1.1.
pub async fn fetch_child_capabilities(addr: SocketAddr) -> Option<Vec<String>> {
    let (status, body) = http_get_localhost(addr, "/healthz").await.ok()?;
    if status != StatusCode::OK {
        return None;
    }
    let payload = serde_json::from_str::<ChildHealthzPayload>(&body).ok()?;
    Some(payload.capabilities)
}

fn max_child_response_bytes(path: &str) -> usize {
    match path {
        "/readyz" => MAX_CHILD_READYZ_BODY_BYTES,
        "/healthz" => MAX_CHILD_HEALTHZ_BODY_BYTES,
        "/status" => MAX_CHILD_STATUS_BODY_BYTES,
        "/metrics" => MAX_CHILD_METRICS_BODY_BYTES,
        _ => MAX_CHILD_DEFAULT_BODY_BYTES,
    }
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) async fn http_get_localhost(
    addr: SocketAddr,
    path: &str,
) -> Result<(StatusCode, String), &'static str> {
    http_get_localhost_with_limit(addr, path, max_child_response_bytes(path)).await
}

async fn http_get_localhost_with_limit(
    addr: SocketAddr,
    path: &str,
    max_bytes: usize,
) -> Result<(StatusCode, String), &'static str> {
    tokio::time::timeout(CHILD_SCRAPE_TIMEOUT, http_get_inner(addr, path, max_bytes))
        .await
        .map_err(|_| "scrape timed out")?
}

async fn http_get_inner(
    addr: SocketAddr,
    path: &str,
    max_bytes: usize,
) -> Result<(StatusCode, String), &'static str> {
    let stream = TcpStream::connect(addr)
        .await
        .map_err(|_| "connect failed")?;
    stream.set_nodelay(true).map_err(|_| "set_nodelay failed")?;
    let io = TokioIo::new(stream);
    let (mut sender, connection) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|_| "handshake failed")?;
    let _conn_task = AbortOnDrop(tokio::spawn(async move {
        let _ = connection.await;
    }));

    let request = Request::builder()
        .method("GET")
        .uri(path)
        .header("Host", addr.to_string())
        .header("Connection", "close")
        .body(Empty::<Bytes>::new())
        .map_err(|_| "request build failed")?;

    let response = sender
        .send_request(request)
        .await
        .map_err(|_| "send request failed")?;
    let status = response.status();
    let collected = Limited::new(response.into_body(), max_bytes)
        .collect()
        .await
        .map_err(|error| {
            if error.downcast_ref::<LengthLimitError>().is_some() {
                "body exceeded size limit"
            } else {
                "body collect failed"
            }
        })?
        .to_bytes();
    let text = String::from_utf8_lossy(&collected).into_owned();
    Ok((status, text))
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_proto::capabilities::CHAIN_READ_FULL_BLOCK_AT_V1;

    #[test]
    fn aggregated_metrics_inject_service_labels_without_clobbering_existing_ones() {
        let query_metrics = concat!(
            "# HELP zinder_rocksdb_property Sample RocksDB property.\n",
            "# TYPE zinder_rocksdb_property gauge\n",
            "zinder_rocksdb_property{cf=\"default\",store_role=\"canonical_secondary\"} 123\n",
            "zinder_child_ready{service=\"custom-query\",other=\"a,b\"} 1\n",
            "zinder_bare_counter 42\n",
            "zinder_empty_braces{} 7\n",
        );
        let compat_metrics = concat!(
            "# HELP zinder_rocksdb_property Sample RocksDB property.\n",
            "# TYPE zinder_rocksdb_property gauge\n",
            "zinder_rocksdb_property{cf=\"default\",store_role=\"canonical_secondary\"} 456\n",
        );

        let mut output = String::new();
        let mut seen = HashSet::new();
        append_prometheus_section(&mut output, query_metrics, "query", &mut seen);
        append_prometheus_section(&mut output, compat_metrics, "lightwalletd", &mut seen);

        assert!(output.contains(
            "zinder_rocksdb_property{service=\"query\",cf=\"default\",store_role=\"canonical_secondary\"} 123"
        ));
        assert!(output.contains(
            "zinder_rocksdb_property{service=\"lightwalletd\",cf=\"default\",store_role=\"canonical_secondary\"} 456"
        ));
        assert!(output.contains("zinder_child_ready{service=\"custom-query\",other=\"a,b\"} 1"));
        assert!(output.contains("zinder_bare_counter{service=\"query\"} 42"));
        assert!(output.contains("zinder_empty_braces{service=\"query\"} 7"));
        assert_eq!(
            output
                .matches("# HELP zinder_rocksdb_property Sample RocksDB property.")
                .count(),
            1
        );
    }

    #[test]
    fn an_explorer_preset_is_ready_while_its_materializer_is_absent() {
        let ready = |role| {
            let mut snapshot = RoleOpsSnapshot::starting(role, true, None);
            snapshot.ready = true;
            snapshot
        };
        let mut materializer = RoleOpsSnapshot::starting(ServiceRole::Materializer, false, None);
        "exited".clone_into(&mut materializer.state);
        let shared = SharedOpsState::new(
            "serve",
            "explorer",
            "zcash-regtest",
            vec![
                ready(ServiceRole::Ingest),
                materializer,
                ready(ServiceRole::Projector),
                ready(ServiceRole::Query),
                ready(ServiceRole::CompatLightwalletd),
                ready(ServiceRole::Explorer),
                ready(ServiceRole::CompatCipherscan),
            ],
        );
        shared.set_stage(StartupStage::Ready);

        assert_eq!(shared.ready_summary().status, "ready");
    }

    #[test]
    fn shared_ops_state_aggregates_capabilities_and_required_heights() {
        let mut query = RoleOpsSnapshot::starting(ServiceRole::Query, true, None);
        query.ready = true;
        query.current_height = Some(150);
        query.target_height = Some(151);
        query.capabilities = vec![
            CHAIN_READ_FULL_BLOCK_AT_V1.to_owned(),
            "wallet.read.address_txids_v1".to_owned(),
        ];

        let mut compat = RoleOpsSnapshot::starting(ServiceRole::CompatLightwalletd, true, None);
        compat.ready = true;
        compat.current_height = Some(148);
        compat.target_height = Some(150);
        compat.capabilities = vec![
            CHAIN_READ_FULL_BLOCK_AT_V1.to_owned(),
            "lightwalletd.compat.v1".to_owned(),
        ];

        let mut helper = RoleOpsSnapshot::starting(ServiceRole::Explorer, false, None);
        helper.current_height = Some(10);
        helper.target_height = Some(999);

        let shared = SharedOpsState::new(
            "serve",
            "wallet",
            "zcash-regtest",
            vec![query, compat, helper],
        );
        shared.set_stage(StartupStage::Ready);

        let summary = shared.ready_summary();
        assert_eq!(summary.status, "ready");
        assert_eq!(summary.current_height, Some(148));
        assert_eq!(summary.target_height, Some(151));
        assert_eq!(
            shared.capabilities_snapshot(),
            vec![
                CHAIN_READ_FULL_BLOCK_AT_V1.to_owned(),
                "lightwalletd.compat.v1".to_owned(),
                "wallet.read.address_txids_v1".to_owned(),
            ]
        );
    }

    #[test]
    fn max_child_response_bytes_assigns_distinct_caps_per_endpoint() {
        assert_eq!(
            max_child_response_bytes("/readyz"),
            MAX_CHILD_READYZ_BODY_BYTES
        );
        assert_eq!(
            max_child_response_bytes("/healthz"),
            MAX_CHILD_HEALTHZ_BODY_BYTES
        );
        assert_eq!(
            max_child_response_bytes("/status"),
            MAX_CHILD_STATUS_BODY_BYTES
        );
        assert_eq!(
            max_child_response_bytes("/metrics"),
            MAX_CHILD_METRICS_BODY_BYTES
        );
        assert!(max_child_response_bytes("/readyz") < max_child_response_bytes("/status"));
        assert!(max_child_response_bytes("/status") < max_child_response_bytes("/metrics"));
    }

    async fn spawn_raw_http_once(raw_response: Vec<u8>) -> Result<SocketAddr, std::io::Error> {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut request_buf = [0_u8; 512];
                let _ = socket.read(&mut request_buf).await;
                let _ = socket.write_all(&raw_response).await;
                let _ = socket.shutdown().await;
            }
        });
        Ok(addr)
    }

    #[tokio::test]
    async fn http_get_rejects_oversized_content_length_body()
    -> Result<(), Box<dyn std::error::Error>> {
        let body = "x".repeat(128);
        let raw_response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let addr = spawn_raw_http_once(raw_response.into_bytes()).await?;

        let error = http_get_localhost_with_limit(addr, "/readyz", 64)
            .await
            .err()
            .ok_or("expected oversized Content-Length response to fail")?;
        assert_eq!(error, "body exceeded size limit");
        Ok(())
    }

    #[tokio::test]
    async fn http_get_rejects_oversized_chunked_body() -> Result<(), Box<dyn std::error::Error>> {
        let chunk = "y".repeat(48);
        let raw_response = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n\
             {:x}\r\n{chunk}\r\n{:x}\r\n{chunk}\r\n0\r\n\r\n",
            chunk.len(),
            chunk.len()
        );
        let addr = spawn_raw_http_once(raw_response.into_bytes()).await?;

        let error = http_get_localhost_with_limit(addr, "/status", 64)
            .await
            .err()
            .ok_or("expected oversized chunked response to fail")?;
        assert_eq!(error, "body exceeded size limit");
        Ok(())
    }

    #[tokio::test]
    async fn http_get_accepts_body_at_exact_limit() -> Result<(), Box<dyn std::error::Error>> {
        let body = "z".repeat(64);
        let raw_response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let addr = spawn_raw_http_once(raw_response.into_bytes()).await?;

        let (status, received) = http_get_localhost_with_limit(addr, "/readyz", 64)
            .await
            .map_err(|error| format!("expected bounded body to succeed: {error}"))?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(received, body);
        Ok(())
    }
}
