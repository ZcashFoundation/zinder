//! Rust-native subprocess supervision for `zinder serve` and `zinder index`.

use std::{
    collections::HashSet,
    fs::OpenOptions,
    io::{self, Write},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    time::{Duration, Instant},
};

use tempfile::TempDir;
use thiserror::Error;
use tokio::{net::TcpStream, process::Command};
use tokio_util::sync::CancellationToken;
use zinder_runtime::cancel_on_terminating_signal;
use zinder_store::{
    CanonicalStoreError, RocksDbCanonicalStore, header_admission::HeaderAdmissionError,
    is_missing_table_file_error,
};
use zinder_wallet_rocksdb::{RocksDbWalletError, RocksDbWalletSecondary};

use crate::{
    config::{RoleLaunchSpec, SupervisionPlan},
    ops::{
        ChildReadyz, ChildReadyzPayload, RoleOpsSnapshot, SharedOpsState, StartupStage,
        SupervisorOpsError, SupervisorOpsHandle, fetch_child_capabilities, fetch_child_readyz,
        fetch_child_served_chain, spawn_supervisor_ops,
    },
    roles::{FailureScope, ServiceRole, StartupGateRule},
};

const STARTUP_POLL_INTERVAL: Duration = Duration::from_millis(100);
const STORE_POLL_INTERVAL: Duration = Duration::from_secs(1);
const STORE_PROBE_ATTEMPTS: u8 = 3;
const STEADY_POLL_INTERVAL: Duration = Duration::from_millis(250);
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(20);
#[cfg(target_os = "linux")]
const SUPERVISOR_PID_ENV: &str = "_ZINDER_SUPERVISOR_PID";

/// Error returned when supervising preset roles fails.
#[derive(Debug, Error)]
pub enum SupervisorError {
    /// Failed to bind or serve the T=0 operational HTTP endpoint.
    #[error(transparent)]
    Ops(#[from] SupervisorOpsError),
    /// Failed to prepare private temporary runtime config files or reserve sockets.
    #[error("supervisor setup failed: {0}")]
    Setup(#[from] std::io::Error),
    /// The blocking task for a readers-only startup probe failed.
    #[error("startup store probe task failed: {0}")]
    StoreProbeTask(#[from] tokio::task::JoinError),
    /// Failed to read canonical store readiness before launching readers.
    #[error("canonical startup readiness probe failed: {0}")]
    CanonicalStoreProbe(#[from] CanonicalStoreError),
    /// Failed to probe PostgreSQL store readiness before launching readers.
    #[error("postgresql startup readiness probe failed: {0}")]
    PostgresStoreProbe(#[from] zinder_postgres::PostgresStoreError),
    /// Failed to read wallet store readiness before launching readers.
    #[error("wallet startup readiness probe failed: {0}")]
    WalletStoreProbe(#[from] RocksDbWalletError),
    /// Failed to resolve or spawn the `zinder` binary for a child role.
    #[error("failed to launch child role `{role}`: {source}")]
    Spawn {
        /// Role label that failed to launch.
        role: &'static str,
        /// Underlying OS spawn error.
        #[source]
        source: std::io::Error,
    },
    /// A role the supervisor's `/readyz` waits for kept failing after the
    /// supervisor restarted it as many times in a row as it allows.
    #[error(
        "child role `{role}` stopped restarting after {restarts} restarts in a row ({last_exit})"
    )]
    RestartsExhausted {
        /// Role label that kept failing.
        role: &'static str,
        /// Restarts in a row before the last failure.
        restarts: u32,
        /// How the role last exited or failed to start.
        last_exit: String,
    },
    /// A supervised child process exited unexpectedly.
    #[error("child role `{role}` exited unexpectedly ({status})")]
    ChildExited {
        /// Role label that exited.
        role: &'static str,
        /// OS exit status reported by `wait`/`try_wait`.
        status: ExitStatus,
    },
    /// Waiting for a child process failed due to an OS wait error.
    #[error("child role `{role}` status check failed: {source}")]
    ChildWait {
        /// Role label whose wait returned an error.
        role: &'static str,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
}

/// How the supervisor restarts a role whose failure is its own.
#[derive(Clone, Copy, Debug)]
struct RestartPolicy {
    /// Delay before the first restart in a row. Each further restart in a
    /// row doubles it.
    first_delay: Duration,
    /// The longest delay before a restart.
    max_delay: Duration,
    /// Restarts in a row after which the role stays down.
    limit: u32,
    /// How long a run must last to end a row of restarts.
    stable_after: Duration,
}

impl RestartPolicy {
    const DEFAULT: Self = Self {
        first_delay: Duration::from_secs(1),
        max_delay: Duration::from_secs(30),
        limit: 5,
        stable_after: Duration::from_secs(300),
    };

    /// The delay before restart number `attempt` in a row, counted from 1,
    /// or `None` once `attempt` passes the limit.
    fn delay(self, attempt: u32) -> Option<Duration> {
        if attempt == 0 || attempt > self.limit {
            return None;
        }
        let factor = 1_u32.checked_shl(attempt - 1).unwrap_or(u32::MAX);
        Some(self.first_delay.saturating_mul(factor).min(self.max_delay))
    }
}

/// Where a role whose failure is its own is in its restart cycle.
#[derive(Clone, Copy, Debug)]
struct RestartState {
    policy: RestartPolicy,
    /// When the running process started.
    started_at: Option<Instant>,
    /// Failures since the last run that lasted [`RestartPolicy::stable_after`].
    failures_in_a_row: u32,
    /// When the supervisor starts the role again.
    restart_at: Option<Instant>,
}

impl RestartState {
    const fn new(policy: RestartPolicy) -> Self {
        Self {
            policy,
            started_at: None,
            failures_in_a_row: 0,
            restart_at: None,
        }
    }
}

/// What happens to a role whose failure is its own after it stops.
enum AfterFailure {
    /// The supervisor starts it again after a delay.
    Restart,
    /// It failed more times in a row than the supervisor restarts a role.
    StayDown,
}

struct ManagedChild {
    spec: RoleLaunchSpec,
    program: PathBuf,
    config_file: PathBuf,
    ops_addr: SocketAddr,
    process: Option<tokio::process::Child>,
    snapshot: RoleOpsSnapshot,
    restart: RestartState,
    #[cfg(target_os = "linux")]
    isolated_process_group: bool,
}

impl ManagedChild {
    /// Whether the role stopped and the supervisor holds it down, for a
    /// restart delay or for good. Only a role whose failure is its own stops
    /// without stopping the deployment.
    fn is_down(&self) -> bool {
        self.process.is_none() && matches!(self.snapshot.state.as_str(), "exited" | "restarting")
    }

    /// Starts the role's process.
    fn start(&mut self) -> Result<(), SupervisorError> {
        let child = spawn_role_process(self)?;
        self.process = Some(child);
        self.restart.started_at = Some(Instant::now());
        self.restart.restart_at = None;
        tracing::info!(
            target: "zinder::supervisor",
            role = self.spec.role.label(),
            ops_addr = %self.ops_addr,
            "spawned supervised role"
        );
        Ok(())
    }

    /// Records that a role whose failure is its own stopped, as `reason`
    /// describes, and decides whether the supervisor restarts it.
    fn record_failure(&mut self, reason: String, exit_code: Option<i32>) -> AfterFailure {
        let now = Instant::now();
        let stable = self.restart.started_at.take().is_some_and(|started| {
            now.saturating_duration_since(started) >= self.restart.policy.stable_after
        });
        if stable {
            self.restart.failures_in_a_row = 0;
        }
        self.restart.failures_in_a_row = self.restart.failures_in_a_row.saturating_add(1);
        let attempt = self.restart.failures_in_a_row;
        mark_exited(&mut self.snapshot, reason, exit_code);
        if let Some(delay) = self.restart.policy.delay(attempt) {
            self.restart.restart_at = Some(now + delay);
            mark_restarting(&mut self.snapshot, attempt, delay);
            tracing::error!(
                target: "zinder::supervisor",
                role = self.spec.role.label(),
                last_exit = self.snapshot.last_exit.as_deref().unwrap_or_default(),
                attempt,
                delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                "supervised role stopped; its routes are withdrawn until the supervisor restarts it"
            );
            return AfterFailure::Restart;
        }
        let restarts = attempt - 1;
        self.snapshot.detail = Some(format!(
            "{}; stopped restarting after {restarts} restarts in a row",
            self.snapshot.last_exit.as_deref().unwrap_or_default()
        ));
        tracing::error!(
            target: "zinder::supervisor",
            role = self.spec.role.label(),
            last_exit = self.snapshot.last_exit.as_deref().unwrap_or_default(),
            restarts,
            "supervised role keeps failing; the supervisor stopped restarting it"
        );
        AfterFailure::StayDown
    }

    /// Starts the role again once its restart delay has passed. A restart
    /// that fails to start the process counts as a restart and a failure.
    fn restart_if_due(&mut self) -> Option<AfterFailure> {
        let restart_at = self.restart.restart_at?;
        if Instant::now() < restart_at {
            return None;
        }
        self.restart.restart_at = None;
        self.snapshot.restarts = self.snapshot.restarts.saturating_add(1);
        match self.start() {
            Ok(()) => {
                mark_restarted(&mut self.snapshot);
                None
            }
            Err(error) => Some(self.record_failure(format!("failed to start: {error}"), None)),
        }
    }
}

enum StartupGate {
    None,
    CanonicalPrimaryAndControl {
        canonical_path: PathBuf,
        control_addr: SocketAddr,
    },
    /// Opens once the projector has published a READY wallet primary, which
    /// a restart finds at once, while a first build keeps it shut until the
    /// build is published. Readers then admit their first serving pair while
    /// the canonical writer reopens and the projector catches up.
    WalletPrimaryReady {
        wallet_path: PathBuf,
        network: zinder_core::Network,
    },
    PostgresWalletReady {
        pool_config: zinder_postgres::PostgresPoolConfig,
        network: zinder_core::Network,
        probe_pool: tokio::sync::OnceCell<zinder_postgres::PostgresProbePool>,
    },
    TcpEndpoint {
        addr: SocketAddr,
    },
}

impl StartupGate {
    /// Resolves the gate the role table sets after `role` against the plan's
    /// wiring. A gate the plan does not wire opens at once.
    fn after(role: ServiceRole, plan: &SupervisionPlan) -> Self {
        let listening = |addr: Option<SocketAddr>| {
            addr.map_or(Self::None, |addr| Self::TcpEndpoint {
                addr: loopback_connect_addr(addr),
            })
        };
        match role.definition().startup_gate {
            StartupGateRule::None => Self::None,
            StartupGateRule::CanonicalWriterListening => {
                plan.ingest_control_addr.map_or(Self::None, |control_addr| {
                    Self::CanonicalPrimaryAndControl {
                        canonical_path: plan.canonical_path.clone(),
                        control_addr: loopback_connect_addr(control_addr),
                    }
                })
            }
            StartupGateRule::WalletPrimaryReady => {
                match (&plan.wallet_path, &plan.postgres_wallet_reader_pool) {
                    (Some(wallet_path), _) => Self::WalletPrimaryReady {
                        wallet_path: wallet_path.clone(),
                        network: plan.network,
                    },
                    (None, Some(wallet_pool)) => Self::PostgresWalletReady {
                        pool_config: zinder_query::build_postgres_pool_config(wallet_pool),
                        network: plan.network,
                        probe_pool: tokio::sync::OnceCell::new(),
                    },
                    (None, None) => Self::None,
                }
            }
            StartupGateRule::WalletQueryListening => listening(plan.query_listen_addr),
            StartupGateRule::ExplorerQueryListening => listening(plan.explorer_listen_addr),
        }
    }

    /// How often the supervisor checks this gate. A wallet store probe opens
    /// `RocksDB` read-only, so it runs at the store poll interval.
    const fn poll_interval(&self) -> Duration {
        match self {
            Self::WalletPrimaryReady { .. } | Self::PostgresWalletReady { .. } => {
                STORE_POLL_INTERVAL
            }
            Self::None | Self::CanonicalPrimaryAndControl { .. } | Self::TcpEndpoint { .. } => {
                STARTUP_POLL_INTERVAL
            }
        }
    }
}

/// Runs the supervisor lifecycle: T=0 ops endpoint, phased child startup, readiness polling, and bounded shutdown.
pub async fn run_supervision(plan: SupervisionPlan) -> Result<(), SupervisorError> {
    if plan.single_process {
        return Box::pin(crate::single_process::run_single_process(plan)).await;
    }
    let runtime_dir = TempDir::new()?;
    let ops_ports = reserve_loopback_ports(plan.roles.len())?;
    let initial_snaps: Vec<RoleOpsSnapshot> = plan
        .roles
        .iter()
        .zip(&ops_ports)
        .map(|(spec, port)| {
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), *port);
            RoleOpsSnapshot::starting(spec.role, spec.required_for_readyz, Some(addr))
        })
        .collect();
    let shared_ops = SharedOpsState::new(
        plan.mode_label(),
        plan.profile.as_str(),
        zinder_core::wire::encode_zinder_native_chain_name(plan.network),
        initial_snaps,
    );
    let reload = tls_reload_signal(&plan)?;
    let ops_handle = bind_t0_ops(plan.ops_listen_addr, shared_ops.clone()).await?;
    let cancel = CancellationToken::new();
    let _signal_guard = cancel_on_terminating_signal(cancel.clone());

    let mut managed = prepare_managed_children(
        &plan,
        &std::env::current_exe()?,
        runtime_dir.path(),
        &ops_ports,
        isolate_tls_children(&reload),
    )?;
    let run_outcome = match start_children(&plan, &mut managed, &shared_ops, &cancel).await {
        Ok(()) => monitor_children(&mut managed, &shared_ops, &cancel, reload).await,
        Err(error) => Err(error),
    };

    shared_ops.set_stage(if run_outcome.is_ok() {
        StartupStage::ShuttingDown
    } else {
        StartupStage::Failed
    });
    shutdown_children(&mut managed).await;
    if let Some(handle) = ops_handle {
        let _ = handle.shutdown().await;
    }
    run_outcome
}

impl SupervisionPlan {
    const fn mode_label(&self) -> &'static str {
        match self.mode {
            crate::config::SupervisorMode::Serve => "serve",
            crate::config::SupervisorMode::Index => "index",
        }
    }
}

async fn bind_t0_ops(
    listen_addr: Option<SocketAddr>,
    shared_ops: SharedOpsState,
) -> Result<Option<SupervisorOpsHandle>, SupervisorError> {
    match listen_addr {
        Some(addr) => Ok(Some(spawn_supervisor_ops(addr, shared_ops).await?)),
        None => Ok(None),
    }
}

fn prepare_managed_children(
    plan: &SupervisionPlan,
    program: &Path,
    dir: &Path,
    ops_ports: &[u16],
    isolated_process_group: bool,
) -> Result<Vec<ManagedChild>, SupervisorError> {
    #[cfg(not(target_os = "linux"))]
    let _ = isolated_process_group;
    let mut children = Vec::with_capacity(plan.roles.len());
    for (spec, port) in plan.roles.iter().zip(ops_ports) {
        let config_file = dir.join(format!("{}.toml", spec.role.label()));
        write_private_config(&config_file, &spec.non_secret_toml)?;
        let ops_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), *port);
        let snapshot =
            RoleOpsSnapshot::starting(spec.role, spec.required_for_readyz, Some(ops_addr));
        children.push(ManagedChild {
            spec: spec.clone(),
            program: program.to_path_buf(),
            config_file,
            ops_addr,
            process: None,
            snapshot,
            restart: RestartState::new(RestartPolicy::DEFAULT),
            #[cfg(target_os = "linux")]
            isolated_process_group,
        });
    }
    Ok(children)
}

fn write_private_config(path: &Path, contents: &str) -> std::io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(contents.as_bytes())
}

fn reserve_loopback_ports(count: usize) -> std::io::Result<Vec<u16>> {
    let mut ports = Vec::with_capacity(count);
    let mut used = HashSet::with_capacity(count);
    while ports.len() < count {
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let port = listener.local_addr()?.port();
        if used.insert(port) {
            ports.push(port);
        }
    }
    Ok(ports)
}

async fn start_children(
    plan: &SupervisionPlan,
    managed: &mut [ManagedChild],
    shared_ops: &SharedOpsState,
    cancel: &CancellationToken,
) -> Result<(), SupervisorError> {
    if plan.readers_only {
        wait_for_reader_stores(plan, shared_ops, cancel).await?;
    }

    for idx in 0..managed.len() {
        if cancel.is_cancelled() {
            return Ok(());
        }
        let role = managed[idx].spec.role;
        // Linux ties parent-death signals to the spawning thread. Spawn on
        // the main thread, as restarts in `poll_children_and_publish` do.
        managed[idx].start()?;
        let gate = StartupGate::after(role, plan);
        wait_for_gate(managed, idx, &gate, shared_ops, cancel).await?;
    }

    Ok(())
}

async fn monitor_children(
    managed: &mut [ManagedChild],
    shared_ops: &SharedOpsState,
    cancel: &CancellationToken,
    mut reload: TlsReloadSignal,
) -> Result<(), SupervisorError> {
    while !cancel.is_cancelled() {
        poll_children_and_publish(managed, shared_ops, cancel).await?;
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep(STEADY_POLL_INTERVAL) => {}
            () = wait_for_tls_reload(&mut reload) => signal_tls_roles(managed).await,
        }
    }
    Ok(())
}

#[cfg(unix)]
type TlsReloadSignal = Option<tokio::signal::unix::Signal>;
#[cfg(not(unix))]
type TlsReloadSignal = ();

#[cfg(unix)]
fn tls_reload_signal(plan: &SupervisionPlan) -> std::io::Result<TlsReloadSignal> {
    use tokio::signal::unix::{SignalKind, signal};
    if plan.roles.iter().any(|spec| {
        let config = &spec.validation_config;
        config.query.tls.is_some()
            || config.lightwalletd.tls.is_some()
            || config.explorer_query.tls.is_some()
    }) {
        signal(SignalKind::hangup()).map(Some)
    } else {
        Ok(None)
    }
}

#[cfg(not(unix))]
const fn tls_reload_signal(_plan: &SupervisionPlan) -> std::io::Result<TlsReloadSignal> {
    Ok(())
}

#[cfg(target_os = "linux")]
const fn isolate_tls_children(reload: &TlsReloadSignal) -> bool {
    reload.is_some()
}

#[cfg(not(target_os = "linux"))]
const fn isolate_tls_children(_: &TlsReloadSignal) -> bool {
    false
}

#[cfg(unix)]
async fn wait_for_tls_reload(reload: &mut TlsReloadSignal) {
    if let Some(signal) = reload
        && signal.recv().await.is_some()
    {
        return;
    }
    std::future::pending::<()>().await;
}

#[cfg(not(unix))]
async fn wait_for_tls_reload(_: &mut TlsReloadSignal) {
    std::future::pending::<()>().await;
}

#[cfg(unix)]
fn role_has_file_tls(spec: &RoleLaunchSpec) -> bool {
    let config = &spec.validation_config;
    config
        .query
        .tls
        .as_ref()
        .is_some_and(zinder_runtime::QueryTlsSection::has_files)
        || config
            .lightwalletd
            .tls
            .as_ref()
            .is_some_and(zinder_runtime::PublicGrpcTlsSection::has_files)
        || config
            .explorer_query
            .tls
            .as_ref()
            .is_some_and(zinder_runtime::PublicGrpcTlsSection::has_files)
}

#[cfg(unix)]
async fn signal_tls_roles(managed: &[ManagedChild]) {
    for entry in managed
        .iter()
        .filter(|entry| role_has_file_tls(&entry.spec))
    {
        let Some(pid) = entry.process.as_ref().and_then(child_pid) else {
            continue;
        };
        // The role installs its signal handler before its ops endpoint can respond.
        if fetch_child_readyz(entry.ops_addr).await.answered()
            && let Err(error) = rustix::process::kill_process(pid, rustix::process::Signal::HUP)
        {
            tracing::warn!(role = entry.spec.role.label(), %error, "unable to forward SIGHUP");
        }
    }
}

#[cfg(not(unix))]
const fn signal_tls_roles(_: &[ManagedChild]) -> std::future::Ready<()> {
    std::future::ready(())
}

#[cfg(unix)]
fn child_pid(child: &tokio::process::Child) -> Option<rustix::process::Pid> {
    child
        .id()
        .and_then(|pid| i32::try_from(pid).ok())
        .and_then(rustix::process::Pid::from_raw)
}

async fn wait_for_reader_stores(
    plan: &SupervisionPlan,
    shared_ops: &SharedOpsState,
    cancel: &CancellationToken,
) -> Result<(), SupervisorError> {
    if plan.storage_engine == zinder_runtime::StorageEngine::Postgres {
        return wait_for_postgres_store_ready(plan, shared_ops, cancel).await;
    }
    let canonical_path = plan.canonical_path.clone();
    wait_for_store_ready(cancel, move || {
        Ok(RocksDbCanonicalStore::read_ready_summary(&canonical_path)?.is_some())
    })
    .await?;

    if let Some(wallet_path) = &plan.wallet_path
        && !cancel.is_cancelled()
    {
        shared_ops.set_stage(StartupStage::CatchingUpWalletProjection);
        let wallet_path = wallet_path.clone();
        let network = plan.network;
        wait_for_store_ready(cancel, move || {
            Ok(RocksDbWalletSecondary::primary_is_ready(
                &wallet_path,
                network,
            )?)
        })
        .await?;
    }
    Ok(())
}

async fn wait_for_postgres_store_ready(
    plan: &SupervisionPlan,
    shared_ops: &SharedOpsState,
    cancel: &CancellationToken,
) -> Result<(), SupervisorError> {
    let pool_settings = plan.postgres_reader_pool.as_ref().ok_or_else(|| {
        SupervisorError::Setup(io::Error::other(
            "missing postgres reader pool config for readers-only startup",
        ))
    })?;
    let pool_config = zinder_query::build_postgres_pool_config(pool_settings);
    wait_for_postgres_probe(&pool_config, plan.network, cancel).await?;

    if let Some(wallet_pool_settings) = &plan.postgres_wallet_reader_pool
        && !cancel.is_cancelled()
    {
        shared_ops.set_stage(StartupStage::CatchingUpWalletProjection);
        let wallet_pool_config = zinder_query::build_postgres_pool_config(wallet_pool_settings);
        let wallet_probe =
            zinder_postgres::PostgresProbePool::new_async(wallet_pool_config).await?;
        wait_for_postgres_probe_with(cancel, || {
            wallet_probe.probe_ready_wallet_store(plan.network)
        })
        .await?;
    }
    Ok(())
}

async fn wait_for_postgres_probe(
    pool_config: &zinder_postgres::PostgresPoolConfig,
    network: zinder_core::Network,
    cancel: &CancellationToken,
) -> Result<(), SupervisorError> {
    let canonical_probe =
        zinder_postgres::PostgresProbePool::new_async(pool_config.clone()).await?;
    wait_for_postgres_probe_with(cancel, || canonical_probe.probe_ready_store(network)).await
}

async fn wait_for_postgres_probe_with<F, Fut>(
    cancel: &CancellationToken,
    mut probe_fn: F,
) -> Result<(), SupervisorError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool, zinder_postgres::PostgresStoreError>>,
{
    loop {
        let probe = tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(()),
            probe = probe_fn() => probe,
        };
        match probe {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            Err(error) => {
                let _ = classify_postgres_probe_error(
                    error,
                    "transient PostgreSQL readiness probe error; retrying",
                )?;
            }
        }
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep(STORE_POLL_INTERVAL) => {}
        }
    }
}

fn classify_postgres_probe_error(
    error: zinder_postgres::PostgresStoreError,
    transient_message: &'static str,
) -> Result<bool, SupervisorError> {
    if error.is_fatal_for_reader() || error.is_insufficient_privilege() {
        return Err(SupervisorError::PostgresStoreProbe(error));
    }
    tracing::debug!(
        target: "zinder::supervisor",
        %error,
        "{transient_message}"
    );
    Ok(false)
}

async fn wait_for_store_ready(
    cancel: &CancellationToken,
    probe: impl Fn() -> Result<bool, SupervisorError> + Clone + Send + 'static,
) -> Result<(), SupervisorError> {
    let wait = async move {
        let mut consecutive_errors = 0;
        loop {
            match tokio::task::spawn_blocking(probe.clone()).await? {
                Ok(true) => return Ok(()),
                Ok(false) => consecutive_errors = 0,
                Err(error)
                    if consecutive_errors + 1 < STORE_PROBE_ATTEMPTS
                        && can_retry_store_probe(&error) =>
                {
                    consecutive_errors += 1;
                }
                Err(error) => return Err(error),
            }
            tokio::time::sleep(STORE_POLL_INTERVAL).await;
        }
    };
    tokio::select! {
        biased;
        () = cancel.cancelled() => Ok(()),
        outcome = wait => outcome,
    }
}

fn can_retry_store_probe(error: &SupervisorError) -> bool {
    matches!(
        error,
        SupervisorError::CanonicalStoreProbe(CanonicalStoreError::RocksDbOperation {
            source, ..
        })
        | SupervisorError::WalletStoreProbe(RocksDbWalletError::RocksDbOperation {
            source, ..
        }) if is_missing_table_file_error(source)
    ) || matches!(
        error,
        SupervisorError::CanonicalStoreProbe(CanonicalStoreError::PathUnavailable {
            source, ..
        }) if source.kind() == io::ErrorKind::NotFound
    ) || matches!(
        error,
        // The projector can discard an unfinished build while the probe reads
        // its directory.
        SupervisorError::WalletStoreProbe(RocksDbWalletError::SchemaAdmission(
            HeaderAdmissionError::Location(location),
        )) if location.is_transient()
    )
}

/// Waits until `gate`, set after the role at `owner`, opens. A role whose
/// failure is its own can stop before its gate opens; the roles after it then
/// start without waiting for its restart.
async fn wait_for_gate(
    managed: &mut [ManagedChild],
    owner: usize,
    gate: &StartupGate,
    shared_ops: &SharedOpsState,
    cancel: &CancellationToken,
) -> Result<(), SupervisorError> {
    while !cancel.is_cancelled() {
        poll_children_and_publish(managed, shared_ops, cancel).await?;
        if managed.get(owner).is_some_and(ManagedChild::is_down) || gate_satisfied(gate).await? {
            return Ok(());
        }
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep(gate.poll_interval()) => {}
        }
    }
    Ok(())
}

async fn gate_satisfied(gate: &StartupGate) -> Result<bool, SupervisorError> {
    match gate {
        StartupGate::None => Ok(true),
        StartupGate::CanonicalPrimaryAndControl {
            canonical_path,
            control_addr,
        } => Ok(canonical_path.join("CURRENT").exists()
            && TcpStream::connect(*control_addr).await.is_ok()),
        StartupGate::WalletPrimaryReady {
            wallet_path,
            network,
        } => {
            let (wallet_path, network) = (wallet_path.clone(), *network);
            let probe = tokio::task::spawn_blocking(move || {
                RocksDbWalletSecondary::primary_is_ready(&wallet_path, network)
            })
            .await?;
            // The projector can compact away or discard the files a probe
            // reads, and it refuses a store it cannot use itself, so a store
            // the probe cannot read is not ready yet.
            Ok(probe.unwrap_or_else(|error| {
                tracing::debug!(
                    target: "zinder::supervisor",
                    error = %error,
                    "wallet store readiness probe failed; retrying"
                );
                false
            }))
        }
        StartupGate::PostgresWalletReady {
            pool_config,
            network,
            probe_pool,
        } => {
            let pool = match probe_pool
                .get_or_try_init(|| {
                    zinder_postgres::PostgresProbePool::new_async(pool_config.clone())
                })
                .await
            {
                Ok(pool) => pool,
                Err(error) => {
                    return classify_postgres_probe_error(
                        error,
                        "postgres wallet readiness probe pool init failed; retrying",
                    );
                }
            };
            match pool.probe_ready_wallet_store(*network).await {
                Ok(ready) => Ok(ready),
                Err(error) => classify_postgres_probe_error(
                    error,
                    "postgres wallet readiness probe failed; retrying",
                ),
            }
        }
        StartupGate::TcpEndpoint { addr } => Ok(TcpStream::connect(*addr).await.is_ok()),
    }
}

fn spawn_role_process(entry: &ManagedChild) -> Result<tokio::process::Child, SupervisorError> {
    let mut cmd = Command::new(&entry.program);
    cmd.arg("run")
        .arg(entry.spec.role.label())
        .arg("--config")
        .arg(&entry.config_file);
    for (env_name, _) in std::env::vars_os() {
        if let Some(as_str) = env_name.to_str()
            && as_str.starts_with("ZINDER_")
        {
            cmd.env_remove(&env_name);
        }
    }
    for (key, secret_val) in &entry.spec.secret_env {
        cmd.env(key, secrecy::ExposeSecret::expose_secret(secret_val));
    }
    cmd.env("ZINDER_OPS__LISTEN_ADDR", entry.ops_addr.to_string())
        .stdin(Stdio::null())
        .kill_on_drop(true);

    #[cfg(target_os = "linux")]
    {
        cmd.env_remove(SUPERVISOR_PID_ENV);
        if entry.isolated_process_group {
            cmd.process_group(0).env(
                SUPERVISOR_PID_ENV,
                rustix::process::getpid().as_raw_pid().to_string(),
            );
        }
    }
    cmd.spawn().map_err(|source| SupervisorError::Spawn {
        role: entry.spec.role.label(),
        source,
    })
}

/// Requests shutdown on supervisor death for an isolated role before role startup.
#[cfg(target_os = "linux")]
pub(crate) fn bind_to_supervisor() -> std::io::Result<()> {
    use std::io::{Error, ErrorKind};

    use rustix::process::{Pid, Signal, getppid, set_parent_process_death_signal};

    let Some(pid) = std::env::var_os(SUPERVISOR_PID_ENV) else {
        return Ok(());
    };
    let supervisor = pid
        .to_str()
        .and_then(|pid| pid.parse().ok())
        .and_then(Pid::from_raw)
        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "invalid supervisor PID"))?;
    set_parent_process_death_signal(Some(Signal::TERM))?;
    // The kernel cannot signal us if the supervisor died before registration.
    if getppid() != Some(supervisor) {
        return Err(Error::new(
            ErrorKind::NotConnected,
            "supervisor exited before role startup",
        ));
    }
    Ok(())
}

async fn poll_children_and_publish(
    managed: &mut [ManagedChild],
    shared_ops: &SharedOpsState,
    cancel: &CancellationToken,
) -> Result<(), SupervisorError> {
    let mut stop: Option<SupervisorError> = None;
    for entry in managed.iter_mut() {
        // A snapshot refresh can take long enough for shutdown to begin
        // mid-poll, and a role started then would only be stopped again.
        if !cancel.is_cancelled()
            && let Some(after) = entry.restart_if_due()
            && let Some(error) = deployment_stop(entry, &after)
        {
            stop = Some(error);
            break;
        }
        let Some(child) = entry.process.as_mut() else {
            continue;
        };
        match child.try_wait() {
            Ok(Some(status)) => {
                entry.process = None;
                if entry.spec.failure_scope == FailureScope::Role {
                    let after =
                        entry.record_failure(format!("exited with {status}"), exit_code(status));
                    if let Some(error) = deployment_stop(entry, &after) {
                        stop = Some(error);
                        break;
                    }
                    continue;
                }
                mark_exited(
                    &mut entry.snapshot,
                    format!("exited with {status}"),
                    exit_code(status),
                );
                stop = Some(SupervisorError::ChildExited {
                    role: entry.spec.role.label(),
                    status,
                });
                break;
            }
            Ok(None) => {}
            Err(source) => {
                return Err(SupervisorError::ChildWait {
                    role: entry.spec.role.label(),
                    source,
                });
            }
        }
        refresh_child_snapshot(entry).await;
    }

    if let Some(error) = stop {
        let snapshots = managed.iter().map(|entry| entry.snapshot.clone()).collect();
        shared_ops.update(StartupStage::Failed, snapshots);
        return Err(error);
    }

    let stage = compute_startup_stage(managed);
    let snapshots = managed.iter().map(|entry| entry.snapshot.clone()).collect();
    shared_ops.update(stage, snapshots);
    Ok(())
}

/// The error that stops the deployment when a role that fails alone stays
/// down while the supervisor's `/readyz` waits for it.
///
/// Such a role would otherwise hold the deployment out of rotation for good
/// while its liveness probe passes.
fn deployment_stop(entry: &ManagedChild, after: &AfterFailure) -> Option<SupervisorError> {
    match after {
        AfterFailure::StayDown if entry.spec.required_for_readyz => {
            Some(SupervisorError::RestartsExhausted {
                role: entry.spec.role.label(),
                restarts: entry.restart.failures_in_a_row.saturating_sub(1),
                last_exit: entry.snapshot.last_exit.clone().unwrap_or_default(),
            })
        }
        AfterFailure::StayDown | AfterFailure::Restart => None,
    }
}

/// The status a shell reports for `status`: the exit code, or 128 plus the
/// signal that ended the process.
fn exit_code(status: ExitStatus) -> Option<i32> {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt as _;
        if let Some(signal) = status.signal() {
            return Some(128 + signal);
        }
    }
    status.code()
}

async fn refresh_child_snapshot(entry: &mut ManagedChild) {
    let serves_wallet_chain = entry.spec.role.definition().reports_served_chain;
    let (readyz, served_chain) = tokio::join!(fetch_child_readyz(entry.ops_addr), async {
        if serves_wallet_chain {
            fetch_child_served_chain(entry.ops_addr).await
        } else {
            None
        }
    });
    entry.snapshot.served_chain = served_chain;
    let (is_ready, payload, detail) = match readyz {
        ChildReadyz::Unreachable => {
            entry.snapshot.ready = false;
            "starting".clone_into(&mut entry.snapshot.state);
            return;
        }
        ChildReadyz::Answered { ready, payload } => (ready, payload, None),
        ChildReadyz::Unreadable { ready, error } => {
            let detail = format!("unreadable /readyz body: {error}");
            if entry.snapshot.detail.as_deref() != Some(detail.as_str()) {
                tracing::warn!(
                    role = entry.spec.role.label(),
                    %error,
                    "child /readyz body is unreadable; its HTTP status alone decides readiness"
                );
            }
            (ready, ChildReadyzPayload::default(), Some(detail))
        }
    };
    // A role can answer before it advertises anything: a PostgreSQL
    // `zinder-query` publishes its capabilities only once it opens the store.
    if !entry.snapshot.capabilities_loaded
        && entry.spec.role.definition().advertises_capabilities
        && let Some(capabilities) = fetch_child_capabilities(entry.ops_addr).await
    {
        entry.snapshot.capabilities_loaded = !capabilities.is_empty();
        entry.snapshot.capabilities = capabilities;
    }
    entry.snapshot.ready = is_ready;
    entry.snapshot.state = if is_ready {
        "ready".to_owned()
    } else {
        "not_ready".to_owned()
    };
    entry.snapshot.cause = payload.cause;
    entry.snapshot.phase = payload.phase;
    entry.snapshot.current_height = payload.current_height;
    entry.snapshot.target_height = payload.target_height;
    entry.snapshot.detail = detail;
}

/// Replaces what a stopped role last reported with how it stopped.
fn mark_exited(snapshot: &mut RoleOpsSnapshot, reason: String, exit_code: Option<i32>) {
    "exited".clone_into(&mut snapshot.state);
    snapshot.ready = false;
    snapshot.cause = None;
    snapshot.phase = None;
    snapshot.current_height = None;
    snapshot.target_height = None;
    snapshot.served_chain = None;
    // Its routes leave with it, so the supervisor stops advertising them.
    snapshot.capabilities.clear();
    snapshot.capabilities_loaded = false;
    snapshot.restart_attempt = None;
    snapshot.detail = Some(reason.clone());
    snapshot.last_exit = Some(reason);
    // A role that fails to start has no exit status, and the metric keeps
    // reporting its last process's.
    if exit_code.is_some() {
        snapshot.last_exit_code = exit_code;
    }
}

/// Reports a stopped role that the supervisor restarts after `delay`.
fn mark_restarting(snapshot: &mut RoleOpsSnapshot, attempt: u32, delay: Duration) {
    "restarting".clone_into(&mut snapshot.state);
    snapshot.restart_attempt = Some(attempt);
    snapshot.detail = Some(format!(
        "{}; restart {attempt} in {} ms",
        snapshot.last_exit.as_deref().unwrap_or_default(),
        delay.as_millis()
    ));
}

/// Reports a restarted role as starting until it answers its `/readyz`.
fn mark_restarted(snapshot: &mut RoleOpsSnapshot) {
    "starting".clone_into(&mut snapshot.state);
    snapshot.restart_attempt = None;
    snapshot.detail = None;
}

fn compute_startup_stage(managed: &[ManagedChild]) -> StartupStage {
    // The role table's order decides which stage wins when several roles
    // that name one are not ready yet.
    let pending_stage = ServiceRole::ALL.iter().find_map(|&role| {
        let stage = role.definition().startup_stage?;
        managed
            .iter()
            .any(|entry| {
                entry.spec.role == role && entry.snapshot.required && !entry.snapshot.ready
            })
            .then_some(stage)
    });
    if let Some(stage) = pending_stage {
        return stage;
    }
    if managed
        .iter()
        .any(|entry| entry.snapshot.required && !entry.snapshot.ready)
    {
        return StartupStage::WaitingForServingListeners;
    }
    StartupStage::Ready
}

async fn shutdown_children(managed: &mut [ManagedChild]) {
    for entry in managed.iter_mut().rev() {
        if let Some(child) = entry.process.as_mut() {
            signal_terminate_child(child);
        }
    }
    let deadline = Instant::now() + SHUTDOWN_DRAIN_TIMEOUT;
    for entry in managed.iter_mut().rev() {
        let Some(mut child) = entry.process.take() else {
            continue;
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() || tokio::time::timeout(remaining, child.wait()).await.is_err() {
            let _ = child.start_kill();
            let _ = child.wait().await;
        }
        "stopped".clone_into(&mut entry.snapshot.state);
        entry.snapshot.ready = false;
    }
}

fn signal_terminate_child(child: &tokio::process::Child) {
    #[cfg(unix)]
    if let Some(pid) = child_pid(child) {
        let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
        return;
    }
    let _ = child.id();
}

const fn loopback_connect_addr(addr: SocketAddr) -> SocketAddr {
    match addr.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), addr.port())
        }
        IpAddr::V6(ip) if ip.is_unspecified() => {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), addr.port())
        }
        IpAddr::V4(_) | IpAddr::V6(_) => addr,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    };

    use axum::http::StatusCode;
    use zinder_store::store_header_file::StoreLocationError;

    use super::*;

    #[tokio::test]
    async fn readers_retry_transient_store_probe_errors_within_budget() {
        let canonical_moved: fn() -> SupervisorError = || {
            CanonicalStoreError::PathUnavailable {
                path: PathBuf::from("canonical"),
                source: io::Error::from(io::ErrorKind::NotFound),
            }
            .into()
        };
        let wallet_discarded: fn() -> SupervisorError =
            || wallet_location_error(io::ErrorKind::NotFound);
        for (probe_error, failures) in [canonical_moved, wallet_discarded]
            .into_iter()
            .flat_map(|error| [(error, 1), (error, STORE_PROBE_ATTEMPTS)])
        {
            let attempts = Arc::new(AtomicU8::new(0));
            let probe_attempts = Arc::clone(&attempts);
            let outcome = wait_for_store_ready(&CancellationToken::new(), move || {
                let attempt = probe_attempts.fetch_add(1, Ordering::Relaxed);
                if attempt < failures {
                    return Err(probe_error());
                }
                Ok(true)
            })
            .await;

            assert_eq!(outcome.is_ok(), failures < STORE_PROBE_ATTEMPTS);
            assert_eq!(
                attempts.load(Ordering::Relaxed),
                (failures + 1).min(STORE_PROBE_ATTEMPTS)
            );
        }
    }

    /// The error a wallet probe returns when it cannot read the store's
    /// location.
    fn wallet_location_error(kind: io::ErrorKind) -> SupervisorError {
        RocksDbWalletError::from(HeaderAdmissionError::Location(StoreLocationError {
            path: PathBuf::from("wallet"),
            source: io::Error::from(kind),
        }))
        .into()
    }

    #[test]
    fn readers_do_not_retry_a_permanent_wallet_probe_error() {
        assert!(!can_retry_store_probe(&wallet_location_error(
            io::ErrorKind::PermissionDenied
        )));
    }

    #[tokio::test]
    async fn cancellation_interrupts_an_in_flight_postgres_startup_probe() -> eyre::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let mut pool = zinder_postgres::PostgresPoolConfig::new(
            format!("postgresql://test@{}/test", listener.local_addr()?).into(),
            "cancel_probe",
        );
        pool.ssl_mode = zinder_postgres::PostgresSslMode::Disable;
        pool.connect_timeout = Duration::from_secs(30);
        let cancel = CancellationToken::new();
        let startup = wait_for_postgres_probe(&pool, zinder_core::Network::ZcashRegtest, &cancel);
        let interrupt = async {
            let (socket, _) = listener.accept().await?;
            cancel.cancel();
            Ok::<_, io::Error>(socket)
        };
        let (stopped, accepted) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(startup, interrupt)
        })
        .await?;
        stopped?;
        drop(accepted?);
        Ok(())
    }

    /// A required child the supervisor polls at `ops_addr`, with no process.
    fn polled_child(role: ServiceRole, ops_addr: SocketAddr) -> ManagedChild {
        ManagedChild {
            spec: RoleLaunchSpec {
                role,
                non_secret_toml: String::new(),
                secret_env: std::collections::BTreeMap::new(),
                failure_scope: FailureScope::Deployment,
                required_for_readyz: true,
                validation_config: zinder_runtime::ZinderConfig::default(),
            },
            program: PathBuf::from("/bin/sh"),
            config_file: PathBuf::new(),
            ops_addr,
            process: None,
            snapshot: RoleOpsSnapshot::starting(role, true, Some(ops_addr)),
            restart: RestartState::new(RestartPolicy::DEFAULT),
            #[cfg(target_os = "linux")]
            isolated_process_group: false,
        }
    }

    /// Polls `managed`, then answers the supervisor's own `/readyz`.
    async fn aggregate_readyz(
        managed: &mut [ManagedChild],
    ) -> eyre::Result<(StatusCode, serde_json::Value)> {
        for entry in managed.iter_mut() {
            refresh_child_snapshot(entry).await;
        }
        let shared = shared_ops(managed);
        shared.update(
            compute_startup_stage(managed),
            managed.iter().map(|entry| entry.snapshot.clone()).collect(),
        );
        let supervisor = spawn_supervisor_ops((Ipv4Addr::LOCALHOST, 0).into(), shared).await?;
        let (status, body) = crate::ops::http_get_localhost(supervisor.local_addr()?, "/readyz")
            .await
            .map_err(|error| eyre::eyre!(error))?;
        supervisor.shutdown().await?;
        Ok((status, serde_json::from_str(&body)?))
    }

    /// A reader serving a stale pair admits traffic, so the supervisor stays
    /// ready and reports the cause the child serialized.
    #[tokio::test]
    async fn a_stale_serving_pair_keeps_the_aggregate_ready_with_its_cause() -> eyre::Result<()> {
        let readiness = zinder_runtime::Readiness::new(
            zinder_runtime::ReadinessState::serving_pair_stale(2, 42, Some(109)),
        );
        let query = zinder_runtime::spawn_ops_endpoint(
            (Ipv4Addr::LOCALHOST, 0).into(),
            zinder_runtime::OpsServer {
                service_name: "query",
                service_version: env!("CARGO_PKG_VERSION"),
                network_name: "zcash-regtest",
                advertised_capabilities: std::sync::Arc::from([]),
            },
            readiness,
        )
        .await?;
        let mut managed = vec![polled_child(ServiceRole::Query, query.local_addr()?)];

        let (status, body) = aggregate_readyz(&mut managed).await?;
        query.shutdown().await?;

        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "ready");
        assert_eq!(body["roles"][0]["state"], "ready");
        assert_eq!(
            body["roles"][0]["cause"],
            serde_json::json!({
                "serving_pair_stale": { "lag_chain_epochs": 2, "staleness_seconds": 42 }
            })
        );
        assert_eq!(body["roles"][0]["current_height"], 109);
        Ok(())
    }

    /// The child's HTTP status decides readiness when the supervisor cannot
    /// read its body, and the role names the unreadable body.
    #[tokio::test]
    #[allow(
        clippy::disallowed_methods,
        reason = "test fixture serves an ephemeral loopback router without production HttpListenerLimits"
    )]
    async fn an_unreadable_child_body_keeps_its_status_and_is_named() -> eyre::Result<()> {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let child_addr = listener.local_addr()?;
        let child = tokio::spawn(async move {
            let router = axum::Router::new().route(
                "/readyz",
                axum::routing::get(|| async { (StatusCode::OK, "{\"status\": 7}") }),
            );
            axum::serve(listener, router).await
        });
        let mut managed = vec![polled_child(ServiceRole::Ingest, child_addr)];

        let (status, body) = aggregate_readyz(&mut managed).await?;
        child.abort();

        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["roles"][0]["state"], "ready");
        assert!(
            body["roles"][0]["detail"]
                .as_str()
                .is_some_and(|detail| detail.starts_with("unreadable /readyz body: ")),
            "{body}"
        );
        Ok(())
    }

    /// A child running `script`, with the failure scope its role has in the
    /// `explorer` preset's writer plan.
    fn managed_child(role: ServiceRole, script: &str) -> std::io::Result<ManagedChild> {
        let launched = [
            ServiceRole::Ingest,
            ServiceRole::Materializer,
            ServiceRole::Projector,
        ];
        let failure_scope = role.failure_scope(&launched);
        let required_for_readyz = role.required_for_readyz(&launched);
        let process = tokio::process::Command::new("sh")
            .arg("-c")
            .arg(script)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let ops_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9);
        Ok(ManagedChild {
            spec: RoleLaunchSpec {
                role,
                non_secret_toml: String::new(),
                secret_env: std::collections::BTreeMap::new(),
                failure_scope,
                required_for_readyz,
                validation_config: zinder_runtime::ZinderConfig::default(),
            },
            // A restart runs `sh run <role> ...`, which exits at once.
            program: PathBuf::from("/bin/sh"),
            config_file: PathBuf::new(),
            ops_addr,
            process: Some(process),
            snapshot: RoleOpsSnapshot::starting(role, required_for_readyz, None),
            restart: RestartState::new(RestartPolicy::DEFAULT),
            #[cfg(target_os = "linux")]
            isolated_process_group: false,
        })
    }

    fn shared_ops(managed: &[ManagedChild]) -> SharedOpsState {
        SharedOpsState::new(
            "index",
            "explorer",
            "zcash-regtest",
            managed.iter().map(|entry| entry.snapshot.clone()).collect(),
        )
    }

    #[tokio::test]
    async fn a_materializer_exit_awaits_its_restart_while_the_wallet_roles_keep_running()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut managed = vec![
            managed_child(ServiceRole::Materializer, "exit 3")?,
            managed_child(ServiceRole::Projector, "sleep 30")?,
        ];
        let shared = shared_ops(&managed);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !managed[0].is_down() {
            poll_children_and_publish(&mut managed, &shared, &CancellationToken::new()).await?;
            if tokio::time::Instant::now() >= deadline {
                return Err("the materializer exit was never observed".into());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        poll_children_and_publish(&mut managed, &shared, &CancellationToken::new()).await?;

        assert_eq!(managed[0].snapshot.state, "restarting");
        assert_eq!(managed[0].snapshot.restart_attempt, Some(1));
        let projector = managed[1]
            .process
            .as_mut()
            .ok_or("the projector process must stay supervised")?;
        assert!(
            projector.try_wait()?.is_none(),
            "the projector keeps running"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_wallet_role_exit_still_drains_the_group() -> Result<(), Box<dyn std::error::Error>> {
        let mut managed = vec![
            managed_child(ServiceRole::Materializer, "sleep 30")?,
            managed_child(ServiceRole::Projector, "exit 4")?,
        ];
        let shared = shared_ops(&managed);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            match poll_children_and_publish(&mut managed, &shared, &CancellationToken::new()).await
            {
                Err(SupervisorError::ChildExited { role, .. }) => {
                    assert_eq!(role, ServiceRole::Projector.label());
                    return Ok(());
                }
                Err(error) => return Err(error.into()),
                Ok(()) if tokio::time::Instant::now() >= deadline => {
                    return Err("the projector exit was never observed".into());
                }
                Ok(()) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    }

    /// Plans `zinder serve --preset wallet` on a Regtest data directory
    /// under `sandbox`.
    fn wallet_serve_plan(sandbox: &Path) -> eyre::Result<SupervisionPlan> {
        serve_plan(sandbox, crate::cli::Preset::Wallet)
    }

    /// Plans `zinder serve --preset <preset>` on a Regtest data directory
    /// under `sandbox`.
    fn serve_plan(sandbox: &Path, preset: crate::cli::Preset) -> eyre::Result<SupervisionPlan> {
        let config_path = sandbox.join("zinder.toml");
        std::fs::write(
            &config_path,
            format!(
                concat!(
                    "[network]\nname = \"zcash-regtest\"\n",
                    "[storage]\ndata_dir = \"{}\"\n",
                    "[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n",
                    "[node.auth]\nmethod = \"basic\"\nusername = \"zebra\"\npassword = \"zebra\"\n",
                ),
                sandbox.join("data").display()
            ),
        )?;
        let scope = crate::config::ConfigScope::serve(crate::cli::ConfigScopeArgs {
            preset: Some(preset),
            readers_only: false,
            full_blocks: false,
            data_dir: None,
            config_path: Some(config_path),
        });
        Ok(crate::config::prepare_supervision_plan_with_env(
            &scope,
            std::iter::empty::<(String, String)>(),
        )?)
    }

    fn planned_wallet_path(plan: &SupervisionPlan) -> eyre::Result<&Path> {
        plan.wallet_path
            .as_deref()
            .ok_or_else(|| eyre::eyre!("the wallet preset plans a wallet primary"))
    }

    /// Publishes a canonical store and a READY wallet primary projected from
    /// it at `wallet_path`.
    fn publish_ready_wallet(
        wallet_path: &Path,
    ) -> eyre::Result<(zinder_wallet_projection::WalletCanonicalSourceIdentity, u32)> {
        let chain =
            zinder_testkit::ChainFixture::new(zinder_core::Network::ZcashRegtest).extend_blocks(2);
        let canonical = zinder_testkit::CanonicalWriterFixture::publish(
            &zinder_testkit::CanonicalBaseline::new(&chain),
            &zinder_testkit::sample_regtest_upgrade_activations(),
        )?;
        let primary = canonical.canonical_primary()?;
        let reorg_depth = primary.reorg_policy().reorg_window_blocks();
        let ready = zinder_wallet_rocksdb::build_wallet_from_canonical(
            primary,
            wallet_path,
            zinder_wallet_rocksdb::RocksDbWalletBuildOptions {
                supported_reorg_depth: reorg_depth,
                ..zinder_wallet_rocksdb::RocksDbWalletBuildOptions::for_local_tests()
            },
        )?;
        Ok((
            zinder_wallet_projection::WalletCanonicalSourceIdentity::from_ready_evidence(
                ready.store.ready_evidence(),
            ),
            reorg_depth,
        ))
    }

    /// A restart finds the wallet primary READY, so the readers start while
    /// the projector still reports not ready and admit their first pair
    /// while the canonical writer reopens.
    #[tokio::test]
    async fn readers_start_on_a_ready_wallet_primary_before_the_projector_is_ready()
    -> eyre::Result<()> {
        let sandbox = TempDir::new()?;
        let plan = wallet_serve_plan(sandbox.path())?;
        publish_ready_wallet(planned_wallet_path(&plan)?)?;
        let mut managed = [polled_child(
            ServiceRole::Projector,
            (Ipv4Addr::LOCALHOST, 0).into(),
        )];
        let shared = shared_ops(&managed);
        let gate = StartupGate::after(ServiceRole::Projector, &plan);

        tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_gate(&mut managed, 0, &gate, &shared, &CancellationToken::new()),
        )
        .await
        .map_err(|_| eyre::eyre!("readers waited for the projector to report ready"))??;

        assert!(!managed[0].snapshot.ready);
        Ok(())
    }

    /// A first build keeps the readers back until the projector publishes
    /// the wallet primary, so no reader opens a BUILDING store.
    #[tokio::test]
    async fn an_absent_or_building_wallet_primary_holds_the_readers_back() -> eyre::Result<()> {
        let sandbox = TempDir::new()?;
        let plan = wallet_serve_plan(sandbox.path())?;
        let wallet_path = planned_wallet_path(&plan)?;
        let gate = StartupGate::after(ServiceRole::Projector, &plan);
        assert!(!gate_satisfied(&gate).await?);

        let ready_path = sandbox.path().join("ready-wallet");
        let (identity, reorg_depth) = publish_ready_wallet(&ready_path)?;
        if let Some(parent) = wallet_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        drop(
            zinder_wallet_rocksdb::RocksDbWalletBuildStore::create_fresh(
                wallet_path,
                zinder_core::Network::ZcashRegtest,
                zinder_wallet_projection::WalletProjectionBuildPlan::new(identity.settled_tip()),
                reorg_depth,
                zinder_store::RocksDbResourceBudget::for_local_tests(),
            )?,
        );
        assert!(!gate_satisfied(&gate).await?);

        std::fs::rename(wallet_path, sandbox.path().join("building-wallet"))?;
        std::fs::rename(&ready_path, wallet_path)?;
        assert!(gate_satisfied(&gate).await?);
        Ok(())
    }

    /// A wallet primary the probe cannot read, such as one the projector is
    /// discarding, holds the readers back instead of stopping `zinder serve`.
    #[tokio::test]
    async fn an_unreadable_wallet_primary_is_not_ready_yet() -> eyre::Result<()> {
        let sandbox = TempDir::new()?;
        let plan = wallet_serve_plan(sandbox.path())?;
        let wallet_path = planned_wallet_path(&plan)?;
        std::fs::create_dir_all(wallet_path)?;
        std::fs::write(wallet_path.join("CURRENT"), "MANIFEST-000001\n")?;
        assert!(RocksDbWalletSecondary::primary_is_ready(wallet_path, plan.network).is_err());

        let gate = StartupGate::after(ServiceRole::Projector, &plan);
        assert!(!gate_satisfied(&gate).await?);
        assert_eq!(gate.poll_interval(), STORE_POLL_INTERVAL);
        Ok(())
    }

    /// On the `explorer` preset only the Explorer waits for Query's
    /// listener, so both wallet-serving readers start on the wallet READY
    /// gate and overlap the writer's reopen.
    #[test]
    fn only_the_explorer_waits_for_the_query_listener() -> eyre::Result<()> {
        let sandbox = TempDir::new()?;
        let plan = serve_plan(sandbox.path(), crate::cli::Preset::Explorer)?;
        let mut waits_for_a_listener = false;
        let mut checked = 0;
        for spec in &plan.roles {
            if matches!(
                spec.role,
                ServiceRole::Query | ServiceRole::CompatLightwalletd
            ) {
                assert!(
                    !waits_for_a_listener,
                    "{} waits for a listener",
                    spec.role.label()
                );
                checked += 1;
            } else if spec.role == ServiceRole::Explorer {
                assert!(
                    waits_for_a_listener,
                    "the Explorer starts before Query listens"
                );
                checked += 1;
            }
            waits_for_a_listener |= matches!(
                StartupGate::after(spec.role, &plan),
                StartupGate::TcpEndpoint { .. }
            );
        }
        assert_eq!(checked, 3);
        Ok(())
    }

    /// Writes an executable stand-in for the `zinder` binary that runs
    /// `body` whatever role it is asked to run.
    fn role_program(dir: &Path, name: &str, body: &str) -> io::Result<PathBuf> {
        use std::os::unix::fs::PermissionsExt as _;
        let path = dir.join(name);
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n"))?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))?;
        Ok(path)
    }

    /// Restarts at once and gives up after `limit` restarts in a row.
    const fn quick_restarts(limit: u32) -> RestartPolicy {
        RestartPolicy {
            first_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(40),
            limit,
            stable_after: Duration::from_secs(3600),
        }
    }

    /// Starts a stand-in for `spec`'s role: `program` as its process, and an
    /// ops endpoint that reports ready and advertises `capabilities`. The
    /// endpoint outlives the process, so a restarted process answers again.
    async fn running_role(
        spec: &RoleLaunchSpec,
        program: &Path,
        capabilities: &[&'static str],
    ) -> eyre::Result<(ManagedChild, zinder_runtime::OpsEndpointHandle)> {
        let endpoint = zinder_runtime::spawn_ops_endpoint(
            (Ipv4Addr::LOCALHOST, 0).into(),
            zinder_runtime::OpsServer {
                service_name: spec.role.service_name(),
                service_version: env!("CARGO_PKG_VERSION"),
                network_name: "zcash-regtest",
                advertised_capabilities: Arc::from(capabilities),
            },
            zinder_runtime::Readiness::new(zinder_runtime::ReadinessState::ready(None)),
        )
        .await?;
        let ops_addr = endpoint.local_addr()?;
        let mut child = ManagedChild {
            spec: spec.clone(),
            program: program.to_path_buf(),
            config_file: PathBuf::new(),
            ops_addr,
            process: None,
            snapshot: RoleOpsSnapshot::starting(
                spec.role,
                spec.required_for_readyz,
                Some(ops_addr),
            ),
            restart: RestartState::new(quick_restarts(5)),
            #[cfg(target_os = "linux")]
            isolated_process_group: false,
        };
        child.start()?;
        Ok((child, endpoint))
    }

    /// Answers `path` on the supervisor's operational endpoint over `shared`.
    async fn supervisor_get(
        shared: &SharedOpsState,
        path: &str,
    ) -> eyre::Result<(StatusCode, serde_json::Value)> {
        let supervisor =
            spawn_supervisor_ops((Ipv4Addr::LOCALHOST, 0).into(), shared.clone()).await?;
        let (status, body) = crate::ops::http_get_localhost(supervisor.local_addr()?, path)
            .await
            .map_err(|error| eyre::eyre!(error))?;
        supervisor.shutdown().await?;
        Ok((status, serde_json::from_str(&body)?))
    }

    fn readyz_role(
        readyz: &serde_json::Value,
        role: ServiceRole,
    ) -> eyre::Result<&serde_json::Value> {
        readyz["roles"]
            .as_array()
            .and_then(|roles| roles.iter().find(|entry| entry["role"] == role.label()))
            .ok_or_else(|| eyre::eyre!("{} is missing from /readyz", role.label()))
    }

    fn advertises(healthz: &serde_json::Value, capability: &str) -> bool {
        healthz["capabilities"]
            .as_array()
            .is_some_and(|capabilities| capabilities.iter().any(|entry| entry == capability))
    }

    /// Polls `managed` until `role` runs ready again, and returns the
    /// supervisor's `/healthz` then.
    async fn await_ready_again(
        managed: &mut [ManagedChild],
        shared: &SharedOpsState,
        role: ServiceRole,
    ) -> eyre::Result<serde_json::Value> {
        let index = managed
            .iter()
            .position(|entry| entry.spec.role == role)
            .ok_or_else(|| eyre::eyre!("{} is not planned", role.label()))?;
        poll_until_state(managed, shared, index, "ready").await??;
        Ok(supervisor_get(shared, "/healthz").await?.1)
    }

    /// Kills the running `role` in `managed` and polls until the supervisor
    /// holds it down.
    async fn kill_and_await_down(
        managed: &mut [ManagedChild],
        shared: &SharedOpsState,
        role: ServiceRole,
    ) -> eyre::Result<()> {
        let index = managed
            .iter()
            .position(|entry| entry.spec.role == role)
            .ok_or_else(|| eyre::eyre!("{} is not planned", role.label()))?;
        managed[index]
            .process
            .as_mut()
            .ok_or_else(|| eyre::eyre!("{} is not running", role.label()))?
            .start_kill()?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !managed[index].is_down() {
            poll_children_and_publish(managed, shared, &CancellationToken::new()).await?;
            if tokio::time::Instant::now() >= deadline {
                return Err(eyre::eyre!("the {} exit was never observed", role.label()));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    }

    /// Killing the Explorer or Cipherscan in the `RocksDB` `explorer` preset
    /// leaves the wallet ready, and the supervisor restarts the killed role.
    ///
    /// Neither role holds the supervisor's `/readyz`. An exit withdraws only
    /// that role's routes: every other role keeps running and advertising
    /// its capabilities, and the supervisor's `/readyz` stays ready. After
    /// the restart delay, the role runs again and its routes return.
    #[tokio::test]
    async fn killing_the_explorer_or_cipherscan_leaves_the_wallet_ready_and_restarts_it()
    -> eyre::Result<()> {
        use zinder_proto::capabilities::{
            CHAIN_READ_VISIBLE_TIP_BLOCK_V1, EXPLORER_SERVER_INFO_V1,
        };

        let sandbox = TempDir::new()?;
        let plan = serve_plan(sandbox.path(), crate::cli::Preset::Explorer)?;
        let program = role_program(sandbox.path(), "role.sh", "exec sleep 30")?;
        for killed in [ServiceRole::Explorer, ServiceRole::CompatCipherscan] {
            // Cipherscan advertises no capability, so its exit withdraws none.
            let advertised = killed.definition().advertises_capabilities;
            let mut managed = Vec::new();
            let mut endpoints = Vec::new();
            for spec in &plan.roles {
                let capabilities: &[&'static str] = if spec.role == killed {
                    &[EXPLORER_SERVER_INFO_V1]
                } else {
                    &[CHAIN_READ_VISIBLE_TIP_BLOCK_V1]
                };
                let (child, endpoint) = running_role(spec, &program, capabilities).await?;
                managed.push(child);
                endpoints.push(endpoint);
            }
            let shared = shared_ops(&managed);
            poll_children_and_publish(&mut managed, &shared, &CancellationToken::new()).await?;
            let (status, readyz) = supervisor_get(&shared, "/readyz").await?;
            assert_eq!(status, StatusCode::OK, "{readyz}");
            assert_eq!(readyz_role(&readyz, killed)?["required"], false, "{readyz}");
            let healthz = supervisor_get(&shared, "/healthz").await?.1;
            assert_eq!(advertises(&healthz, EXPLORER_SERVER_INFO_V1), advertised);

            kill_and_await_down(&mut managed, &shared, killed).await?;

            let (status, readyz) = supervisor_get(&shared, "/readyz").await?;
            assert_eq!(status, StatusCode::OK, "{readyz}");
            assert_eq!(readyz["status"], "ready");
            assert_eq!(readyz["phase"], "ready");
            let killed_role = readyz_role(&readyz, killed)?;
            assert_eq!(killed_role["state"], "restarting", "{readyz}");
            assert_eq!(killed_role["restart_attempt"], 1, "{readyz}");
            assert_eq!(killed_role["restarts"], 0, "{readyz}");
            assert!(
                killed_role["last_exit"]
                    .as_str()
                    .is_some_and(|last_exit| last_exit.contains("signal")),
                "{readyz}"
            );
            assert_eq!(killed_role["required"], false, "{readyz}");
            let healthz = supervisor_get(&shared, "/healthz").await?.1;
            assert!(
                !advertises(&healthz, EXPLORER_SERVER_INFO_V1),
                "the killed {} still advertises its capability",
                killed.label()
            );
            assert!(
                advertises(&healthz, CHAIN_READ_VISIBLE_TIP_BLOCK_V1),
                "{healthz}"
            );
            for entry in &mut managed {
                if entry.spec.role != killed {
                    let process = entry
                        .process
                        .as_mut()
                        .ok_or_else(|| eyre::eyre!("{} was dropped", entry.spec.role.label()))?;
                    assert!(
                        process.try_wait()?.is_none(),
                        "{} stopped",
                        entry.spec.role.label()
                    );
                }
            }

            let healthz = await_ready_again(&mut managed, &shared, killed).await?;
            assert_eq!(advertises(&healthz, EXPLORER_SERVER_INFO_V1), advertised);
            let (status, readyz) = supervisor_get(&shared, "/readyz").await?;
            assert_eq!(status, StatusCode::OK, "{readyz}");
            let restarted = readyz_role(&readyz, killed)?;
            assert_eq!(restarted["state"], "ready", "{readyz}");
            assert_eq!(restarted["restarts"], 1, "{readyz}");
            assert!(restarted.get("restart_attempt").is_none(), "{readyz}");
            for endpoint in endpoints {
                endpoint.shutdown().await?;
            }
        }
        Ok(())
    }

    /// The Explorer as the deployment's only PostgreSQL reader stops the
    /// deployment when it exits, so the supervisor withdraws readiness.
    #[tokio::test]
    async fn the_explorer_as_the_only_postgres_reader_withdraws_readiness_when_it_exits()
    -> eyre::Result<()> {
        let scope = crate::config::ConfigScope::serve(crate::cli::ConfigScopeArgs {
            preset: Some(crate::cli::Preset::Explorer),
            readers_only: true,
            full_blocks: false,
            data_dir: None,
            config_path: None,
        });
        let plan = crate::config::prepare_supervision_plan_with_env(
            &scope,
            [
                ("ZINDER_NETWORK__NAME", "zcash-testnet"),
                ("ZINDER_NODE__JSON_RPC_ADDR", "http://127.0.0.1:18232"),
                ("ZINDER_STORAGE__ENGINE", "postgres"),
                ("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable"),
                (
                    "ZINDER_STORAGE__POSTGRES__READ_URL",
                    "postgres://reader:read-secret@127.0.0.1:6432/zinder",
                ),
                ("ZINDER_STORAGE__SEGMENT_STORE__BACKEND", "s3"),
                (
                    "ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT",
                    "https://r2.example.invalid",
                ),
                ("ZINDER_STORAGE__SEGMENT_STORE__BUCKET", "zinder-segments"),
                ("ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID", "s3-key"),
                (
                    "ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY",
                    "s3-secret",
                ),
            ]
            .map(|(name, entry)| (name.to_owned(), entry.to_owned())),
        )?;
        let [spec] = plan.roles.as_slice() else {
            return Err(eyre::eyre!("expected one role, planned {:?}", plan.roles));
        };
        assert_eq!(spec.role, ServiceRole::Explorer);
        assert_eq!(spec.failure_scope, FailureScope::Deployment);

        let sandbox = TempDir::new()?;
        let program = role_program(sandbox.path(), "role.sh", "exec sleep 30")?;
        let (child, endpoint) = running_role(spec, &program, &[]).await?;
        let mut managed = vec![child];
        let shared = shared_ops(&managed);
        poll_children_and_publish(&mut managed, &shared, &CancellationToken::new()).await?;
        assert_eq!(supervisor_get(&shared, "/readyz").await?.0, StatusCode::OK);

        managed[0]
            .process
            .as_mut()
            .ok_or_else(|| eyre::eyre!("the Explorer is not running"))?
            .start_kill()?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            match poll_children_and_publish(&mut managed, &shared, &CancellationToken::new()).await
            {
                Err(SupervisorError::ChildExited { role, .. }) => {
                    assert_eq!(role, ServiceRole::Explorer.label());
                    break;
                }
                Err(error) => return Err(error.into()),
                Ok(()) if tokio::time::Instant::now() >= deadline => {
                    return Err(eyre::eyre!("the Explorer exit was never observed"));
                }
                Ok(()) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }

        let (status, readyz) = supervisor_get(&shared, "/readyz").await?;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{readyz}");
        assert_eq!(readyz["status"], "not_ready");
        assert_eq!(readyz["phase"], "failed");
        endpoint.shutdown().await?;
        Ok(())
    }

    /// A role whose failure is its own can exit before its gate opens; the
    /// roles after it then start instead of waiting for it forever.
    #[tokio::test]
    async fn an_isolated_role_that_exits_before_its_gate_opens_releases_the_next_role()
    -> eyre::Result<()> {
        let sandbox = TempDir::new()?;
        let plan = serve_plan(sandbox.path(), crate::cli::Preset::Explorer)?;
        let spec = plan
            .roles
            .iter()
            .find(|spec| spec.role == ServiceRole::Explorer)
            .ok_or_else(|| eyre::eyre!("the explorer preset plans the Explorer"))?;
        let mut managed = [managed_child(ServiceRole::Explorer, "exit 3")?];
        managed[0].spec = spec.clone();
        managed[0].snapshot.required = spec.required_for_readyz;
        assert_eq!(managed[0].spec.failure_scope, FailureScope::Role);
        let gate = StartupGate::after(ServiceRole::Explorer, &plan);
        assert!(matches!(gate, StartupGate::TcpEndpoint { .. }));
        let shared = shared_ops(&managed);

        tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_gate(&mut managed, 0, &gate, &shared, &CancellationToken::new()),
        )
        .await
        .map_err(|_| eyre::eyre!("the next role waited for an exited Explorer"))??;

        assert!(managed[0].is_down());
        Ok(())
    }

    #[test]
    fn restart_delays_double_up_to_the_ceiling_and_stop_at_the_limit() {
        let delays: Vec<_> = (0..=6)
            .map(|attempt| RestartPolicy::DEFAULT.delay(attempt))
            .collect();
        assert_eq!(
            delays,
            [None, Some(1), Some(2), Some(4), Some(8), Some(16), None]
                .map(|secs| secs.map(Duration::from_secs))
        );
        let capped = RestartPolicy {
            limit: 40,
            ..RestartPolicy::DEFAULT
        };
        assert_eq!(capped.delay(6), Some(Duration::from_secs(30)));
        assert_eq!(capped.delay(40), Some(Duration::from_secs(30)));
    }

    /// Polls `managed` until the role at `index` reaches `state`, or until a
    /// poll fails.
    async fn poll_until_state(
        managed: &mut [ManagedChild],
        shared: &SharedOpsState,
        index: usize,
        state: &str,
    ) -> eyre::Result<Result<(), SupervisorError>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while managed[index].snapshot.state != state {
            if let Err(error) =
                poll_children_and_publish(managed, shared, &CancellationToken::new()).await
            {
                return Ok(Err(error));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(eyre::eyre!(
                    "the role never reached `{state}`; it is `{}`",
                    managed[index].snapshot.state
                ));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(Ok(()))
    }

    /// An Explorer that keeps failing stops restarting at the limit and
    /// reports why, while the deployment stays ready.
    #[tokio::test]
    async fn a_role_that_keeps_failing_stays_down_and_reports_why() -> eyre::Result<()> {
        let sandbox = TempDir::new()?;
        let plan = serve_plan(sandbox.path(), crate::cli::Preset::Explorer)?;
        let spec = plan
            .roles
            .iter()
            .find(|spec| spec.role == ServiceRole::Explorer)
            .ok_or_else(|| eyre::eyre!("the explorer preset plans the Explorer"))?;
        let program = role_program(sandbox.path(), "role.sh", "exit 3")?;
        let (mut child, endpoint) = running_role(spec, &program, &[]).await?;
        child.restart.policy = quick_restarts(2);
        let mut managed = [child];
        let shared = shared_ops(&managed);

        poll_until_state(&mut managed, &shared, 0, "exited").await??;
        poll_children_and_publish(&mut managed, &shared, &CancellationToken::new()).await?;

        let (status, readyz) = supervisor_get(&shared, "/readyz").await?;
        assert_eq!(status, StatusCode::OK, "{readyz}");
        let explorer = readyz_role(&readyz, ServiceRole::Explorer)?;
        assert_eq!(explorer["restarts"], 2, "{readyz}");
        assert_eq!(
            explorer["last_exit"], "exited with exit status: 3",
            "{readyz}"
        );
        assert_eq!(
            explorer["detail"],
            "exited with exit status: 3; stopped restarting after 2 restarts in a row",
            "{readyz}"
        );
        assert!(managed[0].process.is_none());

        let supervisor =
            spawn_supervisor_ops((Ipv4Addr::LOCALHOST, 0).into(), shared.clone()).await?;
        let (_, metrics) = crate::ops::http_get_localhost(supervisor.local_addr()?, "/metrics")
            .await
            .map_err(|error| eyre::eyre!(error))?;
        supervisor.shutdown().await?;
        let sample = |name: &str| {
            metrics.lines().find(|line| {
                line.starts_with(&format!("{name}{{"))
                    && line.contains(&format!("role=\"{}\"", ServiceRole::Explorer.label()))
            })
        };
        assert!(
            sample("zinder_supervisor_role_restarts_total")
                .is_some_and(|line| line.ends_with(" 2")),
            "{metrics}"
        );
        assert!(
            sample("zinder_supervisor_role_last_exit_code")
                .is_some_and(|line| line.ends_with(" 3")),
            "{metrics}"
        );
        endpoint.shutdown().await?;
        Ok(())
    }

    /// A role that answers before it advertises anything, as a `PostgreSQL`
    /// `zinder-query` does until it opens the store, joins `/healthz` once it
    /// publishes its capabilities.
    #[tokio::test]
    async fn capabilities_published_after_startup_reach_healthz() -> eyre::Result<()> {
        use zinder_proto::capabilities::CHAIN_READ_VISIBLE_TIP_BLOCK_V1;

        let sandbox = TempDir::new()?;
        let plan = serve_plan(sandbox.path(), crate::cli::Preset::Explorer)?;
        let spec = plan
            .roles
            .iter()
            .find(|spec| spec.role == ServiceRole::Query)
            .ok_or_else(|| eyre::eyre!("the wallet preset plans zinder-query"))?;
        let program = role_program(sandbox.path(), "role.sh", "exec sleep 30")?;
        let (child, endpoint) = running_role(spec, &program, &[]).await?;
        let mut managed = [child];
        let shared = shared_ops(&managed);

        poll_children_and_publish(&mut managed, &shared, &CancellationToken::new()).await?;
        assert_eq!(managed[0].snapshot.state, "ready");
        let healthz = supervisor_get(&shared, "/healthz").await?.1;
        assert!(
            !advertises(&healthz, CHAIN_READ_VISIBLE_TIP_BLOCK_V1),
            "{healthz}"
        );

        endpoint.advertise_capabilities(Arc::from([CHAIN_READ_VISIBLE_TIP_BLOCK_V1]));
        poll_children_and_publish(&mut managed, &shared, &CancellationToken::new()).await?;
        let healthz = supervisor_get(&shared, "/healthz").await?.1;
        assert!(
            advertises(&healthz, CHAIN_READ_VISIBLE_TIP_BLOCK_V1),
            "{healthz}"
        );

        if let Some(mut process) = managed[0].process.take() {
            process.kill().await?;
        }
        endpoint.shutdown().await?;
        Ok(())
    }

    /// A restart that cannot start the process counts toward the limit, and
    /// a role held down at the limit is never started again.
    #[tokio::test]
    async fn a_role_that_cannot_start_again_stays_down_at_the_limit() -> eyre::Result<()> {
        let sandbox = TempDir::new()?;
        let plan = serve_plan(sandbox.path(), crate::cli::Preset::Explorer)?;
        let spec = plan
            .roles
            .iter()
            .find(|spec| spec.role == ServiceRole::Explorer)
            .ok_or_else(|| eyre::eyre!("the explorer preset plans the Explorer"))?;
        let program = role_program(sandbox.path(), "role.sh", "exit 3")?;
        let (mut child, endpoint) = running_role(spec, &program, &[]).await?;
        child.restart.policy = quick_restarts(2);
        child.program = sandbox.path().join("missing");
        let mut managed = [child];
        let shared = shared_ops(&managed);

        poll_until_state(&mut managed, &shared, 0, "exited").await??;
        for _ in 0..5 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            poll_children_and_publish(&mut managed, &shared, &CancellationToken::new()).await?;
        }

        let explorer = &managed[0];
        assert!(explorer.process.is_none());
        assert!(explorer.restart.restart_at.is_none());
        assert_eq!(explorer.snapshot.state, "exited");
        assert_eq!(explorer.snapshot.restarts, 2);
        assert_eq!(explorer.snapshot.last_exit_code, Some(3));
        let detail = explorer.snapshot.detail.as_deref().unwrap_or_default();
        assert!(detail.starts_with("failed to start: "), "{detail}");
        assert!(
            detail.ends_with("; stopped restarting after 2 restarts in a row"),
            "{detail}"
        );
        endpoint.shutdown().await?;
        Ok(())
    }

    /// A run that lasts long enough ends the row of failures, so the next
    /// restart waits the first delay again.
    #[tokio::test]
    async fn a_stable_run_resets_the_restart_delay() -> eyre::Result<()> {
        let sandbox = TempDir::new()?;
        let plan = serve_plan(sandbox.path(), crate::cli::Preset::Explorer)?;
        let spec = plan
            .roles
            .iter()
            .find(|spec| spec.role == ServiceRole::Explorer)
            .ok_or_else(|| eyre::eyre!("the explorer preset plans the Explorer"))?;
        let program = role_program(sandbox.path(), "role.sh", "exec sleep 30")?;
        let (mut child, endpoint) = running_role(spec, &program, &[]).await?;
        child.restart.policy = RestartPolicy {
            stable_after: Duration::from_millis(50),
            ..quick_restarts(5)
        };
        child.restart.failures_in_a_row = 4;
        tokio::time::sleep(Duration::from_millis(60)).await;

        let after = child.record_failure("exited with signal: 9".to_owned(), Some(137));
        assert!(matches!(after, AfterFailure::Restart));
        assert_eq!(child.restart.failures_in_a_row, 1);
        assert_eq!(child.snapshot.restart_attempt, Some(1));

        child.restart.started_at = Some(Instant::now());
        child.record_failure("exited with signal: 9".to_owned(), Some(137));
        assert_eq!(child.restart.failures_in_a_row, 2);
        assert_eq!(child.snapshot.restart_attempt, Some(2));

        if let Some(mut process) = child.process.take() {
            process.kill().await?;
        }
        endpoint.shutdown().await?;
        Ok(())
    }

    /// Lightwalletd compatibility beside `zinder-query` holds `/readyz` while
    /// it restarts, and stops the deployment once it stops restarting, so a
    /// dead `:9067` never stays in rotation.
    #[tokio::test]
    async fn lightwalletd_holds_readiness_while_it_restarts_and_stops_the_deployment_at_the_limit()
    -> eyre::Result<()> {
        let sandbox = TempDir::new()?;
        let _ = wallet_serve_plan(sandbox.path())?;
        let scope = crate::config::ConfigScope::serve(crate::cli::ConfigScopeArgs {
            preset: Some(crate::cli::Preset::Wallet),
            readers_only: true,
            full_blocks: false,
            data_dir: None,
            config_path: Some(sandbox.path().join("zinder.toml")),
        });
        let plan = crate::config::prepare_supervision_plan_with_env(
            &scope,
            std::iter::empty::<(String, String)>(),
        )?;
        let spec = plan
            .roles
            .iter()
            .find(|spec| spec.role == ServiceRole::CompatLightwalletd)
            .ok_or_else(|| eyre::eyre!("the wallet preset plans lightwalletd compatibility"))?;
        assert_eq!(spec.failure_scope, FailureScope::Role);
        assert!(spec.required_for_readyz);
        let running = role_program(sandbox.path(), "running.sh", "exec sleep 30")?;
        let (mut child, endpoint) = running_role(spec, &running, &[]).await?;
        child.restart.policy = RestartPolicy {
            first_delay: Duration::from_secs(3600),
            max_delay: Duration::from_secs(3600),
            ..quick_restarts(1)
        };
        let mut managed = [child];
        let shared = shared_ops(&managed);
        poll_children_and_publish(&mut managed, &shared, &CancellationToken::new()).await?;
        assert_eq!(supervisor_get(&shared, "/readyz").await?.0, StatusCode::OK);

        kill_and_await_down(&mut managed, &shared, ServiceRole::CompatLightwalletd).await?;
        let (status, readyz) = supervisor_get(&shared, "/readyz").await?;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{readyz}");
        assert_eq!(
            readyz_role(&readyz, ServiceRole::CompatLightwalletd)?["state"],
            "restarting"
        );

        managed[0].program = role_program(sandbox.path(), "failing.sh", "exit 4")?;
        managed[0].restart.restart_at = Some(Instant::now());
        let outcome = poll_until_state(&mut managed, &shared, 0, "never").await?;
        let Err(SupervisorError::RestartsExhausted { role, restarts, .. }) = outcome else {
            return Err(eyre::eyre!(
                "expected the deployment to stop, got {outcome:?}"
            ));
        };
        assert_eq!(role, ServiceRole::CompatLightwalletd.label());
        assert_eq!(restarts, 1);
        let (status, readyz) = supervisor_get(&shared, "/readyz").await?;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{readyz}");
        assert_eq!(readyz["phase"], "failed", "{readyz}");
        endpoint.shutdown().await?;
        Ok(())
    }

    #[test]
    fn postgres_probe_error_classifier_rejects_fatal_and_privilege_errors() -> eyre::Result<()> {
        use zinder_postgres::PostgresStoreError;

        let fatal_cases = [
            PostgresStoreError::Config {
                reason: "bad config".to_owned(),
            },
            PostgresStoreError::Tls {
                reason: "bad cert".to_owned(),
            },
            PostgresStoreError::AdmissionRefused {
                reason: "wrong network".to_owned(),
            },
            PostgresStoreError::NetworkUpgradeScheduleConflict {
                admitted_revision: 1,
                canonical_tip_height: zinder_core::BlockHeight::new(5),
            },
            PostgresStoreError::WalletProjectionCorrupt {
                reason: "bad row".to_owned(),
            },
            PostgresStoreError::Sql {
                operation: "probing wallet_control",
                code: Some("42501".to_owned()),
                detail: "permission denied for schema wallet".to_owned(),
            },
        ];
        for err in fatal_cases {
            let classified =
                classify_postgres_probe_error(err, "postgres wallet readiness probe failed");
            assert!(
                matches!(classified, Err(SupervisorError::PostgresStoreProbe(_))),
                "{classified:?}"
            );
        }

        let transient = PostgresStoreError::Connect {
            operation: "dialing postgres",
            detail: "connection refused".to_owned(),
        };
        assert!(!classify_postgres_probe_error(transient, "retrying")?);
        Ok(())
    }

    #[tokio::test]
    async fn postgres_wallet_gate_fails_closed_on_invalid_pool_config() -> eyre::Result<()> {
        let mut pool_config = zinder_postgres::PostgresPoolConfig::new(
            secrecy::SecretString::from("not-a-valid-url".to_owned()),
            "wallet",
        );
        pool_config.ssl_mode = zinder_postgres::PostgresSslMode::Disable;
        let gate = StartupGate::PostgresWalletReady {
            pool_config,
            network: zinder_core::Network::ZcashRegtest,
            probe_pool: tokio::sync::OnceCell::new(),
        };
        let outcome = gate_satisfied(&gate).await;
        assert!(
            matches!(
                outcome,
                Err(SupervisorError::PostgresStoreProbe(
                    zinder_postgres::PostgresStoreError::Config { .. }
                ))
            ),
            "{outcome:?}"
        );
        Ok(())
    }
}
