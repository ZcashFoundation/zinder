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
use zinder_store::{CanonicalStoreError, RocksDbCanonicalStore, is_missing_table_file_error};
use zinder_wallet_rocksdb::{RocksDbWalletError, RocksDbWalletSecondary, WalletPrimaryState};

use crate::{
    cli::ServiceRole,
    config::{RoleLaunchSpec, SupervisionPlan},
    ops::{
        RoleOpsSnapshot, SharedOpsState, StartupStage, SupervisorOpsError, SupervisorOpsHandle,
        fetch_child_capabilities, fetch_child_readyz, fetch_child_served_chain,
        spawn_supervisor_ops,
    },
};

const STARTUP_POLL_INTERVAL: Duration = Duration::from_millis(100);
const STORE_POLL_INTERVAL: Duration = Duration::from_secs(1);
const STORE_PROBE_ATTEMPTS: u8 = 3;
const STEADY_POLL_INTERVAL: Duration = Duration::from_millis(250);
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(20);
/// Longest the Explorer waits for a view store before it starts serving only
/// its canonical methods, as it does when it refuses a store.
const VIEW_STORE_SETTLE_TIMEOUT: Duration = Duration::from_secs(120);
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
    /// Failed to read wallet store readiness before launching readers.
    #[error("wallet startup readiness probe failed: {0}")]
    WalletStoreProbe(#[from] RocksDbWalletError),
    /// The wallet store is FENCED, so no reader can serve it.
    #[error(
        "the wallet store at {} is FENCED at settled height {fence_height}: it covers a settled canonical prefix with no canonical epoch or chain event, and no Zinder runtime advances a FENCED store to READY; stop Zinder, move the wallet.path directory aside or remove it, and restart the projector to rebuild a READY wallet",
        .path.display()
    )]
    WalletStoreFenced {
        /// Wallet primary path the readers were configured with.
        path: PathBuf,
        /// Last canonical height the FENCED store projects.
        fence_height: u32,
    },
    /// Failed to resolve or spawn the `zinder` binary for a child role.
    #[error("failed to launch child role `{role}`: {source}")]
    Spawn {
        /// Role label that failed to launch.
        role: &'static str,
        /// Underlying OS spawn error.
        #[source]
        source: std::io::Error,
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

struct ManagedChild {
    spec: RoleLaunchSpec,
    config_file: PathBuf,
    ops_addr: SocketAddr,
    process: Option<tokio::process::Child>,
    snapshot: RoleOpsSnapshot,
    #[cfg(target_os = "linux")]
    isolated_process_group: bool,
}

enum StartupGate {
    None,
    CanonicalPrimaryAndControl {
        canonical_path: PathBuf,
        control_addr: SocketAddr,
    },
    ProjectorReady,
    /// The view store has its manifest recorded, the supervised materializer
    /// exited and was dropped, or the wait reached its bound.
    ViewStoreSettled {
        view_store_path: PathBuf,
        wait_until: tokio::time::Instant,
    },
    TcpEndpoint {
        addr: SocketAddr,
    },
}

/// Runs the supervisor lifecycle: T=0 ops endpoint, phased child startup, readiness polling, and bounded shutdown.
pub async fn run_supervision(plan: SupervisionPlan) -> Result<(), SupervisorError> {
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
        runtime_dir.path(),
        &ops_ports,
        isolate_tls_children(&reload),
    )?;
    let exe_path = std::env::current_exe()?;
    let run_outcome =
        match start_children(&exe_path, &plan, &mut managed, &shared_ops, &cancel).await {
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
            config_file,
            ops_addr,
            process: None,
            snapshot,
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
    exe_path: &Path,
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
        let gate_before = startup_gate_before(role, &plan.canonical_path);
        wait_for_gate(managed, &gate_before, shared_ops, cancel).await?;
        if cancel.is_cancelled() {
            return Ok(());
        }
        if let StartupGate::ViewStoreSettled {
            view_store_path, ..
        } = &gate_before
            && !view_store_path.join("CURRENT").exists()
        {
            tracing::warn!(
                target: "zinder::supervisor",
                role = role.label(),
                view_store_path = %view_store_path.display(),
                "starting the Explorer without a view store; it serves only canonical methods until it restarts over built views"
            );
        }
        // Linux ties parent-death signals to the spawning thread. Spawn on the main thread.
        let child = spawn_role_process(exe_path, &managed[idx])?;
        managed[idx].process = Some(child);
        tracing::info!(
            target: "zinder::supervisor",
            role = role.label(),
            ops_addr = %managed[idx].ops_addr,
            "spawned supervised role"
        );
        let gate = startup_gate_after(role, plan);
        wait_for_gate(managed, &gate, shared_ops, cancel).await?;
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
        poll_children_and_publish(managed, shared_ops).await?;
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
        config.query.tls.is_some() || config.compat.tls.is_some() || config.explorer.tls.is_some()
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
            .compat
            .tls
            .as_ref()
            .is_some_and(zinder_runtime::PublicGrpcTlsSection::has_files)
        || config
            .explorer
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
        if fetch_child_readyz(entry.ops_addr).await.is_some()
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
            reader_wallet_admissible(
                &wallet_path,
                RocksDbWalletSecondary::primary_state(&wallet_path, network)?,
            )
        })
        .await?;
    }
    Ok(())
}

/// Decides whether readers can start against the wallet primary.
///
/// An unpublished store is waited for. A FENCED store is refused, because
/// readers never serve it and nothing in a readers-only deployment advances it.
fn reader_wallet_admissible(
    wallet_path: &Path,
    state: WalletPrimaryState,
) -> Result<bool, SupervisorError> {
    match state {
        WalletPrimaryState::Ready => Ok(true),
        WalletPrimaryState::Fenced(fence) => Err(SupervisorError::WalletStoreFenced {
            path: wallet_path.to_path_buf(),
            fence_height: fence.through().height.value(),
        }),
        WalletPrimaryState::Unpublished | _ => Ok(false),
    }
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
    )
}

fn startup_gate_after(role: ServiceRole, plan: &SupervisionPlan) -> StartupGate {
    match role {
        ServiceRole::Ingest => plan
            .ingest_control_addr
            .map_or(StartupGate::None, |control_addr| {
                StartupGate::CanonicalPrimaryAndControl {
                    canonical_path: plan.canonical_path.clone(),
                    control_addr: loopback_connect_addr(control_addr),
                }
            }),
        ServiceRole::Projector => StartupGate::ProjectorReady,
        ServiceRole::Query => {
            plan.query_listen_addr
                .map_or(StartupGate::None, |addr| StartupGate::TcpEndpoint {
                    addr: loopback_connect_addr(addr),
                })
        }
        ServiceRole::Explorer => {
            plan.explorer_listen_addr
                .map_or(StartupGate::None, |addr| StartupGate::TcpEndpoint {
                    addr: loopback_connect_addr(addr),
                })
        }
        // Nothing waits for the materializer except the Explorer, whose gate
        // runs before it spawns.
        ServiceRole::Materializer
        | ServiceRole::CompatLightwalletd
        | ServiceRole::CompatCipherscan => StartupGate::None,
    }
}

/// Returns what must hold before `role` spawns.
///
/// Only the Explorer waits on view work: it opens the view store once, at
/// startup, so it waits until the materializer has recorded the store's
/// manifest, a supervised materializer has exited, or
/// [`VIEW_STORE_SETTLE_TIMEOUT`] passes, and then serves its canonical methods
/// if the store is absent or refused. The bound matters
/// under `--readers-only`, where no supervised materializer can exit. Wallet
/// roles never wait on view work.
fn startup_gate_before(role: ServiceRole, canonical_path: &Path) -> StartupGate {
    if role == ServiceRole::Explorer {
        StartupGate::ViewStoreSettled {
            view_store_path: canonical_path
                .join(zinder_materialized_views::MATERIALIZED_VIEW_STORE_SUBDIR),
            wait_until: tokio::time::Instant::now() + VIEW_STORE_SETTLE_TIMEOUT,
        }
    } else {
        StartupGate::None
    }
}

/// Returns whether the view store at `path` exists with its manifest
/// recorded, so the Explorer opening it sees the materializer's admission.
async fn view_store_manifest_recorded(path: &Path) -> bool {
    if !path.join("CURRENT").exists() {
        return false;
    }
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        zinder_materialized_views::MaterializedViewStore::manifest_recorded_at_path(path)
    })
    .await
    .unwrap_or(false)
}

/// Roles whose unexpected exit the supervisor drops instead of draining the
/// group, because no other role depends on them.
const fn role_is_optional(role: ServiceRole) -> bool {
    matches!(role, ServiceRole::Materializer)
}

async fn wait_for_gate(
    managed: &mut [ManagedChild],
    gate: &StartupGate,
    shared_ops: &SharedOpsState,
    cancel: &CancellationToken,
) -> Result<(), SupervisorError> {
    while !cancel.is_cancelled() {
        poll_children_and_publish(managed, shared_ops).await?;
        if gate_satisfied(gate, managed.iter().map(|entry| &entry.snapshot)).await {
            return Ok(());
        }
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep(STARTUP_POLL_INTERVAL) => {}
        }
    }
    Ok(())
}

async fn gate_satisfied<'a>(
    gate: &StartupGate,
    mut snapshots: impl Iterator<Item = &'a RoleOpsSnapshot>,
) -> bool {
    match gate {
        StartupGate::None => true,
        StartupGate::CanonicalPrimaryAndControl {
            canonical_path,
            control_addr,
        } => {
            canonical_path.join("CURRENT").exists()
                && TcpStream::connect(*control_addr).await.is_ok()
        }
        StartupGate::ProjectorReady => {
            snapshots.any(|snapshot| snapshot.role_kind == ServiceRole::Projector && snapshot.ready)
        }
        StartupGate::ViewStoreSettled {
            view_store_path,
            wait_until,
        } => {
            view_store_manifest_recorded(view_store_path).await
                || tokio::time::Instant::now() >= *wait_until
                || snapshots.any(|snapshot| {
                    snapshot.role_kind == ServiceRole::Materializer && snapshot.state == "exited"
                })
        }
        StartupGate::TcpEndpoint { addr } => TcpStream::connect(*addr).await.is_ok(),
    }
}

fn spawn_role_process(
    exe_path: &Path,
    entry: &ManagedChild,
) -> Result<tokio::process::Child, SupervisorError> {
    let mut cmd = Command::new(exe_path);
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
) -> Result<(), SupervisorError> {
    let mut exited_role: Option<(&'static str, ExitStatus)> = None;
    for entry in managed.iter_mut() {
        let Some(child) = entry.process.as_mut() else {
            continue;
        };
        match child.try_wait() {
            Ok(Some(status)) => {
                "exited".clone_into(&mut entry.snapshot.state);
                entry.snapshot.ready = false;
                entry.snapshot.served_chain = None;
                entry.snapshot.detail = Some(format!("exited with {status}"));
                if role_is_optional(entry.spec.role) {
                    tracing::error!(
                        target: "zinder::supervisor",
                        role = entry.spec.role.label(),
                        status = %status,
                        "supervised optional role exited; the other roles keep running"
                    );
                    entry.process = None;
                    continue;
                }
                exited_role = Some((entry.spec.role.label(), status));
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

    if let Some((role, status)) = exited_role {
        let snapshots = managed.iter().map(|entry| entry.snapshot.clone()).collect();
        shared_ops.update(StartupStage::Failed, snapshots);
        return Err(SupervisorError::ChildExited { role, status });
    }

    let stage = compute_startup_stage(managed);
    let snapshots = managed.iter().map(|entry| entry.snapshot.clone()).collect();
    shared_ops.update(stage, snapshots);
    Ok(())
}

async fn refresh_child_snapshot(entry: &mut ManagedChild) {
    let serves_wallet_chain = matches!(
        entry.spec.role,
        ServiceRole::Query | ServiceRole::CompatLightwalletd
    );
    let (readyz, served_chain) = tokio::join!(fetch_child_readyz(entry.ops_addr), async {
        if serves_wallet_chain {
            fetch_child_served_chain(entry.ops_addr).await
        } else {
            None
        }
    });
    entry.snapshot.served_chain = served_chain;
    if let Some((is_ready, payload)) = readyz {
        if !entry.snapshot.capabilities_loaded
            && let Some(capabilities) = fetch_child_capabilities(entry.ops_addr).await
        {
            entry.snapshot.capabilities = capabilities;
            entry.snapshot.capabilities_loaded = true;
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
        entry.snapshot.detail = None;
    } else {
        entry.snapshot.ready = false;
        "starting".clone_into(&mut entry.snapshot.state);
    }
}

fn compute_startup_stage(managed: &[ManagedChild]) -> StartupStage {
    let role_ready = |kind: ServiceRole| -> bool {
        managed
            .iter()
            .find(|entry| entry.spec.role == kind)
            .is_none_or(|entry| entry.snapshot.ready)
    };
    if !role_ready(ServiceRole::Ingest) {
        return StartupStage::BootstrappingCanonical;
    }
    if !role_ready(ServiceRole::Projector) {
        return StartupStage::CatchingUpWalletProjection;
    }
    if !role_ready(ServiceRole::Explorer) {
        return StartupStage::WaitingForExplorerViews;
    }
    if managed
        .iter()
        .any(|entry| entry.spec.required_for_readyz && !entry.snapshot.ready)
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

    use super::*;

    #[tokio::test]
    async fn readers_retry_transient_canonical_probe_errors_within_budget() {
        for failures in [1, STORE_PROBE_ATTEMPTS] {
            let attempts = Arc::new(AtomicU8::new(0));
            let probe_attempts = Arc::clone(&attempts);
            let outcome = wait_for_store_ready(&CancellationToken::new(), move || {
                let attempt = probe_attempts.fetch_add(1, Ordering::Relaxed);
                if attempt < failures {
                    return Err(CanonicalStoreError::PathUnavailable {
                        path: PathBuf::from("canonical"),
                        source: io::Error::from(io::ErrorKind::NotFound),
                    }
                    .into());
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

    fn managed_child(role: ServiceRole, script: &str) -> std::io::Result<ManagedChild> {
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
                required_for_readyz: role != ServiceRole::Materializer,
                validation_config: zinder_runtime::ZinderConfig::default(),
            },
            config_file: PathBuf::new(),
            ops_addr,
            process: Some(process),
            snapshot: RoleOpsSnapshot::starting(role, role != ServiceRole::Materializer, None),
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
    async fn a_materializer_exit_is_dropped_while_the_wallet_roles_keep_running()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut managed = vec![
            managed_child(ServiceRole::Materializer, "exit 3")?,
            managed_child(ServiceRole::Projector, "sleep 30")?,
        ];
        let shared = shared_ops(&managed);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while managed[0].snapshot.state != "exited" {
            poll_children_and_publish(&mut managed, &shared).await?;
            if tokio::time::Instant::now() >= deadline {
                return Err("the materializer exit was never observed".into());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        poll_children_and_publish(&mut managed, &shared).await?;

        assert!(
            managed[0].process.is_none(),
            "the exited materializer is dropped"
        );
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
            match poll_children_and_publish(&mut managed, &shared).await {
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

    #[tokio::test]
    async fn the_explorer_waits_for_the_view_store_or_a_dropped_materializer() -> std::io::Result<()>
    {
        let directory = TempDir::new()?;
        let view_store_path = directory.path().join("materialized-views");
        let gate = StartupGate::ViewStoreSettled {
            view_store_path: view_store_path.clone(),
            wait_until: tokio::time::Instant::now() + Duration::from_secs(600),
        };
        let mut materializer = RoleOpsSnapshot::starting(ServiceRole::Materializer, false, None);
        let projector = RoleOpsSnapshot::starting(ServiceRole::Projector, true, None);

        assert!(!gate_satisfied(&gate, [&materializer, &projector].into_iter()).await);
        "exited".clone_into(&mut materializer.state);
        assert!(gate_satisfied(&gate, [&materializer, &projector].into_iter()).await);

        let starting = RoleOpsSnapshot::starting(ServiceRole::Materializer, false, None);
        std::fs::create_dir(&view_store_path)?;
        std::fs::write(view_store_path.join("CURRENT"), "MANIFEST-000001\n")?;
        assert!(
            !gate_satisfied(&gate, [&starting].into_iter()).await,
            "a CURRENT file without a recorded manifest is not a settled store"
        );
        std::fs::remove_file(view_store_path.join("CURRENT"))?;
        drop(
            zinder_materialized_views::MaterializedViewStore::open_explorer_views(
                &view_store_path,
                zinder_materialized_views::MaterializedViewStoreOptions::default(),
            )
            .map_err(std::io::Error::other)?,
        );
        assert!(gate_satisfied(&gate, [&starting].into_iter()).await);
        Ok(())
    }

    #[tokio::test]
    async fn a_readers_only_explorer_stops_waiting_for_a_view_store_at_the_bound() {
        let directory = std::env::temp_dir().join("zinder-view-store-that-never-appears");
        let pending = StartupGate::ViewStoreSettled {
            view_store_path: directory.clone(),
            wait_until: tokio::time::Instant::now() + Duration::from_secs(600),
        };
        let expired = StartupGate::ViewStoreSettled {
            view_store_path: directory,
            wait_until: tokio::time::Instant::now(),
        };
        let query = RoleOpsSnapshot::starting(ServiceRole::Query, true, None);

        assert!(!gate_satisfied(&pending, [&query].into_iter()).await);
        assert!(
            gate_satisfied(&expired, [&query].into_iter()).await,
            "with no materializer to exit, the bound must release the Explorer"
        );
    }

    #[test]
    fn nothing_but_the_explorer_waits_on_view_work() {
        let canonical_path = Path::new("canonical");
        assert!(role_is_optional(ServiceRole::Materializer));
        assert!(matches!(
            startup_gate_before(ServiceRole::Explorer, canonical_path),
            StartupGate::ViewStoreSettled { ref view_store_path, .. }
                if view_store_path == &canonical_path.join("materialized-views")
        ));
        for role in [
            ServiceRole::Ingest,
            ServiceRole::Materializer,
            ServiceRole::Projector,
            ServiceRole::Query,
            ServiceRole::CompatLightwalletd,
            ServiceRole::CompatCipherscan,
        ] {
            assert!(
                matches!(startup_gate_before(role, canonical_path), StartupGate::None),
                "{} must not wait on view work",
                role.label()
            );
        }
        for role in [
            ServiceRole::Ingest,
            ServiceRole::Projector,
            ServiceRole::Query,
            ServiceRole::CompatLightwalletd,
            ServiceRole::Explorer,
            ServiceRole::CompatCipherscan,
        ] {
            assert!(
                !role_is_optional(role),
                "{} must drain the group",
                role.label()
            );
        }
    }

    #[tokio::test]
    async fn wallet_current_does_not_release_readers_before_projector_is_ready()
    -> std::io::Result<()> {
        let directory = TempDir::new()?;
        let wallet_path = directory.path().join("wallet");
        std::fs::create_dir(&wallet_path)?;
        std::fs::write(wallet_path.join("CURRENT"), "MANIFEST-000001\n")?;
        let gate = StartupGate::ProjectorReady;
        let mut projector = RoleOpsSnapshot::starting(ServiceRole::Projector, true, None);
        let mut ingest = RoleOpsSnapshot::starting(ServiceRole::Ingest, true, None);
        ingest.ready = true;

        assert!(!gate_satisfied(&gate, [&ingest, &projector].into_iter()).await);
        projector.ready = true;
        assert!(gate_satisfied(&gate, [&ingest, &projector].into_iter()).await);
        Ok(())
    }
}
