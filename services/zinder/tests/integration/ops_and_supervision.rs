//! Integration tests for T=0 operational endpoints, `zinder healthcheck`, and process supervision.

use std::{
    io::Read as _,
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use zinder::{
    ops::{RoleOpsSnapshot, SharedOpsState, StartupStage, spawn_supervisor_ops},
    roles::ServiceRole,
};
use zinder_core::Network;
use zinder_materialized_views::{
    BLOCK_SUMMARY_SCHEMA, MaterializedViewStore, MaterializedViewStoreOptions,
};
use zinder_store::RocksDbResourceBudget;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, sample_regtest_upgrade_activations,
};
use zinder_wallet_projection::{WalletCanonicalSourceIdentity, WalletProjectionBuildPlan};
use zinder_wallet_rocksdb::{
    RocksDbWalletBuildOptions, RocksDbWalletBuildStore, build_wallet_from_canonical,
};

fn allocate_free_port() -> eyre::Result<SocketAddr> {
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    Ok(listener.local_addr()?)
}

fn clean_zinder_command(args: &[&str]) -> Command {
    let mut cmd = Command::new(zinder_testkit::bin_exe!("zinder"));
    cmd.args(args);
    for (env_name, _) in std::env::vars_os() {
        if let Some(key) = env_name.to_str()
            && key.starts_with("ZINDER_")
        {
            cmd.env_remove(&env_name);
        }
    }
    cmd
}

async fn http_get(addr: SocketAddr, path: &str) -> eyre::Result<(u16, String)> {
    let mut stream = tokio::net::TcpStream::connect(addr).await?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status_line = text.lines().next().unwrap_or_default();
    let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|digits| digits.parse::<u16>().ok())
        .ok_or_else(|| eyre::eyre!("malformed HTTP status line: {status_line}"))?;
    let body = text
        .split_once("\r\n\r\n")
        .map_or("", |(_, b)| b)
        .to_owned();
    Ok((code, body))
}

async fn wait_for_healthz(addr: SocketAddr, child: &mut std::process::Child) -> eyre::Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait()? {
            eyre::bail!("supervised process exited early during startup ({status})");
        }
        if let Ok((200, _)) = http_get(addr, "/healthz").await {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            eyre::bail!("timed out waiting for /healthz at {addr}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t0_ops_and_healthcheck_track_readiness_transitions() -> eyre::Result<()> {
    let shared = SharedOpsState::new(
        "serve",
        "wallet",
        "zcash-regtest",
        vec![
            RoleOpsSnapshot::starting(ServiceRole::Ingest, true, None),
            RoleOpsSnapshot::starting(ServiceRole::Projector, true, None),
        ],
    );
    let handle = spawn_supervisor_ops((Ipv4Addr::LOCALHOST, 0).into(), shared.clone()).await?;
    let ops_addr = handle.local_addr()?;
    let ops_str = ops_addr.to_string();

    let (code, body) = http_get(ops_addr, "/status").await?;
    let status: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(code, 200);
    assert_eq!(
        status,
        serde_json::json!({
            "status": "not_ready",
            "service": "zinder",
            "version": env!("CARGO_PKG_VERSION"),
            "git_commit": zinder_runtime::BUILD_GIT_COMMIT,
            "network": "zcash-regtest",
            "cause": "bootstrapping_canonical",
            "mode": "serve",
            "preset": "wallet",
        })
    );

    let healthz_probe = clean_zinder_command(&["healthcheck"])
        .env("ZINDER_OPS__LISTEN_ADDR", &ops_str)
        .env("ZINDER_QUERY__TLS__CERT_PATH", "/unused/server.pem")
        .env("ZINDER_QUERY__TLS__KEY_PATH", "/unused/server.key")
        .output()?;
    assert!(
        healthz_probe.status.success(),
        "healthcheck failed: {}",
        String::from_utf8_lossy(&healthz_probe.stderr)
    );

    let readyz_early =
        clean_zinder_command(&["healthcheck", "--ready", "--addr", &ops_str]).output()?;
    assert!(!readyz_early.status.success());

    let (early_code, early_body) = http_get(ops_addr, "/readyz").await?;
    assert_eq!(early_code, 503);
    assert!(
        early_body.contains("bootstrapping_canonical"),
        "{early_body}"
    );

    let mut ready_ingest = RoleOpsSnapshot::starting(ServiceRole::Ingest, true, None);
    ready_ingest.ready = true;
    ready_ingest.state = "ready".to_owned();
    let mut ready_projector = RoleOpsSnapshot::starting(ServiceRole::Projector, true, None);
    ready_projector.ready = true;
    ready_projector.state = "ready".to_owned();
    shared.update(StartupStage::Ready, vec![ready_ingest, ready_projector]);

    let readyz_ok =
        clean_zinder_command(&["healthcheck", "--ready", "--addr", &ops_str]).output()?;
    assert!(readyz_ok.status.success());

    let (metrics_code, metrics_body) = http_get(ops_addr, "/metrics").await?;
    assert_eq!(metrics_code, 200);
    assert!(metrics_body.contains("zinder_build_info"), "{metrics_body}");

    handle.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn supervised_serve_exposes_t0_ops_and_drains_cleanly_on_sigterm() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let data_dir = sandbox.path().join("zinder-data");
    let ops_addr = allocate_free_port()?;
    let ingest_ctrl_addr = allocate_free_port()?;
    let compat_addr = allocate_free_port()?;
    let unreachable_node = allocate_free_port()?;
    let cfg_path = sandbox.path().join("serve.toml");
    std::fs::write(
        &cfg_path,
        format!(
            "[network]\nname = \"zcash-regtest\"\n\n\
             [ops]\nlisten_addr = \"{ops_addr}\"\n\n\
             [node]\njson_rpc_addr = \"http://{unreachable_node}\"\n\n\
             [ingest_control]\nlisten_addr = \"{ingest_ctrl_addr}\"\n\
             addr = \"http://{ingest_ctrl_addr}\"\n\n\
             [compat]\nlisten_addr = \"{compat_addr}\"\n"
        ),
    )?;

    let cfg_str = cfg_path.to_str().ok_or_else(|| eyre::eyre!("path"))?;
    let data_str = data_dir.to_str().ok_or_else(|| eyre::eyre!("path"))?;
    let mut child = clean_zinder_command(&[
        "serve",
        "--preset",
        "light-wallet",
        "--data-dir",
        data_str,
        "--config",
        cfg_str,
    ])
    .stdout(Stdio::null())
    .stderr(Stdio::piped())
    .spawn()?;

    let outcome = super_verify_t0_and_sigterm(ops_addr, &mut child).await;
    if outcome.is_err() {
        let _ = child.kill();
    }
    outcome
}

async fn super_verify_t0_and_sigterm(
    ops_addr: SocketAddr,
    child: &mut std::process::Child,
) -> eyre::Result<()> {
    wait_for_healthz(ops_addr, child).await?;
    let (ready_code, ready_body) = http_get(ops_addr, "/readyz").await?;
    assert_eq!(
        ready_code, 503,
        "expected 503 before node reachable: {ready_body}"
    );
    assert!(
        ready_body.contains("bootstrapping_canonical"),
        "expected bootstrapping stage JSON: {ready_body}"
    );
    let (metrics_code, metrics_body) = http_get(ops_addr, "/metrics").await?;
    assert_eq!(metrics_code, 200);
    assert!(
        metrics_body.contains("zinder_supervisor_ready"),
        "{metrics_body}"
    );

    stop_supervisor(child).await
}

async fn stop_supervisor(child: &mut std::process::Child) -> eyre::Result<()> {
    #[cfg(unix)]
    if let Ok(raw_pid) = i32::try_from(child.id())
        && let Some(pid) = rustix::process::Pid::from_raw(raw_pid)
    {
        rustix::process::kill_process(pid, rustix::process::Signal::TERM)?;
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait()? {
            assert!(status.success(), "expected clean shutdown, got {status}");
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            eyre::bail!("timed out waiting for supervised zinder serve to drain on SIGTERM");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn query_checks_wallet_before_ingest() -> eyre::Result<()> {
    check_direct_reader_startup("query", "wallet").await
}

#[tokio::test]
async fn compat_checks_wallet_before_ingest() -> eyre::Result<()> {
    check_direct_reader_startup("compat-lightwalletd", "wallet").await
}

#[tokio::test]
async fn compat_checks_canonical_before_ingest() -> eyre::Result<()> {
    check_direct_reader_startup("compat-lightwalletd", "light-wallet").await
}

async fn check_direct_reader_startup(role: &str, profile: &str) -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let ingest = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let ops = allocate_free_port()?;
    let mut command = clean_zinder_command(&["run", role]);
    command
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .env("ZINDER_DEPLOYMENT__PROFILE", profile)
        .env(
            "ZINDER_INGEST_CONTROL__ADDR",
            format!("http://{}", ingest.local_addr()?),
        )
        .env("ZINDER_NODE__JSON_RPC_ADDR", "http://127.0.0.1:29232")
        .env("ZINDER_OPS__LISTEN_ADDR", ops.to_string())
        .env(
            "ZINDER_STORAGE__SECONDARY_PATH",
            sandbox.path().join("secondary"),
        );
    let canonical;
    if profile == "wallet" {
        canonical = publish_canonical_fixture()?;
        command
            .env("ZINDER_STORAGE__PATH", canonical.canonical_primary_path())
            .env("ZINDER_WALLET__PATH", sandbox.path().join("wallet"))
            .env(
                "ZINDER_WALLET__SECONDARY_PATH",
                sandbox.path().join("wallet-secondary"),
            );
    } else {
        command.env("ZINDER_STORAGE__PATH", sandbox.path().join("canonical"));
    }
    let mut child = command
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let outcome = async {
        // Hold the handshake open. The local probe must already have published
        // its result by the time ingest sees a connection.
        let (_connection, _) =
            tokio::time::timeout(Duration::from_secs(10), ingest.accept()).await??;
        let (status, body) = http_get(ops, "/readyz").await?;
        let report: serde_json::Value = serde_json::from_str(&body)?;
        eyre::ensure!(
            status == 503 && report["cause"] == "storage_unavailable",
            "{body}"
        );
        let (status, body) = http_get(ops, "/healthz").await?;
        eyre::ensure!(status == 200, "{body}");
        let health: serde_json::Value = serde_json::from_str(&body)?;
        eyre::ensure!(health["capabilities"] == serde_json::json!([]), "{body}");
        stop_supervisor(&mut child).await
    }
    .await;
    if outcome.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    outcome
}

#[tokio::test]
async fn readers_only_waits_for_missing_canonical_store() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let ops_addr = allocate_free_port()?;
    let missing_canon = sandbox.path().join("missing-canonical-primary");
    let mut child = start_readers_only(sandbox.path(), &missing_canon, "light-wallet", ops_addr)?;
    let outcome = super_verify_t0_and_sigterm(ops_addr, &mut child).await;
    if outcome.is_err() {
        let _ = child.kill();
    }
    outcome
}

fn publish_canonical_fixture() -> eyre::Result<CanonicalWriterFixture> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain),
        &sample_regtest_upgrade_activations(),
    )
}

#[tokio::test]
async fn readers_only_waits_for_wallet_publication() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let canonical = publish_canonical_fixture()?;
    let primary = canonical.canonical_primary()?;
    let reorg_depth = primary.reorg_policy().reorg_window_blocks();
    let ready_path = sandbox.path().join("ready-wallet");
    let ready = build_wallet_from_canonical(
        primary,
        &ready_path,
        RocksDbWalletBuildOptions {
            supported_reorg_depth: reorg_depth,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    let identity = WalletCanonicalSourceIdentity::from_ready_evidence(ready.store.ready_evidence());
    drop(ready);

    let wallet_path = sandbox.path().join("wallet");
    drop(RocksDbWalletBuildStore::create_fresh(
        &wallet_path,
        Network::ZcashRegtest,
        WalletProjectionBuildPlan::new(identity.settled_tip()),
        reorg_depth,
        RocksDbResourceBudget::for_local_tests(),
    )?);
    assert!(wallet_path.join("CURRENT").is_file());

    let ops_addr = allocate_free_port()?;
    let mut child = start_readers_only(
        sandbox.path(),
        canonical.canonical_primary_path(),
        "wallet",
        ops_addr,
    )?;
    let outcome = async {
        await_phase(
            ops_addr,
            &mut child,
            StartupStage::CatchingUpWalletProjection,
        )
        .await?;
        // The supervisor probes the wallet store once a second; across two
        // probes the readers must stay held back.
        let held_until = tokio::time::Instant::now() + Duration::from_millis(2_100);
        while tokio::time::Instant::now() < held_until {
            let (status, body) = http_get(ops_addr, "/readyz").await?;
            eyre::ensure!(
                status == 503,
                "unexpected readiness response {status}: {body}"
            );
            let readiness: serde_json::Value = serde_json::from_str(&body)?;
            eyre::ensure!(
                readiness["phase"] == StartupStage::CatchingUpWalletProjection.as_str(),
                "readers started before wallet publication: {body}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        std::fs::rename(&wallet_path, sandbox.path().join("building-wallet"))?;
        std::fs::rename(&ready_path, &wallet_path)?;
        await_phase(
            ops_addr,
            &mut child,
            StartupStage::WaitingForServingListeners,
        )
        .await?;
        stop_supervisor(&mut child).await
    }
    .await;
    if outcome.is_err() {
        let _ = child.kill();
    }
    outcome
}

#[tokio::test]
async fn light_wallet_readers_only_starts_without_a_wallet_store() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let canonical = publish_canonical_fixture()?;
    let ops_addr = allocate_free_port()?;
    let mut child = start_readers_only(
        sandbox.path(),
        canonical.canonical_primary_path(),
        "light-wallet",
        ops_addr,
    )?;
    let outcome = async {
        await_phase(
            ops_addr,
            &mut child,
            StartupStage::WaitingForServingListeners,
        )
        .await?;
        stop_supervisor(&mut child).await
    }
    .await;
    if outcome.is_err() {
        let _ = child.kill();
    }
    outcome
}

#[tokio::test]
async fn the_explorer_serves_its_canonical_methods_with_a_view_store_it_refuses() -> eyre::Result<()>
{
    let sandbox = TempDir::new()?;
    let canonical = publish_canonical_fixture()?;
    // A view store that records only one bundled view, which the Explorer
    // refuses to admit, as after an upgrade that changed the view set.
    drop(MaterializedViewStore::open(
        MaterializedViewStore::path_for_canonical(canonical.canonical_primary_path()),
        MaterializedViewStoreOptions {
            consumers: &[BLOCK_SUMMARY_SCHEMA],
            ..MaterializedViewStoreOptions::default()
        },
    )?);
    let ops_addr = allocate_free_port()?;
    let explorer_addr = allocate_free_port()?;
    let cfg_path = sandbox.path().join("explorer.toml");
    std::fs::write(
        &cfg_path,
        format!(
            "[network]\nname = \"zcash-regtest\"\n\n\
             [ops]\nlisten_addr = \"{ops_addr}\"\n\n\
             [storage]\npath = \"{}\"\nsecondary_path = \"{}\"\n\n\
             [explorer]\nlisten_addr = \"{explorer_addr}\"\n",
            canonical.canonical_primary_path().display(),
            sandbox.path().join("explorer-secondary").display(),
        ),
    )?;
    let cfg_str = cfg_path.to_str().ok_or_else(|| eyre::eyre!("path"))?;
    let mut child = clean_zinder_command(&["run", "explorer", "--config", cfg_str])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let outcome = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = child.try_wait()? {
                let mut stderr = String::new();
                if let Some(mut pipe) = child.stderr.take() {
                    pipe.read_to_string(&mut stderr)?;
                }
                eyre::bail!("the Explorer exited over a refused view store ({status}): {stderr}");
            }
            if let Ok((200, _)) = http_get(ops_addr, "/readyz").await {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                eyre::bail!("timed out waiting for the Explorer to become ready");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // A canonical method keeps serving without the refused views.
        let mut explorer =
            zinder_proto::v1::explorer::explorer_query_client::ExplorerQueryClient::connect(
                format!("http://{explorer_addr}"),
            )
            .await?;
        explorer
            .displaced_block_history(
                zinder_proto::v1::explorer::DisplacedBlockHistoryRequest::default(),
            )
            .await?;
        stop_supervisor(&mut child).await
    }
    .await;
    if outcome.is_err() {
        let _ = child.kill();
    }
    outcome
}

/// Starts a standalone Explorer over `canonical_path` and returns it with its
/// ops and `ExplorerQuery` addresses.
fn start_explorer(
    sandbox: &Path,
    canonical_path: &Path,
) -> eyre::Result<(std::process::Child, SocketAddr, SocketAddr)> {
    let ops_addr = allocate_free_port()?;
    let explorer_addr = allocate_free_port()?;
    let cfg_path = sandbox.join("explorer.toml");
    std::fs::write(
        &cfg_path,
        format!(
            "[network]\nname = \"zcash-regtest\"\n\n\
             [ops]\nlisten_addr = \"{ops_addr}\"\n\n\
             [storage]\npath = \"{}\"\nsecondary_path = \"{}\"\n\n\
             [explorer]\nlisten_addr = \"{explorer_addr}\"\n",
            canonical_path.display(),
            sandbox.join("explorer-secondary").display(),
        ),
    )?;
    let cfg_str = cfg_path.to_str().ok_or_else(|| eyre::eyre!("path"))?;
    let child = clean_zinder_command(&["run", "explorer", "--config", cfg_str])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    Ok((child, ops_addr, explorer_addr))
}

/// Polls `condition` every 100 ms for up to 30 s, failing early if `child`
/// exits.
async fn poll_until<F, Fut>(
    child: &mut std::process::Child,
    what: &str,
    mut condition: F,
) -> eyre::Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = child.try_wait()? {
            let mut stderr = String::new();
            if let Some(mut pipe) = child.stderr.take() {
                pipe.read_to_string(&mut stderr)?;
            }
            eyre::bail!("the Explorer exited while waiting for {what} ({status}): {stderr}");
        }
        if condition().await {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            eyre::bail!("timed out waiting for {what}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn explorer_server_info(
    explorer_addr: SocketAddr,
) -> Option<zinder_proto::v1::explorer::ExplorerServerInfo> {
    let mut explorer =
        zinder_proto::v1::explorer::explorer_query_client::ExplorerQueryClient::connect(format!(
            "http://{explorer_addr}"
        ))
        .await
        .ok()?;
    explorer
        .server_info(zinder_proto::v1::explorer::ServerInfoRequest {})
        .await
        .ok()?
        .into_inner()
        .info
}

async fn readyz_views_degraded(ops_addr: SocketAddr) -> Option<(u16, bool)> {
    let (code, body) = http_get(ops_addr, "/readyz").await.ok()?;
    let readiness: serde_json::Value = serde_json::from_str(&body).ok()?;
    let degraded = readiness["degraded"].as_array().is_some_and(|entries| {
        entries
            .iter()
            .any(|entry| entry["input"] == "materialized_view_catchup")
    });
    Some((code, degraded))
}

#[tokio::test]
async fn the_explorer_stays_ready_without_views_attaches_them_late_and_survives_their_fault()
-> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let canonical = publish_canonical_fixture()?;
    let view_path = MaterializedViewStore::path_for_canonical(canonical.canonical_primary_path());
    let (mut child, ops_addr, explorer_addr) =
        start_explorer(sandbox.path(), canonical.canonical_primary_path())?;
    let outcome = async {
        // No materializer has run: the Explorer is ready on its canonical methods.
        poll_until(&mut child, "readiness without views", || async {
            matches!(http_get(ops_addr, "/readyz").await, Ok((200, _)))
        })
        .await?;
        let mut explorer =
            zinder_proto::v1::explorer::explorer_query_client::ExplorerQueryClient::connect(
                format!("http://{explorer_addr}"),
            )
            .await?;
        explorer
            .displaced_block_history(
                zinder_proto::v1::explorer::DisplacedBlockHistoryRequest::default(),
            )
            .await?;

        // The views appear after the Explorer started: it attaches them
        // without a restart.
        let writer = MaterializedViewStore::open_explorer_views(
            &view_path,
            MaterializedViewStoreOptions::default(),
        )?;
        poll_until(&mut child, "the late view attachment", || async {
            explorer_server_info(explorer_addr)
                .await
                .is_some_and(|info| !info.materialized_view_identities.is_empty())
        })
        .await?;

        // A view fault withdraws the views and leaves the Explorer ready.
        drop(writer);
        std::fs::remove_dir_all(&view_path)?;
        poll_until(&mut child, "the view fault", || async {
            matches!(readyz_views_degraded(ops_addr).await, Some((_, true)))
        })
        .await?;
        assert_eq!(readyz_views_degraded(ops_addr).await, Some((200, true)));
        explorer
            .displaced_block_history(
                zinder_proto::v1::explorer::DisplacedBlockHistoryRequest::default(),
            )
            .await?;
        stop_supervisor(&mut child).await
    }
    .await;
    if outcome.is_err() {
        let _ = child.kill();
    }
    outcome
}

async fn await_phase(
    ops_addr: SocketAddr,
    child: &mut std::process::Child,
    phase: StartupStage,
) -> eyre::Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait()? {
            let mut stderr = String::new();
            if let Some(mut pipe) = child.stderr.take() {
                pipe.read_to_string(&mut stderr)?;
            }
            eyre::bail!(
                "supervisor exited while waiting for {} ({status}): {stderr}",
                phase.as_str()
            );
        }
        if let Ok((_, body)) = http_get(ops_addr, "/readyz").await {
            let readiness: serde_json::Value = serde_json::from_str(&body)?;
            if readiness["phase"] == phase.as_str() {
                return Ok(());
            }
        }
        if tokio::time::Instant::now() >= deadline {
            eyre::bail!("timed out waiting for supervisor phase {}", phase.as_str());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn start_readers_only(
    sandbox: &Path,
    canonical_path: &Path,
    preset: &str,
    ops_addr: SocketAddr,
) -> eyre::Result<std::process::Child> {
    let cfg_path = write_readers_only_config(sandbox, canonical_path, ops_addr)?;
    let cfg_str = cfg_path.to_str().ok_or_else(|| eyre::eyre!("path"))?;
    let data_dir = sandbox
        .to_str()
        .ok_or_else(|| eyre::eyre!("data dir path"))?;
    let query_addr = allocate_free_port()?;
    let child = clean_zinder_command(&[
        "serve",
        "--preset",
        preset,
        "--readers-only",
        "--data-dir",
        data_dir,
        "--config",
        cfg_str,
    ])
    .env("ZINDER_QUERY__LISTEN_ADDR", query_addr.to_string())
    .stdout(Stdio::null())
    .stderr(Stdio::piped())
    .spawn()?;

    Ok(child)
}

/// Writes a readers-only configuration whose node and ingest control are
/// unreachable.
fn write_readers_only_config(
    sandbox: &Path,
    canonical_path: &Path,
    ops_addr: SocketAddr,
) -> eyre::Result<std::path::PathBuf> {
    let sec_root = sandbox.join("secondary-root");
    let unreachable_ctrl = allocate_free_port()?;
    let unreachable_node = allocate_free_port()?;
    let compat_addr = allocate_free_port()?;
    let cfg_path = sandbox.join("readers-only.toml");
    let canon_display = canonical_path.display();
    let sec_display = sec_root.display();
    std::fs::write(
        &cfg_path,
        format!(
            "[network]\nname = \"zcash-regtest\"\n\n\
             [ops]\nlisten_addr = \"{ops_addr}\"\n\n\
             [node]\njson_rpc_addr = \"http://{unreachable_node}\"\n\n\
             [storage]\npath = \"{canon_display}\"\nsecondary_path = \"{sec_display}\"\ninitial_catchup_timeout_ms = 200\n\n\
             [ingest_control]\naddr = \"http://{unreachable_ctrl}\"\n\n\
             [compat]\nlisten_addr = \"{compat_addr}\"\n"
        ),
    )?;
    Ok(cfg_path)
}

/// The process ID of the `role` process the supervisor at `supervisor` runs.
#[cfg(target_os = "linux")]
fn supervised_role_pid(supervisor: u32, role: &str) -> eyre::Result<Option<i32>> {
    for proc_entry in std::fs::read_dir("/proc")? {
        let path = proc_entry?.path();
        let Some(pid) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.parse::<i32>().ok())
        else {
            continue;
        };
        let (Ok(cmdline), Ok(stat)) = (
            std::fs::read(path.join("cmdline")),
            std::fs::read_to_string(path.join("stat")),
        ) else {
            continue;
        };
        // The parent PID is the second field after the parenthesized name.
        let parent = stat
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.split_whitespace().nth(1))
            .and_then(|field| field.parse::<u32>().ok());
        let args: Vec<&[u8]> = cmdline.split(|byte| *byte == 0).collect();
        if parent == Some(supervisor)
            && args
                .windows(2)
                .any(|pair| pair[0] == b"run" && pair[1] == role.as_bytes())
        {
            return Ok(Some(pid));
        }
    }
    Ok(None)
}

#[cfg(target_os = "linux")]
async fn readyz_explorer(ops_addr: SocketAddr) -> Option<serde_json::Value> {
    let (_, body) = http_get(ops_addr, "/readyz").await.ok()?;
    let readiness: serde_json::Value = serde_json::from_str(&body).ok()?;
    readiness["roles"]
        .as_array()?
        .iter()
        .find(|entry| entry["role"] == ServiceRole::Explorer.label())
        .cloned()
}

/// Starts `zinder serve --readers-only --preset explorer` over `canonical`.
///
/// It builds a READY wallet store from `canonical` and calls ingest control
/// at `control_addr`. The supervisor leads its own process group, so
/// [`kill_supervisor_group`] can stop its roles with it.
#[cfg(target_os = "linux")]
fn start_explorer_readers(
    sandbox: &Path,
    canonical: &CanonicalWriterFixture,
    control_addr: SocketAddr,
    ops_addr: SocketAddr,
    explorer_addr: SocketAddr,
) -> eyre::Result<std::process::Child> {
    use std::os::unix::process::CommandExt as _;

    let primary = canonical.canonical_primary()?;
    let reorg_window = primary.reorg_policy().reorg_window_blocks();
    drop(build_wallet_from_canonical(
        primary,
        sandbox.join("wallet"),
        RocksDbWalletBuildOptions {
            supported_reorg_depth: reorg_window,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?);
    let config = write_readers_only_config(sandbox, canonical.canonical_primary_path(), ops_addr)?;
    let child = clean_zinder_command(&[
        "serve",
        "--preset",
        "explorer",
        "--readers-only",
        "--data-dir",
        sandbox
            .to_str()
            .ok_or_else(|| eyre::eyre!("data dir path"))?,
        "--config",
        config.to_str().ok_or_else(|| eyre::eyre!("config path"))?,
    ])
    .env(
        "ZINDER_INGEST_CONTROL__ADDR",
        format!("http://{control_addr}"),
    )
    .env(
        "ZINDER_QUERY__REORG_WINDOW_BLOCKS",
        reorg_window.to_string(),
    )
    .env(
        "ZINDER_COMPAT__REORG_WINDOW_BLOCKS",
        reorg_window.to_string(),
    )
    .env(
        "ZINDER_QUERY__LISTEN_ADDR",
        allocate_free_port()?.to_string(),
    )
    .env("ZINDER_EXPLORER__LISTEN_ADDR", explorer_addr.to_string())
    .env(
        "ZINDER_CIPHERSCAN__LISTEN_ADDR",
        allocate_free_port()?.to_string(),
    )
    .stdout(Stdio::null())
    .stderr(Stdio::piped())
    .process_group(0)
    .spawn()?;
    Ok(child)
}

/// Kills a supervisor from [`start_explorer_readers`] with its roles.
///
/// It kills the whole process group, then reaps the supervisor. Killing only
/// the supervisor would leave its roles running with their listeners and
/// stores open.
#[cfg(target_os = "linux")]
fn kill_supervisor_group(child: &mut std::process::Child) {
    if let Some(pid) = i32::try_from(child.id())
        .ok()
        .and_then(rustix::process::Pid::from_raw)
    {
        let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
    }
    let _ = child.wait();
}

/// A real Explorer that the supervisor runs beside `zinder-query` comes back
/// after it is killed: its listener closes, the supervisor restarts it, and
/// it serves again from its reopened store.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_killed_explorer_serves_again_after_the_supervisor_restarts_it() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let canonical = publish_canonical_fixture()?;
    let primary = canonical.canonical_primary()?;
    let (control_addr, control) =
        super::browser_transport::spawn_control(primary, sandbox.path()).await?;
    let ops_addr = allocate_free_port()?;
    let explorer_addr = allocate_free_port()?;
    let mut child = start_explorer_readers(
        sandbox.path(),
        &canonical,
        control_addr,
        ops_addr,
        explorer_addr,
    )?;
    let outcome = async {
        poll_until(&mut child, "the Explorer to serve", || async {
            explorer_server_info(explorer_addr).await.is_some()
        })
        .await?;
        let explorer = supervised_role_pid(child.id(), ServiceRole::Explorer.label())?
            .ok_or_else(|| eyre::eyre!("the supervisor runs no Explorer process"))?;
        rustix::process::kill_process(
            rustix::process::Pid::from_raw(explorer)
                .ok_or_else(|| eyre::eyre!("invalid Explorer PID"))?,
            rustix::process::Signal::KILL,
        )?;

        // The first restart waits a second, so the closed listener is seen.
        poll_until(
            &mut child,
            "the killed Explorer's listener to close",
            || async { explorer_server_info(explorer_addr).await.is_none() },
        )
        .await?;

        poll_until(&mut child, "the Explorer's restart", || async {
            readyz_explorer(ops_addr)
                .await
                .is_some_and(|entry| entry["restarts"] == 1)
        })
        .await?;
        poll_until(&mut child, "the restarted Explorer to serve", || async {
            explorer_server_info(explorer_addr).await.is_some()
        })
        .await?;
        let restarted = supervised_role_pid(child.id(), ServiceRole::Explorer.label())?;
        eyre::ensure!(
            restarted.is_some_and(|pid| pid != explorer),
            "the Explorer answers from {restarted:?}, not a new process"
        );
        let entry = readyz_explorer(ops_addr)
            .await
            .ok_or_else(|| eyre::eyre!("/readyz lists no Explorer"))?;
        eyre::ensure!(
            entry["last_exit"]
                .as_str()
                .is_some_and(|exit| exit.contains("signal: 9")),
            "unexpected last exit: {entry}"
        );
        stop_supervisor(&mut child).await
    }
    .await;
    if outcome.is_err() {
        kill_supervisor_group(&mut child);
    }
    control.abort();
    outcome
}
