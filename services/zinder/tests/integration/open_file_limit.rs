//! Integration tests for the open-file limit `zinder` sets at startup.

use std::{
    fs,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};

use rustix::process::{Resource, getrlimit};
use tempfile::TempDir;

use super::ops_and_supervision::{allocate_free_port, stop_supervisor, wait_for_healthz};

/// Starts `zinder serve` from a shell that first runs `set_limit`, with its
/// stderr in `sandbox/stderr.log`.
///
/// The returned listener is a node that never answers. Ingest exits at once when
/// the node refuses connections, so keep the listener open while the test runs.
fn start_serve_under_limit(
    sandbox: &Path,
    preset: &str,
    network: &str,
    set_limit: &str,
) -> eyre::Result<(Child, SocketAddr, TcpListener)> {
    let ops_addr = allocate_free_port()?;
    let ingest_control_addr = allocate_free_port()?;
    let lightwalletd_addr = allocate_free_port()?;
    let silent_node = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let child = Command::new("/bin/sh")
        .env_clear()
        .arg("-c")
        .arg(format!("{set_limit} && exec \"$0\" \"$@\""))
        .arg(zinder_testkit::bin_exe!("zinder"))
        .args(["serve", "--preset", preset, "--data-dir"])
        .arg(sandbox.join("zinder-data"))
        .env("ZINDER_NETWORK__NAME", network)
        .env("ZINDER_OPS__LISTEN_ADDR", ops_addr.to_string())
        .env(
            "ZINDER_NODE__JSON_RPC_ADDR",
            format!("http://{}", silent_node.local_addr()?),
        )
        .env(
            "ZINDER_INGEST_CONTROL__LISTEN_ADDR",
            ingest_control_addr.to_string(),
        )
        .env(
            "ZINDER_INGEST_CONTROL__ADDR",
            format!("http://{ingest_control_addr}"),
        )
        .env(
            "ZINDER_LIGHTWALLETD__LISTEN_ADDR",
            lightwalletd_addr.to_string(),
        )
        .stdout(Stdio::null())
        .stderr(fs::File::create(sandbox.join("stderr.log"))?)
        .spawn()?;
    Ok((child, ops_addr, silent_node))
}

fn soft_open_file_limit(pid: u32) -> eyre::Result<u64> {
    let limits = fs::read_to_string(format!("/proc/{pid}/limits"))?;
    limits
        .lines()
        .find_map(|line| line.strip_prefix("Max open files"))
        .and_then(|columns| columns.split_whitespace().next())
        .and_then(|soft| soft.parse().ok())
        .ok_or_else(|| eyre::eyre!("no open-file limit in {limits}"))
}

/// Polls until a role runs under `supervisor` and returns its process ID.
async fn wait_for_role(supervisor: u32) -> eyre::Result<u32> {
    for _ in 0..300 {
        for task in fs::read_dir(format!("/proc/{supervisor}/task"))? {
            let children = fs::read_to_string(task?.path().join("children")).unwrap_or_default();
            if let Some(role) = children.split_whitespace().next() {
                return Ok(role.parse()?);
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    eyre::bail!("the supervisor started no role")
}

#[tokio::test]
async fn serve_and_its_roles_raise_a_low_soft_open_file_limit() -> eyre::Result<()> {
    let expected = getrlimit(Resource::Nofile)
        .maximum
        .map_or(65_536, |hard| hard.min(65_536));
    eyre::ensure!(expected > 1_024, "this test needs a hard limit above 1,024");
    let sandbox = TempDir::new()?;
    let (mut child, ops_addr, _silent_node) = start_serve_under_limit(
        sandbox.path(),
        "explorer",
        "zcash-regtest",
        "ulimit -Sn 1024",
    )?;

    let outcome = async {
        wait_for_healthz(ops_addr, &mut child).await?;
        assert_eq!(soft_open_file_limit(child.id())?, expected);
        let role = wait_for_role(child.id()).await?;
        assert_eq!(soft_open_file_limit(role)?, expected);
        stop_supervisor(&mut child).await
    }
    .await;
    if outcome.is_err() {
        let _ = child.kill();
    }
    outcome
}

#[tokio::test]
async fn a_low_hard_limit_on_mainnet_warns_and_keeps_running() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let (mut child, ops_addr, _silent_node) = start_serve_under_limit(
        sandbox.path(),
        "light-wallet",
        "zcash-mainnet",
        "ulimit -n 1024",
    )?;

    let outcome = async {
        wait_for_healthz(ops_addr, &mut child).await?;
        assert_eq!(soft_open_file_limit(child.id())?, 1_024);
        wait_for_warning(&sandbox.path().join("stderr.log")).await?;
        stop_supervisor(&mut child).await
    }
    .await;
    if outcome.is_err() {
        let _ = child.kill();
    }
    outcome
}

/// Runs one role on Mainnet under a limit of 1,024 and returns what it logs
/// before it rejects its listen address.
fn log_of_role_with_invalid_listen_addr(
    role: &str,
    environment: &[(&str, &str)],
) -> eyre::Result<String> {
    let output = Command::new("/bin/sh")
        .env_clear()
        .arg("-c")
        .arg("ulimit -n 1024 && exec \"$0\" \"$@\"")
        .arg(zinder_testkit::bin_exe!("zinder"))
        .args(["run", role])
        .env("ZINDER_NETWORK__NAME", "zcash-mainnet")
        .envs(environment.iter().copied())
        .output()?;
    let log = String::from_utf8(output.stderr)?;
    eyre::ensure!(!output.status.success(), "{role} started: {log}");
    eyre::ensure!(log.contains("load_config"), "{role} loaded nothing: {log}");
    Ok(log)
}

#[test]
fn a_store_role_warns_on_the_default_storage_path() -> eyre::Result<()> {
    let log =
        log_of_role_with_invalid_listen_addr("query", &[("ZINDER_QUERY__LISTEN_ADDR", "invalid")])?;

    assert!(log.contains("open_file_limit_low"), "{log}");
    Ok(())
}

#[test]
fn a_role_without_a_store_never_warns() -> eyre::Result<()> {
    let log = log_of_role_with_invalid_listen_addr(
        "cipherscan",
        &[
            ("ZINDER_CIPHERSCAN__LISTEN_ADDR", "invalid"),
            ("ZINDER_STORAGE__DATA_DIR", "/var/lib/zinder"),
        ],
    )?;

    assert!(!log.contains("open_file_limit_low"), "{log}");
    Ok(())
}

async fn wait_for_warning(log: &Path) -> eyre::Result<()> {
    for _ in 0..300 {
        let logged = fs::read_to_string(log)?;
        if logged.contains("the open-file limit is 1024") && logged.contains("store can need 16384")
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    eyre::bail!(
        "no open-file limit warning in: {}",
        fs::read_to_string(log)?
    )
}
