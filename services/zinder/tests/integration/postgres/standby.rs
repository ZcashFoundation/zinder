//! End-to-end standby failover test for `zinder index --preset wallet` on PostgreSQL.

use std::{
    fs::File,
    os::unix::process::CommandExt as _,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use eyre::{Result, ensure, eyre};
use rustix::process::{Pid, Signal, kill_process_group};
use zinder_core::Network;

use super::{
    PgE2eHarness, WalletFixture, allocate_free_port, seed_canonical_store, start_mock_node,
    wait_for_ops_ready, wait_for_wallet_ready_and_ops,
};

const FAILOVER_SLA: Duration = Duration::from_secs(60);
const TEST_TIMEOUT: Duration = Duration::from_secs(120);

struct GroupChild {
    child: Option<Child>,
    log_path: PathBuf,
}

impl GroupChild {
    fn spawn(env: &[(String, String)], log_path: PathBuf) -> Result<Self> {
        let mut cmd = Command::new(zinder_testkit::bin_exe!("zinder"));
        cmd.args(["index", "--preset", "wallet"]);
        cmd.process_group(0);
        for (env_name, _) in std::env::vars_os() {
            if let Some(key) = env_name.to_str()
                && key.starts_with("ZINDER_")
            {
                cmd.env_remove(&env_name);
            }
        }
        for (key, setting) in env {
            cmd.env(key, setting);
        }
        let log_file = File::create(&log_path)?;
        let child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(log_file))
            .spawn()?;
        Ok(Self {
            child: Some(child),
            log_path,
        })
    }

    fn signal_group(&self, signal: Signal) -> Result<()> {
        let child = self
            .child
            .as_ref()
            .ok_or_else(|| eyre!("child already exited"))?;
        let raw_pid = i32::try_from(child.id())?;
        let pgid = Pid::from_raw(raw_pid).ok_or_else(|| eyre!("invalid child pid {raw_pid}"))?;
        kill_process_group(pgid, signal)?;
        Ok(())
    }

    fn try_wait(&mut self) -> Result<Option<std::process::ExitStatus>> {
        let Some(child) = self.child.as_mut() else {
            return Ok(None);
        };
        Ok(child.try_wait()?)
    }

    fn read_log(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    async fn wait_exit(&mut self, deadline: Duration) -> Result<std::process::ExitStatus> {
        let end = tokio::time::Instant::now() + deadline;
        let Some(mut child) = self.child.take() else {
            eyre::bail!("child already waited");
        };
        loop {
            if let Some(status) = child.try_wait()? {
                return Ok(status);
            }
            if tokio::time::Instant::now() >= end {
                let _ = child.kill();
                let _ = child.wait();
                eyre::bail!("timed out waiting for child exit:\n{}", self.read_log());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn terminate_and_wait(&mut self) -> Result<()> {
        let _ = self.signal_group(Signal::TERM);
        let status = self.wait_exit(Duration::from_secs(20)).await?;
        ensure!(
            status.success(),
            "standby exited with {status} on SIGTERM:\n{}",
            self.read_log()
        );
        Ok(())
    }
}

impl Drop for GroupChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            if let Ok(raw_pid) = i32::try_from(child.id())
                && let Some(pgid) = Pid::from_raw(raw_pid)
            {
                let _ = kill_process_group(pgid, Signal::KILL);
            }
            let _ = child.wait();
        }
    }
}

fn writer_env(
    harness: &PgE2eHarness,
    node_url: &str,
    ops_addr: std::net::SocketAddr,
    writer_id: &str,
) -> Result<Vec<(String, String)>> {
    let mut env = harness.index_env(node_url, ops_addr)?;
    env.retain(|(k, _)| {
        k != "ZINDER_STORAGE__POSTGRES__WRITER_ID" && k != "ZINDER_WALLET__POSTGRES__WRITER_ID"
    });
    env.push((
        "ZINDER_STORAGE__POSTGRES__WRITER_ID".to_owned(),
        writer_id.to_owned(),
    ));
    env.push((
        "ZINDER_WALLET__POSTGRES__WRITER_ID".to_owned(),
        writer_id.to_owned(),
    ));
    Ok(env)
}

async fn read_fence_owners(harness: &PgE2eHarness) -> Result<(String, String)> {
    let (client, conn) =
        tokio_postgres::connect(&harness.database_url, tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(conn);
    let canonical_owner: String = client
        .query_one(
            &format!(
                "SELECT owner_id FROM {}.canonical_writer_fence WHERE id = 1",
                harness.canonical_schema
            ),
            &[],
        )
        .await?
        .get(0);
    let wallet_owner: String = client
        .query_one(
            &format!(
                "SELECT owner_id FROM {}.wallet_writer_fence WHERE id = 1",
                harness.wallet_schema
            ),
            &[],
        )
        .await?
        .get(0);
    driver.abort();
    Ok((canonical_owner, wallet_owner))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_index_standby_promotes_within_sixty_seconds_after_primary_sigstop() -> Result<()>
{
    tokio::time::timeout(TEST_TIMEOUT, run_index_standby_failover())
        .await
        .map_err(|_| eyre!("zinder index standby failover test exceeded {TEST_TIMEOUT:?}"))?
}

async fn run_index_standby_failover() -> Result<()> {
    let harness = PgE2eHarness::setup().await?;
    let fixture = WalletFixture::build()?;
    seed_canonical_store(&harness, &fixture).await?;
    zinder_postgres::upgrade_wallet_schema(
        &harness.wallet_pool(),
        &harness.canonical_schema,
        Network::ZcashRegtest,
    )
    .await?;
    let node = start_mock_node(fixture.tip)?;

    let primary_ops = allocate_free_port()?;
    let mut primary = GroupChild::spawn(
        &writer_env(&harness, &node.url(), primary_ops, "e2e-primary")?,
        harness.logs.path().join("primary.stderr.log"),
    )?;
    let mut primary_guard = super::ChildGuard {
        label: "primary zinder index",
        child: None,
        log_path: primary.log_path.clone(),
    };
    wait_for_wallet_ready_and_ops(&harness, primary_ops, &mut primary_guard).await?;
    ensure!(
        primary.try_wait()?.is_none(),
        "primary exited prematurely:\n{}",
        primary.read_log()
    );
    assert_eq!(
        read_fence_owners(&harness).await?,
        ("e2e-primary".to_owned(), "e2e-primary".to_owned())
    );

    let standby_ops = allocate_free_port()?;
    let mut standby = GroupChild::spawn(
        &writer_env(&harness, &node.url(), standby_ops, "e2e-standby")?,
        harness.logs.path().join("standby.stderr.log"),
    )?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    ensure!(
        standby.try_wait()?.is_none(),
        "standby exited while primary held fences:\n{}",
        standby.read_log()
    );

    let stopped_at = Instant::now();
    primary.signal_group(Signal::STOP)?;
    wait_for_standby_takeover(&harness, &mut standby, standby_ops).await?;
    let elapsed = stopped_at.elapsed();
    ensure!(
        elapsed < FAILOVER_SLA,
        "standby promotion + readiness took {elapsed:?}, exceeding {FAILOVER_SLA:?}"
    );

    primary.signal_group(Signal::CONT)?;
    let primary_status = primary.wait_exit(Duration::from_secs(20)).await?;
    ensure!(
        !primary_status.success(),
        "resumed primary exited cleanly instead of failing on lost fence"
    );
    assert_eq!(
        read_fence_owners(&harness).await?,
        ("e2e-standby".to_owned(), "e2e-standby".to_owned())
    );

    standby.terminate_and_wait().await?;
    harness.cleanup().await
}

async fn wait_for_standby_takeover(
    harness: &PgE2eHarness,
    standby: &mut GroupChild,
    standby_ops: std::net::SocketAddr,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + FAILOVER_SLA;
    loop {
        ensure!(
            standby.try_wait()?.is_none(),
            "standby exited during failover:\n{}",
            standby.read_log()
        );
        if read_fence_owners(harness).await? == ("e2e-standby".to_owned(), "e2e-standby".to_owned())
        {
            break;
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "standby did not take over both fences within {FAILOVER_SLA:?}:\n{}",
            standby.read_log()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let mut standby_guard = super::ChildGuard {
        label: "standby zinder index",
        child: None,
        log_path: standby.log_path.clone(),
    };
    wait_for_ops_ready("standby zinder index", standby_ops, &mut standby_guard).await
}
