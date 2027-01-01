//! Subprocess tests for wallet-serving and light-wallet readers that stop
//! while they wait for their first serving pair or generation, or for their
//! PostgreSQL store.

use std::{fs::File, net::TcpListener, path::Path, time::Duration};

use eyre::{Result, eyre};
use zinder_core::Network;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, IngestControlFixture,
    sample_regtest_upgrade_activations,
};
use zinder_wallet_rocksdb::{RocksDbWalletBuildOptions, build_wallet_from_canonical};

use crate::common::zinder_role_tokio_command;

const WAITING_EVENT: &str = "wallet_serving_pair_publisher_bootstrap_waiting";
const LIGHT_WALLET_WAITING_EVENT: &str = "light_wallet_serving_bootstrap_waiting";
const POSTGRES_WAITING_MESSAGE: &str = "waiting for PostgreSQL canonical construction";

/// A wallet-serving reader that waits for its first serving pair stops on
/// `SIGTERM`.
///
/// The ingest control here admits each reader but never answers writer
/// status, so both readers wait without a deadline. Each must still exit
/// cleanly once terminated.
#[tokio::test(flavor = "multi_thread")]
async fn wallet_readers_waiting_for_their_first_pair_stop_on_sigterm() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain),
        &sample_regtest_upgrade_activations(),
    )?;
    let primary = writer.canonical_primary()?;
    let reorg_window = primary.reorg_policy().reorg_window_blocks();
    let files = tempfile::tempdir()?;
    let wallet_path = files.path().join("wallet-primary");
    drop(
        build_wallet_from_canonical(
            primary,
            &wallet_path,
            RocksDbWalletBuildOptions {
                supported_reorg_depth: reorg_window,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        )?
        .store,
    );
    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;

    for (role, section) in [("query", "QUERY"), ("lightwalletd", "LIGHTWALLETD")] {
        let log_path = files.path().join(format!("{role}.stderr"));
        let reservation = TcpListener::bind("127.0.0.1:0")?;
        let listen_addr = reservation.local_addr()?;
        drop(reservation);
        let mut child = zinder_role_tokio_command(role)
            .env("ZINDER_NETWORK__NAME", "zcash-regtest")
            .env("ZINDER_INGEST_CONTROL__ADDR", control.endpoint())
            .env(
                format!("ZINDER_{section}__REORG_WINDOW_BLOCKS"),
                reorg_window.to_string(),
            )
            .env(
                format!("ZINDER_{section}__LISTEN_ADDR"),
                listen_addr.to_string(),
            )
            .env("ZINDER_LIGHTWALLETD__SERVING", "wallet")
            .env("ZINDER_OPS__LISTEN_ADDR", "127.0.0.1:0")
            .env("ZINDER_STORAGE__PATH", writer.canonical_primary_path())
            .env(
                "ZINDER_STORAGE__SECONDARY_PATH",
                files.path().join(format!("{role}-canonical-secondary")),
            )
            .env("ZINDER_WALLET__PATH", &wallet_path)
            .env(
                "ZINDER_WALLET__SECONDARY_PATH",
                files.path().join(format!("{role}-wallet-secondary")),
            )
            .kill_on_drop(true)
            .stderr(File::create(&log_path)?)
            .spawn()?;

        wait_for_log(&mut child, &log_path, WAITING_EVENT).await?;
        let pid = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .and_then(rustix::process::Pid::from_raw)
            .ok_or_else(|| eyre!("{role} has no process id"))?;
        rustix::process::kill_process(pid, rustix::process::Signal::TERM)?;
        let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .map_err(|_| eyre!("{role} kept waiting for its first pair after SIGTERM"))??;
        assert!(
            status.success(),
            "{role} exited with {status} after SIGTERM: {}",
            std::fs::read_to_string(&log_path)?
        );
    }
    control.shutdown().await
}

/// A light-wallet reader that waits for its first generation stops on
/// `SIGTERM`.
///
/// The ingest control here admits the reader but never answers writer
/// status, as a writer still reopening its store would, so the reader waits
/// without a deadline. It must still exit cleanly once terminated.
#[tokio::test(flavor = "multi_thread")]
async fn a_light_wallet_reader_waiting_for_its_first_generation_stops_on_sigterm() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain),
        &sample_regtest_upgrade_activations(),
    )?;
    let reorg_window = writer
        .canonical_primary()?
        .reorg_policy()
        .reorg_window_blocks();
    let files = tempfile::tempdir()?;
    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let log_path = files.path().join("compat-lightwalletd.stderr");
    let mut child = light_wallet_reader(&writer, &control, files.path(), reorg_window)?
        .stderr(File::create(&log_path)?)
        .spawn()?;

    wait_for_log(&mut child, &log_path, LIGHT_WALLET_WAITING_EVENT).await?;
    let pid = child
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .and_then(rustix::process::Pid::from_raw)
        .ok_or_else(|| eyre!("compat-lightwalletd has no process id"))?;
    rustix::process::kill_process(pid, rustix::process::Signal::TERM)?;
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .map_err(|_| {
            eyre!("compat-lightwalletd kept waiting for its first generation after SIGTERM")
        })??;
    assert!(
        status.success(),
        "compat-lightwalletd exited with {status} after SIGTERM: {}",
        std::fs::read_to_string(&log_path)?
    );
    control.shutdown().await
}

/// A light-wallet reader whose reorg window the store can never admit stops
/// startup at once, even while the writer has not answered writer status.
#[tokio::test(flavor = "multi_thread")]
async fn a_light_wallet_reader_the_store_refuses_exits_without_waiting() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain),
        &sample_regtest_upgrade_activations(),
    )?;
    let reorg_window = writer
        .canonical_primary()?
        .reorg_policy()
        .reorg_window_blocks();
    let files = tempfile::tempdir()?;
    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let log_path = files.path().join("compat-lightwalletd.stderr");
    let mut child = light_wallet_reader(
        &writer,
        &control,
        files.path(),
        reorg_window.saturating_sub(1).max(1),
    )?
    .stderr(File::create(&log_path)?)
    .spawn()?;

    let status = tokio::time::timeout(Duration::from_secs(30), child.wait())
        .await
        .map_err(|_| eyre!("compat-lightwalletd kept waiting on a store that refuses it"))??;
    let log = std::fs::read_to_string(&log_path)?;
    assert!(!status.success(), "a refused reader exited cleanly: {log}");
    assert!(
        log.contains("reorg window") && !log.contains(LIGHT_WALLET_WAITING_EVENT),
        "a refused reader waited or failed for another reason: {log}"
    );
    control.shutdown().await
}

/// Both lightwalletd readers over PostgreSQL stop on `SIGTERM` while the
/// database gives no answer.
#[tokio::test(flavor = "multi_thread")]
async fn postgres_lightwalletd_readers_waiting_for_their_store_stop_on_sigterm() -> Result<()> {
    let silent_database = TcpListener::bind("127.0.0.1:0")?;
    let read_url = format!(
        "postgresql://zinder@{}/zinder",
        silent_database.local_addr()?
    );
    let files = tempfile::tempdir()?;

    for serving in ["light-wallet", "wallet"] {
        let log_path = files.path().join(format!("{serving}.stderr"));
        let mut command = zinder_role_tokio_command("lightwalletd");
        command
            .env("ZINDER_NETWORK__NAME", "zcash-regtest")
            .env("ZINDER_NODE__JSON_RPC_ADDR", "http://127.0.0.1:1")
            .env("ZINDER_LIGHTWALLETD__SERVING", serving)
            .env("ZINDER_LIGHTWALLETD__LISTEN_ADDR", "127.0.0.1:0")
            .env("ZINDER_OPS__LISTEN_ADDR", "127.0.0.1:0")
            .env("ZINDER_STORAGE__ENGINE", "postgres")
            .env("ZINDER_STORAGE__POSTGRES__READ_URL", &read_url)
            .env("ZINDER_STORAGE__POSTGRES__SCHEMA", "canonical")
            .env("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable")
            .env("ZINDER_STORAGE__POSTGRES__STATEMENT_TIMEOUT_MS", "500")
            .env("ZINDER_STORAGE__SEGMENT_STORE__BACKEND", "fs")
            .env("ZINDER_STORAGE__SEGMENT_STORE__PATH", files.path())
            .kill_on_drop(true)
            .stderr(File::create(&log_path)?);
        if serving == "wallet" {
            command
                .env("ZINDER_WALLET__POSTGRES__READ_URL", &read_url)
                .env("ZINDER_WALLET__POSTGRES__SCHEMA", "wallet");
        }
        let mut child = command.spawn()?;

        wait_for_log(&mut child, &log_path, POSTGRES_WAITING_MESSAGE).await?;
        let pid = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .and_then(rustix::process::Pid::from_raw)
            .ok_or_else(|| eyre!("{serving} lightwalletd has no process id"))?;
        rustix::process::kill_process(pid, rustix::process::Signal::TERM)?;
        let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .map_err(|_| eyre!("{serving} lightwalletd kept waiting for its store"))??;
        assert!(
            status.success(),
            "{serving} lightwalletd exited with {status} after SIGTERM: {}",
            std::fs::read_to_string(&log_path)?
        );
    }
    Ok(())
}

/// Builds `zinder run lightwalletd` in the light-wallet profile over
/// `writer`'s store, admitted by `control`.
fn light_wallet_reader(
    writer: &CanonicalWriterFixture,
    control: &IngestControlFixture,
    files: &Path,
    reorg_window: u32,
) -> Result<tokio::process::Command> {
    let reservation = TcpListener::bind("127.0.0.1:0")?;
    let listen_addr = reservation.local_addr()?;
    drop(reservation);
    let mut command = zinder_role_tokio_command("lightwalletd");
    command
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .env("ZINDER_INGEST_CONTROL__ADDR", control.endpoint())
        .env("ZINDER_NODE__JSON_RPC_ADDR", "http://127.0.0.1:1")
        .env("ZINDER_LIGHTWALLETD__SERVING", "light-wallet")
        .env(
            "ZINDER_LIGHTWALLETD__REORG_WINDOW_BLOCKS",
            reorg_window.to_string(),
        )
        .env("ZINDER_LIGHTWALLETD__LISTEN_ADDR", listen_addr.to_string())
        .env("ZINDER_OPS__LISTEN_ADDR", "127.0.0.1:0")
        .env("ZINDER_STORAGE__PATH", writer.canonical_primary_path())
        .env(
            "ZINDER_STORAGE__SECONDARY_PATH",
            files.join("lightwalletd-canonical-secondary"),
        )
        .kill_on_drop(true);
    Ok(command)
}

async fn wait_for_log(
    child: &mut tokio::process::Child,
    log_path: &Path,
    needle: &str,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let log = std::fs::read_to_string(log_path)?;
        if log.contains(needle) {
            return Ok(());
        }
        if let Some(status) = child.try_wait()? {
            return Err(eyre!("reader exited with {status} before {needle}: {log}"));
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(eyre!("reader never logged {needle}: {log}"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
