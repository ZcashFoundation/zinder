#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

use std::{
    fs,
    net::SocketAddr,
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

use prost::Message as _;
use tempfile::tempdir;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpStream,
    process::{Child as TokioChild, Command as TokioCommand},
    time::timeout,
};
use tonic::transport::{Channel, Endpoint};
use tonic_health::pb::health_check_response::ServingStatus;
use zinder_core::{BlockHeight, Network, wire::encode_rpc_block_hash_hex};
use zinder_explorer_views::{BLOCK_SUMMARY_COLUMN_FAMILY, BlockSummaryConsumer};
use zinder_proto::{
    capabilities::{
        EXPLORER_BLOCK_SUMMARY_V1, EXPLORER_OVERVIEW_SNAPSHOT_V1, EXPLORER_TRANSACTION_DETAIL_V1,
        EXPLORER_TRANSACTION_FEES_V1,
    },
    v1::explorer::{
        BlockDetailRequest, BlockSummary, BlockSummaryRecord, DisplacedBlockHistoryRequest,
        ServerInfoRequest, block_detail_request, explorer_query_client::ExplorerQueryClient,
    },
};
use zinder_runtime::BearerTokenClientInterceptor;
use zinder_store::DEFAULT_SETTLED_SEGMENT_BLOCKS;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, PROBE_WAIT_LIMIT, PublicListenerProbe,
    open_test_materialized_view_store_for_canonical, sample_regtest_upgrade_activations,
};

#[test]
fn print_config_accepts_explorer_bearer_token_path() -> eyre::Result<()> {
    let tempdir = tempdir()?;
    let storage_path = tempdir.path().join("materialized-view-print-config-store");
    let secondary_path = tempdir
        .path()
        .join("materialized-view-print-config-secondary");
    let token_path = tempdir.path().join("materialized-view-explorer.token");
    fs::write(&token_path, "expected-token\n")?;

    let output = zinder_explorer_command()
        .args([
            "--print-config",
            "--network",
            "zcash-regtest",
            "--storage-path",
            path_str(&storage_path)?,
            "--secondary-path",
            path_str(&secondary_path)?,
            "--listen-addr",
            "127.0.0.1:9068",
            "--bearer-token-path",
            path_str(&token_path)?,
        ])
        .output()?;

    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout)?;
    let stderr = String::from_utf8(output.stderr)?;
    assert!(stdout.contains("[explorer_query]"), "{stdout}");
    assert!(
        stdout.contains(&format!(
            "bearer_token_path = \"{}\"",
            path_str(&token_path)?
        )),
        "{stdout}"
    );
    assert!(!stdout.contains("expected-token"), "{stdout}");
    assert!(!stderr.contains("expected-token"), "{stderr}");

    Ok(())
}

#[test]
fn cors_origins_reject_wildcard_with_inline_or_file_bearer_auth() -> eyre::Result<()> {
    let storage = tempdir()?;
    let config_path = storage.path().join("explorer.toml");
    let token_path = storage.path().join("explorer.token");
    let token = "fixture-browser-token";
    fs::write(&token_path, token)?;
    for origin in ["*", "https://explorer.example"] {
        fs::write(
            &config_path,
            format!("[explorer_query]\ncors_origins = [\"{origin}\"]\n"),
        )?;
        for (name, configured_token) in [
            ("ZINDER_EXPLORER_QUERY__BEARER_TOKEN", token),
            (
                "ZINDER_EXPLORER_QUERY__BEARER_TOKEN_PATH",
                path_str(&token_path)?,
            ),
        ] {
            let output = zinder_explorer_command()
                .env_clear()
                .args(["--print-config", "--network", "zcash-regtest", "--config"])
                .arg(&config_path)
                .env(name, configured_token)
                .output()?;
            let stdout = String::from_utf8(output.stdout)?;
            let stderr = String::from_utf8(output.stderr)?;
            assert!(!stdout.contains(token), "{stdout}");
            assert!(!stderr.contains(token), "{stderr}");
            if origin == "*" {
                assert!(!output.status.success(), "{stdout}");
                assert!(
                    stderr.contains("explorer_query.cors_origins requires specific origins"),
                    "{stderr}"
                );
            } else {
                assert!(output.status.success(), "{stderr}");
                assert!(stdout.contains(origin), "{stdout}");
            }
        }
    }
    Ok(())
}

#[test]
fn wallet_serving_explorer_image_config_resolves() -> eyre::Result<()> {
    let output = zinder_explorer_command()
        .args(["--print-config"])
        .env("ZINDER_NETWORK__NAME", "zcash-testnet")
        .env("ZINDER_NODE__JSON_RPC_ADDR", "http://127.0.0.1:18232")
        .env("ZINDER_STORAGE__PATH", "/var/lib/zinder/canonical")
        .env(
            "ZINDER_STORAGE__SECONDARY_PATH",
            "/var/lib/zinder/explorer/secondary",
        )
        .env("ZINDER_EXPLORER_QUERY__LISTEN_ADDR", "[::]:9068")
        .env(
            "ZINDER_EXPLORER_QUERY__WALLET_QUERY_ENDPOINT",
            "http://127.0.0.1:9102",
        )
        .env("ZINDER_OPS__LISTEN_ADDR", "[::]:9069")
        .env("ZINDER_SECURITY__ALLOW_PUBLIC_BIND", "true")
        .output()?;

    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout)?;
    for expected in [
        "path = \"/var/lib/zinder/canonical\"",
        "secondary_path = \"/var/lib/zinder/explorer/secondary\"",
        "listen_addr = \"[::]:9068\"",
        "wallet_query_endpoint = \"http://127.0.0.1:9102\"",
        "listen_addr = \"[::]:9069\"",
        "allow_public_bind = true",
    ] {
        assert!(stdout.contains(expected), "missing {expected}: {stdout}");
    }

    Ok(())
}

#[test]
fn default_secondary_path_matches_wallet_serving_explorer_layout() -> eyre::Result<()> {
    let output = zinder_explorer_command()
        .args(["--print-config", "--network", "zcash-regtest"])
        .output()?;

    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout)?;
    assert!(
        stdout.contains("secondary_path = \"/var/lib/zinder/explorer/secondary\""),
        "{stdout}"
    );

    Ok(())
}

#[test]
fn invalid_explorer_bearer_token_path_is_rejected() -> eyre::Result<()> {
    let tempdir = tempdir()?;
    let storage_path = tempdir.path().join("materialized-view-invalid-token-store");
    let secondary_path = tempdir
        .path()
        .join("materialized-view-invalid-token-secondary");
    let token_path = tempdir.path().join("materialized-view-empty.token");
    fs::write(&token_path, "\n")?;

    let output = zinder_explorer_command()
        .args([
            "--print-config",
            "--network",
            "zcash-regtest",
            "--storage-path",
            path_str(&storage_path)?,
            "--secondary-path",
            path_str(&secondary_path)?,
            "--listen-addr",
            "127.0.0.1:9068",
            "--bearer-token-path",
            path_str(&token_path)?,
        ])
        .output()?;

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr)?;
    assert!(
        stderr.contains("bearer token must not be empty"),
        "{stderr}"
    );

    Ok(())
}

#[tokio::test]
async fn runtime_starts_without_materialized_view_store_and_omits_materialized_view_capabilities()
-> eyre::Result<()> {
    // With no primary store there is no secondary to open, so a secondary path that
    // cannot be created (a regular file here) must not stop a storeless start.
    let tempdir = tempdir()?;
    let storage_path = tempdir.path().join("store");
    fs::create_dir(&storage_path)?;
    let secondary_path = tempdir.path().join("explorer-secondary");
    fs::write(&secondary_path, "not a directory")?;
    let config_path = tempdir.path().join("zinder-explorer-query.toml");
    let listen_addr = unused_loopback_addr()?;
    fs::write(
        &config_path,
        explorer_config_toml(&storage_path, &secondary_path, listen_addr)?,
    )?;

    let mut child = zinder_explorer_tokio_command()
        .args(["--config", path_str(&config_path)?])
        .spawn()?;

    let channel = await_explorer_channel(listen_addr).await;
    if channel.is_err() {
        let _ = child.kill().await;
        let _ = child.wait().await;
    }
    let channel = channel?;
    let mut client = ExplorerQueryClient::new(channel);
    let server_info = tokio::time::timeout(
        Duration::from_secs(5),
        client.server_info(ServerInfoRequest {}),
    )
    .await;

    let _ = child.kill().await;
    let _ = child.wait().await;

    let explorer_info = server_info
        .map_err(|_| eyre::eyre!("explorer ServerInfo request timed out"))??
        .into_inner()
        .info
        .ok_or_else(|| eyre::eyre!("server info missing info envelope"))?;
    let common = explorer_info
        .common
        .ok_or_else(|| eyre::eyre!("server info missing common envelope"))?;

    assert!(
        !common
            .capabilities
            .iter()
            .any(|capability| capability == EXPLORER_TRANSACTION_DETAIL_V1),
        "{:?}",
        common.capabilities
    );
    assert!(
        !common
            .capabilities
            .iter()
            .any(|capability| capability == EXPLORER_BLOCK_SUMMARY_V1),
        "{:?}",
        common.capabilities
    );
    assert!(
        !common
            .capabilities
            .iter()
            .any(|capability| capability == EXPLORER_OVERVIEW_SNAPSHOT_V1),
        "{:?}",
        common.capabilities
    );
    assert!(
        !common
            .capabilities
            .iter()
            .any(|capability| capability == EXPLORER_TRANSACTION_FEES_V1),
        "{:?}",
        common.capabilities
    );

    Ok(())
}

fn zinder_explorer_command() -> Command {
    crate::common::zinder_role_command("explorer-query")
}

fn zinder_explorer_tokio_command() -> TokioCommand {
    let mut command = crate::common::zinder_role_tokio_command("explorer-query");
    command.stdout(Stdio::null()).stderr(Stdio::null());
    command
}

fn explorer_config_toml(
    storage_path: &Path,
    secondary_path: &Path,
    listen_addr: SocketAddr,
) -> eyre::Result<String> {
    Ok(format!(
        r#"[network]
name = "zcash-regtest"

[storage]
path = "{}"
secondary_path = "{}"

[explorer_query]
listen_addr = "{}"
wallet_query_endpoint = "http://127.0.0.1:1"

[ops]
listen_addr = "none"
"#,
        path_str(storage_path)?,
        path_str(secondary_path)?,
        listen_addr,
    ))
}

fn unused_loopback_addr() -> eyre::Result<SocketAddr> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?)
}

async fn await_explorer_channel(listen_addr: SocketAddr) -> eyre::Result<Channel> {
    let endpoint = format!("http://{listen_addr}");
    for _ in 0..100 {
        match Endpoint::from_shared(endpoint.clone())?.connect().await {
            Ok(channel) => return Ok(channel),
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    Err(eyre::eyre!(
        "explorer did not accept gRPC connections at {listen_addr}"
    ))
}

fn path_str(path: &Path) -> eyre::Result<&str> {
    path.to_str()
        .ok_or_else(|| eyre::eyre!("path is not valid UTF-8: {}", path.display()))
}

#[test]
fn data_dir_and_inline_bearer_token_work_with_redaction() -> eyre::Result<()> {
    let scratch = tempfile::tempdir()?;
    let custom_dir = scratch.path().join("zinder-root");
    let output = zinder_explorer_command()
        .args(["--print-config"])
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .env("ZINDER_STORAGE__DATA_DIR", &custom_dir)
        .env(
            "ZINDER_EXPLORER_QUERY__BEARER_TOKEN",
            "explorer-inline-secret",
        )
        .env("ZINDER_INGEST__SOURCE", "zebra-json-rpc")
        .output()?;
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout)?;
    assert!(
        stdout.contains(&format!(
            "path = \"{}\"",
            custom_dir.join("canonical").display()
        )),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!(
            "secondary_path = \"{}\"",
            custom_dir.join("explorer").display()
        )),
        "{stdout}"
    );
    assert!(stdout.contains("bearer_token = \"[REDACTED]\""), "{stdout}");
    assert!(!stdout.contains("explorer-inline-secret"), "{stdout}");

    let conflict = zinder_explorer_command()
        .args(["--print-config"])
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .env(
            "ZINDER_EXPLORER_QUERY__BEARER_TOKEN_PATH",
            scratch.path().join("tok"),
        )
        .env(
            "ZINDER_EXPLORER_QUERY__BEARER_TOKEN",
            "explorer-inline-secret",
        )
        .output()?;
    assert!(!conflict.status.success(), "{conflict:?}");
    let stderr = String::from_utf8(conflict.stderr)?;
    assert!(!stderr.contains("explorer-inline-secret"), "{stderr}");
    Ok(())
}

struct ExplorerChildGuard(TokioChild);

impl Drop for ExplorerChildGuard {
    fn drop(&mut self) {
        let _ = self.0.start_kill();
    }
}

async fn scrape_ops_metrics(ops_addr: SocketAddr) -> eyre::Result<String> {
    let mut stream = TcpStream::connect(ops_addr).await?;
    stream
        .write_all(
            format!("GET /metrics HTTP/1.1\r\nHost: {ops_addr}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await?;
    let text = String::from_utf8(response)?;
    let (head, body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| eyre::eyre!("malformed /metrics HTTP response"))?;
    eyre::ensure!(
        head.starts_with("HTTP/1.1 200 OK"),
        "unexpected /metrics status: {head}"
    );
    Ok(body.to_owned())
}

fn settled_segment_metric(exposition: &str, suffix: &str, kind: &str) -> eyre::Result<u64> {
    let prefix = format!("zinder_store_settled_segment_{suffix}{{kind=\"{kind}\"}} ");
    let raw_metric = exposition
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .ok_or_else(|| eyre::eyre!("missing settled-segment metric line `{prefix}`"))?;
    Ok(raw_metric.trim().parse()?)
}

fn seed_settled_explorer_fixture() -> eyre::Result<CanonicalWriterFixture> {
    let chain =
        ChainFixture::new(Network::ZcashRegtest).extend_blocks(DEFAULT_SETTLED_SEGMENT_BLOCKS);
    let mut canonical = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(DEFAULT_SETTLED_SEGMENT_BLOCKS - 1)),
        &sample_regtest_upgrade_activations(),
    )?;
    canonical.append_settled_blocks(&chain)?;
    let target_block = chain
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre::eyre!("missing fixture block 1"))?;
    let mv_primary =
        open_test_materialized_view_store_for_canonical(canonical.canonical_primary_path())?;
    let summary_record = BlockSummaryRecord {
        summary: Some(BlockSummary {
            block_height: 1,
            block_hash: encode_rpc_block_hash_hex(target_block.hash),
            previous_block_hash: encode_rpc_block_hash_hex(target_block.parent_hash),
            block_time_unix_seconds: i64::from(target_block.block_time_seconds),
            transaction_count: 0,
            total_size_bytes: u64::try_from(target_block.raw_block_bytes.len())?,
            confirmations: DEFAULT_SETTLED_SEGMENT_BLOCKS,
            is_canonical: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    mv_primary.put_consumer(
        BLOCK_SUMMARY_COLUMN_FAMILY,
        &BlockSummaryConsumer::key_for_height(BlockHeight::new(1)),
        &summary_record.encode_to_vec(),
    )?;
    Ok(canonical)
}

async fn await_explorer_subprocess_ready(
    grpc: SocketAddr,
    ops: SocketAddr,
    child: &mut ExplorerChildGuard,
) -> eyre::Result<PublicListenerProbe> {
    let mut last_probe_status = String::from("not yet connected");
    timeout(PROBE_WAIT_LIMIT, async {
        loop {
            if let Some(status) = child.0.try_wait()? {
                eyre::bail!("zinder-explorer-query exited before readiness: {status}");
            }
            match PublicListenerProbe::connect(grpc, ops).await {
                Ok(probe) => match probe.agreed_status().await {
                    Ok(ServingStatus::Serving) => break Ok(probe),
                    Ok(status) => last_probe_status = format!("status={status:?}"),
                    Err(error) => last_probe_status = format!("agreed_status err={error}"),
                },
                Err(error) => last_probe_status = format!("connect err={error}"),
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| eyre::eyre!("timed out waiting for explorer readiness ({last_probe_status})"))?
}

async fn await_settled_histograms(ops: SocketAddr) -> eyre::Result<String> {
    // Histograms drain on zinder-runtime's 5s upkeep interval.
    timeout(Duration::from_secs(10), async {
        loop {
            let body = scrape_ops_metrics(ops).await?;
            let ready = ["shielded", "supplement"].into_iter().all(|kind| {
                settled_segment_metric(&body, "pread_duration_seconds_count", kind)
                    .is_ok_and(|count| count > 0)
            });
            if ready {
                break Ok::<String, eyre::Report>(body);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await?
}

fn assert_initial_settled_metrics(metrics: &str) -> eyre::Result<u64> {
    for kind in ["shielded", "supplement"] {
        assert_eq!(
            settled_segment_metric(metrics, "cache_open_readers", kind)?,
            1
        );
        assert!(settled_segment_metric(metrics, "cache_index_heap_bytes", kind)? > 0);
        assert_eq!(
            settled_segment_metric(metrics, "cache_misses_total", kind)?,
            1
        );
        assert!(settled_segment_metric(metrics, "pread_bytes_total", kind)? > 0);
    }
    settled_segment_metric(metrics, "pread_bytes_total", "supplement")
}

async fn assert_explorer_metrics_session(
    probe: &PublicListenerProbe,
    ops: SocketAddr,
    token_text: &str,
) -> eyre::Result<()> {
    let initial_metrics = scrape_ops_metrics(ops).await?;
    let initial_supplement_pread_bytes = assert_initial_settled_metrics(&initial_metrics)?;

    let token = token_text.parse()?;
    let mut explorer = ExplorerQueryClient::with_interceptor(
        probe.channel(),
        BearerTokenClientInterceptor::new(Some(&token))?,
    );
    // The Explorer serves before it attaches its views.
    timeout(Duration::from_secs(10), async {
        loop {
            let attached = explorer
                .server_info(ServerInfoRequest {})
                .await?
                .into_inner()
                .info
                .is_some_and(|server_info| !server_info.materialized_view_identities.is_empty());
            if attached {
                return Ok::<_, eyre::Report>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(|_| eyre::eyre!("the Explorer never attached its views"))??;
    for _ in 0..2 {
        let response = explorer
            .block_transactions(BlockDetailRequest {
                selector: Some(block_detail_request::Selector::BlockHeight(1)),
                at_epoch_id: None,
            })
            .await?
            .into_inner();
        assert_eq!(
            response
                .summary
                .as_ref()
                .map(|summary| summary.block_height),
            Some(1)
        );
    }

    let final_metrics = await_settled_histograms(ops).await?;
    assert!(settled_segment_metric(&final_metrics, "cache_hits_total", "supplement")? >= 2);
    assert_eq!(
        settled_segment_metric(&final_metrics, "cache_misses_total", "supplement")?,
        1
    );
    assert!(
        settled_segment_metric(&final_metrics, "pread_bytes_total", "supplement")?
            > initial_supplement_pread_bytes
    );
    Ok(())
}

#[test]
fn startup_with_a_primary_fails_naming_an_uncreatable_secondary_path() -> eyre::Result<()> {
    let seeded = seed_settled_explorer_fixture()?;
    let dir = tempdir()?;
    let secondary_path = dir.path().join("secondary");
    fs::write(&secondary_path, "not a directory")?;
    let token_path = dir.path().join("explorer.token");
    fs::write(&token_path, "test-token")?;
    let grpc = unused_loopback_addr()?;
    let ops = unused_loopback_addr()?;

    let output = zinder_explorer_command()
        .args([
            "--network",
            "zcash-regtest",
            "--storage-path",
            path_str(seeded.canonical_primary_path())?,
            "--secondary-path",
            path_str(&secondary_path)?,
            "--listen-addr",
            &grpc.to_string(),
            "--ops-listen-addr",
            &ops.to_string(),
            "--bearer-token-path",
            path_str(&token_path)?,
        ])
        .output()?;

    assert!(!output.status.success(), "{output:?}");
    let stderr = String::from_utf8(output.stderr)?;
    assert!(
        stderr.contains("could not create explorer secondary directory")
            && stderr.contains(path_str(&secondary_path)?),
        "{stderr}"
    );
    drop(seeded);
    Ok(())
}

#[tokio::test]
async fn explorer_startup_exports_settled_segment_metrics_from_opened_readers() -> eyre::Result<()>
{
    let seeded = seed_settled_explorer_fixture()?;
    let grpc = unused_loopback_addr()?;
    let ops = unused_loopback_addr()?;
    let dir = tempdir()?;
    let secondary_root = dir.path().join("missing-parent").join("secondary");
    let token_path = dir.path().join("explorer.token");
    fs::write(&token_path, "test-token")?;

    let mut child = ExplorerChildGuard(
        zinder_explorer_tokio_command()
            .args([
                "--network",
                "zcash-regtest",
                "--storage-path",
                path_str(seeded.canonical_primary_path())?,
                "--secondary-path",
                path_str(&secondary_root)?,
                "--listen-addr",
                &grpc.to_string(),
                "--ops-listen-addr",
                &ops.to_string(),
                "--bearer-token-path",
                path_str(&token_path)?,
            ])
            .spawn()?,
    );

    let outcome = async {
        let probe = await_explorer_subprocess_ready(grpc, ops, &mut child).await?;
        assert_explorer_metrics_session(&probe, ops, "test-token").await
    }
    .await;

    let _ = child.0.kill().await;
    let _ = child.0.wait().await;
    drop(seeded);
    outcome
}

async fn readyz_status(ops_addr: SocketAddr) -> eyre::Result<String> {
    Ok(readyz_response(ops_addr)
        .await?
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned())
}

/// Returns the whole `/readyz` response, status line and body.
async fn readyz_response(ops_addr: SocketAddr) -> eyre::Result<String> {
    let mut stream = TcpStream::connect(ops_addr).await?;
    stream
        .write_all(
            format!("GET /readyz HTTP/1.1\r\nHost: {ops_addr}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await?;
    Ok(String::from_utf8(response)?)
}

/// Waits until `/readyz` answers 200 and lists the views as a degraded
/// dependency exactly when `degraded` is set.
async fn await_readyz_view_degradation(ops: SocketAddr, degraded: bool) -> eyre::Result<()> {
    timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(response) = readyz_response(ops).await {
                let ready = response
                    .lines()
                    .next()
                    .is_some_and(|line| line.contains("200"));
                if ready && response.contains("\"materialized_view_catchup\"") == degraded {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(|_| eyre::eyre!("/readyz never answered ready with degraded views={degraded}"))
}

/// Replaces the view store's `CURRENT` with a FIFO, so the Explorer's next
/// view catch-up blocks reading it, holding its catch-up barrier.
fn stall_view_catch_ups(current: &Path) -> eyre::Result<()> {
    fs::remove_file(current)?;
    eyre::ensure!(Command::new("mkfifo").arg(current).status()?.success());
    Ok(())
}

/// Restores `CURRENT` and feeds `contents` to the catch-up blocked on the
/// FIFO, which then returns.
fn release_view_catch_ups(current: &Path, contents: Vec<u8>) -> eyre::Result<()> {
    let fifo = current.with_file_name("CURRENT.stalled");
    fs::hard_link(current, &fifo)?;
    let restored = current.with_file_name("CURRENT.restored");
    fs::write(&restored, &contents)?;
    fs::rename(&restored, current)?;
    // Opening the FIFO's write end waits for its blocked reader.
    std::thread::spawn(move || {
        let fed = fs::OpenOptions::new()
            .write(true)
            .open(&fifo)
            .and_then(|mut writer| std::io::Write::write_all(&mut writer, &contents));
        drop(fs::remove_file(&fifo));
        fed
    });
    Ok(())
}

type AuthenticatedExplorerClient = ExplorerQueryClient<
    tonic::service::interceptor::InterceptedService<Channel, BearerTokenClientInterceptor>,
>;

fn block_one() -> BlockDetailRequest {
    BlockDetailRequest {
        selector: Some(block_detail_request::Selector::BlockHeight(1)),
        at_epoch_id: None,
    }
}

/// Waits until a view RPC answers as `serves` expects.
async fn await_view_rpc(explorer: &AuthenticatedExplorerClient, serves: bool) -> eyre::Result<()> {
    timeout(Duration::from_secs(10), async {
        loop {
            let outcome = explorer.clone().block_transactions(block_one()).await;
            let matches = if serves {
                outcome.is_ok()
            } else {
                outcome
                    .err()
                    .is_some_and(|status| status.code() == tonic::Code::Unavailable)
            };
            if matches {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(|_| eyre::eyre!("the view RPC never answered with serves={serves}"))
}

async fn assert_concurrent_view_rpcs_refused_promptly(
    explorer: &AuthenticatedExplorerClient,
) -> eyre::Result<()> {
    let started = tokio::time::Instant::now();
    let mut calls = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let mut client = explorer.clone();
        calls.spawn(async move { client.block_transactions(block_one()).await });
    }
    while let Some(call) = calls.join_next().await {
        let code = call?.err().map(|status| status.code());
        eyre::ensure!(
            code == Some(tonic::Code::Unavailable),
            "a view RPC during the stall returned {code:?}"
        );
    }
    eyre::ensure!(
        started.elapsed() < Duration::from_secs(5),
        "view RPCs waited on the stalled catch-up"
    );
    Ok(())
}

async fn terminate_within(child: &mut ExplorerChildGuard, bound: Duration) -> eyre::Result<()> {
    let pid = child
        .0
        .id()
        .ok_or_else(|| eyre::eyre!("the Explorer has no pid"))?;
    eyre::ensure!(
        Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()?
            .success()
    );
    let exited = timeout(bound, child.0.wait())
        .await
        .map_err(|_| eyre::eyre!("the Explorer outlived SIGTERM behind the stalled catch-up"))??;
    eyre::ensure!(exited.success(), "{exited}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_view_catch_up_blocks_neither_rpcs_nor_shutdown() -> eyre::Result<()> {
    let seeded = seed_settled_explorer_fixture()?;
    let grpc = unused_loopback_addr()?;
    let ops = unused_loopback_addr()?;
    let dir = tempdir()?;
    let token_path = dir.path().join("explorer.token");
    fs::write(&token_path, "test-token")?;
    let mut child = ExplorerChildGuard(
        zinder_explorer_tokio_command()
            .args([
                "--network",
                "zcash-regtest",
                "--storage-path",
                path_str(seeded.canonical_primary_path())?,
                "--secondary-path",
                path_str(&dir.path().join("secondary"))?,
                "--listen-addr",
                &grpc.to_string(),
                "--ops-listen-addr",
                &ops.to_string(),
                "--bearer-token-path",
                path_str(&token_path)?,
            ])
            .spawn()?,
    );
    let current = zinder_explorer_views::MaterializedViewStore::path_for_canonical(
        seeded.canonical_primary_path(),
    )
    .join("CURRENT");

    let outcome = async {
        let probe = await_explorer_subprocess_ready(grpc, ops, &mut child).await?;
        let token = "test-token".parse()?;
        let explorer = ExplorerQueryClient::with_interceptor(
            probe.channel(),
            BearerTokenClientInterceptor::new(Some(&token))?,
        );
        await_view_rpc(&explorer, true).await?;
        await_readyz_view_degradation(ops, false).await?;
        let current_contents = fs::read(&current)?;
        stall_view_catch_ups(&current)?;
        await_view_rpc(&explorer, false).await?;
        // The stalled catch-up degrades the views without taking the
        // Explorer out of rotation, and the cause clears once it returns.
        await_readyz_view_degradation(ops, true).await?;
        release_view_catch_ups(&current, current_contents)?;
        await_view_rpc(&explorer, true).await?;
        await_readyz_view_degradation(ops, false).await?;

        stall_view_catch_ups(&current)?;
        await_view_rpc(&explorer, false).await?;

        assert_concurrent_view_rpcs_refused_promptly(&explorer).await?;
        explorer
            .clone()
            .displaced_block_history(DisplacedBlockHistoryRequest::default())
            .await?;
        let readyz = readyz_status(ops).await?;
        eyre::ensure!(readyz.contains("200"), "{readyz}");
        terminate_within(&mut child, Duration::from_secs(10)).await
    }
    .await;

    let _ = fs::remove_file(&current);
    drop(seeded);
    outcome
}
