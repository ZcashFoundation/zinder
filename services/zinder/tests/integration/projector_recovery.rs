use std::{fs, net::SocketAddr, path::Path, sync::Arc, time::Duration};

use eyre::{Result, bail, ensure};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tokio::{
    net::{TcpListener, TcpStream},
    process::Command,
    time::{sleep, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use zinder_core::Network;
use zinder_ingest::{
    CanonicalCheckpointStagingRoot, CanonicalControlGrpcAdapter, CanonicalControlHandle,
    CanonicalFollowConfig, CanonicalFollower, DEFAULT_MAX_REPLACEMENT_BYTES,
    canonical_control_channel, follow_canonical_tip_with_control,
};
use zinder_projector::{
    recovery_archive::RECOVERY_ARCHIVE_MANIFEST_FILE_NAME,
    state_bundle::{
        STATE_BUNDLE_FORMAT_VERSION, STATE_BUNDLE_MANIFEST_FILE_NAME, STATE_BUNDLE_TOPOLOGY,
    },
};
use zinder_runtime::{BearerToken, ComposedReadiness, Readiness};
use zinder_source::{NodeAuth, ZebraJsonRpcSource};
use zinder_store::{RawBlobRetention, RocksDbResourceBudget};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, JsonRpcTestServer, RpcReply, method,
    sample_regtest_upgrade_activations,
};

const NETWORK: Network = Network::ZcashRegtest;
const TOKEN: &str = "fixture-control-token";
const WAIT: Duration = Duration::from_secs(30);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backup_receipt_verifies_and_restores_the_owner_checkpoint_offline() -> Result<()> {
    let scratch = tempfile::tempdir()?;
    let root = scratch.path();
    let staging = root.join("staging");
    fs::create_dir(&staging)?;
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let chain = ChainFixture::new(NETWORK)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(2);
    let mut writer =
        CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)?;
    let store = writer.take_canonical_primary()?;
    let tip = store.event_fence().visible_tip();
    let node =
        JsonRpcTestServer::start([method("getbestblockheightandhash").reply_with(move |_| {
            RpcReply::result(json!({ "height": tip.height.value(), "hash": tip.hash.as_bytes() }))
        })])?;
    let source = ZebraJsonRpcSource::new(NETWORK, node.url(), NodeAuth::None, WAIT)?;
    let token: BearerToken = TOKEN.parse()?;
    let (handle, commands) = canonical_control_channel();
    let reader =
        zinder_proto::v1::ingest::ingest_control_server::IngestControlServer::with_interceptor(
            zinder_testkit::IngestControlFixtureService::new(NETWORK)
                .with_writer_status(Owner(handle.clone())),
            zinder_runtime::BearerTokenServerInterceptor::new(Some(token.clone())),
        );
    let service = CanonicalControlGrpcAdapter::new(
        handle,
        CanonicalCheckpointStagingRoot::new(staging),
        RocksDbResourceBudget::for_local_tests(),
    )
    .with_bearer_token(Some(token.clone()))
    .with_checkpoint_bearer_token(Some(token))
    .into_server();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let owner_port = TcpListener::bind("127.0.0.1:0").await?;
    write_projector_config(
        root,
        writer.canonical_primary_path(),
        store.reorg_policy().reorg_window_blocks(),
        listener.local_addr()?,
        owner_port.local_addr()?,
    )?;

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &source,
        activations,
        CanonicalFollowConfig {
            request_timeout: WAIT,
            poll_interval: Duration::from_millis(50),
            lag_threshold_blocks: 1,
            target_height: None,
            event_retention_window: None,
            event_retention_check_interval: WAIT,
            max_replacement_bytes: DEFAULT_MAX_REPLACEMENT_BYTES,
            mempool_ready_gate: None,
            node_failover: None,
            retained_history_check_interval: None,
        },
        &readiness,
        &cancel,
    );
    let archive = root.join("wallet-backup");
    let pin = tokio::select! {
        result = capture_with_owner(root, owner_port, &archive) => result?,
        result = follow_canonical_tip_with_control(store, follower, commands) => {
            result?;
            bail!("canonical follower exited before the backup")
        },
        result = Server::builder().add_service(service).add_service(reader).serve_with_incoming(TcpListenerStream::new(listener)) => {
            result?;
            bail!("canonical control exited before the backup")
        },
    };
    drop(node);
    assert_state_bundle_format_and_topology_are_pinned(root, &archive, &pin).await?;
    verify_and_restore_offline(root, &archive, &pin).await
}

/// A fresh bundle carries format 2 and topology `rocksdb`.
///
/// Rewriting either field in place is refused by both offline operations with
/// the matching manifest error, before any payload is copied. The outer
/// manifest is left as is, because its digest check runs after the inner
/// manifest validation.
async fn assert_state_bundle_format_and_topology_are_pinned(
    root: &Path,
    archive: &Path,
    pin: &str,
) -> Result<()> {
    let manifest_path = archive.join(STATE_BUNDLE_MANIFEST_FILE_NAME);
    let original = fs::read(&manifest_path)?;
    let fresh: serde_json::Value = serde_json::from_slice(&original)?;
    assert_eq!(fresh["format_version"], 2);
    assert_eq!(fresh["format_version"], STATE_BUNDLE_FORMAT_VERSION);
    assert_eq!(fresh["topology"], "rocksdb");
    assert_eq!(fresh["topology"], STATE_BUNDLE_TOPOLOGY);

    let destination = root.join("refused-restore");
    let cases = [
        ("format_version", json!(1), "format version must be 2"),
        (
            "topology",
            json!("rocksdb-single-host"),
            "topology must be exactly rocksdb",
        ),
    ];
    for (field, replacement, expected) in cases {
        let mut rewritten = fresh.clone();
        rewritten[field] = replacement;
        fs::write(&manifest_path, serde_json::to_vec(&rewritten)?)?;
        for operation in ["verify", "restore"] {
            let mut command = projector(root);
            command
                .args([operation, "--network", "zcash-regtest", "--sha256", pin])
                .arg("--archive")
                .arg(archive);
            if operation == "restore" {
                command.arg("--into").arg(&destination);
            }
            let output = timeout(WAIT, command.output()).await??;
            assert_eq!(output.status.code(), Some(1), "{operation} {field}");
            assert_eq!(output.stdout, b"");
            let stderr = String::from_utf8(output.stderr)?;
            assert!(
                stderr.contains(expected),
                "{operation} {field} was not refused for {expected:?}: {stderr}"
            );
            assert!(!destination.exists(), "{operation} {field}");
            let staged = fs::read_dir(root)?
                .filter_map(std::result::Result::ok)
                .any(|entry| {
                    entry
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".zinder-restore-")
                });
            assert!(!staged, "{operation} {field} left a restore stage");
        }
    }
    fs::write(&manifest_path, original)?;
    Ok(())
}

fn write_projector_config(
    root: &Path,
    primary: &Path,
    reorg_window: u32,
    ingest: SocketAddr,
    projector: SocketAddr,
) -> Result<()> {
    let token = root.join("token");
    fs::write(&token, TOKEN)?;
    let config = json!({
        "network": { "name": "zcash-regtest" },
        "storage": {
            "path": primary,
            "secondary_path": root.join("secondary"),
        },
        "wallet": { "path": root.join("wallet") },
        "projector": {
            "reorg_window_blocks": reorg_window,
        },
        "ingest_control": { "addr": format!("http://{ingest}"), "bearer_token_path": token },
        "projector_control": {
            "listen_addr": projector,
            "bearer_token_path": token,
            "checkpoint_staging_root": root.join("staging"),
        },
        "ops": { "listen_addr": "none" },
    });
    fs::write(root.join("projector.toml"), toml::to_string(&config)?)?;
    Ok(())
}

fn projector(root: &Path) -> Command {
    let mut command = crate::common::zinder_role_tokio_command("projector");
    command
        .current_dir(root)
        .env("TOKIO_WORKER_THREADS", "2")
        .kill_on_drop(true);
    command
}

async fn capture_with_owner(
    root: &Path,
    owner_port: TcpListener,
    archive: &Path,
) -> Result<String> {
    let address = owner_port.local_addr()?;
    drop(owner_port);
    let mut owner = projector(root)
        .args(["--config", "projector.toml"])
        .spawn()?;
    timeout(WAIT, async {
        while TcpStream::connect(address).await.is_err() {
            if let Some(status) = owner.try_wait()? {
                bail!("projector exited before serving control: {status}");
            }
            sleep(Duration::from_millis(20)).await;
        }
        Ok::<(), eyre::Report>(())
    })
    .await??;
    let backup = || {
        let mut command = projector(root);
        command
            .env("ZINDER_NODE__JSON_RPC_ADDR", "http://127.0.0.1:18232")
            .env("ZINDER_WALLET_SERVING__LIGHTWALLETD", "true")
            .args([
                "--config",
                "projector.toml",
                "backup",
                "--copy-workers",
                "3",
                "--archive",
            ])
            .arg(archive);
        command
    };
    assert_insufficient_sort_memory(backup()).await?;
    assert!(!archive.exists());
    let pin = receipt(&mut backup()).await?;
    let manifest = fs::read(archive.join(RECOVERY_ARCHIVE_MANIFEST_FILE_NAME))?;
    assert_eq!(pin, hex::encode(Sha256::digest(manifest)));
    assert_insufficient_sort_memory(backup()).await?;
    assert_eq!(receipt(&mut backup()).await?, pin);
    owner.kill().await?;
    fs::remove_dir_all(root.join("staging"))?;
    fs::remove_file(root.join("projector.toml"))?;
    Ok(pin)
}

async fn verify_and_restore_offline(root: &Path, archive: &Path, pin: &str) -> Result<()> {
    let destination = root.join("restored");
    for (operation, into) in [("verify", None), ("restore", Some(&destination))] {
        let command = |digest: &str| {
            let mut command = projector(root);
            command
                .args([
                    operation,
                    "--network",
                    "zcash-regtest",
                    "--sha256",
                    digest,
                    "--archive",
                ])
                .arg(archive);
            if let Some(path) = into {
                command.args(["--copy-workers", "3", "--into"]).arg(path);
            }
            command
        };
        let bad = timeout(WAIT, command(&"00".repeat(32)).output()).await??;
        assert!(!bad.status.success(), "{bad:?}");
        assert_eq!(bad.stdout, b"");
        assert!(String::from_utf8(bad.stderr)?.contains("trusted digest"));
        assert_insufficient_sort_memory(command(pin)).await?;
        assert!(!destination.exists());
        #[cfg(target_os = "linux")]
        if into.is_some() {
            assert_interrupted_copy_is_unpublished(root, &destination, &command(pin)).await?;
        }
        assert_eq!(receipt(&mut command(pin)).await?, pin);
    }
    assert!(destination.join("canonical/CURRENT").is_file());
    assert!(destination.join("wallet/CURRENT").is_file());
    Ok(())
}

#[cfg(target_os = "linux")]
async fn assert_interrupted_copy_is_unpublished(
    root: &Path,
    destination: &Path,
    restore: &Command,
) -> Result<()> {
    use std::os::unix::process::ExitStatusExt as _;

    let restore = restore.as_std();
    let output = timeout(
        WAIT,
        Command::new("/bin/sh")
            .args([
                "-c",
                "ulimit -c 0 && ulimit -f 1 && exec \"$@\"",
                "interrupted-restore",
            ])
            .arg(restore.get_program())
            .args(restore.get_args())
            .current_dir(root)
            .env_clear()
            .env("TOKIO_WORKER_THREADS", "2")
            .kill_on_drop(true)
            .output(),
    )
    .await??;
    assert_eq!(
        output.status.signal(),
        Some(rustix::process::Signal::XFSZ.as_raw()),
        "{output:?}"
    );
    assert_eq!(output.stdout, b"");
    assert!(!destination.exists());

    let stage = fs::read_dir(root)?
        .filter_map(std::result::Result::ok)
        .find(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name.starts_with(".zinder-restore-") && name.ends_with(".incomplete")
        })
        .ok_or_else(|| eyre::eyre!("interrupted restore did not leave a staging directory"))?;
    let pair = stage.path().join("pair");
    assert!(pair.join("canonical.rocksdb").is_dir());
    assert!(!pair.join(RECOVERY_ARCHIVE_MANIFEST_FILE_NAME).exists());
    Ok(())
}

async fn assert_insufficient_sort_memory(mut command: Command) -> Result<()> {
    let output = timeout(
        WAIT,
        command
            .args(["--max-sort-memory-bytes-per-sorter", "1"])
            .output(),
    )
    .await??;
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stdout, b"");
    let stderr = String::from_utf8(output.stderr)?;
    assert!(
        stderr.contains("wallet recovery checkpoint admission failed")
            && stderr.contains("accounted bytes, limit is 1"),
        "{stderr}"
    );
    Ok(())
}

async fn receipt(command: &mut Command) -> Result<String> {
    #[derive(serde::Deserialize)]
    struct Receipt {
        manifest_sha256: String,
    }
    let output = timeout(WAIT, command.output()).await??;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(serde_json::from_slice::<Receipt>(&output.stdout)?.manifest_sha256)
}

struct Owner(CanonicalControlHandle);

#[tonic::async_trait]
impl zinder_testkit::FixtureWriterStatus for Owner {
    async fn writer_status(
        &self,
        _: tonic::Request<zinder_proto::v1::ingest::WriterStatusRequest>,
    ) -> Result<tonic::Response<zinder_proto::v1::ingest::WriterStatusResponse>, tonic::Status>
    {
        self.0.writer_status().await.map(tonic::Response::new)
    }
}
