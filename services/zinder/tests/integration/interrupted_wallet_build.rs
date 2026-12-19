//! Kills a running `zinder-wallet-projector` during its first wallet build and
//! restarts the deployment over what the kill left on disk.

use std::{
    collections::BTreeMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use eyre::{Result, bail, ensure};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use tokio::{net::TcpListener, time::timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use zinder::ops::StartupStage;
use zinder_core::{Network, NetworkUpgradeActivations};
use zinder_ingest::{
    CanonicalCheckpointStagingRoot, CanonicalConstructionConfig, CanonicalControlGrpcAdapter,
    CanonicalFollower, CanonicalStoreDamageSignal, CanonicalWriterConfig, CanonicalWriterError,
    admit_canonical_store, canonical_control_channel, follow_canonical_tip_with_control,
};
use zinder_runtime::{BearerToken, ComposedReadiness, Readiness};
use zinder_source::{NodeAuth, ZebraJsonRpcSource};
use zinder_store::{RawBlobRetention, RocksDbCanonicalStore, RocksDbResourceBudget};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, JsonRpcTestServer, MockNodeSource,
    RpcReply, method, sample_regtest_upgrade_activations,
};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;
use zinder_wallet_rocksdb::{RocksDbWalletSecondary, RocksDbWalletStore};

use super::{
    ops_and_supervision::{
        allocate_free_port, await_phase, http_get, readers_only_command, stop_supervisor,
    },
    projector_recovery::{TOKEN, follow_config, projector, write_projector_config},
};

const NETWORK: Network = Network::ZcashRegtest;
const WAIT: Duration = Duration::from_secs(30);

/// Spans a supervisor probe of the wallet store, which runs once a second.
const STORE_PROBE_WAIT: Duration = Duration::from_millis(1_500);

/// Enough blocks that the build lasts well past one poll of the wallet path.
const CHAIN_BLOCKS: u32 = 64;

/// Builds started before the test reports that it cannot stop one in time.
///
/// The release binary has no crash hook, so a descheduled test can send its
/// kill after the build already published. That build is removed and retried.
const KILL_ATTEMPTS: u32 = 20;

/// The finished canonical store survives a projector killed mid-build, and a
/// restart reopens it without the node and projects from its tip.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_killed_wallet_build_keeps_the_canonical_store_and_restarts_only_the_projection()
-> Result<()> {
    let deployment = Deployment::publish_canonical()?;
    let store = deployment.admit_without_node().await?;
    let published_fence = store.event_fence();
    let tables_before_kill = table_digests(&deployment.canonical_path)?;

    deployment
        .with_canonical_writer(store, async |ingest_addr| {
            deployment.configure_projector(ingest_addr).await?;
            let canonical_before = file_digests(&deployment.canonical_path)?;
            deployment.kill_projector_during_build().await?;
            // The canonical writer runs on, so the kill is the only event
            // between the two readings.
            ensure!(
                file_digests(&deployment.canonical_path)? == canonical_before,
                "the killed wallet build changed the canonical store"
            );
            Ok(())
        })
        .await?;
    ensure!(deployment.wallet_path().is_dir());

    // Every call to this node fails, so admission can only have reopened the
    // store that is already on disk.
    let store = deployment.admit_without_node().await?;
    ensure!(store.event_fence() == published_fence);
    ensure!(!deployment.canonical_staging_path().exists());

    deployment
        .with_canonical_writer(store, async |ingest_addr| {
            deployment.configure_projector(ingest_addr).await?;
            let canonical_before = file_digests(&deployment.canonical_path)?;
            deployment
                .rebuild_wallet_behind_readers(ingest_addr)
                .await?;
            // The restart also discarded the unfinished wallet build.
            ensure!(
                file_digests(&deployment.canonical_path)? == canonical_before,
                "discarding and rebuilding the wallet changed the canonical store"
            );
            Ok(())
        })
        .await?;

    // Reopening the store can flush its write-ahead log into further tables,
    // so the files held before the kill must survive rather than be the only
    // ones.
    let tables_after_restart = table_digests(&deployment.canonical_path)?;
    ensure!(
        tables_before_kill
            .iter()
            .all(|(path, digest)| tables_after_restart.get(path) == Some(digest)),
        "the restart changed or removed a canonical data file"
    );
    let wallet = RocksDbWalletStore::open_ready_for_following(
        deployment.wallet_path(),
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
    ensure!(source.source_position().tip == published_fence.visible_tip());
    Ok(())
}

/// A finished canonical store that fails verification after the interruption
/// is refused and left in place, not built again from the node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_canonical_store_is_refused_after_a_killed_wallet_build() -> Result<()> {
    let deployment = Deployment::publish_canonical()?;
    let store = deployment.admit_without_node().await?;
    deployment
        .with_canonical_writer(store, async |ingest_addr| {
            deployment.configure_projector(ingest_addr).await?;
            deployment.kill_projector_during_build().await
        })
        .await?;

    // The digests are ordered by path, so every run damages the same table.
    let damaged_table = table_digests(&deployment.canonical_path)?
        .into_keys()
        .find(|path| path.extension().is_some_and(|extension| extension == "sst"))
        .map(|path| deployment.canonical_path.join(path))
        .ok_or_else(|| eyre::eyre!("the canonical store holds no table file"))?;
    let table_bytes = fs::metadata(&damaged_table)?.len();
    fs::OpenOptions::new()
        .write(true)
        .open(&damaged_table)?
        .set_len(table_bytes / 2)?;
    let tables_before = table_digests(&deployment.canonical_path)?;

    let refused = deployment.admit_without_node().await;
    ensure!(
        matches!(refused, Err(CanonicalWriterError::Store(_))),
        "a damaged canonical store must be refused by the store, not rebuilt from the node"
    );
    ensure!(!deployment.canonical_staging_path().exists());
    ensure!(table_digests(&deployment.canonical_path)? == tables_before);
    Ok(())
}

/// One canonical store with the projector and reader paths beside it.
struct Deployment {
    sandbox: TempDir,
    canonical_path: PathBuf,
    activations: Arc<NetworkUpgradeActivations>,
    reorg_window_blocks: u32,
    node: JsonRpcTestServer,
    _canonical: CanonicalWriterFixture,
}

impl Deployment {
    /// Publishes the canonical store and leaves it closed.
    fn publish_canonical() -> Result<Self> {
        let sandbox = TempDir::new()?;
        fs::create_dir(sandbox.path().join("staging"))?;
        let activations = Arc::new(sample_regtest_upgrade_activations());
        let chain = ChainFixture::new(NETWORK)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(CHAIN_BLOCKS);
        let mut canonical =
            CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)?;
        let store = canonical.take_canonical_primary()?;
        let tip = store.event_fence().visible_tip();
        let node = JsonRpcTestServer::start([method("getbestblockheightandhash").reply_with(
            move |_| {
                RpcReply::result(
                    json!({ "height": tip.height.value(), "hash": tip.hash.as_bytes() }),
                )
            },
        )])?;
        Ok(Self {
            sandbox,
            canonical_path: canonical.canonical_primary_path().to_path_buf(),
            activations,
            reorg_window_blocks: store.reorg_policy().reorg_window_blocks(),
            node,
            _canonical: canonical,
        })
    }

    fn root(&self) -> &Path {
        self.sandbox.path()
    }

    fn wallet_path(&self) -> PathBuf {
        self.root().join("wallet")
    }

    fn canonical_staging_path(&self) -> PathBuf {
        let mut staging = self.canonical_path.clone().into_os_string();
        staging.push(".building");
        staging.into()
    }

    fn wallet_is_ready(&self) -> Result<bool> {
        Ok(RocksDbWalletSecondary::primary_is_ready(
            self.wallet_path(),
            NETWORK,
        )?)
    }

    /// Admits the canonical store as a starting ingest does, with a node that
    /// fails every call.
    async fn admit_without_node(&self) -> Result<RocksDbCanonicalStore, CanonicalWriterError> {
        admit_canonical_store(
            &MockNodeSource::unreachable("a restart must not ingest again"),
            Arc::clone(&self.activations),
            &CanonicalWriterConfig {
                storage_path: self.canonical_path.clone(),
                resource_budget: RocksDbResourceBudget::for_local_tests(),
                construction: CanonicalConstructionConfig::for_local_tests(
                    WAIT,
                    Arc::clone(&self.activations),
                ),
                checkpoint_height: None,
                raw_blob_retention: RawBlobRetention::None,
                light_client_proofs: false,
                reorg_window_blocks: self.reorg_window_blocks,
                tree_state_checkpoint_selection: None,
                follow: follow_config(),
            },
            &ComposedReadiness::new(Readiness::default(), &[]),
            &CancellationToken::new(),
        )
        .await
    }

    /// Runs `body` while `store` follows the node and answers canonical
    /// control at the address `body` receives, then closes the store.
    async fn with_canonical_writer(
        &self,
        store: RocksDbCanonicalStore,
        body: impl AsyncFnOnce(SocketAddr) -> Result<()>,
    ) -> Result<()> {
        let source = ZebraJsonRpcSource::new(NETWORK, self.node.url(), NodeAuth::None, WAIT)?;
        let token: BearerToken = TOKEN.parse()?;
        let (handle, commands) = canonical_control_channel();
        let service = CanonicalControlGrpcAdapter::new(
            handle,
            CanonicalCheckpointStagingRoot::new(self.root().join("staging")),
            RocksDbResourceBudget::for_local_tests(),
            CanonicalStoreDamageSignal::default(),
        )
        .with_bearer_token(Some(token.clone()))
        .with_checkpoint_bearer_token(Some(token))
        .into_server();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let ingest_addr = listener.local_addr()?;
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let cancel = CancellationToken::new();
        let follower = CanonicalFollower::new(
            &source,
            Arc::clone(&self.activations),
            follow_config(),
            &readiness,
            &cancel,
        );
        let following = follow_canonical_tip_with_control(store, follower, commands);
        tokio::pin!(following);
        tokio::select! {
            outcome = body(ingest_addr) => outcome?,
            stopped = &mut following => {
                stopped?;
                bail!("the canonical follower exited early")
            },
            stopped = Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(listener)) => {
                stopped?;
                bail!("canonical control exited early")
            },
        }
        cancel.cancel();
        drop(timeout(WAIT, following).await??);
        Ok(())
    }

    async fn configure_projector(&self, ingest_addr: SocketAddr) -> Result<()> {
        let owner_port = TcpListener::bind("127.0.0.1:0").await?;
        write_projector_config(
            self.root(),
            &self.canonical_path,
            self.reorg_window_blocks,
            ingest_addr,
            owner_port.local_addr()?,
        )
    }

    /// Sends SIGKILL to a projector whose wallet build is on disk and not READY.
    async fn kill_projector_during_build(&self) -> Result<()> {
        let wallet_path = self.wallet_path();
        for _attempt in 0..KILL_ATTEMPTS {
            let mut building = projector(self.root())
                .args(["--config", "projector.toml"])
                .spawn()?;
            timeout(WAIT, async {
                while !wallet_path.exists() {
                    if let Some(status) = building.try_wait()? {
                        bail!("the projector exited before its wallet build: {status}");
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Ok(())
            })
            .await??;
            building.kill().await?;
            if !self.wallet_is_ready()? {
                return Ok(());
            }
            fs::remove_dir_all(&wallet_path)?;
        }
        bail!("every wallet build published before the kill reached it")
    }

    /// Starts supervised readers over the killed wallet build, rebuilds the
    /// wallet, and checks that the readers start only once it is READY.
    ///
    /// The same supervisor runs throughout, so it probes the wallet path while
    /// the projector discards the killed build and publishes the new one.
    async fn rebuild_wallet_behind_readers(&self, ingest_addr: SocketAddr) -> Result<()> {
        let ops_addr = allocate_free_port()?;
        let mut readers =
            readers_only_command(self.root(), &self.canonical_path, "wallet", ops_addr)?
                .env(
                    "ZINDER_INGEST_CONTROL__ADDR",
                    format!("http://{ingest_addr}"),
                )
                .env(
                    "ZINDER_INGEST_CONTROL__BEARER_TOKEN_PATH",
                    self.root().join("token"),
                )
                .spawn()?;
        let outcome = async {
            let held = StartupStage::CatchingUpWalletProjection;
            await_phase(ops_addr, &mut readers, held).await?;
            tokio::time::sleep(STORE_PROBE_WAIT).await;
            let (status, body) = http_get(ops_addr, "/readyz").await?;
            let readiness: serde_json::Value = serde_json::from_str(&body)?;
            ensure!(
                status == 503 && readiness["phase"] == held.as_str(),
                "readers started on an unfinished wallet: {status} {body}"
            );

            let mut rebuilding = projector(self.root())
                .args(["--config", "projector.toml"])
                .spawn()?;
            timeout(WAIT, async {
                while !self.wallet_is_ready()? {
                    if let Some(status) = rebuilding.try_wait()? {
                        bail!("the restarted projector exited before READY: {status}");
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Ok(())
            })
            .await??;

            // The readers' node is unreachable, so they start without
            // becoming ready.
            await_phase(
                ops_addr,
                &mut readers,
                StartupStage::WaitingForServingListeners,
            )
            .await?;
            rebuilding.kill().await?;
            stop_supervisor(&mut readers).await
        }
        .await;
        if outcome.is_err() {
            let _ = readers.kill();
        }
        outcome
    }
}

/// Digests every file under `root`, keyed by its relative path.
fn file_digests(root: &Path) -> Result<BTreeMap<PathBuf, [u8; 32]>> {
    let mut digests = BTreeMap::new();
    let mut directories = vec![root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                directories.push(entry.path());
                continue;
            }
            let path = entry.path();
            digests.insert(
                path.strip_prefix(root)?.to_path_buf(),
                Sha256::digest(fs::read(&path)?).into(),
            );
        }
    }
    Ok(digests)
}

/// Digests the table and segment files, which a refused open must not touch.
/// `RocksDB` may still append to its own log files.
fn table_digests(root: &Path) -> Result<BTreeMap<PathBuf, [u8; 32]>> {
    let mut digests = file_digests(root)?;
    digests.retain(|path, _| {
        path.starts_with("segments") || path.extension().is_some_and(|found| found == "sst")
    });
    Ok(digests)
}
