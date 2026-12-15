//! A production `ChainIndex` gRPC listener over a light-client proof store,
//! driven through the fixture's main branch and its reorg.
//!
//! [`HistoryDeployment`] owns one engine's canonical writer and the listener
//! serving readers it opens. A test reaches it only through its network
//! endpoint, as an external wallet would.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use tokio::{net::TcpListener, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tonic::{body::Body, codegen::http, service::Routes};
use tower::ServiceExt as _;
use zinder_client::{Network, RemoteChainIndex, RemoteOpenOptions};
use zinder_core::BlockHeight;
use zinder_ingest::RawBlobPolicy;
use zinder_query::{
    CanonicalReader, EpochPinRetention, NativeIndexGrpcAdapter, WalletEndpointMetadata,
    WalletServingPairSlot, WalletServingPairUpdater, WalletServingQuery, WalletServingReadPair,
};

use super::chain::HistoryBranches;

/// Main-branch tip the deployment follows to before its reorg.
pub(super) const MAIN_TIP: BlockHeight = BlockHeight::new(30);

/// One engine's canonical writer for the history fixture.
///
/// Each step commits through the engine's production write path; readers
/// opened afterward see the result, and earlier readers keep their fence.
pub(super) trait HistoryStore: Sized {
    /// Publishes main-branch blocks 1 through
    /// [`BASELINE_TIP`](super::chain::BASELINE_TIP) as a light-client proof
    /// store settled at [`BASELINE_SETTLED`](super::chain::BASELINE_SETTLED).
    async fn publish(
        chain: &HistoryBranches,
        policy: RawBlobPolicy,
        proofs: bool,
    ) -> eyre::Result<Self>;

    /// Appends main-branch blocks one at a time through `through`.
    async fn extend_main(
        &mut self,
        chain: &HistoryBranches,
        through: BlockHeight,
    ) -> eyre::Result<()>;

    /// Replaces every block above the fork with the replacement branch.
    async fn reorg(&mut self, chain: &HistoryBranches) -> eyre::Result<()>;

    /// Opens a serving reader at the current fence.
    async fn canonical_reader(&mut self) -> eyre::Result<Arc<dyn CanonicalReader>>;
}

/// A store and the `ChainIndex` listener serving it.
pub(super) struct HistoryDeployment<S> {
    store: S,
    listener: ChainIndexListener,
}

impl<S: HistoryStore> HistoryDeployment<S> {
    /// Publishes the baseline, serves it, then follows the main branch to
    /// [`MAIN_TIP`] across the NU7 activation and publishes that fence.
    pub(super) async fn on_main(
        chain: &HistoryBranches,
        policy: RawBlobPolicy,
        proofs: bool,
    ) -> eyre::Result<Self> {
        let mut deployment = Self::at_baseline(chain, policy, proofs).await?;
        deployment.follow_main(chain).await?;
        Ok(deployment)
    }

    pub(super) async fn at_baseline(
        chain: &HistoryBranches,
        policy: RawBlobPolicy,
        proofs: bool,
    ) -> eyre::Result<Self> {
        let mut store = S::publish(chain, policy, proofs).await?;
        let listener = ChainIndexListener::serve(store.canonical_reader().await?).await?;
        Ok(Self { store, listener })
    }

    pub(super) async fn follow_main(&mut self, chain: &HistoryBranches) -> eyre::Result<()> {
        self.store.extend_main(chain, MAIN_TIP).await?;
        self.publish().await
    }

    /// Reorganizes onto the replacement branch and publishes that fence,
    /// retaining the replaced one for pinned reads.
    pub(super) async fn reorg(&mut self, chain: &HistoryBranches) -> eyre::Result<()> {
        self.replace_before_refresh(chain).await?;
        self.publish().await
    }

    pub(super) async fn replace_before_refresh(
        &mut self,
        chain: &HistoryBranches,
    ) -> eyre::Result<()> {
        self.store.reorg(chain).await
    }

    async fn publish(&mut self) -> eyre::Result<()> {
        self.listener.publish(self.store.canonical_reader().await?)
    }

    /// The listener's endpoint, for any external client.
    pub(super) fn endpoint(&self) -> &str {
        &self.listener.endpoint
    }

    pub(super) fn witness_calls(&self) -> &WitnessCalls {
        &self.listener.witness_calls
    }

    /// Connects the SDK client a wallet uses.
    pub(super) fn connect(&self) -> eyre::Result<RemoteChainIndex> {
        Ok(RemoteChainIndex::connect(RemoteOpenOptions {
            endpoint: self.endpoint().to_owned(),
            network: Network::ZcashRegtest,
        })?)
    }

    /// Stops the listener before the store drops, so no reader outlives it.
    pub(super) async fn shut_down(self) -> eyre::Result<()> {
        self.listener.shut_down().await?;
        drop(self.store);
        Ok(())
    }
}

/// The deployment's `ChainIndex` listener, which a canonical-only query
/// serves without a wallet projection.
struct ChainIndexListener {
    endpoint: String,
    updater: WalletServingPairUpdater,
    shutdown: CancellationToken,
    server: JoinHandle<std::io::Result<()>>,
    witness_calls: Arc<WitnessCalls>,
}

#[derive(Default)]
pub(super) struct WitnessCalls {
    pages: AtomicUsize,
    expire_second: AtomicBool,
    proofs: AtomicUsize,
}

impl WitnessCalls {
    pub(super) fn expire_second_page(&self) {
        self.expire_second.store(true, Ordering::SeqCst);
    }

    /// Returns the proof and witness page requests since the previous check.
    pub(super) fn take_counts(&self) -> (usize, usize) {
        (
            self.proofs.swap(0, Ordering::SeqCst),
            self.pages.swap(0, Ordering::SeqCst),
        )
    }

    fn expires(&self, path: &str) -> bool {
        match path {
            "/zinder.v1.chain.ChainIndex/HistoryProof" => {
                self.proofs.fetch_add(1, Ordering::SeqCst);
                false
            }
            "/zinder.v1.chain.ChainIndex/CompactBlockWitnesses" => {
                self.pages.fetch_add(1, Ordering::SeqCst) == 1
                    && self.expire_second.swap(false, Ordering::SeqCst)
            }
            _ => false,
        }
    }
}

impl ChainIndexListener {
    async fn serve(reader: Arc<dyn CanonicalReader>) -> eyre::Result<Self> {
        let (slot, updater) = WalletServingPairSlot::with_updater(
            Arc::new(WalletServingReadPair::canonical_only(reader)?),
            EpochPinRetention::default(),
        );
        let servers = NativeIndexGrpcAdapter::new(
            WalletServingQuery::chain_index_only(slot),
            WalletEndpointMetadata::default(),
        )
        .into_servers();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address: SocketAddr = listener.local_addr()?;
        let shutdown = CancellationToken::new();
        let witness_calls = Arc::new(WitnessCalls::default());
        let calls = Arc::clone(&witness_calls);
        let expiry = tower::layer::layer_fn(move |routes: Routes| {
            let calls = Arc::clone(&calls);
            tower::service_fn(move |request: http::Request<Body>| {
                let expired = calls.expires(request.uri().path());
                let routes = routes.clone();
                async move {
                    if expired {
                        return Ok(zinder_proto::status_for_reason(
                            zinder_proto::v1::ops::ErrorReason::ChainEpochPinUnavailable,
                            "view retired between witness pages",
                        )
                        .into_http());
                    }
                    routes.oneshot(request).await
                }
            })
        });
        let server = tokio::spawn(
            zinder_runtime::public_grpc_server(zinder_runtime::ClientAddressSource::Connection)
                .layer(expiry)
                .add_service(servers.chain)
                .serve_with_incoming_shutdown(listener, shutdown.clone().cancelled_owned()),
        );
        Ok(Self {
            witness_calls,
            endpoint: format!("http://{address}"),
            updater,
            shutdown,
            server,
        })
    }

    fn publish(&self, reader: Arc<dyn CanonicalReader>) -> eyre::Result<()> {
        self.updater
            .publish(Arc::new(WalletServingReadPair::canonical_only(reader)?))?;
        Ok(())
    }

    async fn shut_down(self) -> eyre::Result<()> {
        self.shutdown.cancel();
        self.server.await??;
        Ok(())
    }
}
