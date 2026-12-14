//! In-process ingest-control identity for query-composition tests.

use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use parking_lot::Mutex;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_stream::{
    Stream, StreamExt as _,
    wrappers::{TcpListenerStream, WatchStream},
};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, transport::Server};
use zinder_core::{MempoolEntry, Network, wire::encode_zinder_native_chain_name};
use zinder_proto::{
    capabilities::{
        INGEST_CONTROL_MEMPOOL_EVENTS_V3, INGEST_CONTROL_MEMPOOL_SNAPSHOT_V4,
        INGEST_CONTROL_MEMPOOL_TRANSACTION_V3, INGEST_CONTROL_SERVER_INFO_V1,
        INGEST_CONTROL_WRITER_STATUS_V1,
    },
    v1::{
        chain,
        ingest::{
            MempoolTransactionRequest, ReportWalletProjectionFenceRequest,
            ReportWalletProjectionFenceResponse, ServerInfoRequest, ServerInfoResponse,
            WalletProjectionFence, WalletProjectionFencesRequest, WriterPhase, WriterStatusRequest,
            WriterStatusResponse,
            ingest_control_server::{IngestControl, IngestControlServer},
        },
        ops,
    },
};

type VisibleChainEventsStream =
    Pin<Box<dyn Stream<Item = Result<chain::ChainEventEnvelope, Status>> + Send>>;
type MempoolEventsStream =
    Pin<Box<dyn Stream<Item = Result<chain::MempoolEventEnvelope, Status>> + Send>>;
type WalletProjectionFencesStream =
    Pin<Box<dyn Stream<Item = Result<WalletProjectionFence, Status>> + Send>>;

/// Running ingest-control endpoint with the structural contract required by wallet queries.
pub struct IngestControlFixture {
    endpoint: String,
    service: IngestControlFixtureService,
    cancel: CancellationToken,
    server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl IngestControlFixture {
    /// Binds an ephemeral loopback endpoint and serves the required structural identity.
    pub async fn spawn(network: Network) -> eyre::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let listen_addr = listener.local_addr()?;
        let cancel = CancellationToken::new();
        let server_cancel = cancel.clone();
        let service = IngestControlFixtureService::new(network);
        let server_service = service.clone();
        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(IngestControlServer::new(server_service))
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(listener),
                    server_cancel.cancelled_owned(),
                )
                .await
        });
        Ok(Self {
            endpoint: format!("http://{listen_addr}"),
            service,
            cancel,
            server,
        })
    }

    /// Returns the authenticated-transport endpoint URL.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Controls whether both health RPCs succeed with coherent evidence.
    pub fn set_health_available(&self, health_available: bool) {
        self.service.set_health_available(health_available);
    }

    /// Controls whether the writer-status health RPC stalls without replying.
    pub fn set_health_stalled(&self, health_stalled: bool) {
        self.service.set_health_stalled(health_stalled);
    }

    /// Controls a deterministic error returned by the mempool snapshot RPC.
    pub fn set_mempool_snapshot_error(&self, snapshot_error: Option<Status>) {
        self.service.set_mempool_snapshot_error(snapshot_error);
    }

    /// Replaces the live mempool that the snapshot and transaction RPCs serve.
    pub fn set_mempool_entries(&self, entries: &[MempoolEntry]) {
        self.service.set_mempool_entries(entries);
    }

    /// Replaces the events each new `MempoolEvents` stream replays, in order,
    /// before it stays open without further events.
    pub fn set_mempool_events(&self, events: &[chain::MempoolEventEnvelope]) {
        self.service.set_mempool_events(events);
    }

    /// Replaces the events each new `VisibleChainEvents` stream sends, in
    /// order, before it stays open without further events.
    pub fn set_chain_events(&self, events: &[chain::ChainEventEnvelope]) {
        self.service.set_chain_events(events);
    }

    /// Controls a deterministic error returned by the mempool transaction RPC.
    pub fn set_mempool_transaction_error(&self, transaction_error: Option<Status>) {
        self.service
            .set_mempool_transaction_error(transaction_error);
    }

    /// Reports a canonical writer parked by a reorg deeper than its window,
    /// or clears the halt with `None`.
    pub fn set_reorg_window_exceeded(&self, halt: Option<ops::ReorgWindowExceededDetail>) {
        self.service.set_reorg_window_exceeded(halt);
    }

    /// Reports a canonical writer whose node is not ready for queries, or
    /// clears the observation with `None`.
    pub fn set_upstream_not_ready(&self, upstream_not_ready: Option<ops::UpstreamNotReadyDetail>) {
        self.service.set_upstream_not_ready(upstream_not_ready);
    }

    /// Sets the phase `WriterStatus` reports. The fixture starts in
    /// [`WriterPhase::FollowingTip`].
    pub fn set_writer_phase(&self, phase: WriterPhase) {
        self.service.set_writer_phase(phase);
    }

    /// Sets the freshness attestation `WriterStatus` carries, or clears it
    /// with `None`.
    pub fn set_freshness(&self, freshness: Option<chain::ChainFreshness>) {
        self.service.set_freshness(freshness);
    }

    /// Reports `fence` as a projector would, waking every
    /// `WalletProjectionFences` stream.
    pub fn report_wallet_projection_fence(&self, fence: WalletProjectionFence) {
        self.service
            .wallet_projection_fences
            .send_replace(Some(fence));
    }

    /// Controls whether the wallet projection fence RPCs answer
    /// `UNIMPLEMENTED`, as on a writer that predates them.
    pub fn set_wallet_projection_fences_unimplemented(&self, unimplemented: bool) {
        self.service
            .wallet_projection_fences_unimplemented
            .store(unimplemented, Ordering::SeqCst);
    }

    /// Controls whether `WalletProjectionFences` calls hang before they open
    /// their stream, as from a writer that stopped answering.
    pub fn set_wallet_projection_fences_stalled(&self, stalled: bool) {
        self.service
            .wallet_projection_fences_stalled
            .store(stalled, Ordering::SeqCst);
    }

    /// Controls whether `ReportWalletProjectionFence` calls hang without an
    /// answer, as from a writer that stopped answering.
    pub fn set_wallet_projection_fence_reports_stalled(&self, stalled: bool) {
        self.service
            .wallet_projection_fence_reports_stalled
            .store(stalled, Ordering::SeqCst);
    }

    /// The latest fence a client reported through
    /// `ReportWalletProjectionFence`, or set with
    /// [`Self::report_wallet_projection_fence`].
    #[must_use]
    pub fn reported_wallet_projection_fence(&self) -> Option<WalletProjectionFence> {
        *self.service.wallet_projection_fences.borrow()
    }

    /// Returns a future that resolves with the next fence a client or the
    /// test reports after this call, which subscribes at once.
    pub fn next_reported_wallet_projection_fence(
        &self,
    ) -> impl std::future::Future<Output = eyre::Result<WalletProjectionFence>> + Send + 'static
    {
        let mut fences = self.service.wallet_projection_fences.subscribe();
        async move {
            loop {
                fences.changed().await?;
                let fence = *fences.borrow_and_update();
                if let Some(fence) = fence {
                    return Ok(fence);
                }
            }
        }
    }

    /// Stops the fixture and waits for its server task.
    pub async fn shutdown(mut self) -> eyre::Result<()> {
        self.cancel.cancel();
        (&mut self.server).await??;
        Ok(())
    }
}

impl Drop for IngestControlFixture {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Cloneable tonic service for tests that compose ingest control with another service.
#[derive(Clone)]
pub struct IngestControlFixtureService {
    network: Network,
    health_available: Arc<AtomicBool>,
    health_stalled: Arc<AtomicBool>,
    snapshot_error: Arc<Mutex<Option<Status>>>,
    mempool_entries: Arc<Mutex<Vec<chain::MempoolEntry>>>,
    mempool_events: Arc<Mutex<Vec<chain::MempoolEventEnvelope>>>,
    chain_events: Arc<Mutex<Vec<chain::ChainEventEnvelope>>>,
    mempool_transaction_error: Arc<Mutex<Option<Status>>>,
    reorg_window_exceeded: Arc<Mutex<Option<ops::ReorgWindowExceededDetail>>>,
    upstream_not_ready: Arc<Mutex<Option<ops::UpstreamNotReadyDetail>>>,
    writer_phase: Arc<Mutex<WriterPhase>>,
    freshness: Arc<Mutex<Option<chain::ChainFreshness>>>,
    wallet_projection_fences: Arc<watch::Sender<Option<WalletProjectionFence>>>,
    wallet_projection_fence_reports_stalled: Arc<AtomicBool>,
    wallet_projection_fences_unimplemented: Arc<AtomicBool>,
    wallet_projection_fences_stalled: Arc<AtomicBool>,
}

impl IngestControlFixtureService {
    /// Creates a structurally valid ingest-control service for `network`.
    #[must_use]
    pub fn new(network: Network) -> Self {
        Self {
            network,
            health_available: Arc::new(AtomicBool::new(true)),
            health_stalled: Arc::new(AtomicBool::new(false)),
            snapshot_error: Arc::new(Mutex::new(None)),
            mempool_entries: Arc::new(Mutex::new(Vec::new())),
            mempool_events: Arc::new(Mutex::new(Vec::new())),
            chain_events: Arc::new(Mutex::new(Vec::new())),
            mempool_transaction_error: Arc::new(Mutex::new(None)),
            reorg_window_exceeded: Arc::new(Mutex::new(None)),
            upstream_not_ready: Arc::new(Mutex::new(None)),
            writer_phase: Arc::new(Mutex::new(WriterPhase::FollowingTip)),
            freshness: Arc::new(Mutex::new(None)),
            wallet_projection_fences: Arc::new(watch::Sender::new(None)),
            wallet_projection_fence_reports_stalled: Arc::new(AtomicBool::new(false)),
            wallet_projection_fences_unimplemented: Arc::new(AtomicBool::new(false)),
            wallet_projection_fences_stalled: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Sets the phase `WriterStatus` reports.
    pub fn set_writer_phase(&self, phase: WriterPhase) {
        *self.writer_phase.lock() = phase;
    }

    /// Sets the freshness attestation `WriterStatus` carries, or clears it
    /// with `None`. The attestation is sent as set, so one whose observation
    /// time stays put ages like a writer that stopped observing its node.
    pub fn set_freshness(&self, freshness: Option<chain::ChainFreshness>) {
        *self.freshness.lock() = freshness;
    }

    /// Controls whether both health RPCs succeed with coherent evidence.
    pub fn set_health_available(&self, health_available: bool) {
        self.health_available
            .store(health_available, Ordering::SeqCst);
    }

    /// Controls whether the writer-status health RPC stalls without replying.
    pub fn set_health_stalled(&self, health_stalled: bool) {
        self.health_stalled.store(health_stalled, Ordering::SeqCst);
    }

    /// Controls a deterministic error returned by the mempool snapshot RPC.
    pub fn set_mempool_snapshot_error(&self, snapshot_error: Option<Status>) {
        *self.snapshot_error.lock() = snapshot_error;
    }

    /// Replaces the live mempool that the snapshot and transaction RPCs serve.
    pub fn set_mempool_entries(&self, entries: &[MempoolEntry]) {
        *self.mempool_entries.lock() = entries
            .iter()
            .map(zinder_proto::wire::mempool_entry_message)
            .collect();
    }

    /// Replaces the events each new `MempoolEvents` stream replays, in order,
    /// before it stays open without further events.
    pub fn set_mempool_events(&self, events: &[chain::MempoolEventEnvelope]) {
        *self.mempool_events.lock() = events.to_vec();
    }

    /// Replaces the events each new `VisibleChainEvents` stream sends, in
    /// order, before it stays open without further events.
    pub fn set_chain_events(&self, events: &[chain::ChainEventEnvelope]) {
        *self.chain_events.lock() = events.to_vec();
    }

    /// Controls a deterministic error returned by the mempool transaction RPC.
    pub fn set_mempool_transaction_error(&self, transaction_error: Option<Status>) {
        *self.mempool_transaction_error.lock() = transaction_error;
    }

    /// Reports a canonical writer parked by a reorg deeper than its window,
    /// or clears the halt with `None`.
    pub fn set_reorg_window_exceeded(&self, halt: Option<ops::ReorgWindowExceededDetail>) {
        *self.reorg_window_exceeded.lock() = halt;
    }

    /// Reports a canonical writer whose node is not ready for queries, or
    /// clears the observation with `None`.
    pub fn set_upstream_not_ready(&self, upstream_not_ready: Option<ops::UpstreamNotReadyDetail>) {
        *self.upstream_not_ready.lock() = upstream_not_ready;
    }
}

#[tonic::async_trait]
impl IngestControl for IngestControlFixtureService {
    type VisibleChainEventsStream = VisibleChainEventsStream;
    type MempoolEventsStream = MempoolEventsStream;
    type WalletProjectionFencesStream = WalletProjectionFencesStream;

    async fn report_wallet_projection_fence(
        &self,
        request: Request<ReportWalletProjectionFenceRequest>,
    ) -> Result<Response<ReportWalletProjectionFenceResponse>, Status> {
        let fence = request
            .into_inner()
            .fence
            .ok_or_else(|| Status::invalid_argument("fence is required"))?;
        if self
            .wallet_projection_fence_reports_stalled
            .load(Ordering::SeqCst)
        {
            std::future::pending::<()>().await;
        }
        self.wallet_projection_fences.send_replace(Some(fence));
        Ok(Response::new(ReportWalletProjectionFenceResponse {}))
    }

    async fn wallet_projection_fences(
        &self,
        _request: Request<WalletProjectionFencesRequest>,
    ) -> Result<Response<Self::WalletProjectionFencesStream>, Status> {
        if self
            .wallet_projection_fences_unimplemented
            .load(Ordering::SeqCst)
        {
            return Err(Status::unimplemented("wallet projection fences"));
        }
        if self.wallet_projection_fences_stalled.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let fences = WatchStream::new(self.wallet_projection_fences.subscribe())
            .filter_map(|fence| fence.map(Ok));
        Ok(Response::new(Box::pin(fences)))
    }

    async fn server_info(
        &self,
        _request: Request<ServerInfoRequest>,
    ) -> Result<Response<ServerInfoResponse>, Status> {
        Ok(Response::new(ServerInfoResponse {
            server_info: Some(ops::ServerInfo {
                network: encode_zinder_native_chain_name(self.network).to_owned(),
                service_name: "zinder-ingest".to_owned(),
                service_version: "test".to_owned(),
                build_git_commit: "test".to_owned(),
                capabilities: [
                    INGEST_CONTROL_SERVER_INFO_V1,
                    INGEST_CONTROL_WRITER_STATUS_V1,
                    INGEST_CONTROL_MEMPOOL_SNAPSHOT_V4,
                    INGEST_CONTROL_MEMPOOL_TRANSACTION_V3,
                    INGEST_CONTROL_MEMPOOL_EVENTS_V3,
                ]
                .into_iter()
                .map(str::to_owned)
                .collect(),
                contract_revision: zinder_proto::CONTRACT_REVISION,
            }),
        }))
    }

    async fn writer_status(
        &self,
        _request: Request<WriterStatusRequest>,
    ) -> Result<Response<WriterStatusResponse>, Status> {
        if self.health_stalled.load(Ordering::SeqCst) {
            return std::future::pending().await;
        }
        if !self.health_available.load(Ordering::SeqCst) {
            return Err(Status::unavailable(
                "fixture ingest-control health is unavailable",
            ));
        }
        let reorg_window_exceeded = *self.reorg_window_exceeded.lock();
        Ok(Response::new(WriterStatusResponse {
            chain_view: reorg_window_exceeded
                .is_none()
                .then(|| fixture_chain_view(self.network)),
            network_name: encode_zinder_native_chain_name(self.network).to_owned(),
            phase: (*self.writer_phase.lock()).into(),
            gap_blocks: reorg_window_exceeded.is_none().then_some(0),
            upstream_not_ready: self.upstream_not_ready.lock().clone(),
            reorg_window_exceeded,
            freshness: self.freshness.lock().clone(),
        }))
    }

    async fn visible_chain_events(
        &self,
        _request: Request<chain::EventStreamStart>,
    ) -> Result<Response<Self::VisibleChainEventsStream>, Status> {
        let events = self.chain_events.lock().clone();
        if events.is_empty() {
            return Ok(Response::new(Box::pin(tokio_stream::empty())));
        }
        Ok(Response::new(Box::pin(tokio_stream::StreamExt::chain(
            tokio_stream::iter(events.into_iter().map(Ok)),
            tokio_stream::pending(),
        ))))
    }

    async fn mempool_snapshot(
        &self,
        _request: Request<chain::MempoolSnapshotRequest>,
    ) -> Result<Response<chain::MempoolSnapshotResponse>, Status> {
        let snapshot_error = self.snapshot_error.lock().clone();
        if let Some(error) = snapshot_error {
            return Err(error);
        }
        if !self.health_available.load(Ordering::SeqCst) {
            return Err(Status::unavailable(
                "fixture ingest-control health is unavailable",
            ));
        }
        let chain_view = fixture_chain_view(self.network);
        let source_tip = chain_view
            .chain_epoch
            .as_ref()
            .and_then(|epoch| epoch.visible_tip.clone());
        Ok(Response::new(chain::MempoolSnapshotResponse {
            chain_view: Some(chain_view),
            events_resume_cursor: Vec::new(),
            snapshot_age_millis: 0,
            entries: self.mempool_entries.lock().clone(),
            next_cursor: Vec::new(),
            source_tip,
        }))
    }

    async fn mempool_transaction(
        &self,
        request: Request<MempoolTransactionRequest>,
    ) -> Result<Response<chain::TransactionStatusResponse>, Status> {
        let transaction_error = self.mempool_transaction_error.lock().clone();
        if let Some(error) = transaction_error {
            return Err(error);
        }
        let transaction_id = request.into_inner().transaction_id;
        let entry = self
            .mempool_entries
            .lock()
            .iter()
            .find(|entry| entry.transaction_id == transaction_id)
            .cloned()
            .ok_or_else(|| Status::not_found("fixture mempool does not hold the transaction"))?;
        Ok(Response::new(chain::TransactionStatusResponse {
            chain_view: Some(fixture_chain_view(self.network)),
            location: Some(chain::TransactionLocation {
                location: Some(chain::transaction_location::Location::InMempool(entry)),
            }),
        }))
    }

    async fn mempool_events(
        &self,
        _request: Request<chain::MempoolEventsRequest>,
    ) -> Result<Response<Self::MempoolEventsStream>, Status> {
        let events = self.mempool_events.lock().clone();
        Ok(Response::new(Box::pin(tokio_stream::StreamExt::chain(
            tokio_stream::iter(events.into_iter().map(Ok)),
            tokio_stream::pending(),
        ))))
    }

    async fn chain_value_pools_at_tip(
        &self,
        _request: Request<chain::ChainValuePoolsAtTipRequest>,
    ) -> Result<Response<chain::ChainValuePoolsAtTipResponse>, Status> {
        Err(Status::unimplemented(
            "fixture does not implement chain value pools",
        ))
    }
}

fn fixture_chain_view(network: Network) -> chain::ChainView {
    chain::ChainView {
        coverage: None,
        chain_epoch: Some(chain::ChainEpoch {
            chain_epoch_id: 1,
            network_name: encode_zinder_native_chain_name(network).to_owned(),
            artifact_schema_version: 1,
            created_at_millis: 1,
            visible_tip: Some(chain::BlockTip {
                height: 1,
                hash: "01".repeat(32),
            }),
            settled_tip: Some(chain::BlockTip {
                height: 1,
                hash: "01".repeat(32),
            }),
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        }),
        materialized_tip: None,
        upstream_tip: None,
        materialized_views: None,
        freshness: None,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tonic::Code;
    use zinder_proto::v1::chain;
    use zinder_proto::v1::ingest::{
        MempoolTransactionRequest, ServerInfoRequest, WriterStatusRequest,
        ingest_control_client::IngestControlClient,
    };

    use super::IngestControlFixture;

    #[tokio::test]
    async fn advertised_ingest_control_methods_have_valid_empty_semantics() -> eyre::Result<()> {
        let fixture = IngestControlFixture::spawn(zinder_core::Network::ZcashRegtest).await?;
        let mut client = IngestControlClient::connect(fixture.endpoint().to_owned()).await?;

        let server_info = client
            .server_info(ServerInfoRequest {})
            .await?
            .into_inner()
            .server_info
            .ok_or_else(|| eyre::eyre!("fixture ServerInfo omitted its payload"))?;
        assert_eq!(server_info.capabilities.len(), 5);

        let writer_status = client
            .writer_status(WriterStatusRequest {})
            .await?
            .into_inner();
        assert!(writer_status.chain_view.is_some());
        let snapshot = client
            .mempool_snapshot(chain::MempoolSnapshotRequest {
                max_entries: 1,
                from_cursor: Vec::new(),
            })
            .await?
            .into_inner();
        assert_eq!(
            snapshot.entries,
            [] as [zinder_proto::v1::chain::MempoolEntry; 0]
        );
        assert!(snapshot.chain_view.is_some());
        assert_eq!(
            snapshot.source_tip,
            snapshot
                .chain_view
                .as_ref()
                .and_then(|view| view.chain_epoch.as_ref())
                .and_then(|epoch| epoch.visible_tip.clone())
        );

        let transaction_error = client
            .mempool_transaction(MempoolTransactionRequest {
                transaction_id: "00".repeat(32),
            })
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("empty fixture mempool returned a transaction"))?;
        assert_eq!(transaction_error.code(), Code::NotFound);

        let mut events = client
            .mempool_events(chain::MempoolEventsRequest { start: None })
            .await?
            .into_inner();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), events.message())
                .await
                .is_err(),
            "a quiet fixture event stream must stay open"
        );
        drop(events);
        fixture.shutdown().await?;
        Ok(())
    }
}
