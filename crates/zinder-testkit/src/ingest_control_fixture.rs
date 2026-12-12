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
use tokio_stream::{Stream, wrappers::TcpListenerStream};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, transport::Server};
use zinder_core::{
    ArtifactSchemaVersion, BlockHash, BlockHeight, ChainEpoch, ChainEpochId, ChainTipMetadata,
    MempoolEntry, Network, UnixTimestampMillis, wire::encode_zinder_native_chain_name,
};
use zinder_proto::{
    capabilities::{
        INGEST_CONTROL_MEMPOOL_EVENTS_V3, INGEST_CONTROL_MEMPOOL_SNAPSHOT_V4,
        INGEST_CONTROL_MEMPOOL_TRANSACTION_V3, INGEST_CONTROL_SERVER_INFO_V1,
        INGEST_CONTROL_WRITER_STATUS_V1,
    },
    v1::{
        ingest::{
            MempoolTransactionRequest, ServerInfoRequest, ServerInfoResponse, WriterPhase,
            WriterStatusRequest, WriterStatusResponse,
            ingest_control_server::{IngestControl, IngestControlServer},
        },
        ops, wallet,
    },
    wire::TransactionAbsence,
};
use zinder_store::chain_view_message;

type VisibleChainEventsStream =
    Pin<Box<dyn Stream<Item = Result<wallet::ChainEventEnvelope, Status>> + Send>>;
type MempoolEventsStream =
    Pin<Box<dyn Stream<Item = Result<wallet::MempoolEventEnvelope, Status>> + Send>>;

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
        Self::spawn_at_epoch(fixture_epoch(network)).await
    }

    /// Serves writer status and mempool reads at the wallet's admitted epoch.
    pub async fn spawn_at_epoch(epoch: ChainEpoch) -> eyre::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let listen_addr = listener.local_addr()?;
        let cancel = CancellationToken::new();
        let server_cancel = cancel.clone();
        let service = IngestControlFixtureService::at_epoch(epoch);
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
    pub fn set_mempool_events(&self, events: &[wallet::MempoolEventEnvelope]) {
        self.service.set_mempool_events(events);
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
    epoch: ChainEpoch,
    health_available: Arc<AtomicBool>,
    health_stalled: Arc<AtomicBool>,
    snapshot_error: Arc<Mutex<Option<Status>>>,
    mempool_entries: Arc<Mutex<Vec<wallet::MempoolEntry>>>,
    mempool_events: Arc<Mutex<Vec<wallet::MempoolEventEnvelope>>>,
    mempool_transaction_error: Arc<Mutex<Option<Status>>>,
    reorg_window_exceeded: Arc<Mutex<Option<ops::ReorgWindowExceededDetail>>>,
    upstream_not_ready: Arc<Mutex<Option<ops::UpstreamNotReadyDetail>>>,
    writer_phase: Arc<Mutex<WriterPhase>>,
}

impl IngestControlFixtureService {
    /// Creates a structurally valid ingest-control service for `network`.
    #[must_use]
    pub fn new(network: Network) -> Self {
        Self::at_epoch(fixture_epoch(network))
    }

    fn at_epoch(epoch: ChainEpoch) -> Self {
        Self {
            epoch,
            health_available: Arc::new(AtomicBool::new(true)),
            health_stalled: Arc::new(AtomicBool::new(false)),
            snapshot_error: Arc::new(Mutex::new(None)),
            mempool_entries: Arc::new(Mutex::new(Vec::new())),
            mempool_events: Arc::new(Mutex::new(Vec::new())),
            mempool_transaction_error: Arc::new(Mutex::new(None)),
            reorg_window_exceeded: Arc::new(Mutex::new(None)),
            upstream_not_ready: Arc::new(Mutex::new(None)),
            writer_phase: Arc::new(Mutex::new(WriterPhase::FollowingTip)),
        }
    }

    /// Sets the phase `WriterStatus` reports.
    pub fn set_writer_phase(&self, phase: WriterPhase) {
        *self.writer_phase.lock() = phase;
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
    pub fn set_mempool_events(&self, events: &[wallet::MempoolEventEnvelope]) {
        *self.mempool_events.lock() = events.to_vec();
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

    async fn server_info(
        &self,
        _request: Request<ServerInfoRequest>,
    ) -> Result<Response<ServerInfoResponse>, Status> {
        Ok(Response::new(ServerInfoResponse {
            server_info: Some(ops::ServerInfo {
                network: encode_zinder_native_chain_name(self.epoch.network).to_owned(),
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
                .then(|| chain_view_message(self.epoch)),
            network_name: encode_zinder_native_chain_name(self.epoch.network).to_owned(),
            phase: (*self.writer_phase.lock()).into(),
            gap_blocks: reorg_window_exceeded.is_none().then_some(0),
            upstream_not_ready: self.upstream_not_ready.lock().clone(),
            reorg_window_exceeded,
        }))
    }

    async fn visible_chain_events(
        &self,
        _request: Request<wallet::EventStreamStart>,
    ) -> Result<Response<Self::VisibleChainEventsStream>, Status> {
        Ok(Response::new(Box::pin(tokio_stream::empty())))
    }

    async fn mempool_snapshot(
        &self,
        _request: Request<wallet::MempoolSnapshotRequest>,
    ) -> Result<Response<wallet::MempoolSnapshotResponse>, Status> {
        let snapshot_error = self.snapshot_error.lock().clone();
        if let Some(error) = snapshot_error {
            return Err(error);
        }
        if !self.health_available.load(Ordering::SeqCst) {
            return Err(Status::unavailable(
                "fixture ingest-control health is unavailable",
            ));
        }
        let chain_view = chain_view_message(self.epoch);
        let source_tip = chain_view
            .chain_epoch
            .as_ref()
            .and_then(|epoch| epoch.visible_tip.clone());
        Ok(Response::new(wallet::MempoolSnapshotResponse {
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
    ) -> Result<Response<wallet::TransactionStatusResponse>, Status> {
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
            .ok_or_else(|| {
                TransactionAbsence::at_epoch(self.epoch, true)
                    .into_status("fixture mempool does not hold the transaction")
            })?;
        Ok(Response::new(wallet::TransactionStatusResponse {
            chain_view: Some(chain_view_message(self.epoch)),
            location: Some(wallet::TransactionLocation {
                location: Some(wallet::transaction_location::Location::InMempool(entry)),
            }),
        }))
    }

    async fn mempool_events(
        &self,
        _request: Request<wallet::MempoolEventsRequest>,
    ) -> Result<Response<Self::MempoolEventsStream>, Status> {
        let events = self.mempool_events.lock().clone();
        Ok(Response::new(Box::pin(tokio_stream::StreamExt::chain(
            tokio_stream::iter(events.into_iter().map(Ok)),
            tokio_stream::pending(),
        ))))
    }

    async fn chain_value_pools_at_tip(
        &self,
        _request: Request<wallet::ChainValuePoolsAtTipRequest>,
    ) -> Result<Response<wallet::ChainValuePoolsAtTipResponse>, Status> {
        Err(Status::unimplemented(
            "fixture does not implement chain value pools",
        ))
    }
}

fn fixture_epoch(network: Network) -> ChainEpoch {
    ChainEpoch {
        id: ChainEpochId::new(1),
        network,
        visible_tip_height: BlockHeight::new(1),
        visible_tip_hash: BlockHash::from_bytes([1; 32]),
        settled_tip_height: BlockHeight::new(1),
        settled_tip_hash: BlockHash::from_bytes([1; 32]),
        artifact_schema_version: ArtifactSchemaVersion::new(1),
        tip_metadata: ChainTipMetadata::empty(),
        created_at: UnixTimestampMillis::new(1),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tonic::Code;
    use zinder_proto::v1::ingest::{
        MempoolTransactionRequest, ServerInfoRequest, WriterStatusRequest,
        ingest_control_client::IngestControlClient,
    };
    use zinder_proto::v1::wallet;
    use zinder_proto::wire::{TransactionAbsence, chain_epoch_from_message};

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
            .mempool_snapshot(wallet::MempoolSnapshotRequest {
                max_entries: 1,
                from_cursor: Vec::new(),
            })
            .await?
            .into_inner();
        assert_eq!(
            snapshot.entries,
            [] as [zinder_proto::v1::wallet::MempoolEntry; 0]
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

        let mut events = client
            .mempool_events(wallet::MempoolEventsRequest { start: None })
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

    #[tokio::test]
    async fn mempool_miss_proves_absence_at_the_snapshot_epoch() -> eyre::Result<()> {
        let fixture = IngestControlFixture::spawn(zinder_core::Network::ZcashRegtest).await?;
        let mut client = IngestControlClient::connect(fixture.endpoint().to_owned()).await?;
        let epoch = client
            .mempool_snapshot(wallet::MempoolSnapshotRequest::default())
            .await?
            .into_inner()
            .chain_view
            .and_then(|view| view.chain_epoch)
            .ok_or_else(|| eyre::eyre!("fixture mempool snapshot omitted its epoch"))?;
        let transaction_error = client
            .mempool_transaction(MempoolTransactionRequest {
                transaction_id: "00".repeat(32),
            })
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("empty fixture mempool returned a transaction"))?;
        assert_eq!(transaction_error.code(), Code::NotFound);

        assert_eq!(
            TransactionAbsence::from_status(&transaction_error)?,
            Some(TransactionAbsence::at_epoch(
                chain_epoch_from_message(epoch)?,
                true
            ))
        );
        fixture.shutdown().await
    }
}
