//! The `ChainIndex` reads a query answers from the writer instead of its own
//! store.
//!
//! Transaction lookups and mempool reads come from the writer's live mempool.
//! Chain value pools come from the writer's node, or from the query's own
//! node where the writer does not publish them.

mod postgres;

use std::{pin::Pin, sync::Arc};

use async_trait::async_trait;
use tokio_stream::{Stream, StreamExt as _};
use tonic::{Response, Status};
use zinder_core::{ChainFreshness, TransactionId, wire::encode_rpc_transaction_id_hex};
use zinder_proto::{
    status_for_reason,
    v1::{chain, ingest::MempoolTransactionRequest, ops::ErrorReason},
};
use zinder_store::chain_value_pools_at_tip_message;

use super::status_from_query_error;
use crate::{
    AdmittedIngestControl, WalletServingQuery, WriterAttestation,
    ingest_control::{
        WALLET_INGEST_CONTROL_REQUEST_TIMEOUT, typed_ingest_control_status,
        wallet_ingest_control_request, wallet_mempool_events_request,
    },
    node_broadcast::NodeChainValuePools,
};

pub use postgres::PostgresLiveMempool;

/// Encoded mempool events, in the order the live mempool applied them.
pub type InProcessMempoolEventStream =
    Pin<Box<dyn Stream<Item = Result<chain::MempoolEventEnvelope, Status>> + Send>>;

pub(super) type MempoolEventMessages = InProcessMempoolEventStream;

/// Host-implemented live mempool and writer freshness backend bridged into
/// `zinder-query` for single-process `zinder serve` without loopback
/// `IngestControl` gRPC traffic.
#[async_trait]
pub trait InProcessWriterBackend: Send + Sync + 'static {
    /// Looks `transaction_id` up in the live mempool.
    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<chain::TransactionStatusResponse, Status>;

    /// Reads one page of the live mempool.
    async fn mempool_snapshot(
        &self,
        request: chain::MempoolSnapshotRequest,
    ) -> Result<chain::MempoolSnapshotResponse, Status>;

    /// Opens a stream of the live mempool's events.
    async fn mempool_events(
        &self,
        request: chain::MempoolEventsRequest,
    ) -> Result<InProcessMempoolEventStream, Status>;

    /// Reads the writer's latest freshness attestation and schedule revision.
    async fn writer_attestation(&self) -> WriterAttestation;
}

/// Wrapper around an [`InProcessWriterBackend`] supplying live mempool reads
/// and writer freshness to [`WalletServingQuery`].
#[derive(Clone)]
pub struct InProcessWriter {
    backend: Arc<dyn InProcessWriterBackend>,
}

impl std::fmt::Debug for InProcessWriter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InProcessWriter")
            .finish_non_exhaustive()
    }
}

impl InProcessWriter {
    /// Creates an in-process writer handle backed directly by `backend`.
    #[must_use]
    pub fn new(backend: Arc<dyn InProcessWriterBackend>) -> Self {
        Self { backend }
    }
}

/// The reads a composed query answers from the writer: through the writer's
/// ingest control over `RocksDB` storage, or from the writer's mempool tables
/// over `PostgreSQL` storage.
///
/// Both answer with the same messages and refusals, so the adapter serves
/// either without knowing which one it holds.
#[async_trait]
pub(super) trait WriterReads {
    /// Looks `transaction_id` up in the live mempool.
    ///
    /// A miss fails with the typed `TransactionAbsence` at the chain epoch
    /// the mempool answered for.
    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<chain::TransactionStatusResponse, Status>;

    /// Reads one page of the live mempool.
    async fn mempool_snapshot(
        &self,
        request: chain::MempoolSnapshotRequest,
    ) -> Result<chain::MempoolSnapshotResponse, Status>;

    /// Opens a stream of the live mempool's events.
    async fn mempool_events(
        &self,
        request: chain::MempoolEventsRequest,
    ) -> Result<MempoolEventMessages, Status>;

    /// Reads the chain value pools a node reports at its tip.
    async fn chain_value_pools_at_tip(
        &self,
        request: chain::ChainValuePoolsAtTipRequest,
    ) -> Result<chain::ChainValuePoolsAtTipResponse, Status>;

    /// Reads the writer's latest freshness attestation, with its age now.
    ///
    /// A read that fails, or a composition without the writer, returns
    /// [`ChainFreshness::unknown`]. The caller applies its own age bound.
    async fn writer_freshness(&self) -> ChainFreshness {
        self.writer_attestation().await.freshness
    }

    /// Reads the writer's attestation as [`Self::writer_freshness`] does,
    /// with the network-upgrade schedule revision it was made with.
    async fn writer_attestation(&self) -> WriterAttestation;
}

#[async_trait]
impl<Broadcaster> WriterReads for WalletServingQuery<Broadcaster, AdmittedIngestControl>
where
    Broadcaster: Send + Sync,
{
    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<chain::TransactionStatusResponse, Status> {
        self.admitted_native_ingest()
            .client()
            .mempool_transaction(wallet_ingest_control_request(MempoolTransactionRequest {
                transaction_id: encode_rpc_transaction_id_hex(transaction_id),
            }))
            .await
            .map(Response::into_inner)
            .map_err(typed_ingest_control_status)
    }

    async fn mempool_snapshot(
        &self,
        request: chain::MempoolSnapshotRequest,
    ) -> Result<chain::MempoolSnapshotResponse, Status> {
        self.admitted_native_ingest()
            .client()
            .mempool_snapshot(wallet_ingest_control_request(request))
            .await
            .map(Response::into_inner)
            .map_err(typed_ingest_control_status)
    }

    async fn mempool_events(
        &self,
        request: chain::MempoolEventsRequest,
    ) -> Result<MempoolEventMessages, Status> {
        let mut client = self.admitted_native_ingest().client();
        // A gRPC deadline applies to the entire server stream. Bound only
        // response establishment here so a healthy long-lived event stream
        // is not cancelled after the unary request timeout.
        let response = tokio::time::timeout(
            WALLET_INGEST_CONTROL_REQUEST_TIMEOUT,
            client.mempool_events(wallet_mempool_events_request(request)),
        )
        .await
        .map_err(|_| {
            status_for_reason(
                ErrorReason::UpstreamUnreachable,
                "ingest-control mempool event stream establishment timed out",
            )
        })?
        .map_err(typed_ingest_control_status)?;
        Ok(Box::pin(
            response
                .into_inner()
                .map(|event| event.map_err(typed_ingest_control_status)),
        ))
    }

    async fn chain_value_pools_at_tip(
        &self,
        request: chain::ChainValuePoolsAtTipRequest,
    ) -> Result<chain::ChainValuePoolsAtTipResponse, Status> {
        self.admitted_native_ingest()
            .client()
            .chain_value_pools_at_tip(wallet_ingest_control_request(request))
            .await
            .map(Response::into_inner)
            .map_err(typed_ingest_control_status)
    }

    async fn writer_attestation(&self) -> WriterAttestation {
        self.admitted_native_ingest().writer_attestation()
    }
}

#[async_trait]
impl<Broadcaster> WriterReads for WalletServingQuery<Broadcaster, ()>
where
    Broadcaster: Send + Sync,
{
    async fn mempool_transaction(
        &self,
        _transaction_id: TransactionId,
    ) -> Result<chain::TransactionStatusResponse, Status> {
        Err(no_writer())
    }

    async fn mempool_snapshot(
        &self,
        _request: chain::MempoolSnapshotRequest,
    ) -> Result<chain::MempoolSnapshotResponse, Status> {
        Err(no_writer())
    }

    async fn mempool_events(
        &self,
        _request: chain::MempoolEventsRequest,
    ) -> Result<MempoolEventMessages, Status> {
        Err(no_writer())
    }

    async fn chain_value_pools_at_tip(
        &self,
        _request: chain::ChainValuePoolsAtTipRequest,
    ) -> Result<chain::ChainValuePoolsAtTipResponse, Status> {
        Err(no_writer())
    }

    async fn writer_attestation(&self) -> WriterAttestation {
        WriterAttestation::unknown()
    }
}

#[async_trait]
impl<Broadcaster> WriterReads for WalletServingQuery<Broadcaster, PostgresLiveMempool>
where
    Broadcaster: NodeChainValuePools,
{
    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<chain::TransactionStatusResponse, Status> {
        let mempool = self.postgres_live_mempool();
        mempool
            .transaction(transaction_id, |chain_epoch_id| {
                self.retained_chain_epoch(chain_epoch_id)
            })
            .await
    }

    async fn mempool_snapshot(
        &self,
        request: chain::MempoolSnapshotRequest,
    ) -> Result<chain::MempoolSnapshotResponse, Status> {
        let mempool = self.postgres_live_mempool();
        mempool
            .snapshot(request, |chain_epoch_id| {
                self.retained_chain_epoch(chain_epoch_id)
            })
            .await
    }

    async fn mempool_events(
        &self,
        request: chain::MempoolEventsRequest,
    ) -> Result<MempoolEventMessages, Status> {
        self.postgres_live_mempool().events(request).await
    }

    /// The `PostgreSQL` writer publishes no value pools, so the query reads
    /// them from the node it broadcasts through.
    async fn chain_value_pools_at_tip(
        &self,
        _request: chain::ChainValuePoolsAtTipRequest,
    ) -> Result<chain::ChainValuePoolsAtTipResponse, Status> {
        self.node_chain_value_pools_at_tip()
            .await
            .map(chain_value_pools_at_tip_message)
            .map_err(|error| status_from_query_error(&error))
    }

    async fn writer_attestation(&self) -> WriterAttestation {
        self.postgres_live_mempool().writer_attestation().await
    }
}

#[async_trait]
impl<Broadcaster> WriterReads for WalletServingQuery<Broadcaster, InProcessWriter>
where
    Broadcaster: NodeChainValuePools,
{
    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<chain::TransactionStatusResponse, Status> {
        self.in_process_writer()
            .backend
            .mempool_transaction(transaction_id)
            .await
    }

    async fn mempool_snapshot(
        &self,
        request: chain::MempoolSnapshotRequest,
    ) -> Result<chain::MempoolSnapshotResponse, Status> {
        self.in_process_writer()
            .backend
            .mempool_snapshot(request)
            .await
    }

    async fn mempool_events(
        &self,
        request: chain::MempoolEventsRequest,
    ) -> Result<MempoolEventMessages, Status> {
        self.in_process_writer()
            .backend
            .mempool_events(request)
            .await
    }

    async fn chain_value_pools_at_tip(
        &self,
        _request: chain::ChainValuePoolsAtTipRequest,
    ) -> Result<chain::ChainValuePoolsAtTipResponse, Status> {
        self.node_chain_value_pools_at_tip()
            .await
            .map(chain_value_pools_at_tip_message)
            .map_err(|error| status_from_query_error(&error))
    }

    async fn writer_attestation(&self) -> WriterAttestation {
        self.in_process_writer().backend.writer_attestation().await
    }
}

fn no_writer() -> Status {
    Status::unavailable("query composition does not include the writer")
}
