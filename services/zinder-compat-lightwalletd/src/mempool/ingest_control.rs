//! Production wirings of [`MempoolSurface`] and [`TipChangeWatcher`] over the
//! private `IngestControl` gRPC.
//!
//! The compatibility binary is colocated with `zinder-projector` and the writer's
//! `IngestControl` endpoint. A transient writer outage does not require
//! restarting the compat process.
//!
//! ## Connection lifecycle and fan-out
//!
//! Each [`IngestControlMempoolSurface`] reads over the HTTP/2 channel of the
//! [`AdmittedIngestControl`] the process admitted at startup, and reuses it
//! for every [`IngestControlMempoolSurface::mempool_snapshot_page`] /
//! [`IngestControlMempoolSurface::mempool_events`] call. Tonic's `Channel`
//! handles transparent HTTP/2 reconnect.
//!
//! Every surface method bounds its RPC by the wallet ingest-control request
//! timeout. Unary calls are bounded end to end; the event stream bounds only
//! its establishment so a healthy stream can stay open.
//!
//! With N concurrent lightwalletd `GetMempoolStream` clients there are N
//! concurrent `IngestControl` `MempoolEvents` subscriptions multiplexed over
//! the cached channel. Operators capping the public lightwalletd surface
//! (Caddy, nginx) bound N at the proxy edge; Zinder does not enforce a
//! process-wide cap.
//! [`spawn_ingest_control_tip_change_publisher`] runs a separate session-per-
//! reconnect loop for `VisibleChainEvents`, replaying the retained window so a
//! writer or network interruption cannot hide a tip change from an already-
//! fenced mempool stream. A 500 ms backoff between attempts prevents a writer
//! restart from driving a tight reconnect loop.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::watch;
use tokio_stream::Stream;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request};
use tonic_types::StatusExt as _;
use zinder_core::{
    BlockHeight, BlockId, ChainEpochId, TransactionId, UnixTimestampMillis,
    wire::encode_rpc_transaction_id_hex,
};
use zinder_proto::{
    ZINDER_ERROR_DOMAIN,
    v1::{
        chain,
        ingest::{MempoolTransactionRequest, ingest_control_client::IngestControlClient},
        ops::ErrorReason,
    },
    wire::TransactionAbsence,
};
use zinder_query::{
    AdmittedIngestControl, WALLET_INGEST_CONTROL_REQUEST_TIMEOUT, wallet_ingest_control_request,
};
use zinder_runtime::{AuthenticatedChannel, ChainEventWake, ChainTipVisibilityStage};
use zinder_store::{
    EventStreamStartPosition, StreamCursorTokenV1, event_stream_start_message,
    mempool_entry_from_message, mempool_event_envelope_from_message,
    stream_cursor_from_message_bytes,
};

use super::surface::{
    MempoolEventEnvelopeStream, MempoolSnapshotPage, MempoolSurface, MempoolSurfaceError,
    MempoolTransactionLookup, TipChangeWatcher, TipChangeWatcherError,
};

type AuthenticatedIngestControlClient = IngestControlClient<AuthenticatedChannel>;

/// Reconnect delay after a visible-chain-events session ends without an explicit shutdown.
///
/// Short enough to recover quickly from a writer restart, long enough that a
/// tight reconnect loop does not hammer the writer when it actively rejects
/// connections.
const TIP_PUBLISHER_RECONNECT_BACKOFF: Duration = Duration::from_millis(500);

/// Mempool read surface backed by an `IngestControl` gRPC endpoint.
#[derive(Clone)]
pub struct IngestControlMempoolSurface {
    channel: AuthenticatedChannel,
    request_timeout: Duration,
}

impl std::fmt::Debug for IngestControlMempoolSurface {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IngestControlMempoolSurface")
            .field("request_timeout", &self.request_timeout)
            .finish_non_exhaustive()
    }
}

impl IngestControlMempoolSurface {
    /// Creates a mempool surface that reads over the channel of an admitted
    /// ingest control, whose contract revision and mempool capabilities match
    /// this build.
    #[must_use]
    pub fn admitted(ingest_control: &AdmittedIngestControl) -> Self {
        Self {
            channel: ingest_control.channel(),
            request_timeout: WALLET_INGEST_CONTROL_REQUEST_TIMEOUT,
        }
    }

    fn ingest_control_client(&self) -> AuthenticatedIngestControlClient {
        IngestControlClient::new(self.channel.clone())
    }

    /// Runs `operation` under the surface's request timeout.
    async fn bounded<T>(
        &self,
        operation_name: &str,
        operation: impl Future<Output = Result<T, MempoolSurfaceError>>,
    ) -> Result<T, MempoolSurfaceError> {
        tokio::time::timeout(self.request_timeout, operation)
            .await
            .map_err(|_| MempoolSurfaceError::Unavailable {
                reason: format!(
                    "live mempool {operation_name} timed out after {:?}",
                    self.request_timeout
                ),
            })?
    }
}

#[async_trait]
impl MempoolSurface for IngestControlMempoolSurface {
    async fn mempool_snapshot_page(
        &self,
        max_entries: u32,
        from_cursor: Option<Vec<u8>>,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
        let response = self
            .bounded("snapshot", async {
                let mut client = self.ingest_control_client();
                client
                    .mempool_snapshot(wallet_ingest_control_request(
                        chain::MempoolSnapshotRequest {
                            max_entries,
                            from_cursor: from_cursor.unwrap_or_default(),
                        },
                    ))
                    .await
                    .map_err(|status| mempool_surface_error_from_status("snapshot", &status))
            })
            .await?
            .into_inner();
        let entries = response
            .entries
            .into_iter()
            .map(|entry| {
                mempool_entry_from_message(entry).map_err(|error| {
                    MempoolSurfaceError::Unavailable {
                        reason: error.to_string(),
                    }
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let next_cursor = if response.next_cursor.is_empty() {
            None
        } else {
            Some(response.next_cursor)
        };
        let chain_epoch = response
            .chain_view
            .and_then(|chain_view| chain_view.chain_epoch)
            .ok_or_else(|| MempoolSurfaceError::Unavailable {
                reason: "upstream mempool snapshot omitted chain epoch".to_owned(),
            })?;
        let visible_tip =
            chain_epoch
                .visible_tip
                .ok_or_else(|| MempoolSurfaceError::Unavailable {
                    reason: "upstream mempool snapshot omitted visible tip".to_owned(),
                })?;
        let source_tip = response
            .source_tip
            .ok_or_else(|| MempoolSurfaceError::Unavailable {
                reason: "upstream mempool snapshot omitted source tip".to_owned(),
            })?;
        let visible_tip_hash = zinder_core::wire::decode_rpc_block_hash_hex(&visible_tip.hash)
            .map_err(|error| MempoolSurfaceError::Unavailable {
                reason: format!("upstream mempool snapshot visible tip is invalid: {error}"),
            })?;
        let source_tip_hash = zinder_core::wire::decode_rpc_block_hash_hex(&source_tip.hash)
            .map_err(|error| MempoolSurfaceError::Unavailable {
                reason: format!("upstream mempool snapshot source tip is invalid: {error}"),
            })?;
        if BlockId::new(BlockHeight::new(visible_tip.height), visible_tip_hash)
            != BlockId::new(BlockHeight::new(source_tip.height), source_tip_hash)
        {
            return Err(MempoolSurfaceError::Unavailable {
                reason: "upstream mempool snapshot source tip differs from its chain view"
                    .to_owned(),
            });
        }
        let chain_epoch_id = ChainEpochId::new(chain_epoch.chain_epoch_id);
        let events_resume_cursor = stream_cursor_from_message_bytes(response.events_resume_cursor);
        Ok(MempoolSnapshotPage {
            chain_epoch_id,
            events_resume_cursor,
            entries,
            next_cursor,
        })
    }

    async fn mempool_events(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
    ) -> Result<MempoolEventEnvelopeStream, MempoolSurfaceError> {
        let start = from_cursor.map_or(
            EventStreamStartPosition::EarliestRetained,
            EventStreamStartPosition::AfterCursor,
        );
        let response = self
            .bounded("event stream", async {
                let mut client = self.ingest_control_client();
                client
                    .mempool_events(zinder_query::wallet_mempool_events_request(
                        chain::MempoolEventsRequest {
                            start: Some(event_stream_start_message(&start)),
                        },
                    ))
                    .await
                    .map_err(|status| mempool_surface_error_from_status("event stream", &status))
            })
            .await?;

        Ok(Box::pin(IngestControlMempoolEventStream {
            response_stream: Some(response.into_inner()),
        }))
    }

    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
        let rpc_outcome = self
            .bounded("transaction lookup", async {
                let mut client = self.ingest_control_client();
                Ok(client
                    .mempool_transaction(wallet_ingest_control_request(MempoolTransactionRequest {
                        transaction_id: encode_rpc_transaction_id_hex(transaction_id),
                    }))
                    .await)
            })
            .await?;
        let response = match rpc_outcome {
            Ok(response) => response.into_inner(),
            Err(status) => return mempool_transaction_miss(&status),
        };
        let Some(chain::transaction_location::Location::InMempool(entry)) =
            response.location.and_then(|location| location.location)
        else {
            return Err(MempoolSurfaceError::Unavailable {
                reason: "upstream mempool lookup did not return a mempool entry".to_owned(),
            });
        };
        let entry = mempool_entry_from_message(entry).map_err(|error| {
            MempoolSurfaceError::Unavailable {
                reason: error.to_string(),
            }
        })?;
        if entry.transaction_id() != transaction_id {
            return Err(MempoolSurfaceError::Unavailable {
                reason: "upstream mempool lookup returned a mismatched transaction".to_owned(),
            });
        }
        Ok(MempoolTransactionLookup::Pending(Box::new(entry)))
    }
}

struct IngestControlMempoolEventStream {
    response_stream: Option<tonic::codec::Streaming<chain::MempoolEventEnvelope>>,
}

impl Stream for IngestControlMempoolEventStream {
    type Item = Result<zinder_store::MempoolEventEnvelope, MempoolSurfaceError>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(response_stream) = self.response_stream.as_mut() else {
            return Poll::Ready(None);
        };
        match Pin::new(response_stream).poll_next(context) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                self.response_stream = None;
                Poll::Ready(None)
            }
            Poll::Ready(Some(Ok(message))) => {
                match mempool_event_envelope_from_message(message).map_err(|error| {
                    MempoolSurfaceError::Unavailable {
                        reason: error.to_string(),
                    }
                }) {
                    Ok(envelope) => Poll::Ready(Some(Ok(envelope))),
                    Err(error) => {
                        self.response_stream = None;
                        Poll::Ready(Some(Err(error)))
                    }
                }
            }
            Poll::Ready(Some(Err(status))) => {
                self.response_stream = None;
                Poll::Ready(Some(Err(mempool_surface_error_from_status(
                    "event stream",
                    &status,
                ))))
            }
        }
    }
}

/// Translates an upstream `IngestControl` gRPC failure without leaking raw
/// `tonic::Status` `Display` output (`MetadataMap` headers) or private RPC
/// names onto public compatibility responses.
fn mempool_surface_error_from_status(
    operation: &'static str,
    status: &tonic::Status,
) -> MempoolSurfaceError {
    let details = status.get_error_details();
    if let Some(error_detail) = details.error_info()
        && error_detail.domain == ZINDER_ERROR_DOMAIN
        && ErrorReason::from_str_name(&error_detail.reason)
            == Some(ErrorReason::UnsupportedWalletEncoding)
    {
        let message = status.message();
        let reason = if message.is_empty() {
            "mempool entry cannot be encoded within the gRPC response budget".to_owned()
        } else {
            message.to_owned()
        };
        return MempoolSurfaceError::UnsupportedEncoding { reason };
    }
    tracing::debug!(
        target: "zinder::compat_lightwalletd",
        event = "mempool_surface_rpc_failed",
        operation,
        code = ?status.code(),
        message = status.message(),
        "upstream mempool RPC failed"
    );
    MempoolSurfaceError::Unavailable {
        reason: format!("live mempool {operation} is unavailable"),
    }
}

/// Reads a failed `IngestControl.MempoolTransaction` call.
///
/// Only a typed `TRANSACTION_NOT_FOUND` absence is a miss, because it names
/// the writer epoch the miss is coherent with. A bare `NOT_FOUND` cannot be
/// compared with the canonical read, so it is not reported as an absence.
fn mempool_transaction_miss(
    status: &tonic::Status,
) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
    match TransactionAbsence::from_status(status) {
        Ok(Some(absence)) => Ok(MempoolTransactionLookup::Absent {
            chain_epoch_id: absence.chain_epoch_id,
        }),
        Ok(None) if status.code() == Code::NotFound => Err(MempoolSurfaceError::Unavailable {
            reason: "upstream mempool lookup answered without a typed absence; \
                     transaction absence cannot be proven"
                .to_owned(),
        }),
        Ok(None) => Err(mempool_surface_error_from_status(
            "transaction lookup",
            status,
        )),
        Err(metadata_error) => {
            tracing::debug!(
                target: "zinder::compat_lightwalletd",
                event = "mempool_transaction_absence_invalid",
                error = %metadata_error,
                "upstream mempool lookup returned malformed transaction absence metadata"
            );
            Err(MempoolSurfaceError::Unavailable {
                reason: "upstream mempool lookup returned malformed transaction absence metadata"
                    .to_owned(),
            })
        }
    }
}

/// Resolves [`TipChangeWatcher::await_tip_change_after`] from a
/// [`tokio::sync::watch::Receiver`] published by a chain-events consumer.
#[derive(Clone, Debug)]
pub struct WatchTipChangeWatcher {
    receiver: watch::Receiver<u64>,
}

impl WatchTipChangeWatcher {
    /// Creates a watcher over the given watch receiver.
    #[must_use]
    pub const fn new(receiver: watch::Receiver<u64>) -> Self {
        Self { receiver }
    }
}

#[async_trait]
impl TipChangeWatcher for WatchTipChangeWatcher {
    async fn await_tip_change_after(
        &self,
        chain_epoch_id: ChainEpochId,
    ) -> Result<(), TipChangeWatcherError> {
        let mut receiver = self.receiver.clone();
        loop {
            if *receiver.borrow_and_update() > chain_epoch_id.value() {
                return Ok(());
            }
            receiver
                .changed()
                .await
                .map_err(|_| TipChangeWatcherError::SignalClosed)?;
        }
    }
}

/// Spawns a task that consumes retained and live
/// `IngestControl.VisibleChainEvents` and publishes committed event sequences
/// to a `watch::Sender<u64>` over the admitted ingest-control channel.
///
/// Returns a watcher view over the same channel. Drop the
/// [`tokio::task::JoinHandle`] to detach, or await it for symmetric
/// shutdown.
#[must_use = "drop the handle to detach the publisher or await it for symmetric shutdown"]
pub fn spawn_ingest_control_tip_change_publisher(
    ingest_control: &AdmittedIngestControl,
    cancel: CancellationToken,
) -> (Arc<dyn TipChangeWatcher>, tokio::task::JoinHandle<()>) {
    let (watcher, _chain_event_wake, handle) =
        spawn_ingest_control_tip_change_feed(ingest_control, cancel);
    (watcher, handle)
}

/// Spawns the task of [`spawn_ingest_control_tip_change_publisher`].
///
/// It also returns a [`ChainEventWake`] over the event sequences the task
/// receives, so the reader's publisher can refresh on the same subscription.
pub(crate) fn spawn_ingest_control_tip_change_feed(
    ingest_control: &AdmittedIngestControl,
    cancel: CancellationToken,
) -> (
    Arc<dyn TipChangeWatcher>,
    ChainEventWake,
    tokio::task::JoinHandle<()>,
) {
    spawn_tip_change_feed_on(ingest_control.channel(), cancel)
}

fn spawn_tip_change_feed_on(
    channel: AuthenticatedChannel,
    cancel: CancellationToken,
) -> (
    Arc<dyn TipChangeWatcher>,
    ChainEventWake,
    tokio::task::JoinHandle<()>,
) {
    let (tip_sender, tip_receiver) = watch::channel(0_u64);
    // The wake exists before the task that feeds it starts, so it misses no
    // sequence the task receives, however soon.
    let chain_event_wake = ChainEventWake::from_event_sequences(tip_receiver.clone());
    let watcher = Arc::new(WatchTipChangeWatcher::new(tip_receiver));
    let handle = tokio::spawn(async move {
        while cancel
            .run_until_cancelled(async {
                run_ingest_control_tip_change_session(channel.clone(), &tip_sender).await;
                tokio::time::sleep(TIP_PUBLISHER_RECONNECT_BACKOFF).await;
            })
            .await
            .is_some()
        {}
    });
    (watcher, chain_event_wake, handle)
}

async fn run_ingest_control_tip_change_session(
    channel: AuthenticatedChannel,
    tip_sender: &watch::Sender<u64>,
) {
    let mut client = IngestControlClient::new(channel);
    let response_outcome = client
        .visible_chain_events(Request::new(event_stream_start_message(
            &EventStreamStartPosition::EarliestRetained,
        )))
        .await;
    let response = match response_outcome {
        Ok(response) => response,
        Err(error) => {
            tracing::debug!(
                target: "zinder::compat_lightwalletd",
                event = "tip_change_publisher_subscribe_failed",
                error = %error,
                "tip-change publisher visible-chain-events subscription failed; will retry"
            );
            return;
        }
    };
    let mut response_stream = response.into_inner();
    let visibility = ChainTipVisibilityStage::EventReceived.observe_from_now();
    while let Some(message_outcome) = tokio_stream::StreamExt::next(&mut response_stream).await {
        match message_outcome {
            Ok(envelope) => {
                if let Some(chain_epoch) = envelope
                    .chain_view
                    .as_ref()
                    .and_then(|chain_view| chain_view.chain_epoch.as_ref())
                {
                    visibility.observe_commit(
                        ChainEpochId::new(chain_epoch.chain_epoch_id),
                        UnixTimestampMillis::new(chain_epoch.created_at_millis),
                    );
                }
                tip_sender.send_if_modified(|latest_event_sequence| {
                    if envelope.event_sequence > *latest_event_sequence {
                        *latest_event_sequence = envelope.event_sequence;
                        true
                    } else {
                        false
                    }
                });
            }
            Err(error) => {
                tracing::debug!(
                    target: "zinder::compat_lightwalletd",
                    event = "tip_change_publisher_stream_error",
                    error = %error,
                    "tip-change publisher visible-chain-events stream errored; will reconnect"
                );
                return;
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::Instant;

    use tokio::net::TcpListener;
    use zinder_runtime::connect_zinder_grpc;

    use super::*;

    /// An admitted surface reads over the admitted channel, and a lookup of
    /// an opaque entry reports the transaction pending with its raw bytes.
    #[tokio::test]
    async fn admitted_surface_reports_an_opaque_entry_pending()
    -> Result<(), Box<dyn std::error::Error>> {
        let control =
            zinder_testkit::IngestControlFixture::spawn(zinder_core::Network::ZcashRegtest).await?;
        let opaque = zinder_core::MempoolEntry::opaque(
            TransactionId::from_bytes([0xEE; 32]),
            None,
            zinder_core::RawTransactionBytes::new(vec![0xFF; 16]),
            zinder_core::MempoolObservation {
                first_seen_unix_millis: zinder_core::UnixTimestampMillis::new(1_700_000_000_000),
                first_seen_chain_epoch: zinder_core::ChainEpoch {
                    id: ChainEpochId::new(7),
                    network: zinder_core::Network::ZcashRegtest,
                    visible_tip_height: BlockHeight::new(1),
                    visible_tip_hash: zinder_core::BlockHash::from_bytes([0x42; 32]),
                    settled_tip_height: BlockHeight::new(1),
                    settled_tip_hash: zinder_core::BlockHash::from_bytes([0x42; 32]),
                    artifact_schema_version: zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION,
                    tip_metadata: zinder_core::ChainTipMetadata::empty(),
                    created_at: zinder_core::UnixTimestampMillis::new(1_700_000_000_000),
                },
            },
        );
        control.set_mempool_entries(std::slice::from_ref(&opaque));
        let ingest_control = AdmittedIngestControl::connect(
            control.endpoint(),
            None,
            zinder_core::Network::ZcashRegtest,
        )
        .await?;
        let surface = IngestControlMempoolSurface::admitted(&ingest_control);

        let MempoolTransactionLookup::Pending(entry) =
            surface.mempool_transaction(opaque.transaction_id()).await?
        else {
            return Err("an opaque entry must read as pending".into());
        };
        assert!(entry.is_opaque());
        assert_eq!(
            entry.raw_transaction_bytes(),
            opaque.raw_transaction_bytes()
        );
        Ok(())
    }

    /// A writer that stops answering after admission must not hold a mempool
    /// lookup past the request bound.
    #[tokio::test]
    async fn mempool_transaction_is_unavailable_when_the_writer_never_answers()
    -> Result<(), Box<dyn std::error::Error>> {
        let control = IdleIngestControl::spawn().await?;
        let request_timeout = Duration::from_millis(200);
        let surface = control.surface(request_timeout).await?;

        let started_at = Instant::now();
        let lookup = tokio::time::timeout(
            Duration::from_secs(5),
            surface.mempool_transaction(TransactionId::from_bytes([7; 32])),
        )
        .await?;
        let elapsed = started_at.elapsed();

        let Err(MempoolSurfaceError::Unavailable { reason }) = lookup else {
            return Err(format!("stalled writer must be unavailable, got {lookup:?}").into());
        };
        assert!(reason.contains("timed out"), "unexpected reason: {reason}");
        assert!(
            elapsed >= request_timeout && elapsed < Duration::from_secs(2),
            "lookup took {elapsed:?}"
        );
        control.shutdown().await;
        Ok(())
    }

    /// An ingest control whose mempool lookup never answers.
    ///
    /// Its mempool event stream stays idle and reports when its subscriber
    /// goes away. Its chain-event stream sends one event committed a minute
    /// from now, then stays open.
    struct IdleIngestControl {
        endpoint: String,
        events_released: tokio::sync::oneshot::Receiver<()>,
        cancel: CancellationToken,
        server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    }

    impl IdleIngestControl {
        async fn spawn() -> Result<Self, Box<dyn std::error::Error>> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let endpoint = format!("http://{}", listener.local_addr()?);
            let (closed_sender, events_released) = tokio::sync::oneshot::channel();
            let service = IdleIngestControlServer {
                closed_sender: parking_lot::Mutex::new(Some(closed_sender)),
            };
            let cancel = CancellationToken::new();
            let shutdown_signal = cancel.clone();
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(
                        zinder_proto::v1::ingest::ingest_control_server::IngestControlServer::new(
                            service,
                        ),
                    )
                    .serve_with_incoming_shutdown(
                        tokio_stream::wrappers::TcpListenerStream::new(listener),
                        shutdown_signal.cancelled_owned(),
                    )
                    .await
            });
            Ok(Self {
                endpoint,
                events_released,
                cancel,
                server,
            })
        }

        /// A surface over a channel to this control, as admission leaves it.
        async fn surface(
            &self,
            request_timeout: Duration,
        ) -> Result<IngestControlMempoolSurface, Box<dyn std::error::Error>> {
            Ok(IngestControlMempoolSurface {
                channel: connect_zinder_grpc(&self.endpoint, None).await?,
                request_timeout,
            })
        }

        async fn shutdown(self) {
            self.cancel.cancel();
            let _ = self.server.await;
        }
    }

    struct IdleIngestControlServer {
        closed_sender: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    }

    struct DropSignalStream {
        closed_sender: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl tokio_stream::Stream for DropSignalStream {
        type Item = Result<chain::MempoolEventEnvelope, tonic::Status>;

        fn poll_next(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            std::task::Poll::Pending
        }
    }

    impl Drop for DropSignalStream {
        fn drop(&mut self) {
            if let Some(sender) = self.closed_sender.take() {
                let _ = sender.send(());
            }
        }
    }

    #[tonic::async_trait]
    impl zinder_proto::v1::ingest::ingest_control_server::IngestControl for IdleIngestControlServer {
        type WalletProjectionFencesStream = std::pin::Pin<
            Box<
                dyn tokio_stream::Stream<
                        Item = Result<
                            zinder_proto::v1::ingest::WalletProjectionFence,
                            tonic::Status,
                        >,
                    > + Send,
            >,
        >;

        async fn report_wallet_projection_fence(
            &self,
            _request: tonic::Request<zinder_proto::v1::ingest::ReportWalletProjectionFenceRequest>,
        ) -> Result<
            tonic::Response<zinder_proto::v1::ingest::ReportWalletProjectionFenceResponse>,
            tonic::Status,
        > {
            Err(tonic::Status::unimplemented(
                "wallet projection fences are not served",
            ))
        }

        async fn wallet_projection_fences(
            &self,
            _request: tonic::Request<zinder_proto::v1::ingest::WalletProjectionFencesRequest>,
        ) -> Result<tonic::Response<Self::WalletProjectionFencesStream>, tonic::Status> {
            Err(tonic::Status::unimplemented(
                "wallet projection fences are not served",
            ))
        }
        type VisibleChainEventsStream = std::pin::Pin<
            Box<
                dyn tokio_stream::Stream<Item = Result<chain::ChainEventEnvelope, tonic::Status>>
                    + Send,
            >,
        >;
        type MempoolEventsStream = std::pin::Pin<
            Box<
                dyn tokio_stream::Stream<Item = Result<chain::MempoolEventEnvelope, tonic::Status>>
                    + Send,
            >,
        >;

        async fn server_info(
            &self,
            _request: Request<zinder_proto::v1::ingest::ServerInfoRequest>,
        ) -> Result<tonic::Response<zinder_proto::v1::ingest::ServerInfoResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused in unit test"))
        }

        async fn writer_status(
            &self,
            _request: Request<zinder_proto::v1::ingest::WriterStatusRequest>,
        ) -> Result<tonic::Response<zinder_proto::v1::ingest::WriterStatusResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused in unit test"))
        }

        async fn visible_chain_events(
            &self,
            _request: Request<chain::EventStreamStart>,
        ) -> Result<tonic::Response<Self::VisibleChainEventsStream>, tonic::Status> {
            let envelope = chain::ChainEventEnvelope {
                event_sequence: 1,
                chain_view: Some(chain::ChainView {
                    coverage: None,
                    chain_epoch: Some(chain::ChainEpoch {
                        chain_epoch_id: 1,
                        created_at_millis: UnixTimestampMillis::now()
                            .value()
                            .saturating_add(60_000),
                        ..chain::ChainEpoch::default()
                    }),
                    ..chain::ChainView::default()
                }),
                ..chain::ChainEventEnvelope::default()
            };
            Ok(tonic::Response::new(Box::pin(
                tokio_stream::StreamExt::chain(
                    tokio_stream::once(Ok(envelope)),
                    tokio_stream::pending(),
                ),
            )))
        }

        async fn mempool_snapshot(
            &self,
            _request: Request<chain::MempoolSnapshotRequest>,
        ) -> Result<tonic::Response<chain::MempoolSnapshotResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused in unit test"))
        }

        async fn mempool_transaction(
            &self,
            _request: Request<MempoolTransactionRequest>,
        ) -> Result<tonic::Response<chain::TransactionStatusResponse>, tonic::Status> {
            std::future::pending().await
        }

        async fn mempool_events(
            &self,
            _request: Request<chain::MempoolEventsRequest>,
        ) -> Result<tonic::Response<Self::MempoolEventsStream>, tonic::Status> {
            let closed_sender = self.closed_sender.lock().take();
            Ok(tonic::Response::new(Box::pin(DropSignalStream {
                closed_sender,
            })))
        }

        async fn chain_value_pools_at_tip(
            &self,
            _request: Request<chain::ChainValuePoolsAtTipRequest>,
        ) -> Result<tonic::Response<chain::ChainValuePoolsAtTipResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused in unit test"))
        }
    }

    /// The tip-change publisher records the delay from the writer's commit to
    /// receiving its chain event, as the `event_received` stage of
    /// `zinder_chain_tip_visibility_delay_seconds`.
    #[tokio::test]
    async fn tip_change_session_records_the_event_received_stage()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let rendered_metrics = recorder.handle();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        let control = IdleIngestControl::spawn().await?;
        let channel = connect_zinder_grpc(&control.endpoint, None).await?;
        let (tip_sender, mut tip_receiver) = watch::channel(0_u64);

        tokio::select! {
            () = run_ingest_control_tip_change_session(channel, &tip_sender) => {
                return Err("tip-change session ended before publishing the event".into());
            }
            changed = tokio::time::timeout(Duration::from_secs(5), tip_receiver.changed()) => {
                changed??;
            }
        }

        assert_eq!(*tip_receiver.borrow(), 1);
        let event_received = rendered_metrics.render().lines().find_map(|line| {
            line.strip_prefix(
                "zinder_chain_tip_visibility_delay_seconds_count{stage=\"event_received\"} ",
            )
            .map(str::to_owned)
        });
        assert_eq!(event_received, Some("1".to_owned()));
        control.shutdown().await;
        Ok(())
    }

    pub(crate) async fn announced_chain_event_wake()
    -> Result<ChainEventWake, Box<dyn std::error::Error>> {
        let control = IdleIngestControl::spawn().await?;
        let channel = connect_zinder_grpc(&control.endpoint, None).await?;
        let cancel = CancellationToken::new();
        let (watcher, wake, task) = spawn_tip_change_feed_on(channel, cancel.clone());
        tokio::time::timeout(
            Duration::from_secs(5),
            watcher.await_tip_change_after(ChainEpochId::new(0)),
        )
        .await??;
        cancel.cancel();
        task.await?;
        control.shutdown().await;
        Ok(wake)
    }

    // Regression: the wake was built from the feed's receiver after the feed
    // task started, and building it marked every sequence received so far as
    // seen. A commit announced between the two was lost, so the publisher
    // waited for its catch-up tick.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sequence_received_before_the_publisher_starts_still_wakes_it()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut wake = announced_chain_event_wake().await?;
        tokio::time::timeout(Duration::from_secs(5), wake.announced()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn dropping_mempool_events_stream_releases_idle_ingest_control_subscription()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut control = IdleIngestControl::spawn().await?;
        let surface = control
            .surface(WALLET_INGEST_CONTROL_REQUEST_TIMEOUT)
            .await?;
        let mut events = surface.mempool_events(None).await?;
        let pending_poll = tokio::time::timeout(
            Duration::from_millis(50),
            tokio_stream::StreamExt::next(&mut events),
        )
        .await;
        assert!(pending_poll.is_err(), "idle stream must stay pending");

        drop(events);

        let release_outcome =
            tokio::time::timeout(Duration::from_millis(500), &mut control.events_released).await;
        control.shutdown().await;
        release_outcome??;
        Ok(())
    }

    #[test]
    fn status_translation_preserves_unsupported_encoding_and_strips_metadata_dumps() {
        let mut upstream_failure =
            tonic::Status::unavailable("ingest-control internal transport reset");
        upstream_failure.metadata_mut().insert(
            "x-private-header",
            tonic::metadata::MetadataValue::from_static("internal-token-hint"),
        );
        let mapped = mempool_surface_error_from_status("snapshot", &upstream_failure);
        assert!(
            matches!(
                &mapped,
                MempoolSurfaceError::Unavailable { reason }
                    if reason == "live mempool snapshot is unavailable"
                        && !reason.contains("ingest-control")
                        && !reason.contains("MetadataMap")
                        && !reason.contains("internal-token-hint")
            ),
            "unexpected mapped error: {mapped:?}"
        );

        let typed_encoding_failure = zinder_proto::status_for_reason(
            ErrorReason::UnsupportedWalletEncoding,
            "mempool entry exceeds gRPC response budget",
        );
        let mapped_encoding =
            mempool_surface_error_from_status("snapshot", &typed_encoding_failure);
        assert!(
            matches!(
                &mapped_encoding,
                MempoolSurfaceError::UnsupportedEncoding { reason }
                    if reason == "mempool entry exceeds gRPC response budget"
            ),
            "unexpected encoding error: {mapped_encoding:?}"
        );
    }
}
