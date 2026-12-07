//! Production wirings of [`MempoolSurface`] and [`TipChangeWatcher`] over the
//! private `IngestControl` gRPC.
//!
//! The compatibility binary is colocated with `zinder-projector` and the writer's
//! `IngestControl` endpoint. The wirings here connect on demand so a transient
//! writer outage does not require restarting the compat process.
//!
//! ## Connection lifecycle and fan-out
//!
//! Each [`IngestControlMempoolSurface`] instance dials a single HTTP/2 channel
//! to the writer the first time a method is invoked, caches it in a
//! [`LazyZinderGrpcChannel`], and reuses it for every subsequent
//! [`IngestControlMempoolSurface::mempool_snapshot_page`] /
//! [`IngestControlMempoolSurface::mempool_events`] call. Tonic's `Channel`
//! handles transparent HTTP/2 reconnect, so a transient writer outage does
//! not require restarting the compat process.
//!
//! Every surface method shares the wallet ingest-control bound across the
//! first dial and its RPC. Unary calls are bounded end to end; the event
//! stream bounds only its establishment so a healthy stream can stay open.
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
    BlockHeight, BlockId, ChainEpochId, TransactionId, wire::encode_rpc_transaction_id_hex,
};
use zinder_proto::{
    ZINDER_ERROR_DOMAIN,
    v1::{
        ingest::{MempoolTransactionRequest, ingest_control_client::IngestControlClient},
        ops::ErrorReason,
        wallet,
    },
    wire::TransactionAbsence,
};
use zinder_query::{
    AdmittedIngestControl, WALLET_INGEST_CONTROL_REQUEST_TIMEOUT, wallet_ingest_control_request,
};
use zinder_runtime::{
    AuthenticatedChannel, BearerToken, LazyZinderGrpcChannel, connect_zinder_grpc,
};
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
    endpoint: String,
    channel: IngestControlChannel,
    request_timeout: Duration,
}

/// The channel a mempool surface reads over.
#[derive(Clone)]
enum IngestControlChannel {
    /// Dials the endpoint on first use, without admission.
    Lazy(LazyZinderGrpcChannel),
    /// The channel of an ingest control admitted at startup.
    Admitted(AuthenticatedChannel),
}

impl std::fmt::Debug for IngestControlChannel {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Lazy(channel) => formatter.debug_tuple("Lazy").field(channel).finish(),
            Self::Admitted(_) => formatter.write_str("Admitted"),
        }
    }
}

impl std::fmt::Debug for IngestControlMempoolSurface {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The channel shows the endpoint with its credentials redacted, so the
        // raw `endpoint` stays out.
        formatter
            .debug_struct("IngestControlMempoolSurface")
            .field("channel", &self.channel)
            .field("request_timeout", &self.request_timeout)
            .finish_non_exhaustive()
    }
}

impl IngestControlMempoolSurface {
    /// Creates a mempool surface that dials the writer's `IngestControl`
    /// endpoint on first use and caches the channel for the surface's
    /// lifetime.
    ///
    /// The surface does not check the endpoint's contract revision or
    /// capabilities; [`Self::admitted`] reads over an endpoint that has
    /// passed both checks.
    #[must_use]
    pub fn new(endpoint: String) -> Self {
        Self {
            channel: IngestControlChannel::Lazy(LazyZinderGrpcChannel::new(endpoint.clone(), None)),
            endpoint,
            request_timeout: WALLET_INGEST_CONTROL_REQUEST_TIMEOUT,
        }
    }

    /// Creates a mempool surface that reads over the channel of an admitted
    /// ingest control, whose contract revision and mempool capabilities match
    /// this build.
    #[must_use]
    pub fn admitted(ingest_control: &AdmittedIngestControl) -> Self {
        Self {
            channel: IngestControlChannel::Admitted(ingest_control.channel()),
            endpoint: String::new(),
            request_timeout: WALLET_INGEST_CONTROL_REQUEST_TIMEOUT,
        }
    }

    /// Wires a shared-secret bearer token onto every outbound request. The
    /// token is attached as an `authorization: Bearer <token>` metadata
    /// header by the underlying gRPC interceptor.
    ///
    /// An [admitted](Self::admitted) surface already carries the admitted
    /// channel's token and ignores this one.
    #[must_use]
    pub fn with_bearer_token(mut self, bearer_token: BearerToken) -> Self {
        if let IngestControlChannel::Lazy(_) = self.channel {
            self.channel = IngestControlChannel::Lazy(LazyZinderGrpcChannel::new(
                self.endpoint.clone(),
                Some(bearer_token),
            ));
        }
        self
    }

    /// Returns an `IngestControl` client backed by the surface's cached
    /// HTTP/2 channel.
    ///
    /// The first calls share one dial to the writer; subsequent calls reuse
    /// the cached [`AuthenticatedChannel`] (cheap clone, transparent HTTP/2
    /// reconnect).
    async fn ingest_control_client(
        &self,
    ) -> Result<AuthenticatedIngestControlClient, MempoolSurfaceError> {
        let channel = match &self.channel {
            IngestControlChannel::Lazy(channel) => {
                channel
                    .channel()
                    .await
                    .map_err(|error| MempoolSurfaceError::Unavailable {
                        reason: error.to_string(),
                    })?
            }
            IngestControlChannel::Admitted(channel) => channel.clone(),
        };
        Ok(IngestControlClient::new(channel))
    }

    /// Runs `operation` under the surface's request timeout.
    ///
    /// The bound covers [`Self::ingest_control_client`] as well as the RPC.
    /// Concurrent callers share one dial, which the transport's connect
    /// timeout bounds, so whichever bound is shorter ends a caller's wait. A
    /// failed dial leaves nothing cached, so the next call dials again.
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
                let mut client = self.ingest_control_client().await?;
                client
                    .mempool_snapshot(wallet_ingest_control_request(
                        wallet::MempoolSnapshotRequest {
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
                let mut client = self.ingest_control_client().await?;
                client
                    .mempool_events(zinder_query::wallet_mempool_events_request(
                        wallet::MempoolEventsRequest {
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
                let mut client = self.ingest_control_client().await?;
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
        let Some(wallet::transaction_location::Location::InMempool(entry)) =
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
    response_stream: Option<tonic::codec::Streaming<wallet::MempoolEventEnvelope>>,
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
/// to a `watch::Sender<u64>`.
///
/// Returns a watcher view over the same channel. Drop the
/// [`tokio::task::JoinHandle`] to detach, or await it for symmetric
/// shutdown.
#[must_use = "drop the handle to detach the publisher or await it for symmetric shutdown"]
pub fn spawn_ingest_control_tip_change_publisher(
    endpoint: String,
    bearer_token: Option<BearerToken>,
    cancel: CancellationToken,
) -> (Arc<dyn TipChangeWatcher>, tokio::task::JoinHandle<()>) {
    let (tip_sender, tip_receiver) = watch::channel(0_u64);
    let watcher = Arc::new(WatchTipChangeWatcher::new(tip_receiver));
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                () = cancel.cancelled() => return,
                () = run_ingest_control_tip_change_session(endpoint.clone(), bearer_token.as_ref(), &tip_sender) => {
                    tokio::time::sleep(TIP_PUBLISHER_RECONNECT_BACKOFF).await;
                }
            }
        }
    });
    (watcher, handle)
}

async fn run_ingest_control_tip_change_session(
    endpoint: String,
    bearer_token: Option<&BearerToken>,
    tip_sender: &watch::Sender<u64>,
) {
    let mut client = match connect_authenticated_ingest_control(&endpoint, bearer_token).await {
        Ok(client) => client,
        Err(error) => {
            tracing::debug!(
                target: "zinder::compat_lightwalletd",
                event = "tip_change_publisher_connect_failed",
                error = %error,
                "tip-change publisher could not connect to ingest-control; will retry"
            );
            return;
        }
    };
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
    while let Some(message_outcome) = tokio_stream::StreamExt::next(&mut response_stream).await {
        match message_outcome {
            Ok(envelope) => {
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

async fn connect_authenticated_ingest_control(
    endpoint: &str,
    bearer_token: Option<&BearerToken>,
) -> Result<AuthenticatedIngestControlClient, MempoolSurfaceError> {
    let channel = connect_zinder_grpc(endpoint, bearer_token)
        .await
        .map_err(|error| MempoolSurfaceError::Unavailable {
            reason: error.to_string(),
        })?;
    Ok(IngestControlClient::new(channel))
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use tokio::net::TcpListener;
    use zinder_runtime::DEFAULT_ZINDER_GRPC_CONNECT_TIMEOUT;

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

    #[test]
    fn debug_output_redacts_endpoint_credentials() -> Result<(), Box<dyn std::error::Error>> {
        let surface = IngestControlMempoolSurface::new(
            "https://reader:hunter2@ingest.internal:9100/?token=s3cret".to_owned(),
        )
        .with_bearer_token(<BearerToken as std::str::FromStr>::from_str(
            "bearer-s3cret",
        )?);

        let debug = format!("{surface:?}");

        assert!(
            !debug.contains("hunter2") && !debug.contains("s3cret"),
            "{debug}"
        );
        assert!(debug.contains("ingest.internal:9100"), "{debug}");
        Ok(())
    }

    /// A writer that accepts TCP but never answers HTTP/2 must not hold a
    /// mempool lookup past the request bound.
    #[tokio::test]
    async fn mempool_transaction_is_unavailable_when_the_writer_never_answers()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let mut surface = IngestControlMempoolSurface::new(endpoint);
        let request_timeout = Duration::from_millis(200);
        surface.request_timeout = request_timeout;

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
        drop(listener);
        Ok(())
    }

    /// A writer that accepts TCP but never completes the TLS handshake must
    /// fail the first dial within the transport's connect timeout.
    #[tokio::test(start_paused = true)]
    async fn mempool_transaction_is_unavailable_when_the_dial_stalls()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let surface =
            IngestControlMempoolSurface::new(format!("https://{}", listener.local_addr()?));

        let lookup = tokio::time::timeout(
            DEFAULT_ZINDER_GRPC_CONNECT_TIMEOUT + Duration::from_secs(1),
            surface.mempool_transaction(TransactionId::from_bytes([7; 32])),
        )
        .await?;

        let Err(MempoolSurfaceError::Unavailable { reason }) = lookup else {
            return Err(format!("stalled dial must be unavailable, got {lookup:?}").into());
        };
        assert!(
            reason.contains("dial did not complete"),
            "unexpected reason: {reason}"
        );
        drop(listener);
        Ok(())
    }

    /// Concurrent first lookups share one dial, so a stalled writer fails all
    /// of them within one connect timeout instead of one timeout per caller.
    #[tokio::test(start_paused = true)]
    async fn concurrent_first_lookups_share_one_dial() -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let surface =
            IngestControlMempoolSurface::new(format!("https://{}", listener.local_addr()?));
        let transaction_id = TransactionId::from_bytes([7; 32]);

        let started_at = tokio::time::Instant::now();
        let (first, second, third) = tokio::join!(
            surface.mempool_transaction(transaction_id),
            surface.mempool_transaction(transaction_id),
            surface.mempool_transaction(transaction_id),
        );
        let elapsed = started_at.elapsed();

        let lookups: [_; 3] = (first, second, third).into();
        for lookup in lookups {
            let Err(MempoolSurfaceError::Unavailable { reason }) = lookup else {
                return Err(format!("stalled dial must be unavailable, got {lookup:?}").into());
            };
            assert!(
                reason.contains("dial did not complete"),
                "unexpected reason: {reason}"
            );
        }
        assert!(
            elapsed < DEFAULT_ZINDER_GRPC_CONNECT_TIMEOUT + Duration::from_secs(1),
            "lookups waited {elapsed:?}, longer than one dial"
        );
        drop(listener);
        Ok(())
    }

    struct IdleMempoolEventsServer {
        closed_sender: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    }

    struct DropSignalStream {
        closed_sender: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl tokio_stream::Stream for DropSignalStream {
        type Item = Result<wallet::MempoolEventEnvelope, tonic::Status>;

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
    impl zinder_proto::v1::ingest::ingest_control_server::IngestControl for IdleMempoolEventsServer {
        type VisibleChainEventsStream = std::pin::Pin<
            Box<
                dyn tokio_stream::Stream<Item = Result<wallet::ChainEventEnvelope, tonic::Status>>
                    + Send,
            >,
        >;
        type MempoolEventsStream = std::pin::Pin<
            Box<
                dyn tokio_stream::Stream<Item = Result<wallet::MempoolEventEnvelope, tonic::Status>>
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
            _request: Request<wallet::EventStreamStart>,
        ) -> Result<tonic::Response<Self::VisibleChainEventsStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused in unit test"))
        }

        async fn mempool_snapshot(
            &self,
            _request: Request<wallet::MempoolSnapshotRequest>,
        ) -> Result<tonic::Response<wallet::MempoolSnapshotResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused in unit test"))
        }

        async fn mempool_transaction(
            &self,
            _request: Request<MempoolTransactionRequest>,
        ) -> Result<tonic::Response<wallet::TransactionStatusResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused in unit test"))
        }

        async fn mempool_events(
            &self,
            _request: Request<wallet::MempoolEventsRequest>,
        ) -> Result<tonic::Response<Self::MempoolEventsStream>, tonic::Status> {
            let closed_sender = self.closed_sender.lock().take();
            Ok(tonic::Response::new(Box::pin(DropSignalStream {
                closed_sender,
            })))
        }

        async fn chain_value_pools_at_tip(
            &self,
            _request: Request<wallet::ChainValuePoolsAtTipRequest>,
        ) -> Result<tonic::Response<wallet::ChainValuePoolsAtTipResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused in unit test"))
        }
    }

    #[tokio::test]
    async fn dropping_mempool_events_stream_releases_idle_ingest_control_subscription()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let (closed_sender, closed_receiver) = tokio::sync::oneshot::channel();
        let service = IdleMempoolEventsServer {
            closed_sender: parking_lot::Mutex::new(Some(closed_sender)),
        };
        let server_cancel = CancellationToken::new();
        let shutdown_signal = server_cancel.clone();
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

        let surface = IngestControlMempoolSurface::new(endpoint);
        let mut events = surface.mempool_events(None).await?;
        let pending_poll = tokio::time::timeout(
            Duration::from_millis(50),
            tokio_stream::StreamExt::next(&mut events),
        )
        .await;
        assert!(pending_poll.is_err(), "idle stream must stay pending");

        drop(events);

        let release_outcome =
            tokio::time::timeout(Duration::from_millis(500), closed_receiver).await;
        server_cancel.cancel();
        let _ = server.await;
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
