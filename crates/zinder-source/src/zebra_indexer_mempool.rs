//! Streaming Zebra indexer mempool source.
//!
//! Consumes Zebra's gRPC `Indexer.MempoolChange` stream (available when
//! Zebra is built with `--features indexer`) and hydrates `ADDED`
//! notifications through the `ZebraJsonRpcSource::fetch_raw_transaction_bytes`
//! call. Streaming is the preferred backend because it surfaces typed
//! `Invalidated` and `Mined` change types that the polling backend can
//! only synthesize from secondary lookups.
//!
//! # Reconnect contract
//!
//! A lagging subscriber can receive `ABORTED` or, on older Zebra versions,
//! `UNAVAILABLE`. Any stream error or EOF requires a fresh subscription and
//! snapshot because `MempoolChange` has no replay. A tip change also ends the
//! generation since a chain reset can clear the mempool without removals.
//!
//! Each `events()` call subscribes before fetching `getrawmempool` from the
//! same node. The source forwards snapshot entries, then buffered changes,
//! then [`MempoolSourceEvent::InitialSnapshotComplete`] at a stable tip.
//! The consumer reconciles membership at that marker, including transactions
//! missing from the new snapshot. The two RPCs share no sequence number, so
//! a snapshot cannot recover every transition during a gap.
//!
//! # Hydration retry
//!
//! The node can announce an `ADDED` transaction a moment before
//! `getrawtransaction` returns its bytes. A `not_found` hydration of a
//! streamed `ADDED` after certification can be retried with a bounded backoff
//! (`STREAMING_HYDRATION_RETRY_POLICY`) instead of ending the generation at
//! once. Retrying stops when the stream reports another change for the
//! transaction or the generation ends. Unscheduled and final misses count in
//! `zinder_mempool_hydration_failures_total`; each retry counts in
//! `zinder_mempool_hydration_retries_total`.

use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{FutureExt as _, Stream, StreamExt as _, stream::TryStreamExt};
use tokio::time::Instant;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tonic::transport::Channel;
use zinder_core::{AuthDigest, BlockId, MempoolEvictionReason, TransactionId, UnixTimestampMillis};
use zinder_proto::external::zebra_indexer_rpc::{
    Empty, MempoolChangeMessage, indexer_client::IndexerClient, mempool_change_message::ChangeType,
};

use crate::{
    ChainTipNotification, MempoolHydrationFailureReason, MempoolSource,
    MempoolSourceAdmissionLimits, MempoolSourceCapabilities, MempoolSourceEntry,
    MempoolSourceEvent, MempoolSourceEventStream, NodeIndexerTls, NodeTarget, SourceError,
    UpstreamTransactionLookup, ZebraIndexerChainTipSource, ZebraIndexerChainTipSourceOptions,
    ZebraJsonRpcSource, diagnostic_redaction::grpc_status_diagnostic,
    mempool_source::MempoolSourceAdmission, node_call_budget::NodeCallLane,
};

const ZEBRA_INDEXER_STREAMING_BACKEND_LABEL: &str = "zebra_indexer_streaming";

/// Bounds concurrent `getrawtransaction` round trips during a resnapshot.
///
/// Applies while resnapshotting the mempool on `events()` (re)connect.
/// Mirrors the polling backend's concurrency budget
/// (`json_rpc_mempool::MEMPOOL_POLL_HYDRATION_CONCURRENCY`).
const MEMPOOL_RESNAPSHOT_HYDRATION_CONCURRENCY: usize = 16;

/// Bounds concurrent `getrawtransaction` / `getrawtransaction(verbose)` lookups
/// spawned by [`WireEventPump`] while draining `Indexer.MempoolChange`.
const STREAMING_HYDRATION_CONCURRENCY: usize = MEMPOOL_RESNAPSHOT_HYDRATION_CONCURRENCY;

/// Bounded retry schedule for a streamed `ADDED` notification whose bytes
/// the node does not return yet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct HydrationRetryPolicy {
    /// Retries after the first `not_found`, so a transaction is fetched at
    /// most `max_retries + 1` times.
    max_retries: u32,
    /// Delay before the first retry; each later retry doubles it.
    initial_backoff: Duration,
    /// Transactions that may wait for a retry at once. A `not_found` beyond
    /// this bound fails at once.
    max_pending: usize,
}

/// Wire messages already ready that the pump forwards before each due
/// retry. Bounded so a busy stream cannot postpone a retry indefinitely.
const MAX_READY_WIRE_MESSAGES_PER_RETRY: usize = 32;

/// Four retries after 125, 250, 500, and 1000 ms: about 1.9 s in total.
const STREAMING_HYDRATION_RETRY_POLICY: HydrationRetryPolicy = HydrationRetryPolicy {
    max_retries: 4,
    initial_backoff: Duration::from_millis(125),
    max_pending: 256,
};

impl HydrationRetryPolicy {
    /// Delay before retry number `retry`, counting from 1.
    fn backoff(self, retry: u32) -> Duration {
        let factor = 1_u32
            .checked_shl(retry.saturating_sub(1))
            .unwrap_or(u32::MAX);
        self.initial_backoff.saturating_mul(factor)
    }
}

fn increment_streaming_hydration_failure(reason: MempoolHydrationFailureReason) {
    metrics::counter!(
        "zinder_mempool_hydration_failures_total",
        "backend" => ZEBRA_INDEXER_STREAMING_BACKEND_LABEL,
        "reason" => reason.as_label()
    )
    .increment(1);
}

fn increment_streaming_hydration_retry() {
    metrics::counter!(
        "zinder_mempool_hydration_retries_total",
        "backend" => ZEBRA_INDEXER_STREAMING_BACKEND_LABEL
    )
    .increment(1);
}

/// Endpoint for a Zebra indexer-feature gRPC port.
///
/// The URL scheme selects the transport: `http://` is plaintext HTTP/2 and
/// `https://` negotiates TLS, configured by [`Self::tls`].
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ZebraIndexerSourceTarget {
    /// HTTP/2 endpoint URL of the Zebra indexer port (e.g.
    /// `http://127.0.0.1:8154`).
    pub endpoint_url: String,
    /// TLS settings for an `https://` endpoint. `None` verifies the node
    /// against the system roots and presents no client certificate.
    pub tls: Option<NodeIndexerTls>,
}

impl ZebraIndexerSourceTarget {
    /// Creates an indexer source target from an endpoint URL.
    pub fn new(endpoint_url: impl Into<String>) -> Self {
        Self {
            endpoint_url: endpoint_url.into(),
            tls: None,
        }
    }

    /// Returns this target with `tls` applied to its `https://` channel.
    #[must_use]
    pub fn with_tls(mut self, tls: NodeIndexerTls) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Returns the indexer target `node` configures, or `None` when it sets no
    /// indexer endpoint.
    #[must_use]
    pub fn from_node_target(node: &NodeTarget) -> Option<Self> {
        node.indexer_grpc_addr.as_ref().map(|endpoint_url| Self {
            endpoint_url: endpoint_url.clone(),
            tls: node.indexer_tls.clone(),
        })
    }
}

/// Runtime options for [`ZebraIndexerMempoolSource`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ZebraIndexerMempoolSourceOptions {
    /// Connect timeout for the indexer endpoint.
    pub connect_timeout: Duration,
    /// Request timeout for the streaming RPC call.
    pub request_timeout: Duration,
    /// Channel buffer size for the emitted source event stream.
    pub event_channel_capacity: usize,
    /// Complete-generation transaction-count and raw-byte limits.
    pub admission_limits: MempoolSourceAdmissionLimits,
}

impl Default for ZebraIndexerMempoolSourceOptions {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_mins(1),
            event_channel_capacity: 256,
            admission_limits: MempoolSourceAdmissionLimits::default(),
        }
    }
}

/// Streaming mempool source backed by Zebra's gRPC indexer port.
#[derive(Clone)]
pub struct ZebraIndexerMempoolSource {
    target: ZebraIndexerSourceTarget,
    hydration_json_rpc: ZebraJsonRpcSource,
    options: ZebraIndexerMempoolSourceOptions,
}

impl ZebraIndexerMempoolSource {
    /// Creates a streaming mempool source.
    ///
    /// `target` points at the Zebra indexer gRPC endpoint;
    /// `hydration_json_rpc` is the JSON-RPC source used to fetch raw
    /// transaction bytes for `ADDED` change notifications. Both must
    /// point at the same Zebra deployment to avoid mempool-state
    /// inconsistency.
    #[must_use]
    pub fn new(target: ZebraIndexerSourceTarget, hydration_json_rpc: ZebraJsonRpcSource) -> Self {
        Self::with_options(
            target,
            hydration_json_rpc,
            ZebraIndexerMempoolSourceOptions::default(),
        )
    }

    /// Creates a streaming mempool source with explicit options.
    #[must_use]
    pub const fn with_options(
        target: ZebraIndexerSourceTarget,
        hydration_json_rpc: ZebraJsonRpcSource,
        options: ZebraIndexerMempoolSourceOptions,
    ) -> Self {
        Self {
            target,
            hydration_json_rpc,
            options,
        }
    }

    async fn connect(&self) -> Result<IndexerClient<Channel>, SourceError> {
        let channel = crate::transport::connect_zebra_indexer_channel(
            &self.target,
            crate::transport::ZebraIndexerChannelOptions {
                connect_timeout: self.options.connect_timeout,
                request_timeout: self.options.request_timeout,
            },
        )
        .await
        .map_err(|error| SourceError::MempoolStreamUnavailable {
            reason: error.to_string(),
        })?;
        Ok(IndexerClient::new(channel))
    }
}

#[async_trait]
impl MempoolSource for ZebraIndexerMempoolSource {
    fn capabilities(&self) -> MempoolSourceCapabilities {
        MempoolSourceCapabilities::streaming()
    }

    async fn events(&self) -> Result<MempoolSourceEventStream, SourceError> {
        let chain_tip_stream = ZebraIndexerChainTipSource::with_options(
            self.target.clone(),
            ZebraIndexerChainTipSourceOptions {
                connect_timeout: self.options.connect_timeout,
                request_timeout: self.options.request_timeout,
                notification_channel_capacity: self.options.event_channel_capacity,
            },
        )
        .subscribe()
        .await?;
        let mut indexer_client = self.connect().await?;
        let response = indexer_client
            .mempool_change(Request::new(Empty {}))
            .await
            .map_err(|status| SourceError::MempoolStreamUnavailable {
                reason: format!(
                    "indexer mempool_change call failed: {}",
                    grpc_status_diagnostic(&status)
                ),
            })?;
        let wire_stream = response.into_inner();

        let (event_sender, event_receiver) = mpsc::channel(self.options.event_channel_capacity);
        let (wire_sender, wire_receiver) = mpsc::channel(self.options.event_channel_capacity);
        let (finish_prefix, boundary) = oneshot::channel();
        spawn_wire_event_pump(
            wire_stream,
            self.hydration_json_rpc.clone(),
            STREAMING_HYDRATION_RETRY_POLICY,
            wire_sender,
            Some(boundary),
        );
        spawn_certified_event_aggregator(
            self.hydration_json_rpc.clone(),
            self.options.admission_limits,
            chain_tip_stream,
            (wire_receiver, finish_prefix),
            event_sender,
        );

        Ok(Box::pin(ReceiverStream::new(event_receiver)))
    }
}

type Hydration = Result<Option<MempoolSourceEvent>, SourceError>;
type WireEvents = mpsc::Receiver<Result<MempoolSourceEvent, SourceError>>;

struct PrefixBoundary {
    source_tip: BlockId,
    certified: oneshot::Receiver<()>,
}

fn spawn_wire_event_pump<WireStream>(
    wire_stream: WireStream,
    hydration_json_rpc: ZebraJsonRpcSource,
    retry_policy: HydrationRetryPolicy,
    wire_sender: mpsc::Sender<Result<MempoolSourceEvent, SourceError>>,
    boundary: Option<oneshot::Receiver<PrefixBoundary>>,
) where
    WireStream: Stream<Item = Result<MempoolChangeMessage, tonic::Status>> + Send + 'static,
{
    tokio::spawn(async move {
        let mut pump = WireEventPump {
            hydration_json_rpc,
            retry_policy,
            pending: HashMap::new(),
            wire_sender,
            in_flight: JoinSet::new(),
            in_flight_sequence: HashMap::new(),
            next_sequence: 0,
            retry: JoinSet::new(),
            retrying: None,
        };
        pump.run(wire_stream, boundary).await;
    });
}

fn record_mempool_stream_end(code: Option<tonic::Code>) {
    let status = match code {
        Some(tonic::Code::Aborted) => "aborted",
        Some(tonic::Code::DeadlineExceeded) => "deadline_exceeded",
        Some(tonic::Code::Unavailable) => "unavailable",
        Some(_) => "other",
        None => "eof",
    };
    metrics::counter!("zinder_mempool_stream_terminations_total", "status" => status).increment(1);
}

struct InFlightHydration {
    sequence: u64,
    transaction_id: TransactionId,
    kind: InFlightHydrationKind,
}

enum StreamStep {
    Continue,
    EndOfStream,
    Stop,
}

enum InFlightHydrationKind {
    UncertifiedAdded(Result<MempoolSourceEvent, SourceError>),
    CertifiedAdded {
        announced: AnnouncedTransaction,
        fetched: Hydration,
    },
    Mined(Result<MempoolSourceEvent, SourceError>),
}

struct WireEventPump {
    hydration_json_rpc: ZebraJsonRpcSource,
    retry_policy: HydrationRetryPolicy,
    pending: HashMap<TransactionId, PendingHydration>,
    wire_sender: mpsc::Sender<Result<MempoolSourceEvent, SourceError>>,
    in_flight: JoinSet<InFlightHydration>,
    in_flight_sequence: HashMap<TransactionId, u64>,
    next_sequence: u64,
    retry: JoinSet<Hydration>,
    retrying: Option<TransactionId>,
}

impl WireEventPump {
    fn allocate_sequence(&mut self) -> u64 {
        let sequence = self.next_sequence;
        self.next_sequence = self.next_sequence.wrapping_add(1);
        sequence
    }

    async fn run<WireStream>(
        &mut self,
        wire_stream: WireStream,
        mut boundary: Option<oneshot::Receiver<PrefixBoundary>>,
    ) where
        WireStream: Stream<Item = Result<MempoolChangeMessage, tonic::Status>> + Send,
    {
        let mut wire_stream = std::pin::pin!(wire_stream);
        let mut pending_boundary: Option<PrefixBoundary> = None;
        let mut pending_certification: Option<oneshot::Receiver<()>> = None;
        let mut wire_stream_ended = false;
        let mut burst = 0usize;
        loop {
            let fence_pending = pending_boundary.is_some() || pending_certification.is_some();
            if wire_stream_ended && self.in_flight.is_empty() && !fence_pending {
                return;
            }
            let due = self.pending.values().map(|pending| pending.due).min();
            // Start one due RPC under continuous traffic. Its result must
            // still wait behind every already-ready wire change.
            if !fence_pending && burst >= MAX_READY_WIRE_MESSAGES_PER_RETRY {
                burst = 0;
                tokio::task::yield_now().await;
                if self.retry.is_empty() && due.is_some_and(|time| time <= Instant::now()) {
                    self.start_retry();
                }
            }
            let outcome = tokio::select! {
                biased;
                () = self.wire_sender.closed() => return,
                permit = self.wire_sender.clone().reserve_owned(), if pending_boundary.is_some() && self.in_flight.is_empty() => {
                    let Ok(permit) = permit else { return };
                    let Some(finish) = pending_boundary.take() else { continue };
                    // This fence follows every in-flight prefix lookup in the same FIFO.
                    let marker = MempoolSourceEvent::InitialSnapshotComplete { source_tip: finish.source_tip };
                    permit.send(Ok(marker));
                    pending_certification = Some(finish.certified);
                    continue;
                }
                certified = async { pending_certification.as_mut()?.await.ok() }, if pending_certification.is_some() => {
                    if certified.is_none() {
                        return;
                    }
                    pending_certification = None;
                    continue;
                }
                finish = async { boundary.as_mut()?.await.ok() }, if boundary.is_some() => {
                    let Some(finish) = finish else { return };
                    boundary = None;
                    pending_boundary = Some(finish);
                    continue;
                }
                Some(done) = self.in_flight.join_next(), if !self.in_flight.is_empty() => {
                    self.finish_in_flight(done).await
                }
                message = wire_stream.next(), if !wire_stream_ended && !fence_pending && self.in_flight.len() < STREAMING_HYDRATION_CONCURRENCY => {
                    burst += 1;
                    match self.handle_stream_item(message, boundary.is_none()).await {
                        StreamStep::Continue => continue,
                        StreamStep::EndOfStream => {
                            wire_stream_ended = true;
                            continue;
                        }
                        StreamStep::Stop => return,
                    }
                }
                Some(done) = self.retry.join_next(), if !fence_pending && !self.retry.is_empty() => {
                    burst = 0;
                    self.finish_retry(done).await
                }
                () = sleep_until_due(due), if !wire_stream_ended && !fence_pending && self.retry.is_empty() => {
                    self.start_retry();
                    continue;
                }
            };
            if matches!(outcome, ForwardOutcome::ChannelClosed) {
                return;
            }
        }
    }

    async fn handle_stream_item(
        &mut self,
        message: Option<Result<MempoolChangeMessage, tonic::Status>>,
        certified: bool,
    ) -> StreamStep {
        match message {
            None => {
                record_mempool_stream_end(None);
                StreamStep::EndOfStream
            }
            Some(Ok(change)) => {
                let sender = self.wire_sender.clone();
                let outcome = tokio::select! {
                    () = sender.closed() => return StreamStep::Stop,
                    outcome = self.forward_wire_message(change, certified) => outcome,
                };
                match outcome {
                    ForwardOutcome::Continue => StreamStep::Continue,
                    ForwardOutcome::ChannelClosed => StreamStep::Stop,
                }
            }
            Some(Err(status)) => {
                record_mempool_stream_end(Some(status.code()));
                let _ = forward_error(
                    SourceError::MempoolStreamUnavailable {
                        reason: format!(
                            "indexer mempool_change stream ended: {}",
                            grpc_status_diagnostic(&status)
                        ),
                    },
                    &self.wire_sender,
                )
                .await;
                StreamStep::Stop
            }
        }
    }

    fn spawn_in_flight_hydration<Fut>(&mut self, transaction_id: TransactionId, task: Fut)
    where
        Fut: std::future::Future<Output = InFlightHydrationKind> + Send + 'static,
    {
        let sequence = self.allocate_sequence();
        self.in_flight_sequence.insert(transaction_id, sequence);
        self.in_flight.spawn(async move {
            InFlightHydration {
                sequence,
                transaction_id,
                kind: task.await,
            }
        });
    }

    async fn finish_in_flight(
        &mut self,
        done: Result<InFlightHydration, tokio::task::JoinError>,
    ) -> ForwardOutcome {
        let Ok(completed) = done else {
            return forward_error(
                SourceError::MempoolStreamUnavailable {
                    reason: "mempool hydration task stopped".to_owned(),
                },
                &self.wire_sender,
            )
            .await;
        };
        if self.in_flight_sequence.get(&completed.transaction_id) != Some(&completed.sequence) {
            return ForwardOutcome::Continue;
        }
        self.in_flight_sequence.remove(&completed.transaction_id);
        match completed.kind {
            InFlightHydrationKind::UncertifiedAdded(outcome)
            | InFlightHydrationKind::Mined(outcome) => match outcome {
                Ok(source_event) => forward_event(source_event, &self.wire_sender).await,
                Err(source_error) => forward_error(source_error, &self.wire_sender).await,
            },
            InFlightHydrationKind::CertifiedAdded { announced, fetched } => {
                self.forward_hydration(completed.transaction_id, announced, fetched)
                    .await
            }
        }
    }

    fn start_retry(&mut self) {
        let Some((&id, pending)) = self
            .pending
            .iter()
            .min_by_key(|(id, entry)| (entry.due, **id))
        else {
            return;
        };
        let announced = pending.announced;
        let rpc = self.hydration_json_rpc.clone();
        self.retrying = Some(id);
        self.retry.spawn(async move {
            increment_streaming_hydration_retry();
            fetch_added_event(&rpc, id, announced.auth_digest, announced.observed_at).await
        });
    }

    async fn finish_retry(
        &mut self,
        done: Result<Hydration, tokio::task::JoinError>,
    ) -> ForwardOutcome {
        let Some(id) = self.retrying.take() else {
            return ForwardOutcome::Continue;
        };
        let Some(pending) = self.pending.remove(&id) else {
            return ForwardOutcome::Continue;
        };
        let outcome = done.unwrap_or_else(|_| {
            Err(SourceError::MempoolStreamUnavailable {
                reason: "mempool hydration retry task stopped".to_owned(),
            })
        });
        self.forward_hydration(id, pending.announced, outcome).await
    }

    async fn forward_wire_message(
        &mut self,
        wire_message: MempoolChangeMessage,
        certified: bool,
    ) -> ForwardOutcome {
        let observed_at = UnixTimestampMillis::now();
        let transaction_id = match decode_transaction_id(&wire_message.tx_hash) {
            Ok(transaction_id) => transaction_id,
            Err(decode_error) => return forward_error(decode_error, &self.wire_sender).await,
        };
        let auth_digest = match decode_auth_digest(&wire_message.auth_digest) {
            Ok(auth_digest) => auth_digest,
            Err(decode_error) => return forward_error(decode_error, &self.wire_sender).await,
        };
        // A later change for the transaction supersedes its pending retry or
        // in-flight hydration: the stream either withdrew it or announced it
        // again.
        self.pending.remove(&transaction_id);
        if self.retrying == Some(transaction_id) {
            self.retrying = None;
            self.retry.abort_all();
        }
        self.in_flight_sequence.remove(&transaction_id);

        match ChangeType::try_from(wire_message.change_type) {
            Ok(ChangeType::Added) if !certified => {
                let rpc = self.hydration_json_rpc.clone();
                self.spawn_in_flight_hydration(transaction_id, async move {
                    let outcome =
                        build_added_event(&rpc, transaction_id, auth_digest, observed_at).await;
                    InFlightHydrationKind::UncertifiedAdded(outcome)
                });
                ForwardOutcome::Continue
            }
            Ok(ChangeType::Added) => {
                let rpc = self.hydration_json_rpc.clone();
                let announced = AnnouncedTransaction {
                    auth_digest,
                    observed_at,
                    retries: 0,
                };
                self.spawn_in_flight_hydration(transaction_id, async move {
                    let fetched =
                        fetch_added_event(&rpc, transaction_id, auth_digest, observed_at).await;
                    InFlightHydrationKind::CertifiedAdded { announced, fetched }
                });
                ForwardOutcome::Continue
            }
            Ok(ChangeType::Invalidated) => {
                forward_event(
                    MempoolSourceEvent::Invalidated {
                        transaction_id,
                        reason: MempoolEvictionReason::Unknown,
                    },
                    &self.wire_sender,
                )
                .await
            }
            Ok(ChangeType::Mined) => {
                let rpc = self.hydration_json_rpc.clone();
                self.spawn_in_flight_hydration(transaction_id, async move {
                    InFlightHydrationKind::Mined(build_mined_event(&rpc, transaction_id).await)
                });
                ForwardOutcome::Continue
            }
            Err(_) => forward_error(
                SourceError::SourceProtocolMismatch {
                    reason: "Zebra indexer mempool_change wire reported unrecognized ChangeType",
                },
                &self.wire_sender,
            )
            .await,
        }
    }

    async fn forward_hydration(
        &mut self,
        transaction_id: TransactionId,
        announced: AnnouncedTransaction,
        fetched: Hydration,
    ) -> ForwardOutcome {
        match fetched {
            Ok(Some(source_event)) => forward_event(source_event, &self.wire_sender).await,
            Ok(None) => {
                if announced.retries < self.retry_policy.max_retries
                    && self.pending.len() < self.retry_policy.max_pending
                {
                    let retries = announced.retries.saturating_add(1);
                    self.pending.insert(
                        transaction_id,
                        PendingHydration {
                            announced: AnnouncedTransaction {
                                retries,
                                ..announced
                            },
                            due: Instant::now() + self.retry_policy.backoff(retries),
                        },
                    );
                    return ForwardOutcome::Continue;
                }
                increment_streaming_hydration_failure(MempoolHydrationFailureReason::NotFound);
                forward_error(hydration_not_found(transaction_id), &self.wire_sender).await
            }
            Err(hydration_error) => forward_error(hydration_error, &self.wire_sender).await,
        }
    }
}

async fn sleep_until_due(due: Option<Instant>) {
    match due {
        Some(due) => tokio::time::sleep_until(due).await,
        None => std::future::pending().await,
    }
}

/// An `ADDED` notification still waiting for its bytes.
#[derive(Clone, Copy, Debug)]
struct AnnouncedTransaction {
    auth_digest: Option<AuthDigest>,
    observed_at: UnixTimestampMillis,
    /// Retries already scheduled for this announcement.
    retries: u32,
}

#[derive(Debug)]
struct PendingHydration {
    announced: AnnouncedTransaction,
    due: Instant,
}

fn spawn_certified_event_aggregator(
    snapshot_json_rpc: ZebraJsonRpcSource,
    admission_limits: MempoolSourceAdmissionLimits,
    mut chain_tip_stream: crate::ChainTipNotificationStream,
    (mut wire_receiver, finish_prefix): (WireEvents, oneshot::Sender<PrefixBoundary>),
    event_sender: mpsc::Sender<Result<MempoolSourceEvent, SourceError>>,
) {
    tokio::spawn(async move {
        let (source_tip, mut admission) =
            match resnapshot_current_mempool(snapshot_json_rpc, admission_limits, &event_sender)
                .await
            {
                Ok(ResnapshotOutcome::Complete {
                    source_tip,
                    admission,
                }) => (source_tip, admission),
                Ok(ResnapshotOutcome::SourceTipChanged {
                    generation_source_tip,
                    observed_source_tip,
                }) => {
                    let _ = forward_source_tip_changed(
                        generation_source_tip,
                        observed_source_tip,
                        &event_sender,
                    )
                    .await;
                    return;
                }
                Err(source_error) => {
                    let _ = forward_error(source_error, &event_sender).await;
                    return;
                }
            };
        let (certify, certified) = oneshot::channel();
        let _ = finish_prefix.send(PrefixBoundary {
            source_tip,
            certified,
        });
        if matches!(
            flush_certification_prefix(
                source_tip,
                &mut admission,
                &mut chain_tip_stream,
                &mut wire_receiver,
                &event_sender,
            )
            .await,
            GenerationOutcome::Ended
        ) {
            return;
        }
        if matches!(
            publish_certified_snapshot_marker(source_tip, &mut chain_tip_stream, &event_sender,)
                .await,
            GenerationOutcome::Ended
        ) {
            return;
        }
        let _ = certify.send(());
        forward_certified_generation(
            source_tip,
            &mut admission,
            &mut chain_tip_stream,
            &mut wire_receiver,
            &event_sender,
        )
        .await;
    });
}

async fn flush_certification_prefix(
    source_tip: BlockId,
    admission: &mut MempoolSourceAdmission,
    chain_tip_stream: &mut crate::ChainTipNotificationStream,
    wire_receiver: &mut mpsc::Receiver<Result<MempoolSourceEvent, SourceError>>,
    event_sender: &mpsc::Sender<Result<MempoolSourceEvent, SourceError>>,
) -> GenerationOutcome {
    loop {
        let event = tokio::select! {
            biased;
            () = event_sender.closed() => return GenerationOutcome::Ended,
            notification = chain_tip_stream.next() => {
                let coherence = notification.ok_or_else(|| SourceError::MempoolStreamUnavailable {
                    reason: "indexer chain-tip monitor ended before the mempool generation was certified".to_owned(),
                }).and_then(|tip| coherent_tip_notification(source_tip, tip));
                match coherence {
                    Ok(TipCoherence::Stable) => continue,
                    Ok(TipCoherence::Changed { observed_source_tip }) => {
                        let _ = forward_source_tip_changed(source_tip, observed_source_tip, event_sender).await;
                    }
                    Err(error) => {
                        let _ = forward_error(error, event_sender).await;
                    }
                }
                return GenerationOutcome::Ended;
            }
            event = wire_receiver.recv() => event,
        };
        match event {
            Some(Ok(MempoolSourceEvent::InitialSnapshotComplete { .. })) => {
                return GenerationOutcome::Continue;
            }
            Some(Err(error)) => {
                let _ = forward_error(error, event_sender).await;
                return GenerationOutcome::Ended;
            }
            Some(wire_event) => {
                if matches!(
                    forward_admitted_result(wire_event, admission, event_sender).await,
                    ForwardOutcome::ChannelClosed
                ) {
                    return GenerationOutcome::Ended;
                }
            }
            None => {
                let _ = forward_error(
                    SourceError::MempoolStreamUnavailable {
                        reason: "indexer mempool-change stream ended before the generation was certified".to_owned(),
                    },
                    event_sender,
                )
                .await;
                return GenerationOutcome::Ended;
            }
        }
    }
}

async fn publish_certified_snapshot_marker(
    source_tip: BlockId,
    chain_tip_stream: &mut crate::ChainTipNotificationStream,
    event_sender: &mpsc::Sender<Result<MempoolSourceEvent, SourceError>>,
) -> GenerationOutcome {
    let Ok(marker_permit) = event_sender.reserve().await else {
        return GenerationOutcome::Ended;
    };
    match validate_pending_tip_notifications(source_tip, chain_tip_stream) {
        Ok(TipCoherence::Stable) => {}
        Ok(TipCoherence::Changed {
            observed_source_tip,
        }) => {
            marker_permit.send(Ok(MempoolSourceEvent::SourceTipChanged {
                generation_source_tip: source_tip,
                observed_source_tip,
            }));
            return GenerationOutcome::Ended;
        }
        Err(source_error) => {
            drop(marker_permit);
            let _ = forward_error(source_error, event_sender).await;
            return GenerationOutcome::Ended;
        }
    }
    marker_permit.send(Ok(MempoolSourceEvent::InitialSnapshotComplete {
        source_tip,
    }));
    GenerationOutcome::Continue
}

fn validate_pending_tip_notifications(
    source_tip: BlockId,
    chain_tip_stream: &mut crate::ChainTipNotificationStream,
) -> Result<TipCoherence, SourceError> {
    loop {
        match chain_tip_stream.next().now_or_never() {
            None => return Ok(TipCoherence::Stable),
            Some(Some(chain_tip_result)) => {
                match coherent_tip_notification(source_tip, chain_tip_result)? {
                    TipCoherence::Stable => {}
                    changed @ TipCoherence::Changed { .. } => return Ok(changed),
                }
            }
            Some(None) => {
                return Err(SourceError::MempoolStreamUnavailable {
                    reason: "indexer chain-tip monitor ended before the mempool generation was certified".to_owned(),
                });
            }
        }
    }
}

async fn forward_certified_generation(
    source_tip: BlockId,
    admission: &mut MempoolSourceAdmission,
    chain_tip_stream: &mut crate::ChainTipNotificationStream,
    wire_receiver: &mut mpsc::Receiver<Result<MempoolSourceEvent, SourceError>>,
    event_sender: &mpsc::Sender<Result<MempoolSourceEvent, SourceError>>,
) {
    loop {
        tokio::select! {
            // The two Zebra broadcasts have no shared sequence. If both are
            // queued, withdraw before forwarding a delta. A delta that arrives
            // before its tip notification remains an upstream ordering limit;
            // owner reads still fail closed when the canonical tip advances.
            biased;
            () = event_sender.closed() => return,
            chain_tip_result = chain_tip_stream.next() => {
                match chain_tip_result {
                    Some(chain_tip_result) => match coherent_tip_notification(
                        source_tip,
                        chain_tip_result,
                    ) {
                        Ok(TipCoherence::Stable) => continue,
                        Ok(TipCoherence::Changed { observed_source_tip }) => {
                            let _ = forward_source_tip_changed(
                                source_tip,
                                observed_source_tip,
                                event_sender,
                            ).await;
                        }
                        Err(source_error) => {
                            let _ = forward_error(source_error, event_sender).await;
                        }
                    },
                    None => {
                        let _ = forward_error(
                            SourceError::MempoolStreamUnavailable {
                                reason: "indexer chain-tip monitor ended while serving a certified mempool generation".to_owned(),
                            },
                            event_sender,
                        ).await;
                    }
                }
                return;
            }
            wire_event = wire_receiver.recv() => {
                let Some(wire_event) = wire_event else {
                    let _ = forward_error(
                        SourceError::MempoolStreamUnavailable {
                            reason: "indexer mempool-change stream ended while serving a certified mempool generation".to_owned(),
                        },
                        event_sender,
                    ).await;
                    return;
                };
                if matches!(
                    forward_admitted_result(wire_event, admission, event_sender).await,
                    ForwardOutcome::ChannelClosed
                ) {
                    return;
                }
            }
        }
    }
}

fn coherent_tip_notification(
    generation_source_tip: BlockId,
    chain_tip_result: Result<ChainTipNotification, SourceError>,
) -> Result<TipCoherence, SourceError> {
    let notification =
        chain_tip_result.map_err(|source_error| SourceError::MempoolStreamUnavailable {
            reason: format!("indexer chain-tip monitor failed: {source_error}"),
        })?;
    if notification.tip_id == generation_source_tip {
        return Ok(TipCoherence::Stable);
    }
    Ok(TipCoherence::Changed {
        observed_source_tip: notification.tip_id,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TipCoherence {
    Stable,
    Changed { observed_source_tip: BlockId },
}

/// Emits a synthetic `Added` event for every transaction already sitting in
/// the upstream mempool at (re)connect time.
///
/// `mempool_change` only reports transitions from the moment it opens, so
/// without this pass a subscriber that (re)connects mid-stream would never
/// observe transactions that arrived before that point. Runs concurrently
/// with the wire-stream drain rather than before it, so its
/// `getrawtransaction` round trips never delay live delta delivery.
async fn resnapshot_current_mempool(
    hydration_json_rpc: ZebraJsonRpcSource,
    admission_limits: MempoolSourceAdmissionLimits,
    event_sender: &mpsc::Sender<Result<MempoolSourceEvent, SourceError>>,
) -> Result<ResnapshotOutcome, SourceError> {
    let source_tip_before = hydration_json_rpc
        .read_wallet_tip_id(NodeCallLane::Shared)
        .await?;
    let observed_at = UnixTimestampMillis::now();
    let mut transaction_ids = hydration_json_rpc
        .fetch_raw_mempool_transaction_ids()
        .await?;
    transaction_ids.sort_unstable();
    transaction_ids.dedup();
    let mut admission = MempoolSourceAdmission::new(admission_limits);
    admission.validate_snapshot_transaction_count(transaction_ids.len())?;

    let mut source_events =
        futures_util::stream::iter(transaction_ids.into_iter().map(Ok::<_, SourceError>))
            .map_ok(|transaction_id| {
                let hydration_json_rpc = &hydration_json_rpc;
                async move {
                    build_added_event(hydration_json_rpc, transaction_id, None, observed_at).await
                }
            })
            .try_buffer_unordered(MEMPOOL_RESNAPSHOT_HYDRATION_CONCURRENCY);
    loop {
        let source_event = match source_events.try_next().await {
            Ok(Some(source_event)) => source_event,
            Ok(None) => break,
            Err(source_error) => {
                if matches!(&source_error, SourceError::MempoolHydrationFailed { .. }) {
                    let observed_source_tip = hydration_json_rpc
                        .read_wallet_tip_id(NodeCallLane::Shared)
                        .await?;
                    if source_tip_before != observed_source_tip {
                        return Ok(ResnapshotOutcome::SourceTipChanged {
                            generation_source_tip: source_tip_before,
                            observed_source_tip,
                        });
                    }
                }
                return Err(source_error);
            }
        };
        admit_source_event(&mut admission, &source_event)?;
        if matches!(
            forward_event(source_event, event_sender).await,
            ForwardOutcome::ChannelClosed
        ) {
            return Err(SourceError::MempoolStreamUnavailable {
                reason: "mempool snapshot receiver closed".to_owned(),
            });
        }
    }
    let source_tip_after = hydration_json_rpc
        .read_wallet_tip_id(NodeCallLane::Shared)
        .await?;
    if source_tip_before != source_tip_after {
        return Ok(ResnapshotOutcome::SourceTipChanged {
            generation_source_tip: source_tip_before,
            observed_source_tip: source_tip_after,
        });
    }
    Ok(ResnapshotOutcome::Complete {
        source_tip: source_tip_after,
        admission,
    })
}

enum ResnapshotOutcome {
    Complete {
        source_tip: BlockId,
        admission: MempoolSourceAdmission,
    },
    SourceTipChanged {
        generation_source_tip: BlockId,
        observed_source_tip: BlockId,
    },
}

enum GenerationOutcome {
    Continue,
    Ended,
}

/// Whether the consumer is still listening to the source-event channel.
enum ForwardOutcome {
    Continue,
    ChannelClosed,
}

async fn forward_event(
    source_event: MempoolSourceEvent,
    event_sender: &mpsc::Sender<Result<MempoolSourceEvent, SourceError>>,
) -> ForwardOutcome {
    if event_sender.send(Ok(source_event)).await.is_err() {
        ForwardOutcome::ChannelClosed
    } else {
        ForwardOutcome::Continue
    }
}

async fn forward_error(
    source_error: SourceError,
    event_sender: &mpsc::Sender<Result<MempoolSourceEvent, SourceError>>,
) -> ForwardOutcome {
    if event_sender.send(Err(source_error)).await.is_err() {
        ForwardOutcome::ChannelClosed
    } else {
        ForwardOutcome::Continue
    }
}

async fn forward_source_tip_changed(
    generation_source_tip: BlockId,
    observed_source_tip: BlockId,
    event_sender: &mpsc::Sender<Result<MempoolSourceEvent, SourceError>>,
) -> ForwardOutcome {
    forward_event(
        MempoolSourceEvent::SourceTipChanged {
            generation_source_tip,
            observed_source_tip,
        },
        event_sender,
    )
    .await
}

async fn forward_admitted_result(
    source_result: Result<MempoolSourceEvent, SourceError>,
    admission: &mut MempoolSourceAdmission,
    event_sender: &mpsc::Sender<Result<MempoolSourceEvent, SourceError>>,
) -> ForwardOutcome {
    match source_result {
        Ok(source_event) => {
            if let Err(source_error) = admit_source_event(admission, &source_event) {
                let _ = forward_error(source_error, event_sender).await;
                return ForwardOutcome::ChannelClosed;
            }
            forward_event(source_event, event_sender).await
        }
        Err(source_error) => forward_error(source_error, event_sender).await,
    }
}

fn admit_source_event(
    admission: &mut MempoolSourceAdmission,
    source_event: &MempoolSourceEvent,
) -> Result<(), SourceError> {
    match source_event {
        MempoolSourceEvent::Added(entry) => admission.admit_added_entry(entry),
        MempoolSourceEvent::Invalidated { transaction_id, .. }
        | MempoolSourceEvent::Mined { transaction_id, .. } => {
            admission.remove_transaction(*transaction_id);
            Ok(())
        }
        MempoolSourceEvent::InitialSnapshotComplete { .. }
        | MempoolSourceEvent::SourceTipChanged { .. } => Ok(()),
    }
}

async fn build_mined_event(
    hydration_json_rpc: &ZebraJsonRpcSource,
    transaction_id: TransactionId,
) -> Result<MempoolSourceEvent, SourceError> {
    match hydration_json_rpc
        .fetch_upstream_transaction_lookup(transaction_id)
        .await?
    {
        UpstreamTransactionLookup::Mined {
            mined_height,
            block_hash,
        } => Ok(MempoolSourceEvent::Mined {
            transaction_id,
            mined_height,
            block_hash,
        }),
        UpstreamTransactionLookup::InMempool | UpstreamTransactionLookup::NotFound => {
            // Race window: streaming reported MINED but the follow-up
            // lookup observed a different state (e.g. fork or restoration
            // to mempool). Surface as Invalidated{Unknown} so downstream
            // does not over-report Mined heights.
            Ok(MempoolSourceEvent::Invalidated {
                transaction_id,
                reason: MempoolEvictionReason::Unknown,
            })
        }
    }
}

/// A resnapshot or prefix miss must reach the consumer before certification.
async fn build_added_event(
    hydration_json_rpc: &ZebraJsonRpcSource,
    transaction_id: TransactionId,
    auth_digest: Option<AuthDigest>,
    observed_at: UnixTimestampMillis,
) -> Result<MempoolSourceEvent, SourceError> {
    fetch_added_event(hydration_json_rpc, transaction_id, auth_digest, observed_at)
        .await?
        .ok_or_else(|| {
            increment_streaming_hydration_failure(MempoolHydrationFailureReason::NotFound);
            hydration_not_found(transaction_id)
        })
}

/// Fetches the bytes of `transaction_id` as an `Added` event, or `None` when
/// the node does not return the transaction. Counts an RPC failure.
async fn fetch_added_event(
    hydration_json_rpc: &ZebraJsonRpcSource,
    transaction_id: TransactionId,
    auth_digest: Option<AuthDigest>,
    observed_at: UnixTimestampMillis,
) -> Result<Option<MempoolSourceEvent>, SourceError> {
    match hydration_json_rpc
        .fetch_raw_transaction_bytes(transaction_id)
        .await
    {
        Ok(Some(raw_transaction_bytes)) => {
            Ok(Some(MempoolSourceEvent::Added(MempoolSourceEntry {
                transaction_id,
                auth_digest,
                raw_transaction_bytes,
                observed_at_unix_millis: observed_at,
            })))
        }
        Ok(None) => Ok(None),
        Err(hydration_error) => {
            increment_streaming_hydration_failure(MempoolHydrationFailureReason::RpcError);
            Err(hydration_error)
        }
    }
}

fn hydration_not_found(transaction_id: TransactionId) -> SourceError {
    SourceError::MempoolHydrationFailed {
        transaction_id,
        reason: "transaction disappeared from upstream node before hydration completed".to_owned(),
    }
}

/// Decodes a `MempoolChangeMessage.tx_hash` into a [`TransactionId`].
///
/// Zebra's indexer fills the field with `bytes_in_display_order`, so the
/// wire bytes carry RPC byte order and must be reversed into internal
/// order; a verbatim read yields a byte-reversed txid that fails every
/// follow-up `getrawtransaction` hydration lookup.
fn decode_transaction_id(wire_bytes: &[u8]) -> Result<TransactionId, SourceError> {
    zinder_core::wire::decode_rpc_transaction_id_bytes(wire_bytes).map_err(|_| {
        SourceError::InvalidTransactionIdLength {
            byte_count: wire_bytes.len(),
        }
    })
}

/// Decodes a `MempoolChangeMessage.auth_digest` into an [`AuthDigest`].
///
/// Same `bytes_in_display_order` wire contract as the txid field. Empty
/// bytes represent an omitted digest for pre-v5 transactions. Any
/// non-empty malformed value is a protocol error rather than absent metadata.
fn decode_auth_digest(wire_bytes: &[u8]) -> Result<Option<AuthDigest>, SourceError> {
    if wire_bytes.is_empty() {
        return Ok(None);
    }
    zinder_core::wire::decode_rpc_auth_digest_bytes(wire_bytes)
        .map(Some)
        .map_err(|_| SourceError::SourceProtocolMismatch {
            reason: "Zebra indexer mempool auth_digest was not exactly 32 bytes",
        })
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use super::*;

    #[test]
    fn certified_generation_accepts_only_its_source_tip() {
        let source_tip = BlockId::new(
            zinder_core::BlockHeight::new(7),
            zinder_core::BlockHash::from_bytes([7; 32]),
        );
        assert!(matches!(
            coherent_tip_notification(source_tip, Ok(ChainTipNotification { tip_id: source_tip })),
            Ok(TipCoherence::Stable)
        ));

        let next_tip = BlockId::new(
            zinder_core::BlockHeight::new(8),
            zinder_core::BlockHash::from_bytes([8; 32]),
        );
        assert!(matches!(
            coherent_tip_notification(source_tip, Ok(ChainTipNotification { tip_id: next_tip })),
            Ok(TipCoherence::Changed { observed_source_tip }) if observed_source_tip == next_tip
        ));
    }

    #[test]
    fn certified_generation_normalizes_chain_tip_monitor_failures() {
        let source_tip = BlockId::new(
            zinder_core::BlockHeight::new(7),
            zinder_core::BlockHash::from_bytes([7; 32]),
        );
        let outcome = coherent_tip_notification(
            source_tip,
            Err(SourceError::ChainTipStreamUnavailable {
                reason: "forced restart".to_owned(),
            }),
        );

        assert!(matches!(
            outcome,
            Err(SourceError::MempoolStreamUnavailable { .. })
        ));
    }

    #[tokio::test]
    async fn snapshot_marker_rechecks_tip_after_waiting_for_channel_capacity() -> eyre::Result<()> {
        let source_tip = BlockId::new(
            zinder_core::BlockHeight::new(7),
            zinder_core::BlockHash::from_bytes([7; 32]),
        );
        let next_tip = BlockId::new(
            zinder_core::BlockHeight::new(8),
            zinder_core::BlockHash::from_bytes([8; 32]),
        );
        let (tip_sender, tip_receiver) = mpsc::channel(1);
        let chain_tip_stream: crate::ChainTipNotificationStream =
            Box::pin(ReceiverStream::new(tip_receiver));
        let (event_sender, mut event_receiver) = mpsc::channel(1);
        event_sender
            .send(Err(SourceError::MempoolStreamUnavailable {
                reason: "test channel filler".to_owned(),
            }))
            .await?;
        let publish_task = tokio::spawn(async move {
            let mut chain_tip_stream = chain_tip_stream;
            publish_certified_snapshot_marker(source_tip, &mut chain_tip_stream, &event_sender)
                .await
        });

        tip_sender
            .send(Ok(ChainTipNotification { tip_id: next_tip }))
            .await?;
        let _channel_filler = event_receiver.recv().await;
        let outcome = publish_task.await?;

        assert!(matches!(outcome, GenerationOutcome::Ended));
        assert!(matches!(
            event_receiver.recv().await,
            Some(Ok(MempoolSourceEvent::SourceTipChanged {
                generation_source_tip,
                observed_source_tip,
            })) if generation_source_tip == source_tip && observed_source_tip == next_tip
        ));
        assert!(event_receiver.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn certification_prefix_prioritizes_a_queued_tip_change() -> eyre::Result<()> {
        let source_tip = BlockId::new(
            zinder_core::BlockHeight::new(7),
            zinder_core::BlockHash::from_bytes([7; 32]),
        );
        let next_tip = BlockId::new(
            zinder_core::BlockHeight::new(8),
            zinder_core::BlockHash::from_bytes([8; 32]),
        );
        let (tip_sender, tip_receiver) = mpsc::channel(1);
        let mut chain_tip_stream: crate::ChainTipNotificationStream =
            Box::pin(ReceiverStream::new(tip_receiver));
        let (wire_sender, mut wire_receiver) = mpsc::channel(1);
        let (event_sender, mut event_receiver) = mpsc::channel(1);
        let mut admission = MempoolSourceAdmission::new(MempoolSourceAdmissionLimits::default());
        tip_sender
            .send(Ok(ChainTipNotification { tip_id: next_tip }))
            .await?;
        wire_sender
            .send(Err(SourceError::MempoolStreamUnavailable {
                reason: "queued wire event must not outrun a queued tip change".to_owned(),
            }))
            .await?;

        let outcome = flush_certification_prefix(
            source_tip,
            &mut admission,
            &mut chain_tip_stream,
            &mut wire_receiver,
            &event_sender,
        )
        .await;

        assert!(matches!(outcome, GenerationOutcome::Ended));
        assert!(matches!(
            event_receiver.recv().await,
            Some(Ok(MempoolSourceEvent::SourceTipChanged {
                generation_source_tip,
                observed_source_tip,
            })) if generation_source_tip == source_tip && observed_source_tip == next_tip
        ));
        assert!(event_receiver.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn certified_generation_emits_tip_change_marker_and_ends() -> eyre::Result<()> {
        let source_tip = BlockId::new(
            zinder_core::BlockHeight::new(7),
            zinder_core::BlockHash::from_bytes([7; 32]),
        );
        let next_tip = BlockId::new(
            zinder_core::BlockHeight::new(8),
            zinder_core::BlockHash::from_bytes([8; 32]),
        );
        let (tip_sender, tip_receiver) = mpsc::channel(1);
        let chain_tip_stream: crate::ChainTipNotificationStream =
            Box::pin(ReceiverStream::new(tip_receiver));
        let (_wire_sender, wire_receiver) = mpsc::channel(1);
        let (event_sender, mut event_receiver) = mpsc::channel(1);
        let generation_task = tokio::spawn(async move {
            let mut admission =
                MempoolSourceAdmission::new(MempoolSourceAdmissionLimits::default());
            let mut chain_tip_stream = chain_tip_stream;
            let mut wire_receiver = wire_receiver;
            forward_certified_generation(
                source_tip,
                &mut admission,
                &mut chain_tip_stream,
                &mut wire_receiver,
                &event_sender,
            )
            .await;
        });

        tip_sender
            .send(Ok(ChainTipNotification { tip_id: next_tip }))
            .await?;

        assert!(matches!(
            event_receiver.recv().await,
            Some(Ok(MempoolSourceEvent::SourceTipChanged {
                generation_source_tip,
                observed_source_tip,
            })) if generation_source_tip == source_tip && observed_source_tip == next_tip
        ));
        generation_task.await?;
        assert!(event_receiver.recv().await.is_none());
        Ok(())
    }

    // Zebra's indexer fills `MempoolChangeMessage.tx_hash` and
    // `auth_digest` with `bytes_in_display_order` (RPC byte order); the
    // decoders must reverse into internal order or every hydration lookup
    // built from the txid targets a byte-reversed transaction.
    #[test]
    fn decode_transaction_id_reverses_display_order_wire_bytes() -> Result<(), SourceError> {
        let mut wire_bytes = [0u8; 32];
        for (index, slot) in wire_bytes.iter_mut().enumerate() {
            *slot = u8::try_from(index).unwrap_or_default();
        }
        let transaction_id = decode_transaction_id(&wire_bytes)?;
        let mut internal_bytes = wire_bytes;
        internal_bytes.reverse();
        assert_eq!(transaction_id.as_bytes(), internal_bytes);
        Ok(())
    }

    #[test]
    fn decode_transaction_id_matches_getrawmempool_display_hex_for_same_transaction()
    -> eyre::Result<()> {
        // The same txid arrives display-order-hex from `getrawmempool` and
        // display-order-bytes from the indexer stream; both must decode to
        // one internal-order id or stream hydration diverges from the
        // resnapshot path.
        let display_hex = "c3ca0ce69e0661792cbc65812eb351d0f5ba7238fdec2bb5dca3fc8ab7559436";
        let wire_bytes = hex::decode(display_hex)?;
        let from_stream = decode_transaction_id(&wire_bytes)?;
        let from_rpc = zinder_core::wire::decode_rpc_transaction_id_hex(display_hex)?;
        assert_eq!(from_stream, from_rpc);
        Ok(())
    }

    #[test]
    fn decode_transaction_id_rejects_short_payload() {
        let wire_bytes = [0x42u8; 16];
        let outcome = decode_transaction_id(&wire_bytes);
        assert!(matches!(
            outcome,
            Err(SourceError::InvalidTransactionIdLength { byte_count: 16 })
        ));
    }

    #[test]
    fn decode_auth_digest_returns_none_for_empty_bytes() {
        let auth_digest = decode_auth_digest(&[]);
        assert!(matches!(auth_digest, Ok(None)));
    }

    #[test]
    fn decode_auth_digest_reverses_display_order_wire_bytes() -> Result<(), &'static str> {
        let mut wire_bytes = [0u8; 32];
        for (index, slot) in wire_bytes.iter_mut().enumerate() {
            *slot = u8::try_from(index).unwrap_or_default();
        }
        let auth_digest = decode_auth_digest(&wire_bytes)
            .map_err(|_| "32 byte payload decodes")?
            .ok_or("32 byte payload is present")?;
        let mut internal_bytes = wire_bytes;
        internal_bytes.reverse();
        assert_eq!(auth_digest.as_bytes(), internal_bytes);
        Ok(())
    }

    #[test]
    fn decode_auth_digest_rejects_non_empty_invalid_length() {
        let wire_bytes = [0x55u8; 16];
        let auth_digest = decode_auth_digest(&wire_bytes);
        assert!(matches!(
            auth_digest,
            Err(SourceError::SourceProtocolMismatch { .. })
        ));
    }

    // Regression coverage for the resnapshot-on-connect gap: `mempool_change`
    // only reports transitions from the moment it opens, so without a
    // resnapshot pass a transaction already in the mempool at (re)connect
    // time was never observed (see the module doc's `# Reconnect contract`).
    #[tokio::test]
    async fn resnapshot_current_mempool_emits_added_for_preexisting_transaction() -> eyre::Result<()>
    {
        // All-same-byte txid sidesteps needing to know `getrawmempool`'s
        // display-order byte reversal: reversing `[0x11; 32]` is a no-op.
        let transaction_id = TransactionId::from_bytes([0x11; 32]);
        let txid_hex = "11".repeat(32);
        let source_tip_response = serde_json::json!({
            "height": 7,
            "hash": vec![0x07; 32],
        });
        let server = zinder_testkit::JsonRpcTestServer::start([
            zinder_testkit::method("getbestblockheightandhash").reply(
                zinder_testkit::RpcReply::result(source_tip_response.clone()),
            ),
            zinder_testkit::method("getrawmempool").reply(zinder_testkit::RpcReply::result(
                serde_json::json!([txid_hex]),
            )),
            zinder_testkit::method("getrawtransaction").reply(zinder_testkit::RpcReply::result(
                serde_json::json!("deadbeef"),
            )),
            zinder_testkit::method("getbestblockheightandhash")
                .reply(zinder_testkit::RpcReply::result(source_tip_response)),
        ])?;
        let hydration_json_rpc = ZebraJsonRpcSource::new(
            zinder_core::Network::ZcashRegtest,
            server.url(),
            crate::NodeAuth::None,
            Duration::from_secs(5),
        )?;

        let (event_sender, mut event_receiver) = mpsc::channel(8);
        let snapshot = resnapshot_current_mempool(
            hydration_json_rpc,
            MempoolSourceAdmissionLimits::default(),
            &event_sender,
        )
        .await?;
        drop(event_sender);

        let ResnapshotOutcome::Complete {
            source_tip,
            admission: _admission,
        } = snapshot
        else {
            return Err(eyre::eyre!(
                "stable source tip must complete the resnapshot"
            ));
        };

        assert_eq!(
            source_tip,
            zinder_core::BlockId::new(
                zinder_core::BlockHeight::new(7),
                zinder_core::BlockHash::from_bytes([0x07; 32]),
            )
        );

        let event = event_receiver
            .recv()
            .await
            .ok_or_else(|| eyre::eyre!("expected a resnapshot event"))??;
        let MempoolSourceEvent::Added(entry) = event else {
            return Err(eyre::eyre!("expected an Added event, got {event:?}"));
        };
        assert_eq!(entry.transaction_id, transaction_id);
        assert_eq!(
            entry.raw_transaction_bytes.as_slice(),
            [0xde, 0xad, 0xbe, 0xef]
        );
        assert!(
            event_receiver.recv().await.is_none(),
            "resnapshot must not emit more than one event per mempool entry"
        );
        Ok(())
    }

    #[tokio::test]
    async fn resnapshot_treats_unreadable_tip_fences_as_node_unavailable() -> eyre::Result<()> {
        use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

        for (start_fence_succeeds, hydration_reply) in [
            (false, RpcReply::result(serde_json::json!("deadbeef"))),
            (true, RpcReply::result(serde_json::json!("deadbeef"))),
            (true, RpcReply::error_with_code(-5, "transaction not found")),
        ] {
            let tip_method = method("getbestblockheightandhash");
            let start_tip = start_fence_succeeds.then(|| {
                method("getbestblockheightandhash").reply(RpcReply::result(serde_json::json!({
                    "height": 7,
                    "hash": vec![0x07; 32],
                })))
            });
            let server = JsonRpcTestServer::start(
                start_tip.into_iter().chain([
                    tip_method.reply(RpcReply::RawBody("<html>Maintenance</html>".to_owned())),
                    method("getrawmempool")
                        .reply(RpcReply::result(serde_json::json!(["11".repeat(32)]))),
                    method("getrawtransaction").reply(hydration_reply),
                ]),
            )?;
            let source = ZebraJsonRpcSource::new(
                zinder_core::Network::ZcashRegtest,
                server.url(),
                crate::NodeAuth::None,
                Duration::from_secs(5),
            )?;
            let (event_sender, _event_receiver) = mpsc::channel(4);

            let outcome = resnapshot_current_mempool(
                source,
                MempoolSourceAdmissionLimits::default(),
                &event_sender,
            )
            .await;
            assert!(matches!(outcome, Err(SourceError::NodeUnavailable { .. })));
            assert_eq!(
                server.requests_for("getbestblockheightandhash")?.len(),
                usize::from(start_fence_succeeds) + 1,
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn resnapshot_rejects_transaction_count_before_hydration() -> eyre::Result<()> {
        let server = zinder_testkit::JsonRpcTestServer::start([
            zinder_testkit::method("getbestblockheightandhash").reply(
                zinder_testkit::RpcReply::result(serde_json::json!({
                    "height": 7,
                    "hash": vec![0x07; 32],
                })),
            ),
            zinder_testkit::method("getrawmempool").reply(zinder_testkit::RpcReply::result(
                serde_json::json!(["11".repeat(32), "22".repeat(32)]),
            )),
        ])?;
        let hydration_json_rpc = ZebraJsonRpcSource::new(
            zinder_core::Network::ZcashRegtest,
            server.url(),
            crate::NodeAuth::None,
            Duration::from_secs(5),
        )?;
        let limits = MempoolSourceAdmissionLimits {
            max_transaction_count: std::num::NonZeroU32::MIN,
            max_total_raw_transaction_bytes: std::num::NonZeroU64::MIN.saturating_add(99),
        };
        let (event_sender, _event_receiver) = mpsc::channel(4);

        let outcome = resnapshot_current_mempool(hydration_json_rpc, limits, &event_sender).await;

        assert!(matches!(
            outcome,
            Err(SourceError::MempoolTransactionCountLimitExceeded {
                transaction_count: 2,
                max_transaction_count: 1,
            })
        ));
        assert!(server.requests_for("getrawtransaction")?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn resnapshot_rejects_cumulative_raw_transaction_bytes() -> eyre::Result<()> {
        let source_tip_response = serde_json::json!({
            "height": 7,
            "hash": vec![0x07; 32],
        });
        let server = zinder_testkit::JsonRpcTestServer::start([
            zinder_testkit::method("getbestblockheightandhash")
                .reply(zinder_testkit::RpcReply::result(source_tip_response)),
            zinder_testkit::method("getrawmempool").reply(zinder_testkit::RpcReply::result(
                serde_json::json!(["11".repeat(32), "22".repeat(32)]),
            )),
            zinder_testkit::method("getrawtransaction")
                .reply(zinder_testkit::RpcReply::result(serde_json::json!("dead"))),
            zinder_testkit::method("getrawtransaction")
                .reply(zinder_testkit::RpcReply::result(serde_json::json!("beef"))),
        ])?;
        let hydration_json_rpc = ZebraJsonRpcSource::new(
            zinder_core::Network::ZcashRegtest,
            server.url(),
            crate::NodeAuth::None,
            Duration::from_secs(5),
        )?;
        let limits = MempoolSourceAdmissionLimits {
            max_transaction_count: std::num::NonZeroU32::MIN.saturating_add(1),
            max_total_raw_transaction_bytes: std::num::NonZeroU64::MIN.saturating_add(2),
        };
        let (event_sender, mut event_receiver) = mpsc::channel(4);

        let outcome = resnapshot_current_mempool(hydration_json_rpc, limits, &event_sender).await;

        assert!(matches!(
            outcome,
            Err(SourceError::MempoolRawTransactionBytesLimitExceeded {
                total_raw_transaction_bytes: 4,
                max_total_raw_transaction_bytes: 3,
            })
        ));
        assert!(matches!(
            event_receiver.try_recv(),
            Ok(Ok(MempoolSourceEvent::Added(_)))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn resnapshot_ends_provisional_generation_when_the_source_tip_changes() -> eyre::Result<()>
    {
        let txid_hex = "11".repeat(32);
        let server = zinder_testkit::JsonRpcTestServer::start([
            zinder_testkit::method("getbestblockheightandhash").reply(
                zinder_testkit::RpcReply::result(serde_json::json!({
                    "height": 7,
                    "hash": vec![0x07; 32],
                })),
            ),
            zinder_testkit::method("getrawmempool").reply(zinder_testkit::RpcReply::result(
                serde_json::json!([txid_hex]),
            )),
            zinder_testkit::method("getrawtransaction").reply(zinder_testkit::RpcReply::result(
                serde_json::json!("deadbeef"),
            )),
            zinder_testkit::method("getbestblockheightandhash").reply(
                zinder_testkit::RpcReply::result(serde_json::json!({
                    "height": 8,
                    "hash": vec![0x08; 32],
                })),
            ),
        ])?;
        let hydration_json_rpc = ZebraJsonRpcSource::new(
            zinder_core::Network::ZcashRegtest,
            server.url(),
            crate::NodeAuth::None,
            Duration::from_secs(5),
        )?;
        let (event_sender, mut event_receiver) = mpsc::channel(8);

        let outcome = resnapshot_current_mempool(
            hydration_json_rpc,
            MempoolSourceAdmissionLimits::default(),
            &event_sender,
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(ResnapshotOutcome::SourceTipChanged {
                generation_source_tip,
                observed_source_tip,
            }) if generation_source_tip == BlockId::new(
                zinder_core::BlockHeight::new(7),
                zinder_core::BlockHash::from_bytes([0x07; 32]),
            ) && observed_source_tip == BlockId::new(
                zinder_core::BlockHeight::new(8),
                zinder_core::BlockHash::from_bytes([0x08; 32]),
            )
        ));
        assert!(matches!(
            event_receiver.try_recv(),
            Ok(Ok(MempoolSourceEvent::Added(_)))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn streaming_backend_emits_tip_change_after_provisional_hydration() -> eyre::Result<()> {
        let txid_hex = "11".repeat(32);
        let generation_source_tip = BlockId::new(
            zinder_core::BlockHeight::new(7),
            zinder_core::BlockHash::from_bytes([0x07; 32]),
        );
        let observed_source_tip = BlockId::new(
            zinder_core::BlockHeight::new(8),
            zinder_core::BlockHash::from_bytes([0x08; 32]),
        );
        let server = zinder_testkit::JsonRpcTestServer::start([
            zinder_testkit::method("getbestblockheightandhash").reply(
                zinder_testkit::RpcReply::result(serde_json::json!({
                    "height": 7,
                    "hash": vec![0x07; 32],
                })),
            ),
            zinder_testkit::method("getrawmempool").reply(zinder_testkit::RpcReply::result(
                serde_json::json!([txid_hex]),
            )),
            zinder_testkit::method("getrawtransaction").reply(zinder_testkit::RpcReply::result(
                serde_json::json!("deadbeef"),
            )),
            zinder_testkit::method("getbestblockheightandhash").reply(
                zinder_testkit::RpcReply::result(serde_json::json!({
                    "height": 8,
                    "hash": vec![0x08; 32],
                })),
            ),
        ])?;
        let hydration_json_rpc = ZebraJsonRpcSource::new(
            zinder_core::Network::ZcashRegtest,
            server.url(),
            crate::NodeAuth::None,
            Duration::from_secs(5),
        )?;
        let (_tip_sender, tip_receiver) = mpsc::channel(1);
        let chain_tip_stream: crate::ChainTipNotificationStream =
            Box::pin(ReceiverStream::new(tip_receiver));
        let (_wire_sender, wire_receiver) = mpsc::channel(1);
        let (event_sender, mut event_receiver) = mpsc::channel(4);

        spawn_certified_event_aggregator(
            hydration_json_rpc,
            MempoolSourceAdmissionLimits::default(),
            chain_tip_stream,
            (wire_receiver, oneshot::channel().0),
            event_sender,
        );

        assert!(matches!(
            event_receiver.recv().await,
            Some(Ok(MempoolSourceEvent::Added(_)))
        ));
        assert!(matches!(
            event_receiver.recv().await,
            Some(Ok(MempoolSourceEvent::SourceTipChanged {
                generation_source_tip: event_generation_tip,
                observed_source_tip: event_observed_tip,
            })) if event_generation_tip == generation_source_tip
                && event_observed_tip == observed_source_tip
        ));
        assert!(event_receiver.recv().await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn provisional_missing_hydration_is_tip_change_when_the_tip_moved() -> eyre::Result<()> {
        let server = zinder_testkit::JsonRpcTestServer::start([
            zinder_testkit::method("getbestblockheightandhash").reply(
                zinder_testkit::RpcReply::result(serde_json::json!({
                    "height": 7,
                    "hash": vec![0x07; 32],
                })),
            ),
            zinder_testkit::method("getrawmempool").reply(zinder_testkit::RpcReply::result(
                serde_json::json!(["11".repeat(32)]),
            )),
            zinder_testkit::method("getrawtransaction").reply(
                zinder_testkit::RpcReply::error_with_code(
                    -5,
                    "No such mempool or blockchain transaction",
                ),
            ),
            zinder_testkit::method("getbestblockheightandhash").reply(
                zinder_testkit::RpcReply::result(serde_json::json!({
                    "height": 8,
                    "hash": vec![0x08; 32],
                })),
            ),
        ])?;
        let hydration_json_rpc = ZebraJsonRpcSource::new(
            zinder_core::Network::ZcashRegtest,
            server.url(),
            crate::NodeAuth::None,
            Duration::from_secs(5),
        )?;
        let (event_sender, mut event_receiver) = mpsc::channel(1);

        let outcome = resnapshot_current_mempool(
            hydration_json_rpc,
            MempoolSourceAdmissionLimits::default(),
            &event_sender,
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(ResnapshotOutcome::SourceTipChanged {
                generation_source_tip,
                observed_source_tip,
            }) if generation_source_tip == BlockId::new(
                zinder_core::BlockHeight::new(7),
                zinder_core::BlockHash::from_bytes([0x07; 32]),
            ) && observed_source_tip == BlockId::new(
                zinder_core::BlockHeight::new(8),
                zinder_core::BlockHash::from_bytes([0x08; 32]),
            )
        ));
        assert!(event_receiver.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn provisional_missing_hydration_remains_an_error_at_the_same_tip() -> eyre::Result<()> {
        let source_tip_response = serde_json::json!({
            "height": 7,
            "hash": vec![0x07; 32],
        });
        let server = zinder_testkit::JsonRpcTestServer::start([
            zinder_testkit::method("getbestblockheightandhash").reply(
                zinder_testkit::RpcReply::result(source_tip_response.clone()),
            ),
            zinder_testkit::method("getrawmempool").reply(zinder_testkit::RpcReply::result(
                serde_json::json!(["11".repeat(32)]),
            )),
            zinder_testkit::method("getrawtransaction").reply(
                zinder_testkit::RpcReply::error_with_code(
                    -5,
                    "No such mempool or blockchain transaction",
                ),
            ),
            zinder_testkit::method("getbestblockheightandhash")
                .reply(zinder_testkit::RpcReply::result(source_tip_response)),
        ])?;
        let hydration_json_rpc = ZebraJsonRpcSource::new(
            zinder_core::Network::ZcashRegtest,
            server.url(),
            crate::NodeAuth::None,
            Duration::from_secs(5),
        )?;
        let (event_sender, mut event_receiver) = mpsc::channel(1);

        let outcome = resnapshot_current_mempool(
            hydration_json_rpc,
            MempoolSourceAdmissionLimits::default(),
            &event_sender,
        )
        .await;

        assert!(matches!(
            outcome,
            Err(SourceError::MempoolHydrationFailed { .. })
        ));
        assert!(event_receiver.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn resnapshot_hydration_obeys_event_channel_backpressure() -> eyre::Result<()> {
        const TRANSACTION_COUNT: usize = MEMPOOL_RESNAPSHOT_HYDRATION_CONCURRENCY * 4;
        let transaction_ids = (0..TRANSACTION_COUNT)
            .map(|index| format!("{:02x}", index.saturating_add(1)).repeat(32))
            .collect::<Vec<_>>();
        let source_tip_response = serde_json::json!({
            "height": 7,
            "hash": vec![0x07; 32],
        });
        let mut stubs = vec![
            zinder_testkit::method("getbestblockheightandhash").reply(
                zinder_testkit::RpcReply::result(source_tip_response.clone()),
            ),
            zinder_testkit::method("getrawmempool").reply(zinder_testkit::RpcReply::result(
                serde_json::json!(transaction_ids),
            )),
        ];
        stubs.extend((0..TRANSACTION_COUNT).map(|_| {
            zinder_testkit::method("getrawtransaction").reply(zinder_testkit::RpcReply::result(
                serde_json::json!("deadbeef"),
            ))
        }));
        stubs.push(
            zinder_testkit::method("getbestblockheightandhash")
                .reply(zinder_testkit::RpcReply::result(source_tip_response)),
        );
        let server = zinder_testkit::JsonRpcTestServer::start(stubs)?;
        let hydration_json_rpc = ZebraJsonRpcSource::new(
            zinder_core::Network::ZcashRegtest,
            server.url(),
            crate::NodeAuth::None,
            Duration::from_secs(5),
        )?;
        let (event_sender, _event_receiver) = mpsc::channel(1);
        let resnapshot_task = tokio::spawn(async move {
            resnapshot_current_mempool(
                hydration_json_rpc,
                MempoolSourceAdmissionLimits::default(),
                &event_sender,
            )
            .await
        });

        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if server
                    .requests_for("getrawtransaction")
                    .unwrap_or_default()
                    .len()
                    >= MEMPOOL_RESNAPSHOT_HYDRATION_CONCURRENCY
                {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await?;
        tokio::time::sleep(Duration::from_millis(25)).await;
        let hydrated_request_count = server.requests_for("getrawtransaction")?.len();
        resnapshot_task.abort();
        let _ = resnapshot_task.await;

        assert!(
            hydrated_request_count < TRANSACTION_COUNT,
            "a blocked consumer must stop resnapshot hydration before all raw transactions are retained"
        );
        Ok(())
    }

    /// Unit coverage for the streamed `ADDED` hydration retry.
    mod hydration_retry {
        use std::time::Duration;

        use tokio::sync::mpsc;
        use tokio_stream::wrappers::ReceiverStream;
        use zinder_core::TransactionId;
        use zinder_proto::external::zebra_indexer_rpc::{
            MempoolChangeMessage, mempool_change_message::ChangeType,
        };
        use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

        use super::super::{
            HydrationRetryPolicy, STREAMING_HYDRATION_RETRY_POLICY, spawn_wire_event_pump,
        };
        use crate::{MempoolSourceEvent, NodeAuth, SourceError, ZebraJsonRpcSource};

        const EVENT_DEADLINE: Duration = Duration::from_secs(10);

        type WireItem = Result<MempoolChangeMessage, tonic::Status>;
        type EventItem = Result<MempoolSourceEvent, SourceError>;

        fn fast_policy(initial_backoff: Duration) -> HydrationRetryPolicy {
            HydrationRetryPolicy {
                initial_backoff,
                ..STREAMING_HYDRATION_RETRY_POLICY
            }
        }

        fn change(change_type: ChangeType, byte: u8) -> MempoolChangeMessage {
            MempoolChangeMessage {
                change_type: i32::from(change_type),
                tx_hash: vec![byte; 32],
                auth_digest: Vec::new(),
            }
        }

        fn not_found() -> RpcReply {
            RpcReply::error_with_code(-5, "No such mempool or blockchain transaction")
        }

        fn hydration_source(server: &JsonRpcTestServer) -> eyre::Result<ZebraJsonRpcSource> {
            Ok(ZebraJsonRpcSource::new(
                zinder_core::Network::ZcashRegtest,
                server.url(),
                NodeAuth::None,
                Duration::from_secs(5),
            )?)
        }

        /// Starts a pump over a wire stream the test feeds. The returned
        /// sender keeps the wire stream open.
        fn start_pump(
            hydration_json_rpc: ZebraJsonRpcSource,
            retry_policy: HydrationRetryPolicy,
        ) -> (mpsc::Sender<WireItem>, mpsc::Receiver<EventItem>) {
            let (wire_sender, wire_receiver) = mpsc::channel(64);
            let (event_sender, event_receiver) = mpsc::channel(8);
            spawn_wire_event_pump(
                ReceiverStream::new(wire_receiver),
                hydration_json_rpc,
                retry_policy,
                event_sender,
                None,
            );
            (wire_sender, event_receiver)
        }

        async fn next_event(
            event_receiver: &mut mpsc::Receiver<EventItem>,
        ) -> eyre::Result<EventItem> {
            tokio::time::timeout(EVENT_DEADLINE, event_receiver.recv())
                .await?
                .ok_or_else(|| eyre::eyre!("the pump closed its event channel"))
        }

        async fn wait_for_requests(server: &JsonRpcTestServer, count: usize) -> eyre::Result<()> {
            tokio::time::timeout(EVENT_DEADLINE, async {
                while server
                    .requests_for("getrawtransaction")
                    .unwrap_or_default()
                    .len()
                    < count
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            Ok(())
        }

        fn counter_sample(rendered: &str, series: &str) -> Option<u64> {
            rendered.lines().find_map(|line| {
                line.strip_prefix(series)
                    .and_then(|sample| sample.trim().parse().ok())
            })
        }

        #[tokio::test]
        async fn stream_terminations_count_wire_status_and_eof_but_exclude_local_cancellation()
        -> eyre::Result<()> {
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let _local_recorder = metrics::set_default_local_recorder(&recorder);
            let server = JsonRpcTestServer::start([])?;
            let (wire, events) =
                start_pump(hydration_source(&server)?, STREAMING_HYDRATION_RETRY_POLICY);
            drop(events);
            tokio::time::timeout(EVENT_DEADLINE, wire.closed()).await?;
            assert!(
                !handle
                    .render()
                    .contains("zinder_mempool_stream_terminations_total")
            );

            for (status, label) in [
                (Some(tonic::Status::aborted("lost changes")), "aborted"),
                (
                    Some(tonic::Status::unavailable("lost changes")),
                    "unavailable",
                ),
                (
                    Some(tonic::Status::deadline_exceeded("stalled")),
                    "deadline_exceeded",
                ),
                (Some(tonic::Status::internal("unknown")), "other"),
                (None, "eof"),
            ] {
                let (wire, mut events) =
                    start_pump(hydration_source(&server)?, STREAMING_HYDRATION_RETRY_POLICY);
                if let Some(status) = status {
                    wire.send(Err(status)).await?;
                    assert!(matches!(
                        next_event(&mut events).await?,
                        Err(SourceError::MempoolStreamUnavailable { .. })
                    ));
                }
                drop(wire);
                assert!(
                    tokio::time::timeout(EVENT_DEADLINE, events.recv())
                        .await?
                        .is_none()
                );
                let series =
                    format!("zinder_mempool_stream_terminations_total{{status=\"{label}\"}}");
                assert_eq!(counter_sample(&handle.render(), &series), Some(1));
            }
            Ok(())
        }

        const RETRIES_SERIES: &str =
            "zinder_mempool_hydration_retries_total{backend=\"zebra_indexer_streaming\"}";
        const NOT_FOUND_SERIES: &str = "zinder_mempool_hydration_failures_total{backend=\"zebra_indexer_streaming\",reason=\"not_found\"}";

        #[tokio::test]
        async fn an_inflight_prefix_miss_precedes_certification() -> eyre::Result<()> {
            let server = JsonRpcTestServer::start([method("getrawtransaction")
                .reply(RpcReply::delayed(Duration::from_millis(100), not_found()))])?;
            let (wire, input) = mpsc::channel(8);
            let (output, mut events) = mpsc::channel(8);
            let (finish, boundary) = tokio::sync::oneshot::channel();
            spawn_wire_event_pump(
                ReceiverStream::new(input),
                hydration_source(&server)?,
                fast_policy(Duration::ZERO),
                output,
                Some(boundary),
            );
            wire.send(Ok(change(ChangeType::Added, 0x11))).await?;
            wait_for_requests(&server, 1).await?;
            let (_certify, certified) = tokio::sync::oneshot::channel();
            let source_tip = zinder_core::BlockId::new(
                zinder_core::BlockHeight::new(1),
                zinder_core::BlockHash::from_bytes([1; 32]),
            );
            finish
                .send(super::super::PrefixBoundary {
                    source_tip,
                    certified,
                })
                .map_err(|_| eyre::eyre!("pump ended before certification"))?;
            assert!(matches!(
                next_event(&mut events).await?,
                Err(SourceError::MempoolHydrationFailed { .. })
            ));
            assert_eq!(server.requests_for("getrawtransaction")?.len(), 1);
            Ok(())
        }

        #[tokio::test]
        async fn withdrawal_buffered_when_the_last_retry_is_due_wins() -> eyre::Result<()> {
            let server =
                JsonRpcTestServer::start(
                    [method("getrawtransaction").reply_with(|_| not_found())],
                )?;
            let policy = HydrationRetryPolicy {
                max_retries: 1,
                ..fast_policy(Duration::ZERO)
            };
            let (wire, mut events) = start_pump(hydration_source(&server)?, policy);
            wire.try_send(Ok(change(ChangeType::Added, 0x11)))?;
            for _ in 0..32 {
                wire.try_send(Ok(change(ChangeType::Invalidated, 0x22)))?;
            }
            wire.try_send(Ok(change(ChangeType::Invalidated, 0x11)))?;
            for _ in 0..32 {
                assert!(matches!(next_event(&mut events).await??,
                    MempoolSourceEvent::Invalidated {transaction_id,..} if transaction_id == TransactionId::from_bytes([0x22; 32])));
            }
            assert!(
                matches!(next_event(&mut events).await??, MempoolSourceEvent::Invalidated {transaction_id,..} if transaction_id == TransactionId::from_bytes([0x11; 32]))
            );
            wire.send(Ok(change(ChangeType::Invalidated, 0x33))).await?;
            assert!(matches!(next_event(&mut events).await??,
                MempoolSourceEvent::Invalidated {transaction_id,..} if transaction_id == TransactionId::from_bytes([0x33; 32])));
            assert!(events.try_recv().is_err());
            Ok(())
        }
        #[tokio::test]
        async fn withdrawal_and_receiver_shutdown_interrupt_an_outstanding_retry()
        -> eyre::Result<()> {
            for withdraw in [true, false] {
                let server = JsonRpcTestServer::start([
                    method("getrawtransaction").reply(not_found()),
                    method("getrawtransaction")
                        .reply(RpcReply::delayed(Duration::from_secs(3), not_found())),
                ])?;
                let (wire, mut events) =
                    start_pump(hydration_source(&server)?, fast_policy(Duration::ZERO));
                wire.send(Ok(change(ChangeType::Added, 0x11))).await?;
                wait_for_requests(&server, 2).await?;
                if withdraw {
                    wire.send(Ok(change(ChangeType::Invalidated, 0x11))).await?;
                    assert!(matches!(
                        tokio::time::timeout(Duration::from_secs(1), next_event(&mut events))
                            .await???,
                        MempoolSourceEvent::Invalidated { .. }
                    ));
                }
                drop(events);
                tokio::time::timeout(Duration::from_secs(1), wire.closed()).await?;
                assert_eq!(server.requests_for("getrawtransaction")?.len(), 2);
            }
            Ok(())
        }

        async fn certified_pump(
            retry: RpcReply,
        ) -> eyre::Result<(
            JsonRpcTestServer,
            mpsc::Sender<WireItem>,
            mpsc::Receiver<EventItem>,
        )> {
            let tip = serde_json::json!({"height": 7, "hash": vec![0x07; 32]});
            let server = JsonRpcTestServer::start([
                method("getbestblockheightandhash").reply(RpcReply::result(tip.clone())),
                method("getrawmempool").reply(RpcReply::result(serde_json::json!([]))),
                method("getbestblockheightandhash").reply(RpcReply::result(tip)),
                method("getrawtransaction").reply(not_found()),
                method("getrawtransaction").reply(retry),
            ])?;
            let (wire, input) = mpsc::channel(1);
            let (output, buffered) = mpsc::channel(1);
            let (finish, boundary) = tokio::sync::oneshot::channel();
            let (public, mut events) = mpsc::channel(1);
            let rpc = hydration_source(&server)?;
            spawn_wire_event_pump(
                ReceiverStream::new(input),
                rpc.clone(),
                fast_policy(Duration::ZERO),
                output,
                Some(boundary),
            );
            super::super::spawn_certified_event_aggregator(
                rpc,
                crate::MempoolSourceAdmissionLimits::default(),
                Box::pin(futures_util::stream::pending()),
                (buffered, finish),
                public,
            );
            assert!(matches!(
                next_event(&mut events).await??,
                MempoolSourceEvent::InitialSnapshotComplete { .. }
            ));
            Ok((server, wire, events))
        }

        #[tokio::test]
        async fn the_pump_enables_retries_only_after_the_public_snapshot_marker() -> eyre::Result<()>
        {
            let (server, wire, mut events) =
                certified_pump(RpcReply::result(serde_json::json!("deadbeef"))).await?;
            wire.send(Ok(change(ChangeType::Added, 0x11))).await?;
            assert!(matches!(
                next_event(&mut events).await??,
                MempoolSourceEvent::Added(_)
            ));
            assert_eq!(server.requests_for("getrawtransaction")?.len(), 2);
            Ok(())
        }

        #[tokio::test]
        async fn dropping_the_public_stream_stops_an_outstanding_retry() -> eyre::Result<()> {
            let (server, wire, events) =
                certified_pump(RpcReply::delayed(Duration::from_secs(3), not_found())).await?;
            wire.send(Ok(change(ChangeType::Added, 0x11))).await?;
            wait_for_requests(&server, 2).await?;
            drop(events);
            tokio::time::timeout(Duration::from_secs(1), wire.closed()).await?;
            assert_eq!(server.requests_for("getrawtransaction")?.len(), 2);
            Ok(())
        }

        #[tokio::test]
        async fn a_tip_change_interrupts_a_stalled_prefix_lookup() -> eyre::Result<()> {
            use super::super::{
                ChainTipNotification, MempoolSourceAdmission, MempoolSourceAdmissionLimits,
                flush_certification_prefix,
            };
            let server = JsonRpcTestServer::start([method("getrawtransaction")
                .reply(RpcReply::delayed(Duration::from_secs(3), not_found()))])?;
            let (wire, input) = mpsc::channel(1);
            let (output, mut buffered) = mpsc::channel(1);
            let (_finish, boundary) = tokio::sync::oneshot::channel();
            let (public, mut events) = mpsc::channel(1);
            let (tips, changes) = mpsc::channel(1);
            let mut stream: crate::ChainTipNotificationStream =
                Box::pin(ReceiverStream::new(changes));
            spawn_wire_event_pump(
                ReceiverStream::new(input),
                hydration_source(&server)?,
                fast_policy(Duration::ZERO),
                output,
                Some(boundary),
            );
            wire.send(Ok(change(ChangeType::Added, 0x11))).await?;
            wait_for_requests(&server, 1).await?;
            let tip = |n| {
                zinder_core::BlockId::new(
                    zinder_core::BlockHeight::new(u32::from(n)),
                    zinder_core::BlockHash::from_bytes([n; 32]),
                )
            };
            let mut admission =
                MempoolSourceAdmission::new(MempoolSourceAdmissionLimits::default());
            {
                let mut flush = std::pin::pin!(flush_certification_prefix(
                    tip(7),
                    &mut admission,
                    &mut stream,
                    &mut buffered,
                    &public
                ));
                assert!(futures_util::poll!(&mut flush).is_pending());
                tips.send(Ok(ChainTipNotification { tip_id: tip(8) }))
                    .await?;
                tokio::time::timeout(Duration::from_secs(1), flush).await?;
            }
            drop(buffered);
            tokio::time::timeout(Duration::from_secs(1), wire.closed()).await?;
            assert!(matches!(next_event(&mut events).await??,
                MempoolSourceEvent::SourceTipChanged { observed_source_tip, .. } if observed_source_tip == tip(8)));
            Ok(())
        }

        #[test]
        fn default_policy_retries_for_about_two_seconds() {
            let policy = STREAMING_HYDRATION_RETRY_POLICY;
            let delays = (1..=policy.max_retries)
                .map(|retry| policy.backoff(retry))
                .collect::<Vec<_>>();
            assert_eq!(
                delays,
                [125, 250, 500, 1000].map(Duration::from_millis).to_vec()
            );
            let total = delays.iter().sum::<Duration>();
            assert!(total < Duration::from_secs(2), "{total:?}");
        }

        // Regression: the node announced a transaction on the indexer stream
        // before `getrawtransaction` returned it. The first `not_found`
        // ended the hydration, so the transaction never reached the index.
        #[tokio::test]
        async fn streamed_added_is_visible_after_a_transient_not_found() -> eyre::Result<()> {
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let recorded_metrics = recorder.handle();
            let _local_recorder = metrics::set_default_local_recorder(&recorder);
            let server = JsonRpcTestServer::start([
                method("getrawtransaction").reply(not_found()),
                method("getrawtransaction").reply(not_found()),
                method("getrawtransaction").reply(RpcReply::result(serde_json::json!("deadbeef"))),
            ])?;
            let (wire_sender, mut event_receiver) = start_pump(
                hydration_source(&server)?,
                fast_policy(Duration::from_millis(5)),
            );

            wire_sender
                .send(Ok(change(ChangeType::Added, 0x11)))
                .await?;

            let event = next_event(&mut event_receiver).await??;
            let MempoolSourceEvent::Added(entry) = event else {
                return Err(eyre::eyre!("expected an Added event, got {event:?}"));
            };
            assert_eq!(entry.transaction_id, TransactionId::from_bytes([0x11; 32]));
            assert_eq!(
                entry.raw_transaction_bytes.as_slice(),
                [0xde, 0xad, 0xbe, 0xef]
            );
            assert_eq!(server.requests_for("getrawtransaction")?.len(), 3);
            let rendered = recorded_metrics.render();
            assert_eq!(
                counter_sample(&rendered, RETRIES_SERIES),
                Some(2),
                "{rendered}"
            );
            assert_eq!(
                counter_sample(&rendered, NOT_FOUND_SERIES),
                None,
                "{rendered}"
            );
            Ok(())
        }

        #[tokio::test]
        async fn streamed_added_fails_once_after_bounded_retries() -> eyre::Result<()> {
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let recorded_metrics = recorder.handle();
            let _local_recorder = metrics::set_default_local_recorder(&recorder);
            let server =
                JsonRpcTestServer::start(
                    [method("getrawtransaction").reply_with(|_| not_found())],
                )?;
            let policy = fast_policy(Duration::from_millis(2));
            let (wire_sender, mut event_receiver) = start_pump(hydration_source(&server)?, policy);

            wire_sender
                .send(Ok(change(ChangeType::Added, 0x11)))
                .await?;

            let event = next_event(&mut event_receiver).await?;
            assert!(
                matches!(
                    &event,
                    Err(SourceError::MempoolHydrationFailed { transaction_id, .. })
                        if *transaction_id == TransactionId::from_bytes([0x11; 32])
                ),
                "{event:?}"
            );
            let attempts = usize::try_from(policy.max_retries)?.saturating_add(1);
            assert_eq!(server.requests_for("getrawtransaction")?.len(), attempts);
            let rendered = recorded_metrics.render();
            assert_eq!(
                counter_sample(&rendered, RETRIES_SERIES),
                Some(u64::from(policy.max_retries)),
                "{rendered}"
            );
            assert_eq!(
                counter_sample(&rendered, NOT_FOUND_SERIES),
                Some(1),
                "{rendered}"
            );
            Ok(())
        }

        #[tokio::test]
        async fn a_later_change_withdraws_the_pending_retry() -> eyre::Result<()> {
            let server =
                JsonRpcTestServer::start(
                    [method("getrawtransaction").reply_with(|_| not_found())],
                )?;
            let backoff = Duration::from_millis(100);
            let (wire_sender, mut event_receiver) =
                start_pump(hydration_source(&server)?, fast_policy(backoff));

            wire_sender
                .send(Ok(change(ChangeType::Added, 0x11)))
                .await?;
            wait_for_requests(&server, 1).await?;
            wire_sender
                .send(Ok(change(ChangeType::Invalidated, 0x11)))
                .await?;

            let event = next_event(&mut event_receiver).await??;
            assert!(
                matches!(
                    event,
                    MempoolSourceEvent::Invalidated { transaction_id, .. }
                        if transaction_id == TransactionId::from_bytes([0x11; 32])
                ),
                "{event:?}"
            );
            tokio::time::sleep(backoff.saturating_mul(4)).await;
            assert!(event_receiver.try_recv().is_err());
            assert_eq!(server.requests_for("getrawtransaction")?.len(), 1);
            Ok(())
        }

        #[tokio::test]
        async fn a_retry_does_not_hold_back_other_transactions() -> eyre::Result<()> {
            let server = JsonRpcTestServer::start([
                method("getrawtransaction").reply(not_found()),
                method("getrawtransaction").reply(RpcReply::result(serde_json::json!("beef"))),
                method("getrawtransaction").reply(RpcReply::result(serde_json::json!("dead"))),
            ])?;
            let (wire_sender, mut event_receiver) = start_pump(
                hydration_source(&server)?,
                fast_policy(Duration::from_millis(200)),
            );

            wire_sender
                .send(Ok(change(ChangeType::Added, 0x11)))
                .await?;
            wait_for_requests(&server, 1).await?;
            wire_sender
                .send(Ok(change(ChangeType::Added, 0x22)))
                .await?;

            let mut visible = Vec::new();
            for _ in 0..2 {
                let event = next_event(&mut event_receiver).await??;
                let MempoolSourceEvent::Added(entry) = event else {
                    return Err(eyre::eyre!("expected an Added event, got {event:?}"));
                };
                visible.push(entry.transaction_id);
            }
            assert_eq!(
                visible,
                [
                    TransactionId::from_bytes([0x22; 32]),
                    TransactionId::from_bytes([0x11; 32]),
                ]
            );
            Ok(())
        }

        /// Answers `not_found` for every transaction except `0x22`, whose
        /// bytes arrive after `delay`.
        fn slow_second_transaction(
            delay: Duration,
        ) -> impl Fn(&serde_json::Value) -> RpcReply + Send + Sync + 'static {
            move |params| {
                if params.to_string().contains(&"22".repeat(32)) {
                    RpcReply::delayed(delay, RpcReply::result(serde_json::json!("beef")))
                } else {
                    not_found()
                }
            }
        }

        // Regression: while another hydration was in flight, the final retry
        // of A became due and an `INVALIDATED(A)` queued. The pump ran the
        // retry first, so A failed hydration and ended the generation
        // instead of being withdrawn.
        #[tokio::test]
        async fn a_queued_withdrawal_goes_before_a_due_final_retry() -> eyre::Result<()> {
            let server = JsonRpcTestServer::start([method("getrawtransaction")
                .reply_with(slow_second_transaction(Duration::from_secs(1)))])?;
            let policy = HydrationRetryPolicy {
                max_retries: 1,
                ..fast_policy(Duration::from_millis(300))
            };
            let (wire_sender, mut event_receiver) = start_pump(hydration_source(&server)?, policy);

            wire_sender
                .send(Ok(change(ChangeType::Added, 0x11)))
                .await?;
            wire_sender
                .send(Ok(change(ChangeType::Added, 0x22)))
                .await?;
            // A's retry becomes due while B's hydration is in flight.
            wait_for_requests(&server, 2).await?;
            wire_sender
                .send(Ok(change(ChangeType::Invalidated, 0x11)))
                .await?;

            // With concurrent hydration, `INVALIDATED(0x11)` drains immediately
            // without stalling behind `0x22`'s slow hydration and cancels
            // `0x11`'s pending retry before it can fire.
            let first = next_event(&mut event_receiver).await??;
            assert!(
                matches!(
                    first,
                    MempoolSourceEvent::Invalidated { transaction_id, .. }
                        if transaction_id == TransactionId::from_bytes([0x11; 32])
                ),
                "{first:?}"
            );
            let second = next_event(&mut event_receiver).await??;
            assert!(
                matches!(
                    &second,
                    MempoolSourceEvent::Added(entry)
                        if entry.transaction_id == TransactionId::from_bytes([0x22; 32])
                ),
                "{second:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(event_receiver.try_recv().is_err());
            assert_eq!(server.requests_for("getrawtransaction")?.len(), 2);
            Ok(())
        }

        #[tokio::test]
        async fn a_generation_end_stops_a_retry_waiting_for_the_node() -> eyre::Result<()> {
            let server = JsonRpcTestServer::start([
                method("getrawtransaction").reply(not_found()),
                method("getrawtransaction").reply(RpcReply::delayed(
                    Duration::from_secs(4),
                    RpcReply::result(serde_json::json!("beef")),
                )),
            ])?;
            let (wire_sender, event_receiver) = start_pump(
                hydration_source(&server)?,
                fast_policy(Duration::from_millis(5)),
            );

            wire_sender
                .send(Ok(change(ChangeType::Added, 0x11)))
                .await?;
            wait_for_requests(&server, 2).await?;
            drop(event_receiver);

            // The pump drops its wire stream when it stops.
            tokio::time::timeout(Duration::from_secs(1), wire_sender.closed())
                .await
                .map_err(|_| eyre::eyre!("the pump kept waiting for the retry"))?;
            Ok(())
        }

        #[tokio::test]
        async fn pending_retries_stop_when_the_generation_ends() -> eyre::Result<()> {
            let server =
                JsonRpcTestServer::start(
                    [method("getrawtransaction").reply_with(|_| not_found())],
                )?;
            let backoff = Duration::from_millis(100);
            let (wire_sender, event_receiver) =
                start_pump(hydration_source(&server)?, fast_policy(backoff));

            wire_sender
                .send(Ok(change(ChangeType::Added, 0x11)))
                .await?;
            wait_for_requests(&server, 1).await?;
            drop(event_receiver);

            tokio::time::sleep(backoff.saturating_mul(4)).await;
            assert_eq!(server.requests_for("getrawtransaction")?.len(), 1);
            Ok(())
        }
    }

    /// Streams that fail after the subscription is established, with a status
    /// a node or proxy filled with credentials.
    mod mid_stream_status {
        use std::{pin::Pin, time::Duration};

        use futures_util::{Stream, stream};
        use tokio::sync::mpsc;
        use tokio_stream::{StreamExt as _, wrappers::TcpListenerStream};
        use tonic::{Request, Response, Status, transport::Server};
        use zinder_proto::external::zebra_indexer_rpc::{
            BlockAndHash, BlockHashAndHeight, BlockRequest, Empty, MempoolChangeMessage,
            NonFinalizedStateChangeRequest,
            indexer_client::IndexerClient,
            indexer_server::{Indexer, IndexerServer},
        };

        use super::super::spawn_wire_event_pump;
        use crate::{
            NodeAuth, REDACTED_UNTRUSTED_TEXT, SourceError, ZebraIndexerChainTipSource,
            ZebraIndexerSourceTarget, ZebraJsonRpcSource,
        };

        const REFUSAL: &str = "proxy reset http://zebra:hunter2@node:8232 password=hunter3";

        type FailingStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

        fn failing_stream<T: Send + 'static>() -> FailingStream<T> {
            Box::pin(stream::iter([Err(Status::unavailable(REFUSAL))]))
        }

        struct FailingStreamIndexer;

        #[tonic::async_trait]
        impl Indexer for FailingStreamIndexer {
            type ChainTipChangeStream = FailingStream<BlockHashAndHeight>;
            type NonFinalizedStateChangeStream = FailingStream<BlockAndHash>;
            type MempoolChangeStream = FailingStream<MempoolChangeMessage>;

            async fn chain_tip_change(
                &self,
                _request: Request<Empty>,
            ) -> Result<Response<Self::ChainTipChangeStream>, Status> {
                Ok(Response::new(failing_stream()))
            }

            async fn non_finalized_state_change(
                &self,
                _request: Request<NonFinalizedStateChangeRequest>,
            ) -> Result<Response<Self::NonFinalizedStateChangeStream>, Status> {
                Ok(Response::new(failing_stream()))
            }

            async fn mempool_change(
                &self,
                _request: Request<Empty>,
            ) -> Result<Response<Self::MempoolChangeStream>, Status> {
                Ok(Response::new(failing_stream()))
            }

            async fn get_block(
                &self,
                _request: Request<BlockRequest>,
            ) -> Result<Response<BlockAndHash>, Status> {
                Err(Status::unimplemented("streams only"))
            }
        }

        async fn start_indexer() -> eyre::Result<String> {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            tokio::spawn(
                Server::builder()
                    .add_service(IndexerServer::new(FailingStreamIndexer))
                    .serve_with_incoming(TcpListenerStream::new(listener)),
            );
            Ok(format!("http://{address}"))
        }

        fn assert_redacted(reason: &str) {
            assert!(
                reason.contains("code: 'The service is currently unavailable'"),
                "{reason}"
            );
            assert!(reason.contains(REDACTED_UNTRUSTED_TEXT), "{reason}");
            assert!(!reason.contains("hunter"), "{reason}");
        }

        #[tokio::test]
        async fn a_mempool_stream_status_is_redacted() -> eyre::Result<()> {
            let endpoint = start_indexer().await?;
            let mut client = IndexerClient::connect(endpoint).await?;
            let wire_stream = client
                .mempool_change(Request::new(Empty {}))
                .await?
                .into_inner();
            let hydration_json_rpc = ZebraJsonRpcSource::new(
                zinder_core::Network::ZcashRegtest,
                "http://127.0.0.1:9".to_owned(),
                NodeAuth::None,
                Duration::from_secs(1),
            )?;
            let (wire_sender, mut wire_receiver) = mpsc::channel(1);

            spawn_wire_event_pump(
                wire_stream,
                hydration_json_rpc,
                super::super::STREAMING_HYDRATION_RETRY_POLICY,
                wire_sender,
                None,
            );

            let Some(Err(SourceError::MempoolStreamUnavailable { reason })) =
                wire_receiver.recv().await
            else {
                return Err(eyre::eyre!("the pump must forward the stream failure"));
            };
            assert!(reason.starts_with("indexer mempool_change stream ended: "));
            assert_redacted(&reason);
            Ok(())
        }

        #[tokio::test]
        async fn a_chain_tip_stream_status_is_redacted() -> eyre::Result<()> {
            let endpoint = start_indexer().await?;
            let mut notifications =
                ZebraIndexerChainTipSource::new(ZebraIndexerSourceTarget::new(endpoint))
                    .subscribe()
                    .await?;

            let Some(Err(SourceError::ChainTipStreamUnavailable { reason })) =
                notifications.next().await
            else {
                return Err(eyre::eyre!("the stream must report its failure"));
            };
            assert!(reason.starts_with("indexer chain_tip_change stream ended: "));
            assert_redacted(&reason);
            Ok(())
        }
    }
}
