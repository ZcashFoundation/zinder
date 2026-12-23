//! Counts wallet calls at the native gRPC boundary, including early refusals
//! and the terminal status of a streaming response, and logs each finished
//! call that the wallet RPC log sampling rate selects.

use std::{
    cell::RefCell,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};

use bytes::Bytes;
use futures_util::future::{BoxFuture, Either, TryFuture, TryFutureExt};
use http::{HeaderMap, Request, Response};
use http_body::{Body as _, Frame, SizeHint};
use tonic::{Code, Status, body::Body};
use tonic_types::StatusExt as _;
use tower::{Layer, Service};
use zinder_proto::{
    ZINDER_ERROR_DOMAIN,
    compat::lightwalletd,
    v1::{chain, ops::ErrorReason, wallet},
};

use crate::logging::{WalletRpcCompletion, log_wallet_rpc_completion, wallet_rpc_log_enabled};

use super::{
    ClientAddressSource, MessageBoundaries, RangeAdmissionPolicy,
    grpc_timeout::GrpcRequestDeadline,
    range_admission::{RangeAdmissions, RangePermit},
};

const REQUESTS: &str = "zinder_wallet_rpc_requests_total";
const READINESS_REFUSALS: &str = "zinder_wallet_rpc_readiness_refusals_total";
const DURATION: &str = "zinder_wallet_rpc_duration_seconds";
const IN_FLIGHT: &str = "zinder_wallet_rpc_in_flight";
const OPEN_STREAMS: &str = "zinder_wallet_rpc_open_streams";
pub(crate) const RANGE_BLOCKS: &str = "zinder_wallet_rpc_block_range_blocks";
pub(crate) const RANGE_DURATION: &str = "zinder_wallet_rpc_block_range_duration_seconds";

/// Records a wallet listener's method counts, concurrent calls, and stream
/// outcomes. Place it inside transport translation, before admission.
#[derive(Clone, Copy, Debug)]
pub enum WalletRpcMetricsLayer {
    /// The native `ChainIndex` and `WalletIndex` services, which share one
    /// listener.
    NativeIndex,
    /// Either serving mode of the lightwalletd `CompactTxStreamer` service.
    Lightwalletd,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RpcShape {
    Unary,
    Stream,
    Upload,
    BlockRange,
    CompactRangeWithHeader,
    /// A stream that delivers blocks for as long as it is open, so it holds
    /// a range admission without reporting range metrics.
    BlockFollow,
}

type MethodTable = &'static [(&'static str, RpcShape)];

const CHAIN_INDEX_METHODS: MethodTable = {
    use RpcShape::{BlockFollow, BlockRange, CompactRangeWithHeader, Stream, Unary};
    &[
        ("VisibleTipBlock", Unary),
        ("SettledTipBlock", Unary),
        ("BlockIdBySelector", Unary),
        ("BlockHeaderBySelector", Unary),
        ("HistoryProof", Unary),
        ("CompactBlockWitnesses", Unary),
        ("CompactBlock", Unary),
        ("CompactBlocksInRange", CompactRangeWithHeader),
        ("CompactNullifiersInRange", CompactRangeWithHeader),
        ("StandardFee", Unary),
        ("FullBlock", Unary),
        ("FullBlocksInRange", BlockRange),
        ("Transaction", Unary),
        ("TreeStateAtHeight", Unary),
        ("LatestTreeStateCheckpoint", Unary),
        ("SubtreeRoots", Unary),
        ("BroadcastTransaction", Unary),
        ("ChainEvents", Stream),
        ("ChainEventsResumePoint", Unary),
        ("FollowBlocks", BlockFollow),
        ("MempoolSnapshot", Unary),
        ("MempoolEvents", Stream),
        ("ChainValuePoolsAtTip", Unary),
        ("ServerInfo", Unary),
        ("NetworkUpgradeActivations", Unary),
    ]
};

const WALLET_INDEX_METHODS: MethodTable = {
    use RpcShape::{Stream, Unary};
    &[
        ("TransparentAddressUnspentOutputs", Stream),
        ("TransparentAddressBalances", Unary),
        ("TransparentAddressesUnspentOutputs", Stream),
        ("TransparentAddressTxIdsInRange", Stream),
        ("TransparentOutpointSpendStatus", Unary),
        ("TransparentAddressChainEvents", Stream),
    ]
};

const LIGHTWALLETD_METHODS: MethodTable = {
    use RpcShape::{BlockRange, Stream, Unary, Upload};
    &[
        ("GetLatestBlock", Unary),
        ("GetBlock", Unary),
        ("GetBlockNullifiers", Unary),
        ("GetBlockRange", BlockRange),
        ("GetBlockRangeNullifiers", BlockRange),
        ("GetTransaction", Unary),
        ("SendTransaction", Unary),
        ("GetTaddressTxids", Stream),
        ("GetTaddressTransactions", Stream),
        ("GetTaddressBalance", Unary),
        ("GetTaddressBalanceStream", Upload),
        ("GetMempoolTx", Stream),
        ("GetMempoolStream", Stream),
        ("GetTreeState", Unary),
        ("GetLatestTreeState", Unary),
        ("GetSubtreeRoots", Stream),
        ("GetAddressUtxos", Unary),
        ("GetAddressUtxosStream", Stream),
        ("GetLightdInfo", Unary),
        ("GetStandardFee", Unary),
        ("Ping", Unary),
    ]
};

impl WalletRpcMetricsLayer {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::NativeIndex => "native_index",
            Self::Lightwalletd => "lightwalletd",
        }
    }

    /// The services this surface measures, each with its methods.
    fn services(self) -> &'static [(&'static str, MethodTable)] {
        match self {
            Self::NativeIndex => &[
                (chain::chain_index_server::SERVICE_NAME, CHAIN_INDEX_METHODS),
                (
                    wallet::wallet_index_server::SERVICE_NAME,
                    WALLET_INDEX_METHODS,
                ),
            ],
            Self::Lightwalletd => &[(
                lightwalletd::compact_tx_streamer_server::SERVICE_NAME,
                LIGHTWALLETD_METHODS,
            )],
        }
    }

    fn methods(self) -> impl Iterator<Item = (&'static str, RpcShape)> {
        self.services()
            .iter()
            .flat_map(|(_, methods)| methods.iter().copied())
    }

    /// Adds per-client block-range admission to wallet RPC metrics. Use the
    /// same address source as the listener and apply the layer inside transport
    /// translation.
    #[must_use]
    pub fn with_range_admission<S>(
        self,
        policy: RangeAdmissionPolicy,
        source: ClientAddressSource,
    ) -> impl Layer<S, Service = WalletRpcMetrics<S>> + Clone {
        WalletRangeAdmissionLayer {
            surface: self,
            policy,
            source,
        }
    }

    fn method(self, path: &str) -> Option<(&'static str, RpcShape)> {
        let (service, method) = path.strip_prefix('/')?.split_once('/')?;
        let (_, methods) = self
            .services()
            .iter()
            .find(|(served, _)| *served == service)?;
        methods.iter().copied().find(|(name, _)| *name == method)
    }
}

impl<S> Layer<S> for WalletRpcMetricsLayer {
    type Service = WalletRpcMetrics<S>;

    fn layer(&self, inner: S) -> Self::Service {
        metrics::describe_counter!(
            REQUESTS,
            metrics::Unit::Count,
            "Completed wallet RPCs by surface, method, gRPC code, and typed error class."
        );
        metrics::describe_counter!(
            READINESS_REFUSALS,
            metrics::Unit::Count,
            "Wallet RPCs rejected by the traffic readiness gate, by surface and method."
        );
        metrics::describe_histogram!(
            DURATION,
            metrics::Unit::Seconds,
            "Time from wallet RPC arrival through its final response or cancellation."
        );
        metrics::describe_gauge!(
            IN_FLIGHT,
            metrics::Unit::Count,
            "Wallet RPCs from arrival through completion, by surface and method."
        );
        metrics::describe_gauge!(
            OPEN_STREAMS,
            metrics::Unit::Count,
            "Open wallet response streams or client uploads being read, by surface and method."
        );
        metrics::describe_histogram!(
            RANGE_BLOCKS,
            metrics::Unit::Count,
            "Complete block messages handed to the transport by an opened wallet range stream."
        );
        metrics::describe_histogram!(
            RANGE_DURATION,
            metrics::Unit::Seconds,
            "Time from opening a wallet block-range response body through its final status or cancellation."
        );
        for (method, shape) in self.methods() {
            let labels = [("surface", self.label()), ("method", method)];
            metrics::counter!(READINESS_REFUSALS, &labels).increment(0);
            metrics::gauge!(IN_FLIGHT, &labels).increment(0);
            if shape != RpcShape::Unary {
                metrics::gauge!(OPEN_STREAMS, &labels).increment(0);
            }
        }
        WalletRpcMetrics {
            inner,
            surface: *self,
            range_admissions: None,
        }
    }
}

#[derive(Clone)]
struct WalletRangeAdmissionLayer {
    surface: WalletRpcMetricsLayer,
    policy: RangeAdmissionPolicy,
    source: ClientAddressSource,
}

impl<S> Layer<S> for WalletRangeAdmissionLayer {
    type Service = WalletRpcMetrics<S>;

    fn layer(&self, inner: S) -> Self::Service {
        let mut service = self.surface.layer(inner);
        service.range_admissions = Some(RangeAdmissions::new(
            self.policy.clone(),
            self.source,
            self.surface.label(),
        ));
        service
    }
}

/// The Tower service built by [`WalletRpcMetricsLayer`].
#[derive(Clone, Debug)]
pub struct WalletRpcMetrics<S> {
    inner: S,
    surface: WalletRpcMetricsLayer,
    range_admissions: Option<Arc<RangeAdmissions>>,
}

impl<S> Service<Request<Body>> for WalletRpcMetrics<S>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Future: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Either<S::Future, BoxFuture<'static, Result<Self::Response, Self::Error>>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<Body>) -> Self::Future {
        let transport = if crate::is_grpc_web_request(&request) {
            "grpc_web"
        } else {
            "grpc"
        };
        let Some((method, shape)) = self.surface.method(request.uri().path()) else {
            if !wallet_rpc_log_enabled() {
                return Either::Left(self.inner.call(request));
            }
            let mut rpc = ObservedRpc::start_unrecognized(
                self.surface.label(),
                unrecognized_method(request.uri().path()),
                transport,
            );
            rpc.deadline = request.extensions().get::<GrpcRequestDeadline>().cloned();
            let response = self.inner.call(request);
            return Either::Right(Box::pin(rpc.observe(response)));
        };
        if request.method() != http::Method::POST {
            return Either::Right(Box::pin(async {
                let mut response = Response::new(Body::empty());
                *response.status_mut() = http::StatusCode::METHOD_NOT_ALLOWED;
                response
                    .headers_mut()
                    .insert(http::header::ALLOW, http::HeaderValue::from_static("POST"));
                Ok(response)
            }));
        }
        let method = WalletRpcMethod {
            surface: self.surface.label(),
            name: method,
        };
        request.extensions_mut().insert(method);
        let mut rpc = ObservedRpc::start(method, shape, transport);
        rpc.deadline = request.extensions().get::<GrpcRequestDeadline>().cloned();
        if let Some(admissions) = self
            .range_admissions
            .as_ref()
            .filter(|_| rpc.claims_range_admission())
        {
            match admissions.claim(&request, self.surface) {
                Ok(permit) => rpc.range_permit = Some(permit),
                Err(status) => {
                    rpc.outcome = Outcome::from_status(&status);
                    return Either::Right(Box::pin(async move { Ok(status.into_http()) }));
                }
            }
        }
        let request = if shape == RpcShape::Upload {
            request.map(|body| {
                Body::new(ObservedUpload {
                    body,
                    method,
                    active: None,
                })
            })
        } else {
            request
        };
        let response = if let Some(span) = rpc.span.as_ref() {
            span.in_scope(|| self.inner.call(request))
        } else {
            self.inner.call(request)
        };
        let span = rpc.span.clone();
        let observed = rpc.observe(response);
        Either::Right(match span {
            Some(span) => Box::pin(tracing::Instrument::instrument(observed, span)),
            None => Box::pin(observed),
        })
    }
}

struct Outcome {
    code: Code,
    class: &'static str,
}

impl Outcome {
    const fn plain(code: Code) -> Self {
        Self {
            code,
            class: "none",
        }
    }

    fn from_status(status: &Status) -> Self {
        let class = status
            .get_details_error_info()
            .filter(|error_info| error_info.domain == ZINDER_ERROR_DOMAIN)
            .and_then(|error_info| ErrorReason::from_str_name(&error_info.reason))
            .map_or("none", |reason| reason.as_str_name());
        Self {
            code: status.code(),
            class,
        }
    }

    fn from_headers(headers: &HeaderMap) -> Option<Self> {
        let code = Code::from_bytes(headers.get(Status::GRPC_STATUS)?.as_bytes());
        if code != Code::Ok && headers.contains_key(Status::GRPC_STATUS_DETAILS) {
            let metadata = tonic::metadata::MetadataMap::from_headers(headers.clone());
            if let Some(details) = metadata
                .get_bin("grpc-status-details-bin")
                .and_then(|encoded| encoded.to_bytes().ok())
            {
                return Some(Self::from_status(&Status::with_details(code, "", details)));
            }
        }
        Some(Self::plain(code))
    }
}

fn code_label(code: Code) -> &'static str {
    match code {
        Code::Ok => "ok",
        Code::Cancelled => "cancelled",
        Code::Unknown => "unknown",
        Code::InvalidArgument => "invalid_argument",
        Code::DeadlineExceeded => "deadline_exceeded",
        Code::NotFound => "not_found",
        Code::AlreadyExists => "already_exists",
        Code::PermissionDenied => "permission_denied",
        Code::ResourceExhausted => "resource_exhausted",
        Code::FailedPrecondition => "failed_precondition",
        Code::Aborted => "aborted",
        Code::OutOfRange => "out_of_range",
        Code::Unimplemented => "unimplemented",
        Code::Internal => "internal",
        Code::Unavailable => "unavailable",
        Code::DataLoss => "data_loss",
        Code::Unauthenticated => "unauthenticated",
    }
}

#[derive(Clone, Copy)]
pub(crate) struct WalletRpcMethod {
    surface: &'static str,
    name: &'static str,
}

impl WalletRpcMethod {
    pub(crate) fn of(layer: WalletRpcMetricsLayer, name: &'static str) -> Self {
        Self {
            surface: layer.label(),
            name,
        }
    }

    /// Returns whether every answer of the method depends on the chain tip:
    /// the latest block or tree state, a value at the tip, or the mempool
    /// above it, rather than data a caller selects by height, hash, or
    /// transaction.
    ///
    /// A method that depends on the tip only for some requests, such as an
    /// unpinned `VisibleTipBlock` or a transaction lookup that falls back to
    /// the mempool, refuses in its handler through
    /// [`Readiness::admit_chain_tip_answer`](crate::Readiness::admit_chain_tip_answer).
    pub(crate) fn answers_with_chain_tip(self) -> bool {
        let tip_methods: &[&str] = if self.surface == WalletRpcMetricsLayer::NativeIndex.label() {
            &["ChainValuePoolsAtTip", "MempoolSnapshot", "MempoolEvents"]
        } else if self.surface == WalletRpcMetricsLayer::Lightwalletd.label() {
            &[
                "GetLatestBlock",
                "GetLatestTreeState",
                "GetMempoolTx",
                "GetMempoolStream",
            ]
        } else {
            &[]
        };
        tip_methods.contains(&self.name)
    }

    pub(crate) fn record_readiness_refusal(self) {
        metrics::counter!(
            READINESS_REFUSALS,
            "surface" => self.surface,
            "method" => self.name
        )
        .increment(1);
    }
}

/// The logged method of a call whose path names no wallet method. Health and
/// reflection keep a name of their own, and every other path collapses into
/// `other`, so a client cannot add log values.
fn unrecognized_method(path: &str) -> &'static str {
    match path {
        "/grpc.health.v1.Health/Check" => "health_check",
        "/grpc.health.v1.Health/Watch" => "health_watch",
        "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo"
        | "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo" => "reflection",
        _ => "other",
    }
}

pub(super) struct ObservedRpc {
    span: Option<tracing::Span>,
    method: WalletRpcMethod,
    shape: RpcShape,
    /// The in-flight gauge of a recognized wallet method. A call on any other
    /// path has none and records no metric, only its log event.
    in_flight: Option<metrics::Gauge>,
    transport: &'static str,
    started: Instant,
    stream_opened: Option<Instant>,
    range_messages: f64,
    range_permit: Option<RangePermit>,
    outcome: Outcome,
    /// Set when the client's `grpc-timeout` bounds the call, so a call the
    /// deadline abandoned records `DEADLINE_EXCEEDED`, the status the client
    /// receives, instead of the default cancellation.
    deadline: Option<GrpcRequestDeadline>,
}

impl ObservedRpc {
    fn start(method: WalletRpcMethod, shape: RpcShape, transport: &'static str) -> Self {
        let in_flight =
            metrics::gauge!(IN_FLIGHT, "surface" => method.surface, "method" => method.name);
        in_flight.increment(1);
        let mut rpc = Self::unmeasured(method, shape, transport);
        rpc.span = crate::logging::wallet_rpc_span(method.surface, method.name);
        rpc.in_flight = Some(in_flight);
        rpc
    }

    /// Observes a call whose path names no wallet method, only to log it.
    fn start_unrecognized(
        surface: &'static str,
        name: &'static str,
        transport: &'static str,
    ) -> Self {
        let method = WalletRpcMethod { surface, name };
        Self::unmeasured(method, RpcShape::Unary, transport)
    }

    fn unmeasured(method: WalletRpcMethod, shape: RpcShape, transport: &'static str) -> Self {
        Self {
            span: None,
            method,
            shape,
            in_flight: None,
            transport,
            started: Instant::now(),
            stream_opened: None,
            range_messages: 0.0,
            range_permit: None,
            outcome: Outcome::plain(Code::Cancelled),
            deadline: None,
        }
    }

    /// Records the outcome of `response`, an error from the service counting
    /// as `UNKNOWN`.
    async fn observe<F>(mut self, response: F) -> Result<Response<Body>, F::Error>
    where
        F: TryFuture<Ok = Response<Body>>,
    {
        match TryFutureExt::into_future(response).await {
            Ok(response) => Ok(self.observe_response(response)),
            Err(error) => {
                self.outcome = Outcome::plain(Code::Unknown);
                Err(error)
            }
        }
    }

    fn observe_response(mut self, response: Response<Body>) -> Response<Body> {
        if let Some(outcome) = Outcome::from_headers(response.headers()) {
            self.outcome = outcome;
            return response;
        }
        if let Some(deferred_ended) = super::release_gate::deferred_call_is_end_stream() {
            if deferred_ended {
                self.outcome = Outcome::plain(Code::Unknown);
                return response;
            }
            if !matches!(self.shape, RpcShape::Unary | RpcShape::Upload) {
                self.stream_opened = Some(Instant::now());
                metrics::gauge!(OPEN_STREAMS, "surface" => self.method.surface, "method" => self.method.name)
                    .increment(1);
            }
            match super::release_gate::try_defer_observer(self) {
                None => return response,
                Some(observer) => self = observer,
            }
        }
        if response.body().is_end_stream() {
            self.outcome = Outcome::plain(Code::Unknown);
            return response;
        }
        if !matches!(self.shape, RpcShape::Unary | RpcShape::Upload) {
            self.stream_opened = Some(Instant::now());
            metrics::gauge!(OPEN_STREAMS, "surface" => self.method.surface, "method" => self.method.name)
                .increment(1);
        }
        response.map(|body| {
            Body::new(ObservedBody {
                body,
                rpc: Some(self),
                boundaries: MessageBoundaries::default(),
            })
        })
    }

    pub(super) const fn span(&self) -> Option<&tracing::Span> {
        self.span.as_ref()
    }

    pub(super) fn take_range_permit(&mut self) -> Option<RangePermit> {
        self.range_permit.take()
    }

    /// Updates range message counts for DATA frames and returns `true` when
    /// `frame` terminates the stream so the caller invokes
    /// [`Self::finish_from_frame`].
    pub(super) fn observe_ready_frame(
        &mut self,
        boundaries: &mut MessageBoundaries,
        frame: Option<&Result<Frame<Bytes>, Status>>,
    ) -> bool {
        if let Some(Ok(next)) = frame
            && let Some(chunk) = next.data_ref()
        {
            if self.is_range() {
                self.range_messages += f64::from(boundaries.completed_messages(chunk));
            }
            return false;
        }
        true
    }

    pub(super) fn finish_from_frame(self, frame: Option<&Result<Frame<Bytes>, Status>>) {
        let outcome = match frame {
            Some(Ok(next)) => next
                .trailers_ref()
                .and_then(Outcome::from_headers)
                .unwrap_or_else(|| Outcome::plain(Code::Unknown)),
            Some(Err(status)) => Outcome::from_status(status),
            None => Outcome::plain(Code::Unknown),
        };
        RpcCompletion { rpc: self, outcome }.finish();
    }

    fn is_range(&self) -> bool {
        matches!(
            self.shape,
            RpcShape::BlockRange | RpcShape::CompactRangeWithHeader
        )
    }

    fn claims_range_admission(&self) -> bool {
        self.is_range() || self.shape == RpcShape::BlockFollow
    }
}

impl Drop for ObservedRpc {
    fn drop(&mut self) {
        if self.outcome.code == Code::Cancelled
            && self
                .deadline
                .as_ref()
                .is_some_and(GrpcRequestDeadline::expired)
        {
            self.outcome = Outcome::plain(Code::DeadlineExceeded);
        }
        let grpc_code = code_label(self.outcome.code);
        let duration = self.started.elapsed();
        log_wallet_rpc_completion(&WalletRpcCompletion {
            surface: self.method.surface,
            method: self.method.name,
            grpc_code: self.outcome.code,
            grpc_code_label: grpc_code,
            error_class: self.outcome.class,
            transport: self.transport,
            duration,
        });
        let Some(in_flight) = &self.in_flight else {
            return;
        };
        let labels = [
            ("surface", self.method.surface),
            ("method", self.method.name),
            ("grpc_code", grpc_code),
            ("error_class", self.outcome.class),
        ];
        in_flight.decrement(1);
        metrics::counter!(REQUESTS, &labels).increment(1);
        metrics::histogram!(DURATION, &labels).record(duration);
        if let Some(opened) = self.stream_opened {
            metrics::gauge!(OPEN_STREAMS, "surface" => self.method.surface, "method" => self.method.name)
                .decrement(1);
            if self.is_range() {
                let header = f64::from(u8::from(self.shape == RpcShape::CompactRangeWithHeader));
                metrics::histogram!(RANGE_BLOCKS, &labels)
                    .record((self.range_messages - header).max(0.0));
                metrics::histogram!(RANGE_DURATION, &labels).record(opened.elapsed());
            }
        }
    }
}

struct ObservedUpload {
    body: Body,
    method: WalletRpcMethod,
    active: Option<metrics::Gauge>,
}

impl ObservedUpload {
    fn close(&mut self) {
        if let Some(gauge) = self.active.take() {
            gauge.decrement(1);
        }
    }
}

impl Drop for ObservedUpload {
    fn drop(&mut self) {
        self.close();
    }
}

impl http_body::Body for ObservedUpload {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = &mut *self;
        let polled = Pin::new(&mut this.body).poll_frame(cx);
        let receiving = match &polled {
            Poll::Pending => true,
            Poll::Ready(Some(Ok(frame))) => frame.is_data() && !this.body.is_end_stream(),
            Poll::Ready(None | Some(Err(_))) => false,
        };
        if receiving {
            this.active.get_or_insert_with(|| {
                let gauge = metrics::gauge!(OPEN_STREAMS, "surface" => this.method.surface, "method" => this.method.name);
                gauge.increment(1);
                gauge
            });
        } else {
            this.close();
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

struct ObservedBody {
    body: Body,
    rpc: Option<ObservedRpc>,
    boundaries: MessageBoundaries,
}

tokio::task_local! {
    static GATED_COMPLETION: RefCell<Option<RpcCompletion>>;
}

/// A terminal observation that the release gate may still be holding behind
/// DATA. Dropping it before release records the observer's default cancellation.
pub(super) struct RpcCompletion {
    rpc: ObservedRpc,
    outcome: Outcome,
}

impl RpcCompletion {
    /// Captures a completion even when a transport adapter turns the native
    /// trailers into DATA before the gate sees them.
    pub(super) fn capture<T>(held: Option<Self>, poll: impl FnOnce() -> T) -> (T, Option<Self>) {
        GATED_COMPLETION.sync_scope(RefCell::new(held), || {
            let frame = poll();
            (frame, GATED_COMPLETION.with(RefCell::take))
        })
    }

    pub(super) fn replace_status(status: &Status) {
        let _ = GATED_COMPLETION.try_with(|slot| {
            if let Some(completion) = slot.borrow_mut().as_mut() {
                completion.outcome = Outcome::from_status(status);
            }
        });
    }

    fn finish(self) {
        let mut completion = Some(self);
        let _ = GATED_COMPLETION.try_with(|slot| *slot.borrow_mut() = completion.take());
        if let Some(completion) = completion {
            completion.release();
        }
    }

    pub(super) fn release(mut self) {
        self.rpc.outcome = self.outcome;
    }
}

impl http_body::Body for ObservedBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = &mut *self;
        let Some(rpc) = &mut this.rpc else {
            return Pin::new(&mut this.body).poll_frame(cx);
        };
        let frame = if let Some(span) = &rpc.span {
            span.in_scope(|| Pin::new(&mut this.body).poll_frame(cx))
        } else {
            Pin::new(&mut this.body).poll_frame(cx)
        };
        let outcome = match &frame {
            Poll::Pending => return frame,
            Poll::Ready(Some(Ok(next))) => {
                if let Some(chunk) = next.data_ref() {
                    if rpc.is_range() {
                        rpc.range_messages += f64::from(this.boundaries.completed_messages(chunk));
                    }
                    return frame;
                }
                next.trailers_ref()
                    .and_then(Outcome::from_headers)
                    .unwrap_or_else(|| Outcome::plain(Code::Unknown))
            }
            Poll::Ready(Some(Err(status))) => Outcome::from_status(status),
            Poll::Ready(None) => Outcome::plain(Code::Unknown),
        };
        if let Some(rpc) = this.rpc.take() {
            RpcCompletion { rpc, outcome }.finish();
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use eyre::{OptionExt as _, Result};
    use futures_util::future;
    use http_body_util::{BodyExt as _, StreamBody};
    use metrics_exporter_prometheus::PrometheusBuilder;
    use prost::Message as _;
    use prost_types::FileDescriptorSet;
    use std::{collections::BTreeMap, convert::Infallible};
    use tower::{ServiceExt as _, service_fn};

    use super::*;

    #[test]
    fn wallet_rpc_methods_and_stream_shapes_match_the_served_descriptors() -> Result<()> {
        for (surface, descriptors) in [
            (
                WalletRpcMetricsLayer::NativeIndex,
                zinder_proto::ZINDER_V1_FILE_DESCRIPTOR_SET,
            ),
            (
                WalletRpcMetricsLayer::Lightwalletd,
                zinder_proto::LIGHTWALLETD_COMPAT_FILE_DESCRIPTOR_SET,
            ),
        ] {
            let files = FileDescriptorSet::decode(descriptors)?.file;
            for &(service_name, methods) in surface.services() {
                let mut described = BTreeMap::new();
                for file in &files {
                    for service in &file.service {
                        if format!("{}.{}", file.package(), service.name()) == service_name {
                            for method in &service.method {
                                described.insert(
                                    method.name().to_owned(),
                                    (method.client_streaming(), method.server_streaming()),
                                );
                            }
                        }
                    }
                }
                let measured = methods
                    .iter()
                    .map(|(name, shape)| {
                        (
                            (*name).to_owned(),
                            (
                                *shape == RpcShape::Upload,
                                !matches!(shape, RpcShape::Unary | RpcShape::Upload),
                            ),
                        )
                    })
                    .collect();
                assert_eq!(described, measured, "{service_name}");
                assert_eq!(described.len(), methods.len());
                for &(method, shape) in methods {
                    let path = format!("/{service_name}/{method}");
                    assert_eq!(surface.method(&path), Some((method, shape)));
                }
            }
        }
        assert_eq!(
            WalletRpcMetricsLayer::NativeIndex
                .method("/zinder.v1.chain.ChainIndex/TransparentAddressBalances"),
            None
        );
        Ok(())
    }

    #[test]
    fn tip_methods_are_served_methods_of_their_surface() {
        use std::collections::BTreeSet;

        for (surface, expected) in [
            (
                WalletRpcMetricsLayer::NativeIndex,
                BTreeSet::from(["ChainValuePoolsAtTip", "MempoolEvents", "MempoolSnapshot"]),
            ),
            (
                WalletRpcMetricsLayer::Lightwalletd,
                BTreeSet::from([
                    "GetLatestBlock",
                    "GetLatestTreeState",
                    "GetMempoolStream",
                    "GetMempoolTx",
                ]),
            ),
        ] {
            let answering: BTreeSet<&str> = surface
                .methods()
                .map(|(name, _)| name)
                .filter(|name| {
                    WalletRpcMethod {
                        surface: surface.label(),
                        name,
                    }
                    .answers_with_chain_tip()
                })
                .collect();
            assert_eq!(answering, expected);
        }
    }

    #[tokio::test]
    async fn a_non_post_native_block_range_never_reaches_dispatch() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let calls = AtomicUsize::new(0);
        let service = WalletRpcMetricsLayer::NativeIndex
            .with_range_admission(
                RangeAdmissionPolicy::default(),
                ClientAddressSource::Connection,
            )
            .layer(service_fn(|_| {
                calls.fetch_add(1, Ordering::Relaxed);
                future::ready(Ok::<_, Infallible>(Response::new(Body::empty())))
            }));
        let request = |method| {
            Request::builder()
                .method(method)
                .uri("/zinder.v1.chain.ChainIndex/CompactBlocksInRange")
                .body(Body::empty())
        };

        let refused = service.clone().oneshot(request(http::Method::GET)?).await?;
        assert_eq!(refused.status(), http::StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(refused.headers()[http::header::ALLOW], "POST");
        assert_eq!(calls.load(Ordering::Relaxed), 0);

        let admitted = service.oneshot(request(http::Method::POST)?).await?;
        assert_eq!(admitted.status(), http::StatusCode::OK);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[tokio::test]
    async fn open_follow_streams_count_against_the_client_range_quota() -> Result<()> {
        let service = WalletRpcMetricsLayer::NativeIndex
            .with_range_admission(
                RangeAdmissionPolicy::default(),
                ClientAddressSource::Connection,
            )
            .layer(service_fn(|_| {
                future::ready(Ok::<_, Infallible>(Response::new(Body::new(
                    StreamBody::new(
                        futures_util::stream::pending::<Result<Frame<Bytes>, Status>>(),
                    ),
                ))))
            }));
        let call = |method: &str| {
            Request::post(format!("/zinder.v1.chain.ChainIndex/{method}")).body(Body::empty())
        };
        let refusal = |response: &Response<Body>| {
            Status::from_header_map(response.headers())
                .and_then(|status| status.get_details_error_info())
                .map(|error_info| error_info.reason)
        };

        let mut follows = Vec::new();
        for _ in 0..RangeAdmissionPolicy::default()
            .section()
            .max_streams_per_client
            .get()
        {
            let follow = service.clone().oneshot(call("FollowBlocks")?).await?;
            assert_eq!(refusal(&follow), None);
            follows.push(follow);
        }
        for method in ["FollowBlocks", "CompactBlocksInRange"] {
            let refused = service.clone().oneshot(call(method)?).await?;
            assert_eq!(
                refusal(&refused).as_deref(),
                Some("BLOCK_RANGE_ADMISSION_REFUSED"),
                "{method}"
            );
        }
        drop(follows.pop());
        let admitted = service.oneshot(call("CompactBlocksInRange")?).await?;
        assert_eq!(refusal(&admitted), None);
        Ok(())
    }

    #[tokio::test]
    async fn a_follow_stream_records_requests_without_range_metrics() -> Result<()> {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _metrics = metrics::set_default_local_recorder(&recorder);
        let service = WalletRpcMetricsLayer::NativeIndex.layer(service_fn(|_| async {
            let frames = [Frame::data(Bytes::from_static(b"\0\0\0\0\x01x"))];
            Ok::<_, Status>(Response::new(Body::new(StreamBody::new(
                tokio_stream::iter(frames.map(Ok::<_, Status>)),
            ))))
        }));
        let mut stream = service
            .oneshot(Request::post("/zinder.v1.chain.ChainIndex/FollowBlocks").body(Body::empty())?)
            .await?
            .into_body();
        while let Some(frame) = stream.frame().await {
            frame?;
        }
        drop(stream);

        let rendered = handle.render();
        let follow_samples = |family: &str| {
            rendered
                .lines()
                .filter(|line| {
                    line.starts_with(family) && line.contains(r#"method="FollowBlocks""#)
                })
                .count()
        };
        assert!(follow_samples(REQUESTS) > 0, "{rendered}");
        for family in [RANGE_BLOCKS, RANGE_DURATION] {
            assert_eq!(follow_samples(family), 0, "{rendered}");
        }
        Ok(())
    }

    fn range_request() -> Result<Request<Body>> {
        Ok(
            Request::post("/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange")
                .body(Body::empty())?,
        )
    }

    #[tokio::test]
    async fn wallet_rpc_stream_counts_only_complete_messages_through_trailers_or_drop() -> Result<()>
    {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _metrics = metrics::set_default_local_recorder(&recorder);
        let service = WalletRpcMetricsLayer::Lightwalletd.layer(service_fn(|_| async {
            let mut trailers = HeaderMap::new();
            Status::internal("opaque diagnostic").add_header(&mut trailers)?;
            let frames = [
                Frame::data(Bytes::from_static(b"\0\0\0\0\x01x\0\0\0\0\x01")),
                Frame::data(Bytes::from_static(b"y")),
                Frame::trailers(trailers),
            ];
            Ok::<_, Status>(Response::new(Body::new(StreamBody::new(
                tokio_stream::iter(frames.map(Ok::<_, Status>)),
            ))))
        }));
        let mut stream = service.clone().oneshot(range_request()?).await?.into_body();
        let mut cancelled = service.clone().oneshot(range_request()?).await?.into_body();
        let active = handle.render();
        for family in [IN_FLIGHT, OPEN_STREAMS] {
            assert!(
                active.contains(&format!(
                    r#"{family}{{surface="lightwalletd",method="GetBlockRange"}} 2"#
                )),
                "{active}"
            );
        }
        let first = cancelled
            .frame()
            .await
            .ok_or_eyre("missing first data frame")??;
        assert!(first.is_data());
        drop(cancelled);
        while let Some(frame) = stream.frame().await {
            frame?;
        }

        service
            .oneshot(
                Request::post("/cash.z.wallet.sdk.rpc.CompactTxStreamer/unrecognized-name")
                    .body(Body::empty())?,
            )
            .await?;
        let finished = handle.render();
        for (code, blocks) in [("internal", 2), ("cancelled", 1)] {
            let labels = format!(
                r#"{{surface="lightwalletd",method="GetBlockRange",grpc_code="{code}",error_class="none"}}"#
            );
            for sample in [
                format!("{REQUESTS}{labels} 1"),
                format!("{RANGE_BLOCKS}_sum{labels} {blocks}"),
                format!("{RANGE_DURATION}_count{labels} 1"),
            ] {
                assert!(
                    finished.lines().any(|line| line == sample),
                    "{sample}\n{finished}"
                );
            }
        }
        for family in [IN_FLIGHT, OPEN_STREAMS] {
            assert!(
                finished.contains(&format!(
                    r#"{family}{{surface="lightwalletd",method="GetBlockRange"}} 0"#
                )),
                "{finished}"
            );
        }
        assert!(!finished.contains("unrecognized-name"));
        assert!(!finished.contains("opaque diagnostic"));
        Ok(())
    }

    #[tokio::test]
    async fn wallet_rpc_completed_logs_a_status_sent_in_trailers_after_data() -> Result<()> {
        let _sampling_rate = crate::logging::WALLET_RPC_LOG_SAMPLING_TEST_LOCK
            .lock()
            .await;
        crate::set_wallet_rpc_log_sampling_rate(1.0);
        let capture = zinder_testkit::LogCapture::install_for_target("zinder::wallet_rpc");
        let service = WalletRpcMetricsLayer::Lightwalletd.layer(service_fn(|_| async {
            let mut trailers = HeaderMap::new();
            Status::internal("opaque diagnostic").add_header(&mut trailers)?;
            let frames = [
                Frame::data(Bytes::from_static(b"\0\0\0\0\x01x")),
                Frame::trailers(trailers),
            ];
            Ok::<_, Status>(Response::new(Body::new(StreamBody::new(
                tokio_stream::iter(frames.map(Ok::<_, Status>)),
            ))))
        }));
        let mut stream = service.oneshot(range_request()?).await?.into_body();
        while let Some(frame) = stream.frame().await {
            frame?;
        }
        drop(stream);
        let events = capture.events();
        let [event] = events.as_slice() else {
            return Err(eyre::eyre!("logged {events:?}"));
        };
        let logged = [
            "event",
            "surface",
            "method",
            "grpc_code",
            "error_class",
            "transport",
        ]
        .map(|field| event.field(field));
        assert_eq!(
            logged,
            [
                Some("wallet_rpc_completed"),
                Some("lightwalletd"),
                Some("GetBlockRange"),
                Some("internal"),
                Some("none"),
                Some("grpc"),
            ]
        );
        assert!(
            !format!("{event:?}").contains("opaque diagnostic"),
            "{event:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn wallet_rpc_abandoned_before_its_response_head_closes_only_the_request() -> Result<()> {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _metrics = metrics::set_default_local_recorder(&recorder);
        let mut service = WalletRpcMetricsLayer::Lightwalletd.layer(service_fn(|_| {
            future::pending::<Result<Response<Body>, Infallible>>()
        }));
        let response = service.ready().await?.call(range_request()?);
        let active = handle.render();
        assert!(
            active.contains(
                r#"zinder_wallet_rpc_in_flight{surface="lightwalletd",method="GetBlockRange"} 1"#
            ),
            "{active}"
        );
        drop(response);
        let finished = handle.render();
        assert!(finished.contains(r#"zinder_wallet_rpc_requests_total{surface="lightwalletd",method="GetBlockRange",grpc_code="cancelled",error_class="none"} 1"#), "{finished}");
        assert!(!finished.contains("zinder_wallet_rpc_block_range_blocks_sum{"));
        Ok(())
    }
}
