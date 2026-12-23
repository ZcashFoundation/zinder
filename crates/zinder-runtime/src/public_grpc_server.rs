//! The gRPC server that every public Zinder listener serves with.
//!
//! `zinder-query`, `zinder-lightwalletd`, and `zinder-explorer-query` accept
//! connections from clients Zinder does not control. [`public_grpc_server`]
//! gives them one transport policy:
//!
//! - at most [`MAX_CONCURRENT_STREAMS_PER_CONNECTION`] streams on one HTTP/2
//!   connection;
//! - an HTTP/2 keepalive ping after a minute without a frame, closing the
//!   connection when the ping goes unanswered for 20 seconds;
//! - a connection closed once the client's protocol errors have made the
//!   server reset [`HTTP2_MAX_LOCAL_ERROR_RESETS`] of its streams;
//! - a server-wide bound on requests whose message is still arriving
//!   ([`GrpcReceiveLimitLayer`]);
//! - an end to any response whose client stops reading it: the transport
//!   held the response's data for the send stall timeout, so the listener
//!   resets the response's HTTP/2 stream while the connection and its other
//!   streams stay open;
//! - an HTTP/2 response's end sent only once the client's window covers the
//!   data before it, so a finished response cannot keep data and a stream
//!   slot that no reset can reach; and
//! - a connection closed once it writes less than 16 KiB within the send
//!   stall timeout after a write blocks, because its client has stopped
//!   reading every stream on it.
//!
//! Zinder serves these listeners with its own connection loop
//! ([`PublicGrpcRouter`]) instead of tonic's, because resetting one stream
//! needs the task hyper sends that stream from, and tonic gives no way to
//! reach it. [`GrpcSendStallLayer`] ends a call whose client stops reading
//! when a listener cannot reset its transport, as tonic's own server cannot.
//!
//! tonic reads a whole request message into memory before the handler runs,
//! and the per-connection stream limit does not bound how many messages the
//! process reads at once across connections. The receive limit does, so
//! many large requests sent together cannot exhaust memory. A unary or
//! server-streaming request with a message of at most 16 KiB takes no slot
//! while a shared byte budget covers its decode memory, so a burst of small
//! requests never contends for the slots.
//!
//! The receive limit keeps one client from locking the others out by
//! counting each client's slots. A client is the remote address of its
//! connection, unless the listener trusts a reverse proxy to name it
//! ([`ClientAddressSource::ProxyHeader`]). A proxy reaches the listener over
//! a few pooled connections, so without that header every client behind it
//! counts as the same few.
//!
//! A public gRPC listener, which [`crate::SupervisedRuntime::public_grpc_router`]
//! assembles, serves the application service behind the
//! [`TrafficReadinessInterceptor`], and gRPC reflection and
//! `grpc.health.v1.Health` outside it, so both keep answering while the
//! runtime refuses application calls. Both reflection versions apply the public
//! request size bound, and [`PublicGrpcServer::with_reflection`] can leave
//! reflection out. [`PublicGrpcServer::with_public_status`] adds the
//! runtime's `GET /status` summary in front of every gRPC layer. Every call on the listener also passes through
//! [`GrpcCallTerminationLayer`], outside every other layer, which ends the
//! calls still open once the runtime's drain deadline passes.

mod call_termination;
mod grpc_timeout;
mod message_boundaries;
mod proxy_protocol;
mod public_status_route;
mod range_admission;
mod receive_slots;
mod release_gate;
mod response_compression;
mod send_stall;
mod serving;
mod slot_free_budget;
mod stream_reset;
mod tls;
mod trusted_networks;
mod wallet_rpc_metrics;

use std::{
    convert::Infallible,
    future::Future,
    hash::{BuildHasher as _, RandomState},
    net::{IpAddr, SocketAddr},
    num::NonZeroUsize,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use futures_util::future::{Either, Ready, ready};
use http_body::{Frame, SizeHint};
use tokio::time::{Instant, Sleep};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tonic::{
    Status,
    body::Body,
    server::NamedService,
    service::interceptor::InterceptedService,
    transport::server::{TcpConnectInfo, TlsConnectInfo},
};
use tonic_reflection::server::{
    Builder as ReflectionBuilder,
    v1::{ServerReflection, ServerReflectionServer},
};
use tower::{
    Layer, Service, ServiceBuilder,
    layer::util::{Identity, Stack},
};
use zinder_proto::compat::lightwalletd::compact_tx_streamer_server;

const REFLECTION_V1_SERVICE_NAME: &str =
    tonic_reflection::pb::v1::server_reflection_server::SERVICE_NAME;

pub(crate) use self::call_termination::OpenGrpcCalls;
pub use self::call_termination::{
    GrpcCallTermination, GrpcCallTerminationFuture, GrpcCallTerminationLayer,
};
pub use self::grpc_timeout::{GrpcDeadline, GrpcRequestDeadline};
pub use self::proxy_protocol::GrpcProxyProtocol;
pub use self::range_admission::{GrpcRangeAdmission, RangeAdmissionPolicy, RangeClientKey};
pub use self::response_compression::ResponseCompression;
use self::send_stall::ResponseCancellation;
pub use self::send_stall::{GrpcSendStall, GrpcSendStallLayer};
pub use self::serving::{PublicGrpcRouter, PublicGrpcServer};
pub use self::tls::{PublicGrpcTls, PublicGrpcTlsSection, QueryTlsSection, guard_public_grpc_bind};
pub(crate) use self::wallet_rpc_metrics::{RANGE_BLOCKS, RANGE_DURATION, WalletRpcMethod};
pub use self::wallet_rpc_metrics::{WalletRpcMetrics, WalletRpcMetricsLayer};
use self::{
    message_boundaries::MessageBoundaries,
    receive_slots::{ClientFairnessKey, ReceiveSlot, ReceiveSlots},
    slot_free_budget::{BudgetCharge, SlotFreeBudget},
    stream_reset::TransportReset,
};
use crate::{Readiness, TrafficReadinessInterceptor, public_grpc_health::public_grpc_health};

/// Maximum concurrent HTTP/2 streams on one client connection.
///
/// tonic otherwise advertises no limit, which also removes hyper's own
/// server default of 200; this restores that value.
pub const MAX_CONCURRENT_STREAMS_PER_CONNECTION: u32 = 200;

/// Time without a frame from a client after which the server pings it.
const HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_mins(1);

/// Time a keepalive ping waits for its acknowledgement before the server
/// closes the connection and ends the streams on it, so a client that
/// vanished stops holding stream slots.
const HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// Streams the server may reset because of the client's protocol errors
/// before it closes the connection with `ENHANCE_YOUR_CALM`.
///
/// This is h2's own default. tonic replaces it with no limit unless a
/// server sets one, which would let a client make the server generate
/// resets without end.
pub const HTTP2_MAX_LOCAL_ERROR_RESETS: usize = 1024;

/// Largest send buffer per HTTP/2 stream.
///
/// This is h2's per-stream backpressure threshold, not a hard memory cap: once
/// a stream's queued data reaches it, h2 stops polling the producer for more.
/// Raised from hyper's ~400 KiB default so a single `GetBlockRange` stream can
/// fill a 100-200 ms round-trip bandwidth-delay product. A stalled stream is
/// still reset at the send stall timeout ([`DEFAULT_GRPC_SEND_STALL_TIMEOUT`]),
/// and the write-stall bound closes a connection that cannot write out what it
/// holds. The queued data and its backing buffers can exceed this per stream;
/// see [Configuration](../../../docs/reference/configuration.md#public-grpc-listeners).
const HTTP2_MAX_SEND_BUF_SIZE: usize = 1024 * 1024;

/// Requests each receive pool admits at once across every connection.
///
/// With the 2 MiB [`crate::MAX_DECODING_MESSAGE_BYTES`], each pool holds
/// at most 64 MiB of request messages being decoded.
pub const DEFAULT_GRPC_RECEIVE_SLOTS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(31);

/// Largest uncompressed message a unary or server-streaming request may
/// declare and still be received without a receive slot, equal to the
/// HTTP/2 default maximum frame size.
///
/// Such a request is never refused or evicted by the request pool while
/// [`DEFAULT_GRPC_SLOT_FREE_BUDGET_BYTES`] covers its decode memory.
pub const DEFAULT_GRPC_SLOT_FREE_MESSAGE_BYTES: usize = 16 * 1024;

/// Decode memory that requests received without a receive slot may hold
/// across the process.
///
/// Each such request charges tonic's 8 KiB decode buffer when it arrives,
/// plus the message length its prefix declares. A request the budget cannot
/// cover takes a receive slot instead. Request decoding therefore holds at
/// most this budget plus 64 MiB for each pool's slots.
pub const DEFAULT_GRPC_SLOT_FREE_BUDGET_BYTES: usize = 32 * 1024 * 1024;

/// The decode buffer tonic allocates for every request before reading its
/// body, which a slot-free request charges to the budget when it arrives.
const SLOT_FREE_BASE_BYTES: usize = 8 * 1024;

/// Time a request has to arrive in full, and the longest a client stream
/// may go without sending a whole message.
pub const DEFAULT_GRPC_RECEIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// Time a response may wait for its client to read it before the server
/// ends the stream, matching lightwalletd's stream send timeout.
pub const DEFAULT_GRPC_SEND_STALL_TIMEOUT: Duration = Duration::from_mins(1);

/// Methods whose client sends a stream of messages.
///
/// A unit test checks this list against every service descriptor that a
/// public server registers, including both gRPC reflection versions.
const CLIENT_STREAMING_METHOD_PATHS: &[&str] = &[
    "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetTaddressBalanceStream",
    "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
    "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
];

/// Request header in which a trusted reverse proxy names the client
/// connection a request arrived on, as one `ip:port` address or one bare IP
/// address.
///
/// Read only when the listener uses [`ClientAddressSource::ProxyHeader`].
pub const PROXY_CLIENT_ADDRESS_HEADER: &str = "x-zinder-client-address";

const RECEIVE_REFUSALS_METRIC: &str = "zinder_grpc_request_receive_refusals_total";
const RECEIVE_TIMEOUTS_METRIC: &str = "zinder_grpc_request_receive_timeouts_total";
const RECEIVE_EVICTIONS_METRIC: &str = "zinder_grpc_request_receive_evictions_total";
const RECEIVE_SLOTS_HELD_METRIC: &str = "zinder_grpc_request_receive_slots_held";
pub(crate) const RECEIVE_SLOTS_HELD_AT_ADMISSION_METRIC: &str =
    "zinder_grpc_request_receive_slots_held_at_admission";
const RECEIVE_SLOT_HOLD_DURATION_METRIC: &str =
    "zinder_grpc_request_receive_slot_hold_duration_seconds";
const SLOT_FREE_BYTES_HELD_METRIC: &str = "zinder_grpc_request_receive_slot_free_bytes_held";
const PROXY_CLIENT_ADDRESS_FALLBACKS_METRIC: &str =
    "zinder_grpc_proxy_client_address_fallbacks_total";
const SEND_STALLS_METRIC: &str = "zinder_grpc_response_send_stalls_total";
const RELEASE_PROBES_METRIC: &str = "zinder_grpc_response_release_probes_total";

/// The layers every public Zinder listener applies to its requests.
pub type PublicGrpcLayers = Stack<GrpcSendStallLayer, Stack<GrpcReceiveLimitLayer, Identity>>;

/// The layers of a supervised public listener, outermost first: call
/// termination, the receive limit, and the send stall bound.
pub(crate) type SupervisedGrpcLayers = Stack<
    GrpcSendStallLayer,
    Stack<GrpcReceiveLimitLayer, Stack<GrpcCallTerminationLayer, Identity>>,
>;

/// Returns the gRPC server builder for a public Zinder listener, with the
/// default receive limits and send stall timeout, telling clients apart by
/// `client_address`.
///
/// Add services with [`PublicGrpcServer::add_service`] and serve the
/// [`PublicGrpcRouter`] it returns.
#[must_use]
pub fn public_grpc_server(
    client_address: ClientAddressSource,
) -> PublicGrpcServer<PublicGrpcLayers> {
    public_grpc_server_with(
        GrpcReceiveLimits::default(),
        DEFAULT_GRPC_SEND_STALL_TIMEOUT,
        client_address,
    )
}

/// Returns the gRPC server builder for a public Zinder listener, with the
/// given receive limits and send stall timeout.
///
/// Production listeners use [`public_grpc_server`]. This form exists so
/// tests can exercise the limits with small values.
#[must_use]
pub fn public_grpc_server_with(
    limits: GrpcReceiveLimits,
    send_stall_timeout: Duration,
    client_address: ClientAddressSource,
) -> PublicGrpcServer<PublicGrpcLayers> {
    describe_limit_metrics();
    public_grpc_transport(send_stall_timeout)
        .layer(GrpcReceiveLimitLayer::new(limits, client_address))
        .layer(GrpcSendStallLayer::new(send_stall_timeout))
}

/// The layers of a supervised listener, telling clients apart by
/// `client_address`.
///
/// Call termination wraps the others, so a terminated call drops what the
/// send stall bound still holds of its response, and a refused call never
/// takes a receive slot.
pub(crate) fn supervised_grpc_layers(
    calls: Arc<OpenGrpcCalls>,
    limits: GrpcReceiveLimits,
    send_stall_timeout: Duration,
    client_address: ClientAddressSource,
) -> SupervisedGrpcLayers {
    describe_limit_metrics();
    ServiceBuilder::new()
        .layer(GrpcCallTerminationLayer::new(calls))
        .layer(GrpcReceiveLimitLayer::new(limits, client_address))
        .layer(GrpcSendStallLayer::new(send_stall_timeout))
        .into_inner()
}

/// The transport every public listener shares, with no layers yet. A
/// connection whose writes make no progress for `send_stall_timeout` closes.
pub(crate) fn public_grpc_transport(send_stall_timeout: Duration) -> PublicGrpcServer {
    PublicGrpcServer::new(send_stall_timeout)
}

/// Assembles a supervised listener around `application_service`.
///
/// `companion_service`, when present, is served beside it. Both sit behind
/// the traffic gate, with reflection and health outside it, and health
/// answers for every served name. Open health `Watch` streams end once
/// `drain` is cancelled.
pub(crate) fn supervised_router<S, C, L, T, ResponseBody>(
    server: PublicGrpcServer<L, T>,
    (application_service, companion_service): (S, Option<C>),
    descriptor_set: &'static [u8],
    readiness: &Readiness,
    drain: &CancellationToken,
) -> Result<PublicGrpcRouter<L, T>, tonic_reflection::server::Error>
where
    S: Service<http::Request<Body>, Response = http::Response<ResponseBody>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
    C: Service<http::Request<Body>, Response = http::Response<ResponseBody>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    C::Future: Send + 'static,
    ResponseBody: http_body::Body<Data = Bytes, Error: Into<axum::BoxError>> + Send + 'static,
{
    let served_services: &'static [&'static str] = if companion_service.is_some() {
        const { &[S::NAME, C::NAME] }
    } else {
        const { &[S::NAME] }
    };
    let health = public_grpc_health(readiness, drain, served_services);
    let gate = || TrafficReadinessInterceptor::new(readiness.clone());
    let reflection = server.reflection();
    let mut router = server
        .add_service(InterceptedService::new(application_service, gate()))
        .add_service(health);
    if let Some(companion_service) = companion_service {
        router = router.add_service(InterceptedService::new(companion_service, gate()));
    }
    if !reflection {
        return Ok(router);
    }
    // A descriptor set can describe services this listener does not serve,
    // so reflection lists only the served names, health, and reflection.
    let serves_v1alpha = S::NAME == compact_tx_streamer_server::SERVICE_NAME;
    let reflection_names: &[&str] = if serves_v1alpha {
        &[
            REFLECTION_V1_SERVICE_NAME,
            tonic_reflection::pb::v1alpha::server_reflection_server::SERVICE_NAME,
        ]
    } else {
        &[REFLECTION_V1_SERVICE_NAME]
    };
    let descriptors = || {
        served_services
            .iter()
            .chain([&tonic_health::pb::health_server::SERVICE_NAME])
            .chain(reflection_names)
            .fold(
                ReflectionBuilder::configure()
                    .register_encoded_file_descriptor_set(descriptor_set)
                    .register_encoded_file_descriptor_set(tonic_health::pb::FILE_DESCRIPTOR_SET),
                |builder, name| builder.with_service_name(*name),
            )
    };
    let mut v1 = descriptors();
    if serves_v1alpha {
        let alpha = descriptors()
            .register_encoded_file_descriptor_set(tonic_reflection::pb::v1::FILE_DESCRIPTOR_SET)
            .build_v1alpha()?
            .max_decoding_message_size(crate::MAX_DECODING_MESSAGE_BYTES);
        router = router.add_service(alpha);
        v1 = v1.register_encoded_file_descriptor_set(
            tonic_reflection::pb::v1alpha::FILE_DESCRIPTOR_SET,
        );
    }
    Ok(router.add_service(reflection_v1(v1)?))
}

/// Where a public listener learns which client sent a request, so that the
/// receive limit can keep one client from locking the others out.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClientAddressSource {
    /// The remote address of the connection the request arrived on. Use it
    /// when clients connect to the listener directly.
    #[default]
    Connection,
    /// The [`PROXY_CLIENT_ADDRESS_HEADER`] that a reverse proxy sets on every
    /// request it forwards. A request counts against the connection's remote
    /// address instead when it carries no such header, carries it more than
    /// once or as a comma-separated list, or carries a value that is neither
    /// one `ip:port` address nor one bare IP address.
    ///
    /// Any client that reaches the listener can set the header, so use this
    /// only when the listener is reachable solely through a proxy that
    /// replaces it.
    ProxyHeader,
}

impl ClientAddressSource {
    /// The source for a listener whose `trust_proxy_client_address` setting
    /// is `trusted`.
    #[must_use]
    pub const fn from_trust_proxy_client_address(trusted: bool) -> Self {
        if trusted {
            Self::ProxyHeader
        } else {
            Self::Connection
        }
    }

    /// The `trust_proxy_client_address` setting that selects this source.
    #[must_use]
    pub const fn trust_proxy_client_address(self) -> bool {
        matches!(self, Self::ProxyHeader)
    }
}

/// Returns the gRPC reflection v1 service for a public Zinder listener,
/// describing the services in `encoded_file_descriptor_set`.
///
/// The service decodes request messages up to
/// [`crate::MAX_DECODING_MESSAGE_BYTES`], like every other public service,
/// instead of tonic's 4 MiB default.
pub fn public_grpc_reflection(
    encoded_file_descriptor_set: &'static [u8],
) -> Result<ServerReflectionServer<impl ServerReflection>, tonic_reflection::server::Error> {
    reflection_v1(
        ReflectionBuilder::configure()
            .register_encoded_file_descriptor_set(encoded_file_descriptor_set),
    )
}

fn reflection_v1(
    builder: ReflectionBuilder<'static>,
) -> Result<ServerReflectionServer<impl ServerReflection>, tonic_reflection::server::Error> {
    Ok(builder
        .build_v1()?
        .max_decoding_message_size(crate::MAX_DECODING_MESSAGE_BYTES))
}

fn describe_limit_metrics() {
    metrics::describe_counter!(
        RECEIVE_REFUSALS_METRIC,
        metrics::Unit::Count,
        "gRPC requests refused with UNAVAILABLE because every receive slot of their pool was \
         taken. Label: pool (request|client_stream)."
    );
    metrics::describe_counter!(
        RECEIVE_TIMEOUTS_METRIC,
        metrics::Unit::Count,
        "gRPC requests cancelled with DEADLINE_EXCEEDED because their request did not arrive \
         in time (pool=request) or their client stream went idle (pool=client_stream)."
    );
    metrics::describe_counter!(
        RECEIVE_EVICTIONS_METRIC,
        metrics::Unit::Count,
        "gRPC requests cancelled with UNAVAILABLE because a full pool gave their slot to a \
         request from a client holding fewer slots. Label: pool (request|client_stream)."
    );
    metrics::describe_gauge!(
        RECEIVE_SLOTS_HELD_METRIC,
        metrics::Unit::Count,
        "Receive slots a pool holds now. Label: pool (request|client_stream)."
    );
    metrics::describe_histogram!(
        RECEIVE_SLOTS_HELD_AT_ADMISSION_METRIC,
        metrics::Unit::Count,
        "Receive slots a pool held once it admitted a gRPC request, the request's own slot \
         included. Unary and server-streaming requests that the slot-free budget covers \
         take no slot and record nothing. Label: pool (request|client_stream)."
    );
    metrics::describe_gauge!(
        SLOT_FREE_BYTES_HELD_METRIC,
        metrics::Unit::Bytes,
        "Decode memory that unary and server-streaming requests received without a receive \
         slot hold now, charged against the slot-free budget."
    );
    metrics::describe_histogram!(
        RECEIVE_SLOT_HOLD_DURATION_METRIC,
        metrics::Unit::Seconds,
        "Time an admitted gRPC request held its receive slot, until its request arrived, its \
         client stream ended, or another client's request took the slot. \
         Label: pool (request|client_stream)."
    );
    metrics::describe_counter!(
        PROXY_CLIENT_ADDRESS_FALLBACKS_METRIC,
        metrics::Unit::Count,
        "gRPC requests counted against the transport peer because the trusted proxy's address \
         header was missing, repeated, or invalid. Excludes headerless loopback Health/Check calls."
    );
    metrics::describe_counter!(
        SEND_STALLS_METRIC,
        metrics::Unit::Count,
        "gRPC responses whose transport held their data for the send stall timeout. The \
         listener abandons each one by resetting its HTTP/2 stream, or by closing its HTTP/1.1 \
         connection."
    );
    metrics::describe_counter!(
        RELEASE_PROBES_METRIC,
        metrics::Unit::Count,
        "Departure-probe chunks a public gRPC listener sent before ending or pausing an HTTP/2 \
         response (either a chunk of at most 16 KiB sent whole or a larger chunk's held-back \
         final byte), to confirm the client's flow-control window covers the data."
    );
}

/// Server-wide bounds on gRPC requests whose message is still arriving.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GrpcReceiveLimits {
    slots_per_pool: NonZeroUsize,
    receive_timeout: Duration,
    slot_free_message_bytes: usize,
    slot_free_budget_bytes: usize,
}

impl GrpcReceiveLimits {
    /// Limits with `slots_per_pool` receive slots in each pool and
    /// `receive_timeout` for a request to arrive or a client stream to send
    /// its next message. Requests receive messages of up to
    /// [`DEFAULT_GRPC_SLOT_FREE_MESSAGE_BYTES`] without a slot, within
    /// [`DEFAULT_GRPC_SLOT_FREE_BUDGET_BYTES`].
    #[must_use]
    pub const fn new(slots_per_pool: NonZeroUsize, receive_timeout: Duration) -> Self {
        Self {
            slots_per_pool,
            receive_timeout,
            slot_free_message_bytes: DEFAULT_GRPC_SLOT_FREE_MESSAGE_BYTES,
            slot_free_budget_bytes: DEFAULT_GRPC_SLOT_FREE_BUDGET_BYTES,
        }
    }

    /// Receives unary and server-streaming messages of up to `bytes`, as the
    /// gRPC prefix declares them, without a receive slot.
    #[must_use]
    pub const fn with_slot_free_message_bytes(mut self, bytes: usize) -> Self {
        self.slot_free_message_bytes = bytes;
        self
    }

    /// Lets requests received without a slot hold at most `bytes` of decode
    /// memory across the process.
    #[must_use]
    pub const fn with_slot_free_budget_bytes(mut self, bytes: usize) -> Self {
        self.slot_free_budget_bytes = bytes;
        self
    }

    /// Receive slots in each of the two pools.
    #[must_use]
    pub const fn slots_per_pool(&self) -> NonZeroUsize {
        self.slots_per_pool
    }

    /// Time a request has to arrive in full, and the longest a client
    /// stream may go without sending a whole message.
    #[must_use]
    pub const fn receive_timeout(&self) -> Duration {
        self.receive_timeout
    }

    /// Largest unary or server-streaming message received without a slot.
    #[must_use]
    pub const fn slot_free_message_bytes(&self) -> usize {
        self.slot_free_message_bytes
    }

    /// Decode memory requests received without a slot may hold at once.
    #[must_use]
    pub const fn slot_free_budget_bytes(&self) -> usize {
        self.slot_free_budget_bytes
    }
}

impl Default for GrpcReceiveLimits {
    fn default() -> Self {
        Self::new(DEFAULT_GRPC_RECEIVE_SLOTS, DEFAULT_GRPC_RECEIVE_TIMEOUT)
    }
}

/// Tower layer that bounds how many gRPC requests a server receives at once.
///
/// There are two pools of the same size, so client streams cannot starve
/// single-message calls:
///
/// - A unary or server-streaming call claims a slot only once the gRPC
///   prefix of its message declares more than the slot-free allowance
///   ([`GrpcReceiveLimits::slot_free_message_bytes`]), or a compressed
///   message, whose decoded size the prefix does not give. Until then it
///   charges its decode memory to a process-wide budget
///   ([`GrpcReceiveLimits::slot_free_budget_bytes`]), and it claims a slot
///   as soon as the budget cannot cover it. It frees the slot or its charge
///   once its request body ends, before the handler runs. A long-lived
///   response stream holds no slot. A request that has not finished arriving
///   within the receive timeout of its stream opening fails with
///   `DEADLINE_EXCEEDED`, whether or not it holds a slot.
/// - A client-streaming or bidirectional call, including gRPC reflection,
///   claims a slot when its stream opens and keeps it until the client
///   half-closes or the call ends. A client stream that sends no whole
///   message for the receive timeout fails with `DEADLINE_EXCEEDED`.
///
/// When a pool is full, a new claim takes the oldest slot of the client
/// holding the most slots, provided that client holds more than the
/// requester; the evicted request fails with `UNAVAILABLE`. Otherwise the
/// new request is refused with `UNAVAILABLE`, and the rest of its body is
/// never read. One client therefore cannot lock the others out. A client is
/// the address that [`ClientAddressSource`] names.
///
/// Every clone shares the same slots, so one layer bounds the whole server.
#[derive(Clone, Debug)]
pub struct GrpcReceiveLimitLayer {
    pools: ReceivePools,
}

impl GrpcReceiveLimitLayer {
    /// Creates a layer whose slots are shared by every connection it wraps,
    /// telling clients apart by `client_address`.
    #[must_use]
    pub fn new(limits: GrpcReceiveLimits, client_address: ClientAddressSource) -> Self {
        Self {
            pools: ReceivePools {
                requests: ReceiveSlots::new(limits.slots_per_pool, ReceivePool::Request),
                client_streams: ReceiveSlots::new(limits.slots_per_pool, ReceivePool::ClientStream),
                receive_timeout: limits.receive_timeout,
                slot_free_message_bytes: limits.slot_free_message_bytes,
                slot_free_budget: SlotFreeBudget::new(limits.slot_free_budget_bytes),
                client_address,
            },
        }
    }
}

impl<S> Layer<S> for GrpcReceiveLimitLayer {
    type Service = GrpcReceiveLimit<S>;

    fn layer(&self, inner: S) -> Self::Service {
        GrpcReceiveLimit {
            inner,
            pools: self.pools.clone(),
        }
    }
}

/// The tower service that [`GrpcReceiveLimitLayer`] wraps around a router.
#[derive(Clone, Debug)]
pub struct GrpcReceiveLimit<S> {
    inner: S,
    pools: ReceivePools,
}

impl<S> Service<http::Request<Body>> for GrpcReceiveLimit<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>>,
{
    type Response = http::Response<Body>;
    type Error = S::Error;
    type Future = Either<Ready<Result<Self::Response, Self::Error>>, S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let pool = ReceivePool::for_path(request.uri().path());
        let client = client_address(&request, self.pools.client_address);
        let mut request = request;
        let (slot, response_cancellation) = match pool {
            ReceivePool::Request => {
                let claim = if let Some(charge) =
                    self.pools.slot_free_budget.charge(SLOT_FREE_BASE_BYTES)
                {
                    SlotClaim::SlotFree(SlotFreeClaim {
                        slots: Arc::clone(&self.pools.requests),
                        client,
                        slot_free_message_bytes: self.pools.slot_free_message_bytes,
                        charge,
                        charged_message_bytes: 0,
                    })
                } else {
                    let Some(slot) = admit(&self.pools.requests, pool, client) else {
                        return Either::Left(ready(Ok(too_many_requests().into_http())));
                    };
                    SlotClaim::Held(slot)
                };
                (claim, None)
            }
            ReceivePool::ClientStream => {
                let Some(slot) = admit(&self.pools.client_streams, pool, client) else {
                    return Either::Left(ready(Ok(too_many_requests().into_http())));
                };
                // A client stream's handler may never poll its request body
                // again, or may end successfully when it fails, so its
                // response learns of eviction and of receive failures through
                // the send stall layer.
                let cancellation =
                    ResponseCancellation::new(slot.eviction_token(), too_many_requests());
                request.extensions_mut().insert(cancellation.clone());
                (SlotClaim::Held(slot), Some(cancellation))
            }
        };
        let receive_timeout = self.pools.receive_timeout;
        // `call` runs inside the task that carries the request.
        let transport_reset = (pool == ReceivePool::ClientStream)
            .then(TransportReset::current)
            .flatten();
        let request = request.map(|body| {
            Body::new(ReceiveBoundBody {
                inner: body,
                state: ReceiveState::Receiving(Receiving::new(
                    slot,
                    receive_timeout,
                    transport_reset,
                )),
                pool,
                receive_timeout,
                response_cancellation,
            })
        });
        Either::Right(self.inner.call(request))
    }
}

/// Claims a slot of `slots` for a request from `client`, counting the
/// refusal or the eviction the claim causes. Returns `None` when refused.
fn admit(
    slots: &Arc<ReceiveSlots>,
    pool: ReceivePool,
    client: Option<ClientFairnessKey>,
) -> Option<ReceiveSlot> {
    let Some(admission) = slots.claim(client) else {
        metrics::counter!(RECEIVE_REFUSALS_METRIC, "pool" => pool.label()).increment(1);
        return None;
    };
    if admission.evicted_another {
        metrics::counter!(RECEIVE_EVICTIONS_METRIC, "pool" => pool.label()).increment(1);
    }
    Some(admission.slot)
}

/// The client a request counts against, as `source` names it.
fn client_address<B>(
    request: &http::Request<B>,
    source: ClientAddressSource,
) -> Option<ClientFairnessKey> {
    if let Some(peer) = serving::current_connection_peer()
        && peer.is_tls
    {
        return peer.remote_addr.map(ClientFairnessKey::Connection);
    }
    if let Some(tls) = request.extensions().get::<TlsConnectInfo<TcpConnectInfo>>() {
        return tls
            .get_ref()
            .remote_addr()
            .map(ClientFairnessKey::Connection);
    }
    match source {
        ClientAddressSource::Connection => {
            remote_address(request).map(ClientFairnessKey::Connection)
        }
        ClientAddressSource::ProxyHeader => match proxy_named_client(request.headers()) {
            Ok(client) => Some(client),
            Err(fallback) => {
                let peer = remote_address(request).map(ClientFairnessKey::Connection);
                let direct_health_check = fallback == ProxyHeaderFallback::Missing
                    && request.method() == http::Method::POST
                    && request.uri().path() == "/grpc.health.v1.Health/Check"
                    && matches!(
                        peer,
                        Some(ClientFairnessKey::Connection(addr))
                            if addr.ip().to_canonical().is_loopback()
                    );
                if !direct_health_check {
                    metrics::counter!(
                        PROXY_CLIENT_ADDRESS_FALLBACKS_METRIC,
                        "reason" => fallback.label()
                    )
                    .increment(1);
                }
                peer
            }
        },
    }
}

/// Why a request on a listener that trusts its proxy counts against the
/// proxy's own connection instead of the client the proxy names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProxyHeaderFallback {
    /// The request carries no [`PROXY_CLIENT_ADDRESS_HEADER`].
    Missing,
    /// The request carries the header more than once, or as a
    /// comma-separated list. Which value the proxy set is unknown, and a
    /// proxy that appends to the header rather than replacing it forwards
    /// the client's own value first.
    Repeated,
    /// The header is neither one `ip:port` address nor one bare IP address.
    Invalid,
}

impl ProxyHeaderFallback {
    const fn label(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Repeated => "repeated",
            Self::Invalid => "invalid",
        }
    }
}

/// The client that the single [`PROXY_CLIENT_ADDRESS_HEADER`] in `headers`
/// names: an `ip:port` connection, or a bare IP address.
fn proxy_named_client(headers: &http::HeaderMap) -> Result<ClientFairnessKey, ProxyHeaderFallback> {
    let mut fields = headers.get_all(PROXY_CLIENT_ADDRESS_HEADER).iter();
    let field = fields.next().ok_or(ProxyHeaderFallback::Missing)?;
    if fields.next().is_some() {
        return Err(ProxyHeaderFallback::Repeated);
    }
    let address = field.to_str().map_err(|_| ProxyHeaderFallback::Invalid)?;
    if address.contains(',') {
        return Err(ProxyHeaderFallback::Repeated);
    }
    if let Ok(socket) = address.parse::<SocketAddr>() {
        return Ok(ClientFairnessKey::Connection(socket));
    }
    address
        .parse::<IpAddr>()
        .map(ClientFairnessKey::Address)
        .map_err(|_| ProxyHeaderFallback::Invalid)
}

/// The remote address of the connection a request arrived on, preferring the
/// listener's task-local peer metadata over request extensions.
fn remote_address<B>(request: &http::Request<B>) -> Option<SocketAddr> {
    if let Some(peer) = serving::current_connection_peer() {
        return peer.remote_addr;
    }
    let extensions = request.extensions();
    extensions
        .get::<TcpConnectInfo>()
        .and_then(TcpConnectInfo::remote_addr)
        .or_else(|| {
            extensions
                .get::<TlsConnectInfo<TcpConnectInfo>>()
                .and_then(|tls| tls.get_ref().remote_addr())
        })
}

/// Server guidance for retrying a refused gRPC call.
#[derive(Clone, Copy, Debug)]
pub enum RetryPushback {
    /// Wait for a server-selected delay of 500 to 1,500 milliseconds.
    Backoff,
    /// Wait for this duration, rounded down to milliseconds and capped at `i32::MAX`.
    After(Duration),
    /// Stop retrying this call.
    DoNotRetry,
}

impl RetryPushback {
    /// Attaches gRPC retry pushback without changing the status code or details.
    #[must_use]
    pub fn apply(self, mut status: Status) -> Status {
        let delay_ms = match self {
            Self::Backoff => {
                i32::try_from(500 + RandomState::new().hash_one(()) % 1_001).unwrap_or(1_000)
            }
            Self::After(delay) => i32::try_from(delay.as_millis()).unwrap_or(i32::MAX),
            Self::DoNotRetry => -1,
        };
        status
            .metadata_mut()
            .insert("grpc-retry-pushback-ms", delay_ms.into());
        status
    }
}

fn too_many_requests() -> Status {
    RetryPushback::Backoff.apply(Status::unavailable(
        "server is receiving too many requests at once; retry with backoff",
    ))
}

#[derive(Clone, Debug)]
struct ReceivePools {
    requests: Arc<ReceiveSlots>,
    client_streams: Arc<ReceiveSlots>,
    receive_timeout: Duration,
    slot_free_message_bytes: usize,
    slot_free_budget: Arc<SlotFreeBudget>,
    client_address: ClientAddressSource,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReceivePool {
    /// Unary and server-streaming calls, whose client sends one message.
    Request,
    /// Client-streaming and bidirectional calls.
    ClientStream,
}

impl ReceivePool {
    fn for_path(path: &str) -> Self {
        if CLIENT_STREAMING_METHOD_PATHS.contains(&path) {
            Self::ClientStream
        } else {
            Self::Request
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::ClientStream => "client_stream",
        }
    }
}

/// A request body that holds its receive slot, once it has one, until it
/// ends.
struct ReceiveBoundBody {
    inner: Body,
    state: ReceiveState,
    pool: ReceivePool,
    receive_timeout: Duration,
    /// Where a client stream records why its request failed.
    response_cancellation: Option<ResponseCancellation>,
}

enum ReceiveState {
    Receiving(Receiving),
    Received,
    /// The request timed out or lost its slot, and the body reported it.
    Cancelled,
}

struct Receiving {
    slot: SlotClaim,
    deadline_at: Instant,
    /// Lazily allocated only if `inner.poll_frame` returns `Poll::Pending`,
    /// avoiding a timer allocation and wheel registration for unary requests
    /// whose body is already buffered.
    deadline: Option<Pin<Box<Sleep>>>,
    /// Lazily allocated only if `inner.poll_frame` returns `Poll::Pending`
    /// while the request holds a slot; ready polls check
    /// [`ReceiveSlot::is_evicted`] directly.
    evicted: Option<Pin<Box<WaitForCancellationFutureOwned>>>,
    /// Completes once the HTTP/2 stream or HTTP/1.1 connection that carries a
    /// client stream is reset. A handler that keeps polling the request, such
    /// as gRPC reflection, then sees it fail and drops it, which lets h2
    /// finish the stream's reset.
    transport_reset: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    boundaries: MessageBoundaries,
}

/// Whether a request holds its receive slot yet.
enum SlotClaim {
    Held(ReceiveSlot),
    /// A unary or server-streaming request whose decode memory the slot-free
    /// budget covers so far.
    SlotFree(SlotFreeClaim),
}

struct SlotFreeClaim {
    slots: Arc<ReceiveSlots>,
    client: Option<ClientFairnessKey>,
    slot_free_message_bytes: usize,
    /// Returned to the budget when the request ends or takes a slot.
    charge: BudgetCharge,
    /// The declared message length already in `charge`.
    charged_message_bytes: usize,
}

impl SlotClaim {
    const fn held(&self) -> Option<&ReceiveSlot> {
        match self {
            Self::Held(slot) => Some(slot),
            Self::SlotFree(_) => None,
        }
    }
}

impl Receiving {
    fn new(
        slot: SlotClaim,
        receive_timeout: Duration,
        transport_reset: Option<TransportReset>,
    ) -> Self {
        Self {
            slot,
            deadline_at: Instant::now() + receive_timeout,
            deadline: None,
            evicted: None,
            transport_reset: transport_reset.map(|reset| reset.wait_for_reset()),
            boundaries: MessageBoundaries::default(),
        }
    }

    /// Charges the slot-free budget for the message the body has declared,
    /// or claims a request-pool slot instead when the message is compressed,
    /// over the slot-free allowance, or more than the budget can cover.
    /// Returns `false` when the pool refuses the request.
    fn charge_declared_message(&mut self) -> bool {
        let declared = self.boundaries.largest_declared_length();
        let compressed = self.boundaries.declared_compressed();
        let SlotClaim::SlotFree(free) = &mut self.slot else {
            return true;
        };
        if !compressed
            && declared <= free.slot_free_message_bytes
            && free
                .charge
                .grow(declared.saturating_sub(free.charged_message_bytes))
        {
            free.charged_message_bytes = free.charged_message_bytes.max(declared);
            return true;
        }
        match admit(&free.slots, ReceivePool::Request, free.client) {
            Some(slot) => {
                self.slot = SlotClaim::Held(slot);
                true
            }
            None => false,
        }
    }
}

impl ReceiveBoundBody {
    /// Records `status` as the request's failure for its response.
    fn report(&self, status: Status) -> Status {
        if let Some(cancellation) = &self.response_cancellation {
            cancellation.fail(&status);
        }
        status
    }

    /// Ends the request because its receive deadline passed.
    fn time_out(&mut self) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        self.state = ReceiveState::Cancelled;
        metrics::counter!(RECEIVE_TIMEOUTS_METRIC, "pool" => self.pool.label()).increment(1);
        Poll::Ready(Some(Err(self.report(timeout_status(self.pool)))))
    }
}

impl http_body::Body for ReceiveBoundBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        let receiving = match &mut this.state {
            ReceiveState::Receiving(receiving) => receiving,
            ReceiveState::Received => return Pin::new(&mut this.inner).poll_frame(cx),
            ReceiveState::Cancelled => return Poll::Ready(None),
        };
        if receiving.slot.held().is_some_and(ReceiveSlot::is_evicted) {
            this.state = ReceiveState::Cancelled;
            return Poll::Ready(Some(Err(this.report(too_many_requests()))));
        }
        if let Some(reset) = &mut receiving.transport_reset
            && reset.as_mut().poll(cx).is_ready()
        {
            this.state = ReceiveState::Cancelled;
            return Poll::Ready(Some(Err(
                this.report(Status::cancelled("the response's stream was reset"))
            )));
        }
        // A frame that is ready only after the deadline arrived too late,
        // even though the timer below never had to wake the body.
        if Instant::now() >= receiving.deadline_at {
            return this.time_out();
        }
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                let completed = frame
                    .data_ref()
                    .map_or(0, |chunk| receiving.boundaries.completed_messages(chunk));
                if !receiving.charge_declared_message() {
                    this.state = ReceiveState::Cancelled;
                    return Poll::Ready(Some(Err(this.report(too_many_requests()))));
                }
                if this.inner.is_end_stream() {
                    this.state = ReceiveState::Received;
                } else if this.pool == ReceivePool::ClientStream && completed > 0 {
                    let next_deadline = Instant::now() + this.receive_timeout;
                    receiving.deadline_at = next_deadline;
                    if let Some(deadline) = &mut receiving.deadline {
                        deadline.as_mut().reset(next_deadline);
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(ended_or_failed) => {
                this.state = ReceiveState::Received;
                Poll::Ready(ended_or_failed)
            }
            Poll::Pending => {
                if let Some(slot) = receiving.slot.held() {
                    let evicted = receiving
                        .evicted
                        .get_or_insert_with(|| Box::pin(slot.evicted()));
                    if evicted.as_mut().poll(cx).is_ready() {
                        this.state = ReceiveState::Cancelled;
                        return Poll::Ready(Some(Err(this.report(too_many_requests()))));
                    }
                }
                let deadline = receiving.deadline.get_or_insert_with(|| {
                    Box::pin(tokio::time::sleep_until(receiving.deadline_at))
                });
                if deadline.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                this.time_out()
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        match self.state {
            ReceiveState::Cancelled => true,
            ReceiveState::Receiving { .. } | ReceiveState::Received => self.inner.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

fn timeout_status(pool: ReceivePool) -> Status {
    match pool {
        ReceivePool::Request => Status::deadline_exceeded("request did not arrive in time"),
        ReceivePool::ClientStream => {
            Status::deadline_exceeded("client stream sent no message for too long")
        }
    }
}

#[cfg(test)]
mod receive_limit_tests;

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeSet,
        net::{IpAddr, Ipv4Addr, SocketAddr},
    };

    use metrics_exporter_prometheus::PrometheusBuilder;
    use prost::Message as _;
    use prost_types::FileDescriptorSet;
    use tonic::transport::server::TcpConnectInfo;

    use super::{
        CLIENT_STREAMING_METHOD_PATHS, ClientAddressSource, ClientFairnessKey,
        PROXY_CLIENT_ADDRESS_HEADER, ProxyHeaderFallback, client_address, proxy_named_client,
    };

    const PROXY_CONNECTION: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 40_000);

    /// A request arriving on the proxy's connection, carrying one
    /// [`PROXY_CLIENT_ADDRESS_HEADER`] field per entry of `fields`.
    fn proxied_request(fields: &[&str]) -> Result<http::Request<()>, http::Error> {
        let mut builder = http::Request::builder();
        for field in fields {
            builder = builder.header(PROXY_CLIENT_ADDRESS_HEADER, *field);
        }
        let mut request = builder.body(())?;
        request.extensions_mut().insert(TcpConnectInfo {
            local_addr: None,
            remote_addr: Some(PROXY_CONNECTION),
        });
        Ok(request)
    }

    #[test]
    fn a_trusted_proxy_header_names_the_client() -> Result<(), Box<dyn std::error::Error>> {
        for (header, expected) in [
            // `ip:port` headers key the connection, bracketed or not.
            (
                "203.0.113.7:51234",
                ClientFairnessKey::Connection("203.0.113.7:51234".parse()?),
            ),
            (
                "[2001:db8::7]:443",
                ClientFairnessKey::Connection("[2001:db8::7]:443".parse()?),
            ),
            // Bare IP headers key the whole address, as GCP GXLB emits.
            (
                "203.0.113.7",
                ClientFairnessKey::Address("203.0.113.7".parse()?),
            ),
            (
                "2001:db8::1",
                ClientFairnessKey::Address("2001:db8::1".parse()?),
            ),
        ] {
            let request = proxied_request(&[header])?;
            assert_eq!(
                client_address(&request, ClientAddressSource::ProxyHeader),
                Some(expected)
            );
        }
        Ok(())
    }

    #[test]
    fn a_listener_that_trusts_no_proxy_ignores_the_header() -> Result<(), http::Error> {
        let request = proxied_request(&["203.0.113.7:51234"])?;
        assert_eq!(
            client_address(&request, ClientAddressSource::Connection),
            Some(ClientFairnessKey::Connection(PROXY_CONNECTION))
        );
        Ok(())
    }

    #[test]
    fn a_proxy_header_that_is_not_one_address_counts_the_connection() -> Result<(), http::Error> {
        let not_one_address: [&[&str]; 9] = [
            &[],
            &["203.0.113.7:"],
            &["client-1"],
            &[""],
            &[" 203.0.113.7:51234"],
            &["203.0.113.7:51234, 198.51.100.4:443"],
            &["203.0.113.7:51234,"],
            // A proxy that appends instead of replacing forwards the
            // client's value first.
            &["198.51.100.4:443", "203.0.113.7:51234"],
            &["203.0.113.7:51234", "203.0.113.7:51234"],
        ];
        for fields in not_one_address {
            let request = proxied_request(fields)?;
            assert_eq!(
                client_address(&request, ClientAddressSource::ProxyHeader),
                Some(ClientFairnessKey::Connection(PROXY_CONNECTION)),
                "{fields:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn trailing_whitespace_and_bracketed_bare_ip_fall_back_as_invalid() -> Result<(), http::Error> {
        // Strict parsing: a bare IP with trailing whitespace, or a bracketed
        // bare IPv6 address without a port, is neither one `ip:port` address
        // nor one bare IP address, so it falls back to the peer as `invalid`.
        for header in ["203.0.113.7 ", "[2001:db8::7]"] {
            let request = proxied_request(&[header])?;
            assert_eq!(
                proxy_named_client(request.headers()),
                Err(ProxyHeaderFallback::Invalid)
            );
        }
        Ok(())
    }

    #[test]
    fn proxy_header_fallbacks_are_counted_by_reason_without_the_address() -> Result<(), http::Error>
    {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let requests = [
            proxied_request(&[])?,
            proxied_request(&["198.51.100.4:443", "203.0.113.7:51234"])?,
            proxied_request(&["203.0.113.7:51234, 198.51.100.4:443"])?,
            proxied_request(&["203.0.113.7:"])?,
            // A bare IP is a valid client, not a fallback.
            proxied_request(&["203.0.113.7"])?,
            proxied_request(&["203.0.113.7:51234"])?,
        ];

        metrics::with_local_recorder(&recorder, || {
            for request in &requests {
                let _ = client_address(request, ClientAddressSource::ProxyHeader);
            }
            // A listener that trusts no proxy never reads the header.
            let _ = client_address(&requests[0], ClientAddressSource::Connection);
        });

        let exposition = handle.render();
        for expected in [
            "zinder_grpc_proxy_client_address_fallbacks_total{reason=\"missing\"} 1",
            "zinder_grpc_proxy_client_address_fallbacks_total{reason=\"repeated\"} 2",
            "zinder_grpc_proxy_client_address_fallbacks_total{reason=\"invalid\"} 1",
        ] {
            assert!(exposition.contains(expected), "{expected}\n{exposition}");
        }
        for address in ["203.0.113.7", "198.51.100.4", "127.0.0.1"] {
            assert!(!exposition.contains(address), "{exposition}");
        }
        Ok(())
    }

    #[test]
    fn only_headerless_loopback_health_checks_use_the_peer_without_a_proxy_fallback()
    -> Result<(), Box<dyn std::error::Error>> {
        use http::Method;

        use super::PROXY_CLIENT_ADDRESS_FALLBACKS_METRIC;

        let check = "/grpc.health.v1.Health/Check";
        let watch = "/grpc.health.v1.Health/Watch";
        let local = Some("127.0.0.1:1234");
        let remote = Some("192.0.2.1:5678");
        for (method, path, peer, headers, reason) in [
            (Method::POST, check, local, &[][..], None),
            (Method::POST, check, Some("[::1]:1234"), &[], None),
            (
                Method::POST,
                check,
                Some("[::ffff:127.0.0.1]:1234"),
                &[],
                None,
            ),
            (Method::POST, check, remote, &[], Some("missing")),
            (Method::POST, check, None, &[], Some("missing")),
            (Method::GET, check, local, &[], Some("missing")),
            (Method::POST, watch, local, &[], Some("missing")),
            (Method::POST, check, local, &["invalid"], Some("invalid")),
            (
                Method::POST,
                check,
                local,
                &["192.0.2.1:5678"; 2],
                Some("repeated"),
            ),
            (Method::POST, check, local, &["192.0.2.1:5678"], None),
        ] {
            let peer = peer.map(str::parse).transpose()?;
            let mut request = proxied_request(headers)?;
            *request.uri_mut() = path.parse()?;
            *request.method_mut() = method;
            request.extensions_mut().insert(TcpConnectInfo {
                local_addr: None,
                remote_addr: peer,
            });
            let recorder = PrometheusBuilder::new().build_recorder();
            let client = metrics::with_local_recorder(&recorder, || {
                client_address(&request, ClientAddressSource::ProxyHeader)
            });
            let expected = if let [address] = headers
                && reason.is_none()
            {
                Some(ClientFairnessKey::Connection(address.parse()?))
            } else {
                peer.map(ClientFairnessKey::Connection)
            };
            assert_eq!(client, expected);
            let scrape = recorder.handle().render();
            let counter = scrape
                .lines()
                .find(|line| line.starts_with(PROXY_CLIENT_ADDRESS_FALLBACKS_METRIC));
            let expected = reason.map(|reason| {
                format!("{PROXY_CLIENT_ADDRESS_FALLBACKS_METRIC}{{reason=\"{reason}\"}} 1")
            });
            assert_eq!(
                counter,
                expected.as_deref(),
                "{} {path} {peer:?} {headers:?}",
                request.method()
            );
        }
        Ok(())
    }

    /// Every client-streaming method a public server can register.
    #[test]
    fn client_streaming_paths_match_the_served_descriptors() -> Result<(), prost::DecodeError> {
        let descriptor_sets = [
            zinder_proto::ZINDER_V1_FILE_DESCRIPTOR_SET,
            zinder_proto::LIGHTWALLETD_COMPAT_FILE_DESCRIPTOR_SET,
            tonic_reflection::pb::v1::FILE_DESCRIPTOR_SET,
            tonic_reflection::pb::v1alpha::FILE_DESCRIPTOR_SET,
            tonic_health::pb::FILE_DESCRIPTOR_SET,
        ];
        let mut client_streaming = BTreeSet::new();
        for encoded in descriptor_sets {
            for file in FileDescriptorSet::decode(encoded)?.file {
                for service in &file.service {
                    for method in &service.method {
                        if method.client_streaming() {
                            client_streaming.insert(format!(
                                "/{}.{}/{}",
                                file.package(),
                                service.name(),
                                method.name()
                            ));
                        }
                    }
                }
            }
        }
        let listed = CLIENT_STREAMING_METHOD_PATHS
            .iter()
            .map(|path| (*path).to_owned())
            .collect::<BTreeSet<_>>();
        assert_eq!(listed, client_streaming);
        Ok(())
    }
}
