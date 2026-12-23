//! The connection loop that serves every public gRPC listener.
//!
//! tonic's own server spawns each HTTP/2 stream task on an executor that a
//! caller cannot choose, so nothing can end one stream whose client stops
//! reading. This loop applies the listener's transport policy and runs each
//! stream task so that its response can reset it ([`super::stream_reset`]).
//! Everything else follows tonic's server: every request carries its
//! connection's [`TcpConnectInfo`], a client's `grpc-timeout` bounds the time
//! until its response starts, and a shutdown sends `GOAWAY` to every
//! connection and waits for them to close.
//!
//! Each connection's writes are also bounded: a connection whose writes make
//! no progress for the listener's write stall timeout closes, because its
//! client has stopped reading every stream on it.

use std::{
    convert::Infallible,
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use hyper::body::Incoming;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    server::conn::auto,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
};
use tokio_rustls::{TlsAcceptor, server::TlsStream};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tonic::{
    body::Body,
    server::NamedService,
    service::{Routes, RoutesBuilder},
    transport::server::{Connected, TcpConnectInfo},
};
use tower::{
    Layer, Service, ServiceBuilder,
    layer::util::{Identity, Stack},
};

use super::{
    GrpcDeadline, GrpcProxyProtocol, HTTP2_KEEPALIVE_INTERVAL, HTTP2_KEEPALIVE_TIMEOUT,
    HTTP2_MAX_LOCAL_ERROR_RESETS, HTTP2_MAX_SEND_BUF_SIZE, MAX_CONCURRENT_STREAMS_PER_CONNECTION,
    RELEASE_PROBES_METRIC, SEND_STALLS_METRIC, grpc_timeout, proxy_protocol,
    public_status_route::PublicStatusRoute,
    release_gate::{
        DEFAULT_ENDED_STREAM_BUDGET_BYTES, EndedStreamBudget, EndedStreamStallWatch, GateObserver,
        ReleaseGate, ReleaseGatedBody, scope_deferred_response,
    },
    stream_reset::{ResettableStreams, resettable},
    tls::{HTTP1_ALPN, HTTP2_ALPN, ListenerTls, PublicGrpcTls, TLS_HANDSHAKE_TIMEOUT},
};

/// Peer address metadata scoped to a stream task alongside request-extension
/// `TcpConnectInfo` on plaintext connections.
#[derive(Clone, Copy, Debug)]
pub(super) struct ConnectionPeer {
    pub(super) remote_addr: Option<SocketAddr>,
    pub(super) is_tls: bool,
}

tokio::task_local! {
    static CURRENT_CONNECTION_PEER: ConnectionPeer;
}

pub(super) fn current_connection_peer() -> Option<ConnectionPeer> {
    CURRENT_CONNECTION_PEER.try_with(|peer| *peer).ok()
}
use crate::{
    PublicStatus,
    http_listener::{accept_failure_needs_backoff, connection_io::ConnectionIo},
};

/// Pause after a failed `accept` so descriptor exhaustion does not spin the
/// loop.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_secs(1);
const MAX_PENDING_PROXY_HEADERS: usize = 128;

/// A public gRPC listener's transport policy and the layers around its
/// services.
///
/// [`crate::public_grpc_server`] returns one. Add services with
/// [`Self::add_service`], then serve the [`PublicGrpcRouter`] it returns.
#[derive(Clone, Debug)]
pub struct PublicGrpcServer<L = Identity, T = Identity> {
    layers: ServiceBuilder<L>,
    transport_layers: ServiceBuilder<T>,
    accept_http1: bool,
    send_stall_timeout: Duration,
    write_stall_timeout: Duration,
    proxy_protocol: GrpcProxyProtocol,
    tls: Option<PublicGrpcTls>,
    public_status: Option<PublicStatus>,
    reflection: bool,
    gate_observer: GateObserver,
    ended_stream_budget: usize,
}

impl PublicGrpcServer {
    /// A server with no layers that resets a response's transport once it has
    /// held the response's data for `send_stall_timeout`, and closes a
    /// connection that writes too little for as long once a write blocks.
    pub(super) fn new(send_stall_timeout: Duration) -> Self {
        Self {
            layers: ServiceBuilder::new(),
            transport_layers: ServiceBuilder::new(),
            accept_http1: false,
            send_stall_timeout,
            write_stall_timeout: send_stall_timeout,
            proxy_protocol: GrpcProxyProtocol::default(),
            tls: None,
            public_status: None,
            reflection: true,
            gate_observer: GateObserver::default(),
            ended_stream_budget: DEFAULT_ENDED_STREAM_BUDGET_BYTES,
        }
    }

    /// Replaces the connection write stall timeout, so a test can tell the
    /// two bounds apart.
    #[cfg(test)]
    pub(super) const fn with_write_stall_timeout(mut self, write_stall_timeout: Duration) -> Self {
        self.write_stall_timeout = write_stall_timeout;
        self
    }

    /// Overrides the per-connection ended-stream byte budget so tests can
    /// exercise the probe fallback path or custom caps.
    #[cfg(test)]
    pub(super) const fn with_ended_stream_budget(mut self, ended_stream_budget: usize) -> Self {
        self.ended_stream_budget = ended_stream_budget;
        self
    }

    /// Reports to `gate_observer` when a response waits for its probe.
    #[cfg(test)]
    pub(super) fn with_gate_observer(mut self, gate_observer: GateObserver) -> Self {
        self.gate_observer = gate_observer;
        self
    }
}

impl<L, T> PublicGrpcServer<L, T> {
    /// Also accepts HTTP/1.1 connections, which gRPC-Web clients use.
    ///
    /// An HTTP/1.1 connection carries one response at a time, so a response
    /// whose client stops reading it closes its connection.
    #[must_use]
    pub fn accept_http1(mut self, accept_http1: bool) -> Self {
        self.accept_http1 = accept_http1;
        self
    }

    /// Requires PROXY prefaces from the configured TCP proxies. Use this with
    /// [`super::ClientAddressSource::Connection`] so requests use the forwarded
    /// connection address.
    #[must_use]
    pub fn with_proxy_protocol(mut self, protocol: GrpcProxyProtocol) -> Self {
        self.proxy_protocol = protocol;
        self
    }

    /// Enables TLS using the identity validated for this listener.
    #[must_use]
    pub fn with_tls(mut self, tls: Option<PublicGrpcTls>) -> Self {
        self.tls = tls;
        self
    }

    /// Answers `GET /status` with `status` on this listener, over HTTP/1.1
    /// and HTTP/2, before any gRPC layer sees the request. `None` leaves the
    /// path to the gRPC services, which do not serve it.
    ///
    /// The listener accepts HTTP/1.1 connections while it serves the status,
    /// even without [`Self::accept_http1`].
    #[must_use]
    pub fn with_public_status(mut self, status: Option<PublicStatus>) -> Self {
        self.public_status = status;
        self
    }

    /// Whether a supervised listener registers gRPC reflection v1, and
    /// v1alpha for `CompactTxStreamer`. Enabled by default.
    #[must_use]
    pub const fn with_reflection(mut self, reflection: bool) -> Self {
        self.reflection = reflection;
        self
    }

    /// Whether the listener registers gRPC reflection.
    pub(in crate::public_grpc_server) const fn reflection(&self) -> bool {
        self.reflection
    }

    /// Wraps every service in `layer`, inside the deadline and the layers added before it.
    #[must_use]
    pub fn layer<NewLayer>(self, layer: NewLayer) -> PublicGrpcServer<Stack<NewLayer, L>, T> {
        PublicGrpcServer {
            layers: self.layers.layer(layer),
            transport_layers: self.transport_layers,
            accept_http1: self.accept_http1,
            send_stall_timeout: self.send_stall_timeout,
            write_stall_timeout: self.write_stall_timeout,
            proxy_protocol: self.proxy_protocol,
            tls: self.tls,
            public_status: self.public_status,
            reflection: self.reflection,
            gate_observer: self.gate_observer,
            ended_stream_budget: self.ended_stream_budget,
        }
    }

    /// Wraps the deadline and services in a transport adapter, inside
    /// transport adapters added before it. Use this for HTTP translation
    /// that also needs to format a gRPC timeout response.
    #[must_use]
    pub fn transport_layer<NewLayer>(
        self,
        layer: NewLayer,
    ) -> PublicGrpcServer<L, Stack<NewLayer, T>> {
        PublicGrpcServer {
            layers: self.layers,
            transport_layers: self.transport_layers.layer(layer),
            accept_http1: self.accept_http1,
            send_stall_timeout: self.send_stall_timeout,
            write_stall_timeout: self.write_stall_timeout,
            proxy_protocol: self.proxy_protocol,
            tls: self.tls,
            public_status: self.public_status,
            reflection: self.reflection,
            gate_observer: self.gate_observer,
            ended_stream_budget: self.ended_stream_budget,
        }
    }

    /// Starts the listener's router with `service`.
    pub fn add_service<S>(self, service: S) -> PublicGrpcRouter<L, T>
    where
        S: Service<http::Request<Body>, Error = Infallible>
            + NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Response: axum::response::IntoResponse,
        S::Future: Send + 'static,
    {
        PublicGrpcRouter {
            server: self,
            routes: RoutesBuilder::default(),
        }
        .add_service(service)
    }
}

/// The services of a public gRPC listener, ready to serve.
#[derive(Debug)]
pub struct PublicGrpcRouter<L = Identity, T = Identity> {
    server: PublicGrpcServer<L, T>,
    routes: RoutesBuilder,
}

impl<L, T> PublicGrpcRouter<L, T> {
    /// Adds `service` to the listener.
    #[must_use]
    pub fn add_service<S>(mut self, service: S) -> Self
    where
        S: Service<http::Request<Body>, Error = Infallible>
            + NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Response: axum::response::IntoResponse,
        S::Future: Send + 'static,
    {
        self.routes.add_service(service);
        self
    }
}

impl<L, T, InnerBody> PublicGrpcRouter<L, T>
where
    L: Layer<Routes>,
    L::Service: Service<http::Request<Body>, Response = http::Response<InnerBody>>,
    <L::Service as Service<http::Request<Body>>>::Error: 'static,
    <L::Service as Service<http::Request<Body>>>::Future: Send + 'static,
    InnerBody: http_body::Body<Data = Bytes> + Send + 'static,
    InnerBody::Error: Into<axum::BoxError>,
    T: Layer<GrpcDeadline<L::Service>>,
{
    /// Binds `addr` and serves until `signal` completes.
    ///
    /// Once `signal` completes, the listener stops accepting connections,
    /// sends `GOAWAY` on every open one, and returns after they have closed.
    ///
    /// # Errors
    ///
    /// Returns an error when `addr` cannot be bound.
    pub async fn serve_with_shutdown<ResponseBody>(
        self,
        addr: SocketAddr,
        signal: impl Future<Output = ()>,
    ) -> io::Result<()>
    where
        T::Service: Service<http::Request<Body>, Response = http::Response<ResponseBody>>
            + Clone
            + Send
            + 'static,
        <T::Service as Service<http::Request<Body>>>::Future: Send + 'static,
        <T::Service as Service<http::Request<Body>>>::Error: Into<axum::BoxError>,
        ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
        ResponseBody::Error: Into<axum::BoxError>,
    {
        let listener = TcpListener::bind(addr).await?;
        self.serve_with_incoming_shutdown(listener, signal).await
    }

    /// Serves the connections `listener` accepts until the process stops.
    ///
    /// # Errors
    ///
    /// Never returns an error; the result matches the other serve methods.
    pub async fn serve_with_incoming<ResponseBody>(self, listener: TcpListener) -> io::Result<()>
    where
        T::Service: Service<http::Request<Body>, Response = http::Response<ResponseBody>>
            + Clone
            + Send
            + 'static,
        <T::Service as Service<http::Request<Body>>>::Future: Send + 'static,
        <T::Service as Service<http::Request<Body>>>::Error: Into<axum::BoxError>,
        ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
        ResponseBody::Error: Into<axum::BoxError>,
    {
        self.serve_with_incoming_shutdown(listener, std::future::pending())
            .await
    }

    /// Serves the connections `listener` accepts until `signal` completes,
    /// shutting down as [`Self::serve_with_shutdown`] does.
    ///
    /// # Errors
    ///
    /// Never returns an error; the result matches the other serve methods.
    pub async fn serve_with_incoming_shutdown<ResponseBody>(
        self,
        listener: TcpListener,
        signal: impl Future<Output = ()>,
    ) -> io::Result<()>
    where
        T::Service: Service<http::Request<Body>, Response = http::Response<ResponseBody>>
            + Clone
            + Send
            + 'static,
        <T::Service as Service<http::Request<Body>>>::Future: Send + 'static,
        <T::Service as Service<http::Request<Body>>>::Error: Into<axum::BoxError>,
        ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
        ResponseBody::Error: Into<axum::BoxError>,
    {
        let routes = self.routes.routes().prepare();
        let middleware = self.server.layers.service(routes);
        let accept_http1 = self.server.accept_http1 || self.server.public_status.is_some();
        let service = PublicStatusRoute::new(
            self.server
                .transport_layers
                .service(GrpcDeadline::new(middleware)),
            self.server.public_status,
        );
        let drain = CancellationToken::new();
        let tls = self
            .server
            .tls
            .map(|settings| ListenerTls::start(settings, accept_http1, drain.clone()));
        // Preserve tonic's `request.remote_addr()` contract for services that
        // read `TcpConnectInfo` directly from request extensions.
        let attach_plain_connect_info = true;
        let connections = Connections {
            builder: connection_builder(
                accept_http1 || tls.is_some(),
                self.server.send_stall_timeout,
            ),
            send_stall_timeout: self.server.send_stall_timeout,
            write_stall_timeout: self.server.write_stall_timeout,
            pending_proxy_headers: Arc::new(Semaphore::new(MAX_PENDING_PROXY_HEADERS)),
            proxy_protocol: self.server.proxy_protocol,
            tls,
            gate_state: Arc::new(GateState {
                observer: self.server.gate_observer,
                release_probes: metrics::counter!(RELEASE_PROBES_METRIC),
                ended_stream_budget: self.server.ended_stream_budget,
                attach_plain_connect_info,
            }),
        };
        connections.serve(listener, service, signal, drain).await;
        Ok(())
    }
}

/// Shared release-gate state shared across every connection and request of one listener.
struct GateState {
    observer: GateObserver,
    release_probes: metrics::Counter,
    ended_stream_budget: usize,
    attach_plain_connect_info: bool,
}

/// How the listener serves each connection it accepts.
struct Connections {
    builder: auto::Builder<ResettableStreams>,
    send_stall_timeout: Duration,
    write_stall_timeout: Duration,
    pending_proxy_headers: Arc<Semaphore>,
    tls: Option<Arc<ListenerTls>>,
    proxy_protocol: GrpcProxyProtocol,
    gate_state: Arc<GateState>,
}

impl Connections {
    async fn serve<S, ResponseBody>(
        self,
        listener: TcpListener,
        service: S,
        shutdown: impl Future<Output = ()>,
        drain: CancellationToken,
    ) where
        S: Service<http::Request<Body>, Response = http::Response<ResponseBody>>
            + Clone
            + Send
            + 'static,
        S::Future: Send + 'static,
        S::Error: Into<axum::BoxError>,
        ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
        ResponseBody::Error: Into<axum::BoxError>,
    {
        let connections = TaskTracker::new();
        // A caller that drops this future before `shutdown` completes still
        // drains the connections it accepted, as tonic's server does.
        let _drain_on_drop = drain.clone().drop_guard();
        let mut shutdown = std::pin::pin!(shutdown);
        loop {
            let accepted = tokio::select! {
                accepted = listener.accept() => accepted,
                () = &mut shutdown => break,
            };
            let (stream, peer) = match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    if !accept_failure_needs_backoff(&error, "grpc_accept_failed") {
                        continue;
                    }
                    tokio::select! {
                        () = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => continue,
                        () = &mut shutdown => break,
                    }
                }
            };
            self.spawn(&connections, (stream, peer), service.clone(), &drain);
        }

        drop(listener);
        drain.cancel();
        connections.close();
        connections.wait().await;
    }

    fn spawn<S, ResponseBody>(
        &self,
        tracker: &TaskTracker,
        (mut stream, peer): (TcpStream, SocketAddr),
        service: S,
        drain: &CancellationToken,
    ) where
        S: Service<http::Request<Body>, Response = http::Response<ResponseBody>>
            + Clone
            + Send
            + 'static,
        S::Future: Send + 'static,
        S::Error: Into<axum::BoxError>,
        ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
        ResponseBody::Error: Into<axum::BoxError>,
    {
        let proxy_header = if self.proxy_protocol.is_enabled() {
            if !self.proxy_protocol.trusts(peer.ip()) {
                return;
            }
            let Ok(permit) = Arc::clone(&self.pending_proxy_headers).try_acquire_owned() else {
                return;
            };
            Some(permit)
        } else {
            None
        };
        let tls = self.tls.clone();
        disable_nagle(&stream);
        let connection_drain = drain.clone();
        let builder = self.builder.clone();
        let gate_state = Arc::clone(&self.gate_state);
        let send_stall_timeout = self.send_stall_timeout;
        let write_stall_timeout = self.write_stall_timeout;
        tracker.spawn(resettable(
            async move {
                let Some(remote_addr) =
                    proxied_address(&mut stream, peer, proxy_header, &connection_drain).await
                else {
                    return;
                };
                let connect_info = TcpConnectInfo {
                    local_addr: stream.local_addr().ok(),
                    remote_addr: Some(remote_addr),
                };
                let ended_budget = Arc::new(EndedStreamBudget::new(gate_state.ended_stream_budget));
                let conn_gate = ConnectionGate {
                    state: gate_state,
                    ended_budget,
                    send_stall_timeout,
                    drain: connection_drain,
                };
                if let Some(tls) = tls {
                    let stream = tls
                        .accept(
                            GrpcSocket {
                                io: TokioIo::new(ConnectionIo::new(
                                    TokioIo::new(stream),
                                    write_stall_timeout,
                                    None,
                                )),
                                connect_info,
                            },
                            &conn_gate.drain,
                        )
                        .await;
                    if let Some(stream) = stream {
                        serve_tls_connection(builder, stream, service, conn_gate).await;
                    }
                } else {
                    serve_plain_connection(
                        builder,
                        (stream, connect_info),
                        service,
                        conn_gate,
                        write_stall_timeout,
                    )
                    .await;
                }
            },
            send_stall_timeout,
        ));
    }
}

async fn serve_plain_connection<S, ResponseBody>(
    builder: auto::Builder<ResettableStreams>,
    (stream, connect_info): (TcpStream, TcpConnectInfo),
    service: S,
    conn_gate: ConnectionGate,
    write_stall_timeout: Duration,
) where
    S: Service<http::Request<Body>, Response = http::Response<ResponseBody>>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    S::Error: Into<axum::BoxError>,
    ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
    ResponseBody::Error: Into<axum::BoxError>,
{
    let peer = ConnectionPeer {
        remote_addr: connect_info.remote_addr(),
        is_tls: false,
    };
    let plain_connect_info = conn_gate
        .state
        .attach_plain_connect_info
        .then_some(connect_info);
    let requests = connection_service(
        service,
        peer,
        plain_connect_info,
        Arc::new(ConnectionReleaseGate {
            state: Arc::clone(&conn_gate.state),
            ended_budget: Arc::clone(&conn_gate.ended_budget),
        }),
    );
    serve_connection(
        builder,
        ConnectionIo::new(TokioIo::new(stream), write_stall_timeout, None),
        requests,
        conn_gate,
    )
    .await;
}

fn disable_nagle(stream: &TcpStream) {
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(
            target: "zinder::runtime",
            event = "grpc_nodelay_failed",
            error = %error,
            "failed to disable Nagle's algorithm on a gRPC connection"
        );
    }
}

async fn proxied_address(
    stream: &mut TcpStream,
    peer: SocketAddr,
    proxy_header: Option<OwnedSemaphorePermit>,
    drain: &CancellationToken,
) -> Option<SocketAddr> {
    let Some(_permit) = proxy_header else {
        return Some(peer);
    };
    tokio::select! {
        client = Box::pin(proxy_protocol::read_client(stream, peer)) => client.ok(),
        () = drain.cancelled() => None,
    }
}

impl ListenerTls {
    async fn accept(
        &self,
        socket: GrpcSocket,
        drain: &CancellationToken,
    ) -> Option<TlsStream<GrpcSocket>> {
        let _slot = self.handshakes.try_acquire().ok()?;
        let acceptor = TlsAcceptor::from(self.config());
        let handshake = tokio::select! {
            biased;
            () = drain.cancelled() => return None,
            handshake = tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(socket)) => handshake,
        };
        match handshake {
            Ok(Ok(stream)) => Some(stream),
            Ok(Err(error)) => {
                tracing::debug!(target: "zinder::runtime", event = "grpc_tls_handshake_failed", %error);
                None
            }
            Err(_) => {
                tracing::debug!(target: "zinder::runtime", event = "grpc_tls_handshake_timed_out");
                None
            }
        }
    }
}

struct ConnectionGate {
    state: Arc<GateState>,
    ended_budget: Arc<EndedStreamBudget>,
    send_stall_timeout: Duration,
    drain: CancellationToken,
}

struct ConnectionReleaseGate {
    state: Arc<GateState>,
    ended_budget: Arc<EndedStreamBudget>,
}

async fn serve_tls_connection<S, ResponseBody>(
    builder: auto::Builder<ResettableStreams>,
    stream: TlsStream<GrpcSocket>,
    service: S,
    conn_gate: ConnectionGate,
) where
    S: Service<http::Request<Body>, Response = http::Response<ResponseBody>>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    S::Error: Into<axum::BoxError>,
    ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
    ResponseBody::Error: Into<axum::BoxError>,
{
    let builder = match stream.get_ref().1.alpn_protocol() {
        Some(HTTP2_ALPN) => builder.http2_only(),
        Some(HTTP1_ALPN) => builder.http1_only(),
        _ => return,
    };
    let connect_info = stream.connect_info();
    let peer = ConnectionPeer {
        remote_addr: connect_info.get_ref().remote_addr(),
        is_tls: true,
    };
    let requests = connection_service(
        service,
        peer,
        Some(connect_info),
        Arc::new(ConnectionReleaseGate {
            state: Arc::clone(&conn_gate.state),
            ended_budget: Arc::clone(&conn_gate.ended_budget),
        }),
    );
    serve_connection(builder, TokioIo::new(stream), requests, conn_gate).await;
}

struct GrpcSocket {
    io: TokioIo<ConnectionIo<TokioIo<TcpStream>>>,
    connect_info: TcpConnectInfo,
}

impl Connected for GrpcSocket {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.connect_info.clone()
    }
}

impl AsyncRead for GrpcSocket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for GrpcSocket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }
}

/// Serves one connection until it closes, starting a graceful shutdown once
/// `drain` is cancelled.
#[allow(
    clippy::significant_drop_tightening,
    reason = "the connection must stay alive across the select that drives it"
)]
async fn serve_connection<I, S, RespBody>(
    builder: auto::Builder<ResettableStreams>,
    io: I,
    requests: S,
    conn_gate: ConnectionGate,
) where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
    S: hyper::service::Service<
            http::Request<Incoming>,
            Response = http::Response<RespBody>,
            Error = axum::BoxError,
        >,
    S::Future: Send + 'static,
    RespBody: http_body::Body<Data = Bytes> + Send + 'static,
    RespBody::Error: Into<axum::BoxError>,
{
    let mut connection = std::pin::pin!(builder.serve_connection(io, requests));
    let mut budget_stall = EndedStreamStallWatch::new(conn_gate.send_stall_timeout);
    let mut draining = false;
    loop {
        tokio::select! {
            outcome = std::future::poll_fn(|cx| match connection.as_mut().poll(cx) {
                Poll::Ready(outcome) => Poll::Ready(Ok(outcome)),
                Poll::Pending => {
                    if budget_stall.poll_stalled(&conn_gate.ended_budget, cx) {
                        Poll::Ready(Err(()))
                    } else {
                        Poll::Pending
                    }
                }
            }) => {
                match outcome {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => {
                        tracing::debug!(
                            target: "zinder::runtime",
                            event = "grpc_connection_closed",
                            error = %error,
                            "gRPC connection ended with an error"
                        );
                    }
                    Err(()) => {
                        metrics::counter!(SEND_STALLS_METRIC).increment(1);
                        tracing::debug!(
                            target: "zinder::runtime",
                            event = "grpc_connection_budget_stalled",
                            "gRPC connection closed after budgeted ended-stream bytes stalled"
                        );
                    }
                }
                break;
            }
            () = conn_gate.drain.cancelled(), if !draining => {
                draining = true;
                connection.as_mut().graceful_shutdown();
            }
        }
    }
}

/// The HTTP/2 and HTTP/1.1 settings of every public listener connection.
fn connection_builder(
    accept_http1: bool,
    send_stall_timeout: Duration,
) -> auto::Builder<ResettableStreams> {
    let mut builder = auto::Builder::new(ResettableStreams::new(send_stall_timeout));
    if !accept_http1 {
        builder = builder.http2_only();
    }
    builder
        .http2()
        .timer(TokioTimer::new())
        .max_concurrent_streams(MAX_CONCURRENT_STREAMS_PER_CONNECTION)
        .max_send_buf_size(HTTP2_MAX_SEND_BUF_SIZE)
        .keep_alive_interval(HTTP2_KEEPALIVE_INTERVAL)
        .keep_alive_timeout(HTTP2_KEEPALIVE_TIMEOUT)
        .max_local_error_reset_streams(HTTP2_MAX_LOCAL_ERROR_RESETS);
    // hyper enforces its HTTP/1.1 header read timeout only with a timer.
    builder.http1().timer(TokioTimer::new());
    builder
}

/// Adapts `service` to one connection.
///
/// Plaintext connections retain `TcpConnectInfo` in request extensions for
/// `request.remote_addr()` and scope `peer` via task-local inside
/// [`GateFuture`]. TLS connections retain `TlsConnectInfo` in request
/// extensions. Each response is returned unboxed inside [`ReleaseGatedBody`].
fn connection_service<S, ResponseBody, C>(
    service: S,
    peer: ConnectionPeer,
    tls_connect_info: Option<C>,
    conn_gate: Arc<ConnectionReleaseGate>,
) -> impl hyper::service::Service<
    http::Request<Incoming>,
    Response = http::Response<ReleaseGatedBody<Body>>,
    Error = axum::BoxError,
    Future: Send + 'static,
>
where
    C: Clone + Send + Sync + 'static,
    S: Service<http::Request<Body>, Response = http::Response<ResponseBody>>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    S::Error: Into<axum::BoxError>,
    ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
    ResponseBody::Error: Into<axum::BoxError>,
{
    hyper::service::service_fn(move |request: http::Request<Incoming>| {
        let mut request = request.map(Body::new);
        if let Some(connect_info) = &tls_connect_info {
            request.extensions_mut().insert(connect_info.clone());
        }
        let probe_window = request.version() == http::Version::HTTP_2;
        let native_http2_grpc = probe_window
            && request
                .headers()
                .get(http::header::CONTENT_TYPE)
                .is_some_and(|content_type| {
                    let bytes = content_type.as_bytes();
                    bytes == b"application/grpc" || bytes.starts_with(b"application/grpc+")
                });
        GateFuture {
            state: GateFutureState::Readying {
                service: service.clone(),
                request: Some(request),
            },
            peer,
            probe_window,
            native_http2_grpc,
            chunk_in_gate: false,
            conn_gate: Arc::clone(&conn_gate),
        }
    })
}

enum GateFutureState<S, F> {
    Readying {
        service: S,
        request: Option<http::Request<Body>>,
    },
    Calling(Pin<Box<F>>),
    Done,
}

/// Polls one listener request with [`ConnectionPeer`] and deferred call-body
/// handoff active, returning an unboxed [`ReleaseGatedBody`].
struct GateFuture<S: Service<http::Request<Body>>> {
    state: GateFutureState<S, S::Future>,
    peer: ConnectionPeer,
    probe_window: bool,
    native_http2_grpc: bool,
    chunk_in_gate: bool,
    conn_gate: Arc<ConnectionReleaseGate>,
}

impl<S: Service<http::Request<Body>>> Unpin for GateFuture<S> {}

impl<S, ResponseBody> Future for GateFuture<S>
where
    S: Service<http::Request<Body>, Response = http::Response<ResponseBody>> + 'static,
    S::Future: Send + 'static,
    S::Error: Into<axum::BoxError>,
    ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
    ResponseBody::Error: Into<axum::BoxError>,
{
    type Output = Result<http::Response<ReleaseGatedBody<Body>>, axum::BoxError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let (polled, handoff) = CURRENT_CONNECTION_PEER.sync_scope(this.peer, || {
            scope_deferred_response(this.native_http2_grpc, || {
                loop {
                    match &mut this.state {
                        GateFutureState::Readying { service, request } => {
                            match service.poll_ready(cx) {
                                Poll::Pending => return Poll::Pending,
                                Poll::Ready(Err(error)) => {
                                    this.state = GateFutureState::Done;
                                    return Poll::Ready(Err(error.into()));
                                }
                                Poll::Ready(Ok(())) => {
                                    let Some(request) = request.take() else {
                                        this.state = GateFutureState::Done;
                                        return Poll::Ready(Err(Box::new(io::Error::other(
                                            "request polled after completion",
                                        ))));
                                    };
                                    let future = service.call(request);
                                    this.state = GateFutureState::Calling(Box::pin(future));
                                }
                            }
                        }
                        GateFutureState::Calling(future) => {
                            return match future.as_mut().poll(cx) {
                                Poll::Pending => Poll::Pending,
                                Poll::Ready(outcome) => {
                                    this.state = GateFutureState::Done;
                                    Poll::Ready(grpc_timeout::transport_response(outcome))
                                }
                            };
                        }
                        GateFutureState::Done => {
                            return Poll::Ready(Err(Box::new(io::Error::other(
                                "response future polled after completion",
                            ))));
                        }
                    }
                }
            })
        });
        this.chunk_in_gate |= handoff.chunk_in_gate;
        match polled {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(response)) => {
                let gate = ReleaseGate {
                    probe_window: this.probe_window,
                    observer: this.conn_gate.state.observer.clone(),
                    release_probes: this.conn_gate.state.release_probes.clone(),
                    ended_budget: Arc::clone(&this.conn_gate.ended_budget),
                };
                let handoff = super::release_gate::DeferredHandoff {
                    chunk_in_gate: this.chunk_in_gate,
                    ..handoff
                };
                Poll::Ready(Ok(gate.apply_with(response, handoff)))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod vectored_write_tests {
    use std::{future::poll_fn, io::IoSlice};

    use eyre::{Result, ensure};
    use rcgen::generate_simple_self_signed;
    use rustls::{ClientConfig, RootCertStore, crypto::aws_lc_rs};
    use tokio::io::AsyncReadExt as _;
    use tokio_rustls::TlsConnector;

    use super::*;
    use crate::{ClientAddressSource, QueryTlsSection, SecretInput};

    async fn loopback_pair(write_stall_timeout: Duration) -> Result<(GrpcSocket, TcpStream)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (accepted, client) = tokio::try_join!(listener.accept(), TcpStream::connect(addr))?;
        let (server_stream, peer) = accepted;
        let connect_info = TcpConnectInfo {
            local_addr: server_stream.local_addr().ok(),
            remote_addr: Some(peer),
        };
        let socket = GrpcSocket {
            io: TokioIo::new(ConnectionIo::new(
                TokioIo::new(server_stream),
                write_stall_timeout,
                None,
            )),
            connect_info,
        };
        Ok((socket, client))
    }

    #[tokio::test]
    async fn grpc_socket_reports_and_coalesces_vectored_writes() -> Result<()> {
        let (mut socket, mut client) = loopback_pair(Duration::from_secs(5)).await?;
        assert!(AsyncWrite::is_write_vectored(&socket));

        let first = b"first-slice-";
        let second = b"second-slice-";
        let third = b"third-slice";
        let expected = [first.as_slice(), second.as_slice(), third.as_slice()].concat();
        let written = poll_fn(|cx| {
            Pin::new(&mut socket).poll_write_vectored(
                cx,
                &[
                    IoSlice::new(first),
                    IoSlice::new(second),
                    IoSlice::new(third),
                ],
            )
        })
        .await?;
        assert_eq!(written, expected.len());

        let mut received = vec![0_u8; expected.len()];
        client.read_exact(&mut received).await?;
        assert_eq!(received, expected);
        Ok(())
    }

    #[tokio::test]
    async fn tls_stream_over_grpc_socket_forwards_vectored_writes() -> Result<()> {
        let (socket, client_tcp) = loopback_pair(Duration::from_secs(5)).await?;
        let certified = generate_simple_self_signed(vec!["127.0.0.1".to_owned()])?;
        let tls_settings = PublicGrpcTls::resolve(
            "query",
            QueryTlsSection {
                cert_pem: Some(SecretInput::new(certified.cert.pem()).map_err(|e| eyre::eyre!(e))?),
                key_pem: Some(
                    SecretInput::new(certified.signing_key.serialize_pem())
                        .map_err(|e| eyre::eyre!(e))?,
                ),
                ..QueryTlsSection::default()
            },
            ClientAddressSource::Connection,
        )?;
        let drain = CancellationToken::new();
        let listener_tls = ListenerTls::start(tls_settings, false, drain.clone());

        let mut roots = RootCertStore::empty();
        roots.add(certified.cert.der().clone())?;
        let mut client_config =
            ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
                .with_protocol_versions(&[&rustls::version::TLS13])?
                .with_root_certificates(roots)
                .with_no_client_auth();
        client_config.alpn_protocols = vec![HTTP2_ALPN.to_vec()];
        let connector = TlsConnector::from(Arc::new(client_config));

        let (server_tls, client_tls) = tokio::join!(
            listener_tls.accept(socket, &drain),
            connector.connect("127.0.0.1".try_into()?, client_tcp),
        );
        let mut server_tls = server_tls.ok_or_else(|| eyre::eyre!("TLS handshake failed"))?;
        let mut client_tls = client_tls?;
        assert!(AsyncWrite::is_write_vectored(server_tls.get_ref().0));

        let part_a = vec![0xA1_u8; 4096];
        let part_b = vec![0xB2_u8; 8192];
        let part_c = vec![0xC3_u8; 2048];
        let mut expected = Vec::with_capacity(part_a.len() + part_b.len() + part_c.len());
        expected.extend_from_slice(&part_a);
        expected.extend_from_slice(&part_b);
        expected.extend_from_slice(&part_c);

        let server_task = tokio::spawn(async move {
            let written = poll_fn(|cx| {
                Pin::new(&mut server_tls).poll_write_vectored(
                    cx,
                    &[
                        IoSlice::new(&part_a),
                        IoSlice::new(&part_b),
                        IoSlice::new(&part_c),
                    ],
                )
            })
            .await?;
            poll_fn(|cx| Pin::new(&mut server_tls).poll_flush(cx)).await?;
            Ok::<_, eyre::Report>(written)
        });

        let mut received = vec![0_u8; expected.len()];
        client_tls.read_exact(&mut received).await?;
        let written = server_task.await??;
        assert_eq!(written, expected.len());
        assert_eq!(received, expected);
        drain.cancel();
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn vectored_write_preserves_connection_write_stall_bound() -> Result<()> {
        let stall = Duration::from_secs(1);
        let (mut socket, _client) = loopback_pair(stall).await?;
        let chunk_a = vec![0x11_u8; 32 * 1024];
        let chunk_b = vec![0x22_u8; 32 * 1024];
        let slices = [IoSlice::new(&chunk_a), IoSlice::new(&chunk_b)];

        let mut blocked = false;
        for _ in 0..4096 {
            let outcome =
                poll_fn(
                    |cx| match Pin::new(&mut socket).poll_write_vectored(cx, &slices) {
                        Poll::Ready(result) => Poll::Ready(Some(result)),
                        Poll::Pending => Poll::Ready(None),
                    },
                )
                .await;
            match outcome {
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(error.into()),
                None => {
                    blocked = true;
                    break;
                }
            }
        }
        ensure!(blocked, "loopback TCP buffer never saturated");

        tokio::time::advance(stall).await;
        let result = poll_fn(|cx| Pin::new(&mut socket).poll_write_vectored(cx, &slices)).await;
        let error = result
            .err()
            .ok_or_else(|| eyre::eyre!("expected write stall timeout"))?;
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        Ok(())
    }
}
