use std::{
    convert::Infallible,
    future::Future,
    marker::PhantomData,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures_util::future::Either;
use http::{Request, Response};
use tokio::net::TcpListener;
use tonic::{Status, body::Body, server::NamedService};
use tower::{Layer, Service, ServiceBuilder};
use zinder_proto::compat::lightwalletd::compact_tx_streamer_server::SERVICE_NAME;

use zinder_core::{Network, wire::encode_zinder_native_chain_name};
use zinder_runtime::{
    ClientAddressSource, CorsOrigins, GrpcProxyProtocol, OpsServer, PublicGrpcTls, PublicStatus,
    RangeAdmissionPolicy, Readiness, WalletRpcMetricsLayer, is_grpc_web_request,
};

use super::config::{LightwalletdConfig, LightwalletdConfigError};

pub(super) mod unary_deadline;

pub(super) fn bind(addr: SocketAddr) -> Result<(TcpListener, SocketAddr), LightwalletdConfigError> {
    let listen_error = |source| LightwalletdConfigError::Listen { addr, source };
    let listener = std::net::TcpListener::bind(addr).map_err(listen_error)?;
    listener.set_nonblocking(true).map_err(listen_error)?;
    let listener = TcpListener::from_std(listener).map_err(listen_error)?;
    let bound_addr = listener.local_addr().map_err(listen_error)?;
    Ok((listener, bound_addr))
}

type GrpcServer = Pin<Box<dyn Future<Output = Result<(), std::io::Error>> + Send>>;

pub(super) fn serve<S>(
    runtime: &zinder_runtime::SupervisedRuntime,
    wallet_service: S,
    incoming: TcpListener,
    config: &LightwalletdConfig,
    readiness: &zinder_runtime::Readiness,
) -> Result<GrpcServer, tonic_reflection::server::Error>
where
    S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    let listener = BrowserListener {
        grpc_web: config.grpc_web,
        cors_origins: &config.cors_origins,
        client_address: config.client_address_source,
        proxy_protocol: config.proxy_protocol.clone(),
        tls: config.tls.as_ref(),
        range_admission: config.range_admission.clone(),
        public_status: config
            .public_routes
            .status
            .then(|| public_status(config.network, readiness)),
        reflection: config.public_routes.reflection,
    };
    serve_listener(runtime, wallet_service, incoming, &listener, readiness)
}

/// The status the operational endpoint reports for this runtime, with the
/// same identity, so the listener's `/status` matches it.
pub(crate) fn public_status(network: Network, readiness: &Readiness) -> PublicStatus {
    PublicStatus::new(
        readiness.clone(),
        OpsServer {
            service_name: crate::runtime::SERVICE.name,
            service_version: env!("CARGO_PKG_VERSION"),
            network_name: encode_zinder_native_chain_name(network),
            advertised_capabilities: Arc::from([]),
        },
    )
}

/// The settings of the compatibility listener that its transport reads.
pub(crate) struct BrowserListener<'a> {
    pub(crate) grpc_web: bool,
    pub(crate) cors_origins: &'a CorsOrigins,
    pub(crate) client_address: ClientAddressSource,
    pub(crate) proxy_protocol: GrpcProxyProtocol,
    pub(crate) tls: Option<&'a PublicGrpcTls>,
    pub(crate) range_admission: RangeAdmissionPolicy,
    /// The runtime status the listener answers `GET /status` with, if any.
    pub(crate) public_status: Option<PublicStatus>,
    /// Whether the listener serves gRPC reflection.
    pub(crate) reflection: bool,
}

pub(crate) fn serve_listener<S>(
    runtime: &zinder_runtime::SupervisedRuntime,
    wallet_service: S,
    incoming: TcpListener,
    listener: &BrowserListener<'_>,
    readiness: &zinder_runtime::Readiness,
) -> Result<GrpcServer, tonic_reflection::server::Error>
where
    S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    let service_tuple = (
        wallet_service,
        zinder_proto::LIGHTWALLETD_COMPAT_FILE_DESCRIPTOR_SET,
    );
    // Pure native HTTP/2 listeners (no gRPC-Web and no HTTP/1.1 `/status`)
    // skip `BrowserTransportService`, `UnsupportedBrowserCall`, and HTTP/1.1
    // protocol detection altogether.
    if !listener.grpc_web && listener.public_status.is_none() {
        let router = runtime.public_grpc_router_with_transport(
            service_tuple,
            listener.client_address,
            readiness,
            |server| {
                server
                    .with_tls(listener.tls.cloned())
                    .with_proxy_protocol(listener.proxy_protocol.clone())
                    .with_reflection(listener.reflection)
                    .layer(native_wallet_layers(
                        listener.range_admission.clone(),
                        listener.client_address,
                    ))
            },
        )?;
        return Ok(Box::pin(router.serve_with_incoming_shutdown(
            incoming,
            runtime.grpc_server_shutdown(),
        )));
    }
    if !listener.grpc_web {
        let router = runtime.public_grpc_router_with_transport(
            service_tuple,
            listener.client_address,
            readiness,
            |server| {
                server
                    .with_tls(listener.tls.cloned())
                    .with_proxy_protocol(listener.proxy_protocol.clone())
                    .with_public_status(listener.public_status.clone())
                    .with_reflection(listener.reflection)
                    .with_grpc_web_transport(false, listener.cors_origins, &[SERVICE_NAME])
                    .layer(native_wallet_layers(
                        listener.range_admission.clone(),
                        listener.client_address,
                    ))
            },
        )?;
        return Ok(Box::pin(router.serve_with_incoming_shutdown(
            incoming,
            runtime.grpc_server_shutdown(),
        )));
    }
    let router = runtime.public_grpc_router_with_transport(
        service_tuple,
        listener.client_address,
        readiness,
        |server| {
            server
                .with_tls(listener.tls.cloned())
                .with_proxy_protocol(listener.proxy_protocol.clone())
                .with_public_status(listener.public_status.clone())
                .with_reflection(listener.reflection)
                .with_grpc_web_transport(true, listener.cors_origins, &[SERVICE_NAME])
                .layer(wallet_layers(
                    listener.range_admission.clone(),
                    listener.client_address,
                ))
        },
    )?;
    Ok(Box::pin(router.serve_with_incoming_shutdown(
        incoming,
        runtime.grpc_server_shutdown(),
    )))
}

fn native_wallet_layers<S>(
    policy: RangeAdmissionPolicy,
    source: ClientAddressSource,
) -> impl Layer<
    S,
    Service: Service<
        Request<Body>,
        Response = Response<Body>,
        Error = S::Error,
        Future: Send + 'static,
    > + Clone
                 + Send
                 + 'static,
> + Clone
+ use<S>
where
    S: Service<Request<Body>, Response = Response<Body>> + Clone + Send + 'static,
    S::Error: 'static,
    S::Future: Send + 'static,
{
    ServiceBuilder::new()
        .layer(WalletRpcMetricsLayer::Lightwalletd.with_range_admission(policy, source))
        .layer(tower::layer::layer_fn(unary_deadline::UnaryDeadline))
        .into_inner()
}

fn wallet_layers<S>(
    policy: RangeAdmissionPolicy,
    source: ClientAddressSource,
) -> impl Layer<
    S,
    Service: Service<
        Request<Body>,
        Response = Response<Body>,
        Error = S::Error,
        Future: Send + 'static,
    > + Clone
                 + Send
                 + 'static,
> + Clone
+ use<S>
where
    S: Service<Request<Body>, Response = Response<Body>> + Clone + Send + 'static,
    S::Error: 'static,
    S::Future: Send + 'static,
{
    ServiceBuilder::new()
        .layer(WalletRpcMetricsLayer::Lightwalletd.with_range_admission(policy, source))
        .layer(tower::layer::layer_fn(unary_deadline::UnaryDeadline))
        .layer(tower::layer::layer_fn(UnsupportedBrowserCall))
        .into_inner()
}

// Reject the client-streaming method inside the translator so the browser
// receives its negotiated gRPC-Web status, including on a trailers-only reply.
// Native HTTP/2 requests skip the path check and go straight to the inner
// service.
struct UnsupportedBrowserResponse<E> {
    response: Option<Response<Body>>,
    _error: PhantomData<fn() -> E>,
}

impl<E> Unpin for UnsupportedBrowserResponse<E> {}

impl<E> Future for UnsupportedBrowserResponse<E> {
    type Output = Result<Response<Body>, E>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let response = self.response.take().unwrap_or_else(|| {
            Status::unimplemented("unsupported browser gRPC-Web call").into_http()
        });
        Poll::Ready(Ok(response))
    }
}

#[derive(Clone)]
struct UnsupportedBrowserCall<S>(S);

impl<S> Service<Request<Body>> for UnsupportedBrowserCall<S>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Future: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Either<S::Future, UnsupportedBrowserResponse<S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        if !is_grpc_web_request(&request) {
            return Either::Left(self.0.call(request));
        }
        if request.uri().path().ends_with("/GetTaddressBalanceStream") {
            return Either::Right(UnsupportedBrowserResponse {
                response: Some(
                    Status::unimplemented(
                        "use GetTaddressBalance for a unary balance request over gRPC-Web",
                    )
                    .into_http(),
                ),
                _error: PhantomData,
            });
        }
        Either::Left(self.0.call(request))
    }
}

#[cfg(test)]
mod client_privacy_tests;

#[cfg(test)]
mod gateway_tests;

#[cfg(test)]
mod public_surface_tests;

#[cfg(test)]
mod receive_tests;

#[cfg(test)]
mod stall_tests;
