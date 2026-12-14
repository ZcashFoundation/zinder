//! The native index listener: its transport, layers, and server.

use std::{convert::Infallible, future::Future, io, net::SocketAddr, pin::Pin};

use tokio::net::TcpListener;
use tonic::{
    body::Body,
    codegen::{
        Service,
        http::{Request, Response},
    },
    server::NamedService,
};
use zinder_runtime::{
    ClientAddressSource, CorsOrigins, GrpcProxyProtocol, PublicGrpcTls, RangeAdmissionPolicy,
    Readiness, SupervisedRuntime, WalletRpcMetricsLayer,
};

use super::QueryConfig;

type GrpcServer = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;

/// The settings of the native index listener that its transport reads.
pub(crate) struct QueryListener<'a> {
    pub(crate) listen_addr: SocketAddr,
    pub(crate) grpc_web: bool,
    pub(crate) cors_origins: &'a CorsOrigins,
    pub(crate) client_address: ClientAddressSource,
    pub(crate) proxy_protocol: GrpcProxyProtocol,
    pub(crate) tls: Option<&'a PublicGrpcTls>,
    pub(crate) range_admission: RangeAdmissionPolicy,
}

impl<'a> QueryListener<'a> {
    pub(super) fn new(config: &'a QueryConfig) -> Self {
        Self {
            listen_addr: config.listen_addr,
            grpc_web: config.grpc_web,
            cors_origins: &config.cors_origins,
            client_address: config.client_address_source,
            proxy_protocol: config.proxy_protocol.clone(),
            tls: config.tls.as_ref(),
            range_admission: config.range_admission.clone(),
        }
    }
}

/// Builds the listener around `chain_service` alone, for a query whose pairs
/// carry no wallet projection, and returns the server.
pub(crate) fn serve_chain_listener<S>(
    runtime: &SupervisedRuntime,
    chain_service: S,
    incoming: Option<TcpListener>,
    listener: &QueryListener<'_>,
    readiness: &Readiness,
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
    serve_listener(
        runtime,
        (chain_service, None::<S>),
        incoming,
        listener,
        readiness,
    )
}

/// Builds the listener around `chain_service` and, when present,
/// `wallet_service`, and returns the server. The server binds `listen_addr`
/// when it starts unless `incoming` is supplied.
pub(crate) fn serve_listener<S, W>(
    runtime: &SupervisedRuntime,
    (chain_service, wallet_service): (S, Option<W>),
    incoming: Option<TcpListener>,
    listener: &QueryListener<'_>,
    readiness: &Readiness,
) -> Result<GrpcServer, tonic_reflection::server::Error>
where
    S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
    W: Service<Request<Body>, Response = Response<Body>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    W::Future: Send + 'static,
{
    let grpc_web_services: &'static [&'static str] = if wallet_service.is_some() {
        const { &[S::NAME, W::NAME] }
    } else {
        const { &[S::NAME] }
    };
    let router = runtime.public_grpc_router_with_companion_and_transport(
        (
            chain_service,
            wallet_service,
            zinder_proto::ZINDER_V1_FILE_DESCRIPTOR_SET,
        ),
        listener.client_address,
        readiness,
        |server| {
            server
                .with_tls(listener.tls.cloned())
                .with_proxy_protocol(listener.proxy_protocol.clone())
                .with_grpc_web_transport(
                    listener.grpc_web,
                    listener.cors_origins,
                    grpc_web_services,
                )
                .layer(WalletRpcMetricsLayer::NativeIndex.with_range_admission(
                    listener.range_admission.clone(),
                    listener.client_address,
                ))
        },
    )?;
    let listen_addr = listener.listen_addr;
    let shutdown = runtime.grpc_server_shutdown();
    Ok(Box::pin(async move {
        let incoming = match incoming {
            Some(incoming) => incoming,
            None => TcpListener::bind(listen_addr).await?,
        };
        router
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await
    }))
}

#[cfg(test)]
mod client_privacy_tests;
