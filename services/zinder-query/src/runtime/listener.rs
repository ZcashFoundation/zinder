//! The native index listener: its transport, layers, and server.

use std::{convert::Infallible, future::Future, io, net::SocketAddr, pin::Pin, sync::Arc};

use tokio::net::TcpListener;
use tonic::{
    body::Body,
    codegen::{
        Service,
        http::{Request, Response},
    },
    server::NamedService,
};
use zinder_core::{Network, wire::encode_zinder_native_chain_name};
use zinder_runtime::{
    ClientAddressSource, CorsOrigins, GrpcProxyProtocol, OpsServer, PublicGrpcTls, PublicStatus,
    RangeAdmissionPolicy, Readiness, RuntimeSupervisionError, SupervisedRuntime,
    WalletRpcMetricsLayer,
};

use super::QueryConfig;

type GrpcServer = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;

/// The settings of the native index listener that its transport reads.
pub(crate) struct QueryListener<'a> {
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

impl<'a> QueryListener<'a> {
    pub(super) fn new(config: &'a QueryConfig, readiness: &Readiness) -> Self {
        Self {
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
        }
    }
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

/// Binds `listen_addr`, unless the caller supplied a bound `incoming`
/// listener, and only then runs `release_traffic`.
///
/// `release_traffic` starts the node probe, whose first observation is the
/// last hold on readiness. Binding first keeps `/readyz` from answering 200
/// while the gRPC port still refuses connections, and a bind failure stops
/// the role before it can report ready.
pub(super) async fn bind_before_traffic<T>(
    incoming: Option<TcpListener>,
    listen_addr: SocketAddr,
    release_traffic: impl FnOnce() -> T,
) -> Result<(TcpListener, T), RuntimeSupervisionError> {
    let incoming = match incoming {
        Some(incoming) => incoming,
        None => bind_listener(listen_addr).await?,
    };
    Ok((incoming, release_traffic()))
}

/// Binds `listen_addr`, and reports a failure as the gRPC server error the
/// role stops with.
pub(super) async fn bind_listener(
    listen_addr: SocketAddr,
) -> Result<TcpListener, RuntimeSupervisionError> {
    TcpListener::bind(listen_addr)
        .await
        .map_err(|source| RuntimeSupervisionError::GrpcServer { source })
}

/// Builds the listener around `chain_service` and, when present,
/// `wallet_service`, and returns the server for the bound `incoming`
/// listener.
pub(crate) fn serve_listener<S, W>(
    runtime: &SupervisedRuntime,
    (chain_service, wallet_service): (S, Option<W>),
    incoming: TcpListener,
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
                .with_public_status(listener.public_status.clone())
                .with_reflection(listener.reflection)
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
    let shutdown = runtime.grpc_server_shutdown();
    Ok(Box::pin(
        router.serve_with_incoming_shutdown(incoming, shutdown),
    ))
}

#[cfg(test)]
mod bind_order_tests;
#[cfg(test)]
mod client_privacy_tests;
#[cfg(test)]
mod public_surface_tests;
