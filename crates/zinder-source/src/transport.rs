//! Construction and keep-alive policy for every long-lived HTTP/gRPC
//! client this crate opens to a Zebra full node.
//!
//! This module is the canonical home for the contract Zinder enforces
//! when talking to Zebra: which keep-alive settings each protocol
//! receives, which knobs are deliberately *not* set (and why), and how
//! callers convert a transport-layer failure into the
//! [`crate::SourceError`] vocabulary the upstream-source contract uses.
//!
//! Direct construction of [`jsonrpsee::http_client::HttpClientBuilder`],
//! [`tonic::transport::Endpoint::from_shared`], or
//! [`reqwest::Client::builder`] outside this module is a forbidden
//! pattern; the `transport_invariants.rs` structural test rejects new
//! call sites. New Zebra-facing adapters add a factory here and consume
//! it.
//!
//! See [ADR-0007](../../../docs/adrs/0007-node-failure-recovery-and-transport-policy.md)
//! for the boundary and policy decisions this module enforces.

mod batch_ids;

use std::future::Future;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use arc_swap::ArcSwap;
use futures_util::future::BoxFuture;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use jsonrpsee::http_client::{
    HeaderMap, HttpBackend, HttpClient, HttpClientBuilder, RpcService, RpcServiceBuilder,
};
use rustls::crypto::{CryptoProvider, SupportedKxGroup, aws_lc_rs};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use secrecy::ExposeSecret as _;
use thiserror::Error;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_rustls::{TlsConnector, client::TlsStream};
use tonic::transport::{Channel, Endpoint, Uri};

use crate::{
    IndexerTlsMaterial, NodeIndexerTls, SourceError, SourceFailureClass, ZebraIndexerSourceTarget,
    tls_pem::{parse_certificates, parse_private_key},
};

/// Consecutive transport-class failures that trigger a
/// [`ResilientClient`] rebuild.
///
/// Three is enough that a single jittered upstream blip does not churn
/// connections; small enough that a genuine wedge self-heals on the
/// call that crosses the threshold instead of waiting for an operator.
pub const ZEBRA_REBUILD_THRESHOLD: NonZeroU32 = NonZeroU32::MIN.saturating_add(2);

/// HTTP/2 ping interval on Zebra Indexer gRPC channels.
///
/// The Indexer's two server streams (`MempoolChange`, `ChainTipChange`)
/// can go quiet between mined blocks (~75 s on testnet). A 30 s ping
/// gives the kernel a chance to surface a dead peer well within the
/// typical NAT timeout window. We deliberately omit
/// `keep_alive_while_idle(true)` to avoid tonic issue #258
/// (`ENHANCE_YOUR_CALM` from servers that don't permit
/// keep-alive-without-calls); the streams are always active, so pings
/// flow regardless. See ADR-0007.
const ZEBRA_INDEXER_HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Maximum time a single HTTP/2 keep-alive ping waits for an ACK before
/// the channel treats the connection as dead.
const ZEBRA_INDEXER_HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// TCP keep-alive probe interval. Catches dead-peer cases the HTTP/2
/// layer's PING/PONG cannot detect on every platform.
const ZEBRA_INDEXER_TCP_KEEPALIVE: Duration = Duration::from_secs(45);

/// Key-exchange groups an indexer TLS client offers, most preferred first.
///
/// The hybrid post-quantum group `X25519MLKEM768` leads so a node that
/// accepts only hybrid groups can complete the handshake; the classical
/// groups follow so a node without post-quantum support still negotiates
/// `X25519`.
static ZEBRA_INDEXER_KX_GROUPS: &[&dyn SupportedKxGroup] = &[
    aws_lc_rs::kx_group::X25519MLKEM768,
    aws_lc_rs::kx_group::X25519,
    aws_lc_rs::kx_group::SECP256R1,
    aws_lc_rs::kx_group::SECP384R1,
];

const ALPN_H2: &[u8] = b"h2";

/// Failure modes a [`build_zebra_json_rpc_client`] or
/// [`connect_zebra_indexer_channel`] call can raise.
///
/// Adapters translate this at the boundary into the
/// [`crate::SourceError`] variant their `Source*Stream` contract
/// expects.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ZebraTransportError {
    /// The endpoint URL could not be parsed.
    #[error("Zebra endpoint URL is invalid: {0}")]
    InvalidEndpoint(String),
    /// The transport could not connect to the endpoint.
    #[error("Zebra transport connect failed: {0}")]
    ConnectFailed(String),
    /// The HTTP/JSON-RPC client could not be built (header or builder error).
    #[error("Zebra HTTP client build failed: {0}")]
    ClientBuildFailed(String),
    /// An indexer TLS file could not be read or holds no usable PEM item.
    #[error("indexer TLS {role} file {} is unusable: {reason}", path.display())]
    TlsMaterialUnreadable {
        /// What the file supplies, such as `client key`.
        role: &'static str,
        /// Configured file path.
        path: PathBuf,
        /// Why the file was rejected. Never contains file contents.
        reason: String,
    },
    /// The indexer TLS settings were rejected before connecting.
    #[error("indexer TLS configuration rejected: {0}")]
    TlsConfigRejected(String),
}

/// Builds a jsonrpsee HTTP client for a Zebra full node's JSON-RPC.
///
/// jsonrpsee 0.26 deliberately hides the hyper connection-pool config
/// from `HttpClientBuilder`. To compensate, callers should:
///
/// - Set a tight `request_timeout` so hangs fail fast (the reconnect
///   loop above the client treats the resulting error as a transport
///   failure and rebuilds the client through `ResilientClient<C>`).
/// - Avoid sharing a single client across long network-availability
///   events. The `ResilientClient` wrapper enforces this; this function
///   produces the client it wraps.
///
/// `headers` typically carries a single `authorization` entry; pass an
/// empty `HeaderMap` for unauthenticated endpoints.
pub fn build_zebra_json_rpc_client(
    json_rpc_addr: &str,
    request_timeout: Duration,
    max_response_bytes: NonZeroU64,
    headers: HeaderMap,
) -> Result<HttpClient<RpcService<HttpBackend>>, ZebraTransportError> {
    zebra_json_rpc_client_builder(request_timeout, max_response_bytes, headers)
        .set_rpc_middleware(RpcServiceBuilder::new())
        .build(json_rpc_addr)
        .map_err(|error| ZebraTransportError::ClientBuildFailed(error.to_string()))
}

pub(crate) type ZebraSourceClient = HttpClient<batch_ids::CheckBatchIds>;

pub(crate) fn build_zebra_source_client(
    json_rpc_addr: &str,
    request_timeout: Duration,
    max_response_bytes: NonZeroU64,
    headers: HeaderMap,
) -> Result<ZebraSourceClient, ZebraTransportError> {
    let middleware = RpcServiceBuilder::new().layer_fn(batch_ids::CheckBatchIds);
    zebra_json_rpc_client_builder(request_timeout, max_response_bytes, headers)
        .set_rpc_middleware(middleware)
        .build(json_rpc_addr)
        .map_err(|error| ZebraTransportError::ClientBuildFailed(error.to_string()))
}

fn zebra_json_rpc_client_builder(
    request_timeout: Duration,
    max_response_bytes: NonZeroU64,
    headers: HeaderMap,
) -> HttpClientBuilder {
    let max_response_size = u32::try_from(max_response_bytes.get()).unwrap_or(u32::MAX);
    HttpClientBuilder::default()
        .request_timeout(request_timeout)
        .max_response_size(max_response_size)
        .set_headers(headers)
}

/// Runtime options for [`connect_zebra_indexer_channel`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ZebraIndexerChannelOptions {
    /// Connect timeout for the indexer endpoint.
    pub connect_timeout: Duration,
    /// Per-RPC request timeout. The Indexer's two streams are
    /// long-lived, so adapters typically set this to a generous
    /// duration (≥ 1 minute).
    pub request_timeout: Duration,
}

/// Opens a long-lived gRPC channel to a Zebra Indexer endpoint.
///
/// The returned [`Channel`] carries the HTTP/2 + TCP keep-alive policy
/// mandated by ADR-0007. Callers wrap it in the generated Indexer client
/// (`IndexerClient::new(channel)`). Streaming sources open a fresh channel on
/// every subscription; [`ResilientClient`] does not wrap indexer channels.
///
/// An `https://` endpoint negotiates TLS. Its PEM files are read on every
/// call, so a subscription opened after a certificate rotation presents the
/// rotated files.
pub async fn connect_zebra_indexer_channel(
    target: &ZebraIndexerSourceTarget,
    options: ZebraIndexerChannelOptions,
) -> Result<Channel, ZebraTransportError> {
    let endpoint = if target.endpoint_url.starts_with("https://") {
        let target = target.clone();
        crate::run_abandonable_on_blocking_thread(move || zebra_indexer_endpoint(&target, options))
            .await
            .map_err(|reason| {
                ZebraTransportError::ConnectFailed(format!(
                    "indexer TLS initialization task did not finish: {reason}"
                ))
            })??
    } else {
        zebra_indexer_endpoint(target, options)?
    };
    let connected = match endpoint.tls {
        Some(tls) => endpoint.channel.connect_with_connector(tls).await,
        None => endpoint.channel.connect().await,
    };
    connected.map_err(|error| ZebraTransportError::ConnectFailed(transport_error_chain(&error)))
}

/// Builds a lazily connecting HTTP/2 channel to a Zebra Indexer endpoint.
///
/// Validates the URI and loads any configured `https://` TLS material
/// eagerly while deferring TCP/TLS handshakes until the first RPC, matching
/// [`build_zebra_json_rpc_client`](crate::build_zebra_json_rpc_client) so
/// startup failover sets can construct endpoints that are temporarily
/// unreachable.
pub fn connect_zebra_indexer_channel_lazy(
    target: &ZebraIndexerSourceTarget,
    options: ZebraIndexerChannelOptions,
) -> Result<Channel, ZebraTransportError> {
    let endpoint = zebra_indexer_endpoint(target, options)?;
    Ok(match endpoint.tls {
        Some(tls) => endpoint.channel.connect_with_connector_lazy(tls),
        None => endpoint.channel.connect_lazy(),
    })
}

/// Checks that an indexer channel to `target` can be built, without
/// connecting.
///
/// Parses the endpoint URL and, for an `https://` endpoint, reads and checks
/// every configured PEM file the way [`connect_zebra_indexer_channel`] does.
/// Startup calls this so a missing or empty certificate file fails the
/// process instead of every later subscription.
pub fn validate_zebra_indexer_endpoint(
    target: &ZebraIndexerSourceTarget,
) -> Result<(), ZebraTransportError> {
    zebra_indexer_endpoint(
        target,
        ZebraIndexerChannelOptions {
            connect_timeout: ZEBRA_INDEXER_TLS_VALIDATION_TIMEOUT,
            request_timeout: ZEBRA_INDEXER_TLS_VALIDATION_TIMEOUT,
        },
    )
    .map(drop)
}

/// Placeholder timeout for [`validate_zebra_indexer_endpoint`], which builds
/// an endpoint it never connects.
const ZEBRA_INDEXER_TLS_VALIDATION_TIMEOUT: Duration = Duration::from_secs(1);

/// An indexer channel endpoint and, for `https://`, the connector that runs
/// its TLS handshake.
struct ZebraIndexerEndpoint {
    channel: Endpoint,
    tls: Option<ZebraIndexerTlsConnector>,
}

fn zebra_indexer_endpoint(
    target: &ZebraIndexerSourceTarget,
    options: ZebraIndexerChannelOptions,
) -> Result<ZebraIndexerEndpoint, ZebraTransportError> {
    let parsed = Endpoint::from_shared(target.endpoint_url.clone())
        .map_err(|error| ZebraTransportError::InvalidEndpoint(error.to_string()))?;
    let target_uri = parsed.uri().clone();
    if target_uri.scheme_str() != Some("https") {
        if target.tls.is_some() {
            return Err(ZebraTransportError::TlsConfigRejected(
                "indexer TLS settings require an https:// indexer URL".to_owned(),
            ));
        }
        return Ok(ZebraIndexerEndpoint {
            channel: with_indexer_channel_policy(parsed, options),
            tls: None,
        });
    }
    let tls = ZebraIndexerTlsConnector::new(target.tls.as_ref(), &target_uri, options)?;
    // tonic accepts an `https` URI only when it runs the TLS handshake
    // itself, so the channel carries the endpoint's `http` form, and
    // `origin` keeps `https` and the authority on every request.
    let authority = target_uri
        .authority()
        .map_or("", |authority| authority.as_str());
    let plaintext_form = Endpoint::from_shared(format!("http://{authority}"))
        .map_err(|error| ZebraTransportError::InvalidEndpoint(error.to_string()))?;
    Ok(ZebraIndexerEndpoint {
        channel: with_indexer_channel_policy(plaintext_form.origin(target_uri), options),
        tls: Some(tls),
    })
}

fn with_indexer_channel_policy(
    endpoint: Endpoint,
    options: ZebraIndexerChannelOptions,
) -> Endpoint {
    endpoint
        .connect_timeout(options.connect_timeout)
        .timeout(options.request_timeout)
        .http2_keep_alive_interval(ZEBRA_INDEXER_HTTP2_KEEPALIVE_INTERVAL)
        .keep_alive_timeout(ZEBRA_INDEXER_HTTP2_KEEPALIVE_TIMEOUT)
        .tcp_keepalive(Some(ZEBRA_INDEXER_TCP_KEEPALIVE))
        .tcp_nodelay(true)
}

/// The crypto provider of indexer TLS clients: aws-lc-rs with
/// [`ZEBRA_INDEXER_KX_GROUPS`].
fn zebra_indexer_crypto_provider() -> CryptoProvider {
    CryptoProvider {
        kx_groups: ZEBRA_INDEXER_KX_GROUPS.to_vec(),
        ..aws_lc_rs::default_provider()
    }
}

/// Process-wide cache of host OS root certificates so reconnects do not re-scan
/// the platform certificate store on every subscription.
static NATIVE_ROOT_CERTS: OnceLock<RootCertStore> = OnceLock::new();

fn native_root_certs() -> &'static RootCertStore {
    NATIVE_ROOT_CERTS.get_or_init(|| {
        let mut roots = RootCertStore::empty();
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        roots
    })
}

/// Builds the rustls client configuration for an `https://` indexer.
///
/// `None` verifies the node against the system roots and presents no client
/// certificate. The client offers only HTTP/2.
fn zebra_indexer_client_config(
    tls: Option<&NodeIndexerTls>,
) -> Result<ClientConfig, ZebraTransportError> {
    let roots = if let Some(ca_cert) = tls.and_then(|tls| tls.ca_cert.as_ref()) {
        // A configured CA is the only trust root, so a certificate it holds
        // that does not parse is an error, never a silently smaller store.
        let mut roots = RootCertStore::empty();
        for certificate in load_pem_certificates(ca_cert, "CA certificate")? {
            roots.add(certificate).map_err(|error| {
                tls_material_error(ca_cert, "CA certificate", error.to_string())
            })?;
        }
        roots
    } else {
        let roots = native_root_certs().clone();
        if roots.is_empty() {
            return Err(ZebraTransportError::TlsConfigRejected(
                "no trusted root certificates were found on this host".to_owned(),
            ));
        }
        roots
    };
    let builder = ClientConfig::builder_with_provider(Arc::new(zebra_indexer_crypto_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|error| ZebraTransportError::TlsConfigRejected(error.to_string()))?
        .with_root_certificates(roots);
    let mut config = match tls.and_then(|tls| tls.client_identity.as_ref()) {
        Some(identity) => {
            let cert_chain = load_pem_certificates(&identity.cert, "client certificate")?;
            let key = load_pem_private_key(&identity.key)?;
            builder
                .with_client_auth_cert(cert_chain, key)
                .map_err(|error| ZebraTransportError::TlsConfigRejected(error.to_string()))?
        }
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = vec![ALPN_H2.to_vec()];
    Ok(config)
}

/// Opens the TCP connection to an `https://` indexer and runs the TLS
/// handshake with [`zebra_indexer_client_config`].
#[derive(Clone)]
struct ZebraIndexerTlsConnector {
    target: Uri,
    tcp: HttpConnector,
    tls: TlsConnector,
    server_name: ServerName<'static>,
    handshake_timeout: Duration,
}

impl ZebraIndexerTlsConnector {
    fn new(
        tls: Option<&NodeIndexerTls>,
        target_uri: &Uri,
        options: ZebraIndexerChannelOptions,
    ) -> Result<Self, ZebraTransportError> {
        let config = zebra_indexer_client_config(tls)?;
        // A URI host keeps the brackets around an IPv6 literal; a server name
        // takes the bare address.
        let host = target_uri.host().unwrap_or_default();
        let host = host
            .strip_prefix('[')
            .and_then(|bracketed| bracketed.strip_suffix(']'))
            .unwrap_or(host);
        let name = tls
            .and_then(|tls| tls.server_name.as_deref())
            .unwrap_or(host);
        let server_name = ServerName::try_from(name.to_owned()).map_err(|error| {
            ZebraTransportError::TlsConfigRejected(format!(
                "indexer TLS server name is invalid: {error}"
            ))
        })?;
        let mut tcp = HttpConnector::new();
        tcp.enforce_http(false);
        tcp.set_nodelay(true);
        tcp.set_keepalive(Some(ZEBRA_INDEXER_TCP_KEEPALIVE));
        tcp.set_connect_timeout(Some(options.connect_timeout));
        Ok(Self {
            target: target_uri.clone(),
            tcp,
            tls: TlsConnector::from(Arc::new(config)),
            server_name,
            handshake_timeout: options.connect_timeout,
        })
    }
}

type ZebraIndexerConnectError = Box<dyn std::error::Error + Send + Sync>;

impl tower::Service<Uri> for ZebraIndexerTlsConnector {
    type Response = TokioIo<TlsStream<TcpStream>>;
    type Error = ZebraIndexerConnectError;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        tower::Service::<Uri>::poll_ready(&mut self.tcp, context).map_err(Into::into)
    }

    fn call(&mut self, _channel_uri: Uri) -> Self::Future {
        // The channel's HTTP URI would default to port 80 for a portless HTTPS target.
        let connecting = tower::Service::call(&mut self.tcp, self.target.clone());
        let tls = self.tls.clone();
        let server_name = self.server_name.clone();
        let handshake_timeout = self.handshake_timeout;
        Box::pin(async move {
            let tcp = connecting.await?.into_inner();
            let stream = tokio::time::timeout(handshake_timeout, tls.connect(server_name, tcp))
                .await
                .map_err(|_| IndexerTlsHandshakeTimedOut)??;
            if stream.get_ref().1.alpn_protocol() != Some(ALPN_H2) {
                return Err(Http2NotNegotiated.into());
            }
            Ok(TokioIo::new(stream))
        })
    }
}

#[derive(Debug, Error)]
#[error("the indexer TLS handshake timed out")]
struct IndexerTlsHandshakeTimedOut;

#[derive(Debug, Error)]
#[error("the indexer did not negotiate HTTP/2 during the TLS handshake")]
struct Http2NotNegotiated;

/// Reads and parses a PEM certificate chain from file or inline material.
///
/// Material without certificates is an error rather than an empty trust
/// store or chain.
fn load_pem_certificates(
    material: &IndexerTlsMaterial,
    role: &'static str,
) -> Result<Vec<CertificateDer<'static>>, ZebraTransportError> {
    let pem = match material {
        IndexerTlsMaterial::File(path) => read_tls_file(path, role)?,
        IndexerTlsMaterial::Inline(secret) => secret.expose_secret().as_bytes().to_vec(),
    };
    parse_certificates(&pem)
        .map_err(|reason| tls_material_error(material, role, reason.to_string()))
}

fn load_pem_private_key(
    material: &IndexerTlsMaterial,
) -> Result<PrivateKeyDer<'static>, ZebraTransportError> {
    const ROLE: &str = "client key";
    let pem = match material {
        IndexerTlsMaterial::File(path) => read_tls_file(path, ROLE)?,
        IndexerTlsMaterial::Inline(secret) => secret.expose_secret().as_bytes().to_vec(),
    };
    parse_private_key(&pem).map_err(|reason| tls_material_error(material, ROLE, reason.to_string()))
}

fn tls_material_error(
    material: &IndexerTlsMaterial,
    role: &'static str,
    reason: impl Into<String>,
) -> ZebraTransportError {
    match material {
        IndexerTlsMaterial::File(path) => tls_material_unreadable(path, role, reason),
        IndexerTlsMaterial::Inline(_) => ZebraTransportError::TlsConfigRejected(format!(
            "indexer TLS inline {role} is unusable: {}",
            reason.into()
        )),
    }
}

fn read_tls_file(path: &Path, role: &'static str) -> Result<Vec<u8>, ZebraTransportError> {
    std::fs::read(path).map_err(|error| tls_material_unreadable(path, role, error.to_string()))
}

fn tls_material_unreadable(
    path: &Path,
    role: &'static str,
    reason: impl Into<String>,
) -> ZebraTransportError {
    ZebraTransportError::TlsMaterialUnreadable {
        role,
        path: path.to_path_buf(),
        reason: reason.into(),
    }
}

/// Renders a tonic transport error with its sources, which carry the I/O or
/// rustls reason, such as an unknown certificate issuer, that tonic's own
/// message omits.
///
/// A source whose message the rendering already ends with is skipped: the I/O
/// wrapper around a rustls error repeats that error's message.
fn transport_error_chain(error: &dyn std::error::Error) -> String {
    let mut rendered = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let message = cause.to_string();
        if !rendered.ends_with(&message) {
            rendered.push_str(": ");
            rendered.push_str(&message);
        }
        source = cause.source();
    }
    rendered
}

/// Erased rebuilder closure: takes no arguments and produces a future
/// that resolves to a fresh client. Used by [`ResilientClient`] to swap
/// the inner client after consecutive transport-class failures.
type ClientRebuilder<C> =
    Arc<dyn Fn() -> BoxFuture<'static, Result<C, ZebraTransportError>> + Send + Sync>;

/// Self-healing wrapper around a `Clone` HTTP/gRPC client whose
/// underlying connection can silently rot.
///
/// jsonrpsee 0.26 (and to a lesser extent tonic 0.14) caches connections
/// inside the type, so a long-lived client whose socket is dead reports
/// healthy at the type level even though every subsequent `.await`
/// hangs or fails fast. The fix is structural: count consecutive
/// transport-class failures, and after a threshold, rebuild the client.
///
/// Adapters call [`Self::record_outcome`] on every RPC result. On the
/// call that crosses the threshold a background task swaps the inner
/// client through an atomic pointer (`arc_swap::ArcSwap`); readers pay
/// one atomic load via [`Self::snapshot`].
///
/// The wrapper is `Clone`: every clone shares the same self-healing
/// state through an `Arc`, so source structs that derive `Clone` keep
/// doing so without further work. See ADR-0007.
pub struct ResilientClient<C> {
    state: Arc<ResilientState<C>>,
}

impl<C> Clone for ResilientClient<C> {
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
        }
    }
}

struct ResilientState<C> {
    inner: ArcSwap<C>,
    consecutive_transport_failures: AtomicU32,
    rebuild_threshold: NonZeroU32,
    rebuild_in_flight: AtomicBool,
    rebuilder: ClientRebuilder<C>,
    rebuild_lock: Mutex<()>,
    peer_label: String,
}

/// Resets `rebuild_in_flight` when a spawned rebuild task finishes, fails, or
/// is cancelled.
struct RebuildInFlightGuard<C>(Arc<ResilientState<C>>);

impl<C> Drop for RebuildInFlightGuard<C> {
    fn drop(&mut self) {
        self.0.rebuild_in_flight.store(false, Ordering::Release);
    }
}

impl<C> ResilientClient<C>
where
    C: Send + Sync + 'static,
{
    /// Builds a self-healing wrapper around `initial`.
    ///
    /// `peer_label` is the value attached to the `peer` label on
    /// `zinder_transport_reconnect_total` and on `zinder::transport`
    /// log events. Use a stable, low-cardinality identifier such as
    /// `"zebra_json_rpc"`; never use a host:port.
    ///
    /// `rebuilder` is invoked from a background task whenever the
    /// failure counter crosses `rebuild_threshold`. The closure may
    /// capture configuration; in this codebase that is the endpoint
    /// URL, request timeout, response cap, and headers resolved at
    /// startup. Configurations that drift after construction would
    /// produce stale rebuilds; this codebase never mutates them after
    /// process startup so the precondition holds.
    pub fn new<F, Fut>(
        initial: C,
        peer_label: impl Into<String>,
        rebuild_threshold: NonZeroU32,
        rebuilder: F,
    ) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<C, ZebraTransportError>> + Send + 'static,
    {
        let erased: ClientRebuilder<C> = Arc::new(move || Box::pin(rebuilder()));
        Self {
            state: Arc::new(ResilientState {
                inner: ArcSwap::from_pointee(initial),
                consecutive_transport_failures: AtomicU32::new(0),
                rebuild_threshold,
                rebuild_in_flight: AtomicBool::new(false),
                rebuilder: erased,
                rebuild_lock: Mutex::new(()),
                peer_label: peer_label.into(),
            }),
        }
    }

    /// Returns the current inner client.
    ///
    /// O(1) atomic load. Hold the returned `Arc` only as long as needed
    /// for the RPC call; rebuilds swap the pointer atomically, so a
    /// long-held snapshot will continue to use the dead client.
    #[must_use]
    pub fn snapshot(&self) -> Arc<C> {
        self.state.inner.load_full()
    }

    /// Installs `fresh` as the inner client and clears the failure counter.
    ///
    /// For an adapter that knows its client is unusable before any call
    /// fails, such as one built before its credentials existed.
    pub(crate) fn replace(&self, fresh: C) {
        self.state.inner.store(Arc::new(fresh));
        self.state
            .consecutive_transport_failures
            .store(0, Ordering::Relaxed);
    }

    /// Folds the result of one RPC call into the failure counter.
    ///
    /// On `Ok` the counter resets. On `Err` the counter only advances
    /// when the error classifies as transport (see
    /// [`is_transport_failure`]). Once it reaches
    /// `rebuild_threshold`, a background task rebuilds the inner
    /// client; concurrent crossings collapse onto a single rebuild
    /// through an internal mutex.
    pub fn record_outcome<T>(&self, outcome: &Result<T, SourceError>) {
        self.record_outcome_inner(outcome.as_ref().err());
    }

    fn record_outcome_inner(&self, error: Option<&SourceError>) {
        match error {
            None => {
                self.state
                    .consecutive_transport_failures
                    .store(0, Ordering::Relaxed);
            }
            Some(error) if is_transport_failure(error) => {
                let previous = self
                    .state
                    .consecutive_transport_failures
                    .fetch_add(1, Ordering::Relaxed);
                let crossed = previous.saturating_add(1);
                if crossed >= self.state.rebuild_threshold.get()
                    && self
                        .state
                        .rebuild_in_flight
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    let this = self.clone();
                    let guard = RebuildInFlightGuard(Arc::clone(&self.state));
                    let reason = error.upstream_classification().label();
                    tokio::spawn(async move {
                        let _guard = guard;
                        let _ = this.rebuild_now(reason).await;
                    });
                }
            }
            Some(_) => {}
        }
    }

    /// Forces a rebuild attempt now.
    ///
    /// Exposed for tests and for adapters that want to trigger a rebuild
    /// from an event other than a transport-class failure (for example,
    /// a long idle period detected by an external watchdog). Production
    /// adapters rely on [`Self::record_outcome`] and never call this
    /// directly.
    ///
    /// `reason` becomes the `reason` label on the emitted reconnect
    /// metric and log line.
    pub async fn rebuild_now(&self, reason: &'static str) -> Result<(), ZebraTransportError> {
        let _guard = self.state.rebuild_lock.lock().await;
        // If a concurrent rebuilder already finished, the counter is back to
        // zero and this attempt is redundant.
        if self
            .state
            .consecutive_transport_failures
            .load(Ordering::Relaxed)
            < self.state.rebuild_threshold.get()
        {
            return Ok(());
        }
        record_transport_event(&self.state.peer_label, TransportEvent::Reconnecting, reason);
        match (self.state.rebuilder)().await {
            Ok(fresh) => {
                self.state.inner.store(Arc::new(fresh));
                self.state
                    .consecutive_transport_failures
                    .store(0, Ordering::Relaxed);
                record_transport_event(&self.state.peer_label, TransportEvent::Reconnected, reason);
                Ok(())
            }
            Err(error) => {
                tracing::warn!(
                    target: "zinder::transport",
                    peer = %self.state.peer_label,
                    reason,
                    %error,
                    "transport rebuild failed; next transport-class error will retry",
                );
                Err(error)
            }
        }
    }
}

/// Returns `true` when `error` classifies as a transport-layer failure.
///
/// Reuses the existing [`SourceFailureClass`] mapping: a transport
/// failure is anything that means "the wire to the upstream node is
/// broken or unreachable", which today is
/// [`SourceFailureClass::NodeUnreachable`] (transport-level connect or
/// dispatch failure on the JSON-RPC client) or
/// [`SourceFailureClass::StreamDisconnected`] (gRPC stream torn down).
/// Everything else (`NodeRateLimited`, `UpstreamViewChanged`,
/// `CapabilityMissing`, `ProtocolMismatch`, `Malformed`, `Configuration`)
/// is application state and must not trigger reconnects. An HTTP 429 in
/// particular proves the wire works: rebuilding the client would open new
/// connections to a node that is refusing them for having too many.
#[must_use]
pub fn is_transport_failure(error: &SourceError) -> bool {
    matches!(
        error.upstream_classification(),
        SourceFailureClass::NodeUnreachable | SourceFailureClass::StreamDisconnected,
    )
}

/// Transport-lifecycle events surfaced through tracing + metrics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TransportEvent {
    Reconnecting,
    Reconnected,
}

impl TransportEvent {
    const fn label(self) -> &'static str {
        match self {
            Self::Reconnecting => "transport_reconnecting",
            Self::Reconnected => "transport_reconnected",
        }
    }
}

fn record_transport_event(peer: &str, event: TransportEvent, reason: &'static str) {
    match event {
        TransportEvent::Reconnecting => tracing::warn!(
            target: "zinder::transport",
            peer,
            reason,
            "transport reconnecting",
        ),
        TransportEvent::Reconnected => tracing::info!(
            target: "zinder::transport",
            peer,
            reason,
            "transport reconnected",
        ),
    }
    metrics::counter!(
        "zinder_transport_reconnect_total",
        "peer" => peer.to_owned(),
        "event" => event.label(),
        "reason" => reason,
    )
    .increment(1);
}

#[cfg(test)]
mod indexer_tls_tests {
    use std::time::Duration;

    use rustls::NamedGroup;

    use super::{
        ZebraIndexerChannelOptions, ZebraTransportError, validate_zebra_indexer_endpoint,
        zebra_indexer_client_config, zebra_indexer_endpoint,
    };
    use crate::{NodeIndexerTls, ZebraIndexerSourceTarget};

    fn test_tls() -> eyre::Result<NodeIndexerTls> {
        let ca = rcgen::generate_simple_self_signed(vec!["indexer.test".to_owned()])?;
        Ok(NodeIndexerTls::new().with_ca_cert_pem(ca.cert.pem()))
    }

    #[test]
    fn indexer_client_offers_the_hybrid_post_quantum_group_first() -> eyre::Result<()> {
        let tls = test_tls()?;
        let config = zebra_indexer_client_config(Some(&tls))?;
        let offered = config
            .crypto_provider()
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect::<Vec<_>>();

        assert_eq!(
            offered,
            [
                NamedGroup::X25519MLKEM768,
                NamedGroup::X25519,
                NamedGroup::secp256r1,
                NamedGroup::secp384r1,
            ]
        );
        assert_eq!(config.alpn_protocols, [b"h2".to_vec()]);
        Ok(())
    }

    #[tokio::test]
    async fn indexer_channels_preserve_the_https_dial_target() -> eyre::Result<()> {
        let options = ZebraIndexerChannelOptions {
            connect_timeout: Duration::from_secs(1),
            request_timeout: Duration::from_secs(1),
        };
        for (url, port) in [
            ("https://indexer.test", 443),
            ("https://indexer.test:8230", 8230),
            ("https://[::1]", 443),
            ("https://[::1]:8231", 8231),
        ] {
            let target = ZebraIndexerSourceTarget::new(url).with_tls(test_tls()?);
            let endpoint = zebra_indexer_endpoint(&target, options)?;
            let connector = endpoint
                .tls
                .ok_or_else(|| eyre::eyre!("missing TLS connector"))?;
            assert_eq!(connector.target, url.parse::<tonic::codegen::http::Uri>()?);
            assert_eq!(connector.target.scheme_str(), Some("https"));
            assert_eq!(connector.target.port_u16().unwrap_or(443), port);
            drop(super::connect_zebra_indexer_channel_lazy(&target, options)?);
        }
        Ok(())
    }

    #[tokio::test]
    async fn every_configured_ca_must_be_valid_before_connecting() -> eyre::Result<()> {
        const INVALID: &str = "-----BEGIN CERTIFICATE-----\nAQIDBA==\n-----END CERTIFICATE-----\n";
        let valid = rcgen::generate_simple_self_signed(vec!["indexer.test".to_owned()])?;
        let options = ZebraIndexerChannelOptions {
            connect_timeout: Duration::from_secs(1),
            request_timeout: Duration::from_secs(1),
        };
        for pem in [
            INVALID.to_owned(),
            format!("{}\n{INVALID}", valid.cert.pem()),
        ] {
            let target = ZebraIndexerSourceTarget::new("https://indexer.test")
                .with_tls(NodeIndexerTls::new().with_ca_cert_pem(pem));
            for outcome in [
                super::validate_zebra_indexer_endpoint(&target),
                super::connect_zebra_indexer_channel_lazy(&target, options).map(drop),
                super::connect_zebra_indexer_channel(&target, options)
                    .await
                    .map(drop),
            ] {
                assert!(matches!(outcome,
                    Err(super::ZebraTransportError::TlsConfigRejected(reason))
                        if reason.contains("CA certificate") && !reason.contains("AQIDBA")));
            }
        }
        Ok(())
    }

    #[test]
    fn https_endpoint_runs_its_own_tls_handshake() -> eyre::Result<()> {
        let options = ZebraIndexerChannelOptions {
            connect_timeout: Duration::from_secs(1),
            request_timeout: Duration::from_secs(1),
        };
        let https = ZebraIndexerSourceTarget::new("https://127.0.0.1:8230").with_tls(test_tls()?);
        let endpoint = zebra_indexer_endpoint(&https, options)?;
        assert!(endpoint.tls.is_some());
        assert_eq!(endpoint.channel.uri().scheme_str(), Some("http"));

        let plaintext = ZebraIndexerSourceTarget::new("http://127.0.0.1:8230");
        let endpoint = zebra_indexer_endpoint(&plaintext, options)?;
        assert!(endpoint.tls.is_none());
        Ok(())
    }

    #[test]
    fn configured_ca_with_an_unparsable_certificate_is_rejected() {
        let garbage_der =
            "-----BEGIN CERTIFICATE-----\nAAECAwQFBgcICQ==\n-----END CERTIFICATE-----\n";
        let tls = NodeIndexerTls::new().with_ca_cert_pem(garbage_der);
        let target = ZebraIndexerSourceTarget::new("https://indexer.test").with_tls(tls);

        let validated = validate_zebra_indexer_endpoint(&target);
        assert!(
            matches!(validated, Err(ZebraTransportError::TlsConfigRejected(_))),
            "a CA certificate that does not parse must fail validation: {validated:?}"
        );
    }
}

#[cfg(test)]
mod transport_error_chain_tests {
    use std::fmt;

    use super::transport_error_chain;

    #[derive(Debug)]
    struct ChainedError {
        message: &'static str,
        source: Option<Box<Self>>,
    }

    impl fmt::Display for ChainedError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(self.message)
        }
    }

    impl std::error::Error for ChainedError {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.source
                .as_deref()
                .map(|source| source as &(dyn std::error::Error + 'static))
        }
    }

    fn chain(message: &'static str, causes: &[&'static str]) -> ChainedError {
        let source = causes.iter().rev().fold(None, |source, message| {
            Some(Box::new(ChainedError { message, source }))
        });
        ChainedError { message, source }
    }

    #[test]
    fn keeps_every_distinct_cause() {
        let error = chain(
            "transport error",
            &["tcp connect error", "Connection refused"],
        );

        assert_eq!(
            transport_error_chain(&error),
            "transport error: tcp connect error: Connection refused"
        );
    }

    #[test]
    fn skips_a_cause_its_wrapper_already_printed() {
        let error = chain(
            "transport error",
            &[
                "invalid peer certificate: UnknownIssuer",
                "invalid peer certificate: UnknownIssuer",
            ],
        );

        assert_eq!(
            transport_error_chain(&error),
            "transport error: invalid peer certificate: UnknownIssuer"
        );
    }
}

#[cfg(test)]
mod resilient_client_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn transport_failure() -> SourceError {
        SourceError::NodeUnavailable {
            reason: "test".to_owned(),
        }
    }

    fn non_transport_failure() -> SourceError {
        SourceError::SourceProtocolMismatch { reason: "test" }
    }

    fn rebuilder_counting(
        invocations: Arc<AtomicUsize>,
    ) -> impl Fn() -> BoxFuture<'static, Result<u32, ZebraTransportError>> + Send + Sync + 'static
    {
        move || {
            let invocations = Arc::clone(&invocations);
            Box::pin(async move {
                let next = invocations
                    .fetch_add(1, Ordering::Relaxed)
                    .saturating_add(1);
                let next_u32 = u32::try_from(next).unwrap_or(u32::MAX);
                Ok(next_u32)
            })
        }
    }

    #[test]
    fn is_transport_failure_classifies_node_unreachable_and_stream_disconnected() {
        assert!(is_transport_failure(&transport_failure()));
        assert!(is_transport_failure(
            &SourceError::ChainTipStreamUnavailable {
                reason: "test".to_owned()
            }
        ));
        assert!(!is_transport_failure(&non_transport_failure()));
        assert!(!is_transport_failure(&rate_limited()));
    }

    fn rate_limited() -> SourceError {
        SourceError::NodeRateLimited {
            operation: "getblock",
        }
    }

    #[tokio::test]
    async fn rate_limited_failures_never_rebuild() {
        let invocations = Arc::new(AtomicUsize::new(0));
        let client = ResilientClient::new(
            0_u32,
            "test",
            ZEBRA_REBUILD_THRESHOLD,
            rebuilder_counting(Arc::clone(&invocations)),
        );

        for _ in 0..ZEBRA_REBUILD_THRESHOLD.get().saturating_mul(4) {
            client.record_outcome::<()>(&Err(rate_limited()));
        }
        tokio::task::yield_now().await;

        assert_eq!(invocations.load(Ordering::Relaxed), 0);
        assert_eq!(*client.snapshot(), 0);
    }

    #[tokio::test]
    async fn record_outcome_does_not_rebuild_below_threshold() {
        let invocations = Arc::new(AtomicUsize::new(0));
        let invocations_for_rebuilder = Arc::clone(&invocations);
        let client = ResilientClient::new(0_u32, "test", ZEBRA_REBUILD_THRESHOLD, move || {
            let invocations = Arc::clone(&invocations_for_rebuilder);
            Box::pin(async move {
                invocations.fetch_add(1, Ordering::Relaxed);
                Ok(1)
            })
        });

        // Two failures: still under threshold of 3.
        client.record_outcome::<()>(&Err(transport_failure()));
        client.record_outcome::<()>(&Err(transport_failure()));
        tokio::task::yield_now().await;

        assert_eq!(invocations.load(Ordering::Relaxed), 0);
        assert_eq!(*client.snapshot(), 0);
    }

    #[tokio::test]
    async fn rebuild_now_swaps_inner_client_after_threshold() -> Result<(), ZebraTransportError> {
        let invocations = Arc::new(AtomicUsize::new(0));
        let client = ResilientClient::new(
            0_u32,
            "test",
            ZEBRA_REBUILD_THRESHOLD,
            rebuilder_counting(Arc::clone(&invocations)),
        );

        for _ in 0..ZEBRA_REBUILD_THRESHOLD.get() {
            client.record_outcome::<()>(&Err(transport_failure()));
        }
        client.rebuild_now("node_unreachable").await?;

        assert_eq!(invocations.load(Ordering::Relaxed), 1);
        assert_eq!(*client.snapshot(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_now_is_noop_when_below_threshold() -> Result<(), ZebraTransportError> {
        let invocations = Arc::new(AtomicUsize::new(0));
        let client = ResilientClient::new(
            7_u32,
            "test",
            ZEBRA_REBUILD_THRESHOLD,
            rebuilder_counting(Arc::clone(&invocations)),
        );

        client.rebuild_now("node_unreachable").await?;

        assert_eq!(invocations.load(Ordering::Relaxed), 0);
        assert_eq!(*client.snapshot(), 7);
        Ok(())
    }

    #[tokio::test]
    async fn success_resets_failure_counter() {
        let invocations = Arc::new(AtomicUsize::new(0));
        let client = ResilientClient::new(
            0_u32,
            "test",
            ZEBRA_REBUILD_THRESHOLD,
            rebuilder_counting(Arc::clone(&invocations)),
        );

        // Two failures, then a success: counter should reset before threshold.
        client.record_outcome::<()>(&Err(transport_failure()));
        client.record_outcome::<()>(&Err(transport_failure()));
        client.record_outcome::<()>(&Ok(()));
        client.record_outcome::<()>(&Err(transport_failure()));
        tokio::task::yield_now().await;

        // Only one of the four record_outcome calls left the counter
        // non-zero, which is below threshold; no rebuild should fire.
        assert_eq!(invocations.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn non_transport_failures_do_not_advance_counter() {
        let invocations = Arc::new(AtomicUsize::new(0));
        let client = ResilientClient::new(
            0_u32,
            "test",
            ZEBRA_REBUILD_THRESHOLD,
            rebuilder_counting(Arc::clone(&invocations)),
        );

        for _ in 0..10 {
            client.record_outcome::<()>(&Err(non_transport_failure()));
        }
        tokio::task::yield_now().await;

        assert_eq!(invocations.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn indexer_channel_policy_enables_tcp_nodelay() -> Result<(), ZebraTransportError> {
        let endpoint = Endpoint::from_shared("http://127.0.0.1:8138")
            .map_err(|error| ZebraTransportError::InvalidEndpoint(error.to_string()))?;
        let configured = with_indexer_channel_policy(
            endpoint,
            ZebraIndexerChannelOptions {
                connect_timeout: Duration::from_secs(5),
                request_timeout: Duration::from_secs(30),
            },
        );
        assert!(configured.get_tcp_nodelay());
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_transport_errors_spawn_at_most_one_rebuild() {
        let invocations = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let fail_first = Arc::new(AtomicBool::new(true));

        let client = ResilientClient::new(0_u32, "test", ZEBRA_REBUILD_THRESHOLD, {
            let invocations = Arc::clone(&invocations);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            let fail_first = Arc::clone(&fail_first);
            move || {
                let invocations = Arc::clone(&invocations);
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                let fail_first = Arc::clone(&fail_first);
                Box::pin(async move {
                    let attempt = invocations.fetch_add(1, Ordering::SeqCst) + 1;
                    entered.notify_one();
                    release.notified().await;
                    if fail_first.swap(false, Ordering::SeqCst) {
                        Err(ZebraTransportError::ConnectFailed(
                            "simulated failure".to_owned(),
                        ))
                    } else {
                        Ok(u32::try_from(attempt).unwrap_or(u32::MAX))
                    }
                })
            }
        });

        // Fire a burst of errors well past threshold while the first rebuild is
        // parked; only one rebuild task may be spawned.
        for _ in 0..32 {
            client.record_outcome::<()>(&Err(transport_failure()));
        }
        entered.notified().await;
        assert!(client.state.rebuild_in_flight.load(Ordering::Acquire));
        assert_eq!(invocations.load(Ordering::SeqCst), 1);

        // Release the first (failing) rebuild and wait for the RAII guard to clear.
        release.notify_waiters();
        while client.state.rebuild_in_flight.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
        assert_eq!(invocations.load(Ordering::SeqCst), 1);
        assert_eq!(*client.snapshot(), 0);

        // A subsequent transport error must be able to trigger a retry now that
        // the guard has reset.
        client.record_outcome::<()>(&Err(transport_failure()));
        entered.notified().await;
        release.notify_waiters();
        while client.state.rebuild_in_flight.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
        assert_eq!(invocations.load(Ordering::SeqCst), 2);
        assert_eq!(*client.snapshot(), 2);
    }
}
