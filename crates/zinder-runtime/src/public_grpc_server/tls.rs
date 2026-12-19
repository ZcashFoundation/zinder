//! PEM configuration and certificate rotation for public gRPC listeners.

use std::{
    borrow::Cow,
    fmt,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use arc_swap::ArcSwap;
use rustls::{
    RootCertStore, ServerConfig,
    crypto::ring,
    server::{ClientHello, ParsedCertificate, ResolvesServerCert, WebPkiClientVerifier},
    sign::CertifiedKey,
};
use serde::{Deserialize, Serialize};
use tokio::{sync::Semaphore, time};
use tokio_util::sync::CancellationToken;
use zinder_source::tls_pem::{parse_certificates, parse_private_key};

use super::ClientAddressSource;
use crate::{ConfigError, SecretInput, guard_serving_bind};

pub(super) const MAX_PENDING_TLS_HANDSHAKES: usize = 128;
pub(super) const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const HTTP2_ALPN: &[u8] = b"h2";
pub(super) const HTTP1_ALPN: &[u8] = b"http/1.1";
const RELOAD_INTERVAL: Duration = Duration::from_secs(60);

/// PEM settings for a lightwalletd compatibility or Explorer gRPC listener.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PublicGrpcTlsSection {
    /// Path to the server PEM certificate chain, leaf first.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cert_path: Option<PathBuf>,
    /// Inline server PEM certificate chain, mutually exclusive with `cert_path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cert_pem: Option<SecretInput>,
    /// Path to the server PEM private key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_path: Option<PathBuf>,
    /// Inline PEM private key, mutually exclusive with `key_path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_pem: Option<SecretInput>,
}

impl PublicGrpcTlsSection {
    /// Returns whether the listener reads any TLS material from a file.
    #[must_use]
    pub const fn has_files(&self) -> bool {
        self.cert_path.is_some() || self.key_path.is_some()
    }
}

/// PEM settings for the native `ChainIndex` and `WalletIndex` gRPC listener.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct QueryTlsSection {
    /// Path to the server PEM certificate chain, leaf first.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cert_path: Option<PathBuf>,
    /// Inline server PEM certificate chain, mutually exclusive with `cert_path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cert_pem: Option<SecretInput>,
    /// Path to the server PEM private key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_path: Option<PathBuf>,
    /// Inline PEM private key, mutually exclusive with `key_path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_pem: Option<SecretInput>,
    /// Path to the PEM CA bundle that verifies mandatory TLS client certificates.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_ca_path: Option<PathBuf>,
    /// Inline client CA bundle, mutually exclusive with `client_ca_path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_ca_pem: Option<SecretInput>,
}

impl QueryTlsSection {
    /// Returns whether the listener reads any TLS material from a file.
    #[must_use]
    pub const fn has_files(&self) -> bool {
        self.cert_path.is_some() || self.key_path.is_some() || self.client_ca_path.is_some()
    }
}

impl From<PublicGrpcTlsSection> for QueryTlsSection {
    fn from(section: PublicGrpcTlsSection) -> Self {
        Self {
            cert_path: section.cert_path,
            cert_pem: section.cert_pem,
            key_path: section.key_path,
            key_pem: section.key_pem,
            client_ca_path: None,
            client_ca_pem: None,
        }
    }
}

/// Validated PEM configuration for a public gRPC listener.
#[derive(Clone)]
pub struct PublicGrpcTls {
    role: &'static str,
    section: QueryTlsSection,
    initial: Arc<ServerConfig>,
}

impl fmt::Debug for PublicGrpcTls {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PublicGrpcTls")
            .field("role", &self.role)
            .field("section", &self.section)
            .finish_non_exhaustive()
    }
}

impl PublicGrpcTls {
    /// Validates the identity, any client CA, and the listener's client address policy.
    ///
    /// Reports a configuration error naming the offending field before binding.
    pub fn resolve(
        role: &'static str,
        section: QueryTlsSection,
        client_address: ClientAddressSource,
    ) -> Result<Self, ConfigError> {
        if client_address.trust_proxy_client_address() {
            return Err(ConfigError::invalid(format!(
                "{role}.trust_proxy_client_address must be false when {role}.tls is configured"
            )));
        }
        if role != "query" {
            for (configured, field) in [
                (section.client_ca_path.is_some(), "client_ca_path"),
                (section.client_ca_pem.is_some(), "client_ca_pem"),
            ] {
                if configured {
                    return Err(field_error(role, field, "is supported only on query.tls"));
                }
            }
        }
        let initial = Arc::new(build_server_config(role, &section)?);
        Ok(Self {
            role,
            section,
            initial,
        })
    }

    /// Returns the configuration inputs for effective configuration output.
    /// Inline PEMs are redacted by their serializers.
    #[must_use]
    pub fn query_section(&self) -> QueryTlsSection {
        self.section.clone()
    }

    /// Returns the server identity inputs for effective configuration output.
    /// Inline PEMs are redacted by their serializers.
    #[must_use]
    pub fn identity_section(&self) -> PublicGrpcTlsSection {
        PublicGrpcTlsSection {
            cert_path: self.section.cert_path.clone(),
            cert_pem: self.section.cert_pem.clone(),
            key_path: self.section.key_path.clone(),
            key_pem: self.section.key_pem.clone(),
        }
    }

    /// Registers the Unix reload handler for file-backed TLS before the
    /// role publishes its operational endpoint. The listener subscribes to
    /// the signal when it starts serving. Call from a Tokio runtime.
    ///
    /// # Errors
    ///
    /// Returns an error if the operating system rejects signal registration.
    pub fn prepare_reload_signal(&self) -> Result<(), ConfigError> {
        #[cfg(unix)]
        if self.section.has_files() {
            use tokio::signal::unix::{SignalKind, signal};
            // Tokio keeps the process handler installed after its receiver is dropped.
            drop(signal(SignalKind::hangup()).map_err(|error| {
                ConfigError::invalid(format!(
                    "{}.tls: unable to register SIGHUP: {error}",
                    self.role
                ))
            })?);
        }
        Ok(())
    }
}

/// Enforces the plaintext bind policy unless the public gRPC listener has a validated TLS identity.
pub fn guard_public_grpc_bind(
    field: &str,
    addr: SocketAddr,
    allow_public_bind: bool,
    tls: Option<&PublicGrpcTls>,
) -> Result<(), ConfigError> {
    if tls.is_none() {
        guard_serving_bind(field, addr, allow_public_bind)?;
    }
    Ok(())
}

fn field_error(role: &str, field: &str, reason: impl std::fmt::Display) -> ConfigError {
    ConfigError::invalid(format!("{role}.tls.{field}: {reason}"))
}

struct Pem<'a> {
    field: String,
    bytes: Cow<'a, [u8]>,
}

impl Pem<'_> {
    fn error(&self, role: &str, reason: impl std::fmt::Display) -> ConfigError {
        field_error(role, &self.field, reason)
    }
}

fn load_pem<'a>(
    role: &str,
    name: &str,
    path: Option<&Path>,
    inline: Option<&'a SecretInput>,
) -> Result<Option<Pem<'a>>, ConfigError> {
    let path_field = format!("{name}_path");
    let inline_field = format!("{name}_pem");
    match (path, inline) {
        (Some(_), Some(_)) => Err(field_error(
            role,
            &path_field,
            format!("is mutually exclusive with {role}.tls.{inline_field}"),
        )),
        (Some(path), None) => {
            let path_text = path.to_string_lossy();
            if path_text.trim().is_empty()
                || path_text.trim() == crate::config::REDACTED_PLACEHOLDER
            {
                return Err(field_error(
                    role,
                    &path_field,
                    "must name a readable PEM file",
                ));
            }
            let bytes = std::fs::read(path)
                .map_err(|error| field_error(role, &path_field, error.kind()))?;
            Ok(Some(Pem {
                field: path_field,
                bytes: Cow::Owned(bytes),
            }))
        }
        (None, Some(secret)) => Ok(Some(Pem {
            field: inline_field,
            bytes: Cow::Borrowed(secret.expose_secret().as_bytes()),
        })),
        (None, None) => Ok(None),
    }
}

fn build_server_config(role: &str, section: &QueryTlsSection) -> Result<ServerConfig, ConfigError> {
    let cert = load_pem(
        role,
        "cert",
        section.cert_path.as_deref(),
        section.cert_pem.as_ref(),
    )?
    .ok_or_else(|| {
        field_error(
            role,
            "cert_path",
            format!("or {role}.tls.cert_pem is required"),
        )
    })?;
    let key = load_pem(
        role,
        "key",
        section.key_path.as_deref(),
        section.key_pem.as_ref(),
    )?
    .ok_or_else(|| {
        field_error(
            role,
            "key_path",
            format!("or {role}.tls.key_pem is required"),
        )
    })?;
    #[allow(
        deprecated,
        reason = "rustls 0.23.48 deprecates the ring provider for lacking post-quantum key exchange; the workspace keeps ring until a provider change is decided."
    )]
    let provider = Arc::new(ring::default_provider());
    let chain = parse_certificates(&cert.bytes).map_err(|error| cert.error(role, error))?;
    for certificate in &chain {
        ParsedCertificate::try_from(certificate).map_err(|error| cert.error(role, error))?;
    }
    let private_key = parse_private_key(&key.bytes).map_err(|error| key.error(role, error))?;
    let signing_key = provider
        .key_provider
        .load_private_key(private_key)
        .map_err(|error| key.error(role, error))?;
    let identity = CertifiedKey::new(chain, signing_key);
    identity.keys_match().map_err(|error| {
        key.error(
            role,
            format!("does not match {role}.tls.{}: {error}", cert.field),
        )
    })?;
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .map_err(|error| ConfigError::invalid(format!("{role}.tls: {error}")))?;
    let builder = match load_pem(
        role,
        "client_ca",
        section.client_ca_path.as_deref(),
        section.client_ca_pem.as_ref(),
    )? {
        Some(ca) => {
            let mut roots = RootCertStore::empty();
            for certificate in
                parse_certificates(&ca.bytes).map_err(|error| ca.error(role, error))?
            {
                roots
                    .add(certificate)
                    .map_err(|error| ca.error(role, error))?;
            }
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|error| ca.error(role, error))?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let mut config = builder.with_cert_resolver(Arc::new(RequireAlpn(Arc::new(identity))));
    config.max_early_data_size = 0;
    Ok(config)
}

#[derive(Debug)]
struct RequireAlpn(Arc<CertifiedKey>);

impl ResolvesServerCert for RequireAlpn {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        // rustls checks for overlap when the client offers ALPN, but treats
        // an omitted extension as optional on a TCP listener.
        let _offered = hello.alpn()?;
        Some(Arc::clone(&self.0))
    }
}

pub(super) struct ListenerTls {
    config: ArcSwap<ServerConfig>,
    pub(super) handshakes: Semaphore,
}

impl ListenerTls {
    pub(super) fn start(
        settings: PublicGrpcTls,
        accept_http1: bool,
        drain: CancellationToken,
    ) -> Arc<Self> {
        let tls = Arc::new(Self {
            config: ArcSwap::from_pointee(with_alpn((*settings.initial).clone(), accept_http1)),
            handshakes: Semaphore::new(MAX_PENDING_TLS_HANDSHAKES),
        });
        if settings.section.has_files() {
            let signal = reload_signal();
            tokio::spawn(Arc::clone(&tls).reload_loop(settings, accept_http1, drain, signal));
        }
        tls
    }

    pub(super) fn config(&self) -> Arc<ServerConfig> {
        self.config.load_full()
    }

    async fn reload_loop(
        self: Arc<Self>,
        settings: PublicGrpcTls,
        accept_http1: bool,
        drain: CancellationToken,
        mut signal: ReloadSignal,
    ) {
        let mut timer = time::interval_at(time::Instant::now() + RELOAD_INTERVAL, RELOAD_INTERVAL);
        timer.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = drain.cancelled() => return,
                _ = timer.tick() => {},
                () = wait_for_reload_signal(&mut signal) => {},
            }
            let role = settings.role;
            let section = settings.section.clone();
            let candidate =
                tokio::task::spawn_blocking(move || build_server_config(role, &section));
            let outcome = tokio::select! {
                () = drain.cancelled() => return,
                outcome = candidate => outcome,
            };
            match outcome {
                Ok(Ok(config)) => {
                    self.config.store(Arc::new(with_alpn(config, accept_http1)));
                }
                Ok(Err(error)) => log_reload_error(role, &error),
                Err(error) => log_reload_error(role, &error),
            }
        }
    }
}

fn with_alpn(mut config: ServerConfig, accept_http1: bool) -> ServerConfig {
    config.alpn_protocols.push(HTTP2_ALPN.to_vec());
    if accept_http1 {
        config.alpn_protocols.push(HTTP1_ALPN.to_vec());
    }
    config
}

#[cfg(unix)]
type ReloadSignal = Option<tokio::signal::unix::Signal>;
#[cfg(not(unix))]
type ReloadSignal = ();

#[cfg(unix)]
fn reload_signal() -> ReloadSignal {
    use tokio::signal::unix::{SignalKind, signal};
    match signal(SignalKind::hangup()) {
        Ok(signal) => Some(signal),
        Err(error) => {
            tracing::warn!(%error, "unable to register SIGHUP for public gRPC TLS reload");
            None
        }
    }
}

#[cfg(not(unix))]
const fn reload_signal() -> ReloadSignal {}

#[cfg(unix)]
async fn wait_for_reload_signal(signal: &mut ReloadSignal) {
    if let Some(signal) = signal
        && signal.recv().await.is_some()
    {
        return;
    }
    std::future::pending::<()>().await;
}

#[cfg(not(unix))]
async fn wait_for_reload_signal(_: &mut ReloadSignal) {
    std::future::pending::<()>().await;
}

fn log_reload_error(role: &str, error: &dyn std::fmt::Display) {
    tracing::error!(
        target: "zinder::runtime",
        event = "grpc_tls_reload_failed",
        listener = role,
        %error,
        "keeping the current public gRPC TLS configuration"
    );
}
