//! Pure-Rust TLS (`rustls` + `tokio-rustls`) connector and URL normalization for PostgreSQL.

use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use rustls_pki_types::pem::PemObject as _;
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_postgres::config::SslMode as PgSslMode;
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream as RustlsClientStream;
use url::Url;

use crate::PostgresStoreError;

/// TLS verification policy for PostgreSQL connections.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum PostgresSslMode {
    /// Disable TLS entirely (must only be used for isolated local unix/loopback testing).
    Disable,
    /// Attempt TLS first without verifying CA/hostname; fall back to cleartext if declined.
    #[default]
    Prefer,
    /// Require TLS encryption without verifying server identity unless `ca_cert_pem` is pinned.
    Require,
    /// Require TLS and validate server certificate chain against trust roots (ignoring SAN mismatch).
    VerifyCa,
    /// Require TLS and validate both CA trust chain and server DNS/IP SAN identity.
    VerifyFull,
}

impl PostgresSslMode {
    /// Parses libpq `sslmode` string (`disable`, `prefer`, `require`, `verify-ca`, `verify-full`).
    pub fn parse(raw: &str) -> Result<Self, PostgresStoreError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disable" => Ok(Self::Disable),
            "prefer" => Ok(Self::Prefer),
            "require" => Ok(Self::Require),
            "verify-ca" | "verify_ca" => Ok(Self::VerifyCa),
            "verify-full" | "verify_full" => Ok(Self::VerifyFull),
            // The supplied value is not echoed: a malformed DSN can carry the
            // rest of the connection string, password included, into it.
            _ => Err(PostgresStoreError::config(
                "unsupported postgres ssl_mode (expected disable|prefer|require|verify-ca|verify-full)",
            )),
        }
    }

    const fn tokio_postgres_mode(self) -> PgSslMode {
        match self {
            Self::Disable => PgSslMode::Disable,
            Self::Prefer => PgSslMode::Prefer,
            Self::Require | Self::VerifyCa | Self::VerifyFull => PgSslMode::Require,
        }
    }
}

/// Normalized PostgreSQL DSN settings prepared for `tokio-postgres` + `MakeRustlsConnect`.
#[derive(Clone)]
pub(crate) struct PreparedPostgresEndpoint {
    pub(crate) pg_config: tokio_postgres::Config,
    pub(crate) effective_ssl_mode: PostgresSslMode,
}

/// Normalizes a PostgreSQL URL/DSN and reconciles `?sslmode=` with `configured_ssl_mode`.
pub(crate) fn prepare_postgres_endpoint(
    database_url: &SecretString,
    configured_ssl_mode: PostgresSslMode,
) -> Result<PreparedPostgresEndpoint, PostgresStoreError> {
    let raw = database_url.expose_secret().trim();
    if raw.is_empty() {
        return Err(PostgresStoreError::config(
            "postgres database_url must not be empty",
        ));
    }

    let (sanitized_dsn, url_ssl_mode) = extract_sslmode_from_dsn(raw)?;
    let effective_ssl_mode = url_ssl_mode.unwrap_or(configured_ssl_mode);

    let mut pg_config: tokio_postgres::Config = sanitized_dsn.parse().map_err(|err| {
        PostgresStoreError::config(format!(
            "invalid postgres database_url ({}): {err}",
            crate::redact_postgres_url(raw)
        ))
    })?;
    pg_config.ssl_mode(effective_ssl_mode.tokio_postgres_mode());
    Ok(PreparedPostgresEndpoint {
        pg_config,
        effective_ssl_mode,
    })
}

fn extract_sslmode_from_dsn(
    raw: &str,
) -> Result<(String, Option<PostgresSslMode>), PostgresStoreError> {
    if !raw.contains("://") {
        return extract_sslmode_from_kv_dsn(raw);
    }
    let mut parsed = Url::parse(raw).map_err(|err| {
        PostgresStoreError::config(format!("malformed postgres database URL: {err}"))
    })?;
    let mut found_sslmode: Option<PostgresSslMode> = None;
    let mut kept_pairs: Vec<(String, String)> = Vec::new();
    for (param_key, param_val) in parsed.query_pairs() {
        if param_key.eq_ignore_ascii_case("sslmode") {
            let mode = PostgresSslMode::parse(&param_val)?;
            if let Some(prev) = found_sslmode
                && prev != mode
            {
                return Err(PostgresStoreError::config(
                    "conflicting sslmode parameters in postgres database_url",
                ));
            }
            found_sslmode = Some(mode);
        } else {
            kept_pairs.push((param_key.into_owned(), param_val.into_owned()));
        }
    }
    if found_sslmode.is_some() {
        parsed.set_query(None);
        if !kept_pairs.is_empty() {
            let mut serializer = parsed.query_pairs_mut();
            for (param_key, param_val) in kept_pairs {
                serializer.append_pair(&param_key, &param_val);
            }
        }
    }
    Ok((parsed.into(), found_sslmode))
}

fn extract_sslmode_from_kv_dsn(
    raw: &str,
) -> Result<(String, Option<PostgresSslMode>), PostgresStoreError> {
    let mut found_sslmode: Option<PostgresSslMode> = None;
    let mut kept_tokens: Vec<String> = Vec::new();
    let bytes = raw.as_bytes();
    let mut idx = 0_usize;
    while idx < bytes.len() {
        while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
            idx += 1;
        }
        if idx >= bytes.len() {
            break;
        }
        let start = idx;
        let mut in_single_quote = false;
        let mut escaped = false;
        while idx < bytes.len() {
            let ch = bytes[idx];
            if escaped {
                escaped = false;
            } else if in_single_quote {
                if ch == b'\\' {
                    escaped = true;
                } else if ch == b'\'' {
                    in_single_quote = false;
                }
            } else if ch == b'\'' {
                in_single_quote = true;
            } else if ch.is_ascii_whitespace() {
                break;
            }
            idx += 1;
        }
        let token = &raw[start..idx];
        if let Some((key, val_raw)) = token.split_once('=')
            && key.eq_ignore_ascii_case("sslmode")
        {
            let unquoted = val_raw
                .strip_prefix('\'')
                .and_then(|rest| rest.strip_suffix('\''))
                .unwrap_or(val_raw);
            let mode = PostgresSslMode::parse(unquoted)?;
            if let Some(prev) = found_sslmode
                && prev != mode
            {
                return Err(PostgresStoreError::config(
                    "conflicting sslmode parameters in postgres database_url",
                ));
            }
            found_sslmode = Some(mode);
        } else {
            kept_tokens.push(token.to_owned());
        }
    }
    Ok((kept_tokens.join(" "), found_sslmode))
}

/// Pure-Rust `tokio_postgres::tls::MakeTlsConnect` backed by `rustls` + `tokio-rustls`.
#[derive(Clone)]
pub(crate) struct MakeRustlsConnect {
    connector: TlsConnector,
}

impl MakeRustlsConnect {
    /// Builds a connector configured for `ssl_mode` with optional explicit PEM CA certificates.
    pub(crate) fn new(
        ssl_mode: PostgresSslMode,
        ca_cert_pem: Option<&SecretString>,
    ) -> Result<Self, PostgresStoreError> {
        #[allow(
            deprecated,
            reason = "rustls 0.23.48 deprecates the ring provider for lacking post-quantum key exchange; the workspace keeps ring until a provider change is decided."
        )]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let client_config = match ssl_mode {
            PostgresSslMode::Disable | PostgresSslMode::Prefer => {
                build_unverified_client_config(Arc::clone(&provider))?
            }
            PostgresSslMode::Require => match ca_cert_pem {
                Some(pem) => {
                    let roots = build_root_store(Some(pem))?;
                    build_ca_only_client_config(provider, Arc::new(roots))?
                }
                None => build_unverified_client_config(provider)?,
            },
            PostgresSslMode::VerifyCa => {
                let roots = build_root_store(ca_cert_pem)?;
                build_ca_only_client_config(provider, Arc::new(roots))?
            }
            PostgresSslMode::VerifyFull => {
                let roots = build_root_store(ca_cert_pem)?;
                ClientConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .map_err(|err| PostgresStoreError::Tls {
                        reason: format!("rustls protocol configuration failed: {err}"),
                    })?
                    .with_root_certificates(roots)
                    .with_no_client_auth()
            }
        };
        Ok(Self {
            connector: TlsConnector::from(Arc::new(client_config)),
        })
    }
}

impl fmt::Debug for MakeRustlsConnect {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MakeRustlsConnect")
            .finish_non_exhaustive()
    }
}

impl<S> MakeTlsConnect<S> for MakeRustlsConnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = RustlsPostgresStream<S>;
    type TlsConnect = RustlsConnect;
    type Error = io::Error;

    fn make_tls_connect(&mut self, domain: &str) -> Result<Self::TlsConnect, Self::Error> {
        let server_name = ServerName::try_from(domain.to_owned()).map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid PostgreSQL TLS server name '{domain}': {err}"),
            )
        })?;
        Ok(RustlsConnect {
            connector: self.connector.clone(),
            server_name,
        })
    }
}

/// Per-connection TLS handshake future factory for `tokio-postgres`.
pub(crate) struct RustlsConnect {
    connector: TlsConnector,
    server_name: ServerName<'static>,
}

impl<S> TlsConnect<S> for RustlsConnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = RustlsPostgresStream<S>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Stream, Self::Error>> + Send>>;

    fn connect(self, stream: S) -> Self::Future {
        Box::pin(async move {
            let tls_stream = self.connector.connect(self.server_name, stream).await?;
            Ok(RustlsPostgresStream { inner: tls_stream })
        })
    }
}

/// Active `tokio-rustls` stream exposed to `tokio-postgres` with `tls-server-end-point` binding.
pub(crate) struct RustlsPostgresStream<S> {
    inner: RustlsClientStream<S>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for RustlsPostgresStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for RustlsPostgresStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> TlsStream for RustlsPostgresStream<S> {
    fn channel_binding(&self) -> ChannelBinding {
        let (_, session) = self.inner.get_ref();
        let Some(leaf_cert) = session.peer_certificates().and_then(|certs| certs.first()) else {
            return ChannelBinding::none();
        };
        let digest = Sha256::digest(leaf_cert.as_ref());
        ChannelBinding::tls_server_end_point(digest.to_vec())
    }
}

fn build_root_store(
    ca_cert_pem: Option<&SecretString>,
) -> Result<RootCertStore, PostgresStoreError> {
    let mut store = RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    for cert in native.certs {
        drop(store.add(cert));
    }
    if let Some(pem_secret) = ca_cert_pem {
        let pem_bytes = pem_secret.expose_secret().as_bytes();
        let mut parsed_count = 0usize;
        for cert_res in CertificateDer::pem_slice_iter(pem_bytes) {
            let cert = cert_res.map_err(|err| PostgresStoreError::Tls {
                reason: format!("invalid CA certificate PEM: {err}"),
            })?;
            store.add(cert).map_err(|err| PostgresStoreError::Tls {
                reason: format!("failed adding CA certificate to trust store: {err}"),
            })?;
            parsed_count += 1;
        }
        if parsed_count == 0 {
            return Err(PostgresStoreError::Tls {
                reason: "configured postgres ca_cert_pem contains no X.509 certificates".to_owned(),
            });
        }
    } else if store.is_empty() {
        return Err(PostgresStoreError::Tls {
            reason: "no system TLS root certificates loaded and no ca_cert_pem configured"
                .to_owned(),
        });
    }
    Ok(store)
}

fn build_unverified_client_config(
    provider: Arc<CryptoProvider>,
) -> Result<ClientConfig, PostgresStoreError> {
    let verifier = Arc::new(UnverifiedServerCertVerifier { provider });
    Ok(
        ClientConfig::builder_with_provider(Arc::clone(&verifier.provider))
            .with_safe_default_protocol_versions()
            .map_err(|err| PostgresStoreError::Tls {
                reason: format!("rustls protocol configuration failed: {err}"),
            })?
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_no_client_auth(),
    )
}

fn build_ca_only_client_config(
    provider: Arc<CryptoProvider>,
    roots: Arc<RootCertStore>,
) -> Result<ClientConfig, PostgresStoreError> {
    let webpki_verifier = WebPkiServerVerifier::builder_with_provider(roots, Arc::clone(&provider))
        .build()
        .map_err(|err| PostgresStoreError::Tls {
            reason: format!("failed initializing CA verifier: {err}"),
        })?;
    let verifier = Arc::new(CaOnlyVerifier {
        provider: Arc::clone(&provider),
        inner: webpki_verifier,
    });
    ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| PostgresStoreError::Tls {
            reason: format!("rustls protocol configuration failed: {err}"),
        })?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth()
        .pipe(Ok)
}

trait PipeExt: Sized {
    fn pipe<T>(self, func: impl FnOnce(Self) -> T) -> T {
        func(self)
    }
}

impl<T> PipeExt for T {}

#[derive(Debug)]
struct UnverifiedServerCertVerifier {
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for UnverifiedServerCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[derive(Debug)]
struct CaOnlyVerifier {
    provider: Arc<CryptoProvider>,
    inner: Arc<WebPkiServerVerifier>,
}

impl ServerCertVerifier for CaOnlyVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(verified) => Ok(verified),
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            Err(err) => Err(err),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use rustls::ServerConfig;
    use rustls::pki_types::PrivateKeyDer;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::TlsAcceptor;

    use super::*;

    fn test_server_config_with_san(san: &str) -> eyre::Result<(Arc<ServerConfig>, SecretString)> {
        let mut ca_params = rcgen::CertificateParams::default();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate()?;
        let ca_issuer = rcgen::CertifiedIssuer::self_signed(ca_params, ca_key)?;

        let mut leaf_params = rcgen::CertificateParams::new(vec![san.to_owned()])?;
        leaf_params.is_ca = rcgen::IsCa::NoCa;
        let leaf_key = rcgen::KeyPair::generate()?;
        let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_issuer)?;

        #[allow(
            deprecated,
            reason = "rustls 0.23.48 deprecates the ring provider for lacking post-quantum key exchange; the workspace keeps ring until a provider change is decided."
        )]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let key_der = PrivateKeyDer::try_from(leaf_key.serialize_der())
            .map_err(|err| eyre::eyre!("private key der: {err}"))?;
        let server_cfg = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(
                vec![leaf_cert.der().clone(), ca_issuer.der().clone()],
                key_der,
            )?;
        Ok((Arc::new(server_cfg), SecretString::from(ca_issuer.pem())))
    }

    async fn handshake_over_loopback(
        server_cfg: Arc<ServerConfig>,
        ssl_mode: PostgresSslMode,
        ca_pem: Option<&SecretString>,
        dial_host: &str,
    ) -> Result<ChannelBinding, Box<dyn std::error::Error + Send + Sync>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let acceptor = TlsAcceptor::from(server_cfg);
        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut tls = acceptor.accept(tcp).await?;
            let mut ping = [0_u8; 4];
            tls.read_exact(&mut ping).await?;
            tls.write_all(b"pong").await?;
            tls.shutdown().await?;
            Ok::<(), io::Error>(())
        });

        let mut connector = MakeRustlsConnect::new(ssl_mode, ca_pem)?;
        let tcp = TcpStream::connect(addr).await?;
        let mut stream = <MakeRustlsConnect as MakeTlsConnect<TcpStream>>::make_tls_connect(
            &mut connector,
            dial_host,
        )?
        .connect(tcp)
        .await?;
        stream.write_all(b"ping").await?;
        stream.flush().await?;
        let mut reply = [0_u8; 4];
        stream.read_exact(&mut reply).await?;
        assert_eq!(&reply, b"pong");
        let binding = stream.channel_binding();
        server_task.await??;
        Ok(binding)
    }

    #[tokio::test]
    async fn rustls_verify_full_and_verify_ca_enforce_trust_and_hostname() -> eyre::Result<()> {
        let (trusted_srv, trusted_ca) = test_server_config_with_san("pg.zinder.internal")?;
        let (other_srv, _) = test_server_config_with_san("evil.zinder.internal")?;
        let (rogue_matching_srv, _) = test_server_config_with_san("pg.zinder.internal")?;

        let binding = handshake_over_loopback(
            Arc::clone(&trusted_srv),
            PostgresSslMode::VerifyFull,
            Some(&trusted_ca),
            "pg.zinder.internal",
        )
        .await
        .map_err(|err| eyre::eyre!("verify-full valid cert failed: {err}"))?;
        let _ = binding;

        let mismatch_full = handshake_over_loopback(
            Arc::clone(&trusted_srv),
            PostgresSslMode::VerifyFull,
            Some(&trusted_ca),
            "wrong.zinder.internal",
        )
        .await;
        assert!(
            mismatch_full.is_err(),
            "verify-full must reject SAN mismatch"
        );

        assert!(
            handshake_over_loopback(
                trusted_srv,
                PostgresSslMode::VerifyCa,
                Some(&trusted_ca),
                "wrong.zinder.internal",
            )
            .await
            .is_ok(),
            "verify-ca allows hostname mismatch when CA chain is trusted"
        );

        assert!(
            handshake_over_loopback(
                other_srv,
                PostgresSslMode::VerifyCa,
                Some(&trusted_ca),
                "wrong.zinder.internal",
            )
            .await
            .is_err(),
            "verify-ca must still reject untrusted CA chains even with SAN mismatch"
        );

        assert!(
            handshake_over_loopback(
                rogue_matching_srv,
                PostgresSslMode::VerifyCa,
                Some(&trusted_ca),
                "pg.zinder.internal",
            )
            .await
            .is_err(),
            "verify-ca must reject untrusted CA chains with matching SAN"
        );
        Ok(())
    }

    #[test]
    fn an_unsupported_ssl_mode_names_the_supported_values_without_echoing_input() -> eyre::Result<()>
    {
        const SENTINEL: &str = "zinder-sslmode-sentinel";
        let outcome = PostgresSslMode::parse(SENTINEL);
        let Err(error @ PostgresStoreError::Config { .. }) = outcome else {
            return Err(eyre::eyre!(
                "expected a configuration error, got {outcome:?}"
            ));
        };
        let display = error.to_string();
        assert!(
            display.contains("disable|prefer|require|verify-ca|verify-full"),
            "the error must list the supported values: {display}",
        );
        assert!(!display.contains(SENTINEL));
        assert!(!format!("{error:?}").contains(SENTINEL));
        Ok(())
    }

    #[test]
    fn a_malformed_ssl_mode_in_the_database_url_is_not_reflected() -> eyre::Result<()> {
        const SENTINEL: &str = "zinder-dsn-sentinel";
        let cases = [
            // An unterminated quote carries the rest of the DSN into the value.
            format!("host=127.0.0.1 sslmode='verify-full password={SENTINEL}"),
            format!("host=127.0.0.1 password=p sslmode='{SENTINEL}'"),
            format!("postgres://u:p@127.0.0.1:1/zinder?sslmode={SENTINEL}"),
            format!("postgres://u:p@127.0.0.1:1/zinder?sslmode=require%26password%3D{SENTINEL}"),
        ];
        for database_url in cases {
            let config = crate::connection::PostgresPoolConfig::new(
                SecretString::from(database_url),
                "public",
            );
            let outcome = crate::connection::PostgresProbePool::new(config);
            let Err(error @ PostgresStoreError::Config { .. }) = outcome else {
                return Err(eyre::eyre!(
                    "expected a configuration error, got {:?}",
                    outcome.map(|_| "a pool")
                ));
            };
            let display = error.to_string();
            assert!(display.contains("disable|prefer|require|verify-ca|verify-full"));
            assert!(
                !display.contains(SENTINEL),
                "Display reflected input: {display}"
            );
            assert!(!format!("{error:?}").contains(SENTINEL));
        }
        Ok(())
    }

    #[test]
    fn redact_postgres_url_and_sslmode_query_override() -> eyre::Result<()> {
        let redacted = crate::redact_postgres_url(
            "postgres://writer_user:supersecret@db.internal:6432/zinder?sslmode=require",
        );
        assert!(!redacted.contains("writer_user"));
        assert!(!redacted.contains("supersecret"));
        assert!(!redacted.contains("sslmode"));

        let prepared = prepare_postgres_endpoint(
            &SecretString::from(
                "postgres://u:p@127.0.0.1:6432/zinder?sslmode=verify-full&application_name=zinder"
                    .to_owned(),
            ),
            PostgresSslMode::Prefer,
        )?;
        assert_eq!(prepared.effective_ssl_mode, PostgresSslMode::VerifyFull);

        let kv_prepared = prepare_postgres_endpoint(
            &SecretString::from(
                "host=db.internal port=6432 dbname=zinder user=u password=p sslmode='verify-full'"
                    .to_owned(),
            ),
            PostgresSslMode::Disable,
        )?;
        assert_eq!(kv_prepared.effective_ssl_mode, PostgresSslMode::VerifyFull);
        Ok(())
    }
}
