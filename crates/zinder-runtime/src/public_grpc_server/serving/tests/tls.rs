use std::{fs, io, path::Path};

use rcgen::{CertifiedIssuer, CertifiedKey, KeyPair, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, crypto::ring};
use tokio::net::TcpStream;
use tokio_rustls::{TlsConnector, client::TlsStream};
use tonic::transport::{Certificate, ClientTlsConfig, Identity};
use tonic_health::pb::{
    HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
};

use super::*;
use crate::public_grpc_server::tls::{
    HTTP1_ALPN, HTTP2_ALPN, MAX_PENDING_TLS_HANDSHAKES, TLS_HANDSHAKE_TIMEOUT,
};
use crate::{ClientAddressSource, GrpcProxyProtocol, PublicGrpcTls, QueryTlsSection, SecretInput};

fn leaf() -> Result<CertifiedKey<rcgen::KeyPair>> {
    Ok(generate_simple_self_signed(vec!["127.0.0.1".to_owned()])?)
}

fn inline_identity(certified: &CertifiedKey<KeyPair>) -> Result<QueryTlsSection> {
    Ok(QueryTlsSection {
        cert_pem: Some(SecretInput::new(certified.cert.pem()).map_err(|error| eyre!(error))?),
        key_pem: Some(
            SecretInput::new(certified.signing_key.serialize_pem())
                .map_err(|error| eyre!(error))?,
        ),
        ..QueryTlsSection::default()
    })
}

pub(super) fn inline_tls(certified: &CertifiedKey<KeyPair>) -> Result<PublicGrpcTls> {
    Ok(PublicGrpcTls::resolve(
        "query",
        inline_identity(certified)?,
        ClientAddressSource::Connection,
    )?)
}

async fn tls_connect(
    socket: TcpStream,
    cert: &rcgen::Certificate,
    alpn: &[&[u8]],
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> Result<TlsStream<TcpStream>> {
    let mut roots = RootCertStore::empty();
    roots.add(cert.der().clone())?;
    #[allow(
        deprecated,
        reason = "rustls 0.23.48 deprecates the ring provider for lacking post-quantum key exchange; the workspace keeps ring until a provider change is decided."
    )]
    let mut config = ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_protocol_versions(versions)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
    Ok(within_wait_limit(
        TlsConnector::from(Arc::new(config)).connect("127.0.0.1".try_into()?, socket),
    )
    .await??)
}

pub(super) async fn tls_channel(
    address: SocketAddr,
    cert: &rcgen::Certificate,
    window: u32,
) -> Result<Channel> {
    Ok(Endpoint::new(format!("https://{address}"))?
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(cert.pem())))?
        .initial_stream_window_size(Some(window))
        .initial_connection_window_size(Some(64 * 1024 * 1024))
        .connect_timeout(WAIT_LIMIT)
        .connect()
        .await?)
}

#[tokio::test]
async fn tls_requires_alpn_and_admits_http1_only_when_enabled() -> Result<()> {
    let certified = leaf()?;
    for accept_http1 in [false, true] {
        let server = serve(Bounds {
            accept_http1,
            tls: Some(inline_tls(&certified)?),
            ..Bounds::default()
        })?;
        for (offered, expect) in [
            (&[HTTP2_ALPN, HTTP1_ALPN][..], Some(HTTP2_ALPN)),
            (&[HTTP1_ALPN][..], accept_http1.then_some(HTTP1_ALPN)),
            (&[&b"acme-tls/1"[..]][..], None),
            (&[][..], None),
        ] {
            let handshake = tls_connect(
                TcpStream::connect(server.address).await?,
                &certified.cert,
                offered,
                rustls::ALL_VERSIONS,
            )
            .await;
            if let Some(protocol) = expect {
                let stream = handshake?;
                assert_eq!(stream.get_ref().1.alpn_protocol(), Some(protocol));
                assert_eq!(
                    stream.get_ref().1.protocol_version(),
                    Some(rustls::ProtocolVersion::TLSv1_3)
                );
            } else {
                assert!(handshake.is_err());
            }
        }
        let tls12 = tls_connect(
            TcpStream::connect(server.address).await?,
            &certified.cert,
            &[HTTP2_ALPN],
            &[&rustls::version::TLS12],
        )
        .await?;
        assert_eq!(
            tls12.get_ref().1.protocol_version(),
            Some(rustls::ProtocolVersion::TLSv1_2)
        );
        server.server.abort();
    }
    Ok(())
}

#[tokio::test]
async fn tonic_assume_http2_client_connects_with_h2_alpn() -> Result<()> {
    let certified = leaf()?;
    let (_reporter, health) = tonic_health::server::health_reporter();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(
        PublicGrpcServer::new(STALL)
            .with_tls(Some(inline_tls(&certified)?))
            .add_service(health)
            .serve_with_incoming(listener),
    );
    let channel = Endpoint::new(format!("https://{address}"))?
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(certified.cert.pem()))
                .assume_http2(true),
        )?
        .connect_timeout(WAIT_LIMIT)
        .connect()
        .await?;
    let response =
        within_wait_limit(HealthClient::new(channel).check(HealthCheckRequest::default()))
            .await??;
    // The TLS listener dispatches HTTP/2 only after negotiating ALPN h2.
    assert_eq!(response.into_inner().status(), ServingStatus::Serving);
    server.abort();
    Ok(())
}

#[tokio::test]
async fn tls_caps_pending_handshakes_and_reclaims_timed_out_slots() -> Result<()> {
    let certified = leaf()?;
    let server = serve(Bounds {
        tls: Some(inline_tls(&certified)?),
        ..Bounds::default()
    })?;
    let started = Instant::now();
    let mut pending = Vec::new();
    for _ in 0..MAX_PENDING_TLS_HANDSHAKES {
        pending.push(TcpStream::connect(server.address).await?);
    }
    let mut excess = TcpStream::connect(server.address).await?;
    assert!(socket_closed(&mut excess, Duration::from_secs(2)).await?);
    let first = pending
        .first_mut()
        .ok_or_else(|| eyre!("missing pending socket"))?;
    assert!(socket_closed(first, WAIT_LIMIT).await?);
    assert!(started.elapsed() >= TLS_HANDSHAKE_TIMEOUT);
    // The last admitted handshake has the latest deadline.
    let last = pending
        .last_mut()
        .ok_or_else(|| eyre!("missing pending socket"))?;
    assert!(socket_closed(last, WAIT_LIMIT).await?);
    tls_channel(server.address, &certified.cert, 64 * 1024).await?;
    server.server.abort();
    Ok(())
}

async fn socket_closed(socket: &mut TcpStream, limit: Duration) -> Result<bool> {
    match tokio::time::timeout(limit, socket.read(&mut [0; 1])).await? {
        Ok(read) => Ok(read == 0),
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => Ok(true),
        Err(error) => Err(error.into()),
    }
}

#[tokio::test]
async fn tls_handshake_stops_when_the_listener_shuts_down() -> Result<()> {
    let certified = leaf()?;
    let shutdown = CancellationToken::new();
    let server = serve(Bounds {
        tls: Some(inline_tls(&certified)?),
        shutdown: Some((Arc::new(OpenGrpcCalls::default()), shutdown.clone())),
        ..Bounds::default()
    })?;
    let mut idle = TcpStream::connect(server.address).await?;
    // A separate accepted handshake makes the pending socket observable before shutdown.
    tls_channel(server.address, &certified.cert, 64 * 1024).await?;
    shutdown.cancel();
    assert!(socket_closed(&mut idle, Duration::from_secs(2)).await?);
    within_wait_limit(server.server).await???;
    Ok(())
}

fn write_identity(cert: &Path, key: &Path, pair: &CertifiedKey<rcgen::KeyPair>) -> Result<()> {
    fs::write(cert, pair.cert.pem())?;
    fs::write(key, pair.signing_key.serialize_pem())?;
    Ok(())
}

#[tokio::test]
async fn tls_reload_rejects_a_mismatch_and_keeps_an_open_stream_through_renewal() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let existing = leaf()?;
    let renewal = leaf()?;
    let cert = dir.path().join("server.pem");
    let key = dir.path().join("server.key");
    write_identity(&cert, &key, &existing)?;
    let section = QueryTlsSection {
        cert_path: Some(cert.clone()),
        key_path: Some(key.clone()),
        ..QueryTlsSection::default()
    };
    let mut server = serve(Bounds {
        tls: Some(PublicGrpcTls::resolve(
            "query",
            section,
            ClientAddressSource::Connection,
        )?),
        ..Bounds::default()
    })?;
    let old_channel = tls_channel(server.address, &existing.cert, 64 * 1024).await?;
    let mut response = open_stream(&old_channel).await?;
    let mut script = server.next_script().await?;
    script.send_message(16).await?;
    assert!(within_wait_limit(response.message()).await??.is_some());

    fs::write(&cert, renewal.cert.pem())?;
    advance_reload_timer().await;
    // Allow the reload worker to observe and reject the mismatched pair.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        tls_channel(server.address, &renewal.cert, 64 * 1024)
            .await
            .is_err()
    );
    tls_channel(server.address, &existing.cert, 64 * 1024).await?;

    write_identity(&cert, &key, &renewal)?;
    advance_reload_timer().await;
    let deadline = tokio::time::Instant::now() + WAIT_LIMIT;
    loop {
        if tls_channel(server.address, &renewal.cert, 64 * 1024)
            .await
            .is_ok()
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    script.send_message(24).await?;
    script.finish().await?;
    assert_eq!(read_to_end(&mut response).await?, (1, Code::Ok));
    server.server.abort();
    Ok(())
}

fn client_issuer(name: &str) -> Result<CertifiedIssuer<'static, KeyPair>> {
    let mut params = rcgen::CertificateParams::default();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, name);
    Ok(CertifiedIssuer::self_signed(params, KeyPair::generate()?)?)
}

fn serve_with_client_ca(identity: &CertifiedKey<KeyPair>, ca_path: &Path) -> Result<TestServer> {
    let section = QueryTlsSection {
        client_ca_path: Some(ca_path.to_owned()),
        ..inline_identity(identity)?
    };
    serve(Bounds {
        tls: Some(PublicGrpcTls::resolve(
            "query",
            section,
            ClientAddressSource::Connection,
        )?),
        ..Bounds::default()
    })
}

fn mtls_client(
    address: SocketAddr,
    server_cert: &rcgen::Certificate,
    issuer: &CertifiedIssuer<'_, KeyPair>,
) -> Result<Endpoint> {
    let mut params = rcgen::CertificateParams::default();
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
    let key = KeyPair::generate()?;
    let cert = params.signed_by(&key, issuer)?;
    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(server_cert.pem()))
        .identity(Identity::from_pem(cert.pem(), key.serialize_pem()));
    Ok(Endpoint::new(format!("https://{address}"))?.tls_config(tls)?)
}

async fn authenticate_on_new_connection(client: &Endpoint) -> Result<()> {
    let channel = client.connect().await?;
    open_stream(&channel).await?;
    Ok(())
}

async fn advance_reload_timer() {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn tls_reload_replaces_the_trusted_client_ca() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let ca_path = dir.path().join("client-ca.pem");
    let original = client_issuer("original client CA")?;
    let replacement = client_issuer("replacement client CA")?;
    let identity = leaf()?;
    fs::write(&ca_path, original.pem())?;
    let server = serve_with_client_ca(&identity, &ca_path)?;
    let old_client = mtls_client(server.address, &identity.cert, &original)?;
    let new_client = mtls_client(server.address, &identity.cert, &replacement)?;
    within_wait_limit(authenticate_on_new_connection(&old_client)).await??;
    assert!(
        within_wait_limit(authenticate_on_new_connection(&new_client))
            .await?
            .is_err()
    );

    fs::write(&ca_path, replacement.pem())?;
    advance_reload_timer().await;
    within_wait_limit(async {
        while authenticate_on_new_connection(&new_client).await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    assert!(
        within_wait_limit(authenticate_on_new_connection(&old_client))
            .await?
            .is_err()
    );
    server.server.abort();
    Ok(())
}

#[tokio::test]
async fn tls_reload_logs_malformed_client_ca_and_keeps_previous_trust() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let ca_path = dir.path().join("client-ca.pem");
    let log = tempfile::NamedTempFile::new_in(dir.path())?;
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(log.reopen()?)
            .finish(),
    );
    let original = client_issuer("trusted client CA")?;
    let untrusted = client_issuer("untrusted client CA")?;
    let identity = leaf()?;
    fs::write(&ca_path, original.pem())?;
    let server = serve_with_client_ca(&identity, &ca_path)?;
    let trusted_client = mtls_client(server.address, &identity.cert, &original)?;
    let untrusted_client = mtls_client(server.address, &identity.cert, &untrusted)?;
    within_wait_limit(authenticate_on_new_connection(&trusted_client)).await??;

    fs::write(
        &ca_path,
        "-----BEGIN CERTIFICATE-----\n!\n-----END CERTIFICATE-----\n",
    )?;
    advance_reload_timer().await;
    wait_until("the malformed client CA reload is logged", || {
        fs::read_to_string(log.path())
            .is_ok_and(|contents| contents.contains("grpc_tls_reload_failed"))
    })
    .await?;
    assert!(fs::read_to_string(log.path())?.contains("query.tls.client_ca_path"));
    within_wait_limit(authenticate_on_new_connection(&trusted_client)).await??;
    assert!(
        within_wait_limit(authenticate_on_new_connection(&untrusted_client))
            .await?
            .is_err()
    );
    server.server.abort();
    Ok(())
}

#[tokio::test]
async fn tls_keeps_the_stream_send_stall_bound() -> Result<()> {
    let certified = leaf()?;
    let mut server = serve(Bounds {
        tls: Some(inline_tls(&certified)?),
        ..Bounds::default()
    })?;
    let channel = tls_channel(server.address, &certified.cert, 64 * 1024).await?;
    let mut stream = open_stream(&channel).await?;
    let mut script = server.next_script().await?;
    script.send_message(PAYLOAD).await?;
    wait_until("the paused TLS stream's message is freed", || {
        server.all_freed(1)
    })
    .await?;
    assert_eq!(read_to_end(&mut stream).await?.1, Code::Cancelled);
    server.server.abort();
    Ok(())
}

#[tokio::test]
async fn tls_reads_the_proxy_preface_first_and_preserves_its_peer_address() -> Result<()> {
    let certified = leaf()?;
    let mut server = serve(Bounds {
        tls: Some(inline_tls(&certified)?),
        proxy: GrpcProxyProtocol::resolve(Some("127.0.0.1/32"), ClientAddressSource::Connection)?,
        ..Bounds::default()
    })?;
    let without_preface = tls_channel(server.address, &certified.cert, 64 * 1024).await;
    assert!(without_preface.is_err());

    let mut socket = TcpStream::connect(server.address).await?;
    socket
        .write_all(b"PROXY TCP4 192.0.2.10 127.0.0.1 45123 443\r\n")
        .await?;
    let stream = tls_connect(socket, &certified.cert, &[HTTP2_ALPN], rustls::ALL_VERSIONS).await?;
    let (mut sender, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .handshake(TokioIo::new(stream))
        .await?;
    tokio::spawn(connection);
    let request = http::Request::post(format!("https://{}{STREAM_PATH}", server.address))
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .header(crate::PROXY_CLIENT_ADDRESS_HEADER, "198.51.100.13:4567")
        .body(Full::new(Bytes::from_static(&[0, 0, 0, 0, 0])))?;
    let response = sender.send_request(request).await?;
    let script = server.next_script().await?;
    assert_eq!(script.tls_peer, Some("192.0.2.10:45123".parse()?));
    script.finish().await?;
    let _ = raw_body(response.into_body()).await?;
    server.server.abort();
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn sighup_reloads_identity_before_the_periodic_check() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let existing = leaf()?;
    let renewal = leaf()?;
    let cert = dir.path().join("server.pem");
    let key = dir.path().join("server.key");
    write_identity(&cert, &key, &existing)?;
    let settings = PublicGrpcTls::resolve(
        "query",
        QueryTlsSection {
            cert_path: Some(cert.clone()),
            key_path: Some(key.clone()),
            ..QueryTlsSection::default()
        },
        ClientAddressSource::Connection,
    )?;
    let server = serve(Bounds {
        tls: Some(settings),
        ..Bounds::default()
    })?;
    tls_channel(server.address, &existing.cert, 64 * 1024).await?;
    write_identity(&cert, &key, &renewal)?;
    let pid = std::process::id().to_string();
    let status = tokio::process::Command::new("kill")
        .args(["-s", "HUP", &pid])
        .status()
        .await?;
    assert!(status.success());

    let deadline = tokio::time::Instant::now() + WAIT_LIMIT;
    loop {
        if tls_channel(server.address, &renewal.cert, 64 * 1024)
            .await
            .is_ok()
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    server.server.abort();
    Ok(())
}

#[tokio::test]
async fn a_pending_proxy_preface_does_not_take_a_tls_handshake_slot() -> Result<()> {
    let certified = leaf()?;
    let server = serve(Bounds {
        tls: Some(inline_tls(&certified)?),
        proxy: GrpcProxyProtocol::resolve(Some("127.0.0.1/32"), ClientAddressSource::Connection)?,
        ..Bounds::default()
    })?;
    let mut pending_handshakes = Vec::new();
    for _ in 1..MAX_PENDING_TLS_HANDSHAKES {
        let mut socket = TcpStream::connect(server.address).await?;
        socket.write_all(b"PROXY UNKNOWN\r\n").await?;
        pending_handshakes.push(socket);
    }
    let pending_preface = TcpStream::connect(server.address).await?;

    let mut socket = TcpStream::connect(server.address).await?;
    socket.write_all(b"PROXY UNKNOWN\r\n").await?;
    let connection =
        tls_connect(socket, &certified.cert, &[HTTP2_ALPN], rustls::ALL_VERSIONS).await?;
    assert_eq!(connection.get_ref().1.alpn_protocol(), Some(HTTP2_ALPN));

    drop(pending_preface);
    drop(pending_handshakes);
    server.server.abort();
    Ok(())
}
