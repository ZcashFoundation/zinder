//! URL validation and fixed-window tonic transport helpers for `zinder compat check`.

use std::{fs, net::IpAddr, path::Path, time::Duration};

use reqwest::Url;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use zinder_proto::compat::lightwalletd::compact_tx_streamer_client::CompactTxStreamerClient;

use super::report::sanitize_remote;

const MAX_DECODING_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const HTTP2_INITIAL_STREAM_WINDOW: u32 = 4 * 1024 * 1024;
const HTTP2_INITIAL_CONNECTION_WINDOW: u32 = 16 * 1024 * 1024;
const HTTP2_MAX_FRAME_SIZE: u32 = 64 * 1024;

pub(super) type CompatClient = CompactTxStreamerClient<Channel>;

pub(super) fn parse_endpoint_url(
    flag: &str,
    raw: &str,
    allow_plaintext_non_loopback: bool,
) -> Result<String, String> {
    if has_authority_userinfo(raw) {
        return Err(format!("{flag} URL must not include userinfo credentials"));
    }
    let url = Url::parse(raw)
        .map_err(|_| format!("{flag} must be a valid http:// or https:// origin URL"))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(format!("{flag} URL must not include userinfo credentials"));
    }
    if !matches!(url.scheme(), "http" | "https") {
        return Err(format!("{flag} must use the http:// or https:// scheme"));
    }
    let host = url
        .host_str()
        .filter(|candidate| !candidate.is_empty())
        .ok_or_else(|| format!("{flag} URL must include a host"))?;
    if url.query().is_some() || url.fragment().is_some() {
        return Err(format!("{flag} URL must not include a query or fragment"));
    }
    if !(url.path().is_empty() || url.path() == "/") {
        return Err(format!("{flag} URL must not include a path"));
    }
    if url.scheme() == "http" && !is_loopback_host(host) && !allow_plaintext_non_loopback {
        return Err(format!(
            "{flag} refuses plaintext http:// to non-loopback host `{host}` without --allow-plaintext-non-loopback"
        ));
    }
    let mut normalized = format!("{}://{host}", url.scheme());
    if let Some(port) = url.port() {
        normalized.push(':');
        normalized.push_str(&port.to_string());
    }
    Ok(normalized)
}

fn has_authority_userinfo(raw: &str) -> bool {
    let after_scheme = raw.split_once("://").map_or(raw, |(_, rest)| rest);
    let authority_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    after_scheme[..authority_end].contains('@')
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

pub(super) fn read_ca_cert(path: &Path) -> Result<Vec<u8>, String> {
    let bytes = fs::read(path)
        .map_err(|error| format!("cannot read --ca-cert {}: {error}", path.display()))?;
    if bytes.is_empty() {
        return Err(format!("--ca-cert {} is empty", path.display()));
    }
    Ok(bytes)
}

pub(super) async fn connect_client(
    normalized_url: &str,
    ca_cert_pem: Option<&[u8]>,
    timeout: Duration,
) -> Result<CompatClient, String> {
    let mut endpoint = Endpoint::from_shared(normalized_url.to_owned())
        .map_err(|_| "invalid gRPC endpoint URI".to_owned())?
        .tcp_nodelay(true)
        .connect_timeout(timeout)
        .timeout(timeout)
        .initial_stream_window_size(HTTP2_INITIAL_STREAM_WINDOW)
        .initial_connection_window_size(HTTP2_INITIAL_CONNECTION_WINDOW)
        .max_frame_size(HTTP2_MAX_FRAME_SIZE);
    if normalized_url.starts_with("https://") {
        let tls = ca_cert_pem.map_or_else(
            || ClientTlsConfig::new().with_native_roots(),
            |pem| ClientTlsConfig::new().ca_certificate(Certificate::from_pem(pem)),
        );
        endpoint = endpoint.tls_config(tls).map_err(|error| {
            format!(
                "invalid TLS configuration: {}",
                sanitize_remote(&error.to_string())
            )
        })?;
    }
    let channel = tokio::time::timeout(timeout, endpoint.connect())
        .await
        .map_err(|_| "timed out connecting to gRPC endpoint".to_owned())?
        .map_err(|error| {
            format!(
                "failed connecting to gRPC endpoint: {}",
                sanitize_remote(&error_chain(&error))
            )
        })?;
    Ok(CompactTxStreamerClient::new(channel).max_decoding_message_size(MAX_DECODING_MESSAGE_BYTES))
}

fn error_chain(root: &dyn std::error::Error) -> String {
    let mut message = root.to_string();
    let mut current = root.source();
    while let Some(source) = current {
        message.push_str(": ");
        message.push_str(&source.to_string());
        current = source.source();
    }
    message
}
