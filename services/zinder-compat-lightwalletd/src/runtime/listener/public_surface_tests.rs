//! What the compatibility listener exposes on its one public port: the
//! optional `GET /status`, gRPC reflection, and the per-call
//! `wallet_rpc_completed` log event.

use std::{
    net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener},
    sync::Arc,
    time::Duration,
};

use eyre::{OptionExt as _, Result, ensure, eyre};
use http::{HeaderMap, Request, header};
use http_body_util::{BodyExt as _, Full};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use prost::{Message, bytes::Bytes};
use tokio::net::TcpListener;
use tonic::transport::Channel;
use tonic_reflection::pb::v1::{
    ServerReflectionRequest, server_reflection_client::ServerReflectionClient,
    server_reflection_request::MessageRequest,
};
use zinder_core::{Network, wire::encode_zinder_native_chain_name};
use zinder_proto::compat::lightwalletd;
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};
use zinder_runtime::{
    ClientAddressSource, CorsOrigins, GrpcProxyProtocol, OpsEndpointHandle, RangeAdmissionPolicy,
    Readiness, ReadinessState, RuntimeService, SupervisedRuntime, set_wallet_rpc_log_sampling_rate,
    spawn_ops_endpoint_for,
};
use zinder_testkit::{
    CapturedEvent, ChainFixture, LogCapture, WalletServingStoreFixture,
    sample_regtest_upgrade_activations,
};

use super::{BrowserListener, SERVICE_NAME, public_status, serve_listener};
use crate::LightwalletdGrpcAdapter;

const TIP: u32 = 12;
const NETWORK: Network = Network::ZcashRegtest;
const CALL_LIMIT: Duration = Duration::from_secs(10);
const OPERATIONAL_ROUTES: [&str; 3] = ["/healthz", "/readyz", "/metrics"];

struct PublicListener {
    address: SocketAddr,
    readiness: Readiness,
    _store: WalletServingStoreFixture,
}

impl PublicListener {
    /// Serves a wallet-serving adapter over a `TIP`-block chain through the
    /// production compatibility listener, with gRPC-Web on.
    async fn start(public_status_enabled: bool, reflection: bool) -> Result<Self> {
        Self::start_with(public_status_enabled, reflection, true).await
    }

    /// As [`Self::start`], with gRPC-Web on or off.
    async fn start_with(
        public_status_enabled: bool,
        reflection: bool,
        grpc_web: bool,
    ) -> Result<Self> {
        let chain = ChainFixture::new(NETWORK).extend_blocks(TIP);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = store.take_readers()?;
        let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
            Arc::new(WalletServingReadPair::new(
                Arc::new(RocksDbCanonicalReader::new(canonical)?),
                Arc::new(RocksDbWalletReader::new(wallet)),
            )?),
        ));
        let runtime = SupervisedRuntime::new(RuntimeService::CompatLightwalletd);
        let readiness = Readiness::new(ReadinessState::ready(Some(TIP)));
        let incoming = TcpListener::bind("127.0.0.1:0").await?;
        let address = incoming.local_addr()?;
        let listener = BrowserListener {
            grpc_web,
            cors_origins: &CorsOrigins::default(),
            client_address: ClientAddressSource::Connection,
            proxy_protocol: GrpcProxyProtocol::default(),
            tls: None,
            range_admission: RangeAdmissionPolicy::default(),
            public_status: public_status_enabled.then(|| public_status(NETWORK, &readiness)),
            reflection,
        };
        tokio::spawn(serve_listener(
            &runtime,
            LightwalletdGrpcAdapter::new(query).into_server(),
            incoming,
            &listener,
            &readiness,
        )?);
        Ok(Self {
            address,
            readiness,
            _store: store,
        })
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }

    fn channel(&self) -> Result<Channel> {
        Ok(Channel::from_shared(self.url(""))?.connect_lazy())
    }

    /// Sends one native gRPC call and reads its whole response.
    async fn call(&self, method: &str, message: &impl Message) -> Result<GrpcOutcome> {
        let request = Request::post(self.url(&format!("/{SERVICE_NAME}/{method}")))
            .header(header::CONTENT_TYPE, "application/grpc")
            .header(header::TE, "trailers")
            .body(Full::new(grpc_frame(message)?))?;
        let response = tokio::time::timeout(CALL_LIMIT, h2_client().request(request)).await??;
        let headers = response.headers().clone();
        let body = tokio::time::timeout(CALL_LIMIT, response.into_body().collect()).await??;
        let trailers = body.trailers().cloned();
        Ok(GrpcOutcome {
            headers,
            trailers,
            body: body.to_bytes(),
        })
    }
}

/// One finished native gRPC response.
struct GrpcOutcome {
    headers: HeaderMap,
    trailers: Option<HeaderMap>,
    body: Bytes,
}

impl GrpcOutcome {
    /// The terminal `grpc-status`, and whether it arrived alone in the
    /// response headers rather than in trailers after the headers.
    fn status(&self) -> Result<(String, bool)> {
        if let Some(code) = self.headers.get("grpc-status") {
            return Ok((code.to_str()?.to_owned(), true));
        }
        let code = self
            .trailers
            .as_ref()
            .and_then(|trailers| trailers.get("grpc-status"))
            .ok_or_eyre("the response carried no grpc-status")?;
        Ok((code.to_str()?.to_owned(), false))
    }
}

fn grpc_frame(message: &impl Message) -> Result<Bytes> {
    let mut frame = vec![0];
    frame.extend_from_slice(&u32::try_from(message.encoded_len())?.to_be_bytes());
    message.encode(&mut frame)?;
    Ok(Bytes::from(frame))
}

fn h2_client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new())
        .http2_only(true)
        .build(HttpConnector::new())
}

fn h1_client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

/// Clients for plain HTTP/1.1 and for cleartext HTTP/2 with prior knowledge.
fn http_clients() -> [(&'static str, Client<HttpConnector, Full<Bytes>>); 2] {
    [("HTTP/1.1", h1_client()), ("HTTP/2", h2_client())]
}

/// A plain HTTP response, read whole.
struct HttpOutcome {
    status: http::StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

async fn send(
    client: &Client<HttpConnector, Full<Bytes>>,
    method: http::Method,
    url: &str,
) -> Result<HttpOutcome> {
    let request = Request::builder()
        .method(method)
        .uri(url)
        .body(Full::new(Bytes::new()))?;
    let response = tokio::time::timeout(CALL_LIMIT, client.request(request)).await??;
    let status = response.status();
    let headers = response.headers().clone();
    let body = tokio::time::timeout(CALL_LIMIT, response.into_body().collect())
        .await??
        .to_bytes();
    Ok(HttpOutcome {
        status,
        headers,
        body,
    })
}

async fn get_json(
    client: &Client<HttpConnector, Full<Bytes>>,
    url: &str,
) -> Result<serde_json::Value> {
    let response = send(client, http::Method::GET, url).await?;
    ensure!(
        response.status == http::StatusCode::OK,
        "GET {url}: {:?} {:?}",
        response.status,
        response.headers
    );
    Ok(serde_json::from_slice(&response.body)?)
}

/// Starts the operational endpoint the runtime would serve beside the
/// listener, on a free loopback port.
async fn operational_endpoint(readiness: &Readiness) -> Result<(SocketAddr, OpsEndpointHandle)> {
    let address = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?.local_addr()?;
    let handle = spawn_ops_endpoint_for(
        RuntimeService::CompatLightwalletd,
        Some(address),
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(NETWORK),
        readiness.clone(),
        Arc::from([]),
    )
    .await?
    .ok_or_eyre("the operational endpoint did not start")?;
    Ok((address, handle))
}

#[tokio::test]
async fn public_status_matches_the_operational_status_over_http1_and_http2() -> Result<()> {
    let listener = PublicListener::start(true, true).await?;
    let (ops_address, _ops) = operational_endpoint(&listener.readiness).await?;
    let operational = get_json(&h1_client(), &format!("http://{ops_address}/status")).await?;
    ensure!(
        operational["service"] == "zinder-compat-lightwalletd" && operational["status"] == "ready",
        "{operational}"
    );
    for (protocol, client) in http_clients() {
        let public = get_json(&client, &listener.url("/status")).await?;
        ensure!(
            public == operational,
            "{protocol}: {public} != {operational}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn public_status_follows_readiness() -> Result<()> {
    let listener = PublicListener::start(true, true).await?;
    listener.readiness.set(ReadinessState::starting());
    let status = get_json(&h1_client(), &listener.url("/status")).await?;
    ensure!(status["status"] == "not_ready", "{status}");
    Ok(())
}

#[tokio::test]
async fn without_public_status_the_listener_serves_no_status() -> Result<()> {
    let listener = PublicListener::start(false, true).await?;
    for (protocol, client) in http_clients() {
        let response = send(&client, http::Method::GET, &listener.url("/status")).await?;
        ensure!(
            !is_operational_response(&response.headers),
            "{protocol}: {:?} {:?}",
            response.status,
            response.headers
        );
    }
    Ok(())
}

#[tokio::test]
async fn public_status_exposes_no_other_operational_route() -> Result<()> {
    let listener = PublicListener::start(true, true).await?;
    for (protocol, client) in http_clients() {
        for path in OPERATIONAL_ROUTES
            .into_iter()
            .chain(["/status/", "/Status"])
        {
            let response = send(&client, http::Method::GET, &listener.url(path)).await?;
            ensure!(
                !is_operational_response(&response.headers),
                "{protocol} GET {path}: {:?} {:?}",
                response.status,
                response.headers
            );
        }
        let response = send(&client, http::Method::POST, &listener.url("/status")).await?;
        ensure!(
            !is_operational_response(&response.headers),
            "{protocol} POST /status: {:?} {:?}",
            response.status,
            response.headers
        );
    }
    Ok(())
}

#[tokio::test]
async fn public_status_without_grpc_web_opens_http1_only_for_status() -> Result<()> {
    let listener = PublicListener::start_with(true, true, false).await?;
    for (protocol, client) in http_clients() {
        let status = get_json(&client, &listener.url("/status")).await?;
        ensure!(status["status"] == "ready", "{protocol}: {status}");
    }
    let refused = [
        (http::Method::POST, "/status".to_owned(), "application/json"),
        (
            http::Method::POST,
            format!("/{SERVICE_NAME}/GetLatestBlock"),
            "application/grpc",
        ),
        (
            http::Method::POST,
            "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo".to_owned(),
            "application/grpc",
        ),
    ];
    for (method, path, content_type) in refused {
        let request = Request::builder()
            .method(method.clone())
            .uri(listener.url(&path))
            .header(header::CONTENT_TYPE, content_type)
            .body(Full::new(grpc_frame(&lightwalletd::ChainSpec::default())?))?;
        let response = tokio::time::timeout(CALL_LIMIT, h1_client().request(request)).await??;
        ensure!(
            response.status() == http::StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "HTTP/1.1 {method} {path}: {:?} {:?}",
            response.status(),
            response.headers()
        );
    }
    let latest = listener
        .call("GetLatestBlock", &lightwalletd::ChainSpec::default())
        .await?;
    ensure!(
        latest.status()? == ("0".to_owned(), false),
        "native gRPC stopped answering"
    );
    Ok(())
}

/// Whether a response carries an operational body (JSON or Prometheus
/// text) rather than a gRPC or HTTP refusal.
fn is_operational_response(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|content_type| content_type.to_str().ok())
        .is_some_and(|content_type| {
            content_type.starts_with("application/json") || content_type.starts_with("text/plain")
        })
}

fn block_id(height: u64) -> lightwalletd::BlockId {
    lightwalletd::BlockId {
        height,
        hash: Vec::new(),
    }
}

fn completion_events(capture: &LogCapture) -> Vec<CapturedEvent> {
    capture
        .events()
        .into_iter()
        .filter(|event| event.field("event") == Some("wallet_rpc_completed"))
        .collect()
}

/// Waits until `count` calls have logged, since a call logs once its
/// response body is released, after the client has read the status.
async fn completions(capture: &LogCapture, count: usize) -> Result<Vec<CapturedEvent>> {
    tokio::time::timeout(CALL_LIMIT, async {
        loop {
            let events = completion_events(capture);
            if events.len() >= count {
                return events;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| eyre!("only {:?} logged", completion_events(capture)))
}

fn logged(event: &CapturedEvent) -> [Option<&str>; 4] {
    [
        event.field("surface"),
        event.field("method"),
        event.field("grpc_code"),
        event.field("transport"),
    ]
}

#[tokio::test]
async fn wallet_rpc_completed_logs_the_code_each_call_ended_with() -> Result<()> {
    set_wallet_rpc_log_sampling_rate(1.0);
    let capture = LogCapture::install_for_target("zinder::wallet_rpc");
    let listener = PublicListener::start(false, true).await?;

    let latest = listener
        .call("GetLatestBlock", &lightwalletd::ChainSpec::default())
        .await?;
    ensure!(
        latest.status()? == ("0".to_owned(), false),
        "GetLatestBlock"
    );

    let range = lightwalletd::BlockRange {
        start: Some(block_id(1)),
        end: Some(block_id(u64::from(TIP))),
        pool_types: Vec::new(),
    };
    let blocks = listener.call("GetBlockRange", &range).await?;
    ensure!(blocks.status()? == ("0".to_owned(), false), "GetBlockRange");
    ensure!(!blocks.body.is_empty(), "GetBlockRange streamed no block");

    let beyond_tip = listener
        .call("GetBlock", &block_id(u64::from(TIP) + 1_000))
        .await?;
    let (beyond_tip_code, _) = beyond_tip.status()?;
    ensure!(beyond_tip_code != "0", "GetBlock beyond the tip succeeded");

    let unknown = listener
        .call("NoSuchMethod", &lightwalletd::Empty::default())
        .await?;
    ensure!(
        unknown.status()? == ("12".to_owned(), true),
        "an unknown method did not end trailers-only with UNIMPLEMENTED"
    );

    let events = completions(&capture, 4).await?;
    let beyond_tip_label = match beyond_tip_code.as_str() {
        "5" => "not_found",
        "11" => "out_of_range",
        "3" => "invalid_argument",
        other => return Err(eyre!("GetBlock beyond the tip ended with code {other}")),
    };
    let expected = [
        ["lightwalletd", "GetLatestBlock", "ok", "grpc"],
        ["lightwalletd", "GetBlockRange", "ok", "grpc"],
        ["lightwalletd", "GetBlock", beyond_tip_label, "grpc"],
        ["lightwalletd", "other", "unimplemented", "grpc"],
    ];
    let mut observed = events.iter().map(logged).collect::<Vec<_>>();
    observed.sort_unstable();
    let mut expected = expected.map(|fields| fields.map(Some)).to_vec();
    expected.sort_unstable();
    ensure!(observed == expected, "logged {events:?}");
    ensure!(
        events.iter().all(|event| {
            event.field("client_address").is_none()
                && event
                    .field("duration_seconds")
                    .and_then(|seconds| seconds.parse::<f64>().ok())
                    .is_some_and(|seconds| seconds >= 0.0)
        }),
        "{events:?}"
    );
    Ok(())
}

#[tokio::test]
async fn wallet_rpc_completed_names_grpc_web_calls() -> Result<()> {
    set_wallet_rpc_log_sampling_rate(1.0);
    let capture = LogCapture::install_for_target("zinder::wallet_rpc");
    let listener = PublicListener::start(false, true).await?;
    let request = Request::post(listener.url(&format!("/{SERVICE_NAME}/GetLatestBlock")))
        .header(header::CONTENT_TYPE, "application/grpc-web+proto")
        .body(Full::new(grpc_frame(&lightwalletd::ChainSpec::default())?))?;
    let response = tokio::time::timeout(CALL_LIMIT, h1_client().request(request)).await??;
    ensure!(response.status() == http::StatusCode::OK, "{response:?}");
    let body = tokio::time::timeout(CALL_LIMIT, response.into_body().collect())
        .await??
        .to_bytes();
    ensure!(!body.is_empty(), "the gRPC-Web response was empty");
    let events = completions(&capture, 1).await?;
    ensure!(
        events.iter().map(logged).collect::<Vec<_>>()
            == [[
                Some("lightwalletd"),
                Some("GetLatestBlock"),
                Some("ok"),
                Some("grpc_web")
            ]],
        "{events:?}"
    );
    Ok(())
}

async fn list_services(listener: &PublicListener) -> Result<Vec<String>, tonic::Status> {
    let mut client = ServerReflectionClient::new(
        listener
            .channel()
            .map_err(|error| tonic::Status::internal(error.to_string()))?,
    );
    let mut replies = client
        .server_reflection_info(tokio_stream::once(ServerReflectionRequest {
            message_request: Some(MessageRequest::ListServices(String::new())),
            ..Default::default()
        }))
        .await?
        .into_inner();
    let reply = replies
        .message()
        .await?
        .ok_or_else(|| tonic::Status::internal("no service list"))?;
    match reply.message_response {
        Some(
            tonic_reflection::pb::v1::server_reflection_response::MessageResponse::ListServicesResponse(
                list,
            ),
        ) => Ok(list.service.into_iter().map(|service| service.name).collect()),
        _ => Err(tonic::Status::internal("expected a service list")),
    }
}

#[tokio::test]
async fn reflection_lists_the_wallet_service_when_enabled() -> Result<()> {
    let listener = PublicListener::start(false, true).await?;
    let services = list_services(&listener).await?;
    ensure!(
        services.iter().any(|service| service == SERVICE_NAME),
        "{services:?}"
    );
    Ok(())
}

#[tokio::test]
async fn reflection_is_unimplemented_when_disabled() -> Result<()> {
    let listener = PublicListener::start(false, false).await?;
    match list_services(&listener).await {
        Err(status) if status.code() == tonic::Code::Unimplemented => {}
        outcome => return Err(eyre!("reflection answered {outcome:?}")),
    }
    let latest = listener
        .call("GetLatestBlock", &lightwalletd::ChainSpec::default())
        .await?;
    ensure!(
        latest.status()? == ("0".to_owned(), false),
        "the wallet service stopped answering"
    );
    Ok(())
}
