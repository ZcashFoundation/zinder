//! What the native query listener exposes on its public port: the optional
//! `GET /status` and gRPC reflection.

use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use eyre::{OptionExt as _, Result, ensure, eyre};
use http_body_util::BodyExt as _;
use prost::Message;
use tokio::net::TcpListener;
use tonic::{
    body::Body,
    codegen::{
        Service as _,
        http::{HeaderMap, Method, Request, StatusCode, header},
    },
    transport::Channel,
};
use tonic_reflection::pb::v1::{
    ServerReflectionRequest, server_reflection_client::ServerReflectionClient,
    server_reflection_request::MessageRequest,
};
use zinder_core::{Network, wire::encode_zinder_native_chain_name};
use zinder_proto::v1::chain::{ServerInfoRequest, chain_index_client::ChainIndexClient};
use zinder_runtime::{
    ClientAddressSource, CorsOrigins, GrpcProxyProtocol, OpsEndpointHandle, RangeAdmissionPolicy,
    Readiness, ReadinessState, SupervisedRuntime, spawn_ops_endpoint_for,
};
use zinder_testkit::{ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations};

use super::{QueryListener, public_status, serve_listener};
use crate::{
    NativeIndexGrpcAdapter, RocksDbCanonicalReader, RocksDbWalletReader, WalletEndpointMetadata,
    WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
};

const TIP: u32 = 12;
const NETWORK: Network = Network::ZcashRegtest;
const CALL_LIMIT: Duration = Duration::from_secs(10);
const OPERATIONAL_ROUTES: [&str; 3] = ["/healthz", "/readyz", "/metrics"];
const CHAIN_SERVICE_NAME: &str = "zinder.v1.chain.ChainIndex";
const WALLET_SERVICE_NAME: &str = "zinder.v1.wallet.WalletIndex";

struct PublicListener {
    address: SocketAddr,
    readiness: Readiness,
    _supervision: SupervisedRuntime,
    _store: WalletServingStoreFixture,
}

impl PublicListener {
    async fn start(public_status_enabled: bool, reflection: bool) -> Result<Self> {
        Self::start_with(public_status_enabled, reflection, true).await
    }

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
        let supervision = SupervisedRuntime::new(crate::runtime::SERVICE.name);
        let readiness = Readiness::new(ReadinessState::ready(Some(TIP)));
        let incoming = TcpListener::bind("127.0.0.1:0").await?;
        let address = incoming.local_addr()?;
        let listener = QueryListener {
            listen_addr: address,
            grpc_web,
            cors_origins: &CorsOrigins::default(),
            client_address: ClientAddressSource::Connection,
            proxy_protocol: GrpcProxyProtocol::default(),
            tls: None,
            range_admission: RangeAdmissionPolicy::default(),
            public_status: public_status_enabled.then(|| public_status(NETWORK, &readiness)),
            reflection,
        };
        let metadata = WalletEndpointMetadata {
            network: encode_zinder_native_chain_name(NETWORK).to_owned(),
            service_version: env!("CARGO_PKG_VERSION").to_owned(),
            schema_version: u32::from(zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION.value()),
            reorg_window_blocks: zinder_store::DEFAULT_REORG_WINDOW_BLOCKS,
            ..WalletEndpointMetadata::default()
        };
        let servers = NativeIndexGrpcAdapter::new(query, metadata)
            .with_traffic_readiness(readiness.clone())
            .into_servers();
        tokio::spawn(serve_listener(
            &supervision,
            (servers.chain, Some(servers.wallet)),
            Some(incoming),
            &listener,
            &readiness,
        )?);
        Ok(Self {
            address,
            readiness,
            _supervision: supervision,
            _store: store,
        })
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }

    fn channel(&self) -> Result<Channel> {
        Ok(Channel::from_shared(self.url(""))?.connect_lazy())
    }
}

struct HttpOutcome {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

fn h1_client() -> reqwest::Client {
    reqwest::Client::new()
}

async fn send(
    listener: &PublicListener,
    protocol: &str,
    method: Method,
    path: &str,
) -> Result<HttpOutcome> {
    if protocol == "HTTP/1.1" {
        let client = h1_client();
        let response = client
            .request(method, listener.url(path))
            .timeout(CALL_LIMIT)
            .send()
            .await?;
        let status = response.status();
        let headers = response.headers().clone();
        let body = response.bytes().await?.to_vec();
        return Ok(HttpOutcome {
            status,
            headers,
            body,
        });
    }
    let mut channel = listener.channel()?;
    std::future::poll_fn(|cx| channel.poll_ready(cx)).await?;
    let request = Request::builder()
        .method(method)
        .uri(listener.url(path))
        .body(Body::empty())?;
    let response = tokio::time::timeout(CALL_LIMIT, channel.call(request)).await??;
    let status = response.status();
    let headers = response.headers().clone();
    let body = tokio::time::timeout(CALL_LIMIT, response.into_body().collect())
        .await??
        .to_bytes()
        .to_vec();
    Ok(HttpOutcome {
        status,
        headers,
        body,
    })
}

const PROTOCOLS: [&str; 2] = ["HTTP/1.1", "HTTP/2"];

async fn get_json(
    listener: &PublicListener,
    protocol: &str,
    path: &str,
) -> Result<serde_json::Value> {
    let response = send(listener, protocol, Method::GET, path).await?;
    ensure!(
        response.status == StatusCode::OK,
        "{protocol} GET {path}: {:?} {:?}",
        response.status,
        response.headers
    );
    Ok(serde_json::from_slice(&response.body)?)
}

async fn get_ops_json(address: SocketAddr, path: &str) -> Result<serde_json::Value> {
    let response = h1_client()
        .get(format!("http://{address}{path}"))
        .timeout(CALL_LIMIT)
        .send()
        .await?;
    let status = response.status();
    let headers = response.headers().clone();
    ensure!(
        status == reqwest::StatusCode::OK,
        "ops GET {path}: {status:?} {headers:?}"
    );
    Ok(serde_json::from_slice(&response.bytes().await?)?)
}

fn is_operational_response(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|content_type| content_type.to_str().ok())
        .is_some_and(|content_type| {
            content_type.starts_with("application/json") || content_type.starts_with("text/plain")
        })
}

fn grpc_frame(message: &impl Message) -> Result<Vec<u8>> {
    let mut frame = vec![0];
    frame.extend_from_slice(&u32::try_from(message.encoded_len())?.to_be_bytes());
    message.encode(&mut frame)?;
    Ok(frame)
}

async fn operational_endpoint(readiness: &Readiness) -> Result<(SocketAddr, OpsEndpointHandle)> {
    let handle = spawn_ops_endpoint_for(
        crate::runtime::SERVICE.name,
        Some((Ipv4Addr::LOCALHOST, 0).into()),
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(NETWORK),
        readiness.clone(),
        Arc::from([]),
    )
    .await?
    .ok_or_eyre("the operational endpoint did not start")?;
    Ok((handle.local_addr()?, handle))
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
async fn public_status_matches_the_operational_status_over_http1_and_http2() -> Result<()> {
    let listener = PublicListener::start(true, true).await?;
    let (ops_address, _ops) = operational_endpoint(&listener.readiness).await?;
    let operational = get_ops_json(ops_address, "/status").await?;
    ensure!(
        operational["service"] == "query" && operational["status"] == "ready",
        "{operational}"
    );
    for protocol in PROTOCOLS {
        let public = get_json(&listener, protocol, "/status").await?;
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
    let status = get_json(&listener, "HTTP/1.1", "/status").await?;
    ensure!(status["status"] == "not_ready", "{status}");
    Ok(())
}

#[tokio::test]
async fn without_public_status_the_listener_serves_no_status() -> Result<()> {
    let listener = PublicListener::start(false, true).await?;
    for protocol in PROTOCOLS {
        let response = send(&listener, protocol, Method::GET, "/status").await?;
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
    for protocol in PROTOCOLS {
        for path in OPERATIONAL_ROUTES
            .into_iter()
            .chain(["/status/", "/Status"])
        {
            let response = send(&listener, protocol, Method::GET, path).await?;
            ensure!(
                !is_operational_response(&response.headers),
                "{protocol} GET {path}: {:?} {:?}",
                response.status,
                response.headers
            );
        }
        let response = send(&listener, protocol, Method::POST, "/status").await?;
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
    for protocol in PROTOCOLS {
        let status = get_json(&listener, protocol, "/status").await?;
        ensure!(status["status"] == "ready", "{protocol}: {status}");
    }
    let http1 = h1_client();
    let refused = [
        ("/status".to_owned(), "application/json"),
        (
            format!("/{CHAIN_SERVICE_NAME}/ServerInfo"),
            "application/grpc",
        ),
        (
            "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo".to_owned(),
            "application/grpc",
        ),
    ];
    for (path, content_type) in refused {
        let response = http1
            .post(listener.url(&path))
            .header(reqwest::header::CONTENT_TYPE, content_type)
            .body(grpc_frame(&ServerInfoRequest::default())?)
            .timeout(CALL_LIMIT)
            .send()
            .await?;
        ensure!(
            response.status() == reqwest::StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "HTTP/1.1 POST {path}: {:?} {:?}",
            response.status(),
            response.headers()
        );
    }
    let mut client = ChainIndexClient::new(listener.channel()?);
    let _server_info = client.server_info(ServerInfoRequest::default()).await?;
    Ok(())
}

/// Lists services as a client that speaks only reflection v1alpha does.
async fn list_services_v1alpha(listener: &PublicListener) -> Result<Vec<String>, tonic::Status> {
    use tonic_reflection::pb::v1alpha::{
        ServerReflectionRequest, server_reflection_client::ServerReflectionClient,
        server_reflection_request::MessageRequest, server_reflection_response::MessageResponse,
    };
    let channel = listener
        .channel()
        .map_err(|error| tonic::Status::internal(error.to_string()))?;
    let reply = ServerReflectionClient::new(channel)
        .server_reflection_info(tokio_stream::once(ServerReflectionRequest {
            message_request: Some(MessageRequest::ListServices(String::new())),
            ..Default::default()
        }))
        .await?
        .into_inner()
        .message()
        .await?
        .ok_or_else(|| tonic::Status::internal("no service list"))?;
    match reply.message_response {
        Some(MessageResponse::ListServicesResponse(list)) => Ok(list
            .service
            .into_iter()
            .map(|service| service.name)
            .collect()),
        _ => Err(tonic::Status::internal("expected a service list")),
    }
}

#[tokio::test]
async fn reflection_lists_chain_and_wallet_services_when_enabled() -> Result<()> {
    let listener = PublicListener::start(false, true).await?;
    for services in [
        list_services(&listener).await?,
        list_services_v1alpha(&listener).await?,
    ] {
        ensure!(
            services.iter().any(|name| name == CHAIN_SERVICE_NAME)
                && services.iter().any(|name| name == WALLET_SERVICE_NAME),
            "{services:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn reflection_is_unimplemented_when_disabled() -> Result<()> {
    let listener = PublicListener::start(false, false).await?;
    for outcome in [
        list_services(&listener).await,
        list_services_v1alpha(&listener).await,
    ] {
        match outcome {
            Err(status) if status.code() == tonic::Code::Unimplemented => {}
            outcome => return Err(eyre!("reflection answered {outcome:?}")),
        }
    }
    let mut client = ChainIndexClient::new(listener.channel()?);
    let _server_info = client.server_info(ServerInfoRequest::default()).await?;
    Ok(())
}
