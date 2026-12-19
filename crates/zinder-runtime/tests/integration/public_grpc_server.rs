//! Attacks on a public gRPC listener, run against a real server on loopback.

use std::{
    future::Future,
    net::SocketAddr,
    num::NonZeroUsize,
    time::{Duration, Instant},
};

use bytes::Bytes;
use eyre::{Result, bail, eyre};
use http::uri::PathAndQuery;
use http_body::Frame;
use http_body_util::{BodyExt as _, StreamBody};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use prost::Message as _;
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle, time::MissedTickBehavior};
use tokio_stream::{Stream, StreamExt as _, wrappers::ReceiverStream};
use tonic::{
    Code, Request, Status,
    body::Body,
    transport::{Channel, Endpoint},
};
use tonic_health::{
    ServingStatus,
    pb::{
        HealthCheckRequest, HealthCheckResponse,
        health_check_response::ServingStatus as WireServingStatus, health_client::HealthClient,
    },
    server::HealthReporter,
};
use tonic_prost::ProstCodec;
use tonic_reflection::pb::v1::{
    ServerReflectionRequest, ServerReflectionResponse,
    server_reflection_client::ServerReflectionClient, server_reflection_request::MessageRequest,
};
use tower::ServiceExt as _;
use zinder_runtime::{
    ClientAddressSource, DEFAULT_GRPC_RECEIVE_SLOTS, DEFAULT_GRPC_SLOT_FREE_MESSAGE_BYTES,
    GrpcReceiveLimits, MAX_DECODING_MESSAGE_BYTES, PROXY_CLIENT_ADDRESS_HEADER, Readiness,
    ReadinessState, SupervisedRuntime, public_grpc_reflection, public_grpc_server_with,
};
use zinder_testkit::{ServerFrameTally, TappedConnection};

const HEALTH_CHECK_PATH: &str = "/grpc.health.v1.Health/Check";
const REFLECTION_INFO_PATH: &str = "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo";
/// Bound on each wait in these tests; every expected outcome arrives well within it.
const WAIT_LIMIT: Duration = Duration::from_secs(5);
const SHORT_RECEIVE_TIMEOUT: Duration = Duration::from_millis(300);
/// Send stall timeout for every test server. Responses the tests read are
/// never held that long, so it also shows a response waiting on the server
/// is not taken for a stalled client.
const SHORT_SEND_STALL_TIMEOUT: Duration = Duration::from_millis(300);
/// Time for a request started on loopback to reach the server and claim or
/// be refused a slot.
const CLAIM_SETTLE: Duration = Duration::from_millis(300);
/// Message length a stalled request declares: over the slot-free allowance,
/// so it takes a receive slot, and within the decoding limit.
const STALLED_MESSAGE_BYTES: u32 = 64 * 1024;
/// What a request without a receive slot charges the slot-free budget when
/// it arrives: tonic's default decode buffer.
const SLOT_FREE_BASE_BYTES: usize = 8 * 1024;

struct TestServer {
    address: SocketAddr,
    channel: Channel,
    health: HealthReporter,
    _server: JoinHandle<Result<(), std::io::Error>>,
}

impl TestServer {
    /// Opens another HTTP/2 connection to the server.
    async fn connect(&self) -> Result<Channel> {
        Ok(Endpoint::new(format!("http://{}", self.address))?
            .connect()
            .await?)
    }
}

/// Serves the test services with `limits` and the short send stall timeout.
async fn serve_limits(limits: GrpcReceiveLimits) -> Result<TestServer> {
    serve_with_limits(
        limits,
        SHORT_SEND_STALL_TIMEOUT,
        ClientAddressSource::Connection,
        None,
    )
    .await
}

fn two_slots() -> Result<NonZeroUsize> {
    NonZeroUsize::new(2).ok_or_else(|| eyre!("two is non-zero"))
}

/// Serves gRPC health (unary `Check`, server-streaming `Watch`) and
/// reflection (bidirectional) behind the public server builder, the way
/// public Zinder listeners do.
async fn serve(slots: usize, receive_timeout: Duration) -> Result<TestServer> {
    serve_with(
        slots,
        receive_timeout,
        SHORT_SEND_STALL_TIMEOUT,
        ClientAddressSource::Connection,
    )
    .await
}

async fn serve_with(
    slots: usize,
    receive_timeout: Duration,
    send_stall_timeout: Duration,
    client_address: ClientAddressSource,
) -> Result<TestServer> {
    serve_with_tls(
        slots,
        receive_timeout,
        send_stall_timeout,
        client_address,
        None,
    )
    .await
}

async fn serve_with_tls(
    slots: usize,
    receive_timeout: Duration,
    send_stall_timeout: Duration,
    client_address: ClientAddressSource,
    identity: Option<&rcgen::CertifiedKey<rcgen::KeyPair>>,
) -> Result<TestServer> {
    let slots = NonZeroUsize::new(slots).ok_or_else(|| eyre!("slots must be non-zero"))?;
    serve_with_limits(
        GrpcReceiveLimits::new(slots, receive_timeout),
        send_stall_timeout,
        client_address,
        identity,
    )
    .await
}

async fn serve_with_limits(
    limits: GrpcReceiveLimits,
    send_stall_timeout: Duration,
    client_address: ClientAddressSource,
    identity: Option<&rcgen::CertifiedKey<rcgen::KeyPair>>,
) -> Result<TestServer> {
    let tls = identity
        .map(|identity| {
            let section = zinder_runtime::QueryTlsSection {
                cert_pem: Some(
                    zinder_runtime::SecretInput::new(identity.cert.pem())
                        .map_err(|error| eyre!(error))?,
                ),
                key_pem: Some(
                    zinder_runtime::SecretInput::new(identity.signing_key.serialize_pem())
                        .map_err(|error| eyre!(error))?,
                ),
                ..zinder_runtime::QueryTlsSection::default()
            };
            Ok::<_, eyre::Report>(zinder_runtime::PublicGrpcTls::resolve(
                "query",
                section,
                client_address,
            )?)
        })
        .transpose()?;
    let (health, health_server) = tonic_health::server::health_reporter();
    let reflection = public_grpc_reflection(zinder_proto::ZINDER_V1_FILE_DESCRIPTOR_SET)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(
        public_grpc_server_with(limits, send_stall_timeout, client_address)
            .with_tls(tls)
            .add_service(health_server.max_decoding_message_size(MAX_DECODING_MESSAGE_BYTES))
            .add_service(reflection)
            .serve_with_incoming(listener),
    );
    let endpoint = if let Some(identity) = identity {
        let ca = tonic::transport::Certificate::from_pem(identity.cert.pem());
        Endpoint::new(format!("https://{address}"))?
            .tls_config(tonic::transport::ClientTlsConfig::new().ca_certificate(ca))?
    } else {
        Endpoint::new(format!("http://{address}"))?
    };
    let channel = endpoint.connect().await?;
    Ok(TestServer {
        address,
        channel,
        health,
        _server: server,
    })
}

/// Starts `count` `Check` calls on `channel` whose messages never arrive
/// after their prefix, and waits until each has claimed a slot or been
/// refused one.
async fn stall_checks(channel: &Channel, count: usize) -> Vec<JoinHandle<Result<(), Status>>> {
    let stalled = (0..count)
        .map(|_| tokio::spawn(stalled_check(channel.clone())))
        .collect();
    tokio::time::sleep(CLAIM_SETTLE).await;
    stalled
}

/// The gRPC prefix of an uncompressed message of `length` bytes.
fn message_prefix(length: u32) -> Bytes {
    let mut prefix = vec![0];
    prefix.extend_from_slice(&length.to_be_bytes());
    Bytes::from(prefix)
}

/// Sends a `Check` whose message prefix declares [`STALLED_MESSAGE_BYTES`],
/// and then nothing more, so the call holds a receive slot.
async fn stalled_check(channel: Channel) -> Result<(), Status> {
    let body = tokio_stream::once(Ok::<_, Status>(Frame::data(message_prefix(
        STALLED_MESSAGE_BYTES,
    ))))
    .chain(tokio_stream::pending());
    raw_check(channel, Body::new(StreamBody::new(body))).await
}

/// Sends a `Check` whose request body is `body`, raw gRPC bytes.
async fn raw_check(channel: Channel, body: Body) -> Result<(), Status> {
    let request = http::Request::post(HEALTH_CHECK_PATH)
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .header(http::header::TE, "trailers")
        .body(body)
        .map_err(|error| Status::internal(error.to_string()))?;
    let response = channel
        .oneshot(request)
        .await
        .map_err(|error| Status::unknown(error.to_string()))?;
    let status = match Status::from_header_map(response.headers()) {
        Some(status) => status,
        None => response
            .into_body()
            .collect()
            .await?
            .trailers()
            .and_then(Status::from_header_map)
            .ok_or_else(|| Status::unknown("the response carried no grpc-status"))?,
    };
    if status.code() == Code::Ok {
        Ok(())
    } else {
        Err(status)
    }
}

async fn outcome(call: JoinHandle<Result<(), Status>>) -> Result<Option<Code>> {
    let finished = within_wait_limit(call).await??;
    Ok(finished.err().map(|status| status.code()))
}

/// Sends a unary `Check` whose request body is `request_stream`, which can
/// stall before or after its message.
async fn check_with_body<S>(channel: Channel, request_stream: S) -> Result<(), Status>
where
    S: Stream<Item = HealthCheckRequest> + Send + 'static,
{
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready()
        .await
        .map_err(|error| Status::unknown(error.to_string()))?;
    grpc.client_streaming::<_, _, HealthCheckResponse, _>(
        Request::new(request_stream),
        PathAndQuery::from_static(HEALTH_CHECK_PATH),
        ProstCodec::<HealthCheckRequest, HealthCheckResponse>::default(),
    )
    .await
    .map(|_| ())
}

async fn check(channel: &Channel) -> Result<(), Status> {
    HealthClient::new(channel.clone())
        .check(HealthCheckRequest::default())
        .await
        .map(|_| ())
}

/// A `Check` whose message encodes to exactly `length` bytes. It names a
/// service the server does not know, so it ends with `NOT_FOUND` once its
/// message is received.
async fn check_of_length(channel: &Channel, length: usize) -> Result<Result<(), Status>> {
    let mut request = HealthCheckRequest {
        service: "x".repeat(length),
    };
    while request.encoded_len() > length {
        request.service.pop();
    }
    if request.encoded_len() != length {
        bail!("no health check request encodes to {length} bytes");
    }
    Ok(HealthClient::new(channel.clone())
        .check(request)
        .await
        .map(|_| ()))
}

/// A `Check` whose message is over the slot-free allowance, so it needs a
/// receive slot.
async fn large_check(channel: &Channel) -> Result<(), Status> {
    let length = DEFAULT_GRPC_SLOT_FREE_MESSAGE_BYTES + 1;
    match check_of_length(channel, length).await {
        Ok(Err(status)) if status.code() == Code::NotFound => Ok(()),
        Ok(outcome) => outcome,
        Err(error) => Err(Status::internal(error.to_string())),
    }
}

/// Opens a `Check` whose message never arrives after its prefix and waits
/// until it holds the only request slot, which shows as the next large
/// `Check` on the same connection being refused.
async fn hold_the_request_slot(server: &TestServer) -> Result<JoinHandle<Result<(), Status>>> {
    let stalled = tokio::spawn(stalled_check(server.channel.clone()));
    let channel = server.channel.clone();
    wait_until(
        "a large check is refused while the stalled call holds the slot",
        || {
            let channel = channel.clone();
            async move {
                large_check(&channel)
                    .await
                    .err()
                    .map(|status| status.code())
                    == Some(Code::Unavailable)
            }
        },
    )
    .await?;
    if stalled.is_finished() {
        bail!("the stalled call ended before holding the slot");
    }
    Ok(stalled)
}

async fn wait_until<F, Fut>(what: &str, mut probe: F) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let started = Instant::now();
    while started.elapsed() < WAIT_LIMIT {
        if probe().await {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    bail!("timed out waiting until {what}")
}

async fn within_wait_limit<T>(future: impl Future<Output = T>) -> Result<T> {
    tokio::time::timeout(WAIT_LIMIT, future)
        .await
        .map_err(|_| eyre!("no outcome within {WAIT_LIMIT:?}"))
}

fn list_services() -> ServerReflectionRequest {
    ServerReflectionRequest {
        host: String::new(),
        message_request: Some(MessageRequest::ListServices(String::new())),
    }
}

#[tokio::test]
async fn requests_past_the_receive_slots_are_refused_until_one_returns() -> Result<()> {
    let server = serve(1, Duration::from_secs(30)).await?;
    let stalled = hold_the_request_slot(&server).await?;
    let refusal = large_check(&server.channel)
        .await
        .err()
        .ok_or_else(|| eyre!("request exceeded receive slots without refusal"))?;
    assert_eq!(refusal.code(), Code::Unavailable);
    let delay = refusal
        .metadata()
        .get("grpc-retry-pushback-ms")
        .ok_or_else(|| eyre!("missing retry pushback"))?
        .to_str()?
        .parse::<i32>()?;
    assert!((500..=1500).contains(&delay));

    stalled.abort();
    let channel = server.channel.clone();
    wait_until("the cancelled call returns its slot", || {
        let channel = channel.clone();
        async move { large_check(&channel).await.is_ok() }
    })
    .await
}

#[tokio::test]
async fn a_request_that_does_not_arrive_in_time_is_cancelled() -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let server = serve(1, SHORT_RECEIVE_TIMEOUT).await?;

    // A call that sends nothing takes no slot, so it blocks no other call,
    // a large one included, before its deadline ends it.
    let nothing_sent = tokio::spawn(check_with_body(
        server.channel.clone(),
        tokio_stream::pending(),
    ));
    tokio::time::sleep(CLAIM_SETTLE / 10).await;
    check(&server.channel).await?;
    large_check(&server.channel).await?;
    assert_eq!(outcome(nothing_sent).await?, Some(Code::DeadlineExceeded));

    // So does a call that declares a large message and sends no more of it,
    // which holds the slot.
    let large_stalled = within_wait_limit(stalled_check(server.channel.clone())).await?;
    assert_eq!(
        large_stalled.err().map(|status| status.code()),
        Some(Code::DeadlineExceeded)
    );

    // A message followed by a body that never ends also holds the slot.
    let never_ends =
        tokio_stream::once(HealthCheckRequest::default()).chain(tokio_stream::pending());
    let message_without_end =
        within_wait_limit(check_with_body(server.channel.clone(), never_ends)).await?;
    assert_eq!(
        message_without_end.err().map(|status| status.code()),
        Some(Code::DeadlineExceeded)
    );

    check(&server.channel).await?;
    wait_until_receive_memory_is_returned(&metrics).await
}

#[tokio::test]
async fn tls_keeps_receive_slots_and_receive_timeout() -> Result<()> {
    let identity = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])?;
    let server = serve_with_tls(
        1,
        Duration::from_secs(2),
        SHORT_SEND_STALL_TIMEOUT,
        ClientAddressSource::Connection,
        Some(&identity),
    )
    .await?;
    let stalled = hold_the_request_slot(&server).await?;
    assert_eq!(outcome(stalled).await?, Some(Code::DeadlineExceeded));
    check(&server.channel).await?;
    Ok(())
}

#[tokio::test]
async fn a_server_streaming_response_holds_no_receive_slot() -> Result<()> {
    let server = serve(1, SHORT_RECEIVE_TIMEOUT).await?;
    let mut watch = HealthClient::new(server.channel.clone())
        .watch(HealthCheckRequest::default())
        .await?
        .into_inner();
    let first = within_wait_limit(watch.next())
        .await?
        .ok_or_else(|| eyre!("watch ended before its first status"))??;
    assert_eq!(first.status(), WireServingStatus::Serving);

    // Outlive the receive timeout, then show the slot is free and the
    // response stream still delivers.
    tokio::time::sleep(SHORT_RECEIVE_TIMEOUT * 2).await;
    check(&server.channel).await?;
    check(&server.channel).await?;
    server
        .health
        .set_service_status("", ServingStatus::NotServing)
        .await;
    let update = within_wait_limit(watch.next())
        .await?
        .ok_or_else(|| eyre!("watch ended instead of reporting the change"))??;
    assert_eq!(update.status(), WireServingStatus::NotServing);
    Ok(())
}

#[tokio::test]
async fn a_reflection_stream_holds_a_client_stream_slot_until_it_half_closes() -> Result<()> {
    let server = serve(1, Duration::from_secs(30)).await?;
    let (sender, receiver) = mpsc::channel(1);
    let mut first = ServerReflectionClient::new(server.channel.clone())
        .server_reflection_info(ReceiverStream::new(receiver))
        .await?
        .into_inner();
    sender.send(list_services()).await?;
    within_wait_limit(first.next())
        .await?
        .ok_or_else(|| eyre!("reflection ended before answering"))??;

    let second = ServerReflectionClient::new(server.channel.clone())
        .server_reflection_info(tokio_stream::once(list_services()))
        .await;
    assert_eq!(
        second.err().map(|status| status.code()),
        Some(Code::Unavailable)
    );
    // Client streams draw on their own pool, so unary calls still go through.
    check(&server.channel).await?;

    drop(sender);
    assert!(within_wait_limit(first.next()).await?.is_none());
    let mut third = ServerReflectionClient::new(server.channel.clone())
        .server_reflection_info(tokio_stream::once(list_services()))
        .await?
        .into_inner();
    within_wait_limit(third.next())
        .await?
        .ok_or_else(|| eyre!("reflection ended before answering"))??;
    Ok(())
}

#[tokio::test]
async fn an_idle_reflection_stream_is_cancelled_and_returns_its_slot() -> Result<()> {
    let server = serve(1, SHORT_RECEIVE_TIMEOUT).await?;
    let (sender, receiver) = mpsc::channel(1);
    let mut idle = ServerReflectionClient::new(server.channel.clone())
        .server_reflection_info(ReceiverStream::new(receiver))
        .await?
        .into_inner();
    sender.send(list_services()).await?;
    within_wait_limit(idle.next())
        .await?
        .ok_or_else(|| eyre!("reflection ended before answering"))??;

    // The client keeps the stream open but sends nothing more.
    let ended_with = within_wait_limit(idle.next()).await?;
    assert_eq!(
        ended_with.and_then(Result::err).map(|status| status.code()),
        Some(Code::DeadlineExceeded)
    );
    let mut next = ServerReflectionClient::new(server.channel.clone())
        .server_reflection_info(tokio_stream::once(list_services()))
        .await?
        .into_inner();
    within_wait_limit(next.next())
        .await?
        .ok_or_else(|| eyre!("reflection ended before answering"))??;
    drop(sender);
    Ok(())
}

#[tokio::test]
async fn a_reflection_stream_whose_client_stops_reading_ends_and_returns_its_slot() -> Result<()> {
    let server = serve(1, Duration::from_secs(30)).await?;
    let channel = small_stream_window_connection(&server).await?;
    let (sender, mut stalled) = unread_reflection_answers(&channel).await?;

    // The stalled stream holds the only client-stream slot until the server
    // ends it. A probe on the same connection cannot evict it.
    wait_until("the stalled reflection stream returns its slot", || {
        let channel = channel.clone();
        async move {
            match ServerReflectionClient::new(channel)
                .server_reflection_info(tokio_stream::once(list_services()))
                .await
            {
                Ok(probe) => probe
                    .into_inner()
                    .next()
                    .await
                    .is_some_and(|reply| reply.is_ok()),
                Err(_) => false,
            }
        }
    })
    .await?;

    // Reading again delivers what reached the client before the server reset
    // the stream, then the reset, which the client sees as CANCELLED.
    let mut answers = 0;
    let ended_with = loop {
        match within_wait_limit(stalled.next()).await? {
            Some(Ok(_)) => answers += 1,
            Some(Err(status)) => break Some(status),
            None => break None,
        }
    };
    assert!(answers < 3, "the stalled stream delivered every answer");
    assert_eq!(
        ended_with.map(|status| status.code()),
        Some(Code::Cancelled)
    );
    drop(sender);
    Ok(())
}

#[tokio::test]
async fn a_stalled_reflection_stream_waiting_for_its_next_request_returns_its_slot() -> Result<()> {
    let server = serve(1, Duration::from_secs(30)).await?;
    let channel = small_stream_window_connection(&server).await?;
    let (sender, receiver) = mpsc::channel(1);
    let _answers = ServerReflectionClient::new(channel.clone())
        .server_reflection_info(ReceiverStream::new(receiver))
        .await?
        .into_inner();
    // One answer larger than the window: reflection hands it on and waits
    // for the next request, which never comes.
    sender
        .send(ServerReflectionRequest {
            host: "x".repeat(256 * 1024),
            message_request: Some(MessageRequest::ListServices(String::new())),
        })
        .await?;

    // Well before the 30-second receive timeout, the reset ends the request
    // stream too, so reflection lets go of the only client-stream slot.
    wait_until("the stalled reflection stream returns its slot", || {
        let channel = channel.clone();
        async move {
            match ServerReflectionClient::new(channel)
                .server_reflection_info(tokio_stream::once(list_services()))
                .await
            {
                Ok(probe) => probe
                    .into_inner()
                    .next()
                    .await
                    .is_some_and(|reply| reply.is_ok()),
                Err(_) => false,
            }
        }
    })
    .await?;
    drop(sender);
    Ok(())
}

#[tokio::test]
async fn an_evicted_reflection_stream_ends_with_unavailable() -> Result<()> {
    let server = serve(1, Duration::from_secs(30)).await?;
    let (sender, receiver) = mpsc::channel(1);
    let mut evicted = ServerReflectionClient::new(server.connect().await?)
        .server_reflection_info(ReceiverStream::new(receiver))
        .await?
        .into_inner();
    sender.send(list_services()).await?;
    within_wait_limit(evicted.next())
        .await?
        .ok_or_else(|| eyre!("reflection ended before answering"))??;

    // A connection holding no slot takes the open stream's.
    let mut newcomer = ServerReflectionClient::new(server.connect().await?)
        .server_reflection_info(tokio_stream::once(list_services()))
        .await?
        .into_inner();
    within_wait_limit(newcomer.next())
        .await?
        .ok_or_else(|| eyre!("reflection ended before answering"))??;

    let ended_with = within_wait_limit(evicted.next()).await?;
    assert_eq!(
        ended_with.and_then(Result::err).map(|status| status.code()),
        Some(Code::Unavailable)
    );
    drop(sender);
    Ok(())
}

#[tokio::test]
async fn an_evicted_reflection_stream_whose_client_stopped_reading_ends_at_once() -> Result<()> {
    let server = serve_with(
        1,
        Duration::from_secs(30),
        Duration::from_hours(1),
        ClientAddressSource::Connection,
    )
    .await?;
    let attacker = small_stream_window_connection(&server).await?;
    let (sender, mut stalled) = unread_reflection_answers(&attacker).await?;
    tokio::time::sleep(CLAIM_SETTLE).await;

    // A connection holding no slot takes the stalled stream's.
    let mut newcomer = ServerReflectionClient::new(server.connect().await?)
        .server_reflection_info(tokio_stream::once(list_services()))
        .await?
        .into_inner();
    within_wait_limit(newcomer.next())
        .await?
        .ok_or_else(|| eyre!("reflection ended before answering"))??;
    tokio::time::sleep(CLAIM_SETTLE).await;

    // Had the evicted handler survived until now, reading again would
    // deliver all three answers. It was dropped while the client was not
    // reading, truncating the in-flight response body. Since tonic 0.14.11,
    // a response ending partway through a message decodes as INTERNAL
    // regardless of the trailing UNAVAILABLE status, per gRPC over HTTP/2.
    let mut answers = 0;
    let ended_with = loop {
        match within_wait_limit(stalled.next()).await? {
            Some(Ok(_)) => answers += 1,
            Some(Err(status)) => break Some(status),
            None => break None,
        }
    };
    assert!(answers < 3, "the evicted handler kept answering");
    let status = ended_with.ok_or_else(|| eyre!("stalled stream ended without an error"))?;
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(status.message(), "Unexpected EOF decoding stream.");
    drop(sender);
    Ok(())
}

/// Opens a connection with a small stream window and a large connection
/// window, so a stream it stops reading cannot take the window of other
/// streams on it.
async fn small_stream_window_connection(server: &TestServer) -> Result<Channel> {
    Ok(Endpoint::new(format!("http://{}", server.address))?
        .initial_stream_window_size(Some(64 * 1024))
        .initial_connection_window_size(Some(16 * 1024 * 1024))
        .connect()
        .await?)
}

/// Opens a reflection stream on `channel` and sends three requests whose
/// answers the client never reads.
///
/// Reflection echoes the host twice in each answer, so three answers
/// overflow the stream window, reflection's one-message channel, and the
/// message its task is sending, which leaves that task blocked.
async fn unread_reflection_answers(
    channel: &Channel,
) -> Result<(
    mpsc::Sender<ServerReflectionRequest>,
    tonic::Streaming<ServerReflectionResponse>,
)> {
    let (sender, receiver) = mpsc::channel(4);
    let answers = ServerReflectionClient::new(channel.clone())
        .server_reflection_info(ReceiverStream::new(receiver))
        .await?
        .into_inner();
    for _ in 0..3 {
        sender
            .send(ServerReflectionRequest {
                host: "x".repeat(256 * 1024),
                message_request: Some(MessageRequest::ListServices(String::new())),
            })
            .await?;
    }
    Ok((sender, answers))
}

const HTTP2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const HEADERS_FRAME: u8 = 0x1;
const SETTINGS_FRAME: u8 = 0x4;
const GOAWAY_FRAME: u8 = 0x7;
const END_STREAM_AND_HEADERS: u8 = 0x1 | 0x4;
const ENHANCE_YOUR_CALM: u32 = 0xb;
/// An HPACK block holding only `:method: POST`. A request without `:scheme`
/// and `:path` is malformed, so the server resets its stream.
const METHOD_ONLY_HEADER_BLOCK: &[u8] = &[0x83];

fn http2_frame(kind: u8, flags: u8, stream_id: u32, payload: &[u8]) -> Result<Vec<u8>> {
    let length = u32::try_from(payload.len())?.to_be_bytes();
    let mut frame = Vec::with_capacity(9 + payload.len());
    frame.extend_from_slice(length.get(1..).unwrap_or_default());
    frame.extend_from_slice(&[kind, flags]);
    frame.extend_from_slice(&stream_id.to_be_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Reads frames until the server sends `GOAWAY`, and returns its error code.
async fn goaway_error_code(connection: &mut tokio::net::TcpStream) -> Result<u32> {
    use tokio::io::AsyncReadExt as _;

    loop {
        let mut header = [0; 9];
        connection.read_exact(&mut header).await?;
        let [l0, l1, l2, kind, ..] = header;
        let length = u32::from_be_bytes([0, l0, l1, l2]);
        let mut payload = vec![0; usize::try_from(length)?];
        connection.read_exact(&mut payload).await?;
        if kind == GOAWAY_FRAME {
            let code = payload
                .get(4..8)
                .and_then(|code| <[u8; 4]>::try_from(code).ok())
                .ok_or_else(|| eyre!("GOAWAY frame without an error code"))?;
            return Ok(u32::from_be_bytes(code));
        }
    }
}

#[tokio::test]
async fn a_client_whose_protocol_errors_keep_resetting_streams_loses_its_connection() -> Result<()>
{
    use tokio::io::AsyncWriteExt as _;

    let server = serve(1, Duration::from_secs(30)).await?;
    let mut connection = tokio::net::TcpStream::connect(server.address).await?;
    let mut frames = HTTP2_PREFACE.to_vec();
    frames.extend(http2_frame(SETTINGS_FRAME, 0, 0, &[])?);
    let malformed_requests = u32::try_from(zinder_runtime::HTTP2_MAX_LOCAL_ERROR_RESETS)? + 16;
    for request in 0..malformed_requests {
        frames.extend(http2_frame(
            HEADERS_FRAME,
            END_STREAM_AND_HEADERS,
            2 * request + 1,
            METHOD_ONLY_HEADER_BLOCK,
        )?);
    }
    connection.write_all(&frames).await?;

    let code = within_wait_limit(goaway_error_code(&mut connection)).await??;
    assert_eq!(code, ENHANCE_YOUR_CALM);
    Ok(())
}

/// Time between the client pings in the keepalive tests.
///
/// Shipped wallets ping every 15 seconds, every 30 seconds, and every 5
/// minutes, so these pings are 150 times faster than the fastest of them. A
/// rate-based ping guard that refuses any of those cadences, such as grpc-go's
/// default enforcement of one ping every 5 minutes, refuses these pings first
/// and fails the keepalive tests.
const CLIENT_PING_INTERVAL: Duration = Duration::from_millis(100);
/// Pings each keepalive test sends, so the run lasts about 30 seconds.
const CLIENT_PINGS: usize = 300;
/// The host the open-stream test sends in its second request.
const SECOND_REQUEST_HOST: &str = "after-the-last-ping";
/// Receive timeout of the keepalive tests' servers.
///
/// Their bidirectional stream holds its request side open for the whole run,
/// which a shorter receive timeout would end.
const KEEPALIVE_TEST_RECEIVE_TIMEOUT: Duration = Duration::from_secs(300);

/// Serves the keepalive tests with the production send stall timeout, so a
/// healthy call is never reset by the short timeout the other tests use.
async fn keepalive_test_server() -> Result<TestServer> {
    serve_with(
        1,
        KEEPALIVE_TEST_RECEIVE_TIMEOUT,
        zinder_runtime::DEFAULT_GRPC_SEND_STALL_TIMEOUT,
        ClientAddressSource::Connection,
    )
    .await
}

/// An HTTP/2 client that sends its own `PING` frames, over a connection that
/// tallies the frames the server sends back.
struct PingingClient {
    address: SocketAddr,
    requests: h2::client::SendRequest<Bytes>,
    pings: h2::PingPong,
    connection: JoinHandle<Result<(), h2::Error>>,
    frames: ServerFrameTally,
}

impl PingingClient {
    async fn connect(address: SocketAddr) -> Result<Self> {
        let (tapped, frames) =
            TappedConnection::new(tokio::net::TcpStream::connect(address).await?);
        let (requests, mut connection) = h2::client::handshake(tapped).await?;
        let pings = connection
            .ping_pong()
            .ok_or_else(|| eyre!("the HTTP/2 connection offers no ping handle"))?;
        Ok(Self {
            address,
            requests,
            pings,
            connection: tokio::spawn(connection),
            frames,
        })
    }

    /// Starts a gRPC call whose first message is `message`. The request body
    /// stays open unless `finish_request` is set.
    async fn start_call(
        &self,
        path: &str,
        message: &[u8],
        finish_request: bool,
    ) -> Result<(h2::RecvStream, h2::SendStream<Bytes>)> {
        let request = http::Request::post(format!("http://{}{path}", self.address))
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(())?;
        let mut ready = within_wait_limit(self.requests.clone().ready()).await??;
        let (response, mut request_body) = ready.send_request(request, false)?;
        request_body.send_data(grpc_message(message)?, finish_request)?;
        let response = within_wait_limit(response).await??;
        if response.headers().contains_key("grpc-status") {
            bail!("the call ended before it began: {:?}", response.headers());
        }
        Ok((response.into_body(), request_body))
    }

    /// Sends `CLIENT_PINGS` pings, one per `CLIENT_PING_INTERVAL`, each only
    /// after the server acknowledged the one before.
    async fn ping_until_done(&mut self) -> Result<()> {
        let mut ticks = tokio::time::interval(CLIENT_PING_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        for number in 1..=CLIENT_PINGS {
            ticks.tick().await;
            within_wait_limit(self.pings.ping(h2::Ping::opaque()))
                .await?
                .map_err(|error| eyre!("ping {number} was not acknowledged: {error}"))?;
        }
        Ok(())
    }

    /// Asserts the connection is still open and the server never said
    /// `GOAWAY`, with an `ACK` for each of the `pings` the client sent.
    fn assert_kept_alive(&self, pings: usize) {
        assert!(
            !self.connection.is_finished(),
            "the connection ended: {:?}",
            self.connection
        );
        assert_eq!(self.frames.goaway_error_codes(), Vec::<u32>::new());
        assert_eq!(self.frames.ping_acks(), pings);
    }
}

/// Frames `message` as a gRPC message: no compression, then its length.
fn grpc_message(message: &[u8]) -> Result<Bytes> {
    let mut framed = vec![0];
    framed.extend_from_slice(&u32::try_from(message.len())?.to_be_bytes());
    framed.extend_from_slice(message);
    Ok(Bytes::from(framed))
}

/// Reads the next piece of a response body and releases its flow-control
/// window.
async fn next_response_bytes(response: &mut h2::RecvStream) -> Result<Option<Bytes>> {
    let Some(piece) = within_wait_limit(response.data()).await? else {
        return Ok(None);
    };
    let piece = piece?;
    response.flow_control().release_capacity(piece.len())?;
    Ok(Some(piece))
}

/// Reads one whole gRPC message of a reflection response, however many
/// HTTP/2 data frames carry it.
async fn next_reflection_answer(response: &mut h2::RecvStream) -> Result<ServerReflectionResponse> {
    let mut received = Vec::new();
    loop {
        let piece = next_response_bytes(response)
            .await?
            .ok_or_else(|| eyre!("the stream ended before its next answer"))?;
        received.extend_from_slice(&piece);
        let Some(length) = received.get(1..5) else {
            continue;
        };
        let length = u32::from_be_bytes(<[u8; 4]>::try_from(length)?);
        if let Some(message) = received.get(5..5 + usize::try_from(length)?) {
            return Ok(ServerReflectionResponse::decode(message)?);
        }
    }
}

/// Reads a response to its end and returns the gRPC status in its trailers.
async fn finish_response(mut response: h2::RecvStream) -> Result<Code> {
    while next_response_bytes(&mut response).await?.is_some() {}
    let trailers = within_wait_limit(response.trailers())
        .await??
        .ok_or_else(|| eyre!("the response ended without trailers"))?;
    let status = trailers
        .get("grpc-status")
        .ok_or_else(|| eyre!("the trailers carry no grpc-status"))?;
    Ok(Code::from_bytes(status.as_bytes()))
}

#[tokio::test]
async fn client_pings_on_a_stream_that_stays_open_are_all_acknowledged() -> Result<()> {
    let server = keepalive_test_server().await?;
    let mut client = PingingClient::connect(server.address).await?;
    let (mut answers, mut request_body) = client
        .start_call(
            REFLECTION_INFO_PATH,
            &list_services().encode_to_vec(),
            false,
        )
        .await?;
    next_reflection_answer(&mut answers).await?;

    client.ping_until_done().await?;
    client.assert_kept_alive(CLIENT_PINGS);

    // The stream is still being served after the last ping: a second request
    // on it gets its own answer, and only then does the call end.
    let mut second_request = list_services();
    second_request.host = SECOND_REQUEST_HOST.to_owned();
    request_body.send_data(grpc_message(&second_request.encode_to_vec())?, false)?;
    let answered = next_reflection_answer(&mut answers).await?;
    assert_eq!(answered.valid_host, SECOND_REQUEST_HOST);
    request_body.send_data(Bytes::new(), true)?;
    assert_eq!(finish_response(answers).await?, Code::Ok);
    client.assert_kept_alive(CLIENT_PINGS);
    Ok(())
}

#[tokio::test]
async fn client_pings_on_a_connection_without_streams_are_all_acknowledged() -> Result<()> {
    let server = keepalive_test_server().await?;
    let mut client = PingingClient::connect(server.address).await?;
    let (answer, _) = client
        .start_call(
            HEALTH_CHECK_PATH,
            &HealthCheckRequest::default().encode_to_vec(),
            true,
        )
        .await?;
    assert_eq!(finish_response(answer).await?, Code::Ok);

    client.ping_until_done().await?;
    client.assert_kept_alive(CLIENT_PINGS);

    // The connection that sat idle through every ping still serves calls.
    let (answer, _) = client
        .start_call(
            HEALTH_CHECK_PATH,
            &HealthCheckRequest::default().encode_to_vec(),
            true,
        )
        .await?;
    assert_eq!(finish_response(answer).await?, Code::Ok);
    client.assert_kept_alive(CLIENT_PINGS);
    Ok(())
}

#[tokio::test]
async fn a_request_message_above_the_decoding_limit_is_refused() -> Result<()> {
    let server = serve(1, Duration::from_secs(30)).await?;
    let just_over_two_mib = HealthCheckRequest {
        service: "x".repeat(2 * 1024 * 1024 + 1),
    };
    let refused = HealthClient::new(server.channel.clone())
        .check(just_over_two_mib)
        .await;
    assert_eq!(
        refused.err().map(|status| status.code()),
        Some(Code::OutOfRange)
    );
    check(&server.channel).await?;
    Ok(())
}

#[test]
fn the_largest_broadcast_requests_fit_the_decoding_limit() {
    let largest_transaction = vec![0xff_u8; zinder_core::MAX_RAW_TRANSACTION_BYTES];
    let lightwalletd_send = zinder_proto::compat::lightwalletd::RawTransaction {
        data: largest_transaction.clone(),
        height: u64::MAX,
    };
    let native_broadcast = zinder_proto::v1::chain::BroadcastTransactionRequest {
        raw_transaction: largest_transaction,
    };
    assert!(lightwalletd_send.encoded_len() <= MAX_DECODING_MESSAGE_BYTES);
    assert!(native_broadcast.encoded_len() <= MAX_DECODING_MESSAGE_BYTES);
}

#[tokio::test]
async fn one_connection_cannot_lock_other_connections_out() -> Result<()> {
    let server = serve(4, Duration::from_secs(30)).await?;
    let attacker = server.connect().await?;
    let victim = server.connect().await?;

    let mut stalled = stall_checks(&attacker, 4).await;
    if stalled.iter().any(JoinHandle::is_finished) {
        bail!("a stalled call ended before holding a slot");
    }
    // The attacker holds every slot, so its own next request is refused.
    assert_eq!(
        large_check(&attacker)
            .await
            .err()
            .map(|status| status.code()),
        Some(Code::Unavailable)
    );

    // Another connection takes the attacker's oldest slot instead.
    large_check(&victim).await?;
    let oldest = stalled.remove(0);
    assert_eq!(outcome(oldest).await?, Some(Code::Unavailable));
    if stalled.iter().any(JoinHandle::is_finished) {
        bail!("more than the oldest stalled call lost its slot");
    }
    Ok(())
}

#[tokio::test]
async fn connections_holding_equal_shares_are_refused_across_the_process() -> Result<()> {
    let server = serve(2, Duration::from_secs(30)).await?;
    let first = server.connect().await?;
    let second = server.connect().await?;

    let first_stalled = stall_checks(&first, 1).await;
    let second_stalled = stall_checks(&second, 1).await;
    if first_stalled
        .iter()
        .chain(&second_stalled)
        .any(JoinHandle::is_finished)
    {
        bail!("a stalled call ended before holding a slot");
    }

    // The pool is shared by every connection: each holds one of the two
    // slots, so neither may take the other's.
    for channel in [&first, &second] {
        assert_eq!(
            large_check(channel).await.err().map(|status| status.code()),
            Some(Code::Unavailable)
        );
    }
    if first_stalled
        .iter()
        .chain(&second_stalled)
        .any(JoinHandle::is_finished)
    {
        bail!("a refused request evicted a stalled call");
    }
    Ok(())
}

/// The `pool="request"` sample of `metric` in a Prometheus rendering, or
/// zero when the series never recorded one.
fn request_pool_sample(rendered: &str, metric: &str) -> Result<f64> {
    series_sample(rendered, &format!("{metric}{{pool=\"request\"}}"))
}

/// The sample of `series` in a Prometheus rendering, or zero when the series
/// never recorded one.
fn series_sample(rendered: &str, series: &str) -> Result<f64> {
    let prefix = format!("{series} ");
    rendered
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .map_or(Ok(0.0), |sample| Ok(sample.trim().parse::<f64>()?))
}

/// Decode memory that slot-free requests hold now.
fn slot_free_bytes_held(rendered: &str) -> Result<f64> {
    series_sample(rendered, "zinder_grpc_request_receive_slot_free_bytes_held")
}

/// Waits until slot-free requests hold no decode memory and the request pool
/// holds no slot.
async fn wait_until_receive_memory_is_returned(metrics: &PrometheusHandle) -> Result<()> {
    wait_until(
        "every slot-free charge and request slot is returned",
        || {
            let rendered = metrics.render();
            async move {
                slot_free_bytes_held(&rendered).is_ok_and(|held| held == 0.0)
                    && request_pool_sample(&rendered, "zinder_grpc_request_receive_slots_held")
                        .is_ok_and(|held| held == 0.0)
            }
        },
    )
    .await
}

/// A gRPC call on its own HTTP/2 connection whose request headers have been
/// sent and whose body has not.
struct OpenedCall {
    response: h2::client::ResponseFuture,
    request_body: h2::SendStream<Bytes>,
    connection: JoinHandle<Result<(), h2::Error>>,
}

impl OpenedCall {
    /// Opens a new connection and sends the headers of a call to `path`.
    async fn open(address: SocketAddr, path: &str) -> Result<Self> {
        let socket = tokio::net::TcpStream::connect(address).await?;
        let (requests, connection) = h2::client::handshake(socket).await?;
        let connection = tokio::spawn(connection);
        let request = http::Request::post(format!("http://{address}{path}"))
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(())?;
        let mut ready = within_wait_limit(requests.ready()).await??;
        let (response, request_body) = ready.send_request(request, false)?;
        Ok(Self {
            response,
            request_body,
            connection,
        })
    }

    /// Closes the call's connection, as a client that goes away does.
    fn abandon(self) {
        self.connection.abort();
    }

    /// Sends `body` as more of the request, leaving it open.
    fn send(&mut self, body: Bytes) -> Result<()> {
        Ok(self.request_body.send_data(body, false)?)
    }

    /// Sends `body` as the rest of the request and returns the call's status.
    ///
    /// A call the server already ended cannot take the body, so its status
    /// is returned without it.
    async fn finish(mut self, body: Bytes) -> Result<Code> {
        let sent = self.request_body.send_data(body, true);
        let status = self.status().await?;
        if status == Code::Ok {
            sent?;
        }
        Ok(status)
    }

    /// Waits for the call to end and returns its status.
    async fn status(self) -> Result<Code> {
        let response = within_wait_limit(self.response).await??;
        if let Some(status) = response.headers().get("grpc-status") {
            return Ok(Code::from_bytes(status.as_bytes()));
        }
        finish_response(response.into_body()).await
    }
}

#[tokio::test]
async fn small_requests_whose_bodies_follow_their_headers_take_no_receive_slot() -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let server = serve(2, Duration::from_secs(30)).await?;

    // Three clients open a call each before any of them sends its message,
    // one more than the pool has slots.
    let mut opened = Vec::new();
    for _ in 0..3 {
        opened.push(OpenedCall::open(server.address, HEALTH_CHECK_PATH).await?);
    }
    tokio::time::sleep(CLAIM_SETTLE).await;
    let message = grpc_message(&HealthCheckRequest::default().encode_to_vec())?;
    for call in opened {
        assert_eq!(call.finish(message.clone()).await?, Code::Ok);
    }

    let rendered = metrics.render();
    for metric in [
        "zinder_grpc_request_receive_evictions_total",
        "zinder_grpc_request_receive_refusals_total",
        "zinder_grpc_request_receive_slots_held_at_admission_count",
    ] {
        assert_eq!(
            request_pool_sample(&rendered, metric)?,
            0.0,
            "{metric}:\n{rendered}"
        );
    }
    assert_eq!(slot_free_bytes_held(&rendered)?, 0.0, "{rendered}");
    Ok(())
}

#[tokio::test]
async fn requests_the_slot_free_budget_cannot_cover_take_receive_slots() -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let limits = GrpcReceiveLimits::new(two_slots()?, Duration::from_secs(30))
        .with_slot_free_budget_bytes(SLOT_FREE_BASE_BYTES);
    let server = serve_limits(limits).await?;

    // The budget covers the first call, and the other two take the slots.
    let mut opened = Vec::new();
    for _ in 0..3 {
        opened.push(OpenedCall::open(server.address, HEALTH_CHECK_PATH).await?);
    }
    tokio::time::sleep(CLAIM_SETTLE).await;
    let message = grpc_message(&HealthCheckRequest::default().encode_to_vec())?;
    for call in opened {
        assert_eq!(call.finish(message.clone()).await?, Code::Ok);
    }

    let rendered = metrics.render();
    let admitted = request_pool_sample(
        &rendered,
        "zinder_grpc_request_receive_slots_held_at_admission_count",
    )?;
    assert_eq!(admitted, 2.0, "{rendered}");
    for metric in [
        "zinder_grpc_request_receive_evictions_total",
        "zinder_grpc_request_receive_refusals_total",
    ] {
        assert_eq!(request_pool_sample(&rendered, metric)?, 0.0, "{rendered}");
    }
    wait_until_receive_memory_is_returned(&metrics).await
}

#[tokio::test]
async fn stalled_small_messages_across_connections_hold_at_most_the_slot_free_budget() -> Result<()>
{
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let per_call = SLOT_FREE_BASE_BYTES + DEFAULT_GRPC_SLOT_FREE_MESSAGE_BYTES;
    let limits = GrpcReceiveLimits::new(NonZeroUsize::MIN, Duration::from_secs(30))
        .with_slot_free_budget_bytes(2 * per_call);
    let server = serve_limits(limits).await?;

    // Each call declares the largest slot-free message and sends no more.
    let declared = u32::try_from(DEFAULT_GRPC_SLOT_FREE_MESSAGE_BYTES)?;
    let mut stalled = Vec::new();
    for _ in 0..3 {
        let mut call = OpenedCall::open(server.address, HEALTH_CHECK_PATH).await?;
        call.send(message_prefix(declared))?;
        stalled.push(call);
    }
    tokio::time::sleep(CLAIM_SETTLE).await;
    let rendered = metrics.render();
    assert_eq!(
        slot_free_bytes_held(&rendered)?,
        f64::from(u32::try_from(2 * per_call)?),
        "{rendered}"
    );
    assert_eq!(
        request_pool_sample(&rendered, "zinder_grpc_request_receive_slots_held")?,
        1.0,
        "{rendered}"
    );

    for call in stalled {
        call.abandon();
    }
    wait_until_receive_memory_is_returned(&metrics).await
}

#[tokio::test]
async fn a_flood_of_calls_that_send_nothing_holds_at_most_the_budget_and_the_slots() -> Result<()> {
    const FLOOD: usize = 10;
    const COVERED: usize = 4;
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let limits = GrpcReceiveLimits::new(NonZeroUsize::MIN, Duration::from_secs(30))
        .with_slot_free_budget_bytes(COVERED * SLOT_FREE_BASE_BYTES);
    let server = serve_limits(limits).await?;

    let mut flood = Vec::new();
    for _ in 0..FLOOD {
        flood.push(OpenedCall::open(server.address, HEALTH_CHECK_PATH).await?);
    }
    tokio::time::sleep(CLAIM_SETTLE).await;

    // The budget covers four calls. The rest take the one slot in turn, each
    // from a client holding none, so each evicts the call before it.
    let rendered = metrics.render();
    assert_eq!(
        slot_free_bytes_held(&rendered)?,
        f64::from(u32::try_from(COVERED * SLOT_FREE_BASE_BYTES)?),
        "{rendered}"
    );
    assert_eq!(
        request_pool_sample(&rendered, "zinder_grpc_request_receive_slots_held")?,
        1.0,
        "{rendered}"
    );
    assert_eq!(
        request_pool_sample(&rendered, "zinder_grpc_request_receive_evictions_total")?,
        f64::from(u32::try_from(FLOOD - COVERED - 1)?),
        "{rendered}"
    );

    for call in flood {
        call.abandon();
    }
    wait_until_receive_memory_is_returned(&metrics).await
}

#[tokio::test]
async fn a_message_of_the_slot_free_allowance_takes_no_slot_and_one_byte_more_takes_one()
-> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let server = serve(1, Duration::from_secs(30)).await?;
    let stalled = hold_the_request_slot(&server).await?;

    // The stalled call's connection holds the only slot, so a request from
    // it that needs a slot is refused.
    let allowance = DEFAULT_GRPC_SLOT_FREE_MESSAGE_BYTES;
    let at_allowance = check_of_length(&server.channel, allowance).await?;
    assert_eq!(
        at_allowance.err().map(|status| status.code()),
        Some(Code::NotFound)
    );
    let over_allowance = check_of_length(&server.channel, allowance + 1).await?;
    assert_eq!(
        over_allowance.err().map(|status| status.code()),
        Some(Code::Unavailable)
    );
    if stalled.is_finished() {
        bail!("the stalled call lost its slot");
    }
    // The stalled call returned its arrival charge when it took the slot,
    // and the served and refused calls returned theirs when they ended.
    let rendered = metrics.render();
    assert_eq!(slot_free_bytes_held(&rendered)?, 0.0, "{rendered}");
    Ok(())
}

#[tokio::test]
async fn a_message_prefix_split_across_frames_takes_a_slot_once_complete() -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let server = serve(1, Duration::from_secs(30)).await?;

    let prefix = message_prefix(STALLED_MESSAGE_BYTES);
    let (head, tail) = (prefix.slice(..2), prefix.slice(2..));
    let mut split = OpenedCall::open(server.address, HEALTH_CHECK_PATH).await?;
    split.send(head)?;
    tokio::time::sleep(CLAIM_SETTLE).await;
    // Half a prefix declares nothing yet, so the slot is still free.
    large_check(&server.channel).await?;
    split.send(tail)?;
    tokio::time::sleep(CLAIM_SETTLE).await;

    // The split call now holds the slot, and another connection's request
    // takes it from the split call.
    large_check(&server.channel).await?;
    assert_eq!(split.status().await?, Code::Unavailable);
    let rendered = metrics.render();
    assert_eq!(
        request_pool_sample(&rendered, "zinder_grpc_request_receive_evictions_total")?,
        1.0,
        "{rendered}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sixty_four_clients_sending_small_requests_at_once_are_all_served() -> Result<()> {
    const CLIENTS: usize = 64;
    let server = serve(DEFAULT_GRPC_RECEIVE_SLOTS.get(), Duration::from_secs(30)).await?;
    let mut channels = Vec::with_capacity(CLIENTS);
    for _ in 0..CLIENTS {
        channels.push(server.connect().await?);
    }
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(CLIENTS));
    let calls = channels
        .into_iter()
        .map(|channel| {
            let start = std::sync::Arc::clone(&start);
            tokio::spawn(async move {
                start.wait().await;
                check(&channel).await
            })
        })
        .collect::<Vec<_>>();
    for call in calls {
        within_wait_limit(call).await???;
    }
    Ok(())
}

/// Starts a reverse proxy in front of the listener at `upstream` and returns
/// its address.
///
/// The test proxy forwards every client's
/// requests over one shared HTTP/2 connection and names each client
/// connection in [`PROXY_CLIENT_ADDRESS_HEADER`].
async fn spawn_proxy(upstream: SocketAddr) -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let upstream = Endpoint::new(format!("http://{upstream}"))?
        .connect()
        .await?;
    tokio::spawn(async move {
        while let Ok((stream, client)) = listener.accept().await {
            let client_header = http::HeaderValue::try_from(client.to_string());
            let upstream = upstream.clone();
            let forward = hyper::service::service_fn(move |request: http::Request<Incoming>| {
                let mut request = request.map(Body::new);
                if let Ok(client_header) = &client_header {
                    request
                        .headers_mut()
                        .insert(PROXY_CLIENT_ADDRESS_HEADER, client_header.clone());
                }
                upstream.clone().oneshot(request)
            });
            tokio::spawn(
                hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), forward),
            );
        }
    });
    Ok(address)
}

async fn connect_through(proxy: SocketAddr) -> Result<Channel> {
    Ok(Endpoint::new(format!("http://{proxy}"))?.connect().await?)
}

#[tokio::test]
async fn one_client_behind_a_trusted_proxy_cannot_lock_other_clients_out() -> Result<()> {
    let server = serve_with(
        4,
        Duration::from_secs(30),
        SHORT_SEND_STALL_TIMEOUT,
        ClientAddressSource::ProxyHeader,
    )
    .await?;
    let proxy = spawn_proxy(server.address).await?;
    let attacker = connect_through(proxy).await?;
    let victim = connect_through(proxy).await?;

    let mut stalled = stall_checks(&attacker, 4).await;
    if stalled.iter().any(JoinHandle::is_finished) {
        bail!("a stalled call ended before holding a slot");
    }
    // Every request reaches Zinder over the proxy's one connection, yet the
    // attacker alone holds every slot, so only its own next request is
    // refused.
    assert_eq!(
        large_check(&attacker)
            .await
            .err()
            .map(|status| status.code()),
        Some(Code::Unavailable)
    );

    large_check(&victim).await?;
    let oldest = stalled.remove(0);
    assert_eq!(outcome(oldest).await?, Some(Code::Unavailable));
    if stalled.iter().any(JoinHandle::is_finished) {
        bail!("more than the oldest stalled call lost its slot");
    }
    Ok(())
}

#[tokio::test]
async fn a_supervised_wallet_listener_tells_clients_behind_a_trusted_proxy_apart() -> Result<()> {
    let runtime = SupervisedRuntime::new("zinder-query");
    let readiness = Readiness::new(ReadinessState::ready(Some(1)));
    let stand_in_wallet_service = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(zinder_proto::ZINDER_V1_FILE_DESCRIPTOR_SET)
        .build_v1alpha()?;
    let router = runtime.public_grpc_router(
        stand_in_wallet_service,
        zinder_proto::ZINDER_V1_FILE_DESCRIPTOR_SET,
        ClientAddressSource::ProxyHeader,
        &readiness,
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let listener_address = listener.local_addr()?;
    let _server =
        tokio::spawn(router.serve_with_incoming_shutdown(listener, runtime.grpc_server_shutdown()));
    let proxy = spawn_proxy(listener_address).await?;
    let attacker = connect_through(proxy).await?;
    let victim = connect_through(proxy).await?;

    let mut stalled = stall_checks(&attacker, DEFAULT_GRPC_RECEIVE_SLOTS.get()).await;
    wait_until("the attacker holds every request slot", || {
        let attacker = attacker.clone();
        async move {
            large_check(&attacker)
                .await
                .err()
                .map(|status| status.code())
                == Some(Code::Unavailable)
        }
    })
    .await?;
    if stalled.iter().any(JoinHandle::is_finished) {
        bail!("a stalled call ended before holding a slot");
    }

    large_check(&victim).await?;
    let oldest = stalled.remove(0);
    assert_eq!(outcome(oldest).await?, Some(Code::Unavailable));
    if stalled.iter().any(JoinHandle::is_finished) {
        bail!("more than the oldest stalled call lost its slot");
    }
    Ok(())
}

#[tokio::test]
async fn a_listener_that_trusts_no_proxy_counts_every_proxied_client_as_one() -> Result<()> {
    let server = serve(4, Duration::from_secs(30)).await?;
    let proxy = spawn_proxy(server.address).await?;
    let attacker = connect_through(proxy).await?;
    let victim = connect_through(proxy).await?;

    let stalled = stall_checks(&attacker, 4).await;
    if stalled.iter().any(JoinHandle::is_finished) {
        bail!("a stalled call ended before holding a slot");
    }
    // The header names a different client, but this listener ignores it and
    // sees one connection that already holds every slot.
    assert_eq!(
        large_check(&victim).await.err().map(|status| status.code()),
        Some(Code::Unavailable)
    );
    if stalled.iter().any(JoinHandle::is_finished) {
        bail!("a refused request evicted a stalled call");
    }
    Ok(())
}

#[tokio::test]
async fn a_client_stream_that_drips_bytes_without_a_whole_message_is_cancelled() -> Result<()> {
    let server = serve(1, SHORT_RECEIVE_TIMEOUT).await?;
    let (sender, receiver) = mpsc::channel::<Result<Frame<Bytes>, Status>>(1);
    let request = http::Request::post(REFLECTION_INFO_PATH)
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .header(http::header::TE, "trailers")
        .body(Body::new(StreamBody::new(ReceiverStream::new(receiver))))?;
    let response = server.channel.clone().oneshot(request).await?;

    // A message prefix announcing 100 bytes, then one byte at a time, each
    // well inside the receive timeout. No message ever completes.
    let drip = tokio::spawn(async move {
        let prefix = Bytes::from_static(&[0, 0, 0, 0, 100]);
        let mut chunk = prefix;
        while sender.send(Ok(Frame::data(chunk))).await.is_ok() {
            tokio::time::sleep(SHORT_RECEIVE_TIMEOUT / 4).await;
            chunk = Bytes::from_static(b"x");
        }
    });
    let ended = within_wait_limit(response.into_body().collect()).await;
    drip.abort();
    let collected = ended?.map_err(|status| eyre!("reflection response failed: {status}"))?;
    let status = collected
        .trailers()
        .and_then(|trailers| trailers.get("grpc-status"))
        .map(http::HeaderValue::as_bytes);
    assert_eq!(status, Some(b"4".as_slice()), "expected DEADLINE_EXCEEDED");

    let mut next = ServerReflectionClient::new(server.channel.clone())
        .server_reflection_info(tokio_stream::once(list_services()))
        .await?
        .into_inner();
    within_wait_limit(next.next())
        .await?
        .ok_or_else(|| eyre!("reflection ended before answering"))??;
    Ok(())
}

#[tokio::test]
async fn a_reflection_message_above_the_decoding_limit_is_not_decoded() -> Result<()> {
    let server = serve(1, Duration::from_secs(30)).await?;
    let just_over_two_mib = ServerReflectionRequest {
        host: "x".repeat(2 * 1024 * 1024),
        message_request: Some(MessageRequest::ListServices(String::new())),
    };
    if just_over_two_mib.encoded_len() <= MAX_DECODING_MESSAGE_BYTES {
        bail!("the request must exceed the decoding limit");
    }
    let mut oversized = ServerReflectionClient::new(server.channel.clone())
        .max_decoding_message_size(usize::MAX)
        .server_reflection_info(tokio_stream::once(just_over_two_mib))
        .await?
        .into_inner();
    // Reflection ends its response stream without answering when its request
    // stream fails, here with OUT_OF_RANGE from the decoder.
    let reply = within_wait_limit(oversized.next()).await?;
    assert!(reply.is_none(), "reflection answered an oversized message");

    let mut next = ServerReflectionClient::new(server.channel.clone())
        .server_reflection_info(tokio_stream::once(list_services()))
        .await?
        .into_inner();
    within_wait_limit(next.next())
        .await?
        .ok_or_else(|| eyre!("reflection ended before answering"))??;
    Ok(())
}
