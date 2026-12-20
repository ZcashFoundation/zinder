//! gRPC-Web responses over real connections, through the listener's own
//! transport layers and the runtime's connection loop.

use std::{
    convert::Infallible,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use eyre::{Result, bail, ensure, eyre};
use http::{HeaderValue, Request, header};
use http_body::Frame;
use http_body_util::{BodyExt as _, Full, StreamBody};
use hyper_util::rt::{TokioExecutor, TokioIo};
use metrics_exporter_prometheus::PrometheusBuilder;
use prost::{Message as _, bytes::Bytes};
use serde_json::json;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpSocket, TcpStream},
    sync::mpsc,
};
use tokio_stream::{StreamExt as _, wrappers::ReceiverStream};
use tonic::{Status, body::Body, server::NamedService};
use tonic_types::StatusExt as _;
use tower::Service;
use zinder_core::{
    BlockHeight, ChainEpochId, Network, NetworkUpgradeActivation, NetworkUpgradeActivations,
    TransactionId,
    wire::{encode_branch_id_hex, encode_internal_transaction_id},
};
use zinder_proto::compat::lightwalletd::{
    TxFilter, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_query::{
    ForwardedReadLimit, OrderedBroadcaster, RocksDbCanonicalReader, RocksDbWalletReader,
    WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
};
use zinder_source::{NodeAuth, ZebraJsonRpcSource};
use zinder_store::{RawBlobRetention, StreamCursorTokenV1};
use zinder_testkit::{
    ChainFixture, FixtureTransactionRows, JsonRpcTestServer, RpcReply, WalletServingStoreFixture,
    method, sample_regtest_upgrade_activations,
};

use crate::{
    DEFAULT_TIP_WAIT_MAX_BLOCKS, DEFAULT_TIP_WAIT_MAX_WAITERS, LightwalletdGrpcAdapter,
    MempoolEventEnvelopeStream, MempoolSnapshotPage, MempoolSurface, MempoolSurfaceError,
    MempoolTransactionLookup, TipWait,
};
use zinder_runtime::{
    ClientAddressSource, CorsOrigins, Readiness, ReadinessState, SupervisedRuntime,
};

use super::{BrowserListener, SERVICE_NAME, serve_listener};

const ORIGIN: &str = "https://wallet.example";
const BINARY: &str = "application/grpc-web+proto";
const TEXT: &str = "application/grpc-web-text+proto";
const STALL: Duration = Duration::from_millis(500);
const WAIT_LIMIT: Duration = Duration::from_secs(10);
const PAYLOAD: usize = 64 * 1024;

/// Storage that counts itself freed when dropped.
struct TrackedChunk {
    bytes: Vec<u8>,
    freed: Arc<AtomicUsize>,
}

impl AsRef<[u8]> for TrackedChunk {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for TrackedChunk {
    fn drop(&mut self) {
        self.freed.fetch_add(1, Ordering::SeqCst);
    }
}

/// Drives one scripted response of the stand-in `CompactTxStreamer`.
struct Script {
    frames: mpsc::Sender<Result<Frame<Bytes>, Status>>,
    sent: Vec<u8>,
    produced: Arc<AtomicUsize>,
    freed: Arc<AtomicUsize>,
}

impl Script {
    /// Sends one gRPC message whose bytes depend on how many came before.
    async fn send_message(&mut self, payload: usize) -> Result<()> {
        let seed = self.produced.fetch_add(1, Ordering::SeqCst);
        let mut frame = vec![0];
        frame.extend_from_slice(&u32::try_from(payload)?.to_be_bytes());
        frame.extend(
            (0..payload)
                .map(|offset| u8::try_from((offset.wrapping_mul(31) ^ seed) % 251).unwrap_or(0)),
        );
        self.sent.extend_from_slice(&frame);
        let chunk = Bytes::from_owner(TrackedChunk {
            bytes: frame,
            freed: Arc::clone(&self.freed),
        });
        self.frames
            .send(Ok(Frame::data(chunk)))
            .await
            .map_err(|_| eyre!("the response is gone"))
    }

    async fn finish(self) -> Result<()> {
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", HeaderValue::from_static("0"));
        self.frames
            .send(Ok(Frame::trailers(trailers)))
            .await
            .map_err(|_| eyre!("the response is gone"))
    }
}

/// A stand-in `CompactTxStreamer` whose every response a test scripts.
#[derive(Clone)]
struct ScriptedStreamer {
    scripts: mpsc::UnboundedSender<Script>,
    response_delay: Duration,
    trailers_polled: Arc<AtomicUsize>,
    produced: Arc<AtomicUsize>,
    freed: Arc<AtomicUsize>,
}

impl NamedService for ScriptedStreamer {
    const NAME: &'static str = SERVICE_NAME;
}

impl Service<Request<Body>> for ScriptedStreamer {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: Request<Body>) -> Self::Future {
        let (frames, receiver) = mpsc::channel(8);
        let _ = self.scripts.send(Script {
            frames,
            sent: Vec::new(),
            produced: Arc::clone(&self.produced),
            freed: Arc::clone(&self.freed),
        });
        let trailers_polled = Arc::clone(&self.trailers_polled);
        let frames = ReceiverStream::new(receiver).map(move |frame| {
            if frame.as_ref().is_ok_and(Frame::is_trailers) {
                trailers_polled.fetch_add(1, Ordering::SeqCst);
            }
            frame
        });
        let mut response = http::Response::new(Body::new(StreamBody::new(frames)));
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/grpc"),
        );
        let delay = self.response_delay;
        Box::pin(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            Ok(response)
        })
    }
}

struct TestServer {
    address: SocketAddr,
    trailers_polled: Arc<AtomicUsize>,
    scripts: mpsc::UnboundedReceiver<Script>,
    produced: Arc<AtomicUsize>,
    freed: Arc<AtomicUsize>,
}

impl TestServer {
    async fn next_script(&mut self) -> Result<Script> {
        within_wait_limit(self.scripts.recv())
            .await?
            .ok_or_else(|| eyre!("the server stopped"))
    }

    fn all_freed(&self, expected: usize) -> bool {
        let produced = self.produced.load(Ordering::SeqCst);
        produced >= expected && self.freed.load(Ordering::SeqCst) == produced
    }
}

async fn serve() -> Result<TestServer> {
    serve_with_response_delay(Duration::ZERO).await
}

#[allow(
    clippy::disallowed_methods,
    reason = "test harness drives deterministic in-memory channel events without backpressure"
)]
async fn serve_with_response_delay(response_delay: Duration) -> Result<TestServer> {
    let (scripts_sender, scripts) = mpsc::unbounded_channel();
    let produced = Arc::new(AtomicUsize::new(0));
    let freed = Arc::new(AtomicUsize::new(0));
    let trailers_polled = Arc::new(AtomicUsize::new(0));
    let streamer = ScriptedStreamer {
        scripts: scripts_sender,
        response_delay,
        trailers_polled: Arc::clone(&trailers_polled),
        produced: Arc::clone(&produced),
        freed: Arc::clone(&freed),
    };
    let runtime =
        SupervisedRuntime::new(crate::runtime::SERVICE.name).with_grpc_send_stall_timeout(STALL);
    let readiness = Readiness::new(ReadinessState::ready(Some(1)));
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let address = incoming.local_addr()?;
    let origins: CorsOrigins = toml::Value::String(ORIGIN.to_owned()).try_into()?;
    let listener = BrowserListener {
        grpc_web: true,
        cors_origins: &origins,
        client_address: ClientAddressSource::Connection,
        tls: None,
        proxy_protocol: zinder_runtime::GrpcProxyProtocol::default(),
        range_admission: zinder_runtime::RangeAdmissionPolicy::default(),
        public_status: None,
        reflection: true,
    };
    tokio::spawn(serve_listener(
        &runtime, streamer, incoming, &listener, &readiness,
    )?);
    Ok(TestServer {
        address,
        trailers_polled,
        scripts,
        produced,
        freed,
    })
}

/// A gRPC-Web request for an empty message in `encoding`.
fn request_body(encoding: &str) -> Bytes {
    if encoding == TEXT {
        Bytes::from(STANDARD.encode([0, 0, 0, 0, 0]))
    } else {
        Bytes::from_static(&[0, 0, 0, 0, 0])
    }
}

fn web_request(address: SocketAddr, encoding: &'static str) -> Result<Request<Full<Bytes>>> {
    Ok(
        Request::post(format!("http://{address}/{SERVICE_NAME}/GetBlockRange"))
            .header(header::ORIGIN, ORIGIN)
            .header(header::CONTENT_TYPE, encoding)
            .header(header::ACCEPT, encoding)
            .body(Full::new(request_body(encoding)))?,
    )
}

/// Sends a gRPC-Web request over HTTP/1.1 or HTTP/2 with a stream window of
/// 64 KiB, and returns the response body unread.
async fn send(
    address: SocketAddr,
    encoding: &'static str,
    http2: bool,
) -> Result<hyper::body::Incoming> {
    let io = TokioIo::new(TcpStream::connect(address).await?);
    let request = web_request(address, encoding)?;
    let response = if http2 {
        let (mut sender, connection) =
            hyper::client::conn::http2::Builder::new(TokioExecutor::new())
                .initial_stream_window_size(64 * 1024)
                .handshake(io)
                .await?;
        tokio::spawn(connection);
        sender.send_request(request).await?
    } else {
        let (mut sender, connection) = hyper::client::conn::http1::handshake(io).await?;
        tokio::spawn(connection);
        sender.send_request(request).await?
    };
    ensure!(
        response.status().is_success(),
        "status {}",
        response.status()
    );
    Ok(response.into_body())
}

/// The gRPC-Web frames of a whole response body in `encoding`.
fn web_frames(body: &[u8], encoding: &str) -> Result<Vec<u8>> {
    if encoding != TEXT {
        return Ok(body.to_vec());
    }
    // Each encoded chunk is padded on its own, so decode four characters at
    // a time.
    let mut decoded = Vec::new();
    for group in body.chunks(4) {
        decoded.extend(STANDARD.decode(group)?);
    }
    Ok(decoded)
}

async fn within_wait_limit<T>(future: impl Future<Output = T>) -> Result<T> {
    tokio::time::timeout(WAIT_LIMIT, future)
        .await
        .map_err(|_| eyre!("no outcome within {WAIT_LIMIT:?}"))
}

async fn wait_until(what: &str, mut probe: impl FnMut() -> bool) -> Result<()> {
    let deadline = Instant::now() + WAIT_LIMIT;
    while !probe() {
        if Instant::now() >= deadline {
            bail!("{what} did not happen within {WAIT_LIMIT:?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

/// Sends six messages with pauses, so the release gate probes the window,
/// then `OK`, and checks the client decodes exactly those bytes and status.
#[expect(
    clippy::future_not_send,
    reason = "The current-thread tests run the listener on the thread that owns the metrics recorder."
)]
async fn check_bytes_arrive_unchanged(encoding: &'static str, http2: bool) -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let mut server = serve().await?;
    let body = send(server.address, encoding, http2).await?;
    let mut script = server.next_script().await?;
    for round in 0..6 {
        script.send_message(PAYLOAD / 2 + round * 13).await?;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let sent = script.sent.clone();
    script.finish().await?;

    let collected = within_wait_limit(body.collect()).await??.to_bytes();
    let frames = web_frames(&collected, encoding)?;
    let (messages, trailer_frame) = frames
        .split_at_checked(sent.len())
        .ok_or_else(|| eyre!("the body is shorter than what was sent"))?;
    ensure!(messages == sent.as_slice(), "the message bytes changed");
    ensure!(
        trailer_frame.first() == Some(&0x80),
        "no trailer frame follows the messages"
    );
    let trailers = String::from_utf8_lossy(trailer_frame.get(5..).unwrap_or_default());
    ensure!(trailers.contains("grpc-status:0"), "trailers: {trailers}");
    let finished = handle.render();
    assert_range_gauges(&finished, 0);
    assert_range_outcomes(&finished, Some(RANGE_OK));
    Ok(())
}

#[tokio::test]
async fn binary_grpc_web_over_http1_keeps_every_byte() -> Result<()> {
    check_bytes_arrive_unchanged(BINARY, false).await
}

#[tokio::test]
async fn text_grpc_web_over_http1_keeps_every_byte() -> Result<()> {
    check_bytes_arrive_unchanged(TEXT, false).await
}

#[tokio::test]
async fn binary_grpc_web_over_http2_keeps_every_byte() -> Result<()> {
    check_bytes_arrive_unchanged(BINARY, true).await
}

#[tokio::test]
async fn text_grpc_web_over_http2_keeps_every_byte() -> Result<()> {
    check_bytes_arrive_unchanged(TEXT, true).await
}

/// Starts an HTTP/1.1 gRPC-Web request from a client that never reads its
/// 4 KiB receive buffer, and checks the server closes the connection and
/// frees what the response held.
async fn check_stalled_http1_closes(encoding: &'static str) -> Result<()> {
    let mut server = serve().await?;
    let socket = TcpSocket::new_v4()?;
    socket.set_recv_buffer_size(4096)?;
    let mut connection = socket.connect(server.address).await?;
    let body = request_body(encoding);
    connection
        .write_all(
            format!(
                "POST /{SERVICE_NAME}/GetBlockRange HTTP/1.1\r\nhost: localhost\r\n\
                 origin: {ORIGIN}\r\ncontent-type: {encoding}\r\naccept: {encoding}\r\n\
                 content-length: {}\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        )
        .await?;
    connection.write_all(&body).await?;
    let mut script = server.next_script().await?;
    let feeder = tokio::spawn(async move {
        let mut accepted = 0;
        while script.send_message(PAYLOAD).await.is_ok() {
            accepted += PAYLOAD;
        }
        accepted
    });

    let accepted = within_wait_limit(feeder).await??;
    wait_until("the stalled response's messages are freed", || {
        server.all_freed(1)
    })
    .await?;
    let mut delivered = 0;
    let mut buffer = vec![0; 64 * 1024];
    loop {
        match within_wait_limit(connection.read(&mut buffer)).await? {
            Ok(0) => break,
            Ok(read) => delivered += read,
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => break,
            Err(error) => return Err(error.into()),
        }
    }
    // HTTP framing and padding each text chunk can only add to this minimum.
    let minimum_wire_bytes = if encoding == TEXT {
        base64::encoded_len(accepted, true).ok_or_else(|| eyre!("response length overflow"))?
    } else {
        accepted
    };
    ensure!(
        delivered < minimum_wire_bytes,
        "received {delivered} bytes for a response of at least {minimum_wire_bytes} bytes"
    );
    Ok(())
}

#[tokio::test]
async fn a_stalled_binary_grpc_web_response_over_http1_closes_its_connection() -> Result<()> {
    check_stalled_http1_closes(BINARY).await
}

#[tokio::test]
async fn a_stalled_text_grpc_web_response_over_http1_closes_its_connection() -> Result<()> {
    check_stalled_http1_closes(TEXT).await
}

/// Sends a gRPC-Web response over HTTP/2 that ends while its data and its
/// trailer frame wait for window, and checks the stream is reset.
#[expect(
    clippy::future_not_send,
    reason = "The current-thread tests run the listener on the thread that owns the metrics recorder."
)]
async fn check_finished_http2_tail_is_reset(encoding: &'static str) -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let mut server = serve().await?;
    let body = send(server.address, encoding, true).await?;
    let mut script = server.next_script().await?;
    script.send_message(PAYLOAD).await?;
    script.finish().await?;

    wait_until("the gate to look ahead through the trailers", || {
        server.trailers_polled.load(Ordering::SeqCst) == 1
    })
    .await?;
    let active = handle.render();
    assert_range_gauges(&active, 1);
    assert_range_outcomes(&active, None);

    // Keep withholding window until the send stall timer resets the stream.
    wait_until("the cancelled response to be counted", || {
        handle.render().contains(RANGE_CANCELLED)
    })
    .await?;
    match within_wait_limit(body.collect()).await? {
        Ok(_) => bail!("the response ended normally after stalling"),
        Err(error) => ensure!(
            reset_with_cancel(&error),
            "the response ended with {error:?}, not a reset with CANCEL"
        ),
    }
    let finished = handle.render();
    assert_range_gauges(&finished, 0);
    assert_range_outcomes(&finished, Some(RANGE_CANCELLED));
    Ok(())
}

const RANGE_OK: &str = r#"zinder_wallet_rpc_requests_total{surface="lightwalletd",method="GetBlockRange",grpc_code="ok",error_class="none"} 1"#;
const RANGE_CANCELLED: &str = r#"zinder_wallet_rpc_requests_total{surface="lightwalletd",method="GetBlockRange",grpc_code="cancelled",error_class="none"} 1"#;

fn assert_range_gauges(rendered: &str, count: u8) {
    for gauge in [
        "zinder_wallet_rpc_in_flight",
        "zinder_wallet_rpc_open_streams",
    ] {
        let sample = format!(r#"{gauge}{{surface="lightwalletd",method="GetBlockRange"}} {count}"#);
        assert!(rendered.lines().any(|line| line == sample), "{rendered}");
    }
}

fn assert_range_outcomes(rendered: &str, expected: Option<&str>) {
    let mut outcomes = rendered.lines().filter(|line| {
        line.starts_with("zinder_wallet_rpc_requests_total{")
            && line.contains(r#"method="GetBlockRange""#)
    });
    assert_eq!(outcomes.next(), expected, "{rendered}");
    assert_eq!(outcomes.next(), None, "{rendered}");
}

/// Whether `error` comes from the server resetting the stream with `CANCEL`.
fn reset_with_cancel(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut cause = Some(error);
    while let Some(error) = cause {
        // h2's text for a received `RST_STREAM` with `CANCEL`.
        if error.to_string() == "stream error received: stream no longer needed" {
            return true;
        }
        cause = error.source();
    }
    false
}

#[tokio::test]
async fn a_finished_binary_grpc_web_response_waiting_for_window_is_reset() -> Result<()> {
    check_finished_http2_tail_is_reset(BINARY).await
}

#[tokio::test]
async fn a_finished_text_grpc_web_response_waiting_for_window_is_reset() -> Result<()> {
    check_finished_http2_tail_is_reset(TEXT).await
}

#[tokio::test]
async fn a_finished_native_grpc_response_waiting_for_window_is_reset() -> Result<()> {
    check_finished_http2_tail_is_reset("application/grpc").await
}

async fn check_browser_deadline(encoding: &'static str) -> Result<()> {
    let mut server = serve_with_response_delay(WAIT_LIMIT * 2).await?;
    let io = TokioIo::new(TcpStream::connect(server.address).await?);
    let (mut sender, connection) = hyper::client::conn::http1::handshake(io).await?;
    tokio::spawn(connection);
    let mut request = web_request(server.address, encoding)?;
    request
        .headers_mut()
        .insert("grpc-timeout", HeaderValue::from_static("50m"));
    let response = within_wait_limit(sender.send_request(request)).await??;
    let script = server.next_script().await?;

    assert_eq!(response.status(), http::StatusCode::OK);
    assert_eq!(
        response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static(ORIGIN))
    );
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE),
        Some(&HeaderValue::from_static(encoding))
    );
    assert_eq!(
        Status::from_header_map(response.headers()).map(|status| status.code()),
        Some(tonic::Code::DeadlineExceeded)
    );
    assert!(
        within_wait_limit(response.into_body().collect())
            .await??
            .to_bytes()
            .is_empty()
    );
    assert!(
        script.frames.is_closed(),
        "the deadline should drop the delayed handler"
    );
    Ok(())
}

#[tokio::test]
async fn a_binary_grpc_web_deadline_preserves_encoding_and_cors() -> Result<()> {
    check_browser_deadline(BINARY).await
}

#[tokio::test]
async fn a_text_grpc_web_deadline_preserves_encoding_and_cors() -> Result<()> {
    check_browser_deadline(TEXT).await
}

async fn check_unary_budget(
    address: SocketAddr,
    method: &str,
    grpc_timeout: Option<&str>,
    budget: Duration,
    client_deadline: Duration,
) -> Result<()> {
    let io = TokioIo::new(TcpStream::connect(address).await?);
    let (mut sender, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .handshake(io)
        .await?;
    tokio::spawn(connection);
    let mut request = Request::post(format!("http://{address}/{SERVICE_NAME}/{method}"))
        .header(header::CONTENT_TYPE, "application/grpc")
        .header(header::TE, "trailers");
    if let Some(grpc_timeout) = grpc_timeout {
        request = request.header("grpc-timeout", grpc_timeout);
    }
    let request = request.body(Full::new(Bytes::from_static(&[0; 5])))?;
    let started = Instant::now();
    let response = tokio::time::timeout(client_deadline, sender.send_request(request)).await??;
    let waited = started.elapsed();
    let status = Status::from_header_map(response.headers())
        .ok_or_else(|| eyre!("{method} did not return a trailers-only status"))?;
    assert_eq!(status.code(), tonic::Code::Unavailable, "{method}");
    assert!(
        status.message().contains("unary response budget"),
        "{status}"
    );
    let pushback = status
        .metadata()
        .get("grpc-retry-pushback-ms")
        .ok_or_else(|| eyre!("{method} did not return retry pushback"))?
        .to_str()?
        .parse::<u32>()?;
    assert!(
        (500..=1_500).contains(&pushback),
        "{method} pushback {pushback}"
    );
    assert!(
        waited >= budget && waited < client_deadline,
        "{method} waited {waited:?}"
    );
    Ok(())
}

#[tokio::test]
async fn all_unary_methods_refuse_stalled_work_before_the_ten_second_client_deadline() -> Result<()>
{
    let server = serve_with_response_delay(WAIT_LIMIT * 2).await?;
    let descriptors = prost_types::FileDescriptorSet::decode(
        zinder_proto::LIGHTWALLETD_COMPAT_FILE_DESCRIPTOR_SET,
    )?;
    let service = descriptors
        .file
        .iter()
        .flat_map(|file| &file.service)
        .find(|service| service.name() == "CompactTxStreamer")
        .ok_or_else(|| eyre!("missing CompactTxStreamer descriptor"))?;
    let ten_seconds = Duration::from_secs(10);
    let unary_checks = service
        .method
        .iter()
        .filter(|method| !method.client_streaming() && !method.server_streaming())
        .map(|method| {
            check_unary_budget(
                server.address,
                method.name(),
                Some("10S"),
                Duration::from_secs(9),
                ten_seconds,
            )
        });
    let without_header = check_unary_budget(
        server.address,
        "GetTransaction",
        None,
        Duration::from_secs(9),
        ten_seconds,
    );
    futures_util::future::try_join_all(unary_checks.chain(std::iter::once(without_header))).await?;
    Ok(())
}

#[tokio::test]
async fn a_short_unary_deadline_leaves_time_to_return_a_retryable_status() -> Result<()> {
    let server = serve_with_response_delay(WAIT_LIMIT * 2).await?;
    check_unary_budget(
        server.address,
        "GetTransaction",
        Some("1S"),
        Duration::from_millis(750),
        Duration::from_secs(1),
    )
    .await
}

struct DelayedMempoolMiss {
    writer_epoch: ChainEpochId,
}

#[async_trait::async_trait]
impl MempoolSurface for DelayedMempoolMiss {
    async fn mempool_snapshot_page(
        &self,
        _max_entries: u32,
        _from_cursor: Option<Vec<u8>>,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
        Err(MempoolSurfaceError::Unavailable {
            reason: "snapshot fixture not configured".to_owned(),
        })
    }

    async fn mempool_events(
        &self,
        _from_cursor: Option<StreamCursorTokenV1>,
    ) -> Result<MempoolEventEnvelopeStream, MempoolSurfaceError> {
        Err(MempoolSurfaceError::Unavailable {
            reason: "event fixture not configured".to_owned(),
        })
    }

    async fn mempool_transaction(
        &self,
        _transaction_id: TransactionId,
    ) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
        tokio::time::sleep(Duration::from_millis(650)).await;
        Ok(MempoolTransactionLookup::Absent {
            chain_epoch_id: self.writer_epoch,
        })
    }
}

fn transaction_read_pair(store: &mut WalletServingStoreFixture) -> Result<WalletServingReadPair> {
    let (canonical, wallet) = store.take_readers()?;
    Ok(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?)
}

fn lagging_transaction_reader(
    store: &mut WalletServingStoreFixture,
) -> Result<LightwalletdGrpcAdapter<WalletServingQuery<()>>> {
    let pair = transaction_read_pair(store)?;
    let writer_epoch = ChainEpochId::new(pair.chain_epoch().id.value() + 1);
    let query =
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair)));
    Ok(LightwalletdGrpcAdapter::new(query)
        .with_mempool_surface(Arc::new(DelayedMempoolMiss { writer_epoch }))
        .with_tip_wait(TipWait::new(
            Duration::from_secs(3),
            DEFAULT_TIP_WAIT_MAX_BLOCKS,
            DEFAULT_TIP_WAIT_MAX_WAITERS,
        )))
}

#[tokio::test]
async fn get_transaction_refuses_a_delayed_epoch_miss_before_the_unary_cutoff() -> Result<()> {
    let mut store = WalletServingStoreFixture::from_chain(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(1),
        &sample_regtest_upgrade_activations(),
    )?;
    let adapter = lagging_transaction_reader(&mut store)?;
    let recorder = PrometheusBuilder::new().build_recorder();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let runtime = SupervisedRuntime::new(crate::runtime::SERVICE.name);
    let (address, server) = start_transaction_listener(&runtime, adapter.into_server()).await?;
    let mut client = CompactTxStreamerClient::connect(format!("http://{address}")).await?;
    let mut request = tonic::Request::new(TxFilter {
        hash: encode_internal_transaction_id(TransactionId::from_bytes([0x5e; 32])).to_vec(),
        ..TxFilter::default()
    });
    request.set_timeout(Duration::from_secs(2));
    let started = Instant::now();
    let status = client
        .get_transaction(request)
        .await
        .err()
        .ok_or_else(|| eyre!("the lagging reader must refuse when no epoch arrives"))?;
    let elapsed = started.elapsed();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert!(
        status.message().contains("retry with a fresh snapshot"),
        "{status:?}"
    );
    let pushback = status
        .metadata()
        .get("grpc-retry-pushback-ms")
        .ok_or_else(|| eyre!("expected retry pushback"))?
        .to_str()?
        .parse::<u32>()?;
    assert!((500..=1500).contains(&pushback));
    assert!(
        elapsed >= Duration::from_secs(1) && elapsed < Duration::from_secs(2),
        "{elapsed:?}"
    );
    let metrics = recorder.handle().render();
    assert!(
        metrics.contains("zinder_lightwalletd_get_transaction_epoch_miss_total 1\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains("zinder_lightwalletd_tip_waiters 0\n"),
        "{metrics}"
    );

    drop(client);
    runtime.stopping().cancel();
    server.await??;
    Ok(())
}

type ListenerTask = tokio::task::JoinHandle<Result<(), std::io::Error>>;

async fn start_transaction_listener<S>(
    runtime: &SupervisedRuntime,
    service: S,
) -> Result<(SocketAddr, ListenerTask)>
where
    S: Service<Request<Body>, Response = http::Response<Body>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    let readiness = Readiness::new(ReadinessState::ready(Some(1)));
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let address = incoming.local_addr()?;
    let listener = BrowserListener {
        grpc_web: false,
        cors_origins: &CorsOrigins::default(),
        client_address: ClientAddressSource::Connection,
        tls: None,
        proxy_protocol: zinder_runtime::GrpcProxyProtocol::default(),
        range_admission: zinder_runtime::RangeAdmissionPolicy::default(),
        public_status: None,
        reflection: true,
    };
    let task = tokio::spawn(serve_listener(
        runtime, service, incoming, &listener, &readiness,
    )?);
    Ok((address, task))
}

fn stalled_body_node(schedule: &NetworkUpgradeActivations) -> Result<JsonRpcTestServer> {
    let upgrades: serde_json::Map<_, _> = schedule
        .activations()
        .iter()
        .map(|upgrade| {
            (
                encode_branch_id_hex(upgrade.branch_id),
                json!({
                    "name": upgrade.name,
                    "activationheight": upgrade.activation_height.value(),
                    "status": "active",
                }),
            )
        })
        .collect();
    JsonRpcTestServer::start([
        method("rpc.discover")
            .reply_with(|_| RpcReply::result(json!({"methods": [{"name": "sendrawtransaction"}]}))),
        method("getblockchaininfo")
            .reply_with(move |_| RpcReply::result(json!({"upgrades": upgrades}))),
        method("getrawtransaction").reply_with(|_| {
            RpcReply::delayed(Duration::from_secs(3), RpcReply::error("stalled test body"))
        }),
    ])
}

#[tokio::test]
async fn get_transaction_reports_a_stalled_initial_body_before_the_unary_cutoff() -> Result<()> {
    let network = Network::ZcashRegtest;
    let schedule = NetworkUpgradeActivations::new(
        network,
        sample_regtest_upgrade_activations()
            .activations()
            .iter()
            .zip(1..)
            .map(|(upgrade, height)| NetworkUpgradeActivation {
                activation_height: BlockHeight::new(height),
                ..upgrade.clone()
            })
            .collect(),
    )?;
    let chain = ChainFixture::new(network)
        .extend_blocks(1)
        .with_raw_blob_retention(RawBlobRetention::None);
    let block = chain
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre!("missing mining block"))?;
    let id = TransactionId::from_bytes([0x59; 32]);
    let rows = FixtureTransactionRows::coinbase(id, block.height, block.hash, vec![0x55]);
    let mut store =
        WalletServingStoreFixture::from_chain(&chain.with_transaction_rows(rows), &schedule)?;
    let node = stalled_body_node(&schedule)?;
    let source =
        ZebraJsonRpcSource::new(network, node.url(), NodeAuth::None, Duration::from_secs(3))?;
    let pair = transaction_read_pair(&mut store)?;
    let slot = WalletServingPairSlot::new(Arc::new(pair));
    let query = WalletServingQuery::from_serving_pair_slot(slot)
        .with_node_broadcast(Some(OrderedBroadcaster::new(source, [])))
        .with_verified_cold_transactions(ForwardedReadLimit::default());
    let runtime = SupervisedRuntime::new(crate::runtime::SERVICE.name);
    let (address, server) =
        start_transaction_listener(&runtime, LightwalletdGrpcAdapter::new(query).into_server())
            .await?;
    let mut client = CompactTxStreamerClient::connect(format!("http://{address}")).await?;
    let mut request = tonic::Request::new(TxFilter {
        hash: encode_internal_transaction_id(id).to_vec(),
        ..TxFilter::default()
    });
    let budget = Duration::from_secs(2);
    request.set_timeout(budget);
    let started = Instant::now();

    let status = client
        .get_transaction(request)
        .await
        .err()
        .ok_or_else(|| eyre!("expected a body-read timeout"))?;
    assert!(started.elapsed() < budget);
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert_eq!(
        status
            .get_error_details()
            .error_info()
            .map(|detail| detail.reason.as_str()),
        Some("TRANSACTION_BODY_UNAVAILABLE"),
        "{status:?}",
    );
    assert!(status.metadata().contains_key("grpc-retry-pushback-ms"));
    assert_eq!(node.requests_for("getrawtransaction")?.len(), 1);

    drop(client);
    runtime.stopping().cancel();
    server.await??;
    Ok(())
}
