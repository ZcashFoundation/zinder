//! Gateway-shaped load on the lightwalletd-compatible listener with the
//! Oblivious HTTP gateway profile.
//!
//! `zodl-ohttp` keeps at most `max_inflight_lwd` calls in flight, a quarter of
//! them heavy, and either opens one connection per call or multiplexes every
//! call over a few pooled connections. Each run fills that many in-flight
//! slots at once, with heavy slots streaming block ranges and the rest
//! calling unary wallet methods, and records refusals and latency.

use std::{
    fmt::Write as _,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use eyre::{Result, ensure, eyre};
use http::Request;
use http_body_util::{BodyExt as _, Full};
use hyper::client::conn::http2::SendRequest;
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::{Message, bytes::Bytes};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Barrier,
};
use tokio_util::sync::CancellationToken;
use zinder_compat_lightwalletd::{
    DEFAULT_MAX_CONCURRENT_BLOCK_RANGE_STREAMS, LightwalletdGrpcAdapter,
};
use zinder_core::{BlockHeight, Network};
use zinder_proto::compat::lightwalletd;
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};
use zinder_runtime::{
    ClientAddressSource, DEFAULT_GRPC_RECEIVE_SLOTS, GrpcRangeAdmission, WalletRpcMetricsLayer,
    public_grpc_server,
};
use zinder_testkit::{ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations};

const SERVICE: &str = "cash.z.wallet.sdk.rpc.CompactTxStreamer";
const TIP: u32 = 1_200;
const RANGE_BLOCKS: u32 = 1_000;
const TREE_STATE_HEIGHT: u32 = 1_100;
const LIGHT_CALLS_PER_SLOT: usize = 8;
const HEAVY_CALLS_PER_SLOT: usize = 2;
const POOLED_CONNECTIONS: usize = 4;
const SERVER_WORKERS: usize = 4;
/// `max_inflight_lwd` in the `zodl-ohttp` characterisation fixture and by default.
const GATEWAY_IN_FLIGHT: [usize; 2] = [32, 128];
const GATEWAY_UNARY_DEADLINE: Duration = Duration::from_secs(10);
const GATEWAY_STREAM_DEADLINE: Duration = Duration::from_secs(80);

#[derive(Clone, Copy, Debug)]
enum Connections {
    /// The gateway's default: one connection per upstream call.
    PerCall,
    /// `lwd_connection_pool = true`: every call shares a few connections.
    Pooled,
}

impl Connections {
    const fn label(self) -> &'static str {
        match self {
            Self::PerCall => "per_call",
            Self::Pooled => "pooled",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CallClass {
    Light,
    Heavy,
}

/// The receive limit's refusal, the only refusal the profile expects.
const RECEIVE_LIMIT_REFUSAL: &str =
    "server is receiving too many requests at once; retry with backoff";

struct CallOutcome {
    class: CallClass,
    /// Whether this was its slot's first call, sent with every other slot's.
    first: bool,
    elapsed: Duration,
    /// Whether the receive limit refused the call.
    refused: bool,
}

struct LoadReport {
    connections: Connections,
    in_flight: usize,
    outcomes: Vec<CallOutcome>,
}

impl LoadReport {
    fn percentile(&self, class: CallClass, fraction: f64) -> Duration {
        let mut elapsed = self
            .outcomes
            .iter()
            .filter(|outcome| outcome.class == class)
            .map(|outcome| outcome.elapsed)
            .collect::<Vec<_>>();
        elapsed.sort_unstable();
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_precision_loss,
            clippy::cast_sign_loss,
            reason = "a nearest-rank index into a few thousand samples"
        )]
        let rank = ((elapsed.len() as f64) * fraction).ceil() as usize;
        elapsed
            .get(rank.saturating_sub(1))
            .copied()
            .unwrap_or_default()
    }

    /// Receive-limit refusals among the slots' first calls and among later calls.
    fn refusals(&self) -> (usize, usize) {
        let refused = |first| {
            self.outcomes
                .iter()
                .filter(|outcome| outcome.refused && outcome.first == first)
                .count()
        };
        (refused(true), refused(false))
    }

    fn summary(&self) -> String {
        let (first, later) = self.refusals();
        let mut line = format!(
            "ohttp_gateway connections={} in_flight={} calls={} receive_refusals_first_call={first} \
             receive_refusals_later={later}",
            self.connections.label(),
            self.in_flight,
            self.outcomes.len(),
        );
        for (class, label) in [(CallClass::Light, "unary"), (CallClass::Heavy, "range")] {
            let _ = write!(
                line,
                " {label}_p50_ms={} {label}_p99_ms={}",
                self.percentile(class, 0.5).as_millis(),
                self.percentile(class, 0.99).as_millis(),
            );
        }
        line
    }
}

struct GatewayFacingServer {
    address: SocketAddr,
    shutdown: CancellationToken,
    thread: Option<std::thread::JoinHandle<Result<()>>>,
    _store: WalletServingStoreFixture,
}

impl GatewayFacingServer {
    /// Serves a `TIP`-block chain on a runtime of its own, with the listener
    /// limits and range admission of the OHTTP gateway profile.
    fn start() -> Result<Self> {
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .extend_blocks(TIP)
            .with_tree_state_checkpoint_payload_at(
                BlockHeight::new(TREE_STATE_HEIGHT),
                br#"{"sapling":{"commitments":{"finalState":"00"}},"orchard":{"commitments":{"finalState":"00"}},"ironwood":{"commitments":{"finalState":"00"}}}"#.to_vec(),
            );
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = store.take_readers()?;
        let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
            Arc::new(WalletServingReadPair::new(
                Arc::new(RocksDbCanonicalReader::new(canonical)?),
                Arc::new(RocksDbWalletReader::new(wallet)),
            )?),
        ));
        let range_admission = toml::from_str::<GrpcRangeAdmission>(
            "client_key = \"connection\"\ntrusted_aggregator_cidrs = \"127.0.0.0/8\"",
        )?
        .resolve("compat", ClientAddressSource::Connection, None)?;
        let shutdown = CancellationToken::new();
        let stop = shutdown.clone();
        let (address_sender, address_receiver) = std::sync::mpsc::channel();
        let thread =
            std::thread::spawn(move || -> Result<()> {
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(SERVER_WORKERS)
                    .enable_all()
                    .build()?
                    .block_on(async move {
                        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
                        address_sender
                            .send(listener.local_addr()?)
                            .map_err(|_| eyre!("address receiver dropped"))?;
                        let adapter = LightwalletdGrpcAdapter::new(query)
                            .with_max_concurrent_block_range_streams(
                                DEFAULT_MAX_CONCURRENT_BLOCK_RANGE_STREAMS,
                            );
                        public_grpc_server(ClientAddressSource::Connection)
                            .layer(WalletRpcMetricsLayer::Lightwalletd.with_range_admission(
                                range_admission,
                                ClientAddressSource::Connection,
                            ))
                            .add_service(adapter.into_server())
                            .serve_with_incoming_shutdown(listener, stop.cancelled_owned())
                            .await?;
                        Ok(())
                    })
            });
        let address = address_receiver
            .recv_timeout(Duration::from_secs(10))
            .map_err(|_| eyre!("the gateway-facing server failed to bind"))?;
        Ok(Self {
            address,
            shutdown,
            thread: Some(thread),
            _store: store,
        })
    }

    fn stop(mut self) -> Result<()> {
        self.shutdown.cancel();
        if let Some(thread) = self.thread.take() {
            thread
                .join()
                .map_err(|_| eyre!("the gateway-facing server panicked"))??;
        }
        Ok(())
    }
}

impl Drop for GatewayFacingServer {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

async fn connect(address: SocketAddr) -> Result<SendRequest<Full<Bytes>>> {
    let stream = TcpStream::connect(address).await?;
    stream.set_nodelay(true)?;
    let (sender, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .handshake(TokioIo::new(stream))
        .await?;
    tokio::spawn(connection);
    Ok(sender)
}

fn block_id(height: u32) -> lightwalletd::BlockId {
    lightwalletd::BlockId {
        height: u64::from(height),
        hash: Vec::new(),
    }
}

/// The method and request body of the `call`th call of a slot.
fn gateway_call(class: CallClass, call: usize) -> Result<(&'static str, Bytes)> {
    let (method, message): (&str, Vec<u8>) = match (class, call % 4) {
        (CallClass::Heavy, _) => {
            let start = 1 + (u32::try_from(call)? * 50) % (TIP - RANGE_BLOCKS);
            (
                "GetBlockRange",
                lightwalletd::BlockRange {
                    start: Some(block_id(start)),
                    end: Some(block_id(start + RANGE_BLOCKS - 1)),
                    pool_types: Vec::new(),
                }
                .encode_to_vec(),
            )
        }
        (CallClass::Light, 0) => ("GetLatestBlock", lightwalletd::ChainSpec {}.encode_to_vec()),
        (CallClass::Light, 1) => ("GetLightdInfo", lightwalletd::Empty {}.encode_to_vec()),
        (CallClass::Light, 2) => (
            "GetBlock",
            block_id(1 + u32::try_from(call)? % TIP).encode_to_vec(),
        ),
        (CallClass::Light, _) => ("GetTreeState", block_id(TREE_STATE_HEIGHT).encode_to_vec()),
    };
    let mut frame = vec![0];
    frame.extend_from_slice(&u32::try_from(message.len())?.to_be_bytes());
    frame.extend_from_slice(&message);
    Ok((method, Bytes::from(frame)))
}

/// Sends one call as the gateway does and reads it to its end. Returns
/// whether the receive limit refused it, and fails on any other refusal.
async fn send_call(
    sender: &mut SendRequest<Full<Bytes>>,
    address: SocketAddr,
    class: CallClass,
    call: usize,
) -> Result<bool> {
    let (method, body) = gateway_call(class, call)?;
    let request = Request::post(format!("http://{address}/{SERVICE}/{method}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .header("grpc-accept-encoding", "identity")
        .header("grpc-timeout", "10S")
        .header("user-agent", "ohttp-gateway/1.0")
        .body(Full::new(body))?;
    sender.ready().await?;
    let response = sender.send_request(request).await?;
    let (parts, mut body) = response.into_parts();
    let mut trailers = None;
    while let Some(frame) = body.frame().await {
        if let Ok(frame_trailers) = frame?.into_trailers() {
            trailers = Some(frame_trailers);
        }
    }
    let status = tonic::Status::from_header_map(trailers.as_ref().unwrap_or(&parts.headers))
        .ok_or_else(|| eyre!("{method} ended without grpc-status"))?;
    if status.code() == tonic::Code::Ok {
        return Ok(false);
    }
    ensure!(
        status.code() == tonic::Code::Unavailable && status.message() == RECEIVE_LIMIT_REFUSAL,
        "{method} was refused: {status:?}"
    );
    Ok(true)
}

async fn run_load(
    address: SocketAddr,
    connections: Connections,
    in_flight: usize,
) -> Result<LoadReport> {
    let pool = match connections {
        Connections::PerCall => Vec::new(),
        Connections::Pooled => {
            let mut pool = Vec::new();
            for _ in 0..POOLED_CONNECTIONS {
                pool.push(connect(address).await?);
            }
            pool
        }
    };
    let start = Arc::new(Barrier::new(in_flight));
    let mut slots = tokio::task::JoinSet::new();
    for slot in 0..in_flight {
        let class = if slot % 4 == 0 {
            CallClass::Heavy
        } else {
            CallClass::Light
        };
        let calls = match class {
            CallClass::Light => LIGHT_CALLS_PER_SLOT,
            CallClass::Heavy => HEAVY_CALLS_PER_SLOT,
        };
        // Each connection carries one heavy slot in every four.
        let pooled = pool.get(slot / 4 % POOLED_CONNECTIONS).cloned();
        let start = Arc::clone(&start);
        slots.spawn(async move {
            start.wait().await;
            let mut outcomes = Vec::with_capacity(calls);
            for call in 0..calls {
                let started = Instant::now();
                let mut sender = match &pooled {
                    Some(sender) => sender.clone(),
                    None => connect(address).await?,
                };
                let refused = send_call(&mut sender, address, class, slot + call).await?;
                outcomes.push(CallOutcome {
                    class,
                    first: call == 0,
                    elapsed: started.elapsed(),
                    refused,
                });
            }
            Ok::<_, eyre::Report>(outcomes)
        });
    }
    let mut outcomes = Vec::new();
    while let Some(slot) = slots.join_next().await {
        outcomes.extend(slot??);
    }
    Ok(LoadReport {
        connections,
        in_flight,
        outcomes,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gateway_shaped_load_stays_inside_the_gateway_deadlines() -> Result<()> {
    let server = GatewayFacingServer::start()?;
    let mut receipt = String::new();
    for connections in [Connections::PerCall, Connections::Pooled] {
        for in_flight in GATEWAY_IN_FLIGHT {
            let report = run_load(server.address, connections, in_flight).await?;
            let summary = report.summary();
            #[allow(
                clippy::print_stderr,
                reason = "the perf gate reports refusals and latency for the capacity table"
            )]
            {
                eprintln!("{summary}");
            }
            receipt.push_str(&summary);
            receipt.push('\n');
            if in_flight <= DEFAULT_GRPC_RECEIVE_SLOTS.get() {
                ensure!(
                    report.refusals() == (0, 0),
                    "calls in flight within the receive slots were refused: {summary}"
                );
            }
            ensure!(
                report.percentile(CallClass::Light, 0.99) < GATEWAY_UNARY_DEADLINE,
                "unary p99 passed the gateway's unary deadline: {summary}"
            );
            ensure!(
                report.percentile(CallClass::Heavy, 1.0) < GATEWAY_STREAM_DEADLINE,
                "a range passed the gateway's stream deadline: {summary}"
            );
        }
    }
    if let Ok(report_path) = std::env::var("ZINDER_TEST_BENCH_REPORT_PATH") {
        std::fs::write(report_path, receipt)?;
    }
    server.stop()
}
