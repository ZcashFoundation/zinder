//! Checks that a public listener keeps client addresses and request
//! parameters apart, as ADR-0025 decision 7 requires.
//!
//! [`CapturingServerRuntime`] runs a listener on a runtime whose worker and
//! blocking threads all feed one [`LogCapture`] and one Prometheus recorder,
//! while the client runs on the test's own runtime and is not captured. A
//! client connects through [`ClientOrigin`]: as a direct TCP peer, behind a
//! PROXY preface, or behind a trusted proxy's [`PROXY_CLIENT_ADDRESS_HEADER`].
//! After the calls, the `check_*` methods fail when a captured event, span, or
//! metric label names the client or, where the rule forbids it, a request
//! parameter.

use std::{
    cell::RefCell,
    collections::BTreeSet,
    env,
    net::SocketAddr,
    process::Stdio,
    sync::Arc,
    task::{Context, Poll},
};

use eyre::{Result, bail, eyre};
use http::HeaderValue;
use hyper_util::rt::TokioIo;
use metrics::LocalRecorderGuard;
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle, PrometheusRecorder};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use parking_lot::Mutex;
use tokio::{io::AsyncWriteExt as _, net::TcpStream, process::Command, runtime::Runtime};
use tonic::{
    body::Body,
    transport::{Channel, Endpoint},
};
use tracing::{Level, subscriber::DefaultGuard};
use tracing_subscriber::{Layer, Registry, filter::filter_fn};

use crate::LogCapture;

/// The header a trusted HTTP proxy sets to name the client it forwards.
pub const PROXY_CLIENT_ADDRESS_HEADER: &str = "x-zinder-client-address";

/// The client address a PROXY preface names in these checks.
pub const PROXY_PREFACE_CLIENT: &str = "203.0.113.7:41234";

/// The client address a trusted proxy's header names in these checks.
pub const PROXY_HEADER_CLIENT: &str = "198.51.100.13:4567";

/// Marks a test process that [`run_with_trace_export`] started.
const TRACE_EXPORT_CHILD_ENV: &str = "ZINDER_TEST_TRACE_EXPORT_CHILD";

/// The collector the child process names. Configuring any collector turns on
/// trace export, and the child exports nothing, because its listener's spans
/// reach only the capture.
const UNREACHABLE_OTLP_ENDPOINT: &str = "http://127.0.0.1:9";

/// The target of the spans that Zinder exports as traces, which are the only
/// spans the production OpenTelemetry layer sees.
const TRACE_TARGET: &str = "zinder::trace";

/// The span a public listener opens for each wallet RPC while trace export is
/// on.
const WALLET_REQUEST_SPAN: &str = "wallet.request";

/// The span a public listener opens around an upstream node call within a
/// sampled `wallet.request` trace.
const NODE_RPC_SPAN: &str = "node.rpc";

/// The `event` field of the per-call log a public listener writes while
/// `observability.wallet_rpc_log_sampling_rate` is above 0.
const WALLET_RPC_COMPLETED_EVENT: &str = "wallet_rpc_completed";

thread_local! {
    static SERVER_THREAD_CAPTURE: RefCell<Option<(DefaultGuard, LocalRecorderGuard<'static>)>> =
        const { RefCell::new(None) };
}

/// A runtime for a listener under test, whose every thread is captured.
#[must_use = "the listener stops when the runtime is dropped"]
pub struct CapturingServerRuntime {
    runtime: Option<Runtime>,
    log: LogCapture,
    metrics: PrometheusHandle,
}

impl CapturingServerRuntime {
    /// Builds a multi-threaded runtime that records every tracing event,
    /// span, and metric of its threads.
    ///
    /// The threads also run an OpenTelemetry layer that samples every trace,
    /// as a sampling rate of 1 does in production, so the spans a sampled
    /// trace adds, such as `node.rpc`, reach the capture too. The layer
    /// exports nothing.
    ///
    /// # Errors
    ///
    /// Returns an error when the runtime cannot be built.
    pub fn start() -> Result<Self> {
        let log = LogCapture::unscoped_beside(sampling_trace_layer());
        // A thread's local recorder must outlive the thread, so each runtime
        // leaks one small recorder.
        let recorder: &'static PrometheusRecorder =
            Box::leak(Box::new(PrometheusBuilder::new().build_recorder()));
        let metrics = recorder.handle();
        let dispatch = log.dispatch();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .on_thread_start(move || {
                let tracing_guard = tracing::dispatcher::set_default(&dispatch);
                let metrics_guard = metrics::set_default_local_recorder(recorder);
                SERVER_THREAD_CAPTURE.with(|capture| {
                    *capture.borrow_mut() = Some((tracing_guard, metrics_guard));
                });
            })
            .on_thread_stop(|| {
                SERVER_THREAD_CAPTURE.with(|capture| capture.borrow_mut().take());
            })
            .build()?;
        Ok(Self {
            runtime: Some(runtime),
            log,
            metrics,
        })
    }

    /// The runtime to build and spawn the listener on.
    ///
    /// # Errors
    ///
    /// Never fails while `self` is alive.
    pub fn runtime(&self) -> Result<&Runtime> {
        self.runtime
            .as_ref()
            .ok_or_else(|| eyre!("the capturing runtime was shut down"))
    }

    /// Everything the listener's threads logged.
    #[must_use]
    pub const fn log(&self) -> &LogCapture {
        &self.log
    }

    /// The Prometheus text the listener's metrics render, as `/metrics`
    /// serves it.
    #[must_use]
    pub fn metrics_text(&self) -> String {
        self.metrics.render()
    }

    /// Fails when any captured event field or span field, at any level,
    /// contains one of `client_addresses`.
    ///
    /// # Errors
    ///
    /// Names the event or span and the address it carries.
    pub fn check_client_addresses(&self, client_addresses: &[String]) -> Result<()> {
        for (origin, fields) in self.captured_fields(Level::TRACE) {
            for (name, recorded) in fields {
                if let Some(address) = client_addresses
                    .iter()
                    .find(|address| recorded.contains(address.as_str()))
                {
                    bail!("{origin} field {name} = {recorded:?} names client address {address}");
                }
            }
        }
        Ok(())
    }

    /// Fails when an event or span at `info` or above has a field that
    /// carries one of `parameters`.
    ///
    /// # Errors
    ///
    /// Names the event or span and the parameter it carries.
    pub fn check_request_parameters_below_info(
        &self,
        parameters: &[RequestParameter],
    ) -> Result<()> {
        for (origin, fields) in self.captured_fields(Level::INFO) {
            for (name, recorded) in fields {
                if let Some(parameter) = parameters
                    .iter()
                    .find(|parameter| parameter.is_in(&recorded))
                {
                    bail!(
                        "{origin} field {name} = {recorded:?} carries request parameter {parameter:?}"
                    );
                }
            }
        }
        Ok(())
    }

    /// Fails when a metric label value names a client or carries a request
    /// parameter.
    ///
    /// # Errors
    ///
    /// Names the metric sample and the value it carries.
    pub fn check_metric_labels(
        &self,
        client_addresses: &[String],
        parameters: &[RequestParameter],
    ) -> Result<()> {
        let rendered = self.metrics_text();
        let mut label_count = 0_usize;
        for sample in rendered.lines().filter(|line| !line.starts_with('#')) {
            for label in label_values(sample) {
                label_count += 1;
                if client_addresses
                    .iter()
                    .any(|address| label.contains(address.as_str()))
                    || parameters.iter().any(|parameter| parameter.is_in(label))
                {
                    bail!("metric sample {sample:?} has label value {label:?}");
                }
            }
        }
        if label_count == 0 {
            bail!("the listener recorded no labelled metric:\n{rendered}");
        }
        Ok(())
    }

    /// Fails unless the listener opened a `wallet.request` span for each of
    /// `methods`, so the field checks cover those spans and not only others.
    ///
    /// # Errors
    ///
    /// Names the methods that have no `wallet.request` span.
    pub fn check_wallet_request_spans(&self, methods: &[&str]) -> Result<()> {
        let spans = self.log.spans();
        let traced: BTreeSet<&str> = spans
            .iter()
            .filter(|span| span.name == WALLET_REQUEST_SPAN)
            .filter_map(|span| span.field("rpc.method"))
            .collect();
        let missing: Vec<&str> = methods
            .iter()
            .copied()
            .filter(|method| !traced.contains(method))
            .collect();
        if !missing.is_empty() {
            bail!("no {WALLET_REQUEST_SPAN} span for {missing:?}; traced {traced:?}");
        }
        Ok(())
    }

    /// Fails unless the listener opened a `node.rpc` span, so the field
    /// checks cover the upstream node call of a sampled trace and not only
    /// the spans around it.
    ///
    /// # Errors
    ///
    /// Names the spans that were captured instead.
    pub fn check_node_rpc_span(&self) -> Result<()> {
        let spans = self.log.spans();
        if !spans.iter().any(|span| span.name == NODE_RPC_SPAN) {
            let names: BTreeSet<&str> = spans.iter().map(|span| span.name.as_str()).collect();
            bail!("no {NODE_RPC_SPAN} span was captured; captured {names:?}");
        }
        Ok(())
    }

    /// Fails unless the listener wrote a `wallet_rpc_completed` event, so the
    /// checks cover the per-call log that the child process turns on.
    ///
    /// # Errors
    ///
    /// Reports that no such event was captured.
    pub fn check_wallet_rpc_completed_event(&self) -> Result<()> {
        if !self
            .log
            .events()
            .iter()
            .any(|event| event.field("event") == Some(WALLET_RPC_COMPLETED_EVENT))
        {
            bail!("no {WALLET_RPC_COMPLETED_EVENT} event was captured");
        }
        Ok(())
    }

    /// Every captured event and span at `minimum` or above, as a description
    /// and each value recorded on its fields. A span field contributes every
    /// value it held, not only the last one.
    fn captured_fields(&self, minimum: Level) -> Vec<(String, Vec<(String, String)>)> {
        let events = self
            .log
            .events()
            .into_iter()
            .filter(|event| event.level <= minimum)
            .map(|event| {
                (
                    format!(
                        "{} event {:?} from {}",
                        event.level,
                        event.message(),
                        event.target
                    ),
                    event.fields.into_iter().collect(),
                )
            });
        let spans = self
            .log
            .spans()
            .into_iter()
            .filter(|span| span.level <= minimum)
            .map(|span| {
                (
                    format!("{} span {} from {}", span.level, span.name, span.target),
                    span.fields
                        .into_iter()
                        .flat_map(|(name, history)| {
                            history
                                .into_iter()
                                .map(move |recorded| (name.clone(), recorded))
                        })
                        .collect(),
                )
            });
        events.chain(spans).collect()
    }
}

/// An OpenTelemetry layer that sees the `zinder::trace` spans, as the
/// production layer does, and samples every trace without exporting it.
fn sampling_trace_layer() -> impl Layer<Registry> + Send + Sync + 'static {
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOn)
        .build();
    tracing_opentelemetry::layer()
        .with_tracer(provider.tracer("zinder-testkit"))
        .with_filter(filter_fn(|metadata| {
            metadata.is_span() && metadata.target() == TRACE_TARGET
        }))
}

impl Drop for CapturingServerRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            // The test can drop this handle inside another Tokio runtime.
            // Join outside it so listener tasks release their RocksDB readers
            // before the fixture or the test process tears down.
            std::thread::scope(|scope| {
                scope.spawn(move || drop(runtime));
            });
        }
    }
}

/// Whether this process is the child that [`run_with_trace_export`] started,
/// which runs the test body itself.
#[must_use]
pub fn is_trace_export_child() -> bool {
    env::var_os(TRACE_EXPORT_CHILD_ENV).is_some()
}

/// Runs the calling test again, alone, in a child process of this test
/// binary, with a collector configured so that the production tracing setup
/// turns on trace export, and with it the `wallet.request` span.
///
/// The child also logs a `wallet_rpc_completed` event for every call.
///
/// Trace export is a process-wide switch, so the child keeps it away from
/// every other test in the binary. `module_path` is the caller's
/// `module_path!()` and `test` its function name. The child must call
/// [`is_trace_export_child`], install the tracing subscriber, and run the
/// checks.
///
/// # Errors
///
/// Returns the child's output when it fails or when it ran no test.
pub async fn run_with_trace_export(module_path: &str, test: &str) -> Result<()> {
    let name = match module_path.split_once("::") {
        Some((_crate, module)) => format!("{module}::{test}"),
        None => test.to_owned(),
    };
    let output = Command::new(env::current_exe()?)
        .args(["--exact", name.as_str(), "--nocapture"])
        .env(TRACE_EXPORT_CHILD_ENV, "1")
        .env(
            "ZINDER_OBSERVABILITY__OTLP_ENDPOINT",
            UNREACHABLE_OTLP_ENDPOINT,
        )
        .env_remove("ZINDER_OBSERVABILITY__SAMPLING_RATE")
        .env("ZINDER_OBSERVABILITY__WALLET_RPC_LOG_SAMPLING_RATE", "1")
        .stdin(Stdio::null())
        .output()
        .await?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    if !output.status.success() || !stdout.contains("test result: ok. 1 passed") {
        bail!(
            "{name} with trace export on failed ({}):\n{stdout}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

/// The labels the Prometheus exporter adds itself, `quantile` and `le`.
///
/// The exporter fixes their values, so they cannot carry a request
/// parameter, and `quantile="0"` would otherwise match a requested height of
/// 0.
const EXPORTER_LABELS: [&str; 2] = ["quantile", "le"];

/// The values of the labels Zinder sets on one Prometheus sample line.
fn label_values(sample: &str) -> Vec<&str> {
    let Some(labels) = sample
        .split_once('{')
        .and_then(|(_, rest)| rest.rsplit_once('}'))
        .map(|(labels, _)| labels)
    else {
        return Vec::new();
    };
    labels
        .split("\",")
        .filter_map(|pair| pair.split_once("=\""))
        .filter(|(name, _)| !EXPORTER_LABELS.contains(name))
        .map(|(_, label)| label.trim_end_matches('"'))
        .collect()
}

/// A value a wallet's request carried.
#[derive(Clone, Debug)]
pub enum RequestParameter {
    /// A height or range bound, matched as a whole number token anywhere in a
    /// value, so `103`, `height=103`, `BlockHeight(103)`, and `103..107` all
    /// carry 103, while `1103`, `0x103`, and `1.103ms` do not.
    Height(u64),
    /// A transaction ID, address, or script, matched anywhere in a value.
    Text(String),
    /// Raw bytes, such as a transaction or script hash, matched anywhere in a
    /// value as lowercase hex or as the `Debug` form of the whole byte array,
    /// which is how `?request` prints a bytes field.
    Bytes(Vec<u8>),
}

impl RequestParameter {
    fn is_in(&self, recorded: &str) -> bool {
        match self {
            Self::Height(height) => {
                let height = height.to_string();
                number_tokens(recorded).any(|token| token == height)
            }
            Self::Text(text) => recorded.contains(text.as_str()),
            Self::Bytes(bytes) => {
                recorded.contains(&hex::encode(bytes)) || recorded.contains(&format!("{bytes:?}"))
            }
        }
    }
}

/// The tokens of `recorded` that are plain decimal integers.
///
/// A token is a maximal run of ASCII letters, digits, and `_`, where a `.`
/// between two digits also joins the run. So a height counts only where it
/// stands alone: `1103`, `0x103`, `ab103cd` in a hash, `1.103ms` in a
/// duration, `203.0.113.7` in an IP address, and `07.103Z` in a timestamp are
/// each one token that is not the plain integer 103, while `..` in a range
/// splits its bounds apart.
fn number_tokens(recorded: &str) -> impl Iterator<Item = &str> {
    let bytes = recorded.as_bytes();
    let is_digit_at = |index: Option<usize>| {
        index
            .and_then(|index| bytes.get(index))
            .is_some_and(u8::is_ascii_digit)
    };
    let joins = |index: usize, byte: u8| {
        byte.is_ascii_alphanumeric()
            || byte == b'_'
            || (byte == b'.'
                && is_digit_at(index.checked_sub(1))
                && is_digit_at(index.checked_add(1)))
    };
    let mut tokens = Vec::new();
    let mut begin = 0;
    // Step by character, so a split never falls inside a multi-byte one.
    for (index, character) in recorded.char_indices() {
        let joined = u8::try_from(character).is_ok_and(|byte| joins(index, byte));
        if !joined {
            tokens.push(&recorded[begin..index]);
            begin = index + character.len_utf8();
        }
    }
    tokens.push(&recorded[begin..]);
    tokens
        .into_iter()
        .filter(|token| !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_digit()))
}

/// The Regtest P2PKH address of `pubkey_hash`, as a wallet would send it.
#[must_use]
pub fn regtest_transparent_address(pubkey_hash: [u8; 20]) -> String {
    <zcash_address::ZcashAddress as zcash_address::ToAddress>::from_transparent_p2pkh(
        zcash_protocol::consensus::NetworkType::Regtest,
        pubkey_hash,
    )
    .encode()
}

/// How a test client reaches the listener.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientOrigin {
    /// A direct TCP connection, whose peer address is the client.
    Peer,
    /// A connection that opens with a PROXY v1 preface naming
    /// [`PROXY_PREFACE_CLIENT`], as a trusted TCP proxy sends.
    ProxyPreface,
    /// Requests that carry [`PROXY_CLIENT_ADDRESS_HEADER`] naming
    /// [`PROXY_HEADER_CLIENT`], as a trusted HTTP proxy sends.
    ProxyHeader,
}

/// A gRPC channel to the listener that reaches it as its [`ClientOrigin`]
/// says.
#[derive(Clone, Debug)]
pub struct OriginChannel {
    channel: Channel,
    origin: ClientOrigin,
    proxy_header: HeaderValue,
    peers: Arc<Mutex<Vec<SocketAddr>>>,
}

impl OriginChannel {
    /// Opens a new connection to `listener` as `origin`.
    ///
    /// # Errors
    ///
    /// Returns an error when the connection cannot be opened.
    pub async fn connect(listener: SocketAddr, origin: ClientOrigin) -> Result<Self> {
        let peers = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&peers);
        let connector = tower::service_fn(move |_: http::Uri| {
            let recorded = Arc::clone(&recorded);
            async move {
                let mut stream = TcpStream::connect(listener).await?;
                stream.set_nodelay(true)?;
                let peer = stream.local_addr()?;
                recorded.lock().push(peer);
                if origin == ClientOrigin::ProxyPreface {
                    let preface = format!(
                        "PROXY TCP4 203.0.113.7 {} 41234 {}\r\n",
                        listener.ip(),
                        listener.port()
                    );
                    stream.write_all(preface.as_bytes()).await?;
                }
                Ok::<_, std::io::Error>(TokioIo::new(stream))
            }
        });
        let channel = Endpoint::from_shared(format!("http://{listener}"))?
            .connect_with_connector(connector)
            .await?;
        Ok(Self {
            channel,
            origin,
            proxy_header: HeaderValue::from_static(PROXY_HEADER_CLIENT),
            peers,
        })
    }

    /// Every form of this client's address that the listener must never
    /// record: each TCP peer address and its IP, and the address a PROXY
    /// preface or header names.
    #[must_use]
    pub fn client_addresses(&self) -> Vec<String> {
        let mut addresses = Vec::new();
        for peer in self.peers.lock().iter() {
            addresses.push(peer.to_string());
            addresses.push(peer.ip().to_string());
        }
        let named = match self.origin {
            ClientOrigin::Peer => None,
            ClientOrigin::ProxyPreface => Some(PROXY_PREFACE_CLIENT),
            ClientOrigin::ProxyHeader => Some(PROXY_HEADER_CLIENT),
        };
        if let Some(named) = named {
            addresses.push(named.to_owned());
            if let Some((ip, _)) = named.rsplit_once(':') {
                addresses.push(ip.to_owned());
            }
        }
        addresses.sort();
        addresses.dedup();
        addresses
    }
}

impl tower::Service<http::Request<Body>> for OriginChannel {
    type Response = <Channel as tower::Service<http::Request<Body>>>::Response;
    type Error = <Channel as tower::Service<http::Request<Body>>>::Error;
    type Future = <Channel as tower::Service<http::Request<Body>>>::Future;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        tower::Service::<http::Request<Body>>::poll_ready(&mut self.channel, context)
    }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        if self.origin == ClientOrigin::ProxyHeader {
            request
                .headers_mut()
                .insert(PROXY_CLIENT_ADDRESS_HEADER, self.proxy_header.clone());
        }
        self.channel.call(request)
    }
}

#[cfg(test)]
mod tests {
    use super::{CapturingServerRuntime, RequestParameter, label_values};

    #[tokio::test]
    async fn dropping_the_capture_stops_listener_tasks_before_returning() -> eyre::Result<()> {
        let server = CapturingServerRuntime::start()?;
        let (started, running) = tokio::sync::oneshot::channel();
        let (reader, released) = tokio::sync::oneshot::channel::<()>();
        let listener = server.runtime()?.spawn(async move {
            let _reader = reader;
            std::future::pending::<()>().await;
        });
        let close = server.runtime()?.spawn_blocking(move || {
            let _ = started.send(());
            released.blocking_recv()
        });
        running.await?;
        drop(server);
        assert!(listener.is_finished());
        assert!(close.is_finished());
        Ok(())
    }

    #[test]
    fn label_values_reads_every_label_of_a_sample() {
        assert_eq!(
            label_values(r#"zinder_requests_total{surface="lightwalletd",method="GetBlock"} 3"#),
            ["lightwalletd", "GetBlock"]
        );
        assert_eq!(label_values("zinder_up 1"), Vec::<&str>::new());
        assert_eq!(
            label_values(r#"zinder_wait_seconds{outcome="ok",quantile="0"} 0.1"#),
            ["ok"]
        );
        assert_eq!(
            label_values(r#"zinder_wait_seconds_bucket{outcome="ok",le="0.005"} 1"#),
            ["ok"]
        );
    }

    #[test]
    fn a_height_matches_as_a_number_token_inside_a_value() {
        let height = RequestParameter::Height(103);
        for carries in [
            "103",
            "requested height=103",
            "BlockHeight(103)",
            "BlockRange { start: 103, end: 107 }",
            "103..107",
            "100..=103",
            "heights [103, 106]",
            "-103",
        ] {
            assert!(height.is_in(carries), "{carries:?} should carry 103");
        }
        for unrelated in [
            "1103",
            "1030",
            "height=1103",
            "0x103",
            "ab103cd",
            "elapsed 1.103ms",
            "0.103",
            "203.0.113.7:41234",
            "2026-12-02T10:31:07.103Z",
            "v1.103.0",
            "127.0.0.1:50103",
            "chunk_103",
        ] {
            assert!(
                !height.is_in(unrelated),
                "{unrelated:?} should not carry 103"
            );
        }
        assert!(RequestParameter::Text("ab".to_owned()).is_in("xaby"));
    }

    #[test]
    fn a_height_matches_beside_non_ascii_text() {
        let height = RequestParameter::Height(103);
        assert!(height.is_in("é height=103"));
        assert!(height.is_in("hauteur demandée: 103 ✓"));
        assert!(height.is_in("103é"));
        assert!(!height.is_in("é1103"));
        assert!(!height.is_in("ü1.103ms"));
    }

    #[test]
    fn bytes_match_as_hex_or_as_a_whole_debug_array() {
        let bytes = RequestParameter::Bytes(vec![0xc4; 6]);
        for carries in [
            "c4c4c4c4c4c4",
            "RawTransaction { data: [196, 196, 196, 196, 196, 196], height: 0 }",
            "ScriptHash([196, 196, 196, 196, 196, 196])",
        ] {
            assert!(bytes.is_in(carries), "{carries:?} should carry the bytes");
        }
        for unrelated in ["c4c4c4", "[196, 196, 196, 196]", "196"] {
            assert!(
                !bytes.is_in(unrelated),
                "{unrelated:?} should not carry the bytes"
            );
        }
    }
}
