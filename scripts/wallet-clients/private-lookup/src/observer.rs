//! The only wallet transports in this test. Count attempts before sending.
use anyhow::{Result, ensure};
use parking_lot::Mutex;
use reqwest::blocking::Client;
use serde::Serialize;
use std::{
    collections::BTreeMap,
    io::Read,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tonic::{
    GrpcMethod, Request, Status,
    service::{Interceptor, interceptor::InterceptedService},
    transport::{Channel, Endpoint},
};
use zakura_pir_client::transparent::{
    HttpExchange, HttpFailure, HttpMethod, HttpReply, HttpRequest, engine::StaticChain,
    txid_client::MIN_RECENT_FLOOR,
};
use zakura_pir_publisher::transparent::display::{
    DisplayIndexChunk, DisplayMapEntry, DisplayRecentMap,
};
use zinder_private_wallet_regtest::{FROZEN_ADDRESS, PIR_ADDRESS, dataset::Dataset};
use zinder_proto::compat::lightwalletd::compact_tx_streamer_client::CompactTxStreamerClient;

const RPC: &str = "http://127.0.0.1:9067";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    PirGet,
    HistoryQuery,
    DisplayQuery,
    ArchiveQuery,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ObservationSummary {
    pub attempts: usize,
    pub continuations: usize,
    pub request_body_bytes: BTreeMap<usize, usize>,
    pub response_statuses: BTreeMap<u16, usize>,
    pub unreachable: usize,
    pub response_body_bytes: BTreeMap<usize, usize>,
    pub truncated_reads: usize,
}

impl ObservationSummary {
    fn record_attempt(&mut self, request_body_len: usize) {
        self.attempts += 1;
        *self.request_body_bytes.entry(request_body_len).or_default() += 1;
    }

    fn record_response(&mut self, status: u16, bounded_body_len: usize, truncated: bool) {
        *self.response_statuses.entry(status).or_default() += 1;
        *self
            .response_body_bytes
            .entry(bounded_body_len)
            .or_default() += 1;
        if truncated {
            self.truncated_reads += 1;
        }
    }

    fn record_unreachable(&mut self) {
        self.unreachable += 1;
    }

    #[cfg(test)]
    fn record_continuation(&mut self) {
        self.continuations += 1;
    }
}

#[derive(Default, Serialize, Clone)]
pub struct Counts {
    pub grpc: BTreeMap<String, usize>,
    pub pir_get: usize,
    pub history_queries: usize,
    pub display_queries: usize,
    pub archive_queries: usize,
    pub refused: usize,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub observations: BTreeMap<Operation, ObservationSummary>,
}

#[derive(Clone, Default)]
pub struct Attempts(Arc<Mutex<Counts>>);

type ObservedClient = CompactTxStreamerClient<InterceptedService<Channel, RpcAudit>>;

impl Attempts {
    pub fn counts(&self) -> Counts {
        self.0.lock().clone()
    }

    #[cfg(test)]
    pub fn record_page_continuation(&self, operation: Operation) {
        self.0
            .lock()
            .observations
            .entry(operation)
            .or_default()
            .record_continuation();
    }

    pub async fn client(&self, control: bool) -> Result<ObservedClient> {
        let channel = Endpoint::from_static(RPC)
            .timeout(Duration::from_secs(30))
            .connect()
            .await?;
        Ok(CompactTxStreamerClient::with_interceptor(
            channel,
            RpcAudit {
                attempts: self.clone(),
                control,
            },
        ))
    }
}

pub struct RpcAudit {
    attempts: Attempts,
    control: bool,
}

impl Interceptor for RpcAudit {
    fn call(&mut self, req: Request<()>) -> Result<Request<()>, Status> {
        let method = req
            .extensions()
            .get::<GrpcMethod<'static>>()
            .map_or("unknown", |m| m.method());
        let mut counts = self.attempts.0.lock();
        *counts.grpc.entry(method.to_owned()).or_default() += 1;
        if !matches!(method, "GetLatestBlock" | "GetBlockRange")
            && !(self.control && method == "GetTransaction")
        {
            counts.refused += 1;
            return Err(Status::permission_denied("ordinary wallet lookup refused"));
        }
        Ok(req)
    }
}

pub fn http_client(dataset: Dataset, timeout: Duration) -> Result<Client> {
    let builder = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout);
    let builder = if dataset == Dataset::LiveTestnet {
        builder.unix_socket("/pir/lookup.sock")
    } else {
        builder
    };
    Ok(builder.build()?)
}

fn contains_marker(bytes: &[u8], marker: &[u8]) -> bool {
    let hex = marker.len() >= 40 && marker.iter().all(u8::is_ascii_hexdigit);
    bytes.windows(marker.len()).any(|window| {
        if hex {
            window.eq_ignore_ascii_case(marker)
        } else {
            window == marker
        }
    })
}

pub struct Exchange<'a> {
    client: Client,
    attempts: Attempts,
    markers: Vec<Vec<u8>>,
    chain: &'a StaticChain,
    dataset: Dataset,
    address: String,
    replaced: AtomicBool,
}

impl<'a> Exchange<'a> {
    pub fn new(
        attempts: Attempts,
        markers: Vec<Vec<u8>>,
        chain: &'a StaticChain,
        dataset: Dataset,
        frozen: bool,
    ) -> Result<Self> {
        let address = if frozen { FROZEN_ADDRESS } else { PIR_ADDRESS };
        Self::with_address(attempts, markers, chain, dataset, address.to_owned())
    }

    fn with_address(
        attempts: Attempts,
        markers: Vec<Vec<u8>>,
        chain: &'a StaticChain,
        dataset: Dataset,
        address: String,
    ) -> Result<Self> {
        ensure!(!markers.is_empty() && markers.iter().all(|m| m.len() >= 20));
        let client = http_client(dataset, Duration::from_secs(30))?;
        Ok(Self {
            client,
            attempts,
            markers,
            chain,
            dataset,
            address,
            replaced: AtomicBool::new(false),
        })
    }

    /// Whether a display map named a tip or branch other than the wallet's.
    pub fn replaced(&self) -> bool {
        self.replaced.load(Ordering::Relaxed)
    }

    fn permitted(&self, request: &HttpRequest) -> bool {
        request.path.starts_with("/transparent/v1/")
            && !request.path.contains(['?', '#'])
            && !request.path.contains("..")
            && !self.markers.iter().any(|marker| {
                [request.path.as_bytes(), request.body.as_slice()]
                    .iter()
                    .any(|bytes| contains_marker(bytes, marker))
            })
    }

    fn private_entry(&self, entry: &DisplayMapEntry) -> bool {
        entry.start_height >= self.dataset.first()
            && (!entry.sealed || entry.min_bucket_records >= MIN_RECENT_FLOOR)
    }

    fn anchored(&self, entry: &DisplayMapEntry) -> bool {
        self.chain.hashes.get(&(entry.start_height - 1)) == Some(&entry.parent_block_hash)
            && self.chain.hashes.get(&entry.end_height) == Some(&entry.terminal_block_hash)
    }

    fn accepts_entry(&self, entry: &DisplayMapEntry) -> bool {
        self.private_entry(entry) && self.anchored(entry)
    }

    fn accepts_display_map(&self, bytes: &[u8]) -> bool {
        let Ok(map) = serde_json::from_slice::<DisplayRecentMap>(bytes) else {
            return false;
        };
        let Some(entry) = map.recent.as_ref().filter(|entry| {
            self.dataset
                .accepts(&map.network, &map.genesis_hash, map.start_height)
                && map.seal.archive_target >= MIN_RECENT_FLOOR
                && map.check_shape().is_ok()
                && self.private_entry(entry)
        }) else {
            return false;
        };
        // Only a valid map for another tip records a replacement.
        let current = self.anchored(entry)
            && self
                .chain
                .hashes
                .last_key_value()
                .is_some_and(|(&h, _)| h == entry.end_height);
        if !current {
            self.replaced.store(true, Ordering::Relaxed);
        }
        current
    }
}

impl HttpExchange for Exchange<'_> {
    fn send(&self, r: &HttpRequest) -> Result<HttpReply, HttpFailure> {
        let permitted = self.permitted(r);
        let operation = match r.method {
            HttpMethod::Get => Operation::PirGet,
            HttpMethod::Post if r.path.starts_with("/transparent/v1/txid/archive/") => {
                Operation::ArchiveQuery
            }
            HttpMethod::Post if r.path.starts_with("/transparent/v1/txid/") => {
                Operation::DisplayQuery
            }
            HttpMethod::Post => Operation::HistoryQuery,
        };
        {
            let mut c = self.attempts.0.lock();
            match operation {
                Operation::PirGet => c.pir_get += 1,
                Operation::ArchiveQuery => {
                    c.display_queries += 1;
                    c.archive_queries += 1;
                }
                Operation::DisplayQuery => c.display_queries += 1,
                Operation::HistoryQuery => c.history_queries += 1,
            }
            c.observations
                .entry(operation)
                .or_default()
                .record_attempt(r.body.len());
            if !permitted {
                c.refused += 1;
                return Err(HttpFailure::Cancelled);
            }
        }
        let url = format!("http://{}{}", self.address, r.path);
        let req = match r.method {
            HttpMethod::Get => self.client.get(url),
            HttpMethod::Post => self
                .client
                .post(url)
                .header("content-type", "application/octet-stream")
                .body(r.body.clone()),
        };
        let res = match req.send() {
            Ok(res) => res,
            Err(_) => {
                self.attempts
                    .0
                    .lock()
                    .observations
                    .entry(operation)
                    .or_default()
                    .record_unreachable();
                return Err(HttpFailure::Unreachable);
            }
        };
        let header = |key: &str| res.headers().get(key)?.to_str().ok().map(str::to_string);
        let mut reply = HttpReply {
            status: res.status().as_u16(),
            retry_after: header("retry-after"),
            map_sha256: header("x-txid-map-sha256"),
            body: vec![],
        };
        let success = res.status().is_success();
        let bound = if success { r.limit } else { r.error_limit };
        let read_limit = bound.saturating_add(1);
        if res
            .take(read_limit as u64)
            .read_to_end(&mut reply.body)
            .is_err()
        {
            self.attempts
                .0
                .lock()
                .observations
                .entry(operation)
                .or_default()
                .record_unreachable();
            return Err(HttpFailure::Unreachable);
        }
        let truncated = reply.body.len() > bound;
        let bounded_body_len = reply.body.len().min(bound);
        if !success && truncated {
            reply.body.truncate(bound);
        }
        self.attempts
            .0
            .lock()
            .observations
            .entry(operation)
            .or_default()
            .record_response(reply.status, bounded_body_len, truncated);
        if success && truncated {
            return Err(HttpFailure::TooLarge);
        }
        if success && r.path == "/transparent/v1/txid/map" && !self.accepts_display_map(&reply.body)
        {
            return Err(HttpFailure::Cancelled);
        }
        if success && r.path.starts_with("/transparent/v1/txid/map/") {
            let chunk: DisplayIndexChunk =
                serde_json::from_slice(&reply.body).map_err(|_| HttpFailure::Cancelled)?;
            if !chunk
                .shards
                .iter()
                .all(|e| e.sealed && self.accepts_entry(e))
            {
                return Err(HttpFailure::Cancelled);
            }
        }
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refused_ordinary_lookup_is_visible_before_the_listener() {
        let attempts = Attempts::default();
        let mut audit = RpcAudit {
            attempts: attempts.clone(),
            control: false,
        };
        let mut request = Request::new(());
        request
            .extensions_mut()
            .insert(GrpcMethod::new("CompactTxStreamer", "GetTransaction"));
        assert!(audit.call(request).is_err());
        let counts = attempts.counts();
        assert_eq!(counts.grpc.get("GetTransaction"), Some(&1));
        assert_eq!(counts.refused, 1);
    }

    #[test]
    fn identifying_paths_and_bodies_are_rejected_before_http() -> Result<()> {
        let attempts = Attempts::default();
        let marker = vec![b'm'; 32];
        let txid = hex::encode(&marker);
        let chain = StaticChain::default();
        let exchange = Exchange::new(
            attempts.clone(),
            vec![marker.clone(), txid.as_bytes().to_vec()],
            &chain,
            Dataset::Regtest,
            false,
        )?;
        let mut request = HttpRequest {
            method: HttpMethod::Post,
            path: "/transparent/v1/txid/recent/".into(),
            template: String::new(),
            body: marker,
            limit: 32,
            error_limit: 0,
        };
        assert_eq!(exchange.send(&request), Err(HttpFailure::Cancelled));
        request.body = "6d6D".repeat(16).into_bytes();
        assert_eq!(exchange.send(&request), Err(HttpFailure::Cancelled));
        request.body.clear();
        request.path.push_str(&txid.to_uppercase());
        assert_eq!(exchange.send(&request), Err(HttpFailure::Cancelled));
        request.path = format!("/transparent/v1/txid/recent/{}", "m".repeat(32));
        assert_eq!(exchange.send(&request), Err(HttpFailure::Cancelled));
        assert_eq!(attempts.counts().refused, 4);
        Ok(())
    }

    fn spawn_scripted_http(
        replies: Vec<(u16, Vec<u8>)>,
    ) -> Result<(String, std::thread::JoinHandle<()>)> {
        use std::io::Write;
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?.to_string();
        let handle = std::thread::spawn(move || {
            for (status, body) in replies {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let reason = match status {
                    200 => "OK",
                    503 => "Service Unavailable",
                    _ => "Error",
                };
                let header = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\nX-Secret-Header: sensitive-header-token\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(header.as_bytes());
                let _ = stream.write_all(&body);
                let _ = stream.flush();
            }
        });
        Ok((addr, handle))
    }

    fn pir_post(path: &str, body: Vec<u8>, limit: usize, error_limit: usize) -> HttpRequest {
        HttpRequest {
            method: HttpMethod::Post,
            path: path.to_owned(),
            template: String::new(),
            body,
            limit,
            error_limit,
        }
    }

    #[test]
    fn private_lookup_observation_shape_equal_and_different_sizes() -> Result<()> {
        let chain = StaticChain::default();
        let marker = vec![b'z'; 32];

        // Equal sizes (e.g., synthetic hit vs miss with matched request/response lengths).
        let (addr_hit, h_hit) =
            spawn_scripted_http(vec![(200, vec![0xaa; 64]), (200, vec![0xbb; 64])])?;
        let hit_attempts = Attempts::default();
        let hit_exchange = Exchange::with_address(
            hit_attempts.clone(),
            vec![marker.clone()],
            &chain,
            Dataset::Regtest,
            addr_hit,
        )?;
        let req = pir_post("/transparent/v1/history/query", vec![0x11; 48], 128, 32);
        assert_eq!(hit_exchange.send(&req)?.body.len(), 64);
        assert_eq!(hit_exchange.send(&req)?.body.len(), 64);
        // Two HTTP exchanges do not auto-count a continuation unless a client page boundary occurs.
        assert_eq!(
            hit_attempts.counts().observations[&Operation::HistoryQuery].continuations,
            0
        );
        hit_attempts.record_page_continuation(Operation::HistoryQuery);
        let _ = h_hit.join();

        let (addr_miss, h_miss) =
            spawn_scripted_http(vec![(200, vec![0xcc; 64]), (200, vec![0xdd; 64])])?;
        let miss_attempts = Attempts::default();
        let miss_exchange = Exchange::with_address(
            miss_attempts.clone(),
            vec![marker.clone()],
            &chain,
            Dataset::Regtest,
            addr_miss,
        )?;
        assert_eq!(miss_exchange.send(&req)?.body.len(), 64);
        assert_eq!(miss_exchange.send(&req)?.body.len(), 64);
        miss_attempts.record_page_continuation(Operation::HistoryQuery);
        let _ = h_miss.join();

        let hit_summary = &hit_attempts.counts().observations[&Operation::HistoryQuery];
        let miss_summary = &miss_attempts.counts().observations[&Operation::HistoryQuery];
        assert_eq!(hit_summary, miss_summary);
        assert_eq!(hit_summary.attempts, 2);
        assert_eq!(hit_summary.continuations, 1);
        assert_eq!(hit_summary.request_body_bytes, BTreeMap::from([(48, 2)]));
        assert_eq!(hit_summary.response_statuses, BTreeMap::from([(200, 2)]));
        assert_eq!(hit_summary.response_body_bytes, BTreeMap::from([(64, 2)]));
        assert_eq!(hit_summary.truncated_reads, 0);
        assert_eq!(hit_summary.unreachable, 0);

        // Deliberately different sizes produce an observable difference in the aggregate.
        let (addr_diff, h_diff) = spawn_scripted_http(vec![(200, vec![0xee; 96])])?;
        let diff_attempts = Attempts::default();
        let diff_exchange = Exchange::with_address(
            diff_attempts.clone(),
            vec![marker],
            &chain,
            Dataset::Regtest,
            addr_diff,
        )?;
        let larger_req = pir_post("/transparent/v1/history/query", vec![0x22; 80], 128, 32);
        assert_eq!(diff_exchange.send(&larger_req)?.body.len(), 96);
        let _ = h_diff.join();

        let diff_summary = &diff_attempts.counts().observations[&Operation::HistoryQuery];
        assert_ne!(hit_summary, diff_summary);
        assert_eq!(diff_summary.request_body_bytes, BTreeMap::from([(80, 1)]));
        assert_eq!(diff_summary.response_body_bytes, BTreeMap::from([(96, 1)]));

        // Serialized aggregates exclude paths, headers, raw queries, identifiers, and payloads.
        let encoded = serde_json::to_string(&hit_attempts.counts())?;
        for forbidden in [
            "/transparent/v1/",
            "X-Secret-Header",
            "sensitive-header-token",
            "zzzzzzzzzzzzzzzzzzzz",
        ] {
            assert!(
                !encoded.contains(forbidden),
                "aggregate leaked forbidden detail {forbidden}: {encoded}"
            );
        }
        Ok(())
    }

    #[test]
    fn private_lookup_observation_shape_error_and_truncated_response() -> Result<()> {
        let chain = StaticChain::default();
        let marker = vec![b'q'; 32];
        let (addr, handle) = spawn_scripted_http(vec![
            (503, b"service temporarily unavailable".to_vec()),
            (200, vec![0x42; 100]),
            (503, b"oversized-error-body-that-must-be-truncated".to_vec()),
        ])?;
        let attempts = Attempts::default();
        let exchange = Exchange::with_address(
            attempts.clone(),
            vec![marker],
            &chain,
            Dataset::Regtest,
            addr,
        )?;

        // 1. Bounded HTTP error response (status 503, fits within error_limit = 64).
        let err_req = pir_post("/transparent/v1/txid/recent/query", vec![0x01; 24], 64, 64);
        let err_reply = exchange.send(&err_req)?;
        assert_eq!(err_reply.status, 503);
        assert_eq!(err_reply.body.len(), 31);

        // 2. Truncated 200 response exceeding limit = 32 -> Err(TooLarge) and flagged truncated.
        let trunc_req = pir_post("/transparent/v1/txid/recent/query", vec![0x02; 24], 32, 16);
        assert_eq!(exchange.send(&trunc_req), Err(HttpFailure::TooLarge));

        // 3. Truncated 503 error body exceeding error_limit = 16 -> bounded to 16 and flagged truncated.
        let trunc_err_req = pir_post("/transparent/v1/txid/recent/query", vec![0x03; 24], 64, 16);
        let trunc_err_reply = exchange.send(&trunc_err_req)?;
        assert_eq!(trunc_err_reply.status, 503);
        assert_eq!(trunc_err_reply.body.len(), 16);
        let _ = handle.join();

        let summary = &attempts.counts().observations[&Operation::DisplayQuery];
        assert_eq!(summary.attempts, 3);
        assert_eq!(summary.continuations, 0);
        assert_eq!(summary.request_body_bytes, BTreeMap::from([(24, 3)]));
        assert_eq!(
            summary.response_statuses,
            BTreeMap::from([(200, 1), (503, 2)])
        );
        assert_eq!(
            summary.response_body_bytes,
            BTreeMap::from([(16, 1), (31, 1), (32, 1)])
        );
        assert_eq!(summary.truncated_reads, 2);
        assert_eq!(summary.unreachable, 0);

        let encoded = serde_json::to_string(&attempts.counts())?;
        assert!(!encoded.contains("service temporarily unavailable"));
        assert!(!encoded.contains("oversized-error-body"));
        assert!(!encoded.contains("/transparent/v1/txid/recent/query"));
        Ok(())
    }
}
