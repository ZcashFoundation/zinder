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

#[derive(Default, Serialize, Clone)]
pub struct Counts {
    pub grpc: BTreeMap<String, usize>,
    pub pir_get: usize,
    pub history_queries: usize,
    pub display_queries: usize,
    pub archive_queries: usize,
    pub refused: usize,
}

#[derive(Clone, Default)]
pub struct Attempts(Arc<Mutex<Counts>>);

type ObservedClient = CompactTxStreamerClient<InterceptedService<Channel, RpcAudit>>;

impl Attempts {
    pub fn counts(&self) -> Counts {
        self.0.lock().clone()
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
    address: &'static str,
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
        ensure!(!markers.is_empty() && markers.iter().all(|m| m.len() >= 20));
        let client = http_client(dataset, Duration::from_secs(30))?;
        Ok(Self {
            client,
            attempts,
            markers,
            chain,
            dataset,
            address: if frozen { FROZEN_ADDRESS } else { PIR_ADDRESS },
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
        {
            let mut c = self.attempts.0.lock();
            match r.method {
                HttpMethod::Get => c.pir_get += 1,
                HttpMethod::Post if r.path.starts_with("/transparent/v1/txid/") => {
                    c.display_queries += 1;
                    if r.path.starts_with("/transparent/v1/txid/archive/") {
                        c.archive_queries += 1;
                    }
                }
                HttpMethod::Post => c.history_queries += 1,
            }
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
        let res = req.send().map_err(|_| HttpFailure::Unreachable)?;
        let header = |key: &str| res.headers().get(key)?.to_str().ok().map(str::to_string);
        let mut reply = HttpReply {
            status: res.status().as_u16(),
            retry_after: header("retry-after"),
            map_sha256: header("x-txid-map-sha256"),
            body: vec![],
        };
        let success = res.status().is_success();
        let limit = if success { r.limit + 1 } else { r.error_limit };
        res.take(limit as u64)
            .read_to_end(&mut reply.body)
            .map_err(|_| HttpFailure::Unreachable)?;
        if success && reply.body.len() > r.limit {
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
}
