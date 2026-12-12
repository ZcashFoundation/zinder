//! The listener driven as an Oblivious HTTP gateway's upstream client drives it.
//!
//! The client speaks cleartext HTTP/2 with prior knowledge and asks for
//! `identity` encoding. It forwards the wallet's `grpc-timeout` and adds the
//! gateway's own request headers, and the listener admits it as a trusted
//! aggregator.

use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use eyre::{OptionExt as _, Result, bail, ensure, eyre};
use http::{HeaderMap, Request, StatusCode, header};
use http_body_util::{BodyExt as _, Full};
use hyper::body::Incoming;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioIo},
};
use prost::{
    Message,
    bytes::{Buf as _, Bytes, BytesMut},
};
use tokio::{net::TcpListener, sync::watch};
use zinder_core::{
    BlockHeight, ChainEpoch, ChainEpochId, ChainTipMetadata, CompactTransactionData, MempoolEntry,
    MempoolObservation, Network, RawTransactionBytes, TransactionId, UnixTimestampMillis,
};
use zinder_proto::compat::lightwalletd;
use zinder_runtime::{
    ClientAddressSource, CorsOrigins, GrpcProxyProtocol, GrpcRangeAdmission, RangeAdmissionPolicy,
    Readiness, ReadinessState, RuntimeService, SupervisedRuntime,
};
use zinder_store::{CURRENT_ARTIFACT_SCHEMA_VERSION, MempoolEventEnvelope};
use zinder_testkit::{ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations};
use zinder_wallet_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};

use super::{BrowserListener, SERVICE_NAME, serve_listener};
use crate::{
    LightwalletdGrpcAdapter, MempoolEventEnvelopeStream, MempoolSnapshotPage, MempoolSurface,
    MempoolSurfaceError, MempoolTransactionLookup, TipChangeWatcher, TipChangeWatcherError,
};

const TIP: u32 = 120;
const TREE_STATE_HEIGHT: u32 = 110;
const MEMPOOL_TRANSACTION: &[u8] = b"pending transaction crossing a mined block";
const CALL_LIMIT: Duration = Duration::from_secs(10);
const TREE_STATE_PAYLOAD: &[u8] = br#"{"sapling":{"commitments":{"finalState":"00"}},"orchard":{"commitments":{"finalState":"00"}},"ironwood":{"commitments":{"finalState":"00"}}}"#;

/// The headers `zodl-ohttp` sends upstream on every call, after the
/// wallet's `grpc-timeout`.
const GATEWAY_HEADERS: [(&str, &str); 7] = [
    ("content-type", "application/grpc"),
    ("te", "trailers"),
    ("grpc-accept-encoding", "identity"),
    ("grpc-timeout", "10S"),
    ("user-agent", "ohttp-gateway/1.0"),
    ("x-request-id", "4f0c3c5e-9d2a-4d6e-8c51-0f1d7a1b2c3d"),
    ("grpc-request-id", "4f0c3c5e-9d2a-4d6e-8c51-0f1d7a1b2c3d"),
];

/// The block-range admission a gateway-fronted listener applies.
fn gateway_admission(trusted_aggregator_cidrs: &str) -> Result<RangeAdmissionPolicy> {
    let section: GrpcRangeAdmission = toml::from_str(&format!(
        "max_streams_per_client = 4\nclient_key = \"connection\"\n\
         trusted_aggregator_cidrs = \"{trusted_aggregator_cidrs}\""
    ))?;
    Ok(section.resolve("lightwalletd", ClientAddressSource::Connection, None)?)
}

struct GatewayFixture {
    address: SocketAddr,
    tip_changes: watch::Sender<u64>,
    _store: WalletServingStoreFixture,
}

impl GatewayFixture {
    /// Serves a wallet-serving adapter over a `TIP`-block chain through the
    /// production compatibility listener.
    async fn start(range_admission: RangeAdmissionPolicy) -> Result<Self> {
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .extend_blocks(TIP)
            .with_tree_state_checkpoint_payload_at(
                BlockHeight::new(TREE_STATE_HEIGHT),
                TREE_STATE_PAYLOAD.to_vec(),
            );
        let activations = sample_regtest_upgrade_activations();
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
            Arc::new(WalletServingReadPair::new(
                Arc::new(RocksDbCanonicalReader::new(canonical)?),
                Arc::new(RocksDbWalletReader::new(wallet)),
            )?),
        ));
        let (tip_changes, observed_tips) = watch::channel(0);
        let adapter = LightwalletdGrpcAdapter::new(query)
            .with_mempool_surface(Arc::new(PendingMempool::new()?))
            .with_tip_change_watcher(Arc::new(MinedBlocks(observed_tips)));
        let runtime = SupervisedRuntime::new(RuntimeService::Lightwalletd);
        let readiness = Readiness::new(ReadinessState::ready(Some(TIP)));
        let incoming = TcpListener::bind("127.0.0.1:0").await?;
        let address = incoming.local_addr()?;
        let listener = BrowserListener {
            grpc_web: false,
            cors_origins: &CorsOrigins::default(),
            client_address: ClientAddressSource::Connection,
            proxy_protocol: GrpcProxyProtocol::default(),
            tls: None,
            range_admission,
            public_status: None,
            reflection: true,
        };
        tokio::spawn(serve_listener(
            &runtime,
            adapter.into_server(),
            incoming,
            &listener,
            &readiness,
        )?);
        Ok(Self {
            address,
            tip_changes,
            _store: store,
        })
    }

    /// Reports a newly mined block to open mempool streams.
    fn mine_block(&self) {
        self.tip_changes.send_modify(|tip| *tip += 1);
    }

    fn request(&self, method: &str, message: &impl Message) -> Result<Request<Full<Bytes>>> {
        let mut request = Request::post(format!("http://{}/{SERVICE_NAME}/{method}", self.address));
        for (name, value) in GATEWAY_HEADERS {
            request = request.header(name, value);
        }
        Ok(request.body(Full::new(grpc_frame(message)?))?)
    }
}

fn grpc_frame(message: &impl Message) -> Result<Bytes> {
    let mut frame = vec![0];
    frame.extend_from_slice(&u32::try_from(message.encoded_len())?.to_be_bytes());
    message.encode(&mut frame)?;
    Ok(Bytes::from(frame))
}

/// The upstream client `zodl-ohttp` builds: `hyper` over a plain
/// `HttpConnector`, speaking HTTP/2 only.
fn gateway_client() -> Client<HttpConnector, Full<Bytes>> {
    let mut connector = HttpConnector::new();
    connector.set_nodelay(true);
    Client::builder(TokioExecutor::new())
        .http2_only(true)
        .build(connector)
}

/// A gRPC response read as the gateway reads it.
struct GatewayCall {
    headers: HeaderMap,
    body: Incoming,
    buffered: BytesMut,
    trailers: Option<HeaderMap>,
}

impl GatewayCall {
    async fn send(
        client: &Client<HttpConnector, Full<Bytes>>,
        request: Request<Full<Bytes>>,
    ) -> Result<Self> {
        let response = tokio::time::timeout(CALL_LIMIT, client.request(request)).await??;
        ensure!(response.status() == StatusCode::OK, "{response:?}");
        let (parts, body) = response.into_parts();
        ensure!(
            parts
                .headers
                .get(header::CONTENT_TYPE)
                .map(http::HeaderValue::as_bytes)
                == Some(b"application/grpc"),
            "{:?}",
            parts.headers
        );
        ensure!(
            parts
                .headers
                .get("grpc-encoding")
                .is_none_or(|encoding| encoding == "identity"),
            "the response names a compression encoding: {:?}",
            parts.headers
        );
        ensure!(
            !parts.headers.contains_key("grpc-status"),
            "the status arrived in the response headers, not the trailers: {:?}",
            parts.headers
        );
        Ok(Self {
            headers: parts.headers,
            body,
            buffered: BytesMut::new(),
            trailers: None,
        })
    }

    /// The next message, after checking that its frame is uncompressed, or
    /// `None` once the trailers arrive.
    async fn next_message<M: Message + Default>(&mut self) -> Result<Option<M>> {
        loop {
            if self.buffered.len() >= 5 {
                let length = usize::try_from(u32::from_be_bytes(self.buffered[1..5].try_into()?))?;
                if self.buffered.len() >= 5 + length {
                    ensure!(
                        self.buffered[0] == 0,
                        "a response frame set the compressed flag {}",
                        self.buffered[0]
                    );
                    self.buffered.advance(5);
                    let message = self.buffered.split_to(length);
                    return Ok(Some(M::decode(message.freeze())?));
                }
            }
            if self.trailers.is_some() {
                ensure!(self.buffered.is_empty(), "a frame ended before its message");
                return Ok(None);
            }
            let frame = tokio::time::timeout(CALL_LIMIT, self.body.frame())
                .await?
                .ok_or_eyre("the response ended without trailers")??;
            match frame.into_data() {
                Ok(data) => self.buffered.extend_from_slice(&data),
                Err(frame) => {
                    self.trailers = Some(
                        frame
                            .into_trailers()
                            .map_err(|_| eyre!("an unknown HTTP/2 frame"))?,
                    );
                }
            }
        }
    }

    /// Reads the remaining messages and checks that `grpc-status` 0 arrived
    /// in the trailers.
    async fn finish<M: Message + Default>(mut self) -> Result<Vec<M>> {
        let mut messages = Vec::new();
        while let Some(message) = self.next_message().await? {
            messages.push(message);
        }
        let trailers = self.trailers.ok_or_eyre("the response sent no trailers")?;
        ensure!(
            trailers.get("grpc-status").map(http::HeaderValue::as_bytes) == Some(b"0"),
            "trailers {trailers:?} after headers {:?}",
            self.headers
        );
        Ok(messages)
    }
}

async fn unary<M: Message + Default>(
    client: &Client<HttpConnector, Full<Bytes>>,
    request: Request<Full<Bytes>>,
) -> Result<M> {
    let mut messages = GatewayCall::send(client, request).await?.finish().await?;
    ensure!(messages.len() == 1, "{} messages", messages.len());
    messages.pop().ok_or_eyre("no message")
}

fn block_id(height: u32) -> lightwalletd::BlockId {
    lightwalletd::BlockId {
        height: u64::from(height),
        hash: Vec::new(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gateway_reads_identity_frames_with_trailing_status_from_every_wallet_method()
-> Result<()> {
    let fixture = GatewayFixture::start(gateway_admission("127.0.0.0/8")?).await?;
    let client = gateway_client();

    let info: lightwalletd::LightdInfo = unary(
        &client,
        fixture.request("GetLightdInfo", &lightwalletd::Empty {})?,
    )
    .await?;
    assert_eq!(info.block_height, u64::from(TIP));

    let latest: lightwalletd::BlockId = unary(
        &client,
        fixture.request("GetLatestBlock", &lightwalletd::ChainSpec {})?,
    )
    .await?;
    assert_eq!(latest.height, u64::from(TIP));

    let blocks: Vec<lightwalletd::CompactBlock> = GatewayCall::send(
        &client,
        fixture.request(
            "GetBlockRange",
            &lightwalletd::BlockRange {
                start: Some(block_id(1)),
                end: Some(block_id(TREE_STATE_HEIGHT)),
                pool_types: Vec::new(),
            },
        )?,
    )
    .await?
    .finish()
    .await?;
    assert_eq!(
        blocks.iter().map(|block| block.height).collect::<Vec<_>>(),
        (1..=u64::from(TREE_STATE_HEIGHT)).collect::<Vec<_>>()
    );

    for pool in [
        lightwalletd::ShieldedProtocol::Sapling,
        lightwalletd::ShieldedProtocol::Orchard,
        lightwalletd::ShieldedProtocol::Ironwood,
    ] {
        let roots: Vec<lightwalletd::SubtreeRoot> = GatewayCall::send(
            &client,
            fixture.request(
                "GetSubtreeRoots",
                &lightwalletd::GetSubtreeRootsArg {
                    start_index: 0,
                    shielded_protocol: pool.into(),
                    max_entries: 0,
                },
            )?,
        )
        .await?
        .finish()
        .await?;
        assert!(roots.is_empty(), "{pool:?} has no completed subtree");
    }

    let tree_state: lightwalletd::TreeState = unary(
        &client,
        fixture.request("GetTreeState", &block_id(TREE_STATE_HEIGHT))?,
    )
    .await?;
    assert_eq!(tree_state.height, u64::from(TREE_STATE_HEIGHT));

    let mut mempool = GatewayCall::send(
        &client,
        fixture.request("GetMempoolStream", &lightwalletd::Empty {})?,
    )
    .await?;
    let pending: lightwalletd::RawTransaction = mempool
        .next_message()
        .await?
        .ok_or_eyre("the mempool stream ended before its snapshot")?;
    assert_eq!(pending.data, MEMPOOL_TRANSACTION);
    assert_eq!(pending.height, 0);
    fixture.mine_block();
    let after_the_block: Vec<lightwalletd::RawTransaction> = mempool.finish().await?;
    assert_eq!(after_the_block, []);
    Ok(())
}

/// Opens a `GetBlockRange` call on `sender` whose client grants too little
/// window for it to finish, and returns its response.
async fn open_range(
    sender: &mut hyper::client::conn::http2::SendRequest<Full<Bytes>>,
    fixture: &GatewayFixture,
) -> Result<http::Response<Incoming>> {
    let request = fixture.request(
        "GetBlockRange",
        &lightwalletd::BlockRange {
            start: Some(block_id(1)),
            end: Some(block_id(TIP)),
            pool_types: Vec::new(),
        },
    )?;
    Ok(tokio::time::timeout(CALL_LIMIT, sender.send_request(request)).await??)
}

/// One pooled gateway connection whose streams the client never reads.
async fn pooled_connection(
    fixture: &GatewayFixture,
) -> Result<hyper::client::conn::http2::SendRequest<Full<Bytes>>> {
    let stream = tokio::net::TcpStream::connect(fixture.address).await?;
    stream.set_nodelay(true)?;
    let io = TokioIo::new(stream);
    let (sender, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .initial_stream_window_size(64)
        .handshake(io)
        .await?;
    tokio::spawn(connection);
    Ok(sender)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trusted_gateway_opens_more_ranges_per_pooled_connection_than_a_client_may() -> Result<()>
{
    const POOLED_CONNECTIONS: usize = 4;
    const RANGES_PER_CONNECTION: usize = 6;

    let gateway = GatewayFixture::start(gateway_admission("127.0.0.0/8")?).await?;
    let mut connections = Vec::new();
    for _ in 0..POOLED_CONNECTIONS {
        connections.push(pooled_connection(&gateway).await?);
    }
    let started = Instant::now();
    let mut open = Vec::new();
    for _ in 0..RANGES_PER_CONNECTION {
        for connection in &mut connections {
            let response = open_range(connection, &gateway).await?;
            ensure!(
                !response.headers().contains_key("grpc-status"),
                "range {} was refused: {:?}",
                open.len() + 1,
                response.headers()
            );
            open.push(response);
        }
    }
    assert_eq!(open.len(), POOLED_CONNECTIONS * RANGES_PER_CONNECTION);
    assert!(started.elapsed() < CALL_LIMIT);

    let direct = GatewayFixture::start(gateway_admission("none")?).await?;
    let mut connection = pooled_connection(&direct).await?;
    let mut held = Vec::new();
    for _ in 0..4 {
        let response = open_range(&mut connection, &direct).await?;
        ensure!(
            !response.headers().contains_key("grpc-status"),
            "{:?}",
            response.headers()
        );
        held.push(response);
    }
    let refused = open_range(&mut connection, &direct).await?;
    let status = refused.headers().get("grpc-status");
    if status.map(http::HeaderValue::as_bytes) != Some(b"14") {
        bail!("the fifth range was not refused: {:?}", refused.headers());
    }
    assert!(refused.headers().contains_key("grpc-retry-pushback-ms"));
    assert_eq!(held.len(), 4);
    Ok(())
}

/// One pending transaction and no later mempool events.
pub(super) struct PendingMempool {
    entry: MempoolEntry,
}

impl PendingMempool {
    pub(super) fn new() -> Result<Self> {
        Ok(Self {
            entry: MempoolEntry::new(
                TransactionId::from_bytes([0x6d; 32]),
                None,
                RawTransactionBytes::new(MEMPOOL_TRANSACTION.to_vec()),
                CompactTransactionData::default(),
                MempoolObservation {
                    first_seen_unix_millis: UnixTimestampMillis::new(1_774_668_400_000),
                    first_seen_chain_epoch: ChainEpoch {
                        id: ChainEpochId::new(1),
                        network: Network::ZcashRegtest,
                        visible_tip_height: BlockHeight::new(TIP),
                        visible_tip_hash: zinder_core::BlockHash::from_bytes([0x71; 32]),
                        settled_tip_height: BlockHeight::new(TIP),
                        settled_tip_hash: zinder_core::BlockHash::from_bytes([0x71; 32]),
                        artifact_schema_version: CURRENT_ARTIFACT_SCHEMA_VERSION,
                        tip_metadata: ChainTipMetadata::empty(),
                        created_at: UnixTimestampMillis::new(1_774_668_400_000),
                    },
                },
            )?,
        })
    }
}

#[async_trait]
impl MempoolSurface for PendingMempool {
    async fn mempool_snapshot_page(
        &self,
        _max_entries: u32,
        from_cursor: Option<Vec<u8>>,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
        Ok(MempoolSnapshotPage {
            chain_epoch_id: ChainEpochId::new(0),
            events_resume_cursor: None,
            entries: if from_cursor.is_none() {
                vec![self.entry.clone()]
            } else {
                Vec::new()
            },
            next_cursor: None,
        })
    }

    async fn mempool_events(
        &self,
        _from_cursor: Option<zinder_store::StreamCursorTokenV1>,
    ) -> Result<MempoolEventEnvelopeStream, MempoolSurfaceError> {
        Ok(Box::pin(tokio_stream::pending::<
            Result<MempoolEventEnvelope, MempoolSurfaceError>,
        >()))
    }

    async fn mempool_transaction(
        &self,
        _transaction_id: TransactionId,
    ) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
        Ok(MempoolTransactionLookup::Absent {
            chain_epoch_id: ChainEpochId::new(0),
        })
    }
}

/// Tip changes, counted from zero, that the test reports as mined blocks.
pub(super) struct MinedBlocks(pub(super) watch::Receiver<u64>);

#[async_trait]
impl TipChangeWatcher for MinedBlocks {
    async fn await_tip_change_after(
        &self,
        chain_epoch_id: ChainEpochId,
    ) -> Result<(), TipChangeWatcherError> {
        let mut tips = self.0.clone();
        tips.wait_for(|tip| *tip > chain_epoch_id.value())
            .await
            .map(|_| ())
            .map_err(|_| TipChangeWatcherError::SignalClosed)
    }
}
