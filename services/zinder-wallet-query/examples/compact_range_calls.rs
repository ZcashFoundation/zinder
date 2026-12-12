//! Compares one wide `CompactBlocksInRange` call with the 1,000-block calls
//! a client makes to a server without wide ranges, over the same settled
//! history.
//!
//! The example builds a Regtest fixture whose blocks carry note
//! commitments, settles all of it, serves it through the native gRPC adapter
//! on loopback, and alternates the two request shapes for several rounds.
//! Both shapes read the same blocks through the same settled-segment path,
//! so the difference is the cost of the extra calls. Loopback has almost no
//! round-trip time, so a WAN client saves more per avoided call.
//!
//! ```text
//! cargo run --release -p zinder-wallet-query --example compact_range_calls -- [blocks] [rounds]
//! ```
//!
//! It prints one JSON report. The numbers describe the host and fixture
//! that produced them.

#![allow(
    clippy::print_stdout,
    reason = "the example reports its measurement on stdout"
)]

use std::{
    hash::{DefaultHasher, Hasher as _},
    sync::Arc,
    time::{Duration, Instant},
};

use eyre::eyre;
use tokio::net::TcpListener;
use tokio_stream::{StreamExt as _, wrappers::TcpListenerStream};
use tonic::transport::Server;
use zinder_core::Network;
use zinder_proto::v1::wallet::{self, wallet_query_client::WalletQueryClient};
use zinder_testkit::{
    ChainFixture, IngestControlFixture, WalletServingStoreFixture,
    sample_regtest_upgrade_activations, with_note_commitments,
};
use zinder_wallet_query::{
    AdmittedIngestControl, DEFAULT_MAX_COMPACT_BLOCK_RANGE, RocksDbCanonicalReader,
    RocksDbWalletReader, WalletEndpointMetadata, WalletQueryGrpcAdapter, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair,
};

type Client = WalletQueryClient<tonic::transport::Channel>;

#[tokio::main]
async fn main() -> eyre::Result<()> {
    let mut args = std::env::args().skip(1);
    let block_count: u32 = args.next().map_or(Ok(20_000), |arg| arg.parse())?;
    let rounds: usize = args.next().map_or(Ok(5), |arg| arg.parse())?;

    let build_started = Instant::now();
    let served = ServedFixture::start(block_count).await?;
    let build_seconds = build_started.elapsed().as_secs_f64();
    let settled_tip = served.settled_tip;
    let mut client = WalletQueryClient::connect(served.endpoint.clone()).await?;

    // One unrecorded wide read warms the block cache for both shapes.
    let epoch = read_range(&mut client, 1, block_count, None, &mut Received::default()).await?;
    let mut wide = Vec::with_capacity(rounds);
    let mut bounded = Vec::with_capacity(rounds);
    let mut bounded_calls = 0_u32;
    let mut received_bytes = 0;
    for _ in 0..rounds {
        let started = Instant::now();
        let mut wide_received = Received::default();
        read_range(&mut client, 1, block_count, Some(epoch), &mut wide_received).await?;
        wide.push(started.elapsed());

        let started = Instant::now();
        let mut bounded_received = Received::default();
        bounded_calls =
            read_bounded(&mut client, block_count, epoch, &mut bounded_received).await?;
        bounded.push(started.elapsed());

        wide_received.expect_same(&bounded_received, block_count)?;
        received_bytes = wide_received.bytes;
    }

    let wide_seconds = median_seconds(&mut wide);
    let bounded_seconds = median_seconds(&mut bounded);
    let report = serde_json::json!({
        "fixture": {
            "network": "zcash-regtest",
            "blocks": block_count,
            "settled_tip_height": settled_tip,
            "note_commitments": true,
            "build_seconds": build_seconds,
        },
        "transport": "loopback gRPC, one client connection",
        "rounds": rounds,
        "encoded_block_bytes_per_shape": received_bytes,
        "same_blocks_and_bytes_in_both_shapes": true,
        "wide": {
            "calls": 1,
            "median_seconds": wide_seconds,
            "blocks_per_second": f64::from(block_count) / wide_seconds,
        },
        "bounded": {
            "calls": bounded_calls,
            "median_seconds": bounded_seconds,
            "blocks_per_second": f64::from(block_count) / bounded_seconds,
        },
        "bounded_overhead_per_extra_call_ms": (bounded_seconds - wide_seconds) * 1_000.0
            / f64::from(bounded_calls.saturating_sub(1).max(1)),
    });
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

/// A settled fixture served over loopback gRPC.
struct ServedFixture {
    endpoint: String,
    settled_tip: u32,
    _store: WalletServingStoreFixture,
    _ingest: IngestControlFixture,
}

impl ServedFixture {
    /// Builds `block_count` Regtest blocks with note commitments, settles
    /// them, and serves them through the native gRPC adapter.
    async fn start(block_count: u32) -> eyre::Result<Self> {
        let activations = sample_regtest_upgrade_activations();
        let chain = with_note_commitments(
            &ChainFixture::new(Network::ZcashRegtest).extend_blocks(block_count),
            &activations,
        )?;
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let settled_tip = pair.chain_epoch().settled_tip_height.value();
        let ingest = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
        let ingest_control =
            AdmittedIngestControl::connect(ingest.endpoint(), None, Network::ZcashRegtest).await?;
        let adapter = WalletQueryGrpcAdapter::new(
            WalletServingQuery::from_admitted_native_serving_pair(
                WalletServingPairSlot::new(pair),
                ingest_control,
            ),
            WalletEndpointMetadata::default(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        tokio::spawn(
            Server::builder()
                .add_service(adapter.into_server())
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        Ok(Self {
            endpoint,
            settled_tip,
            _store: store,
            _ingest: ingest,
        })
    }
}

/// The blocks one request shape received: their count, encoded bytes, and
/// an order-sensitive digest of those bytes.
#[derive(Default)]
struct Received {
    blocks: u32,
    bytes: usize,
    digest: DefaultHasher,
}

impl Received {
    fn record(&mut self, block: &wallet::CompactBlock) {
        let encoded = prost::Message::encode_to_vec(block);
        self.blocks += 1;
        self.bytes += encoded.len();
        self.digest.write(&encoded);
    }

    /// Fails unless both shapes received every requested block with the
    /// same encoded bytes in the same order.
    fn expect_same(&self, other: &Self, requested: u32) -> eyre::Result<()> {
        if self.blocks != requested || other.blocks != requested {
            return Err(eyre!(
                "received {} and {} of {requested} blocks",
                self.blocks,
                other.blocks
            ));
        }
        if self.bytes != other.bytes || self.digest.finish() != other.digest.finish() {
            return Err(eyre!(
                "the wide and bounded shapes returned different bytes"
            ));
        }
        Ok(())
    }
}

/// Streams heights `start` through `end` in one call into `received` and
/// returns the header epoch.
async fn read_range(
    client: &mut Client,
    start: u32,
    end: u32,
    at_epoch_id: Option<u64>,
    received: &mut Received,
) -> eyre::Result<u64> {
    let mut chunks = client
        .compact_blocks_in_range(wallet::CompactBlocksInRangeRequest {
            start_height: start,
            end_height: end,
            at_epoch_id,
            at_visible_tip: None,
            pool_types: Vec::new(),
        })
        .await?
        .into_inner();
    let mut epoch = None;
    while let Some(chunk) = chunks.next().await {
        match chunk?.body {
            Some(wallet::compact_blocks_in_range_chunk::Body::Header(view)) => {
                epoch = view.chain_epoch.map(|epoch| epoch.chain_epoch_id);
            }
            Some(wallet::compact_blocks_in_range_chunk::Body::Item(block)) => {
                received.record(&block);
            }
            None => return Err(eyre!("a chunk carried no body")),
        }
    }
    epoch.ok_or_else(|| eyre!("the range carried no header epoch"))
}

/// Reads heights 1 through `block_count` in calls of at most the bounded
/// width, pinned to `epoch`, into `received`, and returns the calls made.
async fn read_bounded(
    client: &mut Client,
    block_count: u32,
    epoch: u64,
    received: &mut Received,
) -> eyre::Result<u32> {
    let mut calls = 0;
    let mut start = 1;
    while start <= block_count {
        let end = start
            .saturating_add(DEFAULT_MAX_COMPACT_BLOCK_RANGE.get() - 1)
            .min(block_count);
        read_range(client, start, end, Some(epoch), received).await?;
        calls += 1;
        start = end + 1;
    }
    Ok(calls)
}

fn median_seconds(samples: &mut [Duration]) -> f64 {
    samples.sort_unstable();
    samples
        .get(samples.len() / 2)
        .map_or(0.0, Duration::as_secs_f64)
}
