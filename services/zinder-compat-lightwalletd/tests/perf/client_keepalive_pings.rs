//! Wallet clients that send HTTP/2 keepalive pings keep their `GetBlockRange`
//! streams on the lightwalletd listener.
//!
//! Each test runs a tonic client that pings as a shipped wallet does, every 15
//! seconds or every 30 seconds, against the production listener builder with
//! its default timeouts. A listener that refused those pings, by rate or by
//! any other policy, would answer with `GOAWAY` or leave the pings
//! unanswered, and the stream would end before its last block. The tests
//! fail a rate-based ping guard that refuses either cadence.
//!
//! The client uses small flow-control windows and pauses its reads, so the
//! stream sits quiet on the wire for longer than its ping interval, which is
//! when an HTTP/2 client sends a keepalive ping. Each pause lasts until the
//! server acknowledges a ping, and stays below the listener's 60-second send
//! stall timeout, so a stream that survives shows the pings were answered and
//! not that the stall timeout was not reached.
//!
//! Wallets that ping every 5 minutes, and pings faster than every consumer
//! cadence, are covered by the public listener tests in `zinder-runtime`,
//! which send a ping every 100 milliseconds.

use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use eyre::{Result, ensure, eyre};
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use tokio::net::{TcpListener, TcpStream};
use tonic::Streaming;
use tonic::transport::{Channel, Endpoint};
use zinder_compat_lightwalletd::LightwalletdGrpcAdapter;
use zinder_core::{
    BlockHeight, BlockId, CompactBlockArtifact, CompactChainMetadata, CompactSaplingSpend,
    CompactTransaction, CompactTransactionData, Network, TransactionId,
};
use zinder_proto::compat::lightwalletd::{
    BlockId as ProtoBlockId, BlockRange, CompactBlock,
    compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_runtime::{
    ClientAddressSource, DEFAULT_GRPC_RECEIVE_SLOTS, DEFAULT_GRPC_RECEIVE_TIMEOUT,
    DEFAULT_GRPC_SEND_STALL_TIMEOUT, GrpcReceiveLimits, WalletRpcMetricsLayer,
    public_grpc_server_with,
};
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    ServerFrameTally, TappedConnection, WalletServingStoreFixture,
    sample_regtest_upgrade_activations,
};
use zinder_wallet_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};

/// Blocks in the served range. At the spend count below they hold about 1.4
/// MiB, far more than the client's windows, so the server cannot send the
/// range while the client pauses.
const RANGE_BLOCKS: u32 = 80;
const SPENDS_PER_BLOCK: usize = 512;
/// The client's HTTP/2 flow-control window, for each stream and for the
/// connection.
const CLIENT_WINDOW_BYTES: u32 = 64 * 1024;
/// How long past its ping interval the client waits in each pause for an
/// acknowledged ping.
///
/// The longest wait, for the 30-second client, stays below the listener's
/// 60-second send stall timeout.
const ACK_WAIT_PAST_PING_INTERVAL: Duration = Duration::from_secs(20);
/// Blocks the client reads between its two pauses, enough to turn over the
/// windows so the server sends again before the second pause.
const BLOCKS_BETWEEN_PAUSES: usize = 20;

/// How a shipped wallet pings, from the consumer sources the listener
/// contract cites.
struct PingCadence {
    interval: Duration,
    timeout: Duration,
    while_idle: bool,
}

/// The HTTP/2 byte streams a client has opened, so a test can check that
/// its channel never reconnected.
type OpenedConnections = Arc<Mutex<Vec<ServerFrameTally>>>;

struct ServedRange {
    addr: SocketAddr,
    _store: WalletServingStoreFixture,
    _server: tokio::task::JoinHandle<Result<(), std::io::Error>>,
}

fn sapling_spend(seed: u8) -> CompactSaplingSpend {
    CompactSaplingSpend {
        nullifier: [seed; 32],
    }
}

/// A regtest chain whose blocks each carry [`SPENDS_PER_BLOCK`] spends.
fn chain_of_large_blocks() -> Result<ChainFixture> {
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(RANGE_BLOCKS);
    let metadata = CompactChainMetadata {
        sapling_commitment_tree_size: 0,
        orchard_commitment_tree_size: 0,
        ironwood_commitment_tree_size: 0,
    };
    for height_number in 2..=RANGE_BLOCKS {
        let height = BlockHeight::new(height_number);
        let block = chain
            .block_at(height)
            .ok_or_else(|| eyre!("missing fixture block at {height_number}"))?;
        let seed = height_number.to_le_bytes()[0];
        let mut transaction_bytes = [seed; 32];
        transaction_bytes[..4].copy_from_slice(&height_number.to_le_bytes());
        let transaction_id = TransactionId::from_bytes(transaction_bytes);
        let mut rows = FixtureTransactionRows::from_raw_transaction(
            transaction_id,
            height,
            block.hash,
            0,
            [seed],
        );
        rows.facts.public_facts.counts.sapling_spend_count = u32::try_from(SPENDS_PER_BLOCK)?;
        let compact = CompactBlockArtifact::new(
            BlockId::new(height, block.hash),
            block.parent_hash,
            block.block_time_seconds,
            vec![CompactTransaction {
                index: 0,
                transaction_id,
                data: CompactTransactionData {
                    sapling_spends: vec![sapling_spend(seed); SPENDS_PER_BLOCK],
                    ..CompactTransactionData::default()
                },
            }],
            metadata,
        )?;
        chain = chain
            .with_transaction_rows(rows)
            .with_compact_block_artifact(compact);
    }
    Ok(chain)
}

/// Serves [`RANGE_BLOCKS`] blocks on the listener a lightwalletd deployment
/// runs, with its default receive and send stall timeouts.
async fn serve_range() -> Result<ServedRange> {
    let chain = chain_of_large_blocks()?;
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(RANGE_BLOCKS)),
        &sample_regtest_upgrade_activations(),
    )?;
    let mut store = writer.into_serving_store_fixture()?;
    let (mut canonical, wallet) = store.take_readers()?;
    canonical.try_catch_up()?;
    let reader = Arc::new(RocksDbCanonicalReader::new(canonical)?);
    let pair = WalletServingReadPair::new(reader, Arc::new(RocksDbWalletReader::new(wallet)))?;
    let query =
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair)));

    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(
        public_grpc_server_with(
            GrpcReceiveLimits::new(DEFAULT_GRPC_RECEIVE_SLOTS, DEFAULT_GRPC_RECEIVE_TIMEOUT),
            DEFAULT_GRPC_SEND_STALL_TIMEOUT,
            ClientAddressSource::Connection,
        )
        .layer(WalletRpcMetricsLayer::Lightwalletd)
        .add_service(LightwalletdGrpcAdapter::new(query).into_server())
        .serve_with_incoming(listener),
    );
    Ok(ServedRange {
        addr,
        _store: store,
        _server: server,
    })
}

/// Connects a tonic client that pings as `cadence` says, through a tap that
/// tallies the frames the server sends.
async fn pinging_client(
    addr: SocketAddr,
    cadence: &PingCadence,
) -> Result<(CompactTxStreamerClient<Channel>, OpenedConnections)> {
    let opened = OpenedConnections::default();
    let recorded = Arc::clone(&opened);
    let connector = tower::service_fn(move |_uri: http::Uri| {
        let recorded = Arc::clone(&recorded);
        async move {
            let (tapped, tally) = TappedConnection::new(TcpStream::connect(addr).await?);
            recorded.lock().push(tally);
            Ok::<_, std::io::Error>(TokioIo::new(tapped))
        }
    });
    let channel = Endpoint::from_shared(format!("http://{addr}"))?
        .http2_keep_alive_interval(cadence.interval)
        .keep_alive_timeout(cadence.timeout)
        .keep_alive_while_idle(cadence.while_idle)
        .initial_stream_window_size(CLIENT_WINDOW_BYTES)
        .initial_connection_window_size(CLIENT_WINDOW_BYTES)
        .connect_with_connector(connector)
        .await?;
    Ok((CompactTxStreamerClient::new(channel), opened))
}

async fn read_blocks(
    stream: &mut Streaming<CompactBlock>,
    count: usize,
    heights: &mut Vec<u64>,
) -> Result<()> {
    for _ in 0..count {
        let block = stream
            .message()
            .await?
            .ok_or_else(|| eyre!("the stream ended after {} blocks", heights.len()))?;
        heights.push(block.height);
    }
    Ok(())
}

/// Holds the client quiet until the server acknowledges a client ping, which
/// a client sends after one ping interval without a frame from the server.
async fn stay_quiet_until_pinged(tally: &ServerFrameTally, interval: Duration) -> Result<()> {
    let acknowledged_before = tally.ping_acks();
    let deadline = interval + ACK_WAIT_PAST_PING_INTERVAL;
    let waiting_since = Instant::now();
    while tally.ping_acks() == acknowledged_before {
        ensure!(
            waiting_since.elapsed() < deadline,
            "the server acknowledged no client ping in {deadline:?} of quiet"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

/// Streams the whole range through a client that pings as `cadence` says.
///
/// The client reads one block, stays quiet until a ping is acknowledged, reads
/// more blocks, stays quiet until a second ping is acknowledged, and then
/// reads the rest.
async fn block_range_survives_pings(cadence: PingCadence) -> Result<()> {
    let served = serve_range().await?;
    let (mut client, opened) = pinging_client(served.addr, &cadence).await?;
    let tally = opened
        .lock()
        .first()
        .cloned()
        .ok_or_else(|| eyre!("the client never connected"))?;

    let started = Instant::now();
    let mut stream = client
        .get_block_range(BlockRange {
            start: Some(ProtoBlockId {
                height: 1,
                hash: Vec::new(),
            }),
            end: Some(ProtoBlockId {
                height: u64::from(RANGE_BLOCKS),
                hash: Vec::new(),
            }),
            pool_types: Vec::new(),
        })
        .await?
        .into_inner();
    let mut heights = Vec::new();
    read_blocks(&mut stream, 1, &mut heights).await?;
    stay_quiet_until_pinged(&tally, cadence.interval).await?;
    read_blocks(&mut stream, BLOCKS_BETWEEN_PAUSES, &mut heights).await?;
    stay_quiet_until_pinged(&tally, cadence.interval).await?;
    while let Some(block) = stream.message().await? {
        heights.push(block.height);
    }
    let lasted = started.elapsed();

    ensure!(
        lasted > 2 * cadence.interval,
        "the stream lasted {lasted:?}, not past two ping intervals of {:?}",
        cadence.interval
    );
    let expected_heights: Vec<u64> = (1..=u64::from(RANGE_BLOCKS)).collect();
    assert_eq!(heights, expected_heights);

    assert_eq!(
        opened.lock().len(),
        1,
        "the client reconnected, so the first connection was lost"
    );
    assert_eq!(tally.goaway_error_codes(), Vec::<u32>::new());
    // Each quiet period ended only when the server acknowledged a ping.
    assert!(tally.ping_acks() >= 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_range_survives_pings_every_15_seconds_with_keepalive_while_idle() -> Result<()> {
    block_range_survives_pings(PingCadence {
        interval: Duration::from_secs(15),
        timeout: Duration::from_secs(10),
        while_idle: true,
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_range_survives_pings_every_30_seconds_without_keepalive_while_idle() -> Result<()> {
    block_range_survives_pings(PingCadence {
        interval: Duration::from_secs(30),
        timeout: Duration::from_secs(20),
        while_idle: false,
    })
    .await
}
