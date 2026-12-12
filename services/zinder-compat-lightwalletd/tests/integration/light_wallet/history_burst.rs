//! A wallet startup burst of forwarded address-history streams at the
//! default lightwalletd configuration.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use eyre::{Result, eyre};
use serde_json::json;
use tokio::{net::TcpListener, sync::Barrier, task::JoinSet};
use tonic::{Status, transport::Channel};
use zinder_core::Network;
use zinder_proto::compat::lightwalletd::compact_tx_streamer_client::CompactTxStreamerClient;
use zinder_runtime::{
    ClientAddressSource, DEFAULT_GRPC_RECEIVE_TIMEOUT, DEFAULT_GRPC_SEND_STALL_TIMEOUT,
    GrpcReceiveLimits, public_grpc_server_with,
};
use zinder_testkit::{ChainFixture, RpcReply, method};
use zinder_wallet_query::{ForwardedReadConfig, ForwardedReadKind, ForwardedReadLimit};

use super::{
    Fixture, history_request, one_upgrade_per_height,
    utxo_burst::{ActiveRpcCounter, connect_channels},
};

const STARTING_WALLETS: usize = 512;
const HISTORY_CALLS_PER_WALLET: usize = 2;
const CONCURRENT_HISTORY_CALLS: usize = STARTING_WALLETS * HISTORY_CALLS_PER_WALLET;
const CLIENT_CHANNELS: usize = 32;
/// The forwarded-read wait the lightwalletd runtime applies by default.
const COMPAT_FORWARDED_READ_WAIT_MS: u64 = 8_000;
/// How long the simulated node takes to answer one history page, long enough
/// that the burst queues for history stream slots instead of draining as it
/// arrives.
const NODE_HISTORY_PAGE_DELAY: Duration = Duration::from_millis(10);

/// Builds a one-block fixture at the default lightwalletd forwarded-read
/// settings.
///
/// Its node answers every history page with no transactions after
/// [`NODE_HISTORY_PAGE_DELAY`], counting the pages it answers at once.
fn history_burst_fixture() -> Result<(Fixture, ForwardedReadLimit, Arc<ActiveRpcCounter>)> {
    let reads = ForwardedReadLimit::new(ForwardedReadConfig::resolve(
        None,
        Some(COMPAT_FORWARDED_READ_WAIT_MS),
        None,
        None,
    )?);
    let counter = Arc::new(ActiveRpcCounter::new());
    let pages = Arc::clone(&counter);
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let fixture = Fixture::with_reads(
        &chain,
        &one_upgrade_per_height()?,
        [method("getaddresstxids").reply_with(move |_| {
            let _in_flight = pages.enter();
            std::thread::sleep(NODE_HISTORY_PAGE_DELAY);
            RpcReply::result(json!([]))
        })],
        Duration::from_secs(10),
        reads.clone(),
    )?;
    Ok((fixture, reads, counter))
}

/// Starts every wallet at once, each opening two address-history streams
/// together, and returns the statuses of the calls the server refused.
async fn run_wallet_startup_burst(
    clients: &[CompactTxStreamerClient<Channel>],
) -> Result<Vec<Status>> {
    let barrier = Arc::new(Barrier::new(STARTING_WALLETS));
    let mut wallets = JoinSet::new();
    for wallet_index in 0..STARTING_WALLETS {
        let client = clients[wallet_index % clients.len()].clone();
        let start_gate = Arc::clone(&barrier);
        wallets.spawn(async move {
            start_gate.wait().await;
            let pair: [_; 2] =
                tokio::join!(drain_history(client.clone()), drain_history(client)).into();
            pair
        });
    }
    let mut refused = Vec::new();
    while let Some(joined) = wallets.join_next().await {
        refused.extend(joined?.into_iter().filter_map(Result::err));
    }
    Ok(refused)
}

async fn drain_history(mut client: CompactTxStreamerClient<Channel>) -> Result<usize, Status> {
    let request = history_request(1, 1).into_inner();
    let mut history = client.get_taddress_txids(request).await?.into_inner();
    let mut rows = 0;
    while history.message().await?.is_some() {
        rows += 1;
    }
    Ok(rows)
}

/// A burst of 512 wallets that each open two address-history streams at once
/// is served without a refusal.
///
/// The node never answers more history pages at once than the history share
/// of the node-call budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_512_wallet_history_startup_burst_is_served_without_refusals() -> Result<()> {
    let (fixture, reads, counter) = history_burst_fixture()?;
    let history_node_calls =
        usize::try_from(reads.max_concurrent(ForwardedReadKind::History).get())?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    // Every simulated wallet shares one loopback address, so widen the
    // per-address receive slots to the burst to test forwarded-read admission
    // rather than per-address throttling.
    let receive_slots =
        NonZeroUsize::new(CONCURRENT_HISTORY_CALLS).ok_or_else(|| eyre!("zero burst size"))?;
    let server = public_grpc_server_with(
        GrpcReceiveLimits::new(receive_slots, DEFAULT_GRPC_RECEIVE_TIMEOUT),
        DEFAULT_GRPC_SEND_STALL_TIMEOUT,
        ClientAddressSource::Connection,
    )
    .add_service(fixture.adapter.clone().into_server())
    .serve_with_incoming(listener);

    let check = async {
        let clients = connect_channels(&endpoint, CLIENT_CHANNELS).await?;
        let refused = run_wallet_startup_burst(&clients).await?;
        assert!(
            refused.is_empty(),
            "{} of {CONCURRENT_HISTORY_CALLS} history calls refused, first: {:?}",
            refused.len(),
            refused.first(),
        );
        assert_eq!(
            fixture.node.requests_for("getaddresstxids")?.len(),
            CONCURRENT_HISTORY_CALLS,
        );
        assert!(
            counter.peak() <= history_node_calls,
            "the node answered {} history pages at once, above the history share of {history_node_calls}",
            counter.peak(),
        );
        assert!(counter.peak() >= 2, "expected concurrent history pages");
        assert_eq!(counter.active(), 0);
        Ok::<(), eyre::Report>(())
    };

    tokio::select! {
        stopped = server => Err(eyre!("gRPC server stopped during the history burst: {stopped:?}")),
        outcome = tokio::time::timeout(Duration::from_secs(60), check) => outcome?,
    }
}
