//! One client connection routed to one reader never mixes two readers.
//!
//! Readers behind one hostname publish each block at different times. A
//! balancer that routes connections, not requests, sends every call of one
//! client connection to one reader, so the answers on that connection come
//! from one reader's publications: its tip never steps back without a reorg,
//! and calls answered between two of its publications agree with each other.
//! A block or a reorg that the reader publishes between two calls still moves
//! the later answer forward. A balancer that routes each request on its own
//! mixes two readers' answers.
//!
//! Each test serves wallet readers on their own listeners through the public
//! server stack, puts a connection-level balancer in front of them, and
//! drives one generated client per connection through it. A client that talks
//! to one reader directly stands for a request that a per-request balancer
//! sent to that reader.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use eyre::{ensure, eyre};
use futures_util::future::join_all;
use parking_lot::Mutex;
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::Instant,
};
use tonic::transport::Channel;
use zinder_compat_lightwalletd::LightwalletdGrpcAdapter;
use zinder_core::{
    BlockHeight, CommitmentTreeCheckpoint, Network, NetworkUpgradeActivation,
    NetworkUpgradeActivations, ShieldedProtocol,
    wire::{decode_internal_block_hash, encode_branch_id_hex, encode_rpc_block_hash_hex},
};
use zinder_proto::compat::lightwalletd::{
    self, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, commitment_tree_checkpoints,
    sample_regtest_upgrade_activations, with_note_commitments,
};

use super::{three_pool_regtest_activations, tip_wait::Generation};

type Wallet = CompactTxStreamerClient<Channel>;

/// The tip both readers serve before the first publication.
const FIRST_TIP: u32 = 8;
/// The tip both readers serve after the last publication.
const FINAL_TIP: u32 = 11;
/// Time between two rounds of tip calls on one connection.
const POLL_INTERVAL: Duration = Duration::from_millis(5);
/// How long a connection may poll for a tip, and the publisher may wait for
/// both connections to report one.
const POLL_DEADLINE: Duration = Duration::from_secs(10);
/// The NU7 activation height of the activation-block schedule.
const NU7_HEIGHT: u32 = 10;
/// Where the reorg replaces the chain.
const FORK_HEIGHT: u32 = 111;
/// The tree state a wallet pairs with the next block. Block 115 adds note
/// commitments to every pool, so each pool's sum is checked on real
/// commitments.
const TREE_STATE_HEIGHT: u32 = 114;

/// A wallet reader serving `CompactTxStreamer` on its own listener. The test
/// publishes its generations.
struct Reader {
    updater: zinder_wallet_query::WalletServingPairUpdater,
    address: SocketAddr,
    server: JoinHandle<()>,
}

impl Reader {
    async fn serve(first: &Generation) -> eyre::Result<Self> {
        let (slot, updater) = zinder_wallet_query::WalletServingPairSlot::with_updater(
            first.read_pair()?,
            zinder_wallet_query::EpochPinRetention::default(),
        );
        let adapter = LightwalletdGrpcAdapter::new(
            zinder_wallet_query::WalletServingQuery::from_serving_pair_slot(slot),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server =
            zinder_runtime::public_grpc_server(zinder_runtime::ClientAddressSource::Connection)
                .add_service(adapter.into_server())
                .serve_with_incoming_shutdown(listener, std::future::pending::<()>());
        let server = tokio::spawn(async move {
            let _served = server.await;
        });
        Ok(Self {
            updater,
            address,
            server,
        })
    }

    fn publish(&self, generation: &Generation) -> eyre::Result<()> {
        let _released = self.updater.publish(generation.read_pair()?)?;
        Ok(())
    }

    /// A connection to this reader alone, which is where a balancer that
    /// routes each request on its own can send any one request.
    async fn connect(&self) -> eyre::Result<Wallet> {
        Ok(Wallet::connect(format!("http://{}", self.address)).await?)
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// A connection-level (L4) balancer in front of readers.
///
/// It sends each TCP connection it accepts to the next reader in turn and
/// copies its bytes both ways, so every call a client makes on one connection
/// reaches the same reader.
struct ConnectionBalancer {
    address: SocketAddr,
    /// The reader each accepted connection went to, in accept order.
    routes: Arc<Mutex<Vec<usize>>>,
    accept: JoinHandle<()>,
}

impl ConnectionBalancer {
    async fn start(readers: &[&Reader]) -> eyre::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let backends = readers.iter().map(|reader| reader.address).collect();
        let routes = Arc::new(Mutex::new(Vec::new()));
        let accept = tokio::spawn(route_connections(listener, backends, Arc::clone(&routes)));
        Ok(Self {
            address,
            routes,
            accept,
        })
    }

    /// Opens one connection through the balancer. A generated client sends
    /// every call over the one HTTP/2 connection its channel holds.
    async fn connect(&self) -> eyre::Result<Wallet> {
        Ok(Wallet::connect(format!("http://{}", self.address)).await?)
    }

    fn routes(&self) -> Vec<usize> {
        self.routes.lock().clone()
    }
}

impl Drop for ConnectionBalancer {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

async fn route_connections(
    listener: TcpListener,
    backends: Vec<SocketAddr>,
    routes: Arc<Mutex<Vec<usize>>>,
) {
    while let Ok((mut client, _peer)) = listener.accept().await {
        let mut accepted = routes.lock();
        let index = accepted.len().checked_rem(backends.len());
        accepted.extend(index);
        drop(accepted);
        let Some(backend) = index.and_then(|index| backends.get(index).copied()) else {
            return;
        };
        tokio::spawn(async move {
            if let Ok(mut upstream) = TcpStream::connect(backend).await {
                let _copied = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            }
        });
    }
}

/// The heights one round of tip calls reports: `GetLatestBlock`, then
/// `GetLightdInfo`.
async fn tip_round(wallet: &mut Wallet) -> eyre::Result<[u64; 2]> {
    let latest = wallet
        .get_latest_block(lightwalletd::ChainSpec {})
        .await?
        .into_inner();
    let lightd_info = wallet
        .get_lightd_info(lightwalletd::Empty {})
        .await?
        .into_inner();
    Ok([latest.height, lightd_info.block_height])
}

/// Repeats tip rounds on `wallet` until both calls report `final_tip`, and
/// appends every height reported to `reported`, in order.
async fn poll_tips_until(
    wallet: &mut Wallet,
    final_tip: u64,
    reported: &Mutex<Vec<u64>>,
) -> eyre::Result<()> {
    let deadline = Instant::now() + POLL_DEADLINE;
    loop {
        let round = tip_round(wallet).await?;
        reported.lock().extend(round);
        if round == [final_tip; 2] {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "the tip did not reach {final_tip} within {POLL_DEADLINE:?}: {:?}",
            reported.lock()
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// Waits until the latest round on each connection reported the tip its
/// reader serves, in the order of `expected`.
async fn until_reported(reported: &[Mutex<Vec<u64>>; 2], expected: [u64; 2]) -> eyre::Result<()> {
    let deadline = Instant::now() + POLL_DEADLINE;
    while !reported
        .iter()
        .zip(expected)
        .all(|(heights, tip)| heights.lock().ends_with(&[tip, tip]))
    {
        ensure!(
            Instant::now() < deadline,
            "the connections did not report tips {expected:?} within {POLL_DEADLINE:?}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    Ok(())
}

/// Generations of one writer's chain, one for each tip from [`FIRST_TIP`]
/// through [`FINAL_TIP`].
struct LinearGenerations(Vec<Generation>);

impl LinearGenerations {
    fn new() -> eyre::Result<Self> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(FINAL_TIP);
        let mut writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).through(BlockHeight::new(FIRST_TIP)),
            &sample_regtest_upgrade_activations(),
        )?;
        let mut generations = vec![Generation::admit(&mut writer)?];
        for _ in FIRST_TIP..FINAL_TIP {
            writer.append_live_block(&chain)?;
            generations.push(Generation::admit(&mut writer)?);
        }
        Ok(Self(generations))
    }

    fn at(&self, tip: u32) -> eyre::Result<&Generation> {
        tip.checked_sub(FIRST_TIP)
            .and_then(|offset| self.0.get(usize::try_from(offset).ok()?))
            .ok_or_else(|| eyre!("no generation at tip {tip}"))
    }
}

#[tokio::test]
async fn a_connection_never_sees_its_tip_step_back_while_readers_publish_apart() -> eyre::Result<()>
{
    let generations = LinearGenerations::new()?;
    let first = generations.at(FIRST_TIP)?;
    let readers = [Reader::serve(first).await?, Reader::serve(first).await?];
    let balancer = ConnectionBalancer::start(&[&readers[0], &readers[1]]).await?;
    let mut wallets = [balancer.connect().await?, balancer.connect().await?];
    let reported = [Mutex::new(Vec::new()), Mutex::new(Vec::new())];
    for (wallet, heights) in wallets.iter_mut().zip(&reported) {
        let round = tip_round(wallet).await?;
        heights.lock().extend(round);
    }
    assert_eq!(balancer.routes(), [0, 1], "one connection per reader");

    // Every block reaches the two readers at different times, and the reader
    // that publishes first alternates, so each connection's reader trails
    // the other one for some blocks. Each publication waits until both
    // connections have reported the tips their readers then serve, so every
    // skewed state is observed while the connections keep polling.
    let schedule = [(0, 9), (1, 9), (1, 10), (0, 10), (0, 11), (1, 11)];
    let publications = async {
        let mut served = [u64::from(FIRST_TIP); 2];
        for (reader, tip) in schedule {
            let (Some(target), Some(served_tip)) = (readers.get(reader), served.get_mut(reader))
            else {
                return Err(eyre!("no reader {reader}"));
            };
            target.publish(generations.at(tip)?)?;
            *served_tip = u64::from(tip);
            until_reported(&reported, served).await?;
        }
        eyre::Ok(())
    };
    let polls = join_all(
        wallets
            .iter_mut()
            .zip(&reported)
            .map(|(wallet, heights)| poll_tips_until(wallet, u64::from(FINAL_TIP), heights)),
    );
    let (published, polled) = tokio::join!(publications, polls);
    published?;

    for (connection, (polled, heights)) in polled.into_iter().zip(reported).enumerate() {
        polled?;
        let mut heights = heights.into_inner();
        for pair in heights.windows(2) {
            if let [earlier, later] = pair {
                assert!(
                    earlier <= later,
                    "connection {connection} saw its tip step back from {earlier} to {later}: \
                     {heights:?}"
                );
            }
        }
        heights.dedup();
        assert_eq!(heights, [8, 9, 10, 11], "connection {connection}");
    }
    assert_eq!(balancer.routes(), [0, 1], "no connection was reopened");
    Ok(())
}

/// Regtest activations with NU6.3 at height 3 and NU7 at `nu7_height`.
fn nu7_schedule(nu7_height: u32) -> eyre::Result<NetworkUpgradeActivations> {
    let activations = sample_regtest_upgrade_activations()
        .activations()
        .iter()
        .map(|activation| NetworkUpgradeActivation {
            activation_height: match activation.name.as_str() {
                "NU6.3" => BlockHeight::new(3),
                "NU7" => BlockHeight::new(nu7_height),
                _ => activation.activation_height,
            },
            ..activation.clone()
        })
        .collect();
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        activations,
    )?)
}

/// The branch ID a wallet expects at `height`, as `GetLightdInfo` encodes it.
fn branch_at(activations: &NetworkUpgradeActivations, height: u64) -> eyre::Result<String> {
    let activation = activations
        .active_at(BlockHeight::new(u32::try_from(height)?))
        .ok_or_else(|| eyre!("no upgrade is active at {height}"))?;
    Ok(encode_branch_id_hex(activation.branch_id))
}

#[tokio::test]
async fn tip_calls_on_one_connection_report_the_branch_of_the_height_they_return()
-> eyre::Result<()> {
    let activations = nu7_schedule(NU7_HEIGHT)?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(NU7_HEIGHT);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(NU7_HEIGHT - 1)),
        &activations,
    )?;
    let before_activation = Generation::admit(&mut writer)?;
    writer.append_live_block(&chain)?;
    let at_activation = Generation::admit(&mut writer)?;
    let lagging = Reader::serve(&before_activation).await?;
    let leading = Reader::serve(&at_activation).await?;

    // A balancer that routes each request on its own sends `GetLightdInfo`
    // to the reader still below the activation block and `GetLatestBlock` to
    // the one that serves it. The branch the wallet expects at the returned
    // tip is not the branch `GetLightdInfo` reported.
    let lightd_info = lagging
        .connect()
        .await?
        .get_lightd_info(lightwalletd::Empty {})
        .await?
        .into_inner();
    let latest = leading
        .connect()
        .await?
        .get_latest_block(lightwalletd::ChainSpec {})
        .await?
        .into_inner();
    assert_eq!(latest.height, u64::from(NU7_HEIGHT));
    assert_ne!(
        lightd_info.consensus_branch_id,
        branch_at(&activations, latest.height)?,
        "per-request routing reports a branch for another height"
    );

    // On one connection the same sequence reaches one reader, before the
    // activation block and at it.
    let balancer = ConnectionBalancer::start(&[&lagging, &leading]).await?;
    let mut wallets = Vec::new();
    for expected_tip in [NU7_HEIGHT - 1, NU7_HEIGHT] {
        let mut wallet = balancer.connect().await?;
        assert_tip_calls_agree(&mut wallet, &activations, expected_tip).await?;
        wallets.push(wallet);
    }
    assert_eq!(balancer.routes(), [0, 1]);

    // The lagging reader then publishes the activation block, and its
    // connection crosses the activation with agreeing answers.
    lagging.publish(&at_activation)?;
    let [below_activation, _] = wallets.as_mut_slice() else {
        return Err(eyre!("expected two connections"));
    };
    assert_tip_calls_agree(below_activation, &activations, NU7_HEIGHT).await?;
    assert_eq!(balancer.routes(), [0, 1], "no connection was reopened");
    Ok(())
}

/// Sends `GetLightdInfo` and then `GetLatestBlock` on `wallet`, and checks
/// that both report `expected_tip` and that the branch ID is the one active
/// at that height.
async fn assert_tip_calls_agree(
    wallet: &mut Wallet,
    activations: &NetworkUpgradeActivations,
    expected_tip: u32,
) -> eyre::Result<()> {
    let lightd_info = wallet
        .get_lightd_info(lightwalletd::Empty {})
        .await?
        .into_inner();
    let latest = wallet
        .get_latest_block(lightwalletd::ChainSpec {})
        .await?
        .into_inner();
    assert_eq!(lightd_info.block_height, u64::from(expected_tip));
    assert_eq!(latest.height, lightd_info.block_height);
    assert_eq!(
        lightd_info.consensus_branch_id,
        branch_at(activations, latest.height)?,
        "branch at tip {expected_tip}"
    );
    Ok(())
}

fn block_id(height: u64) -> lightwalletd::BlockId {
    lightwalletd::BlockId {
        height,
        hash: Vec::new(),
    }
}

/// Sends `GetTreeState(height)` and `GetBlockRange(height + 1)` at once on
/// `wallet`'s connection, as a wallet does when it starts a scan range.
async fn tree_state_and_next_block(
    wallet: &Wallet,
    height: u32,
) -> eyre::Result<(lightwalletd::TreeState, lightwalletd::CompactBlock)> {
    let next = u64::from(height) + 1;
    let mut tree_states = wallet.clone();
    let mut ranges = wallet.clone();
    let (tree_state, range) = tokio::join!(
        tree_states.get_tree_state(block_id(u64::from(height))),
        ranges.get_block_range(lightwalletd::BlockRange {
            start: Some(block_id(next)),
            end: Some(block_id(next)),
            pool_types: Vec::new(),
        })
    );
    let mut range = range?.into_inner();
    let next_block = range
        .message()
        .await?
        .ok_or_else(|| eyre!("block {next} was not sent"))?;
    ensure!(
        range.message().await?.is_none(),
        "the range sent more than block {next}"
    );
    Ok((tree_state?.into_inner(), next_block))
}

/// Checks what a wallet checks when it pairs `GetTreeState(H)` with
/// `GetBlockRange(H + 1)`.
///
/// Block `H + 1` must follow the tree state's block, and in every pool the
/// tree state's frontier size plus the block's note commitments must equal
/// the tree size the block's chain metadata reports.
///
/// Each wire frontier must be byte-identical to the frontier in `expected`,
/// derived from genesis for the chain the answers must come from, so its
/// size is that frontier's size.
fn assert_tree_state_reaches_next_block(
    tree_state: &lightwalletd::TreeState,
    next_block: &lightwalletd::CompactBlock,
    expected: &CommitmentTreeCheckpoint,
) -> eyre::Result<()> {
    assert_eq!(next_block.height, tree_state.height + 1);
    assert_eq!(
        tree_state.hash,
        encode_rpc_block_hash_hex(decode_internal_block_hash(&next_block.prev_hash)?),
        "block {} does not follow the tree state's block",
        next_block.height
    );
    let metadata = next_block
        .chain_metadata
        .as_ref()
        .ok_or_else(|| eyre!("block {} has no chain metadata", next_block.height))?;
    let commitments = |count: fn(&lightwalletd::CompactTx) -> usize| -> usize {
        next_block.vtx.iter().map(count).sum()
    };
    let pools = [
        (
            ShieldedProtocol::Sapling,
            &tree_state.sapling_tree,
            commitments(|transaction| transaction.outputs.len()),
            metadata.sapling_commitment_tree_size,
        ),
        (
            ShieldedProtocol::Orchard,
            &tree_state.orchard_tree,
            commitments(|transaction| transaction.actions.len()),
            metadata.orchard_commitment_tree_size,
        ),
        (
            ShieldedProtocol::Ironwood,
            &tree_state.ironwood_tree,
            commitments(|transaction| transaction.ironwood_actions.len()),
            metadata.ironwood_commitment_tree_size,
        ),
    ];
    for (protocol, wire_frontier, added, next_tree_size) in pools {
        let frontier = expected.frontiers.get(protocol).ok_or_else(|| {
            eyre!(
                "no {protocol:?} frontier at height {}",
                expected.block_id.height.value()
            )
        })?;
        assert_eq!(
            *wire_frontier,
            hex::encode(frontier.final_state_bytes()),
            "{protocol:?} frontier at height {}",
            tree_state.height
        );
        assert!(
            added > 0,
            "block {} adds no {protocol:?} commitments",
            next_block.height
        );
        assert_eq!(
            u64::from(frontier.tree_size()) + u64::try_from(added)?,
            u64::from(next_tree_size),
            "{protocol:?} tree size after block {}",
            next_block.height
        );
    }
    Ok(())
}

fn checkpoint_at(
    chain: &ChainFixture,
    activations: &NetworkUpgradeActivations,
    height: u32,
) -> eyre::Result<CommitmentTreeCheckpoint> {
    commitment_tree_checkpoints(chain, activations, &[BlockHeight::new(height)])?
        .pop()
        .ok_or_else(|| eyre!("no checkpoint at height {height}"))
}

#[tokio::test]
async fn tree_state_and_next_block_agree_on_one_connection_across_a_reorg() -> eyre::Result<()> {
    let activations = three_pool_regtest_activations()?;
    let base = ChainFixture::new(Network::ZcashRegtest).extend_blocks(126);
    let chain = with_note_commitments(&base, &activations)?;
    let fork = with_note_commitments(
        &base
            .fork_at(BlockHeight::new(FORK_HEIGHT))?
            .extend_blocks(17),
        &activations,
    )?;
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(105)),
        &activations,
    )?;
    let before_reorg = Generation::admit(&mut writer)?;
    writer.replace_live_blocks(&fork, BlockHeight::new(FORK_HEIGHT))?;
    let after_reorg = Generation::admit(&mut writer)?;
    let reorging = Reader::serve(&before_reorg).await?;
    let behind = Reader::serve(&before_reorg).await?;
    let balancer = ConnectionBalancer::start(&[&reorging, &behind]).await?;
    let wallet = balancer.connect().await?;

    let (tree_state, next_block) = tree_state_and_next_block(&wallet, TREE_STATE_HEIGHT).await?;
    assert_tree_state_reaches_next_block(
        &tree_state,
        &next_block,
        &checkpoint_at(&chain, &activations, TREE_STATE_HEIGHT)?,
    )?;

    reorging.publish(&after_reorg)?;
    let (reorged_tree_state, reorged_next_block) =
        tree_state_and_next_block(&wallet, TREE_STATE_HEIGHT).await?;
    assert_ne!(
        reorged_tree_state.hash, tree_state.hash,
        "the reorg replaced block {TREE_STATE_HEIGHT}"
    );
    assert_tree_state_reaches_next_block(
        &reorged_tree_state,
        &reorged_next_block,
        &checkpoint_at(&fork, &activations, TREE_STATE_HEIGHT)?,
    )?;
    assert_eq!(balancer.routes(), [0], "both reads used one connection");

    // A balancer that routes each request on its own can pair the reorged
    // tree state with the next block of a reader that has not published the
    // reorg yet, which follows a block the reorg displaced.
    let (_, displaced_next_block) =
        tree_state_and_next_block(&behind.connect().await?, TREE_STATE_HEIGHT).await?;
    assert_ne!(
        reorged_tree_state.hash,
        encode_rpc_block_hash_hex(decode_internal_block_hash(&displaced_next_block.prev_hash)?),
        "per-request routing pairs answers from two chains"
    );
    Ok(())
}
