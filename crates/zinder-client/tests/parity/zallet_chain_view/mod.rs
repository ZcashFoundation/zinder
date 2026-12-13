//! Zallet `ChainView` conformance suite.
//!
//! Zallet's native backend reads the chain through `zinder-client` on a
//! pinned [`OwnedChainSnapshot`]: tip, fork-point locate, tree state, full
//! blocks, subtree roots, transactions, transparent reads, mempool, and
//! broadcast. Each module here drives one group of those call shapes through
//! the release wallet composition (`profile = "wallet"` with
//! `storage.full_blocks = true`) and asserts what Zallet depends on, so a
//! Zinder change that would break the backend fails this suite first.
//!
//! The deployment serves a Regtest chain that spans Ironwood activation. A
//! canonical writer publishes it, then replaces its top blocks with a longer
//! branch. Each fence is served by its own replica. [`EpochRouter`] sends
//! every call to one replica and can publish the replacement, which retires
//! the first epoch: no replica serves it any more, as after its retention
//! window ends. The router also injects a fixed round-trip delay.
//!
//! Zallet's own code is not run here; its certification and the client skew
//! job cover that.

use std::{
    convert::Infallible,
    future::Future,
    num::NonZeroU32,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use eyre::eyre;
use tokio::net::TcpListener;
use tonic::{
    body::Body as TonicBody,
    codegen::{Service, http},
    server::NamedService,
    transport::{Server, server::TcpIncoming},
};
use tower::ServiceExt as _;
use zinder_client::{
    BlockHash, BlockHeight, BlockId, Network, NetworkUpgradeActivations, OwnedChainSnapshot,
    RemoteChainIndex, RemoteOpenOptions, ShieldedProtocol, SubtreeRootIndex, TransactionId,
    TransparentLockHash, TransparentOutPoint, TransparentUnspentOutput,
};
use zinder_core::{
    CommitmentTreeFrontiers, CompactBlock, CompactChainMetadata, SUBTREE_LEAF_COUNT,
    SubtreeRootHash, TransparentSpendFact,
};
use zinder_query::{
    AdmittedIngestControl, NativeIndexGrpcAdapter, OrderedBroadcaster, RocksDbCanonicalReader,
    RocksDbWalletReader, WalletEndpointMetadata, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};
use zinder_store::{CanonicalBuildSubtreeRoot, RawBlobRetention};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureBlock, FixtureTransactionRows,
    IngestControlFixture, MockTransactionBroadcaster, WalletServingStoreFixture,
    completed_subtree_frontier, sample_regtest_upgrade_activations,
};

mod epoch_loss;
mod fork_point;
mod reads;

/// Blocks the replacement displaces, from [`ZalletChain::fork_height`]
/// through the first branch's tip.
const DISPLACED_BLOCK_COUNT: u32 = 20;
/// Blocks between the Ironwood activation block and the first displaced one.
const SETTLED_BLOCKS_AFTER_IRONWOOD: u32 = 7;
/// Root hash bytes of the completed subtree of each pool, in pool order.
const SUBTREE_ROOT_BYTES: [(ShieldedProtocol, u8); 3] = [
    (ShieldedProtocol::Sapling, 0x17),
    (ShieldedProtocol::Orchard, 0x18),
    (ShieldedProtocol::Ironwood, 0x19),
];
/// gRPC path of the read Zallet's fork-point locate sends per locator entry.
const BLOCK_ID_BY_SELECTOR_PATH: &str = "/zinder.v1.chain.ChainIndex/BlockIdBySelector";
const TRANSPARENT_SCRIPT_PUB_KEY: [u8; 4] = [0x51, 0x01, 0x02, 0x03];

/// Expected chain contents the suite checks the deployment against.
struct ZalletChain {
    activations: NetworkUpgradeActivations,
    /// Chain the wallet synced: served at the retired epoch.
    first_branch: ChainFixture,
    /// Chain after the reorg: served at the replacement epoch.
    replacement_branch: ChainFixture,
    /// Height at which the Ironwood subtrees of every pool complete.
    ironwood_height: BlockHeight,
    /// First height the replacement displaced.
    fork_height: BlockHeight,
    lock_hash: TransparentLockHash,
    /// Funds the address at height 2 with outputs 0 and 1.
    funding_transaction_id: TransactionId,
    funding_raw_transaction: Vec<u8>,
    /// Spends output 1 at height 3.
    spending_transaction_id: TransactionId,
    /// Coinbase of the first displaced block.
    displaced_coinbase_id: TransactionId,
}

impl ZalletChain {
    fn build() -> eyre::Result<Self> {
        let activations = sample_regtest_upgrade_activations();
        let ironwood_height = activations
            .activation_height_by_name(ShieldedProtocol::Ironwood.activation_upgrade_name())
            .ok_or_else(|| eyre!("regtest activations must activate Ironwood"))?;
        let fork_height =
            BlockHeight::new(ironwood_height.value() + SETTLED_BLOCKS_AFTER_IRONWOOD + 1);
        let tip_height = fork_height.value() + DISPLACED_BLOCK_COUNT - 1;
        let blocks = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::All)
            .extend_blocks(tip_height);
        let blocks = with_completed_subtrees(blocks, ironwood_height)?;
        let replacement_branch = with_completed_subtrees(
            blocks
                .fork_at(fork_height)?
                .extend_blocks(DISPLACED_BLOCK_COUNT + 1),
            ironwood_height,
        )?;
        let mut chain = Self {
            activations,
            first_branch: blocks,
            replacement_branch,
            ironwood_height,
            fork_height,
            lock_hash: TransparentLockHash::of_script_pub_key(&TRANSPARENT_SCRIPT_PUB_KEY),
            funding_transaction_id: TransactionId::from_bytes([0xa1; 32]),
            funding_raw_transaction: b"zallet-funding-transaction".to_vec(),
            spending_transaction_id: TransactionId::from_bytes([0xa2; 32]),
            displaced_coinbase_id: TransactionId::from_bytes([0xc0; 32]),
        };
        chain.first_branch = chain.with_wallet_activity(chain.first_branch.clone())?;
        Ok(chain)
    }

    /// Adds the address's funding and spend, and a coinbase to every block
    /// the replacement displaces, as the canonical writer requires.
    fn with_wallet_activity(&self, chain: ChainFixture) -> eyre::Result<ChainFixture> {
        let funding_block = block_at(&chain, 2)?;
        let spending_block = block_at(&chain, 3)?;
        let mut chain = chain
            .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                self.funding_transaction_id,
                funding_block.height,
                funding_block.hash,
                0,
                self.funding_raw_transaction.clone(),
            ))
            .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                self.spending_transaction_id,
                spending_block.height,
                spending_block.hash,
                0,
                b"zallet-spending-transaction".to_vec(),
            ))
            .with_transparent_spend_fact(TransparentSpendFact::new(
                self.spent_outpoint(),
                0,
                self.spending_transaction_id,
                0,
                spending_block.height,
                spending_block.hash,
                7_000,
                self.lock_hash,
                funding_block.height,
                funding_block.hash,
            ));
        for (outpoint, value_zat) in [
            (self.unspent_outpoint(), 5_000),
            (self.spent_outpoint(), 7_000),
        ] {
            chain = chain.with_address_output_index(TransparentUnspentOutput::new(
                TRANSPARENT_SCRIPT_PUB_KEY.to_vec(),
                outpoint,
                value_zat,
                funding_block.height,
                funding_block.hash,
            ));
        }
        for height in self.fork_height.value()..=self.first_tip()?.height.value() {
            let block = block_at(&chain, height)?;
            let coinbase_id = if height == self.fork_height.value() {
                self.displaced_coinbase_id
            } else {
                displaced_coinbase_id(height)
            };
            chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
                coinbase_id,
                block.height,
                block.hash,
                format!("zallet-displaced-coinbase-{height}").into_bytes(),
            ));
        }
        Ok(chain)
    }

    fn unspent_outpoint(&self) -> TransparentOutPoint {
        TransparentOutPoint::new(self.funding_transaction_id, 0)
    }

    fn spent_outpoint(&self) -> TransparentOutPoint {
        TransparentOutPoint::new(self.funding_transaction_id, 1)
    }

    fn first_tip(&self) -> eyre::Result<BlockId> {
        tip_of(&self.first_branch)
    }

    fn replacement_tip(&self) -> eyre::Result<BlockId> {
        tip_of(&self.replacement_branch)
    }

    /// Publishes the first branch, then replaces its displaced blocks, and
    /// returns a serving store at each fence.
    fn publish(&self) -> eyre::Result<[WalletServingStoreFixture; 2]> {
        // A completed subtree is declared, not accumulated, so replaying
        // compact blocks across the Ironwood block cannot rebuild its trees.
        // A checkpoint at every block lets the replacement start from its
        // parent's stored trees.
        let mut baseline = CanonicalBaseline::new(&self.first_branch)
            .with_settled_tip(BlockHeight::new(self.fork_height.value() - 1))
            .with_every_block_tree_state_checkpoints();
        for (protocol, root_byte) in SUBTREE_ROOT_BYTES {
            baseline = baseline.with_subtree_root(CanonicalBuildSubtreeRoot {
                protocol,
                subtree_index: SubtreeRootIndex::new(0),
                root_hash: SubtreeRootHash::from_bytes([root_byte; 32]),
                completing_block_height: self.ironwood_height,
            });
        }
        let mut writer = CanonicalWriterFixture::publish(&baseline, &self.activations)?;
        let retiring = writer.serving_store_fixture()?;
        writer.replace_live_blocks(&self.replacement_branch, self.fork_height)?;
        let replacement = writer.serving_store_fixture()?;
        Ok([retiring, replacement])
    }
}

/// Completes one subtree of every pool at `ironwood_height` and keeps the
/// trees at that size in every later block.
fn with_completed_subtrees(
    mut chain: ChainFixture,
    ironwood_height: BlockHeight,
) -> eyre::Result<ChainFixture> {
    let completed_trees = CompactChainMetadata {
        sapling_commitment_tree_size: SUBTREE_LEAF_COUNT,
        orchard_commitment_tree_size: SUBTREE_LEAF_COUNT,
        ironwood_commitment_tree_size: SUBTREE_LEAF_COUNT,
    };
    let tip_height = tip_of(&chain)?.height;
    for height in ironwood_height.value()..=tip_height.value() {
        let block = block_at(&chain, height)?;
        chain = chain.with_compact_block_artifact(CompactBlock::empty(
            BlockId::new(block.height, block.hash),
            block.parent_hash,
            block.block_time_seconds,
            completed_trees,
        ));
    }
    Ok(chain.with_commitment_tree_frontiers_at(
        ironwood_height,
        CommitmentTreeFrontiers::from_validated_parts(
            Some(completed_subtree_frontier(ShieldedProtocol::Sapling)?),
            Some(completed_subtree_frontier(ShieldedProtocol::Orchard)?),
            Some(completed_subtree_frontier(ShieldedProtocol::Ironwood)?),
        )?,
    ))
}

fn displaced_coinbase_id(height: u32) -> TransactionId {
    let mut bytes = [0xc1; 32];
    bytes[..4].copy_from_slice(&height.to_be_bytes());
    TransactionId::from_bytes(bytes)
}

fn block_at(chain: &ChainFixture, height: u32) -> eyre::Result<FixtureBlock> {
    chain
        .block_at(BlockHeight::new(height))
        .cloned()
        .ok_or_else(|| eyre!("fixture has no block at height {height}"))
}

fn tip_of(chain: &ChainFixture) -> eyre::Result<BlockId> {
    match (chain.tip_height(), chain.tip_hash()) {
        (Some(height), Some(hash)) => Ok(BlockId::new(height, hash)),
        (None, _) | (_, None) => Err(eyre!("fixture chain is empty")),
    }
}

fn block_hash_at(chain: &ChainFixture, height: BlockHeight) -> eyre::Result<BlockHash> {
    Ok(block_at(chain, height.value())?.hash)
}

/// The wallet composition behind one endpoint, with both fences served.
struct ZalletDeployment {
    chain: ZalletChain,
    chain_index: Arc<RemoteChainIndex>,
    router: Arc<RouterControl>,
    ingest_control: IngestControlFixture,
    broadcaster: MockTransactionBroadcaster,
    _stores: [WalletServingStoreFixture; 2],
}

impl ZalletDeployment {
    async fn start() -> eyre::Result<Self> {
        let chain = ZalletChain::build()?;
        let [mut retiring_store, mut replacement_store] = chain.publish()?;
        let ingest_control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
        let broadcaster =
            MockTransactionBroadcaster::accepted(TransactionId::from_bytes([0xb7; 32]))
                .with_node_activations(chain.activations.clone());
        let retiring = serve_replica(&mut retiring_store, &ingest_control, &broadcaster).await?;
        let replacement =
            serve_replica(&mut replacement_store, &ingest_control, &broadcaster).await?;
        let router = Arc::new(RouterControl::default());
        let endpoint = spawn_router(EpochRouter {
            retiring,
            replacement,
            control: Arc::clone(&router),
        })
        .await?;
        let chain_index = Arc::new(RemoteChainIndex::connect(RemoteOpenOptions {
            endpoint,
            network: Network::ZcashRegtest,
        })?);
        Ok(Self {
            chain,
            chain_index,
            router,
            ingest_control,
            broadcaster,
            _stores: [retiring_store, replacement_store],
        })
    }

    async fn capture(&self) -> eyre::Result<OwnedChainSnapshot> {
        Ok(OwnedChainSnapshot::capture(Arc::clone(&self.chain_index)).await?)
    }
}

/// Builds one release wallet query over `store`, with the shared ingest
/// control and a verified broadcasting node.
async fn serve_replica(
    store: &mut WalletServingStoreFixture,
    ingest_control: &IngestControlFixture,
    broadcaster: &MockTransactionBroadcaster,
) -> eyre::Result<
    impl Service<
        http::Request<TonicBody>,
        Response = http::Response<TonicBody>,
        Error = Infallible,
        Future: Send + 'static,
    > + Clone
    + Send
    + Sync
    + 'static,
> {
    let (canonical, wallet) = store.take_readers()?;
    let slot = WalletServingPairSlot::new(Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?));
    let nodes = OrderedBroadcaster::new(broadcaster.clone(), []);
    nodes.verify(&slot).await?;
    let ingest =
        AdmittedIngestControl::connect(ingest_control.endpoint(), None, Network::ZcashRegtest)
            .await?;
    let query = WalletServingQuery::from_admitted_native_serving_pair(slot, ingest)
        .with_node_broadcast(Some(nodes));
    Ok(NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default()).into_routes())
}

/// Shared switches of an [`EpochRouter`].
#[derive(Default)]
struct RouterControl {
    replacement_published: AtomicBool,
    round_trip_micros: AtomicU64,
    block_id_by_selector_calls: AtomicUsize,
}

impl RouterControl {
    /// Routes every later call to the replacement replica, so the first
    /// epoch is no longer served.
    fn retire_first_epoch(&self) {
        self.replacement_published.store(true, Ordering::SeqCst);
    }

    /// Delays every later call by `round_trip` before it reaches a replica.
    fn set_round_trip(&self, round_trip: Duration) {
        self.round_trip_micros.store(
            u64::try_from(round_trip.as_micros()).unwrap_or(u64::MAX),
            Ordering::SeqCst,
        );
    }

    fn round_trip(&self) -> Duration {
        Duration::from_micros(self.round_trip_micros.load(Ordering::SeqCst))
    }

    fn block_id_by_selector_calls(&self) -> usize {
        self.block_id_by_selector_calls.load(Ordering::SeqCst)
    }
}

/// Front of the deployment: sends each call to the replica that serves the
/// current epoch, after the injected round-trip delay.
///
/// A call goes to one replica when it starts, so a stream that opened before
/// the replacement keeps reading from the replica that answered it.
#[derive(Clone)]
struct EpochRouter<Replica> {
    retiring: Replica,
    replacement: Replica,
    control: Arc<RouterControl>,
}

impl<Replica> NamedService for EpochRouter<Replica> {
    const NAME: &'static str = "zinder.v1.chain.ChainIndex";
}

type RouterFuture =
    Pin<Box<dyn Future<Output = Result<http::Response<TonicBody>, Infallible>> + Send>>;

impl<Replica> Service<http::Request<TonicBody>> for EpochRouter<Replica>
where
    Replica: Service<http::Request<TonicBody>, Response = http::Response<TonicBody>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    Replica::Future: Send + 'static,
{
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = RouterFuture;

    fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<TonicBody>) -> Self::Future {
        if request.uri().path() == BLOCK_ID_BY_SELECTOR_PATH {
            self.control
                .block_id_by_selector_calls
                .fetch_add(1, Ordering::SeqCst);
        }
        let replica = if self.control.replacement_published.load(Ordering::SeqCst) {
            self.replacement.clone()
        } else {
            self.retiring.clone()
        };
        let round_trip = self.control.round_trip();
        Box::pin(async move {
            if !round_trip.is_zero() {
                tokio::time::sleep(round_trip).await;
            }
            replica.oneshot(request).await
        })
    }
}

/// Registers `S` under the `WalletIndex` name, so one router answers both
/// native services.
#[derive(Clone)]
struct AsWalletIndex<S>(S);

impl<S> NamedService for AsWalletIndex<S> {
    const NAME: &'static str = zinder_proto::v1::wallet::wallet_index_server::SERVICE_NAME;
}

impl<S> Service<http::Request<TonicBody>> for AsWalletIndex<S>
where
    S: Service<http::Request<TonicBody>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(context)
    }

    fn call(&mut self, request: http::Request<TonicBody>) -> Self::Future {
        self.0.call(request)
    }
}

async fn spawn_router<Replica>(router: EpochRouter<Replica>) -> eyre::Result<String>
where
    EpochRouter<Replica>: Service<http::Request<TonicBody>, Response = http::Response<TonicBody>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    <EpochRouter<Replica> as Service<http::Request<TonicBody>>>::Future: Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    // Without TCP_NODELAY, Nagle's algorithm holds each small response
    // frame until the client's delayed ACK, which stalls every call.
    let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
    tokio::spawn(async move {
        let _server_result = Server::builder()
            .add_service(router.clone())
            .add_service(AsWalletIndex(router))
            .serve_with_incoming(incoming)
            .await;
    });
    Ok(format!("http://{address}"))
}

/// Page size of the full-block reads in this suite. Zallet pages at 1,000;
/// a smaller page makes the fixture's range take several pinned calls.
fn full_block_page() -> eyre::Result<NonZeroU32> {
    NonZeroU32::new(300).ok_or_else(|| eyre!("the page size is non-zero"))
}
