//! Live ingest of a Zakura NU8 Regtest chain, checked against the node.
//!
//! The node must schedule NU8 and hold a chain past it whose version 7
//! transactions fund and spend a post-quantum coin, as the Testing Runbook's
//! NU8 verification section describes. A node whose upgrade table has no NU8,
//! or whose tip is still below it, makes both tests log and return, so the
//! Zebra 7.3.0 and Zakura 1.9.1 lanes skip them.
//!
//! Each test runs the production canonical writer from genesis. Construction
//! stops one reorg window below the node tip, and the window reaches below
//! NU8, so the follower crosses the activation block by block. The stored
//! facts are then compared with the node's `getblock` answers.
//! `scripts/verify-nu8-regtest.sh` checks the served surfaces against the
//! same node.

#![allow(
    missing_docs,
    reason = "Live test names describe the behavior under test."
)]

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    num::NonZeroU32,
    sync::Arc,
    time::{Duration, Instant},
};

use eyre::{Result, ensure, eyre};
use serde::Deserialize;
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_core::{
    BlockHash, BlockHeight, CanonicalBlockFacts, CanonicalTransactionFacts, Network,
    NetworkUpgradeActivations, SerializedBytesDigest, TransactionId,
    TransactionIntrinsicValueBalances, TransactionVersion, TransparentInputFact, TransparentLock,
    TransparentOutPoint,
    wire::{
        decode_rpc_block_hash_hex, decode_rpc_transaction_id_hex, encode_rpc_block_hash_hex,
        encode_rpc_transaction_id_hex,
    },
};
use zinder_ingest::{
    CanonicalConstructionConfig, CanonicalControlHandle, CanonicalFollowConfig,
    CanonicalPipelineLimits, CanonicalWriterConfig, CanonicalWriterError,
    canonical_control_channel, run_canonical_writer_with_control,
};
use zinder_runtime::{ComposedReadiness, Readiness};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalReplayScan, CanonicalStoreRequirements, RawBlobRetention,
    RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_testkit::{
    ChainFixture,
    live::{LiveTestEnv, init, require_live_for},
    synthetic_transaction_public_facts,
};

use crate::common::{
    fetch_live_network_upgrade_activations, fetch_live_tip_height, regtest_generate_blocks,
    regtest_json_rpc_call, rpc_block_hash_at_height, rpc_invalidate_block, rpc_reconsider_block,
    zebra_source_for_live_env,
};

const TIP_FOLLOW_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// Smallest reorg window of the test stores.
const MIN_REORG_WINDOW_BLOCKS: u32 = 100;
/// Bounds every writer wait of one test, and everything the reorg test does
/// before it restores the node, counted from the writer's start.
///
/// It stays well below the 10-minute kill window `.config/nextest.toml`
/// grants `live::nu8_chain`, so a stalled writer or node fails the test, and
/// the reorg test still reconsiders the blocks it invalidated before the
/// runner kills it.
const SCENARIO_DEADLINE: Duration = Duration::from_secs(300);
/// Longest wait for one writer status answer.
const STATUS_TIMEOUT: Duration = Duration::from_secs(5);
/// Value pool delta bundle type that carries a version 7 transaction's fee.
const FEE_BUNDLE_TYPE: u32 = 5;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live test; see CLAUDE.md §Live Node Tests"]
async fn follower_crosses_nu8_and_stores_the_node_post_quantum_facts() -> Result<()> {
    let _guard = init();
    let Some(env) = require_live_for(&[Network::ZcashRegtest])? else {
        return Ok(());
    };
    let Some(node) = Nu8Node::probe(&env).await? else {
        return Ok(());
    };
    let writer = LiveWriter::start(&env, &node)?;
    let tip = writer.wait_for_node_tip(&env).await?;
    let stopped = writer.stop().await?;
    let stored = stored_chain(stopped.store.scan_canonical_replay()?)?;
    let coverage = assert_stored_chain_matches_node(&env, &stored, tip.height).await?;
    coverage.assert_crosses_nu8_with_a_post_quantum_spend(node.nu8_height)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live test; see CLAUDE.md §Live Node Tests"]
async fn follower_follows_reorgs_that_remove_and_restore_a_post_quantum_spend() -> Result<()> {
    let _guard = init();
    let Some(env) = require_live_for(&[Network::ZcashRegtest])? else {
        return Ok(());
    };
    let Some(node) = Nu8Node::probe(&env).await? else {
        return Ok(());
    };
    let writer = LiveWriter::start(&env, &node)?;
    let mut invalidated = Vec::new();
    let reorgs = tokio::time::timeout_at(tokio::time::Instant::from_std(writer.deadline), async {
        let tip = writer.wait_for_node_tip(&env).await?;
        let spend_height = newest_post_quantum_spend_height(&env, node.nu8_height, tip.height)
            .await?
            .ok_or_else(|| eyre!("no block from NU8 to the tip spends a post-quantum coin"))?;
        let depth = tip.height.value() - spend_height.value() + 1;
        ensure!(
            depth < node.reorg_window_blocks,
            "a {depth}-block reorg exceeds the {}-block window",
            node.reorg_window_blocks
        );
        reorganize_out_and_back(&env, &node, &writer, spend_height, &mut invalidated).await
    })
    .await
    .unwrap_or_else(|_| {
        Err(eyre!(
            "the reorgs did not finish before the {SCENARIO_DEADLINE:?} scenario deadline"
        ))
    });
    let restored = reconsider_newest_first(&env, &invalidated).await;
    reorgs?;
    restored?;

    let final_tip = writer.wait_for_node_tip(&env).await?;
    let stopped = writer.stop().await?;
    let stored = stored_chain(stopped.store.scan_canonical_replay()?)?;
    let coverage = assert_stored_chain_matches_node(&env, &stored, final_tip.height).await?;
    coverage.assert_crosses_nu8_with_a_post_quantum_spend(node.nu8_height)
}

/// A stored block that differs from the node's fails the comparison with an
/// error rather than a panic, so a test that reorganized the node still
/// reconsiders the blocks it invalidated.
#[test]
fn a_stored_block_that_differs_from_the_node_fails_without_panicking() -> Result<()> {
    let fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let block = fixture
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre!("the fixture has no block 1"))?;
    let facts = CanonicalBlockFacts {
        block_header: block.block_header_artifact(),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
        transactions: Vec::new(),
    };
    let node = NodeBlock {
        hash: "00".repeat(32),
        tx: Vec::new(),
    };
    let mismatch = assert_stored_block_matches_node(&facts, &node, &mut Coverage::default());
    ensure!(
        mismatch.is_err(),
        "a block with another hash matched the node"
    );
    Ok(())
}

/// A version 7 transaction that is not a coinbase states a fee, so a node
/// answer without its fee bundle fails the comparison, even when the stored
/// transaction has no fee either.
#[test]
fn a_version_7_transaction_without_a_node_fee_bundle_fails() -> Result<()> {
    let fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let header = fixture
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre!("the fixture has no block 1"))?
        .block_header_artifact();
    let stored_transaction = |byte: u8, is_coinbase: bool, fee_zat: Option<u64>| {
        let mut public_facts =
            synthetic_transaction_public_facts(TransactionId::from_bytes([byte; 32]), 0);
        public_facts.version = TransactionVersion::V7;
        public_facts.is_coinbase = is_coinbase;
        public_facts.explicit_fee_zat = fee_zat;
        CanonicalTransactionFacts {
            public_facts,
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[byte]),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs: Vec::new(),
            transparent_outputs: Vec::new(),
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        }
    };
    let node_transaction = |byte: u8, fee_delta: Option<i64>| NodeTransaction {
        txid: encode_rpc_transaction_id_hex(TransactionId::from_bytes([byte; 32])),
        version: 7,
        vout: Vec::new(),
        pqvin: Vec::new(),
        pqvout: Vec::new(),
        value_pool_deltas: fee_delta
            .map(|value_zat| NodeValuePoolDelta {
                bundle_type: FEE_BUNDLE_TYPE,
                value_zat,
            })
            .into_iter()
            .collect(),
    };
    let compare = |stored_fee_zat: Option<u64>, node_fee_delta: Option<i64>| {
        let facts = CanonicalBlockFacts {
            block_header: header.clone(),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
            transactions: vec![
                stored_transaction(0, true, None),
                stored_transaction(1, false, stored_fee_zat),
            ],
        };
        let node = NodeBlock {
            hash: encode_rpc_block_hash_hex(header.block_hash),
            tx: vec![
                node_transaction(0, None),
                node_transaction(1, node_fee_delta),
            ],
        };
        assert_stored_block_matches_node(&facts, &node, &mut Coverage::default())
    };
    compare(Some(1_000), Some(-1_000))?;
    ensure!(
        compare(None, None).is_err(),
        "a version 7 transaction matched a node answer without a fee bundle"
    );
    Ok(())
}

/// Reconsiders every block in `invalidated`, newest first, because a block
/// invalidated later can sit on a branch an earlier invalidation removed.
/// Tries them all and returns the first failure.
async fn reconsider_newest_first(env: &LiveTestEnv, invalidated: &[String]) -> Result<()> {
    let mut first_failure = None;
    for block_hash in invalidated.iter().rev() {
        if let Err(error) = rpc_reconsider_block(env, block_hash).await {
            tracing::warn!(%block_hash, ?error, "could not reconsider an invalidated block");
            first_failure.get_or_insert(error);
        }
    }
    first_failure.map_or(Ok(()), Err)
}

/// Reorganizes the blocks from `spend_height` to the tip out and back in.
///
/// The node first switches to a replacement branch longer than the original
/// one that spends none of the post-quantum coins the block at `spend_height`
/// spends. The writer's stored chain must then match that branch. The node
/// then returns to the original blocks once the replacement branch is invalid,
/// which is a switch to a shorter branch, and finally extends them past the
/// replacement branch. The writer must reach the node's tip after each switch
/// without an upgrade hold.
async fn reorganize_out_and_back(
    env: &LiveTestEnv,
    node: &Nu8Node,
    writer: &LiveWriter,
    spend_height: BlockHeight,
    invalidated: &mut Vec<String>,
) -> Result<()> {
    let original_tip = node_tip(env).await?;
    let original = rpc_block_hash_at_height(env, spend_height.value()).await?;
    let spent = post_quantum_outpoints_spent_at(env, spend_height).await?;
    // Each block is recorded before its invalidation, so the caller
    // reconsiders it even when the node applies the invalidation but its
    // answer is lost.
    invalidated.push(original.clone());
    rpc_invalidate_block(env, &original).await?;
    // The node may move to an older side branch, such as one an earlier
    // verification run left, that spends the same coins. Invalidate each of
    // its blocks that does, so the replacement branch removes the spend. The
    // node keeps one invalidated block per height, so a second one at a height
    // would make the first impossible to reconsider.
    let mut invalidated_heights = HashSet::from([spend_height.value()]);
    while let Some((height, block_hash)) = block_spending_any(env, node.nu8_height, &spent).await? {
        ensure!(
            invalidated_heights.insert(height),
            "block {block_hash} at {height} spends a post-quantum coin block {} spent, but the block at {height} is already invalidated",
            spend_height.value()
        );
        invalidated.push(block_hash.clone());
        rpc_invalidate_block(env, &block_hash).await?;
    }
    // Mine from wherever the node is to one block above the original tip.
    let rewound_tip = node_tip(env).await?;
    let blocks_to_mine = (original_tip.height.value() + 1)
        .saturating_sub(rewound_tip.height.value())
        .max(1);
    regtest_generate_blocks(env, blocks_to_mine).await?;
    let replaced_tip = writer.wait_for_node_tip(env).await?;
    ensure!(
        replaced_tip.height > original_tip.height,
        "the replacement branch ends at {}, not above the original tip {}",
        replaced_tip.height.value(),
        original_tip.height.value()
    );
    ensure!(
        block_spending_any(env, node.nu8_height, &spent)
            .await?
            .is_none(),
        "the replacement branch spends a post-quantum coin that block {} spent",
        spend_height.value()
    );
    writer.assert_no_upgrade_hold()?;
    writer
        .assert_visible_chain_matches_node(env, replaced_tip.height)
        .await?;

    let replacement = rpc_block_hash_at_height(env, spend_height.value()).await?;
    rpc_reconsider_block(env, &original).await?;
    invalidated.retain(|block_hash| *block_hash != original);
    invalidated.push(replacement.clone());
    rpc_invalidate_block(env, &replacement).await?;
    let restored_tip = writer.wait_for_node_tip(env).await?;
    ensure!(
        restored_tip == original_tip,
        "the node returned to {restored_tip:?}, not the original tip {original_tip:?}"
    );
    writer.assert_no_upgrade_hold()?;

    regtest_generate_blocks(env, 2).await?;
    rpc_reconsider_block(env, &replacement).await?;
    invalidated.retain(|block_hash| *block_hash != replacement);
    let extended_tip = writer.wait_for_node_tip(env).await?;
    ensure!(
        extended_tip.height.value() == original_tip.height.value() + 2,
        "reconsidering the shorter replacement branch moved the node to {extended_tip:?}"
    );
    writer.assert_no_upgrade_hold()
}

/// A node that schedules NU8 and whose tip is past it.
struct Nu8Node {
    activations: Arc<NetworkUpgradeActivations>,
    nu8_height: BlockHeight,
    reorg_window_blocks: u32,
}

impl Nu8Node {
    /// Returns `None`, after logging why, when the node's upgrade table has
    /// no NU8 or its tip is below the activation.
    async fn probe(env: &LiveTestEnv) -> Result<Option<Self>> {
        let activations = fetch_live_network_upgrade_activations(env).await?;
        let Some(nu8_height) = activations.activation_height_by_name("NU8") else {
            tracing::warn!(
                target: "zinder::live",
                event = "nu8_activation_unconfigured",
                "node advertises no NU8 activation; skipping the NU8 chain checks"
            );
            return Ok(None);
        };
        let tip = fetch_live_tip_height(env).await?;
        if tip < nu8_height {
            tracing::warn!(
                target: "zinder::live",
                event = "nu8_activation_not_reached",
                tip = tip.value(),
                nu8_height = nu8_height.value(),
                "node tip is below NU8; skipping the NU8 chain checks"
            );
            return Ok(None);
        }
        // Construction stops one window below the tip; reaching below NU8
        // leaves the activation to the follower.
        let reorg_window_blocks = MIN_REORG_WINDOW_BLOCKS.max(
            tip.value()
                .saturating_sub(nu8_height.value())
                .saturating_add(2),
        );
        Ok(Some(Self {
            activations,
            nu8_height,
            reorg_window_blocks,
        }))
    }
}

/// The node's best block.
#[derive(Debug, PartialEq, Eq)]
struct NodeTip {
    height: BlockHeight,
    hash: BlockHash,
}

async fn node_tip(env: &LiveTestEnv) -> Result<NodeTip> {
    #[derive(Deserialize)]
    struct ChainSummary {
        blocks: u32,
        bestblockhash: String,
    }
    let summary: ChainSummary = serde_json::from_value(
        regtest_json_rpc_call(env, "getblockchaininfo", serde_json::json!([])).await?,
    )?;
    Ok(NodeTip {
        height: BlockHeight::new(summary.blocks),
        hash: decode_rpc_block_hash_hex(&summary.bestblockhash)?,
    })
}

/// The production canonical writer, running against the live node.
struct LiveWriter {
    canonical: CanonicalControlHandle,
    reorg_window_blocks: u32,
    deadline: Instant,
    task: JoinHandle<Result<RocksDbCanonicalStore, CanonicalWriterError>>,
    cancel: CancellationToken,
    readiness: ComposedReadiness,
    temporary: TempDir,
}

/// A writer's store after the writer stopped, with the directory that holds it.
struct StoppedWriter {
    store: RocksDbCanonicalStore,
    _temporary: TempDir,
}

impl LiveWriter {
    fn start(env: &LiveTestEnv, node: &Nu8Node) -> Result<Self> {
        let source = zebra_source_for_live_env(env)?;
        let temporary = tempfile::tempdir()?;
        let config = CanonicalWriterConfig {
            storage_path: temporary.path().join("canonical"),
            resource_budget: RocksDbResourceBudget::for_local_tests(),
            construction: CanonicalConstructionConfig {
                request_timeout: env.target.request_timeout,
                pipeline_limits: CanonicalPipelineLimits::resolve(
                    None,
                    NonZeroU32::new(2).ok_or_else(|| eyre!("invalid test core count"))?,
                    env.target.max_response_bytes,
                ),
                network_upgrade_activations: Arc::clone(&node.activations),
            },
            checkpoint_height: None,
            raw_blob_retention: RawBlobRetention::All,
            reorg_window_blocks: node.reorg_window_blocks,
            tree_state_checkpoint_selection: None,
            follow: CanonicalFollowConfig {
                request_timeout: env.target.request_timeout,
                poll_interval: TIP_FOLLOW_POLL_INTERVAL,
                lag_threshold_blocks: 1,
                target_height: None,
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate: None,
                max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: None,
                retained_history_check_interval: None,
            },
        };
        let (canonical, commands) = canonical_control_channel();
        let cancel = CancellationToken::new();
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let writer_cancel = cancel.clone();
        let writer_readiness = readiness.clone();
        let activations = Arc::clone(&node.activations);
        let task = tokio::spawn(async move {
            run_canonical_writer_with_control(
                &source,
                activations,
                config,
                &writer_readiness,
                &writer_cancel,
                Some(commands),
            )
            .await
        });
        Ok(Self {
            canonical,
            reorg_window_blocks: node.reorg_window_blocks,
            deadline: Instant::now() + SCENARIO_DEADLINE,
            task,
            cancel,
            readiness,
            temporary,
        })
    }

    /// Waits until the writer's visible tip is the node's tip, and returns it.
    async fn wait_for_node_tip(&self, env: &LiveTestEnv) -> Result<NodeTip> {
        let mut visible = None;
        loop {
            let tip = node_tip(env).await?;
            if let Ok(Ok(status)) =
                tokio::time::timeout(STATUS_TIMEOUT, self.canonical.writer_status()).await
                && let Some(fence) = status.fence
            {
                if fence.visible_tip_height == tip.height.value()
                    && fence.visible_tip_hash == tip.hash.as_bytes()
                {
                    return Ok(tip);
                }
                visible = Some((fence.visible_tip_height, fence.visible_tip_hash));
            }
            ensure!(
                !self.task.is_finished(),
                "the writer stopped before it reached the node tip {tip:?}"
            );
            ensure!(
                Instant::now() < self.deadline,
                "the writer did not reach the node tip {} {} before the {SCENARIO_DEADLINE:?} scenario deadline; it shows {visible:?}",
                tip.height.value(),
                encode_rpc_block_hash_hex(tip.hash)
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Compares the chain the running writer has made visible, read through
    /// a canonical secondary, with the node from height 1 to `tip_height`.
    async fn assert_visible_chain_matches_node(
        &self,
        env: &LiveTestEnv,
        tip_height: BlockHeight,
    ) -> Result<Coverage> {
        let secondary = RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
            self.temporary.path().join("canonical"),
            self.temporary
                .path()
                .join(format!("secondary-{}", tip_height.value())),
            Network::ZcashRegtest,
            CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
            CanonicalReorgPolicy::new(self.reorg_window_blocks)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let stored = stored_chain(secondary.scan_canonical_replay()?)?;
        assert_stored_chain_matches_node(env, &stored, tip_height).await
    }

    fn assert_no_upgrade_hold(&self) -> Result<()> {
        let hold = self.readiness.runtime_readiness().upgrade_not_decodable();
        ensure!(hold.is_none(), "the writer holds at an upgrade: {hold:?}");
        Ok(())
    }

    async fn stop(self) -> Result<StoppedWriter> {
        self.assert_no_upgrade_hold()?;
        self.cancel.cancel();
        let store = self.task.await??;
        Ok(StoppedWriter {
            store,
            _temporary: self.temporary,
        })
    }
}

/// What the node's `getblock` verbosity 2 answer says about one block.
#[derive(Deserialize)]
struct NodeBlock {
    hash: String,
    tx: Vec<NodeTransaction>,
}

#[derive(Deserialize)]
struct NodeTransaction {
    txid: String,
    version: u32,
    #[serde(default)]
    vout: Vec<NodeScriptOutput>,
    #[serde(default)]
    pqvin: Vec<NodeOutPoint>,
    #[serde(default)]
    pqvout: Vec<NodePostQuantumOutput>,
    #[serde(default, rename = "valuePoolDeltas")]
    value_pool_deltas: Vec<NodeValuePoolDelta>,
}

#[derive(Deserialize)]
struct NodeScriptOutput {
    n: u32,
}

#[derive(Deserialize)]
struct NodeOutPoint {
    txid: String,
    vout: u32,
}

#[derive(Deserialize)]
struct NodePostQuantumOutput {
    n: u32,
    #[serde(rename = "valueZat")]
    value_zat: u64,
    format: u8,
    scheme: u8,
    commitment: String,
}

#[derive(Deserialize)]
struct NodeValuePoolDelta {
    #[serde(rename = "bundleType")]
    bundle_type: u32,
    #[serde(rename = "valueZat")]
    value_zat: i64,
}

impl NodeTransaction {
    /// The fee a non-coinbase version 7 transaction states, which the node
    /// reports as a negative fee bundle delta.
    fn stated_fee_zat(&self) -> Result<Option<u64>> {
        let deltas = self
            .value_pool_deltas
            .iter()
            .filter(|delta| delta.bundle_type == FEE_BUNDLE_TYPE)
            .map(|delta| delta.value_zat)
            .collect::<Vec<_>>();
        match deltas.as_slice() {
            [] => Ok(None),
            [delta] => Ok(Some(u64::try_from(-delta)?)),
            _ => Err(eyre!("{} reports {} fee bundles", self.txid, deltas.len())),
        }
    }

    fn post_quantum_inputs(&self) -> Result<Vec<TransparentInputFact>> {
        self.pqvin
            .iter()
            .enumerate()
            .map(|(index, input)| -> Result<TransparentInputFact> {
                Ok(TransparentInputFact::new(
                    u32::try_from(index)?,
                    TransparentOutPoint::new(
                        decode_rpc_transaction_id_hex(&input.txid)?,
                        input.vout,
                    ),
                ))
            })
            .collect()
    }
}

async fn node_block(env: &LiveTestEnv, height: BlockHeight) -> Result<NodeBlock> {
    let block_hash = rpc_block_hash_at_height(env, height.value()).await?;
    Ok(serde_json::from_value(
        regtest_json_rpc_call(env, "getblock", serde_json::json!([block_hash, 2])).await?,
    )?)
}

async fn newest_post_quantum_spend_height(
    env: &LiveTestEnv,
    nu8_height: BlockHeight,
    tip_height: BlockHeight,
) -> Result<Option<BlockHeight>> {
    for height in (nu8_height.value()..=tip_height.value()).rev() {
        let block = node_block(env, BlockHeight::new(height)).await?;
        if block
            .tx
            .iter()
            .any(|transaction| !transaction.pqvin.is_empty())
        {
            return Ok(Some(BlockHeight::new(height)));
        }
    }
    Ok(None)
}

/// The outpoints the post-quantum inputs of the block at `height` spend.
async fn post_quantum_outpoints_spent_at(
    env: &LiveTestEnv,
    height: BlockHeight,
) -> Result<HashSet<TransparentOutPoint>> {
    let mut spent = HashSet::new();
    for transaction in node_block(env, height).await?.tx {
        spent.extend(
            transaction
                .post_quantum_inputs()?
                .into_iter()
                .map(|input| input.spent_outpoint),
        );
    }
    ensure!(
        !spent.is_empty(),
        "block {} spends no post-quantum coin",
        height.value()
    );
    Ok(spent)
}

/// The height and hash of the newest block from `nu8_height` to the node's tip
/// whose post-quantum inputs spend one of `spent`.
async fn block_spending_any(
    env: &LiveTestEnv,
    nu8_height: BlockHeight,
    spent: &HashSet<TransparentOutPoint>,
) -> Result<Option<(u32, String)>> {
    let tip = node_tip(env).await?;
    for height in (nu8_height.value()..=tip.height.value()).rev() {
        let block = node_block(env, BlockHeight::new(height)).await?;
        for transaction in &block.tx {
            if transaction
                .post_quantum_inputs()?
                .iter()
                .any(|input| spent.contains(&input.spent_outpoint))
            {
                return Ok(Some((height, block.hash)));
            }
        }
    }
    Ok(None)
}

/// What the compared chain covers.
#[derive(Default)]
struct Coverage {
    versions_by_height: BTreeMap<u32, BTreeSet<u32>>,
    post_quantum_outputs: usize,
    post_quantum_inputs: usize,
    stated_fees: usize,
}

impl Coverage {
    fn assert_crosses_nu8_with_a_post_quantum_spend(&self, nu8_height: BlockHeight) -> Result<()> {
        let versions = |below: bool| {
            self.versions_by_height
                .iter()
                .filter(|(height, _)| (**height < nu8_height.value()) == below)
                .flat_map(|(_, versions)| versions.iter().copied())
                .collect::<BTreeSet<_>>()
        };
        let (before, after) = (versions(true), versions(false));
        ensure!(
            before.contains(&4) && after.contains(&7),
            "the chain needs version 4 before NU8 and version 7 after it: {before:?} then {after:?}"
        );
        ensure!(
            before.union(&after).any(|version| *version == 5)
                && before.union(&after).any(|version| *version == 6),
            "the chain needs versions 5 and 6: {before:?} then {after:?}"
        );
        ensure!(
            self.post_quantum_outputs > 0 && self.post_quantum_inputs > 0 && self.stated_fees > 0,
            "the chain after NU8 needs a funded and spent post-quantum coin: {} outputs, {} inputs, {} stated fees",
            self.post_quantum_outputs,
            self.post_quantum_inputs,
            self.stated_fees
        );
        Ok(())
    }
}

/// Every block a canonical replay scan yields, by height.
fn stored_chain(replay: CanonicalReplayScan<'_>) -> Result<BTreeMap<u32, CanonicalBlockFacts>> {
    let mut stored = BTreeMap::new();
    for block in replay {
        let facts = block?.into_facts();
        stored.insert(facts.block_header.height.value(), facts);
    }
    Ok(stored)
}

/// Compares every stored block from height 1 to `tip_height` with the node.
async fn assert_stored_chain_matches_node(
    env: &LiveTestEnv,
    stored: &BTreeMap<u32, CanonicalBlockFacts>,
    tip_height: BlockHeight,
) -> Result<Coverage> {
    ensure_matches(
        &stored.keys().copied().collect::<Vec<_>>(),
        &(1..=tip_height.value()).collect::<Vec<_>>(),
        "stored heights",
    )?;
    let mut coverage = Coverage::default();
    for (height, facts) in stored {
        let node = node_block(env, BlockHeight::new(*height)).await?;
        assert_stored_block_matches_node(facts, &node, &mut coverage)?;
    }
    Ok(coverage)
}

fn assert_stored_block_matches_node(
    facts: &CanonicalBlockFacts,
    node: &NodeBlock,
    coverage: &mut Coverage,
) -> Result<()> {
    let height = facts.block_header.height.value();
    ensure_matches(
        &encode_rpc_block_hash_hex(facts.block_header.block_hash),
        &node.hash,
        format_args!("block hash at {height}"),
    )?;
    ensure_matches(
        &facts.transactions.len(),
        &node.tx.len(),
        format_args!("transaction count at {height}"),
    )?;
    for (index, (stored, oracle)) in facts.transactions.iter().zip(&node.tx).enumerate() {
        let public_facts = &stored.public_facts;
        ensure_matches(
            &encode_rpc_transaction_id_hex(public_facts.transaction_id),
            &oracle.txid,
            format_args!("transaction {index} at {height}"),
        )?;
        ensure_matches(
            &public_facts.version.effective_version(),
            &oracle.version,
            format_args!("version of {}", oracle.txid),
        )?;
        coverage
            .versions_by_height
            .entry(height)
            .or_default()
            .insert(oracle.version);
        coverage.post_quantum_outputs += assert_stored_outputs(stored, oracle)?;
        let expected_inputs = oracle.post_quantum_inputs()?;
        ensure_matches(
            &stored.post_quantum_inputs,
            &expected_inputs,
            format_args!("post-quantum inputs of {}", oracle.txid),
        )?;
        coverage.post_quantum_inputs += expected_inputs.len();
        if public_facts.version == TransactionVersion::V7 && index > 0 {
            let node_fee = oracle.stated_fee_zat()?.ok_or_else(|| {
                eyre!(
                    "the node reports no fee bundle for {}, a version 7 transaction that is not a coinbase",
                    oracle.txid
                )
            })?;
            ensure_matches(
                &public_facts.explicit_fee_zat,
                &Some(node_fee),
                format_args!("stated fee of {}", oracle.txid),
            )?;
            coverage.stated_fees += 1;
        }
    }
    Ok(())
}

/// Checks the script outputs by index and each post-quantum output at its
/// index `n` with the node's value, scheme, and commitment, and returns how
/// many post-quantum outputs it checked.
fn assert_stored_outputs(
    stored: &CanonicalTransactionFacts,
    oracle: &NodeTransaction,
) -> Result<usize> {
    ensure_matches(
        &stored.transparent_outputs.len(),
        &(oracle.vout.len() + oracle.pqvout.len()),
        format_args!("output count of {}", oracle.txid),
    )?;
    ensure_matches(
        &stored
            .transparent_outputs
            .iter()
            .filter(|output| output.script_pub_key().is_some())
            .map(|output| output.output_index)
            .collect::<Vec<_>>(),
        &oracle
            .vout
            .iter()
            .map(|output| output.n)
            .collect::<Vec<_>>(),
        format_args!("script output indexes of {}", oracle.txid),
    )?;
    for output in &oracle.pqvout {
        let matching = stored
            .transparent_outputs
            .iter()
            .filter(|stored_output| stored_output.output_index == output.n)
            .collect::<Vec<_>>();
        let [stored_output] = matching.as_slice() else {
            return Err(eyre!(
                "output {} of {} is not stored once",
                output.n,
                oracle.txid
            ));
        };
        ensure_matches(
            &stored_output.value_zat,
            &output.value_zat,
            format_args!("value of {}:{}", oracle.txid, output.n),
        )?;
        ensure_matches(
            &stored_output.lock,
            &TransparentLock::PostQuantum {
                format: output.format,
                scheme: output.scheme,
                commitment: hex::decode(&output.commitment)?
                    .try_into()
                    .map_err(|_| eyre!("a post-quantum commitment is 32 bytes"))?,
            },
            format_args!("lock of {}:{}", oracle.txid, output.n),
        )?;
    }
    Ok(oracle.pqvout.len())
}

/// Fails with `what` when the stored value differs from the node's.
///
/// A comparison returns its mismatch instead of panicking, so a test that
/// reorganized the shared node still reconsiders the blocks it invalidated.
fn ensure_matches<Value: PartialEq + std::fmt::Debug + ?Sized>(
    stored: &Value,
    node: &Value,
    what: impl std::fmt::Display,
) -> Result<()> {
    ensure!(stored == node, "{what}: stored {stored:?}, node {node:?}");
    Ok(())
}
