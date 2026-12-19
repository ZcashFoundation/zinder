//! Live ingest of a Zakura NU8 Regtest chain, checked against the node.
//!
//! The node must schedule NU8 and hold a chain past it whose version 7
//! transactions fund and spend a post-quantum coin, as the Testing Runbook's
//! NU8 verification section describes. A node whose upgrade table has no NU8,
//! or whose tip is still below it, makes every test log and return, so the
//! lanes on the through-NU7 Regtest schedule skip them.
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
    collections::{BTreeMap, HashSet},
    num::NonZeroU32,
    sync::Arc,
    time::{Duration, Instant},
};

use eyre::{Result, ensure, eyre};
use serde::Deserialize;
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_canonical_facts::{CanonicalBlockFacts, ValidatedCanonicalBlockReplay};
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, Network, NetworkUpgradeActivations,
    TransparentOutPoint,
    wire::{decode_rpc_block_hash_hex, encode_rpc_block_hash_hex},
};
use zinder_ingest::{
    CanonicalConstructionConfig, CanonicalControlHandle, CanonicalFollowConfig,
    CanonicalPipelineLimits, CanonicalWriterConfig, CanonicalWriterError,
    canonical_control_channel, run_canonical_writer_with_control,
};
use zinder_runtime::{ComposedReadiness, Readiness};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreError, CanonicalStoreRequirements, RawBlobRetention,
    RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_testkit::live::{LiveTestEnv, init, require_live_for};

use crate::common::{
    fetch_live_network_upgrade_activations, fetch_live_tip_height,
    nu8_comparison::{
        Coverage, NodeBlock, NodeTransaction, assert_stored_block_matches_node, ensure_matches,
    },
    regtest_generate_blocks, regtest_json_rpc_call, rpc_block_hash_at_height, rpc_invalidate_block,
    rpc_reconsider_block, zebra_source_for_live_env,
};

const TIP_FOLLOW_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// Smallest reorg window of the test stores.
const MIN_REORG_WINDOW_BLOCKS: u32 = 100;
/// Bounds every writer wait of one test, and everything a reorg test does
/// before it restores the node, counted from the writer's start.
///
/// It stays well below the 10-minute kill window `.config/nextest.toml`
/// grants `live::nu8_chain`, so a stalled writer or node fails the test, and
/// a reorg test still reconsiders the blocks it invalidated before the
/// runner kills it.
const SCENARIO_DEADLINE: Duration = Duration::from_secs(300);
/// Longest wait for one writer status answer.
const STATUS_TIMEOUT: Duration = Duration::from_secs(5);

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
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), tip.height);
    let coverage = assert_stored_chain_matches_node(&env, &stored, range).await?;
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
    run_reorg_scenario(&env, &node, async |writer, invalidated| {
        let tip = writer.wait_for_node_tip(&env).await?;
        let spend_height = newest_post_quantum_spend_height(&env, node.nu8_height, tip.height)
            .await?
            .ok_or_else(|| eyre!("no block from NU8 to the tip spends a post-quantum coin"))?;
        node.ensure_window_holds_reorg_from(spend_height, &tip)?;
        reorganize_out_and_back(&env, &node, writer, spend_height, invalidated).await
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live test; see CLAUDE.md §Live Node Tests"]
async fn follower_follows_a_reorg_that_replaces_the_nu8_activation_and_back() -> Result<()> {
    let _guard = init();
    let Some(env) = require_live_for(&[Network::ZcashRegtest])? else {
        return Ok(());
    };
    let Some(node) = Nu8Node::probe(&env).await? else {
        return Ok(());
    };
    run_reorg_scenario(&env, &node, async |writer, invalidated| {
        ensure!(
            node.nu8_height.value() >= 2,
            "NU8 activates at {}, so the block below it is genesis, which a node cannot invalidate",
            node.nu8_height.value()
        );
        let tip = writer.wait_for_node_tip(&env).await?;
        let fork_height = BlockHeight::new(node.nu8_height.value() - 1);
        node.ensure_window_holds_reorg_from(fork_height, &tip)?;
        reorganize_across_nu8_and_back(&env, &node, writer, fork_height, invalidated).await
    })
    .await
}

/// Runs `reorgs` against a writer that follows the node, then reconsiders
/// every block it left invalidated, whether it finished, failed, or ran out
/// of time.
async fn run_reorg_scenario(
    env: &LiveTestEnv,
    node: &Nu8Node,
    reorgs: impl AsyncFnOnce(&LiveWriter, &mut Vec<String>) -> Result<()>,
) -> Result<()> {
    let writer = LiveWriter::start(env, node)?;
    let mut invalidated = Vec::new();
    let reorgs = tokio::time::timeout_at(
        tokio::time::Instant::from_std(writer.deadline),
        reorgs(&writer, &mut invalidated),
    )
    .await
    .unwrap_or_else(|_| {
        Err(eyre!(
            "the reorgs did not finish before the {SCENARIO_DEADLINE:?} scenario deadline"
        ))
    });
    let restored = reconsider_newest_first(env, &invalidated).await;
    reorgs?;
    restored?;

    writer.stop().await?;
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

/// Removes and restores the spend at `spend_height`, checking both branches
/// from the earliest invalidated height.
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
    let mut first_invalidated_height = spend_height;
    while let Some((height, block_hash)) = block_spending_any(env, node.nu8_height, &spent).await? {
        ensure!(
            invalidated_heights.insert(height),
            "block {block_hash} at {height} spends a post-quantum coin block {} spent, but the block at {height} is already invalidated",
            spend_height.value()
        );
        invalidated.push(block_hash.clone());
        rpc_invalidate_block(env, &block_hash).await?;
        first_invalidated_height = first_invalidated_height.min(BlockHeight::new(height));
    }
    tracing::info!(
        spend_height = spend_height.value(),
        first_invalidated_height = first_invalidated_height.value(),
        "checking the affected reorg range"
    );
    let replaced_tip = mine_past(env, writer, &original_tip).await?;
    ensure!(
        block_spending_any(env, node.nu8_height, &spent)
            .await?
            .is_none(),
        "the replacement branch spends a post-quantum coin that block {} spent",
        spend_height.value()
    );
    writer.assert_no_upgrade_hold()?;
    writer
        .assert_visible_chain_matches_node(env, first_invalidated_height, replaced_tip.height)
        .await?;

    restore_and_extend(
        env,
        writer,
        &OriginalBranch {
            tip: original_tip,
            invalidated_block: original,
            invalidated_height: spend_height,
            first_replaced_height: first_invalidated_height,
        },
        invalidated,
    )
    .await
}

/// Replaces every block from `fork_height`, below NU8, with a longer branch
/// the node mines across the activation, then returns to the original blocks
/// and extends them.
///
/// The writer reverts the version 6 coinbase below the activation and every
/// version 7 block above it, and its stored chain must match the node's on
/// each branch.
async fn reorganize_across_nu8_and_back(
    env: &LiveTestEnv,
    node: &Nu8Node,
    writer: &LiveWriter,
    fork_height: BlockHeight,
    invalidated: &mut Vec<String>,
) -> Result<()> {
    let original_tip = node_tip(env).await?;
    let original = rpc_block_hash_at_height(env, fork_height.value()).await?;
    let original_activation = rpc_block_hash_at_height(env, node.nu8_height.value()).await?;
    invalidated.push(original.clone());
    rpc_invalidate_block(env, &original).await?;
    let replaced_tip = mine_past(env, writer, &original_tip).await?;
    ensure!(
        rpc_block_hash_at_height(env, node.nu8_height.value()).await? != original_activation,
        "the node kept its NU8 activation block"
    );
    writer.assert_no_upgrade_hold()?;
    writer
        .assert_visible_chain_matches_node(env, fork_height, replaced_tip.height)
        .await?;
    restore_and_extend(
        env,
        writer,
        &OriginalBranch {
            tip: original_tip,
            invalidated_block: original,
            invalidated_height: fork_height,
            first_replaced_height: fork_height,
        },
        invalidated,
    )
    .await
}

/// Mines from wherever the node is to one block above `original_tip`, and
/// waits for the writer to reach that tip.
async fn mine_past(
    env: &LiveTestEnv,
    writer: &LiveWriter,
    original_tip: &NodeTip,
) -> Result<NodeTip> {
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
    Ok(replaced_tip)
}

/// The branch a reorg replaced, and where.
struct OriginalBranch {
    tip: NodeTip,
    /// Block whose invalidation removed the branch.
    invalidated_block: String,
    invalidated_height: BlockHeight,
    /// Lowest height at which any block was invalidated.
    first_replaced_height: BlockHeight,
}

/// Returns the node from the replacement branch to the shorter `original`
/// branch, then extends that past the replacement, checking the writer after
/// each.
async fn restore_and_extend(
    env: &LiveTestEnv,
    writer: &LiveWriter,
    original: &OriginalBranch,
    invalidated: &mut Vec<String>,
) -> Result<()> {
    let replacement = rpc_block_hash_at_height(env, original.invalidated_height.value()).await?;
    rpc_reconsider_block(env, &original.invalidated_block).await?;
    invalidated.retain(|block_hash| *block_hash != original.invalidated_block);
    invalidated.push(replacement.clone());
    rpc_invalidate_block(env, &replacement).await?;
    let restored_tip = writer.wait_for_node_tip(env).await?;
    ensure!(
        restored_tip == original.tip,
        "the node returned to {restored_tip:?}, not the original tip {:?}",
        original.tip
    );
    writer.assert_no_upgrade_hold()?;
    writer
        .assert_visible_chain_matches_node(env, original.first_replaced_height, restored_tip.height)
        .await?;

    regtest_generate_blocks(env, 2).await?;
    rpc_reconsider_block(env, &replacement).await?;
    invalidated.retain(|block_hash| *block_hash != replacement);
    let extended_tip = writer.wait_for_node_tip(env).await?;
    ensure!(
        extended_tip.height.value() == original.tip.height.value() + 2,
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
        // leaves the activation to the follower. The window also holds a
        // replacement, one block longer than the original, of every block
        // from the one below NU8.
        let reorg_window_blocks = MIN_REORG_WINDOW_BLOCKS.max(
            tip.value()
                .saturating_sub(nu8_height.value())
                .saturating_add(3),
        );
        Ok(Some(Self {
            activations,
            nu8_height,
            reorg_window_blocks,
        }))
    }

    fn ensure_window_holds_reorg_from(&self, height: BlockHeight, tip: &NodeTip) -> Result<()> {
        let depth = tip.height.value() - height.value() + 1;
        ensure!(
            depth < self.reorg_window_blocks,
            "a {depth}-block reorg exceeds the {}-block window",
            self.reorg_window_blocks
        );
        Ok(())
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
            light_client_proofs: false,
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
                source_tip_wake: None,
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
    /// a canonical secondary, with the node over the reorganized range.
    async fn assert_visible_chain_matches_node(
        &self,
        env: &LiveTestEnv,
        start_height: BlockHeight,
        tip_height: BlockHeight,
    ) -> Result<()> {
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
        let range = BlockHeightRange::inclusive(start_height, tip_height);
        let stored = stored_chain(
            secondary
                .canonical_replay_slice_source()
                .scan_slice(range)?,
        )?;
        assert_stored_chain_matches_node(env, &stored, range).await?;
        Ok(())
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
            .any(NodeTransaction::spends_post_quantum_coin)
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

/// Every block a canonical replay scan yields, by height.
fn stored_chain(
    replay: impl Iterator<
        Item = std::result::Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>,
    >,
) -> Result<BTreeMap<u32, CanonicalBlockFacts>> {
    let mut stored = BTreeMap::new();
    for block in replay {
        let facts = block?.into_facts();
        stored.insert(facts.block_header.height.value(), facts);
    }
    Ok(stored)
}

/// Compares the stored blocks in the requested height range with the node.
async fn assert_stored_chain_matches_node(
    env: &LiveTestEnv,
    stored: &BTreeMap<u32, CanonicalBlockFacts>,
    range: BlockHeightRange,
) -> Result<Coverage> {
    ensure_matches(
        &stored.keys().copied().collect::<Vec<_>>(),
        &(range.start.value()..=range.end.value()).collect::<Vec<_>>(),
        "stored heights",
    )?;
    let mut coverage = Coverage::default();
    for (height, facts) in stored {
        let node = node_block(env, BlockHeight::new(*height)).await?;
        assert_stored_block_matches_node(facts, &node, &mut coverage)?;
    }
    Ok(coverage)
}
