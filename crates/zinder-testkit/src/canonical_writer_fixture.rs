//! Production canonical writer fixtures that publish, follow, reorg, and prune.
//!
//! [`CanonicalWriterFixture`] drives the release canonical writer API with
//! [`ChainFixture`] blocks: cold construction and baseline publication through
//! [`RocksDbCanonicalBuilder`], then live appends, live replacements, and event
//! pruning on the admitted [`RocksDbCanonicalStore`]. Wallet-serving tests turn
//! the result into a [`WalletServingStoreFixture`], so every artifact a query
//! reads was accepted by the same validation a deployed writer runs.
//!
//! Commitment trees follow the chain fixture's compact blocks. Each block's
//! tree sizes are its compact-block chain metadata. Live blocks derive their
//! frontiers by appending every note commitment in the compact block to the
//! persisted frontier, exactly as the store re-derives them. Cold baseline
//! blocks append their commitments only when they declare tree growth, or
//! take the frontiers declared with
//! [`ChainFixture::with_commitment_tree_frontiers_at`]; a cold build does not
//! authenticate note commitments against tree positions, so compact blocks
//! that carry commitments without declaring growth keep empty trees.

use std::{convert::Infallible, path::PathBuf, sync::Arc};

use eyre::{Context as _, ensure, eyre};
use tempfile::TempDir;
use zinder_canonical_facts::{CanonicalBlockReplayEnvelope, decode_canonical_block_replay};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, ChainTipMetadata, CommitmentTreeAccumulator,
    CommitmentTreeCheckpoint, CommitmentTreeFrontiers, CompactBlock, NetworkUpgradeActivations,
    UnixTimestampMillis,
};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalBuildSubtreeRoot,
    CanonicalEventFence, CanonicalEventRetentionReport, CanonicalLiveAppend,
    CanonicalLiveReplacement, CanonicalReorgPolicy, CanonicalReplacementBlock,
    CanonicalStoreBuildPlan, RocksDbCanonicalBuilder, RocksDbCanonicalStore, RocksDbResourceBudget,
    SpentOutputResolver, TREE_STATE_CHECKPOINT_STRIDE, TreeStateCheckpointSelection,
};

use crate::{ChainFixture, FixtureBlock, FixtureTransactionRows, WalletServingStoreFixture};

/// Default replacement depth for the canonical writer fixture.
const TEST_REORG_DEPTH: u32 = 100;

/// Shape of the first canonical publication built from a [`ChainFixture`].
///
/// The default publishes complete history from height 1 through the chain
/// tip, settles the tip, and loads no subtree roots.
#[derive(Clone, Debug)]
pub struct CanonicalBaseline<'chain> {
    chain: &'chain ChainFixture,
    tip_height: Option<BlockHeight>,
    history_floor: Option<BlockHeight>,
    settled_tip_height: Option<BlockHeight>,
    reorg_policy: Option<CanonicalReorgPolicy>,
    subtree_roots: Vec<CanonicalBuildSubtreeRoot>,
    tree_state_checkpoint_selection: Option<TreeStateCheckpointSelection>,
}

impl<'chain> CanonicalBaseline<'chain> {
    /// Publishes every block of `chain` as complete canonical history.
    #[must_use]
    pub const fn new(chain: &'chain ChainFixture) -> Self {
        Self {
            chain,
            tip_height: None,
            history_floor: None,
            settled_tip_height: None,
            reorg_policy: None,
            subtree_roots: Vec::new(),
            tree_state_checkpoint_selection: None,
        }
    }

    /// Publishes blocks only through `tip_height`, leaving later blocks of the
    /// chain for [`CanonicalWriterFixture::append_live_block`].
    #[must_use]
    pub const fn through(mut self, tip_height: BlockHeight) -> Self {
        self.tip_height = Some(tip_height);
        self
    }

    /// Publishes checkpointed history whose authenticated predecessor is the
    /// block at `floor_height`.
    ///
    /// The store retains blocks from `floor_height + 1`; the floor block's
    /// commitment trees become the build plan's predecessor checkpoint.
    #[must_use]
    pub const fn with_history_floor(mut self, floor_height: BlockHeight) -> Self {
        self.history_floor = Some(floor_height);
        self
    }

    /// Settles the baseline at `settled_height` instead of its tip, leaving the
    /// blocks above it replaceable by [`CanonicalWriterFixture::replace_live_blocks`].
    #[must_use]
    pub const fn with_settled_tip(mut self, settled_height: BlockHeight) -> Self {
        self.settled_tip_height = Some(settled_height);
        self
    }

    /// Builds the fixture with an explicit reorg policy instead of the test
    /// default of 100 blocks.
    #[must_use]
    pub const fn with_reorg_policy(mut self, reorg_policy: CanonicalReorgPolicy) -> Self {
        self.reorg_policy = Some(reorg_policy);
        self
    }

    /// Loads one source-authenticated subtree root completed by a retained block.
    ///
    /// Roots must be added in protocol order (Sapling, Orchard, Ironwood) and
    /// index order, and cover every subtree the retained blocks complete.
    #[must_use]
    pub fn with_subtree_root(mut self, subtree_root: CanonicalBuildSubtreeRoot) -> Self {
        self.subtree_roots.push(subtree_root);
        self
    }

    /// Publishes a tree-state checkpoint for every constructed block instead
    /// of only on the global cadence and at the build tip.
    #[must_use]
    pub const fn with_every_block_tree_state_checkpoints(self) -> Self {
        self.with_tree_state_checkpoint_selection(TreeStateCheckpointSelection::EveryBlock)
    }

    /// Adds construction checkpoints under `selection` alongside the cadence and tip.
    #[must_use]
    pub const fn with_tree_state_checkpoint_selection(
        mut self,
        selection: TreeStateCheckpointSelection,
    ) -> Self {
        self.tree_state_checkpoint_selection = Some(selection);
        self
    }

    /// Returns the chain the baseline publishes from.
    #[must_use]
    pub const fn chain(&self) -> &'chain ChainFixture {
        self.chain
    }

    /// Returns the height of the published tip: the one set with
    /// [`Self::through`], or the chain's tip.
    #[must_use]
    pub fn tip_height(&self) -> Option<BlockHeight> {
        self.tip_height.or_else(|| self.chain.tip_height())
    }

    /// Returns the authenticated predecessor of checkpointed history set with
    /// [`Self::with_history_floor`], or `None` for complete history from
    /// height 1.
    #[must_use]
    pub const fn history_floor(&self) -> Option<BlockHeight> {
        self.history_floor
    }

    /// Returns the height the baseline settles at: the one set with
    /// [`Self::with_settled_tip`], or its tip.
    #[must_use]
    pub fn settled_tip_height(&self) -> Option<BlockHeight> {
        self.settled_tip_height.or_else(|| self.tip_height())
    }

    /// Returns the replacement depth the writer builds this baseline with:
    /// the one set with [`Self::with_reorg_policy`], or the fixture default.
    ///
    /// # Errors
    ///
    /// Returns an error when the fixture default window is refused.
    pub fn reorg_policy(&self) -> eyre::Result<CanonicalReorgPolicy> {
        match self.reorg_policy {
            Some(reorg_policy) => Ok(reorg_policy),
            None => Ok(CanonicalReorgPolicy::new(TEST_REORG_DEPTH)?),
        }
    }

    /// Returns the subtree roots loaded with [`Self::with_subtree_root`], in
    /// the order they were added.
    #[must_use]
    pub fn subtree_roots(&self) -> &[CanonicalBuildSubtreeRoot] {
        &self.subtree_roots
    }

    /// Builds the inputs a canonical writer publishes this baseline from.
    ///
    /// [`CanonicalWriterFixture::publish`] commits them to `RocksDB`; another
    /// engine's builder takes the same inputs, so both engines hold the same
    /// chain.
    ///
    /// # Errors
    ///
    /// Returns an error when the baseline shape is inconsistent with its
    /// chain or with `network_upgrade_activations`, or a declared commitment
    /// tree disagrees with its compact block.
    pub fn writer_inputs(
        &self,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<CanonicalBaselineInputs> {
        ensure!(
            self.chain.network() == network_upgrade_activations.network(),
            "chain fixture and network-upgrade activations must use the same network"
        );
        let artifacts = FixtureChainArtifacts::new(self.chain)?;
        let tip_height = self
            .tip_height()
            .ok_or_else(|| eyre!("a canonical baseline requires at least one block"))?;
        let tip_block = artifacts.fixture_block(tip_height)?;
        let mut trees = FixtureCommitmentTrees::after(
            BlockHeight::new(0),
            &CommitmentTreeFrontiers::default(),
            network_upgrade_activations,
        )?;
        let (build_plan, first_retained_height) = baseline_build_plan(
            &artifacts,
            self,
            BlockId::new(tip_height, tip_block.hash),
            &mut trees,
        )?;
        let blocks = baseline_blocks(
            &artifacts,
            &mut trees,
            BaselineRange {
                first_height: first_retained_height,
                tip_height,
            },
            self.tree_state_checkpoint_selection,
        )?;
        let tip_checkpoint = blocks
            .last()
            .and_then(|block| block.tree_state_checkpoint.clone())
            .ok_or_else(|| eyre!("the baseline tip must carry a tree-state checkpoint"))?;
        let settled_height = self.settled_tip_height.unwrap_or(tip_height);
        let settled_tip = BlockId::new(
            settled_height,
            artifacts.fixture_block(settled_height)?.hash,
        );
        Ok(CanonicalBaselineInputs {
            build_plan,
            blocks,
            subtree_roots: self.subtree_roots.clone(),
            tip_checkpoint,
            settled_tip,
            created_at: fixture_created_at(tip_block),
        })
    }
}

/// The inputs a canonical writer publishes a [`CanonicalBaseline`] from.
#[derive(Debug)]
pub struct CanonicalBaselineInputs {
    /// Plan that fixes the retained history, tip, retention, and reorg policy.
    pub build_plan: CanonicalStoreBuildPlan,
    /// Retained blocks in height order, each with its commitment-tree sizes.
    pub blocks: Vec<CanonicalBuildBlock>,
    /// Source-authenticated subtree roots the retained blocks complete.
    pub subtree_roots: Vec<CanonicalBuildSubtreeRoot>,
    /// Tree-state checkpoint of the tip, as the source observes it.
    pub tip_checkpoint: CommitmentTreeCheckpoint,
    /// Block the baseline settles at.
    pub settled_tip: BlockId,
    /// Creation time of the baseline epoch.
    pub created_at: UnixTimestampMillis,
}

/// One block of a [`ChainFixture`] as a canonical writer appends it or
/// replaces a suffix with it.
#[derive(Debug)]
pub struct CanonicalLiveBlock {
    /// The block, with the commitment trees its note commitments reach.
    pub block: CanonicalBuildBlock,
    /// Subtree roots completed since the block before the appended range.
    pub subtree_roots: Vec<CanonicalBuildSubtreeRoot>,
    /// Creation time of the epoch that commits this block.
    pub created_at: UnixTimestampMillis,
}

/// Builds the blocks of `chain` in `heights` as a canonical writer appends
/// them, or replaces a suffix with them.
///
/// The commitment trees start from the chain's blocks below `heights`, as a
/// store published from a [`CanonicalBaseline`] of the same chain holds
/// them, and then advance through `heights` by every note commitment of each
/// compact block, as the store re-derives them.
///
/// # Errors
///
/// Returns an error when `heights` starts at genesis or leaves the chain, or
/// a block's note commitments do not reach its declared tree sizes.
pub fn canonical_live_blocks(
    chain: &ChainFixture,
    heights: BlockHeightRange,
    network_upgrade_activations: &NetworkUpgradeActivations,
) -> eyre::Result<Vec<CanonicalLiveBlock>> {
    let artifacts = FixtureChainArtifacts::new(chain)?;
    let parent_height = heights
        .start
        .value()
        .checked_sub(1)
        .map(BlockHeight::new)
        .ok_or_else(|| eyre!("live blocks cannot begin at height zero"))?;
    let mut trees = FixtureCommitmentTrees::after(
        BlockHeight::new(0),
        &CommitmentTreeFrontiers::default(),
        network_upgrade_activations,
    )?;
    for height in 1..=parent_height.value() {
        let height = BlockHeight::new(height);
        trees.apply_cold(&artifacts.chain, height, artifacts.compact_block(height)?)?;
    }
    let mut trees = FixtureCommitmentTrees::after(
        parent_height,
        &trees.frontiers()?,
        network_upgrade_activations,
    )?;
    artifacts.live_blocks(heights, &mut trees)
}

/// A READY production canonical primary built from [`ChainFixture`] blocks.
///
/// The fixture owns its temporary directory. Each serving fixture it hands out
/// shares that directory, so readers stay valid after the writer is dropped.
pub struct CanonicalWriterFixture {
    canonical_primary: Option<RocksDbCanonicalStore>,
    canonical_primary_path: PathBuf,
    network_upgrade_activations: NetworkUpgradeActivations,
    serving_fixture_count: u32,
    temporary_directory: Arc<TempDir>,
}

impl CanonicalWriterFixture {
    /// Builds, cold-certifies, and publishes `baseline` as epoch 1, then
    /// admits `network_upgrade_activations` as schedule revision 1, as the
    /// canonical writer does when it first opens a store.
    ///
    /// # Errors
    ///
    /// Returns an error when the baseline shape is inconsistent with its
    /// chain, a declared commitment tree disagrees with its compact block, or
    /// the production builder rejects the construction or publication.
    pub fn publish(
        baseline: &CanonicalBaseline<'_>,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<Self> {
        let inputs = baseline.writer_inputs(network_upgrade_activations)?;
        let temporary_directory =
            TempDir::new().wrap_err("create canonical writer fixture directory")?;
        let canonical_primary_path = temporary_directory.path().join("canonical-primary");
        let builder = RocksDbCanonicalBuilder::create_fresh(
            &canonical_primary_path,
            inputs.build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let mut builder = if let Some(selection) = baseline.tree_state_checkpoint_selection {
            builder.with_tree_state_checkpoint_selection(selection)?
        } else {
            builder
        };
        builder.bulk_load_blocks(
            network_upgrade_activations,
            inputs.blocks.into_iter().map(Ok::<_, Infallible>),
        )?;
        builder.load_subtree_roots(inputs.subtree_roots)?;
        builder.confirm_source_tip_checkpoint(&inputs.tip_checkpoint)?;
        let validated = builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            inputs.settled_tip,
            inputs.created_at,
        ))?;
        let mut canonical_primary = validated.publish_baseline(publication)?;
        canonical_primary.admit_network_upgrade_schedule(network_upgrade_activations)?;

        Ok(Self {
            canonical_primary: Some(canonical_primary),
            canonical_primary_path,
            network_upgrade_activations: network_upgrade_activations.clone(),
            serving_fixture_count: 0,
            temporary_directory: Arc::new(temporary_directory),
        })
    }

    /// Returns the filesystem path of the canonical primary, for tests that
    /// open their own secondary over it.
    #[must_use]
    pub fn canonical_primary_path(&self) -> &std::path::Path {
        &self.canonical_primary_path
    }

    /// Returns the admitted canonical primary.
    ///
    /// # Errors
    ///
    /// Returns an error if an earlier transition consumed the primary and failed.
    pub fn canonical_primary(&self) -> eyre::Result<&RocksDbCanonicalStore> {
        self.canonical_primary
            .as_ref()
            .ok_or_else(|| eyre!("an earlier canonical transition failed and closed the primary"))
    }

    /// Admits `activations` as the writer's next network-upgrade schedule
    /// revision.
    ///
    /// Later live transitions commit with that table, and serving fixtures
    /// open their canonical readers with it, as a serving publisher does after
    /// it follows writer status.
    ///
    /// # Errors
    ///
    /// Returns an error when the writer refuses the schedule revision.
    pub fn admit_network_upgrade_schedule(
        &mut self,
        activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<()> {
        self.canonical_primary
            .as_mut()
            .ok_or_else(|| eyre!("an earlier canonical transition failed and closed the primary"))?
            .admit_network_upgrade_schedule(activations)?;
        self.network_upgrade_activations = activations.clone();
        Ok(())
    }

    /// Appends the block of `chain` immediately above the visible tip.
    ///
    /// The settled tip stays where it is, so the appended block remains
    /// replaceable.
    ///
    /// # Errors
    ///
    /// Returns an error when `chain` has no block at the next height, its
    /// compact block does not advance the persisted commitment trees to its
    /// declared sizes, or the store rejects the append.
    pub fn append_live_block(&mut self, chain: &ChainFixture) -> eyre::Result<CanonicalEventFence> {
        let settled_tip = self.canonical_primary()?.sequence_checkpoint().through();
        self.append_live_block_with_settled_tip(chain, settled_tip)
    }

    /// Appends the next block and publishes the supplied settled tip in the same epoch.
    ///
    /// # Errors
    ///
    /// Returns an error when the next block cannot be built or the writer rejects
    /// the block or settlement transition.
    pub fn append_live_block_with_settled_tip(
        &mut self,
        chain: &ChainFixture,
        settled_tip: BlockId,
    ) -> eyre::Result<CanonicalEventFence> {
        self.append_fixture_block(&FixtureChainArtifacts::new(chain)?, settled_tip)
    }

    /// Appends each remaining block as a separate event, settling it at commit.
    ///
    /// # Errors
    ///
    /// Returns an error when the writer rejects an append or a block cannot be built.
    pub fn append_settled_blocks(&mut self, chain: &ChainFixture) -> eyre::Result<()> {
        let artifacts = FixtureChainArtifacts::new(chain)?;
        let tip = self.canonical_primary()?.event_fence().visible_tip();
        for block in artifacts
            .chain
            .blocks()
            .iter()
            .filter(|block| block.height > tip.height)
        {
            self.append_fixture_block(&artifacts, BlockId::new(block.height, block.hash))?;
        }
        Ok(())
    }

    fn append_fixture_block(
        &mut self,
        artifacts: &FixtureChainArtifacts,
        settled_tip: BlockId,
    ) -> eyre::Result<CanonicalEventFence> {
        let canonical_primary = self.take_canonical_primary()?;
        let anchor = canonical_primary.append_anchor()?;
        let height = anchor
            .event_fence()
            .visible_tip()
            .height
            .next()
            .ok_or_else(|| eyre!("the visible tip height cannot advance"))?;
        let mut trees = FixtureCommitmentTrees::after(
            anchor.tip_checkpoint().block_id.height,
            &anchor.tip_checkpoint().frontiers,
            &self.network_upgrade_activations,
        )?;
        let CanonicalLiveBlock {
            block,
            subtree_roots,
            created_at,
        } = artifacts
            .live_blocks(BlockHeightRange::inclusive(height, height), &mut trees)?
            .pop()
            .ok_or_else(|| eyre!("the appended range must hold its block"))?;
        let (canonical_primary, fence) = canonical_primary.commit_live_append(
            CanonicalLiveAppend::new(
                anchor.event_fence(),
                block,
                subtree_roots,
                settled_tip,
                created_at,
            ),
            &self.network_upgrade_activations,
        )?;
        self.canonical_primary = Some(canonical_primary);
        Ok(fence)
    }

    /// Replaces the canonical suffix from `first_replaced_height` with the
    /// blocks of `replacement_chain` from that height through its tip.
    ///
    /// `replacement_chain` must share the block below `first_replaced_height`
    /// with the store, as a fork built with [`ChainFixture::fork_at`] does.
    /// Every displaced block must start with a coinbase, such as
    /// [`FixtureTransactionRows::coinbase`], because the store archives it.
    ///
    /// # Errors
    ///
    /// Returns an error when the replacement range is empty, its parent is not
    /// replaceable, or the store rejects the replacement.
    pub fn replace_live_blocks(
        &mut self,
        replacement_chain: &ChainFixture,
        first_replaced_height: BlockHeight,
    ) -> eyre::Result<CanonicalEventFence> {
        let canonical_primary = self.take_canonical_primary()?;
        let expected_fence = canonical_primary.event_fence();
        let artifacts = FixtureChainArtifacts::new(replacement_chain)?;
        let parent_height = BlockHeight::new(
            first_replaced_height
                .value()
                .checked_sub(1)
                .ok_or_else(|| eyre!("canonical replacement cannot begin at height zero"))?,
        );
        let parent = BlockId::new(parent_height, artifacts.fixture_block(parent_height)?.hash);
        let parent_checkpoint = canonical_primary
            .replacement_parent_checkpoint(parent, &self.network_upgrade_activations)?;
        let mut trees = FixtureCommitmentTrees::after(
            parent_height,
            &parent_checkpoint.frontiers,
            &self.network_upgrade_activations,
        )?;
        let tip_height = artifacts
            .chain
            .tip_height()
            .filter(|tip_height| *tip_height >= first_replaced_height)
            .ok_or_else(|| eyre!("the replacement chain has no block to replace with"))?;
        let blocks = artifacts.live_blocks(
            BlockHeightRange::inclusive(first_replaced_height, tip_height),
            &mut trees,
        )?;
        let created_at = fixture_created_at(artifacts.fixture_block(tip_height)?);
        let blocks = blocks
            .into_iter()
            .map(|live| CanonicalReplacementBlock::new(live.block, live.subtree_roots))
            .collect();
        let (canonical_primary, fence) = canonical_primary.commit_live_replacement(
            CanonicalLiveReplacement::new(expected_fence, blocks, created_at),
            &self.network_upgrade_activations,
        )?;
        self.canonical_primary = Some(canonical_primary);
        Ok(fence)
    }

    /// Records the outputs each visible block spends, through the visible tip,
    /// as the ingest spent-output pass does once the writer follows the tip.
    ///
    /// Materialized-view replay hydrates only recorded blocks, so tests that
    /// run a tailer call this after each canonical transition.
    ///
    /// # Errors
    ///
    /// Returns an error when a block spends an output the store cannot
    /// resolve, or the store refuses the record.
    pub fn record_spent_outputs(&self) -> eyre::Result<Option<BlockHeight>> {
        Ok(self
            .canonical_primary()?
            .record_spent_outputs_through_visible_tip(&mut SpentOutputResolver::default())?)
    }

    /// Prunes retained canonical events below `oldest_retained_sequence`.
    ///
    /// # Errors
    ///
    /// Returns an error when the requested floor is outside retained history.
    pub fn prune_canonical_events_before(
        &self,
        oldest_retained_sequence: u64,
    ) -> eyre::Result<CanonicalEventRetentionReport> {
        Ok(self
            .canonical_primary()?
            .prune_canonical_events_before(oldest_retained_sequence, UnixTimestampMillis::now())?)
    }

    /// Projects a wallet store at the current fence and admits immutable
    /// readers beside the still-open canonical primary.
    ///
    /// Later transitions do not move the returned readers, so a test can hold
    /// a pair from before a transition and request another after it.
    ///
    /// # Errors
    ///
    /// Returns an error when the wallet projection or either reader admission fails.
    pub fn serving_store_fixture(&mut self) -> eyre::Result<WalletServingStoreFixture> {
        self.serving_fixture_count = self.serving_fixture_count.saturating_add(1);
        let canonical_primary = self.canonical_primary.as_ref().ok_or_else(|| {
            eyre!("an earlier canonical transition failed and closed the primary")
        })?;
        WalletServingStoreFixture::admit_beside_open_primary(
            Arc::clone(&self.temporary_directory),
            self.serving_fixture_count,
            &self.canonical_primary_path,
            canonical_primary,
        )
    }

    /// Closes the canonical primary, then projects the wallet store and admits
    /// immutable readers at its final fence.
    ///
    /// # Errors
    ///
    /// Returns an error when the wallet projection or either reader admission fails.
    pub fn into_serving_store_fixture(mut self) -> eyre::Result<WalletServingStoreFixture> {
        let canonical_primary = self.take_canonical_primary()?;
        WalletServingStoreFixture::admit_closing_primary(
            self.temporary_directory,
            &self.canonical_primary_path,
            canonical_primary,
        )
    }

    /// Transfers the primary to a writer loop. Keep the fixture alive while
    /// the loop uses its temporary directory.
    ///
    /// # Errors
    ///
    /// Returns an error if the fixture no longer owns the primary.
    pub fn take_canonical_primary(&mut self) -> eyre::Result<RocksDbCanonicalStore> {
        self.canonical_primary
            .take()
            .ok_or_else(|| eyre!("an earlier canonical transition failed and closed the primary"))
    }
}

/// Retained-height range of one cold baseline.
#[derive(Clone, Copy)]
struct BaselineRange {
    first_height: BlockHeight,
    tip_height: BlockHeight,
}

/// Builds the plan for `baseline` and advances `trees` through its predecessor.
///
/// Returns the plan and the first retained height.
fn baseline_build_plan(
    artifacts: &FixtureChainArtifacts,
    baseline: &CanonicalBaseline<'_>,
    tip: BlockId,
    trees: &mut FixtureCommitmentTrees<'_>,
) -> eyre::Result<(CanonicalStoreBuildPlan, BlockHeight)> {
    let raw_blob_retention = artifacts.chain.raw_blob_retention();
    let reorg_policy = baseline.reorg_policy()?;
    let Some(floor_height) = baseline.history_floor else {
        let first_block = artifacts.fixture_block(BlockHeight::new(1))?;
        let build_plan = CanonicalStoreBuildPlan::complete(
            trees.activations,
            first_block.block_time_seconds.saturating_sub(1),
            tip,
            raw_blob_retention,
            reorg_policy,
        )?;
        return Ok((build_plan, BlockHeight::new(1)));
    };
    ensure!(
        floor_height.value() > 0 && floor_height < tip.height,
        "a history floor must lie strictly between genesis and the baseline tip"
    );
    for height in 1..=floor_height.value() {
        let height = BlockHeight::new(height);
        trees.apply_cold(&artifacts.chain, height, artifacts.compact_block(height)?)?;
    }
    let floor_block = artifacts.fixture_block(floor_height)?;
    let predecessor = CommitmentTreeCheckpoint::new(
        BlockId::new(floor_height, floor_block.hash),
        floor_block.block_time_seconds,
        trees.frontiers()?,
    );
    let build_plan = CanonicalStoreBuildPlan::checkpointed(
        trees.activations,
        predecessor,
        tip,
        raw_blob_retention,
        reorg_policy,
    )?;
    let first_retained_height = floor_height
        .next()
        .ok_or_else(|| eyre!("the history floor height cannot advance"))?;
    Ok((build_plan, first_retained_height))
}

fn baseline_blocks(
    artifacts: &FixtureChainArtifacts,
    trees: &mut FixtureCommitmentTrees<'_>,
    range: BaselineRange,
    tree_state_checkpoint_selection: Option<TreeStateCheckpointSelection>,
) -> eyre::Result<Vec<CanonicalBuildBlock>> {
    let mut blocks = Vec::new();
    let mut checkpoint_tree_sizes = trees.accumulator.tip_metadata();
    for height in range.first_height.value()..=range.tip_height.value() {
        let height = BlockHeight::new(height);
        let tip_metadata =
            trees.apply_cold(&artifacts.chain, height, artifacts.compact_block(height)?)?;
        let checkpoint_required = height == range.tip_height
            || height.value().is_multiple_of(TREE_STATE_CHECKPOINT_STRIDE)
            || tree_state_checkpoint_selection.is_some_and(|selection| {
                selection.requires_checkpoint_since(checkpoint_tree_sizes, tip_metadata)
            });
        let checkpoint_frontiers = checkpoint_required.then(|| trees.frontiers()).transpose()?;
        if checkpoint_required {
            checkpoint_tree_sizes = tip_metadata;
        }
        blocks.push(artifacts.build_block(height, tip_metadata, checkpoint_frontiers)?);
    }
    Ok(blocks)
}

fn fixture_created_at(block: &FixtureBlock) -> UnixTimestampMillis {
    UnixTimestampMillis::new(u64::from(block.block_time_seconds).saturating_mul(1_000))
}

/// Every per-block artifact of one chain fixture, derived once.
struct FixtureChainArtifacts {
    chain: ChainFixture,
    transaction_rows: Vec<FixtureTransactionRows>,
    replay_envelopes: Vec<CanonicalBlockReplayEnvelope>,
    compact_blocks: Vec<CompactBlock>,
}

impl FixtureChainArtifacts {
    fn new(chain: &ChainFixture) -> eyre::Result<Self> {
        let chain = chain.clone().with_canonical_genesis_parent();
        Ok(Self {
            transaction_rows: chain.canonical_transaction_rows(),
            replay_envelopes: chain.block_replay_envelopes()?,
            compact_blocks: chain.compact_block_artifacts(),
            chain,
        })
    }

    fn block_index(&self, height: BlockHeight) -> eyre::Result<usize> {
        self.chain
            .blocks()
            .iter()
            .position(|block| block.height == height)
            .ok_or_else(|| eyre!("chain fixture has no block at height {}", height.value()))
    }

    fn fixture_block(&self, height: BlockHeight) -> eyre::Result<&FixtureBlock> {
        let index = self.block_index(height)?;
        self.chain
            .blocks()
            .get(index)
            .ok_or_else(|| eyre!("chain fixture has no block at height {}", height.value()))
    }

    fn compact_block(&self, height: BlockHeight) -> eyre::Result<&CompactBlock> {
        let index = self.block_index(height)?;
        self.compact_blocks
            .get(index)
            .ok_or_else(|| eyre!("chain fixture has no compact block at {}", height.value()))
    }

    /// Builds live or replacement blocks with their exact transition
    /// checkpoints, advancing `trees` through `heights`.
    fn live_blocks(
        &self,
        heights: BlockHeightRange,
        trees: &mut FixtureCommitmentTrees<'_>,
    ) -> eyre::Result<Vec<CanonicalLiveBlock>> {
        (heights.start.value()..=heights.end.value())
            .map(|height| {
                let height = BlockHeight::new(height);
                let tip_metadata =
                    trees.apply_live(&self.chain, height, self.compact_block(height)?)?;
                let frontiers = trees.frontiers()?;
                Ok(CanonicalLiveBlock {
                    block: self.build_block(height, tip_metadata, Some(frontiers))?,
                    subtree_roots: trees.completed_subtree_roots(),
                    created_at: fixture_created_at(self.fixture_block(height)?),
                })
            })
            .collect()
    }

    fn build_block(
        &self,
        height: BlockHeight,
        tip_metadata: ChainTipMetadata,
        checkpoint_frontiers: Option<CommitmentTreeFrontiers>,
    ) -> eyre::Result<CanonicalBuildBlock> {
        let index = self.block_index(height)?;
        let fixture_block = self.fixture_block(height)?;
        let replay_envelope =
            self.replay_envelopes.get(index).cloned().ok_or_else(|| {
                eyre!("chain fixture has no replay envelope at {}", height.value())
            })?;
        let compact_block = self.compact_block(height)?.clone();
        let facts = decode_canonical_block_replay(replay_envelope.as_bytes())
            .wrap_err_with(|| {
                format!(
                    "decode canonical fixture replay at height {}",
                    height.value()
                )
            })?
            .into_facts();
        let raw_blob_retention = self.chain.raw_blob_retention();
        let transaction_blobs = if raw_blob_retention.full_blocks() {
            self.block_transaction_blobs(fixture_block)?
        } else {
            Vec::new()
        };

        Ok(CanonicalBuildBlock {
            proof_input: None,
            facts,
            replay_envelope,
            compact_block,
            tip_metadata,
            tree_state_checkpoint: checkpoint_frontiers.map(|frontiers| {
                CommitmentTreeCheckpoint::new(
                    BlockId::new(height, fixture_block.hash),
                    fixture_block.block_time_seconds,
                    frontiers,
                )
            }),
            transaction_blobs,
            block_blob: raw_blob_retention
                .full_blocks()
                .then(|| fixture_block.block_blob_artifact()),
        })
    }

    fn block_transaction_blobs(
        &self,
        fixture_block: &FixtureBlock,
    ) -> eyre::Result<Vec<zinder_core::TransactionBlobArtifact>> {
        let mut block_transaction_rows = self
            .transaction_rows
            .iter()
            .filter(|rows| {
                rows.location.block_height == fixture_block.height
                    && rows.location.block_hash == fixture_block.hash
            })
            .collect::<Vec<_>>();
        block_transaction_rows.sort_by_key(|rows| rows.location.tx_index_in_block);
        block_transaction_rows
            .into_iter()
            .map(|rows| {
                rows.blob.clone().ok_or_else(|| {
                    eyre!(
                        "production canonical fixture transaction {:?} has no raw blob",
                        rows.location.transaction_id
                    )
                })
            })
            .collect()
    }
}

/// Commitment trees threaded through consecutive fixture blocks.
struct FixtureCommitmentTrees<'activations> {
    accumulator: CommitmentTreeAccumulator,
    activations: &'activations NetworkUpgradeActivations,
}

impl<'activations> FixtureCommitmentTrees<'activations> {
    fn after(
        height: BlockHeight,
        frontiers: &CommitmentTreeFrontiers,
        activations: &'activations NetworkUpgradeActivations,
    ) -> eyre::Result<Self> {
        Ok(Self {
            accumulator: CommitmentTreeAccumulator::from_validated_frontiers(
                height,
                frontiers,
                activations,
            )
            .map_err(|source| {
                eyre!(
                    "commitment trees after height {} cannot seed the fixture: {source}",
                    height.value()
                )
            })?,
            activations,
        })
    }

    /// Applies one cold baseline block and returns its declared tree sizes.
    fn apply_cold(
        &mut self,
        chain: &ChainFixture,
        height: BlockHeight,
        compact_block: &CompactBlock,
    ) -> eyre::Result<ChainTipMetadata> {
        let declared = declared_tip_metadata(compact_block);
        if let Some(frontiers) = chain.commitment_tree_frontiers_at(height) {
            ensure!(
                frontiers.tip_metadata() == declared,
                "declared commitment trees at height {} disagree with the compact block's chain metadata",
                height.value()
            );
            *self = Self::after(height, frontiers, self.activations)?;
            return Ok(declared);
        }
        if declared == self.accumulator.tip_metadata() {
            self.append(height, &CompactNoteCommitments::default())?;
        } else {
            self.append(height, &CompactNoteCommitments::of(compact_block))?;
        }
        ensure!(
            self.accumulator.tip_metadata() == declared,
            "compact block at height {} declares tree sizes its note commitments do not reach",
            height.value()
        );
        Ok(declared)
    }

    /// Applies one live block's note commitments, as the store re-derives them.
    fn apply_live(
        &mut self,
        chain: &ChainFixture,
        height: BlockHeight,
        compact_block: &CompactBlock,
    ) -> eyre::Result<ChainTipMetadata> {
        ensure!(
            chain.commitment_tree_frontiers_at(height).is_none(),
            "live block {} cannot declare its commitment trees; the store derives them",
            height.value()
        );
        self.append(height, &CompactNoteCommitments::of(compact_block))?;
        let declared = declared_tip_metadata(compact_block);
        ensure!(
            self.accumulator.tip_metadata() == declared,
            "live block {} note commitments do not reach its declared tree sizes",
            height.value()
        );
        Ok(declared)
    }

    fn append(
        &mut self,
        height: BlockHeight,
        commitments: &CompactNoteCommitments,
    ) -> eyre::Result<()> {
        self.accumulator
            .append_block_commitments(
                height,
                &commitments.sapling,
                &commitments.orchard,
                &commitments.ironwood,
            )
            .map_err(|source| {
                eyre!(
                    "note commitments at height {} cannot advance the fixture trees: {source}",
                    height.value()
                )
            })
    }

    /// Returns every subtree root completed since the trees were seeded.
    fn completed_subtree_roots(&self) -> Vec<CanonicalBuildSubtreeRoot> {
        self.accumulator
            .completed_subtree_roots()
            .iter()
            .map(|root| CanonicalBuildSubtreeRoot {
                protocol: root.protocol,
                subtree_index: root.subtree_index,
                root_hash: root.root_hash,
                completing_block_height: root.completing_block_height,
            })
            .collect()
    }

    /// Returns the frontiers of every pool active at the current height,
    /// as the production loader requires of each checkpoint.
    fn frontiers(&mut self) -> eyre::Result<CommitmentTreeFrontiers> {
        self.accumulator
            .validated_frontiers()
            .map_err(|source| eyre!("fixture commitment trees cannot be checkpointed: {source}"))
    }
}

fn declared_tip_metadata(compact_block: &CompactBlock) -> ChainTipMetadata {
    let metadata = compact_block.chain_metadata();
    ChainTipMetadata::new(
        metadata.sapling_commitment_tree_size,
        metadata.orchard_commitment_tree_size,
        metadata.ironwood_commitment_tree_size,
    )
}

/// Note commitments of one compact block, in wire order.
#[derive(Default)]
struct CompactNoteCommitments {
    sapling: Vec<[u8; 32]>,
    orchard: Vec<[u8; 32]>,
    ironwood: Vec<[u8; 32]>,
}

impl CompactNoteCommitments {
    fn of(compact_block: &CompactBlock) -> Self {
        let mut commitments = Self::default();
        for transaction in compact_block.transactions() {
            for output in &transaction.data.sapling_outputs {
                commitments.sapling.push(output.commitment);
            }
            for action in &transaction.data.orchard_actions {
                commitments.orchard.push(action.commitment);
            }
            for action in &transaction.data.ironwood_actions {
                commitments.ironwood.push(action.commitment);
            }
        }
        commitments
    }
}
