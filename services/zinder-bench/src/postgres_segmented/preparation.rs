//! Canonical block preparation for the segmented `PostgreSQL` arm.
//!
//! The arm prepares blocks the way the `RocksDB` canonical writer does, so a
//! build-time ratio compares the same work: block-local parsing runs on up to
//! `block_prepare_concurrency` blocking workers, then one ordered pass stamps
//! commitment-tree positions, appends every note commitment to the Sapling,
//! Orchard, and Ironwood trees, serializes checkpoint frontiers, and encodes
//! the compact block. Tree hashing runs on one thread, as the `RocksDB`
//! lifecycle's single tree-hashing worker does.

use std::num::NonZeroU32;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::stream::{self, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use zinder_core::{
    BlockHash, BlockHeight, CanonicalBlockFactsDigest, CanonicalBlockFactsDigestVersion,
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestBuilder,
    CanonicalBlockFactsSequenceDigestVersion, ChainTipMetadata, CommitmentTreeAccumulator,
    CommitmentTreeFrontiers, CompactBlockArtifact, CompletedSubtreeRoot, Network,
    NetworkUpgradeActivations, ShieldedProtocol, SubtreeRootArtifact,
};
use zinder_ingest::{
    CommitmentTreeSizes, PositionedCanonicalBlock, PreparedCanonicalBlock, RawBlobPolicy,
    position_canonical_block, prepare_canonical_block,
};
use zinder_source::{
    NodeSource, SourceBlock, SourceChainCursor, SourceChainSegmentLimits, SourceChainUpdate,
};
use zinder_store::{RawBlockTransactionSlice, TREE_STATE_CHECKPOINT_STRIDE};

use crate::canonical_fixture_replay::{
    CANONICAL_FIXTURE_REPLAY_PLAN_FILE_NAME, CanonicalFixtureReplayFrontierSet,
    CanonicalFixtureReplayPlan, decode_lowercase_32_byte_hex,
};
use crate::error::BenchError;
use crate::fixture::{FixtureManifest, FixtureNodeSource};
use crate::preparation_stages::PreparationStageSeconds;

use super::database::candidate_error;
use super::segment_builder::{
    PreparedSegmentedBlock, encode_compact_block_for_tail, extract_consensus_tx_slices,
};

const STREAM_FETCH_WINDOW_BLOCKS: u32 = 64;
const STREAM_SOURCE_RESPONSE_CAP_BYTES: u64 = 256 * 1024 * 1024;

/// Canonical `finalState` frontier bytes persisted with one tree-state checkpoint.
///
/// A pool is `None` before it activates or when commitment-tree hashing is
/// not performed.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CheckpointFrontierBytes {
    /// Sapling frontier.
    pub sapling: Option<Vec<u8>>,
    /// Orchard frontier.
    pub orchard: Option<Vec<u8>>,
    /// Ironwood frontier.
    pub ironwood: Option<Vec<u8>>,
}

impl From<&CommitmentTreeFrontiers> for CheckpointFrontierBytes {
    fn from(frontiers: &CommitmentTreeFrontiers) -> Self {
        Self {
            sapling: frontiers.sapling().map(|f| f.final_state_bytes().to_vec()),
            orchard: frontiers.orchard().map(|f| f.final_state_bytes().to_vec()),
            ironwood: frontiers.ironwood().map(|f| f.final_state_bytes().to_vec()),
        }
    }
}

/// Transaction, checkpoint, and subtree-root rows a persisted chain already holds.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PersistedChainTotals {
    /// `transaction_location` rows.
    pub transactions: u64,
    /// `tree_state_checkpoint` rows.
    pub tree_state_checkpoints: u64,
    /// `subtree_root` rows.
    pub subtree_roots: u64,
}

/// Heights at which a tree-state checkpoint row is written.
///
/// Every `TREE_STATE_CHECKPOINT_STRIDE` multiple and the build tip carry a
/// checkpoint, matching the `RocksDB` lifecycle's `cadence-and-tip` coverage;
/// tip-followed blocks carry one each, as live `RocksDB` blocks do.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CheckpointPolicy {
    /// Build tip that always carries a checkpoint.
    pub build_tip: Option<BlockHeight>,
    /// First tip-followed height; this and every later height carry a checkpoint.
    pub every_block_from: Option<BlockHeight>,
}

impl CheckpointPolicy {
    /// Returns whether `height` carries a tree-state checkpoint row.
    #[must_use]
    pub fn wants_checkpoint(self, height: BlockHeight) -> bool {
        height.value().is_multiple_of(TREE_STATE_CHECKPOINT_STRIDE)
            || self.build_tip == Some(height)
            || self.every_block_from.is_some_and(|first| height >= first)
    }
}

/// Wall time spent in each preparation stage, summed over prepared blocks.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PreparationTimers {
    /// Reading and decoding fixture segments.
    pub fixture_read: Duration,
    /// Wall time of the parallel block-local parse windows.
    pub block_parse_wall: Duration,
    /// Extracting note commitments from compact transactions.
    pub commitment_extract: Duration,
    /// Stamping commitment-tree positions.
    pub position: Duration,
    /// Appending note commitments to the commitment trees.
    pub tree_hashing_append: Duration,
    /// Serializing and cross-checking checkpoint frontiers.
    pub tree_hashing_checkpoint: Duration,
    /// Encoding compact blocks and raw transaction slices.
    pub compact_block_encode: Duration,
    /// Blocks positioned.
    pub blocks: u64,
}

fn timed_stage(stage: &str, duration: Duration, samples: u64) -> PreparationStageSeconds {
    PreparationStageSeconds::new(stage, duration.as_secs_f64(), samples)
}

impl PreparationTimers {
    fn merge(&mut self, other: Self) {
        self.fixture_read += other.fixture_read;
        self.block_parse_wall += other.block_parse_wall;
        self.commitment_extract += other.commitment_extract;
        self.position += other.position;
        self.tree_hashing_append += other.tree_hashing_append;
        self.tree_hashing_checkpoint += other.tree_hashing_checkpoint;
        self.compact_block_encode += other.compact_block_encode;
        self.blocks = self.blocks.saturating_add(other.blocks);
    }

    /// Lists the timed stages with the vocabulary the `RocksDB` loader uses.
    #[must_use]
    pub fn stages(&self, hashes_commitment_trees: bool) -> Vec<PreparationStageSeconds> {
        let mut stages = vec![
            timed_stage("fixture_read", self.fixture_read, self.blocks),
            timed_stage("block_parse_wall", self.block_parse_wall, self.blocks),
            timed_stage("position", self.position, self.blocks),
            timed_stage(
                "compact_block_encode",
                self.compact_block_encode,
                self.blocks,
            ),
        ];
        if hashes_commitment_trees {
            stages.extend([
                timed_stage("commitment_extract", self.commitment_extract, self.blocks),
                timed_stage("tree_hashing_append", self.tree_hashing_append, self.blocks),
                timed_stage(
                    "tree_hashing_checkpoint",
                    self.tree_hashing_checkpoint,
                    self.blocks,
                ),
            ]);
        }
        stages
    }
}

/// Commitment-tree position and optional trees carried through ordered positioning.
#[derive(Clone, Debug)]
struct PositioningState {
    tree_sizes: CommitmentTreeSizes,
    commitment_trees: Option<CommitmentTreeAccumulator>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedTreeAccumulatorAnchor {
    tip_height: u32,
    frontiers: CanonicalFixtureReplayFrontierSet,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedLiveTailBaseAnchor {
    sequence_version: u32,
    sequence_block_count: u64,
    sequence_digest_hex: String,
    total_tx_count: u64,
    total_checkpoint_count: u64,
    total_subtree_root_count: u64,
    last_block_meta: Option<(u32, String, String)>,
    sapling_tree_size: u32,
    orchard_tree_size: u32,
    ironwood_tree_size: u32,
    commitment_trees: Option<PersistedTreeAccumulatorAnchor>,
}

struct PositionedOutcome {
    prepared: PreparedSegmentedBlock,
    facts_digest: CanonicalBlockFactsDigest,
    completed_roots: Vec<CompletedSubtreeRoot>,
    pre_block_positioning: Option<PositioningState>,
}

#[derive(Clone, Copy)]
struct PositionContext {
    full_blocks: bool,
    checkpoint_policy: CheckpointPolicy,
    capture_pre_block_checkpoints: bool,
}

/// Point-in-time [`StreamingPrepareState`] snapshot captured before a live-tail
/// block is prepared, so a rollback restores digests, counts, subtree roots,
/// and tree state to the fork.
#[derive(Clone, Debug)]
pub struct PrepareStateCheckpoint {
    sequence_builder: CanonicalBlockFactsSequenceDigestBuilder,
    run_sequence_builder: CanonicalBlockFactsSequenceDigestBuilder,
    total_tx_count: u64,
    total_checkpoint_count: u64,
    total_subtree_root_count: u64,
    first_block_meta: Option<(BlockHeight, BlockHash, BlockHash)>,
    last_block_meta: Option<(BlockHeight, BlockHash, BlockHash)>,
    derived_subtree_roots_len: usize,
    positioning: PositioningState,
}

impl PrepareStateCheckpoint {
    /// Serializes this checkpoint as the durable base anchor of a live tail
    /// after all blocks prior to it are settled.
    pub fn to_live_tail_base_anchor_json(&self) -> Result<String, BenchError> {
        serialize_live_tail_base_anchor(
            &self.sequence_builder,
            (
                self.total_tx_count,
                self.total_checkpoint_count,
                self.total_subtree_root_count,
            ),
            self.last_block_meta,
            &self.positioning,
        )
    }
}

/// Incremental block-preparation accumulator shared across bulk streaming and tip-follow.
pub struct StreamingPrepareState {
    /// Network consensus upgrade schedule.
    pub activations: NetworkUpgradeActivations,
    /// Whether `ZSBLKB01` raw block slicing is enabled.
    pub full_blocks: bool,
    /// First chain height of the build.
    pub first_height: BlockHeight,
    run_start_height: BlockHeight,
    /// Streaming sequence digest builder updated per connected block.
    pub sequence_builder: CanonicalBlockFactsSequenceDigestBuilder,
    /// Sequence digest over only the blocks this state prepared; it differs
    /// from `sequence_builder` when that one resumed from a persisted prefix.
    pub run_sequence_builder: CanonicalBlockFactsSequenceDigestBuilder,
    /// Total canonical transactions processed so far.
    pub total_tx_count: u64,
    /// Total tree-state checkpoint rows produced so far.
    pub total_checkpoint_count: u64,
    /// Total subtree roots committed through the last prepared block.
    pub total_subtree_root_count: u64,
    /// First block identity (`height`, `hash`, `previous_hash`).
    pub first_block_meta: Option<(BlockHeight, BlockHash, BlockHash)>,
    /// Most recent block identity (`height`, `hash`, `previous_hash`).
    pub last_block_meta: Option<(BlockHeight, BlockHash, BlockHash)>,
    /// Subtree roots the hashed blocks completed, in completion order.
    pub derived_subtree_roots: Vec<CompletedSubtreeRoot>,
    /// Summed stage timings.
    pub timers: PreparationTimers,
    manifest_subtree_roots: Vec<SubtreeRootArtifact>,
    capture_pre_block_checkpoints: bool,
    block_prepare_concurrency: NonZeroU32,
    checkpoint_policy: CheckpointPolicy,
    positioning: PositioningState,
}

impl StreamingPrepareState {
    /// Initializes an accumulator rooted at `first_height` with empty tree
    /// positions, no commitment-tree hashing, and one preparation worker.
    #[must_use]
    pub fn new(
        activations: NetworkUpgradeActivations,
        full_blocks: bool,
        first_height: BlockHeight,
    ) -> Self {
        Self {
            activations,
            full_blocks,
            first_height,
            run_start_height: first_height,
            sequence_builder: CanonicalBlockFactsSequenceDigestBuilder::new(
                CanonicalBlockFactsSequenceDigestVersion::CURRENT,
            ),
            run_sequence_builder: CanonicalBlockFactsSequenceDigestBuilder::new(
                CanonicalBlockFactsSequenceDigestVersion::CURRENT,
            ),
            total_tx_count: 0,
            total_checkpoint_count: 0,
            total_subtree_root_count: 0,
            first_block_meta: None,
            last_block_meta: None,
            derived_subtree_roots: Vec::new(),
            timers: PreparationTimers::default(),
            manifest_subtree_roots: Vec::new(),
            capture_pre_block_checkpoints: false,
            block_prepare_concurrency: NonZeroU32::MIN,
            checkpoint_policy: CheckpointPolicy::default(),
            positioning: PositioningState {
                tree_sizes: CommitmentTreeSizes::default(),
                commitment_trees: None,
            },
        }
    }

    /// Supplies the manifest's subtree roots so non-hashing builds attach each
    /// completing block's roots onto its prepared block.
    #[must_use]
    pub fn with_manifest_subtree_roots(mut self, roots: Vec<SubtreeRootArtifact>) -> Self {
        self.manifest_subtree_roots = roots;
        self
    }

    /// Initializes the running `total_subtree_root_count` from roots already
    /// persisted before the first prepared block.
    #[must_use]
    pub const fn with_preexisting_subtree_root_count(mut self, count: u64) -> Self {
        self.total_subtree_root_count = count;
        self
    }

    /// Sets the first height belonging to this run's `run_sequence_builder`
    /// and `derived_subtree_roots`, so replayed rolled-back build blocks below
    /// it only update full-chain state.
    #[must_use]
    pub const fn with_run_start_height(mut self, run_start_height: BlockHeight) -> Self {
        self.run_start_height = run_start_height;
        self
    }

    /// Controls whether `prepare_window` retains a [`PrepareStateCheckpoint`]
    /// snapshot on each prepared block for live-tail rollback.
    pub const fn set_capture_pre_block_checkpoints(&mut self, capture: bool) {
        self.capture_pre_block_checkpoints = capture;
    }

    /// Returns whether `with_manifest_subtree_roots` was already configured.
    #[must_use]
    pub const fn has_manifest_subtree_roots(&self) -> bool {
        !self.manifest_subtree_roots.is_empty()
    }

    /// Captures the current preparation state for a future rollback.
    #[must_use]
    pub fn checkpoint(&self) -> PrepareStateCheckpoint {
        PrepareStateCheckpoint {
            sequence_builder: self.sequence_builder.clone(),
            run_sequence_builder: self.run_sequence_builder.clone(),
            total_tx_count: self.total_tx_count,
            total_checkpoint_count: self.total_checkpoint_count,
            total_subtree_root_count: self.total_subtree_root_count,
            first_block_meta: self.first_block_meta,
            last_block_meta: self.last_block_meta,
            derived_subtree_roots_len: self.derived_subtree_roots.len(),
            positioning: self.positioning.clone(),
        }
    }

    /// Restores preparation state to `checkpoint` captured before a discarded fork.
    pub fn restore(&mut self, checkpoint: PrepareStateCheckpoint) {
        self.sequence_builder = checkpoint.sequence_builder;
        self.run_sequence_builder = checkpoint.run_sequence_builder;
        self.total_tx_count = checkpoint.total_tx_count;
        self.total_checkpoint_count = checkpoint.total_checkpoint_count;
        self.total_subtree_root_count = checkpoint.total_subtree_root_count;
        self.first_block_meta = checkpoint.first_block_meta;
        self.last_block_meta = checkpoint.last_block_meta;
        self.derived_subtree_roots
            .truncate(checkpoint.derived_subtree_roots_len);
        self.positioning = checkpoint.positioning;
    }

    /// Serializes the current preparation state as the base anchor right before
    /// the unsealed live tail.
    pub fn to_live_tail_base_anchor_json(&self) -> Result<String, BenchError> {
        serialize_live_tail_base_anchor(
            &self.sequence_builder,
            (
                self.total_tx_count,
                self.total_checkpoint_count,
                self.total_subtree_root_count,
            ),
            self.last_block_meta,
            &self.positioning,
        )
    }

    /// Reconstructs preparation state at the persisted live-tail base anchor,
    /// ready to replay the persisted live-tail blocks and capture pre-block
    /// rollback checkpoints on each of them.
    pub fn from_live_tail_base_anchor_json(
        anchor_json: &str,
        activations: NetworkUpgradeActivations,
        full_blocks: bool,
        first_height: BlockHeight,
        concurrency: NonZeroU32,
    ) -> Result<Self, BenchError> {
        let anchor: PersistedLiveTailBaseAnchor = serde_json::from_str(anchor_json)
            .map_err(|err| candidate_error(format!("decode live-tail base anchor: {err}")))?;
        if anchor.sequence_version
            != u32::from(CanonicalBlockFactsSequenceDigestVersion::V1.value())
        {
            return Err(candidate_error(format!(
                "unsupported live-tail base anchor sequence_version {}",
                anchor.sequence_version
            )));
        }
        let digest_bytes = decode_lowercase_32_byte_hex(
            &anchor.sequence_digest_hex,
            "live_tail_base_anchor_json.sequence_digest_hex",
        )?;
        let prefix = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::V1,
            anchor.sequence_block_count,
            digest_bytes,
        );
        let last_block_meta = decode_anchor_last_block_meta(anchor.last_block_meta)?;
        let expected_tip_metadata = ChainTipMetadata::new(
            anchor.sapling_tree_size,
            anchor.orchard_tree_size,
            anchor.ironwood_tree_size,
        );
        let commitment_trees = decode_anchor_commitment_trees(
            anchor.commitment_trees,
            expected_tip_metadata,
            &activations,
        )?;
        Ok(Self {
            activations,
            full_blocks,
            first_height,
            run_start_height: first_height,
            sequence_builder: CanonicalBlockFactsSequenceDigestBuilder::resume_from_prefix(prefix),
            run_sequence_builder: CanonicalBlockFactsSequenceDigestBuilder::new(
                CanonicalBlockFactsSequenceDigestVersion::CURRENT,
            ),
            total_tx_count: anchor.total_tx_count,
            total_checkpoint_count: anchor.total_checkpoint_count,
            total_subtree_root_count: anchor.total_subtree_root_count,
            first_block_meta: None,
            last_block_meta,
            derived_subtree_roots: Vec::new(),
            timers: PreparationTimers::default(),
            manifest_subtree_roots: Vec::new(),
            capture_pre_block_checkpoints: true,
            block_prepare_concurrency: concurrency,
            checkpoint_policy: CheckpointPolicy::default(),
            positioning: PositioningState {
                tree_sizes: CommitmentTreeSizes::from_tip_metadata(expected_tip_metadata),
                commitment_trees,
            },
        })
    }

    /// Replays one persisted live-tail block onto an attached base state,
    /// capturing its `pre_block_checkpoint` for future rollbacks without
    /// altering `run_sequence_builder`, `first_block_meta`, or `derived_subtree_roots`.
    pub fn replay_persisted_live_tail_block(
        &mut self,
        block: &mut PreparedSegmentedBlock,
        has_persisted_checkpoint: bool,
        persisted_completed_roots: Vec<SubtreeRootArtifact>,
    ) -> Result<(), BenchError> {
        verify_live_tail_replay_contiguity(self.first_height, self.last_block_meta, block)?;
        let pre_block_checkpoint = self.checkpoint();
        let meta = block.compact_block.chain_metadata();
        let tip_metadata = ChainTipMetadata::new(
            meta.sapling_commitment_tree_size,
            meta.orchard_commitment_tree_size,
            meta.ironwood_commitment_tree_size,
        );
        if let Some(trees) = self.positioning.commitment_trees.as_mut() {
            let commitments = block_commitments(&block.compact_block);
            trees
                .append_block_commitments(
                    block.height,
                    &commitments.sapling,
                    &commitments.orchard,
                    &commitments.ironwood,
                )
                .map_err(|err| candidate_error(format!("replay live-tail commitments: {err}")))?;
            if trees.tip_metadata() != tip_metadata {
                return Err(candidate_error(format!(
                    "replayed live-tail tree sizes diverged at height {}",
                    block.height.value()
                )));
            }
        }
        self.positioning.tree_sizes = CommitmentTreeSizes::from_tip_metadata(tip_metadata);
        let facts_digest = block.facts.digest(CanonicalBlockFactsDigestVersion::V1);
        self.sequence_builder
            .try_append(facts_digest)
            .map_err(|err| candidate_error(format!("replay live-tail sequence digest: {err}")))?;
        self.total_tx_count = self
            .total_tx_count
            .saturating_add(u64::try_from(block.facts.transactions.len()).unwrap_or(0));
        if has_persisted_checkpoint {
            self.total_checkpoint_count = self.total_checkpoint_count.saturating_add(1);
        }
        let added_roots = u64::try_from(persisted_completed_roots.len()).unwrap_or(0);
        self.total_subtree_root_count = self.total_subtree_root_count.saturating_add(added_roots);
        self.last_block_meta = Some((block.height, block.block_hash, block.previous_block_hash));
        block.completed_subtree_roots = persisted_completed_roots;
        block.pre_block_checkpoint = Some(pre_block_checkpoint);
        Ok(())
    }

    /// Returns the cross-checked frontiers of the commitment-tree accumulator
    /// when commitment-tree hashing is enabled.
    pub fn cross_checked_frontiers(&self) -> Result<Option<CommitmentTreeFrontiers>, BenchError> {
        self.positioning
            .commitment_trees
            .as_ref()
            .map(|trees| {
                let mut cloned = trees.clone();
                cloned
                    .cross_checked_frontiers()
                    .map_err(|err| candidate_error(format!("cross-check tree frontiers: {err}")))
            })
            .transpose()
    }

    /// Hashes every later block into `trees`, positioned after `tree_sizes`.
    #[must_use]
    pub fn with_commitment_trees(
        mut self,
        trees: CommitmentTreeAccumulator,
        tree_sizes: CommitmentTreeSizes,
    ) -> Self {
        self.positioning = PositioningState {
            tree_sizes,
            commitment_trees: Some(trees),
        };
        self
    }

    /// Continues a persisted chain whose blocks this state did not prepare:
    /// the chain digest resumes from `prefix`, the transaction and checkpoint
    /// totals start from the persisted counts, and `last_block` is its tip.
    #[must_use]
    pub const fn resuming_after(
        mut self,
        prefix: CanonicalBlockFactsSequenceDigest,
        persisted: PersistedChainTotals,
        last_block: (BlockHeight, BlockHash, BlockHash),
    ) -> Self {
        self.sequence_builder =
            CanonicalBlockFactsSequenceDigestBuilder::resume_from_prefix(prefix);
        self.total_tx_count = persisted.transactions;
        self.total_checkpoint_count = persisted.tree_state_checkpoints;
        self.total_subtree_root_count = persisted.subtree_roots;
        self.last_block_meta = Some(last_block);
        self
    }

    /// Positions every later block after `tree_sizes` without hashing.
    #[must_use]
    pub const fn with_tree_sizes(mut self, tree_sizes: CommitmentTreeSizes) -> Self {
        self.positioning.tree_sizes = tree_sizes;
        self
    }

    /// Parses up to `concurrency` blocks at once.
    #[must_use]
    pub const fn with_block_prepare_concurrency(mut self, concurrency: NonZeroU32) -> Self {
        self.block_prepare_concurrency = concurrency;
        self
    }

    /// Sets the heights that carry tree-state checkpoint rows.
    #[must_use]
    pub const fn with_checkpoint_policy(mut self, policy: CheckpointPolicy) -> Self {
        self.checkpoint_policy = policy;
        self
    }

    /// Returns whether note commitments are hashed into commitment trees.
    #[must_use]
    pub const fn hashes_commitment_trees(&self) -> bool {
        self.positioning.commitment_trees.is_some()
    }

    /// Returns the configured block-local preparation concurrency.
    #[must_use]
    pub const fn block_prepare_concurrency(&self) -> NonZeroU32 {
        self.block_prepare_concurrency
    }

    /// Returns the running commitment-tree sizes after the last prepared block.
    #[must_use]
    pub const fn tree_sizes(&self) -> CommitmentTreeSizes {
        self.positioning.tree_sizes
    }

    const fn position_context(&self, capture_pre_block_checkpoints: bool) -> PositionContext {
        PositionContext {
            full_blocks: self.full_blocks,
            checkpoint_policy: self.checkpoint_policy,
            capture_pre_block_checkpoints,
        }
    }

    /// Prepares one [`SourceBlock`] on the calling thread.
    pub fn prepare_source_block(
        &mut self,
        source_block: &SourceBlock,
    ) -> Result<PreparedSegmentedBlock, BenchError> {
        let parsed = parse_one(source_block, &self.activations, self.full_blocks)?;
        let context = self.position_context(true);
        let mut timers = PreparationTimers::default();
        let outcome = position_one(&mut self.positioning, parsed, context, &mut timers)?;
        self.timers.merge(timers);
        self.apply_outcome(outcome)
    }

    /// Prepares one [`SourceBlock`] on a blocking worker, moving the trees in
    /// and back, so Tokio workers stay responsive for concurrent readers.
    pub async fn prepare_source_block_blocking(
        &mut self,
        source_block: SourceBlock,
    ) -> Result<PreparedSegmentedBlock, BenchError> {
        let mut outcomes = self.prepare_window_inner(vec![source_block], true).await?;
        outcomes
            .pop()
            .ok_or_else(|| candidate_error("tip block preparation returned no block"))
    }

    /// Parses `blocks` concurrently, then positions and hashes them in order.
    pub async fn prepare_window(
        &mut self,
        blocks: Vec<SourceBlock>,
    ) -> Result<Vec<PreparedSegmentedBlock>, BenchError> {
        self.prepare_window_inner(blocks, self.capture_pre_block_checkpoints)
            .await
    }

    async fn prepare_window_inner(
        &mut self,
        blocks: Vec<SourceBlock>,
        capture_checkpoints: bool,
    ) -> Result<Vec<PreparedSegmentedBlock>, BenchError> {
        let parse_started = Instant::now();
        let parsed = parse_window(
            blocks,
            &self.activations,
            self.full_blocks,
            self.block_prepare_concurrency,
        )
        .await?;
        self.timers.block_parse_wall += parse_started.elapsed();
        let positioning = self.positioning.clone();
        let context = self.position_context(capture_checkpoints);
        let (positioning, timers, outcomes) =
            tokio::task::spawn_blocking(move || position_window(positioning, parsed, context))
                .await
                .map_err(|err| {
                    candidate_error(format!("block positioning worker failed: {err}"))
                })??;
        self.positioning = positioning;
        self.timers.merge(timers);
        outcomes
            .into_iter()
            .map(|outcome| self.apply_outcome(outcome))
            .collect()
    }

    fn apply_outcome(
        &mut self,
        mut outcome: PositionedOutcome,
    ) -> Result<PreparedSegmentedBlock, BenchError> {
        let pre_block_checkpoint =
            outcome
                .pre_block_positioning
                .map(|pre_positioning| PrepareStateCheckpoint {
                    sequence_builder: self.sequence_builder.clone(),
                    run_sequence_builder: self.run_sequence_builder.clone(),
                    total_tx_count: self.total_tx_count,
                    total_checkpoint_count: self.total_checkpoint_count,
                    total_subtree_root_count: self.total_subtree_root_count,
                    first_block_meta: self.first_block_meta,
                    last_block_meta: self.last_block_meta,
                    derived_subtree_roots_len: self.derived_subtree_roots.len(),
                    positioning: pre_positioning,
                });
        let completed_subtree_roots: Vec<SubtreeRootArtifact> = if self.hashes_commitment_trees() {
            outcome
                .completed_roots
                .iter()
                .map(|root| {
                    SubtreeRootArtifact::new(
                        root.protocol,
                        root.subtree_index,
                        root.root_hash,
                        root.completing_block_height,
                        outcome.prepared.block_hash,
                    )
                })
                .collect()
        } else {
            self.manifest_subtree_roots
                .iter()
                .filter(|root| {
                    root.completing_block_height == outcome.prepared.height
                        && root.completing_block_hash == outcome.prepared.block_hash
                })
                .cloned()
                .collect()
        };
        let added_roots = u64::try_from(completed_subtree_roots.len()).unwrap_or(0);
        outcome.prepared.completed_subtree_roots = completed_subtree_roots;
        outcome.prepared.pre_block_checkpoint = pre_block_checkpoint;

        self.sequence_builder
            .try_append(outcome.facts_digest)
            .map_err(|err| candidate_error(format!("sequence builder append: {err}")))?;
        self.total_tx_count = self
            .total_tx_count
            .saturating_add(u64::try_from(outcome.prepared.facts.transactions.len()).unwrap_or(0));
        if outcome.prepared.tree_state_checkpoint.is_some() {
            self.total_checkpoint_count = self.total_checkpoint_count.saturating_add(1);
        }
        self.total_subtree_root_count = self.total_subtree_root_count.saturating_add(added_roots);
        let meta = (
            outcome.prepared.height,
            outcome.prepared.block_hash,
            outcome.prepared.previous_block_hash,
        );
        if outcome.prepared.height >= self.run_start_height {
            self.run_sequence_builder
                .try_append(outcome.facts_digest)
                .map_err(|err| candidate_error(format!("run sequence builder append: {err}")))?;
            self.derived_subtree_roots.extend(outcome.completed_roots);
            if self.first_block_meta.is_none() {
                self.first_block_meta = Some(meta);
            }
        }
        self.last_block_meta = Some(meta);
        Ok(outcome.prepared)
    }
}

fn serialize_live_tail_base_anchor(
    sequence_builder: &CanonicalBlockFactsSequenceDigestBuilder,
    counts: (u64, u64, u64),
    last_block_meta: Option<(BlockHeight, BlockHash, BlockHash)>,
    positioning: &PositioningState,
) -> Result<String, BenchError> {
    let sequence_digest = sequence_builder.clone().finish();
    let commitment_trees = positioning
        .commitment_trees
        .as_ref()
        .map(|trees| {
            let mut cloned = trees.clone();
            let frontiers = cloned.cross_checked_frontiers().map_err(|err| {
                candidate_error(format!("snapshot live-tail base frontiers: {err}"))
            })?;
            Ok::<_, BenchError>(PersistedTreeAccumulatorAnchor {
                tip_height: cloned.tip_height().value(),
                frontiers: CanonicalFixtureReplayFrontierSet::from_frontiers(&frontiers),
            })
        })
        .transpose()?;
    let encoded_last_meta = last_block_meta.map(|(height, block_hash, prev_hash)| {
        (
            height.value(),
            hex::encode(block_hash.as_bytes()),
            hex::encode(prev_hash.as_bytes()),
        )
    });
    let anchor = PersistedLiveTailBaseAnchor {
        sequence_version: u32::from(CanonicalBlockFactsSequenceDigestVersion::V1.value()),
        sequence_block_count: sequence_digest.block_count(),
        sequence_digest_hex: hex::encode(sequence_digest.as_bytes()),
        total_tx_count: counts.0,
        total_checkpoint_count: counts.1,
        total_subtree_root_count: counts.2,
        last_block_meta: encoded_last_meta,
        sapling_tree_size: positioning.tree_sizes.sapling,
        orchard_tree_size: positioning.tree_sizes.orchard,
        ironwood_tree_size: positioning.tree_sizes.ironwood,
        commitment_trees,
    };
    serde_json::to_string(&anchor)
        .map_err(|err| candidate_error(format!("encode live-tail base anchor: {err}")))
}

fn decode_anchor_last_block_meta(
    encoded: Option<(u32, String, String)>,
) -> Result<Option<(BlockHeight, BlockHash, BlockHash)>, BenchError> {
    encoded
        .map(|(height, hash_hex, prev_hex)| {
            let block_hash = BlockHash::from_bytes(decode_lowercase_32_byte_hex(
                &hash_hex,
                "live_tail_base_anchor_json.last_block_meta.hash",
            )?);
            let prev_hash = BlockHash::from_bytes(decode_lowercase_32_byte_hex(
                &prev_hex,
                "live_tail_base_anchor_json.last_block_meta.previous_hash",
            )?);
            Ok((BlockHeight::new(height), block_hash, prev_hash))
        })
        .transpose()
}

fn decode_anchor_commitment_trees(
    anchor: Option<PersistedTreeAccumulatorAnchor>,
    expected_tip_metadata: ChainTipMetadata,
    activations: &NetworkUpgradeActivations,
) -> Result<Option<CommitmentTreeAccumulator>, BenchError> {
    let Some(tree_anchor) = anchor else {
        return Ok(None);
    };
    let frontiers = tree_anchor
        .frontiers
        .decode_frontiers("live_tail_base_anchor_json.commitment_trees")?;
    let trees = CommitmentTreeAccumulator::from_validated_frontiers(
        BlockHeight::new(tree_anchor.tip_height),
        &frontiers,
        activations,
    )
    .map_err(|err| candidate_error(format!("seed anchored commitment trees: {err}")))?;
    if trees.tip_metadata() != expected_tip_metadata {
        return Err(candidate_error(
            "live_tail_base_anchor_json tree sizes disagree with anchored frontiers",
        ));
    }
    Ok(Some(trees))
}

fn verify_live_tail_replay_contiguity(
    first_height: BlockHeight,
    last_block_meta: Option<(BlockHeight, BlockHash, BlockHash)>,
    block: &PreparedSegmentedBlock,
) -> Result<(), BenchError> {
    if block.height != block.facts.block_header.height
        || block.block_hash != block.facts.block_header.block_hash
        || block.previous_block_hash != block.facts.block_header.parent_hash
    {
        return Err(candidate_error(format!(
            "live-tail block {} facts header disagrees with live-tail columns",
            block.height.value()
        )));
    }
    match last_block_meta {
        Some((prev_h, prev_hash, _)) => {
            if prev_h.next() != Some(block.height) || block.previous_block_hash != prev_hash {
                return Err(candidate_error(format!(
                    "live-tail block {} does not continue {} ({})",
                    block.height.value(),
                    prev_h.value(),
                    hex::encode(prev_hash.as_bytes()),
                )));
            }
        }
        None if block.height != first_height => {
            return Err(candidate_error(format!(
                "unsettled live-tail starts at {} instead of {}",
                block.height.value(),
                first_height.value(),
            )));
        }
        None => {}
    }
    Ok(())
}

fn raw_blob_policy(full_blocks: bool) -> RawBlobPolicy {
    if full_blocks {
        RawBlobPolicy::All
    } else {
        RawBlobPolicy::None
    }
}

/// Recovers the per-transaction byte ranges of one stored raw block by
/// parsing it again, for a live-tail block an earlier run prepared.
pub(super) fn raw_block_transaction_slices(
    network: Network,
    activations: &NetworkUpgradeActivations,
    height: BlockHeight,
    raw_block_bytes: &[u8],
) -> Result<Vec<RawBlockTransactionSlice>, BenchError> {
    let source_block = SourceBlock::from_raw_block_bytes(network, height, raw_block_bytes)
        .map_err(|err| {
            candidate_error(format!("parse stored raw block {}: {err}", height.value()))
        })?;
    let parsed = parse_one(&source_block, activations, true)?;
    extract_consensus_tx_slices(
        raw_block_bytes,
        &parsed.retained_raw_blobs.transaction_blobs,
    )
}

fn parse_one(
    source_block: &SourceBlock,
    activations: &NetworkUpgradeActivations,
    full_blocks: bool,
) -> Result<PreparedCanonicalBlock, BenchError> {
    prepare_canonical_block(source_block, activations, raw_blob_policy(full_blocks))
        .map_err(|err| candidate_error(format!("prepare canonical block: {err}")))
}

async fn parse_window(
    blocks: Vec<SourceBlock>,
    activations: &NetworkUpgradeActivations,
    full_blocks: bool,
    concurrency: NonZeroU32,
) -> Result<Vec<PreparedCanonicalBlock>, BenchError> {
    let activations = Arc::new(activations.clone());
    let in_flight = usize::try_from(concurrency.get()).unwrap_or(1).max(1);
    stream::iter(blocks)
        .map(|block| {
            let activations = Arc::clone(&activations);
            tokio::task::spawn_blocking(move || parse_one(&block, &activations, full_blocks))
        })
        .buffered(in_flight)
        .map(|joined| {
            joined.map_err(|err| candidate_error(format!("block parse worker failed: {err}")))?
        })
        .try_collect()
        .await
}

fn position_window(
    mut positioning: PositioningState,
    parsed: Vec<PreparedCanonicalBlock>,
    context: PositionContext,
) -> Result<(PositioningState, PreparationTimers, Vec<PositionedOutcome>), BenchError> {
    let mut timers = PreparationTimers::default();
    let mut outcomes = Vec::with_capacity(parsed.len());
    for prepared in parsed {
        outcomes.push(position_one(
            &mut positioning,
            prepared,
            context,
            &mut timers,
        )?);
    }
    Ok((positioning, timers, outcomes))
}

struct BlockCommitments {
    sapling: Vec<[u8; 32]>,
    orchard: Vec<[u8; 32]>,
    ironwood: Vec<[u8; 32]>,
}

fn block_commitments(compact_block: &CompactBlockArtifact) -> BlockCommitments {
    let mut commitments = BlockCommitments {
        sapling: Vec::new(),
        orchard: Vec::new(),
        ironwood: Vec::new(),
    };
    for transaction in compact_block.transactions() {
        commitments.sapling.extend(
            transaction
                .data
                .sapling_outputs
                .iter()
                .map(|output| output.commitment),
        );
        commitments.orchard.extend(
            transaction
                .data
                .orchard_actions
                .iter()
                .map(|action| action.commitment),
        );
        commitments.ironwood.extend(
            transaction
                .data
                .ironwood_actions
                .iter()
                .map(|action| action.commitment),
        );
    }
    commitments
}

fn position_one(
    positioning: &mut PositioningState,
    prepared: PreparedCanonicalBlock,
    context: PositionContext,
    timers: &mut PreparationTimers,
) -> Result<PositionedOutcome, BenchError> {
    let pre_block_positioning = context
        .capture_pre_block_checkpoints
        .then(|| positioning.clone());
    let height = prepared.facts.block_header.height;
    let extract_started = Instant::now();
    let commitments = positioning
        .commitment_trees
        .is_some()
        .then(|| block_commitments(&prepared.partial_compact_block));
    timers.commitment_extract += extract_started.elapsed();
    let position_started = Instant::now();
    let positioned = position_canonical_block(prepared, &mut positioning.tree_sizes)
        .map_err(|err| candidate_error(format!("position canonical block: {err}")))?;
    timers.position += position_started.elapsed();
    let wants_checkpoint = context.checkpoint_policy.wants_checkpoint(height);
    let (tree_state_checkpoint, completed_roots) =
        match (positioning.commitment_trees.as_mut(), commitments) {
            (Some(trees), Some(commitments)) => {
                let hashed = hash_block(trees, height, &commitments, wants_checkpoint, timers)?;
                if trees.tip_metadata() != positioned.tip_metadata {
                    return Err(candidate_error(format!(
                        "commitment tree sizes diverged from compact-block positions at height {}",
                        height.value()
                    )));
                }
                hashed
            }
            _ => (
                wants_checkpoint.then(CheckpointFrontierBytes::default),
                Vec::new(),
            ),
        };
    timers.blocks = timers.blocks.saturating_add(1);
    let encode_started = Instant::now();
    let prepared = finish_segmented_block(positioned, tree_state_checkpoint, context.full_blocks)?;
    timers.compact_block_encode += encode_started.elapsed();
    let facts_digest = prepared.facts.digest(CanonicalBlockFactsDigestVersion::V1);
    Ok(PositionedOutcome {
        prepared,
        facts_digest,
        completed_roots,
        pre_block_positioning,
    })
}

type HashedBlock = (Option<CheckpointFrontierBytes>, Vec<CompletedSubtreeRoot>);

fn hash_block(
    trees: &mut CommitmentTreeAccumulator,
    height: BlockHeight,
    commitments: &BlockCommitments,
    wants_checkpoint: bool,
    timers: &mut PreparationTimers,
) -> Result<HashedBlock, BenchError> {
    let append_started = Instant::now();
    trees
        .append_block_commitments(
            height,
            &commitments.sapling,
            &commitments.orchard,
            &commitments.ironwood,
        )
        .map_err(|err| candidate_error(format!("append note commitments: {err}")))?;
    timers.tree_hashing_append += append_started.elapsed();
    let completed_roots = trees.completed_subtree_roots().to_vec();
    if !wants_checkpoint {
        return Ok((None, completed_roots));
    }
    let checkpoint_started = Instant::now();
    let frontiers = trees
        .cross_checked_frontiers()
        .map_err(|err| candidate_error(format!("checkpoint frontiers: {err}")))?;
    timers.tree_hashing_checkpoint += checkpoint_started.elapsed();
    Ok((
        Some(CheckpointFrontierBytes::from(&frontiers)),
        completed_roots,
    ))
}

fn finish_segmented_block(
    positioned: PositionedCanonicalBlock,
    tree_state_checkpoint: Option<CheckpointFrontierBytes>,
    full_blocks: bool,
) -> Result<PreparedSegmentedBlock, BenchError> {
    let (raw_block_bytes, raw_tx_slices) = if full_blocks {
        let block_blob = positioned.retained_raw_blobs.block_blob.ok_or_else(|| {
            candidate_error("expected retained block_blob when RawBlobPolicy::All")
        })?;
        let slices = extract_consensus_tx_slices(
            &block_blob.raw_block_bytes,
            &positioned.retained_raw_blobs.transaction_blobs,
        )?;
        (Some(block_blob.raw_block_bytes), slices)
    } else {
        (None, Vec::new())
    };
    let compact_block_bytes = encode_compact_block_for_tail(&positioned.compact_block);
    Ok(PreparedSegmentedBlock {
        height: positioned.facts.block_header.height,
        block_hash: positioned.facts.block_header.block_hash,
        previous_block_hash: positioned.facts.block_header.parent_hash,
        compact_block_proto_len: compact_block_bytes.len(),
        compact_block: positioned.compact_block,
        compact_block_bytes,
        facts: positioned.facts,
        canonical_facts_bytes: positioned.replay_envelope.into_bytes(),
        raw_block_bytes,
        raw_tx_slices,
        tree_state_checkpoint,
        completed_subtree_roots: Vec::new(),
        pre_block_checkpoint: None,
    })
}

/// Fetches and prepares contiguous fixture blocks `[start_height..=end_height]`.
pub async fn prepare_block_range_from_source(
    source: &FixtureNodeSource,
    prepare_state: &mut StreamingPrepareState,
    start_height: u32,
    end_height: u32,
) -> Result<Vec<PreparedSegmentedBlock>, BenchError> {
    let mut prepared_blocks = Vec::new();
    let mut cursor_height = start_height;
    while cursor_height <= end_height {
        let window = (end_height - cursor_height + 1).min(STREAM_FETCH_WINDOW_BLOCKS);
        let read_started = Instant::now();
        let blocks = fetch_window(source, cursor_height, window).await?;
        prepare_state.timers.fixture_read += read_started.elapsed();
        let received = u32::try_from(blocks.len()).unwrap_or(0);
        if received == 0 {
            return Err(candidate_error(format!(
                "fixture source returned zero connected blocks at height {cursor_height}"
            )));
        }
        prepared_blocks.extend(prepare_state.prepare_window(blocks).await?);
        cursor_height = cursor_height.saturating_add(received);
    }
    Ok(prepared_blocks)
}

async fn fetch_window(
    source: &FixtureNodeSource,
    start_height: u32,
    block_count: u32,
) -> Result<Vec<SourceBlock>, BenchError> {
    let limit_count = NonZeroU32::new(block_count).unwrap_or(NonZeroU32::MIN);
    let limits = SourceChainSegmentLimits::new(
        SourceChainCursor::before_height(BlockHeight::new(start_height)),
        limit_count,
        STREAM_SOURCE_RESPONSE_CAP_BYTES,
        STREAM_SOURCE_RESPONSE_CAP_BYTES,
    );
    let segment = source
        .fetch_chain_segment(limits)
        .await
        .map_err(|err| candidate_error(format!("fixture segment fetch: {err}")))?;
    Ok(segment
        .updates()
        .iter()
        .filter_map(|update| match update {
            SourceChainUpdate::ConnectedBlock { block, .. } => Some(block.clone()),
            SourceChainUpdate::RevertedBlock { .. } | SourceChainUpdate::SettledTip { .. } => None,
        })
        .collect())
}

/// Seeds commitment trees for a fixture.
///
/// A fixture that starts at height 1 seeds empty trees, and any other fixture
/// seeds the canonical replay plan's authenticated predecessor frontiers.
/// Returns `None` when neither is available, so the run records
/// commitment-tree hashing as an excluded stage.
pub fn seed_commitment_trees(
    manifest: &FixtureManifest,
    fixture_directory: &Path,
) -> Result<Option<(CommitmentTreeAccumulator, CommitmentTreeSizes)>, BenchError> {
    let activations = manifest.activations_typed()?;
    if manifest.from_height == 1 {
        let trees = CommitmentTreeAccumulator::from_validated_frontiers(
            BlockHeight::new(0),
            &CommitmentTreeFrontiers::default(),
            &activations,
        )
        .map_err(|err| candidate_error(format!("seed genesis commitment trees: {err}")))?;
        return Ok(Some((trees, CommitmentTreeSizes::default())));
    }
    if !fixture_directory
        .join(CANONICAL_FIXTURE_REPLAY_PLAN_FILE_NAME)
        .exists()
    {
        return Ok(None);
    }
    let plan = CanonicalFixtureReplayPlan::read(fixture_directory, manifest, &activations)?;
    let predecessor = plan.history_predecessor_checkpoint()?;
    let trees = CommitmentTreeAccumulator::from_validated_frontiers(
        predecessor.block_id.height,
        &predecessor.frontiers,
        &activations,
    )
    .map_err(|err| candidate_error(format!("seed predecessor commitment trees: {err}")))?;
    Ok(Some((
        trees,
        CommitmentTreeSizes::from_tip_metadata(predecessor.tip_metadata()),
    )))
}

/// Requires the subtree roots derived from hashed blocks to equal the roots
/// the fixture's node reported for subtrees completed in `range`.
pub fn verify_derived_subtree_roots(
    derived: &[CompletedSubtreeRoot],
    fixture_roots: &[SubtreeRootArtifact],
    range: (BlockHeight, BlockHeight),
) -> Result<(), BenchError> {
    let pool_rank = |protocol: ShieldedProtocol| match protocol {
        ShieldedProtocol::Sapling => 0_u8,
        ShieldedProtocol::Orchard => 1,
        ShieldedProtocol::Ironwood | _ => 2,
    };
    let mut expected: Vec<_> = fixture_roots
        .iter()
        .filter(|root| (range.0..=range.1).contains(&root.completing_block_height))
        .map(|root| {
            (
                pool_rank(root.protocol),
                root.subtree_index.value(),
                root.root_hash,
                root.completing_block_height,
            )
        })
        .collect();
    let mut observed: Vec<_> = derived
        .iter()
        .map(|root| {
            (
                pool_rank(root.protocol),
                root.subtree_index.value(),
                root.root_hash,
                root.completing_block_height,
            )
        })
        .collect();
    expected.sort_by_key(|(rank, index, _, _)| (*rank, *index));
    observed.sort_by_key(|(rank, index, _, _)| (*rank, *index));
    if expected != observed {
        return Err(candidate_error(format!(
            "derived {} subtree roots that differ from the {} roots the fixture reports for heights {}..={}",
            observed.len(),
            expected.len(),
            range.0.value(),
            range.1.value()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_core::Network;
    use zinder_testkit::sample_regtest_upgrade_activations;

    const REGTEST_BLOCK_1: &str =
        include_str!("../../../zinder-ingest/tests/fixtures/z3-regtest-block-1.json");
    const SERIALIZED_HEADER_PARENT_OFFSET: usize = 4;
    const SERIALIZED_HEADER_PARENT_END: usize = SERIALIZED_HEADER_PARENT_OFFSET + 32;
    const COINBASE_HEIGHT_OPCODE_OFFSET: usize = 1_534;

    fn build_regtest_blocks(count: u32) -> Result<Vec<SourceBlock>, BenchError> {
        let fixture: serde_json::Value = serde_json::from_str(REGTEST_BLOCK_1)
            .map_err(|err| candidate_error(format!("parse fixture json: {err}")))?;
        let raw_hex = fixture
            .get("raw_block_hex")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| candidate_error("missing raw_block_hex"))?;
        let base_bytes = hex::decode(raw_hex)
            .map_err(|err| candidate_error(format!("decode raw_block_hex: {err}")))?;
        let mut parent_hash = Network::ZcashRegtest.genesis_hash();
        let mut blocks = Vec::new();
        for height_num in 1_u32..=count {
            let mut block_bytes = base_bytes.clone();
            block_bytes
                .get_mut(SERIALIZED_HEADER_PARENT_OFFSET..SERIALIZED_HEADER_PARENT_END)
                .ok_or_else(|| candidate_error("fixture block header shorter than expected"))?
                .copy_from_slice(&parent_hash.as_bytes());
            let opcode_slot = block_bytes
                .get_mut(COINBASE_HEIGHT_OPCODE_OFFSET)
                .ok_or_else(|| candidate_error("fixture coinbase height opcode out of bounds"))?;
            *opcode_slot = 0x50_u8.saturating_add(u8::try_from(height_num).unwrap_or(0));
            let source_block = SourceBlock::from_raw_block_bytes(
                Network::ZcashRegtest,
                BlockHeight::new(height_num),
                block_bytes,
            )
            .map_err(|err| candidate_error(format!("from_raw_block_bytes: {err}")))?;
            parent_hash = source_block.hash;
            blocks.push(source_block);
        }
        Ok(blocks)
    }

    fn hashing_state(concurrency: u32) -> Result<StreamingPrepareState, BenchError> {
        let activations = sample_regtest_upgrade_activations();
        let trees = CommitmentTreeAccumulator::from_validated_frontiers(
            BlockHeight::new(0),
            &CommitmentTreeFrontiers::default(),
            &activations,
        )
        .map_err(|err| candidate_error(err.to_string()))?;
        Ok(
            StreamingPrepareState::new(activations, true, BlockHeight::new(1))
                .with_commitment_trees(trees, CommitmentTreeSizes::default())
                .with_block_prepare_concurrency(
                    NonZeroU32::new(concurrency).unwrap_or(NonZeroU32::MIN),
                )
                .with_checkpoint_policy(CheckpointPolicy {
                    build_tip: Some(BlockHeight::new(3)),
                    every_block_from: Some(BlockHeight::new(5)),
                }),
        )
    }

    #[tokio::test]
    async fn concurrent_window_matches_sequential_preparation() -> Result<(), BenchError> {
        let blocks = build_regtest_blocks(6)?;
        let mut sequential = hashing_state(1)?;
        let mut concurrent = hashing_state(4)?;

        let mut sequential_blocks = Vec::new();
        for block in &blocks {
            sequential_blocks.push(sequential.prepare_source_block(block)?);
        }
        let concurrent_blocks = concurrent.prepare_window(blocks).await?;

        assert_eq!(sequential_blocks.len(), concurrent_blocks.len());
        for (left, right) in sequential_blocks.iter().zip(&concurrent_blocks) {
            assert_eq!(left.height, right.height);
            assert_eq!(left.compact_block_bytes, right.compact_block_bytes);
            assert_eq!(left.canonical_facts_bytes, right.canonical_facts_bytes);
            assert_eq!(left.raw_block_bytes, right.raw_block_bytes);
            assert_eq!(left.raw_tx_slices, right.raw_tx_slices);
            assert_eq!(left.tree_state_checkpoint, right.tree_state_checkpoint);
        }
        assert_eq!(sequential.tree_sizes(), concurrent.tree_sizes());
        assert!(concurrent.hashes_commitment_trees());
        assert_eq!(concurrent.timers.blocks, 6);
        assert_eq!(
            sequential.sequence_builder.finish(),
            concurrent.sequence_builder.finish()
        );
        Ok(())
    }

    #[tokio::test]
    async fn checkpoint_rows_follow_cadence_build_tip_and_tip_follow() -> Result<(), BenchError> {
        let mut state = hashing_state(2)?;
        let prepared = state.prepare_window(build_regtest_blocks(6)?).await?;
        let checkpointed: Vec<u32> = prepared
            .iter()
            .filter(|block| block.tree_state_checkpoint.is_some())
            .map(|block| block.height.value())
            .collect();
        assert_eq!(checkpointed, vec![3, 5, 6]);
        assert_eq!(state.total_checkpoint_count, 3);
        let tip = prepared
            .iter()
            .find(|block| block.height.value() == 3)
            .and_then(|block| block.tree_state_checkpoint.clone())
            .ok_or_else(|| candidate_error("build tip checkpoint"))?;
        assert!(
            tip.sapling.is_some(),
            "Sapling is active on Regtest at height 1"
        );
        Ok(())
    }

    #[tokio::test]
    async fn blocking_tip_preparation_matches_sync_state() -> Result<(), BenchError> {
        let blocks = build_regtest_blocks(2)?;
        let mut sync_state = hashing_state(1)?;
        let mut blocking_state = hashing_state(1)?;
        for block in blocks {
            let sync_prepared = sync_state.prepare_source_block(&block)?;
            let blocking_prepared = blocking_state.prepare_source_block_blocking(block).await?;
            assert_eq!(
                sync_prepared.compact_block_bytes,
                blocking_prepared.compact_block_bytes
            );
            assert_eq!(sync_prepared.raw_tx_slices, blocking_prepared.raw_tx_slices);
        }
        assert_eq!(sync_state.tree_sizes(), blocking_state.tree_sizes());
        assert_eq!(sync_state.total_tx_count, blocking_state.total_tx_count);
        assert_eq!(sync_state.last_block_meta, blocking_state.last_block_meta);
        Ok(())
    }

    #[test]
    fn subtree_root_verification_ignores_order_and_rejects_differences() -> Result<(), BenchError> {
        let root = |index: u32, byte: u8, height: u32| CompletedSubtreeRoot {
            protocol: ShieldedProtocol::Sapling,
            subtree_index: zinder_core::SubtreeRootIndex::new(index),
            root_hash: zinder_core::SubtreeRootHash::from_bytes([byte; 32]),
            completing_block_height: BlockHeight::new(height),
        };
        let artifact = |completed: CompletedSubtreeRoot| {
            SubtreeRootArtifact::new(
                completed.protocol,
                completed.subtree_index,
                completed.root_hash,
                completed.completing_block_height,
                BlockHash::from_bytes([0; 32]),
            )
        };
        let derived = [root(1, 2, 9), root(0, 1, 5)];
        let fixture = [
            artifact(root(0, 1, 5)),
            artifact(root(1, 2, 9)),
            artifact(root(2, 3, 20)),
        ];
        let range = (BlockHeight::new(1), BlockHeight::new(10));
        verify_derived_subtree_roots(&derived, &fixture, range)?;
        assert!(verify_derived_subtree_roots(&[root(0, 1, 5)], &fixture, range).is_err());
        assert!(
            verify_derived_subtree_roots(&[root(0, 7, 5), root(1, 2, 9)], &fixture, range).is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn restore_pre_block_checkpoint_rewinds_digests_counts_and_trees()
    -> Result<(), BenchError> {
        let blocks = build_regtest_blocks(6)?;
        let mut reference = hashing_state(1)?;
        let reference_prepared = reference.prepare_window(blocks.clone()).await?;

        let mut rewound = hashing_state(2)?;
        let initial_settled = rewound.prepare_window(blocks[..2].to_vec()).await?;
        assert!(initial_settled[0].pre_block_checkpoint.is_none());

        rewound.set_capture_pre_block_checkpoints(true);
        let tail = rewound.prepare_window(blocks[2..4].to_vec()).await?;
        let mut tip_five = rewound
            .prepare_source_block_blocking(blocks[4].clone())
            .await?;
        let tip_six = rewound
            .prepare_source_block_blocking(blocks[5].clone())
            .await?;
        assert_eq!(
            rewound.sequence_builder.clone().finish(),
            reference.sequence_builder.clone().finish()
        );
        assert_eq!(rewound.total_tx_count, reference.total_tx_count);
        assert_eq!(
            rewound.total_checkpoint_count,
            reference.total_checkpoint_count
        );
        assert_eq!(rewound.tree_sizes(), reference.tree_sizes());

        // Rewind back to height 3 (the fork point after block 3, so block 4 is the first removed block).
        let fork_checkpoint = tail[1]
            .pre_block_checkpoint
            .clone()
            .ok_or_else(|| candidate_error("missing pre-block checkpoint at height 4"))?;
        rewound.restore(fork_checkpoint);
        let replayed_four = rewound
            .prepare_source_block_blocking(blocks[3].clone())
            .await?;
        let replayed_five = rewound
            .prepare_source_block_blocking(blocks[4].clone())
            .await?;
        let replayed_six = rewound
            .prepare_source_block_blocking(blocks[5].clone())
            .await?;

        assert_eq!(
            replayed_four.tree_state_checkpoint,
            reference_prepared[3].tree_state_checkpoint
        );
        assert_eq!(
            replayed_five.compact_block_bytes,
            tip_five.compact_block_bytes
        );
        assert_eq!(
            replayed_six.canonical_facts_bytes,
            tip_six.canonical_facts_bytes
        );
        assert_eq!(
            rewound.sequence_builder.clone().finish(),
            reference.sequence_builder.clone().finish()
        );
        assert_eq!(
            rewound.run_sequence_builder.clone().finish(),
            reference.run_sequence_builder.clone().finish()
        );
        assert_eq!(rewound.total_tx_count, reference.total_tx_count);
        assert_eq!(
            rewound.total_checkpoint_count,
            reference.total_checkpoint_count
        );
        assert_eq!(rewound.tree_sizes(), reference.tree_sizes());
        tip_five.pre_block_checkpoint = None;
        assert!(tip_five.pre_block_checkpoint.is_none());
        Ok(())
    }
}
