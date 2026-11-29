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
use zinder_core::{
    BlockHash, BlockHeight, CanonicalBlockFactsDigest, CanonicalBlockFactsDigestVersion,
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestBuilder,
    CanonicalBlockFactsSequenceDigestVersion, CommitmentTreeAccumulator, CommitmentTreeFrontiers,
    CompactBlockArtifact, CompletedSubtreeRoot, Network, NetworkUpgradeActivations,
    ShieldedProtocol, SubtreeRootArtifact,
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
    CANONICAL_FIXTURE_REPLAY_PLAN_FILE_NAME, CanonicalFixtureReplayPlan,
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

/// Transaction and tree-state checkpoint rows a persisted chain already holds.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PersistedChainTotals {
    /// `transaction_location` rows.
    pub transactions: u64,
    /// `tree_state_checkpoint` rows.
    pub tree_state_checkpoints: u64,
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

struct PositionedOutcome {
    prepared: PreparedSegmentedBlock,
    facts_digest: CanonicalBlockFactsDigest,
    completed_roots: Vec<CompletedSubtreeRoot>,
}

#[derive(Clone, Copy)]
struct PositionContext {
    full_blocks: bool,
    checkpoint_policy: CheckpointPolicy,
}

/// Incremental block-preparation accumulator shared across bulk streaming and tip-follow.
pub struct StreamingPrepareState {
    /// Network consensus upgrade schedule.
    pub activations: NetworkUpgradeActivations,
    /// Whether `ZSBLKB01` raw block slicing is enabled.
    pub full_blocks: bool,
    /// First chain height of the build.
    pub first_height: BlockHeight,
    /// Streaming sequence digest builder updated per connected block.
    pub sequence_builder: CanonicalBlockFactsSequenceDigestBuilder,
    /// Sequence digest over only the blocks this state prepared; it differs
    /// from `sequence_builder` when that one resumed from a persisted prefix.
    pub run_sequence_builder: CanonicalBlockFactsSequenceDigestBuilder,
    /// Total canonical transactions processed so far.
    pub total_tx_count: u64,
    /// Total tree-state checkpoint rows produced so far.
    pub total_checkpoint_count: u64,
    /// First block identity (`height`, `hash`, `previous_hash`).
    pub first_block_meta: Option<(BlockHeight, BlockHash, BlockHash)>,
    /// Most recent block identity (`height`, `hash`, `previous_hash`).
    pub last_block_meta: Option<(BlockHeight, BlockHash, BlockHash)>,
    /// Subtree roots the hashed blocks completed, in completion order.
    pub derived_subtree_roots: Vec<CompletedSubtreeRoot>,
    /// Summed stage timings.
    pub timers: PreparationTimers,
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
            sequence_builder: CanonicalBlockFactsSequenceDigestBuilder::new(
                CanonicalBlockFactsSequenceDigestVersion::CURRENT,
            ),
            run_sequence_builder: CanonicalBlockFactsSequenceDigestBuilder::new(
                CanonicalBlockFactsSequenceDigestVersion::CURRENT,
            ),
            total_tx_count: 0,
            total_checkpoint_count: 0,
            first_block_meta: None,
            last_block_meta: None,
            derived_subtree_roots: Vec::new(),
            timers: PreparationTimers::default(),
            block_prepare_concurrency: NonZeroU32::MIN,
            checkpoint_policy: CheckpointPolicy::default(),
            positioning: PositioningState {
                tree_sizes: CommitmentTreeSizes::default(),
                commitment_trees: None,
            },
        }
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

    const fn position_context(&self) -> PositionContext {
        PositionContext {
            full_blocks: self.full_blocks,
            checkpoint_policy: self.checkpoint_policy,
        }
    }

    /// Prepares one [`SourceBlock`] on the calling thread.
    pub fn prepare_source_block(
        &mut self,
        source_block: &SourceBlock,
    ) -> Result<PreparedSegmentedBlock, BenchError> {
        let parsed = parse_one(source_block, &self.activations, self.full_blocks)?;
        let context = self.position_context();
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
        let mut outcomes = self.prepare_window(vec![source_block]).await?;
        outcomes
            .pop()
            .ok_or_else(|| candidate_error("tip block preparation returned no block"))
    }

    /// Parses `blocks` concurrently, then positions and hashes them in order.
    pub async fn prepare_window(
        &mut self,
        blocks: Vec<SourceBlock>,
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
        let context = self.position_context();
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
        outcome: PositionedOutcome,
    ) -> Result<PreparedSegmentedBlock, BenchError> {
        self.sequence_builder
            .try_append(outcome.facts_digest)
            .map_err(|err| candidate_error(format!("sequence builder append: {err}")))?;
        self.run_sequence_builder
            .try_append(outcome.facts_digest)
            .map_err(|err| candidate_error(format!("run sequence builder append: {err}")))?;
        self.total_tx_count = self
            .total_tx_count
            .saturating_add(u64::try_from(outcome.prepared.facts.transactions.len()).unwrap_or(0));
        if outcome.prepared.tree_state_checkpoint.is_some() {
            self.total_checkpoint_count = self.total_checkpoint_count.saturating_add(1);
        }
        self.derived_subtree_roots.extend(outcome.completed_roots);
        let meta = (
            outcome.prepared.height,
            outcome.prepared.block_hash,
            outcome.prepared.previous_block_hash,
        );
        if self.first_block_meta.is_none() {
            self.first_block_meta = Some(meta);
        }
        self.last_block_meta = Some(meta);
        Ok(outcome.prepared)
    }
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
}
