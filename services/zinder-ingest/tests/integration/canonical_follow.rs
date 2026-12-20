#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

use std::{
    collections::BTreeMap,
    num::{NonZeroU32, NonZeroU64},
    ops::Bound,
    path::Path,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use parking_lot::Mutex;
use tempfile::tempdir;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use zebra_chain::{
    block::Block as ZebraBlock,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
};
use zinder_core::{
    BlockHeight, BlockId, CommitmentTreeAccumulator, CommitmentTreeCheckpoint,
    CommitmentTreeFrontier, CommitmentTreeFrontiers, MempoolEvictionReason, Network,
    NetworkUpgradeActivations, SUBTREE_LEAF_COUNT, ShieldedProtocol, SubtreeRootArtifact,
    SubtreeRootIndex, SubtreeRootRange, TransactionId, UnixTimestampMillis,
};
use zinder_ingest::{
    CanonicalConstructionConfig, CanonicalControlCommand, CanonicalControlHandle,
    CanonicalFollowConfig, CanonicalFollower, CheckpointComponent, CommitmentTreeSizes,
    PositionedCanonicalBlock, RawBlobPolicy, RetainedRawBlobs, SourceTipWake,
    canonical_control_channel, follow_canonical_tip, follow_canonical_tip_with_control,
    load_fresh_canonical, position_canonical_block, prepare_canonical_block,
};
use zinder_proto::v1::ingest::{CanonicalEventPageRequest, CanonicalWriterStatusResponse};
use zinder_runtime::{
    ComposedReadiness, FollowWaitReason, NodeUnavailableDetail, Readiness, ReadinessCause,
    ReadinessReport,
};
use zinder_source::{
    NodeCapabilities, NodeSource, SourceBlock, SourceChainSegment, SourceChainSegmentLimits,
    SourceError, SourceSubtreeRoot, SourceSubtreeRoots,
};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalEventRetentionStepBudget,
    CanonicalLiveAppend, CanonicalReorgPolicy, CanonicalStoreBuildPlan, MempoolEvent,
    MempoolEventEnvelope, MempoolEventRetentionConfig, MempoolEventRetentionStepBudget,
    RocksDbCanonicalBuilder, RocksDbResourceBudget,
};
use zinder_testkit::{
    frontier_of_size, recompute_block_merkle_root, sample_regtest_upgrade_activations,
};

use zinder_testkit::construction_fixture::{
    chained_source_block, pool_commitments, shielded_transactions,
};

use super::fixture_block::{
    fixture_orchard_source_block, fixture_sapling_source_block, fixture_source_block,
    fixture_zakura_orchard_source_block,
};

const SERIALIZED_HEADER_PARENT_OFFSET: usize = 4;
const SERIALIZED_HEADER_PARENT_END: usize = SERIALIZED_HEADER_PARENT_OFFSET + 32;
const SERIALIZED_HEADER_TIME_OFFSET: usize = 100;
const COINBASE_HEIGHT_OPCODE_OFFSET: usize = 1_534;

fn assert_subtree_verification(metrics: &PrometheusHandle, pool: &str, outcome: &str) {
    let exposition = metrics.render();
    for (metric, expected) in [
        ("zinder_ingest_subtree_root_verifications_total", true),
        (
            "zinder_ingest_subtree_root_verification_duration_seconds_count",
            true,
        ),
        (
            "zinder_ingest_subtree_root_recheck_duration_seconds_count",
            matches!(outcome, "recheck_match" | "mismatch"),
        ),
    ] {
        let sample = exposition.lines().find(|line| {
            line.starts_with(metric)
                && line.contains(&format!("pool=\"{pool}\""))
                && line.contains(&format!("outcome=\"{outcome}\""))
        });
        assert_eq!(
            sample.and_then(|line| line.split_whitespace().last()),
            expected.then_some("1"),
            "{metric} {pool} {outcome}"
        );
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SourceCall {
    Tip,
    Block(BlockHeight),
    Checkpoint(BlockHeight),
    Subtree(SubtreeRootRange),
}

/// This source is intentionally test-local: it makes the production follower's
/// source boundary observable without adding an adapter to production code.
#[derive(Clone)]
pub(super) struct RecordingParseableSource {
    blocks: Arc<Mutex<BTreeMap<BlockHeight, SourceBlock>>>,
    checkpoints: Arc<Mutex<BTreeMap<BlockHeight, CommitmentTreeCheckpoint>>>,
    tip_height: Arc<Mutex<BlockHeight>>,
    calls: Arc<Mutex<Vec<SourceCall>>>,
    tip_call_count: Arc<Mutex<u32>>,
    tip_call_gate: Arc<Mutex<Option<SourceTipCallGate>>>,
    stall_block_read: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    cancel_after_tip_call: Arc<Mutex<Option<(u32, CancellationToken)>>>,
    cancel_after_checkpoint: Arc<Mutex<Option<(BlockHeight, CancellationToken)>>>,
    cancel_after_subtree_read: Arc<Mutex<Option<CancellationToken>>>,
    switch_before_checkpoint: Arc<Mutex<Option<(BlockHeight, PendingChainSwitch)>>>,
    switch_before_subtree_read: Arc<Mutex<Option<PendingChainSwitch>>>,
    switch_back_after_subtree_read: Arc<Mutex<Option<(BlockHeight, PendingChainSwitch)>>>,
    subtree_roots: Arc<Mutex<Vec<(ShieldedProtocol, SourceSubtreeRoot)>>>,
    upgrade_schedule: Arc<Mutex<Option<NetworkUpgradeActivations>>>,
}

/// A best-chain switch the source applies before a later read, after it
/// already served a block of the previous chain.
struct PendingChainSwitch {
    blocks: BTreeMap<BlockHeight, SourceBlock>,
    checkpoints: BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
    subtree_roots: Vec<(ShieldedProtocol, SourceSubtreeRoot)>,
    tip_height: BlockHeight,
}

impl PendingChainSwitch {
    /// A switch to a parseable chain, which completes no subtree, with its
    /// tip at `tip_height`.
    fn to_parseable_chain(
        blocks: BTreeMap<BlockHeight, SourceBlock>,
        activations: &NetworkUpgradeActivations,
        tip_height: BlockHeight,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self {
            checkpoints: checkpoints_for_parseable_chain(&blocks, activations)?,
            blocks,
            subtree_roots: Vec::new(),
            tip_height,
        })
    }
}

#[derive(Clone)]
struct SourceTipCallGate {
    call_count: u32,
    entered: Arc<Notify>,
    resume: Arc<Notify>,
}

impl RecordingParseableSource {
    pub(super) fn new(
        blocks: BTreeMap<BlockHeight, SourceBlock>,
        checkpoints: BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
        tip_height: BlockHeight,
    ) -> Self {
        Self {
            blocks: Arc::new(Mutex::new(blocks)),
            checkpoints: Arc::new(Mutex::new(checkpoints)),
            tip_height: Arc::new(Mutex::new(tip_height)),
            calls: Arc::new(Mutex::new(Vec::new())),
            tip_call_count: Arc::new(Mutex::new(0)),
            tip_call_gate: Arc::new(Mutex::new(None)),
            stall_block_read: Arc::default(),
            cancel_after_tip_call: Arc::new(Mutex::new(None)),
            cancel_after_checkpoint: Arc::new(Mutex::new(None)),
            cancel_after_subtree_read: Arc::new(Mutex::new(None)),
            switch_before_checkpoint: Arc::new(Mutex::new(None)),
            switch_before_subtree_read: Arc::new(Mutex::new(None)),
            switch_back_after_subtree_read: Arc::new(Mutex::new(None)),
            subtree_roots: Arc::new(Mutex::new(Vec::new())),
            upgrade_schedule: Arc::default(),
        }
    }

    /// Serves `schedule` as the node's network upgrade table. Without one,
    /// the source reports the table unavailable, as the default source does.
    pub(super) fn serve_upgrade_schedule(&self, schedule: NetworkUpgradeActivations) {
        *self.upgrade_schedule.lock() = Some(schedule);
    }

    /// Switches to `switch` when the tree state at `height` is next read.
    fn switch_chain_before_checkpoint(&self, height: BlockHeight, switch: PendingChainSwitch) {
        *self.switch_before_checkpoint.lock() = Some((height, switch));
    }

    /// Switches to `switch` when subtree roots are next read.
    fn switch_chain_before_subtree_read(&self, switch: PendingChainSwitch) {
        *self.switch_before_subtree_read.lock() = Some(switch);
    }

    /// Switches to `switch` when subtree roots are next read, and to
    /// `switch_back` when the tree state at `height` is read after that.
    fn switch_chain_around_subtree_read(
        &self,
        switch: PendingChainSwitch,
        height: BlockHeight,
        switch_back: PendingChainSwitch,
    ) {
        self.switch_chain_before_subtree_read(switch);
        *self.switch_back_after_subtree_read.lock() = Some((height, switch_back));
    }

    /// Returns a source that serves `chain`.
    fn serving(chain: PendingChainSwitch) -> Self {
        let source = Self::new(BTreeMap::new(), BTreeMap::new(), chain.tip_height);
        source.apply_chain_switch(chain);
        source
    }

    fn apply_chain_switch(&self, switch: PendingChainSwitch) {
        self.replace_chain(switch.blocks, switch.checkpoints, switch.tip_height);
        self.replace_subtree_roots(switch.subtree_roots);
    }

    fn replace_subtree_roots(&self, subtree_roots: Vec<(ShieldedProtocol, SourceSubtreeRoot)>) {
        *self.subtree_roots.lock() = subtree_roots;
    }

    pub(super) fn set_tip_height(&self, height: BlockHeight) {
        *self.tip_height.lock() = height;
    }

    pub(super) fn replace_chain(
        &self,
        blocks: BTreeMap<BlockHeight, SourceBlock>,
        checkpoints: BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
        tip_height: BlockHeight,
    ) {
        *self.blocks.lock() = blocks;
        *self.checkpoints.lock() = checkpoints;
        *self.tip_height.lock() = tip_height;
    }

    pub(super) fn clear_calls(&self) {
        self.calls.lock().clear();
        *self.tip_call_count.lock() = 0;
    }

    fn tip_call_count(&self) -> u32 {
        *self.tip_call_count.lock()
    }

    pub(super) fn cancel_after_tip_call(&self, call_count: u32, cancel: CancellationToken) {
        *self.cancel_after_tip_call.lock() = Some((call_count, cancel));
    }

    fn pause_tip_call(&self, call_count: u32) -> (Arc<Notify>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let resume = Arc::new(Notify::new());
        *self.tip_call_gate.lock() = Some(SourceTipCallGate {
            call_count,
            entered: Arc::clone(&entered),
            resume: Arc::clone(&resume),
        });
        (entered, resume)
    }

    fn cancel_after_checkpoint(&self, height: BlockHeight, cancel: CancellationToken) {
        *self.cancel_after_checkpoint.lock() = Some((height, cancel));
    }

    fn cancel_after_subtree_read(&self, cancel: CancellationToken) {
        *self.cancel_after_subtree_read.lock() = Some(cancel);
    }

    pub(super) fn calls(&self) -> Vec<SourceCall> {
        self.calls.lock().clone()
    }

    fn block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
        self.blocks
            .lock()
            .get(&height)
            .cloned()
            .ok_or_else(|| SourceError::BlockUnavailable {
                height,
                reason: "parseable follower fixture has no block at this height".to_owned(),
            })
    }

    fn checkpoint_at(&self, height: BlockHeight) -> Result<CommitmentTreeCheckpoint, SourceError> {
        self.checkpoints
            .lock()
            .get(&height)
            .cloned()
            .ok_or_else(|| SourceError::BlockUnavailable {
                height,
                reason: "parseable follower fixture has no checkpoint at this height".to_owned(),
            })
    }
}

#[async_trait]
impl NodeSource for RecordingParseableSource {
    async fn fetch_storage_mode(
        &self,
    ) -> Result<zinder_source::NodeStorageMode, zinder_source::SourceError> {
        Ok(zinder_source::NodeStorageMode::Archive)
    }

    fn capabilities(&self) -> NodeCapabilities {
        NodeCapabilities::default()
    }

    async fn fetch_network_upgrade_activations(
        &self,
    ) -> Result<NetworkUpgradeActivations, SourceError> {
        self.upgrade_schedule
            .lock()
            .clone()
            .ok_or(SourceError::NodeCapabilityMissing {
                capability: zinder_source::NodeCapability::JsonRpc,
            })
    }

    async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
        self.calls.lock().push(SourceCall::Block(height));
        let stall = self.stall_block_read.lock().take();
        if let Some(entered) = stall {
            let _ = entered.send(());
            std::future::pending::<()>().await;
        }
        self.block_at(height)
    }

    async fn fetch_chain_segment(
        &self,
        limits: SourceChainSegmentLimits,
    ) -> Result<SourceChainSegment, SourceError> {
        let Some(start_height) = limits.cursor.next_connected_height() else {
            return Ok(SourceChainSegment::default());
        };
        let tip_height = *self.tip_height.lock();
        let max_blocks = limits.max_connected_blocks.get();
        let blocks = self
            .blocks
            .lock()
            .range(start_height..=tip_height)
            .take(usize::try_from(max_blocks).unwrap_or(usize::MAX))
            .map(|(_, block)| block.clone())
            .collect::<Vec<_>>();
        Ok(SourceChainSegment::connected_blocks(blocks))
    }

    async fn fetch_chain_checkpoint(
        &self,
        height: BlockHeight,
        _network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        self.calls.lock().push(SourceCall::Checkpoint(height));
        let switch = self
            .switch_before_checkpoint
            .lock()
            .take_if(|(switch_height, _)| *switch_height == height);
        if let Some((_, switch)) = switch {
            self.apply_chain_switch(switch);
        }
        let checkpoint = self.checkpoint_at(height)?;
        if let Some((cancel_at, cancel)) = self.cancel_after_checkpoint.lock().as_ref()
            && height == *cancel_at
        {
            cancel.cancel();
        }
        Ok(checkpoint)
    }

    async fn tip_id(&self) -> Result<BlockId, SourceError> {
        self.calls.lock().push(SourceCall::Tip);
        let call_count = {
            let mut count = self.tip_call_count.lock();
            *count = count.saturating_add(1);
            *count
        };
        if let Some((cancel_at, cancel)) = self.cancel_after_tip_call.lock().as_ref()
            && call_count == *cancel_at
        {
            cancel.cancel();
        }
        let tip_call_gate = self
            .tip_call_gate
            .lock()
            .as_ref()
            .filter(|gate| gate.call_count == call_count)
            .cloned();
        if let Some(gate) = tip_call_gate {
            gate.entered.notify_one();
            gate.resume.notified().await;
        }
        let height = *self.tip_height.lock();
        let block = self.block_at(height)?;
        Ok(BlockId::new(height, block.hash))
    }

    /// Answers from the current chain's subtree roots, which, like
    /// `z_getsubtreesbyindex`, name no block, and refuses a short range as
    /// the JSON-RPC source does.
    async fn fetch_subtree_root_range(
        &self,
        range: SubtreeRootRange,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        self.calls.lock().push(SourceCall::Subtree(range));
        let switch = self.switch_before_subtree_read.lock().take();
        if let Some(switch) = switch {
            self.apply_chain_switch(switch);
            let switch_back = self.switch_back_after_subtree_read.lock().take();
            if let Some((height, switch_back)) = switch_back {
                self.switch_chain_before_checkpoint(height, switch_back);
            }
        }
        let subtree_roots = self.subtree_roots.lock().clone();
        let roots = range
            .into_iter()
            .map(|index| {
                subtree_roots
                    .iter()
                    .find(|(protocol, root)| {
                        *protocol == range.protocol && root.subtree_index == index
                    })
                    .map(|(_, root)| root.clone())
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| SourceError::SubtreeRootsUnavailable {
                protocol: range.protocol,
                start_index: range.start_index,
                reason: "parseable follower fixture has no root at this index".to_owned(),
            })?;
        let cancel_after_subtree_read = self.cancel_after_subtree_read.lock().take();
        if let Some(cancel) = cancel_after_subtree_read {
            cancel.cancel();
            std::future::pending::<()>().await;
        }
        Ok(SourceSubtreeRoots::new(
            range.protocol,
            range.start_index,
            roots,
        ))
    }
}

/// Answers a block-bound tree-state read the way Zebra and Zakura do.
///
/// The read is keyed by the block's hash, so a block that left the best chain
/// is refused rather than answered with the block that replaced it.
#[derive(Clone)]
struct HashKeyedTreeStateSource(RecordingParseableSource);

#[async_trait]
impl NodeSource for HashKeyedTreeStateSource {
    async fn fetch_storage_mode(
        &self,
    ) -> Result<zinder_source::NodeStorageMode, zinder_source::SourceError> {
        Ok(zinder_source::NodeStorageMode::Archive)
    }

    fn capabilities(&self) -> NodeCapabilities {
        self.0.capabilities()
    }

    async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
        self.0.fetch_block_at(height).await
    }

    async fn fetch_chain_segment(
        &self,
        limits: SourceChainSegmentLimits,
    ) -> Result<SourceChainSegment, SourceError> {
        self.0.fetch_chain_segment(limits).await
    }

    async fn fetch_chain_checkpoint(
        &self,
        height: BlockHeight,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        self.0
            .fetch_chain_checkpoint(height, network_upgrade_activations)
            .await
    }

    async fn fetch_chain_checkpoint_for_block(
        &self,
        block_id: BlockId,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        let checkpoint = self
            .0
            .fetch_chain_checkpoint(block_id.height, network_upgrade_activations)
            .await?;
        if checkpoint.block_id == block_id {
            Ok(checkpoint)
        } else {
            Err(SourceError::BlockUnavailable {
                height: block_id.height,
                reason: "the requested block is not in the main chain".to_owned(),
            })
        }
    }

    async fn tip_id(&self) -> Result<BlockId, SourceError> {
        self.0.tip_id().await
    }

    async fn fetch_subtree_root_range(
        &self,
        range: SubtreeRootRange,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        self.0.fetch_subtree_root_range(range).await
    }
}

/// Answers like [`HashKeyedTreeStateSource`], and holds each block read until
/// a tree-state read for the same height has started, for at most two seconds.
///
/// It can also report the tip at its height under another hash, once, as a
/// node does when its tip moves between the tip read and the block read.
#[derive(Clone)]
struct CheckpointBesideBlockSource {
    inner: HashKeyedTreeStateSource,
    checkpoint_started: Arc<Notify>,
    block_read_waited_alone: Arc<Mutex<bool>>,
    moved_tip_once: Arc<Mutex<Option<BlockId>>>,
    failing_block_and_stalled_checkpoint: Arc<Mutex<bool>>,
    refused_checkpoint_once: Arc<Mutex<bool>>,
    stalled_checkpoint_once: Arc<Mutex<bool>>,
    tip_checkpoint_once: Arc<Mutex<Option<CommitmentTreeCheckpoint>>>,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl CheckpointBesideBlockSource {
    fn new(inner: RecordingParseableSource) -> Self {
        Self {
            inner: HashKeyedTreeStateSource(inner),
            checkpoint_started: Arc::new(Notify::new()),
            block_read_waited_alone: Arc::new(Mutex::new(false)),
            moved_tip_once: Arc::new(Mutex::new(None)),
            failing_block_and_stalled_checkpoint: Arc::new(Mutex::new(false)),
            refused_checkpoint_once: Arc::new(Mutex::new(false)),
            stalled_checkpoint_once: Arc::new(Mutex::new(false)),
            tip_checkpoint_once: Arc::new(Mutex::new(None)),
            events: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[async_trait]
impl NodeSource for CheckpointBesideBlockSource {
    async fn fetch_storage_mode(
        &self,
    ) -> Result<zinder_source::NodeStorageMode, zinder_source::SourceError> {
        self.inner.fetch_storage_mode().await
    }

    fn capabilities(&self) -> NodeCapabilities {
        self.inner.capabilities()
    }

    async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
        self.events.lock().push("block");
        if *self.failing_block_and_stalled_checkpoint.lock() {
            return Err(SourceError::NodeUnavailable {
                reason: "the block read fails at once".to_owned(),
            });
        }
        if tokio::time::timeout(Duration::from_secs(2), self.checkpoint_started.notified())
            .await
            .is_err()
        {
            *self.block_read_waited_alone.lock() = true;
        }
        self.inner.fetch_block_at(height).await
    }

    async fn fetch_chain_segment(
        &self,
        limits: SourceChainSegmentLimits,
    ) -> Result<SourceChainSegment, SourceError> {
        self.inner.fetch_chain_segment(limits).await
    }

    async fn fetch_chain_checkpoint(
        &self,
        height: BlockHeight,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        self.inner
            .fetch_chain_checkpoint(height, network_upgrade_activations)
            .await
    }

    async fn fetch_chain_checkpoint_for_block(
        &self,
        block_id: BlockId,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        self.events.lock().push("checkpoint");
        self.checkpoint_started.notify_one();
        if *self.failing_block_and_stalled_checkpoint.lock() {
            std::future::pending::<()>().await;
        }
        if std::mem::take(&mut *self.stalled_checkpoint_once.lock()) {
            std::future::pending::<()>().await;
        }
        if std::mem::take(&mut *self.refused_checkpoint_once.lock()) {
            return Err(SourceError::NodeUnavailable {
                reason: "the checkpoint read was refused".to_owned(),
            });
        }
        let served = self
            .tip_checkpoint_once
            .lock()
            .take_if(|checkpoint| checkpoint.block_id == block_id);
        if let Some(checkpoint) = served {
            return Ok(checkpoint);
        }
        self.inner
            .fetch_chain_checkpoint_for_block(block_id, network_upgrade_activations)
            .await
    }

    async fn tip_id(&self) -> Result<BlockId, SourceError> {
        self.events.lock().push("tip");
        let tip = self.inner.tip_id().await?;
        Ok(self.moved_tip_once.lock().take().unwrap_or(tip))
    }

    async fn fetch_subtree_root_range(
        &self,
        range: SubtreeRootRange,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        self.inner.fetch_subtree_root_range(range).await
    }
}

/// A two-block store under a node whose tip is the next block.
async fn store_one_block_below_the_tip(
    store_path: &Path,
) -> Result<
    (
        Arc<NetworkUpgradeActivations>,
        BTreeMap<BlockHeight, SourceBlock>,
        RecordingParseableSource,
        zinder_store::RocksDbCanonicalStore,
    ),
    Box<dyn std::error::Error>,
> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let blocks = parseable_chain(3)?;
    let checkpoints = checkpoints_for_parseable_chain(&blocks, &activations)?;
    let source = RecordingParseableSource::new(blocks.clone(), checkpoints, BlockHeight::new(2));
    let stored = blocks
        .range(..=BlockHeight::new(2))
        .map(|(height, block)| (*height, block.clone()))
        .collect::<BTreeMap<_, _>>();
    let store = publish_parseable_store(
        &source,
        &stored,
        Arc::clone(&activations),
        store_path,
        2,
        BlockHeight::new(1),
    )
    .await?;
    source.set_tip_height(BlockHeight::new(3));
    source.clear_calls();
    Ok((activations, blocks, source, store))
}

/// The follower reads the node's tip block and that block's checkpoint
/// together, instead of the checkpoint only after the block arrived.
#[tokio::test]
async fn the_tip_block_and_its_checkpoint_are_read_together()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempdir()?;
    let (activations, blocks, inner, store) =
        store_one_block_below_the_tip(&temporary.path().join("canonical")).await?;
    let source = CheckpointBesideBlockSource::new(inner.clone());
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        &source,
        &activations,
        BlockHeight::new(3),
        &readiness,
        &cancel,
    );
    let store = follow_canonical_tip(store, follower).await?;

    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 3)?);
    assert!(
        !*source.block_read_waited_alone.lock(),
        "the tip block read must not wait for its checkpoint read to start"
    );
    assert_eq!(
        inner.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Checkpoint(BlockHeight::new(3)),
            SourceCall::Block(BlockHeight::new(3)),
        ]
    );
    Ok(())
}

/// The node answers the tip's checkpoint for the tip it reported, then the
/// block read returns a sibling at the same height: the follower reads the
/// sibling's own checkpoint and appends the sibling.
#[tokio::test]
async fn a_tip_checkpoint_for_another_block_than_the_one_read_is_not_used()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempdir()?;
    let (activations, blocks, inner, store) =
        store_one_block_below_the_tip(&temporary.path().join("canonical")).await?;
    let reported_tip = block_id(&blocks, 3)?;
    let reported_checkpoint = checkpoints_for_parseable_chain(&blocks, &activations)?
        .remove(&BlockHeight::new(3))
        .ok_or("the fixture has a checkpoint at height 3")?;
    let sibling_chain = forked_parseable_chain(&blocks, 3, 3, 61)?;
    let sibling = block_id(&sibling_chain, 3)?;
    assert_ne!(sibling, reported_tip);
    inner.replace_chain(
        sibling_chain.clone(),
        checkpoints_for_parseable_chain(&sibling_chain, &activations)?,
        BlockHeight::new(3),
    );
    inner.clear_calls();
    let source = CheckpointBesideBlockSource::new(inner.clone());
    *source.moved_tip_once.lock() = Some(reported_tip);
    *source.tip_checkpoint_once.lock() = Some(reported_checkpoint);
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        &source,
        &activations,
        BlockHeight::new(3),
        &readiness,
        &cancel,
    );
    let store = tokio::time::timeout(
        Duration::from_secs(20),
        follow_canonical_tip(store, follower),
    )
    .await??;

    assert_eq!(store.event_fence().visible_tip(), sibling);
    assert!(source.tip_checkpoint_once.lock().is_none());
    assert_eq!(
        inner.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Block(BlockHeight::new(3)),
            SourceCall::Checkpoint(BlockHeight::new(3)),
        ]
    );
    Ok(())
}

/// A failed tip block read is reported at once, while the checkpoint read
/// beside it is still waiting on the node.
#[tokio::test]
async fn a_failed_tip_block_read_does_not_wait_for_its_checkpoint_read()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempdir()?;
    let (activations, _blocks, inner, store) =
        store_one_block_below_the_tip(&temporary.path().join("canonical")).await?;
    let source = CheckpointBesideBlockSource::new(inner);
    *source.failing_block_and_stalled_checkpoint.lock() = true;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        &source,
        &activations,
        BlockHeight::new(3),
        &readiness,
        &cancel,
    );
    let follow = follow_canonical_tip(store, follower);
    tokio::pin!(follow);
    // The checkpoint read would hold the block error for the follower's
    // five-second request timeout.
    let outage = tokio::select! {
        outage = tokio::time::timeout(
            Duration::from_secs(2),
            first_node_unavailable_detail(&readiness),
        ) => outage,
        _ = &mut follow => return Err("the follower stopped".into()),
    };
    cancel.cancel();
    let _ = follow.await;

    assert!(
        outage.is_ok(),
        "the block error must not wait for the stalled checkpoint read"
    );
    Ok(())
}

/// A failed tip checkpoint read is the iteration's answer: it is not retried
/// for the same block.
#[tokio::test]
async fn a_refused_tip_checkpoint_is_not_retried() -> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempdir()?;
    let (activations, _blocks, inner, store) =
        store_one_block_below_the_tip(&temporary.path().join("canonical")).await?;
    let source = CheckpointBesideBlockSource::new(inner);
    *source.refused_checkpoint_once.lock() = true;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        &source,
        &activations,
        BlockHeight::new(3),
        &readiness,
        &cancel,
    );
    let follow = follow_canonical_tip(store, follower);
    tokio::pin!(follow);
    let _ = tokio::time::timeout(Duration::from_secs(5), &mut follow).await;
    cancel.cancel();

    let events = source.events.lock().clone();
    let mut run = 0;
    let mut longest = 0;
    for event in &events {
        if *event == "checkpoint" {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 0;
        }
    }
    assert_eq!(
        longest, 1,
        "a failed tip checkpoint must not be retried: {events:?}"
    );
    Ok(())
}

/// A block that does not have the observed tip's hash drops the stalled
/// checkpoint read instead of waiting for it.
#[tokio::test]
async fn a_sibling_block_drops_a_stalled_tip_checkpoint() -> Result<(), Box<dyn std::error::Error>>
{
    let temporary = tempdir()?;
    let (activations, blocks, inner, store) =
        store_one_block_below_the_tip(&temporary.path().join("canonical")).await?;
    let source = CheckpointBesideBlockSource::new(inner);
    *source.moved_tip_once.lock() = Some(BlockId::new(
        BlockHeight::new(3),
        zinder_core::BlockHash::from_bytes([0x5a; 32]),
    ));
    *source.stalled_checkpoint_once.lock() = true;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        &source,
        &activations,
        BlockHeight::new(3),
        &readiness,
        &cancel,
    );
    let store = tokio::time::timeout(
        Duration::from_secs(2),
        follow_canonical_tip(store, follower),
    )
    .await
    .map_err(|_| "the stalled checkpoint delayed the sibling block")??;

    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 3)?);
    Ok(())
}

/// A tip that moved before the block read leaves the tip's checkpoint unused.
///
/// The node refuses that checkpoint read for the hash it no longer serves,
/// and the follower reads the checkpoint of the block it read instead, then
/// appends that block.
#[tokio::test]
async fn a_tip_that_moved_before_the_block_read_appends_with_the_blocks_own_checkpoint()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempdir()?;
    let (activations, blocks, inner, store) =
        store_one_block_below_the_tip(&temporary.path().join("canonical")).await?;
    let source = CheckpointBesideBlockSource::new(inner.clone());
    *source.moved_tip_once.lock() = Some(BlockId::new(
        BlockHeight::new(3),
        zinder_core::BlockHash::from_bytes([0x5a; 32]),
    ));
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        &source,
        &activations,
        BlockHeight::new(3),
        &readiness,
        &cancel,
    );
    let store = follow_canonical_tip(store, follower).await?;

    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 3)?);
    assert_eq!(
        inner.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Checkpoint(BlockHeight::new(3)),
            SourceCall::Block(BlockHeight::new(3)),
            SourceCall::Checkpoint(BlockHeight::new(3)),
        ]
    );
    Ok(())
}

/// Proves settlement moves from 1 to the *locally stored* block 2 only when
/// the next visible height reaches 4 under a two-block reorg window.
#[tokio::test]
async fn canonical_follower_settles_from_local_header_without_historical_source_reads()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let blocks = parseable_multi_block_chain()?;
    let checkpoints = checkpoints_for_parseable_chain(&blocks, &activations)?;
    let source = RecordingParseableSource::new(blocks.clone(), checkpoints, BlockHeight::new(2));
    let temporary = tempdir()?;
    let store_path = temporary.path().join("canonical");
    let first = block_id(&blocks, 1)?;
    let second = block_id(&blocks, 2)?;
    let build_tip = second;
    let build_plan = CanonicalStoreBuildPlan::complete(
        &activations,
        blocks
            .get(&BlockHeight::new(1))
            .ok_or("parseable chain must contain height 1")?
            .block_time_seconds
            .saturating_sub(1),
        build_tip,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(2)?,
    )?;
    let builder = RocksDbCanonicalBuilder::create_fresh(
        &store_path,
        build_plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let construction = CanonicalConstructionConfig::for_local_tests(
        Duration::from_secs(5),
        Arc::clone(&activations),
    );
    let built = load_fresh_canonical(builder, &source, &construction).await?;
    let validated = built.builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        first,
        UnixTimestampMillis::new(1_783_933_200_000),
    ))?;
    let store = validated.publish_baseline(publication)?;

    assert_eq!(store.event_fence().visible_tip(), second);
    assert_eq!(store.chain_epoch()?.settled_tip_height, BlockHeight::new(1));
    source.set_tip_height(BlockHeight::new(4));
    source.clear_calls();

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &source,
        activations,
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 0,
            target_height: Some(BlockHeight::new(4)),
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        &readiness,
        &cancel,
    );
    let store = follow_canonical_tip(store, follower).await?;

    let fourth = block_id(&blocks, 4)?;
    assert_eq!(store.event_fence().visible_tip(), fourth);
    let epoch = store.chain_epoch()?;
    assert_eq!(epoch.visible_tip_height, BlockHeight::new(4));
    assert_eq!(epoch.settled_tip_height, BlockHeight::new(2));
    assert_eq!(epoch.settled_tip_hash, second.hash);
    assert_eq!(
        source.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Block(BlockHeight::new(3)),
            SourceCall::Checkpoint(BlockHeight::new(3)),
            SourceCall::Tip,
            SourceCall::Block(BlockHeight::new(4)),
            SourceCall::Checkpoint(BlockHeight::new(4)),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn canonical_follower_cancellation_after_reorg_preparation_preserves_original_fence()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store_path = temporary.path().join("canonical");
    let store = publish_parseable_store(
        &source,
        &original,
        Arc::clone(&activations),
        &store_path,
        3,
        BlockHeight::new(1),
    )
    .await?;
    let original_fence = store.event_fence();

    let replacement = forked_parseable_chain(&original, 3, 4, 59)?;
    source.replace_chain(
        replacement.clone(),
        checkpoints_for_parseable_chain(&replacement, &activations)?,
        BlockHeight::new(4),
    );
    source.clear_calls();
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    source.cancel_after_checkpoint(BlockHeight::new(4), cancel.clone());
    let follower = CanonicalFollower::new(
        &source,
        Arc::clone(&activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 0,
            target_height: None,
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        &readiness,
        &cancel,
    );
    let store = follow_canonical_tip(store, follower).await?;

    assert_eq!(store.event_fence(), original_fence);
    assert_eq!(store.displaced_block_count()?, 0);
    assert_eq!(
        source.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Block(BlockHeight::new(4)),
            SourceCall::Block(BlockHeight::new(3)),
            SourceCall::Block(BlockHeight::new(2)),
            SourceCall::Checkpoint(BlockHeight::new(3)),
            SourceCall::Checkpoint(BlockHeight::new(4)),
        ]
    );
    drop(store);

    let reopened = zinder_store::RocksDbCanonicalStore::open_ready(
        &store_path,
        &activations,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(3)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(reopened.event_fence(), original_fence);
    assert_eq!(reopened.displaced_block_count()?, 0);
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one public follower proof covers bounded discovery, atomic replacement, archive, reopen, and the subsequent append"
)]
async fn canonical_follower_replaces_shallow_fork_reopens_and_continues_appending()
-> Result<(), Box<dyn std::error::Error>> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let writer_commits = || {
        metrics.render().lines().find_map(|line| {
            line.strip_prefix(
                "zinder_chain_tip_visibility_delay_seconds_count{stage=\"writer_commit\"} ",
            )
            .map(str::to_owned)
        })
    };
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let original_checkpoints = checkpoints_for_parseable_chain(&original, &activations)?;
    let source =
        RecordingParseableSource::new(original.clone(), original_checkpoints, BlockHeight::new(4));
    let temporary = tempdir()?;
    let store_path = temporary.path().join("canonical");
    let store = publish_parseable_store(
        &source,
        &original,
        Arc::clone(&activations),
        &store_path,
        3,
        BlockHeight::new(1),
    )
    .await?;
    let original_fence = store.event_fence();
    let original_three = block_id(&original, 3)?;
    let original_four = block_id(&original, 4)?;

    let replacement = forked_parseable_chain(&original, 3, 5, 31)?;
    let replacement_checkpoints = checkpoints_for_parseable_chain(&replacement, &activations)?;
    let replacement_three = block_id(&replacement, 3)?;
    let replacement_four = block_id(&replacement, 4)?;
    source.replace_chain(
        replacement.clone(),
        replacement_checkpoints,
        BlockHeight::new(4),
    );
    source.clear_calls();
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    source.cancel_after_tip_call(2, cancel.clone());
    let follower = CanonicalFollower::new(
        &source,
        Arc::clone(&activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 0,
            target_height: None,
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        &readiness,
        &cancel,
    );
    let store = follow_canonical_tip(store, follower).await?;

    assert_eq!(store.event_fence().chain_epoch_id().value(), 2);
    assert_eq!(store.event_fence().chain_event_sequence(), 2);
    assert_eq!(store.event_fence().visible_tip(), replacement_four);
    assert_ne!(
        store.event_fence().sequence_digest(),
        original_fence.sequence_digest()
    );
    assert_eq!(store.chain_epoch()?.settled_tip_height, BlockHeight::new(1));
    assert_eq!(store.displaced_block_count()?, 2);
    assert_eq!(
        store
            .displaced_block_summary_page(
                None,
                std::num::NonZeroU32::new(2).ok_or("archive page limit must be nonzero")?,
            )?
            .blocks
            .into_iter()
            .filter(|block| block.displacement_event_sequence == 2)
            .map(|block| BlockId::new(block.header.height, block.block_hash))
            .collect::<Vec<_>>(),
        vec![original_four, original_three]
    );
    assert_eq!(
        store
            .block_header_at(BlockHeight::new(3))?
            .map(|header| BlockId::new(header.height, header.block_hash)),
        Some(replacement_three)
    );
    assert_eq!(
        source.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Block(BlockHeight::new(4)),
            SourceCall::Block(BlockHeight::new(3)),
            SourceCall::Block(BlockHeight::new(2)),
            SourceCall::Checkpoint(BlockHeight::new(3)),
            SourceCall::Checkpoint(BlockHeight::new(4)),
            SourceCall::Tip,
        ]
    );
    assert_eq!(
        writer_commits(),
        Some("1".to_owned()),
        "the replacement commit records its writer_commit stage"
    );
    let replacement_fence = store.event_fence();
    drop(store);

    let reopened = zinder_store::RocksDbCanonicalStore::open_ready(
        &store_path,
        &activations,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(3)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(reopened.event_fence(), replacement_fence);
    assert_eq!(reopened.displaced_block_count()?, 2);

    source.set_tip_height(BlockHeight::new(5));
    source.clear_calls();
    let append_cancel = CancellationToken::new();
    let append_readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let follower = CanonicalFollower::new(
        &source,
        activations,
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 0,
            target_height: Some(BlockHeight::new(5)),
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        &append_readiness,
        &append_cancel,
    );
    let store = follow_canonical_tip(reopened, follower).await?;
    assert_eq!(
        store.event_fence().visible_tip(),
        block_id(&replacement, 5)?
    );
    assert_eq!(store.event_fence().chain_epoch_id().value(), 3);
    assert_eq!(store.chain_epoch()?.settled_tip_height, BlockHeight::new(2));
    assert_eq!(store.displaced_block_count()?, 2);
    assert_eq!(
        source.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Block(BlockHeight::new(5)),
            SourceCall::Checkpoint(BlockHeight::new(5)),
        ]
    );
    assert_eq!(
        writer_commits(),
        Some("2".to_owned()),
        "the append commit records its writer_commit stage"
    );
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one refusal proof binds typed readiness, exact source bounds, reopen, and no-mutation assertions"
)]
async fn canonical_follower_refuses_a_fork_below_settlement_without_mutation()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store_path = temporary.path().join("canonical");
    let store = publish_parseable_store(
        &source,
        &original,
        Arc::clone(&activations),
        &store_path,
        2,
        BlockHeight::new(2),
    )
    .await?;
    let original_fence = store.event_fence();
    let original_four = block_id(&original, 4)?;
    let over_window = forked_parseable_chain(&original, 2, 4, 47)?;
    source.replace_chain(
        over_window.clone(),
        checkpoints_for_parseable_chain(&over_window, &activations)?,
        BlockHeight::new(4),
    );
    source.clear_calls();
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &source,
        Arc::clone(&activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 0,
            target_height: None,
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        &readiness,
        &cancel,
    );
    let error = follow_canonical_tip(store, follower)
        .await
        .err()
        .ok_or("over-window fork must fail")?;
    assert!(matches!(
        error,
        zinder_ingest::CanonicalFollowError::ReorgWindowExceeded(evidence)
            if evidence.required_depth == 3 && evidence.configured_window_blocks == 2
    ));
    assert!(matches!(
        readiness.runtime_readiness().report().cause,
        ReadinessCause::ReorgWindowExceeded {
            depth: 3,
            configured: 2,
            covered: Some(2),
        }
    ));
    assert_eq!(
        source.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Block(BlockHeight::new(4)),
            SourceCall::Block(BlockHeight::new(3)),
        ]
    );

    let reopened = zinder_store::RocksDbCanonicalStore::open_ready(
        &store_path,
        &activations,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(2)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(reopened.event_fence(), original_fence);
    assert_eq!(reopened.displaced_block_count()?, 0);
    assert_eq!(
        reopened
            .block_header_at(BlockHeight::new(4))?
            .map(|header| BlockId::new(header.height, header.block_hash)),
        Some(original_four)
    );
    Ok(())
}

/// A writer parked on an over-window fork keeps serving its control plane
/// from the frozen fence, and its halt survives other readiness writers until
/// termination.
#[tokio::test]
async fn parked_follower_serves_its_frozen_fence_until_termination()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &original,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        2,
        BlockHeight::new(2),
    )
    .await?;
    let original_fence = store.event_fence();
    let over_window = forked_parseable_chain(&original, 2, 4, 91)?;
    source.replace_chain(
        over_window.clone(),
        checkpoints_for_parseable_chain(&over_window, &activations)?,
        BlockHeight::new(4),
    );
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, commands) = zinder_ingest::canonical_control_channel();
    let follower = single_pass_follower(&source, &activations, &readiness, &cancel);
    // Polled first, so its status request is queued before the reopened
    // writer's first source observation.
    let observe_parked = async {
        let before_observation = canonical.writer_status().await;
        while !matches!(
            readiness.runtime_readiness().report().cause,
            ReadinessCause::ReorgWindowExceeded { .. }
        ) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        readiness.publish_admission(zinder_runtime::ReadinessState::ready(Some(4)));
        let snapshot = canonical.writer_status().await;
        cancel.cancel();
        (before_observation, snapshot)
    };
    let ((before_observation, snapshot), outcome) = tokio::join!(
        observe_parked,
        follow_canonical_tip_with_control(store, follower, commands),
    );

    // The reopened writer never reports its persisted fence as confirmed:
    // it goes from an unconfirmed tip straight to the halt.
    let before_observation = before_observation?;
    assert!(before_observation.tip_unconfirmed);
    assert!(before_observation.reorg_window_exceeded.is_none());
    let snapshot = snapshot?;
    assert!(snapshot.tip_unconfirmed);
    // Canonical-status readers attest the frozen fence, so the halt must ride
    // on the same response or they would report ready on a stopped chain.
    let halt = snapshot
        .reorg_window_exceeded
        .ok_or("a parked writer must report its halt with its writer status")?;
    assert_eq!((halt.depth, halt.configured), (3, 2));
    let frozen_fence = snapshot
        .fence
        .ok_or("a parked writer must report its frozen fence")?;
    assert_eq!(
        frozen_fence.event_sequence,
        original_fence.chain_event_sequence()
    );
    assert_eq!(
        frozen_fence.visible_tip_height,
        original_fence.visible_tip().height.value()
    );
    assert!(matches!(
        readiness.runtime_readiness().report().cause,
        ReadinessCause::ReorgWindowExceeded {
            depth: 3,
            configured: 2,
            covered: Some(2),
        }
    ));
    assert!(matches!(
        outcome,
        Err(zinder_ingest::CanonicalFollowError::ReorgWindowExceeded(_))
    ));
    Ok(())
}

/// A writer that confirmed its tip reports it unconfirmed as soon as the
/// node moves to an equal-height fork, while the replacement that follows
/// that fork is still being prepared.
#[tokio::test]
async fn a_displaced_tip_reads_unconfirmed_while_its_replacement_is_prepared()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &original,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        3,
        BlockHeight::new(1),
    )
    .await?;
    let fork = forked_parseable_chain(&original, 4, 4, 7)?;
    let fork_checkpoints = checkpoints_for_parseable_chain(&fork, &activations)?;
    let (second_tip_read, resume_tip_read) = source.pause_tip_call(2);
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, commands) = zinder_ingest::canonical_control_channel();
    let follower = single_pass_follower(&source, &activations, &readiness, &cancel);
    let observe = async {
        second_tip_read.notified().await;
        let confirmed = canonical.writer_status().await?;
        source.replace_chain(fork, fork_checkpoints, BlockHeight::new(4));
        let (entered, stalled) = oneshot::channel();
        *source.stall_block_read.lock() = Some(entered);
        resume_tip_read.notify_one();
        stalled.await?;
        let preparing = canonical.writer_status().await?;
        cancel.cancel();
        Ok::<_, Box<dyn std::error::Error>>((confirmed, preparing))
    };
    let (statuses, outcome) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            observe,
            follow_canonical_tip_with_control(store, follower, commands)
        )
    })
    .await?;
    let (confirmed, preparing) = statuses?;
    outcome?;

    assert!(!confirmed.tip_unconfirmed);
    assert!(preparing.tip_unconfirmed);
    assert_eq!(
        confirmed.fence, preparing.fence,
        "the displaced tip is still the visible one while its replacement is prepared"
    );
    Ok(())
}

/// A reopened writer reports its persisted tip as unconfirmed until a source
/// observation finds that tip on the node's branch, including while the
/// source is unreachable, and only then as confirmed.
#[tokio::test]
async fn reopened_writer_reports_an_unconfirmed_tip_until_the_source_confirms_it()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &original,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        3,
        BlockHeight::new(1),
    )
    .await?;
    // The node is unreachable when the writer reopens: its tip has no block.
    source.set_tip_height(BlockHeight::new(99));
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, commands) = zinder_ingest::canonical_control_channel();
    let follower = single_pass_follower(&source, &activations, &readiness, &cancel);
    let observe = async {
        let before_observation = canonical.writer_status().await?;
        while !matches!(
            readiness.runtime_readiness().report().cause,
            ReadinessCause::NodeUnavailable(_)
        ) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let while_unreachable = canonical.writer_status().await?;
        source.set_tip_height(BlockHeight::new(4));
        while !readiness.runtime_readiness().report().is_ready {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let after_confirmation = canonical.writer_status().await?;
        cancel.cancel();
        Ok::<_, tonic::Status>((before_observation, while_unreachable, after_confirmation))
    };
    let (statuses, outcome) = tokio::join!(
        observe,
        follow_canonical_tip_with_control(store, follower, commands),
    );
    let (before_observation, while_unreachable, after_confirmation) = statuses?;
    outcome?;

    assert!(before_observation.tip_unconfirmed);
    assert!(while_unreachable.tip_unconfirmed);
    assert!(!after_confirmation.tip_unconfirmed);
    assert_eq!(
        before_observation.fence, after_confirmation.fence,
        "the persisted fence alone must not confirm the tip"
    );
    Ok(())
}

/// A node tip at or below the settled tip on the writer's own branch is behind,
/// not forked.
///
/// This is a node restart that lost its unfinalized blocks: the writer waits
/// unready and unconfirmed, without parking or mutating, and resumes once the
/// node catches up.
#[tokio::test]
async fn node_behind_the_settled_tip_on_the_canonical_branch_waits_instead_of_parking()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    for behind_tip in [BlockHeight::new(2), BlockHeight::new(1)] {
        let source = RecordingParseableSource::new(
            original.clone(),
            checkpoints_for_parseable_chain(&original, &activations)?,
            BlockHeight::new(4),
        );
        let temporary = tempdir()?;
        let store = publish_parseable_store(
            &source,
            &original,
            Arc::clone(&activations),
            &temporary.path().join("canonical"),
            2,
            BlockHeight::new(2),
        )
        .await?;
        let original_fence = store.event_fence();
        source.set_tip_height(behind_tip);
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let cancel = CancellationToken::new();
        let (canonical, commands) = zinder_ingest::canonical_control_channel();
        let follower = single_pass_follower(&source, &activations, &readiness, &cancel);
        let observe = async {
            while !matches!(
                readiness.runtime_readiness().report().cause,
                ReadinessCause::UpstreamTipRegressed {
                    local_tip_height: 4,
                    observed_tip_height,
                } if observed_tip_height == behind_tip.value()
            ) {
                if matches!(
                    readiness.runtime_readiness().report().cause,
                    ReadinessCause::ReorgWindowExceeded { .. }
                ) {
                    cancel.cancel();
                    return Err(tonic::Status::failed_precondition(
                        "a node behind on the canonical branch must not park the writer",
                    ));
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let report = readiness.runtime_readiness().report();
            assert_eq!(report.target_height, Some(behind_tip.value()));
            let while_behind = canonical.writer_status().await?;
            source.set_tip_height(BlockHeight::new(4));
            while !readiness.runtime_readiness().report().is_ready {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let after_catch_up = canonical.writer_status().await?;
            cancel.cancel();
            Ok::<_, tonic::Status>((while_behind, after_catch_up))
        };
        let (statuses, outcome) = tokio::join!(
            observe,
            follow_canonical_tip_with_control(store, follower, commands),
        );
        let (while_behind, after_catch_up) = statuses?;
        let store = outcome?;

        assert!(while_behind.tip_unconfirmed);
        assert!(while_behind.reorg_window_exceeded.is_none());
        assert_eq!(
            while_behind.upstream_tip_regressed,
            Some(zinder_proto::v1::ops::UpstreamTipRegressedDetail {
                local_tip_height: 4,
                observed_tip_height: behind_tip.value(),
            })
        );
        assert!(!after_catch_up.tip_unconfirmed);
        assert!(after_catch_up.upstream_tip_regressed.is_none());
        assert_eq!(store.event_fence(), original_fence);
        assert_eq!(store.displaced_block_count()?, 0);
    }
    Ok(())
}

/// A node tip at the settled height on another branch is a fork below
/// settlement, so the writer parks on it as on any deeper fork.
#[tokio::test]
async fn node_behind_the_settled_tip_on_a_conflicting_branch_parks()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &original,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        2,
        BlockHeight::new(2),
    )
    .await?;
    let conflicting = forked_parseable_chain(&original, 2, 2, 53)?;
    source.replace_chain(
        conflicting.clone(),
        checkpoints_for_parseable_chain(&conflicting, &activations)?,
        BlockHeight::new(2),
    );
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = single_pass_follower(&source, &activations, &readiness, &cancel);
    let error = follow_canonical_tip(store, follower)
        .await
        .err()
        .ok_or("a conflicting node tip below settlement must park")?;
    assert!(matches!(
        error,
        zinder_ingest::CanonicalFollowError::ReorgWindowExceeded(evidence)
            if evidence.required_depth == 3
                && evidence.source_tip.height == BlockHeight::new(2)
    ));
    assert!(matches!(
        readiness.runtime_readiness().report().cause,
        ReadinessCause::ReorgWindowExceeded { depth: 3, .. }
    ));
    Ok(())
}

/// A committed append confirms a reopened writer's tip: the appended block
/// named the visible tip as its parent.
#[tokio::test]
async fn committed_append_confirms_a_reopened_writer_tip() -> Result<(), Box<dyn std::error::Error>>
{
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        BlockHeight::new(3),
    );
    let temporary = tempdir()?;
    let built = original
        .range(..=BlockHeight::new(3))
        .map(|(height, block)| (*height, block.clone()))
        .collect::<BTreeMap<_, _>>();
    let store = publish_parseable_store(
        &source,
        &built,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        3,
        BlockHeight::new(1),
    )
    .await?;
    source.set_tip_height(BlockHeight::new(4));
    let (before, after) =
        Box::pin(statuses_around_first_commit(store, &source, &activations)).await?;
    assert!(before.tip_unconfirmed);
    assert!(!after.tip_unconfirmed);
    assert_eq!(after.fence.map(|fence| fence.visible_tip_height), Some(4));
    Ok(())
}

/// A committed replacement confirms a reopened writer's tip: the store then
/// carries the node's branch.
#[tokio::test]
async fn committed_replacement_confirms_a_reopened_writer_tip()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &original,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        3,
        BlockHeight::new(1),
    )
    .await?;
    let original_fence = store.event_fence();
    let fork = forked_parseable_chain(&original, 3, 4, 107)?;
    source.replace_chain(
        fork.clone(),
        checkpoints_for_parseable_chain(&fork, &activations)?,
        BlockHeight::new(4),
    );
    let (before, after) =
        Box::pin(statuses_around_first_commit(store, &source, &activations)).await?;
    assert!(before.tip_unconfirmed);
    assert!(!after.tip_unconfirmed);
    assert_ne!(
        after.fence.map(|fence| fence.event_sequence),
        Some(original_fence.chain_event_sequence())
    );
    Ok(())
}

/// Returns the writer status before the reopened writer's first source
/// observation and the one after its first commit.
///
/// The source becomes unreachable once that commit is done, so no at-tip
/// observation can confirm the tip in its place.
async fn statuses_around_first_commit(
    store: zinder_store::RocksDbCanonicalStore,
    source: &RecordingParseableSource,
    activations: &Arc<NetworkUpgradeActivations>,
) -> Result<
    (
        zinder_proto::v1::ingest::CanonicalWriterStatusResponse,
        zinder_proto::v1::ingest::CanonicalWriterStatusResponse,
    ),
    Box<dyn std::error::Error>,
> {
    source.clear_calls();
    let (second_tip_call, resume_second_tip_call) = source.pause_tip_call(2);
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, commands) = zinder_ingest::canonical_control_channel();
    let follower = single_pass_follower(source, activations, &readiness, &cancel);
    // Polled first, so its first request is queued before the writer's first
    // source observation.
    let observe = async {
        let before = canonical.writer_status().await?;
        second_tip_call.notified().await;
        source.set_tip_height(BlockHeight::new(99));
        resume_second_tip_call.notify_one();
        while !matches!(
            readiness.runtime_readiness().report().cause,
            ReadinessCause::NodeUnavailable(_)
        ) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let after = canonical.writer_status().await?;
        cancel.cancel();
        Ok::<_, tonic::Status>((before, after))
    };
    let (statuses, outcome) = tokio::join!(
        observe,
        follow_canonical_tip_with_control(store, follower, commands),
    );
    outcome?;
    Ok(statuses?)
}

/// With a three-block window over tip 4 and settled tip 1, forks two and
/// three blocks deep are replaced and a four-block fork parks the writer.
#[tokio::test]
async fn canonical_follower_replaces_through_its_window_and_refuses_one_block_deeper()
-> Result<(), Box<dyn std::error::Error>> {
    const WINDOW: u32 = 3;
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    for depth in [WINDOW - 1, WINDOW, WINDOW + 1] {
        let source = RecordingParseableSource::new(
            original.clone(),
            checkpoints_for_parseable_chain(&original, &activations)?,
            BlockHeight::new(4),
        );
        let temporary = tempdir()?;
        let store = publish_parseable_store(
            &source,
            &original,
            Arc::clone(&activations),
            &temporary.path().join("canonical"),
            WINDOW,
            BlockHeight::new(1),
        )
        .await?;
        let original_fence = store.event_fence();
        let fork_height = 5 - depth;
        let fork = forked_parseable_chain(
            &original,
            fork_height,
            4,
            70_u8.saturating_add(u8::try_from(depth)?),
        )?;
        source.replace_chain(
            fork.clone(),
            checkpoints_for_parseable_chain(&fork, &activations)?,
            BlockHeight::new(4),
        );
        source.clear_calls();
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let cancel = CancellationToken::new();
        source.cancel_after_tip_call(2, cancel.clone());
        let outcome = follow_canonical_tip(
            store,
            single_pass_follower(&source, &activations, &readiness, &cancel),
        )
        .await;
        if depth <= WINDOW {
            let store = outcome?;
            assert_eq!(store.event_fence().visible_tip(), block_id(&fork, 4)?);
            assert_eq!(store.chain_epoch()?.settled_tip_height, BlockHeight::new(1));
            assert_eq!(store.displaced_block_count()?, u64::from(depth));
        } else {
            let error = outcome
                .err()
                .ok_or("a fork deeper than the window must fail")?;
            assert!(matches!(
                error,
                zinder_ingest::CanonicalFollowError::ReorgWindowExceeded(evidence)
                    if evidence.required_depth == depth
                        && evidence.configured_window_blocks == WINDOW
                        && evidence.local_tip == original_fence.visible_tip()
            ));
            assert!(matches!(
                readiness.runtime_readiness().report().cause,
                ReadinessCause::ReorgWindowExceeded {
                    depth: 4,
                    configured: 3,
                    covered: Some(3),
                }
            ));
        }
    }
    Ok(())
}

/// A writer that reopens with a larger window holds its settled tip, so the
/// replaceable suffix grows with new blocks and a fork deeper than the
/// construction window is followed.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one proof binds the in-place raise, the held settlement, and the deeper replacement"
)]
async fn canonical_follower_follows_a_deeper_fork_after_an_in_place_window_raise()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store_path = temporary.path().join("canonical");
    drop(
        publish_parseable_store(
            &source,
            &original,
            Arc::clone(&activations),
            &store_path,
            2,
            BlockHeight::new(2),
        )
        .await?,
    );
    let store = zinder_store::RocksDbCanonicalStore::open_ready_with_network_upgrade_schedule(
        &store_path,
        &activations,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(3)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(store.reorg_policy(), CanonicalReorgPolicy::new(3)?);
    assert_eq!(
        store.build_plan().reorg_policy(),
        CanonicalReorgPolicy::new(2)?
    );

    let extended = forked_parseable_chain(&original, 5, 5, 0)?;
    source.replace_chain(
        extended.clone(),
        checkpoints_for_parseable_chain(&extended, &activations)?,
        BlockHeight::new(5),
    );
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &source,
        Arc::clone(&activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 0,
            target_height: Some(BlockHeight::new(5)),
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        &readiness,
        &cancel,
    );
    let store = follow_canonical_tip(store, follower).await?;
    assert_eq!(store.event_fence().visible_tip(), block_id(&extended, 5)?);
    // Under the construction window the settled tip would advance to 3.
    assert_eq!(store.chain_epoch()?.settled_tip_height, BlockHeight::new(2));

    let fork = forked_parseable_chain(&extended, 3, 5, 83)?;
    source.replace_chain(
        fork.clone(),
        checkpoints_for_parseable_chain(&fork, &activations)?,
        BlockHeight::new(5),
    );
    source.clear_calls();
    let cancel = CancellationToken::new();
    source.cancel_after_tip_call(2, cancel.clone());
    let store = follow_canonical_tip(
        store,
        single_pass_follower(&source, &activations, &readiness, &cancel),
    )
    .await?;
    assert_eq!(store.event_fence().visible_tip(), block_id(&fork, 5)?);
    assert_eq!(store.chain_epoch()?.settled_tip_height, BlockHeight::new(2));
    assert_eq!(store.displaced_block_count()?, 3);
    drop(store);

    let error = zinder_store::RocksDbCanonicalStore::open_ready_with_network_upgrade_schedule(
        &store_path,
        &activations,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(2)?,
        RocksDbResourceBudget::for_local_tests(),
    )
    .err()
    .ok_or("lowering the raised window must be refused")?;
    assert!(
        error.to_string().contains("never lowered in place"),
        "{error}"
    );
    Ok(())
}

/// Right after a raise, the replaceable depth is still the construction
/// window, so a halt reports the depth the window covered rather than implying
/// that the new window was exceeded.
#[tokio::test]
async fn halt_during_a_raised_window_ramp_reports_the_covered_depth()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store_path = temporary.path().join("canonical");
    drop(
        publish_parseable_store(
            &source,
            &original,
            Arc::clone(&activations),
            &store_path,
            2,
            BlockHeight::new(2),
        )
        .await?,
    );
    let store = zinder_store::RocksDbCanonicalStore::open_ready_with_network_upgrade_schedule(
        &store_path,
        &activations,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(3)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let fork = forked_parseable_chain(&original, 2, 4, 97)?;
    source.replace_chain(
        fork.clone(),
        checkpoints_for_parseable_chain(&fork, &activations)?,
        BlockHeight::new(4),
    );
    source.clear_calls();
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    source.cancel_after_tip_call(2, cancel.clone());
    let error = follow_canonical_tip(
        store,
        single_pass_follower(&source, &activations, &readiness, &cancel),
    )
    .await
    .err()
    .ok_or("a fork below the held settled tip must park")?;

    assert!(matches!(
        error,
        zinder_ingest::CanonicalFollowError::ReorgWindowExceeded(evidence)
            if evidence.required_depth == 3
                && evidence.configured_window_blocks == 3
                && evidence.covered_depth_blocks == 2
    ));
    assert!(matches!(
        readiness.runtime_readiness().report().cause,
        ReadinessCause::ReorgWindowExceeded {
            depth: 3,
            configured: 3,
            covered: Some(2),
        }
    ));
    Ok(())
}

/// The replacement budget covers the source blocks fork discovery holds.
///
/// A replacement whose fetched blocks alone exceed it fails during discovery,
/// before preparing any block, with a typed error and no canonical write.
#[tokio::test]
async fn replacement_beyond_its_memory_budget_fails_closed_without_mutation()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let fork = forked_parseable_chain(&original, 3, 4, 101)?;
    let error =
        follow_fork_with_replacement_budget(&original, &fork, &activations, NonZeroU64::MIN)
            .await?;
    assert!(
        matches!(
            error,
            zinder_ingest::CanonicalFollowError::ReplacementBytesExceeded {
                prepared_blocks: 0,
                max_replacement_bytes: 1,
                held_bytes: 2..,
                ..
            }
        ),
        "{error}"
    );
    Ok(())
}

/// A fork already known to start below settlement parks with
/// `ReorgWindowExceeded` even when discovery exceeds the replacement budget,
/// instead of exiting on the budget.
#[tokio::test]
async fn fork_below_settlement_parks_before_the_replacement_budget_applies()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let fork = forked_parseable_chain(&original, 1, 4, 103)?;
    let error =
        follow_fork_with_replacement_budget(&original, &fork, &activations, NonZeroU64::MIN)
            .await?;
    assert!(
        matches!(
            error,
            zinder_ingest::CanonicalFollowError::ReorgWindowExceeded(ref evidence)
                if evidence.configured_window_blocks == 3
        ),
        "{error}"
    );
    Ok(())
}

async fn follow_fork_with_replacement_budget(
    original: &BTreeMap<BlockHeight, SourceBlock>,
    fork: &BTreeMap<BlockHeight, SourceBlock>,
    activations: &Arc<NetworkUpgradeActivations>,
    max_replacement_bytes: NonZeroU64,
) -> Result<zinder_ingest::CanonicalFollowError, Box<dyn std::error::Error>> {
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(original, activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        original,
        Arc::clone(activations),
        &temporary.path().join("canonical"),
        3,
        BlockHeight::new(1),
    )
    .await?;
    let original_fence = store.event_fence();
    source.replace_chain(
        fork.clone(),
        checkpoints_for_parseable_chain(fork, activations)?,
        BlockHeight::new(4),
    );
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &source,
        Arc::clone(activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 0,
            target_height: None,
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        &readiness,
        &cancel,
    );
    let error = follow_canonical_tip(store, follower)
        .await
        .err()
        .ok_or("a replacement beyond its budget must fail")?;
    let reopened = zinder_store::RocksDbCanonicalStore::open_ready(
        temporary.path().join("canonical"),
        activations,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(3)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(reopened.event_fence(), original_fence);
    assert_eq!(reopened.displaced_block_count()?, 0);
    Ok(error)
}

fn follower_to_target<'a, Source: NodeSource>(
    source: &'a Source,
    activations: &Arc<NetworkUpgradeActivations>,
    target_height: BlockHeight,
    readiness: &'a ComposedReadiness,
    cancel: &'a CancellationToken,
) -> CanonicalFollower<'a, Source> {
    CanonicalFollower::new(
        source,
        Arc::clone(activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 0,
            target_height: Some(target_height),
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        readiness,
        cancel,
    )
}

pub(super) fn single_pass_follower<'a>(
    source: &'a RecordingParseableSource,
    activations: &Arc<NetworkUpgradeActivations>,
    readiness: &'a ComposedReadiness,
    cancel: &'a CancellationToken,
) -> CanonicalFollower<'a, RecordingParseableSource> {
    CanonicalFollower::new(
        source,
        Arc::clone(activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 0,
            target_height: None,
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        readiness,
        cancel,
    )
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the fairness proof keeps both queued maintenance steps, the gated source observation, and cancellation in one causal timeline"
)]
async fn retention_steps_yield_to_canonical_source_observation()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempdir()?;
    let store_path = temporary.path().join("canonical");
    let blocks = parseable_multi_block_chain()?;
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let checkpoints = checkpoints_for_parseable_chain(&blocks, &activations)?;
    let source = RecordingParseableSource::new(blocks.clone(), checkpoints, BlockHeight::new(4));
    let store = publish_parseable_store(
        &source,
        &blocks,
        Arc::clone(&activations),
        &store_path,
        4,
        BlockHeight::new(4),
    )
    .await?;
    for transaction_tag in 1_u8..=3 {
        let _envelope = store.append_mempool_event(
            MempoolEvent::Invalidated {
                transaction_id: TransactionId::from_bytes([transaction_tag; 32]),
                reason: MempoolEvictionReason::Unknown,
            },
            UnixTimestampMillis::new(1_000),
        )?;
    }

    let retention = MempoolEventRetentionConfig::new(
        Some(Duration::from_millis(1)),
        Some(Duration::from_millis(1)),
    );
    let budget = MempoolEventRetentionStepBudget::new(
        NonZeroU32::new(1).ok_or("retention event budget must be nonzero")?,
        NonZeroU64::new(1_000_000).ok_or("retention byte budget must be nonzero")?,
    );
    let (command_sender, control_commands) = mpsc::channel(2);
    let (first_reply, first_outcome) = oneshot::channel();
    command_sender
        .send(CanonicalControlCommand::PruneMempoolEvents {
            now: UnixTimestampMillis::new(10_000),
            retention,
            budget,
            reply: first_reply,
        })
        .await?;
    let (second_reply, second_outcome) = oneshot::channel();
    command_sender
        .send(CanonicalControlCommand::PruneMempoolEvents {
            now: UnixTimestampMillis::new(10_000),
            retention,
            budget,
            reply: second_reply,
        })
        .await?;
    drop(command_sender);

    source.clear_calls();
    let cancel = CancellationToken::new();
    source.cancel_after_tip_call(2, cancel.clone());
    let (first_tip_entered, resume_first_tip) = source.pause_tip_call(1);
    let follower_source = source.clone();
    let follower_task = tokio::spawn(async move {
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let follower = CanonicalFollower::new(
            &follower_source,
            activations,
            CanonicalFollowConfig {
                request_timeout: Duration::from_secs(5),
                poll_interval: Duration::ZERO,
                lag_threshold_blocks: 0,
                target_height: None,
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate: None,
                max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: None,
                retained_history_check_interval: None,
                source_tip_wake: None,
            },
            &readiness,
            &cancel,
        );
        follow_canonical_tip_with_control(store, follower, control_commands).await
    });

    tokio::time::timeout(Duration::from_secs(1), first_tip_entered.notified()).await?;
    let first_outcome = tokio::time::timeout(Duration::from_secs(1), first_outcome).await???;
    assert!(first_outcome.has_immediate_work());
    let mut second_outcome = second_outcome;
    assert!(matches!(
        second_outcome.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    resume_first_tip.notify_one();
    let second_outcome = tokio::time::timeout(Duration::from_secs(1), second_outcome).await???;
    assert!(second_outcome.has_immediate_work());
    let _store = tokio::time::timeout(Duration::from_secs(1), follower_task).await???;
    assert_eq!(source.calls(), vec![SourceCall::Tip, SourceCall::Tip]);
    Ok(())
}

/// Follows a published store whose tip equals the node's, with a one-hour
/// poll interval and `wake`, and returns the source and the follower task.
async fn follow_at_tip_with_an_hour_poll(
    store_path: &std::path::Path,
    wake: Option<SourceTipWake>,
    cancel: &CancellationToken,
) -> Result<
    (
        RecordingParseableSource,
        tokio::task::JoinHandle<
            Result<zinder_store::RocksDbCanonicalStore, zinder_ingest::CanonicalFollowError>,
        >,
    ),
    Box<dyn std::error::Error>,
> {
    let blocks = parseable_multi_block_chain()?;
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let checkpoints = checkpoints_for_parseable_chain(&blocks, &activations)?;
    let source = RecordingParseableSource::new(blocks.clone(), checkpoints, BlockHeight::new(4));
    let store = publish_parseable_store(
        &source,
        &blocks,
        Arc::clone(&activations),
        store_path,
        4,
        BlockHeight::new(4),
    )
    .await?;
    source.clear_calls();
    source.cancel_after_tip_call(2, cancel.clone());
    let follower_source = source.clone();
    let follower_cancel = cancel.clone();
    let follower_task = tokio::spawn(async move {
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let follower = CanonicalFollower::new(
            &follower_source,
            activations,
            CanonicalFollowConfig {
                request_timeout: Duration::from_secs(5),
                poll_interval: Duration::from_hours(1),
                lag_threshold_blocks: 0,
                target_height: None,
                event_retention_window: None,
                event_retention_check_interval: Duration::from_hours(1),
                mempool_ready_gate: None,
                max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: None,
                retained_history_check_interval: None,
                source_tip_wake: wake,
            },
            &readiness,
            &follower_cancel,
        );
        follow_canonical_tip(store, follower).await
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while source.tip_call_count() < 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the follower never observed the node's tip"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok((source, follower_task))
}

/// A follower waiting at the tip observes the node again as soon as the node
/// announces a new tip, long before its poll interval passes.
#[tokio::test]
async fn an_announced_node_tip_ends_the_wait_at_the_tip_before_the_poll_interval()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempdir()?;
    let wake = SourceTipWake::new();
    let cancel = CancellationToken::new();
    let (source, follower_task) = follow_at_tip_with_an_hour_poll(
        &temporary.path().join("canonical"),
        Some(wake.clone()),
        &cancel,
    )
    .await?;

    wake.announce();

    let _store = tokio::time::timeout(Duration::from_secs(5), follower_task)
        .await
        .map_err(|_| "the announcement did not end the wait at the tip")???;
    assert_eq!(source.calls(), vec![SourceCall::Tip, SourceCall::Tip]);
    Ok(())
}

/// Without a wake, the follower at the tip observes the node again only when
/// its poll interval passes.
#[tokio::test]
async fn a_follower_without_a_node_tip_wake_waits_for_its_poll_interval()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempdir()?;
    let cancel = CancellationToken::new();
    let (source, follower_task) =
        follow_at_tip_with_an_hour_poll(&temporary.path().join("canonical"), None, &cancel).await?;

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(source.calls(), vec![SourceCall::Tip]);
    cancel.cancel();
    let _store = tokio::time::timeout(Duration::from_secs(5), follower_task).await???;
    Ok(())
}

/// A source-shaped failure keeps the follower alive with a typed
/// `node_unavailable` readiness detail, and the follower resumes appending
/// once the upstream view recovers.
#[tokio::test]
async fn canonical_follower_reports_source_outage_and_resumes_after_recovery()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let blocks = parseable_multi_block_chain()?;
    let checkpoints = checkpoints_for_parseable_chain(&blocks, &activations)?;
    let published: BTreeMap<_, _> = blocks
        .range(..=BlockHeight::new(2))
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    let source =
        RecordingParseableSource::new(published.clone(), checkpoints.clone(), BlockHeight::new(2));
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &published,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        2,
        BlockHeight::new(1),
    )
    .await?;
    // The node advertises a tip whose block it cannot serve yet.
    source.set_tip_height(BlockHeight::new(3));

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower_source = source.clone();
    let follower_readiness = readiness.clone();
    let follower_task = tokio::spawn(async move {
        let follower = CanonicalFollower::new(
            &follower_source,
            activations,
            CanonicalFollowConfig {
                request_timeout: Duration::from_secs(5),
                poll_interval: Duration::ZERO,
                lag_threshold_blocks: 0,
                target_height: Some(BlockHeight::new(3)),
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate: None,
                max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: None,
                retained_history_check_interval: None,
                source_tip_wake: None,
            },
            &follower_readiness,
            &cancel,
        );
        follow_canonical_tip(store, follower).await
    });

    let outage = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let ReadinessCause::NodeUnavailable(detail) =
                readiness.runtime_readiness().report().cause
            {
                return detail;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    assert_eq!(outage.failure_class, "upstream_view_changed");
    assert!(
        outage.last_reason.contains("no block at this height"),
        "{}",
        outage.last_reason
    );
    assert!(!follower_task.is_finished());

    source.replace_chain(blocks.clone(), checkpoints, BlockHeight::new(3));
    let store = tokio::time::timeout(Duration::from_secs(5), follower_task).await???;
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 3)?);
    assert!(!matches!(
        readiness.runtime_readiness().report().cause,
        ReadinessCause::NodeUnavailable(_)
    ));
    Ok(())
}

#[tokio::test]
async fn stalled_block_preparation_replaces_the_at_tip_mempool_wait()
-> Result<(), Box<dyn std::error::Error>> {
    let (at_tip, preparing) = reports_around_stalled_block_read(4).await?;
    for (report, reason) in [
        (at_tip, FollowWaitReason::MempoolHydrationAtTip),
        (preparing, FollowWaitReason::CanonicalProgress),
    ] {
        assert_eq!(
            (report.current_height, report.target_height),
            (Some(4), Some(4))
        );
        assert_eq!(
            report.cause,
            ReadinessCause::Syncing {
                lag_blocks: None,
                wait_reason: Some(reason),
            }
        );
    }
    Ok(())
}

#[tokio::test]
async fn recovered_node_tip_ends_a_direct_outage_before_block_preparation()
-> Result<(), Box<dyn std::error::Error>> {
    // The fixture has blocks through 5, so the first tip read at 99 fails.
    let (outage, preparing) = reports_around_stalled_block_read(99).await?;
    assert!(matches!(outage.cause, ReadinessCause::NodeUnavailable(_)));
    assert_eq!(
        preparing.cause,
        ReadinessCause::Syncing {
            lag_blocks: Some(1),
            wait_reason: Some(FollowWaitReason::CanonicalProgress),
        }
    );
    assert_eq!(
        (preparing.current_height, preparing.target_height),
        (Some(4), Some(5))
    );
    Ok(())
}

async fn reports_around_stalled_block_read(
    initial_tip: u32,
) -> Result<(ReadinessReport, ReadinessReport), Box<dyn std::error::Error>> {
    let (source, activations, store, _directory) = follower_fixture_at_its_node_tip().await?;
    let extended = forked_parseable_chain(&parseable_multi_block_chain()?, 5, 5, 1)?;
    source.replace_chain(
        extended.clone(),
        checkpoints_for_parseable_chain(&extended, &activations)?,
        BlockHeight::new(initial_tip),
    );
    source.clear_calls();
    let (second_tip_read, resume_tip_read) = source.pause_tip_call(2);
    let (entered, stalled) = oneshot::channel();
    *source.stall_block_read.lock() = Some(entered);
    let (_signal, gate) = zinder_ingest::mempool_ready_channel();
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &source,
        activations,
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(30),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 1,
            target_height: None,
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: Some(gate),
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        &readiness,
        &cancel,
    );
    let observe = async {
        second_tip_read.notified().await;
        let before = readiness.runtime_readiness().report();
        source.set_tip_height(BlockHeight::new(5));
        resume_tip_read.notify_one();
        stalled.await?;
        let preparing = readiness.runtime_readiness().report();
        cancel.cancel();
        Ok::<_, oneshot::error::RecvError>((before, preparing))
    };
    let (outcome, reports) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(follow_canonical_tip(store, follower), observe)
    })
    .await?;
    outcome?;
    Ok(reports?)
}

/// A reader's deadline for one `WriterStatus` request.
const READER_WRITER_STATUS_DEADLINE: Duration = Duration::from_secs(15);

/// A node request that stalls past a reader's writer-status deadline does not
/// stall the writer's control plane.
///
/// The first tip request never answers, so it fails at the default request
/// timeout. Meanwhile the follower answers every `WriterStatus` at once, as a
/// writer that has not yet confirmed its reopened tip, and holds the mempool
/// writes sent during the stall. It applies them, in arrival order, only once
/// the stalled request has failed.
#[tokio::test]
async fn writer_status_answers_while_a_node_request_stalls()
-> Result<(), Box<dyn std::error::Error>> {
    let (source, activations, store, _temporary) = follower_fixture_at_its_node_tip().await?;
    let (stalled_tip_entered, _never_resumed) = source.pause_tip_call(1);
    tokio::time::pause();
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (commands, control_commands) =
        mpsc::channel(zinder_ingest::CANONICAL_CONTROL_COMMAND_CAPACITY);
    let follower =
        follower_with_default_request_timeout(&source, &activations, &readiness, &cancel);
    let observe = async {
        let observed = async {
            stalled_tip_entered.notified().await;
            let stall_started = tokio::time::Instant::now();
            let mut appends = Vec::new();
            for (stall_offset_secs, append_tag) in [(0, None), (5, Some(1)), (15, Some(2)), (29, None)]
            {
                tokio::time::sleep_until(stall_started + Duration::from_secs(stall_offset_secs))
                    .await;
                if let Some(transaction_tag) = append_tag {
                    appends.push(send_mempool_append(&commands, transaction_tag).await?);
                }
                let (status, answered_after) = timed_writer_status(&commands).await?;
                assert_eq!(answered_after, Duration::ZERO, "at {stall_offset_secs}s");
                assert!(status.tip_unconfirmed);
                for append in &mut appends {
                    assert!(
                        matches!(append.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
                        "a write sent during the stall waits for the node request at {stall_offset_secs}s"
                    );
                }
            }
            let mut appended_sequences = Vec::new();
            for append in appends {
                let envelope =
                    tokio::time::timeout(READER_WRITER_STATUS_DEADLINE, append).await???;
                appended_sequences.push(envelope.event_sequence);
            }
            assert!(stall_started.elapsed() >= Duration::from_secs(30));
            assert_eq!(appended_sequences, vec![1, 2]);

            tokio::time::timeout(Duration::from_mins(1), async {
                while !readiness.runtime_readiness().report().is_ready {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await?;
            let (status, _answered_after) = timed_writer_status(&commands).await?;
            assert!(!status.tip_unconfirmed);
            Ok::<_, Box<dyn std::error::Error>>(())
        }
        .await;
        cancel.cancel();
        observed
    };
    let (observed, outcome) = tokio::join!(
        observe,
        follow_canonical_tip_with_control(store, follower, control_commands),
    );
    observed?;
    outcome?;
    Ok(())
}

/// The follower answers `WriterStatus` while it waits out a source-recovery
/// backoff, and applies a write sent during the backoff once it ends.
#[tokio::test]
async fn writer_status_answers_during_the_source_recovery_backoff()
-> Result<(), Box<dyn std::error::Error>> {
    let (source, activations, store, _temporary) = follower_fixture_at_its_node_tip().await?;
    // The node advertises a tip whose block it cannot serve, so each
    // observation fails at once and the follower waits out its backoff.
    source.set_tip_height(BlockHeight::new(99));
    tokio::time::pause();
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (commands, control_commands) =
        mpsc::channel(zinder_ingest::CANONICAL_CONTROL_COMMAND_CAPACITY);
    let follower =
        follower_with_default_request_timeout(&source, &activations, &readiness, &cancel);
    let observe = async {
        let observed = async {
            yield_until_node_unavailable(&readiness).await?;
            let (status, answered_after) = timed_writer_status(&commands).await?;
            assert_eq!(answered_after, Duration::ZERO);
            assert!(status.tip_unconfirmed);

            let append_sent_at = tokio::time::Instant::now();
            let mut append = send_mempool_append(&commands, 1).await?;
            let (_status, answered_after) = timed_writer_status(&commands).await?;
            assert_eq!(answered_after, Duration::ZERO);
            assert!(matches!(
                append.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            let envelope = tokio::time::timeout(READER_WRITER_STATUS_DEADLINE, append).await???;
            assert!(
                append_sent_at.elapsed() > Duration::ZERO,
                "a write sent during the backoff applies once the backoff ends"
            );
            assert_eq!(envelope.event_sequence, 1);
            Ok::<_, Box<dyn std::error::Error>>(())
        }
        .await;
        cancel.cancel();
        observed
    };
    let (observed, outcome) = tokio::join!(
        observe,
        follow_canonical_tip_with_control(store, follower, control_commands),
    );
    observed?;
    outcome?;
    Ok(())
}

/// A canonical store published through height 4, the tip of its source.
pub(super) async fn follower_fixture_at_its_node_tip() -> Result<
    (
        RecordingParseableSource,
        Arc<NetworkUpgradeActivations>,
        zinder_store::RocksDbCanonicalStore,
        tempfile::TempDir,
    ),
    Box<dyn std::error::Error>,
> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let blocks = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        blocks.clone(),
        checkpoints_for_parseable_chain(&blocks, &activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &blocks,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        4,
        BlockHeight::new(4),
    )
    .await?;
    Ok((source, activations, store, temporary))
}

/// A follower that bounds each node request by the default
/// `node.request_timeout_secs`.
pub(super) fn follower_with_default_request_timeout<'a>(
    source: &'a RecordingParseableSource,
    activations: &Arc<NetworkUpgradeActivations>,
    readiness: &'a ComposedReadiness,
    cancel: &'a CancellationToken,
) -> CanonicalFollower<'a, RecordingParseableSource> {
    CanonicalFollower::new(
        source,
        Arc::clone(activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(30),
            poll_interval: Duration::from_secs(1),
            lag_threshold_blocks: 0,
            target_height: None,
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        readiness,
        cancel,
    )
}

/// Asks the follower for its writer status within a reader's deadline and
/// returns it with the time the follower took to answer.
async fn timed_writer_status(
    commands: &mpsc::Sender<CanonicalControlCommand>,
) -> Result<(CanonicalWriterStatusResponse, Duration), Box<dyn std::error::Error>> {
    let asked_at = tokio::time::Instant::now();
    let (reply, response) = oneshot::channel();
    commands
        .send(CanonicalControlCommand::WriterStatus {
            reply: reply.into(),
        })
        .await?;
    let status = tokio::time::timeout(READER_WRITER_STATUS_DEADLINE, response).await???;
    Ok((status, asked_at.elapsed()))
}

/// Sends one durable mempool append and returns the receiver of its reply.
async fn send_mempool_append(
    commands: &mpsc::Sender<CanonicalControlCommand>,
    transaction_tag: u8,
) -> Result<
    oneshot::Receiver<Result<MempoolEventEnvelope, tonic::Status>>,
    Box<dyn std::error::Error>,
> {
    let (reply, response) = oneshot::channel();
    commands
        .send(CanonicalControlCommand::AppendMempoolEvent {
            event: Box::new(MempoolEvent::Invalidated {
                transaction_id: TransactionId::from_bytes([transaction_tag; 32]),
                reason: MempoolEvictionReason::Unknown,
            }),
            observed_at: UnixTimestampMillis::new(1_000),
            reply,
        })
        .await?;
    Ok(response)
}

/// Yields until the follower reports a node outage. Yielding keeps a paused
/// clock still, so the follower is then waiting out its recovery backoff.
async fn yield_until_node_unavailable(
    readiness: &ComposedReadiness,
) -> Result<(), Box<dyn std::error::Error>> {
    for _ in 0..10_000 {
        if matches!(
            readiness.runtime_readiness().report().cause,
            ReadinessCause::NodeUnavailable(_)
        ) {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
    Err("the follower never reported the node outage".into())
}

/// The node switches its best chain to a sibling block after the follower
/// read the block at the next height and before it read that block's tree
/// state.
///
/// The follower observes the node again once, reporting the changed view as
/// `upstream_view_changed`, and appends the sibling instead of exiting.
#[tokio::test]
async fn best_chain_switch_between_block_and_tree_state_reads_appends_the_new_block()
-> Result<(), Box<dyn std::error::Error>> {
    let switch = switch_best_chain_before_tree_state_read().await?;
    let source = switch.source.clone();
    let recorder = PrometheusBuilder::new().build_recorder();
    let recorded_metrics = recorder.handle();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    Box::pin(append_sibling_after_one_recovery(
        switch,
        &source,
        "tree-state hash disagrees with the fetched block hash",
        &recorded_metrics,
    ))
    .await
}

/// The same switch against a node that answers a tree-state read by block
/// hash, as Zebra and Zakura do, and refuses the block that left its best
/// chain.
#[tokio::test]
async fn hash_keyed_tree_state_refusal_after_a_best_chain_switch_appends_the_new_block()
-> Result<(), Box<dyn std::error::Error>> {
    let switch = switch_best_chain_before_tree_state_read().await?;
    let source = HashKeyedTreeStateSource(switch.source.clone());
    let recorder = PrometheusBuilder::new().build_recorder();
    let recorded_metrics = recorder.handle();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    Box::pin(append_sibling_after_one_recovery(
        switch,
        &source,
        "the requested block is not in the main chain",
        &recorded_metrics,
    ))
    .await
}

/// A store published through height 2 whose source switches its best chain to
/// a sibling at height 3 after serving the original block 3 and before
/// serving that block's tree state.
struct BestChainSwitchBeforeTreeState {
    source: RecordingParseableSource,
    store: zinder_store::RocksDbCanonicalStore,
    activations: Arc<NetworkUpgradeActivations>,
    sibling_tip: BlockId,
    _temporary: tempfile::TempDir,
}

async fn switch_best_chain_before_tree_state_read()
-> Result<BestChainSwitchBeforeTreeState, Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let original_checkpoints = checkpoints_for_parseable_chain(&original, &activations)?;
    let published: BTreeMap<_, _> = original
        .range(..=BlockHeight::new(2))
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    let source = RecordingParseableSource::new(
        published.clone(),
        original_checkpoints.clone(),
        BlockHeight::new(2),
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &published,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        2,
        BlockHeight::new(1),
    )
    .await?;
    source.replace_chain(original.clone(), original_checkpoints, BlockHeight::new(3));
    let sibling = forked_parseable_chain(&original, 3, 3, 31)?;
    let sibling_tip = block_id(&sibling, 3)?;
    assert_ne!(sibling_tip, block_id(&original, 3)?);
    source.switch_chain_before_checkpoint(
        BlockHeight::new(3),
        PendingChainSwitch::to_parseable_chain(sibling, &activations, BlockHeight::new(3))?,
    );
    source.clear_calls();
    Ok(BestChainSwitchBeforeTreeState {
        source,
        store,
        activations,
        sibling_tip,
        _temporary: temporary,
    })
}

/// Follows `switch` to height 3 through `follower_source` and asserts one
/// `upstream_view_changed` recovery naming `expected_reason`, a second
/// observation of the node, and the sibling appended.
///
/// The caller installs the thread-local recorder behind `recorded_metrics`.
async fn append_sibling_after_one_recovery<Source: NodeSource>(
    switch: BestChainSwitchBeforeTreeState,
    follower_source: &Source,
    expected_reason: &str,
    recorded_metrics: &PrometheusHandle,
) -> Result<(), Box<dyn std::error::Error>> {
    let BestChainSwitchBeforeTreeState {
        source,
        store,
        activations,
        sibling_tip,
        _temporary,
    } = switch;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        follower_source,
        &activations,
        BlockHeight::new(3),
        &readiness,
        &cancel,
    );
    let (outage, outcome) = tokio::join!(
        first_node_unavailable_detail(&readiness),
        follow_canonical_tip(store, follower),
    );
    let store = outcome?;
    let outage = outage?;

    assert_eq!(store.event_fence().visible_tip(), sibling_tip);
    assert_eq!(outage.failure_class, "upstream_view_changed");
    assert!(
        outage.last_reason.contains(expected_reason),
        "{}",
        outage.last_reason
    );
    // The tip's checkpoint, read beside its block, is dropped once the block
    // shows the branch switched; the block's own checkpoint read then finds
    // the changed view.
    assert_eq!(
        source.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Block(BlockHeight::new(3)),
            SourceCall::Checkpoint(BlockHeight::new(3)),
            SourceCall::Tip,
            SourceCall::Block(BlockHeight::new(3)),
            SourceCall::Checkpoint(BlockHeight::new(3)),
        ]
    );
    assert!(
        recorded_metrics.render().lines().any(|line| line
            == r#"zinder_ingest_canonical_source_recoveries_total{failure_class="upstream_view_changed"} 1"#),
        "exactly one changed-view source recovery must be recorded"
    );
    Ok(())
}

/// The node switches its best chain again while the follower prepares a
/// replacement, between a replacement block read and its tree-state read.
///
/// The follower discards the half-prepared replacement, observes the node
/// again, and commits the replacement the node now holds.
#[tokio::test]
async fn best_chain_switch_during_replacement_reobserves_and_replaces_with_the_new_branch()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let published: BTreeMap<_, _> = original
        .range(..=BlockHeight::new(3))
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    let source = RecordingParseableSource::new(
        published.clone(),
        checkpoints_for_parseable_chain(&published, &activations)?,
        BlockHeight::new(3),
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &published,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        3,
        BlockHeight::new(1),
    )
    .await?;
    let first_branch = forked_parseable_chain(&original, 3, 4, 41)?;
    let second_branch = forked_parseable_chain(&original, 3, 4, 43)?;
    let second_tip = block_id(&second_branch, 4)?;
    assert_ne!(block_id(&first_branch, 3)?, block_id(&second_branch, 3)?);
    source.replace_chain(
        first_branch.clone(),
        checkpoints_for_parseable_chain(&first_branch, &activations)?,
        BlockHeight::new(4),
    );
    source.switch_chain_before_checkpoint(
        BlockHeight::new(3),
        PendingChainSwitch::to_parseable_chain(second_branch, &activations, BlockHeight::new(4))?,
    );
    source.clear_calls();

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        &source,
        &activations,
        BlockHeight::new(4),
        &readiness,
        &cancel,
    );
    let (outage, outcome) = tokio::join!(
        first_node_unavailable_detail(&readiness),
        follow_canonical_tip(store, follower),
    );
    let store = outcome?;
    let outage = outage?;

    assert_eq!(store.event_fence().visible_tip(), second_tip);
    assert_eq!(outage.failure_class, "upstream_view_changed");
    assert!(
        outage
            .last_reason
            .contains("tree-state hash disagrees with the fetched block hash"),
        "{}",
        outage.last_reason
    );
    // The tip's checkpoint is dropped once the tip block shows the local chain
    // must be replaced; the checkpoint at height 3 follows the two block reads.
    let discovery_through_first_tree_state = [
        SourceCall::Tip,
        SourceCall::Block(BlockHeight::new(4)),
        SourceCall::Block(BlockHeight::new(3)),
        SourceCall::Block(BlockHeight::new(2)),
        SourceCall::Checkpoint(BlockHeight::new(3)),
    ];
    assert_eq!(
        source.calls(),
        [
            discovery_through_first_tree_state.as_slice(),
            discovery_through_first_tree_state.as_slice(),
            &[SourceCall::Checkpoint(BlockHeight::new(4))],
        ]
        .concat()
    );
    Ok(())
}

/// A tree state that names the fetched block but disagrees with the locally
/// derived checkpoint is a contradiction, not a changed view.
///
/// The follower stops on the first read with an error naming the differing
/// part, and the store keeps its fence.
#[tokio::test]
async fn same_block_tree_state_that_contradicts_the_derived_checkpoint_fails_closed()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let original_checkpoints = checkpoints_for_parseable_chain(&original, &activations)?;
    let honest = original_checkpoints
        .get(&BlockHeight::new(3))
        .ok_or("parseable chain must have a checkpoint at height 3")?
        .clone();
    let contradictions = [
        (
            CommitmentTreeCheckpoint::new(
                honest.block_id,
                honest.block_time_seconds.wrapping_add(1),
                honest.frontiers.clone(),
            ),
            CheckpointComponent::BlockTime,
        ),
        (
            CommitmentTreeCheckpoint::new(
                honest.block_id,
                honest.block_time_seconds,
                CommitmentTreeFrontiers::default(),
            ),
            CheckpointComponent::CommitmentTreeFrontiers,
        ),
    ];
    for (contradiction, expected_component) in contradictions {
        assert_ne!(contradiction, honest);
        let mut checkpoints = original_checkpoints.clone();
        checkpoints.insert(BlockHeight::new(3), contradiction);
        let error =
            append_against_tree_states(&original, &original_checkpoints, checkpoints, &activations)
                .await?;

        assert!(
            matches!(
                error,
                zinder_ingest::CanonicalFollowError::SourceCheckpointMismatch { height, component }
                    if height == BlockHeight::new(3) && component == expected_component
            ),
            "{error}"
        );
    }
    Ok(())
}

/// A source that serves the next block's header with an altered transaction
/// stops the follower before any write, naming the block's height.
#[tokio::test]
async fn a_block_whose_transactions_do_not_hash_to_its_header_merkle_root_stops_the_follower()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let honest = parseable_multi_block_chain()?;
    let checkpoints = checkpoints_for_parseable_chain(&honest, &activations)?;
    let mut altered = honest.clone();
    let honest_block = honest
        .get(&BlockHeight::new(3))
        .ok_or("parseable chain must have a block at height 3")?;
    let altered_block = with_altered_coinbase_lock_time(honest_block)?;
    assert_eq!(altered_block.hash, honest_block.hash);
    altered.insert(BlockHeight::new(3), altered_block);

    let error =
        append_against_tree_states(&altered, &checkpoints, checkpoints.clone(), &activations)
            .await?;

    assert!(
        matches!(
            error,
            zinder_ingest::CanonicalFollowError::BlockConstruction {
                height,
                source: zinder_ingest::CanonicalBlockConstructionError::TransactionMerkleRootMismatch { .. },
            } if height == BlockHeight::new(3)
        ),
        "{error}"
    );
    Ok(())
}

/// Returns `block` with its coinbase lock time changed under the original header.
///
/// Both the version 4 and the version 5 transaction ID commit to the lock
/// time, so the coinbase no longer matches the header's Merkle root.
fn with_altered_coinbase_lock_time(
    block: &SourceBlock,
) -> Result<SourceBlock, Box<dyn std::error::Error>> {
    const VERSION_4_HEADER: [u8; 4] = 0x8000_0004_u32.to_le_bytes();
    const VERSION_5_HEADER: [u8; 4] = 0x8000_0005_u32.to_le_bytes();
    // Lock time, expiry height, value balance, and three empty shielded counts
    // end a transparent-only version 4 transaction.
    const VERSION_4_TRANSPARENT_TAIL: usize = 4 + 4 + 8 + 3;
    const VERSION_5_LOCK_TIME_OFFSET: usize = 12;
    let mut parsed: ZebraBlock = block.raw_block_bytes.as_slice().zcash_deserialize_into()?;
    let coinbase = parsed
        .transactions
        .first_mut()
        .ok_or("fixture block has no coinbase")?;
    let mut coinbase_bytes = coinbase.zcash_serialize_to_vec()?;
    let lock_time_offset = match coinbase_bytes.get(..4) {
        Some(header) if header == VERSION_5_HEADER => VERSION_5_LOCK_TIME_OFFSET,
        Some(header) if header == VERSION_4_HEADER && coinbase_bytes.ends_with(&[0, 0, 0]) => {
            coinbase_bytes
                .len()
                .checked_sub(VERSION_4_TRANSPARENT_TAIL)
                .ok_or("fixture coinbase is shorter than its fixed tail")?
        }
        Some(_) | None => {
            return Err("fixture coinbase must be version 4 transparent-only or version 5".into());
        }
    };
    *coinbase_bytes
        .get_mut(lock_time_offset)
        .ok_or("fixture coinbase has no lock time")? ^= 1;
    let altered: zebra_chain::transaction::Transaction =
        coinbase_bytes.as_slice().zcash_deserialize_into()?;
    if altered.hash() == coinbase.hash() {
        return Err("altering the coinbase lock time kept its transaction ID".into());
    }
    *coinbase = Arc::new(altered);
    Ok(SourceBlock::from_raw_block_bytes(
        Network::ZcashRegtest,
        block.height,
        parsed.zcash_serialize_to_vec()?,
    )?)
}

/// Publishes `original` through height 2, then follows to height 3 while the
/// source serves `follow_checkpoints`, and returns the error that stopped the
/// follower.
///
/// Asserts that the follower made exactly one attempt and left the store's
/// fence unchanged.
async fn append_against_tree_states(
    original: &BTreeMap<BlockHeight, SourceBlock>,
    original_checkpoints: &BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
    follow_checkpoints: BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
    activations: &Arc<NetworkUpgradeActivations>,
) -> Result<zinder_ingest::CanonicalFollowError, Box<dyn std::error::Error>> {
    let published: BTreeMap<_, _> = original
        .range(..=BlockHeight::new(2))
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    let source = RecordingParseableSource::new(
        published.clone(),
        original_checkpoints.clone(),
        BlockHeight::new(2),
    );
    let temporary = tempdir()?;
    let store_path = temporary.path().join("canonical");
    let store = publish_parseable_store(
        &source,
        &published,
        Arc::clone(activations),
        &store_path,
        2,
        BlockHeight::new(1),
    )
    .await?;
    let original_fence = store.event_fence();
    source.replace_chain(original.clone(), follow_checkpoints, BlockHeight::new(3));
    source.clear_calls();

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        &source,
        activations,
        BlockHeight::new(3),
        &readiness,
        &cancel,
    );
    let error = follow_canonical_tip(store, follower)
        .await
        .err()
        .ok_or("a contradicting tree state must stop the follower")?;

    assert_eq!(
        source.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Block(BlockHeight::new(3)),
            SourceCall::Checkpoint(BlockHeight::new(3)),
        ]
    );
    let reopened = zinder_store::RocksDbCanonicalStore::open_ready(
        &store_path,
        activations,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(2)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(reopened.event_fence(), original_fence);
    Ok(error)
}

/// A block that completes a subtree commits the root derived from its own
/// note commitments, with one subtree-root read and no other added read.
#[tokio::test]
async fn a_block_that_completes_a_subtree_commits_the_root_derived_from_its_commitments()
-> Result<(), Box<dyn std::error::Error>> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let siblings = subtree_completing_siblings()?;
    let temporary = tempdir()?;
    let (source, store) =
        publish_subtree_boundary_store(&siblings, 3, &temporary.path().join("canonical")).await?;
    let first_root =
        siblings.serve_chain_through(&source, &siblings.first, SUBTREE_COMPLETION_HEIGHT)?;
    source.clear_calls();

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        &source,
        &siblings.activations,
        SUBTREE_COMPLETION_HEIGHT,
        &readiness,
        &cancel,
    );
    let store = follow_canonical_tip(store, follower).await?;

    assert_eq!(
        store.event_fence().visible_tip(),
        BlockId::new(SUBTREE_COMPLETION_HEIGHT, siblings.first.hash)
    );
    assert_eq!(
        store.subtree_roots(orchard_subtree_zero())?,
        vec![completed_orchard_subtree_zero(&first_root, &siblings.first)]
    );
    assert_eq!(
        source.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Block(SUBTREE_COMPLETION_HEIGHT),
            SourceCall::Checkpoint(SUBTREE_COMPLETION_HEIGHT),
            SourceCall::Subtree(orchard_subtree_zero()),
        ]
    );
    assert_subtree_verification(&recorder.handle(), "orchard", "first_match");
    Ok(())
}

/// The node switches to a sibling that completes the same subtree at the
/// same height between the block read and the subtree-root read.
///
/// The node's root disagrees with the root derived from the block ingest
/// read, and the block is no longer on the node's best chain. The follower
/// reports a changed upstream view, observes the node again, and appends the
/// sibling with the sibling's own root.
#[tokio::test]
async fn best_chain_switch_before_the_subtree_root_read_appends_the_sibling_with_its_root()
-> Result<(), Box<dyn std::error::Error>> {
    let race = switch_best_chain_before_subtree_root_read(3, SUBTREE_COMPLETION_HEIGHT).await?;
    let source = race.source.clone();
    Box::pin(follow_subtree_root_race(
        race,
        &source,
        "tree-state hash disagrees with the fetched block hash",
        &append_race_calls(),
    ))
    .await
}

/// The same switch against a node that reads a tree state by block hash, as
/// Zebra and Zakura do, and refuses the block that left its best chain.
#[tokio::test]
async fn hash_keyed_refusal_after_a_switch_before_the_subtree_root_read_appends_the_sibling()
-> Result<(), Box<dyn std::error::Error>> {
    let race = switch_best_chain_before_subtree_root_read(3, SUBTREE_COMPLETION_HEIGHT).await?;
    let source = HashKeyedTreeStateSource(race.source.clone());
    Box::pin(follow_subtree_root_race(
        race,
        &source,
        "the requested block is not in the main chain",
        &append_race_calls(),
    ))
    .await
}

/// The same switch while the follower prepares a replacement: the local
/// block at height 4 completed no subtree, and each sibling branch replaces it
/// with a block that does, extended to height 5.
#[tokio::test]
async fn best_chain_switch_before_a_replacement_subtree_root_read_replaces_with_the_sibling()
-> Result<(), Box<dyn std::error::Error>> {
    let fork_tip = BlockHeight::new(SUBTREE_COMPLETION_HEIGHT.value().saturating_add(1));
    let race = switch_best_chain_before_subtree_root_read(4, fork_tip).await?;
    let source = HashKeyedTreeStateSource(race.source.clone());
    let attempt = [
        SourceCall::Tip,
        SourceCall::Block(fork_tip),
        SourceCall::Block(SUBTREE_COMPLETION_HEIGHT),
        SourceCall::Checkpoint(SUBTREE_COMPLETION_HEIGHT),
        SourceCall::Subtree(orchard_subtree_zero()),
    ];
    let expected_calls = [
        attempt.as_slice(),
        &[SourceCall::Checkpoint(SUBTREE_COMPLETION_HEIGHT)],
        attempt.as_slice(),
        &[SourceCall::Checkpoint(fork_tip)],
    ]
    .concat();
    Box::pin(follow_subtree_root_race(
        race,
        &source,
        "the requested block is not in the main chain",
        &expected_calls,
    ))
    .await
}

/// A subtree root for the block ingest read that differs from the root
/// derived from that block, while the node still holds the block, is a
/// contradiction, not a changed view.
///
/// The follower re-reads the block and the subtree roots, stops with an error
/// naming the subtree, and the store keeps its fence and stores no root.
#[tokio::test]
async fn a_subtree_root_that_contradicts_the_derived_root_for_the_same_block_fails_closed()
-> Result<(), Box<dyn std::error::Error>> {
    let siblings = subtree_completing_siblings()?;
    let first_root = siblings
        .chain_switch(&siblings.first, SUBTREE_COMPLETION_HEIGHT)?
        .subtree_roots;
    let first_root = only_subtree_root(&first_root)?;
    let second_root = siblings
        .chain_switch(&siblings.second, SUBTREE_COMPLETION_HEIGHT)?
        .subtree_roots;
    let second_root = only_subtree_root(&second_root)?;
    assert_ne!(first_root.root_hash, second_root.root_hash);
    let contradictions = [
        SourceSubtreeRoot::new(
            first_root.subtree_index,
            second_root.root_hash,
            first_root.completing_block_height,
        ),
        SourceSubtreeRoot::new(
            first_root.subtree_index,
            first_root.root_hash,
            BlockHeight::new(SUBTREE_COMPLETION_HEIGHT.value().saturating_add(1)),
        ),
    ];
    for contradiction in contradictions {
        let recorder = PrometheusBuilder::new().build_recorder();
        let _local_recorder = metrics::set_default_local_recorder(&recorder);
        let temporary = tempdir()?;
        let store_path = temporary.path().join("canonical");
        let (source, store) = publish_subtree_boundary_store(&siblings, 3, &store_path).await?;
        let original_fence = store.event_fence();
        siblings.serve_chain_through(&source, &siblings.first, SUBTREE_COMPLETION_HEIGHT)?;
        source.replace_subtree_roots(vec![(ShieldedProtocol::Orchard, contradiction)]);
        source.clear_calls();

        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let cancel = CancellationToken::new();
        let follower = follower_to_target(
            &source,
            &siblings.activations,
            SUBTREE_COMPLETION_HEIGHT,
            &readiness,
            &cancel,
        );
        let error = follow_canonical_tip(store, follower)
            .await
            .err()
            .ok_or("a contradicting subtree root must stop the follower")?;

        assert!(
            matches!(
                error,
                zinder_ingest::CanonicalFollowError::SourceSubtreeRootMismatch {
                    height,
                    protocol: ShieldedProtocol::Orchard,
                    subtree_index,
                } if height == SUBTREE_COMPLETION_HEIGHT && subtree_index == SubtreeRootIndex::new(0)
            ),
            "{error}"
        );
        assert_eq!(
            source.calls(),
            vec![
                SourceCall::Tip,
                SourceCall::Block(SUBTREE_COMPLETION_HEIGHT),
                SourceCall::Checkpoint(SUBTREE_COMPLETION_HEIGHT),
                SourceCall::Subtree(orchard_subtree_zero()),
                SourceCall::Checkpoint(SUBTREE_COMPLETION_HEIGHT),
                SourceCall::Subtree(orchard_subtree_zero()),
            ]
        );
        let reopened = zinder_store::RocksDbCanonicalStore::open_ready(
            &store_path,
            &siblings.activations,
            zinder_store::RawBlobRetention::None,
            CanonicalReorgPolicy::new(2)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(reopened.event_fence(), original_fence);
        assert!(reopened.subtree_roots(orchard_subtree_zero()).is_err());
        assert_subtree_verification(&recorder.handle(), "orchard", "mismatch");
    }
    Ok(())
}

/// The node switches to a sibling that completes the same subtree before the
/// subtree-root read, and back before the block is read again by hash.
///
/// The node holds the block at that read, so the follower reads the subtree
/// roots once more and appends the block with its own root in the same
/// iteration, instead of stopping or observing the node again.
#[tokio::test]
async fn a_switch_away_and_back_around_the_subtree_root_read_appends_the_block_with_its_root()
-> Result<(), Box<dyn std::error::Error>> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let siblings = subtree_completing_siblings()?;
    let temporary = tempdir()?;
    let (source, store) =
        publish_subtree_boundary_store(&siblings, 3, &temporary.path().join("canonical")).await?;
    let first_root =
        siblings.serve_chain_through(&source, &siblings.first, SUBTREE_COMPLETION_HEIGHT)?;
    source.switch_chain_around_subtree_read(
        siblings.chain_switch(&siblings.second, SUBTREE_COMPLETION_HEIGHT)?,
        SUBTREE_COMPLETION_HEIGHT,
        siblings.chain_switch(&siblings.first, SUBTREE_COMPLETION_HEIGHT)?,
    );
    source.clear_calls();

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        &source,
        &siblings.activations,
        SUBTREE_COMPLETION_HEIGHT,
        &readiness,
        &cancel,
    );
    let store = follow_canonical_tip(store, follower).await?;

    assert_eq!(
        store.event_fence().visible_tip(),
        BlockId::new(SUBTREE_COMPLETION_HEIGHT, siblings.first.hash)
    );
    assert_eq!(
        store.subtree_roots(orchard_subtree_zero())?,
        vec![completed_orchard_subtree_zero(&first_root, &siblings.first)]
    );
    assert_eq!(
        source.calls(),
        vec![
            SourceCall::Tip,
            SourceCall::Block(SUBTREE_COMPLETION_HEIGHT),
            SourceCall::Checkpoint(SUBTREE_COMPLETION_HEIGHT),
            SourceCall::Subtree(orchard_subtree_zero()),
            SourceCall::Checkpoint(SUBTREE_COMPLETION_HEIGHT),
            SourceCall::Subtree(orchard_subtree_zero()),
        ]
    );
    assert_subtree_verification(&recorder.handle(), "orchard", "recheck_match");
    Ok(())
}

#[tokio::test]
async fn cancellation_during_a_subtree_read_records_an_interrupted_verification()
-> Result<(), Box<dyn std::error::Error>> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let siblings = subtree_completing_siblings()?;
    let temporary = tempdir()?;
    let (source, store) =
        publish_subtree_boundary_store(&siblings, 3, &temporary.path().join("canonical")).await?;
    siblings.serve_chain_through(&source, &siblings.first, SUBTREE_COMPLETION_HEIGHT)?;
    let original_fence = store.event_fence();
    let cancel = CancellationToken::new();
    source.cancel_after_subtree_read(cancel.clone());

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let follower = follower_to_target(
        &source,
        &siblings.activations,
        SUBTREE_COMPLETION_HEIGHT,
        &readiness,
        &cancel,
    );
    let store = follow_canonical_tip(store, follower).await?;

    assert_eq!(store.event_fence(), original_fence);
    assert_eq!(
        source
            .calls()
            .iter()
            .filter(|call| matches!(call, SourceCall::Subtree(_)))
            .count(),
        1
    );
    assert_subtree_verification(&recorder.handle(), "orchard", "interrupted");
    Ok(())
}

/// Construction stores the subtree roots derived from the blocks it loads, in
/// the order the node lists them, when the blocks complete one pool's subtree
/// before another's.
#[tokio::test]
async fn construction_stores_the_subtree_roots_derived_from_the_loaded_blocks()
-> Result<(), Box<dyn std::error::Error>> {
    let chains = InterleavedSubtreeChains::new()?;
    let chain = chains.chain(&fixture_orchard_source_block()?, 1)?;
    let orchard_block = block_id(&chain.blocks, 3)?;
    let sapling_block = block_id(&chain.blocks, 4)?;
    let expected_roots = InterleavedSubtreeChains::stored_roots(&chain)?;
    let completion_order = chain
        .subtree_roots
        .iter()
        .map(|(protocol, root)| (*protocol, root.completing_block_height))
        .collect::<Vec<_>>();
    assert_eq!(
        completion_order,
        vec![
            (ShieldedProtocol::Orchard, orchard_block.height),
            (ShieldedProtocol::Sapling, sapling_block.height),
        ]
    );
    let temporary = tempdir()?;
    let source = RecordingParseableSource::serving(chain);

    let built = chains
        .construct(&source, &temporary.path().join("canonical"))
        .await??;

    assert_eq!(built.subtree_root_evidence.subtree_root_count, 2);
    assert_eq!(
        InterleavedSubtreeChains::publish_and_read_roots(built, orchard_block)?,
        expected_roots
    );
    Ok(())
}

/// The node reports a sibling chain's Orchard root for the blocks
/// construction loaded.
///
/// A node that switched to the sibling and keeps it refuses the fixed-tip read
/// that follows as a changed view. A node that holds the fixed tip and reports
/// the sibling's root on both reads contradicts the loaded blocks.
/// Construction stores neither root.
#[tokio::test]
async fn construction_refuses_subtree_roots_read_from_a_sibling_chain()
-> Result<(), Box<dyn std::error::Error>> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let chains = InterleavedSubtreeChains::new()?;
    let first = || chains.chain(&fixture_orchard_source_block()?, 1);
    let second = || chains.chain(&fixture_zakura_orchard_source_block()?, 2);

    let temporary = tempdir()?;
    let source = RecordingParseableSource::serving(first()?);
    source.switch_chain_before_subtree_read(second()?);
    let error = chains
        .construct(&source, &temporary.path().join("kept-sibling"))
        .await?
        .err()
        .ok_or("a node that left the fixed tip must refuse construction")?;
    assert!(
        matches!(
            error,
            zinder_ingest::CanonicalConstructionError::Source { .. }
        ),
        "{error}"
    );

    let source = RecordingParseableSource::serving(first()?);
    source.replace_subtree_roots(second()?.subtree_roots);
    let error = chains
        .construct(&source, &temporary.path().join("contradicting-roots"))
        .await?
        .err()
        .ok_or("a sibling's subtree root must refuse construction")?;
    assert!(
        matches!(
            error,
            zinder_ingest::CanonicalConstructionError::SourceSubtreeRootMismatch {
                protocol: ShieldedProtocol::Orchard,
                subtree_index,
            } if subtree_index == SubtreeRootIndex::new(0)
        ),
        "{error}"
    );
    assert_eq!(
        subtree_and_checkpoint_calls(&source),
        construction_reread_calls()
    );
    assert_subtree_verification(&recorder.handle(), "multiple", "mismatch");
    Ok(())
}

/// The node switches to a sibling chain before construction reads the loaded
/// blocks' subtree roots, and back before it reads the fixed tip by hash.
///
/// Construction repeats the root reads and authenticates them against the
/// fixed tip again before storing the roots derived from the loaded blocks.
#[tokio::test]
async fn construction_reads_subtree_roots_again_after_a_switch_away_and_back()
-> Result<(), Box<dyn std::error::Error>> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let chains = InterleavedSubtreeChains::new()?;
    let first = chains.chain(&fixture_orchard_source_block()?, 1)?;
    let settled = block_id(&first.blocks, 3)?;
    let expected_roots = InterleavedSubtreeChains::stored_roots(&first)?;
    let temporary = tempdir()?;
    let source = RecordingParseableSource::serving(first);
    source.switch_chain_around_subtree_read(
        chains.chain(&fixture_zakura_orchard_source_block()?, 2)?,
        BlockHeight::new(4),
        chains.chain(&fixture_orchard_source_block()?, 1)?,
    );

    let built = chains
        .construct(&source, &temporary.path().join("canonical"))
        .await??;

    assert_eq!(
        subtree_and_checkpoint_calls(&source),
        construction_reread_calls()
    );
    assert_subtree_verification(&recorder.handle(), "multiple", "recheck_match");
    assert_eq!(
        InterleavedSubtreeChains::publish_and_read_roots(built, settled)?,
        expected_roots
    );
    Ok(())
}

/// Returns the subtree-root and tree-state reads `source` served.
fn subtree_and_checkpoint_calls(source: &RecordingParseableSource) -> Vec<SourceCall> {
    source
        .calls()
        .into_iter()
        .filter(|call| matches!(call, SourceCall::Subtree(_) | SourceCall::Checkpoint(_)))
        .collect()
}

/// Returns both authenticated root observations after an initial mismatch.
fn construction_reread_calls() -> Vec<SourceCall> {
    let ranges = [
        SourceCall::Subtree(subtree_zero(ShieldedProtocol::Sapling)),
        SourceCall::Subtree(orchard_subtree_zero()),
    ];
    [
        ranges.as_slice(),
        &[SourceCall::Checkpoint(BlockHeight::new(4))],
        ranges.as_slice(),
        &[SourceCall::Checkpoint(BlockHeight::new(4))],
    ]
    .concat()
}

/// Chains on the parseable chain's block at height 2, whose tree state is one
/// Sapling and one Orchard commitment short of subtree 0.
///
/// Block 3 of each chain completes Orchard subtree 0 and block 4 then
/// completes Sapling subtree 0, which is the reverse of the order in which a
/// node lists the two pools' roots.
struct InterleavedSubtreeChains {
    activations: Arc<NetworkUpgradeActivations>,
    predecessor: CommitmentTreeCheckpoint,
}

impl InterleavedSubtreeChains {
    fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let SubtreeCompletingSiblings {
            activations,
            predecessor,
            ..
        } = subtree_completing_siblings()?;
        let predecessor = CommitmentTreeCheckpoint::new(
            predecessor.block_id,
            predecessor.block_time_seconds,
            CommitmentTreeFrontiers::from_validated_parts(
                Some(frontier_of_size(
                    ShieldedProtocol::Sapling,
                    SUBTREE_LEAF_COUNT - 1,
                )?),
                Some(frontier_of_size(
                    ShieldedProtocol::Orchard,
                    SUBTREE_LEAF_COUNT - 1,
                )?),
                None,
            )?,
        );
        Ok(Self {
            activations,
            predecessor,
        })
    }

    /// Returns the chain whose block 3 carries `orchard_source`'s shielded
    /// transactions, with the checkpoints and subtree roots a node serves.
    fn chain(
        &self,
        orchard_source: &SourceBlock,
        time_nonce: u8,
    ) -> Result<PendingChainSwitch, Box<dyn std::error::Error>> {
        let orchard_block = chained_source_block(
            BlockHeight::new(3),
            self.predecessor.block_id.hash,
            time_nonce,
            shielded_transactions(orchard_source)?,
        )?;
        let sapling_block = chained_source_block(
            BlockHeight::new(4),
            orchard_block.hash,
            time_nonce,
            shielded_transactions(&fixture_sapling_source_block()?)?,
        )?;
        let blocks = BTreeMap::from([
            (orchard_block.height, orchard_block),
            (sapling_block.height, sapling_block),
        ]);
        let (checkpoints, subtree_roots) =
            tree_facts(&self.activations, &self.predecessor, &blocks)?;
        Ok(PendingChainSwitch {
            blocks,
            checkpoints,
            subtree_roots,
            tip_height: BlockHeight::new(4),
        })
    }

    /// Returns the Sapling and Orchard subtree-zero roots a store built from
    /// `chain` holds, attributed to the chain's completing blocks.
    fn stored_roots(
        chain: &PendingChainSwitch,
    ) -> Result<Vec<SubtreeRootArtifact>, Box<dyn std::error::Error>> {
        [
            (ShieldedProtocol::Sapling, 4),
            (ShieldedProtocol::Orchard, 3),
        ]
        .into_iter()
        .map(|(protocol, height)| {
            let block = block_id(&chain.blocks, height)?;
            chain
                .subtree_roots
                .iter()
                .find(|(root_protocol, _)| *root_protocol == protocol)
                .map(|(_, root)| {
                    SubtreeRootArtifact::new(
                        protocol,
                        root.subtree_index,
                        root.root_hash,
                        block.height,
                        block.hash,
                    )
                })
                .ok_or_else(|| "the chain completes a subtree in each pool".into())
        })
        .collect()
    }

    /// Publishes `built` settled at `settled` and returns its Sapling and
    /// Orchard subtree-zero roots.
    fn publish_and_read_roots(
        built: zinder_ingest::CanonicalSourceLoadOutcome,
        settled: BlockId,
    ) -> Result<Vec<SubtreeRootArtifact>, Box<dyn std::error::Error>> {
        let validated = built.builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            settled,
            UnixTimestampMillis::new(1_783_933_200_000),
        ))?;
        let store = validated.publish_baseline(publication)?;
        let mut roots = store.subtree_roots(subtree_zero(ShieldedProtocol::Sapling))?;
        roots.extend(store.subtree_roots(orchard_subtree_zero())?);
        Ok(roots)
    }

    /// Constructs a store from the predecessor through the block `source`
    /// serves at height 4.
    async fn construct(
        &self,
        source: &RecordingParseableSource,
        store_path: &Path,
    ) -> Result<
        Result<
            zinder_ingest::CanonicalSourceLoadOutcome,
            zinder_ingest::CanonicalConstructionError,
        >,
        Box<dyn std::error::Error>,
    > {
        let build_plan = CanonicalStoreBuildPlan::checkpointed(
            &self.activations,
            self.predecessor.clone(),
            source
                .fetch_block_at(BlockHeight::new(4))
                .await
                .map(|block| BlockId::new(block.height, block.hash))?,
            zinder_store::RawBlobRetention::None,
            CanonicalReorgPolicy::new(2)?,
        )?;
        let builder = RocksDbCanonicalBuilder::create_fresh(
            store_path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let construction = CanonicalConstructionConfig::for_local_tests(
            Duration::from_secs(5),
            Arc::clone(&self.activations),
        );
        Ok(load_fresh_canonical(builder, source, &construction).await)
    }
}

/// A checkpointed chain that completes both Sapling and Orchard subtree zero
/// before the build tip at height 4.
pub(super) fn construction_source_with_completed_subtrees()
-> Result<(RecordingParseableSource, Arc<NetworkUpgradeActivations>), Box<dyn std::error::Error>> {
    let chains = InterleavedSubtreeChains::new()?;
    let mut chain = chains.chain(&fixture_orchard_source_block()?, 1)?;
    let tip = chained_source_block(
        BlockHeight::new(5),
        block_id(&chain.blocks, 4)?.hash,
        1,
        Vec::new(),
    )?;
    chain.tip_height = tip.height;
    chain.blocks.insert(tip.height, tip);
    chain
        .checkpoints
        .insert(chains.predecessor.block_id.height, chains.predecessor);
    Ok((RecordingParseableSource::serving(chain), chains.activations))
}

/// Height at which each subtree-completing sibling completes Orchard subtree 0.
const SUBTREE_COMPLETION_HEIGHT: BlockHeight = BlockHeight::new(4);

/// Two blocks at [`SUBTREE_COMPLETION_HEIGHT`] on the same parent that each
/// complete Orchard subtree 0, with different first Orchard commitments and so
/// different roots.
struct SubtreeCompletingSiblings {
    activations: Arc<NetworkUpgradeActivations>,
    /// Tree state at height 2, one Orchard commitment short of subtree 0.
    predecessor: CommitmentTreeCheckpoint,
    /// Coinbase-only blocks at heights 3 and [`SUBTREE_COMPLETION_HEIGHT`].
    base: BTreeMap<BlockHeight, SourceBlock>,
    first: SourceBlock,
    second: SourceBlock,
}

fn subtree_completing_siblings() -> Result<SubtreeCompletingSiblings, Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let parseable = parseable_multi_block_chain()?;
    let predecessor_block = parseable
        .get(&BlockHeight::new(2))
        .ok_or("parseable chain must contain height 2")?;
    let predecessor = CommitmentTreeCheckpoint::new(
        BlockId::new(predecessor_block.height, predecessor_block.hash),
        predecessor_block.block_time_seconds,
        CommitmentTreeFrontiers::from_validated_parts(
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Sapling)),
            Some(frontier_of_size(
                ShieldedProtocol::Orchard,
                SUBTREE_LEAF_COUNT - 1,
            )?),
            None,
        )?,
    );
    let base: BTreeMap<_, _> = parseable
        .range(BlockHeight::new(3)..=SUBTREE_COMPLETION_HEIGHT)
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    let parent_hash = block_id(&parseable, 3)?.hash;
    // Time nonces keep both siblings' headers distinct from the coinbase-only
    // block at the same height.
    let first = chained_source_block(
        SUBTREE_COMPLETION_HEIGHT,
        parent_hash,
        1,
        shielded_transactions(&fixture_orchard_source_block()?)?,
    )?;
    let second = chained_source_block(
        SUBTREE_COMPLETION_HEIGHT,
        parent_hash,
        2,
        shielded_transactions(&fixture_zakura_orchard_source_block()?)?,
    )?;
    Ok(SubtreeCompletingSiblings {
        activations,
        predecessor,
        base,
        first,
        second,
    })
}

impl SubtreeCompletingSiblings {
    /// Returns the chain through height 3 extended by `sibling` and then by
    /// coinbase-only blocks through `tip_height`.
    fn chain(
        &self,
        sibling: &SourceBlock,
        tip_height: BlockHeight,
    ) -> Result<BTreeMap<BlockHeight, SourceBlock>, Box<dyn std::error::Error>> {
        let mut blocks: BTreeMap<_, _> = self
            .base
            .range(..=BlockHeight::new(3))
            .map(|(height, block)| (*height, block.clone()))
            .collect();
        blocks.insert(sibling.height, sibling.clone());
        let mut parent_hash = sibling.hash;
        for height in sibling.height.value().saturating_add(1)..=tip_height.value() {
            let block = chained_source_block(BlockHeight::new(height), parent_hash, 0, Vec::new())?;
            parent_hash = block.hash;
            blocks.insert(block.height, block);
        }
        Ok(blocks)
    }

    /// Makes `source` serve [`Self::chain`] with its checkpoints and subtree
    /// roots, and returns the subtree root `sibling` completes.
    fn serve_chain_through(
        &self,
        source: &RecordingParseableSource,
        sibling: &SourceBlock,
        tip_height: BlockHeight,
    ) -> Result<SourceSubtreeRoot, Box<dyn std::error::Error>> {
        let switch = self.chain_switch(sibling, tip_height)?;
        let root = only_subtree_root(&switch.subtree_roots)?;
        source.apply_chain_switch(switch);
        Ok(root)
    }

    fn chain_switch(
        &self,
        sibling: &SourceBlock,
        tip_height: BlockHeight,
    ) -> Result<PendingChainSwitch, Box<dyn std::error::Error>> {
        let blocks = self.chain(sibling, tip_height)?;
        let (checkpoints, subtree_roots) =
            tree_facts(&self.activations, &self.predecessor, &blocks)?;
        Ok(PendingChainSwitch {
            blocks,
            checkpoints,
            subtree_roots,
            tip_height,
        })
    }
}

/// Returns each block above `predecessor`'s checkpoint and the subtree roots
/// the blocks complete, in completion order, as a node reports them.
#[expect(
    clippy::type_complexity,
    reason = "the fixture returns the two node views a test source serves"
)]
fn tree_facts(
    activations: &NetworkUpgradeActivations,
    predecessor: &CommitmentTreeCheckpoint,
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
) -> Result<
    (
        BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
        Vec<(ShieldedProtocol, SourceSubtreeRoot)>,
    ),
    Box<dyn std::error::Error>,
> {
    let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
        predecessor.block_id.height,
        &predecessor.frontiers,
        activations,
    )?;
    let mut checkpoints = BTreeMap::new();
    let mut subtree_roots = Vec::new();
    for (height, block) in blocks.range((
        Bound::Excluded(predecessor.block_id.height),
        Bound::Unbounded,
    )) {
        let commitments = pool_commitments(block)?;
        accumulator.append_block_commitments(
            *height,
            &commitments.sapling,
            &commitments.orchard,
            &commitments.ironwood,
        )?;
        checkpoints.insert(
            *height,
            CommitmentTreeCheckpoint::new(
                BlockId::new(*height, block.hash),
                block.block_time_seconds,
                accumulator.validated_frontiers()?,
            ),
        );
        subtree_roots.extend(accumulator.completed_subtree_roots().iter().map(|root| {
            (
                root.protocol,
                SourceSubtreeRoot::new(
                    root.subtree_index,
                    root.root_hash,
                    root.completing_block_height,
                ),
            )
        }));
    }
    Ok((checkpoints, subtree_roots))
}

/// Publishes a store from the siblings' predecessor through the coinbase-only
/// block at `build_tip_height`, settled at height 3, and returns it with a
/// source that serves that chain.
async fn publish_subtree_boundary_store(
    siblings: &SubtreeCompletingSiblings,
    build_tip_height: u32,
    store_path: &Path,
) -> Result<
    (
        RecordingParseableSource,
        zinder_store::RocksDbCanonicalStore,
    ),
    Box<dyn std::error::Error>,
> {
    let published: BTreeMap<_, _> = siblings
        .base
        .range(..=BlockHeight::new(build_tip_height))
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    let (checkpoints, subtree_roots) =
        tree_facts(&siblings.activations, &siblings.predecessor, &published)?;
    assert!(
        subtree_roots.is_empty(),
        "the published chain must not complete a subtree"
    );
    let source = RecordingParseableSource::new(
        published.clone(),
        checkpoints,
        BlockHeight::new(build_tip_height),
    );
    let build_plan = CanonicalStoreBuildPlan::checkpointed(
        &siblings.activations,
        siblings.predecessor.clone(),
        block_id(&published, build_tip_height)?,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(2)?,
    )?;
    let builder = RocksDbCanonicalBuilder::create_fresh(
        store_path,
        build_plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let construction = CanonicalConstructionConfig::for_local_tests(
        Duration::from_secs(5),
        Arc::clone(&siblings.activations),
    );
    let built = load_fresh_canonical(builder, &source, &construction).await?;
    let validated = built.builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        block_id(&published, 3)?,
        UnixTimestampMillis::new(1_783_933_200_000),
    ))?;
    Ok((source, validated.publish_baseline(publication)?))
}

/// A store at `build_tip_height` whose source serves the first sibling's
/// chain through `tip_height` and switches to the second sibling's chain
/// before its next subtree-root read.
struct SubtreeRootRace {
    source: RecordingParseableSource,
    store: zinder_store::RocksDbCanonicalStore,
    siblings: SubtreeCompletingSiblings,
    tip_height: BlockHeight,
    second_tip: BlockId,
    first_root: SourceSubtreeRoot,
    second_root: SourceSubtreeRoot,
    _temporary: tempfile::TempDir,
}

async fn switch_best_chain_before_subtree_root_read(
    build_tip_height: u32,
    tip_height: BlockHeight,
) -> Result<SubtreeRootRace, Box<dyn std::error::Error>> {
    let siblings = subtree_completing_siblings()?;
    let temporary = tempdir()?;
    let (source, store) = publish_subtree_boundary_store(
        &siblings,
        build_tip_height,
        &temporary.path().join("canonical"),
    )
    .await?;
    let first_root = siblings.serve_chain_through(&source, &siblings.first, tip_height)?;
    let switch = siblings.chain_switch(&siblings.second, tip_height)?;
    let second_root = only_subtree_root(&switch.subtree_roots)?;
    let second_tip = block_id(&switch.blocks, tip_height.value())?;
    assert_eq!(first_root.subtree_index, second_root.subtree_index);
    assert_eq!(
        first_root.completing_block_height,
        second_root.completing_block_height
    );
    assert_ne!(first_root.root_hash, second_root.root_hash);
    source.switch_chain_before_subtree_read(switch);
    source.clear_calls();
    Ok(SubtreeRootRace {
        source,
        store,
        siblings,
        tip_height,
        second_tip,
        first_root,
        second_root,
        _temporary: temporary,
    })
}

/// Follows `race` through `follower_source` and checks its outcome.
///
/// The follower must report one `upstream_view_changed` recovery naming
/// `expected_reason`, make the source reads `expected_calls`, and commit the
/// second sibling's chain with the second sibling's own root.
async fn follow_subtree_root_race<Source: NodeSource>(
    race: SubtreeRootRace,
    follower_source: &Source,
    expected_reason: &str,
    expected_calls: &[SourceCall],
) -> Result<(), Box<dyn std::error::Error>> {
    let SubtreeRootRace {
        source,
        store,
        siblings,
        tip_height,
        second_tip,
        first_root,
        second_root,
        _temporary,
    } = race;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to_target(
        follower_source,
        &siblings.activations,
        tip_height,
        &readiness,
        &cancel,
    );
    let (outage, outcome) = tokio::join!(
        first_node_unavailable_detail(&readiness),
        follow_canonical_tip(store, follower),
    );
    let store = outcome?;
    let outage = outage?;

    assert_eq!(store.event_fence().visible_tip(), second_tip);
    let stored_roots = store.subtree_roots(orchard_subtree_zero())?;
    assert_eq!(
        stored_roots,
        vec![completed_orchard_subtree_zero(
            &second_root,
            &siblings.second
        )]
    );
    assert!(
        stored_roots
            .iter()
            .all(|root| root.root_hash != first_root.root_hash)
    );
    assert_eq!(outage.failure_class, "upstream_view_changed");
    assert!(
        outage.last_reason.contains(expected_reason),
        "{}",
        outage.last_reason
    );
    assert_eq!(source.calls(), expected_calls);
    Ok(())
}

/// Returns the reads of an append attempt that fails on its subtree-root
/// read, the block re-read that refuses it, and the second attempt.
fn append_race_calls() -> Vec<SourceCall> {
    let attempt = [
        SourceCall::Tip,
        SourceCall::Block(SUBTREE_COMPLETION_HEIGHT),
        SourceCall::Checkpoint(SUBTREE_COMPLETION_HEIGHT),
        SourceCall::Subtree(orchard_subtree_zero()),
    ];
    [
        attempt.as_slice(),
        &[SourceCall::Checkpoint(SUBTREE_COMPLETION_HEIGHT)],
        attempt.as_slice(),
    ]
    .concat()
}

fn orchard_subtree_zero() -> SubtreeRootRange {
    subtree_zero(ShieldedProtocol::Orchard)
}

fn subtree_zero(protocol: ShieldedProtocol) -> SubtreeRootRange {
    SubtreeRootRange::new(protocol, SubtreeRootIndex::new(0), NonZeroU32::MIN)
}

fn completed_orchard_subtree_zero(
    root: &SourceSubtreeRoot,
    completing_block: &SourceBlock,
) -> SubtreeRootArtifact {
    SubtreeRootArtifact::new(
        ShieldedProtocol::Orchard,
        SubtreeRootIndex::new(0),
        root.root_hash,
        completing_block.height,
        completing_block.hash,
    )
}

fn only_subtree_root(
    subtree_roots: &[(ShieldedProtocol, SourceSubtreeRoot)],
) -> Result<SourceSubtreeRoot, Box<dyn std::error::Error>> {
    match subtree_roots {
        [(ShieldedProtocol::Orchard, root)] => Ok(root.clone()),
        _ => Err(format!("expected one Orchard subtree root, found {subtree_roots:?}").into()),
    }
}

/// Returns the first `node_unavailable` readiness detail the writer publishes.
async fn first_node_unavailable_detail(
    readiness: &ComposedReadiness,
) -> Result<NodeUnavailableDetail, tokio::time::error::Elapsed> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let ReadinessCause::NodeUnavailable(detail) =
                readiness.runtime_readiness().report().cause
            {
                return detail;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "the test builder keeps source, fixture identity, activation identity, path, window, and settlement explicit"
)]
pub(super) async fn publish_parseable_store(
    source: &RecordingParseableSource,
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    activations: Arc<NetworkUpgradeActivations>,
    store_path: &Path,
    reorg_window_blocks: u32,
    settled_height: BlockHeight,
) -> Result<zinder_store::RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    publish_parseable_store_at_time(
        source,
        blocks,
        activations,
        store_path,
        reorg_window_blocks,
        settled_height,
        UnixTimestampMillis::new(1_783_933_200_000),
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "the test builder keeps source, fixture identity, activation identity, path, window, settlement, and baseline timestamp explicit"
)]
async fn publish_parseable_store_at_time(
    source: &RecordingParseableSource,
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    activations: Arc<NetworkUpgradeActivations>,
    store_path: &Path,
    reorg_window_blocks: u32,
    settled_height: BlockHeight,
    baseline_created_at: UnixTimestampMillis,
) -> Result<zinder_store::RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let first_height = *blocks
        .keys()
        .next()
        .ok_or("parseable chain must not be empty")?;
    let build_tip = blocks
        .keys()
        .next_back()
        .copied()
        .ok_or("parseable chain must have a tip")?;
    let build_plan = CanonicalStoreBuildPlan::complete(
        &activations,
        blocks
            .get(&first_height)
            .ok_or("parseable chain must contain its first block")?
            .block_time_seconds
            .saturating_sub(1),
        block_id(blocks, build_tip.value())?,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(reorg_window_blocks)?,
    )?;
    let builder = RocksDbCanonicalBuilder::create_fresh(
        store_path,
        build_plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let construction = CanonicalConstructionConfig::for_local_tests(
        Duration::from_secs(5),
        Arc::clone(&activations),
    );
    let built = load_fresh_canonical(builder, source, &construction).await?;
    let validated = built.builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        block_id(blocks, settled_height.value())?,
        baseline_created_at,
    ))?;
    Ok(validated.publish_baseline(publication)?)
}

pub(super) fn parseable_multi_block_chain()
-> Result<BTreeMap<BlockHeight, SourceBlock>, Box<dyn std::error::Error>> {
    parseable_chain(4)
}

/// A parseable chain from height 1 through `tip_height`, at most 16, the
/// largest height one coinbase opcode encodes.
pub(super) fn parseable_chain(
    tip_height: u32,
) -> Result<BTreeMap<BlockHeight, SourceBlock>, Box<dyn std::error::Error>> {
    let fixture = fixture_source_block()?;
    let mut parent_hash = Network::ZcashRegtest.genesis_hash();
    let mut blocks = BTreeMap::new();
    for height in 1..=tip_height {
        let height = BlockHeight::new(height);
        let mut raw_block_bytes = fixture.raw_block_bytes.clone();
        raw_block_bytes[SERIALIZED_HEADER_PARENT_OFFSET..SERIALIZED_HEADER_PARENT_END]
            .copy_from_slice(&parent_hash.as_bytes());
        raw_block_bytes[COINBASE_HEIGHT_OPCODE_OFFSET] = 0x50_u8.saturating_add(
            u8::try_from(height.value()).map_err(|_| "fixture height must fit one opcode")?,
        );
        let block = SourceBlock::from_raw_block_bytes(
            Network::ZcashRegtest,
            height,
            recompute_block_merkle_root(&raw_block_bytes)?,
        )?;
        let parsed: ZebraBlock = block.raw_block_bytes.as_slice().zcash_deserialize_into()?;
        assert_eq!(
            parsed
                .coinbase_height()
                .map(|coinbase_height| coinbase_height.0),
            Some(height.value())
        );
        prepare_canonical_block(
            &block,
            &sample_regtest_upgrade_activations(),
            RawBlobPolicy::None,
        )?;
        parent_hash = block.hash;
        blocks.insert(height, block);
    }
    Ok(blocks)
}

pub(super) fn forked_parseable_chain(
    original: &BTreeMap<BlockHeight, SourceBlock>,
    fork_height: u32,
    tip_height: u32,
    time_nonce: u8,
) -> Result<BTreeMap<BlockHeight, SourceBlock>, Box<dyn std::error::Error>> {
    let fixture = fixture_source_block()?;
    let mut blocks = original
        .range(..BlockHeight::new(fork_height))
        .map(|(height, block)| (*height, block.clone()))
        .collect::<BTreeMap<_, _>>();
    let mut parent_hash = if fork_height <= 1 {
        Network::ZcashRegtest.genesis_hash()
    } else {
        block_id(original, fork_height.saturating_sub(1))?.hash
    };
    for height in fork_height..=tip_height {
        let height = BlockHeight::new(height);
        let mut raw_block_bytes = fixture.raw_block_bytes.clone();
        raw_block_bytes[SERIALIZED_HEADER_PARENT_OFFSET..SERIALIZED_HEADER_PARENT_END]
            .copy_from_slice(&parent_hash.as_bytes());
        raw_block_bytes[SERIALIZED_HEADER_TIME_OFFSET] =
            raw_block_bytes[SERIALIZED_HEADER_TIME_OFFSET].wrapping_add(time_nonce);
        raw_block_bytes[COINBASE_HEIGHT_OPCODE_OFFSET] = 0x50_u8.saturating_add(
            u8::try_from(height.value()).map_err(|_| "fixture height must fit one opcode")?,
        );
        let block = SourceBlock::from_raw_block_bytes(
            Network::ZcashRegtest,
            height,
            recompute_block_merkle_root(&raw_block_bytes)?,
        )?;
        let parsed: ZebraBlock = block.raw_block_bytes.as_slice().zcash_deserialize_into()?;
        assert_eq!(
            parsed
                .coinbase_height()
                .map(|coinbase_height| coinbase_height.0),
            Some(height.value())
        );
        prepare_canonical_block(
            &block,
            &sample_regtest_upgrade_activations(),
            RawBlobPolicy::None,
        )?;
        parent_hash = block.hash;
        blocks.insert(height, block);
    }
    Ok(blocks)
}

pub(super) fn checkpoints_for_parseable_chain(
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    activations: &NetworkUpgradeActivations,
) -> Result<BTreeMap<BlockHeight, CommitmentTreeCheckpoint>, Box<dyn std::error::Error>> {
    let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
        BlockHeight::new(0),
        &CommitmentTreeFrontiers::default(),
        activations,
    )?;
    let mut checkpoints = BTreeMap::new();
    for (height, block) in blocks {
        accumulator.append_block_commitments(*height, &[], &[], &[])?;
        checkpoints.insert(
            *height,
            CommitmentTreeCheckpoint::new(
                BlockId::new(*height, block.hash),
                block.block_time_seconds,
                accumulator.validated_frontiers()?,
            ),
        );
    }
    Ok(checkpoints)
}

pub(super) fn block_id(
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    height: u32,
) -> Result<BlockId, Box<dyn std::error::Error>> {
    let height = BlockHeight::new(height);
    let block = blocks
        .get(&height)
        .ok_or_else(|| format!("parseable chain is missing height {}", height.value()))?;
    Ok(BlockId::new(height, block.hash))
}

async fn read_control_status_and_event_page(
    canonical: &CanonicalControlHandle,
) -> Result<(CanonicalWriterStatusResponse, Duration), Box<dyn std::error::Error>> {
    let started = tokio::time::Instant::now();
    let status = canonical.writer_status().await?;
    let page = canonical
        .event_page(CanonicalEventPageRequest {
            from_cursor: Vec::new(),
            max_events: 10,
        })
        .await?;
    assert_ne!(
        page.events,
        [] as [zinder_proto::v1::ingest::CanonicalRetainedEvent; 0]
    );
    Ok((status, started.elapsed()))
}

fn fixed_tip_follower<'a>(
    source: &'a RecordingParseableSource,
    activations: &Arc<NetworkUpgradeActivations>,
    poll_interval: Duration,
    readiness: &'a ComposedReadiness,
    cancel: &'a CancellationToken,
) -> CanonicalFollower<'a, RecordingParseableSource> {
    CanonicalFollower::new(
        source,
        Arc::clone(activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(30),
            poll_interval,
            lag_threshold_blocks: 0,
            target_height: None,
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(60),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        readiness,
        cancel,
    )
}

async fn drive_sustained_control_reads(
    source: &RecordingParseableSource,
    canonical: &CanonicalControlHandle,
    cancel: &CancellationToken,
) -> Result<usize, Box<dyn std::error::Error>> {
    let start = tokio::time::Instant::now();
    let mut read_count = 0_usize;
    for tick in 0..175_u64 {
        let target_offset = Duration::from_millis(tick * 20);
        tokio::time::sleep_until(start + target_offset).await;
        let (status, elapsed) = read_control_status_and_event_page(canonical).await?;
        assert_eq!(elapsed, Duration::ZERO);
        assert!(!status.tip_unconfirmed);
        read_count = read_count.saturating_add(2);
        if tick == 47 {
            assert_eq!(
                source.tip_call_count(),
                1,
                "control reads before poll deadline must not trigger extra tip polls"
            );
        }
        if tick == 50 {
            for _ in 0..10 {
                let (_status, burst_elapsed) =
                    read_control_status_and_event_page(canonical).await?;
                assert_eq!(burst_elapsed, Duration::ZERO);
                read_count = read_count.saturating_add(2);
            }
            tokio::task::yield_now().await;
            assert_eq!(
                source.tip_call_count(),
                2,
                "control reads at poll deadline must not postpone scheduled tip poll"
            );
        }
    }
    tokio::time::sleep_until(start + Duration::from_millis(3_500)).await;
    cancel.cancel();
    Ok(read_count)
}

#[tokio::test]
async fn sustained_control_reads_preserve_at_tip_poll_interval()
-> Result<(), Box<dyn std::error::Error>> {
    let (quiet_source, quiet_activations, quiet_store, _quiet_dir) =
        follower_fixture_at_its_node_tip().await?;
    let (ctrl_source, ctrl_activations, ctrl_store, _ctrl_dir) =
        follower_fixture_at_its_node_tip().await?;
    tokio::time::pause();

    let quiet_readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let quiet_cancel = CancellationToken::new();
    let quiet_follower = fixed_tip_follower(
        &quiet_source,
        &quiet_activations,
        Duration::from_secs(1),
        &quiet_readiness,
        &quiet_cancel,
    );
    let ((), quiet_outcome) = tokio::join!(
        async {
            tokio::time::sleep(Duration::from_millis(3_500)).await;
            quiet_cancel.cancel();
        },
        follow_canonical_tip(quiet_store, quiet_follower),
    );
    quiet_outcome?;
    let quiet_tip_calls = quiet_source.tip_call_count();
    assert_eq!(quiet_tip_calls, 4);

    let ctrl_readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let ctrl_cancel = CancellationToken::new();
    let (canonical, control_commands) = canonical_control_channel();
    let ctrl_follower = fixed_tip_follower(
        &ctrl_source,
        &ctrl_activations,
        Duration::from_secs(1),
        &ctrl_readiness,
        &ctrl_cancel,
    );
    let (read_count, ctrl_outcome) = tokio::join!(
        drive_sustained_control_reads(&ctrl_source, &canonical, &ctrl_cancel),
        follow_canonical_tip_with_control(ctrl_store, ctrl_follower, control_commands),
    );
    assert!(read_count? > 300);
    ctrl_outcome?;
    assert_eq!(ctrl_source.tip_call_count(), quiet_tip_calls);
    Ok(())
}

async fn yield_until_condition(
    predicate: impl Fn() -> bool,
    description: &'static str,
) -> Result<(), Box<dyn std::error::Error>> {
    for _ in 0..10_000 {
        if predicate() {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
    Err(description.into())
}

fn mempool_gated_follower<'a>(
    source: &'a RecordingParseableSource,
    activations: &Arc<NetworkUpgradeActivations>,
    gate: zinder_ingest::MempoolReadyGate,
    readiness: &'a ComposedReadiness,
    cancel: &'a CancellationToken,
) -> CanonicalFollower<'a, RecordingParseableSource> {
    CanonicalFollower::new(
        source,
        Arc::clone(activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(30),
            poll_interval: Duration::from_secs(10),
            lag_threshold_blocks: 0,
            target_height: None,
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(60),
            mempool_ready_gate: Some(gate),
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        readiness,
        cancel,
    )
}

#[tokio::test]
async fn at_tip_wait_cancels_promptly() -> Result<(), Box<dyn std::error::Error>> {
    let (source, activations, store, _directory) = follower_fixture_at_its_node_tip().await?;
    tokio::time::pause();

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = fixed_tip_follower(
        &source,
        &activations,
        Duration::from_secs(60),
        &readiness,
        &cancel,
    );
    let started = tokio::time::Instant::now();
    let (cancel_outcome, follow_outcome) = tokio::join!(
        async {
            yield_until_condition(
                || source.tip_call_count() >= 1 && readiness.runtime_readiness().report().is_ready,
                "follower never entered AtTip wait",
            )
            .await?;
            cancel.cancel();
            Ok::<_, Box<dyn std::error::Error>>(())
        },
        follow_canonical_tip(store, follower),
    );
    assert_eq!(started.elapsed(), Duration::ZERO);
    cancel_outcome?;
    follow_outcome?;
    Ok(())
}

#[tokio::test]
async fn at_tip_wait_tracks_mempool_hydration_without_polling()
-> Result<(), Box<dyn std::error::Error>> {
    let (source, activations, store, _directory) = follower_fixture_at_its_node_tip().await?;
    let tip_four = store.event_fence().visible_tip();
    tokio::time::pause();

    let (signal, gate) = zinder_ingest::mempool_ready_channel();
    signal.certify_source_tip(tip_four, signal.observe_node_endpoint());
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, control_commands) = canonical_control_channel();
    let follower = mempool_gated_follower(&source, &activations, gate, &readiness, &cancel);
    let drive = async {
        yield_until_condition(
            || source.tip_call_count() == 1 && readiness.runtime_readiness().report().is_ready,
            "mempool-gated follower never reached Ready",
        )
        .await?;
        let (_status, elapsed) = read_control_status_and_event_page(&canonical).await?;
        assert_eq!(elapsed, Duration::ZERO);

        signal.withdraw_certification();
        yield_until_condition(
            || {
                matches!(
                    readiness.runtime_readiness().report().cause,
                    ReadinessCause::Syncing {
                        lag_blocks: None,
                        wait_reason: Some(FollowWaitReason::MempoolHydrationAtTip),
                    }
                )
            },
            "withdrawing mempool certification did not update readiness in AtTip wait",
        )
        .await?;
        assert_eq!(source.tip_call_count(), 1);

        signal.certify_source_tip(tip_four, signal.observe_node_endpoint());
        yield_until_condition(
            || {
                matches!(
                    readiness.runtime_readiness().report().cause,
                    ReadinessCause::Syncing {
                        lag_blocks: None,
                        wait_reason: Some(FollowWaitReason::CanonicalProgress),
                    }
                )
            },
            "re-certifying mempool did not update wait reason in AtTip wait",
        )
        .await?;
        assert_eq!(source.tip_call_count(), 1);

        tokio::time::sleep(Duration::from_secs(10)).await;
        yield_until_condition(
            || source.tip_call_count() == 2 && readiness.runtime_readiness().report().is_ready,
            "scheduled poll did not restore Ready after poll_interval",
        )
        .await?;
        cancel.cancel();
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (drive_outcome, follow_outcome) = tokio::join!(
        drive,
        follow_canonical_tip_with_control(store, follower, control_commands),
    );
    drive_outcome?;
    follow_outcome?;
    Ok(())
}

#[tokio::test]
async fn at_tip_wait_progresses_append_and_replacement_on_scheduled_poll()
-> Result<(), Box<dyn std::error::Error>> {
    let (source, activations, store, _directory) = follower_fixture_at_its_node_tip().await?;
    let base_blocks = parseable_multi_block_chain()?;
    let appended_chain = forked_parseable_chain(&base_blocks, 5, 5, 0)?;
    let appended_checkpoints = checkpoints_for_parseable_chain(&appended_chain, &activations)?;
    let forked_chain = forked_parseable_chain(&base_blocks, 5, 5, 42)?;
    let forked_checkpoints = checkpoints_for_parseable_chain(&forked_chain, &activations)?;
    let forked_tip = block_id(&forked_chain, 5)?;
    tokio::time::pause();

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, control_commands) = canonical_control_channel();
    let follower = fixed_tip_follower(
        &source,
        &activations,
        Duration::from_secs(1),
        &readiness,
        &cancel,
    );
    let drive = async {
        yield_until_condition(
            || source.tip_call_count() == 1,
            "initial AtTip poll did not run",
        )
        .await?;
        tokio::time::sleep(Duration::from_millis(500)).await;
        source.replace_chain(appended_chain, appended_checkpoints, BlockHeight::new(5));
        let (before_poll, _) = read_control_status_and_event_page(&canonical).await?;
        assert_eq!(
            before_poll.fence.map(|fence| fence.visible_tip_height),
            Some(4)
        );
        assert_eq!(source.tip_call_count(), 1);

        tokio::time::sleep(Duration::from_millis(600)).await;
        yield_until_condition(
            || source.tip_call_count() == 3,
            "scheduled append poll did not re-enter AtTip at height 5",
        )
        .await?;
        let (after_append, _) = read_control_status_and_event_page(&canonical).await?;
        assert_eq!(
            after_append
                .fence
                .map(|fence| (fence.visible_tip_height, fence.event_sequence)),
            Some((5, 2))
        );

        source.replace_chain(forked_chain, forked_checkpoints, BlockHeight::new(5));
        tokio::time::sleep(Duration::from_millis(1_050)).await;
        yield_until_condition(
            || source.tip_call_count() >= 5,
            "scheduled replacement poll did not run",
        )
        .await?;
        let (after_reorg, _) = read_control_status_and_event_page(&canonical).await?;
        let reorg_fence = after_reorg
            .fence
            .ok_or("writer status after reorg must carry fence")?;
        assert_eq!(
            (reorg_fence.visible_tip_height, reorg_fence.event_sequence),
            (5, 3)
        );
        assert_eq!(
            reorg_fence.visible_tip_hash,
            forked_tip.hash.as_bytes().to_vec()
        );
        cancel.cancel();
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (drive_outcome, follow_outcome) = tokio::join!(
        drive,
        follow_canonical_tip_with_control(store, follower, control_commands),
    );
    drive_outcome?;
    follow_outcome?;
    Ok(())
}

fn append_old_parseable_blocks(
    mut store: zinder_store::RocksDbCanonicalStore,
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    checkpoints: &BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
    activations: &NetworkUpgradeActivations,
    created_at: UnixTimestampMillis,
) -> Result<zinder_store::RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let settled_tip = block_id(blocks, 4)?;
    for height in 5_u32..=8 {
        let block_height = BlockHeight::new(height);
        let source_block = blocks.get(&block_height).ok_or("missing fixture block")?;
        let checkpoint = checkpoints
            .get(&block_height)
            .ok_or("missing fixture checkpoint")?;
        let anchor = store.append_anchor()?;
        let mut sizes =
            CommitmentTreeSizes::from_tip_metadata(anchor.tip_checkpoint().tip_metadata());
        let prepared = prepare_canonical_block(source_block, activations, RawBlobPolicy::None)?;
        let PositionedCanonicalBlock {
            facts,
            replay_envelope,
            retained_raw_blobs:
                RetainedRawBlobs {
                    block_blob,
                    transaction_blobs,
                    ..
                },
            compact_block,
            tip_metadata,
        } = position_canonical_block(prepared, &mut sizes)?;
        let build_block = CanonicalBuildBlock {
            proof_input: None,
            facts,
            replay_envelope,
            compact_block,
            tip_metadata,
            tree_state_checkpoint: Some(checkpoint.clone()),
            transaction_blobs,
            block_blob,
        };
        let (next_store, _fence) = store.commit_live_append(
            CanonicalLiveAppend::new(
                anchor.event_fence(),
                build_block,
                Vec::new(),
                settled_tip,
                created_at,
            ),
            activations,
        )?;
        store = next_store;
    }
    Ok(store)
}

async fn verify_bounded_retention_steps_with_control(
    source: &RecordingParseableSource,
    canonical: &CanonicalControlHandle,
    cancel: &CancellationToken,
    tip1_entered: Arc<Notify>,
    tip1_resume: Arc<Notify>,
) -> Result<(), Box<dyn std::error::Error>> {
    tip1_entered.notified().await;
    let step_one = canonical.writer_status().await?;
    assert_eq!(step_one.oldest_retained_event_sequence, 3);
    assert_eq!(
        step_one.fence.map(|fence| fence.visible_tip_height),
        Some(8)
    );

    let (tip2_entered, tip2_resume) = source.pause_tip_call(2);
    tip1_resume.notify_one();
    tip2_entered.notified().await;
    let step_two = canonical.writer_status().await?;
    assert_eq!(step_two.oldest_retained_event_sequence, 5);
    assert_eq!(
        step_two.fence.map(|fence| fence.visible_tip_height),
        Some(9)
    );

    let (tip3_entered, tip3_resume) = source.pause_tip_call(3);
    tip2_resume.notify_one();
    tip3_entered.notified().await;
    let step_three = canonical.writer_status().await?;
    assert_eq!(step_three.oldest_retained_event_sequence, 6);
    assert_eq!(
        step_three.fence.map(|fence| fence.visible_tip_height),
        Some(10)
    );

    tip3_resume.notify_one();
    loop {
        let final_status = canonical.writer_status().await?;
        if final_status
            .fence
            .is_some_and(|fence| fence.visible_tip_height == 11)
        {
            assert_eq!(final_status.oldest_retained_event_sequence, 6);
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let cursor_one = zinder_store::CanonicalEventCursor::at(1)?
        .as_bytes()
        .to_vec();
    let expired_error = canonical
        .event_page(CanonicalEventPageRequest {
            from_cursor: cursor_one,
            max_events: 10,
        })
        .await
        .err()
        .ok_or("pruned cursor 1 must fail with failed_precondition")?;
    assert_eq!(expired_error.code(), tonic::Code::FailedPrecondition);

    let cursor_five = zinder_store::CanonicalEventCursor::at(5)?
        .as_bytes()
        .to_vec();
    let live_page = canonical
        .event_page(CanonicalEventPageRequest {
            from_cursor: cursor_five,
            max_events: 10,
        })
        .await?;
    let sequences = live_page
        .events
        .iter()
        .filter_map(|event| event.resulting_fence.as_ref().map(|f| f.event_sequence))
        .collect::<Vec<_>>();
    assert_eq!(sequences, vec![6, 7, 8]);
    cancel.cancel();
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the interleaving proof keeps its retention steps, control reads, and appends in one timeline"
)]
async fn canonical_follower_interleaves_bounded_retention_with_control_reads_and_block_appends()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let base_blocks = parseable_multi_block_chain()?;
    let full_blocks = forked_parseable_chain(&base_blocks, 5, 11, 0)?;
    let full_checkpoints = checkpoints_for_parseable_chain(&full_blocks, &activations)?;
    let old_ts = UnixTimestampMillis::new(
        UnixTimestampMillis::now()
            .value()
            .saturating_sub(10_000_000),
    );
    let temporary = tempdir()?;
    let store_path = temporary.path().join("canonical");

    let initial_source = RecordingParseableSource::new(
        base_blocks.clone(),
        checkpoints_for_parseable_chain(&base_blocks, &activations)?,
        BlockHeight::new(4),
    );
    let store = publish_parseable_store_at_time(
        &initial_source,
        &base_blocks,
        Arc::clone(&activations),
        &store_path,
        4,
        BlockHeight::new(4),
        old_ts,
    )
    .await?;
    let store =
        append_old_parseable_blocks(store, &full_blocks, &full_checkpoints, &activations, old_ts)?;
    assert_eq!(store.event_fence().chain_event_sequence(), 5);

    let source = RecordingParseableSource::new(full_blocks, full_checkpoints, BlockHeight::new(11));
    let (tip1_entered, tip1_resume) = source.pause_tip_call(1);
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, control_commands) = canonical_control_channel();
    let budget = CanonicalEventRetentionStepBudget::new(
        NonZeroU32::new(2).ok_or("max_inspected must be nonzero")?,
        NonZeroU32::new(2).ok_or("max_deleted must be nonzero")?,
    );
    let follower = CanonicalFollower::new(
        &source,
        Arc::clone(&activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::from_millis(20),
            lag_threshold_blocks: 0,
            target_height: None,
            event_retention_window: Some(Duration::from_hours(1)),
            event_retention_check_interval: Duration::from_secs(60),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        &readiness,
        &cancel,
    )
    .with_event_retention_step_budget(budget);

    let (verify_outcome, follow_outcome) = tokio::join!(
        verify_bounded_retention_steps_with_control(
            &source,
            &canonical,
            &cancel,
            tip1_entered,
            tip1_resume,
        ),
        follow_canonical_tip_with_control(store, follower, control_commands),
    );
    verify_outcome?;
    let store = follow_outcome?;
    drop(store);

    let reopened = zinder_store::RocksDbCanonicalStore::open_ready(
        &store_path,
        &activations,
        zinder_store::RawBlobRetention::None,
        CanonicalReorgPolicy::new(4)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(reopened.canonical_event_retention_floor()?, 6);
    let _baseline_epoch = reopened.chain_epoch_at(zinder_core::ChainEpochId::new(1))?;
    Ok(())
}

async fn wait_for_confirmed_at_tip_status(
    command_sender: &mpsc::Sender<CanonicalControlCommand>,
) -> Result<(), Box<dyn std::error::Error>> {
    for _ in 0..10_000 {
        let (reply, outcome) = oneshot::channel();
        command_sender
            .send(CanonicalControlCommand::WriterStatus {
                reply: reply.into(),
            })
            .await?;
        let status = tokio::time::timeout(Duration::from_secs(1), outcome).await???;
        if !status.tip_unconfirmed {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
    Err("follower did not reach confirmed at-tip wait".into())
}

#[tokio::test]
async fn at_tip_wait_yields_to_canonical_between_successive_maintenance_commands()
-> Result<(), Box<dyn std::error::Error>> {
    let (source, activations, store, _dir) = follower_fixture_at_its_node_tip().await?;
    for tag in 1_u8..=3 {
        let _envelope = store.append_mempool_event(
            MempoolEvent::Invalidated {
                transaction_id: TransactionId::from_bytes([tag; 32]),
                reason: MempoolEvictionReason::Unknown,
            },
            UnixTimestampMillis::new(1_000),
        )?;
    }
    let retention = MempoolEventRetentionConfig::new(
        Some(Duration::from_millis(1)),
        Some(Duration::from_millis(1)),
    );
    let budget = MempoolEventRetentionStepBudget::new(
        NonZeroU32::new(1).ok_or("retention event budget must be nonzero")?,
        NonZeroU64::new(1_000_000).ok_or("retention byte budget must be nonzero")?,
    );
    let (command_sender, control_commands) = mpsc::channel(4);
    let cancel = CancellationToken::new();
    let follower_source = source.clone();
    let follower_cancel = cancel.clone();
    let follower_task = tokio::spawn(async move {
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let follower = fixed_tip_follower(
            &follower_source,
            &activations,
            Duration::from_secs(60),
            &readiness,
            &follower_cancel,
        );
        follow_canonical_tip_with_control(store, follower, control_commands).await
    });

    wait_for_confirmed_at_tip_status(&command_sender).await?;
    assert_eq!(source.tip_call_count(), 1);
    let (second_tip_entered, resume_second_tip) = source.pause_tip_call(2);
    let (first_reply, first_outcome) = oneshot::channel();
    let (second_reply, mut second_outcome) = oneshot::channel();
    for reply in [first_reply, second_reply] {
        command_sender
            .send(CanonicalControlCommand::PruneMempoolEvents {
                now: UnixTimestampMillis::new(10_000),
                retention,
                budget,
                reply,
            })
            .await?;
    }

    let first_outcome = tokio::time::timeout(Duration::from_secs(1), first_outcome).await???;
    assert!(first_outcome.has_immediate_work());
    tokio::time::timeout(Duration::from_secs(1), second_tip_entered.notified()).await?;
    assert!(matches!(
        second_outcome.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    resume_second_tip.notify_one();
    let second_outcome = tokio::time::timeout(Duration::from_secs(1), second_outcome).await???;
    assert!(second_outcome.has_immediate_work());
    cancel.cancel();
    drop(command_sender);
    let _store = tokio::time::timeout(Duration::from_secs(1), follower_task).await???;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sustained_concurrent_reads_do_not_starve_at_tip_poll_or_shutdown()
-> Result<(), Box<dyn std::error::Error>> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let (source, activations, store, _dir) = follower_fixture_at_its_node_tip().await?;
    let (command_sender, control_commands) =
        mpsc::channel(zinder_ingest::CANONICAL_CONTROL_COMMAND_CAPACITY);
    let cancel = CancellationToken::new();
    let follower_source = source.clone();
    let follower_cancel = cancel.clone();
    let follower_task = tokio::spawn(async move {
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let follower = CanonicalFollower::new(
            &follower_source,
            Arc::clone(&activations),
            CanonicalFollowConfig {
                request_timeout: Duration::from_secs(5),
                poll_interval: Duration::from_millis(25),
                lag_threshold_blocks: 0,
                target_height: None,
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(60),
                mempool_ready_gate: None,
                max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: None,
                retained_history_check_interval: None,
                source_tip_wake: None,
            },
            &readiness,
            &follower_cancel,
        );
        follow_canonical_tip_with_control(store, follower, control_commands).await
    });

    wait_for_confirmed_at_tip_status(&command_sender).await?;
    let stop_reads = Arc::new(AtomicBool::new(false));
    let completed_reads = Arc::new(AtomicUsize::new(0));
    let reader_sender = command_sender.clone();
    let reader_stop = Arc::clone(&stop_reads);
    let reader_completed = Arc::clone(&completed_reads);
    let reader_task = tokio::spawn(async move {
        while !reader_stop.load(Ordering::Relaxed) {
            let (reply, outcome) = oneshot::channel();
            if reader_sender
                .send(CanonicalControlCommand::WriterStatus {
                    reply: reply.into(),
                })
                .await
                .is_err()
            {
                break;
            }
            if outcome.await.is_err() {
                break;
            }
            reader_completed.fetch_add(1, Ordering::Relaxed);
        }
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if source.tip_call_count() >= 3 && completed_reads.load(Ordering::Relaxed) > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "scheduled at-tip polls starved under sustained concurrent reads (tips={}, reads={})",
            source.tip_call_count(),
            completed_reads.load(Ordering::Relaxed),
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    cancel.cancel();
    let _store = tokio::time::timeout(Duration::from_secs(2), follower_task).await???;
    stop_reads.store(true, Ordering::Relaxed);
    drop(command_sender);
    let _ = tokio::time::timeout(Duration::from_secs(2), reader_task).await?;
    Ok(())
}

/// Rewinding below the visible tip and then below settlement updates
/// `observed_tip_height`, survives an intervening source outage, and clears
/// once the node confirms the stored tip again.
#[tokio::test]
async fn rewind_below_tip_then_below_settlement_tracks_regression_survives_outage_and_recovers()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        BlockHeight::new(4),
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &original,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        2,
        BlockHeight::new(2),
    )
    .await?;
    source.set_tip_height(BlockHeight::new(3));
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, commands) = zinder_ingest::canonical_control_channel();
    let follower = single_pass_follower(&source, &activations, &readiness, &cancel);
    let observe = async {
        let wait_regressed = |observed: u32| {
            let readiness = readiness.clone();
            async move {
                while readiness.runtime_readiness().report().cause
                    != (ReadinessCause::UpstreamTipRegressed {
                        local_tip_height: 4,
                        observed_tip_height: observed,
                    })
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        };
        wait_regressed(3).await;
        assert_eq!(
            readiness.runtime_readiness().report().target_height,
            Some(3)
        );
        assert_eq!(
            canonical.writer_status().await?.upstream_tip_regressed,
            Some(zinder_proto::v1::ops::UpstreamTipRegressedDetail {
                local_tip_height: 4,
                observed_tip_height: 3,
            })
        );

        source.set_tip_height(BlockHeight::new(2));
        wait_regressed(2).await;
        assert_eq!(
            readiness.runtime_readiness().report().target_height,
            Some(2)
        );
        assert_eq!(
            canonical.writer_status().await?.upstream_tip_regressed,
            Some(zinder_proto::v1::ops::UpstreamTipRegressedDetail {
                local_tip_height: 4,
                observed_tip_height: 2,
            })
        );

        source.set_tip_height(BlockHeight::new(4));
        while !readiness.runtime_readiness().report().is_ready {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let recovered = canonical.writer_status().await?;
        assert!(!recovered.tip_unconfirmed);
        assert_eq!(recovered.upstream_tip_regressed, None);
        cancel.cancel();
        Ok::<_, tonic::Status>(())
    };
    let (observed, store) = tokio::join!(
        observe,
        follow_canonical_tip_with_control(store, follower, commands),
    );
    observed?;
    let store = store?;
    assert_eq!(store.displaced_block_count()?, 0);
    Ok(())
}
