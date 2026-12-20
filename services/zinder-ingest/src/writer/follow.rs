//! Continuous append-only following for the canonical store.

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    future::Future,
    num::{NonZeroU32, NonZeroU64},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use zinder_core::{
    BlockHeight, BlockId, ChainTipMetadata, CommitmentTreeAccumulator,
    CommitmentTreeAccumulatorError, CommitmentTreeCheckpoint, NetworkUpgradeActivations,
    ShieldedProtocol, SubtreeRootIndex, SubtreeRootRange, UnixTimestampMillis,
};
use zinder_proto::v1::ops::ReorgWindowExceededDetail;
use zinder_runtime::{
    ChainTipVisibilityStage, ComposedReadiness, FollowWaitReason, IngestPhase, ReadinessCause,
    ReadinessState,
};
use zinder_source::{NodeSource, NodeStorageMode, SourceBlock, SourceError};
use zinder_store::{
    CanonicalAppendAnchor, CanonicalBuildBlock, CanonicalBuildSubtreeRoot,
    CanonicalEventRetentionStepBudget, CanonicalLiveAppend, CanonicalLiveReplacement,
    CanonicalReplacementBlock, CanonicalStoreError, RocksDbCanonicalStore,
};

use crate::{
    CanonicalBlockConstructionError, CanonicalConstructionError, CommitmentTreeSizes, IngestError,
    MempoolReadyGate, NodeEndpointSwitch, NodeFailover, RetainedHistoryRequirement,
    RetainedHistoryShortfall, RetainedHistoryVerdict,
    artifact_builder::{CanonicalBlockRetention, prepare_canonical_block_for_retention},
    position_canonical_block,
    source_recovery::{
        SourceOutage, SourceRecoveryDecision, decide_recovery, default_recovery_backoff,
    },
    source_tip_wake::{SourceTipWake, source_tip_announced},
    subtree_verification::SubtreeVerificationObservation,
    writer::construction::{
        canonical_build_block, compact_block_commitments, first_differing_subtree_root,
        register_prohibited_read_metrics,
    },
    writer::control::{
        CANONICAL_CONTROL_COMMAND_CAPACITY, CanonicalControlCommand, CanonicalControlRead,
        CanonicalControlScheduling, ParkedWriterHalt, TipConfirmation, WriterStatusContext,
        answer_canonical_control_read, apply_following_canonical_control_command,
        apply_parked_canonical_control_command,
    },
    writer::upgrade_park::{
        DEFAULT_UPGRADE_PARK_RECHECK_INTERVAL, UndecodableActivation, UndecodableUpgrade,
        UpgradePark, UpgradeSchedules, classify_preparation_failure,
    },
};

/// Polling and bounded-source settings for canonical following.
#[derive(Clone, Debug)]
pub struct CanonicalFollowConfig {
    /// Maximum wall time for one source request.
    pub request_timeout: Duration,
    /// Delay before re-observing an unchanged tip.
    ///
    /// With [`Self::source_tip_wake`], the fallback for a node tip change
    /// the wake does not announce.
    pub poll_interval: Duration,
    /// Maximum ready lag from the latest atomic source observation.
    pub lag_threshold_blocks: u64,
    /// Optional deterministic stop height for certification runs.
    pub target_height: Option<BlockHeight>,
    /// Exact age window for canonical event retention.
    pub event_retention_window: Option<Duration>,
    /// Minimum cadence between primary-owned retention passes.
    pub event_retention_check_interval: Duration,
    /// Optional live-mempool hydration gate. When present, canonical lag may
    /// publish `Ready` only after the current source generation has completed
    /// its in-memory snapshot.
    pub mempool_ready_gate: Option<MempoolReadyGate>,
    /// Maximum bytes of prepared replacement blocks held in memory while one
    /// replacement is prepared. A replacement commits atomically, so its whole
    /// suffix, up to one reorg window, is prepared before the write.
    pub max_replacement_bytes: NonZeroU64,
    /// Optional endpoint failover. When present, the follower switches to a
    /// standby node endpoint between follow iterations after repeated
    /// transport failures or a sustained not-ready upstream.
    pub node_failover: Option<NodeFailover>,
    /// Cadence of the retained-history check of the node the follower reads
    /// from. When present, the follower reads the node's storage mode before
    /// its first iteration, after every endpoint switch and failed source
    /// read, whenever this interval has passed since the last sample (a wait
    /// at the tip ends for it, and work already in flight finishes first),
    /// and right before every append or replacement commits, after the
    /// queued control writes run. A commit reuses an archive answer sent
    /// less than this interval ago instead, until a switch or failed read;
    /// a pruned node is sampled before every commit. It commits no chain
    /// updates while the node's retained block bodies do not reach the
    /// store's recovery floor. `None` skips the check, for sources that
    /// report no storage mode.
    pub retained_history_check_interval: Option<Duration>,
    /// Ends the wait at the tip before the poll interval passes when the
    /// node announces a new tip. The announcement only starts the next tip
    /// observation. `None` waits for the poll interval alone.
    pub source_tip_wake: Option<SourceTipWake>,
}

impl CanonicalFollowConfig {
    pub(crate) fn target_height_reached(&self, visible_height: BlockHeight) -> bool {
        self.target_height
            .is_some_and(|target| visible_height >= target)
    }
}

/// Default for [`CanonicalFollowConfig::max_replacement_bytes`]: 2 GiB, room
/// for a full reorg window of blocks well above the Mainnet average size.
pub const DEFAULT_MAX_REPLACEMENT_BYTES: NonZeroU64 =
    match NonZeroU64::new(2 * 1_024 * 1_024 * 1_024) {
        Some(bytes) => bytes,
        None => NonZeroU64::MIN,
    };

/// Source and operational state bound to one canonical follower lane.
pub struct CanonicalFollower<'a, Source> {
    source: &'a Source,
    network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    config: CanonicalFollowConfig,
    event_retention_step_budget: CanonicalEventRetentionStepBudget,
    upgrade_schedules: UpgradeSchedules,
    readiness: &'a ComposedReadiness,
    cancel: &'a CancellationToken,
}

impl<'a, Source> CanonicalFollower<'a, Source>
where
    Source: NodeSource,
{
    /// Binds one source and admitted activation table to a follower lane.
    #[must_use]
    pub fn new(
        source: &'a Source,
        network_upgrade_activations: Arc<NetworkUpgradeActivations>,
        config: CanonicalFollowConfig,
        readiness: &'a ComposedReadiness,
        cancel: &'a CancellationToken,
    ) -> Self {
        Self {
            source,
            upgrade_schedules: UpgradeSchedules::new(Arc::clone(&network_upgrade_activations)),
            network_upgrade_activations,
            config,
            event_retention_step_budget: CanonicalEventRetentionStepBudget::default(),
            readiness,
            cancel,
        }
    }

    /// Overrides the per-step canonical event retention work budget.
    #[must_use]
    pub const fn with_event_retention_step_budget(
        mut self,
        budget: CanonicalEventRetentionStepBudget,
    ) -> Self {
        self.event_retention_step_budget = budget;
        self
    }

    async fn recover_source_failure(
        &self,
        source_error: SourceError,
        source_outage: &mut Option<SourceOutage>,
        visible_height: BlockHeight,
    ) -> Result<SourceRecovery, CanonicalFollowError> {
        let ingest_error = IngestError::from(source_error);
        let SourceRecoveryDecision::Recover {
            failure_class,
            last_reason,
            backoff,
        } = decide_recovery(&ingest_error, default_recovery_backoff())
        else {
            return Err(CanonicalFollowError::SourceRecoveryRejected);
        };
        if source_outage
            .as_ref()
            .is_none_or(|outage| outage.failure_class != failure_class)
        {
            tracing::warn!(
                target: "zinder::ingest",
                event = "canonical_source_recovery",
                failure_class = failure_class.label(),
                reason = %last_reason,
                visible_height = visible_height.value(),
                backoff_ms = u64::try_from(backoff.as_millis()).unwrap_or(u64::MAX),
                "canonical follower kept its fence and will observe the node again"
            );
        }
        let outage = SourceOutage::record(source_outage.take(), failure_class, last_reason);
        let detail = outage.detail.clone();
        let consecutive_same_class = outage.consecutive_same_class;
        *source_outage = Some(outage);
        self.readiness
            .publish_admission(ReadinessState::node_unavailable_with_detail(
                detail,
                Some(visible_height.value()),
            ));
        metrics::counter!(
            "zinder_ingest_canonical_source_recoveries_total",
            "failure_class" => failure_class.label()
        )
        .increment(1);
        if let Some(node_failover) = self.config.node_failover.as_ref() {
            let switch = tokio::select! {
                () = self.cancel.cancelled() => return Ok(SourceRecovery::Cancelled),
                switch = node_failover.switch_after_failures(failure_class, consecutive_same_class) => switch,
            };
            if let Some(switch) = switch {
                return Ok(SourceRecovery::Switched(switch));
            }
        }
        Ok(tokio::select! {
            () = self.cancel.cancelled() => SourceRecovery::Cancelled,
            () = tokio::time::sleep(backoff) => SourceRecovery::Retry,
        })
    }

    /// Prepares the follower to read from the endpoint a switch made active,
    /// and returns the tip confirmation that holds there.
    ///
    /// The mempool gate no longer admits a certification made from the
    /// previous endpoint, so ingest readiness is withdrawn until the owner
    /// certifies a generation from the new endpoint.
    fn after_endpoint_switch(
        &self,
        switch: &NodeEndpointSwitch,
        canonical_tip: BlockId,
    ) -> TipConfirmation {
        if let Some(mempool_ready_gate) = self.config.mempool_ready_gate.as_ref() {
            update_follow_wait(
                self.readiness,
                canonical_tip,
                None,
                Some(mempool_ready_gate),
            );
        }
        tip_confirmation_after_switch(switch)
    }

    /// Waits `interval` while the writer holds, on a retained-history
    /// shortfall or an undecodable upgrade, applying control commands,
    /// mempool and maintenance writes included, as they arrive. Returns
    /// `true` on cancellation.
    async fn wait_while_holding(
        &self,
        store: &mut RocksDbCanonicalStore,
        control: &mut ControlInbox,
        status_context: WriterStatusContext,
        interval: Duration,
    ) -> bool {
        let recheck = tokio::time::sleep(interval);
        tokio::pin!(recheck);
        loop {
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return true,
                () = &mut recheck => return false,
                command = control.next_command() => {
                    // A yield asks for canonical work, which a hold has none
                    // of, so the wait continues.
                    let _scheduling =
                        apply_following_canonical_control_command(store, command, status_context);
                }
            }
        }
    }

    async fn wait_at_tip(
        &self,
        store: &mut RocksDbCanonicalStore,
        control: &mut ControlInbox,
        mempool_hydration_changes: &mut Option<MempoolReadyGate>,
        state: AtTipState,
    ) -> AtTipWaitOutcome {
        let poll_due = tokio::time::Instant::now() + self.config.poll_interval;
        let poll_sleep = tokio::time::sleep_until(
            state
                .retained_history_due
                .map_or(poll_due, |due| due.min(poll_due)),
        );
        tokio::pin!(poll_sleep);
        loop {
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return AtTipWaitOutcome::Cancelled,
                () = &mut poll_sleep => return AtTipWaitOutcome::PollDue,
                () = source_tip_announced(self.config.source_tip_wake.as_ref()) => {
                    return AtTipWaitOutcome::PollDue;
                }
                hydration_changed = wait_for_mempool_hydration_change(mempool_hydration_changes) => {
                    apply_mempool_hydration_change(
                        hydration_changed,
                        mempool_hydration_changes,
                        self.readiness,
                        store.event_fence().visible_tip(),
                        Some(state.observed_tip),
                    );
                }
                command = control.next_command() => {
                    if apply_following_canonical_control_command(
                        store,
                        command,
                        state.status_context,
                    ) == CanonicalControlScheduling::YieldToCanonical
                    {
                        return AtTipWaitOutcome::YieldedToCanonical;
                    }
                }
            }
        }
    }

    fn set_follow_readiness(&self, canonical_tip: BlockId, observed_tip: Option<BlockId>) {
        let state = follow_readiness(
            canonical_tip,
            observed_tip,
            self.config.lag_threshold_blocks,
            self.config.mempool_ready_gate.as_ref(),
        );
        publish_follow_readiness(self.readiness, state);
    }

    fn commit_append(
        &self,
        store: RocksDbCanonicalStore,
        append: CanonicalLiveAppend,
        (observed_tip, tip_polled_at): (BlockId, Instant),
    ) -> Result<RocksDbCanonicalStore, CanonicalFollowError> {
        let commit_started = std::time::Instant::now();
        let (store, fence) =
            store.commit_live_append(append, self.network_upgrade_activations.as_ref())?;
        ChainTipVisibilityStage::WriterCommit.record(tip_polled_at.elapsed());
        metrics::counter!("zinder_ingest_canonical_live_appends_total").increment(1);
        metrics::histogram!("zinder_ingest_canonical_live_commit_seconds")
            .record(commit_started.elapsed().as_secs_f64());
        record_fence_metrics(&store, observed_tip);
        self.set_follow_readiness(fence.visible_tip(), Some(observed_tip));
        tracing::info!(
            target: "zinder::ingest",
            event = "canonical_live_append_committed",
            chain_epoch = fence.chain_epoch_id().value(),
            chain_event_sequence = fence.chain_event_sequence(),
            visible_tip_height = fence.visible_tip().height.value(),
            visible_tip_hash = ?fence.visible_tip().hash,
            sequence_digest = ?fence.sequence_digest().as_bytes(),
            source_tip_height = observed_tip.height.value(),
            historical_prevout_reads = 0_u64,
            cross_block_wallet_reads = 0_u64,
            "committed one authenticated canonical append"
        );
        Ok(store)
    }

    fn commit_replacement(
        &self,
        store: RocksDbCanonicalStore,
        replacement: CanonicalLiveReplacement,
        common_parent: BlockId,
        (observed_tip, tip_polled_at): (BlockId, Instant),
    ) -> Result<RocksDbCanonicalStore, CanonicalFollowError> {
        let commit_started = std::time::Instant::now();
        let previous_tip = store.event_fence().visible_tip();
        let (store, fence) = store
            .commit_live_replacement(replacement, self.network_upgrade_activations.as_ref())?;
        ChainTipVisibilityStage::WriterCommit.record(tip_polled_at.elapsed());
        metrics::counter!("zinder_ingest_canonical_live_replacements_total").increment(1);
        metrics::histogram!("zinder_ingest_canonical_live_replacement_commit_seconds")
            .record(commit_started.elapsed().as_secs_f64());
        record_fence_metrics(&store, observed_tip);
        self.set_follow_readiness(fence.visible_tip(), Some(observed_tip));
        tracing::info!(
            target: "zinder::ingest",
            event = "canonical_live_replacement_committed",
            common_parent_height = common_parent.height.value(),
            common_parent_hash = ?common_parent.hash,
            chain_epoch = fence.chain_epoch_id().value(),
            chain_event_sequence = fence.chain_event_sequence(),
            previous_tip_height = previous_tip.height.value(),
            previous_tip_hash = ?previous_tip.hash,
            visible_tip_height = fence.visible_tip().height.value(),
            visible_tip_hash = ?fence.visible_tip().hash,
            sequence_digest = ?fence.sequence_digest().as_bytes(),
            source_tip_height = observed_tip.height.value(),
            historical_prevout_reads = 0_u64,
            cross_block_wallet_reads = 0_u64,
            "committed one authenticated canonical suffix replacement"
        );
        Ok(store)
    }
}

/// What the follower does after recovering from a source failure.
enum SourceRecovery {
    /// Shutdown was requested during the backoff.
    Cancelled,
    /// Observe the same endpoint again.
    Retry,
    /// The node failover switched endpoints; observe the new one now.
    Switched(NodeEndpointSwitch),
}

struct FollowStatus {
    /// Whether the node's best chain holds the visible tip. A preparation
    /// that control reads are served beside withdraws it through a shared
    /// reference, so those reads see the change before the preparation ends.
    tip_confirmed: AtomicBool,
    upgrade_park: UpgradePark,
    upstream_tip_regressed:
        parking_lot::Mutex<Option<zinder_proto::v1::ops::UpstreamTipRegressedDetail>>,
}

impl FollowStatus {
    fn context(&self) -> WriterStatusContext {
        WriterStatusContext {
            tip_confirmation: self.tip_confirmation(),
            upgrade_hold: self.upgrade_park.holding().map(UndecodableUpgrade::detail),
            upstream_tip_regressed: *self.upstream_tip_regressed.lock(),
        }
    }

    fn tip_confirmation(&self) -> TipConfirmation {
        if self.tip_confirmed.load(Ordering::Relaxed) {
            TipConfirmation::Confirmed
        } else {
            TipConfirmation::Unconfirmed
        }
    }

    fn set_tip_confirmation(&self, confirmation: TipConfirmation) {
        self.tip_confirmed.store(
            confirmation == TipConfirmation::Confirmed,
            Ordering::Relaxed,
        );
    }

    /// Records that the node abandoned the visible tip, before the
    /// replacement that follows its branch is prepared.
    fn withdraw_tip(&self) {
        self.set_tip_confirmation(TipConfirmation::Unconfirmed);
    }

    fn record_tip_regression(
        &self,
        detail: zinder_proto::v1::ops::UpstreamTipRegressedDetail,
    ) -> Option<zinder_proto::v1::ops::UpstreamTipRegressedDetail> {
        self.withdraw_tip();
        self.upstream_tip_regressed.lock().replace(detail)
    }

    fn clear_tip_regression(
        &self,
        mempool_ready_gate: Option<&MempoolReadyGate>,
        visible_tip_height: BlockHeight,
    ) {
        let previous = self.upstream_tip_regressed.lock().take();
        if let Some(previous) = previous {
            tracing::info!(
                target: "zinder::ingest",
                event = "canonical_upstream_tip_regression_cleared",
                previous_local_tip_height = previous.local_tip_height,
                previous_observed_tip_height = previous.observed_tip_height,
                visible_tip_height = visible_tip_height.value(),
                "upstream node confirmed or replaced the stored tip; cleared upstream_tip_regressed"
            );
        }
        if let Some(gate) = mempool_ready_gate {
            gate.set_upstream_tip_regressed(None);
        }
    }
}

#[derive(Clone, Copy)]
struct AtTipState {
    observed_tip: BlockId,
    status_context: WriterStatusContext,
    /// When the node's retained history is next due for a check, which
    /// ends the wait early when it comes before the next tip poll.
    retained_history_due: Option<tokio::time::Instant>,
}

enum AtTipWaitOutcome {
    PollDue,
    YieldedToCanonical,
    Cancelled,
}

/// Tip confirmation after a switch to `switch`'s target.
///
/// The final switch check found the visible tip block on a non-diverged
/// target, which is the evidence an append gives, so readers keep serving
/// while the new endpoint's first iteration is still pending. A diverged
/// target does not hold the visible tip until its replacement commits.
fn tip_confirmation_after_switch(switch: &NodeEndpointSwitch) -> TipConfirmation {
    if switch.diverged_above_settlement {
        TipConfirmation::Unconfirmed
    } else {
        TipConfirmation::Confirmed
    }
}

/// Exact bounded-discovery evidence for a fork beyond authenticated settlement.
#[derive(Debug, Error)]
#[error(
    "source fork exceeds the canonical replacement window: local tip {local_tip:?}, source tip {source_tip:?}, settled tip {settled_tip:?}, required depth {required_depth}, configured window {configured_window_blocks}"
)]
pub struct CanonicalReorgWindowExceeded {
    /// Authenticated local visible tip.
    pub local_tip: BlockId,
    /// Latest atomic source observation.
    pub source_tip: BlockId,
    /// Authenticated settlement boundary that source discovery may not cross.
    pub settled_tip: BlockId,
    /// Minimum replacement depth required to continue discovery.
    pub required_depth: u32,
    /// Persisted maximum replacement depth.
    pub configured_window_blocks: u32,
    /// Replaceable depth the window covered: the distance from the settled
    /// tip to the local tip. Below `configured_window_blocks` while a raised
    /// window is still growing toward it.
    pub covered_depth_blocks: u32,
}

impl CanonicalReorgWindowExceeded {
    /// Returns the terminal readiness state of a writer parked by this
    /// evidence.
    #[must_use]
    pub fn parked_readiness(&self) -> ReadinessState {
        ReadinessState {
            current_height: Some(self.local_tip.height.value()),
            ..ReadinessState::not_ready(self.detail().into())
        }
        .with_phase(IngestPhase::FollowingTip)
    }

    pub(crate) fn halt(&self) -> ParkedWriterHalt {
        ParkedWriterHalt::new(self.detail())
    }

    fn detail(&self) -> ReorgWindowExceededDetail {
        ReorgWindowExceededDetail {
            depth: u64::from(self.required_depth),
            configured: u64::from(self.configured_window_blocks),
            covered: Some(u64::from(self.covered_depth_blocks)),
        }
    }
}

/// Part of a source checkpoint that differs from the locally derived one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CheckpointComponent {
    /// Block height and hash.
    BlockIdentity,
    /// Block time.
    BlockTime,
    /// Sapling, Orchard, and Ironwood commitment-tree frontiers.
    CommitmentTreeFrontiers,
}

impl fmt::Display for CheckpointComponent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BlockIdentity => formatter.write_str("block identity"),
            Self::BlockTime => formatter.write_str("block time"),
            Self::CommitmentTreeFrontiers => formatter.write_str("commitment-tree frontiers"),
        }
    }
}

/// Failure while following the clean canonical store.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CanonicalFollowError {
    /// The upstream source request failed before a canonical write began.
    #[error(transparent)]
    Source(#[from] SourceError),
    /// The shared recovery classifier rejected a source-shaped failure.
    #[error("source-shaped canonical follower failure was classified as fatal")]
    SourceRecoveryRejected,
    /// Block-local canonical preparation or positioning rejected the source payload.
    #[error("canonical block preparation failed at height {}", height.value())]
    BlockConstruction {
        /// Height of the rejected block.
        height: BlockHeight,
        /// Exact preparation failure.
        #[source]
        source: CanonicalBlockConstructionError,
    },
    /// Shared canonical preparation rejected the compact block artifacts.
    #[error(transparent)]
    CanonicalPreparation(#[from] CanonicalConstructionError),
    /// Commitment-tree preparation rejected the next source block.
    #[error("canonical live commitment-tree state failed at height {height:?}")]
    CommitmentTreeState {
        /// Height being applied.
        height: BlockHeight,
        /// Exact accumulator failure.
        #[source]
        source: CommitmentTreeAccumulatorError,
    },
    /// The source checkpoint did not authenticate the locally derived next frontier.
    #[error(
        "source checkpoint differs from the locally derived live checkpoint at {height:?} in its {component}"
    )]
    SourceCheckpointMismatch {
        /// Height whose tree state diverged.
        height: BlockHeight,
        /// First checkpoint part that differed.
        component: CheckpointComponent,
    },
    /// The node still holds a block, but on two reads its root for a subtree
    /// the block completed differs from the root derived from the block's own
    /// note commitments.
    #[error(
        "source {protocol:?} subtree {} root differs from the root derived from block {height:?}",
        .subtree_index.value()
    )]
    SourceSubtreeRootMismatch {
        /// Height of the block that completed the subtree.
        height: BlockHeight,
        /// Shielded pool of the subtree.
        protocol: ShieldedProtocol,
        /// First subtree whose root, index, or completing height differed.
        subtree_index: SubtreeRootIndex,
    },
    /// Size-only compact metadata diverged from the typed frontier accumulator.
    #[error(
        "live block {height:?} commitment-tree positions diverged: positioned={positioned:?}, accumulated={accumulated:?}"
    )]
    CommitmentTreePositionMismatch {
        /// Block whose independent position calculations diverged.
        height: BlockHeight,
        /// Position stamped into the compact block.
        positioned: ChainTipMetadata,
        /// Position derived from typed frontiers.
        accumulated: ChainTipMetadata,
    },
    /// A completed-subtree position regressed between adjacent blocks.
    #[error("{protocol:?} completed-subtree count regressed from {previous_count} to {next_count}")]
    SubtreePositionRegression {
        /// Shielded pool whose completed-subtree count regressed.
        protocol: ShieldedProtocol,
        /// Completed subtrees at the authenticated predecessor.
        previous_count: u32,
        /// Completed subtrees after the next block.
        next_count: u32,
    },
    /// The source no longer extends the authenticated local fence.
    #[error(
        "append-only following requires reorg handling: local tip {local_tip:?}, source tip {source_tip:?}"
    )]
    ReorgRequired {
        /// Authenticated local visible tip.
        local_tip: BlockId,
        /// Latest atomic source observation.
        source_tip: BlockId,
    },
    /// The source fork has no common parent above the authenticated settlement boundary.
    #[error(transparent)]
    ReorgWindowExceeded(Box<CanonicalReorgWindowExceeded>),
    /// One replacement exceeded its memory budget before commit.
    ///
    /// The budget covers the source blocks fork discovery fetched and has not
    /// yet prepared, plus the prepared blocks, so it fails during discovery
    /// when the fetched blocks alone exceed it.
    #[error(
        "a {replacement_depth}-block replacement exceeded ingest.follow.max_replacement_bytes ({max_replacement_bytes} bytes) holding {held_bytes} bytes after preparing {prepared_blocks} blocks; raise it to follow this reorg"
    )]
    ReplacementBytesExceeded {
        /// Blocks the replacement replaces or appends. During fork discovery
        /// it is the number of blocks discovered so far, a lower bound.
        replacement_depth: u32,
        /// Blocks prepared before the budget ran out; zero during discovery.
        prepared_blocks: u32,
        /// Estimated bytes held when the budget ran out: fetched source blocks
        /// not yet prepared plus prepared blocks, including the refused one.
        held_bytes: u64,
        /// Configured budget.
        max_replacement_bytes: u64,
    },
    /// The retained canonical row needed to advance settlement is absent.
    #[error("canonical settled-tip header is absent at height {height:?}")]
    SettlementHeaderAbsent {
        /// Minimum settled height required by the admitted reorg window.
        height: BlockHeight,
    },
    /// A blocking preparation task stopped without returning its result.
    #[error("canonical live block preparation task stopped: {reason}")]
    PreparationTaskStopped {
        /// Tokio task failure.
        reason: String,
    },
    /// Runtime shutdown cancelled read-only preparation before mutation.
    #[error("canonical follower cancelled before commit")]
    Cancelled,
    /// The consuming atomic store transition failed or could not be verified.
    #[error(transparent)]
    Store(#[from] CanonicalStoreError),
    /// PostgreSQL canonical storage or fence transition failed.
    #[error(transparent)]
    PostgresStore(#[from] zinder_postgres::PostgresStoreError),
}

/// Follows atomic Zebra tip observations through canonical appends.
///
/// Source failures happen before the consuming store commit and are retried
/// with the admitted writer handle. Any store error terminates the writer lane;
/// the caller must reopen through normal READY admission to determine the
/// durable outcome.
pub async fn follow_canonical_tip<Source>(
    store: RocksDbCanonicalStore,
    follower: CanonicalFollower<'_, Source>,
) -> Result<RocksDbCanonicalStore, CanonicalFollowError>
where
    Source: NodeSource,
{
    follow_canonical_tip_controlled(store, follower, None).await
}

/// Follows while servicing bounded commands against the same primary handle.
///
/// The receiver is owned by this loop, not by a storage adapter. While the
/// follower waits on the node, it answers read-only commands at once and
/// applies writes in arrival order when the wait ends. `AtTip` waits yield
/// immediately to canonical work on `YieldToCanonical`
/// maintenance commands while preserving the poll delay across reads,
/// non-yielding commands, and mempool hydration changes.
pub async fn follow_canonical_tip_with_control<Source>(
    store: RocksDbCanonicalStore,
    follower: CanonicalFollower<'_, Source>,
    control_commands: mpsc::Receiver<CanonicalControlCommand>,
) -> Result<RocksDbCanonicalStore, CanonicalFollowError>
where
    Source: NodeSource,
{
    follow_canonical_tip_controlled(store, follower, Some(control_commands)).await
}

#[expect(
    clippy::too_many_lines,
    reason = "the writer loop keeps source recovery, typed readiness, command servicing, and consuming append/replacement dispatch in one ownership scope"
)]
async fn follow_canonical_tip_controlled<Source>(
    mut store: RocksDbCanonicalStore,
    follower: CanonicalFollower<'_, Source>,
    control_commands: Option<mpsc::Receiver<CanonicalControlCommand>>,
) -> Result<RocksDbCanonicalStore, CanonicalFollowError>
where
    Source: NodeSource,
{
    register_prohibited_read_metrics();
    follower
        .readiness
        .update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    let mut source_outage: Option<SourceOutage> = None;
    let mut observed_fence_tip = None;
    let mut next_event_retention_check = tokio::time::Instant::now();
    let mut mempool_hydration_changes = follower.config.mempool_ready_gate.clone();
    let mut control = ControlInbox::new(control_commands);
    // The opened store's visible tip may sit on a branch the node abandoned
    // while this writer was down. Readers learn that it is confirmed only
    // from a source observation, never from the persisted fence itself.
    let mut status = FollowStatus {
        tip_confirmed: AtomicBool::new(false),
        upgrade_park: UpgradePark::default(),
        upstream_tip_regressed: parking_lot::Mutex::new(None),
    };
    let mut skip_top_control_drain = false;
    let mut retained_history = follower
        .config
        .retained_history_check_interval
        .map(RetainedHistoryCheck::due_now);

    // Recovers from a failed source read, wherever in the iteration it
    // happened, with one classification, backoff, outage count, and
    // failover, then starts the next iteration.
    macro_rules! recover_from_source_failure {
        ($source_error:expr) => {{
            // A failed read can be a body the node pruned since its last
            // check, so the next iteration checks its history first.
            if let Some(check) = retained_history.as_mut() {
                check.require_now();
            }
            control.drain(&mut store, status.context(), follower.cancel);
            if follower.cancel.is_cancelled() {
                return Ok(store);
            }
            let recovery = follower.recover_source_failure(
                $source_error,
                &mut source_outage,
                store.event_fence().visible_tip().height,
            );
            match control
                .serve_reads_until(&store, || status.context(), recovery)
                .await?
            {
                SourceRecovery::Cancelled => return Ok(store),
                SourceRecovery::Retry => {}
                SourceRecovery::Switched(switch) => {
                    // Failures on the new endpoint start a new outage.
                    source_outage = None;
                    let visible_tip = store.event_fence().visible_tip();
                    let confirmation = follower.after_endpoint_switch(&switch, visible_tip);
                    status.set_tip_confirmation(confirmation);
                    if confirmation == TipConfirmation::Confirmed {
                        status.clear_tip_regression(
                            follower.config.mempool_ready_gate.as_ref(),
                            visible_tip.height,
                        );
                    }
                    if let Some(check) = retained_history.as_mut() {
                        check.require_now();
                    }
                }
            }
            continue;
        }};
    }

    loop {
        if follower.cancel.is_cancelled() {
            return Ok(store);
        }
        if !std::mem::take(&mut skip_top_control_drain) {
            control.drain(&mut store, status.context(), follower.cancel);
            if follower.cancel.is_cancelled() {
                return Ok(store);
            }
        }
        if let Some(node_failover) = follower.config.node_failover.as_ref() {
            observe_fence_for_failover(node_failover, &store, &mut observed_fence_tip)?;
            let switch = control
                .serve_reads_until(&store, || status.context(), async {
                    tokio::select! {
                        () = follower.cancel.cancelled() => None,
                        switch = node_failover.switch_after_unready() => switch,
                    }
                })
                .await;
            if follower.cancel.is_cancelled() {
                return Ok(store);
            }
            if let Some(switch) = switch {
                source_outage = None;
                let visible_tip = store.event_fence().visible_tip();
                let confirmation = follower.after_endpoint_switch(&switch, visible_tip);
                status.set_tip_confirmation(confirmation);
                if confirmation == TipConfirmation::Confirmed {
                    status.clear_tip_regression(
                        follower.config.mempool_ready_gate.as_ref(),
                        visible_tip.height,
                    );
                }
                if let Some(check) = retained_history.as_mut() {
                    check.require_now();
                }
                continue;
            }
        }
        maybe_advance_canonical_event_retention(
            &store,
            &follower.config,
            follower.event_retention_step_budget,
            &mut next_event_retention_check,
        )?;
        if follower
            .config
            .target_height_reached(store.event_fence().visible_tip().height)
        {
            let visible_tip = store.event_fence().visible_tip();
            follower.set_follow_readiness(visible_tip, None);
            record_fence_metrics(&store, visible_tip);
            return Ok(store);
        }

        let retained_history_gate = retained_history
            .as_ref()
            .map_or(RetainedHistoryGate::NotDue, RetainedHistoryCheck::gate);
        let Some(prepared) = control
            .serve_reads_until(
                &store,
                || status.context(),
                Box::pin(await_follow_preparation_or_mempool_change(
                    prepare_follow_iteration(&store, &follower, retained_history_gate, &status),
                    &mut mempool_hydration_changes,
                    follower.readiness,
                    store.event_fence().visible_tip(),
                )),
            )
            .await
        else {
            // Source preparation is read-only, so dropping it on a mempool
            // lifecycle transition preserves the admitted canonical fence.
            // Restarting the loop requires a fresh source-tip observation
            // before either subsystem can publish Ready again.
            continue;
        };
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(CanonicalFollowError::Source(source_error)) => {
                recover_from_source_failure!(source_error);
            }
            Err(CanonicalFollowError::ReorgWindowExceeded(evidence)) => {
                status.clear_tip_regression(
                    follower.config.mempool_ready_gate.as_ref(),
                    store.event_fence().visible_tip().height,
                );
                follower
                    .readiness
                    .park_admission(evidence.parked_readiness());
                if let Some(mempool_ready_gate) = follower.config.mempool_ready_gate.as_ref() {
                    mempool_ready_gate.halt_owner(evidence.halt());
                }
                if control.is_connected() {
                    let halt = evidence
                        .halt()
                        .with_upgrade_hold(status.context().upgrade_hold);
                    serve_parked_writer(&mut store, &mut control, halt, follower.cancel).await;
                }
                return Err(CanonicalFollowError::ReorgWindowExceeded(evidence));
            }
            Err(CanonicalFollowError::Cancelled) => return Ok(store),
            Err(error) => return Err(error),
        };
        let (prepared, due_sample) = prepared;
        if let (Some(check), Some(sample)) = (retained_history.as_mut(), due_sample) {
            check.passed(&sample);
        }
        status.upgrade_park.release_unless_scheduled(
            &follower.upgrade_schedules,
            follower.readiness,
            store.event_fence().visible_tip(),
        );

        // Preparation is read-only. Shutdown at this boundary must preserve
        // the previously admitted canonical fence and displaced archive.
        if follower.cancel.is_cancelled() {
            return Ok(store);
        }
        control.drain(&mut store, status.context(), follower.cancel);
        if follower.cancel.is_cancelled() {
            return Ok(store);
        }

        // A failed upgrade-table read is a failed read of the node, so a
        // commit no longer rests on an archive answer sent before it.
        if let Some(check) = retained_history.as_mut()
            && follower.upgrade_schedules.take_failed_read()
        {
            check.require_now();
        }
        // The last check runs after the drain, so no control write, such as
        // an owner checkpoint, runs between the node's answer and the commit.
        let prepared = match prepared {
            iteration @ (FollowIteration::Append { .. } | FollowIteration::Replacement { .. })
                if retained_history
                    .as_ref()
                    .is_some_and(|check| !check.archive_covers_commit()) =>
            {
                let settled_tip = store.append_anchor()?.settled_tip();
                match control
                    .serve_reads_until(
                        &store,
                        || status.context(),
                        retained_history_sample(&store, &follower, settled_tip),
                    )
                    .await
                {
                    Ok(RetainedHistorySample {
                        shortfall: Some(shortfall),
                        ..
                    }) => FollowIteration::RetainedHistoryShortfall(shortfall),
                    Ok(
                        sample @ RetainedHistorySample {
                            shortfall: None, ..
                        },
                    ) => {
                        if let Some(check) = retained_history.as_mut() {
                            check.passed(&sample);
                        }
                        iteration
                    }
                    Err(CanonicalFollowError::Source(source_error)) => {
                        recover_from_source_failure!(source_error);
                    }
                    Err(CanonicalFollowError::Cancelled) => return Ok(store),
                    Err(error) => return Err(error),
                }
            }
            iteration @ (FollowIteration::RetainedHistoryShortfall(_)
            | FollowIteration::UpgradeNotDecodable { .. }
            | FollowIteration::UpstreamTipRegressed { .. }
            | FollowIteration::AtTip { .. }
            | FollowIteration::Append { .. }
            | FollowIteration::Replacement { .. }) => iteration,
        };
        // An outage ends only once an iteration's reads, the last sample
        // included, all answered, so repeated failures of that sample count
        // toward failover like any other read.
        source_outage = None;
        // Shutdown between the last sample and the commit leaves the store
        // as it was.
        if follower.cancel.is_cancelled() {
            return Ok(store);
        }

        match prepared {
            FollowIteration::RetainedHistoryShortfall(shortfall) => {
                let Some(check) = retained_history.as_mut() else {
                    continue;
                };
                check.hold(shortfall, follower.readiness, &store);
                let interval = check.interval;
                if follower
                    .wait_while_holding(&mut store, &mut control, status.context(), interval)
                    .await
                {
                    return Ok(store);
                }
            }
            FollowIteration::UpgradeNotDecodable {
                upgrade,
                tip_confirmation: confirmation,
                recheck_now,
            } => {
                status.set_tip_confirmation(confirmation);
                if confirmation == TipConfirmation::Confirmed {
                    status.clear_tip_regression(
                        follower.config.mempool_ready_gate.as_ref(),
                        store.event_fence().visible_tip().height,
                    );
                }
                status.upgrade_park.hold(
                    upgrade,
                    follower.readiness,
                    store.event_fence().visible_tip(),
                );
                if !recheck_now
                    && follower
                        .wait_while_holding(
                            &mut store,
                            &mut control,
                            status.context(),
                            DEFAULT_UPGRADE_PARK_RECHECK_INTERVAL,
                        )
                        .await
                {
                    return Ok(store);
                }
            }
            FollowIteration::UpstreamTipRegressed {
                local_tip_height,
                observed_tip_height,
            } => {
                let detail = zinder_proto::v1::ops::UpstreamTipRegressedDetail {
                    local_tip_height: local_tip_height.value(),
                    observed_tip_height: observed_tip_height.value(),
                };
                if status.record_tip_regression(detail) != Some(detail) {
                    tracing::warn!(
                        target: "zinder::ingest",
                        event = "canonical_upstream_tip_regressed",
                        local_tip_height = detail.local_tip_height,
                        observed_tip_height = detail.observed_tip_height,
                        "upstream node tip regressed without a replacement branch; keeping canonical fence and refusing chain-tip traffic"
                    );
                }
                if let Some(gate) = follower.config.mempool_ready_gate.as_ref() {
                    gate.set_upstream_tip_regressed(Some(detail));
                }
                follower.readiness.publish_admission(
                    ReadinessState::upstream_tip_regressed(detail, Some(local_tip_height.value()))
                        .with_phase(IngestPhase::FollowingTip),
                );
                if follower
                    .wait_while_holding(
                        &mut store,
                        &mut control,
                        status.context(),
                        follower.config.poll_interval,
                    )
                    .await
                {
                    return Ok(store);
                }
            }
            FollowIteration::AtTip { observed_tip } => {
                if observed_tip == store.event_fence().visible_tip() {
                    status.set_tip_confirmation(TipConfirmation::Confirmed);
                    status.clear_tip_regression(
                        follower.config.mempool_ready_gate.as_ref(),
                        observed_tip.height,
                    );
                }
                record_fence_metrics(&store, observed_tip);
                follower
                    .set_follow_readiness(store.event_fence().visible_tip(), Some(observed_tip));
                match follower
                    .wait_at_tip(
                        &mut store,
                        &mut control,
                        &mut mempool_hydration_changes,
                        AtTipState {
                            observed_tip,
                            status_context: status.context(),
                            retained_history_due: retained_history
                                .as_ref()
                                .map(|check| check.next_check),
                        },
                    )
                    .await
                {
                    AtTipWaitOutcome::PollDue | AtTipWaitOutcome::YieldedToCanonical => {
                        skip_top_control_drain = true;
                    }
                    AtTipWaitOutcome::Cancelled => return Ok(store),
                }
            }
            FollowIteration::Append {
                append,
                observed_tip,
                tip_polled_at,
            } => {
                // The appended block's parent was the visible tip, so the
                // committed store extends the node's branch.
                store = follower.commit_append(store, *append, (observed_tip, tip_polled_at))?;
                status.set_tip_confirmation(TipConfirmation::Confirmed);
                status.clear_tip_regression(
                    follower.config.mempool_ready_gate.as_ref(),
                    store.event_fence().visible_tip().height,
                );
                status
                    .upgrade_park
                    .release_after_commit(follower.readiness, store.event_fence().visible_tip());
            }
            FollowIteration::Replacement {
                replacement,
                common_parent,
                observed_tip,
                tip_polled_at,
            } => {
                store = follower.commit_replacement(
                    store,
                    *replacement,
                    common_parent,
                    (observed_tip, tip_polled_at),
                )?;
                status.set_tip_confirmation(TipConfirmation::Confirmed);
                status.clear_tip_regression(
                    follower.config.mempool_ready_gate.as_ref(),
                    store.event_fence().visible_tip().height,
                );
                status
                    .upgrade_park
                    .release_after_commit(follower.readiness, store.event_fence().visible_tip());
            }
        }
    }
}

fn maybe_advance_canonical_event_retention(
    store: &RocksDbCanonicalStore,
    config: &CanonicalFollowConfig,
    step_budget: CanonicalEventRetentionStepBudget,
    next_event_retention_check: &mut tokio::time::Instant,
) -> Result<(), CanonicalFollowError> {
    let Some(window) = config.event_retention_window else {
        return Ok(());
    };
    let now_instant = tokio::time::Instant::now();
    if now_instant < *next_event_retention_check {
        return Ok(());
    }
    let now = UnixTimestampMillis::now();
    let window_millis = u64::try_from(window.as_millis()).unwrap_or(u64::MAX);
    let cutoff = UnixTimestampMillis::new(now.value().saturating_sub(window_millis));
    let outcome = store.advance_canonical_event_retention(cutoff, now, step_budget)?;
    tracing::debug!(
        target: "zinder::ingest",
        event = "canonical_event_retention_step",
        inspected_event_count = outcome.inspected_event_count,
        pruned_event_count = outcome.report.pruned_event_count,
        oldest_retained_sequence = outcome.report.oldest_retained_sequence,
        current_event_sequence = outcome.report.current_event_sequence,
        lease_protected_sequence = outcome
            .report
            .lease_protected_anchor
            .map(|anchor| anchor.event_cursor().event_sequence()),
        stop = outcome.stop.label(),
        "completed bounded canonical event retention pass"
    );
    *next_event_retention_check = if outcome.has_immediate_work() {
        now_instant
    } else {
        tokio::time::Instant::now()
            .checked_add(config.event_retention_check_interval)
            .unwrap_or_else(tokio::time::Instant::now)
    };
    Ok(())
}

/// The follower's end of the control channel.
///
/// While the follower waits on the node, it answers reads at once and holds
/// writes here. Held writes apply in arrival order, ahead of the commands
/// still in the channel, once the follower holds the store exclusively again.
struct ControlInbox {
    receiver: Option<mpsc::Receiver<CanonicalControlCommand>>,
    held_writes: VecDeque<CanonicalControlCommand>,
}

impl ControlInbox {
    const fn new(receiver: Option<mpsc::Receiver<CanonicalControlCommand>>) -> Self {
        Self {
            receiver,
            held_writes: VecDeque::new(),
        }
    }

    const fn is_connected(&self) -> bool {
        self.receiver.is_some()
    }

    /// Applies up to one bounded batch of held writes and queued channel
    /// commands, returning early on cancellation or when a mempool retention
    /// step yields to canonical work.
    fn drain(
        &mut self,
        store: &mut RocksDbCanonicalStore,
        status_context: WriterStatusContext,
        cancel: &CancellationToken,
    ) {
        let max_commands = self
            .held_writes
            .len()
            .saturating_add(CANONICAL_CONTROL_COMMAND_CAPACITY);
        for _ in 0..max_commands {
            if cancel.is_cancelled() {
                return;
            }
            let Some(command) = self.held_writes.pop_front().or_else(|| {
                self.receiver
                    .as_mut()
                    .and_then(|receiver| receiver.try_recv().ok())
            }) else {
                return;
            };
            if apply_following_canonical_control_command(store, command, status_context)
                == CanonicalControlScheduling::YieldToCanonical
            {
                return;
            }
        }
    }

    /// Receives the next command, a held write first. Never completes once
    /// the channel has closed and no write is held.
    async fn next_command(&mut self) -> CanonicalControlCommand {
        if let Some(command) = self.held_writes.pop_front() {
            return command;
        }
        while let Some(receiver) = self.receiver.as_mut() {
            if let Some(command) = receiver.recv().await {
                return command;
            }
            self.receiver = None;
        }
        std::future::pending().await
    }

    /// Drives `pending` to completion while it answers control reads from
    /// `store` and holds writes for [`Self::drain`].
    ///
    /// It stops receiving while it holds a channel's worth of writes, so the
    /// channel bound pushes back on further commands as it does while the
    /// follower is busy.
    async fn serve_reads_until<T>(
        &mut self,
        store: &RocksDbCanonicalStore,
        status_context: impl Fn() -> WriterStatusContext,
        pending: impl Future<Output = T>,
    ) -> T {
        let mut pending = std::pin::pin!(pending);
        loop {
            if self.held_writes.len() >= CANONICAL_CONTROL_COMMAND_CAPACITY {
                return pending.await;
            }
            let Some(receiver) = self.receiver.as_mut() else {
                return pending.await;
            };
            tokio::select! {
                biased;
                outcome = &mut pending => return outcome,
                command = receiver.recv() => match command {
                    Some(command) => {
                        if let CanonicalControlRead::Write(write) =
                            answer_canonical_control_read(store, command, status_context())
                        {
                            self.held_writes.push_back(write);
                        }
                    }
                    None => self.receiver = None,
                },
            }
        }
    }
}

/// Publishes the writer's fence to the node failover when its visible tip
/// moved, so standby evaluation compares candidates with the current tip.
fn observe_fence_for_failover(
    node_failover: &NodeFailover,
    store: &RocksDbCanonicalStore,
    observed_fence_tip: &mut Option<BlockId>,
) -> Result<(), CanonicalFollowError> {
    let visible_tip = store.event_fence().visible_tip();
    if *observed_fence_tip == Some(visible_tip) {
        return Ok(());
    }
    let anchor = store.append_anchor()?;
    node_failover.observe_fence(
        visible_tip,
        anchor.settled_tip(),
        store_recovery_floor(store, anchor.settled_tip()),
    );
    *observed_fence_tip = Some(visible_tip);
    Ok(())
}

/// Lowest height a node must retain for the writer to follow `store`, from
/// its settled tip, its effective reorg window, and its first retained
/// height.
fn store_recovery_floor(store: &RocksDbCanonicalStore, settled_tip: BlockId) -> BlockHeight {
    crate::required_recovery_floor(
        settled_tip.height,
        store.reorg_policy().reorg_window_blocks(),
        store.history_bounds().first_available_height(),
    )
}

/// Continuous retained-history admission of the node the follower reads
/// from.
///
/// A node can prune past the store's recovery floor after it was admitted,
/// so the follower checks it again on a cadence, after every switch, and
/// before every commit of a pruned node, and commits no chain updates while
/// a shortfall holds. The hold is not terminal: a
/// later check that finds the floor covered, for example after the operator
/// replaces the node, resumes following.
struct RetainedHistoryCheck {
    interval: Duration,
    next_check: tokio::time::Instant,
    holding: Option<RetainedHistoryShortfall>,
    /// When the last passing sample that found an archive node was sent,
    /// until a switch, a failed read, or a hold clears it.
    archive_sampled_at: Option<tokio::time::Instant>,
}

impl RetainedHistoryCheck {
    fn due_now(interval: Duration) -> Self {
        Self {
            interval,
            next_check: tokio::time::Instant::now(),
            holding: None,
            archive_sampled_at: None,
        }
    }

    fn gate(&self) -> RetainedHistoryGate {
        if tokio::time::Instant::now() >= self.next_check {
            RetainedHistoryGate::Due
        } else {
            RetainedHistoryGate::NotDue
        }
    }

    fn require_now(&mut self) {
        self.next_check = tokio::time::Instant::now();
        self.archive_sampled_at = None;
    }

    /// Whether a commit may rest on the last sample instead of a new one.
    ///
    /// Only an archive answer sent less than one interval ago qualifies. A
    /// node's archive or pruned storage is fixed while it runs, so it can
    /// only start pruning after a restart, which the follower sees as failed
    /// reads, and those clear the answer. A pruned node's horizon moves as it
    /// prunes, so each of its commits samples again.
    fn archive_covers_commit(&self) -> bool {
        self.holding.is_none()
            && self
                .archive_sampled_at
                .is_some_and(|sampled_at| tokio::time::Instant::now() < sampled_at + self.interval)
    }

    /// Records a sample that found the floor covered; the next due check
    /// comes one interval after the sample was sent.
    fn passed(&mut self, sample: &RetainedHistorySample) {
        let sampled_at = sample.sampled_at;
        self.archive_sampled_at = sample.archive.then_some(sampled_at);
        if let Some(shortfall) = self.holding.take() {
            tracing::info!(
                target: "zinder::ingest",
                event = "node_retained_history_covered",
                previous_reason = shortfall.label(),
                "the node's retained block bodies reach the store's recovery floor again; following resumes"
            );
        }
        self.next_check = sampled_at + self.interval;
    }

    /// Holds the writer on `shortfall` and publishes it as the writer's
    /// readiness. The next check runs as soon as the follower's wait of one
    /// interval ends.
    fn hold(
        &mut self,
        shortfall: RetainedHistoryShortfall,
        readiness: &ComposedReadiness,
        store: &RocksDbCanonicalStore,
    ) {
        let visible_tip = store.event_fence().visible_tip();
        readiness.publish_admission(
            ReadinessState {
                current_height: Some(visible_tip.height.value()),
                ..shortfall.readiness_state()
            }
            .with_phase(IngestPhase::FollowingTip),
        );
        if self.holding != Some(shortfall) {
            metrics::counter!(
                "zinder_ingest_node_retained_history_holds_total",
                "reason" => shortfall.label()
            )
            .increment(1);
            tracing::error!(
                target: "zinder::ingest",
                event = "node_retained_history_insufficient",
                reason = shortfall.label(),
                earliest_retained_height = ?shortfall.earliest_retained_height().map(BlockHeight::value),
                required_recovery_floor = shortfall.required_recovery_floor().value(),
                visible_tip_height = visible_tip.height.value(),
                detail = %shortfall,
                "canonical writer holds: the node it reads from cannot serve the store's recovery interval. Point ingest at an archive node or a pruned node that retains more history"
            );
        }
        self.holding = Some(shortfall);
        self.next_check = tokio::time::Instant::now();
        self.archive_sampled_at = None;
    }
}

/// Whether an iteration checks its node's retained history before it reads
/// anything else.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RetainedHistoryGate {
    /// No check is due, or the follower runs none.
    NotDue,
    /// The cadence is due.
    Due,
}

/// One answer of the node's storage mode against the store's floor.
struct RetainedHistorySample {
    /// What keeps the writer from following, when anything does.
    shortfall: Option<RetainedHistoryShortfall>,
    /// When the storage-mode read was sent.
    sampled_at: tokio::time::Instant,
    /// Whether the node reported archive storage.
    archive: bool,
}

/// Reads the node's storage mode and returns the shortfall that keeps the
/// writer from following `store`, or `None` when the node's retained bodies
/// reach the store's recovery floor.
///
/// A node that stops reporting its storage mode proves nothing about its
/// history, so it holds the writer too. A failed read is a source failure
/// the follower recovers from like any other.
async fn retained_history_sample<Source>(
    store: &RocksDbCanonicalStore,
    follower: &CanonicalFollower<'_, Source>,
    settled_tip: BlockId,
) -> Result<RetainedHistorySample, CanonicalFollowError>
where
    Source: NodeSource,
{
    let sampled_at = tokio::time::Instant::now();
    let storage_mode = source_request(
        follower.config.request_timeout,
        follower.cancel,
        follower.source.fetch_storage_mode(),
    )
    .await?;
    let required_recovery_floor = store_recovery_floor(store, settled_tip);
    let archive = storage_mode == NodeStorageMode::Archive;
    let shortfall = match RetainedHistoryRequirement::RecoveryFloor(required_recovery_floor)
        .verdict(storage_mode)
    {
        RetainedHistoryVerdict::Covered => None,
        RetainedHistoryVerdict::Shortfall(shortfall) => Some(shortfall),
        RetainedHistoryVerdict::PrunedWithoutStore => {
            Some(RetainedHistoryShortfall::HorizonUnverifiable {
                required_recovery_floor,
            })
        }
        RetainedHistoryVerdict::Unreported => {
            Some(RetainedHistoryShortfall::StorageModeUnreported {
                required_recovery_floor,
            })
        }
    };
    Ok(RetainedHistorySample {
        shortfall,
        sampled_at,
        archive,
    })
}

/// Prepares one follow iteration under the retained-history `gate`.
///
/// A due check runs before any other read, so a node short of the floor is
/// not read from, and when it passes, the sample comes back with the
/// iteration.
/// The check right before an append or replacement commits runs in the
/// follow loop, after the control drain.
async fn prepare_follow_iteration<Source>(
    store: &RocksDbCanonicalStore,
    follower: &CanonicalFollower<'_, Source>,
    gate: RetainedHistoryGate,
    status: &FollowStatus,
) -> Result<(FollowIteration, Option<RetainedHistorySample>), CanonicalFollowError>
where
    Source: NodeSource,
{
    // A failed read is kept on the schedules for the follow loop.
    follower
        .upgrade_schedules
        .read_node_table_if_due(
            DEFAULT_UPGRADE_PARK_RECHECK_INTERVAL,
            follower.source,
            (follower.config.request_timeout, follower.cancel),
        )
        .await;
    if gate == RetainedHistoryGate::NotDue {
        return Ok((
            read_or_park_follow_iteration(store, follower, status).await?,
            None,
        ));
    }
    let settled_tip = store.append_anchor()?.settled_tip();
    let sample = retained_history_sample(store, follower, settled_tip).await?;
    if let Some(shortfall) = sample.shortfall {
        return Ok((FollowIteration::RetainedHistoryShortfall(shortfall), None));
    }
    Ok((
        read_or_park_follow_iteration(store, follower, status).await?,
        Some(sample),
    ))
}

/// Reads one follow iteration, and turns a block refused for a network
/// upgrade this build cannot decode, which an upgrade table corroborates,
/// into a hold.
///
/// The refusal leaves the store untouched. A refused block the node appends
/// to the visible tip confirms that tip. A refusal inside a replacement
/// leaves it unconfirmed, because the node abandoned it.
///
/// When the corroborating table now names the upgrade, or the refusal came
/// inside a replacement, the next iteration runs at once, commits the
/// decodable part of the node's branch below the refused block, and holds
/// there. A refused transaction format on the appended block, which no table
/// names, waits one recheck interval, because the next iteration reads the
/// refused block again.
async fn read_or_park_follow_iteration<Source>(
    store: &RocksDbCanonicalStore,
    follower: &CanonicalFollower<'_, Source>,
    status: &FollowStatus,
) -> Result<FollowIteration, CanonicalFollowError>
where
    Source: NodeSource,
{
    let mut tip_evidence = TipConfirmation::Unconfirmed;
    let error = match read_follow_iteration(store, follower, status, &mut tip_evidence).await {
        Ok(iteration) => return Ok(iteration),
        Err(error) => error,
    };
    let upgrade = classify_preparation_failure(
        error,
        &follower.upgrade_schedules,
        follower.source,
        (follower.config.request_timeout, follower.cancel),
    )
    .await?;
    let recheck_now = upgrade.named_by_schedule() || tip_evidence == TipConfirmation::Unconfirmed;
    Ok(FollowIteration::UpgradeNotDecodable {
        upgrade,
        tip_confirmation: tip_evidence,
        recheck_now,
    })
}

enum FollowIteration {
    /// The node's retained history does not reach the store's recovery
    /// floor, so the iteration reads nothing else from it.
    RetainedHistoryShortfall(RetainedHistoryShortfall),
    /// The next block uses a network upgrade this build cannot decode, so the
    /// writer holds at its visible tip.
    UpgradeNotDecodable {
        upgrade: UndecodableUpgrade,
        /// Whether the node's best chain still holds the visible tip.
        tip_confirmation: TipConfirmation,
        /// Whether the follower checks again at once rather than after its
        /// recheck interval, because a refusal taught it the upgrade or
        /// stopped a replacement that the next iteration bounds below it.
        recheck_now: bool,
    },
    /// The node's tip regressed below the stored visible tip, or sits on a
    /// canonical block at or below settlement, without a replacement branch.
    UpstreamTipRegressed {
        local_tip_height: BlockHeight,
        observed_tip_height: BlockHeight,
    },
    AtTip {
        observed_tip: BlockId,
    },
    Append {
        append: Box<CanonicalLiveAppend>,
        observed_tip: BlockId,
        /// When the node tip poll that found the block started.
        tip_polled_at: Instant,
    },
    Replacement {
        replacement: Box<CanonicalLiveReplacement>,
        common_parent: BlockId,
        observed_tip: BlockId,
        /// When the node tip poll that found the replacement started.
        tip_polled_at: Instant,
    },
}

#[expect(
    clippy::too_many_lines,
    reason = "one source observation must choose exactly one at-tip, append, or replacement preparation without splitting ownership"
)]
async fn read_follow_iteration<Source>(
    store: &RocksDbCanonicalStore,
    follower: &CanonicalFollower<'_, Source>,
    status: &FollowStatus,
    tip_evidence: &mut TipConfirmation,
) -> Result<FollowIteration, CanonicalFollowError>
where
    Source: NodeSource,
{
    let config = &follower.config;
    let source = follower.source;
    let cancel = follower.cancel;
    let network_upgrade_activations = &follower.network_upgrade_activations;
    let boundary = follower.upgrade_schedules.boundary();
    let replacement_boundary = status.upgrade_park.replacement_bound(boundary);
    let anchor = store.append_anchor()?;
    let tip_polled_at = Instant::now();
    let observed_tip = source_request(config.request_timeout, cancel, source.tip_id()).await?;
    let local_tip = anchor.event_fence().visible_tip();
    if local_tip != observed_tip {
        update_follow_wait(
            follower.readiness,
            local_tip,
            Some(observed_tip),
            config.mempool_ready_gate.as_ref(),
        );
    }
    if let Some(boundary) = boundary.filter(|boundary| local_tip.height >= boundary.height) {
        return hold_at_upgrade(
            (store, status),
            follower,
            anchor,
            (observed_tip, tip_polled_at),
            (boundary, replacement_boundary),
        )
        .await;
    }
    if observed_tip.height < local_tip.height
        || (observed_tip.height == local_tip.height && observed_tip.hash != local_tip.hash)
    {
        status.withdraw_tip();
        return prepare_replacement_iteration(
            store,
            source,
            Arc::clone(network_upgrade_activations),
            config.clone(),
            cancel,
            anchor,
            (observed_tip, tip_polled_at, None, replacement_boundary),
        )
        .await;
    }
    let effective_target = config.target_height.map_or(observed_tip.height, |target| {
        target.min(observed_tip.height)
    });
    if effective_target <= local_tip.height {
        return Ok(FollowIteration::AtTip { observed_tip });
    }
    let next_height = local_tip
        .height
        .next()
        .ok_or(CanonicalFollowError::ReorgRequired {
            local_tip,
            source_tip: observed_tip,
        })?;
    if let Some(boundary) = boundary.filter(|boundary| next_height >= boundary.height) {
        return hold_at_upgrade(
            (store, status),
            follower,
            anchor,
            (observed_tip, tip_polled_at),
            (boundary, replacement_boundary),
        )
        .await;
    }
    let settled_tip = next_append_settled_tip(store, &anchor, next_height)?;
    let (source_block, tip_checkpoint) =
        fetch_next_block_and_tip_checkpoint(follower, observed_tip, local_tip, next_height).await?;
    if source_block.parent_hash != local_tip.hash {
        metrics::counter!("zinder_ingest_canonical_fork_trigger_block_reads_total").increment(1);
        status.withdraw_tip();
        return prepare_replacement_iteration(
            store,
            source,
            Arc::clone(network_upgrade_activations),
            config.clone(),
            cancel,
            anchor,
            (
                observed_tip,
                tip_polled_at,
                Some(source_block),
                replacement_boundary,
            ),
        )
        .await;
    }
    // The node's block at the next height extends the visible tip, so a
    // refusal of that block holds with the tip confirmed.
    *tip_evidence = TipConfirmation::Confirmed;
    let source_checkpoint = match tip_checkpoint {
        Some(checkpoint) => checkpoint,
        None => {
            source_request(
                config.request_timeout,
                cancel,
                source.fetch_chain_checkpoint_for_block(
                    BlockId::new(next_height, source_block.hash),
                    network_upgrade_activations.as_ref(),
                ),
            )
            .await?
        }
    };
    let predecessor_checkpoint = anchor.tip_checkpoint().clone();
    let retention = store_block_retention(store);
    let preparation_started = std::time::Instant::now();
    let activations_for_prepare = Arc::clone(network_upgrade_activations);
    let prepared = tokio::task::spawn_blocking(move || {
        prepare_live_block(
            &source_block,
            &predecessor_checkpoint,
            &source_checkpoint,
            activations_for_prepare.as_ref(),
            retention,
        )
    })
    .await
    .map_err(|source| CanonicalFollowError::PreparationTaskStopped {
        reason: source.to_string(),
    })??;
    metrics::histogram!("zinder_ingest_canonical_live_prepare_seconds")
        .record(preparation_started.elapsed().as_secs_f64());
    let subtree_roots = confirm_live_subtree_roots(
        source,
        config.request_timeout,
        cancel,
        network_upgrade_activations.as_ref(),
        &prepared,
    )
    .await?;
    Ok(FollowIteration::Append {
        append: Box::new(CanonicalLiveAppend::new(
            anchor.event_fence(),
            prepared.block,
            subtree_roots,
            settled_tip,
            UnixTimestampMillis::now(),
        )),
        observed_tip,
        tip_polled_at,
    })
}

/// Holds below `boundary` without reading any block at or above it, once
/// the node's best chain is known to hold the visible tip.
///
/// A node that abandoned the visible tip is followed by a replacement that
/// stops below `replacement_boundary`, or by a hold with an unconfirmed tip
/// when the fork lies at or above it.
async fn hold_at_upgrade<Source>(
    (store, status): (&RocksDbCanonicalStore, &FollowStatus),
    follower: &CanonicalFollower<'_, Source>,
    anchor: CanonicalAppendAnchor,
    (observed_tip, tip_polled_at): (BlockId, Instant),
    (boundary, replacement_boundary): (UndecodableActivation, Option<UndecodableActivation>),
) -> Result<FollowIteration, CanonicalFollowError>
where
    Source: NodeSource,
{
    let local_tip = anchor.event_fence().visible_tip();
    let holds_visible_tip = match observed_tip.height.cmp(&local_tip.height) {
        std::cmp::Ordering::Equal => observed_tip.hash == local_tip.hash,
        std::cmp::Ordering::Greater => {
            source_request(
                follower.config.request_timeout,
                follower.cancel,
                follower.source.fetch_block_at(local_tip.height),
            )
            .await?
            .hash
                == local_tip.hash
        }
        std::cmp::Ordering::Less => false,
    };
    if holds_visible_tip {
        return Ok(FollowIteration::UpgradeNotDecodable {
            upgrade: UndecodableUpgrade::scheduled(boundary),
            tip_confirmation: TipConfirmation::Confirmed,
            recheck_now: false,
        });
    }
    status.withdraw_tip();
    prepare_replacement_iteration(
        store,
        follower.source,
        Arc::clone(&follower.network_upgrade_activations),
        follower.config.clone(),
        follower.cancel,
        anchor,
        (observed_tip, tip_polled_at, None, replacement_boundary),
    )
    .await
}

/// Prepares the replacement of the visible tip's branch by the node's.
///
/// Fork discovery and the replacement stop below `boundary`, the lowest
/// undecodable activation, so no block at or above it is read. A fork at or
/// above `boundary` holds the writer with an unconfirmed tip instead.
#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "bounded fork discovery and suffix preparation keep the exact source, fence, activation, timeout, and prefetched-block identities together"
)]
async fn prepare_replacement_iteration<Source>(
    store: &RocksDbCanonicalStore,
    source: &Source,
    network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    config: CanonicalFollowConfig,
    cancel: &CancellationToken,
    anchor: CanonicalAppendAnchor,
    (observed_tip, tip_polled_at, prefetched_source_block, boundary): (
        BlockId,
        Instant,
        Option<SourceBlock>,
        Option<UndecodableActivation>,
    ),
) -> Result<FollowIteration, CanonicalFollowError>
where
    Source: NodeSource,
{
    let local_tip = anchor.event_fence().visible_tip();
    let settled_tip = anchor.settled_tip();
    let configured_window_blocks = store.reorg_policy().reorg_window_blocks();
    if observed_tip.height <= settled_tip.height && is_local_canonical_block(store, observed_tip)? {
        return Ok(FollowIteration::UpstreamTipRegressed {
            local_tip_height: local_tip.height,
            observed_tip_height: observed_tip.height,
        });
    }
    let below_boundary =
        boundary.map(|boundary| BlockHeight::new(boundary.height.value().saturating_sub(1)));
    let search_start = local_tip
        .height
        .min(observed_tip.height)
        .min(below_boundary.unwrap_or(BlockHeight::new(u32::MAX)));
    let mut memory = ReplacementMemory::new(config.max_replacement_bytes);
    let mut source_blocks = BTreeMap::new();
    if let Some(block) = prefetched_source_block {
        memory.retain_source(&block);
        source_blocks.insert(block.height, block);
    }
    let mut search_height = Some(search_start);
    let mut common_parent = None;
    let discovery_started = std::time::Instant::now();
    let mut discovery_reads = 0_u32;

    while let Some(height) = search_height.filter(|height| *height > settled_tip.height) {
        let source_block = source_request(
            config.request_timeout,
            cancel,
            source.fetch_block_at(height),
        )
        .await?;
        discovery_reads = discovery_reads.saturating_add(1);
        metrics::counter!("zinder_ingest_canonical_fork_discovery_block_reads_total").increment(1);
        let local_header =
            store
                .block_header_at(height)?
                .ok_or(CanonicalFollowError::ReorgRequired {
                    local_tip,
                    source_tip: observed_tip,
                })?;
        if source_block.hash == local_header.block_hash {
            common_parent = Some(BlockId::new(height, source_block.hash));
        } else if height.value() == settled_tip.height.value().saturating_add(1)
            && source_block.parent_hash == settled_tip.hash
        {
            common_parent = Some(settled_tip);
        }
        // The common parent itself is never replaced, so it is not retained;
        // a first replacement block directly above the settled tip is.
        if common_parent.is_none_or(|parent| parent.height != height) {
            memory.retain_source(&source_block);
            if let Some(replaced) = source_blocks.insert(height, source_block) {
                memory.release(source_block_bytes(&replaced));
            }
        }
        if memory.exceeded() {
            // A fork already known to start below settlement parks, as it
            // would once discovery finished, instead of exiting on the budget.
            if common_parent.is_none()
                && source_forks_below_settlement(
                    source,
                    config.request_timeout,
                    cancel,
                    settled_tip,
                    &source_blocks,
                )
                .await?
            {
                return Err(reorg_window_exceeded(
                    local_tip,
                    observed_tip,
                    settled_tip,
                    configured_window_blocks,
                ));
            }
            return Err(
                memory.exceeded_error(u32::try_from(source_blocks.len()).unwrap_or(u32::MAX), 0)
            );
        }
        if common_parent.is_some() {
            break;
        }
        search_height = height.value().checked_sub(1).map(BlockHeight::new);
    }
    metrics::histogram!("zinder_ingest_canonical_fork_discovery_seconds")
        .record(discovery_started.elapsed().as_secs_f64());

    let Some(common_parent) = common_parent else {
        return Err(reorg_window_exceeded(
            local_tip,
            observed_tip,
            settled_tip,
            configured_window_blocks,
        ));
    };
    let Some(first_replacement_height) = common_parent.height.next() else {
        return Err(CanonicalFollowError::ReorgRequired {
            local_tip,
            source_tip: observed_tip,
        });
    };
    let requested_target = config.target_height.map_or(observed_tip.height, |target| {
        target.min(observed_tip.height)
    });
    let replacement_tip_height = requested_target
        .min(replacement_window_tip(
            settled_tip.height,
            configured_window_blocks,
        ))
        .min(below_boundary.unwrap_or(BlockHeight::new(u32::MAX)));
    if let Some(boundary) = boundary.filter(|boundary| first_replacement_height >= boundary.height)
    {
        // The node abandoned the visible tip for a branch that forks at or
        // above the undecodable upgrade, so nothing it serves can replace it.
        return Ok(FollowIteration::UpgradeNotDecodable {
            upgrade: UndecodableUpgrade::scheduled(boundary),
            tip_confirmation: TipConfirmation::Unconfirmed,
            recheck_now: false,
        });
    }
    if observed_tip.height < local_tip.height && common_parent.height == observed_tip.height {
        return Ok(FollowIteration::UpstreamTipRegressed {
            local_tip_height: local_tip.height,
            observed_tip_height: observed_tip.height,
        });
    }
    require_nonempty_replacement(
        first_replacement_height,
        replacement_tip_height,
        local_tip.height,
        observed_tip.height,
    )?;

    let mut predecessor_checkpoint =
        store.replacement_parent_checkpoint(common_parent, network_upgrade_activations.as_ref())?;
    let retention = store_block_retention(store);
    let mut replacement_blocks = Vec::new();
    let replacement_depth = replacement_tip_height
        .value()
        .saturating_sub(first_replacement_height.value())
        .saturating_add(1);
    let mut height = Some(first_replacement_height);
    while let Some(current_height) = height.filter(|height| *height <= replacement_tip_height) {
        let source_block = if let Some(source_block) = source_blocks.remove(&current_height) {
            memory.release(source_block_bytes(&source_block));
            source_block
        } else {
            metrics::counter!("zinder_ingest_canonical_replacement_source_block_reads_total")
                .increment(1);
            source_request(
                config.request_timeout,
                cancel,
                source.fetch_block_at(current_height),
            )
            .await?
        };
        if source_block.parent_hash != predecessor_checkpoint.block_id.hash {
            return Err(CanonicalFollowError::Source(
                SourceError::BlockReorgDuringFetch {
                    height: current_height,
                    reason: "replacement suffix changed during bounded fork discovery",
                },
            ));
        }
        metrics::counter!("zinder_ingest_canonical_replacement_source_checkpoint_reads_total")
            .increment(1);
        let source_checkpoint = source_request(
            config.request_timeout,
            cancel,
            source.fetch_chain_checkpoint_for_block(
                BlockId::new(current_height, source_block.hash),
                network_upgrade_activations.as_ref(),
            ),
        )
        .await?;
        let source_block_for_prepare = source_block.clone();
        let predecessor_for_prepare = predecessor_checkpoint.clone();
        let checkpoint_for_prepare = source_checkpoint.clone();
        let activations_for_prepare = Arc::clone(&network_upgrade_activations);
        let preparation_started = std::time::Instant::now();
        let prepared = tokio::task::spawn_blocking(move || {
            prepare_live_block(
                &source_block_for_prepare,
                &predecessor_for_prepare,
                &checkpoint_for_prepare,
                activations_for_prepare.as_ref(),
                retention,
            )
        })
        .await
        .map_err(|source| CanonicalFollowError::PreparationTaskStopped {
            reason: source.to_string(),
        })??;
        metrics::histogram!("zinder_ingest_canonical_live_replacement_prepare_seconds")
            .record(preparation_started.elapsed().as_secs_f64());
        let subtree_roots = confirm_live_subtree_roots(
            source,
            config.request_timeout,
            cancel,
            network_upgrade_activations.as_ref(),
            &prepared,
        )
        .await?;
        memory.hold(prepared_replacement_bytes(&prepared.block));
        if memory.exceeded() {
            return Err(memory.exceeded_error(
                replacement_depth,
                u32::try_from(replacement_blocks.len())
                    .unwrap_or(u32::MAX)
                    .saturating_add(1),
            ));
        }
        replacement_blocks.push(CanonicalReplacementBlock::new(
            prepared.block,
            subtree_roots,
        ));
        predecessor_checkpoint = source_checkpoint;
        height = current_height.next();
    }
    metrics::counter!("zinder_ingest_canonical_fork_discoveries_total").increment(1);
    tracing::info!(
        target: "zinder::ingest",
        event = "canonical_source_fork_discovered",
        common_parent_height = common_parent.height.value(),
        common_parent_hash = ?common_parent.hash,
        local_tip_height = local_tip.height.value(),
        source_tip_height = observed_tip.height.value(),
        replacement_tip_height = replacement_tip_height.value(),
        discovery_block_reads = discovery_reads,
        replacement_block_count = replacement_blocks.len(),
        historical_prevout_reads = 0_u64,
        cross_block_wallet_reads = 0_u64,
        "prepared one bounded canonical source suffix replacement"
    );
    Ok(FollowIteration::Replacement {
        replacement: Box::new(CanonicalLiveReplacement::new(
            anchor.event_fence(),
            replacement_blocks,
            UnixTimestampMillis::now(),
        )),
        common_parent,
        observed_tip,
        tip_polled_at,
    })
}

/// Returns the highest block one replacement may commit.
///
/// A replacement keeps the settled tip, so a longer branch is committed only up
/// to the reorg window above it. The follower appends the remaining blocks, and
/// each append advances settlement.
pub(crate) fn replacement_window_tip(
    settled_tip_height: BlockHeight,
    reorg_window_blocks: u32,
) -> BlockHeight {
    BlockHeight::new(
        settled_tip_height
            .value()
            .saturating_add(reorg_window_blocks),
    )
}

/// Refuses a replacement that would hold no block.
///
/// A node that rewinds below the visible tip before it serves the competing
/// branch reports a tip at or below the fork's common parent. The refusal is a
/// retryable source error, so the follower reads the node again rather than
/// committing an empty replacement.
pub(crate) fn require_nonempty_replacement(
    first_replaced_height: BlockHeight,
    replacement_tip_height: BlockHeight,
    local_tip_height: BlockHeight,
    observed_tip_height: BlockHeight,
) -> Result<(), CanonicalFollowError> {
    if first_replaced_height > replacement_tip_height || first_replaced_height > local_tip_height {
        return Err(CanonicalFollowError::Source(
            SourceError::BlockReorgDuringFetch {
                height: observed_tip_height,
                reason: "source rewind did not yet expose a nonempty replacement suffix",
            },
        ));
    }
    Ok(())
}

/// Refuses a fork whose common parent lies at or below the settled tip.
pub(crate) fn reorg_window_exceeded(
    local_tip: BlockId,
    source_tip: BlockId,
    settled_tip: BlockId,
    configured_window_blocks: u32,
) -> CanonicalFollowError {
    let unsettled_depth = local_tip
        .height
        .value()
        .saturating_sub(settled_tip.height.value());
    CanonicalFollowError::ReorgWindowExceeded(Box::new(CanonicalReorgWindowExceeded {
        local_tip,
        source_tip,
        settled_tip,
        required_depth: unsettled_depth.saturating_add(1),
        configured_window_blocks,
        covered_depth_blocks: unsettled_depth,
    }))
}

/// Returns whether `block` is the retained canonical block at its height.
///
/// A source tip that is one is a prefix of the local chain, as when a
/// restarted node has not yet re-verified its unfinalized blocks, so following
/// it needs no replacement. A tip below the retained headers cannot be proved
/// one and is treated as a fork.
fn is_local_canonical_block(
    store: &RocksDbCanonicalStore,
    block: BlockId,
) -> Result<bool, CanonicalFollowError> {
    Ok(store
        .block_header_at(block.height)?
        .is_some_and(|header| header.block_hash == block.hash))
}

/// Returns whether the source branch leaves the settled tip, which places the
/// fork below settlement whatever discovery would find above it.
///
/// Reads the source block directly above the settled tip, from the blocks
/// discovery already holds when it reached that height.
pub(super) async fn source_forks_below_settlement<Source>(
    source: &Source,
    request_timeout: Duration,
    cancel: &CancellationToken,
    settled_tip: BlockId,
    source_blocks: &BTreeMap<BlockHeight, SourceBlock>,
) -> Result<bool, CanonicalFollowError>
where
    Source: NodeSource,
{
    let Some(above_settled) = settled_tip.height.next() else {
        return Ok(false);
    };
    let parent_hash = if let Some(block) = source_blocks.get(&above_settled) {
        block.parent_hash
    } else {
        metrics::counter!("zinder_ingest_canonical_fork_discovery_block_reads_total").increment(1);
        source_request(
            request_timeout,
            cancel,
            source.fetch_block_at(above_settled),
        )
        .await?
        .parent_hash
    };
    Ok(parent_hash != settled_tip.hash)
}

/// Estimated bytes one replacement holds before its atomic commit, against
/// `ingest.follow.max_replacement_bytes`.
///
/// Fork discovery fetches the replacement suffix newest first, before the
/// common parent is known, and keeps those blocks for preparation, so they
/// count until a prepared block replaces them.
#[derive(Debug)]
pub(super) struct ReplacementMemory {
    held_bytes: u64,
    max_bytes: u64,
}

impl ReplacementMemory {
    pub(super) const fn new(max_bytes: NonZeroU64) -> Self {
        Self {
            held_bytes: 0,
            max_bytes: max_bytes.get(),
        }
    }

    /// Counts one fetched source block.
    pub(super) fn retain_source(&mut self, block: &SourceBlock) {
        self.hold(source_block_bytes(block));
    }

    pub(super) const fn hold(&mut self, bytes: u64) {
        self.held_bytes = self.held_bytes.saturating_add(bytes);
    }

    pub(super) const fn release(&mut self, bytes: u64) {
        self.held_bytes = self.held_bytes.saturating_sub(bytes);
    }

    pub(super) const fn held_bytes(&self) -> u64 {
        self.held_bytes
    }

    pub(super) const fn exceeded(&self) -> bool {
        self.held_bytes > self.max_bytes
    }

    /// Returns the refusal of a `replacement_depth`-block replacement whose
    /// held bytes exceeded the budget after preparing `prepared_blocks`.
    pub(super) const fn exceeded_error(
        &self,
        replacement_depth: u32,
        prepared_blocks: u32,
    ) -> CanonicalFollowError {
        CanonicalFollowError::ReplacementBytesExceeded {
            replacement_depth,
            prepared_blocks,
            held_bytes: self.held_bytes(),
            max_replacement_bytes: self.max_bytes,
        }
    }
}

/// Estimates the bytes one fetched source block holds: its raw serialized
/// block, which preparation decodes.
pub(super) fn source_block_bytes(block: &SourceBlock) -> u64 {
    u64::try_from(block.raw_block_bytes.len()).unwrap_or(u64::MAX)
}

/// Estimates the bytes one prepared replacement block holds until commit: its
/// replay envelope and the decoded facts it encodes, plus retained raw bytes.
pub(super) fn prepared_replacement_bytes(block: &CanonicalBuildBlock) -> u64 {
    let replay_bytes = u64::try_from(block.replay_envelope.as_bytes().len()).unwrap_or(u64::MAX);
    let raw_bytes = block
        .transaction_blobs
        .iter()
        .map(|blob| blob.raw_transaction_bytes.len())
        .chain(
            block
                .block_blob
                .iter()
                .map(|blob| blob.raw_block_bytes.len()),
        )
        .fold(0_u64, |total, bytes| {
            total.saturating_add(u64::try_from(bytes).unwrap_or(u64::MAX))
        });
    replay_bytes.saturating_mul(2).saturating_add(raw_bytes)
}

/// Serves owner commands from a writer parked on a reorg deeper than its
/// window until cancellation.
///
/// The writer no longer follows, but readers still need its frozen fence,
/// retained events, retention leases, and owner checkpoints, and its control
/// plane keeps reporting the typed halt. No command changes canonical rows.
/// Writes held while the last preparation waited on the node are handled
/// first, so a mempool write sent before the park is refused like any other.
async fn serve_parked_writer(
    store: &mut RocksDbCanonicalStore,
    control: &mut ControlInbox,
    halt: ParkedWriterHalt,
    cancel: &CancellationToken,
) {
    tracing::warn!(
        target: "zinder::ingest",
        event = "canonical_writer_parked",
        visible_tip_height = store.event_fence().visible_tip().height.value(),
        "canonical writer parked; serving its control plane until termination"
    );
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            command = control.next_command() => {
                apply_parked_canonical_control_command(store, command, halt);
            }
        }
    }
}

fn next_append_settled_tip(
    store: &RocksDbCanonicalStore,
    anchor: &zinder_store::CanonicalAppendAnchor,
    next_visible_height: BlockHeight,
) -> Result<BlockId, CanonicalFollowError> {
    let selected_height = next_settled_height(
        store.ready_evidence().first_retained_block.height,
        anchor.settled_tip().height,
        next_visible_height,
        store.reorg_policy().reorg_window_blocks(),
    );
    if selected_height == anchor.settled_tip().height {
        return Ok(anchor.settled_tip());
    }
    let header = store.block_header_at(selected_height)?.ok_or(
        CanonicalFollowError::SettlementHeaderAbsent {
            height: selected_height,
        },
    )?;
    Ok(BlockId::new(selected_height, header.block_hash))
}

pub(crate) fn next_settled_height(
    first_retained_height: BlockHeight,
    current_settled_height: BlockHeight,
    next_visible_height: BlockHeight,
    reorg_window_blocks: u32,
) -> BlockHeight {
    BlockHeight::new(
        next_visible_height
            .value()
            .saturating_sub(reorg_window_blocks)
            .max(first_retained_height.value())
            .max(current_settled_height.value()),
    )
}

/// One live block prepared on its predecessor's authenticated frontier.
pub(crate) struct PreparedLiveBlock {
    pub(crate) block: CanonicalBuildBlock,
    pub(crate) block_id: BlockId,
    /// Subtree-root ranges the block completes, as the node indexes them.
    pub(crate) subtree_root_ranges: Vec<SubtreeRootRange>,
    /// Roots of those subtrees, derived from the block's own note commitments.
    pub(crate) derived_subtree_roots: Vec<CanonicalBuildSubtreeRoot>,
}

/// Per-block retention of the store a live block extends.
fn store_block_retention(store: &RocksDbCanonicalStore) -> CanonicalBlockRetention {
    CanonicalBlockRetention {
        raw_blobs: store.raw_blob_retention(),
        light_client_proofs: store.light_client_proofs(),
    }
}

pub(crate) fn prepare_live_block(
    source_block: &SourceBlock,
    predecessor_checkpoint: &CommitmentTreeCheckpoint,
    source_checkpoint: &CommitmentTreeCheckpoint,
    network_upgrade_activations: &NetworkUpgradeActivations,
    retention: CanonicalBlockRetention,
) -> Result<PreparedLiveBlock, CanonicalFollowError> {
    let height = source_block.height;
    let prepared =
        prepare_canonical_block_for_retention(source_block, network_upgrade_activations, retention)
            .map_err(|source| CanonicalFollowError::BlockConstruction { height, source })?;
    let commitments = compact_block_commitments(&prepared)?;
    let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
        predecessor_checkpoint.block_id.height,
        &predecessor_checkpoint.frontiers,
        network_upgrade_activations,
    )
    .map_err(|source| CanonicalFollowError::CommitmentTreeState { height, source })?;
    accumulator
        .append_block_commitments(
            height,
            &commitments.sapling,
            &commitments.orchard,
            &commitments.ironwood,
        )
        .map_err(|source| CanonicalFollowError::CommitmentTreeState { height, source })?;
    let mut running_tree_sizes =
        CommitmentTreeSizes::from_tip_metadata(predecessor_checkpoint.tip_metadata());
    let positioned = position_canonical_block(prepared, &mut running_tree_sizes)
        .map_err(|source| CanonicalFollowError::BlockConstruction { height, source })?;
    let accumulated_tip_metadata = accumulator.tip_metadata();
    if positioned.tip_metadata != accumulated_tip_metadata {
        return Err(CanonicalFollowError::CommitmentTreePositionMismatch {
            height,
            positioned: positioned.tip_metadata,
            accumulated: accumulated_tip_metadata,
        });
    }
    let block_id = BlockId::new(height, source_block.hash);
    let derived_checkpoint = CommitmentTreeCheckpoint::new(
        block_id,
        source_block.block_time_seconds,
        accumulator
            .validated_frontiers_reusing(&source_checkpoint.frontiers)
            .map_err(|source| CanonicalFollowError::CommitmentTreeState { height, source })?,
    );
    if let Some(component) = differing_checkpoint_component(&derived_checkpoint, source_checkpoint)
    {
        return Err(CanonicalFollowError::SourceCheckpointMismatch { height, component });
    }
    let subtree_root_ranges = live_subtree_root_ranges(
        predecessor_checkpoint.tip_metadata(),
        positioned.tip_metadata,
    )?;
    // The checkpoint already matched the node's, so its roots need no
    // further hashing.
    let proof_roots = retention.light_client_proofs.then(|| {
        derived_checkpoint
            .frontiers
            .final_note_commitment_roots(block_id)
    });
    Ok(PreparedLiveBlock {
        block: canonical_build_block(positioned, Some(derived_checkpoint), proof_roots),
        block_id,
        subtree_root_ranges,
        derived_subtree_roots: accumulator
            .completed_subtree_roots()
            .iter()
            .copied()
            .map(CanonicalBuildSubtreeRoot::from)
            .collect(),
    })
}

/// Names the first part in which two checkpoints differ, or `None` when they
/// are equal.
fn differing_checkpoint_component(
    derived: &CommitmentTreeCheckpoint,
    source: &CommitmentTreeCheckpoint,
) -> Option<CheckpointComponent> {
    // Naming every field keeps this as strict as checkpoint equality when the
    // checkpoint gains a field.
    let CommitmentTreeCheckpoint {
        block_id,
        block_time_seconds,
        frontiers,
    } = derived;
    if *block_id != source.block_id {
        Some(CheckpointComponent::BlockIdentity)
    } else if *block_time_seconds != source.block_time_seconds {
        Some(CheckpointComponent::BlockTime)
    } else if *frontiers != source.frontiers {
        Some(CheckpointComponent::CommitmentTreeFrontiers)
    } else {
        None
    }
}

/// Returns the roots of the subtrees `prepared` completes, derived from its own
/// note commitments, once the node reports the same roots.
///
/// `z_getsubtreesbyindex` names no block, so the node can answer for a block
/// that replaced this one after it was read. On a disagreement the block is
/// read again by hash. A node that no longer holds it fails that read as a
/// changed upstream view, and the caller observes the node again. A node that
/// still holds it is asked for the roots once more, because it may have
/// switched away and back between the two reads. A second disagreement stops
/// the writer with [`CanonicalFollowError::SourceSubtreeRootMismatch`].
pub(crate) async fn confirm_live_subtree_roots<Source>(
    source: &Source,
    request_timeout: Duration,
    cancel: &CancellationToken,
    network_upgrade_activations: &NetworkUpgradeActivations,
    prepared: &PreparedLiveBlock,
) -> Result<Vec<CanonicalBuildSubtreeRoot>, CanonicalFollowError>
where
    Source: NodeSource,
{
    let mut observation = SubtreeVerificationObservation::new(
        prepared
            .subtree_root_ranges
            .iter()
            .map(|range| range.protocol),
    );
    let source_roots = fetch_live_subtree_roots(source, request_timeout, cancel, prepared).await?;
    if first_differing_subtree_root(&prepared.derived_subtree_roots, &source_roots).is_none() {
        observation.first_match();
        return Ok(prepared.derived_subtree_roots.clone());
    }
    observation.begin_recheck();
    source_request(
        request_timeout,
        cancel,
        source.fetch_chain_checkpoint_for_block(prepared.block_id, network_upgrade_activations),
    )
    .await?;
    let source_roots = fetch_live_subtree_roots(source, request_timeout, cancel, prepared).await?;
    if let Some(differing_root) =
        first_differing_subtree_root(&prepared.derived_subtree_roots, &source_roots)
    {
        observation.mismatch();
        return Err(CanonicalFollowError::SourceSubtreeRootMismatch {
            height: prepared.block_id.height,
            protocol: differing_root.protocol,
            subtree_index: differing_root.subtree_index,
        });
    }
    observation.recheck_match();
    Ok(prepared.derived_subtree_roots.clone())
}

/// Reads the node's roots for the subtree ranges `prepared` completes, in
/// range order.
async fn fetch_live_subtree_roots<Source>(
    source: &Source,
    request_timeout: Duration,
    cancel: &CancellationToken,
    prepared: &PreparedLiveBlock,
) -> Result<Vec<CanonicalBuildSubtreeRoot>, CanonicalFollowError>
where
    Source: NodeSource,
{
    let mut source_roots = Vec::new();
    for range in &prepared.subtree_root_ranges {
        let response = source_request(
            request_timeout,
            cancel,
            source.fetch_subtree_root_range(*range),
        )
        .await;
        let response = response?;
        source_roots.extend(response.subtree_roots.into_iter().map(|root| {
            CanonicalBuildSubtreeRoot {
                protocol: response.protocol,
                subtree_index: root.subtree_index,
                root_hash: root.root_hash,
                completing_block_height: root.completing_block_height,
            }
        }));
    }
    Ok(source_roots)
}

fn live_subtree_root_ranges(
    previous: ChainTipMetadata,
    next: ChainTipMetadata,
) -> Result<Vec<SubtreeRootRange>, CanonicalFollowError> {
    let mut ranges = Vec::with_capacity(3);
    for protocol in [
        ShieldedProtocol::Sapling,
        ShieldedProtocol::Orchard,
        ShieldedProtocol::Ironwood,
    ] {
        let start_index = previous.completed_subtree_count(protocol);
        let completed_at_next = next.completed_subtree_count(protocol);
        let root_count = completed_at_next.checked_sub(start_index).ok_or(
            CanonicalFollowError::SubtreePositionRegression {
                protocol,
                previous_count: start_index,
                next_count: completed_at_next,
            },
        )?;
        if let Some(max_entries) = NonZeroU32::new(root_count) {
            ranges.push(SubtreeRootRange::new(
                protocol,
                SubtreeRootIndex::new(start_index),
                max_entries,
            ));
        }
    }
    Ok(ranges)
}

/// Reads the block at `next_height` and, when that height is the observed
/// tip, the tip's checkpoint beside it.
///
/// The node answers the checkpoint read for the observed tip's hash, so it is
/// the checkpoint of the block read only when that block has the hash and
/// extends the local tip. Once the block shows otherwise, the checkpoint read
/// is dropped instead of awaited. A checkpoint failure for the block actually
/// read is returned to the caller, so the read is attempted once, as any other
/// node call is. A failed block read returns at once, without waiting for the
/// checkpoint read.
async fn fetch_next_block_and_tip_checkpoint<Source>(
    follower: &CanonicalFollower<'_, Source>,
    observed_tip: BlockId,
    local_tip: BlockId,
    next_height: BlockHeight,
) -> Result<(SourceBlock, Option<CommitmentTreeCheckpoint>), CanonicalFollowError>
where
    Source: NodeSource,
{
    let (source, config, cancel) = (follower.source, &follower.config, follower.cancel);
    let block = source_request(
        config.request_timeout,
        cancel,
        source.fetch_block_at(next_height),
    );
    if next_height != observed_tip.height {
        return Ok((block.await?, None));
    }
    let checkpoint = source_request(
        config.request_timeout,
        cancel,
        source.fetch_chain_checkpoint_for_block(
            observed_tip,
            follower.network_upgrade_activations.as_ref(),
        ),
    );
    tokio::pin!(block);
    tokio::pin!(checkpoint);
    // Poll both reads together, but stop waiting for the checkpoint as soon as
    // the block proves it cannot describe it.
    tokio::select! {
        biased;
        block = &mut block => {
            let block = block?;
            if !describes_tip(&block, local_tip, observed_tip) {
                return Ok((block, None));
            }
            Ok((block, Some(checkpoint.await?)))
        }
        checkpoint = &mut checkpoint => {
            let block = block.await?;
            if !describes_tip(&block, local_tip, observed_tip) {
                return Ok((block, None));
            }
            Ok((block, Some(checkpoint?)))
        }
    }
}

fn describes_tip(block: &SourceBlock, local_tip: BlockId, observed_tip: BlockId) -> bool {
    let extends_local_tip = block.parent_hash == local_tip.hash;
    let is_observed_tip = block.hash == observed_tip.hash;
    extends_local_tip && is_observed_tip
}

pub(crate) async fn source_request<T>(
    timeout: Duration,
    cancel: &CancellationToken,
    request: impl Future<Output = Result<T, SourceError>>,
) -> Result<T, CanonicalFollowError> {
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(CanonicalFollowError::Cancelled),
        request_result = tokio::time::timeout(timeout, request) => request_result
            .map_err(|_| SourceError::NodeUnavailable {
                reason: format!("canonical follow source request exceeded {timeout:?}"),
            })?
            .map_err(CanonicalFollowError::from),
    }
}

async fn await_follow_preparation_or_mempool_change<T>(
    preparation: impl Future<Output = T>,
    mempool_hydration_changes: &mut Option<MempoolReadyGate>,
    readiness: &ComposedReadiness,
    canonical_tip: BlockId,
) -> Option<T> {
    tokio::select! {
        biased;
        hydration_changed = wait_for_mempool_hydration_change(mempool_hydration_changes) => {
            apply_mempool_hydration_change(
                hydration_changed,
                mempool_hydration_changes,
                readiness,
                canonical_tip,
                None,
            );
            None
        }
        prepared = preparation => Some(prepared),
    }
}

fn apply_mempool_hydration_change(
    hydration_changed: bool,
    mempool_hydration_changes: &mut Option<MempoolReadyGate>,
    readiness: &ComposedReadiness,
    canonical_tip: BlockId,
    observed_tip: Option<BlockId>,
) {
    update_follow_wait(
        readiness,
        canonical_tip,
        observed_tip,
        mempool_hydration_changes.as_ref(),
    );
    if !hydration_changed {
        *mempool_hydration_changes = None;
    }
}

pub(crate) fn follow_readiness(
    canonical_tip: BlockId,
    observed_tip: Option<BlockId>,
    lag_threshold_blocks: u64,
    mempool_ready_gate: Option<&MempoolReadyGate>,
) -> ReadinessState {
    let current = canonical_tip.height.value();
    let target = observed_tip.map_or(current, |tip| tip.height.value());
    let lag = u64::from(target.saturating_sub(current));
    if lag > lag_threshold_blocks {
        return ReadinessState::follow_syncing(
            FollowWaitReason::CanonicalProgress,
            Some(lag),
            Some(current),
            Some(target),
        );
    }
    if mempool_ready_gate.is_some_and(|gate| !gate.admits_canonical_tip(canonical_tip)) {
        let wait_reason = if Some(canonical_tip) == observed_tip {
            FollowWaitReason::MempoolHydrationAtTip
        } else {
            FollowWaitReason::CanonicalProgress
        };
        return ReadinessState::follow_syncing(wait_reason, None, Some(current), Some(target));
    }
    ReadinessState::ready_with_target(Some(current), Some(target))
        .with_phase(IngestPhase::FollowingTip)
}

/// Publishes one follow observation as the writer's admission state without
/// clearing an orthogonal warning.
///
/// The materialized-view tailer raises [`ReadinessCause::CursorAtRisk`] on the
/// same admission state, and the warning still permits traffic. A lag-derived
/// `Ready` advances the observed heights underneath it instead of replacing
/// it. Other readiness owners, such as the upstream health probe, publish
/// separate inputs that this write cannot clear.
pub(crate) fn publish_follow_readiness(readiness: &ComposedReadiness, state: ReadinessState) {
    readiness.update_admission(|current_state| {
        let warning_owns_cause = matches!(state.cause, ReadinessCause::Ready)
            && matches!(current_state.cause, ReadinessCause::CursorAtRisk { .. });
        if warning_owns_cause {
            current_state.current_height = state.current_height;
            current_state.target_height = state.target_height;
            current_state.phase = state.phase;
            return;
        }
        *current_state = state;
    });
}

fn update_follow_wait(
    readiness: &ComposedReadiness,
    canonical_tip: BlockId,
    observed_tip: Option<BlockId>,
    mempool_ready_gate: Option<&MempoolReadyGate>,
) {
    let waiting_for_mempool =
        mempool_ready_gate.is_some_and(|gate| !gate.admits_canonical_tip(canonical_tip));
    let reason = if waiting_for_mempool && observed_tip == Some(canonical_tip) {
        FollowWaitReason::MempoolHydrationAtTip
    } else {
        FollowWaitReason::CanonicalProgress
    };
    let upgrade_park = readiness.writer_upgrade_park();
    readiness.update_admission(|state| {
        if let ReadinessCause::Syncing { wait_reason, .. } = &mut state.cause {
            *wait_reason = Some(reason);
        } else if let Some(target) = observed_tip
            && matches!(state.cause, ReadinessCause::NodeUnavailable(_))
        {
            let current = canonical_tip.height.value();
            if let Some(park) = upgrade_park {
                // A held writer that sees its node again is still held, not
                // syncing toward the node's tip.
                *state = ReadinessState::upgrade_not_decodable(park, Some(current))
                    .with_phase(IngestPhase::FollowingTip);
                return;
            }
            let target = target.height.value();
            *state = ReadinessState::follow_syncing(
                reason,
                Some(u64::from(target.saturating_sub(current))),
                Some(current),
                Some(target),
            );
        } else if state.cause.permits_traffic()
            && waiting_for_mempool
            && state.cause.upgrade_not_decodable_detail().is_none()
        {
            state.cause = ReadinessCause::Syncing {
                lag_blocks: None,
                wait_reason: Some(reason),
            };
        }
    });
}

async fn wait_for_mempool_hydration_change(
    mempool_hydration_changes: &mut Option<MempoolReadyGate>,
) -> bool {
    match mempool_hydration_changes {
        Some(gate) => gate.changed().await.is_ok(),
        None => std::future::pending().await,
    }
}

fn record_fence_metrics(store: &RocksDbCanonicalStore, observed_tip: BlockId) {
    store.record_resource_gauges();
    let fence = store.event_fence();
    metrics::gauge!("zinder_ingest_canonical_chain_epoch").set(f64::from(
        u32::try_from(fence.chain_epoch_id().value()).unwrap_or(u32::MAX),
    ));
    metrics::gauge!("zinder_ingest_canonical_chain_event_sequence").set(f64::from(
        u32::try_from(fence.chain_event_sequence()).unwrap_or(u32::MAX),
    ));
    metrics::gauge!("zinder_ingest_canonical_tip_height")
        .set(f64::from(fence.visible_tip().height.value()));
    metrics::gauge!("zinder_ingest_canonical_lag_blocks").set(f64::from(
        observed_tip
            .height
            .value()
            .saturating_sub(fence.visible_tip().height.value()),
    ));
}

#[cfg(test)]
mod tests {
    mod live_history_proof_input {
        use zinder_core::{
            BlockHeight, BlockId, CommitmentTreeAccumulator, CommitmentTreeCheckpoint,
            CommitmentTreeFrontiers, Network,
        };
        use zinder_source::SourceBlock;
        use zinder_store::RawBlobRetention;
        use zinder_testkit::sample_regtest_upgrade_activations;

        use super::super::{CanonicalBlockRetention, PreparedLiveBlock, prepare_live_block};
        use crate::{
            artifact_builder::prepare_canonical_block_for_retention,
            writer::construction::compact_block_commitments,
        };

        type TestResult = Result<(), Box<dyn std::error::Error>>;

        fn regtest_block_1() -> Result<SourceBlock, Box<dyn std::error::Error>> {
            let fixture: serde_json::Value =
                serde_json::from_str(zinder_testkit::block_fixtures::Z3_REGTEST_BLOCK_1)?;
            let raw_hex = fixture
                .get("raw_block_hex")
                .and_then(serde_json::Value::as_str)
                .ok_or("fixture missing raw_block_hex")?;
            Ok(SourceBlock::from_raw_block_bytes(
                Network::ZcashRegtest,
                BlockHeight::new(1),
                hex::decode(raw_hex)?,
            )?)
        }

        /// Prepares Regtest block 1 on the genesis frontiers, with the node's
        /// checkpoint equal to the one derived from the block.
        fn prepare(
            block: &SourceBlock,
            retention: CanonicalBlockRetention,
        ) -> Result<(PreparedLiveBlock, CommitmentTreeCheckpoint), Box<dyn std::error::Error>>
        {
            let activations = sample_regtest_upgrade_activations();
            let genesis = CommitmentTreeCheckpoint::new(
                BlockId::new(BlockHeight::new(0), block.parent_hash),
                0,
                CommitmentTreeFrontiers::default(),
            );
            let commitments = compact_block_commitments(&prepare_canonical_block_for_retention(
                block,
                &activations,
                RawBlobRetention::None.into(),
            )?)?;
            let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
                BlockHeight::new(0),
                &genesis.frontiers,
                &activations,
            )?;
            accumulator.append_block_commitments(
                block.height,
                &commitments.sapling,
                &commitments.orchard,
                &commitments.ironwood,
            )?;
            let node_checkpoint = CommitmentTreeCheckpoint::new(
                BlockId::new(block.height, block.hash),
                block.block_time_seconds,
                accumulator.validated_frontiers()?,
            );
            let prepared =
                prepare_live_block(block, &genesis, &node_checkpoint, &activations, retention)?;
            Ok((prepared, node_checkpoint))
        }

        #[test]
        fn a_lean_proof_store_receives_checkpoint_roots_and_the_header_solution() -> TestResult {
            let block = regtest_block_1()?;
            let (prepared, node_checkpoint) = prepare(
                &block,
                CanonicalBlockRetention {
                    raw_blobs: RawBlobRetention::None,
                    light_client_proofs: true,
                },
            )?;
            let input = prepared
                .block
                .proof_input
                .as_deref()
                .ok_or("a proof store needs proof input")?;
            assert_eq!(
                input.roots,
                node_checkpoint
                    .frontiers
                    .final_note_commitment_roots(prepared.block_id)
            );
            assert_eq!(
                input.solution.as_deref(),
                crate::artifact_builder::tests::header_solution_bytes(&block.raw_block_bytes)
            );
            assert!(prepared.block.block_blob.is_none());
            Ok(())
        }

        #[test]
        fn a_full_proof_store_reads_the_solution_from_its_block_blob() -> TestResult {
            let block = regtest_block_1()?;
            let (prepared, _) = prepare(
                &block,
                CanonicalBlockRetention {
                    raw_blobs: RawBlobRetention::All,
                    light_client_proofs: true,
                },
            )?;
            let input = prepared
                .block
                .proof_input
                .as_deref()
                .ok_or("a proof store needs proof input")?;
            assert_eq!(input.solution, None);
            assert!(prepared.block.block_blob.is_some());
            Ok(())
        }

        #[test]
        fn a_store_without_proofs_receives_no_proof_input() -> TestResult {
            let block = regtest_block_1()?;
            for raw_blobs in [RawBlobRetention::None, RawBlobRetention::All] {
                let (prepared, _) = prepare(&block, raw_blobs.into())?;
                assert!(prepared.block.proof_input.is_none(), "{raw_blobs:?}");
            }
            Ok(())
        }
    }

    mod retained_history_check {
        use std::time::Duration;

        use zinder_core::BlockHeight;

        use super::super::{RetainedHistoryCheck, RetainedHistorySample, RetainedHistoryShortfall};

        fn passing(archive: bool) -> RetainedHistorySample {
            RetainedHistorySample {
                shortfall: None,
                sampled_at: tokio::time::Instant::now(),
                archive,
            }
        }

        #[tokio::test(start_paused = true)]
        async fn an_archive_answer_covers_commits_for_one_interval() {
            let mut check = RetainedHistoryCheck::due_now(Duration::from_secs(30));
            assert!(!check.archive_covers_commit(), "no answer yet");
            check.passed(&passing(true));
            assert!(check.archive_covers_commit());
            tokio::time::advance(Duration::from_secs(29)).await;
            assert!(check.archive_covers_commit());
            tokio::time::advance(Duration::from_secs(1)).await;
            assert!(!check.archive_covers_commit(), "the interval has passed");
        }

        #[tokio::test(start_paused = true)]
        async fn a_pruned_answer_never_covers_a_commit() {
            let mut check = RetainedHistoryCheck::due_now(Duration::from_secs(30));
            check.passed(&passing(true));
            check.passed(&passing(false));
            assert!(!check.archive_covers_commit());
        }

        #[tokio::test(start_paused = true)]
        async fn a_switch_or_failed_read_clears_the_archive_answer() {
            let mut check = RetainedHistoryCheck::due_now(Duration::from_secs(30));
            check.passed(&passing(true));
            check.require_now();
            assert!(!check.archive_covers_commit());
        }

        #[tokio::test(start_paused = true)]
        async fn a_holding_check_covers_no_commit() {
            let mut check = RetainedHistoryCheck::due_now(Duration::from_secs(30));
            check.passed(&passing(true));
            check.holding = Some(RetainedHistoryShortfall::StorageModeUnreported {
                required_recovery_floor: BlockHeight::new(1),
            });
            assert!(
                !check.archive_covers_commit(),
                "a holding check never covers a commit"
            );
        }
    }

    use std::{num::NonZeroU32, time::Duration};

    use tokio_util::sync::CancellationToken;

    use zinder_core::{
        BlockHash, BlockHeight, BlockId, ChainTipMetadata, CommitmentTreeCheckpoint,
        CommitmentTreeFrontiers, SUBTREE_LEAF_COUNT, ShieldedProtocol, SubtreeRootIndex,
        SubtreeRootRange,
    };

    use tokio::sync::{mpsc, oneshot};
    use zinder_core::{MempoolEvictionReason, TransactionId, UnixTimestampMillis};
    use zinder_store::{
        MempoolEvent, MempoolEventEnvelope, MempoolEventRetentionConfig,
        MempoolEventRetentionStepBudget,
    };

    use super::{
        CanonicalFollowError, CheckpointComponent, ControlInbox, ReplacementMemory, SourceError,
        await_follow_preparation_or_mempool_change, differing_checkpoint_component,
        follow_readiness, live_subtree_root_ranges, next_settled_height, publish_follow_readiness,
        replacement_window_tip, require_nonempty_replacement, update_follow_wait,
        wait_for_mempool_hydration_change,
    };
    use crate::{
        mempool_ready_channel,
        writer::control::{
            CanonicalControlCommand, WriterStatusContext, test_support::published_fixture_store,
        },
    };
    use zinder_runtime::{
        ComposedReadiness, FollowWaitReason, IngestPhase, Readiness, ReadinessCause,
        ReadinessInput, ReadinessState, UpstreamHealth, UpstreamNotReadyDetail,
    };

    /// Returns the runtime handle and the writer composition seeded with `admission`.
    fn writer_readiness(admission: ReadinessState) -> (Readiness, ComposedReadiness) {
        let readiness = Readiness::default();
        let composed = ComposedReadiness::new(readiness.clone(), &[]);
        composed.publish_admission(admission);
        (readiness, composed)
    }

    fn upstream_syncing() -> ReadinessCause {
        ReadinessCause::UpstreamNotReady(UpstreamNotReadyDetail {
            upstream_committed_height: Some(100),
            upstream_estimated_height: Some(4_000_000),
            upstream_verification_progress: Some(0.1),
            upstream_health: UpstreamHealth {
                source: std::borrow::Cow::Borrowed("zebra_ready_endpoint"),
                reason: std::borrow::Cow::Borrowed("syncing"),
            },
        })
    }

    /// While the follower waits, reads are answered and writes are held in
    /// arrival order. Held writes apply once the wait ends, and a held
    /// retention step still yields to canonical work before the next write.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn held_writes_apply_in_arrival_order_and_yield_after_a_retention_step()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::TempDir::new()?;
        let mut store = published_fixture_store(&temporary.path().join("canonical"))?;
        let (commands, receiver) = mpsc::channel(8);
        let mut control = ControlInbox::new(Some(receiver));
        let mut first_append = send_mempool_append(&commands, 1).await?;
        let (prune_reply, mut prune_outcome) = oneshot::channel();
        commands
            .send(CanonicalControlCommand::PruneMempoolEvents {
                now: UnixTimestampMillis::new(10_000),
                retention: MempoolEventRetentionConfig::new(
                    Some(Duration::from_millis(1)),
                    Some(Duration::from_millis(1)),
                ),
                budget: MempoolEventRetentionStepBudget::new(
                    NonZeroU32::new(1).ok_or("event budget is nonzero")?,
                    std::num::NonZeroU64::new(1_000_000).ok_or("byte budget is nonzero")?,
                ),
                reply: prune_reply,
            })
            .await?;
        let mut second_append = send_mempool_append(&commands, 2).await?;
        let (status_reply, mut status) = oneshot::channel();
        commands
            .send(CanonicalControlCommand::WriterStatus {
                reply: status_reply.into(),
            })
            .await?;

        control
            .serve_reads_until(
                &store,
                || WriterStatusContext::CONFIRMED,
                tokio::time::sleep(Duration::from_secs(1)),
            )
            .await;

        let status = status.try_recv()??;
        assert!(!status.tip_unconfirmed);
        assert!(first_append.try_recv().is_err());
        assert!(prune_outcome.try_recv().is_err());
        assert!(second_append.try_recv().is_err());

        let cancel = CancellationToken::new();
        control.drain(&mut store, WriterStatusContext::CONFIRMED, &cancel);
        assert_eq!(first_append.try_recv()??.event_sequence, 1);
        prune_outcome.try_recv()??;
        assert!(
            second_append.try_recv().is_err(),
            "a held retention step yields before the next held write"
        );

        control.drain(&mut store, WriterStatusContext::CONFIRMED, &cancel);
        assert_eq!(second_append.try_recv()??.event_sequence, 2);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn timed_out_mempool_append_does_not_commit_after_replay_read()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::writer::control::canonical_control_channel;

        let temporary = tempfile::TempDir::new()?;
        let mut store = published_fixture_store(&temporary.path().join("canonical"))?;
        let (canonical, commands) = canonical_control_channel();
        let mut control = ControlInbox::new(Some(commands));
        let single_event = MempoolEvent::Invalidated {
            transaction_id: TransactionId::from_bytes([1; 32]),
            reason: MempoolEvictionReason::Unknown,
        };
        let batch_event = MempoolEvent::Invalidated {
            transaction_id: TransactionId::from_bytes([2; 32]),
            reason: MempoolEvictionReason::Unknown,
        };

        let (single_outcome, batch_outcome, ()) = tokio::join!(
            canonical.append_mempool_event(single_event, UnixTimestampMillis::new(1_000)),
            canonical.append_mempool_events(vec![(batch_event, UnixTimestampMillis::new(1_001))]),
            control.serve_reads_until(
                &store,
                || WriterStatusContext::CONFIRMED,
                tokio::time::sleep(Duration::from_secs(61)),
            ),
        );
        assert!(single_outcome.is_err());
        assert!(batch_outcome.is_err());

        let page_size = NonZeroU32::new(4).ok_or("page size must be nonzero")?;
        let (replay_page, ()) = tokio::join!(
            canonical.mempool_event_page(None, page_size),
            control.serve_reads_until(
                &store,
                || WriterStatusContext::CONFIRMED,
                tokio::time::sleep(Duration::from_secs(1)),
            ),
        );
        assert_eq!(replay_page?, [] as [zinder_store::MempoolEventEnvelope; 0]);

        let cancel = CancellationToken::new();
        control.drain(&mut store, WriterStatusContext::CONFIRMED, &cancel);
        let (durable_page, ()) = tokio::join!(
            canonical.mempool_event_page(None, page_size),
            control.serve_reads_until(
                &store,
                || WriterStatusContext::CONFIRMED,
                tokio::time::sleep(Duration::from_secs(1)),
            ),
        );
        assert_eq!(
            durable_page?,
            [] as [zinder_store::MempoolEventEnvelope; 0],
            "abandoned mempool appends held during node waits must not commit after replay"
        );
        Ok(())
    }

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

    #[test]
    fn a_replacement_stops_at_the_reorg_window_and_leaves_the_rest_to_appends() {
        let settled = BlockHeight::new(500);
        assert_eq!(replacement_window_tip(settled, 100), BlockHeight::new(600));
        // The first append above a full window settles one block.
        assert_eq!(
            next_settled_height(BlockHeight::new(1), settled, BlockHeight::new(601), 100),
            BlockHeight::new(501)
        );
    }

    #[test]
    fn a_replacement_waits_until_the_node_serves_a_block_above_the_fork() {
        let at = BlockHeight::new;
        let refused = |first, replacement_tip, local_tip, observed_tip| {
            matches!(
                require_nonempty_replacement(at(first), at(replacement_tip), at(local_tip), at(observed_tip)),
                Err(CanonicalFollowError::Source(SourceError::BlockReorgDuringFetch { height, .. }))
                    if height == at(observed_tip)
            )
        };
        // The node rewound from 131 to 128 and has not mined the other branch.
        assert!(refused(129, 128, 131, 128));
        // A fork above the visible tip leaves nothing to replace.
        assert!(refused(132, 133, 131, 133));
        // Once the node serves a block at 129, the suffix holds it, also when
        // that block is the visible tip's height.
        assert!(require_nonempty_replacement(at(129), at(129), at(131), at(129)).is_ok());
        assert!(require_nonempty_replacement(at(131), at(131), at(131), at(131)).is_ok());
    }

    #[test]
    fn replacement_memory_counts_fetched_blocks_until_prepared() -> Result<(), &'static str> {
        let mut memory =
            ReplacementMemory::new(std::num::NonZeroU64::new(100).ok_or("budget is nonzero")?);
        memory.hold(60);
        memory.hold(40);
        assert!(!memory.exceeded());
        // Preparing the first fetched block releases its source bytes and
        // holds its prepared estimate instead.
        memory.release(60);
        memory.hold(61);
        assert_eq!(memory.held_bytes(), 101);
        assert!(memory.exceeded());
        Ok(())
    }

    #[test]
    fn ready_follow_observation_keeps_an_active_cursor_at_risk_warning() {
        let (readiness, composed) =
            writer_readiness(ReadinessState::cursor_at_risk(25, 168, Some(90)));

        publish_follow_readiness(
            &composed,
            ReadinessState::ready_with_target(Some(100), Some(100))
                .with_phase(IngestPhase::FollowingTip),
        );

        let report = readiness.report();
        assert!(matches!(
            report.cause,
            ReadinessCause::CursorAtRisk {
                oldest_retained_age_hours: 25,
                retention_hours: 168,
            }
        ));
        assert_eq!(report.current_height, Some(100));
        assert_eq!(report.target_height, Some(100));
        assert_eq!(report.phase, Some(IngestPhase::FollowingTip));
    }

    #[test]
    fn lag_derived_ready_keeps_probe_upstream_not_ready() {
        let (readiness, composed) =
            writer_readiness(ReadinessState::ready_with_target(Some(100), Some(100)));
        composed.publish_input(ReadinessInput::NodeSource, upstream_syncing());
        assert!(!readiness.report().is_ready);

        publish_follow_readiness(
            &composed,
            ReadinessState::ready_with_target(Some(101), Some(101))
                .with_phase(IngestPhase::FollowingTip),
        );

        let report = readiness.report();
        assert_eq!(report.cause.metric_label(), "upstream_not_ready");
        assert!(!report.is_ready);
        assert_eq!(report.current_height, Some(101));

        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        let report = readiness.report();
        assert!(report.is_ready);
        assert_eq!(report.target_height, Some(101));
    }

    #[test]
    fn cursor_at_risk_warning_returns_after_the_probe_recovers() {
        let (readiness, composed) =
            writer_readiness(ReadinessState::cursor_at_risk(25, 168, Some(90)));
        composed.publish_input(ReadinessInput::NodeSource, upstream_syncing());
        publish_follow_readiness(
            &composed,
            ReadinessState::ready_with_target(Some(100), Some(100))
                .with_phase(IngestPhase::FollowingTip),
        );
        assert_eq!(readiness.report().cause, upstream_syncing());

        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);

        let report = readiness.report();
        assert!(matches!(report.cause, ReadinessCause::CursorAtRisk { .. }));
        assert_eq!(report.current_height, Some(100));
        assert_eq!(report.target_height, Some(100));
    }

    #[test]
    fn lagging_follow_observation_replaces_a_cursor_at_risk_warning() {
        let (readiness, composed) =
            writer_readiness(ReadinessState::cursor_at_risk(25, 168, Some(90)));

        publish_follow_readiness(
            &composed,
            ReadinessState::syncing(Some(10), Some(90), Some(100))
                .with_phase(IngestPhase::FollowingTip),
        );

        assert!(matches!(
            readiness.report().cause,
            ReadinessCause::Syncing {
                lag_blocks: Some(10),
                ..
            }
        ));
    }

    fn block_id(height: u32, hash_tag: u8) -> BlockId {
        BlockId::new(
            BlockHeight::new(height),
            BlockHash::from_bytes([hash_tag; 32]),
        )
    }

    #[test]
    fn hydration_marker_does_not_make_a_syncing_canonical_writer_ready() {
        let (signal, gate) = mempool_ready_channel();
        signal.withdraw_certification();
        let canonical_tip = block_id(100, 1);

        let while_hydrating =
            follow_readiness(canonical_tip, Some(block_id(103, 2)), 0, Some(&gate));
        assert!(matches!(
            &while_hydrating.cause,
            ReadinessCause::Syncing {
                lag_blocks: Some(3),
                wait_reason: Some(FollowWaitReason::CanonicalProgress)
            }
        ));
        assert!(!while_hydrating.cause.permits_traffic());

        signal.certify_source_tip(canonical_tip, signal.observe_node_endpoint());
        let after_marker = follow_readiness(canonical_tip, Some(block_id(103, 2)), 0, Some(&gate));
        assert!(matches!(
            &after_marker.cause,
            ReadinessCause::Syncing {
                lag_blocks: Some(3),
                wait_reason: Some(FollowWaitReason::CanonicalProgress)
            }
        ));
        assert!(!after_marker.cause.permits_traffic());
    }

    #[test]
    fn a_gated_writer_requires_a_matching_node_tip_for_a_mempool_wait() {
        let (_signal, gate) = mempool_ready_channel();
        let canonical_tip = block_id(100, 1);
        for observed_tip in [Some(block_id(101, 2)), Some(block_id(100, 2)), None] {
            let state = follow_readiness(canonical_tip, observed_tip, 1, Some(&gate));
            assert_eq!(
                state.cause,
                ReadinessCause::Syncing {
                    lag_blocks: None,
                    wait_reason: Some(FollowWaitReason::CanonicalProgress),
                }
            );
        }
    }

    #[test]
    fn canonical_ready_requires_a_certified_mempool_generation() {
        let (signal, gate) = mempool_ready_channel();
        let canonical_tip = block_id(100, 2);

        let while_hydrating = follow_readiness(canonical_tip, Some(canonical_tip), 0, Some(&gate));
        assert!(matches!(
            &while_hydrating.cause,
            ReadinessCause::Syncing {
                lag_blocks: None,
                wait_reason: Some(FollowWaitReason::MempoolHydrationAtTip)
            }
        ));
        assert!(!while_hydrating.cause.permits_traffic());

        // A block arrives: canonical ingest commits it before the owner
        // certifies the replacement generation at the same tip.
        signal.certify_source_tip(block_id(99, 1), signal.observe_node_endpoint());
        let during_tip_transition =
            follow_readiness(canonical_tip, Some(canonical_tip), 0, Some(&gate));
        assert!(
            matches!(&during_tip_transition.cause, ReadinessCause::Ready),
            "block arrival must not withdraw ingest readiness"
        );

        signal.certify_source_tip(canonical_tip, signal.observe_node_endpoint());
        let after_current_marker =
            follow_readiness(canonical_tip, Some(canonical_tip), 0, Some(&gate));
        assert!(matches!(&after_current_marker.cause, ReadinessCause::Ready));
        assert!(after_current_marker.cause.permits_traffic());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn hydration_withdrawal_cancels_inflight_preparation_and_requires_fresh_observation() {
        let (signal, gate) = mempool_ready_channel();
        let mut hydration_changes = Some(gate.clone());
        let canonical_tip = block_id(100, 1);
        signal.certify_source_tip(canonical_tip, signal.observe_node_endpoint());
        assert!(wait_for_mempool_hydration_change(&mut hydration_changes).await);
        let (readiness, composed) = writer_readiness(
            ReadinessState::ready_with_target(Some(100), Some(100))
                .with_phase(IngestPhase::FollowingTip),
        );
        let (preparation_sender, preparation_receiver) = tokio::sync::oneshot::channel::<()>();

        let (preparation_outcome, ()) = tokio::join!(
            await_follow_preparation_or_mempool_change(
                preparation_receiver,
                &mut hydration_changes,
                &composed,
                canonical_tip,
            ),
            async {
                tokio::task::yield_now().await;
                signal.withdraw_certification();
            },
        );

        assert!(preparation_outcome.is_none());
        assert!(
            preparation_sender.send(()).is_err(),
            "the read-only canonical preparation must be dropped on withdrawal"
        );
        let withdrawn = readiness.report();
        assert!(matches!(
            withdrawn.cause,
            ReadinessCause::Syncing {
                lag_blocks: None,
                wait_reason: Some(FollowWaitReason::CanonicalProgress)
            }
        ));
        assert_eq!(withdrawn.current_height, Some(100));
        assert_eq!(withdrawn.target_height, Some(100));
        assert_eq!(withdrawn.phase, Some(IngestPhase::FollowingTip));

        signal.certify_source_tip(canonical_tip, signal.observe_node_endpoint());
        let interrupted_by_rehydration = await_follow_preparation_or_mempool_change(
            std::future::ready(()),
            &mut hydration_changes,
            &composed,
            canonical_tip,
        )
        .await;

        assert!(
            interrupted_by_rehydration.is_none(),
            "snapshot completion must restart canonical observation instead of restoring stale Ready"
        );
        assert!(matches!(
            readiness.report().cause,
            ReadinessCause::Syncing { .. }
        ));

        let fresh_observation = await_follow_preparation_or_mempool_change(
            std::future::ready(()),
            &mut hydration_changes,
            &composed,
            canonical_tip,
        )
        .await;
        assert!(fresh_observation.is_some());
    }

    /// Withdrawing an already withdrawn certification never cancels canonical
    /// preparation.
    ///
    /// A mempool source that keeps failing to reconnect withdraws on every
    /// attempt, and the node request in flight must be allowed to fail for
    /// the node failover to count it.
    #[tokio::test(flavor = "current_thread")]
    async fn repeated_withdrawals_do_not_interrupt_inflight_preparation() {
        let (signal, gate) = mempool_ready_channel();
        let mut hydration_changes = Some(gate.clone());
        let (_readiness, composed) = writer_readiness(
            ReadinessState::syncing(None, Some(100), None).with_phase(IngestPhase::FollowingTip),
        );
        let (preparation_sender, preparation_receiver) = tokio::sync::oneshot::channel::<u8>();

        let (preparation_outcome, ()) = tokio::join!(
            await_follow_preparation_or_mempool_change(
                preparation_receiver,
                &mut hydration_changes,
                &composed,
                block_id(100, 1),
            ),
            async {
                for _ in 0..3 {
                    signal.withdraw_certification();
                    tokio::task::yield_now().await;
                }
                let _ = preparation_sender.send(7);
            },
        );

        assert_eq!(preparation_outcome, Some(Ok(7)));
    }

    #[test]
    fn hydration_withdrawal_preserves_canonical_non_ready_authority() {
        let (_signal, gate) = mempool_ready_channel();
        let canonical_syncing = ReadinessState::follow_syncing(
            FollowWaitReason::CanonicalProgress,
            Some(3),
            Some(100),
            Some(103),
        );
        let (readiness, composed) = writer_readiness(canonical_syncing.clone());
        let canonical_tip = block_id(100, 1);

        update_follow_wait(&composed, canonical_tip, None, Some(&gate));

        let report = readiness.report();
        assert_eq!(report.cause, canonical_syncing.cause);
        assert_eq!(report.current_height, canonical_syncing.current_height);
        assert_eq!(report.target_height, canonical_syncing.target_height);
        assert_eq!(report.phase, canonical_syncing.phase);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn hydration_watch_interrupts_at_tip_wait_on_each_transition() {
        let (signal, gate) = mempool_ready_channel();
        let canonical_tip = block_id(100, 1);
        signal.certify_source_tip(canonical_tip, signal.observe_node_endpoint());

        let (withdraw_sender, withdraw_receiver) = tokio::sync::oneshot::channel();
        let mut hydration_changes = Some(gate.clone());
        tokio::spawn(async move {
            let woke_for_hydration_change = tokio::select! {
                changed = wait_for_mempool_hydration_change(&mut hydration_changes) => changed,
                () = std::future::pending::<()>() => false,
            };
            let _ = withdraw_sender.send(woke_for_hydration_change);
        });
        tokio::task::yield_now().await;
        signal.withdraw_certification();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), withdraw_receiver)
                .await
                .ok()
                .and_then(Result::ok),
            Some(true),
            "a reconnect must interrupt the at-tip wait instead of waiting for the poll delay"
        );
        let withdrawn = follow_readiness(canonical_tip, Some(canonical_tip), 0, Some(&gate));
        assert!(matches!(&withdrawn.cause, ReadinessCause::Syncing { .. }));

        let (rehydration_sender, rehydration_receiver) = tokio::sync::oneshot::channel();
        let mut hydration_changes = Some(gate.clone());
        tokio::spawn(async move {
            let woke_for_hydration_change = tokio::select! {
                changed = wait_for_mempool_hydration_change(&mut hydration_changes) => changed,
                () = std::future::pending::<()>() => false,
            };
            let _ = rehydration_sender.send(woke_for_hydration_change);
        });
        tokio::task::yield_now().await;
        signal.certify_source_tip(canonical_tip, signal.observe_node_endpoint());
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), rehydration_receiver)
                .await
                .ok()
                .and_then(Result::ok),
            Some(true),
            "snapshot completion must interrupt the wait so canonical state is observed again"
        );
        let after_fresh_observation =
            follow_readiness(canonical_tip, Some(canonical_tip), 0, Some(&gate));
        assert!(matches!(
            &after_fresh_observation.cause,
            ReadinessCause::Ready
        ));
    }

    #[test]
    fn checkpoint_comparison_names_the_first_differing_part() {
        let checkpoint = |block: BlockId, block_time_seconds| {
            CommitmentTreeCheckpoint::new(
                block,
                block_time_seconds,
                CommitmentTreeFrontiers::default(),
            )
        };
        let derived = checkpoint(block_id(3, 1), 10);

        assert_eq!(differing_checkpoint_component(&derived, &derived), None);
        assert_eq!(
            differing_checkpoint_component(&derived, &checkpoint(block_id(3, 2), 11)),
            Some(CheckpointComponent::BlockIdentity)
        );
        assert_eq!(
            differing_checkpoint_component(&derived, &checkpoint(block_id(3, 1), 11)),
            Some(CheckpointComponent::BlockTime)
        );
    }

    #[test]
    fn settlement_advances_one_block_only_after_the_next_tip_exceeds_window_two() {
        let first_retained = BlockHeight::new(1);
        let settled = BlockHeight::new(1);

        assert_eq!(
            next_settled_height(first_retained, settled, BlockHeight::new(3), 2),
            settled
        );
        assert_eq!(
            next_settled_height(first_retained, settled, BlockHeight::new(4), 2),
            BlockHeight::new(2)
        );
    }

    #[test]
    fn live_ranges_fetch_only_newly_completed_subtrees() -> Result<(), Box<dyn std::error::Error>> {
        let previous = ChainTipMetadata::new(SUBTREE_LEAF_COUNT * 2 + 9, SUBTREE_LEAF_COUNT, 0);
        let next = ChainTipMetadata::new(SUBTREE_LEAF_COUNT * 4, SUBTREE_LEAF_COUNT * 2 + 1, 12);

        assert_eq!(
            live_subtree_root_ranges(previous, next)?,
            vec![
                SubtreeRootRange::new(
                    ShieldedProtocol::Sapling,
                    SubtreeRootIndex::new(2),
                    NonZeroU32::new(2).ok_or("Sapling range must be nonzero")?,
                ),
                SubtreeRootRange::new(
                    ShieldedProtocol::Orchard,
                    SubtreeRootIndex::new(1),
                    NonZeroU32::new(1).ok_or("Orchard range must be nonzero")?,
                ),
            ]
        );
        Ok(())
    }

    #[test]
    fn live_ranges_reject_completed_subtree_regression() {
        let outcome = live_subtree_root_ranges(
            ChainTipMetadata::new(SUBTREE_LEAF_COUNT, 0, 0),
            ChainTipMetadata::empty(),
        );

        assert!(outcome.is_err());
    }
}
