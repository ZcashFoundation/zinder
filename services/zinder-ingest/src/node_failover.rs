//! Ingest failover across the ordered node list.
//!
//! `[node]` is position 0 and `[node_fallbacks.N]` is position `N`. Ingest
//! reads from one active endpoint through a [`NodeSet`]. A standby monitor
//! evaluates the other endpoints in the background, and the canonical
//! follower switches between follow iterations, so every read that prepares
//! one block reaches one endpoint. There is no timed failback: a later switch
//! walks positions from 0 again, and a restart starts at position 0.
//!
//! See [ADR-0007](../../../docs/adrs/0007-node-failure-recovery-and-transport-policy.md)
//! for the switch rule and
//! [ADR-0008](../../../docs/adrs/0008-consensus-parameters-from-the-node.md)
//! for the activation-table rule.

mod admission;
mod monitor;

use std::{
    fmt,
    num::NonZeroU32,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use futures_util::{Stream, StreamExt as _, stream::FuturesOrdered};
use parking_lot::Mutex;
use tokio::sync::watch;
use zinder_core::{BlockHash, BlockHeight, BlockId, NetworkUpgradeActivations};
use zinder_postgres::PostgresFeeCommitFence;
use zinder_runtime::{ActiveNodeEndpoint, ComposedReadiness, ReadinessCause, ReadinessInput};
use zinder_source::{
    NodeSet, NodeSetSwitch, NodeSource, NodeStorageMode, SourceError, SourceFailureClass,
};

use crate::{RetainedHistoryRequirement, RetainedHistoryVerdict};

pub use admission::{
    AdmittedEndpoint, EndpointAdmission, EndpointExclusion, NoNodeEndpointAdmitted,
    NodeEndpointAdmissions, REQUIRED_INGEST_NODE_CAPABILITIES, check_single_endpoint_genesis,
    check_single_endpoint_retained_history, missing_required_capability,
};
pub use monitor::{NodeEndpointMonitor, spawn_node_endpoint_monitor};

/// Thresholds that decide when ingest leaves its active endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeFailoverPolicy {
    /// Consecutive follower recoveries of one transport class,
    /// `node_unreachable` or `stream_disconnected`, that switch endpoints.
    pub transport_failures_before_switch: NonZeroU32,
    /// How long the active endpoint reports not ready before a switch.
    pub upstream_not_ready_before_switch: Duration,
    /// Cadence of the standby evaluation of every endpoint.
    pub standby_evaluation_interval: Duration,
    /// Longest the follower waits for a candidate's tip before skipping it.
    pub switch_check_timeout: Duration,
}

impl Default for NodeFailoverPolicy {
    fn default() -> Self {
        Self {
            transport_failures_before_switch: NonZeroU32::MIN.saturating_add(2),
            upstream_not_ready_before_switch: Duration::from_mins(5),
            standby_evaluation_interval: Duration::from_millis(
                zinder_source::DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS,
            ),
            switch_check_timeout: Duration::from_secs(5),
        }
    }
}

impl NodeFailoverPolicy {
    /// Returns whether a streak of follower recoveries switches endpoints.
    ///
    /// Only transport failures switch. A protocol mismatch, malformed
    /// payload, missing capability, or configuration failure stays on the
    /// endpoint: switching would pick whichever node's answer parses, and
    /// could hide a Zinder defect.
    #[must_use]
    pub fn switches_after_failures(
        self,
        failure_class: SourceFailureClass,
        consecutive_same_class: u32,
    ) -> bool {
        is_transport_failure(failure_class)
            && consecutive_same_class >= self.transport_failures_before_switch.get()
    }

    /// Returns whether the active endpoint has reported not ready for long
    /// enough to switch.
    #[must_use]
    pub fn switches_after_unready(self, not_ready_for: Option<Duration>) -> bool {
        not_ready_for.is_some_and(|duration| duration >= self.upstream_not_ready_before_switch)
    }

    /// Longest one endpoint's standby evaluation may take before the monitor
    /// records it as unreachable.
    fn evaluation_timeout(self) -> Duration {
        self.standby_evaluation_interval
            .max(self.switch_check_timeout)
    }

    /// Age past which a standby evaluation no longer qualifies a candidate.
    ///
    /// Two evaluations of an endpoint that keeps answering are at most one
    /// interval and two evaluation timeouts apart, whatever the other
    /// endpoints do, so this bound only expires evaluations of an endpoint
    /// that stopped answering.
    fn evaluation_max_age(self) -> Duration {
        self.evaluation_timeout().saturating_mul(4)
    }
}

pub(crate) const fn is_transport_failure(failure_class: SourceFailureClass) -> bool {
    matches!(
        failure_class,
        SourceFailureClass::NodeUnreachable | SourceFailureClass::StreamDisconnected
    )
}

/// Why an endpoint that answered cannot take over now.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum IneligibleReason {
    /// The endpoint reports that it is not synchronized.
    NotReady,
    /// The endpoint's tip is below ingest's visible tip.
    Lagging,
    /// The endpoint's chain differs from ingest's at or below the settled
    /// tip, so following it would park the writer.
    DivergedAtOrBelowSettlement,
    /// The endpoint does not serve the fixed build-tip block at its height.
    BuildTipMismatch,
    /// The endpoint answered with a response that violated the wire contract.
    ProtocolMismatch,
    /// The endpoint answered with undecodable data.
    MalformedResponse,
    /// The endpoint answered with evidence it cannot serve this store, such
    /// as retained history short of the recovery floor or another activation
    /// table.
    Refused(EndpointExclusion),
    /// The endpoint advertises other value-pool capabilities than the
    /// endpoint ingest started on, which would change ingest-control's
    /// advertised capabilities.
    CapabilityMismatch,
}

impl IneligibleReason {
    /// Stable label used in logs.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::NotReady => "not_ready",
            Self::Lagging => "lagging",
            Self::DivergedAtOrBelowSettlement => "diverged_at_or_below_settlement",
            Self::BuildTipMismatch => "build_tip_mismatch",
            Self::ProtocolMismatch => "protocol_mismatch",
            Self::MalformedResponse => "malformed",
            Self::Refused(exclusion) => exclusion.label(),
            Self::CapabilityMismatch => "capability_mismatch",
        }
    }
}

/// Standing of one endpoint as the failover last observed it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum NodeEndpointState {
    /// Ingest reads from this endpoint.
    Active,
    /// Not evaluated yet.
    Pending,
    /// Ready, at or past ingest's tip, and holding ingest's visible tip.
    Standby,
    /// Ready and at or past ingest's tip, on another branch above the settled
    /// tip. Chosen only when no [`Self::Standby`] endpoint exists.
    StandbyDiverged,
    /// Answered, but cannot take over now.
    Ineligible(IneligibleReason),
    /// Did not answer its last evaluation.
    Unreachable,
    /// Refused at startup until ingest restarts.
    Excluded(EndpointExclusion),
}

impl NodeEndpointState {
    /// Every metric label, in the order the state gauge reports them.
    pub const METRIC_LABELS: &'static [&'static str] = &[
        "active",
        "pending",
        "standby",
        "standby_diverged",
        "ineligible",
        "unreachable",
        "excluded",
    ];

    /// Label of the `state` dimension of `zinder_ingest_node_endpoint_state`.
    #[must_use]
    pub const fn metric_label(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Pending => "pending",
            Self::Standby => "standby",
            Self::StandbyDiverged => "standby_diverged",
            Self::Ineligible(_) => "ineligible",
            Self::Unreachable => "unreachable",
            Self::Excluded(_) => "excluded",
        }
    }
}

fn standby_source_error(error: &SourceError) -> NodeEndpointState {
    let class = error.upstream_classification();
    if class == SourceFailureClass::ProtocolMismatch {
        NodeEndpointState::Ineligible(IneligibleReason::ProtocolMismatch)
    } else if class == SourceFailureClass::Malformed {
        NodeEndpointState::Ineligible(IneligibleReason::MalformedResponse)
    } else {
        NodeEndpointState::Unreachable
    }
}

/// One completed switch of the active endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeEndpointSwitch {
    /// Position ingest read from before the switch.
    pub from_position: usize,
    /// Position ingest reads from after the switch.
    pub to_position: usize,
    /// Trigger label: `node_unreachable`, `stream_disconnected`, or
    /// `upstream_not_ready`.
    pub failure_class: &'static str,
    /// Whether the new endpoint holds another branch above the settled tip.
    /// Otherwise its final switch check found the visible tip block on it.
    pub diverged_above_settlement: bool,
}

/// Handle the canonical writer consults to switch node endpoints.
///
/// Cloning is cheap. Build it with [`NodeFailover::new`] and pass it in
/// [`crate::CanonicalFollowConfig::node_failover`].
#[derive(Clone)]
pub struct NodeFailover {
    shared: Arc<dyn EndpointSwitching>,
}

impl fmt::Debug for NodeFailover {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NodeFailover")
            .field("active_position", &self.active_position())
            .finish_non_exhaustive()
    }
}

impl NodeFailover {
    /// Builds the writer's failover handle and the follower's standby monitor that
    /// feeds it, starting on the endpoint `admissions` selected.
    ///
    /// When `gates_node_source_input` is set, `[node.health]` gates readiness,
    /// so a switch resets the [`ReadinessInput::NodeSource`] input to
    /// `starting` until the probe observes the new endpoint.
    #[must_use]
    pub fn new<Endpoint>(
        nodes: NodeSet<Endpoint>,
        switch: NodeSetSwitch<Endpoint>,
        admissions: &NodeEndpointAdmissions,
        policy: NodeFailoverPolicy,
        readiness: FailoverReadiness,
    ) -> (Self, NodeEndpointMonitor<Endpoint>)
    where
        Endpoint: NodeSource,
    {
        // Position 0 is already active when `[node]` was admitted.
        let _switched = switch.switch_to(admissions.active_position());
        let records = admissions
            .verdicts()
            .map(|(position, verdict)| {
                EndpointRecord::from_admission(position, admissions, verdict)
            })
            .collect();
        let shared = Arc::new(FailoverShared {
            nodes,
            switch,
            fee_commit: Arc::default(),
            policy,
            readiness,
            genesis_hash: admissions.genesis_hash(),
            startup_retained_history: admissions.retained_history(),
            value_pool_capabilities: admissions
                .active()
                .map_or_default(|active| ValuePoolCapabilities::of(active.capabilities)),
            fence: watch::Sender::new(None),
            admitted_activations: watch::Sender::new(None),
            board: Mutex::new(FailoverBoard {
                records,
                evaluations_applied: 0,
                failed_switch_after: None,
                schedule_generation: 0,
            }),
        });
        shared.publish_active_position();
        (
            Self {
                shared: Arc::clone(&shared) as Arc<dyn EndpointSwitching>,
            },
            NodeEndpointMonitor::new(shared),
        )
    }

    pub(crate) fn fee_commit(&self) -> &Arc<PostgresFeeCommitFence> {
        self.shared.fee_commit()
    }

    /// Position ingest reads from now.
    #[must_use]
    pub fn active_position(&self) -> usize {
        self.shared.active_position()
    }

    /// Standing of every endpoint, in position order.
    #[must_use]
    pub fn endpoint_states(&self) -> Vec<NodeEndpointState> {
        self.shared.endpoint_states()
    }

    pub(crate) fn observe_fence(
        &self,
        local_tip: BlockId,
        settled_tip: BlockId,
        required_recovery_floor: BlockHeight,
    ) {
        self.shared.observe_fence(FenceTips {
            local_tip,
            settled_tip,
            required_recovery_floor,
        });
    }

    pub(crate) fn observe_admitted_activations(&self, activations: Arc<NetworkUpgradeActivations>) {
        self.shared.observe_admitted_activations(activations);
    }

    pub(crate) fn observe_canonical_epoch(
        &self,
        epoch: zinder_core::ChainEpoch,
        reorg_policy: zinder_store::CanonicalReorgPolicy,
        first_retained_height: BlockHeight,
    ) {
        self.observe_fence(
            BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
            BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash),
            crate::required_recovery_floor(
                epoch.settled_tip_height,
                reorg_policy.reorg_window_blocks(),
                first_retained_height,
            ),
        );
    }

    pub(crate) async fn switch_after_failures(
        &self,
        failure_class: SourceFailureClass,
        consecutive_same_class: u32,
    ) -> Option<NodeEndpointSwitch> {
        if !self
            .shared
            .policy()
            .switches_after_failures(failure_class, consecutive_same_class)
        {
            return None;
        }
        self.shared.switch_away(failure_class.label()).await
    }

    pub(crate) async fn switch_during_construction(
        &self,
        build_tip: BlockId,
        activations: &NetworkUpgradeActivations,
        class: SourceFailureClass,
        failed_positions: &mut Vec<usize>,
    ) -> Option<BlockHeight> {
        failed_positions.push(self.active_position());
        self.shared
            .switch_for_build_tip(build_tip, activations, class.label(), failed_positions)
            .await
    }

    pub(crate) async fn switch_after_unready(&self) -> Option<NodeEndpointSwitch> {
        if !self
            .shared
            .policy()
            .switches_after_unready(self.shared.active_not_ready_for())
        {
            return None;
        }
        self.shared.switch_away(UPSTREAM_NOT_READY_TRIGGER).await
    }
}

const UPSTREAM_NOT_READY_TRIGGER: &str = "upstream_not_ready";

/// Readiness handles a switch updates.
#[derive(Clone, Debug)]
pub struct FailoverReadiness {
    /// The writer's composed readiness.
    pub readiness: ComposedReadiness,
    /// Whether `[node.health]` gates readiness through
    /// [`ReadinessInput::NodeSource`].
    pub gates_node_source_input: bool,
}

/// Erases the endpoint type so the follower's configuration stays concrete.
#[async_trait]
trait EndpointSwitching: Send + Sync {
    fn fee_commit(&self) -> &Arc<PostgresFeeCommitFence>;
    fn policy(&self) -> NodeFailoverPolicy;
    fn active_position(&self) -> usize;
    fn endpoint_states(&self) -> Vec<NodeEndpointState>;
    fn observe_fence(&self, fence: FenceTips);
    fn observe_admitted_activations(&self, activations: Arc<NetworkUpgradeActivations>);
    fn active_not_ready_for(&self) -> Option<Duration>;
    async fn switch_away(&self, failure_class: &'static str) -> Option<NodeEndpointSwitch>;
    async fn switch_for_build_tip(
        &self,
        build_tip: BlockId,
        activations: &NetworkUpgradeActivations,
        failure_class: &'static str,
        failed_positions: &[usize],
    ) -> Option<BlockHeight>;
}

/// The follower's fence that candidates are compared with.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FenceTips {
    local_tip: BlockId,
    settled_tip: BlockId,
    /// Lowest height a candidate must retain, derived from the follower's
    /// store so a raised reorg window is reflected.
    required_recovery_floor: BlockHeight,
}

impl FenceTips {
    fn of_store(store: &zinder_store::CanonicalReadyStoreSummary) -> Self {
        Self {
            local_tip: store.visible_tip(),
            settled_tip: store.settled_tip(),
            required_recovery_floor: crate::required_recovery_floor(
                store.settled_tip().height,
                store.reorg_policy().reorg_window_blocks(),
                store.first_retained_height(),
            ),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct ValuePoolCapabilities {
    chain_value_pools: bool,
    block_value_pool_balances: bool,
}

impl ValuePoolCapabilities {
    fn of(capabilities: zinder_source::NodeCapabilities) -> Self {
        Self {
            chain_value_pools: capabilities
                .supports(zinder_source::NodeCapability::ChainValuePools),
            block_value_pool_balances: capabilities
                .supports(zinder_source::NodeCapability::BlockValuePoolBalances),
        }
    }
}

struct FailoverShared<Endpoint> {
    nodes: NodeSet<Endpoint>,
    switch: NodeSetSwitch<Endpoint>,
    // A switch and a fee COMMIT have a single order, even at the same tip.
    fee_commit: Arc<PostgresFeeCommitFence>,
    policy: NodeFailoverPolicy,
    readiness: FailoverReadiness,
    genesis_hash: BlockHash,
    /// Retained history startup admission required, which candidates meet
    /// until the follower publishes its first fence.
    startup_retained_history: RetainedHistoryRequirement,
    value_pool_capabilities: ValuePoolCapabilities,
    /// The follower's fence, which candidates are compared with. `None`
    /// until the follower's first iteration publishes it.
    fence: watch::Sender<Option<FenceTips>>,
    /// The canonical store's latest admitted activation schedule and its
    /// board generation, updated when the writer admits a new revision at
    /// runtime.
    admitted_activations: watch::Sender<Option<(u64, Arc<NetworkUpgradeActivations>)>>,
    board: Mutex<FailoverBoard>,
}

struct FailoverBoard {
    records: Vec<EndpointRecord>,
    /// Standby evaluations the monitor has applied since ingest started.
    evaluations_applied: u64,
    /// `evaluations_applied` when the last switch attempt failed. Until the
    /// monitor applies another evaluation, the board cannot offer a better
    /// candidate, so a follower looping at its tip neither repeats the
    /// attempt nor logs it again.
    failed_switch_after: Option<u64>,
    /// Incremented whenever the writer admits a revised activation schedule so
    /// in-flight monitor observations taken against an older table are
    /// discarded before touching the board.
    schedule_generation: u64,
}

#[derive(Clone, Debug)]
struct EndpointRecord {
    excluded: Option<EndpointExclusion>,
    state: NodeEndpointState,
    evaluation: Option<CandidateEvaluation>,
    not_ready_since: Option<Instant>,
}

impl EndpointRecord {
    fn from_admission(
        position: usize,
        admissions: &NodeEndpointAdmissions,
        verdict: &EndpointAdmission,
    ) -> Self {
        let (excluded, state) = match verdict {
            EndpointAdmission::Excluded(exclusion) => {
                (Some(*exclusion), NodeEndpointState::Excluded(*exclusion))
            }
            EndpointAdmission::Admitted(_) if position == admissions.active_position() => {
                (None, NodeEndpointState::Active)
            }
            EndpointAdmission::Admitted(_) | EndpointAdmission::Deferred => {
                (None, NodeEndpointState::Pending)
            }
            EndpointAdmission::Unreachable(error) => (None, standby_source_error(error)),
            EndpointAdmission::Ineligible(reason) => (None, NodeEndpointState::Ineligible(*reason)),
        };
        Self {
            excluded,
            state,
            evaluation: None,
            not_ready_since: None,
        }
    }
}

/// Standby evidence that a candidate can take over.
#[derive(Clone, Copy, Debug)]
struct CandidateEvaluation {
    diverged: bool,
    observed_at: Instant,
}

impl<Endpoint> FailoverShared<Endpoint>
where
    Endpoint: NodeSource,
{
    fn publish_active_position(&self) {
        let active_position = self.nodes.active_position();
        self.readiness
            .readiness
            .runtime_readiness()
            .set_active_node(Some(ActiveNodeEndpoint {
                position: u32::try_from(active_position).unwrap_or(u32::MAX),
            }));
        for (position, _) in self.nodes.endpoints() {
            metrics::gauge!(
                "zinder_ingest_node_endpoint_active",
                "position" => position.to_string()
            )
            .set(if position == active_position {
                1.0
            } else {
                0.0
            });
        }
        let mut board = self.board.lock();
        board.failed_switch_after = None;
        for (position, record) in board.records.iter_mut().enumerate() {
            if position == active_position {
                record.state = NodeEndpointState::Active;
                record.evaluation = None;
                record.not_ready_since = None;
            } else if record.state == NodeEndpointState::Active {
                record.state = NodeEndpointState::Pending;
                record.not_ready_since = None;
            }
        }
        record_state_metrics(&board.records);
    }

    /// Candidates in the order a switch tries them: endpoints holding the
    /// local tip first, then diverged ones, each in position order.
    fn ranked_candidates(&self) -> Vec<(usize, CandidateEvaluation)> {
        let active_position = self.nodes.active_position();
        let max_age = self.policy.evaluation_max_age();
        let mut candidates = self
            .board
            .lock()
            .records
            .iter()
            .enumerate()
            .filter(|(position, record)| {
                *position != active_position
                    && record.excluded.is_none()
                    && matches!(
                        record.state,
                        NodeEndpointState::Standby | NodeEndpointState::StandbyDiverged
                    )
            })
            .filter_map(|(position, record)| {
                record
                    .evaluation
                    .filter(|evaluation| evaluation.observed_at.elapsed() <= max_age)
                    .map(|evaluation| (position, evaluation))
            })
            .collect::<Vec<_>>();
        candidates.sort_by_key(|(position, evaluation)| (evaluation.diverged, *position));
        candidates
    }

    /// Rechecks a candidate within one bounded wait: it must still report
    /// ready, its tip must still reach the visible tip, the block it holds at
    /// the visible tip, or at the settled tip for a diverged candidate, must
    /// still match, and its retained history must still reach the
    /// follower's recovery floor.
    ///
    /// A candidate can prune past the floor after its last standby
    /// evaluation, so a switch never activates it on that evaluation alone.
    async fn confirm_candidate(&self, position: usize, evaluation: CandidateEvaluation) -> bool {
        let Some(endpoint) = self.nodes.endpoint(position) else {
            return false;
        };
        let Some(fence) = *self.fence.borrow() else {
            return false;
        };
        let check = async {
            if !monitor::readiness_of(endpoint).await? {
                return Ok(Some(IneligibleReason::NotReady.label()));
            }
            let tip = endpoint.tip_id().await?;
            if tip.height < fence.local_tip.height {
                return Ok(Some(IneligibleReason::Lagging.label()));
            }
            let expected = if evaluation.diverged {
                fence.settled_tip
            } else {
                fence.local_tip
            };
            let held = endpoint.fetch_block_at(expected.height).await?;
            if held.hash != expected.hash {
                return Ok(Some("chain_changed_since_evaluation"));
            }
            let storage_mode = endpoint.fetch_storage_mode().await?;
            Ok::<_, zinder_source::SourceError>(
                match RetainedHistoryRequirement::RecoveryFloor(fence.required_recovery_floor)
                    .verdict(storage_mode)
                {
                    RetainedHistoryVerdict::Covered => None,
                    RetainedHistoryVerdict::Shortfall(shortfall) => Some(shortfall.label()),
                    RetainedHistoryVerdict::PrunedWithoutStore
                    | RetainedHistoryVerdict::Unreported => Some("storage_mode_unreported"),
                },
            )
        };
        match tokio::time::timeout(self.policy.switch_check_timeout, check).await {
            Ok(Ok(None)) => true,
            Ok(Ok(Some(reason))) => {
                log_skipped_candidate(position, reason);
                false
            }
            Ok(Err(error)) => {
                let reason =
                    if let NodeEndpointState::Ineligible(reason) = standby_source_error(&error) {
                        reason.label()
                    } else {
                        "unreachable"
                    };
                tracing::warn!(
                    target: "zinder::ingest",
                    event = "node_endpoint_skipped",
                    position,
                    reason,
                    %error,
                    "node endpoint failed the final switch check"
                );
                false
            }
            Err(_elapsed) => {
                log_skipped_candidate(position, "switch_check_timeout");
                false
            }
        }
    }

    async fn check_construction_candidate(
        &self,
        endpoint: &Endpoint,
        build_tip: BlockId,
        activations: &NetworkUpgradeActivations,
    ) -> Result<BlockHeight, NodeEndpointState> {
        let refused = |reason| NodeEndpointState::Ineligible(reason);
        monitor::check_candidate_admission(
            self,
            endpoint,
            activations,
            RetainedHistoryRequirement::Archive,
        )
        .await?;
        // A standby can advertise historical bodies while it reports pruned
        // storage, so construction reads the storage mode itself and accepts
        // only an archive.
        let storage_mode = endpoint
            .fetch_storage_mode()
            .await
            .map_err(|error| standby_source_error(&error))?;
        if storage_mode != NodeStorageMode::Archive {
            let exclusion = if matches!(
                storage_mode,
                NodeStorageMode::Pruned { .. } | NodeStorageMode::PrunedHorizonUnverifiable
            ) {
                EndpointExclusion::Pruned
            } else {
                EndpointExclusion::CapabilityMissing(
                    zinder_source::NodeCapability::HistoricalBlockBodies,
                )
            };
            return Err(refused(IneligibleReason::Refused(exclusion)));
        }
        let tip = endpoint
            .tip_id()
            .await
            .map_err(|error| standby_source_error(&error))?;
        if tip.height < build_tip.height {
            return Err(refused(IneligibleReason::Lagging));
        }
        let held = endpoint
            .fetch_block_at(build_tip.height)
            .await
            .map_err(|error| {
                if matches!(
                    error,
                    SourceError::BlockUnavailable { .. }
                        | SourceError::BlockReorgDuringFetch { .. }
                ) {
                    refused(IneligibleReason::BuildTipMismatch)
                } else {
                    standby_source_error(&error)
                }
            })?;
        if held.height != build_tip.height
            || held.hash != build_tip.hash
            || held.network != activations.network()
        {
            return Err(refused(IneligibleReason::BuildTipMismatch));
        }
        Ok(tip.height)
    }

    async fn select_confirmed_candidate<Evidence>(
        &self,
        mut confirmations: impl Stream<Item = (usize, Option<(bool, Evidence)>)> + Unpin,
        failure_class: &'static str,
    ) -> Result<Option<(NodeEndpointSwitch, Evidence)>, ()> {
        let from_position = self.nodes.active_position();
        while let Some((position, confirmed)) = confirmations.next().await {
            if let Some((diverged, evidence)) = confirmed {
                let switched = self
                    .fee_commit
                    .try_activate(|| {
                        self.switch
                            .switch_to_with(position, || self.reset_node_source_input())
                    })
                    .ok_or(())?;
                if switched {
                    return Ok(Some((
                        self.complete_switch(from_position, position, failure_class, diverged),
                        evidence,
                    )));
                }
            }
        }
        Ok(None)
    }

    /// Resets the gated [`ReadinessInput::NodeSource`] input to `starting`
    /// for the endpoint a switch makes active.
    ///
    /// It runs as part of the switch, before the upstream health probe can
    /// observe it, so the probe's first observation of the new endpoint
    /// always replaces the reset rather than being overwritten by it.
    fn reset_node_source_input(&self) {
        if self.readiness.gates_node_source_input {
            self.readiness
                .readiness
                .publish_input(ReadinessInput::NodeSource, ReadinessCause::Starting);
        }
    }

    fn complete_switch(
        &self,
        from_position: usize,
        to_position: usize,
        failure_class: &'static str,
        diverged: bool,
    ) -> NodeEndpointSwitch {
        self.publish_active_position();
        metrics::counter!(
            "zinder_ingest_node_endpoint_switches_total",
            "from_position" => from_position.to_string(),
            "to_position" => to_position.to_string(),
            "failure_class" => failure_class
        )
        .increment(1);
        tracing::warn!(
            target: "zinder::ingest",
            event = "node_endpoint_switched",
            from_position,
            to_position,
            failure_class,
            diverged_above_settlement = diverged,
            "canonical ingest switched node endpoints"
        );
        NodeEndpointSwitch {
            from_position,
            to_position,
            failure_class,
            diverged_above_settlement: diverged,
        }
    }
}

#[async_trait]
impl<Endpoint> EndpointSwitching for FailoverShared<Endpoint>
where
    Endpoint: NodeSource,
{
    fn fee_commit(&self) -> &Arc<PostgresFeeCommitFence> {
        &self.fee_commit
    }

    fn policy(&self) -> NodeFailoverPolicy {
        self.policy
    }

    fn active_position(&self) -> usize {
        self.nodes.active_position()
    }

    fn endpoint_states(&self) -> Vec<NodeEndpointState> {
        self.board
            .lock()
            .records
            .iter()
            .map(|record| record.state)
            .collect()
    }

    fn observe_fence(&self, fence: FenceTips) {
        self.fence.send_if_modified(|current| {
            if *current == Some(fence) {
                return false;
            }
            *current = Some(fence);
            true
        });
    }

    fn observe_admitted_activations(&self, activations: Arc<NetworkUpgradeActivations>) {
        if self
            .admitted_activations
            .borrow()
            .as_ref()
            .is_some_and(|(_, existing)| existing.as_ref() == activations.as_ref())
        {
            return;
        }
        let active_position = self.nodes.active_position();
        let generation = {
            let mut board = self.board.lock();
            board.schedule_generation = board.schedule_generation.wrapping_add(1);
            board.failed_switch_after = None;
            for (position, record) in board.records.iter_mut().enumerate() {
                if position == active_position {
                    continue;
                }
                if record.excluded == Some(EndpointExclusion::ScheduleConflict) {
                    record.excluded = None;
                }
                if record.excluded.is_none() {
                    record.state = NodeEndpointState::Pending;
                    record.evaluation = None;
                }
            }
            record_state_metrics(&board.records);
            board.schedule_generation
        };
        self.admitted_activations
            .send_replace(Some((generation, activations)));
    }

    fn active_not_ready_for(&self) -> Option<Duration> {
        let active_position = self.nodes.active_position();
        self.board
            .lock()
            .records
            .get(active_position)
            .and_then(|record| record.not_ready_since)
            .map(|since| since.elapsed())
    }

    async fn switch_away(&self, failure_class: &'static str) -> Option<NodeEndpointSwitch> {
        let from_position = self.nodes.active_position();
        let evaluations_applied = {
            let board = self.board.lock();
            if board.failed_switch_after == Some(board.evaluations_applied) {
                return None;
            }
            board.evaluations_applied
        };
        let candidates = self.ranked_candidates();
        if candidates.is_empty() {
            tracing::warn!(
                target: "zinder::ingest",
                event = "node_endpoint_switch_unavailable",
                active_position = from_position,
                failure_class,
                "no standby node endpoint can take over; the follower stays on its endpoint"
            );
        }
        // Every candidate is rechecked at once, so the attempt takes one
        // switch-check bound however many candidates hang, and the first
        // candidate in rank order that passes is chosen as soon as it does.
        let confirmations = candidates
            .into_iter()
            .map(|(position, evaluation)| async move {
                let confirmed = self.confirm_candidate(position, evaluation).await;
                (position, confirmed.then_some((evaluation.diverged, ())))
            })
            .collect::<FuturesOrdered<_>>();
        match self
            .select_confirmed_candidate(confirmations, failure_class)
            .await
        {
            Ok(Some((switch, ()))) => Some(switch),
            Ok(None) => {
                self.board.lock().failed_switch_after = Some(evaluations_applied);
                None
            }
            Err(()) => None,
        }
    }

    async fn switch_for_build_tip(
        &self,
        build_tip: BlockId,
        activations: &NetworkUpgradeActivations,
        failure_class: &'static str,
        failed_positions: &[usize],
    ) -> Option<BlockHeight> {
        let excluded = self
            .board
            .lock()
            .records
            .iter()
            .map(|record| record.excluded.is_some())
            .collect::<Vec<_>>();
        let confirmations = self
            .nodes
            .endpoints()
            .filter(|(position, _)| {
                !failed_positions.contains(position)
                    && !excluded.get(*position).copied().unwrap_or(true)
            })
            .map(|(position, endpoint)| async move {
                let checked = tokio::time::timeout(
                    self.policy.switch_check_timeout,
                    self.check_construction_candidate(endpoint, build_tip, activations),
                )
                .await
                .unwrap_or(Err(NodeEndpointState::Unreachable));
                let state = checked.map_or_else(|state| state, |_| NodeEndpointState::Standby);
                let mut board = self.board.lock();
                if let Some(record) = board.records.get_mut(position) {
                    if record.state != state {
                        monitor::log_state_change(position, state);
                    }
                    record.state = state;
                }
                record_state_metrics(&board.records);
                drop(board);
                (position, checked.ok().map(|tip_height| (false, tip_height)))
            })
            .collect::<FuturesOrdered<_>>();
        let switched = self
            .select_confirmed_candidate(confirmations, failure_class)
            .await
            .ok()
            .flatten();
        if switched.is_none() {
            tracing::warn!(
                target: "zinder::ingest",
                event = "node_endpoint_switch_unavailable",
                active_position = self.nodes.active_position(),
                failure_class,
                "no standby node endpoint can continue canonical construction"
            );
        }
        switched.map(|(_, tip_height)| tip_height)
    }
}

fn log_skipped_candidate(position: usize, reason: &'static str) {
    tracing::info!(
        target: "zinder::ingest",
        event = "node_endpoint_skipped",
        position,
        reason,
        "node endpoint cannot take over now"
    );
}

fn record_state_metrics(records: &[EndpointRecord]) {
    for (position, record) in records.iter().enumerate() {
        let active_label = record.state.metric_label();
        for label in NodeEndpointState::METRIC_LABELS {
            metrics::gauge!(
                "zinder_ingest_node_endpoint_state",
                "position" => position.to_string(),
                "state" => *label
            )
            .set(if *label == active_label { 1.0 } else { 0.0 });
        }
    }
}

#[cfg(test)]
impl NodeFailover {
    /// Failover over `nodes` whose standby evaluations, recorded just now,
    /// found every endpoint after `[node]` holding the follower's visible tip.
    pub(crate) fn with_evaluated_standbys<Endpoint>(
        nodes: (NodeSet<Endpoint>, NodeSetSwitch<Endpoint>),
        policy: NodeFailoverPolicy,
    ) -> Self
    where
        Endpoint: NodeSource,
    {
        Self {
            shared: Arc::new(evaluated_standbys(nodes, policy, None)),
        }
    }
}

#[cfg(test)]
fn evaluated_standbys<Endpoint>(
    (nodes, switch): (NodeSet<Endpoint>, NodeSetSwitch<Endpoint>),
    policy: NodeFailoverPolicy,
    fence: Option<FenceTips>,
) -> FailoverShared<Endpoint> {
    let records = (0..nodes.endpoint_count())
        .map(|position| {
            let standby = position != nodes.active_position();
            EndpointRecord {
                excluded: None,
                state: if standby {
                    NodeEndpointState::Standby
                } else {
                    NodeEndpointState::Active
                },
                evaluation: standby.then(|| CandidateEvaluation {
                    diverged: false,
                    observed_at: Instant::now(),
                }),
                not_ready_since: None,
            }
        })
        .collect();
    FailoverShared {
        nodes,
        switch,
        fee_commit: Arc::default(),
        policy,
        readiness: FailoverReadiness {
            readiness: ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]),
            gates_node_source_input: false,
        },
        genesis_hash: zinder_core::Network::ZcashRegtest.genesis_hash(),
        startup_retained_history: RetainedHistoryRequirement::RecoveryFloor(BlockHeight::new(1)),
        value_pool_capabilities: ValuePoolCapabilities::default(),
        fence: watch::Sender::new(fence),
        admitted_activations: watch::Sender::new(None),
        board: Mutex::new(FailoverBoard {
            records,
            evaluations_applied: 1,
            failed_switch_after: None,
            schedule_generation: 0,
        }),
    }
}

#[cfg(test)]
mod tests {
    use zinder_core::{BlockHeight, Network};
    use zinder_source::{
        NodeCapabilities, SourceBlock, UPSTREAM_HEALTH_SOURCE_ZEBRA_READY_ENDPOINT,
        UpstreamHealthSnapshot,
    };
    use zinder_testkit::{MockNodeFault, MockNodeSource};

    use super::*;

    /// The visible tip every test endpoint holds.
    fn visible_tip() -> BlockId {
        BlockId::new(BlockHeight::new(4), BlockHash::from_bytes([4; 32]))
    }

    /// The follower's fence, settled at its visible tip.
    fn visible_fence() -> FenceTips {
        FenceTips {
            local_tip: visible_tip(),
            settled_tip: visible_tip(),
            required_recovery_floor: BlockHeight::new(1),
        }
    }

    /// A candidate that holds [`visible_tip`] and reports its upstream ready,
    /// or syncing, or hangs on every call.
    fn candidate(ready: bool, hangs: bool) -> MockNodeSource {
        let blocks = (0..=visible_tip().height.value()).map(|height| SourceBlock {
            network: Network::ZcashRegtest,
            height: BlockHeight::new(height),
            hash: if height == 0 {
                Network::ZcashRegtest.genesis_hash()
            } else {
                visible_tip().hash
            },
            parent_hash: BlockHash::from_bytes([3; 32]),
            block_time_seconds: 0,
            raw_block_bytes: Vec::new(),
        });
        let health = if ready {
            UpstreamHealthSnapshot::ready(
                UPSTREAM_HEALTH_SOURCE_ZEBRA_READY_ENDPOINT,
                None,
                None,
                None,
            )
        } else {
            UpstreamHealthSnapshot::not_ready(
                UPSTREAM_HEALTH_SOURCE_ZEBRA_READY_ENDPOINT,
                "syncing",
                None,
                None,
                None,
            )
        };
        let source = MockNodeSource::from_blocks(blocks)
            .with_capabilities(
                NodeCapabilities::new(REQUIRED_INGEST_NODE_CAPABILITIES.iter().copied())
                    .unwrap_or_default(),
            )
            .with_activations(zinder_testkit::sample_regtest_upgrade_activations())
            .with_upstream_health(health);
        source.set_tip(visible_tip());
        if hangs {
            source.set_fault(Some(MockNodeFault::Hang));
        }
        source
    }

    fn ready_candidate() -> MockNodeSource {
        candidate(true, false)
    }

    /// Failover state whose standby evaluations, recorded just now, found
    /// every endpoint after `[node]` holding the visible tip.
    fn failover_with_standbys(
        active: MockNodeSource,
        standbys: Vec<MockNodeSource>,
        policy: NodeFailoverPolicy,
    ) -> FailoverShared<MockNodeSource> {
        evaluated_standbys(
            NodeSet::new(active, standbys),
            policy,
            Some(visible_fence()),
        )
    }

    #[test]
    fn observing_canonical_epochs_wakes_pending_failover_with_current_recovery_bounds()
    -> eyre::Result<()> {
        let shared = Arc::new(failover_with_standbys(
            ready_candidate(),
            vec![ready_candidate()],
            NodeFailoverPolicy::default(),
        ));
        shared.fence.send_replace(None);
        let mut reader = shared.fence.subscribe();
        let driver = NodeFailover { shared };
        let reorg = zinder_store::CanonicalReorgPolicy::new(10)?;
        let first_retained_height = BlockHeight::new(95);
        let mut epoch = zinder_core::ChainEpoch {
            id: zinder_core::ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(115),
            visible_tip_hash: BlockHash::from_bytes([1; 32]),
            settled_tip_height: BlockHeight::new(100),
            settled_tip_hash: BlockHash::from_bytes([2; 32]),
            created_at: zinder_core::UnixTimestampMillis::new(0),
            artifact_schema_version: zinder_core::ArtifactSchemaVersion::new(1),
            tip_metadata: zinder_core::ChainTipMetadata::default(),
        };
        driver.observe_canonical_epoch(epoch, reorg, first_retained_height);
        assert!(reader.has_changed()?);
        assert_eq!(
            *reader.borrow_and_update(),
            Some(FenceTips {
                local_tip: BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
                settled_tip: BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash),
                required_recovery_floor: first_retained_height,
            })
        );
        driver.observe_canonical_epoch(epoch, reorg, first_retained_height);
        assert!(!reader.has_changed()?);

        epoch.visible_tip_height = BlockHeight::new(135);
        epoch.visible_tip_hash = BlockHash::from_bytes([3; 32]);
        epoch.settled_tip_height = BlockHeight::new(120);
        epoch.settled_tip_hash = BlockHash::from_bytes([4; 32]);
        driver.observe_canonical_epoch(epoch, reorg, first_retained_height);
        assert!(reader.has_changed()?);
        assert_eq!(
            *reader.borrow_and_update(),
            Some(FenceTips {
                local_tip: BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
                settled_tip: BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash),
                required_recovery_floor: crate::required_recovery_floor(
                    epoch.settled_tip_height,
                    10,
                    first_retained_height,
                ),
            })
        );
        Ok(())
    }

    /// Candidates that hang during the final check cost one switch-check
    /// bound together, not one each, so the follower's control loop waits
    /// at most that bound.
    #[tokio::test]
    async fn hanging_candidates_share_one_switch_check_bound() {
        let switch_check_timeout = Duration::from_millis(300);
        let failover = failover_with_standbys(
            ready_candidate(),
            vec![
                candidate(true, true),
                candidate(true, true),
                ready_candidate(),
            ],
            NodeFailoverPolicy {
                switch_check_timeout,
                ..NodeFailoverPolicy::default()
            },
        );

        let started_at = Instant::now();
        let switch = failover.switch_away("node_unreachable").await;
        let elapsed = started_at.elapsed();

        assert_eq!(switch.map(|switch| switch.to_position), Some(3));
        assert!(
            elapsed < switch_check_timeout.saturating_mul(2),
            "the switch attempt took {elapsed:?}"
        );
    }

    /// A standby evaluated ready that reports not ready by the time a switch
    /// rechecks it is skipped for the next candidate.
    #[tokio::test]
    async fn a_switch_skips_a_standby_that_stopped_reporting_ready() {
        let failover = failover_with_standbys(
            ready_candidate(),
            vec![candidate(false, false), ready_candidate()],
            NodeFailoverPolicy::default(),
        );

        let switch = failover.switch_away("node_unreachable").await;

        assert_eq!(switch.map(|switch| switch.to_position), Some(2));
    }

    /// Spawns the standby monitor over `failover`, which must not have
    /// published a fence yet when the test checks the first round.
    fn spawn_monitor(
        failover: &Arc<FailoverShared<MockNodeSource>>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        spawn_node_endpoint_monitor(
            NodeEndpointMonitor::new(Arc::clone(failover)),
            Arc::new(zinder_testkit::sample_regtest_upgrade_activations()),
            cancel.clone(),
        )
    }

    /// A round that ran before the follower published its fence leaves the
    /// standby pending, and the fence starts the next round at once rather
    /// than one standby interval later.
    #[tokio::test(start_paused = true)]
    async fn the_first_fence_starts_a_standby_evaluation_at_once()
    -> Result<(), Box<dyn std::error::Error>> {
        let failover = Arc::new(failover_with_standbys(
            ready_candidate(),
            vec![ready_candidate()],
            NodeFailoverPolicy::default(),
        ));
        failover.fence.send_replace(None);
        let cancel = tokio_util::sync::CancellationToken::new();
        let monitor = spawn_monitor(&failover, &cancel);

        tokio::time::sleep(Duration::from_secs(1)).await;
        let before_fence = failover.endpoint_states();
        failover.observe_fence(visible_fence());
        tokio::time::sleep(Duration::from_secs(1)).await;
        let after_fence = failover.endpoint_states();
        cancel.cancel();
        monitor.await?;

        assert_eq!(before_fence.get(1), Some(&NodeEndpointState::Pending));
        assert_eq!(after_fence.get(1), Some(&NodeEndpointState::Standby));
        Ok(())
    }

    /// Admitting a revised activation schedule at runtime clears stale standby
    /// evaluations and re-evaluates standbys against the new table at once.
    #[tokio::test(start_paused = true)]
    async fn a_runtime_schedule_admission_re_evaluates_standbys_at_once()
    -> Result<(), Box<dyn std::error::Error>> {
        let failover = Arc::new(failover_with_standbys(
            ready_candidate(),
            vec![ready_candidate()],
            NodeFailoverPolicy::default(),
        ));
        let cancel = tokio_util::sync::CancellationToken::new();
        let monitor = spawn_monitor(&failover, &cancel);

        tokio::time::sleep(Duration::from_secs(1)).await;
        let before_update = failover.endpoint_states();

        let initial = zinder_testkit::sample_regtest_upgrade_activations();
        let mut revised_entries = initial.activations().to_vec();
        revised_entries.push(zinder_core::NetworkUpgradeActivation {
            branch_id: zinder_core::ConsensusBranchId::new(0x42E1_3092),
            activation_height: BlockHeight::new(1_000),
            name: "NU8".to_owned(),
        });
        let revised = Arc::new(NetworkUpgradeActivations::new(
            initial.network(),
            revised_entries,
        )?);
        failover.observe_admitted_activations(revised);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let after_update = failover.endpoint_states();
        cancel.cancel();
        monitor.await?;

        assert_eq!(before_update.get(1), Some(&NodeEndpointState::Standby));
        assert_eq!(
            after_update.get(1),
            Some(&NodeEndpointState::Ineligible(IneligibleReason::Refused(
                EndpointExclusion::ScheduleConflict,
            )))
        );
        Ok(())
    }

    /// A standby excluded at startup for `ScheduleConflict` becomes eligible
    /// once the primary admits its table, while unrelated startup exclusions
    /// stay excluded.
    #[tokio::test(start_paused = true)]
    async fn a_runtime_schedule_admission_clears_startup_schedule_conflict_exclusion_only()
    -> Result<(), Box<dyn std::error::Error>> {
        let initial = zinder_testkit::sample_regtest_upgrade_activations();
        let mut revised_entries = initial.activations().to_vec();
        revised_entries.push(zinder_core::NetworkUpgradeActivation {
            branch_id: zinder_core::ConsensusBranchId::new(0x42E1_3092),
            activation_height: BlockHeight::new(1_000),
            name: "NU8".to_owned(),
        });
        let revised = Arc::new(NetworkUpgradeActivations::new(
            initial.network(),
            revised_entries,
        )?);
        let upgraded_standby = ready_candidate();
        upgraded_standby.set_activations((*revised).clone());
        let failover = Arc::new(failover_with_standbys(
            ready_candidate(),
            vec![upgraded_standby, ready_candidate()],
            NodeFailoverPolicy::default(),
        ));
        {
            let mut board = failover.board.lock();
            board.records[1].excluded = Some(EndpointExclusion::ScheduleConflict);
            board.records[1].state =
                NodeEndpointState::Excluded(EndpointExclusion::ScheduleConflict);
            board.records[1].evaluation = None;
            board.records[2].excluded = Some(EndpointExclusion::GenesisMismatch);
            board.records[2].state =
                NodeEndpointState::Excluded(EndpointExclusion::GenesisMismatch);
            board.records[2].evaluation = None;
        }
        let cancel = tokio_util::sync::CancellationToken::new();
        let monitor = spawn_monitor(&failover, &cancel);

        tokio::time::sleep(Duration::from_secs(1)).await;
        let before_update = failover.endpoint_states();
        failover.observe_admitted_activations(revised);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let after_update = failover.endpoint_states();
        cancel.cancel();
        monitor.await?;

        assert_eq!(
            before_update.get(1),
            Some(&NodeEndpointState::Excluded(
                EndpointExclusion::ScheduleConflict,
            ))
        );
        assert_eq!(
            before_update.get(2),
            Some(&NodeEndpointState::Excluded(
                EndpointExclusion::GenesisMismatch,
            ))
        );
        assert_eq!(after_update.get(1), Some(&NodeEndpointState::Standby));
        assert_eq!(
            after_update.get(2),
            Some(&NodeEndpointState::Excluded(
                EndpointExclusion::GenesisMismatch,
            ))
        );
        Ok(())
    }

    /// Shutdown does not wait for a round whose active health check hangs
    /// until its evaluation timeout.
    #[tokio::test(start_paused = true)]
    async fn cancellation_stops_the_monitor_during_a_hanging_round()
    -> Result<(), Box<dyn std::error::Error>> {
        let failover = Arc::new(failover_with_standbys(
            candidate(true, true),
            vec![ready_candidate()],
            NodeFailoverPolicy::default(),
        ));
        let cancel = tokio_util::sync::CancellationToken::new();
        let monitor = spawn_monitor(&failover, &cancel);
        tokio::time::sleep(Duration::from_secs(1)).await;

        let cancelled_at = tokio::time::Instant::now();
        cancel.cancel();
        monitor.await?;

        assert!(
            cancelled_at.elapsed() < Duration::from_secs(1),
            "the monitor stopped {:?} after cancellation",
            cancelled_at.elapsed()
        );
        Ok(())
    }

    #[test]
    fn transport_failures_switch_at_the_threshold_and_not_before() {
        let policy = NodeFailoverPolicy::default();
        for class in [
            SourceFailureClass::NodeUnreachable,
            SourceFailureClass::StreamDisconnected,
        ] {
            assert!(!policy.switches_after_failures(class, 2));
            assert!(policy.switches_after_failures(class, 3));
            assert!(policy.switches_after_failures(class, 4));
        }
    }

    #[test]
    fn other_failure_classes_never_switch() {
        let policy = NodeFailoverPolicy::default();
        for class in [
            SourceFailureClass::NodeRateLimited,
            SourceFailureClass::UpstreamViewChanged,
            SourceFailureClass::ProtocolMismatch,
            SourceFailureClass::Malformed,
            SourceFailureClass::CapabilityMissing,
            SourceFailureClass::Configuration,
        ] {
            assert!(
                !policy.switches_after_failures(class, u32::MAX),
                "{class:?}"
            );
        }
    }

    #[test]
    fn evaluations_of_an_answering_endpoint_never_expire_between_rounds() {
        for (interval_ms, check_timeout_ms) in [(30_000, 5_000), (1_000, 5_000), (20, 1_000)] {
            let policy = NodeFailoverPolicy {
                standby_evaluation_interval: Duration::from_millis(interval_ms),
                switch_check_timeout: Duration::from_millis(check_timeout_ms),
                ..NodeFailoverPolicy::default()
            };
            let longest_gap = policy
                .standby_evaluation_interval
                .saturating_add(policy.evaluation_timeout().saturating_mul(2));
            assert!(policy.evaluation_max_age() > longest_gap, "{policy:?}");
        }
    }

    #[test]
    fn a_short_unready_flap_does_not_switch() {
        let policy = NodeFailoverPolicy::default();
        assert!(!policy.switches_after_unready(None));
        assert!(!policy.switches_after_unready(Some(Duration::from_mins(2))));
        assert!(policy.switches_after_unready(Some(Duration::from_mins(5))));
    }
}
