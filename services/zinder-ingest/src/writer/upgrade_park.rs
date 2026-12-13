//! Holding the canonical writer below the first block it cannot decode
//! because a network upgrade activates a consensus branch this build does not
//! support.
//!
//! Two triggers hold the writer. The upgrade schedule comes first: before it
//! reads a block, the writer finds the lowest height at which its admitted
//! table, or the node's current table, activates a consensus branch this
//! build does not decode, and it never reads, prepares, or commits a block at
//! or above that height. The node's table is read again on a bounded cadence,
//! so a node that learns an upgrade while the writer runs holds it too.
//!
//! A decoder refusal of a newer protocol is the second trigger, for a table
//! the writer has not read again yet. It holds the writer only when the
//! admitted table or the node's current table, read again on the refusal,
//! corroborates it: the upgrade active at the block's height must name a
//! consensus branch this build does not decode, and a refused consensus
//! branch must be that same branch. Every other refusal, a corrupt block or a
//! node bug included, keeps failing the writer.
//!
//! A refused transaction format, version 7 bundle, or post-quantum output
//! format and scheme under a branch this build decodes holds the writer too,
//! when that branch admits the version. ZIP 248 has fixed neither the version
//! 7 version group ID nor its bundle registry, and only one post-quantum
//! scheme is defined, so a node can mine version 7 under NU8 in a draft this
//! build does not decode. No upgrade table names such a hold, so the writer reads the
//! refused block again on each recheck, and only a commit at or above it ends
//! the hold.

use std::{sync::Arc, time::Duration};

use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, BlockId, ConsensusBranchId, NetworkUpgradeActivations};
use zinder_proto::v1::ops::UpgradeNotDecodableDetail;
use zinder_runtime::{
    ComposedReadiness, FollowWaitReason, IngestPhase, ReadinessCause, ReadinessState,
    describe_upgrade_refusal,
};
use zinder_source::{
    NodeSource, SourceError,
    decode::{NewerProtocol, admits_transaction_version, decodes_consensus_branch},
};

use crate::{
    CanonicalBlockConstructionError, CanonicalFollowError, writer::follow::source_request,
};

/// How long a held writer waits between checks of its node, and how often a
/// following writer reads its node's upgrade table again.
///
/// Each check of a held writer reads the node's tip and the block at the
/// store's tip, never the block it cannot decode, so the writer resumes on
/// its own when the node reorganizes below the hold or stops activating the
/// upgrade, without loading the node while the hold lasts.
pub const DEFAULT_UPGRADE_PARK_RECHECK_INTERVAL: Duration = Duration::from_secs(30);

/// The lowest height at which an upgrade table activates a consensus branch
/// this build does not decode.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct UndecodableActivation {
    /// Activation height of the branch.
    pub(crate) height: BlockHeight,
    /// The branch the table activates there.
    pub(crate) consensus_branch_id: ConsensusBranchId,
}

/// Returns whether any transaction in `block` carries an explicit consensus
/// branch ID that differs from `admitted` at `block`'s height.
pub(crate) fn block_branch_differs_from_admitted(
    block: &zinder_core::CanonicalBlockFacts,
    admitted: &NetworkUpgradeActivations,
) -> bool {
    let expected = admitted.consensus_branch_id_at(block.block_header.height);
    block.transactions.iter().any(|transaction| {
        transaction
            .public_facts
            .consensus_branch_id
            .is_some_and(|branch| branch != expected)
    })
}

/// Returns the lowest height at which `activations` makes a consensus branch
/// this build does not decode the active one.
///
/// Activations that share a height resolve as [`NetworkUpgradeActivations::active_at`]
/// does, so an entry another one at its height supersedes never holds.
pub(crate) fn first_undecodable_activation(
    activations: &NetworkUpgradeActivations,
) -> Option<UndecodableActivation> {
    activations.activations().iter().find_map(|activation| {
        let active = activations.active_at(activation.activation_height)?;
        (!decodes_consensus_branch(active.branch_id.value())).then_some(UndecodableActivation {
            height: activation.activation_height,
            consensus_branch_id: active.branch_id,
        })
    })
}

/// The upgrade tables a canonical writer holds against: the table it
/// admitted, and its node's current table as last read.
#[derive(Debug)]
pub(crate) struct UpgradeSchedules {
    admitted: Arc<NetworkUpgradeActivations>,
    node: Mutex<NodeUpgradeTable>,
}

#[derive(Debug)]
struct NodeUpgradeTable {
    current: Option<Arc<NetworkUpgradeActivations>>,
    /// Whether `current` was read from `[node]` (position 0) with no endpoint
    /// switch during or after that read. Only a primary-sourced table may be
    /// admitted at runtime (ADR-0008 decision 5).
    from_primary: bool,
    /// Last observed node tip for which the node's upgrade table was read
    /// successfully. A tip change triggers an immediate refresh before
    /// preparing blocks or checkpoints for the new tip.
    last_refreshed_tip: Option<BlockId>,
    /// The last `(table, canonical_tip_height)` pair refused by runtime
    /// admission. Keeping it avoids repeating a doomed write or warning on
    /// every follow iteration while the tip stays at or above that height.
    refused_admission: Option<(Arc<NetworkUpgradeActivations>, BlockHeight)>,
    next_read: tokio::time::Instant,
    /// Whether a read failed since the follower last took the failure.
    failed_read_untaken: bool,
}

/// What a due read of the node's upgrade table found.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NodeTableRead {
    /// No read was due.
    NotDue,
    /// The node answered, with a table or without one.
    Answered,
    /// The read failed and the table read before is kept.
    Failed,
}

impl UpgradeSchedules {
    /// Holds against `admitted` and, from its first read, the node's table,
    /// which is due at once.
    pub(crate) fn new(admitted: Arc<NetworkUpgradeActivations>) -> Self {
        Self {
            admitted,
            node: Mutex::new(NodeUpgradeTable {
                current: None,
                from_primary: false,
                last_refreshed_tip: None,
                refused_admission: None,
                next_read: tokio::time::Instant::now(),
                failed_read_untaken: false,
            }),
        }
    }

    /// Clears primary provenance for any cached node table and makes the next
    /// node-table read due immediately after switching endpoints.
    pub(crate) fn on_endpoint_switch(&self) {
        let mut node = self.node.lock();
        node.from_primary = false;
        node.last_refreshed_tip = None;
        node.next_read = tokio::time::Instant::now();
    }

    /// The activation table the canonical writer has admitted.
    pub(crate) fn admitted(&self) -> &Arc<NetworkUpgradeActivations> {
        &self.admitted
    }

    /// Whether the node's last-read upgrade table differs from the writer's
    /// admitted schedule.
    pub(crate) fn has_unadmitted_node_table(&self) -> bool {
        let node = self.node.lock();
        let differs = node
            .current
            .as_ref()
            .is_some_and(|current| current.as_ref() != self.admitted.as_ref());
        drop(node);
        differs
    }

    /// Returns the node's latest activation table when it was read from
    /// `[node]` (position 0), differs from the admitted table, and has not
    /// already been refused at or below `visible_tip_height`.
    pub(crate) fn pending_admission(
        &self,
        visible_tip_height: BlockHeight,
    ) -> Option<Arc<NetworkUpgradeActivations>> {
        let (current, already_refused) = {
            let node = self.node.lock();
            if !node.from_primary {
                return None;
            }
            let current = Arc::clone(node.current.as_ref()?);
            let already_refused = node.refused_admission.as_ref().is_some_and(|(table, tip)| {
                table.as_ref() == current.as_ref() && visible_tip_height >= *tip
            });
            drop(node);
            (current, already_refused)
        };
        if current.as_ref() == self.admitted.as_ref() || already_refused {
            return None;
        }
        Some(current)
    }

    /// Records that `admitted` was persisted as a new schedule revision at
    /// runtime and swaps it into the follower's admitted schedule.
    pub(crate) fn record_admitted(
        &mut self,
        admitted: Arc<NetworkUpgradeActivations>,
        previous_revision: u64,
        new_revision: u64,
        canonical_tip_height: BlockHeight,
    ) {
        self.admitted = admitted;
        self.node.lock().refused_admission = None;
        tracing::info!(
            target: "zinder::ingest",
            event = "canonical_activation_schedule_admitted",
            previous_revision,
            network_upgrade_schedule_revision = new_revision,
            canonical_tip_height = canonical_tip_height.value(),
            "admitted revised network-upgrade activation schedule at runtime"
        );
    }

    /// Records that `table` could not be admitted because it differs from the
    /// admitted schedule at or below `canonical_tip_height`.
    pub(crate) fn record_admission_refused(
        &self,
        table: Arc<NetworkUpgradeActivations>,
        admitted_revision: u64,
        canonical_tip_height: BlockHeight,
    ) {
        self.node.lock().refused_admission = Some((table, canonical_tip_height));
        tracing::warn!(
            target: "zinder::ingest",
            event = "canonical_activation_schedule_runtime_admission_refused",
            admitted_revision,
            canonical_tip_height = canonical_tip_height.value(),
            "kept the admitted network-upgrade activation schedule because the node table differs at or below the canonical tip"
        );
    }

    /// Whether a read of the node's table failed since the last call.
    ///
    /// A failed read is only logged where it happens, and the iteration that
    /// made it can be dropped before the follower sees it, so the failure is
    /// kept here until the follower takes it.
    pub(crate) fn take_failed_read(&self) -> bool {
        std::mem::take(&mut self.node.lock().failed_read_untaken)
    }

    /// The lowest undecodable activation either table names.
    ///
    /// When both name the same height, the node's table names the branch,
    /// because a hold reports the branch the node activates there.
    pub(crate) fn boundary(&self) -> Option<UndecodableActivation> {
        let current = self.node.lock().current.clone();
        let admitted = first_undecodable_activation(&self.admitted);
        let node = current.and_then(|table| first_undecodable_activation(&table));
        match (admitted, node) {
            (Some(admitted), Some(node)) => Some(if node.height <= admitted.height {
                node
            } else {
                admitted
            }),
            (admitted, node) => admitted.or(node),
        }
    }

    /// Whether the writer read the node's table in this run.
    fn knows_node_table(&self) -> bool {
        self.node.lock().current.is_some()
    }

    /// Reads the node's table again once `interval` has passed since the last
    /// read or when `observed_tip` differs from the last tip refreshed. A
    /// failed read keeps the table read before, so a node outage never lifts a
    /// hold.
    pub(crate) async fn read_node_table_if_due<Source>(
        &self,
        (interval, observed_tip): (Duration, Option<BlockId>),
        source: &Source,
        node_failover: Option<&crate::NodeFailover>,
        (request_timeout, cancel): (Duration, &CancellationToken),
    ) -> NodeTableRead
    where
        Source: NodeSource + ?Sized,
    {
        {
            let mut node = self.node.lock();
            let now = tokio::time::Instant::now();
            let tip_changed = observed_tip.is_some_and(|tip| node.last_refreshed_tip != Some(tip));
            if now < node.next_read && !tip_changed {
                return NodeTableRead::NotDue;
            }
            node.next_read = now + interval;
            if let Some(tip) = observed_tip {
                node.last_refreshed_tip = Some(tip);
            }
        }
        match self
            .read_node_table(source, node_failover, true, (request_timeout, cancel))
            .await
        {
            Ok(_) => NodeTableRead::Answered,
            Err(error) => {
                tracing::debug!(
                    target: "zinder::ingest",
                    event = "node_upgrade_table_read_failed",
                    %error,
                    "kept the node's upgrade table read before"
                );
                self.node.lock().failed_read_untaken = true;
                NodeTableRead::Failed
            }
        }
    }

    /// Forces an immediate read of the node's upgrade table and propagates any
    /// source failure so a block on an unadmitted branch never commits after a
    /// failed refresh.
    pub(crate) async fn require_node_table_refresh<Source>(
        &self,
        (interval, observed_tip): (Duration, Option<BlockId>),
        source: &Source,
        node_failover: Option<&crate::NodeFailover>,
        (request_timeout, cancel): (Duration, &CancellationToken),
    ) -> Result<(), CanonicalFollowError>
    where
        Source: NodeSource + ?Sized,
    {
        self.node.lock().next_read = tokio::time::Instant::now() + interval;
        match self
            .read_node_table(source, node_failover, true, (request_timeout, cancel))
            .await
        {
            Ok(_) => {
                if let Some(tip) = observed_tip {
                    self.node.lock().last_refreshed_tip = Some(tip);
                }
                Ok(())
            }
            Err(error) => {
                self.node.lock().failed_read_untaken = true;
                Err(error)
            }
        }
    }

    /// Reads the node's table now and keeps it, returning it, or `None` from
    /// a node that serves no table or serves one of another network.
    async fn read_node_table<Source>(
        &self,
        source: &Source,
        node_failover: Option<&crate::NodeFailover>,
        allow_primary_admission: bool,
        (request_timeout, cancel): (Duration, &CancellationToken),
    ) -> Result<Option<Arc<NetworkUpgradeActivations>>, CanonicalFollowError>
    where
        Source: NodeSource + ?Sized,
    {
        let primary_before = allow_primary_admission
            && node_failover.is_none_or(|failover| failover.active_position() == 0);
        let current = match source_request(
            request_timeout,
            cancel,
            source.fetch_network_upgrade_activations(),
        )
        .await
        {
            Ok(current) => current,
            Err(CanonicalFollowError::Source(SourceError::NodeCapabilityMissing { .. })) => {
                return Ok(None);
            }
            Err(read_failure) => return Err(read_failure),
        };
        if current.network() != self.admitted.network() {
            return Ok(None);
        }
        let primary_after = allow_primary_admission
            && node_failover.is_none_or(|failover| failover.active_position() == 0);
        let current = Arc::new(current);
        let mut node = self.node.lock();
        node.current = Some(Arc::clone(&current));
        node.from_primary = primary_before && primary_after;
        drop(node);
        Ok(Some(current))
    }
}

/// The first block a canonical writer cannot decode.
///
/// A network upgrade activates a consensus branch this build does not
/// support there, or the block carries a transaction format or bundle this
/// build does not decode.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct UndecodableUpgrade {
    /// Height of the first block the writer cannot decode.
    pub(crate) height: BlockHeight,
    /// Consensus branch the upgrade schedule activates at `height`.
    pub(crate) consensus_branch_id: ConsensusBranchId,
    /// Transaction version the decoder refused, when it refused a
    /// transaction format or bundle rather than a consensus branch.
    pub(crate) transaction_version: Option<u32>,
    /// Why the writer cannot decode the block.
    pub(crate) reason: String,
}

impl UndecodableUpgrade {
    /// The hold the upgrade schedule names at `activation`, before any block
    /// at its height is read.
    pub(crate) fn scheduled(activation: UndecodableActivation) -> Self {
        Self {
            height: activation.height,
            consensus_branch_id: activation.consensus_branch_id,
            transaction_version: None,
            reason: format!(
                "the upgrade schedule activates consensus branch {} at height {}, which this release does not decode",
                activation.consensus_branch_id,
                activation.height.value()
            ),
        }
    }

    /// The readiness detail that names this block.
    pub(crate) const fn detail(&self) -> UpgradeNotDecodableDetail {
        UpgradeNotDecodableDetail {
            height: self.height.value(),
            consensus_branch_id: self.consensus_branch_id.value(),
            transaction_version: self.transaction_version,
        }
    }

    /// Whether an upgrade table names this hold: whether the branch active at
    /// its height is one this build does not decode. A hold under a branch
    /// this build decodes stands on a refused transaction format or bundle
    /// instead.
    pub(crate) fn named_by_schedule(&self) -> bool {
        !decodes_consensus_branch(self.consensus_branch_id.value())
    }

    fn names_same_block(&self, other: &Self) -> bool {
        self.height == other.height && self.consensus_branch_id == other.consensus_branch_id
    }
}

/// Returns the newer protocol and the height that `error` reports, when it
/// is a decoder refusal that a later build could lift.
pub(crate) fn newer_protocol_refusal(
    error: &CanonicalFollowError,
) -> Option<(BlockHeight, NewerProtocol)> {
    let CanonicalFollowError::BlockConstruction {
        height,
        source: CanonicalBlockConstructionError::BlockParseFailed { source },
    } = error
    else {
        return None;
    };
    source
        .newer_protocol()
        .map(|newer_protocol| (*height, newer_protocol))
}

/// Classifies `error`, a failure to prepare the block it names, as an
/// undecodable upgrade, or returns it unchanged.
///
/// The admitted table corroborates the refusal first, then the node's
/// current table, read again now and kept for the writer's next schedule
/// check, because the node can learn an upgrade after the writer last read
/// its table. A failed read of the current table is returned as a source
/// failure for the caller to recover from, except on a node that serves no
/// table, where `error` stands.
pub(crate) async fn classify_preparation_failure<Source>(
    error: CanonicalFollowError,
    schedules: &UpgradeSchedules,
    source: &Source,
    (request_timeout, cancel): (Duration, &CancellationToken),
) -> Result<UndecodableUpgrade, CanonicalFollowError>
where
    Source: NodeSource + ?Sized,
{
    let Some((height, newer_protocol)) = newer_protocol_refusal(&error) else {
        return Err(error);
    };
    if let Some(upgrade) = corroborate(height, newer_protocol, &schedules.admitted, &error) {
        return Ok(upgrade);
    }
    let Some(current) = schedules
        .read_node_table(source, None, false, (request_timeout, cancel))
        .await?
    else {
        return Err(error);
    };
    corroborate(height, newer_protocol, &current, &error).ok_or(error)
}

/// Returns the undecodable upgrade at `height` that `activations` explains.
///
/// When `activations` activates a consensus branch this build does not
/// decode at `height`, the refusal must name that branch, a transaction
/// format, a bundle, or a post-quantum output scheme this build does not
/// decode. Under a branch this build decodes, the refusal must name a
/// transaction format, bundle, or post-quantum output scheme whose version
/// that branch admits, such as version 7 under NU8 in a draft this build does
/// not decode.
fn corroborate(
    height: BlockHeight,
    newer_protocol: NewerProtocol,
    activations: &NetworkUpgradeActivations,
    error: &CanonicalFollowError,
) -> Option<UndecodableUpgrade> {
    let active = activations.active_at(height)?.branch_id;
    let transaction_version = if let NewerProtocol::ConsensusBranch { branch_id } = newer_protocol {
        if branch_id != active.value() {
            return None;
        }
        None
    } else {
        Some(newer_protocol.transaction_version()?)
    };
    if decodes_consensus_branch(active.value())
        && !transaction_version
            .is_some_and(|version| admits_transaction_version(active.value(), version))
    {
        return None;
    }
    Some(UndecodableUpgrade {
        height,
        consensus_branch_id: active,
        transaction_version,
        reason: error_chain(error),
    })
}

fn error_chain(error: &CanonicalFollowError) -> String {
    let mut reason = error.to_string();
    let mut cause = std::error::Error::source(error);
    while let Some(next) = cause {
        reason.push_str(": ");
        reason.push_str(&next.to_string());
        cause = next.source();
    }
    reason
}

/// Whether a canonical writer is held below an undecodable upgrade.
///
/// A hold is published as the writer's
/// [upgrade park](ComposedReadiness::publish_writer_upgrade_park), which no
/// other readiness cause replaces, so a node outage or a sync wait during the
/// hold keeps it. It ends only when the writer commits a block at or above
/// the held height, or when neither upgrade table activates an undecodable
/// branch at or below that height any longer.
#[derive(Debug, Default)]
pub(crate) struct UpgradePark {
    holding: Option<UndecodableUpgrade>,
}

impl UpgradePark {
    /// The upgrade the writer holds below, if any.
    pub(crate) const fn holding(&self) -> Option<&UndecodableUpgrade> {
        self.holding.as_ref()
    }

    /// Holds the writer below `upgrade` and publishes it, logging it when it
    /// differs from the upgrade held before.
    ///
    /// A hold at the same height and branch keeps the transaction version a
    /// decoder refusal reported there.
    pub(crate) fn hold(
        &mut self,
        mut upgrade: UndecodableUpgrade,
        readiness: &ComposedReadiness,
        visible_tip: BlockId,
    ) {
        if let Some(held) = self
            .holding
            .as_ref()
            .filter(|held| held.names_same_block(&upgrade))
            && upgrade.transaction_version.is_none()
        {
            upgrade.transaction_version = held.transaction_version;
            upgrade.reason.clone_from(&held.reason);
        }
        let detail = upgrade.detail();
        if self.holding.as_ref() != Some(&upgrade) {
            log_hold(&upgrade, visible_tip);
        }
        self.holding = Some(upgrade);
        readiness.publish_admission_and_writer_upgrade_park(
            ReadinessState::upgrade_not_decodable(detail, Some(visible_tip.height.value()))
                .with_phase(IngestPhase::FollowingTip),
            Some(detail),
        );
    }

    /// The lower of `boundary` and the held height, so a hold that no table
    /// read in this run names yet, such as one an earlier writer recorded,
    /// still keeps the writer below it. At the same height `boundary` names
    /// the branch, because the tables are the newer observation.
    ///
    /// A hold on a refused transaction format or bundle never bounds the
    /// writer here, so the writer reads the refused block again on each
    /// recheck.
    pub(crate) fn bound(
        &self,
        boundary: Option<UndecodableActivation>,
    ) -> Option<UndecodableActivation> {
        lower_boundary(
            boundary,
            self.holding
                .as_ref()
                .filter(|held| held.named_by_schedule()),
        )
    }

    /// The boundary below which a replacement stops: `boundary`, or the
    /// block a hold on a refused transaction format or bundle stands on when
    /// it is lower, so the writer follows a node branch that carries that
    /// block only up to the block below it.
    pub(crate) fn replacement_bound(
        &self,
        boundary: Option<UndecodableActivation>,
    ) -> Option<UndecodableActivation> {
        lower_boundary(
            boundary,
            self.holding
                .as_ref()
                .filter(|held| !held.named_by_schedule()),
        )
    }

    /// Ends the hold once the writer has read the node's table in this run
    /// and neither that table nor the admitted one activates an undecodable
    /// branch at or below the held height. Returns whether it ended.
    ///
    /// Without a node table read in this run, nothing establishes that the
    /// held height became decodable, so the hold stays. No table names a
    /// hold on a refused transaction format or bundle, so this never ends
    /// one.
    pub(crate) fn release_unless_scheduled(
        &mut self,
        schedules: &UpgradeSchedules,
        readiness: &ComposedReadiness,
        visible_tip: BlockId,
    ) -> bool {
        if !self
            .holding
            .as_ref()
            .is_some_and(UndecodableUpgrade::named_by_schedule)
            || !schedules.knows_node_table()
        {
            return false;
        }
        let boundary = schedules.boundary();
        let reached = self
            .holding
            .as_ref()
            .is_some_and(|held| boundary.is_some_and(|boundary| boundary.height <= held.height));
        if reached {
            return false;
        }
        self.release(
            readiness,
            visible_tip,
            "neither upgrade table activates an undecodable branch at or below the held height any longer; following resumes",
        );
        true
    }

    /// Ends the hold once the writer committed `visible_tip` at or above the
    /// held height. Returns whether it ended.
    pub(crate) fn release_after_commit(
        &mut self,
        readiness: &ComposedReadiness,
        visible_tip: BlockId,
    ) -> bool {
        if self
            .holding
            .as_ref()
            .is_none_or(|held| visible_tip.height < held.height)
        {
            return false;
        }
        self.release(
            readiness,
            visible_tip,
            "the writer committed a block at or above the held height; following resumes",
        );
        true
    }

    fn release(&mut self, readiness: &ComposedReadiness, visible_tip: BlockId, why: &str) {
        let Some(upgrade) = self.holding.take() else {
            return;
        };
        readiness.update_admission_and_writer_upgrade_park(
            |state| {
                if matches!(state.cause, ReadinessCause::UpgradeNotDecodable { .. }) {
                    *state = ReadinessState::follow_syncing(
                        FollowWaitReason::CanonicalProgress,
                        None,
                        Some(visible_tip.height.value()),
                        None,
                    )
                    .with_phase(IngestPhase::FollowingTip);
                }
            },
            None,
        );
        tracing::info!(
            target: "zinder::ingest",
            event = "canonical_upgrade_park_released",
            undecodable_height = upgrade.height.value(),
            visible_tip_height = visible_tip.height.value(),
            "{why}"
        );
    }
}

/// The lower of `boundary` and the height `held` stands on. At the same
/// height `boundary` names the branch.
fn lower_boundary(
    boundary: Option<UndecodableActivation>,
    held: Option<&UndecodableUpgrade>,
) -> Option<UndecodableActivation> {
    let held = held.map(|held| UndecodableActivation {
        height: held.height,
        consensus_branch_id: held.consensus_branch_id,
    });
    match (boundary, held) {
        (Some(boundary), Some(held)) if held.height < boundary.height => Some(held),
        (boundary, held) => boundary.or(held),
    }
}

fn log_hold(upgrade: &UndecodableUpgrade, visible_tip: BlockId) {
    // A refused format or bundle can sit below the visible tip only on a
    // node branch the store does not hold, so the store is not past it.
    if visible_tip.height >= upgrade.height && upgrade.named_by_schedule() {
        tracing::error!(
            target: "zinder::ingest",
            event = "canonical_store_past_undecodable_upgrade",
            undecodable_height = upgrade.height.value(),
            consensus_branch_id = %upgrade.consensus_branch_id,
            visible_tip_height = visible_tip.height.value(),
            reason = %upgrade.reason,
            "the canonical store already holds blocks at or above a network upgrade this Zinder release cannot decode, committed before the writer learned of it; the writer commits nothing more. Upgrade Zinder to a release that supports the upgrade, then rebuild the canonical store and every store derived from it"
        );
        return;
    }
    tracing::error!(
        target: "zinder::ingest",
        event = "canonical_upgrade_not_decodable",
        undecodable_height = upgrade.height.value(),
        consensus_branch_id = %upgrade.consensus_branch_id,
        transaction_version = ?upgrade.transaction_version,
        visible_tip_height = visible_tip.height.value(),
        reason = %upgrade.reason,
        "canonical writer holds below block {}: {}. Upgrade Zinder to a release that supports it",
        upgrade.height.value(),
        describe_upgrade_refusal(upgrade.detail()),
    );
}

#[cfg(test)]
mod tests {
    use zinder_core::{Network, NetworkUpgradeActivation};
    use zinder_runtime::Readiness;
    use zinder_source::decode::DecodeError;

    use super::*;

    const UNKNOWN_BRANCH: u32 = 0xFFFF_FFF0;
    const NU7_BRANCH: u32 = 0x7719_0AD9;
    const SAPLING_BRANCH: u32 = 0x76B8_09BB;
    /// The draft NU8 branch, which this build decodes through Zakura's library.
    const NU8_BRANCH: u32 = 0x42E1_3092;

    fn activations(entries: &[(u32, u32)]) -> Result<NetworkUpgradeActivations, String> {
        NetworkUpgradeActivations::new(
            Network::ZcashRegtest,
            entries
                .iter()
                .map(|(branch_id, height)| NetworkUpgradeActivation {
                    branch_id: ConsensusBranchId::new(*branch_id),
                    activation_height: BlockHeight::new(*height),
                    name: format!("{branch_id:08x}"),
                })
                .collect(),
        )
        .map_err(|error| error.to_string())
    }

    fn refusal(source: DecodeError) -> CanonicalFollowError {
        CanonicalFollowError::BlockConstruction {
            height: BlockHeight::new(10),
            source: CanonicalBlockConstructionError::BlockParseFailed { source },
        }
    }

    fn unknown_branch(branch_id: u32) -> DecodeError {
        DecodeError::UnknownConsensusBranch {
            branch_id,
            reason: "unknown branch".to_owned(),
        }
    }

    fn classify(
        error: &CanonicalFollowError,
        schedule: &NetworkUpgradeActivations,
    ) -> Option<UndecodableUpgrade> {
        let (height, newer_protocol) = newer_protocol_refusal(error)?;
        corroborate(height, newer_protocol, schedule, error)
    }

    const fn activation(height: u32, branch_id: u32) -> UndecodableActivation {
        UndecodableActivation {
            height: BlockHeight::new(height),
            consensus_branch_id: ConsensusBranchId::new(branch_id),
        }
    }

    fn tip(height: u32) -> BlockId {
        BlockId::new(
            BlockHeight::new(height),
            zinder_core::BlockHash::from_bytes([7; 32]),
        )
    }

    #[test]
    fn an_unknown_branch_the_schedule_activates_at_the_block_parks() -> Result<(), String> {
        let schedule = activations(&[(NU7_BRANCH, 1), (UNKNOWN_BRANCH, 10)])?;
        let upgrade = classify(&refusal(unknown_branch(UNKNOWN_BRANCH)), &schedule)
            .ok_or("an activated unknown branch must park")?;
        assert_eq!(upgrade.height, BlockHeight::new(10));
        assert_eq!(
            upgrade.consensus_branch_id,
            ConsensusBranchId::new(UNKNOWN_BRANCH)
        );
        assert_eq!(upgrade.transaction_version, None);
        assert!(
            upgrade.reason.contains("unknown branch"),
            "{}",
            upgrade.reason
        );
        Ok(())
    }

    #[test]
    fn v7_outer_envelope_refusal_with_changed_transparent_payload_corroborates()
    -> Result<(), String> {
        let make_v7 = |branch_id: u32, with_bundle_7: bool| -> Vec<u8> {
            let mut bytes: Vec<u8> = [0x8000_0007_u32, DECODED_VERSION_7_GROUP, branch_id, 0]
                .iter()
                .flat_map(|field| field.to_le_bytes())
                .collect();
            if with_bundle_7 {
                bytes.extend([1, 7, 0]);
                bytes.extend((-1_i64).to_le_bytes());
            } else {
                bytes.push(0);
            }
            bytes.extend([1, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0, 0x01, 0]);
            bytes
        };

        let unknown_branch_id = 0xDEAD_BEEF_u32;
        let unknown_err =
            zinder_source::decode::decode_transaction(&make_v7(unknown_branch_id, false))
                .err()
                .ok_or("unknown branch v7 decoded")?;
        let unknown_schedule = activations(&[(NU7_BRANCH, 1), (unknown_branch_id, 10)])?;
        let unknown_upgrade = classify(&refusal(unknown_err), &unknown_schedule)
            .ok_or("unknown branch refusal with changed transparent payload must park")?;
        assert_eq!(
            unknown_upgrade.consensus_branch_id,
            ConsensusBranchId::new(unknown_branch_id)
        );

        let bundle_7_err = zinder_source::decode::decode_transaction(&make_v7(NU8_BRANCH, true))
            .err()
            .ok_or("bundle type 7 v7 decoded")?;
        let nu8_schedule = activations(&[(NU7_BRANCH, 1), (NU8_BRANCH, 10)])?;
        let bundle_7_upgrade = classify(&refusal(bundle_7_err), &nu8_schedule)
            .ok_or("bundle type 7 refusal with changed transparent payload must park")?;
        assert_eq!(
            bundle_7_upgrade.consensus_branch_id,
            ConsensusBranchId::new(NU8_BRANCH)
        );
        assert_eq!(bundle_7_upgrade.transaction_version, Some(7));

        // A recognized pre-NU8 branch does not admit v7; even with unregistered
        // bundle type 7 and a byte-layer failure, it is malformed and must not
        // park the writer under an NU8 schedule.
        let pre_nu8_err = zinder_source::decode::decode_transaction(&make_v7(NU7_BRANCH, true))
            .err()
            .ok_or("pre-NU8 branch v7 decoded")?;
        assert!(matches!(pre_nu8_err, DecodeError::Malformed { .. }));
        assert_eq!(pre_nu8_err.newer_protocol(), None);
        assert_eq!(classify(&refusal(pre_nu8_err), &nu8_schedule), None);
        Ok(())
    }

    #[test]
    fn a_refusal_the_schedule_does_not_corroborate_keeps_its_error() -> Result<(), String> {
        let unknown_active = activations(&[(NU7_BRANCH, 1), (UNKNOWN_BRANCH, 10)])?;
        // A branch other than the one the schedule activates is garbage.
        assert_eq!(
            classify(&refusal(unknown_branch(0xFFFF_FFF1)), &unknown_active),
            None
        );
        // The schedule activates the unknown branch only above the block.
        let later = activations(&[(NU7_BRANCH, 1), (UNKNOWN_BRANCH, 11)])?;
        assert_eq!(
            classify(&refusal(unknown_branch(UNKNOWN_BRANCH)), &later),
            None
        );
        // A newer transaction version under a branch this build decodes, NU8
        // included.
        for known in [
            activations(&[(NU7_BRANCH, 1)])?,
            activations(&[(NU7_BRANCH, 1), (NU8_BRANCH, 10)])?,
        ] {
            assert_eq!(classify(&version_eight(), &known), None);
        }
        // An unknown branch the schedule activates where NU8 is active.
        let nu8_active = activations(&[(NU7_BRANCH, 1), (NU8_BRANCH, 10)])?;
        assert_eq!(
            classify(&refusal(unknown_branch(UNKNOWN_BRANCH)), &nu8_active),
            None
        );
        // Version 7 refused under the version group ID this build decodes is
        // malformed, not newer, even under an unknown active branch.
        assert_eq!(
            classify(&version_seven(DECODED_VERSION_7_GROUP), &unknown_active),
            None
        );
        // Another version 7 draft under a decodable branch that does not
        // admit version 7.
        let nu7_active = activations(&[(SAPLING_BRANCH, 1), (NU7_BRANCH, 10)])?;
        for version_group_id in OTHER_VERSION_7_GROUPS {
            assert_eq!(
                classify(&version_seven(version_group_id), &nu7_active),
                None
            );
        }
        // Malformed bytes never park, whatever the schedule says.
        let malformed = refusal(DecodeError::Malformed {
            reason: "truncated".to_owned(),
        });
        assert_eq!(classify(&malformed, &unknown_active), None);
        assert_eq!(
            newer_protocol_refusal(&CanonicalFollowError::BlockConstruction {
                height: BlockHeight::new(10),
                source: CanonicalBlockConstructionError::EmptySourcePayload,
            }),
            None
        );
        Ok(())
    }

    #[test]
    fn a_newer_transaction_version_under_an_unknown_active_branch_parks() -> Result<(), String> {
        let schedule = activations(&[(NU7_BRANCH, 1), (NU8_BRANCH, 5), (UNKNOWN_BRANCH, 8)])?;
        let upgrade = classify(&version_eight(), &schedule)
            .ok_or("a newer version under an unknown active branch must park")?;
        assert_eq!(upgrade.transaction_version, Some(8));
        assert_eq!(
            upgrade.detail(),
            UpgradeNotDecodableDetail {
                height: 10,
                consensus_branch_id: UNKNOWN_BRANCH,
                transaction_version: Some(8),
            }
        );
        Ok(())
    }

    /// Version 7 under a version group ID this build does not decode parks
    /// where NU8, which admits version 7, is active, naming the version and
    /// the version group ID. No upgrade table names such a hold.
    #[test]
    fn another_version_7_draft_under_nu8_parks() -> Result<(), String> {
        let schedule = activations(&[(NU7_BRANCH, 1), (NU8_BRANCH, 10)])?;
        for (version_group_id, hex) in OTHER_VERSION_7_GROUPS
            .into_iter()
            .zip(["fffffff7", "6e755f38"])
        {
            let upgrade = classify(&version_seven(version_group_id), &schedule)
                .ok_or("another version 7 draft under NU8 must park")?;
            assert_eq!(
                upgrade.detail(),
                UpgradeNotDecodableDetail {
                    height: 10,
                    consensus_branch_id: NU8_BRANCH,
                    transaction_version: Some(7),
                }
            );
            assert!(!upgrade.named_by_schedule());
            assert!(
                upgrade
                    .reason
                    .contains(&format!("transaction version 7, version group ID {hex}")),
                "{}",
                upgrade.reason
            );
        }
        // Under a branch this build does not decode, the schedule names it.
        let unknown_active = activations(&[(NU8_BRANCH, 1), (UNKNOWN_BRANCH, 10)])?;
        let upgrade = classify(&version_seven(0xFFFF_FFF7), &unknown_active)
            .ok_or("a version 7 draft under an unknown active branch must park")?;
        assert_eq!(upgrade.transaction_version, Some(7));
        assert!(upgrade.named_by_schedule());
        Ok(())
    }

    /// A version 7 bundle this build does not decode parks where NU8, which
    /// admits version 7, is active, and names the bundle in its reason.
    #[test]
    fn an_undecoded_bundle_under_nu8_parks() -> Result<(), String> {
        let nu8_active = activations(&[(NU7_BRANCH, 1), (NU8_BRANCH, 10)])?;
        let nu7_active = activations(&[(SAPLING_BRANCH, 1), (NU7_BRANCH, 10)])?;
        for (refused, named) in [
            (bundle_type(6), "(bundle type 6)"),
            (bundle_type(7), "(bundle type 7)"),
            (bundle_variant(5, 1), "(bundle type 5, variant 1)"),
        ] {
            let upgrade =
                classify(&refused, &nu8_active).ok_or("an undecoded bundle under NU8 must park")?;
            assert_eq!(
                upgrade.detail(),
                UpgradeNotDecodableDetail {
                    height: 10,
                    consensus_branch_id: NU8_BRANCH,
                    transaction_version: Some(7),
                }
            );
            assert!(!upgrade.named_by_schedule());
            assert!(upgrade.reason.contains(named), "{}", upgrade.reason);
            // A branch that does not admit version 7 carries no bundle.
            assert_eq!(classify(&refused, &nu7_active), None, "{named}");
        }
        Ok(())
    }

    /// A version 7 post-quantum output under a format and scheme pair this
    /// build does not define parks where NU8 is active, like an undecoded
    /// bundle, and names the pair in its reason.
    #[test]
    fn an_undefined_post_quantum_scheme_under_nu8_parks() -> Result<(), String> {
        let nu8_active = activations(&[(NU7_BRANCH, 1), (NU8_BRANCH, 10)])?;
        let nu7_active = activations(&[(SAPLING_BRANCH, 1), (NU7_BRANCH, 10)])?;
        let refused = refusal(DecodeError::UnsupportedPostQuantumScheme {
            format: 0,
            scheme: 2,
            reason: "PQ output format and scheme are not defined".to_owned(),
        });
        let upgrade = classify(&refused, &nu8_active)
            .ok_or("an undefined post-quantum scheme under NU8 must park")?;
        assert_eq!(
            upgrade.detail(),
            UpgradeNotDecodableDetail {
                height: 10,
                consensus_branch_id: NU8_BRANCH,
                transaction_version: Some(7),
            }
        );
        assert!(!upgrade.named_by_schedule());
        assert!(
            upgrade
                .reason
                .contains("(post-quantum output format 0, scheme 2)"),
            "{}",
            upgrade.reason
        );
        // A branch that does not admit version 7 carries no post-quantum
        // output.
        assert_eq!(classify(&refused, &nu7_active), None);
        Ok(())
    }

    /// A hold on a refused transaction format bounds only replacements, and
    /// only a commit at or above it ends it.
    #[test]
    fn a_format_hold_bounds_only_replacements_and_ends_only_by_a_commit() -> Result<(), String> {
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let mut park = UpgradePark::default();
        let format_hold = UndecodableUpgrade {
            transaction_version: Some(7),
            ..UndecodableUpgrade::scheduled(activation(10, NU8_BRANCH))
        };
        park.hold(format_hold, &readiness, tip(9));
        assert_eq!(park.bound(None), None);
        assert_eq!(
            park.bound(Some(activation(12, UNKNOWN_BRANCH))),
            Some(activation(12, UNKNOWN_BRANCH))
        );
        assert_eq!(
            park.replacement_bound(None),
            Some(activation(10, NU8_BRANCH))
        );
        assert_eq!(
            park.replacement_bound(Some(activation(12, UNKNOWN_BRANCH))),
            Some(activation(10, NU8_BRANCH))
        );
        assert_eq!(
            park.replacement_bound(Some(activation(8, UNKNOWN_BRANCH))),
            Some(activation(8, UNKNOWN_BRANCH))
        );
        assert_eq!(
            park.replacement_bound(Some(activation(10, UNKNOWN_BRANCH))),
            Some(activation(10, UNKNOWN_BRANCH))
        );

        // No table names the hold, so a table read in this run never ends it.
        let schedules = UpgradeSchedules::new(Arc::new(activations(&[(SAPLING_BRANCH, 1)])?));
        schedules.node.lock().current = Some(Arc::new(activations(&[
            (SAPLING_BRANCH, 1),
            (NU8_BRANCH, 5),
        ])?));
        assert!(!park.release_unless_scheduled(&schedules, &readiness, tip(9)));
        assert_eq!(
            readiness.writer_upgrade_park(),
            Some(UpgradeNotDecodableDetail {
                height: 10,
                consensus_branch_id: NU8_BRANCH,
                transaction_version: Some(7),
            })
        );
        assert!(!park.release_after_commit(&readiness, tip(9)));
        assert!(park.release_after_commit(&readiness, tip(10)));
        assert_eq!(readiness.writer_upgrade_park(), None);
        assert_eq!(park.replacement_bound(None), None);

        // A scheduled hold bounds the writer, and never a replacement alone.
        park.hold(
            UndecodableUpgrade::scheduled(activation(10, UNKNOWN_BRANCH)),
            &readiness,
            tip(9),
        );
        assert_eq!(park.bound(None), Some(activation(10, UNKNOWN_BRANCH)));
        assert_eq!(park.replacement_bound(None), None);
        Ok(())
    }

    #[test]
    fn the_first_undecodable_activation_is_the_lowest_undecodable_active_branch()
    -> Result<(), String> {
        assert_eq!(
            first_undecodable_activation(&activations(&[(SAPLING_BRANCH, 1), (NU7_BRANCH, 5)])?),
            None
        );
        // NU8 is decodable through Zakura's library, so it never holds, and
        // an unknown branch above it still does.
        assert_eq!(
            first_undecodable_activation(&activations(&[
                (SAPLING_BRANCH, 1),
                (NU7_BRANCH, 5),
                (NU8_BRANCH, 8),
            ])?),
            None
        );
        assert_eq!(
            first_undecodable_activation(&activations(&[
                (SAPLING_BRANCH, 1),
                (NU8_BRANCH, 8),
                (UNKNOWN_BRANCH, 12),
            ])?),
            Some(activation(12, UNKNOWN_BRANCH))
        );
        assert_eq!(
            first_undecodable_activation(&activations(&[
                (SAPLING_BRANCH, 1),
                (UNKNOWN_BRANCH, 9),
                (0xFFFF_FFF1, 12),
            ])?),
            Some(activation(9, UNKNOWN_BRANCH))
        );
        // An entry that another at its height supersedes never holds, and
        // the entry that supersedes it does.
        assert_eq!(
            first_undecodable_activation(&activations(&[
                (SAPLING_BRANCH, 1),
                (UNKNOWN_BRANCH, 6),
                (NU7_BRANCH, 6),
            ])?),
            None
        );
        assert_eq!(
            first_undecodable_activation(&activations(&[
                (SAPLING_BRANCH, 1),
                (NU7_BRANCH, 6),
                (UNKNOWN_BRANCH, 6),
            ])?),
            Some(activation(6, UNKNOWN_BRANCH))
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_due_table_read_reports_and_keeps_its_failure() -> Result<(), String> {
        use zinder_testkit::mock_node_source::{MockNodeFault, MockNodeSource};

        let schedules = UpgradeSchedules::new(Arc::new(activations(&[(SAPLING_BRANCH, 1)])?));
        let cancel = CancellationToken::new();
        let node = MockNodeSource::empty();
        let timeout = (Duration::from_secs(5), &cancel);
        assert_eq!(
            schedules
                .read_node_table_if_due((Duration::ZERO, None), &node, None, timeout)
                .await,
            NodeTableRead::Answered
        );
        assert!(!schedules.take_failed_read(), "an answer is no failure");
        node.set_fault(Some(MockNodeFault::unavailable("connection refused")));
        assert_eq!(
            schedules
                .read_node_table_if_due((Duration::from_hours(1), None), &node, None, timeout)
                .await,
            NodeTableRead::Failed
        );
        assert!(
            schedules.take_failed_read(),
            "the failure is kept until taken"
        );
        assert!(!schedules.take_failed_read(), "a failure is taken once");
        assert_eq!(
            schedules
                .read_node_table_if_due((Duration::from_hours(1), None), &node, None, timeout)
                .await,
            NodeTableRead::NotDue
        );
        Ok(())
    }

    #[test]
    fn the_boundary_is_the_lower_of_the_admitted_and_node_tables() -> Result<(), String> {
        let schedules = UpgradeSchedules::new(Arc::new(activations(&[
            (SAPLING_BRANCH, 1),
            (UNKNOWN_BRANCH, 20),
        ])?));
        assert_eq!(schedules.boundary(), Some(activation(20, UNKNOWN_BRANCH)));
        schedules.node.lock().current = Some(Arc::new(activations(&[
            (SAPLING_BRANCH, 1),
            (0xFFFF_FFF1, 15),
        ])?));
        assert_eq!(schedules.boundary(), Some(activation(15, 0xFFFF_FFF1)));
        schedules.node.lock().current = Some(Arc::new(activations(&[
            (SAPLING_BRANCH, 1),
            (0xFFFF_FFF1, 25),
        ])?));
        assert_eq!(schedules.boundary(), Some(activation(20, UNKNOWN_BRANCH)));
        // At the same height the node's table names the branch.
        schedules.node.lock().current = Some(Arc::new(activations(&[
            (SAPLING_BRANCH, 1),
            (0xFFFF_FFF1, 20),
        ])?));
        assert_eq!(schedules.boundary(), Some(activation(20, 0xFFFF_FFF1)));
        Ok(())
    }

    /// The hold survives every other cause and bounds the writer below it.
    ///
    /// It keeps the transaction version a refusal reported, and clears only
    /// on a commit at or above it or on a node table, read in this run, that
    /// no longer reaches it.
    #[test]
    fn a_hold_clears_only_by_a_commit_past_it_or_a_schedule_that_no_longer_reaches_it()
    -> Result<(), String> {
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let mut park = UpgradePark::default();
        let refused = UndecodableUpgrade {
            transaction_version: Some(8),
            ..UndecodableUpgrade::scheduled(activation(10, UNKNOWN_BRANCH))
        };
        park.hold(refused, &readiness, tip(9));
        park.hold(
            UndecodableUpgrade::scheduled(activation(10, UNKNOWN_BRANCH)),
            &readiness,
            tip(9),
        );
        let held = Some(UpgradeNotDecodableDetail {
            height: 10,
            consensus_branch_id: UNKNOWN_BRANCH,
            transaction_version: Some(8),
        });
        assert_eq!(readiness.writer_upgrade_park(), held);

        readiness.publish_admission(ReadinessState::node_unavailable_with_detail(
            zinder_runtime::NodeUnavailableDetail {
                failure_class: "transport",
                last_reason: std::borrow::Cow::Borrowed("connection refused"),
                consecutive_failures: 1,
                outage_seconds: 0,
            },
            Some(9),
        ));
        assert_eq!(readiness.writer_upgrade_park(), held);

        let schedules = UpgradeSchedules::new(Arc::new(activations(&[(SAPLING_BRANCH, 1)])?));
        // No node table read in this run establishes anything yet.
        assert!(!park.release_unless_scheduled(&schedules, &readiness, tip(9)));
        assert_eq!(park.bound(None), Some(activation(10, UNKNOWN_BRANCH)));
        assert_eq!(
            park.bound(Some(activation(8, 0xFFFF_FFF1))),
            Some(activation(8, 0xFFFF_FFF1))
        );
        // The held block bounds the writer below a higher table boundary,
        // and at the same height the table names the branch.
        assert_eq!(
            park.bound(Some(activation(12, 0xFFFF_FFF1))),
            Some(activation(10, UNKNOWN_BRANCH))
        );
        assert_eq!(
            park.bound(Some(activation(10, 0xFFFF_FFF1))),
            Some(activation(10, 0xFFFF_FFF1))
        );
        schedules.node.lock().current = Some(Arc::new(activations(&[
            (SAPLING_BRANCH, 1),
            (UNKNOWN_BRANCH, 10),
        ])?));
        assert!(!park.release_unless_scheduled(&schedules, &readiness, tip(9)));
        schedules.node.lock().current = Some(Arc::new(activations(&[
            (SAPLING_BRANCH, 1),
            (UNKNOWN_BRANCH, 8),
        ])?));
        assert!(!park.release_unless_scheduled(&schedules, &readiness, tip(9)));
        assert!(!park.release_after_commit(&readiness, tip(9)));
        assert_eq!(readiness.writer_upgrade_park(), held);

        assert!(park.release_after_commit(&readiness, tip(10)));
        assert_eq!(readiness.writer_upgrade_park(), None);
        assert!(park.holding().is_none());

        park.hold(
            UndecodableUpgrade::scheduled(activation(10, UNKNOWN_BRANCH)),
            &readiness,
            tip(9),
        );
        schedules.node.lock().current = Some(Arc::new(activations(&[
            (SAPLING_BRANCH, 1),
            (UNKNOWN_BRANCH, 11),
        ])?));
        assert!(park.release_unless_scheduled(&schedules, &readiness, tip(9)));
        assert_eq!(readiness.writer_upgrade_park(), None);
        assert_eq!(park.bound(None), None);
        assert!(matches!(
            readiness.admission_state().cause,
            ReadinessCause::Syncing { .. }
        ));
        Ok(())
    }

    #[test]
    fn runtime_admission_deduplicates_refused_tables_until_tip_reorgs_below_or_table_changes()
    -> Result<(), String> {
        let initial = Arc::new(activations(&[(SAPLING_BRANCH, 1)])?);
        let revised = Arc::new(activations(&[(SAPLING_BRANCH, 1), (NU8_BRANCH, 10)])?);
        let revised_later = Arc::new(activations(&[(SAPLING_BRANCH, 1), (NU8_BRANCH, 12)])?);
        let mut schedules = UpgradeSchedules::new(Arc::clone(&initial));

        assert_eq!(schedules.pending_admission(BlockHeight::new(5)), None);

        {
            let mut node = schedules.node.lock();
            node.current = Some(Arc::clone(&initial));
            node.from_primary = true;
        }
        assert_eq!(schedules.pending_admission(BlockHeight::new(5)), None);

        {
            let mut node = schedules.node.lock();
            node.current = Some(Arc::clone(&revised));
            node.from_primary = true;
        }
        assert_eq!(
            schedules.pending_admission(BlockHeight::new(10)),
            Some(Arc::clone(&revised))
        );

        // Switching endpoints clears primary provenance so a cached fallback
        // table is never admitted even if the active position returns to 0.
        schedules.on_endpoint_switch();
        assert_eq!(schedules.pending_admission(BlockHeight::new(10)), None);
        schedules.node.lock().from_primary = true;

        schedules.record_admission_refused(Arc::clone(&revised), 1, BlockHeight::new(10));
        assert_eq!(schedules.pending_admission(BlockHeight::new(10)), None);
        assert_eq!(schedules.pending_admission(BlockHeight::new(11)), None);
        // A reorg below the refused tip allows retrying the same table.
        assert_eq!(
            schedules.pending_admission(BlockHeight::new(9)),
            Some(Arc::clone(&revised))
        );
        // A different table from the node is tried immediately even above the refused tip.
        {
            let mut node = schedules.node.lock();
            node.current = Some(Arc::clone(&revised_later));
            node.from_primary = true;
        }
        assert_eq!(
            schedules.pending_admission(BlockHeight::new(11)),
            Some(Arc::clone(&revised_later))
        );

        schedules.record_admitted(Arc::clone(&revised_later), 1, 2, BlockHeight::new(11));
        assert_eq!(schedules.admitted().as_ref(), revised_later.as_ref());
        assert_eq!(schedules.pending_admission(BlockHeight::new(11)), None);
        Ok(())
    }

    /// The version 7 version group ID this build decodes.
    const DECODED_VERSION_7_GROUP: u32 = 0x8787_A320;
    /// Version 7 version group IDs this build does not decode: the one
    /// zcash/zips#1519 assigns, and the one zcash/librustzcash#2271 uses.
    const OTHER_VERSION_7_GROUPS: [u32; 2] = [0xFFFF_FFF7, 0x6E75_5F38];

    /// A version 7 transaction under `version_group_id`, refused for its
    /// format.
    fn version_seven(version_group_id: u32) -> CanonicalFollowError {
        refusal(DecodeError::UnsupportedTransactionFormat {
            header: 0x8000_0007,
            version_group_id,
            reason: "Unknown transaction format".to_owned(),
        })
    }

    /// A version 7 transaction that carries `bundle_type`, which this build
    /// does not decode.
    fn bundle_type(bundle_type: u32) -> CanonicalFollowError {
        refusal(DecodeError::UnsupportedBundleType {
            bundle_type,
            reason: "the v7 bundle is not registered".to_owned(),
        })
    }

    /// A version 7 transaction that carries `bundle_type` under `variant`,
    /// which this build does not decode.
    fn bundle_variant(bundle_type: u32, variant: u32) -> CanonicalFollowError {
        refusal(DecodeError::UnsupportedBundleVariant {
            bundle_type,
            variant,
            reason: "the v7 bundle is not registered".to_owned(),
        })
    }

    /// A version 8 transaction, the first version above every version this
    /// build decodes.
    fn version_eight() -> CanonicalFollowError {
        refusal(DecodeError::UnsupportedTransactionFormat {
            header: 0x8000_0008,
            version_group_id: 0x1234_5678,
            reason: "version 8".to_owned(),
        })
    }
}
