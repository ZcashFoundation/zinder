//! Wallet following parked on a transition over its logical-byte limit.
//!
//! The refusal is deterministic. The persisted wallet cursor plans the same
//! transition again, and the same limit refuses it at the same point, so
//! exiting only starts a supervisor restart loop. A parked projector stays up,
//! reports `wallet_transition_limit_exceeded`, holds and renews a canonical
//! retention lease anchored at the first unapplied event so ingest does not
//! prune it while parked or restarting after a limit increase, and plans again
//! when the writer commits a transition that differs from the refused one.

use std::time::Duration;

use tokio_util::sync::CancellationToken;
use zinder_core::UnixTimestampMillis;
use zinder_runtime::{Readiness, ReadinessState};
use zinder_store::{CanonicalEventFence, CanonicalRetainedEvent};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;

use super::{
    CanonicalSecondarySlot, NextWalletTransition, ProjectorControlTasks,
    RetainedEventPageValidation,
    canonical_writer_control::{
        CanonicalRetentionLease, CanonicalWriterControlClient, CanonicalWriterControlError,
        ParkedRetentionLeaseState,
    },
    config::{ProjectorConfig, ProjectorError},
    converge_on_writer_fence, fetch_retained_event_page_to_target,
    following_readiness::FollowingReadiness,
    lease_expiry, plan_next_wallet_transition,
    projector_control::ProjectorControlCommand,
    rebuild_required_for_expired_cursor,
};

/// A following transition the wallet store refused for its logical-byte limit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RefusedTransition {
    /// Canonical fence the refused transition would have published.
    pub(crate) resulting_fence: CanonicalEventFence,
    /// Earliest retained event the refused transition must still be able to replay.
    pub(crate) first_event: CanonicalRetainedEvent,
    /// Logical bytes accounted when planning stopped, a lower bound on what
    /// the complete transition needs.
    pub(crate) required_bytes: u64,
    /// Configured limit the transition exceeded.
    pub(crate) limit_bytes: u64,
}

impl RefusedTransition {
    /// Whether `next` is the refused transition again.
    ///
    /// The wallet cursor does not move while following is parked and retained
    /// events never change, so a plan that ends at the same fence replays the
    /// same blocks and would be refused at the same point.
    pub(crate) fn is_planned_again(&self, next: &NextWalletTransition) -> bool {
        next.resulting_fence() == self.resulting_fence
    }

    /// Logs the park once and publishes its readiness.
    fn announce(&self, readiness: &Readiness, wallet_height: u32, target_height: u32) {
        let error = ProjectorError::WalletTransitionLogicalByteLimit {
            limit_bytes: self.limit_bytes,
            required_bytes: self.required_bytes,
        };
        tracing::error!(
            target: "zinder::projector",
            event = "wallet_projection_following_parked",
            %error,
            required_bytes = self.required_bytes,
            limit_bytes = self.limit_bytes,
            wallet_height,
            target_height,
            "wallet following parked on a refused transition; the projector stays not ready and holds canonical event retention"
        );
        self.publish(readiness, wallet_height, target_height);
    }

    fn publish(&self, readiness: &Readiness, wallet_height: u32, target_height: u32) {
        readiness.set(ReadinessState::wallet_transition_limit_exceeded(
            self.required_bytes,
            self.limit_bytes,
            Some(wallet_height),
            Some(target_height),
        ));
    }
}

/// How a parked follower stopped waiting.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ParkedFollowing {
    /// Shutdown was requested; the retention lease remains held on the writer
    /// so raising the limit and restarting can resume without a rebuild.
    Cancelled,
    /// A later writer event changed the next transition, so following plans
    /// and applies it before releasing the held lease.
    TransitionChanged,
}

/// Holds wallet following on `refused` until shutdown or a writer event that
/// changes the next transition.
///
/// The wallet cursor stays unchanged, and a canonical retention lease anchored
/// at `refused.first_event` prevents ingest from pruning the stalled cursor.
/// Readiness reports `wallet_transition_limit_exceeded` with the wallet tip
/// and the writer tip it cannot reach. Owner-control commands are refused,
/// because the wallet cannot reach the canonical fence a state bundle would
/// capture. Any other failure ends following as it would outside the park.
#[allow(
    clippy::too_many_arguments,
    reason = "the park keeps the storage owners, retention lease, refusal, and cancellation explicit, as the follow loop does"
)]
pub(super) async fn park_on_refused_transition(
    config: &ProjectorConfig,
    readiness: &Readiness,
    cancel: &CancellationToken,
    canonical: &mut CanonicalSecondarySlot,
    canonical_control: &mut CanonicalWriterControlClient,
    control: &mut ProjectorControlTasks,
    parked_lease: &mut ParkedRetentionLeaseState,
    wallet_source: WalletCanonicalSourceIdentity,
    refused: &RefusedTransition,
    target_height: u32,
) -> Result<ParkedFollowing, ProjectorError> {
    let lease_duration = config.follow.parked_retention_lease_duration;
    ensure_parked_retention_lease(
        canonical_control,
        parked_lease,
        refused.first_event,
        lease_duration,
    )
    .await?;
    let wallet_position = wallet_source.source_position();
    let wallet_height = wallet_position.tip.height.value();
    refused.announce(readiness, wallet_height, target_height);
    // Convergence reports lag into a readiness nobody serves, so the park
    // cause stays published until following resumes.
    let unserved = Readiness::default();
    let mut convergence_readiness = FollowingReadiness::for_wallet(&unserved, wallet_height);
    let mut planned_at_writer_sequence =
        Some(canonical.get()?.event_fence().chain_event_sequence());
    let poll_interval = parked_poll_interval(config.follow.poll_interval, lease_duration);
    loop {
        // A refused command falls through to lease renewal and the writer poll,
        // so a client that retries faster than the poll interval cannot starve
        // either.
        if let Some(command) = control.next_command_or_poll(cancel, poll_interval).await? {
            refuse_parked_command(command, refused);
        }
        if cancel.is_cancelled() {
            return Ok(ParkedFollowing::Cancelled);
        }
        ensure_parked_retention_lease(
            canonical_control,
            parked_lease,
            refused.first_event,
            lease_duration,
        )
        .await?;
        let writer_sequence = canonical_control
            .writer_status()
            .await?
            .fence
            .map(|fence| fence.event_sequence);
        if writer_sequence == planned_at_writer_sequence {
            continue;
        }
        let Some(writer_fence) = converge_on_writer_fence(
            canonical,
            canonical_control,
            &mut convergence_readiness,
            Some(wallet_position.event_sequence),
            cancel,
            config.fence_convergence_timeout,
        )
        .await?
        else {
            return Ok(ParkedFollowing::Cancelled);
        };
        ensure_parked_retention_lease(
            canonical_control,
            parked_lease,
            refused.first_event,
            lease_duration,
        )
        .await?;
        let Some(next) =
            replan_parked_transition(canonical_control, canonical.get()?, wallet_source).await?
        else {
            planned_at_writer_sequence = None;
            continue;
        };
        planned_at_writer_sequence = Some(canonical.get()?.event_fence().chain_event_sequence());
        if !refused.is_planned_again(&next) {
            tracing::info!(
                target: "zinder::projector",
                event = "wallet_projection_following_unparked",
                wallet_height,
                target_height = writer_fence.writer_tip_height(),
                "a later canonical event changed the refused wallet transition; following plans it again"
            );
            return Ok(ParkedFollowing::TransitionChanged);
        }
        refused.publish(readiness, wallet_height, writer_fence.writer_tip_height());
    }
}

async fn replan_parked_transition(
    canonical_control: &mut CanonicalWriterControlClient,
    canonical: &zinder_store::RocksDbCanonicalSecondary,
    wallet_source: WalletCanonicalSourceIdentity,
) -> Result<Option<NextWalletTransition>, ProjectorError> {
    let retained_events = match fetch_retained_event_page_to_target(
        canonical_control,
        canonical,
        wallet_source,
        canonical.event_fence(),
    )
    .await
    {
        Ok(RetainedEventPageValidation::Events(events)) => events,
        Ok(RetainedEventPageValidation::Reconverge) => return Ok(None),
        Err(error) => return Err(rebuild_required_for_expired_cursor(error)),
    };
    plan_next_wallet_transition(canonical, &retained_events).map(Some)
}

async fn ensure_parked_retention_lease(
    canonical_control: &mut CanonicalWriterControlClient,
    parked_lease: &mut ParkedRetentionLeaseState,
    anchor_event: CanonicalRetainedEvent,
    lease_duration: Duration,
) -> Result<(), ProjectorError> {
    let anchor_epoch_id = anchor_event.resulting_epoch_id().value();
    let anchor_cursor = anchor_event.cursor().as_bytes();
    let now = UnixTimestampMillis::now();
    if let Some(held) = parked_lease.held.as_mut()
        && held.matches_anchor(anchor_epoch_id, &anchor_cursor)
    {
        if !parked_lease_renewal_due(now, held.expires_at(), lease_duration) {
            return Ok(());
        }
        let next_expiry = lease_expiry(now, lease_duration);
        match canonical_control
            .renew_retention_lease(held.renewed(next_expiry))
            .await
        {
            Ok(renewed) => {
                *held = renewed;
                return Ok(());
            }
            Err(CanonicalWriterControlError::Status(status))
                if status.code() == tonic::Code::FailedPrecondition => {}
            Err(error) => return Err(error.into()),
        }
    }
    let requested = CanonicalRetentionLease::new(
        parked_lease.lease_id,
        anchor_epoch_id,
        anchor_cursor.to_vec(),
        lease_expiry(now, lease_duration),
    );
    match canonical_control.acquire_retention_lease(requested).await {
        Ok(acquired) => {
            parked_lease.held = Some(acquired);
            Ok(())
        }
        Err(CanonicalWriterControlError::Status(status))
            if status.code() == tonic::Code::FailedPrecondition =>
        {
            let floor = canonical_control
                .writer_status()
                .await?
                .oldest_retained_event_sequence;
            let anchor_sequence = anchor_event.resulting_fence().chain_event_sequence();
            if floor > anchor_sequence {
                return Err(ProjectorError::WalletRebuildRequired {
                    wallet_event_sequence: anchor_sequence.saturating_sub(1),
                    oldest_retained_event_sequence: floor,
                });
            }
            Err(CanonicalWriterControlError::Status(status).into())
        }
        Err(error) => Err(error.into()),
    }
}

/// How long a parked follower waits between checks.
///
/// A lease is renewed once less than half of it remains. Waking at least four
/// times per lease keeps a long poll interval from sleeping past that point
/// and letting the writer prune the parked cursor.
fn parked_poll_interval(poll_interval: Duration, lease_duration: Duration) -> Duration {
    poll_interval.min(lease_duration / 4)
}

fn parked_lease_renewal_due(
    now: UnixTimestampMillis,
    expires_at: UnixTimestampMillis,
    lease_duration: Duration,
) -> bool {
    lease_expiry(now, lease_duration / 2) >= expires_at
}

fn refuse_parked_command(command: ProjectorControlCommand, refused: &RefusedTransition) {
    match command {
        ProjectorControlCommand::CreateStateBundleCapture { reply, .. } => {
            let _reply_sent = reply.send(Err(tonic::Status::failed_precondition(format!(
                "wallet following is parked: its next transition needs at least {} logical bytes, more than projector.follow.max_transition_logical_bytes allows ({}), so the wallet cannot reach the canonical fence a state bundle captures; raise the limit and restart the projector",
                refused.required_bytes, refused.limit_bytes
            ))));
        }
    }
}

#[cfg(test)]
mod tests;
