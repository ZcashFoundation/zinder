//! Canonical secondary attestation against `CanonicalControl.WriterStatus`.
//!
//! Every runtime that projects or serves from a canonical `RocksDB` secondary
//! proves that the secondary exposes exactly the fence the canonical writer
//! publishes before it uses that view. This module owns the comparison, the
//! bounded catch-up loop, and the [`WriterAttestation`] rules that refuse
//! traffic while a parked or unconfirmed writer keeps attesting a frozen
//! fence, or while a writer reports damage in its store. It holds no
//! control-plane client or credential: callers read writer status through
//! their own [`CanonicalFenceProbe`].

use std::{future::Future, num::NonZeroU32, sync::Arc, time::Duration};

use parking_lot::Mutex;
use thiserror::Error;
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;
use zinder_core::{Network, wire::encode_zinder_native_chain_name};
use zinder_proto::{
    v1::{
        ingest::{CanonicalWriterFence, CanonicalWriterStatusResponse},
        ops::ReorgWindowExceededDetail,
    },
    wire::{canonical_writer_fence_message, encode_canonical_network_upgrade_schedule},
};
use zinder_store::{CanonicalActivationSchedule, CanonicalEventFence};

use crate::{ComposedReadiness, ReadinessCause, ReadinessState};

/// Relation between the writer's attested fence and a local secondary fence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CanonicalFenceRelation {
    /// The writer attests every field of the local fence.
    Matches,
    /// The writer has published events the secondary has not caught up to.
    SecondaryBehind(CanonicalFenceLag),
    /// Catching the secondary up cannot reach the writer's fence.
    Diverged(CanonicalFenceDivergence),
}

/// Ordinary replication lag between a secondary and the canonical writer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CanonicalFenceLag {
    /// Chain epochs the writer has published past the secondary.
    pub lag_chain_epochs: u64,
    /// Visible tip height of the local secondary.
    pub secondary_visible_tip_height: u32,
    /// Visible tip height the writer attests.
    pub writer_visible_tip_height: u32,
}

/// Reason a writer fence cannot be reached by catching the secondary up.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum CanonicalFenceDivergence {
    /// The writer-status response carries no fence.
    #[error("canonical writer status carries no fence")]
    MissingFence,
    /// The writer attests a different network than the secondary serves.
    #[error("canonical writer status attests a different network")]
    NetworkMismatch,
    /// The fences differ and the writer is not strictly ahead in both event
    /// sequence and chain epoch.
    #[error(
        "canonical secondary at event {secondary_event_sequence} diverged from writer fence at event {writer_event_sequence}"
    )]
    FenceMismatch {
        /// Event sequence of the local secondary.
        secondary_event_sequence: u64,
        /// Event sequence the writer attests.
        writer_event_sequence: u64,
    },
}

/// Returns the writer fence a secondary exposing `fence` must be attested by.
#[must_use]
pub fn expected_writer_fence(fence: CanonicalEventFence) -> CanonicalWriterFence {
    canonical_writer_fence_message(
        fence.chain_epoch_id(),
        fence.chain_event_sequence(),
        fence.visible_tip(),
        fence.sequence_digest(),
    )
}

/// Classifies writer status against the fence a local secondary exposes.
///
/// `local` is the fence in wire form, usually from [`expected_writer_fence`].
/// The writer serializes status reads with its commits, so a secondary can
/// trail the writer but never lead it: a writer strictly ahead in both event
/// sequence and chain epoch is lag, and every other difference in any fence
/// field is divergence.
#[must_use]
pub fn classify_canonical_writer_fence(
    status: &CanonicalWriterStatusResponse,
    network: Network,
    local: &CanonicalWriterFence,
) -> CanonicalFenceRelation {
    let Some(writer) = status.fence.as_ref() else {
        return CanonicalFenceRelation::Diverged(CanonicalFenceDivergence::MissingFence);
    };
    if status.network_name != encode_zinder_native_chain_name(network) {
        return CanonicalFenceRelation::Diverged(CanonicalFenceDivergence::NetworkMismatch);
    }
    compare_canonical_writer_fences(writer, local)
}

/// Compares a fence the writer attests with a local secondary fence, both in
/// wire form, under the ordering rules of [`classify_canonical_writer_fence`].
///
/// Use this for a writer fence that carries no network of its own, such as
/// the bound of a retained-event page; [`classify_canonical_writer_fence`]
/// checks the network of a writer-status response first.
#[must_use]
pub fn compare_canonical_writer_fences(
    writer: &CanonicalWriterFence,
    local: &CanonicalWriterFence,
) -> CanonicalFenceRelation {
    if writer == local {
        return CanonicalFenceRelation::Matches;
    }
    if writer.event_sequence > local.event_sequence && writer.chain_epoch_id > local.chain_epoch_id
    {
        return CanonicalFenceRelation::SecondaryBehind(CanonicalFenceLag {
            lag_chain_epochs: writer.chain_epoch_id - local.chain_epoch_id,
            secondary_visible_tip_height: local.visible_tip_height,
            writer_visible_tip_height: writer.visible_tip_height,
        });
    }
    CanonicalFenceRelation::Diverged(CanonicalFenceDivergence::FenceMismatch {
        secondary_event_sequence: local.event_sequence,
        writer_event_sequence: writer.event_sequence,
    })
}

/// Returns whether `status` reports exactly the network-upgrade schedule
/// revision `schedule` carries, including when neither side has admitted one.
#[must_use]
pub fn writer_attests_network_upgrade_schedule(
    status: &CanonicalWriterStatusResponse,
    schedule: Option<&CanonicalActivationSchedule>,
) -> bool {
    status.network_upgrade_schedule
        == schedule.map(|schedule| {
            encode_canonical_network_upgrade_schedule(schedule.activations(), schedule.revision())
        })
}

/// Bounds for [`converge_on_canonical_writer_fence`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CanonicalFenceConvergencePolicy {
    /// Wall-clock deadline measured from the first catch-up.
    pub timeout: Duration,
    /// Maximum catch-up rounds, or `None` to bound convergence by `timeout` alone.
    pub max_attempts: Option<NonZeroU32>,
    /// Delay after the first unconverged round.
    pub initial_delay: Duration,
    /// Ceiling for the delay, which doubles after each unconverged round.
    pub max_delay: Duration,
}

/// Local secondary and writer-status access driven by the convergence loop.
pub trait CanonicalFenceProbe {
    /// Failure that stops convergence immediately.
    type Error;

    /// Catches the local secondary up and returns the fence it now exposes in
    /// wire form, or `None` when the local view is not yet coherent and the
    /// round must be retried.
    fn catch_up(
        &mut self,
    ) -> impl Future<Output = Result<Option<CanonicalWriterFence>, Self::Error>> + Send;

    /// Reads `CanonicalControl.WriterStatus` from the canonical writer.
    ///
    /// The returned future is dropped unfinished when the convergence
    /// deadline or cancellation fires, so it must be cancel-safe.
    fn writer_status(
        &mut self,
    ) -> impl Future<Output = Result<CanonicalWriterStatusResponse, Self::Error>> + Send;

    /// Returns whether the caught-up secondary carries the network-upgrade
    /// schedule revision `status` reports.
    ///
    /// A writer can admit a schedule revision without moving its fence, so a
    /// probe that requires the revision returns `false` until its secondary
    /// catches up to it, and the round is retried like fence lag. The default
    /// accepts any revision.
    fn attests_writer_schedule(&self, _status: &CanonicalWriterStatusResponse) -> bool {
        true
    }

    /// Returns whether `error`, returned by [`Self::writer_status`], only
    /// says the writer cannot take the read yet, such as a writer whose
    /// command queue is full while it still admits its store.
    ///
    /// Convergence retries such a round with the same backoff as fence lag,
    /// until the deadline or attempt bound, instead of failing. A writer that
    /// stays busy therefore ends the attempt like a writer that does not
    /// answer. The default treats every error as a failure.
    fn writer_busy(&self, _error: &Self::Error) -> bool {
        false
    }

    /// Observes each writer status convergence reads that names a fence on
    /// the probe's network, before convergence compares that fence with the
    /// secondary's or retries.
    ///
    /// A serving reader passes each one to [`WriterAttestation::observe`] for
    /// the reader it already serves, so a halt or store damage the writer
    /// reports while the candidate still trails refuses traffic at once and
    /// is remembered through a later writer-status outage. The default
    /// ignores it, so the projector keeps converging on such a writer.
    fn observe_writer_status(&mut self, _status: &CanonicalWriterStatusResponse) {}

    /// Resolves when a retry is worth making before its backoff delay ends,
    /// such as when the store the secondary follows announces an advance.
    ///
    /// Convergence waits for the earlier of this and the delay before each
    /// retry, so the delay stays the fallback. It must be cancel-safe. The
    /// default never resolves.
    fn retry_wake(&mut self) -> impl Future<Output = ()> + Send {
        std::future::pending()
    }

    /// Observes one round in which the secondary trailed the writer, `elapsed`
    /// after convergence started.
    fn secondary_behind(&mut self, _lag: CanonicalFenceLag, _elapsed: Duration) {}

    /// Returns whether convergence may end on a round in which the caught-up
    /// secondary trails the writer by `lag`, with
    /// [`CanonicalFenceConvergence::Trailing`].
    ///
    /// A reader that authenticates each retained event against the writer
    /// before it uses that event can work from a secondary the writer has
    /// moved past once the writer attests the secondary's schedule. The
    /// default requires the writer to attest the secondary's exact fence.
    fn accepts_trailing(&self, _lag: CanonicalFenceLag) -> bool {
        false
    }
}

/// Successful end of [`converge_on_canonical_writer_fence`].
#[derive(Clone, Debug, PartialEq)]
pub enum CanonicalFenceConvergence {
    /// The writer attested the fence the probe last caught up to, with the
    /// status that attested it.
    ///
    /// Convergence does not interpret a halt or an unconfirmed tip in that
    /// status; a serving reader passes it to [`WriterAttestation::observe`].
    Converged(Box<CanonicalWriterStatusResponse>),
    /// The probe accepted a round in which the caught-up secondary trailed
    /// the writer by this lag. The writer has not attested the secondary's
    /// fence.
    Trailing(CanonicalFenceLag),
    /// Cancellation fired while the secondary was still behind.
    Cancelled,
}

/// Failure of [`converge_on_canonical_writer_fence`].
#[derive(Debug, Error)]
pub enum CanonicalFenceConvergenceError<ProbeError> {
    /// The probe failed to catch up or to read writer status.
    #[error("{0}")]
    Probe(ProbeError),
    /// The writer fence cannot be reached by catching up.
    #[error(transparent)]
    Diverged(CanonicalFenceDivergence),
    /// The secondary was still behind when the deadline or attempt bound expired.
    #[error("canonical secondary did not reach the writer fence within the convergence bounds")]
    DidNotConverge,
}

/// Catches a secondary up until the canonical writer attests its exact fence.
///
/// The writer keeps committing while a secondary converges, so lag is retried
/// with capped exponential backoff until the policy's deadline or attempt
/// bound, unless the probe accepts the lag of a round and the writer attests
/// the secondary's schedule. That round ends with
/// [`CanonicalFenceConvergence::Trailing`]. A matching fence whose schedule
/// is still behind is retried like lag. Divergence fails on the round that
/// observes it. Every status that names a fence on `network` reaches
/// [`CanonicalFenceProbe::observe_writer_status`] before its fence is
/// compared, so a refusal it carries is never lost to a retry.
///
/// Each writer-status read races the deadline and `cancel`: a read still
/// pending when either fires is dropped, so a stalled writer cannot hold the
/// loop past its bounds. A local catch-up always runs to completion, because
/// a probe may move its secondary into that work.
pub async fn converge_on_canonical_writer_fence<Probe>(
    probe: &mut Probe,
    network: Network,
    policy: CanonicalFenceConvergencePolicy,
    cancel: &CancellationToken,
) -> Result<CanonicalFenceConvergence, CanonicalFenceConvergenceError<Probe::Error>>
where
    Probe: CanonicalFenceProbe,
{
    let started = Instant::now();
    let deadline = started + policy.timeout;
    let mut delay = policy.initial_delay;
    let mut attempts: u32 = 0;
    loop {
        attempts = attempts.saturating_add(1);
        let local = probe
            .catch_up()
            .await
            .map_err(CanonicalFenceConvergenceError::Probe)?;
        let read = match local {
            Some(local) => {
                let status = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Ok(CanonicalFenceConvergence::Cancelled),
                    () = tokio::time::sleep_until(deadline) => {
                        return Err(CanonicalFenceConvergenceError::DidNotConverge);
                    }
                    status = probe.writer_status() => status,
                };
                match status {
                    Ok(status) => Some((local, status)),
                    // A busy writer answers nothing about its fence, so the
                    // round is retried like one whose secondary is behind.
                    Err(error) if probe.writer_busy(&error) => None,
                    Err(error) => return Err(CanonicalFenceConvergenceError::Probe(error)),
                }
            }
            None => None,
        };
        if let Some((local, status)) = read {
            let relation = classify_canonical_writer_fence(&status, network, &local);
            if !matches!(
                relation,
                CanonicalFenceRelation::Diverged(
                    CanonicalFenceDivergence::MissingFence
                        | CanonicalFenceDivergence::NetworkMismatch
                )
            ) {
                probe.observe_writer_status(&status);
            }
            match relation {
                CanonicalFenceRelation::Matches if probe.attests_writer_schedule(&status) => {
                    return Ok(CanonicalFenceConvergence::Converged(Box::new(status)));
                }
                CanonicalFenceRelation::Matches => {
                    probe.secondary_behind(
                        CanonicalFenceLag {
                            lag_chain_epochs: 0,
                            secondary_visible_tip_height: local.visible_tip_height,
                            writer_visible_tip_height: local.visible_tip_height,
                        },
                        started.elapsed(),
                    );
                }
                CanonicalFenceRelation::Diverged(divergence) => {
                    return Err(CanonicalFenceConvergenceError::Diverged(divergence));
                }
                CanonicalFenceRelation::SecondaryBehind(lag) => {
                    probe.secondary_behind(lag, started.elapsed());
                    if probe.attests_writer_schedule(&status) && probe.accepts_trailing(lag) {
                        return Ok(CanonicalFenceConvergence::Trailing(lag));
                    }
                }
            }
        }
        let now = Instant::now();
        if now >= deadline
            || policy
                .max_attempts
                .is_some_and(|max_attempts| attempts >= max_attempts.get())
        {
            return Err(CanonicalFenceConvergenceError::DidNotConverge);
        }
        let wait = delay.min(deadline.saturating_duration_since(now));
        if !wait_before_retry(probe, cancel, wait).await {
            return Ok(CanonicalFenceConvergence::Cancelled);
        }
        delay = delay.saturating_mul(2).min(policy.max_delay);
    }
}

/// Waits out `delay` before the next convergence round, or less when `probe`
/// announces that a retry is worth making. Returns `false` when `cancel`
/// fires first.
async fn wait_before_retry<Probe>(
    probe: &mut Probe,
    cancel: &CancellationToken,
    delay: Duration,
) -> bool
where
    Probe: CanonicalFenceProbe,
{
    tokio::select! {
        () = cancel.cancelled() => false,
        () = tokio::time::sleep(delay) => true,
        () = probe.retry_wake() => true,
    }
}

/// The canonical writer-status rules a reader applies before it admits
/// traffic on a reader generation the writer attested.
///
/// A writer parked on a reorg deeper than its window, and a writer that has
/// not confirmed its tip since it reopened, both keep attesting their frozen
/// fence, so their status refuses traffic instead. A writer that reports
/// damage in its store keeps attesting its fence while it commits, and its
/// status refuses traffic too, after a reorg halt the same status reports. A
/// halt or store damage is remembered until a valid status carries neither
/// it nor an unconfirmed tip: a writer that restarts after a park reports the
/// halt again only once it rediscovers the reorg, and a writer-status outage
/// must not reopen traffic. Only a following writer with a confirmed tip and
/// an undamaged store earns the staleness allowance that keeps a lagging
/// reader admitting traffic, and the allowance ends at
/// [`Self::stale_deadline`] whether or not a refresh is still running: a
/// reader runs each refresh through [`refresh_within_stale_deadline`], and
/// refreshes at least every [`Self::refresh_interval`] so a writer that
/// answers renews the allowance before it ends.
#[derive(Debug)]
pub struct WriterAttestation {
    network: Network,
    staleness_ceiling: Duration,
    clock: Arc<AttestationClock>,
    remembered_halt: Option<ReadinessState>,
    upgrade_park_admission: Option<ComposedReadiness>,
}

/// When the writer last attested a reader, shared with every
/// [`StaleDeadline`] the reader's [`WriterAttestation`] hands out.
#[derive(Debug, Default)]
struct AttestationClock {
    attested_at: Mutex<Option<Instant>>,
    /// Wakes a [`StaleDeadline`] waiting while no allowance runs.
    attested: Notify,
}

/// The deadline of a reader's staleness allowance.
///
/// It follows every attestation, refusal, and
/// [`WriterAttestation::end_lapsed_allowance`] the reader makes after taking
/// it, so a refresh guarded by it ends admission when the allowance in force
/// runs out, never at the end of one the refresh itself renewed.
#[derive(Clone, Debug)]
pub struct StaleDeadline {
    clock: Arc<AttestationClock>,
    staleness_ceiling: Duration,
}

impl StaleDeadline {
    /// Returns when the allowance in force runs out, which may already have
    /// passed, or `None` while no allowance runs.
    #[must_use]
    pub fn instant(&self) -> Option<Instant> {
        self.clock
            .attested_at
            .lock()
            .map(|attested_at| attested_at + self.staleness_ceiling)
    }

    /// Completes once the allowance in force has run out, at once when it
    /// already has. While no allowance runs, it waits for the next
    /// attestation.
    pub async fn passed(self) {
        loop {
            let attested = self.clock.attested.notified();
            let mut attested = std::pin::pin!(attested);
            attested.as_mut().enable();
            match self.instant() {
                Some(deadline) if deadline <= Instant::now() => return,
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => attested.await,
            }
        }
    }
}

impl WriterAttestation {
    /// Creates the rules for a reader of `network` that may serve a lagging
    /// reader for `staleness_ceiling` after the writer last attested it.
    #[must_use]
    pub fn new(network: Network, staleness_ceiling: Duration) -> Self {
        Self {
            network,
            staleness_ceiling,
            clock: Arc::new(AttestationClock::default()),
            remembered_halt: None,
            upgrade_park_admission: None,
        }
    }

    /// Records, on `admission`, the undecodable block every status of this
    /// reader's network reports, so a writer held at an upgrade this build
    /// cannot decode turns the reader's admitting state into
    /// `upgrade_not_decodable`. See
    /// [`ComposedReadiness::publish_writer_upgrade_park`].
    ///
    /// A status that refuses traffic publishes its refusal on `admission`
    /// together with the block, so a hold the status ends never uncovers the
    /// admitting state beneath it. The caller's own publication of that
    /// refusal then changes nothing.
    #[must_use]
    pub fn publishing_upgrade_park_to(mut self, admission: ComposedReadiness) -> Self {
        self.upgrade_park_admission = Some(admission);
        self
    }

    fn attested_at(&self) -> Option<Instant> {
        *self.clock.attested_at.lock()
    }

    /// Withdraws disconnected serving when the writer no longer attests the
    /// published reader. A remembered writer halt remains in force.
    pub fn withdraw_allowance(&self) {
        *self.clock.attested_at.lock() = None;
    }

    /// Returns the not-ready state `status` imposes on a reader whose visible
    /// tip is at `visible_height`, or `None` when the writer follows with a
    /// confirmed tip and reports no damage in its store.
    ///
    /// A refusal withdraws the staleness allowance. A halt, store damage, or
    /// unconfirmed tip reported for another network is not honoured; such a
    /// status clears the remembered halt and falls through to the caller's
    /// fence validation.
    pub fn observe(
        &mut self,
        status: &CanonicalWriterStatusResponse,
        visible_height: Option<u32>,
    ) -> Option<ReadinessState> {
        let refusal = self.refusal(status, visible_height);
        if refusal.is_some() {
            self.withdraw_allowance();
        }
        refusal
    }

    fn refusal(
        &mut self,
        status: &CanonicalWriterStatusResponse,
        visible_height: Option<u32>,
    ) -> Option<ReadinessState> {
        if status.network_name != encode_zinder_native_chain_name(self.network) {
            self.remembered_halt = None;
            return None;
        }
        let refusal = self.writer_refusal(status, visible_height);
        if let Some(admission) = &self.upgrade_park_admission {
            match &refusal {
                Some(refusal) => admission.publish_admission_and_writer_upgrade_park(
                    refusal.clone(),
                    status.upgrade_not_decodable,
                ),
                None => admission.publish_writer_upgrade_park(status.upgrade_not_decodable),
            }
        }
        refusal
    }

    fn writer_refusal(
        &mut self,
        status: &CanonicalWriterStatusResponse,
        visible_height: Option<u32>,
    ) -> Option<ReadinessState> {
        if let Some(halt) = status.reorg_window_exceeded {
            let halt = refusing(ReadinessCause::from(halt), visible_height);
            self.remembered_halt = Some(halt.clone());
            return Some(halt);
        }
        if let Some(damage) = status.canonical_store_damaged.as_ref() {
            let damage = refusing(ReadinessCause::from(damage), visible_height);
            self.remembered_halt = Some(damage.clone());
            return Some(damage);
        }
        if status.tip_unconfirmed {
            return Some(self.remembered_halt.clone().unwrap_or_else(|| {
                refusing(ReadinessCause::CanonicalTipUnconfirmed, visible_height)
            }));
        }
        self.remembered_halt = None;
        None
    }

    /// Remembers `halt`, which the reader learned outside writer status, and
    /// returns the state that refuses traffic on a reader whose visible tip is
    /// at `visible_height`.
    ///
    /// A reader that also probes the writer through another channel, such as
    /// ingest control, can observe a park that its own writer-status reads
    /// missed. The halt then withdraws the staleness allowance and stays, as
    /// one read from writer status would, until a later status from a
    /// following writer with a confirmed tip clears it, so the caller
    /// validates its fence against that same status before traffic resumes.
    pub fn remember_halt(
        &mut self,
        halt: ReorgWindowExceededDetail,
        visible_height: Option<u32>,
    ) -> ReadinessState {
        let halt = refusing(ReadinessCause::from(halt), visible_height);
        self.withdraw_allowance();
        self.remembered_halt = Some(halt.clone());
        halt
    }

    /// Records that a following writer with a confirmed tip attested the
    /// reader now.
    pub fn attest(&mut self) {
        *self.clock.attested_at.lock() = Some(Instant::now());
        self.clock.attested.notify_waiters();
    }

    /// Returns the halt or store damage the writer last reported, which a
    /// reader keeps publishing through writer-status failures.
    #[must_use]
    pub fn remembered_halt(&self) -> Option<ReadinessState> {
        self.remembered_halt.clone()
    }

    /// Returns the time since the last attestation while it is below the
    /// staleness ceiling; `None` once the ceiling passes or while no following
    /// writer with a confirmed tip has attested the reader.
    #[must_use]
    pub fn stale_allowance(&self) -> Option<Duration> {
        self.attested_at()
            .map(|attested_at| attested_at.elapsed())
            .filter(|staleness| *staleness < self.staleness_ceiling)
    }

    /// Returns the deadline of the staleness allowance. Its instant is when
    /// the allowance of the last attestation runs out, which may already
    /// have passed; it names none while no following writer with a confirmed
    /// tip has attested the reader since the last refusal or
    /// [`Self::end_lapsed_allowance`].
    ///
    /// A reader refreshes no later than that instant and stops admitting
    /// traffic at it unless the writer attests the reader again first, so a
    /// refresh that stalls, or a refresh loop that starts after the instant,
    /// cannot keep admitting traffic on an unattested view past it.
    #[must_use]
    pub fn stale_deadline(&self) -> StaleDeadline {
        StaleDeadline {
            clock: Arc::clone(&self.clock),
            staleness_ceiling: self.staleness_ceiling,
        }
    }

    /// Returns how long a reader waits between scheduled refreshes:
    /// `catchup_interval`, but at most half the staleness ceiling.
    ///
    /// A refresh that the writer answers attests the reader again before the
    /// allowance runs out, so a catch-up interval as long as the ceiling, or
    /// longer, cannot end admission on a reader whose writer answers.
    /// Admission ends at [`Self::stale_deadline`] only when a refresh goes
    /// unanswered for the rest of the allowance.
    #[must_use]
    pub fn refresh_interval(&self, catchup_interval: Duration) -> Duration {
        catchup_interval.min(self.staleness_ceiling / 2)
    }

    /// Forgets an attestation whose staleness allowance has run out, so its
    /// passed deadline schedules no further refresh, and returns whether it
    /// did.
    pub fn end_lapsed_allowance(&mut self) -> bool {
        let lapsed = self.attested_at().is_some() && self.stale_allowance().is_none();
        if lapsed {
            self.withdraw_allowance();
        }
        lapsed
    }

    /// Returns the state that replaces `admission` once the staleness
    /// allowance runs out before the writer attests the reader again, or
    /// `None` when `admission` already refuses traffic.
    ///
    /// A reader serving a view that trails the writer reports that lag;
    /// otherwise the writer has not answered in time, which is
    /// `writer_status_unavailable`.
    #[must_use]
    pub fn lapsed_admission(admission: &ReadinessState) -> Option<ReadinessState> {
        if !admission.cause.permits_traffic() {
            return None;
        }
        let cause = if let ReadinessCause::ServingPairStale {
            lag_chain_epochs, ..
        } = admission.cause
            && lag_chain_epochs > 0
        {
            ReadinessCause::ReplicaLagging { lag_chain_epochs }
        } else {
            ReadinessCause::WriterStatusUnavailable
        };
        Some(refusing(cause, admission.current_height))
    }
}

/// Runs `refresh` to completion, and once `deadline` passes before it
/// completes, replaces an admission state that still admits traffic with
/// its [`WriterAttestation::lapsed_admission`].
///
/// A reader runs every refresh through it with
/// [`WriterAttestation::stale_deadline`], so a refresh that stalls past the
/// staleness ceiling, such as one waiting on a writer that accepted its
/// status call and never answers, cannot hold admission open past the
/// ceiling. A deadline that has already passed ends admission before
/// `refresh` first runs. A refusal `admission` holds is kept, an attestation
/// the refresh makes moves the deadline, and a state the refresh publishes
/// afterwards replaces the lapsed one.
pub async fn refresh_within_stale_deadline<Refresh: Future>(
    deadline: StaleDeadline,
    admission: &ComposedReadiness,
    refresh: Refresh,
) -> Refresh::Output {
    let mut refresh = std::pin::pin!(refresh);
    tokio::select! {
        biased;
        () = deadline.passed() => {
            admission.update_admission(|state| {
                if let Some(lapsed) = WriterAttestation::lapsed_admission(state) {
                    *state = lapsed;
                }
            });
            refresh.await
        }
        output = &mut refresh => output,
    }
}

/// The not-ready state `cause` imposes on a reader whose visible tip is at
/// `visible_height`.
fn refusing(cause: ReadinessCause, visible_height: Option<u32>) -> ReadinessState {
    ReadinessState {
        current_height: visible_height,
        ..ReadinessState::not_ready(cause)
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, time::Duration};

    use tokio_util::sync::CancellationToken;
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, CanonicalBlockFactsSequenceDigest,
        CanonicalBlockFactsSequenceDigestVersion, ChainEpochId, Network, ShieldedProtocol,
        wire::encode_zinder_native_chain_name,
    };
    use zinder_proto::{
        v1::{
            ingest::{
                CanonicalNetworkUpgradeSchedule, CanonicalWriterFence,
                CanonicalWriterStatusResponse,
            },
            ops::{ReorgWindowExceededDetail, UpgradeNotDecodableDetail},
        },
        wire::{canonical_store_damaged_detail, canonical_writer_fence_message},
    };

    use super::{
        CanonicalFenceConvergence, CanonicalFenceConvergenceError, CanonicalFenceConvergencePolicy,
        CanonicalFenceDivergence, CanonicalFenceLag, CanonicalFenceProbe, CanonicalFenceRelation,
        WriterAttestation, classify_canonical_writer_fence, compare_canonical_writer_fences,
        converge_on_canonical_writer_fence, refresh_within_stale_deadline,
        writer_attests_network_upgrade_schedule,
    };
    use crate::{ComposedReadiness, ReadinessCause, ReadinessState};

    const NETWORK: Network = Network::ZcashRegtest;

    #[derive(Debug, Eq, PartialEq)]
    struct ProbeFailure;

    fn fence(event_sequence: u64, digest_byte: u8) -> CanonicalWriterFence {
        let height = u32::try_from(event_sequence).unwrap_or(u32::MAX);
        canonical_writer_fence_message(
            ChainEpochId::new(event_sequence),
            event_sequence,
            BlockId::new(
                BlockHeight::new(height),
                BlockHash::from_bytes([digest_byte; 32]),
            ),
            CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                event_sequence,
                [digest_byte; 32],
            ),
        )
    }

    fn status(writer: CanonicalWriterFence) -> CanonicalWriterStatusResponse {
        CanonicalWriterStatusResponse {
            network_name: encode_zinder_native_chain_name(NETWORK).to_owned(),
            fence: Some(writer),
            oldest_retained_event_sequence: 1,
            ..CanonicalWriterStatusResponse::default()
        }
    }

    fn fast_policy(timeout: Duration) -> CanonicalFenceConvergencePolicy {
        CanonicalFenceConvergencePolicy {
            timeout,
            max_attempts: None,
            initial_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(4),
        }
    }

    /// Writer that commits once per status read for `commits_remaining`
    /// reads, or forever when it is `None`.
    struct ScriptedProbe {
        secondary_sequence: u64,
        writer_sequence: u64,
        commits_remaining: Option<u32>,
        catch_ups: u32,
        schedule_lag_catch_ups: u32,
        behind_rounds: Vec<CanonicalFenceLag>,
        accepts_trailing: bool,
        /// Statuses passed to `observe_writer_status`, in order.
        observed: Vec<CanonicalWriterStatusResponse>,
    }

    impl ScriptedProbe {
        fn new(commits_remaining: Option<u32>) -> Self {
            Self {
                secondary_sequence: 1,
                writer_sequence: 1,
                commits_remaining,
                catch_ups: 0,
                schedule_lag_catch_ups: 0,
                behind_rounds: Vec::new(),
                accepts_trailing: false,
                observed: Vec::new(),
            }
        }
    }

    impl CanonicalFenceProbe for ScriptedProbe {
        type Error = ProbeFailure;

        fn catch_up(
            &mut self,
        ) -> impl Future<Output = Result<Option<CanonicalWriterFence>, ProbeFailure>> {
            self.catch_ups += 1;
            self.secondary_sequence = self.writer_sequence;
            std::future::ready(Ok(Some(fence(self.secondary_sequence, 7))))
        }

        fn writer_status(
            &mut self,
        ) -> impl Future<Output = Result<CanonicalWriterStatusResponse, ProbeFailure>> {
            match &mut self.commits_remaining {
                Some(0) => {}
                Some(remaining) => {
                    *remaining -= 1;
                    self.writer_sequence += 1;
                }
                None => self.writer_sequence += 1,
            }
            std::future::ready(Ok(status(fence(self.writer_sequence, 7))))
        }

        fn attests_writer_schedule(&self, _status: &CanonicalWriterStatusResponse) -> bool {
            self.catch_ups > self.schedule_lag_catch_ups
        }

        fn observe_writer_status(&mut self, status: &CanonicalWriterStatusResponse) {
            self.observed.push(status.clone());
        }

        fn secondary_behind(&mut self, lag: CanonicalFenceLag, _elapsed: Duration) {
            self.behind_rounds.push(lag);
        }

        fn accepts_trailing(&self, _lag: CanonicalFenceLag) -> bool {
            self.accepts_trailing
        }
    }

    /// Probe whose local fence and writer status never change.
    struct FixedProbe {
        local: Option<CanonicalWriterFence>,
        writer: CanonicalWriterStatusResponse,
        catch_ups: u32,
    }

    impl CanonicalFenceProbe for FixedProbe {
        type Error = ProbeFailure;

        fn catch_up(
            &mut self,
        ) -> impl Future<Output = Result<Option<CanonicalWriterFence>, ProbeFailure>> {
            self.catch_ups += 1;
            std::future::ready(Ok(self.local.clone()))
        }

        fn writer_status(
            &mut self,
        ) -> impl Future<Output = Result<CanonicalWriterStatusResponse, ProbeFailure>> {
            std::future::ready(Ok(self.writer.clone()))
        }
    }

    /// A serving reader's probe: its candidate trails the writer, and every
    /// status it reads passes through the reader's [`WriterAttestation`].
    struct ServingProbe {
        local: CanonicalWriterFence,
        statuses: std::collections::VecDeque<Result<CanonicalWriterStatusResponse, ProbeFailure>>,
        attestation: WriterAttestation,
        refusals: Vec<ReadinessState>,
    }

    impl CanonicalFenceProbe for ServingProbe {
        type Error = ProbeFailure;

        fn catch_up(
            &mut self,
        ) -> impl Future<Output = Result<Option<CanonicalWriterFence>, ProbeFailure>> {
            std::future::ready(Ok(Some(self.local.clone())))
        }

        fn writer_status(
            &mut self,
        ) -> impl Future<Output = Result<CanonicalWriterStatusResponse, ProbeFailure>> {
            std::future::ready(self.statuses.pop_front().unwrap_or(Err(ProbeFailure)))
        }

        fn observe_writer_status(&mut self, status: &CanonicalWriterStatusResponse) {
            if let Some(refusal) = self.attestation.observe(status, Some(7)) {
                self.refusals.push(refusal);
            }
        }
    }

    /// Probe whose writer-status read never resolves.
    struct StalledStatusProbe;

    impl CanonicalFenceProbe for StalledStatusProbe {
        type Error = ProbeFailure;

        fn catch_up(
            &mut self,
        ) -> impl Future<Output = Result<Option<CanonicalWriterFence>, ProbeFailure>> {
            std::future::ready(Ok(Some(fence(5, 1))))
        }

        async fn writer_status(&mut self) -> Result<CanonicalWriterStatusResponse, ProbeFailure> {
            std::future::pending().await
        }
    }

    #[test]
    fn exact_fence_matches() {
        assert_eq!(
            classify_canonical_writer_fence(&status(fence(5, 1)), NETWORK, &fence(5, 1)),
            CanonicalFenceRelation::Matches
        );
    }

    #[test]
    fn writer_ahead_in_sequence_and_epoch_is_lag() {
        assert_eq!(
            classify_canonical_writer_fence(&status(fence(8, 2)), NETWORK, &fence(5, 1)),
            CanonicalFenceRelation::SecondaryBehind(CanonicalFenceLag {
                lag_chain_epochs: 3,
                secondary_visible_tip_height: 5,
                writer_visible_tip_height: 8,
            })
        );
    }

    #[test]
    fn secondary_ahead_of_the_writer_is_divergence() {
        assert_eq!(
            classify_canonical_writer_fence(&status(fence(4, 1)), NETWORK, &fence(5, 1)),
            CanonicalFenceRelation::Diverged(CanonicalFenceDivergence::FenceMismatch {
                secondary_event_sequence: 5,
                writer_event_sequence: 4,
            })
        );
    }

    #[test]
    fn every_same_sequence_field_difference_is_divergence() {
        let local = fence(5, 1);
        let mutations: [fn(&mut CanonicalWriterFence); 5] = [
            |writer| writer.chain_epoch_id += 1,
            |writer| writer.visible_tip_height += 1,
            |writer| writer.visible_tip_hash = vec![0xee; 32],
            |writer| writer.canonical_sequence_digest = vec![0xee; 32],
            |writer| writer.visible_block_count += 1,
        ];
        for mutate in mutations {
            let mut writer = local.clone();
            mutate(&mut writer);
            assert_eq!(
                classify_canonical_writer_fence(&status(writer), NETWORK, &local),
                CanonicalFenceRelation::Diverged(CanonicalFenceDivergence::FenceMismatch {
                    secondary_event_sequence: 5,
                    writer_event_sequence: 5,
                })
            );
        }
    }

    #[test]
    fn writer_ahead_in_only_one_ordering_field_is_divergence() {
        let local = fence(5, 1);
        let mut epoch_behind = fence(8, 2);
        epoch_behind.chain_epoch_id = 5;
        let mut sequence_behind = fence(8, 2);
        sequence_behind.event_sequence = 5;
        for writer in [epoch_behind, sequence_behind] {
            assert!(matches!(
                classify_canonical_writer_fence(&status(writer), NETWORK, &local),
                CanonicalFenceRelation::Diverged(CanonicalFenceDivergence::FenceMismatch { .. })
            ));
        }
    }

    #[test]
    fn missing_fence_and_wrong_network_are_divergence() {
        let local = fence(5, 1);
        let missing = CanonicalWriterStatusResponse {
            fence: None,
            ..status(local.clone())
        };
        let wrong_network = CanonicalWriterStatusResponse {
            network_name: encode_zinder_native_chain_name(Network::ZcashMainnet).to_owned(),
            ..status(local.clone())
        };

        assert_eq!(
            classify_canonical_writer_fence(&missing, NETWORK, &local),
            CanonicalFenceRelation::Diverged(CanonicalFenceDivergence::MissingFence)
        );
        assert_eq!(
            classify_canonical_writer_fence(&wrong_network, NETWORK, &local),
            CanonicalFenceRelation::Diverged(CanonicalFenceDivergence::NetworkMismatch)
        );
    }

    #[tokio::test]
    async fn convergence_survives_writer_commits_between_catch_up_and_status() {
        let mut probe = ScriptedProbe::new(Some(6));

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            fast_policy(Duration::from_secs(5)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(CanonicalFenceConvergence::Converged(_))
        ));
        assert_eq!(probe.catch_ups, 7);
        assert_eq!(probe.behind_rounds.len(), 6);
        assert!(
            probe
                .behind_rounds
                .iter()
                .all(|lag| lag.lag_chain_epochs == 1)
        );
    }

    /// Probe whose secondary reaches the writer's fence only on the catch-up
    /// after its wake fires.
    struct WokenProbe {
        caught_up: bool,
        wake: std::sync::Arc<tokio::sync::Notify>,
        woken: bool,
    }

    impl CanonicalFenceProbe for WokenProbe {
        type Error = ProbeFailure;

        fn catch_up(
            &mut self,
        ) -> impl Future<Output = Result<Option<CanonicalWriterFence>, ProbeFailure>> {
            self.caught_up = self.woken;
            std::future::ready(Ok(Some(fence(if self.caught_up { 2 } else { 1 }, 7))))
        }

        fn writer_status(
            &mut self,
        ) -> impl Future<Output = Result<CanonicalWriterStatusResponse, ProbeFailure>> {
            std::future::ready(Ok(status(fence(2, 7))))
        }

        async fn retry_wake(&mut self) {
            self.wake.notified().await;
            self.woken = true;
        }
    }

    #[tokio::test]
    async fn a_retry_wake_ends_the_backoff_delay_at_once() {
        let wake = std::sync::Arc::new(tokio::sync::Notify::new());
        let mut probe = WokenProbe {
            caught_up: false,
            wake: std::sync::Arc::clone(&wake),
            woken: false,
        };
        let policy = CanonicalFenceConvergencePolicy {
            initial_delay: Duration::from_mins(10),
            max_delay: Duration::from_mins(10),
            ..fast_policy(Duration::from_hours(1))
        };
        wake.notify_one();

        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            converge_on_canonical_writer_fence(
                &mut probe,
                NETWORK,
                policy,
                &CancellationToken::new(),
            ),
        )
        .await;

        assert!(
            matches!(outcome, Ok(Ok(CanonicalFenceConvergence::Converged(_)))),
            "the wake must end the ten-minute delay: {outcome:?}"
        );
        assert!(probe.caught_up);
    }

    #[tokio::test]
    async fn convergence_returns_promptly_when_cancelled_during_lag() {
        let mut probe = ScriptedProbe::new(None);
        let cancel = CancellationToken::new();
        let policy = CanonicalFenceConvergencePolicy {
            initial_delay: Duration::from_mins(10),
            max_delay: Duration::from_mins(10),
            ..fast_policy(Duration::from_hours(1))
        };
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            trigger.cancel();
        });

        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            converge_on_canonical_writer_fence(&mut probe, NETWORK, policy, &cancel),
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(Ok(CanonicalFenceConvergence::Cancelled))
        ));
    }

    #[tokio::test]
    async fn stalled_writer_status_fails_at_the_deadline() {
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            converge_on_canonical_writer_fence(
                &mut StalledStatusProbe,
                NETWORK,
                fast_policy(Duration::from_millis(30)),
                &CancellationToken::new(),
            ),
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(Err(CanonicalFenceConvergenceError::DidNotConverge))
        ));
    }

    /// Probe whose writer reports itself busy for `busy_reads` status reads,
    /// then attests the probe's fence.
    struct BusyWriterProbe {
        busy_reads: u32,
        status_reads: u32,
        /// Whether the probe types a busy refusal as busy.
        recognizes_busy: bool,
    }

    #[derive(Debug, Eq, PartialEq)]
    enum BusyProbeError {
        Busy,
    }

    impl CanonicalFenceProbe for BusyWriterProbe {
        type Error = BusyProbeError;

        fn catch_up(
            &mut self,
        ) -> impl Future<Output = Result<Option<CanonicalWriterFence>, BusyProbeError>> {
            std::future::ready(Ok(Some(fence(5, 1))))
        }

        fn writer_status(
            &mut self,
        ) -> impl Future<Output = Result<CanonicalWriterStatusResponse, BusyProbeError>> {
            self.status_reads += 1;
            std::future::ready(if self.status_reads <= self.busy_reads {
                Err(BusyProbeError::Busy)
            } else {
                Ok(status(fence(5, 1)))
            })
        }

        fn writer_busy(&self, error: &BusyProbeError) -> bool {
            self.recognizes_busy && *error == BusyProbeError::Busy
        }
    }

    #[tokio::test]
    async fn a_busy_writer_is_retried_until_it_attests_the_fence() {
        let mut probe = BusyWriterProbe {
            busy_reads: 100,
            status_reads: 0,
            recognizes_busy: true,
        };

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            fast_policy(Duration::from_secs(30)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(CanonicalFenceConvergence::Converged(_))
        ));
        assert_eq!(probe.status_reads, 101);
    }

    #[tokio::test]
    async fn a_writer_busy_past_the_deadline_does_not_converge_instead_of_failing() {
        let mut probe = BusyWriterProbe {
            busy_reads: u32::MAX,
            status_reads: 0,
            recognizes_busy: true,
        };

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            fast_policy(Duration::from_millis(30)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Err(CanonicalFenceConvergenceError::DidNotConverge)
        ));
        assert!(probe.status_reads > 1);
    }

    #[tokio::test]
    async fn a_busy_refusal_the_probe_does_not_recognize_still_fails() {
        let mut probe = BusyWriterProbe {
            busy_reads: 1,
            status_reads: 0,
            recognizes_busy: false,
        };

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            fast_policy(Duration::from_secs(30)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Err(CanonicalFenceConvergenceError::Probe(BusyProbeError::Busy))
        ));
        assert_eq!(probe.status_reads, 1);
    }

    #[tokio::test]
    async fn stalled_writer_status_returns_promptly_when_cancelled() {
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            trigger.cancel();
        });

        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            converge_on_canonical_writer_fence(
                &mut StalledStatusProbe,
                NETWORK,
                fast_policy(Duration::from_hours(1)),
                &cancel,
            ),
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(Ok(CanonicalFenceConvergence::Cancelled))
        ));
    }

    #[tokio::test]
    async fn convergence_fails_after_the_deadline_under_sustained_lag() {
        let mut probe = ScriptedProbe::new(None);

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            fast_policy(Duration::from_millis(30)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Err(CanonicalFenceConvergenceError::DidNotConverge)
        ));
        assert!(probe.catch_ups > 1);
    }

    #[tokio::test]
    async fn an_accepted_trailing_round_ends_convergence_during_a_block_burst() {
        let mut probe = ScriptedProbe::new(None);
        probe.accepts_trailing = true;

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            fast_policy(Duration::from_millis(30)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(CanonicalFenceConvergence::Trailing(CanonicalFenceLag {
                lag_chain_epochs: 1,
                secondary_visible_tip_height: 1,
                writer_visible_tip_height: 2,
            }))
        ));
        assert_eq!(probe.catch_ups, 1);
    }

    #[tokio::test]
    async fn accepting_trailing_still_waits_for_the_writer_admitted_schedule_revision() {
        let mut probe = ScriptedProbe::new(Some(0));
        probe.schedule_lag_catch_ups = 2;
        probe.accepts_trailing = true;

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            fast_policy(Duration::from_secs(5)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(CanonicalFenceConvergence::Converged(_))
        ));
        assert_eq!(probe.catch_ups, 3);
    }

    #[tokio::test]
    async fn a_trailing_caught_up_fence_requires_writer_schedule_attestation() {
        let mut probe = ScriptedProbe::new(None);
        probe.schedule_lag_catch_ups = 1;
        probe.accepts_trailing = true;
        let policy = CanonicalFenceConvergencePolicy {
            max_attempts: Some(NonZeroU32::MIN),
            ..fast_policy(Duration::from_secs(5))
        };
        let cancel = CancellationToken::new();

        let unattested =
            converge_on_canonical_writer_fence(&mut probe, NETWORK, policy, &cancel).await;
        assert!(matches!(
            unattested,
            Err(CanonicalFenceConvergenceError::DidNotConverge)
        ));

        let attested =
            converge_on_canonical_writer_fence(&mut probe, NETWORK, policy, &cancel).await;
        assert!(matches!(
            attested,
            Ok(CanonicalFenceConvergence::Trailing(CanonicalFenceLag {
                lag_chain_epochs: 1,
                secondary_visible_tip_height: 2,
                writer_visible_tip_height: 3,
            }))
        ));
    }

    #[test]
    fn writer_fence_comparison_applies_the_status_ordering_rules() {
        let local = fence(5, 1);

        assert_eq!(
            compare_canonical_writer_fences(&local, &local),
            CanonicalFenceRelation::Matches
        );
        assert_eq!(
            compare_canonical_writer_fences(&fence(8, 2), &local),
            classify_canonical_writer_fence(&status(fence(8, 2)), NETWORK, &local)
        );
        assert!(matches!(
            compare_canonical_writer_fences(&fence(4, 1), &local),
            CanonicalFenceRelation::Diverged(CanonicalFenceDivergence::FenceMismatch { .. })
        ));
    }

    #[tokio::test]
    async fn convergence_stops_at_the_attempt_bound() {
        let mut probe = ScriptedProbe::new(None);
        let policy = CanonicalFenceConvergencePolicy {
            max_attempts: NonZeroU32::new(3),
            ..fast_policy(Duration::from_mins(1))
        };

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            policy,
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Err(CanonicalFenceConvergenceError::DidNotConverge)
        ));
        assert_eq!(probe.catch_ups, 3);
    }

    /// Every status that names a fence on the probe's network reaches the
    /// probe before a round that trails the writer is retried.
    #[tokio::test]
    async fn every_writer_status_reaches_the_probe_before_a_lagging_round_is_retried() {
        let mut probe = ScriptedProbe::new(None);
        let policy = CanonicalFenceConvergencePolicy {
            max_attempts: NonZeroU32::new(3),
            ..fast_policy(Duration::from_mins(1))
        };

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            policy,
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Err(CanonicalFenceConvergenceError::DidNotConverge)
        ));
        assert_eq!(probe.observed.len(), 3);
        assert_eq!(probe.behind_rounds.len(), 3);
        assert_eq!(
            probe
                .observed
                .iter()
                .filter_map(|status| status.fence.as_ref())
                .map(|fence| fence.event_sequence)
                .collect::<Vec<_>>(),
            [2, 3, 4]
        );
    }

    /// A status without a fence or for another network is not observed: it
    /// cannot be the writer's attestation of this reader.
    #[tokio::test]
    async fn a_status_that_names_no_fence_on_the_network_is_not_observed() {
        for writer in [
            CanonicalWriterStatusResponse {
                fence: None,
                ..damaged_store_writer_status()
            },
            CanonicalWriterStatusResponse {
                network_name: encode_zinder_native_chain_name(Network::ZcashMainnet).to_owned(),
                fence: Some(fence(5, 1)),
                ..damaged_store_writer_status()
            },
        ] {
            let mut probe = ServingProbe {
                local: fence(5, 1),
                statuses: [Ok(writer)].into(),
                attestation: WriterAttestation::new(NETWORK, Duration::from_mins(1)),
                refusals: Vec::new(),
            };

            let outcome = converge_on_canonical_writer_fence(
                &mut probe,
                NETWORK,
                fast_policy(Duration::from_mins(1)),
                &CancellationToken::new(),
            )
            .await;

            assert!(matches!(
                outcome,
                Err(CanonicalFenceConvergenceError::Diverged(_))
            ));
            assert_eq!(probe.refusals, []);
            assert_eq!(probe.attestation.remembered_halt(), None);
        }
    }

    /// Store damage a writer reports while the candidate trails reaches the
    /// served reader at once, and a writer-status outage that then ends
    /// convergence leaves it remembered.
    #[tokio::test]
    async fn damage_reported_while_the_candidate_trails_survives_a_later_outage() {
        let ahead = |status: CanonicalWriterStatusResponse| CanonicalWriterStatusResponse {
            fence: Some(fence(8, 2)),
            ..status
        };
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_mins(1));
        attestation.attest();
        let mut probe = ServingProbe {
            local: fence(5, 1),
            statuses: [Ok(ahead(damaged_store_writer_status())), Err(ProbeFailure)].into(),
            attestation,
            refusals: Vec::new(),
        };

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            fast_policy(Duration::from_mins(1)),
            &CancellationToken::new(),
        )
        .await;

        let damaged = ReadinessState {
            current_height: Some(7),
            ..ReadinessState::not_ready(ReadinessCause::CanonicalStoreDamaged {
                height: Some(42),
                pool: Some("orchard"),
            })
        };
        assert!(matches!(
            outcome,
            Err(CanonicalFenceConvergenceError::Probe(ProbeFailure))
        ));
        assert_eq!(probe.refusals, std::slice::from_ref(&damaged));
        assert_eq!(probe.attestation.remembered_halt(), Some(damaged));
        assert_eq!(probe.attestation.stale_allowance(), None);
    }

    #[tokio::test]
    async fn convergence_fails_immediately_on_same_sequence_mismatch() {
        let mut probe = FixedProbe {
            local: Some(fence(5, 1)),
            writer: status(fence(5, 2)),
            catch_ups: 0,
        };

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            fast_policy(Duration::from_mins(1)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Err(CanonicalFenceConvergenceError::Diverged(
                CanonicalFenceDivergence::FenceMismatch {
                    secondary_event_sequence: 5,
                    writer_event_sequence: 5,
                }
            ))
        ));
        assert_eq!(probe.catch_ups, 1);
    }

    #[tokio::test]
    async fn probe_failure_stops_convergence() {
        struct FailingProbe;
        impl CanonicalFenceProbe for FailingProbe {
            type Error = ProbeFailure;

            fn catch_up(
                &mut self,
            ) -> impl Future<Output = Result<Option<CanonicalWriterFence>, ProbeFailure>>
            {
                std::future::ready(Err(ProbeFailure))
            }

            fn writer_status(
                &mut self,
            ) -> impl Future<Output = Result<CanonicalWriterStatusResponse, ProbeFailure>>
            {
                std::future::ready(Err(ProbeFailure))
            }
        }

        let outcome = converge_on_canonical_writer_fence(
            &mut FailingProbe,
            NETWORK,
            fast_policy(Duration::from_mins(1)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Err(CanonicalFenceConvergenceError::Probe(ProbeFailure))
        ));
    }

    #[tokio::test]
    async fn convergence_waits_for_the_writer_admitted_schedule_revision() {
        let mut probe = ScriptedProbe::new(Some(0));
        probe.schedule_lag_catch_ups = 3;

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            fast_policy(Duration::from_secs(5)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(CanonicalFenceConvergence::Converged(_))
        ));
        assert_eq!(probe.catch_ups, 4);
        assert_eq!(probe.behind_rounds.len(), 3);
        assert!(
            probe
                .behind_rounds
                .iter()
                .all(|lag| lag.lag_chain_epochs == 0)
        );

        let mut never_admitted = ScriptedProbe::new(Some(0));
        never_admitted.schedule_lag_catch_ups = u32::MAX;
        let outcome = converge_on_canonical_writer_fence(
            &mut never_admitted,
            NETWORK,
            fast_policy(Duration::from_millis(30)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Err(CanonicalFenceConvergenceError::DidNotConverge)
        ));
    }

    /// Convergence succeeds against a parked or unconfirmed writer.
    ///
    /// Both keep attesting their fence, so the loop hands the status to the
    /// caller; only serving readers refuse it through `WriterAttestation`.
    #[tokio::test]
    async fn convergence_returns_a_halted_or_unconfirmed_attesting_status() {
        let halted = CanonicalWriterStatusResponse {
            reorg_window_exceeded: Some(ReorgWindowExceededDetail {
                depth: 1_001,
                configured: 1_000,
                covered: Some(1_000),
            }),
            tip_unconfirmed: true,
            ..status(fence(5, 1))
        };
        let mut probe = FixedProbe {
            local: Some(fence(5, 1)),
            writer: halted.clone(),
            catch_ups: 0,
        };

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            fast_policy(Duration::from_secs(5)),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(CanonicalFenceConvergence::Converged(attesting)) if *attesting == halted
        ));
        assert_eq!(probe.catch_ups, 1);
    }

    #[test]
    fn schedule_attestation_requires_the_same_revision_on_both_sides() {
        let unadmitted = status(fence(5, 1));
        let admitted = CanonicalWriterStatusResponse {
            network_upgrade_schedule: Some(CanonicalNetworkUpgradeSchedule::default()),
            ..status(fence(5, 1))
        };

        assert!(writer_attests_network_upgrade_schedule(&unadmitted, None));
        assert!(!writer_attests_network_upgrade_schedule(&admitted, None));
    }

    #[tokio::test]
    async fn incoherent_local_view_is_retried_without_reading_writer_status() {
        let mut probe = FixedProbe {
            local: None,
            writer: CanonicalWriterStatusResponse::default(),
            catch_ups: 0,
        };
        let policy = CanonicalFenceConvergencePolicy {
            max_attempts: NonZeroU32::new(2),
            ..fast_policy(Duration::from_mins(1))
        };

        let outcome = converge_on_canonical_writer_fence(
            &mut probe,
            NETWORK,
            policy,
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Err(CanonicalFenceConvergenceError::DidNotConverge)
        ));
        assert_eq!(probe.catch_ups, 2);
    }

    fn following_writer_status() -> CanonicalWriterStatusResponse {
        CanonicalWriterStatusResponse {
            network_name: encode_zinder_native_chain_name(NETWORK).to_owned(),
            ..CanonicalWriterStatusResponse::default()
        }
    }

    fn unconfirmed_writer_status() -> CanonicalWriterStatusResponse {
        CanonicalWriterStatusResponse {
            tip_unconfirmed: true,
            ..following_writer_status()
        }
    }

    fn parked_writer_status() -> CanonicalWriterStatusResponse {
        CanonicalWriterStatusResponse {
            reorg_window_exceeded: Some(ReorgWindowExceededDetail {
                depth: 1_001,
                configured: 1_000,
                covered: Some(1_000),
            }),
            tip_unconfirmed: true,
            ..following_writer_status()
        }
    }

    fn damaged_store_writer_status() -> CanonicalWriterStatusResponse {
        CanonicalWriterStatusResponse {
            canonical_store_damaged: Some(canonical_store_damaged_detail(
                Some(BlockHeight::new(42)),
                Some(ShieldedProtocol::Orchard),
            )),
            ..following_writer_status()
        }
    }

    /// Store damage refuses at once, without the staleness allowance, and
    /// stays through writer-status outages until a status reports none.
    #[test]
    fn writer_reporting_store_damage_refuses_at_once_and_is_remembered() {
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_mins(1));
        attestation.attest();
        let damaged = ReadinessState {
            current_height: Some(7),
            ..ReadinessState::not_ready(ReadinessCause::CanonicalStoreDamaged {
                height: Some(42),
                pool: Some("orchard"),
            })
        };

        assert_eq!(
            attestation.observe(&damaged_store_writer_status(), Some(7)),
            Some(damaged.clone())
        );
        assert_eq!(attestation.stale_allowance(), None);
        assert_eq!(attestation.stale_deadline().instant(), None);
        assert_eq!(attestation.remembered_halt(), Some(damaged.clone()));

        // A restarted writer that has not confirmed its tip keeps the
        // remembered damage instead of the unconfirmed cause.
        assert_eq!(
            attestation.observe(&unconfirmed_writer_status(), Some(7)),
            Some(damaged)
        );

        assert_eq!(
            attestation.observe(&following_writer_status(), Some(7)),
            None
        );
        assert_eq!(attestation.remembered_halt(), None);
    }

    /// A writer held at an undecodable upgrade still attests its fence.
    ///
    /// Every accepted status records its held block, or its absence, on the
    /// reader's admission; a status for another network records nothing.
    #[test]
    fn writer_status_records_an_upgrade_park_on_the_reader_admission() {
        let runtime = crate::Readiness::default();
        let admission = ComposedReadiness::new(runtime.clone(), &[]);
        admission.publish_admission(ReadinessState::ready(Some(7)));
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_mins(1))
            .publishing_upgrade_park_to(admission);
        let park = UpgradeNotDecodableDetail {
            height: 8,
            consensus_branch_id: 0xFFFF_FFF0,
            transaction_version: Some(7),
        };
        let held = CanonicalWriterStatusResponse {
            upgrade_not_decodable: Some(park),
            ..following_writer_status()
        };

        assert_eq!(attestation.observe(&held, Some(7)), None);
        assert_eq!(runtime.upgrade_not_decodable(), Some(park));
        assert!(runtime.report().is_ready);

        let other_network = CanonicalWriterStatusResponse {
            network_name: encode_zinder_native_chain_name(Network::ZcashTestnet).to_owned(),
            ..following_writer_status()
        };
        assert_eq!(attestation.observe(&other_network, Some(7)), None);
        assert_eq!(runtime.upgrade_not_decodable(), Some(park));

        assert_eq!(
            attestation.observe(&following_writer_status(), Some(7)),
            None
        );
        assert_eq!(runtime.upgrade_not_decodable(), None);
        assert_eq!(runtime.report().cause, ReadinessCause::Ready);
    }

    /// A status that reports a hold and an unconfirmed tip refuses traffic
    /// with `canonical_tip_unconfirmed` and keeps the hold published in the
    /// same update, so request gates and open streams still see it.
    #[test]
    fn a_hold_with_an_unconfirmed_tip_stays_published_beside_the_refusal() {
        let runtime = crate::Readiness::default();
        let admission = ComposedReadiness::new(runtime.clone(), &[]);
        admission.publish_admission(ReadinessState::ready(Some(7)));
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_mins(1))
            .publishing_upgrade_park_to(admission);
        let park = UpgradeNotDecodableDetail {
            height: 8,
            consensus_branch_id: 0xFFFF_FFF0,
            transaction_version: None,
        };
        let held_and_unconfirmed = CanonicalWriterStatusResponse {
            upgrade_not_decodable: Some(park),
            ..unconfirmed_writer_status()
        };

        let refusal = attestation.observe(&held_and_unconfirmed, Some(7));

        assert_eq!(
            refusal.map(|refusal| refusal.cause),
            Some(ReadinessCause::CanonicalTipUnconfirmed)
        );
        let report = runtime.report();
        assert_eq!(report.cause, ReadinessCause::CanonicalTipUnconfirmed);
        assert_eq!(report.upgrade_hold, Some(park));
        assert_eq!(runtime.upgrade_not_decodable(), Some(park));
    }

    /// A held writer that restarts without its hold and with an unconfirmed
    /// tip refuses traffic in the same publication that clears the hold, so
    /// the reader never projects the admitting state it held before.
    #[test]
    fn a_cleared_upgrade_park_never_projects_the_admission_beneath_it() {
        let runtime = crate::Readiness::default();
        let admission = ComposedReadiness::new(runtime.clone(), &[]);
        admission.publish_admission(ReadinessState::ready(Some(7)));
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_mins(1))
            .publishing_upgrade_park_to(admission);
        let held = CanonicalWriterStatusResponse {
            upgrade_not_decodable: Some(UpgradeNotDecodableDetail {
                height: 8,
                consensus_branch_id: 0xFFFF_FFF0,
                transaction_version: None,
            }),
            ..following_writer_status()
        };
        assert_eq!(attestation.observe(&held, Some(7)), None);

        let refusal = attestation.observe(&unconfirmed_writer_status(), Some(7));

        // The caller has not published the refusal yet.
        let report = runtime.report();
        assert_eq!(report.cause, ReadinessCause::CanonicalTipUnconfirmed);
        assert!(!report.is_ready);
        assert_eq!(runtime.upgrade_not_decodable(), None);
        assert_eq!(
            refusal.map(|refusal| refusal.cause),
            Some(ReadinessCause::CanonicalTipUnconfirmed)
        );
    }

    /// A parked writer can also report store damage; its reorg halt keeps the
    /// typed refusal the deep-reorg contract promises.
    #[test]
    fn a_reorg_halt_outranks_store_damage_in_the_same_status() {
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_mins(1));
        let both = CanonicalWriterStatusResponse {
            canonical_store_damaged: damaged_store_writer_status().canonical_store_damaged,
            ..parked_writer_status()
        };

        assert_eq!(
            attestation.observe(&both, Some(7)),
            Some(ReadinessState::reorg_window_exceeded(
                1_001,
                1_000,
                Some(1_000),
                Some(7)
            ))
        );
    }

    /// A reader refreshes at its catch-up interval, but at least every half
    /// ceiling, so a writer that answers attests it before the ceiling passes.
    #[test]
    fn the_refresh_interval_is_at_most_half_the_staleness_ceiling() {
        let attestation = WriterAttestation::new(NETWORK, Duration::from_mins(1));

        assert_eq!(
            attestation.refresh_interval(Duration::from_secs(1)),
            Duration::from_secs(1)
        );
        assert_eq!(
            attestation.refresh_interval(Duration::from_secs(30)),
            Duration::from_secs(30)
        );
        assert_eq!(
            attestation.refresh_interval(Duration::from_mins(1)),
            Duration::from_secs(30)
        );
        assert_eq!(
            attestation.refresh_interval(Duration::from_hours(1)),
            Duration::from_secs(30)
        );
    }

    /// The deadline outlasts the allowance until the reader ends it.
    ///
    /// It stays once it passes, so a reader that reaches its loop late still
    /// ends admission at once, and it ends when the reader forgets the lapsed
    /// attestation, so a refresh loop that selects on it cannot spin.
    #[tokio::test(start_paused = true)]
    async fn the_stale_deadline_outlasts_the_allowance_until_it_is_ended()
    -> Result<(), Box<dyn std::error::Error>> {
        let ceiling = Duration::from_secs(60);
        let mut attestation = WriterAttestation::new(NETWORK, ceiling);
        assert_eq!(attestation.stale_deadline().instant(), None);
        assert!(!attestation.end_lapsed_allowance());

        attestation.attest();
        let deadline = attestation
            .stale_deadline()
            .instant()
            .ok_or("an attested reader has a deadline")?;
        assert_eq!(deadline, tokio::time::Instant::now() + ceiling);
        assert!(!attestation.end_lapsed_allowance());

        tokio::time::advance(ceiling).await;
        assert_eq!(attestation.stale_allowance(), None);
        assert_eq!(attestation.stale_deadline().instant(), Some(deadline));
        attestation.stale_deadline().passed().await;
        assert!(attestation.end_lapsed_allowance());
        assert_eq!(attestation.stale_deadline().instant(), None);
        assert!(
            tokio::time::timeout(
                Duration::from_secs(3_600),
                attestation.stale_deadline().passed()
            )
            .await
            .is_err(),
            "a forgotten allowance must not schedule a refresh"
        );
        Ok(())
    }

    /// A refresh that stalls past the deadline cannot hold admission open:
    /// the admitting state lapses at the deadline while the refresh still
    /// waits, and the refresh still runs to completion.
    #[tokio::test(start_paused = true)]
    async fn a_refresh_that_stalls_past_the_deadline_ends_admission_at_the_deadline()
    -> Result<(), Box<dyn std::error::Error>> {
        let readiness = crate::Readiness::default();
        let admission = ComposedReadiness::new(readiness.clone(), &[]);
        admission.publish_admission(ReadinessState::serving_pair_stale(0, 30, Some(7)));
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_secs(60));
        attestation.attest();
        let refresh = tokio::spawn({
            let admission = admission.clone();
            let deadline = attestation.stale_deadline();
            async move {
                refresh_within_stale_deadline(
                    deadline,
                    &admission,
                    tokio::time::sleep(Duration::from_secs(3_600)),
                )
                .await;
            }
        });

        tokio::time::sleep(Duration::from_secs(59)).await;
        let before = readiness.report();
        tokio::time::sleep(Duration::from_secs(2)).await;
        let after = readiness.report();
        let finished_early = refresh.is_finished();
        refresh.await?;

        assert!(before.is_ready, "{:?}", before.cause);
        assert!(!after.is_ready);
        assert_eq!(after.cause, ReadinessCause::WriterStatusUnavailable);
        assert_eq!(after.current_height, Some(7));
        assert!(!finished_early, "the refresh still runs after the deadline");
        Ok(())
    }

    /// A deadline that has already passed ends admission before the refresh
    /// first runs.
    #[tokio::test(start_paused = true)]
    async fn an_already_passed_deadline_ends_admission_before_the_refresh_runs() {
        let readiness = crate::Readiness::default();
        let admission = ComposedReadiness::new(readiness.clone(), &[]);
        admission.publish_admission(ReadinessState::ready(Some(7)));
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_secs(60));
        attestation.attest();
        tokio::time::advance(Duration::from_secs(61)).await;

        let admitted_when_refresh_ran =
            refresh_within_stale_deadline(attestation.stale_deadline(), &admission, async {
                readiness.report().is_ready
            })
            .await;

        assert!(!admitted_when_refresh_ran);
        assert_eq!(
            readiness.report().cause,
            ReadinessCause::WriterStatusUnavailable
        );
    }

    /// A refresh that renews the attestation keeps admission open past the
    /// deadline it started under, and the renewed deadline still holds.
    #[tokio::test(start_paused = true)]
    async fn an_attestation_the_refresh_makes_moves_its_deadline() {
        let readiness = crate::Readiness::default();
        let admission = ComposedReadiness::new(readiness.clone(), &[]);
        admission.publish_admission(ReadinessState::ready(Some(7)));
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_secs(60));
        attestation.attest();
        tokio::time::advance(Duration::from_secs(50)).await;
        let started = tokio::time::Instant::now();
        let deadline = attestation.stale_deadline();

        let admission_seen = refresh_within_stale_deadline(deadline, &admission, async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            attestation.attest();
            tokio::time::sleep(Duration::from_secs(20)).await;
            let past_first_deadline = readiness.report().is_ready;
            tokio::time::sleep(Duration::from_secs(60)).await;
            (past_first_deadline, readiness.report().is_ready)
        })
        .await;

        assert_eq!(started.elapsed(), Duration::from_secs(85));
        assert_eq!(admission_seen, (true, false));
    }

    /// An allowance that starts during a refresh that began without one
    /// still ends that refresh's admission when it runs out.
    #[tokio::test(start_paused = true)]
    async fn an_allowance_the_refresh_starts_is_guarded_too() {
        let readiness = crate::Readiness::default();
        let admission = ComposedReadiness::new(readiness.clone(), &[]);
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_secs(60));
        let deadline = attestation.stale_deadline();

        let admitted_after_ceiling = refresh_within_stale_deadline(deadline, &admission, async {
            attestation.attest();
            admission.publish_admission(ReadinessState::ready(Some(7)));
            tokio::time::sleep(Duration::from_secs(61)).await;
            readiness.report().is_ready
        })
        .await;

        assert!(!admitted_after_ceiling);
    }

    /// Lapsing keeps a refusal and reports the lag a stale view served.
    #[test]
    fn a_lapsed_admission_keeps_refusals_and_reports_lag() {
        let damaged = ReadinessState::not_ready(ReadinessCause::CanonicalStoreDamaged {
            height: Some(42),
            pool: None,
        });
        assert_eq!(WriterAttestation::lapsed_admission(&damaged), None);
        assert_eq!(
            WriterAttestation::lapsed_admission(&ReadinessState::serving_pair_stale(
                3,
                30,
                Some(7)
            )),
            Some(ReadinessState {
                current_height: Some(7),
                ..ReadinessState::not_ready(ReadinessCause::ReplicaLagging {
                    lag_chain_epochs: 3
                })
            })
        );
        assert_eq!(
            WriterAttestation::lapsed_admission(&ReadinessState::ready(Some(7))),
            Some(ReadinessState {
                current_height: Some(7),
                ..ReadinessState::not_ready(ReadinessCause::WriterStatusUnavailable)
            })
        );
    }

    #[test]
    fn writer_with_an_unconfirmed_tip_refuses_without_a_staleness_allowance() {
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_mins(1));
        assert_eq!(
            attestation.observe(&following_writer_status(), Some(7)),
            None
        );
        attestation.attest();
        assert!(attestation.stale_allowance().is_some());

        let refusal = attestation.observe(&unconfirmed_writer_status(), Some(7));
        assert_eq!(
            refusal,
            Some(ReadinessState {
                current_height: Some(7),
                ..ReadinessState::not_ready(ReadinessCause::CanonicalTipUnconfirmed)
            })
        );
        assert_eq!(attestation.stale_allowance(), None);
        assert_eq!(attestation.remembered_halt(), None);

        assert_eq!(
            attestation.observe(&following_writer_status(), Some(7)),
            None
        );
        attestation.attest();
        assert!(attestation.stale_allowance().is_some());
    }

    #[test]
    fn writer_halt_is_remembered_through_a_restart_and_status_failures() {
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_mins(1));
        attestation.attest();
        let halt = ReadinessState::reorg_window_exceeded(1_001, 1_000, Some(1_000), Some(7));
        assert_eq!(
            attestation.observe(&parked_writer_status(), Some(7)),
            Some(halt.clone())
        );
        assert_eq!(attestation.stale_allowance(), None);
        assert_eq!(attestation.remembered_halt(), Some(halt.clone()));

        // A restarted writer that has not yet rediscovered the reorg keeps
        // the remembered halt instead of the unconfirmed cause.
        assert_eq!(
            attestation.observe(&unconfirmed_writer_status(), Some(8)),
            Some(halt.clone())
        );
        assert_eq!(attestation.remembered_halt(), Some(halt));

        assert_eq!(
            attestation.observe(&following_writer_status(), Some(8)),
            None
        );
        assert_eq!(attestation.remembered_halt(), None);
        assert_eq!(attestation.stale_allowance(), None);
    }

    /// A halt learned outside writer status refuses like one read from it.
    ///
    /// It withdraws the staleness allowance, survives a writer that has not
    /// confirmed its tip, and clears only on a following writer.
    #[test]
    fn halt_observed_outside_writer_status_lasts_until_a_following_writer() {
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_mins(1));
        attestation.attest();
        let halt = ReadinessState::reorg_window_exceeded(1_001, 1_000, Some(1_000), Some(7));
        let detail = ReorgWindowExceededDetail {
            depth: 1_001,
            configured: 1_000,
            covered: Some(1_000),
        };
        assert_eq!(attestation.remember_halt(detail, Some(7)), halt);
        assert_eq!(attestation.stale_allowance(), None);
        assert_eq!(attestation.remembered_halt(), Some(halt.clone()));

        assert_eq!(
            attestation.observe(&unconfirmed_writer_status(), Some(7)),
            Some(halt)
        );
        assert_eq!(
            attestation.observe(&following_writer_status(), Some(7)),
            None
        );
        assert_eq!(attestation.remembered_halt(), None);
        assert_eq!(attestation.stale_allowance(), None);
    }

    #[test]
    fn writer_status_for_another_network_is_not_a_refusal() {
        let mut attestation = WriterAttestation::new(NETWORK, Duration::from_mins(1));
        assert!(
            attestation
                .observe(&parked_writer_status(), Some(7))
                .is_some()
        );
        let other_network = CanonicalWriterStatusResponse {
            network_name: encode_zinder_native_chain_name(Network::ZcashTestnet).to_owned(),
            ..parked_writer_status()
        };
        assert_eq!(attestation.observe(&other_network, Some(7)), None);
        assert_eq!(attestation.remembered_halt(), None);
    }

    #[test]
    fn staleness_allowance_ends_at_the_ceiling() {
        let mut attestation = WriterAttestation::new(NETWORK, Duration::ZERO);
        assert_eq!(attestation.stale_allowance(), None);
        attestation.attest();
        assert_eq!(attestation.stale_allowance(), None);
    }
}
