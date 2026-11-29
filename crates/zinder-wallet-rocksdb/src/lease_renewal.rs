//! Progress-gated renewal of the wallet build lease while one build step runs.
//!
//! The durable lease proves that the owner is alive and making progress. A
//! step can run far longer than any practical lease, so the build runs it on a
//! scoped worker thread and keeps the calling thread free to renew. The step
//! records progress in a [`BuildProgress`] counter, and the supervisor reads
//! the counter four times per lease duration.
//!
//! A check learns only that progress happened since the previous check, so it
//! renews the lease to one lease duration past the previous check's clock
//! reading, which precedes that progress. The phase boundary before the step
//! renews without that limit, to whatever its heartbeat returns. A step that
//! stops recording progress therefore loses its lease no later than one lease
//! duration after the later of its last record and that boundary's renewal,
//! when the boundary renews one lease duration past its clock reading, the
//! same bound a crashed owner has.
//!
//! A heartbeat may decline a renewal it owes, for example while the canonical
//! writer is unavailable. The supervisor then asks again at the next check,
//! or earlier when that check would leave less than the declined call's
//! duration, and at least a quarter check interval, before the expiry.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use parking_lot::{Condvar, Mutex};
use zinder_core::UnixTimestampMillis;
use zinder_rocksdb_bulk_load::BulkLoadProgress;
use zinder_wallet_projection::WalletProjectionBuildLease;

use crate::{
    RocksDbWalletError, WalletBuildLeaseHeartbeat, WalletBuildLeaseHeartbeatRequest,
    WalletBuildLeasePhase, build::FailedWalletBuildLeaseCleanup,
};

/// Rows a hot loop processes between two progress records.
pub(crate) const PROGRESS_RECORD_INTERVAL: u64 = 1_024;

/// Renewal checks per lease duration.
///
/// A step that records progress at least once per check interval is renewed
/// at every check, to one lease duration past the previous check, so its lease
/// keeps about three quarters of a duration ahead of the clock.
const CHECKS_PER_LEASE: u32 = 4;

/// Caller heartbeat invoked from the build thread for every renewal.
pub(crate) type HeartbeatCallback<'callback> = dyn FnMut(WalletBuildLeaseHeartbeatRequest) -> Result<WalletBuildLeaseHeartbeat, RocksDbWalletError>
    + 'callback;

/// Monotonic count of work units the running build step has finished.
///
/// Only a change in the count matters; its value has no meaning.
pub(crate) struct BuildProgress {
    observed: AtomicU64,
    #[cfg(test)]
    on_record: Option<Box<dyn Fn(ProgressSource) + Sync>>,
}

/// Which code recorded a unit of progress, for tests that pace a build.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProgressSource {
    /// The wallet build recorded a scanned block, written rows, or ingested files.
    Build,
    /// A sort reported records it wrote to a run: a spill while records
    /// arrived, its final flush, or a merge pass.
    BulkLoad,
}

impl BuildProgress {
    pub(crate) const fn new() -> Self {
        Self {
            observed: AtomicU64::new(0),
            #[cfg(test)]
            on_record: None,
        }
    }

    /// Calls `on_record` after each record, so a test can move a controlled
    /// clock in step with the work the build finishes.
    #[cfg(test)]
    pub(crate) fn observed_by(on_record: impl Fn(ProgressSource) + Sync + 'static) -> Self {
        Self {
            observed: AtomicU64::new(0),
            on_record: Some(Box::new(on_record)),
        }
    }

    pub(crate) fn record(&self) {
        self.observed.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        self.notify(ProgressSource::Build);
    }

    fn observed(&self) -> u64 {
        self.observed.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn notify(&self, source: ProgressSource) {
        if let Some(on_record) = &self.on_record {
            on_record(source);
        }
    }
}

impl BulkLoadProgress for BuildProgress {
    fn records_written(&self, _records: u64) {
        self.observed.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        self.notify(ProgressSource::BulkLoad);
    }
}

/// Progress sink for a sort or SST step that no lease supervises.
struct Unsupervised;

impl BulkLoadProgress for Unsupervised {
    fn records_written(&self, _records: u64) {}
}

/// Records one finished work unit when a build observes this step.
pub(crate) fn record_progress(progress: Option<&BuildProgress>) {
    if let Some(progress) = progress {
        progress.record();
    }
}

/// Records progress once every [`PROGRESS_RECORD_INTERVAL`] rows of a scan.
pub(crate) fn record_progress_every_interval(progress: Option<&BuildProgress>, row_count: u64) {
    if row_count.is_multiple_of(PROGRESS_RECORD_INTERVAL) {
        record_progress(progress);
    }
}

/// Returns where a sort reports the records it writes.
pub(crate) fn bulk_load_progress(progress: Option<&BuildProgress>) -> &dyn BulkLoadProgress {
    match progress {
        Some(progress) => progress,
        None => &Unsupervised,
    }
}

/// Time source and check cadence of a supervised build step.
pub(crate) trait LeaseClock: Sync {
    /// Returns the time the lease is judged against.
    fn now(&self) -> UnixTimestampMillis;
    /// Marks a step as running, before its worker starts.
    fn begin_step(&self);
    /// Marks the running step as ended. The step's worker calls this.
    fn end_step(&self);
    /// Waits for the next check, at most `interval`. Returns `false` once the
    /// step has ended.
    fn wait_for_check(&self, interval: Duration) -> bool;
    /// Reports a finished check whose clock reading was `at`.
    fn checked(&self, _at: UnixTimestampMillis) {}
}

/// Wall clock that checks once per interval and wakes when the step ends.
#[derive(Default)]
pub(crate) struct SystemLeaseClock {
    step_ended: Mutex<bool>,
    ended: Condvar,
}

impl LeaseClock for SystemLeaseClock {
    fn now(&self) -> UnixTimestampMillis {
        UnixTimestampMillis::now()
    }

    fn begin_step(&self) {
        *self.step_ended.lock() = false;
    }

    fn end_step(&self) {
        *self.step_ended.lock() = true;
        self.ended.notify_all();
    }

    fn wait_for_check(&self, interval: Duration) -> bool {
        let deadline = Instant::now().checked_add(interval);
        let mut step_ended = self.step_ended.lock();
        while !*step_ended {
            match deadline {
                Some(deadline) => {
                    if self.ended.wait_until(&mut step_ended, deadline).timed_out() {
                        break;
                    }
                }
                None => self.ended.wait(&mut step_ended),
            }
        }
        let check_due = !*step_ended;
        drop(step_ended);
        check_due
    }
}

/// Everything a build shares with each step it supervises.
#[derive(Clone, Copy)]
pub(crate) struct BuildSupervision<'build> {
    pub(crate) progress: &'build BuildProgress,
    pub(crate) clock: &'build dyn LeaseClock,
    pub(crate) lease_duration: Duration,
}

/// Lease capability held after one heartbeat attempt, and whether it applied.
///
/// A heartbeat that fails after its durable write still advanced the lease, so
/// the capability is reported even on failure.
pub(crate) struct AppliedHeartbeat {
    pub(crate) lease: WalletProjectionBuildLease,
    pub(crate) outcome: Result<(), RocksDbWalletError>,
}

/// Renews one build lease for as long as the supervised step keeps progressing.
pub(crate) struct LeaseRenewal<'renewal> {
    supervision: BuildSupervision<'renewal>,
    phase: WalletBuildLeasePhase,
    heartbeat: &'renewal mut HeartbeatCallback<'renewal>,
    cleanup: &'renewal mut FailedWalletBuildLeaseCleanup,
    baseline_time: UnixTimestampMillis,
    baseline_count: u64,
}

impl<'renewal> LeaseRenewal<'renewal> {
    /// Reads the clock, then the progress count, as the baseline of the step.
    ///
    /// Taking the baseline before the worker exists makes every unit the
    /// worker records count, however soon after starting it records it.
    pub(crate) fn new(
        supervision: BuildSupervision<'renewal>,
        phase: WalletBuildLeasePhase,
        heartbeat: &'renewal mut HeartbeatCallback<'renewal>,
        cleanup: &'renewal mut FailedWalletBuildLeaseCleanup,
    ) -> Self {
        let baseline_time = supervision.clock.now();
        let baseline_count = supervision.progress.observed();
        Self {
            supervision,
            phase,
            heartbeat,
            cleanup,
            baseline_time,
            baseline_count,
        }
    }

    /// Runs `work` on a scoped thread and renews the lease while it progresses.
    ///
    /// `apply` persists one heartbeat. It runs on the calling thread, never
    /// concurrently with itself. A heartbeat that declines a renewal leaves it
    /// owed, and the next check asks again, earlier than usual when the
    /// regular check would come too close to the expiry; once the lease has
    /// expired, that attempt fails. A failed renewal stops further renewals,
    /// and its error is returned once `work` has finished, because a step
    /// cannot be interrupted. A failure of `work` takes precedence.
    pub(crate) fn supervise<Output: Send>(
        self,
        lease: WalletProjectionBuildLease,
        work: impl FnOnce() -> Result<Output, RocksDbWalletError> + Send,
        mut apply: impl FnMut(WalletBuildLeaseHeartbeat) -> AppliedHeartbeat,
    ) -> Result<Output, RocksDbWalletError> {
        let Self {
            supervision,
            phase,
            heartbeat,
            cleanup,
            baseline_time,
            baseline_count,
        } = self;
        let clock = supervision.clock;
        let check_interval =
            (supervision.lease_duration / CHECKS_PER_LEASE).max(Duration::from_millis(1));
        let mut renewal = RenewalState {
            lease,
            previous_check: baseline_time,
            last_count: baseline_count,
            renewable_until: None,
            failure: None,
        };
        clock.begin_step();
        std::thread::scope(|scope| {
            let worker = std::thread::Builder::new()
                .name("zinder-wallet-build-phase".to_owned())
                .spawn_scoped(scope, move || {
                    let _ended = EndStepOnDrop(clock);
                    work()
                });
            let worker = match worker {
                Ok(worker) => worker,
                Err(source) => {
                    clock.end_step();
                    return Err(RocksDbWalletError::BuildPhaseThreadUnavailable {
                        reason: source.to_string(),
                    });
                }
            };
            let mut wait = check_interval;
            while clock.wait_for_check(wait) {
                let now = clock.now();
                renewal.observe(
                    now,
                    supervision.progress.observed(),
                    supervision.lease_duration,
                );
                if let Some(limit) = renewal.owed_renewal() {
                    renewal.renew(phase, limit, &mut *heartbeat, |requested| {
                        let applied = apply(requested);
                        cleanup.arm(applied.lease, requested.now());
                        applied
                    });
                }
                clock.checked(now);
                wait = renewal.next_check_in(now, clock.now(), check_interval);
            }
            let output = worker
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
            renewal.failure.map_or(Ok(output), Err)
        })
    }
}

/// Ends the supervised step when its worker returns or unwinds.
struct EndStepOnDrop<'clock>(&'clock dyn LeaseClock);

impl Drop for EndStepOnDrop<'_> {
    fn drop(&mut self) {
        self.0.end_step();
    }
}

/// Renewal bookkeeping of one supervised step.
struct RenewalState {
    lease: WalletProjectionBuildLease,
    previous_check: UnixTimestampMillis,
    last_count: u64,
    /// One lease duration past the clock reading that precedes the latest
    /// observed progress; no renewal reaches past it.
    renewable_until: Option<UnixTimestampMillis>,
    failure: Option<RocksDbWalletError>,
}

impl RenewalState {
    /// Takes in one check's clock and progress readings, in that order.
    fn observe(&mut self, now: UnixTimestampMillis, count: u64, lease_duration: Duration) {
        if count != self.last_count {
            self.last_count = count;
            self.renewable_until = Some(lease_expiry_after(self.previous_check, lease_duration));
        }
        self.previous_check = now;
    }

    /// Returns the expiry a renewal is owed up to, if one is owed.
    fn owed_renewal(&self) -> Option<UnixTimestampMillis> {
        if self.failure.is_some() {
            return None;
        }
        self.renewable_until
            .filter(|renewable_until| *renewable_until > self.lease.expires_at())
    }

    /// Returns how long to wait after a check that started at `checked_at`
    /// and finished at `finished_at`.
    ///
    /// A check whose renewal was declined still owes it. Its next attempt is
    /// due at the regular interval, or earlier when that would land too close
    /// to the expiry: by the expiry less the longer of the declined attempt and
    /// a quarter interval, so a caller that recovers before then renews in
    /// time. The retry stays limited by the progress this check saw.
    fn next_check_in(
        &self,
        checked_at: UnixTimestampMillis,
        finished_at: UnixTimestampMillis,
        check_interval: Duration,
    ) -> Duration {
        if self.owed_renewal().is_none() {
            return check_interval;
        }
        let attempt = Duration::from_millis(finished_at.value().saturating_sub(checked_at.value()));
        let allowance = attempt.max(check_interval / 4);
        let retry_by = self
            .lease
            .expires_at()
            .value()
            .saturating_sub(u64::try_from(allowance.as_millis()).unwrap_or(u64::MAX));
        match retry_by.checked_sub(finished_at.value()) {
            Some(until_retry) if until_retry > 0 => {
                check_interval.min(Duration::from_millis(until_retry))
            }
            _ => check_interval,
        }
    }

    fn renew(
        &mut self,
        phase: WalletBuildLeasePhase,
        limit: UnixTimestampMillis,
        heartbeat: &mut HeartbeatCallback<'_>,
        mut apply: impl FnMut(WalletBuildLeaseHeartbeat) -> AppliedHeartbeat,
    ) {
        let request = WalletBuildLeaseHeartbeatRequest::during_step(phase, self.lease, limit);
        let renewed = heartbeat(request).and_then(|requested| {
            let applied = apply(requested.bounded_to(limit));
            self.lease = applied.lease;
            applied
                .outcome
                .map_err(|error| name_expired_phase(error, phase))
        });
        if let Err(error) = renewed {
            self.failure = Some(error);
        }
    }
}

fn lease_expiry_after(time: UnixTimestampMillis, duration: Duration) -> UnixTimestampMillis {
    UnixTimestampMillis::new(
        time.value()
            .saturating_add(u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)),
    )
}

/// Attaches the running phase to a lease expiry reported by the wallet store.
pub(crate) fn name_expired_phase(
    error: RocksDbWalletError,
    phase: WalletBuildLeasePhase,
) -> RocksDbWalletError {
    if let RocksDbWalletError::WalletProjectionBuildLeaseExpired { expires_at } = error {
        return RocksDbWalletError::WalletProjectionBuildLeaseExpiredDuringPhase {
            phase: phase.running_phase(),
            expires_at,
        };
    }
    error
}

/// Controlled clock for deterministic lease tests.
///
/// Time moves only through [`SteppedClock::advance`]. While a step is
/// supervised, each advance waits until the supervisor has checked at or after
/// the new time, so every stretch of controlled time is observed by a check
/// before the step continues, whatever the load on the machine.
#[cfg(test)]
pub(crate) struct SteppedClock {
    state: Mutex<SteppedClockState>,
    changed: Condvar,
}

#[cfg(test)]
struct SteppedClockState {
    now: u64,
    checked_through: u64,
    step_running: bool,
    step_ended: bool,
    checks: u64,
}

#[cfg(test)]
impl SteppedClock {
    pub(crate) const fn starting_at(now: UnixTimestampMillis) -> Self {
        Self {
            state: Mutex::new(SteppedClockState {
                now: now.value(),
                checked_through: now.value(),
                step_running: false,
                step_ended: false,
                checks: 0,
            }),
            changed: Condvar::new(),
        }
    }

    /// Moves time forward and, while a step runs, waits for a check to see it.
    pub(crate) fn advance(&self, by: Duration) {
        let mut state = self.state.lock();
        state.now = lease_expiry_after(UnixTimestampMillis::new(state.now), by).value();
        let target = state.now;
        self.changed.notify_all();
        while state.step_running && state.checked_through < target {
            self.changed.wait(&mut state);
        }
    }

    /// Returns how many checks the supervisor has finished.
    pub(crate) fn checks(&self) -> u64 {
        self.state.lock().checks
    }
}

#[cfg(test)]
impl LeaseClock for SteppedClock {
    fn now(&self) -> UnixTimestampMillis {
        UnixTimestampMillis::new(self.state.lock().now)
    }

    fn begin_step(&self) {
        let mut state = self.state.lock();
        state.step_running = true;
        state.step_ended = false;
        state.checked_through = state.now;
    }

    fn end_step(&self) {
        let mut state = self.state.lock();
        state.step_running = false;
        state.step_ended = true;
        drop(state);
        self.changed.notify_all();
    }

    fn wait_for_check(&self, _interval: Duration) -> bool {
        let mut state = self.state.lock();
        while !state.step_ended && state.now <= state.checked_through {
            self.changed.wait(&mut state);
        }
        let check_due = !state.step_ended;
        drop(state);
        check_due
    }

    fn checked(&self, at: UnixTimestampMillis) {
        let mut state = self.state.lock();
        state.checked_through = state.checked_through.max(at.value());
        state.checks += 1;
        drop(state);
        self.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use std::{error::Error, path::Path, sync::Arc};

    use tempfile::TempDir;
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, CanonicalBlockFactsSequenceDigest,
        CanonicalBlockFactsSequenceDigestVersion, ChainEpochId, Network,
    };
    use zinder_store::RocksDbResourceBudget;
    use zinder_wallet_projection::{
        WalletCanonicalSourceIdentity, WalletProjectionBuildLeaseRequest,
        WalletProjectionBuildOwner, WalletProjectionRetainedEventAnchor,
        WalletProjectionSourcePosition,
    };

    use super::*;
    use crate::{RocksDbWalletBuildStore, store::RocksDbWalletBuilder};

    const LEASE_DURATION: Duration = Duration::from_hours(1);
    const CHECK_INTERVAL: Duration = Duration::from_mins(15);
    const START: UnixTimestampMillis = UnixTimestampMillis::new(1_000_000);

    struct HeldLease {
        _directory: TempDir,
        builder: RocksDbWalletBuilder,
        cleanup: FailedWalletBuildLeaseCleanup,
        clock: Arc<SteppedClock>,
        progress: BuildProgress,
    }

    impl HeldLease {
        /// Acquires a one-hour lease at [`START`] on a controlled clock.
        fn acquire() -> Result<Self, Box<dyn Error>> {
            Self::acquire_until(at(LEASE_DURATION))
        }

        /// Acquires a lease at [`START`] that expires at `expires_at`.
        fn acquire_until(expires_at: UnixTimestampMillis) -> Result<Self, Box<dyn Error>> {
            let directory = TempDir::new()?;
            let path = directory.path().join("wallet");
            let tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x11; 32]));
            let identity = WalletCanonicalSourceIdentity::new(
                WalletProjectionSourcePosition::new(ChainEpochId::new(1), tip, 1),
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                    1,
                    [0x77; 32],
                ),
                tip,
            );
            let build_store = RocksDbWalletBuildStore::create_fresh(
                &path,
                Network::ZcashRegtest,
                identity,
                0,
                RocksDbResourceBudget::for_local_tests(),
            )?;
            let request = WalletProjectionBuildLeaseRequest::new(
                WalletProjectionBuildOwner::from_bytes([0x55; 16]),
                identity,
                WalletProjectionRetainedEventAnchor::new(1),
                expires_at,
            );
            let builder = RocksDbWalletBuilder::create_fresh(build_store, request, START)?;
            let cleanup = cleanup_for(&path);
            Ok(Self {
                _directory: directory,
                builder,
                cleanup,
                clock: Arc::new(SteppedClock::starting_at(START)),
                progress: BuildProgress::new(),
            })
        }
    }

    fn stepped_supervision<'held>(
        progress: &'held BuildProgress,
        clock: &'held SteppedClock,
    ) -> BuildSupervision<'held> {
        BuildSupervision {
            progress,
            clock,
            lease_duration: LEASE_DURATION,
        }
    }

    fn cleanup_for(path: &Path) -> FailedWalletBuildLeaseCleanup {
        FailedWalletBuildLeaseCleanup::new(
            path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
            START,
        )
    }

    /// Returns the controlled time `elapsed` after [`START`].
    fn at(elapsed: Duration) -> UnixTimestampMillis {
        lease_expiry_after(START, elapsed)
    }

    /// Renews to a full lease duration past the clock, as the default heartbeat does.
    fn renewing_heartbeat(
        clock: &SteppedClock,
        request: WalletBuildLeaseHeartbeatRequest,
    ) -> WalletBuildLeaseHeartbeat {
        let now = clock.now();
        let renew_until = lease_expiry_after(now, LEASE_DURATION);
        if renew_until > request.lease().expires_at() {
            WalletBuildLeaseHeartbeat::renew(now, renew_until)
        } else {
            WalletBuildLeaseHeartbeat::at(now)
        }
    }

    fn apply_to(
        builder: &mut RocksDbWalletBuilder,
        requested: WalletBuildLeaseHeartbeat,
    ) -> AppliedHeartbeat {
        let outcome = builder.heartbeat(requested);
        AppliedHeartbeat {
            lease: builder.lease(),
            outcome,
        }
    }

    #[test]
    fn a_step_that_keeps_progressing_outlives_its_lease() -> Result<(), Box<dyn Error>> {
        let mut held = HeldLease::acquire()?;
        let clock = Arc::clone(&held.clock);
        let mut renewals = Vec::new();
        let mut heartbeat = |request: WalletBuildLeaseHeartbeatRequest| {
            renewals.push((request.phase(), request.renewal_limit()));
            Ok(renewing_heartbeat(&clock, request))
        };
        let supervision = stepped_supervision(&held.progress, &held.clock);

        LeaseRenewal::new(
            supervision,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                for _ in 0..12 {
                    held.clock.advance(CHECK_INTERVAL);
                    held.progress.record();
                }
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        )?;

        // The step ran three lease durations. Each check after the first saw
        // the unit finished in the previous interval and renewed to one
        // duration past the previous check.
        assert_eq!(held.clock.now(), at(3 * LEASE_DURATION));
        let expected = (1..=11_u32)
            .map(|check| {
                (
                    WalletBuildLeasePhase::CanonicalReplayInProgress,
                    Some(at(check * CHECK_INTERVAL + LEASE_DURATION)),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(renewals, expected);
        assert_eq!(
            held.builder.lease().expires_at(),
            at(11 * CHECK_INTERVAL + LEASE_DURATION)
        );
        held.builder
            .heartbeat(WalletBuildLeaseHeartbeat::at(held.clock.now()))?;
        Ok(())
    }

    #[test]
    fn a_stalled_step_loses_its_lease_one_duration_after_its_last_progress()
    -> Result<(), Box<dyn Error>> {
        let mut held = HeldLease::acquire()?;
        let clock = Arc::clone(&held.clock);
        let mut renewals = 0_u32;
        let mut heartbeat = |request| {
            renewals += 1;
            Ok(renewing_heartbeat(&clock, request))
        };
        let last_progress = at(CHECK_INTERVAL);
        let supervision = stepped_supervision(&held.progress, &held.clock);

        LeaseRenewal::new(
            supervision,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                held.clock.advance(CHECK_INTERVAL);
                held.progress.record();
                for _ in 0..8 {
                    held.clock.advance(CHECK_INTERVAL);
                }
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        )?;

        // The unit finished just after the first check. The second check saw
        // it and renewed to one duration past the first check, not past
        // itself, so the stalled step's lease ends exactly one duration after
        // its last progress instead of a quarter duration later.
        assert_eq!(renewals, 1);
        let expires_at = held.builder.lease().expires_at();
        assert_eq!(
            expires_at,
            lease_expiry_after(last_progress, LEASE_DURATION)
        );
        let expired = held
            .builder
            .heartbeat(WalletBuildLeaseHeartbeat::at(expires_at))
            .map_err(|error| {
                name_expired_phase(error, WalletBuildLeasePhase::CanonicalReplayComplete)
            });
        let Err(RocksDbWalletError::WalletProjectionBuildLeaseExpiredDuringPhase {
            phase,
            expires_at: reported_expiry,
        }) = expired
        else {
            return Err(format!("expected a named expiry, got {expired:?}").into());
        };
        assert_eq!(phase, "canonical replay and projection staging");
        assert_eq!(reported_expiry, expires_at);
        assert!(
            RocksDbWalletError::WalletProjectionBuildLeaseExpiredDuringPhase { phase, expires_at }
                .to_string()
                .contains("during canonical replay and projection staging")
        );
        Ok(())
    }

    #[test]
    fn a_stuck_first_unit_is_not_renewed_before_any_progress() -> Result<(), Box<dyn Error>> {
        let mut held = HeldLease::acquire()?;
        let mut renewals = 0_u32;
        let mut heartbeat = |_| {
            renewals += 1;
            Err(RocksDbWalletError::ProjectionBuildCancelled)
        };
        let supervision = stepped_supervision(&held.progress, &held.clock);

        LeaseRenewal::new(
            supervision,
            WalletBuildLeasePhase::ColdValidationInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                for _ in 0..8 {
                    held.clock.advance(CHECK_INTERVAL);
                }
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        )?;

        assert_eq!(held.clock.checks(), 8);
        assert_eq!(renewals, 0);
        assert_eq!(held.builder.lease().expires_at(), at(LEASE_DURATION));
        Ok(())
    }

    #[test]
    fn a_unit_recorded_before_the_worker_first_runs_renews_the_lease() -> Result<(), Box<dyn Error>>
    {
        let mut held = HeldLease::acquire()?;
        let clock = Arc::clone(&held.clock);
        let mut renewals = 0_u32;
        let mut heartbeat = |request| {
            renewals += 1;
            Ok(renewing_heartbeat(&clock, request))
        };
        // Start the step a check after the lease, so a renewal from the
        // baseline extends it.
        held.clock.advance(CHECK_INTERVAL);
        let supervision = stepped_supervision(&held.progress, &held.clock);
        let renewal = LeaseRenewal::new(
            supervision,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        );
        // Stands in for a worker that finishes a unit before the supervisor
        // first runs. The baseline was read when the renewal was created, so
        // a supervisor that read it only after starting the worker would miss
        // this unit every time.
        held.progress.record();

        renewal.supervise(
            held.builder.lease(),
            || {
                held.clock.advance(CHECK_INTERVAL);
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        )?;

        assert_eq!(renewals, 1);
        assert_eq!(
            held.builder.lease().expires_at(),
            at(CHECK_INTERVAL + LEASE_DURATION)
        );
        Ok(())
    }

    #[test]
    fn a_declined_renewal_is_asked_for_again_at_the_next_check() -> Result<(), Box<dyn Error>> {
        let mut held = HeldLease::acquire()?;
        let clock = Arc::clone(&held.clock);
        let mut requests = Vec::new();
        let mut heartbeat = |request: WalletBuildLeaseHeartbeatRequest| {
            requests.push(request.renewal_limit());
            if requests.len() == 1 {
                return Ok(WalletBuildLeaseHeartbeat::at(clock.now()));
            }
            Ok(renewing_heartbeat(&clock, request))
        };
        let supervision = stepped_supervision(&held.progress, &held.clock);

        LeaseRenewal::new(
            supervision,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                held.clock.advance(CHECK_INTERVAL);
                held.progress.record();
                held.clock.advance(CHECK_INTERVAL);
                held.clock.advance(CHECK_INTERVAL);
                held.clock.advance(CHECK_INTERVAL);
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        )?;

        // The second check saw the unit and the heartbeat declined. The third
        // check saw no new unit but still owed the renewal, asked again with
        // the same limit, and renewed; the fourth owed nothing.
        let limit = Some(lease_expiry_after(at(CHECK_INTERVAL), LEASE_DURATION));
        assert_eq!(requests, vec![limit, limit]);
        assert_eq!(held.builder.lease().expires_at(), limit.ok_or("no limit")?);
        Ok(())
    }

    #[test]
    fn a_renewal_declined_until_the_lease_expires_fails_the_step_naming_it()
    -> Result<(), Box<dyn Error>> {
        let mut held = HeldLease::acquire()?;
        let clock = Arc::clone(&held.clock);
        let mut requests = 0_u32;
        let mut heartbeat = |_| {
            requests += 1;
            Ok(WalletBuildLeaseHeartbeat::at(clock.now()))
        };
        let supervision = stepped_supervision(&held.progress, &held.clock);

        let outcome = LeaseRenewal::new(
            supervision,
            WalletBuildLeasePhase::ColdValidationInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                for _ in 0..8 {
                    held.clock.advance(CHECK_INTERVAL);
                    held.progress.record();
                }
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        );

        // Checks two and three were declined while the lease lasted. The
        // fourth ran at the expiry, where the lease no longer admits a
        // heartbeat, and no renewal was asked for after it.
        assert_eq!(requests, 3);
        let Err(RocksDbWalletError::WalletProjectionBuildLeaseExpiredDuringPhase {
            phase,
            expires_at,
        }) = outcome
        else {
            return Err(format!("expected a named expiry, got {outcome:?}").into());
        };
        assert_eq!(phase, "flush, cold reopen, and row validation");
        assert_eq!(expires_at, at(LEASE_DURATION));
        Ok(())
    }

    #[test]
    fn a_failed_renewal_stops_renewing_and_fails_the_step_once_it_finishes()
    -> Result<(), Box<dyn Error>> {
        let mut held = HeldLease::acquire()?;
        let mut renewals = 0_u32;
        let mut heartbeat = |_| {
            renewals += 1;
            Err(RocksDbWalletError::ProjectionBuildCancelled)
        };
        let supervision = stepped_supervision(&held.progress, &held.clock);

        let outcome = LeaseRenewal::new(
            supervision,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                for _ in 0..3 {
                    held.clock.advance(CHECK_INTERVAL);
                    held.progress.record();
                }
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        );

        assert!(matches!(
            outcome,
            Err(RocksDbWalletError::ProjectionBuildCancelled)
        ));
        assert_eq!(renewals, 1);
        Ok(())
    }

    #[test]
    fn a_failing_step_reports_its_own_error_before_a_renewal_failure() -> Result<(), Box<dyn Error>>
    {
        let mut held = HeldLease::acquire()?;
        let mut heartbeat = |_| Err(RocksDbWalletError::ProjectionBuildCancelled);
        let supervision = stepped_supervision(&held.progress, &held.clock);

        let outcome: Result<(), _> = LeaseRenewal::new(
            supervision,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                for _ in 0..3 {
                    held.clock.advance(CHECK_INTERVAL);
                    held.progress.record();
                }
                Err(RocksDbWalletError::EmptyCanonicalHistory)
            },
            |requested| apply_to(&mut held.builder, requested),
        );

        assert!(matches!(
            outcome,
            Err(RocksDbWalletError::EmptyCanonicalHistory)
        ));
        Ok(())
    }

    /// Controlled clock whose checks run when the supervisor schedules them.
    ///
    /// Unlike [`SteppedClock`], which checks after every advance, this clock
    /// honors the wait the supervisor asks for, so a test can assert when each
    /// check runs. [`Self::advance`] stops at every check scheduled on its way
    /// and lets it run; [`Self::elapse`] moves time while a check runs, as a
    /// slow heartbeat call does.
    struct ScheduledClock {
        state: Mutex<ScheduledClockState>,
        changed: Condvar,
    }

    struct ScheduledClockState {
        now: u64,
        due: Option<u64>,
        step_running: bool,
        step_ended: bool,
        checks: Vec<UnixTimestampMillis>,
    }

    impl ScheduledClock {
        const fn starting_at(now: UnixTimestampMillis) -> Self {
            Self {
                state: Mutex::new(ScheduledClockState {
                    now: now.value(),
                    due: None,
                    step_running: false,
                    step_ended: false,
                    checks: Vec::new(),
                }),
                changed: Condvar::new(),
            }
        }

        fn advance(&self, by: Duration) {
            let mut state = self.state.lock();
            let target = lease_expiry_after(UnixTimestampMillis::new(state.now), by).value();
            loop {
                while state.step_running && state.due.is_none() {
                    self.changed.wait(&mut state);
                }
                match state.due {
                    Some(due) if state.step_running && due <= target => {
                        state.now = state.now.max(due);
                        state.due = None;
                        self.changed.notify_all();
                    }
                    _ => {
                        // A check that ran on the way may have moved time
                        // past the target.
                        state.now = state.now.max(target);
                        drop(state);
                        self.changed.notify_all();
                        return;
                    }
                }
            }
        }

        fn elapse(&self, by: Duration) {
            let mut state = self.state.lock();
            state.now = lease_expiry_after(UnixTimestampMillis::new(state.now), by).value();
        }

        fn checks(&self) -> Vec<UnixTimestampMillis> {
            self.state.lock().checks.clone()
        }
    }

    impl LeaseClock for ScheduledClock {
        fn now(&self) -> UnixTimestampMillis {
            UnixTimestampMillis::new(self.state.lock().now)
        }

        fn begin_step(&self) {
            let mut state = self.state.lock();
            state.step_running = true;
            state.step_ended = false;
            state.due = None;
        }

        fn end_step(&self) {
            let mut state = self.state.lock();
            state.step_running = false;
            state.step_ended = true;
            drop(state);
            self.changed.notify_all();
        }

        fn wait_for_check(&self, interval: Duration) -> bool {
            let mut state = self.state.lock();
            let due = lease_expiry_after(UnixTimestampMillis::new(state.now), interval).value();
            state.due = Some(due);
            self.changed.notify_all();
            while !state.step_ended && state.now < due {
                self.changed.wait(&mut state);
            }
            state.due = None;
            let check_due = !state.step_ended;
            if check_due {
                let now = UnixTimestampMillis::new(state.now);
                state.checks.push(now);
            }
            drop(state);
            check_due
        }
    }

    #[test]
    fn a_renewal_declined_late_in_the_lease_is_retried_before_it_expires()
    -> Result<(), Box<dyn Error>> {
        const FOUR_HOURS: Duration = Duration::from_hours(4);
        let minute = |minutes: u64| at(Duration::from_mins(minutes));
        // The writer stops answering at minute 100 and recovers at minute 183.
        let writer_answers = |now: UnixTimestampMillis| now < minute(100) || now >= minute(183);
        let mut held = HeldLease::acquire_until(minute(200))?;
        let clock = ScheduledClock::starting_at(START);
        let mut attempts = Vec::new();
        let mut heartbeat = |request: WalletBuildLeaseHeartbeatRequest| {
            let asked_at = clock.now();
            if !writer_answers(asked_at) {
                // Refused at once at minute 120; at minute 180 the call waits
                // out its two-minute cap.
                if asked_at == minute(180) {
                    clock.elapse(Duration::from_mins(2));
                }
                attempts.push((asked_at, None));
                return Ok(WalletBuildLeaseHeartbeat::at(clock.now()));
            }
            attempts.push((asked_at, request.renewal_limit()));
            Ok(WalletBuildLeaseHeartbeat::renew(
                asked_at,
                lease_expiry_after(asked_at, FOUR_HOURS),
            ))
        };
        let supervision = BuildSupervision {
            progress: &held.progress,
            clock: &clock,
            lease_duration: FOUR_HOURS,
        };

        LeaseRenewal::new(
            supervision,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                for elapsed in 1..=250 {
                    clock.advance(Duration::from_mins(1));
                    if elapsed % 30 == 0 {
                        held.progress.record();
                    }
                }
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        )?;

        // The minute-60 renewal reached minute 240. A full interval after the
        // capped minute-180 call would be minute 242, after that expiry, so
        // the retry ran at minute 225, a quarter interval before it, and
        // renewed to one duration past the minute-180 check.
        assert_eq!(
            clock.checks(),
            [minute(60), minute(120), minute(180), minute(225)]
        );
        assert_eq!(
            attempts,
            [
                (minute(60), Some(minute(240))),
                (minute(120), None),
                (minute(180), None),
                (minute(225), Some(minute(420))),
            ]
        );
        assert_eq!(held.builder.lease().expires_at(), minute(420));
        held.builder
            .heartbeat(WalletBuildLeaseHeartbeat::at(minute(250)))?;
        Ok(())
    }

    #[test]
    fn the_wall_clock_wakes_its_supervisor_when_the_step_ends() {
        let clock = SystemLeaseClock::default();
        clock.begin_step();
        let check_due = std::thread::scope(|scope| {
            let waiter = scope.spawn(|| clock.wait_for_check(LEASE_DURATION));
            clock.end_step();
            waiter.join()
        });

        // A supervisor that missed the end would sleep for the whole hour, and
        // the test runner would stop the test.
        assert!(matches!(check_due, Ok(false)));
    }

    #[test]
    fn the_wall_clock_checks_again_once_its_interval_passes() {
        let clock = SystemLeaseClock::default();
        clock.begin_step();

        assert!(clock.wait_for_check(Duration::from_millis(1)));
        clock.end_step();
        assert!(!clock.wait_for_check(LEASE_DURATION));
    }
}
