//! Progress-gated renewal of the wallet build lease while one phase runs.
//!
//! The durable lease proves that the owner is alive and making progress. A
//! phase can run far longer than any practical lease, so the build runs the
//! phase on a scoped worker thread and keeps the calling thread free to renew.
//! The phase reports progress through a [`BuildProgress`] counter, and a renewal
//! happens only when the counter moved since the previous check. A hung phase
//! stops moving the counter, stops being renewed, and loses its lease within one
//! lease duration, which is the same bound a crashed owner has.

use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{self, RecvTimeoutError},
    },
    time::Duration,
};

use zinder_wallet_projection::WalletProjectionBuildLease;

use crate::{
    RocksDbWalletError, WalletBuildLeaseHeartbeat, WalletBuildLeasePhase,
    build::FailedWalletBuildLeaseCleanup,
};

/// Rows a hot loop processes between two progress records.
pub(crate) const PROGRESS_RECORD_INTERVAL: u64 = 1_024;

/// Renewal checks per lease duration.
///
/// A phase that makes progress at least once per check interval is renewed
/// every interval, so the lease never falls below three quarters of its
/// duration while the phase is healthy.
const CHECKS_PER_LEASE: u32 = 4;

/// Caller heartbeat invoked from the build thread for every renewal.
pub(crate) type HeartbeatCallback<'callback> = dyn FnMut(
        WalletBuildLeasePhase,
        WalletProjectionBuildLease,
    ) -> Result<WalletBuildLeaseHeartbeat, RocksDbWalletError>
    + 'callback;

/// Monotonic count of work units one build phase has finished.
///
/// Only a change in the count matters; its value has no meaning.
#[derive(Debug, Default)]
pub(crate) struct BuildProgress {
    observed: AtomicU64,
    #[cfg(test)]
    record_delay: Duration,
    #[cfg(test)]
    delayed_records: AtomicU64,
}

impl BuildProgress {
    pub(crate) const fn new() -> Self {
        Self {
            observed: AtomicU64::new(0),
            #[cfg(test)]
            record_delay: Duration::ZERO,
            #[cfg(test)]
            delayed_records: AtomicU64::new(0),
        }
    }

    /// Makes the next `records` records each take `delay` before they count, so
    /// a test phase runs as long as it needs, or stalls once for a long time.
    #[cfg(test)]
    pub(crate) const fn with_record_delay(delay: Duration, records: u64) -> Self {
        Self {
            observed: AtomicU64::new(0),
            record_delay: delay,
            delayed_records: AtomicU64::new(records),
        }
    }

    pub(crate) fn record(&self) {
        #[cfg(test)]
        if self
            .delayed_records
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            std::thread::sleep(self.record_delay);
        }
        self.observed.fetch_add(1, Ordering::Relaxed);
    }

    fn observed(&self) -> u64 {
        self.observed.load(Ordering::Relaxed)
    }
}

/// Records one finished work unit when a build observes this phase.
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

/// Lease capability held after one heartbeat attempt, and whether it applied.
///
/// A heartbeat that fails after its durable write still advanced the lease, so
/// the capability is reported even on failure.
pub(crate) struct AppliedHeartbeat {
    pub(crate) lease: WalletProjectionBuildLease,
    pub(crate) outcome: Result<(), RocksDbWalletError>,
}

/// Renews one build lease for as long as the supervised phase keeps progressing.
pub(crate) struct LeaseRenewal<'renewal> {
    progress: &'renewal BuildProgress,
    check_interval: Duration,
    phase: WalletBuildLeasePhase,
    heartbeat: &'renewal mut HeartbeatCallback<'renewal>,
    cleanup: &'renewal mut FailedWalletBuildLeaseCleanup,
}

impl<'renewal> LeaseRenewal<'renewal> {
    /// Derives the check interval from the lease duration the build requested.
    pub(crate) fn new(
        progress: &'renewal BuildProgress,
        lease_duration: Duration,
        phase: WalletBuildLeasePhase,
        heartbeat: &'renewal mut HeartbeatCallback<'renewal>,
        cleanup: &'renewal mut FailedWalletBuildLeaseCleanup,
    ) -> Self {
        Self {
            progress,
            check_interval: (lease_duration / CHECKS_PER_LEASE).max(Duration::from_millis(1)),
            phase,
            heartbeat,
            cleanup,
        }
    }

    /// Runs `work` on a scoped thread and renews the lease while it progresses.
    ///
    /// `apply` persists one heartbeat. It runs on the calling thread, never
    /// concurrently with itself. A renewal that fails stops further renewals,
    /// and its error is returned once `work` has finished, because a phase
    /// cannot be interrupted. A failure of `work` takes precedence.
    pub(crate) fn supervise<Output: Send>(
        self,
        lease: WalletProjectionBuildLease,
        work: impl FnOnce() -> Result<Output, RocksDbWalletError> + Send,
        mut apply: impl FnMut(WalletBuildLeaseHeartbeat) -> AppliedHeartbeat,
    ) -> Result<Output, RocksDbWalletError> {
        let Self {
            progress,
            check_interval,
            phase,
            heartbeat,
            cleanup,
        } = self;
        // Read before the worker starts, so a unit it finishes before this
        // thread first runs still counts as progress.
        let mut last_observed = progress.observed();
        std::thread::scope(|scope| {
            let (finished_tx, finished_rx) = mpsc::channel::<()>();
            let worker = std::thread::Builder::new()
                .name("zinder-wallet-build-phase".to_owned())
                .spawn_scoped(scope, move || {
                    let _finished = finished_tx;
                    work()
                })
                .map_err(|source| RocksDbWalletError::BuildPhaseThreadUnavailable {
                    reason: source.to_string(),
                })?;

            let mut lease = lease;
            let mut renewal_failure = None;
            // The worker never sends; its closure drops the sender when the
            // phase ends, which disconnects the channel and ends this loop.
            while finished_rx.recv_timeout(check_interval) == Err(RecvTimeoutError::Timeout) {
                let observed = progress.observed();
                if observed == last_observed || renewal_failure.is_some() {
                    continue;
                }
                last_observed = observed;
                let renewed = (*heartbeat)(phase, lease).and_then(|requested| {
                    let applied = apply(requested);
                    cleanup.arm(applied.lease, requested.now());
                    lease = applied.lease;
                    applied
                        .outcome
                        .map_err(|error| name_expired_phase(error, phase))
                });
                if let Err(error) = renewed {
                    renewal_failure = Some(error);
                }
            }
            let output = worker
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
            renewal_failure.map_or(Ok(output), Err)
        })
    }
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

#[cfg(test)]
mod tests {
    use std::{error::Error, path::Path, time::Instant};

    use tempfile::TempDir;
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, CanonicalBlockFactsSequenceDigest,
        CanonicalBlockFactsSequenceDigestVersion, ChainEpochId, Network, UnixTimestampMillis,
    };
    use zinder_store::RocksDbResourceBudget;
    use zinder_wallet_projection::{
        WalletCanonicalSourceIdentity, WalletProjectionBuildLeaseRequest,
        WalletProjectionBuildOwner, WalletProjectionRetainedEventAnchor,
        WalletProjectionSourcePosition,
    };

    use super::*;
    use crate::{RocksDbWalletBuildStore, store::RocksDbWalletBuilder};

    const LEASE_DURATION: Duration = Duration::from_millis(400);

    struct HeldLease {
        _directory: TempDir,
        builder: RocksDbWalletBuilder,
        cleanup: FailedWalletBuildLeaseCleanup,
        initial_expiry: UnixTimestampMillis,
    }

    impl HeldLease {
        fn acquire() -> Result<Self, Box<dyn Error>> {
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
            let now = UnixTimestampMillis::now();
            let initial_expiry = after(now, LEASE_DURATION);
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
                initial_expiry,
            );
            let builder = RocksDbWalletBuilder::create_fresh(build_store, request, now)?;
            let cleanup = cleanup_for(&path, now);
            Ok(Self {
                _directory: directory,
                builder,
                cleanup,
                initial_expiry,
            })
        }
    }

    fn cleanup_for(path: &Path, now: UnixTimestampMillis) -> FailedWalletBuildLeaseCleanup {
        FailedWalletBuildLeaseCleanup::new(
            path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
            now,
        )
    }

    fn after(now: UnixTimestampMillis, duration: Duration) -> UnixTimestampMillis {
        UnixTimestampMillis::new(
            now.value()
                .saturating_add(u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)),
        )
    }

    /// Renews to a full lease duration past the current clock, as the default does.
    fn renewing_heartbeat(lease: WalletProjectionBuildLease) -> WalletBuildLeaseHeartbeat {
        let now = UnixTimestampMillis::now();
        let renew_until = after(now, LEASE_DURATION);
        if renew_until > lease.expires_at() {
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
    fn a_phase_that_keeps_progressing_outlives_its_lease() -> Result<(), Box<dyn Error>> {
        let mut held = HeldLease::acquire()?;
        let progress = BuildProgress::new();
        let mut renewed_phases = Vec::new();
        let mut heartbeat = |phase, lease| {
            renewed_phases.push(phase);
            Ok(renewing_heartbeat(lease))
        };
        let phase_started = Instant::now();

        LeaseRenewal::new(
            &progress,
            LEASE_DURATION,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                for _ in 0..60 {
                    std::thread::sleep(Duration::from_millis(20));
                    progress.record();
                }
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        )?;

        assert!(
            phase_started.elapsed() > 2 * LEASE_DURATION,
            "the phase must outlast the lease more than once"
        );
        assert!(
            renewed_phases.len() >= 3,
            "renewed {} times",
            renewed_phases.len()
        );
        assert!(
            renewed_phases
                .iter()
                .all(|phase| *phase == WalletBuildLeasePhase::CanonicalReplayInProgress)
        );
        assert!(held.builder.lease().expires_at() > held.initial_expiry);
        held.builder
            .heartbeat(WalletBuildLeaseHeartbeat::at(UnixTimestampMillis::now()))?;
        Ok(())
    }

    #[test]
    fn a_phase_that_stops_progressing_loses_its_lease_and_the_error_names_it()
    -> Result<(), Box<dyn Error>> {
        let mut held = HeldLease::acquire()?;
        let progress = BuildProgress::new();
        let mut renewals = 0_u32;
        let mut heartbeat = |_, lease| {
            renewals += 1;
            Ok(renewing_heartbeat(lease))
        };

        LeaseRenewal::new(
            &progress,
            LEASE_DURATION,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                progress.record();
                std::thread::sleep(3 * LEASE_DURATION);
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        )?;

        assert!(
            renewals <= 1,
            "a hung phase was renewed {renewals} times; only its one finished unit may count"
        );
        let lease_expiry = held.builder.lease().expires_at();
        assert!(lease_expiry < UnixTimestampMillis::now());
        let expired = held
            .builder
            .heartbeat(WalletBuildLeaseHeartbeat::at(UnixTimestampMillis::now()))
            .map_err(|error| {
                name_expired_phase(error, WalletBuildLeasePhase::CanonicalReplayComplete)
            });
        let Err(RocksDbWalletError::WalletProjectionBuildLeaseExpiredDuringPhase {
            phase,
            expires_at,
        }) = expired
        else {
            return Err(format!("expected a named expiry, got {expired:?}").into());
        };
        assert_eq!(phase, "canonical replay and projection staging");
        assert_eq!(expires_at, lease_expiry);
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
        let progress = BuildProgress::new();
        let mut renewals = 0_u32;
        let mut heartbeat = |_, lease| {
            renewals += 1;
            Ok(renewing_heartbeat(lease))
        };

        LeaseRenewal::new(
            &progress,
            LEASE_DURATION,
            WalletBuildLeasePhase::ColdValidationInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                std::thread::sleep(2 * LEASE_DURATION);
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        )?;

        assert_eq!(renewals, 0);
        assert_eq!(held.builder.lease().expires_at(), held.initial_expiry);
        Ok(())
    }

    #[test]
    fn a_unit_finished_as_the_phase_starts_renews_the_lease() -> Result<(), Box<dyn Error>> {
        let mut held = HeldLease::acquire()?;
        let progress = BuildProgress::new();
        let mut renewals = 0_u32;
        let mut heartbeat = |_, lease| {
            renewals += 1;
            Ok(renewing_heartbeat(lease))
        };

        LeaseRenewal::new(
            &progress,
            LEASE_DURATION,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                progress.record();
                std::thread::sleep(LEASE_DURATION / 2);
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        )?;

        assert_eq!(renewals, 1);
        assert!(held.builder.lease().expires_at() > held.initial_expiry);
        Ok(())
    }

    #[test]
    fn a_finished_phase_returns_without_waiting_for_the_next_check() -> Result<(), Box<dyn Error>> {
        let mut held = HeldLease::acquire()?;
        let progress = BuildProgress::new();
        let mut heartbeat = |_, lease| Ok(renewing_heartbeat(lease));
        let started = Instant::now();

        LeaseRenewal::new(
            &progress,
            Duration::from_hours(1),
            WalletBuildLeasePhase::ColdValidationInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                progress.record();
                Ok(())
            },
            |requested| apply_to(&mut held.builder, requested),
        )?;

        assert!(
            started.elapsed() < Duration::from_secs(5),
            "a 15-minute check interval delayed a finished phase by {:?}",
            started.elapsed()
        );
        Ok(())
    }

    #[test]
    fn a_failed_renewal_stops_renewing_and_fails_the_phase_once_it_finishes()
    -> Result<(), Box<dyn Error>> {
        let mut held = HeldLease::acquire()?;
        let progress = BuildProgress::new();
        let mut renewals = 0_u32;
        let mut heartbeat = |_, _| {
            renewals += 1;
            Err(RocksDbWalletError::ProjectionBuildCancelled)
        };

        let outcome = LeaseRenewal::new(
            &progress,
            LEASE_DURATION,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                for _ in 0..30 {
                    std::thread::sleep(Duration::from_millis(20));
                    progress.record();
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
    fn a_failing_phase_reports_its_own_error_before_a_renewal_failure() -> Result<(), Box<dyn Error>>
    {
        let mut held = HeldLease::acquire()?;
        let progress = BuildProgress::new();
        let mut heartbeat = |_, _| Err(RocksDbWalletError::ProjectionBuildCancelled);

        let outcome: Result<(), _> = LeaseRenewal::new(
            &progress,
            LEASE_DURATION,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut heartbeat,
            &mut held.cleanup,
        )
        .supervise(
            held.builder.lease(),
            || {
                for _ in 0..10 {
                    std::thread::sleep(Duration::from_millis(20));
                    progress.record();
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
}
