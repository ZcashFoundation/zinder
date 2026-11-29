//! The projector's answer to each lease heartbeat of a fresh wallet build.
//!
//! Each heartbeat renews the canonical retention lease beside the wallet build
//! lease, so the writer keeps the build's retained-event anchor while the build
//! may still publish, and checks the writer fence before READY promotion.
//! Every canonical-control call waits for the time left on the earlier of the
//! two leases, held between the floor and cap of `WriterWait`, so a writer
//! that stops answering cannot hold the build.

use std::{future::Future, time::Duration};

use tokio_util::sync::CancellationToken;
use zinder_core::{Network, UnixTimestampMillis};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;
use zinder_wallet_rocksdb::{
    RocksDbWalletError, WalletBuildLeaseHeartbeat, WalletBuildLeaseHeartbeatRequest,
    WalletBuildLeasePhase,
};

use super::{
    canonical_writer_control::{
        CanonicalRetentionLease, CanonicalWriterControlClient, CanonicalWriterControlError,
    },
    config::ProjectorError,
    is_strict_lease_extension, lease_expiry, require_pre_promotion_follower_admission,
};

#[cfg(test)]
mod tests;

/// Bounds on how long one heartbeat waits for each canonical-control answer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct WriterWait {
    floor: Duration,
    cap: Duration,
}

impl WriterWait {
    /// The floor gives an attempt made just before expiry time to reach the
    /// writer. The cap exceeds the one minute `zinder-ingest` allows itself to
    /// service a control request, so a busy writer answers with its own status
    /// first, and only a writer that answers nothing reaches the cap.
    const DEFAULT: Self = Self {
        floor: Duration::from_secs(5),
        cap: Duration::from_mins(2),
    };

    /// Returns how long to wait at `now` for an answer that can still keep
    /// leases expiring at `leases_expire_at` alive.
    fn at(self, now: UnixTimestampMillis, leases_expire_at: UnixTimestampMillis) -> Duration {
        Duration::from_millis(leases_expire_at.value().saturating_sub(now.value()))
            .max(self.floor)
            .min(self.cap)
    }

    /// Waits on the runtime for one canonical-control call about a lease
    /// expiring at `lease_expires_at`, as long as [`Self::at`] allows now.
    async fn answer<T>(
        self,
        lease_expires_at: UnixTimestampMillis,
        call: impl Future<Output = Result<T, CanonicalWriterControlError>>,
    ) -> Result<T, CanonicalWriterControlError> {
        let wait = self.at(UnixTimestampMillis::now(), lease_expires_at);
        tokio::time::timeout(wait, call)
            .await
            .unwrap_or(Err(CanonicalWriterControlError::TimedOut { waited: wait }))
    }
}

/// The lease duration a build renews to, and the canonical source the writer
/// must still attest before READY promotion.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BuildLeaseTerms {
    pub(crate) lease_duration: Duration,
    pub(crate) expected_wallet_source: WalletCanonicalSourceIdentity,
    pub(crate) network: Network,
}

/// Answers the lease heartbeats of one fresh wallet build.
pub(crate) struct BuildHeartbeat {
    runtime: tokio::runtime::Handle,
    control: CanonicalWriterControlClient,
    lease: CanonicalRetentionLease,
    terms: BuildLeaseTerms,
    cancel: CancellationToken,
    clock: Box<dyn Fn() -> UnixTimestampMillis + Send>,
    writer_wait: WriterWait,
    shutdown_requested: bool,
    renewal_failure: Option<ProjectorError>,
}

/// What a build's heartbeats leave once the build has returned.
pub(crate) struct FinishedBuildHeartbeat {
    pub(crate) control: CanonicalWriterControlClient,
    pub(crate) lease: CanonicalRetentionLease,
    /// Whether a heartbeat stopped the build because the projector is
    /// shutting down.
    pub(crate) shutdown_requested: bool,
    /// The retention renewal failure that stopped the build, if one did.
    pub(crate) renewal_failure: Option<ProjectorError>,
}

impl BuildHeartbeat {
    /// Answers heartbeats on a blocking thread, driving canonical control on
    /// `runtime`.
    pub(crate) fn new(
        runtime: tokio::runtime::Handle,
        control: CanonicalWriterControlClient,
        lease: CanonicalRetentionLease,
        terms: BuildLeaseTerms,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            runtime,
            control,
            lease,
            terms,
            cancel,
            clock: Box::new(UnixTimestampMillis::now),
            writer_wait: WriterWait::DEFAULT,
            shutdown_requested: false,
            renewal_failure: None,
        }
    }

    /// Answers one heartbeat.
    ///
    /// It must not run on a runtime thread, because it blocks on canonical
    /// control.
    pub(crate) fn heartbeat(
        &mut self,
        request: WalletBuildLeaseHeartbeatRequest,
    ) -> Result<WalletBuildLeaseHeartbeat, RocksDbWalletError> {
        let phase = request.phase();
        if self.cancel.is_cancelled() {
            self.shutdown_requested = true;
            return Err(RocksDbWalletError::ProjectionBuildCancelled);
        }
        let asked_at = (self.clock)();
        // While a step runs, the build bounds its renewal by the step's last
        // progress; the retention lease follows the same bound so it lapses
        // with the build lease.
        let renew_until = request.bounded_expiry(lease_expiry(asked_at, self.terms.lease_duration));
        let extends_retention = is_strict_lease_extension(renew_until, self.lease.expires_at());
        // Before READY promotion, renew even when the freshly computed expiry
        // happens to equal the current one. The writer uses this RPC to prove
        // that the exact retained build anchor is still live; later following
        // can safely reconcile from that anchor even when the writer advanced
        // during the long build.
        if extends_retention || phase == WalletBuildLeasePhase::BeforePromotion {
            let candidate = if extends_retention {
                self.lease.renewed(renew_until)
            } else {
                self.lease.clone()
            };
            if !self.renew_retention(request, asked_at, candidate)? {
                return Ok(WalletBuildLeaseHeartbeat::without_renewal());
            }
        }
        if phase == WalletBuildLeasePhase::BeforePromotion {
            self.require_promotion_fence(request)?;
        }
        if is_strict_lease_extension(renew_until, request.lease().expires_at()) {
            Ok(WalletBuildLeaseHeartbeat::renew(renew_until))
        } else {
            Ok(WalletBuildLeaseHeartbeat::without_renewal())
        }
    }

    /// Returns the canonical-control client and lease once the build has
    /// returned.
    pub(crate) fn finish(self) -> FinishedBuildHeartbeat {
        FinishedBuildHeartbeat {
            control: self.control,
            lease: self.lease,
            shutdown_requested: self.shutdown_requested,
            renewal_failure: self.renewal_failure,
        }
    }

    /// Renews the retention lease to `candidate`, and returns whether it did.
    ///
    /// Returns `false` when the failure only declines this heartbeat; the
    /// build then asks again at its next check. The writer can answer long
    /// after `asked_at`, so the reading taken when it answered decides whether
    /// the leases are still live.
    fn renew_retention(
        &mut self,
        request: WalletBuildLeaseHeartbeatRequest,
        asked_at: UnixTimestampMillis,
        candidate: CanonicalRetentionLease,
    ) -> Result<bool, RocksDbWalletError> {
        let phase = request.phase();
        let leases_expire_at = self.lease.expires_at().min(request.lease().expires_at());
        let wait = self.writer_wait.at(asked_at, leases_expire_at);
        let renewal = answer_within(&self.runtime, wait, self.control.renew(candidate));
        let answered_at = (self.clock)();
        let error = match renewal {
            Ok(renewed) => {
                self.lease = renewed;
                return Ok(true);
            }
            Err(error) => error,
        };
        if retries_retention_renewal(phase, &error, answered_at, leases_expire_at) {
            tracing::warn!(
                target: "zinder::projector",
                ?phase,
                %error,
                expires_at_unix_millis = self.lease.expires_at().value(),
                "canonical retention lease renewal failed during a build step; retrying at the next check"
            );
            return Ok(false);
        }
        tracing::error!(
            target: "zinder::projector",
            ?phase,
            %error,
            expires_at_unix_millis = self.lease.expires_at().value(),
            "canonical retention lease renewal failed"
        );
        self.renewal_failure = Some(ProjectorError::CanonicalRetentionLeaseRenewal {
            phase: phase.running_phase(),
            expires_at: self.lease.expires_at(),
            source: error,
        });
        Err(RocksDbWalletError::ProjectionBuildCancelled)
    }

    /// Requires the writer to still hold the build's canonical anchor and to
    /// remain at or after its pinned event.
    fn require_promotion_fence(
        &mut self,
        request: WalletBuildLeaseHeartbeatRequest,
    ) -> Result<(), RocksDbWalletError> {
        let leases_expire_at = self.lease.expires_at().min(request.lease().expires_at());
        let wait = self.writer_wait.at((self.clock)(), leases_expire_at);
        let writer_status = answer_within(&self.runtime, wait, self.control.writer_status())
            .map_err(|error| {
                tracing::error!(
                    target: "zinder::projector",
                    %error,
                    "canonical writer fence query failed before wallet promotion"
                );
                RocksDbWalletError::ProjectionBuildCancelled
            })?;
        require_pre_promotion_follower_admission(
            writer_status,
            &self.lease,
            self.terms.expected_wallet_source,
            self.terms.network,
        )
        .inspect_err(|_| {
            tracing::error!(
                target: "zinder::projector",
                "canonical retention anchor was not live or writer did not remain at-or-after the pinned construction event before wallet promotion"
            );
        })
    }
}

/// Waits for one canonical-control call made on the runtime, for as long as
/// [`WriterWait::DEFAULT`] allows when the lease it concerns expires at
/// `lease_expires_at`.
///
/// Calls around a build use it, such as the retention lease acquisition
/// before the build and its best-effort release after a failure, so a writer
/// that keeps the connection open but stops answering cannot hold the
/// projector.
pub(super) async fn answer_before_expiry<T>(
    lease_expires_at: UnixTimestampMillis,
    call: impl Future<Output = Result<T, CanonicalWriterControlError>>,
) -> Result<T, CanonicalWriterControlError> {
    WriterWait::DEFAULT.answer(lease_expires_at, call).await
}

/// Waits up to `wait` for one canonical-control call.
fn answer_within<T>(
    runtime: &tokio::runtime::Handle,
    wait: Duration,
    call: impl Future<Output = Result<T, CanonicalWriterControlError>>,
) -> Result<T, CanonicalWriterControlError> {
    runtime
        .block_on(async { tokio::time::timeout(wait, call).await })
        .unwrap_or(Err(CanonicalWriterControlError::TimedOut { waited: wait }))
}

/// Returns whether a failed retention renewal only declines this heartbeat.
///
/// Mid-step, the build asks again at its next check, so a transient failure
/// waits for that check while both leases are still live. The build schedules
/// each such check after half the time left on the build lease, at least five
/// seconds later, and that lease is also the earlier of the two: each
/// heartbeat renews the retention lease first, to the same expiry, and
/// declines the build renewal when the retention renewal fails. A renewal
/// whose answer is lost, for example one that timed out after the writer
/// applied it, leaves the retention lease later than the build lease, which
/// keeps the anchor at least as long as the build may publish. Once either
/// lease has expired, or at a phase boundary, the failure stops the build and
/// keeps its cause.
fn retries_retention_renewal(
    phase: WalletBuildLeasePhase,
    error: &CanonicalWriterControlError,
    now: UnixTimestampMillis,
    leases_expire_at: UnixTimestampMillis,
) -> bool {
    phase.is_in_progress()
        && now < leases_expire_at
        && is_transient_canonical_control_failure(error)
}

/// Returns whether a canonical-control failure may clear on a later attempt.
///
/// The writer answers an expired or unknown lease and an invalid request with
/// a precondition or argument status, which retrying never clears. It never
/// answers `Unknown` itself, but tonic reports a connection that closes while
/// a call is open as `Unknown` ("transport error"), which is how a writer
/// restart during a renewal reaches the projector.
fn is_transient_canonical_control_failure(error: &CanonicalWriterControlError) -> bool {
    match error {
        CanonicalWriterControlError::TimedOut { .. } => true,
        CanonicalWriterControlError::Status(status) => matches!(
            status.code(),
            tonic::Code::Unavailable
                | tonic::Code::DeadlineExceeded
                | tonic::Code::ResourceExhausted
                | tonic::Code::Aborted
                | tonic::Code::Unknown
        ),
        CanonicalWriterControlError::Connect(_)
        | CanonicalWriterControlError::InvalidResponse(_)
        | CanonicalWriterControlError::InvalidRequest(_) => false,
    }
}

/// Reports why a wallet build failed, keeping the phase and expiry of a
/// canonical retention lease renewal that stopped it.
pub(crate) fn build_failure(
    build_error: RocksDbWalletError,
    canonical_renewal_failure: Option<ProjectorError>,
) -> ProjectorError {
    match canonical_renewal_failure {
        Some(failure) if matches!(build_error, RocksDbWalletError::ProjectionBuildCancelled) => {
            failure
        }
        Some(_) | None => build_error.into(),
    }
}
