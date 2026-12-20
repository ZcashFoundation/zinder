//! Following a converged `PostgreSQL` canonical and wallet-projection pair.
//!
//! Unlike the canonical-only refresher in [`crate::postgres_canonical_follow`],
//! a wallet-serving `PostgreSQL` reader must serve an exact canonical and
//! wallet pair at the wallet's `READY` source epoch `E_w`:
//!
//! 1. Read the wallet projection's `READY` source position `E_w` from
//!    [`zinder_postgres::PostgresWalletSnapshot`].
//! 2. Open the canonical snapshot at that exact epoch via
//!    [`zinder_postgres::PostgresCanonicalReader::snapshot_at_epoch`].
//! 3. Construct and validate [`WalletServingReadPair::new`] over
//!    `(PostgresSnapshotReader, PostgresWalletReader)` and publish it into
//!    [`WalletServingPairSlot`].
//! 4. Poll on `storage.secondary_catchup_interval` (capped at half the
//!    staleness ceiling) and wake immediately on
//!    [`WalletServingPairUpdater::invalidated_pair_reported`].
//! 5. Renew the pair's staleness attestation ONLY while both the canonical head
//!    and the wallet head equal the served pair (and the canonical writer's
//!    lease is active without a refusal). Within
//!    `storage.serving_pair_staleness_ceiling_ms`, readiness stays `200` (and
//!    reports `serving_pair_stale` when lag exceeds the replica lag threshold);
//!    past the ceiling, readiness reports `503`. No `IngestControl` input is
//!    used on `PostgreSQL`.
//!
//! A candidate pair that admission rejects is classified before it is retried
//! (see `PairFailureClass`). A rejection that no later poll can clear fails
//! the open or the follow loop with [`ReadinessCause::SchemaMismatch`]. A
//! rejection that a wallet or canonical catch-up could clear is retried, and
//! escalates to the same refusal once the same wallet source has been rejected
//! `PAIR_REJECTION_ESCALATION_THRESHOLD` times in a row.

use std::{fmt::Write as _, future::Future, sync::Arc, time::Duration};

use thiserror::Error;
use tokio::{task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;
use zinder_core::{ChainEpoch, ChainEpochId, Network};
use zinder_postgres::{
    PostgresCanonicalReader, PostgresCanonicalSnapshot, PostgresPoolConfig, PostgresReaderConfig,
    PostgresStoreError, PostgresWalletSnapshot, PostgresWriterFenceStatus,
    PostgresWriterUpgradePark,
};
use zinder_runtime::{ReadinessCause, ReadinessState};
use zinder_store::{CanonicalActivationSchedule, CanonicalReorgPolicy};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;

use crate::{
    PostgresSnapshotReader, PostgresWalletReader, QueryError, WalletServingAdmissionError,
    WalletServingPairUpdateError, WalletServingPairUpdater, WalletServingReadPair,
    WalletServingReadiness, open_postgres_canonical,
};

const OPEN_RETRY_INTERVAL: Duration = Duration::from_millis(250);

/// Consecutive admission rejections of one wallet source after which the
/// rejection is treated as permanent.
///
/// A wallet source that is still converging can be rejected once or twice
/// while the canonical snapshot and the wallet READY evidence settle. A wallet
/// source that stays rejected through this many polls was built from a
/// different canonical lineage.
const PAIR_REJECTION_ESCALATION_THRESHOLD: u32 = 3;

/// Policy bounds governing `PostgreSQL` wallet-pair convergence and readiness.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresWalletFollowPolicy {
    /// Catch-up poll interval (`storage.secondary_catchup_interval`).
    pub catchup_interval: Duration,
    /// Chain-epoch lag tolerated before readiness reports `serving_pair_stale`.
    pub replica_lag_threshold_chain_epochs: u64,
    /// Maximum time an attested pair keeps admitting traffic after heads diverge
    /// or the canonical writer's lease lapses (`storage.serving_pair_staleness_ceiling_ms`).
    pub staleness_ceiling: Duration,
}

/// Why opening or following a converged `PostgreSQL` wallet pair stopped.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PostgresWalletFollowError {
    /// The canonical `PostgreSQL` store refused this reader for good.
    #[error("PostgreSQL canonical store refused the reader: {0}")]
    CanonicalStore(#[from] PostgresStoreError),
    /// The wallet `PostgreSQL` store refused this reader for good.
    #[error("PostgreSQL wallet store refused the reader: {0}")]
    WalletStore(#[source] PostgresStoreError),
    /// A converged canonical and wallet pair could not be admitted for serving.
    #[error("converged PostgreSQL wallet pair could not be served: {0}")]
    Publish(#[source] QueryError),
    /// The serving slot refused the replacement pair.
    #[error("converged PostgreSQL wallet pair could not replace the served pair: {0}")]
    PairReplacement(#[from] WalletServingPairUpdateError),
    /// The wallet projection and the canonical store cannot form a serving
    /// pair, and no later poll will change that.
    #[error(
        "PostgreSQL wallet projection and canonical store cannot form a serving pair \
         ({consecutive_failures} consecutive refusals): {cause}{}",
        admission_source_detail(.cause)
    )]
    PairInadmissible {
        /// The admission rule that refused the pair.
        cause: WalletServingAdmissionError,
        /// Consecutive refusals of the same wallet source, this one included.
        consecutive_failures: u32,
    },
}

/// Names both source identities of a [`WalletServingAdmissionError::WalletSourceMismatch`].
fn admission_source_detail(cause: &WalletServingAdmissionError) -> String {
    let mut detail = String::new();
    if let WalletServingAdmissionError::WalletSourceMismatch { canonical, wallet } = cause {
        let _ = write!(
            detail,
            " (canonical source {canonical:?}, wallet source {wallet:?})"
        );
    }
    detail
}

/// Why a candidate pair could not be built.
#[derive(Debug)]
enum PairBuildError {
    /// The wallet snapshot could not be wrapped as a reader.
    WalletReader(QueryError),
    /// Admission rejected the canonical and wallet readers as one pair.
    Admission(WalletServingAdmissionError),
}

/// How a failed pair build is handled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PairFailureClass {
    /// A later poll can clear it without anything being wrong. Retried
    /// without counting toward escalation.
    Retryable,
    /// A catch-up could clear it, but the same rejection of the same wallet
    /// source is a fault. Retried until the escalation threshold.
    Escalating,
    /// No later poll can clear it. Refused on first sight.
    Fatal,
}

impl PairBuildError {
    const fn class(&self) -> PairFailureClass {
        match self {
            Self::WalletReader(_) => PairFailureClass::Retryable,
            Self::Admission(cause) => classify_admission(cause),
        }
    }

    fn refusal(self, consecutive_failures: u32) -> PostgresWalletFollowError {
        match self {
            Self::WalletReader(error) => PostgresWalletFollowError::Publish(error),
            Self::Admission(cause) => PostgresWalletFollowError::PairInadmissible {
                cause,
                consecutive_failures,
            },
        }
    }
}

/// Classifies one admission rejection of a canonical snapshot that
/// `snapshot_at_epoch` returned successfully at the wallet's READY epoch.
///
/// A reorg that displaced the epoch would have failed that call with
/// `SnapshotInvalidated`, so a rejection here is not a reorg race.
const fn classify_admission(cause: &WalletServingAdmissionError) -> PairFailureClass {
    match cause {
        // The two stores committed to different networks, or the canonical
        // fence names a replay contract this binary cannot read. Neither
        // changes while the stores stay as they are.
        WalletServingAdmissionError::NetworkMismatch { .. }
        | WalletServingAdmissionError::CanonicalFenceMismatch => PairFailureClass::Fatal,
        // The wallet READY identity differs from the canonical identity at
        // the same epoch: a projection still settling, or a wallet built from
        // another canonical lineage. Only repetition tells them apart. A
        // schedule that is not admitted yet can clear when the writer admits
        // it.
        WalletServingAdmissionError::WalletSourceMismatch { .. }
        | WalletServingAdmissionError::NetworkUpgradeScheduleNotAdmitted => {
            PairFailureClass::Escalating
        }
    }
}

/// What to do about one rejected candidate pair.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PairRejection {
    /// Keep the prior pair, or keep waiting at open, and try again.
    Retry { consecutive_failures: u32 },
    /// Stop following and withdraw readiness.
    Refuse { consecutive_failures: u32 },
}

/// Counts consecutive admission rejections of one wallet source.
#[derive(Debug, Default)]
struct PairRejectionTracker {
    rejected_source: Option<WalletCanonicalSourceIdentity>,
    consecutive_failures: u32,
}

impl PairRejectionTracker {
    /// Records one rejection of the candidate built from `wallet_source` and
    /// decides whether to retry or refuse.
    fn judge(
        &mut self,
        wallet_source: WalletCanonicalSourceIdentity,
        class: PairFailureClass,
    ) -> PairRejection {
        if class == PairFailureClass::Retryable {
            return PairRejection::Retry {
                consecutive_failures: self.consecutive_failures,
            };
        }
        if self.rejected_source == Some(wallet_source) {
            self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        } else {
            self.rejected_source = Some(wallet_source);
            self.consecutive_failures = 1;
        }
        let consecutive_failures = self.consecutive_failures;
        if class == PairFailureClass::Fatal
            || consecutive_failures >= PAIR_REJECTION_ESCALATION_THRESHOLD
        {
            PairRejection::Refuse {
                consecutive_failures,
            }
        } else {
            PairRejection::Retry {
                consecutive_failures,
            }
        }
    }

    /// Forgets prior rejections after a pair was admitted or the wallet
    /// caught up to the served pair.
    fn clear(&mut self) {
        *self = Self::default();
    }
}

fn log_pair_rejection(error: &PairBuildError, epoch_id: ChainEpochId, rejection: PairRejection) {
    let (outcome, consecutive_failures) = match rejection {
        PairRejection::Retry {
            consecutive_failures,
        } => ("retrying", consecutive_failures),
        PairRejection::Refuse {
            consecutive_failures,
        } => ("refusing", consecutive_failures),
    };
    match error {
        PairBuildError::Admission(WalletServingAdmissionError::WalletSourceMismatch {
            canonical,
            wallet,
        }) => tracing::warn!(
            target: "zinder::postgres_wallet",
            event = "postgres_wallet_source_mismatch",
            epoch_id = epoch_id.value(),
            canonical_source = ?canonical,
            wallet_source = ?wallet,
            consecutive_failures,
            outcome,
            "PostgreSQL wallet READY source does not match the canonical store at the wallet epoch"
        ),
        PairBuildError::Admission(cause) => tracing::warn!(
            target: "zinder::postgres_wallet",
            event = "postgres_wallet_pair_rejected",
            epoch_id = epoch_id.value(),
            error = %cause,
            consecutive_failures,
            outcome,
            "PostgreSQL wallet and canonical snapshots were rejected as a serving pair"
        ),
        PairBuildError::WalletReader(cause) => tracing::debug!(
            target: "zinder::postgres_wallet",
            event = "postgres_wallet_reader_unavailable",
            epoch_id = epoch_id.value(),
            error = %cause,
            outcome,
            "PostgreSQL wallet snapshot could not be wrapped as a reader"
        ),
    }
}

fn publish_schema_mismatch(readiness: &WalletServingReadiness) {
    readiness
        .canonical_admission()
        .publish_admission(ReadinessState::not_ready(ReadinessCause::SchemaMismatch));
}

/// Initial converged `PostgreSQL` canonical and wallet-projection state.
pub struct OpenedPostgresWalletPair {
    /// Admitted `PostgreSQL` canonical reader.
    pub canonical_reader: PostgresCanonicalReader,
    /// Admitted `PostgreSQL` wallet snapshot pinned at the initial pair.
    pub wallet_snapshot: PostgresWalletSnapshot,
    /// Converged initial serving pair.
    pub pair: Arc<WalletServingReadPair>,
    /// Canonical head epoch observed alongside the initial pair.
    pub canonical_head: PostgresCanonicalSnapshot,
    /// Canonical writer fence observed alongside `canonical_head`.
    pub head_fence: PostgresWriterFenceStatus,
    /// Attestation deadline carried into the background follow loop.
    pub attestation_deadline: Option<Instant>,
}

/// Parameters for [`spawn_postgres_wallet_refresh`].
pub struct PostgresWalletRefresh {
    /// Admitted `PostgreSQL` canonical reader.
    pub canonical_reader: PostgresCanonicalReader,
    /// Wallet snapshot pinned at the currently served pair.
    pub wallet_snapshot: PostgresWalletSnapshot,
    /// Canonical writer fence observed at startup.
    pub head_fence: PostgresWriterFenceStatus,
    /// Initial attestation deadline from [`OpenedPostgresWalletPair`].
    pub attestation_deadline: Option<Instant>,
    /// Convergence and staleness policy.
    pub policy: PostgresWalletFollowPolicy,
    /// Ends the follow loop cleanly.
    pub cancel: CancellationToken,
    /// Slot holding the currently published serving pair.
    pub serving_slot: WalletServingPairUpdater,
}

/// Opens both `PostgreSQL` stores and converges the initial serving pair at
/// the wallet projection's `READY` epoch `E_w`.
///
/// Waits while either store is still constructing or under its schema owner's
/// work ([`PostgresStoreError::is_awaiting_store`]), or
/// experiencing transient read/connection errors, publishing `syncing`
/// storage admission. Fatal network, schema, reorg-window, or history-coverage
/// refusals fail closed immediately. So does a canonical replay-contract or
/// network mismatch between the two stores, and a wallet READY source that
/// pair admission rejects
/// `PAIR_REJECTION_ESCALATION_THRESHOLD` times in a row at the same source,
/// which is a wallet built from another canonical lineage. Those publish
/// [`ReadinessCause::SchemaMismatch`] instead of waiting in `syncing`.
///
/// # Errors
///
/// Returns [`PostgresWalletFollowError`] when either store refuses the reader
/// for good, or [`PostgresWalletFollowError::PairInadmissible`] when the two
/// stores can never form a serving pair.
pub async fn open_postgres_wallet_serving_pair(
    canonical_config: &PostgresReaderConfig,
    wallet_pool_config: &PostgresPoolConfig,
    reorg_policy: CanonicalReorgPolicy,
    policy: PostgresWalletFollowPolicy,
    readiness: &WalletServingReadiness,
) -> Result<OpenedPostgresWalletPair, PostgresWalletFollowError> {
    let (canonical_reader, mut canonical_head, mut head_fence) =
        open_postgres_canonical(canonical_config, reorg_policy, readiness).await?;
    let mut wallet_snapshot = open_ready_wallet_snapshot(
        wallet_pool_config,
        canonical_config.expected_network,
        readiness,
    )
    .await?;

    let retry_delay =
        OPEN_RETRY_INTERVAL.min(policy.catchup_interval.max(Duration::from_millis(1)));
    let mut rejections = PairRejectionTracker::default();
    let pair = loop {
        let ready_evidence = wallet_snapshot
            .ready_evidence()
            .map_err(PostgresWalletFollowError::WalletStore)?;
        let e_w = ready_evidence.source_position.chain_epoch_id;
        let wallet_source = WalletCanonicalSourceIdentity::from_ready_evidence(ready_evidence);
        match canonical_reader.snapshot_at_epoch(e_w).await {
            Ok((canonical_at_ew, _)) => match build_serving_pair(canonical_at_ew, &wallet_snapshot)
            {
                Ok(pair) => break Arc::new(pair),
                Err(error) => {
                    let rejection = rejections.judge(wallet_source, error.class());
                    log_pair_rejection(&error, e_w, rejection);
                    if let PairRejection::Refuse {
                        consecutive_failures,
                    } = rejection
                    {
                        publish_schema_mismatch(readiness);
                        return Err(error.refusal(consecutive_failures));
                    }
                }
            },
            Err(error) if is_transient_store_error(&error) => {
                tracing::debug!(
                    target: "zinder::postgres_wallet",
                    %error,
                    epoch_id = e_w.value(),
                    "canonical snapshot at wallet epoch is not ready yet; retrying"
                );
            }
            Err(error) => return Err(PostgresWalletFollowError::CanonicalStore(error)),
        }

        publish_syncing(readiness);
        tokio::time::sleep(retry_delay).await;
        if let Ok((head, fence)) = refresh_canonical_for_open(&canonical_reader).await {
            canonical_head = head;
            head_fence = fence;
        }
        wallet_snapshot = refresh_wallet_for_open(&wallet_snapshot, readiness).await?;
    };

    if canonical_head.chain_epoch().id < pair.chain_epoch().id
        && let Ok((head, fence)) = refresh_canonical_for_open(&canonical_reader).await
    {
        canonical_head = head;
        head_fence = fence;
    }

    let wallet_source = pair.wallet_source();
    let mut tracker = WalletPairAttestationTracker::new(policy);
    readiness
        .runtime_readiness()
        .set_served_chain_epoch(&pair.chain_epoch());
    let evaluation =
        EvaluationSnapshot::from_pair(&pair, (&canonical_head, &head_fence), wallet_source);
    let _ = tracker.evaluate_and_publish(&evaluation, readiness);

    Ok(OpenedPostgresWalletPair {
        canonical_reader,
        wallet_snapshot,
        pair,
        canonical_head,
        head_fence,
        attestation_deadline: tracker.deadline,
    })
}

/// Follows canonical and wallet heads, publishing converged pairs at each
/// `READY` wallet epoch `E_w` and enforcing the staleness ceiling.
#[must_use]
pub fn spawn_postgres_wallet_refresh(
    readiness: WalletServingReadiness,
    refresh: PostgresWalletRefresh,
) -> JoinHandle<Result<(), PostgresWalletFollowError>> {
    tokio::spawn(async move {
        let mut runner = WalletRefreshRunner::new(readiness, refresh);
        runner.run().await
    })
}

struct WalletRefreshState {
    canonical_reader: PostgresCanonicalReader,
    wallet_snapshot: PostgresWalletSnapshot,
    serving_slot: WalletServingPairUpdater,
    rejections: PairRejectionTracker,
}

struct WalletRefreshRunner {
    state: WalletRefreshState,
    readiness: WalletServingReadiness,
    tracker: WalletPairAttestationTracker,
    cancel: CancellationToken,
}

enum RefreshAttempt {
    ConvergedCandidate {
        served_pair: Arc<WalletServingReadPair>,
        canonical_head: Box<PostgresCanonicalSnapshot>,
        head_fence: Box<PostgresWriterFenceStatus>,
        wallet_source: WalletCanonicalSourceIdentity,
    },
    TransientFailure {
        active_pair: Arc<WalletServingReadPair>,
    },
    FatalSchema {
        error: PostgresWalletFollowError,
    },
}

impl WalletRefreshRunner {
    fn new(readiness: WalletServingReadiness, refresh: PostgresWalletRefresh) -> Self {
        let mut tracker = WalletPairAttestationTracker::new(refresh.policy);
        tracker.deadline = refresh.attestation_deadline;
        let _ = &refresh.head_fence;
        Self {
            state: WalletRefreshState {
                canonical_reader: refresh.canonical_reader,
                wallet_snapshot: refresh.wallet_snapshot,
                serving_slot: refresh.serving_slot,
                rejections: PairRejectionTracker::default(),
            },
            readiness,
            tracker,
            cancel: refresh.cancel,
        }
    }

    async fn run(&mut self) -> Result<(), PostgresWalletFollowError> {
        let interval = refresh_interval(
            self.tracker.policy.catchup_interval,
            self.tracker.policy.staleness_ceiling,
        );
        while !self.cancel.is_cancelled() {
            match wait_for_next_wake(
                interval,
                self.tracker.deadline,
                &self.state.serving_slot,
                &self.cancel,
            )
            .await
            {
                WakeReason::Cancelled => break,
                WakeReason::StaleDeadlinePassed => {
                    let active_pair = self.state.serving_slot.active_pair();
                    self.tracker
                        .expire_attestation(&self.readiness, &active_pair);
                }
                WakeReason::PollOrInvalidated => {}
            }
            let step_outcome =
                within_attestation(&mut self.tracker, &self.readiness, &self.cancel, async {
                    self.state.refresh_once(&self.readiness).await
                })
                .await;
            if let Some(outcome) = step_outcome {
                self.apply_attempt(outcome?)?;
            }
        }
        Ok(())
    }

    fn apply_attempt(&mut self, attempt: RefreshAttempt) -> Result<(), PostgresWalletFollowError> {
        match attempt {
            RefreshAttempt::ConvergedCandidate {
                served_pair,
                canonical_head,
                head_fence,
                wallet_source,
            } => {
                let evaluation = EvaluationSnapshot::from_pair(
                    &served_pair,
                    (&canonical_head, &head_fence),
                    wallet_source,
                );
                if !self
                    .tracker
                    .evaluate_and_publish(&evaluation, &self.readiness)
                {
                    return Err(PostgresWalletFollowError::CanonicalStore(
                        PostgresStoreError::AdmissionRefused {
                            reason: format!(
                                "canonical chain epoch {} conflicted with served epoch",
                                canonical_head.chain_epoch().id.value()
                            ),
                        },
                    ));
                }
                Ok(())
            }
            RefreshAttempt::TransientFailure { active_pair } => {
                self.tracker
                    .publish_transient_failure(&self.readiness, &active_pair);
                Ok(())
            }
            RefreshAttempt::FatalSchema { error } => {
                self.tracker.withdraw_with_refusal(
                    &self.readiness,
                    ReadinessState::not_ready(ReadinessCause::SchemaMismatch),
                );
                Err(error)
            }
        }
    }
}

impl WalletRefreshState {
    async fn refresh_once(
        &mut self,
        readiness: &WalletServingReadiness,
    ) -> Result<RefreshAttempt, PostgresWalletFollowError> {
        let active_pair = self.serving_slot.active_pair();
        let (canonical_head, head_fence) = match self.canonical_reader.refresh_snapshot().await {
            Ok(refreshed) => refreshed,
            Err(error) if is_fatal_store_error(&error) => {
                return Ok(RefreshAttempt::FatalSchema {
                    error: PostgresWalletFollowError::CanonicalStore(error),
                });
            }
            Err(error) => {
                tracing::warn!(
                    target: "zinder::postgres_wallet",
                    event = "postgres_wallet_canonical_refresh_failed",
                    %error,
                    "PostgreSQL canonical head refresh failed; retaining prior serving pair"
                );
                return Ok(RefreshAttempt::TransientFailure { active_pair });
            }
        };

        let refreshed_wallet = match self.wallet_snapshot.refresh().await {
            Ok(snapshot) => snapshot,
            Err(error) if is_fatal_store_error(&error) => {
                return Ok(RefreshAttempt::FatalSchema {
                    error: PostgresWalletFollowError::WalletStore(error),
                });
            }
            Err(error) => {
                tracing::warn!(
                    target: "zinder::postgres_wallet",
                    event = "postgres_wallet_snapshot_refresh_failed",
                    %error,
                    "PostgreSQL wallet snapshot refresh failed; retaining prior serving pair"
                );
                return Ok(RefreshAttempt::TransientFailure { active_pair });
            }
        };
        self.wallet_snapshot = refreshed_wallet;

        let wallet_evidence = self
            .wallet_snapshot
            .ready_evidence()
            .map_err(PostgresWalletFollowError::WalletStore)?;
        let wallet_source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet_evidence);

        let served_pair = match self
            .maybe_publish_pair(&active_pair, &canonical_head, wallet_source, readiness)
            .await
        {
            Ok(served_pair) => served_pair,
            Err(error @ PostgresWalletFollowError::PairInadmissible { .. }) => {
                return Ok(RefreshAttempt::FatalSchema { error });
            }
            Err(error) => return Err(error),
        };

        Ok(RefreshAttempt::ConvergedCandidate {
            served_pair,
            canonical_head: Box::new(canonical_head),
            head_fence: Box::new(head_fence),
            wallet_source,
        })
    }

    async fn maybe_publish_pair(
        &mut self,
        active_pair: &Arc<WalletServingReadPair>,
        canonical_head: &PostgresCanonicalSnapshot,
        wallet_source: WalletCanonicalSourceIdentity,
        readiness: &WalletServingReadiness,
    ) -> Result<Arc<WalletServingReadPair>, PostgresWalletFollowError> {
        let active_source = active_pair.wallet_source();
        let active_epoch = active_source.source_position().chain_epoch_id;
        let wallet_epoch = wallet_source.source_position().chain_epoch_id;

        if wallet_epoch < active_epoch {
            return Ok(Arc::clone(active_pair));
        }

        let schedule_changed = canonical_head.network_upgrade_schedule()
            != active_pair.canonical().network_upgrade_schedule();
        let wallet_changed = wallet_source != active_source;
        let should_rebuild =
            wallet_changed || schedule_changed || active_pair.has_missing_table_file();
        if !should_rebuild {
            self.rejections.clear();
            return Ok(Arc::clone(active_pair));
        }

        if !wallet_changed
            && active_pair.has_missing_table_file()
            && canonical_head.chain_epoch().id != active_epoch
        {
            // A reorg invalidated the active pair, and the wallet projection
            // has not moved off that displaced epoch yet.
            return Ok(Arc::clone(active_pair));
        }

        match self.canonical_reader.snapshot_at_epoch(wallet_epoch).await {
            Ok((canonical_at_ew, _)) => {
                match build_serving_pair(canonical_at_ew, &self.wallet_snapshot) {
                    Ok(new_pair) => {
                        self.rejections.clear();
                        let new_pair = Arc::new(new_pair);
                        let _released = self.serving_slot.publish(Arc::clone(&new_pair))?;
                        readiness
                            .runtime_readiness()
                            .set_served_chain_epoch(&new_pair.chain_epoch());
                        Ok(new_pair)
                    }
                    Err(error) => {
                        let rejection = self.rejections.judge(wallet_source, error.class());
                        log_pair_rejection(&error, wallet_epoch, rejection);
                        match rejection {
                            PairRejection::Retry { .. } => Ok(Arc::clone(active_pair)),
                            PairRejection::Refuse {
                                consecutive_failures,
                            } => Err(error.refusal(consecutive_failures)),
                        }
                    }
                }
            }
            Err(error) if is_fatal_store_error(&error) => {
                Err(PostgresWalletFollowError::CanonicalStore(error))
            }
            Err(error) => {
                tracing::debug!(
                    target: "zinder::postgres_wallet",
                    %error,
                    epoch_id = wallet_epoch.value(),
                    "canonical snapshot at wallet epoch unavailable; retaining prior pair"
                );
                Ok(Arc::clone(active_pair))
            }
        }
    }
}

fn build_serving_pair(
    canonical_at_ew: PostgresCanonicalSnapshot,
    wallet_snapshot: &PostgresWalletSnapshot,
) -> Result<WalletServingReadPair, PairBuildError> {
    let wallet_reader = PostgresWalletReader::new(wallet_snapshot.clone())
        .map_err(|error| PairBuildError::WalletReader(QueryError::wallet_read(error)))?;
    WalletServingReadPair::try_new(
        Arc::new(PostgresSnapshotReader::new(canonical_at_ew)),
        Arc::new(wallet_reader),
    )
    .map_err(PairBuildError::Admission)
}

async fn open_ready_wallet_snapshot(
    wallet_pool_config: &PostgresPoolConfig,
    expected_network: Network,
    readiness: &WalletServingReadiness,
) -> Result<PostgresWalletSnapshot, PostgresWalletFollowError> {
    let mut first_wait = true;
    loop {
        match PostgresWalletSnapshot::open(wallet_pool_config.clone(), expected_network).await {
            Ok(snapshot) => return Ok(snapshot),
            Err(error) if is_transient_store_error(&error) => {
                if first_wait {
                    tracing::info!(
                        target: "zinder::postgres_wallet",
                        schema = %wallet_pool_config.schema_name,
                        %error,
                        "waiting for PostgreSQL wallet projection to become ready"
                    );
                    first_wait = false;
                }
                publish_syncing(readiness);
                tokio::time::sleep(OPEN_RETRY_INTERVAL).await;
            }
            Err(error) => return Err(PostgresWalletFollowError::WalletStore(error)),
        }
    }
}

async fn refresh_canonical_for_open(
    reader: &PostgresCanonicalReader,
) -> Result<(PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresWalletFollowError> {
    match reader.refresh_snapshot().await {
        Ok(refreshed) => Ok(refreshed),
        Err(error) if is_fatal_store_error(&error) => {
            Err(PostgresWalletFollowError::CanonicalStore(error))
        }
        Err(error) => Err(PostgresWalletFollowError::CanonicalStore(error)),
    }
}

async fn refresh_wallet_for_open(
    snapshot: &PostgresWalletSnapshot,
    readiness: &WalletServingReadiness,
) -> Result<PostgresWalletSnapshot, PostgresWalletFollowError> {
    match snapshot.refresh().await {
        Ok(refreshed) => Ok(refreshed),
        Err(error) if is_transient_store_error(&error) => {
            publish_syncing(readiness);
            Ok(snapshot.clone())
        }
        Err(error) => Err(PostgresWalletFollowError::WalletStore(error)),
    }
}

fn is_fatal_store_error(error: &PostgresStoreError) -> bool {
    error.is_fatal_for_reader()
}

fn is_transient_store_error(error: &PostgresStoreError) -> bool {
    !is_fatal_store_error(error)
        && (error.is_connection_failure()
            || error.is_awaiting_store()
            || matches!(
                error,
                PostgresStoreError::SnapshotInvalidated { .. }
                    | PostgresStoreError::WalletSnapshotInvalidated { .. }
                    | PostgresStoreError::ReadDeadlineElapsed { .. }
                    | PostgresStoreError::SerializationFailure { .. }
            ))
}

fn publish_syncing(readiness: &WalletServingReadiness) {
    readiness
        .canonical_admission()
        .publish_admission(ReadinessState::syncing(None, None, None));
}

fn refresh_interval(catchup_interval: Duration, staleness_ceiling: Duration) -> Duration {
    let half_ms = u64::try_from(staleness_ceiling.as_millis() / 2)
        .unwrap_or(u64::MAX)
        .max(1);
    let half_ceiling = Duration::from_millis(half_ms);
    if catchup_interval.is_zero() {
        half_ceiling
    } else if catchup_interval.as_nanos() <= half_ceiling.as_nanos() {
        catchup_interval
    } else {
        half_ceiling
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WakeReason {
    Cancelled,
    PollOrInvalidated,
    StaleDeadlinePassed,
}

async fn wait_for_next_wake(
    interval: Duration,
    deadline: Option<Instant>,
    serving_slot: &WalletServingPairUpdater,
    cancel: &CancellationToken,
) -> WakeReason {
    let Some(deadline) = deadline else {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return WakeReason::Cancelled,
            () = tokio::time::sleep(interval) => return WakeReason::PollOrInvalidated,
            () = serving_slot.invalidated_pair_reported() => return WakeReason::PollOrInvalidated,
        }
    };
    tokio::select! {
        biased;
        () = cancel.cancelled() => WakeReason::Cancelled,
        () = tokio::time::sleep_until(deadline) => WakeReason::StaleDeadlinePassed,
        () = tokio::time::sleep(interval) => WakeReason::PollOrInvalidated,
        () = serving_slot.invalidated_pair_reported() => WakeReason::PollOrInvalidated,
    }
}

async fn within_attestation<T>(
    tracker: &mut WalletPairAttestationTracker,
    readiness: &WalletServingReadiness,
    cancel: &CancellationToken,
    work: impl Future<Output = T>,
) -> Option<T> {
    let Some(deadline) = tracker.deadline else {
        return cancel.run_until_cancelled(work).await;
    };
    tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        () = tokio::time::sleep_until(deadline) => {
            let active_pair = readiness
                .canonical_admission()
                .admission_state()
                .current_height;
            tracker.expire_attestation_at_height(readiness, active_pair);
            None
        }
        outcome = work => Some(outcome),
    }
}

/// Tracks attestation deadlines and computes readiness for a converged
/// `PostgreSQL` wallet pair.
struct WalletPairAttestationTracker {
    policy: PostgresWalletFollowPolicy,
    deadline: Option<Instant>,
    observed_lag_chain_epochs: u64,
}

impl WalletPairAttestationTracker {
    const fn new(policy: PostgresWalletFollowPolicy) -> Self {
        Self {
            policy,
            deadline: None,
            observed_lag_chain_epochs: 0,
        }
    }

    fn withdraw_with_refusal(
        &mut self,
        readiness: &WalletServingReadiness,
        admission: ReadinessState,
    ) {
        self.deadline = None;
        readiness.canonical_admission().publish_admission(admission);
    }

    fn expire_attestation(
        &mut self,
        readiness: &WalletServingReadiness,
        active_pair: &WalletServingReadPair,
    ) {
        let visible_height = Some(active_pair.chain_epoch().visible_tip_height.value());
        self.expire_attestation_at_height(readiness, visible_height);
    }

    fn expire_attestation_at_height(
        &mut self,
        readiness: &WalletServingReadiness,
        visible_height: Option<u32>,
    ) {
        self.deadline = None;
        let cause = if self.observed_lag_chain_epochs > 0 {
            ReadinessCause::ReplicaLagging {
                lag_chain_epochs: self.observed_lag_chain_epochs,
            }
        } else {
            ReadinessCause::WriterStatusUnavailable
        };
        readiness
            .canonical_admission()
            .publish_admission(ReadinessState {
                current_height: visible_height,
                ..ReadinessState::not_ready(cause)
            });
    }

    fn publish_transient_failure(
        &mut self,
        readiness: &WalletServingReadiness,
        active_pair: &WalletServingReadPair,
    ) {
        let visible_height = Some(active_pair.chain_epoch().visible_tip_height.value());
        let state = if let Some(staleness) = self.staleness_elapsed(Instant::now()) {
            ReadinessState::serving_pair_stale(
                self.observed_lag_chain_epochs,
                staleness.as_secs(),
                visible_height,
            )
        } else {
            self.deadline = None;
            let cause = if self.observed_lag_chain_epochs > 0 {
                ReadinessCause::ReplicaLagging {
                    lag_chain_epochs: self.observed_lag_chain_epochs,
                }
            } else {
                ReadinessCause::StorageUnavailable
            };
            ReadinessState {
                current_height: visible_height,
                ..ReadinessState::not_ready(cause)
            }
        };
        readiness.canonical_admission().publish_admission(state);
    }

    fn staleness_elapsed(&self, now: Instant) -> Option<Duration> {
        let deadline = self.deadline?;
        if now >= deadline {
            return None;
        }
        let remaining = deadline.saturating_duration_since(now);
        Some(self.policy.staleness_ceiling.saturating_sub(remaining))
    }

    /// Evaluates the served pair against canonical and wallet heads and
    /// publishes admission + upgrade park. Returns `false` if canonical head
    /// has a same-epoch conflict with the served pair.
    fn evaluate_and_publish(
        &mut self,
        snapshot: &EvaluationSnapshot<'_>,
        readiness: &WalletServingReadiness,
    ) -> bool {
        self.evaluate_inputs(snapshot, readiness, Instant::now())
    }

    fn evaluate_inputs(
        &mut self,
        snapshot: &EvaluationSnapshot<'_>,
        readiness: &WalletServingReadiness,
        now: Instant,
    ) -> bool {
        let visible_height = Some(snapshot.served_epoch.visible_tip_height.value());
        let upgrade_park = snapshot
            .head_fence
            .upgrade_not_decodable
            .map(PostgresWriterUpgradePark::readiness_detail);

        if let Some(refusal) = hard_writer_refusal(snapshot.head_fence, visible_height) {
            self.deadline = None;
            readiness
                .canonical_admission()
                .publish_admission_and_writer_upgrade_park(refusal, upgrade_park);
            return true;
        }
        if snapshot.canonical_head_epoch.id == snapshot.served_epoch.id
            && snapshot.canonical_head_epoch != snapshot.served_epoch
        {
            self.deadline = None;
            readiness
                .canonical_admission()
                .publish_admission_and_writer_upgrade_park(
                    ReadinessState::not_ready(ReadinessCause::SchemaMismatch),
                    upgrade_park,
                );
            return false;
        }

        let lag = snapshot.lag_chain_epochs();
        self.observed_lag_chain_epochs = lag;

        let admission = if snapshot.heads_converged() && snapshot.head_fence.lease_active {
            self.deadline = now.checked_add(self.policy.staleness_ceiling);
            ReadinessState::ready(visible_height)
        } else {
            self.non_converged_admission(snapshot, now)
        };

        readiness
            .canonical_admission()
            .publish_admission_and_writer_upgrade_park(admission, upgrade_park);
        true
    }

    fn non_converged_admission(
        &mut self,
        snapshot: &EvaluationSnapshot<'_>,
        now: Instant,
    ) -> ReadinessState {
        let heads_converged = snapshot.heads_converged();
        let lag = snapshot.lag_chain_epochs();
        let visible_height = Some(snapshot.served_epoch.visible_tip_height.value());
        // Attestation is NEVER renewed when heads diverge or the writer lease
        // is inactive. On initial open with an expired lease on converged
        // heads, seed remaining allowance from the writer lease expiry.
        if !snapshot.head_fence.lease_active {
            let expired_for = Duration::from_millis(
                snapshot
                    .head_fence
                    .lease_expires_in_ms
                    .min(0)
                    .unsigned_abs(),
            );
            if snapshot.head_fence.owner_id.is_none()
                || expired_for >= self.policy.staleness_ceiling
            {
                self.deadline = None;
            } else if heads_converged && self.deadline.is_none() {
                let remaining = self.policy.staleness_ceiling.saturating_sub(expired_for);
                self.deadline = now.checked_add(remaining);
            }
        }

        if let Some(staleness) = self.staleness_elapsed(now) {
            if lag <= self.policy.replica_lag_threshold_chain_epochs
                && snapshot.head_fence.lease_active
                && !snapshot.pair_invalidated
            {
                ReadinessState::ready_with_target(
                    visible_height,
                    Some(snapshot.canonical_head_epoch.visible_tip_height.value()),
                )
            } else {
                ReadinessState::serving_pair_stale(lag, staleness.as_secs(), visible_height)
            }
        } else {
            self.deadline = None;
            let cause = if lag > 0 || !heads_converged {
                ReadinessCause::ReplicaLagging {
                    lag_chain_epochs: lag,
                }
            } else {
                ReadinessCause::WriterStatusUnavailable
            };
            ReadinessState {
                current_height: visible_height,
                ..ReadinessState::not_ready(cause)
            }
        }
    }
}

struct EvaluationSnapshot<'a> {
    served_epoch: ChainEpoch,
    served_source: WalletCanonicalSourceIdentity,
    served_schedule: Option<&'a CanonicalActivationSchedule>,
    pair_invalidated: bool,
    canonical_head_epoch: ChainEpoch,
    canonical_schedule: Option<&'a CanonicalActivationSchedule>,
    head_fence: &'a PostgresWriterFenceStatus,
    wallet_source: WalletCanonicalSourceIdentity,
}

impl<'a> EvaluationSnapshot<'a> {
    fn from_pair(
        served_pair: &'a WalletServingReadPair,
        (canonical_head, head_fence): (
            &'a PostgresCanonicalSnapshot,
            &'a PostgresWriterFenceStatus,
        ),
        wallet_source: WalletCanonicalSourceIdentity,
    ) -> Self {
        Self {
            served_epoch: served_pair.chain_epoch(),
            served_source: served_pair.wallet_source(),
            served_schedule: served_pair.canonical().network_upgrade_schedule(),
            pair_invalidated: served_pair.has_missing_table_file(),
            canonical_head_epoch: canonical_head.chain_epoch(),
            canonical_schedule: canonical_head.network_upgrade_schedule(),
            head_fence,
            wallet_source,
        }
    }

    fn lag_chain_epochs(&self) -> u64 {
        self.canonical_head_epoch
            .id
            .value()
            .abs_diff(self.served_epoch.id.value())
    }

    fn heads_converged(&self) -> bool {
        self.canonical_head_epoch == self.served_epoch
            && self.wallet_source == self.served_source
            && self.canonical_schedule == self.served_schedule
            && !self.pair_invalidated
    }
}

fn hard_writer_refusal(
    head_fence: &PostgresWriterFenceStatus,
    visible_height: Option<u32>,
) -> Option<ReadinessState> {
    if let Some(damage) = head_fence.canonical_store_damaged {
        return Some(ReadinessState {
            current_height: visible_height,
            ..ReadinessState::not_ready(ReadinessCause::canonical_store_damaged(
                damage.height(),
                damage.pool,
            ))
        });
    }
    if let Some(regression) = head_fence.upstream_tip_regressed {
        return Some(ReadinessState::upstream_tip_regressed(
            regression.readiness_detail(),
            visible_height,
        ));
    }
    if head_fence
        .upgrade_not_decodable
        .is_some_and(|park| park.tip_unconfirmed)
    {
        return Some(ReadinessState {
            current_height: visible_height,
            ..ReadinessState::not_ready(ReadinessCause::CanonicalTipUnconfirmed)
        });
    }
    None
}

#[cfg(test)]
mod tests;
