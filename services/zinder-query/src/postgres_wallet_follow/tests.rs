//! Unit tests for the `PostgreSQL` wallet-pair convergence and staleness
//! state machine.

use std::time::Duration;

use tokio::time::Instant;
use zinder_canonical_facts::{
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
};
use zinder_core::{
    BlockHash, BlockHeight, BlockId, ChainEpoch, ChainEpochId, ChainTipMetadata, Network,
    UnixTimestampMillis,
};
use zinder_postgres::PostgresWriterFenceStatus;
use zinder_runtime::{Readiness, ReadinessCause, ReadinessInput};
use zinder_store::CanonicalEventFence;
use zinder_wallet_projection::{WalletCanonicalSourceIdentity, WalletProjectionSourcePosition};

use super::{
    EvaluationSnapshot, PAIR_REJECTION_ESCALATION_THRESHOLD, PairBuildError, PairFailureClass,
    PairRejection, PairRejectionTracker, PostgresWalletFollowError, PostgresWalletFollowPolicy,
    WalletPairAttestationTracker, classify_admission,
};
use crate::{QueryError, WalletServingAdmissionError, WalletServingReadiness};

fn epoch(id: u64, height: u32) -> ChainEpoch {
    ChainEpoch {
        id: ChainEpochId::new(id),
        network: Network::ZcashRegtest,
        visible_tip_height: BlockHeight::new(height),
        visible_tip_hash: BlockHash::from_bytes([u8::try_from(id).unwrap_or(1); 32]),
        settled_tip_height: BlockHeight::new(0),
        settled_tip_hash: BlockHash::from_bytes([0; 32]),
        artifact_schema_version: zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION,
        tip_metadata: ChainTipMetadata::empty(),
        created_at: UnixTimestampMillis::new(0),
    }
}

fn source_identity(ep: ChainEpoch) -> WalletCanonicalSourceIdentity {
    WalletCanonicalSourceIdentity::new(
        WalletProjectionSourcePosition::new(
            ep.id,
            BlockId::new(ep.visible_tip_height, ep.visible_tip_hash),
            ep.id.value(),
        ),
        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::V1,
            u64::from(ep.visible_tip_height.value()),
            [0x11; 32],
        ),
        BlockId::new(ep.settled_tip_height, ep.settled_tip_hash),
    )
}

fn active_fence(ep: ChainEpoch) -> PostgresWriterFenceStatus {
    let fence = CanonicalEventFence::new(
        zinder_postgres::CANONICAL_SCHEMA_FORMAT_VERSION_U16,
        ep.id,
        ep.id.value(),
        BlockId::new(ep.visible_tip_height, ep.visible_tip_hash),
        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::V1,
            u64::from(ep.visible_tip_height.value()),
            [0x11; 32],
        ),
    );
    PostgresWriterFenceStatus {
        epoch: ep,
        fence,
        owner_id: Some("writer".to_owned()),
        lease_term: Some(1),
        lease_active: true,
        lease_expires_in_ms: 30_000,
        metadata_updated_age_ms: 0,
        activation_schedule: None,
        canonical_store_damaged: None,
        upgrade_not_decodable: None,
        reorg_window_exceeded: None,
        upstream_tip_regressed: None,
    }
}

fn postgres_readiness() -> WalletServingReadiness {
    let readiness = WalletServingReadiness::for_postgres(Readiness::default());
    readiness
        .canonical_admission()
        .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
    readiness
}

#[test]
fn postgres_readiness_has_no_ingest_control_input() {
    let readiness = postgres_readiness();
    readiness
        .canonical_admission()
        .publish_admission(zinder_runtime::ReadinessState::ready(Some(10)));
    let report = readiness.runtime_readiness().report();
    assert!(report.is_ready);
    assert_eq!(report.cause, ReadinessCause::Ready);
    assert_eq!(report.degraded.len(), 0);
}

#[tokio::test(start_paused = true)]
async fn attestation_renews_only_on_converged_heads_and_expires_at_ceiling() {
    let readiness = postgres_readiness();
    let policy = PostgresWalletFollowPolicy {
        catchup_interval: Duration::from_millis(100),
        replica_lag_threshold_chain_epochs: 2,
        staleness_ceiling: Duration::from_secs(10),
    };
    let mut tracker = WalletPairAttestationTracker::new(policy);

    let e1 = epoch(1, 10);
    let src1 = source_identity(e1);
    let fence1 = active_fence(e1);

    // Converged heads at t=0 renew attestation and admit 200 Ready.
    let converged = converged_snapshot(e1, src1, &fence1);
    assert!(tracker.evaluate_inputs(&converged, &readiness, Instant::now()));
    assert_eq!(
        readiness.runtime_readiness().report().cause,
        ReadinessCause::Ready
    );

    // Advance clock by 4s, canonical moves 1 epoch ahead (<= threshold 2):
    // attestation is NOT renewed, readiness stays 200 Ready without flipping.
    tokio::time::advance(Duration::from_secs(4)).await;
    let e2 = epoch(2, 11);
    let fence2 = active_fence(e2);
    let within_threshold = lag_snapshot(e1, src1, e2, &fence2);
    assert!(tracker.evaluate_inputs(&within_threshold, &readiness, Instant::now()));
    let report = readiness.runtime_readiness().report();
    assert!(report.is_ready);
    assert_eq!(report.cause, ReadinessCause::Ready);
    assert_eq!(report.target_height, Some(11));

    // Advance clock by 3s (total 7s < 10s), canonical moves 3 epochs ahead (> threshold 2):
    // stays 200 with cause ServingPairStale, attestation still NOT renewed.
    tokio::time::advance(Duration::from_secs(3)).await;
    let e4 = epoch(4, 13);
    let fence4 = active_fence(e4);
    let above_threshold = lag_snapshot(e1, src1, e4, &fence4);
    assert!(tracker.evaluate_inputs(&above_threshold, &readiness, Instant::now()));
    let report = readiness.runtime_readiness().report();
    assert!(report.is_ready);
    assert_eq!(
        report.cause,
        ReadinessCause::ServingPairStale {
            lag_chain_epochs: 3,
            staleness_seconds: 7,
        }
    );

    // Advance clock by 3s more (total 10s == staleness_ceiling): 503 ReplicaLagging!
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(tracker.evaluate_inputs(&above_threshold, &readiness, Instant::now()));
    let report = readiness.runtime_readiness().report();
    assert!(!report.is_ready);
    assert_eq!(
        report.cause,
        ReadinessCause::ReplicaLagging {
            lag_chain_epochs: 3,
        }
    );

    // Once wallet catches up and new pair at e4 is published, readiness recovers to 200 Ready.
    let src4 = source_identity(e4);
    let reconverged = converged_snapshot(e4, src4, &fence4);
    assert!(tracker.evaluate_inputs(&reconverged, &readiness, Instant::now()));
    assert_eq!(
        readiness.runtime_readiness().report().cause,
        ReadinessCause::Ready
    );
}

fn converged_snapshot(
    head: zinder_core::ChainEpoch,
    source: WalletCanonicalSourceIdentity,
    fence: &PostgresWriterFenceStatus,
) -> EvaluationSnapshot<'_> {
    EvaluationSnapshot {
        served_epoch: head,
        served_source: source,
        served_schedule: None,
        pair_invalidated: false,
        canonical_head_epoch: head,
        canonical_schedule: None,
        head_fence: fence,
        wallet_source: source,
    }
}

fn lag_snapshot(
    served_epoch: zinder_core::ChainEpoch,
    served_source: WalletCanonicalSourceIdentity,
    canonical_head_epoch: zinder_core::ChainEpoch,
    head_fence: &PostgresWriterFenceStatus,
) -> EvaluationSnapshot<'_> {
    EvaluationSnapshot {
        served_epoch,
        served_source,
        served_schedule: None,
        pair_invalidated: false,
        canonical_head_epoch,
        canonical_schedule: None,
        head_fence,
        wallet_source: served_source,
    }
}

#[tokio::test(start_paused = true)]
async fn lag_within_threshold_still_reports_503_past_staleness_ceiling() {
    let readiness = postgres_readiness();
    let policy = PostgresWalletFollowPolicy {
        catchup_interval: Duration::from_millis(100),
        replica_lag_threshold_chain_epochs: 4,
        staleness_ceiling: Duration::from_secs(5),
    };
    let mut tracker = WalletPairAttestationTracker::new(policy);

    let e1 = epoch(1, 10);
    let src1 = source_identity(e1);
    let fence1 = active_fence(e1);
    let converged = EvaluationSnapshot {
        served_epoch: e1,
        served_source: src1,
        served_schedule: None,
        pair_invalidated: false,
        canonical_head_epoch: e1,
        canonical_schedule: None,
        head_fence: &fence1,
        wallet_source: src1,
    };
    assert!(tracker.evaluate_inputs(&converged, &readiness, Instant::now()));

    let e2 = epoch(2, 11);
    let fence2 = active_fence(e2);
    let lag_one = EvaluationSnapshot {
        served_epoch: e1,
        served_source: src1,
        served_schedule: None,
        pair_invalidated: false,
        canonical_head_epoch: e2,
        canonical_schedule: None,
        head_fence: &fence2,
        wallet_source: src1,
    };

    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(tracker.evaluate_inputs(&lag_one, &readiness, Instant::now()));
    assert!(readiness.runtime_readiness().report().is_ready);

    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(tracker.evaluate_inputs(&lag_one, &readiness, Instant::now()));
    let report = readiness.runtime_readiness().report();
    assert!(!report.is_ready);
    assert_eq!(
        report.cause,
        ReadinessCause::ReplicaLagging {
            lag_chain_epochs: 1,
        }
    );
}

#[test]
fn same_epoch_conflict_rejects_and_refuses_traffic() {
    let readiness = postgres_readiness();
    let policy = PostgresWalletFollowPolicy {
        catchup_interval: Duration::from_millis(100),
        replica_lag_threshold_chain_epochs: 4,
        staleness_ceiling: Duration::from_secs(30),
    };
    let mut tracker = WalletPairAttestationTracker::new(policy);

    let e1 = epoch(1, 10);
    let src1 = source_identity(e1);
    let mut conflicting = e1;
    conflicting.visible_tip_hash = BlockHash::from_bytes([0xee; 32]);
    let fence = active_fence(conflicting);
    let snapshot = EvaluationSnapshot {
        served_epoch: e1,
        served_source: src1,
        served_schedule: None,
        pair_invalidated: false,
        canonical_head_epoch: conflicting,
        canonical_schedule: None,
        head_fence: &fence,
        wallet_source: src1,
    };
    assert!(!tracker.evaluate_inputs(&snapshot, &readiness, Instant::now()));
    let report = readiness.runtime_readiness().report();
    assert!(!report.is_ready);
    assert_eq!(report.cause, ReadinessCause::SchemaMismatch);
}

fn source_mismatch() -> WalletServingAdmissionError {
    WalletServingAdmissionError::WalletSourceMismatch {
        canonical: Box::new(source_identity(epoch(3, 30))),
        wallet: Box::new(source_identity(epoch(4, 40))),
    }
}

#[test]
fn admission_failures_classify_by_whether_a_later_poll_can_clear_them() {
    let cases = [
        (
            WalletServingAdmissionError::NetworkMismatch {
                canonical: Network::ZcashRegtest,
                wallet: Network::ZcashTestnet,
            },
            PairFailureClass::Fatal,
        ),
        (
            WalletServingAdmissionError::CanonicalFenceMismatch,
            PairFailureClass::Fatal,
        ),
        (source_mismatch(), PairFailureClass::Escalating),
        (
            WalletServingAdmissionError::NetworkUpgradeScheduleNotAdmitted,
            PairFailureClass::Escalating,
        ),
    ];
    for (cause, expected) in cases {
        assert_eq!(classify_admission(&cause), expected, "{cause:?}");
        assert_eq!(PairBuildError::Admission(cause).class(), expected);
    }
    assert_eq!(
        PairBuildError::WalletReader(QueryError::BlockNotInBestChain).class(),
        PairFailureClass::Retryable
    );
}

#[test]
fn a_rejected_wallet_source_escalates_after_the_threshold() {
    let mut tracker = PairRejectionTracker::default();
    let source = source_identity(epoch(4, 40));
    for consecutive_failures in 1..PAIR_REJECTION_ESCALATION_THRESHOLD {
        assert_eq!(
            tracker.judge(source, PairFailureClass::Escalating),
            PairRejection::Retry {
                consecutive_failures
            }
        );
    }
    assert_eq!(
        tracker.judge(source, PairFailureClass::Escalating),
        PairRejection::Refuse {
            consecutive_failures: PAIR_REJECTION_ESCALATION_THRESHOLD
        }
    );
}

#[test]
fn a_fatal_rejection_refuses_on_first_sight() {
    let mut tracker = PairRejectionTracker::default();
    assert_eq!(
        tracker.judge(source_identity(epoch(4, 40)), PairFailureClass::Fatal),
        PairRejection::Refuse {
            consecutive_failures: 1
        }
    );
}

#[test]
fn a_new_wallet_source_restarts_the_escalation_count() {
    let mut tracker = PairRejectionTracker::default();
    let first = source_identity(epoch(4, 40));
    let second = source_identity(epoch(5, 50));
    for _ in 1..PAIR_REJECTION_ESCALATION_THRESHOLD {
        tracker.judge(first, PairFailureClass::Escalating);
    }
    assert_eq!(
        tracker.judge(second, PairFailureClass::Escalating),
        PairRejection::Retry {
            consecutive_failures: 1
        }
    );
    assert_eq!(
        tracker.judge(first, PairFailureClass::Escalating),
        PairRejection::Retry {
            consecutive_failures: 1
        },
        "an alternating source never accumulates toward escalation"
    );
}

#[test]
fn retryable_failures_and_clearing_do_not_count_toward_escalation() {
    let mut tracker = PairRejectionTracker::default();
    let source = source_identity(epoch(4, 40));
    for _ in 1..PAIR_REJECTION_ESCALATION_THRESHOLD {
        tracker.judge(source, PairFailureClass::Escalating);
    }
    assert_eq!(
        tracker.judge(source, PairFailureClass::Retryable),
        PairRejection::Retry {
            consecutive_failures: PAIR_REJECTION_ESCALATION_THRESHOLD - 1
        },
        "a retryable failure neither counts nor resets the escalation count"
    );
    tracker.clear();
    assert_eq!(
        tracker.judge(source, PairFailureClass::Escalating),
        PairRejection::Retry {
            consecutive_failures: 1
        }
    );
}

#[test]
fn a_refused_source_mismatch_names_both_identities_and_the_failure_count() {
    let error = PairBuildError::Admission(source_mismatch()).refusal(3);
    assert!(
        matches!(
            &error,
            PostgresWalletFollowError::PairInadmissible {
                cause: WalletServingAdmissionError::WalletSourceMismatch { .. },
                consecutive_failures: 3,
            }
        ),
        "expected a refused source mismatch, got {error:?}"
    );
    let message = error.to_string();
    assert!(message.contains("3 consecutive refusals"), "{message}");
    assert!(message.contains("canonical source"), "{message}");
    assert!(message.contains("wallet source"), "{message}");
}

#[test]
fn a_refused_fence_mismatch_carries_no_source_detail() {
    let message = PairBuildError::Admission(WalletServingAdmissionError::CanonicalFenceMismatch)
        .refusal(1)
        .to_string();
    assert!(!message.contains("canonical source"), "{message}");
}

#[test]
fn hard_writer_refusal_reports_upstream_tip_regression() {
    let regression = zinder_postgres::PostgresWriterTipRegression {
        local_tip_height: BlockHeight::new(255),
        observed_tip_height: BlockHeight::new(252),
    };
    let mut fence = active_fence(epoch(20, 255));
    fence.upstream_tip_regressed = Some(regression);
    let refused = super::hard_writer_refusal(&fence, Some(255));
    assert_eq!(
        refused
            .as_ref()
            .map(|state| (&state.cause, state.target_height)),
        Some((
            &ReadinessCause::upstream_tip_regressed(regression.readiness_detail()),
            Some(252)
        ))
    );
}
