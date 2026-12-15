//! Readiness and refresh tests for following a `PostgreSQL` canonical store.

use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestVersion, ChainEpoch, ChainEpochId, ChainTipMetadata, Network,
    UnixTimestampMillis,
};
use zinder_postgres::PostgresWriterFenceStatus;
use zinder_runtime::{Readiness, ReadinessCause, ReadinessInput, ReadinessState};
use zinder_store::CanonicalEventFence;

use super::{
    EpochFloor, RefreshTaskParams, publish_pg_readiness, publish_postgres_storage_readiness,
    publish_storage,
};
use crate::WalletServingReadiness;

fn epoch(id: u64, height: u32) -> ChainEpoch {
    ChainEpoch {
        id: ChainEpochId::new(id),
        network: Network::ZcashRegtest,
        visible_tip_height: BlockHeight::new(height),
        visible_tip_hash: BlockHash::from_bytes([1; 32]),
        settled_tip_height: BlockHeight::new(0),
        settled_tip_hash: BlockHash::from_bytes([0; 32]),
        artifact_schema_version: zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION,
        tip_metadata: ChainTipMetadata::empty(),
        created_at: UnixTimestampMillis::new(0),
    }
}

/// Readiness with the node probe's first observation already reported, for
/// tests of the storage admission alone.
fn node_observed_readiness() -> WalletServingReadiness {
    let readiness = WalletServingReadiness::new(Readiness::default());
    readiness
        .canonical_admission()
        .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
    readiness
}

#[tokio::test(start_paused = true)]
async fn postgres_catchup_sleep_and_stalled_refresh_degrade_at_attestation_deadline() {
    let readiness = node_observed_readiness();
    let published = epoch(20, 100);
    for (refresh_delay, storage, expected_cause) in [
        (
            Duration::ZERO,
            ReadinessState::serving_pair_stale(0, 2, Some(100)),
            ReadinessCause::Ready,
        ),
        (
            Duration::from_secs(60),
            ReadinessState::ready(Some(100)),
            ReadinessCause::Ready,
        ),
        (
            Duration::ZERO,
            ReadinessState::replica_lagging(2, Some(100)),
            ReadinessCause::ReplicaLagging {
                lag_chain_epochs: 2,
            },
        ),
    ] {
        let canonical = readiness.canonical_admission();
        canonical.publish_input(ReadinessInput::IngestControl, ReadinessCause::Ready);
        publish_storage(&readiness, storage);
        let started = Instant::now();
        let mut params = RefreshTaskParams {
            epoch_floor: EpochFloor(published),
            served_schedule: None,
            last_active_lease_at: Some(started),
            catchup_interval: Duration::from_secs(60),
            staleness_ceiling: Duration::from_secs(10),
            requires_mempool_heartbeat: false,
            cancel: CancellationToken::new(),
        };
        let refreshed = params
            .within_attestation(&readiness, async {
                tokio::time::sleep(refresh_delay).await;
                std::future::pending::<()>().await;
            })
            .await;
        assert_eq!(refreshed, None);
        assert_eq!(started.elapsed(), Duration::from_secs(10));
        assert!(params.last_active_lease_at.is_none());
        assert_eq!(params.epoch_floor.0, published);

        let report = readiness.runtime_readiness().report();
        assert_eq!(report.is_ready, expected_cause.permits_traffic());
        assert_eq!(report.cause, expected_cause);
        assert_eq!(report.current_height, Some(100));
        assert!(report.degraded.iter().any(|dependency| {
            dependency.input == ReadinessInput::IngestControl
                && dependency.cause == ReadinessCause::WriterStatusUnavailable
        }));
    }
}

#[test]
fn epoch_floor_rejects_lag_and_same_epoch_conflicts_but_admits_reorgs() {
    let published = epoch(20, 100);
    let mut floor = EpochFloor(published);
    assert!(matches!(floor.advance(published), Ok(false)));
    assert!(matches!(
        floor.advance(epoch(18, 98)),
        Err(ReadinessState {
            cause: ReadinessCause::ReplicaLagging {
                lag_chain_epochs: 2
            },
            current_height: Some(100),
            ..
        })
    ));
    let conflict = ChainEpoch {
        visible_tip_hash: BlockHash::from_bytes([2; 32]),
        ..published
    };
    assert!(matches!(
        floor.advance(conflict),
        Err(ReadinessState {
            cause: ReadinessCause::SchemaMismatch,
            ..
        })
    ));
    let settled_conflict = ChainEpoch {
        settled_tip_hash: BlockHash::from_bytes([3; 32]),
        ..published
    };
    assert!(matches!(
        floor.advance(settled_conflict),
        Err(ReadinessState {
            cause: ReadinessCause::SchemaMismatch,
            ..
        })
    ));
    assert_eq!(floor.0, published);

    let reorg = epoch(21, 99);
    assert!(matches!(floor.advance(reorg), Ok(true)));
    assert!(floor.advance(published).is_err());
    assert_eq!(floor.0, reorg);
}

#[tokio::test]
async fn writer_unavailable_past_ceiling_degrades_without_withdrawing_storage() {
    let readiness = WalletServingReadiness::new(Readiness::default());
    readiness
        .canonical_admission()
        .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
    let epoch = epoch(20, 100);
    let mut fence = PostgresWriterFenceStatus {
        epoch,
        fence: CanonicalEventFence::new(
            epoch.id,
            20,
            BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
            CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                100,
                [0; 32],
            ),
        ),
        owner_id: Some("writer".to_owned()),
        lease_term: Some(1),
        lease_active: false,
        lease_expires_in_ms: -299_999,
        metadata_updated_age_ms: 301_000,
        activation_schedule: None,
        canonical_store_damaged: None,
        reorg_window_exceeded: None,
        upgrade_not_decodable: None,
    };
    let ceiling = Duration::from_secs(300);

    publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
    let pre_ceiling = readiness.runtime_readiness().report();
    assert!(pre_ceiling.is_ready);
    assert!(matches!(
        pre_ceiling.cause,
        ReadinessCause::ServingPairStale { .. }
    ));
    assert_eq!(pre_ceiling.degraded, []);

    fence.lease_expires_in_ms = -300_000;
    publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(false)).await;
    let prolonged = readiness.runtime_readiness().report();
    assert!(prolonged.is_ready);
    assert_eq!(prolonged.current_height, Some(100));
    assert_eq!(prolonged.cause, ReadinessCause::Ready);
    assert_eq!(
        prolonged.degraded.as_slice(),
        &[zinder_runtime::ReadinessDependency {
            input: ReadinessInput::IngestControl,
            cause: ReadinessCause::WriterStatusUnavailable,
        }]
    );

    fence.lease_expires_in_ms = 301_000;
    publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
    let future_expiry = readiness.runtime_readiness().report();
    assert!(matches!(
        future_expiry.cause,
        ReadinessCause::ServingPairStale {
            staleness_seconds: 0,
            ..
        }
    ));
    assert_eq!(future_expiry.degraded, []);

    fence.lease_active = true;
    fence.lease_expires_in_ms = 1_000;
    publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
    assert_eq!(readiness.runtime_readiness().report().degraded, []);
}

/// A reader that serves no mempool takes the writer's liveness from its
/// lease alone, without a mempool heartbeat.
#[tokio::test]
async fn a_reader_without_a_heartbeat_probe_follows_the_writer_lease() {
    let readiness = node_observed_readiness();
    let epoch = epoch(20, 100);
    let mut fence = PostgresWriterFenceStatus {
        epoch,
        fence: CanonicalEventFence::new(
            epoch.id,
            20,
            BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
            CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                100,
                [0; 32],
            ),
        ),
        owner_id: Some("writer".to_owned()),
        lease_term: Some(1),
        lease_active: true,
        lease_expires_in_ms: 1_000,
        metadata_updated_age_ms: 0,
        activation_schedule: None,
        canonical_store_damaged: None,
        reorg_window_exceeded: None,
        upgrade_not_decodable: None,
    };
    let ceiling = Duration::from_secs(300);

    publish_postgres_storage_readiness(&readiness, &fence, ceiling, None).await;
    let leased = readiness.runtime_readiness().report();
    assert!(leased.is_ready);
    assert_eq!(leased.cause, ReadinessCause::Ready);
    assert_eq!(leased.degraded, []);

    fence.lease_active = false;
    fence.lease_expires_in_ms = -300_000;
    publish_postgres_storage_readiness(&readiness, &fence, ceiling, None).await;
    assert_eq!(
        readiness.runtime_readiness().report().degraded.as_slice(),
        &[zinder_runtime::ReadinessDependency {
            input: ReadinessInput::IngestControl,
            cause: ReadinessCause::WriterStatusUnavailable,
        }]
    );
}

/// A park the writer recorded in the store becomes the reader's cause,
/// which still admits traffic, and leaves with the row.
///
/// A park recorded with an unconfirmed tip refuses traffic instead.
#[tokio::test]
async fn a_recorded_upgrade_park_becomes_the_reader_cause_until_the_writer_clears_it() {
    let readiness = WalletServingReadiness::new(Readiness::default());
    readiness
        .canonical_admission()
        .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
    let epoch = epoch(20, 100);
    let mut fence = PostgresWriterFenceStatus {
        epoch,
        fence: CanonicalEventFence::new(
            epoch.id,
            20,
            BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
            CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                100,
                [0; 32],
            ),
        ),
        owner_id: Some("writer".to_owned()),
        lease_term: Some(1),
        lease_active: true,
        lease_expires_in_ms: 10_000,
        metadata_updated_age_ms: 0,
        activation_schedule: None,
        canonical_store_damaged: None,
        reorg_window_exceeded: None,
        upgrade_not_decodable: Some(zinder_postgres::PostgresWriterUpgradePark {
            height: zinder_core::BlockHeight::new(101),
            consensus_branch_id: zinder_core::ConsensusBranchId::new(0xFFFF_FFF0),
            transaction_version: None,
            tip_unconfirmed: false,
        }),
    };
    let ceiling = Duration::from_secs(300);

    publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
    let parked = readiness.runtime_readiness().report();
    assert!(parked.is_ready);
    assert_eq!(parked.current_height, Some(100));
    assert_eq!(
        parked.cause,
        ReadinessCause::upgrade_not_decodable(zinder_proto::v1::ops::UpgradeNotDecodableDetail {
            height: 101,
            consensus_branch_id: 0xFFFF_FFF0,
            transaction_version: None,
        })
    );

    // A writer whose node abandoned the visible tip at or above the
    // upgrade refuses every call, as a RocksDB reader would.
    if let Some(park) = fence.upgrade_not_decodable.as_mut() {
        park.tip_unconfirmed = true;
    }
    publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
    let unconfirmed = readiness.runtime_readiness().report();
    assert!(!unconfirmed.is_ready);
    assert_eq!(unconfirmed.cause, ReadinessCause::CanonicalTipUnconfirmed);
    assert_eq!(unconfirmed.current_height, Some(100));

    fence.upgrade_not_decodable = None;
    publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
    assert_eq!(
        readiness.runtime_readiness().report().cause,
        ReadinessCause::Ready
    );
}

/// Damage the writer recorded in the store refuses traffic, even while
/// the writer's lease is within its staleness allowance, and leaves when
/// the writer clears the record.
#[tokio::test]
async fn recorded_canonical_store_damage_refuses_traffic_until_the_writer_clears_it() {
    let readiness = WalletServingReadiness::new(Readiness::default());
    readiness
        .canonical_admission()
        .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
    let epoch = epoch(20, 100);
    let damage = zinder_store::CanonicalStoreDamage {
        site: zinder_store::CanonicalStoreDamageSite::Row(zinder_core::BlockHeight::new(42)),
        pool: Some(zinder_core::ShieldedProtocol::Sapling),
    };
    let mut fence = PostgresWriterFenceStatus {
        epoch,
        fence: CanonicalEventFence::new(
            epoch.id,
            20,
            BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
            CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                100,
                [0; 32],
            ),
        ),
        owner_id: Some("writer".to_owned()),
        lease_term: Some(1),
        lease_active: false,
        lease_expires_in_ms: -1_000,
        metadata_updated_age_ms: 0,
        activation_schedule: None,
        canonical_store_damaged: Some(damage),
        reorg_window_exceeded: None,
        upgrade_not_decodable: None,
    };
    let ceiling = Duration::from_secs(300);

    publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
    let damaged = readiness.runtime_readiness().report();
    assert!(!damaged.is_ready);
    assert_eq!(damaged.current_height, Some(100));
    assert_eq!(
        damaged.cause,
        ReadinessCause::canonical_store_damaged(damage.height(), damage.pool)
    );

    fence.canonical_store_damaged = None;
    fence.lease_active = true;
    fence.lease_expires_in_ms = 10_000;
    publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
    let cleared = readiness.runtime_readiness().report();
    assert!(cleared.is_ready);
    assert_eq!(cleared.cause, ReadinessCause::Ready);
}

/// A hold recorded with an unconfirmed tip refuses traffic before the
/// mempool heartbeat probe answers, so a stalled probe cannot keep the
/// previous admitting state in front of requests.
#[tokio::test(start_paused = true)]
async fn an_unconfirmed_hold_refuses_while_the_mempool_probe_is_pending() {
    let readiness = node_observed_readiness();
    let epoch = epoch(20, 100);
    let mut fence = PostgresWriterFenceStatus {
        epoch,
        fence: CanonicalEventFence::new(
            epoch.id,
            20,
            BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
            CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                100,
                [0; 32],
            ),
        ),
        owner_id: Some("writer".to_owned()),
        lease_term: Some(1),
        lease_active: true,
        lease_expires_in_ms: 10_000,
        metadata_updated_age_ms: 0,
        activation_schedule: None,
        canonical_store_damaged: None,
        reorg_window_exceeded: None,
        upgrade_not_decodable: None,
    };
    let ceiling = Duration::from_secs(300);
    publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
    assert_eq!(
        readiness.runtime_readiness().report().cause,
        ReadinessCause::Ready
    );

    let park = zinder_postgres::PostgresWriterUpgradePark {
        height: zinder_core::BlockHeight::new(101),
        consensus_branch_id: zinder_core::ConsensusBranchId::new(0xFFFF_FFF0),
        transaction_version: None,
        tip_unconfirmed: true,
    };
    fence.upgrade_not_decodable = Some(park);
    let stalled = tokio::time::timeout(
        Duration::from_secs(1),
        publish_pg_readiness(&readiness, &fence, ceiling, std::future::pending()),
    )
    .await;

    assert!(stalled.is_err(), "the heartbeat probe never answers");
    let report = readiness.runtime_readiness().report();
    assert!(!report.is_ready);
    assert_eq!(report.cause, ReadinessCause::CanonicalTipUnconfirmed);
    assert_eq!(
        readiness.canonical_admission().writer_upgrade_park(),
        Some(park.readiness_detail())
    );
}
