//! The in-process writer attestation over a real canonical follower.

use std::{sync::Arc, time::Duration};

use tokio_util::sync::CancellationToken;
use zinder_core::{ChainFreshnessState, Network};
use zinder_ingest::{
    CanonicalFollowConfig, CanonicalFollower, CanonicalIngestControlGrpcAdapter,
    DEFAULT_MAX_REPLACEMENT_BYTES, LiveMempoolOwner, canonical_control_channel,
    follow_canonical_tip_with_control,
};
use zinder_query::{InProcessWriterBackend as _, NetworkUpgradeScheduleIdentity};
use zinder_runtime::{ComposedReadiness, Readiness, ReadinessCause, ReadinessState};
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, MockNodeFault, MockNodeSource,
    sample_regtest_upgrade_activations,
};

use super::LiveInProcessMempool;

const NETWORK: Network = Network::ZcashRegtest;
const WAIT: Duration = Duration::from_secs(20);

async fn wait_for_admission(
    readiness: &ComposedReadiness,
    is_expected: impl Fn(&ReadinessCause) -> bool + Send + Sync,
) -> Result<(), tokio::time::error::Elapsed> {
    tokio::time::timeout(WAIT, async {
        while !is_expected(&readiness.admission_state().cause) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
}

/// The attestation follows the writer from its node's tip, through a node
/// outage, to a park whose follower has stopped answering.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writer_attestation_reports_the_writers_live_freshness()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let chain = ChainFixture::new(NETWORK)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(2);
    let mut writer =
        CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)?;
    let store = writer.take_canonical_primary()?;
    let visible_tip = store.event_fence().visible_tip();
    let node = MockNodeSource::from_chain_fixture(&chain);
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (control, commands) = canonical_control_channel();
    let owner = LiveMempoolOwner::new();
    let backend = LiveInProcessMempool::new(
        owner.clone(),
        control.clone(),
        CanonicalIngestControlGrpcAdapter::new(
            NETWORK,
            control.clone(),
            owner,
            Arc::new(node.clone()),
            readiness.clone(),
        ),
    );
    let follower = tokio::spawn({
        let (node, readiness, cancel) = (node.clone(), readiness.clone(), cancel.clone());
        async move {
            let follower =
                CanonicalFollower::new(&node, activations, follow_config(), &readiness, &cancel);
            follow_canonical_tip_with_control(store, follower, commands)
                .await
                .map(drop)
        }
    });

    wait_for_admission(&readiness, |cause| *cause == ReadinessCause::Ready).await?;
    let status = control.writer_status().await?;
    assert!(!status.tip_unconfirmed);
    let current = backend.writer_attestation().await;
    assert_eq!(current.freshness.state, ChainFreshnessState::Current);
    assert_eq!(current.freshness.confirmed_block, Some(visible_tip));
    assert!(current.freshness.age.is_some_and(|age| age < WAIT));
    let schedule = status
        .network_upgrade_schedule
        .ok_or("the writer admitted no network-upgrade schedule")?;
    assert_eq!(
        current.network_upgrade_schedule,
        NetworkUpgradeScheduleIdentity::from_writer_status(
            Some(schedule.revision),
            &schedule.fingerprint
        )
    );

    node.set_fault(Some(MockNodeFault::unavailable("node stopped")));
    wait_for_admission(&readiness, |cause| {
        matches!(cause, ReadinessCause::NodeUnavailable(_))
    })
    .await?;
    let disconnected = backend.writer_attestation().await;
    assert_eq!(
        disconnected.freshness.state,
        ChainFreshnessState::Disconnected
    );

    cancel.cancel();
    let _ = tokio::time::timeout(WAIT, follower).await??;
    readiness.park_admission(ReadinessState::not_ready(
        ReadinessCause::ReorgWindowExceeded {
            depth: 120,
            configured: 100,
            covered: None,
        },
    ));
    assert!(control.writer_status().await.is_err());
    let parked = backend.writer_attestation().await;
    assert_eq!(parked.freshness.state, ChainFreshnessState::Parked);
    Ok(())
}

fn follow_config() -> CanonicalFollowConfig {
    CanonicalFollowConfig {
        request_timeout: Duration::from_secs(5),
        poll_interval: Duration::from_millis(10),
        lag_threshold_blocks: 0,
        target_height: None,
        event_retention_window: None,
        event_retention_check_interval: Duration::from_mins(1),
        mempool_ready_gate: None,
        max_replacement_bytes: DEFAULT_MAX_REPLACEMENT_BYTES,
        node_failover: None,
        retained_history_check_interval: None,
        source_tip_wake: None,
    }
}
