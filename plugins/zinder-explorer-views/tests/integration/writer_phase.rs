//! View work follows the canonical writer's reported phase.
//!
//! The observer stamps the phase `IngestControl.WriterStatus` reports and
//! clears it whenever the writer cannot answer, so view work pauses during
//! canonical catch-up and while the writer is unreachable.

use std::{error::Error, time::Duration};

use tokio_util::sync::CancellationToken;
use zinder_core::Network;
use zinder_explorer_views::{ViewBackfillGate, spawn_writer_phase_observer};
use zinder_proto::v1::ingest::WriterPhase;
use zinder_runtime::{ComposedReadiness, IngestPhase, Readiness};
use zinder_testkit::IngestControlFixture;

/// Longer than one poll plus the observer's bounded `WriterStatus` call.
const OBSERVATION_DEADLINE: Duration = Duration::from_secs(20);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn view_work_follows_the_writer_phase_and_pauses_while_the_writer_cannot_answer()
-> Result<(), Box<dyn Error>> {
    let fixture = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let gate = ViewBackfillGate::new(readiness.clone());
    gate.set_materialized_views_caught_up(true);
    let cancel = CancellationToken::new();
    let observer = spawn_writer_phase_observer(
        fixture.endpoint().to_owned(),
        None,
        readiness.clone(),
        cancel.clone(),
    );

    wait_for_phase(&readiness, Some(IngestPhase::FollowingTip)).await?;
    assert!(
        gate.is_open(),
        "view work runs while the writer follows the tip"
    );

    fixture.set_writer_phase(WriterPhase::BulkCatchup);
    wait_for_phase(&readiness, Some(IngestPhase::BulkCatchup)).await?;
    assert!(
        !gate.is_open(),
        "view work pauses during canonical catch-up"
    );

    fixture.set_writer_phase(WriterPhase::FollowingTip);
    wait_for_phase(&readiness, Some(IngestPhase::FollowingTip)).await?;
    fixture.set_health_available(false);
    wait_for_phase(&readiness, None).await?;
    assert!(!gate.is_open(), "an unreachable writer pauses view work");

    fixture.set_health_available(true);
    wait_for_phase(&readiness, Some(IngestPhase::FollowingTip)).await?;
    fixture.set_health_stalled(true);
    wait_for_phase(&readiness, None).await?;
    assert!(!gate.is_open(), "a stalled writer pauses view work");

    fixture.set_health_stalled(false);
    wait_for_phase(&readiness, Some(IngestPhase::FollowingTip)).await?;
    assert!(
        gate.is_open(),
        "view work resumes once the writer answers again"
    );

    cancel.cancel();
    observer.await?;
    fixture.shutdown().await?;
    Ok(())
}

async fn wait_for_phase(
    readiness: &ComposedReadiness,
    expected: Option<IngestPhase>,
) -> Result<(), Box<dyn Error>> {
    tokio::time::timeout(OBSERVATION_DEADLINE, async {
        while readiness.runtime_readiness().phase() != expected {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| format!("the observed writer phase did not become {expected:?}").into())
}
