//! Observation of the canonical writer's phase through `IngestControl.WriterStatus`.
//!
//! View work yields to canonical catch-up ([ADR-0009] decision 6). The
//! materializer runs in its own process, so it asks the writer for its phase
//! and stamps the answer on its readiness composition, where the replay budget
//! and the backfill gate read it. An unreachable writer or an unrecognized
//! phase clears the phase, which pauses view work until the writer answers.
//!
//! [ADR-0009]: ../../../docs/adrs/0009-ingest-lifecycle-and-construction.md

use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::Request;
use zinder_proto::v1::ingest::{
    WriterPhase, WriterStatusRequest, ingest_control_client::IngestControlClient,
};
use zinder_runtime::{
    AuthenticatedChannel, BearerToken, ComposedReadiness, IngestPhase, connect_zinder_grpc,
};

/// Cadence at which the materializer asks the writer for its phase.
pub const WRITER_PHASE_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Bound on one `WriterStatus` call, so a stalled writer pauses view work
/// instead of freezing the last phase it reported.
const WRITER_STATUS_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Spawns the task that keeps `readiness`'s phase equal to the writer's.
#[must_use = "await the observer handle for symmetric shutdown"]
pub fn spawn_writer_phase_observer(
    endpoint: String,
    bearer_token: Option<BearerToken>,
    readiness: ComposedReadiness,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut channel: Option<AuthenticatedChannel> = None;
        let mut last_logged: Option<Option<IngestPhase>> = None;
        loop {
            let observed =
                observe_writer_phase(&endpoint, bearer_token.as_ref(), &mut channel).await;
            readiness.update_admission(|admission| admission.phase = observed);
            if last_logged != Some(observed) {
                log_phase_change(observed);
                last_logged = Some(observed);
            }
            tokio::select! {
                () = cancel.cancelled() => return,
                () = tokio::time::sleep(WRITER_PHASE_POLL_INTERVAL) => {}
            }
        }
    })
}

async fn observe_writer_phase(
    endpoint: &str,
    bearer_token: Option<&BearerToken>,
    channel: &mut Option<AuthenticatedChannel>,
) -> Option<IngestPhase> {
    if channel.is_none() {
        match connect_zinder_grpc(endpoint, bearer_token).await {
            Ok(connected) => *channel = Some(connected),
            Err(error) => {
                tracing::debug!(
                    target: "zinder::materializer",
                    event = "writer_phase_connect_failed",
                    error = %error,
                    "canonical writer control endpoint is unreachable; view work stays paused"
                );
                return None;
            }
        }
    }
    let connected = channel.clone()?;
    let mut request = Request::new(WriterStatusRequest {});
    request.set_timeout(WRITER_STATUS_REQUEST_TIMEOUT);
    match IngestControlClient::new(connected)
        .writer_status(request)
        .await
    {
        Ok(response) => ingest_phase(response.into_inner().phase()),
        Err(status) => {
            tracing::debug!(
                target: "zinder::materializer",
                event = "writer_phase_status_failed",
                code = ?status.code(),
                "canonical writer did not report its phase; view work stays paused"
            );
            *channel = None;
            None
        }
    }
}

/// Maps the wire phase onto the runtime phase, treating unknown values as absent.
const fn ingest_phase(phase: WriterPhase) -> Option<IngestPhase> {
    match phase {
        WriterPhase::AwaitingUpstream => Some(IngestPhase::AwaitingUpstream),
        WriterPhase::BulkCatchup => Some(IngestPhase::BulkCatchup),
        WriterPhase::FollowingTip => Some(IngestPhase::FollowingTip),
        WriterPhase::Unspecified => None,
    }
}

fn log_phase_change(observed: Option<IngestPhase>) {
    if let Some(phase) = observed {
        tracing::info!(
            target: "zinder::materializer",
            event = "writer_phase_observed",
            phase = ?phase,
            "canonical writer reported its phase"
        );
    } else {
        tracing::warn!(
            target: "zinder::materializer",
            event = "writer_phase_unavailable",
            "canonical writer phase is unavailable; materialized-view work is paused"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_following_writer_maps_to_following_tip() {
        assert_eq!(
            ingest_phase(WriterPhase::FollowingTip),
            Some(IngestPhase::FollowingTip)
        );
        assert_eq!(
            ingest_phase(WriterPhase::BulkCatchup),
            Some(IngestPhase::BulkCatchup)
        );
        assert_eq!(
            ingest_phase(WriterPhase::AwaitingUpstream),
            Some(IngestPhase::AwaitingUpstream)
        );
        assert_eq!(ingest_phase(WriterPhase::Unspecified), None);
    }
}
