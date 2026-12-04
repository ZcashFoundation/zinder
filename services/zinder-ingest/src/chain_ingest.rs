//! Ingest error vocabulary and retrying node-source fetches.
//!
//! The canonical writer's construction pipeline fetches source chain segments
//! through [`fetch_chain_segment_with_retry`], which retries transient
//! transport failures within a per-call deadline and a per-run failure budget.
//! [`IngestError`] is the error type for ingest-side workers that are not part
//! of the canonical writer's own error vocabulary.

use std::time::{Duration, Instant};

use thiserror::Error;
use zinder_source::{
    NodeSource, SourceChainSegment, SourceChainSegmentLimits, SourceError, SourceFailureClass,
};
use zinder_store::CanonicalStoreError;

use crate::CanonicalBlockConstructionError;

const FETCH_RETRY_MAX_ATTEMPTS: u32 = 5;
#[cfg(not(test))]
const FETCH_RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(250);
#[cfg(test)]
const FETCH_RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(1);
const FETCH_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(5);
const FETCH_RETRY_FAILURE_BUDGET: u32 = 100;

/// Supported node source kinds for ingestion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeSourceKind {
    /// Zebra JSON-RPC source.
    ZebraJsonRpc,
    /// Zebra binary indexer gRPC block source paired with a JSON-RPC control plane.
    ZebraIndexerGrpc,
}

/// Error returned by ingestion operations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum IngestError {
    /// Requested node source name is not supported.
    #[error("unknown node source: {node_source}")]
    UnknownNodeSource {
        /// User-provided node source name.
        node_source: String,
    },

    /// Background source segment fetch task stopped before returning a result.
    #[error("source segment fetch task stopped unexpectedly: {reason}")]
    SourceSegmentFetchTaskStopped {
        /// Task join failure description.
        reason: String,
    },

    /// Retryable node failures exceeded the per-run ingest budget.
    #[error(
        "ingest source retry budget exceeded during {operation}: {retryable_failures} failures, budget {failure_budget}"
    )]
    SourceRetryBudgetExceeded {
        /// Source operation being retried.
        operation: String,
        /// Retryable failures observed in this run.
        retryable_failures: u32,
        /// Configured retryable failure budget.
        failure_budget: u32,
    },

    /// Retryable node failures outlasted the per-block fetch deadline.
    #[error(
        "ingest source retry deadline exceeded during {operation} after {attempts} attempts: {source}"
    )]
    SourceRetryDeadlineExceeded {
        /// Source operation being retried.
        operation: String,
        /// Requests issued, including the last failed one.
        attempts: u32,
        /// Last retryable failure.
        #[source]
        source: Box<SourceError>,
    },

    /// A source request failed with an error that retrying it cannot fix.
    #[error("ingest source request failed during {operation} on attempt {attempt}: {source}")]
    SourceRequestFailed {
        /// Source operation that failed.
        operation: String,
        /// Attempt that failed. Earlier attempts failed with retryable errors.
        attempt: u32,
        /// Failure that stopped the request.
        #[source]
        source: Box<SourceError>,
    },

    /// Node source failed.
    #[error(transparent)]
    Source(#[from] SourceError),

    /// Canonical block construction failed.
    #[error(transparent)]
    CanonicalBlockConstruction(#[from] CanonicalBlockConstructionError),

    /// Canonical storage failed.
    #[error(transparent)]
    CanonicalStore(#[from] CanonicalStoreError),

    /// A `spawn_blocking` task hosting a `RocksDB` call failed to join
    /// (panic or runtime shutdown).
    #[error("blocking storage task failed to join: {reason}")]
    BlockingTaskFailed {
        /// Reason from `tokio::task::JoinError::to_string`.
        reason: String,
    },
}

/// Counter of retryable source failures observed across a single ingest run.
#[derive(Default)]
pub(crate) struct IngestRetryState {
    retryable_failures: u32,
}

/// Preserves the last failure class when a request reaches its retry limit.
pub(crate) struct SourceRetryFailure {
    pub(crate) error: IngestError,
    pub(crate) exhausted_class: Option<SourceFailureClass>,
}

impl From<IngestError> for SourceRetryFailure {
    fn from(error: IngestError) -> Self {
        Self {
            error,
            exhausted_class: None,
        }
    }
}

/// Fetches a bounded source-chain segment within the construction retry limit.
pub(crate) async fn fetch_chain_segment_with_retry<Source>(
    request_timeout: Duration,
    source: &Source,
    limits: SourceChainSegmentLimits,
    retry_state: &mut IngestRetryState,
) -> Result<SourceChainSegment, SourceRetryFailure>
where
    Source: NodeSource,
{
    let started_at = Instant::now();
    let operation = limits.cursor.next_connected_height().map_or_else(
        || "fetch source chain segment after cursor".to_owned(),
        |first_height| {
            let last_height = first_height
                .value()
                .saturating_add(limits.max_connected_blocks.get() - 1);
            format!(
                "fetch source chain segment for heights {} through {last_height}",
                first_height.value()
            )
        },
    );
    let _active = SourceFetchActiveGauge::enter("fetch_chain_segment");
    let source_outcome = retry_source_request(
        "fetch_chain_segment",
        operation,
        request_timeout,
        retry_state,
        || async { source.fetch_chain_segment(limits).await },
    )
    .await;
    record_ingest_source_outcome("fetch_chain_segment", started_at, &source_outcome);
    if let Ok(segment) = &source_outcome {
        let stats = segment.stats();
        metrics::counter!("zinder_ingest_source_segment_connected_blocks_total")
            .increment(u64::from(stats.connected_blocks()));
        metrics::histogram!("zinder_ingest_source_segment_updates")
            .record(usize_to_u32_saturating(segment.len()));
        metrics::histogram!("zinder_ingest_source_segment_response_payload_bytes")
            .record(u64_to_f64(stats.response_payload_bytes()));
    }
    source_outcome
}

pub(crate) async fn retry_source_request<RequestResult, Fut, MakeRequest>(
    operation_label: &'static str,
    operation: String,
    request_timeout: Duration,
    retry_state: &mut IngestRetryState,
    mut request: MakeRequest,
) -> Result<RequestResult, SourceRetryFailure>
where
    MakeRequest: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<RequestResult, SourceError>>,
{
    let started_at = Instant::now();
    let deadline = fetch_retry_deadline(request_timeout);
    let mut attempt = 1;
    let mut next_backoff = FETCH_RETRY_INITIAL_BACKOFF;

    loop {
        match request().await {
            Ok(response) => return Ok(response),
            Err(error) if per_call_retry_permitted(&error) => {
                retry_state.retryable_failures = retry_state.retryable_failures.saturating_add(1);
                metrics::counter!(
                    "zinder_ingest_source_retry_total",
                    "operation" => operation_label
                )
                .increment(1);
                if retry_state.retryable_failures > FETCH_RETRY_FAILURE_BUDGET {
                    return Err(SourceRetryFailure {
                        error: IngestError::SourceRetryBudgetExceeded {
                            operation,
                            retryable_failures: retry_state.retryable_failures,
                            failure_budget: FETCH_RETRY_FAILURE_BUDGET,
                        },
                        exhausted_class: Some(error.upstream_classification()),
                    });
                }

                if attempt >= FETCH_RETRY_MAX_ATTEMPTS
                    || started_at.elapsed().saturating_add(next_backoff) > deadline
                {
                    let exhausted_class = Some(error.upstream_classification());
                    return Err(SourceRetryFailure {
                        error: IngestError::SourceRetryDeadlineExceeded {
                            operation,
                            attempts: attempt,
                            source: Box::new(error),
                        },
                        exhausted_class,
                    });
                }

                tokio::time::sleep(next_backoff).await;
                next_backoff = next_fetch_retry_backoff(next_backoff);
                attempt = attempt.saturating_add(1);
            }
            Err(error) => {
                return Err(IngestError::SourceRequestFailed {
                    operation,
                    attempt,
                    source: Box::new(error),
                }
                .into());
            }
        }
    }
}

fn fetch_retry_deadline(request_timeout: Duration) -> Duration {
    request_timeout
        .saturating_mul(FETCH_RETRY_MAX_ATTEMPTS)
        .max(Duration::from_secs(5))
}

fn next_fetch_retry_backoff(current_backoff: Duration) -> Duration {
    current_backoff
        .saturating_mul(2)
        .min(FETCH_RETRY_MAX_BACKOFF)
}

/// Returns whether `retry_source_request` should sleep and re-issue the
/// same call.
///
/// Per-call retry handles the failure classes where retrying the *same
/// request* can plausibly succeed: transient transport
/// ([`SourceFailureClass::NodeUnreachable`]), an HTTP 429 from a node at its
/// connection limit ([`SourceFailureClass::NodeRateLimited`]), and
/// short-lived subscription failures
/// ([`SourceFailureClass::StreamDisconnected`]). View-stale
/// failures ([`SourceFailureClass::UpstreamViewChanged`]) and structural
/// failures are bubbled up to the loop, which re-observes the upstream
/// before issuing dependent requests.
fn per_call_retry_permitted(error: &SourceError) -> bool {
    matches!(
        error.upstream_classification(),
        SourceFailureClass::NodeUnreachable
            | SourceFailureClass::NodeRateLimited
            | SourceFailureClass::StreamDisconnected,
    )
}

fn record_ingest_source_outcome<Response>(
    operation: &'static str,
    started_at: Instant,
    source_outcome: &Result<Response, SourceRetryFailure>,
) {
    metrics::histogram!(
        "zinder_ingest_source_request_duration_seconds",
        "operation" => operation,
        "status" => outcome_status(source_outcome),
        "error_class" => ingest_error_class(source_outcome.as_ref().err().map(|failure| &failure.error))
    )
    .record(started_at.elapsed());
    metrics::counter!(
        "zinder_ingest_source_request_total",
        "operation" => operation,
        "status" => outcome_status(source_outcome),
        "error_class" => ingest_error_class(source_outcome.as_ref().err().map(|failure| &failure.error))
    )
    .increment(1);
}

/// In-flight gauge for source-side fetches, partitioned by `operation`.
///
/// The gauge tracks how many source requests are currently awaiting an
/// upstream response. Increment fires when the guard enters scope and the
/// decrement fires from `Drop`, so cancellation, timeout, and panic all
/// release the gauge without an explicit early-return path.
struct SourceFetchActiveGauge {
    operation: &'static str,
}

impl SourceFetchActiveGauge {
    fn enter(operation: &'static str) -> Self {
        metrics::gauge!(
            "zinder_ingest_source_fetch_active",
            "operation" => operation,
        )
        .increment(1.0);
        Self { operation }
    }
}

impl Drop for SourceFetchActiveGauge {
    fn drop(&mut self) {
        metrics::gauge!(
            "zinder_ingest_source_fetch_active",
            "operation" => self.operation,
        )
        .decrement(1.0);
    }
}

pub(crate) const fn outcome_status<T, E>(outcome: &Result<T, E>) -> &'static str {
    if outcome.is_ok() { "ok" } else { "error" }
}

pub(crate) fn ingest_error_class(error: Option<&IngestError>) -> &'static str {
    match error {
        None => "none",
        Some(IngestError::UnknownNodeSource { .. }) => "unknown_node_source",
        Some(IngestError::SourceSegmentFetchTaskStopped { .. }) => {
            "source_segment_fetch_task_stopped"
        }
        Some(IngestError::SourceRetryBudgetExceeded { .. }) => "source_retry_budget_exceeded",
        Some(IngestError::SourceRetryDeadlineExceeded { .. }) => "source_retry_deadline_exceeded",
        Some(IngestError::Source(_) | IngestError::SourceRequestFailed { .. }) => "source",
        Some(IngestError::CanonicalBlockConstruction(_)) => "canonical_block_construction",
        Some(IngestError::CanonicalStore(_)) => "canonical_store",
        Some(IngestError::BlockingTaskFailed { .. }) => "blocking_task_failed",
    }
}

fn usize_to_u32_saturating(amount: usize) -> u32 {
    u32::try_from(amount).unwrap_or(u32::MAX)
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Prometheus gauges use f64 samples; chain progress values are diagnostic"
)]
fn u64_to_f64(sample: u64) -> f64 {
    sample as f64
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use zinder_source::{SourceError, SourceFailureClass};

    use super::{IngestError, IngestRetryState, SourceRetryFailure, retry_source_request};

    fn connection_reset() -> SourceError {
        SourceError::NodeUnavailable {
            reason: "connection reset by peer".to_owned(),
        }
    }

    #[tokio::test]
    async fn a_refused_request_names_its_operation_and_failed_attempt()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut replies = [
            Err(connection_reset()),
            Err(SourceError::SourceProtocolMismatch {
                reason: "bad block metadata",
            }),
        ]
        .into_iter();

        let outcome = retry_source_request(
            "fetch_block",
            "fetch block at height 7".to_owned(),
            Duration::from_secs(1),
            &mut IngestRetryState::default(),
            || std::future::ready(replies.next().unwrap_or(Ok(()))),
        )
        .await;

        let Err(SourceRetryFailure {
            error,
            exhausted_class: None,
        }) = outcome
        else {
            return Err(
                "a protocol mismatch must stop the request without exhausting retries".into(),
            );
        };
        assert!(matches!(
            &error,
            IngestError::SourceRequestFailed { attempt: 2, source, .. }
                if matches!(**source, SourceError::SourceProtocolMismatch { .. })
        ));
        assert_eq!(
            error.to_string(),
            "ingest source request failed during fetch block at height 7 on attempt 2: \
             source protocol mismatch: bad block metadata"
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_exhausted_request_names_its_attempts_and_last_cause()
    -> Result<(), Box<dyn std::error::Error>> {
        let outcome = retry_source_request(
            "fetch_block",
            "fetch block at height 7".to_owned(),
            Duration::from_secs(1),
            &mut IngestRetryState::default(),
            || std::future::ready(Err::<(), _>(connection_reset())),
        )
        .await;

        let Err(SourceRetryFailure {
            error,
            exhausted_class: Some(SourceFailureClass::NodeUnreachable),
        }) = outcome
        else {
            return Err("a transport failure on every attempt must exhaust retries".into());
        };
        assert_eq!(
            error.to_string(),
            "ingest source retry deadline exceeded during fetch block at height 7 after 5 \
             attempts: upstream node is unavailable: connection reset by peer"
        );
        Ok(())
    }
}
