//! Native gRPC adapter and protobuf encoders for the wallet query plane.

mod adapter;
mod chain_events;
mod chain_view_freshness;
mod compact_block_stream_limit;
mod encode;
mod follow_blocks;
mod request_limits;
mod shutdown_stream;
mod writer_reads;

use std::time::Duration;

use tonic::Status;
use tonic_types::{ErrorDetails, FieldViolation, PreconditionViolation};
use zinder_core::wire::encode_rpc_block_hash_hex;
use zinder_proto::wire::{canonical_history_unavailable_status, encode_compact_range_settled_tip};
use zinder_proto::{BoundaryError, status_with_reason, status_with_reason_and_metadata};
use zinder_runtime::RetryPushback;
use zinder_source::SourceError;

use crate::QueryError;

pub use adapter::{NativeIndexGrpcAdapter, NativeIndexServers};
pub(crate) use compact_block_stream_limit::CompactBlockStreamSlot;
pub use compact_block_stream_limit::DEFAULT_MAX_CONCURRENT_COMPACT_BLOCK_STREAMS;
pub(crate) use compact_block_stream_limit::describe_metrics as describe_compact_block_stream_metrics;
pub use encode::{
    WalletEndpointMetadata, address_lookup_to_lock_hash, compact_blocks_in_range_header,
    compact_blocks_in_range_item, parse_transparent_lock, parse_transparent_lookup,
};
pub use request_limits::{CHAIN_INDEX_FIELD_LIMITS, WALLET_INDEX_FIELD_LIMITS};
pub use writer_reads::{
    InProcessMempoolEventStream, InProcessWriter, InProcessWriterBackend, PostgresLiveMempool,
};

/// A served-view refusal sent nothing to the node and usually clears at the
/// next verification, so it asks for a short fixed delay rather than the
/// randomized node-outage backoff.
const SERVED_VIEW_CHANGED_RETRY_PUSHBACK: Duration = Duration::from_millis(250);

/// Maps a [`QueryError`] to a tonic [`Status`] using the canonical mapping
/// from the [error vocabulary](../../../docs/reference/error-vocabulary.md).
///
/// This is the single source of truth for `QueryError` to gRPC translation.
/// The native [`NativeIndexGrpcAdapter`] calls this function instead of
/// duplicating the mapping. The reason comes from [`QueryError::error_reason`] and the code
/// from the shared reason policy; this function attaches the typed
/// `BadRequest`/`PreconditionFailure`/`ResourceInfo` detail per variant.
#[must_use]
pub fn status_from_query_error(error: &QueryError) -> Status {
    if let QueryError::CompactRangeEpochUnavailable { settled_tip, .. } = error {
        return status_with_reason_and_metadata(
            error.error_reason(),
            error.to_string(),
            precondition_failure_details(error),
            encode_compact_range_settled_tip(*settled_tip),
        );
    }
    if let QueryError::CanonicalHistoryUnavailable {
        first_available_height,
    } = error
    {
        return canonical_history_unavailable_status(
            *first_available_height,
            error.to_string(),
            precondition_failure_details(error),
        );
    }
    let status = status_with_reason(
        error.error_reason(),
        error.to_string(),
        typed_detail_for(error),
    );
    if matches!(error, QueryError::ServedViewChanged) {
        return RetryPushback::After(SERVED_VIEW_CHANGED_RETRY_PUSHBACK).apply(status);
    }
    if matches!(
        error,
        QueryError::BroadcastBudgetExhausted { .. }
            | QueryError::CompactBlockStreamLimitReached { .. }
            | QueryError::ForwardedReadLimitReached { .. }
            | QueryError::CanonicalTransactionReadTimedOut
            | QueryError::TransactionBodyReadTimedOut
            | QueryError::Node(SourceError::NodeRateLimited { .. })
            | QueryError::TreeStateReplayLimitReached { .. }
            | QueryError::HistoryProofLimitReached
    ) {
        RetryPushback::Backoff.apply(status)
    } else {
        status
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "Only request-validation and precondition variants carry structured detail; every other query error rides its reason via ErrorInfo with an empty detail set."
)]
fn typed_detail_for(error: &QueryError) -> ErrorDetails {
    match error {
        QueryError::InvalidBlockRange { .. }
        | QueryError::InvalidHistoryProofRequest
        | QueryError::HistoryProofTooLarge
        | QueryError::BlockRangeTooLarge { .. }
        | QueryError::SubtreeRootRangeTooLarge { .. }
        | QueryError::ChainEventCursorInvalid { .. }
        | QueryError::TransparentHistoryCursorInvalid { .. }
        | QueryError::FollowCheckpointInvalid { .. }
        | QueryError::InvalidAddress { .. }
        | QueryError::UnsupportedShieldedProtocol { .. }
        | QueryError::TransparentOutpointCountOutOfRange { .. }
        | QueryError::BroadcastTransactionTooLarge { .. } => bad_request_details(error),
        QueryError::EndpointCapabilityUnavailable { .. }
        | QueryError::HistoryAnchorUnavailable
        | QueryError::ChainEventCursorExpired { .. }
        | QueryError::ChainEventStoreReplaced { .. }
        | QueryError::ResnapshotRequired { .. }
        | QueryError::ChainEpochPinUnavailable { .. }
        | QueryError::VisibleTipPinUnavailable { .. } => precondition_failure_details(error),
        QueryError::ArtifactUnavailable { family, key } => ErrorDetails::with_resource_info(
            family.wire_label(),
            key.to_string(),
            "query",
            "artifact is not available in the selected chain epoch",
        ),
        _ => ErrorDetails::new(),
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "Only invalid-request variants carry BadRequest details; all other query errors intentionally return empty detail sets here."
)]
fn bad_request_details(error: &QueryError) -> ErrorDetails {
    match error {
        QueryError::InvalidHistoryProofRequest => ErrorDetails::with_bad_request(vec![
            FieldViolation::new("anchor", "use a trusted height and block hash"),
            FieldViolation::new(
                "leaf_heights",
                "supply distinct heights from Heartwood through the anchor's parent",
            ),
        ]),
        QueryError::HistoryProofTooLarge => {
            ErrorDetails::with_bad_request(vec![FieldViolation::new(
                "leaf_heights",
                "request fewer heights per proof",
            )])
        }
        QueryError::InvalidBlockRange {
            start_height,
            end_height,
        } => ErrorDetails::with_bad_request(vec![
            FieldViolation::new(
                "start_height",
                format!(
                    "start height {} exceeds end height {}",
                    start_height.value(),
                    end_height.value()
                ),
            ),
            FieldViolation::new(
                "end_height",
                format!(
                    "end height {} is below start height {}",
                    end_height.value(),
                    start_height.value()
                ),
            ),
        ]),
        QueryError::BlockRangeTooLarge { requested, maximum } => {
            ErrorDetails::with_bad_request_violation(
                "end_height",
                format!("requested {requested} blocks; maximum is {maximum}"),
            )
        }
        QueryError::SubtreeRootRangeTooLarge { requested, maximum } => {
            ErrorDetails::with_bad_request_violation(
                "max_entries",
                format!("requested {requested} subtree roots; maximum is {maximum}"),
            )
        }
        QueryError::ChainEventCursorInvalid { reason }
        | QueryError::TransparentHistoryCursorInvalid { reason } => {
            ErrorDetails::with_bad_request_violation("from_cursor", *reason)
        }
        QueryError::FollowCheckpointInvalid { reason } => {
            ErrorDetails::with_bad_request_violation("checkpoint", *reason)
        }
        QueryError::InvalidAddress { reason } => {
            ErrorDetails::with_bad_request_violation("address", *reason)
        }
        QueryError::UnsupportedShieldedProtocol { protocol } => {
            ErrorDetails::with_bad_request_violation(
                "shielded_protocol",
                format!("{protocol:?} is not supported by the native wallet protocol"),
            )
        }
        QueryError::BroadcastTransactionTooLarge { actual, maximum } => {
            ErrorDetails::with_bad_request_violation(
                "raw_transaction",
                format!("transaction is {actual} bytes; maximum is {maximum}"),
            )
        }
        QueryError::TransparentOutpointCountOutOfRange { requested, maximum } => {
            ErrorDetails::with_bad_request_violation(
                "outpoints",
                format!("requested {requested} outpoints; allowed 1 to {maximum}"),
            )
        }
        _ => ErrorDetails::new(),
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "Only failed-precondition variants carry PreconditionFailure details; all other query errors intentionally return empty detail sets here."
)]
fn precondition_failure_details(error: &QueryError) -> ErrorDetails {
    match error {
        QueryError::HistoryAnchorUnavailable => ErrorDetails::with_precondition_failure_violation(
            "HISTORY_ANCHOR_UNAVAILABLE",
            "anchor",
            "the selected chain view does not contain this height and hash",
        ),
        QueryError::EndpointCapabilityUnavailable { capability } => {
            ErrorDetails::with_precondition_failure_violation(
                "ENDPOINT_CAPABILITY_UNAVAILABLE",
                *capability,
                "the composed endpoint does not structurally implement this capability",
            )
        }
        QueryError::ChainEventCursorExpired {
            event_sequence,
            oldest_retained_sequence,
        } => ErrorDetails::with_precondition_failure(vec![PreconditionViolation::new(
            "CHAIN_EVENT_CURSOR_EXPIRED",
            format!("chain_event:{event_sequence}"),
            format!("oldest retained chain event sequence is {oldest_retained_sequence}"),
        )]),
        QueryError::ResnapshotRequired { reason } => {
            ErrorDetails::with_precondition_failure_violation(
                "RESNAPSHOT_REQUIRED",
                "checkpoint",
                *reason,
            )
        }
        QueryError::ChainEventStoreReplaced { reason } => {
            ErrorDetails::with_precondition_failure_violation("STORE_REPLACED", "cursor", *reason)
        }
        QueryError::ChainEpochPinUnavailable { chain_epoch_id } => {
            ErrorDetails::with_precondition_failure_violation(
                "CHAIN_EPOCH_PIN_UNAVAILABLE",
                format!("chain_epoch:{}", chain_epoch_id.value()),
                "requested chain epoch is not retained",
            )
        }
        QueryError::VisibleTipPinUnavailable { pin } => {
            ErrorDetails::with_precondition_failure_violation(
                "CHAIN_EPOCH_PIN_UNAVAILABLE",
                format!(
                    "visible_tip:{}:{}",
                    pin.visible_tip_height.value(),
                    encode_rpc_block_hash_hex(pin.visible_tip_hash)
                ),
                "no retained chain epoch has the requested visible tip",
            )
        }
        QueryError::CompactRangeEpochUnavailable { chain_epoch_id, .. } => {
            ErrorDetails::with_precondition_failure_violation(
                "CHAIN_EPOCH_PIN_UNAVAILABLE",
                format!("chain_epoch:{}", chain_epoch_id.value()),
                "a block above the epoch's settled tip changed; keep sent blocks at or below the settled tip and read every other requested height again",
            )
        }
        QueryError::CanonicalHistoryUnavailable {
            first_available_height,
        } => ErrorDetails::with_precondition_failure_violation(
            "CANONICAL_HISTORY_UNAVAILABLE",
            format!("canonical_history:{}", first_available_height.value()),
            "the store retains canonical history only from this height",
        ),
        _ => ErrorDetails::new(),
    }
}

#[cfg(test)]
mod tests {
    use tonic::Code;
    use tonic_types::StatusExt as _;
    use zinder_core::{BlockHeight, MAX_SUBTREE_ROOTS_PER_REQUEST};

    use super::*;

    #[test]
    fn history_proof_refusals_carry_field_or_anchor_details_and_backoff() {
        let invalid = status_from_query_error(&QueryError::InvalidHistoryProofRequest);
        let large = status_from_query_error(&QueryError::HistoryProofTooLarge);
        for status in [invalid, large] {
            assert_eq!(status.code(), Code::InvalidArgument);
            assert!(
                status
                    .get_error_details()
                    .bad_request()
                    .is_some_and(|details| {
                        details
                            .field_violations
                            .iter()
                            .any(|violation| violation.field == "leaf_heights")
                    })
            );
        }
        let missing = status_from_query_error(&QueryError::HistoryAnchorUnavailable);
        assert_eq!(missing.code(), Code::FailedPrecondition);
        assert!(
            missing
                .get_error_details()
                .precondition_failure()
                .is_some_and(|details| {
                    details.violations.iter().any(|violation| {
                        violation.subject == "anchor"
                            && violation.r#type == "HISTORY_ANCHOR_UNAVAILABLE"
                    })
                })
        );
        let busy = status_from_query_error(&QueryError::HistoryProofLimitReached);
        assert_eq!(busy.code(), Code::ResourceExhausted);
        assert!(busy.metadata().contains_key("grpc-retry-pushback-ms"));
    }

    /// A changed compact-range tail travels as `CHAIN_EPOCH_PIN_UNAVAILABLE`
    /// whose metadata reports the header epoch's settled tip.
    #[test]
    fn a_changed_compact_range_tail_names_its_settled_tip() -> Result<(), Box<dyn std::error::Error>>
    {
        let settled_tip = zinder_core::BlockId::new(
            BlockHeight::new(30),
            zinder_core::BlockHash::from_bytes([0x5a; 32]),
        );
        let status = status_from_query_error(&QueryError::CompactRangeEpochUnavailable {
            chain_epoch_id: zinder_core::ChainEpochId::new(7),
            settled_tip,
        });

        assert_eq!(status.code(), Code::FailedPrecondition);
        let error_info = status
            .get_details_error_info()
            .ok_or("the status carries no ErrorInfo")?;
        assert_eq!(error_info.reason, "CHAIN_EPOCH_PIN_UNAVAILABLE");
        assert_eq!(
            zinder_proto::wire::decode_compact_range_settled_tip(&error_info.metadata)?,
            Some(settled_tip)
        );
        Ok(())
    }

    #[test]
    fn expired_cursor_status_carries_precondition_failure_detail() {
        let status = status_from_query_error(&QueryError::ChainEventCursorExpired {
            event_sequence: 4,
            oldest_retained_sequence: 9,
        });
        let details = status.get_error_details();
        let violation = details
            .precondition_failure()
            .and_then(|failure| failure.violations.first())
            .cloned();

        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(matches!(
            violation,
            Some(violation)
                if violation.r#type == "CHAIN_EVENT_CURSOR_EXPIRED"
                    && violation.subject == "chain_event:4"
                    && violation.description.contains('9')
        ));
    }

    #[test]
    fn invalid_block_range_status_carries_bad_request_detail() {
        let status = status_from_query_error(&QueryError::InvalidBlockRange {
            start_height: BlockHeight::new(10),
            end_height: BlockHeight::new(5),
        });
        let details = status.get_error_details();
        let fields = details.bad_request().map_or_default(|bad_request| {
            bad_request
                .field_violations
                .iter()
                .map(|violation| violation.field.clone())
                .collect::<Vec<_>>()
        });

        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(fields, vec!["start_height", "end_height"]);
    }

    #[test]
    fn oversized_subtree_root_range_status_names_max_entries() {
        let status = status_from_query_error(&QueryError::SubtreeRootRangeTooLarge {
            requested: MAX_SUBTREE_ROOTS_PER_REQUEST.saturating_add(1),
            maximum: MAX_SUBTREE_ROOTS_PER_REQUEST,
        });
        let details = status.get_error_details();
        let violation = details
            .bad_request()
            .and_then(|bad_request| bad_request.field_violations.first());

        assert_eq!(status.code(), Code::InvalidArgument);
        assert!(matches!(
            violation,
            Some(violation)
                if violation.field == "max_entries"
                    && violation.description.contains("maximum is 1024")
        ));
    }
}
