//! Typed failure vocabulary for the explorer plane.
//!
//! Every `ExplorerQuery` handler builds its `tonic::Status` from an
//! [`ExplorerError`] so each failure carries a stable
//! [`ErrorReason`](zinder_proto::v1::ops::ErrorReason) attached as
//! `google.rpc.ErrorInfo`. The variants are the failure categories the plane
//! actually expresses; the gRPC code each yields is fixed by the shared reason
//! policy in `zinder-proto`, so a handler never chooses a code directly.

use thiserror::Error;
use tonic::Status;
use zinder_materialized_views::{MaterializedViewRead, MaterializedViewStoreError};
use zinder_proto::v1::ops::ErrorReason;
use zinder_proto::{BoundaryError, status_for_reason};
use zinder_runtime::RetryPushback;

/// Explorer-plane failure category.
///
/// Each variant maps to one [`ErrorReason`] (and thus one gRPC code) through
/// the shared reason policy: `InvalidRequest` to `INVALID_ARGUMENT`,
/// `DependencyNotConfigured` to `FAILED_PRECONDITION`, `UpstreamUnreachable`
/// and `MaterializedViewRebuilding` to `UNAVAILABLE`, `NotMaterialized` to `NOT_FOUND`,
/// `UnsatisfiedPrecondition` to `FAILED_PRECONDITION`, `Unsupported` to
/// `UNIMPLEMENTED`, and `Internal` to `INTERNAL`.
#[derive(Debug, Error)]
#[non_exhaustive]
pub(crate) enum ExplorerError {
    /// Request shape failed validation (bad selector, cursor length, or range).
    #[error("{0}")]
    InvalidRequest(String),

    /// A federated dependency the request needs is not wired on this
    /// deployment. The operator must configure it; waiting never clears it.
    #[error("{0}")]
    DependencyNotConfigured(String),

    /// A configured federated endpoint is temporarily unreachable. A
    /// retry with backoff may succeed once the endpoint recovers.
    #[error("{0}")]
    UpstreamUnreachable(String),

    /// A local view this request needs is being replayed.
    #[error("materialized view `{consumer}` is being rebuilt")]
    MaterializedViewRebuilding {
        consumer: &'static str,
        applied_height: Option<u32>,
        target_height: Option<u32>,
    },

    /// The requested resource is not materialized in the explorer's materialized view.
    #[error("{0}")]
    NotMaterialized(String),

    /// The deployment state cannot serve the request without reconfiguration.
    #[error("{0}")]
    UnsatisfiedPrecondition(String),

    /// The method is disabled on this server.
    #[error("{0}")]
    Unsupported(String),

    /// The explorer hit an unexpected internal condition (decode failure,
    /// missing required field on a federated response, key-shape mismatch).
    #[error("{0}")]
    Internal(String),
}

impl ExplorerError {
    /// Constructs an [`ExplorerError::InvalidRequest`].
    pub(crate) fn invalid_request(message: impl Into<String>) -> Self {
        Self::InvalidRequest(message.into())
    }

    /// Constructs an [`ExplorerError::DependencyNotConfigured`].
    pub(crate) fn dependency_not_configured(message: impl Into<String>) -> Self {
        Self::DependencyNotConfigured(message.into())
    }

    /// Constructs an [`ExplorerError::UpstreamUnreachable`].
    pub(crate) fn upstream_unreachable(message: impl Into<String>) -> Self {
        Self::UpstreamUnreachable(message.into())
    }

    /// Constructs an [`ExplorerError::NotMaterialized`].
    pub(crate) fn not_materialized(message: impl Into<String>) -> Self {
        Self::NotMaterialized(message.into())
    }

    /// Constructs an [`ExplorerError::UnsatisfiedPrecondition`].
    pub(crate) fn unsatisfied_precondition(message: impl Into<String>) -> Self {
        Self::UnsatisfiedPrecondition(message.into())
    }

    /// Constructs an [`ExplorerError::Unsupported`].
    pub(crate) fn unsupported(message: impl Into<String>) -> Self {
        Self::Unsupported(message.into())
    }

    /// Constructs an [`ExplorerError::Internal`].
    pub(crate) fn internal(message: impl Into<String>) -> Self {
        Self::Internal(message.into())
    }
}

/// Fails `method` as retryably unavailable when `snapshot` holds the
/// materialized-view replay-stop marker.
///
/// The check reads the same snapshot as the view rows the response uses, so
/// the marker and the rows describe one store state.
pub(crate) fn require_current_views(
    snapshot: &zinder_materialized_views::MaterializedViewStoreReadSnapshot<'_>,
    method: &str,
) -> Result<(), Status> {
    match snapshot.replay_stop() {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err(ExplorerError::upstream_unreachable(format!(
            "{method} is unavailable because materialized-view replay stopped on an \
             interrupted transition; the operator must rebuild the views"
        ))
        .into()),
        Err(error) => Err(ExplorerError::upstream_unreachable(format!(
            "{method} is unavailable because the materialized-view replay state could not be \
             read: {error}"
        ))
        .into()),
    }
}

impl From<MaterializedViewStoreError> for ExplorerError {
    fn from(error: MaterializedViewStoreError) -> Self {
        if let MaterializedViewStoreError::ConsumerRebuilding {
            consumer,
            applied_height,
            target_height,
        } = error
        {
            Self::MaterializedViewRebuilding {
                consumer,
                applied_height,
                target_height,
            }
        } else {
            Self::internal(error.to_string())
        }
    }
}

impl BoundaryError for ExplorerError {
    fn error_reason(&self) -> ErrorReason {
        match self {
            Self::InvalidRequest(_) => ErrorReason::InvalidAddress,
            Self::DependencyNotConfigured(_) => ErrorReason::DependencyNotConfigured,
            Self::UpstreamUnreachable(_) => ErrorReason::UpstreamUnreachable,
            Self::MaterializedViewRebuilding { .. } => ErrorReason::ServiceNotReady,
            Self::NotMaterialized(_) => ErrorReason::ArtifactUnavailable,
            Self::UnsatisfiedPrecondition(_) => ErrorReason::ExplorerPreconditionUnsatisfied,
            Self::Unsupported(_) => ErrorReason::ExplorerMethodDisabled,
            Self::Internal(_) => ErrorReason::ExplorerInternal,
        }
    }
}

impl From<ExplorerError> for Status {
    fn from(error: ExplorerError) -> Self {
        if let ExplorerError::MaterializedViewRebuilding {
            consumer,
            applied_height,
            target_height,
        } = error
        {
            return zinder_runtime::not_ready_status(
                &zinder_runtime::ReadinessCause::view_rebuilding(
                    consumer,
                    applied_height,
                    target_height,
                ),
            );
        }
        let status = status_for_reason(error.error_reason(), error.to_string());
        if matches!(error, ExplorerError::UpstreamUnreachable(_)) {
            RetryPushback::Backoff.apply(status)
        } else {
            status
        }
    }
}

/// Refuses a half-open `[start, end)` block-time range that holds no second.
pub(crate) fn validate_time_range(start: i64, end: i64) -> Result<(), Status> {
    if start >= end {
        return Err(ExplorerError::invalid_request(
            "start_time_unix_seconds must be less than end_time_unix_seconds",
        )
        .into());
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn assert_view_rebuilding(
    status: &Status,
    consumer: &str,
    heights: Option<(&str, &str)>,
) -> Result<(), Box<dyn std::error::Error>> {
    use tonic_types::StatusExt as _;

    assert_eq!(status.code(), tonic::Code::Unavailable);
    let details = status.get_error_details();
    let info = details.error_info().ok_or("missing ErrorInfo")?;
    assert_eq!(info.reason, ErrorReason::ServiceNotReady.as_str_name());
    assert_eq!(info.metadata["readiness_cause"], "derived_store_rebuilding");
    assert_eq!(info.metadata["store"], format!("view:{consumer}"));
    assert_eq!(
        info.metadata.get("applied_height").map(String::as_str),
        heights.map(|(applied, _)| applied)
    );
    assert_eq!(
        info.metadata.get("target_height").map(String::as_str),
        heights.map(|(_, target)| target)
    );
    assert!(status.message().contains(consumer));
    assert!(status.message().contains("being rebuilt"));
    let delay = status
        .metadata()
        .get("grpc-retry-pushback-ms")
        .ok_or("missing retry pushback")?
        .to_str()?
        .parse::<i32>()?;
    assert!((500..=1500).contains(&delay));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rebuilding_view_reports_the_last_committed_page() -> Result<(), Box<dyn std::error::Error>> {
        let error = MaterializedViewStoreError::ConsumerRebuilding {
            consumer: "recent_transactions",
            applied_height: Some(12),
            target_height: Some(30),
        };
        let status = Status::from(ExplorerError::from(error));
        assert_view_rebuilding(&status, "recent_transactions", Some(("12", "30")))
    }

    /// One representative of every [`ExplorerError`] variant.
    ///
    /// The match is exhaustive, so a new variant fails to compile until it is
    /// listed; [`no_explorer_error_variant_maps_to_unspecified`] then asserts
    /// the new variant carries a real reason.
    fn one_of_each_variant() -> Vec<ExplorerError> {
        vec![
            ExplorerError::invalid_request("probe"),
            ExplorerError::dependency_not_configured("probe"),
            ExplorerError::upstream_unreachable("probe"),
            ExplorerError::MaterializedViewRebuilding {
                consumer: "block_summary",
                applied_height: None,
                target_height: None,
            },
            ExplorerError::not_materialized("probe"),
            ExplorerError::unsatisfied_precondition("probe"),
            ExplorerError::unsupported("probe"),
            ExplorerError::internal("probe"),
        ]
    }

    #[test]
    fn no_explorer_error_variant_maps_to_unspecified() {
        for error in one_of_each_variant() {
            assert_ne!(
                error.error_reason(),
                ErrorReason::Unspecified,
                "ExplorerError variant {error:?} mapped to ERROR_REASON_UNSPECIFIED"
            );
        }
    }
}
