//! `upstream_tip_regressed` readiness-refusal metadata codec.
//!
//! While the canonical writer observes the upstream node's tip below its stored
//! visible tip without a replacement branch, servers refuse chain-tip traffic
//! and end open mempool streams with `SERVICE_NOT_READY`. The
//! `ErrorInfo.metadata` carries the readiness cause, the stored visible tip
//! height, and the lower tip height reported by the upstream node.

use std::{collections::HashMap, hash::BuildHasher};

#[cfg(feature = "grpc")]
use tonic::Status;
#[cfg(feature = "grpc")]
use tonic_types::StatusExt as _;

#[cfg(feature = "grpc")]
use crate::error_policy::ZINDER_ERROR_DOMAIN;
#[cfg(feature = "grpc")]
use crate::v1::ops::ErrorReason;
use crate::v1::ops::UpstreamTipRegressedDetail;
use crate::wire::READINESS_CAUSE_KEY;

/// Readiness cause of a writer whose upstream node regressed without serving
/// a replacement branch.
pub const UPSTREAM_TIP_REGRESSED_READINESS_CAUSE: &str = "upstream_tip_regressed";
const LOCAL_TIP_HEIGHT_KEY: &str = "local_tip_height";
const OBSERVED_TIP_HEIGHT_KEY: &str = "observed_tip_height";

/// Returns the `ErrorInfo.metadata` entries that describe `regression` on an
/// `upstream_tip_regressed` refusal, next to its readiness cause.
#[must_use]
pub fn encode_upstream_tip_regressed_metadata(
    regression: UpstreamTipRegressedDetail,
) -> Vec<(String, String)> {
    vec![
        (
            LOCAL_TIP_HEIGHT_KEY.to_owned(),
            regression.local_tip_height.to_string(),
        ),
        (
            OBSERVED_TIP_HEIGHT_KEY.to_owned(),
            regression.observed_tip_height.to_string(),
        ),
    ]
}

/// Decodes the regression heights from the `ErrorInfo.metadata` of a refusal
/// whose readiness cause is `upstream_tip_regressed`.
///
/// Returns `None` for another readiness cause, or when either height is
/// missing or malformed.
#[must_use]
pub fn decode_upstream_tip_regressed_metadata<Hasher: BuildHasher>(
    metadata: &HashMap<String, String, Hasher>,
) -> Option<UpstreamTipRegressedDetail> {
    if metadata.get(READINESS_CAUSE_KEY).map(String::as_str)
        != Some(UPSTREAM_TIP_REGRESSED_READINESS_CAUSE)
    {
        return None;
    }
    let local_tip_height = metadata.get(LOCAL_TIP_HEIGHT_KEY)?.parse().ok()?;
    let observed_tip_height = metadata.get(OBSERVED_TIP_HEIGHT_KEY)?.parse().ok()?;
    Some(UpstreamTipRegressedDetail {
        local_tip_height,
        observed_tip_height,
    })
}

/// Returns the regression detail a `SERVICE_NOT_READY` status names when the
/// server refused because its canonical writer observed a tip regression
/// without a replacement branch.
#[cfg(feature = "grpc")]
#[must_use]
pub fn upstream_tip_regressed_refusal(status: &Status) -> Option<UpstreamTipRegressedDetail> {
    status
        .get_error_details()
        .error_info()
        .filter(|error_info| {
            error_info.domain == ZINDER_ERROR_DOMAIN
                && error_info.reason == ErrorReason::ServiceNotReady.as_str_name()
        })
        .and_then(|error_info| decode_upstream_tip_regressed_metadata(&error_info.metadata))
}

#[cfg(test)]
mod tests {
    use super::*;

    const REGRESSED: UpstreamTipRegressedDetail = UpstreamTipRegressedDetail {
        local_tip_height: 255,
        observed_tip_height: 252,
    };

    fn refusal_metadata(readiness_cause: &str) -> HashMap<String, String> {
        encode_upstream_tip_regressed_metadata(REGRESSED)
            .into_iter()
            .chain([(READINESS_CAUSE_KEY.to_owned(), readiness_cause.to_owned())])
            .collect()
    }

    #[test]
    fn regression_round_trips_through_refusal_metadata() {
        let metadata = refusal_metadata(UPSTREAM_TIP_REGRESSED_READINESS_CAUSE);
        assert_eq!(
            metadata.get(LOCAL_TIP_HEIGHT_KEY).map(String::as_str),
            Some("255")
        );
        assert_eq!(
            metadata.get(OBSERVED_TIP_HEIGHT_KEY).map(String::as_str),
            Some("252")
        );
        assert_eq!(
            decode_upstream_tip_regressed_metadata(&metadata),
            Some(REGRESSED)
        );
    }

    #[test]
    fn another_readiness_cause_or_malformed_height_names_no_regression() {
        assert_eq!(
            decode_upstream_tip_regressed_metadata(&refusal_metadata("node_unavailable")),
            None
        );
        let mut malformed = refusal_metadata(UPSTREAM_TIP_REGRESSED_READINESS_CAUSE);
        malformed.insert(OBSERVED_TIP_HEIGHT_KEY.to_owned(), "lower".to_owned());
        assert_eq!(decode_upstream_tip_regressed_metadata(&malformed), None);
    }

    #[cfg(feature = "grpc")]
    #[test]
    fn only_a_service_not_ready_refusal_names_the_regression() {
        let metadata = refusal_metadata(UPSTREAM_TIP_REGRESSED_READINESS_CAUSE);
        let refusal = crate::status_with_reason_and_metadata(
            ErrorReason::ServiceNotReady,
            "regressed",
            tonic_types::ErrorDetails::new(),
            metadata.clone(),
        );
        assert_eq!(upstream_tip_regressed_refusal(&refusal), Some(REGRESSED));
        let other = crate::status_with_reason_and_metadata(
            ErrorReason::NodeUnavailable,
            "node",
            tonic_types::ErrorDetails::new(),
            metadata,
        );
        assert_eq!(upstream_tip_regressed_refusal(&other), None);
        assert_eq!(
            upstream_tip_regressed_refusal(&Status::unavailable("bare")),
            None
        );
    }
}
