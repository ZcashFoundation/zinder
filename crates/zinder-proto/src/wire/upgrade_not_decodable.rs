//! `upgrade_not_decodable` readiness-refusal metadata codec.
//!
//! While the canonical writer holds below a block it cannot decode, a server
//! refuses the calls that answer with the chain tip with `SERVICE_NOT_READY`.
//! Its `ErrorInfo.metadata` names the readiness cause, the first block the
//! writer cannot decode, and the consensus branch the node activates there.
//! When the writer refused a transaction format or bundle rather than a
//! consensus branch, it also names that transaction's version.

use std::{collections::HashMap, hash::BuildHasher};

#[cfg(feature = "grpc")]
use tonic::Status;
#[cfg(feature = "grpc")]
use tonic_types::StatusExt as _;
use zinder_core::{
    ConsensusBranchId,
    wire::{decode_branch_id_hex, encode_branch_id_hex},
};

#[cfg(feature = "grpc")]
use crate::error_policy::ZINDER_ERROR_DOMAIN;
#[cfg(feature = "grpc")]
use crate::v1::ops::ErrorReason;
use crate::v1::ops::UpgradeNotDecodableDetail;

/// `SERVICE_NOT_READY` metadata key naming the stable readiness cause.
pub const READINESS_CAUSE_KEY: &str = "readiness_cause";
/// Readiness cause of a writer held below a block it cannot decode.
pub const UPGRADE_NOT_DECODABLE_READINESS_CAUSE: &str = "upgrade_not_decodable";
const UNDECODABLE_HEIGHT_KEY: &str = "undecodable_height";
const CONSENSUS_BRANCH_ID_KEY: &str = "consensus_branch_id";
const TRANSACTION_VERSION_KEY: &str = "transaction_version";

/// Returns the `ErrorInfo.metadata` entries that name `park` on an
/// `upgrade_not_decodable` refusal, next to its readiness cause.
#[must_use]
pub fn encode_upgrade_not_decodable_metadata(
    park: UpgradeNotDecodableDetail,
) -> Vec<(String, String)> {
    let mut metadata = vec![
        (UNDECODABLE_HEIGHT_KEY.to_owned(), park.height.to_string()),
        (
            CONSENSUS_BRANCH_ID_KEY.to_owned(),
            encode_branch_id_hex(ConsensusBranchId::new(park.consensus_branch_id)),
        ),
    ];
    if let Some(version) = park.transaction_version {
        metadata.push((TRANSACTION_VERSION_KEY.to_owned(), version.to_string()));
    }
    metadata
}

/// Decodes the held block from the `ErrorInfo.metadata` of a refusal whose
/// readiness cause is `upgrade_not_decodable`.
///
/// Returns `None` for another readiness cause, or when the height or the
/// consensus branch is missing or malformed. A missing or malformed
/// transaction version decodes as `None`, because the hold stands without it.
#[must_use]
pub fn decode_upgrade_not_decodable_metadata<Hasher: BuildHasher>(
    metadata: &HashMap<String, String, Hasher>,
) -> Option<UpgradeNotDecodableDetail> {
    if metadata.get(READINESS_CAUSE_KEY).map(String::as_str)
        != Some(UPGRADE_NOT_DECODABLE_READINESS_CAUSE)
    {
        return None;
    }
    let height = metadata.get(UNDECODABLE_HEIGHT_KEY)?.parse().ok()?;
    let branch_id = decode_branch_id_hex(metadata.get(CONSENSUS_BRANCH_ID_KEY)?).ok()?;
    let transaction_version = metadata
        .get(TRANSACTION_VERSION_KEY)
        .and_then(|version| version.parse().ok());
    Some(UpgradeNotDecodableDetail {
        height,
        consensus_branch_id: branch_id.value(),
        transaction_version,
    })
}

/// Returns the held block a `SERVICE_NOT_READY` status names when the server
/// refused because its canonical writer holds below a block it cannot decode.
///
/// A composing runtime, such as the Explorer or a compatibility adapter,
/// reads the hold of the `WalletQuery` it calls this way.
#[cfg(feature = "grpc")]
#[must_use]
pub fn upgrade_not_decodable_refusal(status: &Status) -> Option<UpgradeNotDecodableDetail> {
    status
        .get_error_details()
        .error_info()
        .filter(|error_info| {
            error_info.domain == ZINDER_ERROR_DOMAIN
                && error_info.reason == ErrorReason::ServiceNotReady.as_str_name()
        })
        .and_then(|error_info| decode_upgrade_not_decodable_metadata(&error_info.metadata))
}

#[cfg(test)]
mod tests {
    use super::*;

    const HELD: UpgradeNotDecodableDetail = UpgradeNotDecodableDetail {
        height: 3_146_400,
        consensus_branch_id: 0x0a1b_2c3d,
        transaction_version: None,
    };

    const HELD_AT_VERSION_7: UpgradeNotDecodableDetail = UpgradeNotDecodableDetail {
        height: 3_146_400,
        consensus_branch_id: 0x42e1_3092,
        transaction_version: Some(7),
    };

    fn refusal_metadata_for(
        park: UpgradeNotDecodableDetail,
        readiness_cause: &str,
    ) -> HashMap<String, String> {
        encode_upgrade_not_decodable_metadata(park)
            .into_iter()
            .chain([(READINESS_CAUSE_KEY.to_owned(), readiness_cause.to_owned())])
            .collect()
    }

    fn refusal_metadata(readiness_cause: &str) -> HashMap<String, String> {
        refusal_metadata_for(HELD, readiness_cause)
    }

    #[test]
    fn held_block_round_trips_through_refusal_metadata() {
        let metadata = refusal_metadata(UPGRADE_NOT_DECODABLE_READINESS_CAUSE);
        assert_eq!(
            metadata.get("consensus_branch_id").map(String::as_str),
            Some("0a1b2c3d")
        );
        assert_eq!(metadata.get("transaction_version"), None);
        assert_eq!(decode_upgrade_not_decodable_metadata(&metadata), Some(HELD));
    }

    #[test]
    fn refused_transaction_version_round_trips_through_refusal_metadata() {
        let mut metadata =
            refusal_metadata_for(HELD_AT_VERSION_7, UPGRADE_NOT_DECODABLE_READINESS_CAUSE);
        assert_eq!(
            metadata.get("transaction_version").map(String::as_str),
            Some("7")
        );
        assert_eq!(
            decode_upgrade_not_decodable_metadata(&metadata),
            Some(HELD_AT_VERSION_7)
        );
        metadata.insert("transaction_version".to_owned(), "seven".to_owned());
        assert_eq!(
            decode_upgrade_not_decodable_metadata(&metadata),
            Some(UpgradeNotDecodableDetail {
                transaction_version: None,
                ..HELD_AT_VERSION_7
            })
        );
    }

    #[test]
    fn another_readiness_cause_or_a_malformed_branch_names_no_hold() {
        assert_eq!(
            decode_upgrade_not_decodable_metadata(&refusal_metadata("node_unavailable")),
            None
        );
        let mut malformed = refusal_metadata(UPGRADE_NOT_DECODABLE_READINESS_CAUSE);
        malformed.insert("consensus_branch_id".to_owned(), "branch".to_owned());
        assert_eq!(decode_upgrade_not_decodable_metadata(&malformed), None);
    }

    #[cfg(feature = "grpc")]
    #[test]
    fn only_a_service_not_ready_refusal_names_the_hold() {
        let metadata = refusal_metadata(UPGRADE_NOT_DECODABLE_READINESS_CAUSE);
        let refusal = crate::status_with_reason_and_metadata(
            ErrorReason::ServiceNotReady,
            "held",
            tonic_types::ErrorDetails::new(),
            metadata.clone(),
        );
        assert_eq!(upgrade_not_decodable_refusal(&refusal), Some(HELD));
        let other = crate::status_with_reason_and_metadata(
            ErrorReason::NodeUnavailable,
            "node",
            tonic_types::ErrorDetails::new(),
            metadata,
        );
        assert_eq!(upgrade_not_decodable_refusal(&other), None);
        assert_eq!(
            upgrade_not_decodable_refusal(&Status::unavailable("bare")),
            None
        );
    }
}
