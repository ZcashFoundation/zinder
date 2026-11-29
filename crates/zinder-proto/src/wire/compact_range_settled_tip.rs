//! `CHAIN_EPOCH_PIN_UNAVAILABLE` metadata naming the settlement cutoff of an
//! interrupted compact range.
//!
//! A native compact-block range that meets a changed block above its header
//! epoch's settled tip ends with `CHAIN_EPOCH_PIN_UNAVAILABLE`. Its
//! `ErrorInfo` metadata reports that settled tip, in decimal height and RPC
//! byte-order hex. The tip is a settlement cutoff, not the last block sent:
//! every later epoch keeps it and every block below it, so the blocks the
//! stream sent at or below it stay valid, and any block it sent above it may
//! belong to a replaced branch.

use std::{collections::HashMap, hash::BuildHasher};

use thiserror::Error;
use zinder_core::{
    BlockHeight, BlockId,
    wire::{decode_rpc_block_hash_hex, encode_rpc_block_hash_hex},
};

/// Metadata key naming the header epoch's settled tip height.
pub const COMPACT_RANGE_SETTLED_TIP_HEIGHT_KEY: &str = "settled_tip_height";
/// Metadata key naming the header epoch's settled tip hash in RPC byte
/// order.
pub const COMPACT_RANGE_SETTLED_TIP_HASH_KEY: &str = "settled_tip_hash";

/// A `CHAIN_EPOCH_PIN_UNAVAILABLE` status reported a settled tip it could not
/// fully describe.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
#[non_exhaustive]
pub enum CompactRangeSettledTipError {
    /// One of the two settled-tip keys is present without the other.
    #[error("ErrorInfo metadata {key} is missing")]
    MissingKey {
        /// Metadata key.
        key: &'static str,
    },
    /// A settled-tip value does not parse as the documented type.
    #[error("ErrorInfo metadata {key} is malformed")]
    MalformedValue {
        /// Metadata key.
        key: &'static str,
    },
}

/// Returns the `ErrorInfo.metadata` entries that name `settled_tip`.
#[must_use]
pub fn encode_compact_range_settled_tip(settled_tip: BlockId) -> [(String, String); 2] {
    [
        (
            COMPACT_RANGE_SETTLED_TIP_HEIGHT_KEY.to_owned(),
            settled_tip.height.value().to_string(),
        ),
        (
            COMPACT_RANGE_SETTLED_TIP_HASH_KEY.to_owned(),
            encode_rpc_block_hash_hex(settled_tip.hash),
        ),
    ]
}

/// Decodes the settled tip from a `CHAIN_EPOCH_PIN_UNAVAILABLE` status's
/// `ErrorInfo.metadata`.
///
/// Returns `Ok(None)` when neither key is present, as on a refused pin
/// before any block or on a server older than contract revision 17.
///
/// # Errors
///
/// Fails when only one key is present or a value does not parse.
pub fn decode_compact_range_settled_tip<Hasher: BuildHasher>(
    metadata: &HashMap<String, String, Hasher>,
) -> Result<Option<BlockId>, CompactRangeSettledTipError> {
    let height = metadata.get(COMPACT_RANGE_SETTLED_TIP_HEIGHT_KEY);
    let hash = metadata.get(COMPACT_RANGE_SETTLED_TIP_HASH_KEY);
    let (height, hash) = match (height, hash) {
        (None, None) => return Ok(None),
        (Some(height), Some(hash)) => (height, hash),
        (None, Some(_)) => {
            return Err(CompactRangeSettledTipError::MissingKey {
                key: COMPACT_RANGE_SETTLED_TIP_HEIGHT_KEY,
            });
        }
        (Some(_), None) => {
            return Err(CompactRangeSettledTipError::MissingKey {
                key: COMPACT_RANGE_SETTLED_TIP_HASH_KEY,
            });
        }
    };
    let height = height
        .parse()
        .map_err(|_| CompactRangeSettledTipError::MalformedValue {
            key: COMPACT_RANGE_SETTLED_TIP_HEIGHT_KEY,
        })?;
    let hash = decode_rpc_block_hash_hex(hash).map_err(|_| {
        CompactRangeSettledTipError::MalformedValue {
            key: COMPACT_RANGE_SETTLED_TIP_HASH_KEY,
        }
    })?;
    Ok(Some(BlockId::new(BlockHeight::new(height), hash)))
}

#[cfg(test)]
mod tests {
    use zinder_core::BlockHash;

    use super::*;

    #[test]
    fn settled_tip_round_trips_through_error_info() -> Result<(), CompactRangeSettledTipError> {
        let settled_tip = BlockId::new(BlockHeight::new(30), BlockHash::from_bytes([0xab; 32]));
        let metadata: HashMap<_, _> = encode_compact_range_settled_tip(settled_tip)
            .into_iter()
            .collect();

        assert_eq!(
            metadata
                .get(COMPACT_RANGE_SETTLED_TIP_HEIGHT_KEY)
                .map(String::as_str),
            Some("30")
        );
        assert_eq!(
            decode_compact_range_settled_tip(&metadata)?,
            Some(settled_tip)
        );
        assert_eq!(decode_compact_range_settled_tip(&HashMap::new())?, None);
        Ok(())
    }

    #[test]
    fn a_partial_or_malformed_settled_tip_is_refused() {
        let height_only = HashMap::from([(
            COMPACT_RANGE_SETTLED_TIP_HEIGHT_KEY.to_owned(),
            "30".to_owned(),
        )]);
        assert_eq!(
            decode_compact_range_settled_tip(&height_only),
            Err(CompactRangeSettledTipError::MissingKey {
                key: COMPACT_RANGE_SETTLED_TIP_HASH_KEY
            })
        );
        let bad_hash = HashMap::from([
            (
                COMPACT_RANGE_SETTLED_TIP_HEIGHT_KEY.to_owned(),
                "30".to_owned(),
            ),
            (
                COMPACT_RANGE_SETTLED_TIP_HASH_KEY.to_owned(),
                "not hex".to_owned(),
            ),
        ]);
        assert_eq!(
            decode_compact_range_settled_tip(&bad_hash),
            Err(CompactRangeSettledTipError::MalformedValue {
                key: COMPACT_RANGE_SETTLED_TIP_HASH_KEY
            })
        );
    }
}
