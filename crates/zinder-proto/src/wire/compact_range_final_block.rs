//! `CHAIN_EPOCH_PIN_UNAVAILABLE` metadata naming the final block of an
//! interrupted compact range.
//!
//! A native compact range that meets a changed block above its header epoch's
//! settled tip ends with `CHAIN_EPOCH_PIN_UNAVAILABLE`. Its `ErrorInfo`
//! metadata names that settled tip as the final block, in decimal height and
//! RPC byte-order hex. Every later epoch keeps the final block and the blocks
//! below it, so the blocks the stream sent at or below it are final, and any
//! block it sent above it may belong to a replaced branch.

use std::{collections::HashMap, hash::BuildHasher};

use thiserror::Error;
use zinder_core::{
    BlockHeight, BlockId,
    wire::{decode_rpc_block_hash_hex, encode_rpc_block_hash_hex},
};

/// Metadata key naming the final block's height.
pub const COMPACT_RANGE_FINAL_HEIGHT_KEY: &str = "final_height";
/// Metadata key naming the final block's hash in RPC byte order.
pub const COMPACT_RANGE_FINAL_BLOCK_HASH_KEY: &str = "final_block_hash";

/// A `CHAIN_EPOCH_PIN_UNAVAILABLE` status named a final block it could not
/// fully describe.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
#[non_exhaustive]
pub enum CompactRangeFinalBlockError {
    /// One of the two final-block keys is present without the other.
    #[error("ErrorInfo metadata {key} is missing")]
    MissingKey {
        /// Metadata key.
        key: &'static str,
    },
    /// A final-block value does not parse as the documented type.
    #[error("ErrorInfo metadata {key} is malformed")]
    MalformedValue {
        /// Metadata key.
        key: &'static str,
    },
}

/// Returns the `ErrorInfo.metadata` entries that name `final_block`.
#[must_use]
pub fn encode_compact_range_final_block(final_block: BlockId) -> [(String, String); 2] {
    [
        (
            COMPACT_RANGE_FINAL_HEIGHT_KEY.to_owned(),
            final_block.height.value().to_string(),
        ),
        (
            COMPACT_RANGE_FINAL_BLOCK_HASH_KEY.to_owned(),
            encode_rpc_block_hash_hex(final_block.hash),
        ),
    ]
}

/// Decodes the final block from a `CHAIN_EPOCH_PIN_UNAVAILABLE` status's
/// `ErrorInfo.metadata`.
///
/// Returns `Ok(None)` when neither key is present, as on a refused pin
/// before any block or on a server older than contract revision 17.
///
/// # Errors
///
/// Fails when only one key is present or a value does not parse.
pub fn decode_compact_range_final_block<Hasher: BuildHasher>(
    metadata: &HashMap<String, String, Hasher>,
) -> Result<Option<BlockId>, CompactRangeFinalBlockError> {
    let height = metadata.get(COMPACT_RANGE_FINAL_HEIGHT_KEY);
    let hash = metadata.get(COMPACT_RANGE_FINAL_BLOCK_HASH_KEY);
    let (height, hash) = match (height, hash) {
        (None, None) => return Ok(None),
        (Some(height), Some(hash)) => (height, hash),
        (None, Some(_)) => {
            return Err(CompactRangeFinalBlockError::MissingKey {
                key: COMPACT_RANGE_FINAL_HEIGHT_KEY,
            });
        }
        (Some(_), None) => {
            return Err(CompactRangeFinalBlockError::MissingKey {
                key: COMPACT_RANGE_FINAL_BLOCK_HASH_KEY,
            });
        }
    };
    let height = height
        .parse()
        .map_err(|_| CompactRangeFinalBlockError::MalformedValue {
            key: COMPACT_RANGE_FINAL_HEIGHT_KEY,
        })?;
    let hash = decode_rpc_block_hash_hex(hash).map_err(|_| {
        CompactRangeFinalBlockError::MalformedValue {
            key: COMPACT_RANGE_FINAL_BLOCK_HASH_KEY,
        }
    })?;
    Ok(Some(BlockId::new(BlockHeight::new(height), hash)))
}

#[cfg(test)]
mod tests {
    use zinder_core::BlockHash;

    use super::*;

    #[test]
    fn final_block_round_trips_through_error_info() -> Result<(), CompactRangeFinalBlockError> {
        let final_block = BlockId::new(BlockHeight::new(30), BlockHash::from_bytes([0xab; 32]));
        let metadata: HashMap<_, _> = encode_compact_range_final_block(final_block)
            .into_iter()
            .collect();

        assert_eq!(
            metadata
                .get(COMPACT_RANGE_FINAL_HEIGHT_KEY)
                .map(String::as_str),
            Some("30")
        );
        assert_eq!(
            decode_compact_range_final_block(&metadata)?,
            Some(final_block)
        );
        assert_eq!(decode_compact_range_final_block(&HashMap::new())?, None);
        Ok(())
    }

    #[test]
    fn a_partial_or_malformed_final_block_is_refused() {
        let height_only =
            HashMap::from([(COMPACT_RANGE_FINAL_HEIGHT_KEY.to_owned(), "30".to_owned())]);
        assert_eq!(
            decode_compact_range_final_block(&height_only),
            Err(CompactRangeFinalBlockError::MissingKey {
                key: COMPACT_RANGE_FINAL_BLOCK_HASH_KEY
            })
        );
        let bad_hash = HashMap::from([
            (COMPACT_RANGE_FINAL_HEIGHT_KEY.to_owned(), "30".to_owned()),
            (
                COMPACT_RANGE_FINAL_BLOCK_HASH_KEY.to_owned(),
                "not hex".to_owned(),
            ),
        ]);
        assert_eq!(
            decode_compact_range_final_block(&bad_hash),
            Err(CompactRangeFinalBlockError::MalformedValue {
                key: COMPACT_RANGE_FINAL_BLOCK_HASH_KEY
            })
        );
    }
}
