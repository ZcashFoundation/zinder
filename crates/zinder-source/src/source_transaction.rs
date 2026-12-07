//! Node-sourced transaction values.
//!
//! Byte-oriented entry points that decode one serialized transaction through
//! [`crate::decode`] and return its public facts in Zinder vocabulary.

use zinder_core::{BlockHeight, NetworkUpgradeActivations, TransactionPublicFacts};

use crate::{
    SourceError,
    decode::{DecodeError, DecodedTransaction, TransactionPublicFactSet, decode_transaction},
};

/// Parses every public transaction fact the explorer plane renders.
///
/// Single source of truth for transaction parsing across ingest, mempool
/// hydration, and the explorer read path per
/// [ADR-0018](../../../docs/adrs/0018-transaction-facts-status-and-broadcast.md). The
/// `activations` table resolves the consensus branch ID for v3/v4
/// transactions whose header omits it; v5+ transactions carry the branch ID
/// in their header.
///
/// The transaction ID comes from the decode: `SHA256d` of the bytes before
/// version 5 and the ZIP-244 `txid_digest` from version 5.
pub fn parse_transaction_public_facts(
    raw_transaction_bytes: &[u8],
    mined_height: Option<BlockHeight>,
    activations: &NetworkUpgradeActivations,
) -> Result<TransactionPublicFacts, SourceError> {
    decode_whole_transaction(raw_transaction_bytes)?
        .public_facts(mined_height, activations)
        .map_err(transaction_source_error)
}

/// Parses scalar and ordered transparent facts from one serialized transaction.
pub fn parse_transaction_public_fact_set(
    raw_transaction_bytes: &[u8],
    mined_height: Option<BlockHeight>,
    activations: &NetworkUpgradeActivations,
) -> Result<TransactionPublicFactSet, SourceError> {
    decode_whole_transaction(raw_transaction_bytes)?
        .public_fact_set(mined_height, activations)
        .map_err(transaction_source_error)
}

fn decode_whole_transaction(
    raw_transaction_bytes: &[u8],
) -> Result<DecodedTransaction, SourceError> {
    decode_transaction(raw_transaction_bytes).map_err(transaction_source_error)
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "every decode refusal without its own source variant keeps the decoder's description"
)]
fn transaction_source_error(error: DecodeError) -> SourceError {
    match error {
        DecodeError::ComponentIndexOverflow { component } => {
            SourceError::TransactionComponentIndexOverflow { component }
        }
        DecodeError::TrailingBytes {
            consumed_byte_count,
            total_byte_count,
        } => SourceError::RawTransactionParseFailed {
            reason: format!(
                "transaction parser consumed {consumed_byte_count} of {total_byte_count} bytes"
            ),
        },
        other => SourceError::RawTransactionParseFailed {
            reason: other.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use zinder_core::{Network, NetworkUpgradeActivations};

    use super::{SourceError, parse_transaction_public_fact_set, parse_transaction_public_facts};

    #[test]
    fn byte_entry_points_name_trailing_bytes_and_keep_decoder_reasons() {
        let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        // A version-1 transaction with no inputs or outputs, then one byte.
        let trailing = [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let trailing_reason = "transaction parser consumed 10 of 11 bytes".to_owned();
        assert!(matches!(
            parse_transaction_public_facts(&trailing, None, &activations),
            Err(SourceError::RawTransactionParseFailed { reason }) if reason == trailing_reason
        ));
        assert!(matches!(
            parse_transaction_public_fact_set(&trailing, None, &activations),
            Err(SourceError::RawTransactionParseFailed { reason }) if reason == trailing_reason
        ));
        assert!(matches!(
            parse_transaction_public_facts(&trailing[..9], None, &activations),
            Err(SourceError::RawTransactionParseFailed { reason }) if reason.starts_with("io error")
        ));
    }
}
