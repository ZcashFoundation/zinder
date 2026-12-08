//! Node-sourced transaction values.
//!
//! Byte-oriented entry points that decode one serialized transaction through
//! [`crate::decode`] and return its public facts in Zinder vocabulary.

use zinder_core::{BlockHeight, NetworkUpgradeActivations};

use crate::{
    SourceError,
    decode::{DecodeError, TransactionPublicFactSet, decode_transaction},
};

/// Parses scalar and ordered transparent facts from one serialized transaction.
///
/// The activation table resolves the consensus branch ID for mined version 3
/// and 4 transactions, whose headers omit it.
pub fn parse_transaction_public_fact_set(
    raw_transaction_bytes: &[u8],
    mined_height: Option<BlockHeight>,
    activations: &NetworkUpgradeActivations,
) -> Result<TransactionPublicFactSet, SourceError> {
    decode_transaction(raw_transaction_bytes)
        .map_err(transaction_source_error)?
        .public_fact_set(mined_height, activations)
        .map_err(transaction_source_error)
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

    use super::{SourceError, parse_transaction_public_fact_set};

    #[test]
    fn fact_set_parse_names_trailing_bytes_and_keeps_decoder_reasons() {
        let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        // A version-1 transaction with no inputs or outputs, then one byte.
        let trailing = [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let trailing_reason = "transaction parser consumed 10 of 11 bytes".to_owned();
        assert!(matches!(
            parse_transaction_public_fact_set(&trailing, None, &activations),
            Err(SourceError::RawTransactionParseFailed { reason }) if reason == trailing_reason
        ));
        assert!(matches!(
            parse_transaction_public_fact_set(&trailing[..9], None, &activations),
            Err(SourceError::RawTransactionParseFailed { reason }) if reason.starts_with("io error")
        ));
    }
}
