//! Node-sourced transaction values.
//!
//! Byte-oriented entry points that decode one serialized transaction through
//! [`crate::decode`] and return its public facts in Zinder vocabulary.

use zinder_core::{BlockHeight, NetworkUpgradeActivations};

use crate::{
    SourceError,
    decode::{DecodeError, TransactionPublicFactSet, decode_transaction},
};

/// Parses scalar and ordered transparent facts from one serialized unmined
/// transaction without consulting a network-upgrade activation table.
///
/// Unmined transactions have no block height, so version 5 and later
/// transactions read their consensus branch ID from the transaction header,
/// while earlier versions carry `None`.
///
/// # Errors
///
/// Returns [`SourceError::RawTransactionParseFailed`] or
/// [`SourceError::TransactionComponentIndexOverflow`] when the transaction
/// bytes cannot be decoded into a public fact set.
pub fn parse_unmined_transaction_public_fact_set(
    raw_transaction_bytes: &[u8],
) -> Result<TransactionPublicFactSet, SourceError> {
    decode_transaction(raw_transaction_bytes)
        .map_err(transaction_source_error)?
        .unmined_public_fact_set()
        .map_err(transaction_source_error)
}

/// Parses scalar and ordered transparent facts from one serialized transaction.
///
/// The activation table resolves the consensus branch ID for mined version 3
/// and 4 transactions, whose headers omit it.
///
/// # Errors
///
/// Returns [`SourceError::RawTransactionParseFailed`] or
/// [`SourceError::TransactionComponentIndexOverflow`] when the transaction
/// bytes cannot be decoded into a public fact set.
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
    use zinder_core::{BlockHeight, Network, NetworkUpgradeActivations};
    use zinder_testkit::{
        NU8_ACTIVATION_HEIGHT, Nu8RegtestChain, sample_regtest_upgrade_activations,
    };

    use super::{
        SourceError, parse_transaction_public_fact_set, parse_unmined_transaction_public_fact_set,
    };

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
            parse_unmined_transaction_public_fact_set(&trailing),
            Err(SourceError::RawTransactionParseFailed { reason }) if reason == trailing_reason
        ));
        assert!(matches!(
            parse_transaction_public_fact_set(&trailing[..9], None, &activations),
            Err(SourceError::RawTransactionParseFailed { reason }) if reason.starts_with("io error")
        ));
        assert!(matches!(
            parse_unmined_transaction_public_fact_set(&trailing[..9]),
            Err(SourceError::RawTransactionParseFailed { reason }) if reason.starts_with("io error")
        ));
    }

    #[test]
    fn unmined_fact_set_parse_matches_heightless_parse_across_pre_nu8_and_nu8() -> eyre::Result<()>
    {
        let pre_nu8_activations = sample_regtest_upgrade_activations();
        let empty_activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        let chain = Nu8RegtestChain::load()?;

        // Pre-NU8 v1 transaction: no branch ID without a mined height.
        let legacy = [1, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let unmined_legacy = parse_unmined_transaction_public_fact_set(&legacy)?;
        assert_eq!(
            unmined_legacy,
            parse_transaction_public_fact_set(&legacy, None, &pre_nu8_activations)?
        );
        assert_eq!(
            unmined_legacy,
            parse_transaction_public_fact_set(&legacy, None, &empty_activations)?
        );
        assert_eq!(unmined_legacy.public_facts.consensus_branch_id, None);

        // Pre-NU8 v5 and NU8 v7 fixture transactions read branch IDs from their headers.
        for (height, tx_index) in [
            (BlockHeight::new(2), 0),
            (BlockHeight::new(NU8_ACTIVATION_HEIGHT.value() + 1), 1),
        ] {
            let raw = chain.transaction_bytes(height, tx_index)?;
            let unmined = parse_unmined_transaction_public_fact_set(&raw)?;
            assert_eq!(
                unmined,
                parse_transaction_public_fact_set(&raw, None, chain.activations())?
            );
            assert_eq!(
                unmined,
                parse_transaction_public_fact_set(&raw, None, &empty_activations)?
            );
            assert!(unmined.public_facts.consensus_branch_id.is_some());
        }
        Ok(())
    }
}
