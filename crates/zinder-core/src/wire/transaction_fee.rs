use crate::{CanonicalTransactionFacts, TransactionFeeBasis};

/// Derives the lightwalletd `CompactTx.fee` for a transaction in a block
/// being indexed.
///
/// Indexing has no previous outputs, so the fee is known only where
/// [`TransactionFeeBasis::new`] needs no previous-output value. That is a
/// version 7 transaction that is not a coinbase, which states its fee whatever
/// inputs it spends, and an earlier transaction without transparent inputs,
/// whose fee the vendored `compact_formats.proto` defines as the shielded
/// value balances minus the transparent outputs.
///
/// The value is that fee when it fits the `uint32` field, and `None`
/// otherwise: for a coinbase, an earlier transaction with transparent inputs,
/// a transaction whose value flow Zinder does not read completely, a fee of
/// `2^32` zatoshis or more, or facts that give an impossible fee. The field is
/// optional in the protocol, so an unknown fee is left out rather than failing
/// the block.
///
/// Reference lightwalletd leaves `CompactTx.fee` unset for every transaction
/// (its `ToCompact` carries `Fee: 0, // TODO: calculate fees`), so the two
/// servers agree wherever this returns `None` and Zinder alone fills in the
/// fees the protocol says a server can provide.
#[must_use]
pub fn derive_lightwalletd_compact_fee(transaction: &CanonicalTransactionFacts) -> Option<u32> {
    let TransactionFeeBasis::Known { fee_zat } = TransactionFeeBasis::new(
        &transaction.public_facts,
        Some(transaction.intrinsic_value_balances),
        transaction
            .transparent_inputs
            .iter()
            .map(|input| input.spent_outpoint),
        transaction
            .transparent_outputs
            .iter()
            .map(|output| output.value_zat),
    )
    .ok()?
    else {
        return None;
    };
    u32::try_from(fee_zat).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        LockTime, SerializedBytesDigest, TransactionComponentCounts, TransactionId,
        TransactionIntrinsicValueBalances, TransactionPublicFacts, TransactionVersion,
        TransparentInputFact, TransparentLockHash, TransparentOutPoint, TransparentOutputFact,
        classify_privacy_shape,
    };

    fn transaction(
        balances: TransactionIntrinsicValueBalances,
        transparent_input_count: u32,
        transparent_output_values_zat: &[u64],
        is_coinbase: bool,
    ) -> CanonicalTransactionFacts {
        let counts = TransactionComponentCounts {
            transparent_input_count,
            transparent_output_count: u32::try_from(transparent_output_values_zat.len())
                .unwrap_or(u32::MAX),
            ..TransactionComponentCounts::EMPTY
        };
        CanonicalTransactionFacts {
            public_facts: TransactionPublicFacts {
                transaction_id: TransactionId::from_bytes([9; 32]),
                auth_digest: None,
                wtxid: None,
                version: TransactionVersion::V5,
                consensus_branch_id: None,
                lock_time: LockTime::Unlocked,
                expiry_height: None,
                size_bytes: 0,
                counts,
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                privacy_shape: classify_privacy_shape(counts, is_coinbase, TransactionVersion::V5),
                is_coinbase,
                unsupported_sections: Vec::new(),
                explicit_fee_zat: None,
            },
            serialized_bytes_digest: SerializedBytesDigest::from_bytes([0; 32]),
            intrinsic_value_balances: balances,
            transparent_inputs: (0..transparent_input_count)
                .map(|input_index| {
                    TransparentInputFact::new(
                        input_index,
                        TransparentOutPoint::new(TransactionId::from_bytes([1; 32]), input_index),
                    )
                })
                .collect(),
            transparent_outputs: transparent_output_values_zat
                .iter()
                .zip(0_u32..)
                .map(|(value_zat, output_index)| {
                    TransparentOutputFact::new(
                        output_index,
                        *value_zat,
                        Vec::new(),
                        TransparentLockHash::from_bytes([2; 32]),
                    )
                })
                .collect(),
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        }
    }

    #[test]
    fn compact_fee_uses_signed_balances_and_all_outputs() {
        let balances = TransactionIntrinsicValueBalances::new(-11, 30, -5, 50);
        assert_eq!(
            derive_lightwalletd_compact_fee(&transaction(balances, 0, &[12, 20], false)),
            Some(32)
        );
    }

    #[test]
    fn compact_fee_respects_the_unsigned_wire_range() {
        let balances = TransactionIntrinsicValueBalances::new(0, 0, 0, i64::from(u32::MAX) + 1);
        assert_eq!(
            derive_lightwalletd_compact_fee(&transaction(balances, 0, &[], false)),
            None
        );
        assert_eq!(
            derive_lightwalletd_compact_fee(&transaction(balances, 0, &[1], false)),
            Some(u32::MAX)
        );
        assert_eq!(
            derive_lightwalletd_compact_fee(&transaction(
                balances,
                0,
                &[u64::from(u32::MAX) + 1],
                false
            )),
            Some(0)
        );
    }

    #[test]
    fn compact_fee_is_absent_without_input_values_or_for_a_coinbase() {
        let balances = TransactionIntrinsicValueBalances::new(0, 100, 0, 0);
        assert_eq!(
            derive_lightwalletd_compact_fee(&transaction(balances, 1, &[10], false)),
            None
        );
        assert_eq!(
            derive_lightwalletd_compact_fee(&transaction(balances, 0, &[10], true)),
            None
        );
    }

    #[test]
    fn compact_fee_is_the_stated_fee_of_a_version_7_spend_and_absent_for_its_coinbase() {
        let balances = TransactionIntrinsicValueBalances::new(0, 100, 0, 0);
        let mut spend = transaction(balances, 2, &[10], false);
        spend.public_facts.version = TransactionVersion::V7;
        spend.public_facts.explicit_fee_zat = Some(1_200);
        assert_eq!(derive_lightwalletd_compact_fee(&spend), Some(1_200));

        // A version 7 coinbase has no coinbase input and states no fee.
        let mut coinbase = transaction(balances, 0, &[10], true);
        coinbase.public_facts.version = TransactionVersion::V7;
        assert_eq!(derive_lightwalletd_compact_fee(&coinbase), None);
    }

    #[test]
    fn compact_fee_covers_a_pre_overwinter_version_above_two() {
        let balances = TransactionIntrinsicValueBalances::new(6_000, 0, 0, 0);
        let mut pre_overwinter = transaction(balances, 0, &[1_000], false);
        pre_overwinter.public_facts.version = TransactionVersion::Unsupported {
            effective_version: 3,
            version_group_id: None,
        };
        pre_overwinter.public_facts.unsupported_sections =
            vec![crate::UnsupportedSection::FutureVersionHeader];
        assert_eq!(
            derive_lightwalletd_compact_fee(&pre_overwinter),
            Some(5_000)
        );

        pre_overwinter.public_facts.version = TransactionVersion::Unsupported {
            effective_version: 7,
            version_group_id: Some(0x26A7_270A),
        };
        assert_eq!(derive_lightwalletd_compact_fee(&pre_overwinter), None);
    }

    #[test]
    fn compact_fee_is_absent_for_an_impossible_fee() {
        let balances = TransactionIntrinsicValueBalances::new(0, 0, 0, 0);
        assert_eq!(
            derive_lightwalletd_compact_fee(&transaction(balances, 0, &[u64::MAX], false)),
            None
        );
    }
}
