use prost::Message;

use crate::CanonicalFeeFacts;

/// Derives the lightwalletd `CompactTx.fee` from the canonical fee facts of a
/// transaction in a block being indexed.
///
/// Indexing has no previous outputs, so the fee is known only where
/// [`crate::TransactionFeeBasis::new`] needs no previous-output value. That is a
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
pub fn derive_lightwalletd_compact_fee(fee_facts: CanonicalFeeFacts) -> Option<u32> {
    u32::try_from(fee_facts.paid_fee_zat?).ok()
}

#[derive(Clone, PartialEq, Message)]
struct FeeRecord {
    // Tag 1 previously persisted `logical_actions`; reserved after ADR-0028
    // removed schedule-dependent action counts from canonical fee records.
    #[prost(uint64, optional, tag = "2")]
    paid_fee_zat: Option<u64>,
    #[prost(uint64, optional, tag = "3")]
    burned_zat: Option<u64>,
    #[prost(message, repeated, tag = "4")]
    pool_deltas: Vec<PoolDeltaRecord>,
}

#[derive(Clone, Copy, PartialEq, Message)]
struct PoolDeltaRecord {
    #[prost(uint32, tag = "1")]
    pool: u32,
    #[prost(sint64, optional, tag = "2")]
    delta_zat: Option<i64>,
}

/// Encodes the fee facts in canonical pool order. Replay and supplement
/// readers compare the bytes with the facts derived from the transaction,
/// including every presence bit and pool identifier.
#[must_use]
pub fn encode_canonical_fee_facts(facts: CanonicalFeeFacts) -> Vec<u8> {
    FeeRecord {
        paid_fee_zat: facts.paid_fee_zat,
        burned_zat: facts.burned_zat,
        pool_deltas: facts
            .pool_deltas()
            .map(|(pool, delta_zat)| PoolDeltaRecord {
                pool: u32::from(pool as u8),
                delta_zat,
            })
            .collect(),
    }
    .encode_to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        LockTime, TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
        TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentOutPoint,
        TransparentOutputFact, classify_privacy_shape,
    };

    /// The parts of a transaction's canonical facts that fee facts read.
    struct FeeFixture {
        public_facts: TransactionPublicFacts,
        intrinsic_value_balances: TransactionIntrinsicValueBalances,
        transparent_inputs: Vec<TransparentInputFact>,
        transparent_outputs: Vec<TransparentOutputFact>,
    }

    impl FeeFixture {
        fn fee_facts(&self) -> CanonicalFeeFacts {
            CanonicalFeeFacts::new(
                &self.public_facts,
                self.intrinsic_value_balances,
                &self.transparent_inputs,
                false,
                &self.transparent_outputs,
            )
        }
    }

    fn transaction(
        balances: TransactionIntrinsicValueBalances,
        transparent_input_count: u32,
        transparent_output_values_zat: &[u64],
        is_coinbase: bool,
    ) -> FeeFixture {
        let counts = TransactionComponentCounts {
            transparent_input_count,
            transparent_output_count: u32::try_from(transparent_output_values_zat.len())
                .unwrap_or(u32::MAX),
            ..TransactionComponentCounts::EMPTY
        };
        FeeFixture {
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
                zip233_amount_zat: None,
            },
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
                    TransparentOutputFact::script(output_index, *value_zat, Vec::new())
                })
                .collect(),
        }
    }

    #[test]
    fn canonical_fees_keep_wide_amounts_and_pool_directions() {
        use crate::TransactionValuePool::{Ironwood, Orchard, Sapling, Sprout, Transparent};

        let wide = i64::from(u32::MAX) + 1;
        let mut tx = transaction(
            TransactionIntrinsicValueBalances::new(-8, wide, 28, 0),
            0,
            &[20],
            false,
        );
        tx.public_facts.counts.transparent_output_size_bytes = 35;
        let facts = tx.fee_facts();
        assert_eq!(facts.paid_fee_zat, Some(u64::from(u32::MAX) + 1));
        assert_eq!(derive_lightwalletd_compact_fee(tx.fee_facts()), None);
        assert_eq!(facts.burned_zat, Some(0));
        assert_eq!(
            facts.pool_deltas().collect::<Vec<_>>(),
            [
                (Transparent, Some(20)),
                (Sprout, Some(8)),
                (Sapling, Some(-wide)),
                (Orchard, Some(-28)),
                (Ironwood, Some(0))
            ]
        );
    }

    #[test]
    fn fee_facts_distinguish_zero_unknown_and_unresolved_inputs() -> eyre::Result<()> {
        let mut tx = transaction(TransactionIntrinsicValueBalances::default(), 1, &[], false);
        tx.public_facts.counts.transparent_legacy_input_size_bytes = 151;
        let pending = tx.fee_facts();
        assert_eq!(pending.paid_fee_zat, None);
        assert_eq!(pending.burned_zat, Some(0));
        assert_eq!(
            pending.pool_deltas().next(),
            Some((crate::TransactionValuePool::Transparent, None))
        );
        tx.public_facts.version = TransactionVersion::V7;
        tx.public_facts.explicit_fee_zat = Some(0);
        tx.public_facts.zip233_amount_zat = Some(100);
        let encoded = encode_canonical_fee_facts(tx.fee_facts());
        let record = FeeRecord::decode(encoded.as_slice())?;
        assert_eq!(record.paid_fee_zat, Some(0));
        assert_eq!(record.burned_zat, Some(100));
        assert_eq!(
            record
                .pool_deltas
                .iter()
                .map(|delta| (delta.pool, delta.delta_zat))
                .collect::<Vec<_>>(),
            [
                (1, None),
                (2, Some(0)),
                (3, Some(0)),
                (4, Some(0)),
                (5, Some(0))
            ]
        );

        tx.public_facts.version = TransactionVersion::V5;
        tx.public_facts.explicit_fee_zat = None;
        tx.public_facts.zip233_amount_zat = None;
        tx.public_facts.unsupported_sections =
            vec![crate::UnsupportedSection::FutureShieldedProtocol];
        let unknown = tx.fee_facts();
        assert_eq!(unknown.paid_fee_zat, None);
        assert_eq!(unknown.burned_zat, None);
        assert!(unknown.pool_deltas().all(|(_, delta)| delta.is_none()));
        Ok(())
    }

    #[test]
    fn compact_fee_uses_signed_balances_and_all_outputs() {
        let balances = TransactionIntrinsicValueBalances::new(-11, 30, -5, 50);
        assert_eq!(
            derive_lightwalletd_compact_fee(transaction(balances, 0, &[12, 20], false).fee_facts()),
            Some(32)
        );
    }

    #[test]
    fn compact_fee_respects_the_unsigned_wire_range() {
        let balances = TransactionIntrinsicValueBalances::new(0, 0, 0, i64::from(u32::MAX) + 1);
        assert_eq!(
            derive_lightwalletd_compact_fee(transaction(balances, 0, &[], false).fee_facts()),
            None
        );
        assert_eq!(
            derive_lightwalletd_compact_fee(transaction(balances, 0, &[1], false).fee_facts()),
            Some(u32::MAX)
        );
        assert_eq!(
            derive_lightwalletd_compact_fee(
                transaction(balances, 0, &[u64::from(u32::MAX) + 1], false).fee_facts()
            ),
            Some(0)
        );
    }

    #[test]
    fn compact_fee_is_absent_without_input_values_or_for_a_coinbase() {
        let balances = TransactionIntrinsicValueBalances::new(0, 100, 0, 0);
        assert_eq!(
            derive_lightwalletd_compact_fee(transaction(balances, 1, &[10], false).fee_facts()),
            None
        );
        assert_eq!(
            derive_lightwalletd_compact_fee(transaction(balances, 0, &[10], true).fee_facts()),
            None
        );
    }

    #[test]
    fn compact_fee_is_the_stated_fee_of_a_version_7_spend_and_absent_for_its_coinbase() {
        let balances = TransactionIntrinsicValueBalances::new(0, 100, 0, 0);
        let mut spend = transaction(balances, 2, &[10], false);
        spend.public_facts.version = TransactionVersion::V7;
        spend.public_facts.explicit_fee_zat = Some(1_200);
        spend.public_facts.zip233_amount_zat = Some(100);
        assert_eq!(
            derive_lightwalletd_compact_fee(spend.fee_facts()),
            Some(1_200)
        );

        // A version 7 coinbase has no coinbase input and states no fee.
        let mut coinbase = transaction(balances, 0, &[10], true);
        coinbase.public_facts.version = TransactionVersion::V7;
        assert_eq!(derive_lightwalletd_compact_fee(coinbase.fee_facts()), None);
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
            derive_lightwalletd_compact_fee(pre_overwinter.fee_facts()),
            Some(5_000)
        );

        pre_overwinter.public_facts.version = TransactionVersion::Unsupported {
            effective_version: 7,
            version_group_id: Some(0x26A7_270A),
        };
        assert_eq!(
            derive_lightwalletd_compact_fee(pre_overwinter.fee_facts()),
            None
        );
    }

    #[test]
    fn compact_fee_is_absent_for_an_impossible_fee() {
        let balances = TransactionIntrinsicValueBalances::new(0, 0, 0, 0);
        assert_eq!(
            derive_lightwalletd_compact_fee(
                transaction(balances, 0, &[u64::MAX], false).fee_facts()
            ),
            None
        );
    }
}
