use crate::TransactionIntrinsicValueBalances;

/// Derives the lightwalletd compact fee for a transaction with no transparent inputs.
///
/// `balances` includes the net Sprout `JoinSplit` balance (`vPubNew` minus
/// `vPubOld`). Supply all transparent output values in zatoshis. The fee is
/// unavailable when the difference is negative or exceeds `uint32`.
#[must_use]
pub fn derive_lightwalletd_compact_fee(
    balances: TransactionIntrinsicValueBalances,
    transparent_output_values_zat: impl IntoIterator<Item = u64>,
) -> Option<u32> {
    let shielded_zat = i128::from(balances.sprout_zat)
        + i128::from(balances.sapling_zat)
        + i128::from(balances.orchard_zat)
        + i128::from(balances.ironwood_zat);
    let fee_zat = transparent_output_values_zat
        .into_iter()
        .try_fold(shielded_zat, |remaining, output_zat| {
            remaining.checked_sub(i128::from(output_zat))
        })?;
    u32::try_from(fee_zat).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_fee_uses_signed_balances_and_all_outputs() {
        let balances = TransactionIntrinsicValueBalances::new(-11, 30, -5, 50);
        assert_eq!(
            derive_lightwalletd_compact_fee(balances, [12, 20]),
            Some(32)
        );
    }

    #[test]
    fn compact_fee_respects_the_unsigned_wire_range() {
        let balances = TransactionIntrinsicValueBalances::new(0, 0, 0, i64::from(u32::MAX) + 1);
        assert_eq!(derive_lightwalletd_compact_fee(balances, []), None);
        assert_eq!(
            derive_lightwalletd_compact_fee(balances, [1]),
            Some(u32::MAX)
        );
        assert_eq!(
            derive_lightwalletd_compact_fee(balances, [u64::from(u32::MAX) + 1]),
            Some(0)
        );
        assert_eq!(derive_lightwalletd_compact_fee(balances, [u64::MAX]), None);
    }
}
