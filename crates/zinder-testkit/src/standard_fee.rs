//! Expected `GetStandardFee` values for live tests on a Regtest chain.
//!
//! ZIP 2009 (ZIP 317 Revision 2) lowers the marginal fee from the
//! `FEE_REDUCTION_HEIGHT` it names for Mainnet and Testnet. Wallets such as
//! zingolib apply it from NU7 on Regtest, and the certified node runtimes
//! differ from that schedule below NU7. The live tests use this module to hold
//! every serving mode to one rule.

use eyre::eyre;
use zinder_core::{BlockHeight, StandardFee};

/// The ZIP 317 marginal fee before Revision 2, in zatoshis per logical action.
pub const ZIP_317_REVISION_1_MARGINAL_FEE_ZAT: u64 = 5_000;

/// The ZIP 317 marginal fee from Revision 2
/// ([ZIP 2009](https://zips.z.cash/zip-2009)), in zatoshis per logical action.
pub const ZIP_317_REVISION_2_MARGINAL_FEE_ZAT: u64 = 1_000;

/// How a `GetStandardFee` answer on a Regtest chain relates to the wallet
/// schedule for ZIP 317 Revision 2.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegtestStandardFee {
    /// The fee wallets expect for the block height: Revision 1 below NU7 and
    /// Revision 2 from it.
    WalletSchedule,
    /// Revision 2 below NU7.
    ///
    /// ZIP 2009 schedules the Testnet switch at the Testnet NU7 height and
    /// does not name Regtest, where zingolib switches at NU7. Zebra 7.2.0
    /// reports Revision 2 on every test network at every height, and Zakura
    /// 1.9.0 reports it on every network at every height, so both certified
    /// runtimes land here below NU7.
    Revision2BeforeNu7,
}

/// Classifies a `GetStandardFee` answer for a transaction mined at
/// `next_block_height` on a Regtest chain that activates NU7 at
/// `nu7_activation_height`.
///
/// ZIP 2009 requires Revision 2 (1,000 zatoshis) from its
/// `FEE_REDUCTION_HEIGHT`, which wallets such as zingolib take to be NU7 on
/// Regtest, with Revision 1 (5,000) before it. Wallets honor only estimator
/// version 0. A fee of 1,000 below NU7 is a known divergence of the certified
/// runtimes from that schedule, not an error. Every other fee, and any
/// estimator version other than 0, is an error.
///
/// # Errors
///
/// Returns an error describing the unexpected fee or estimator version.
pub fn classify_regtest_standard_fee(
    fee: StandardFee,
    next_block_height: BlockHeight,
    nu7_activation_height: BlockHeight,
) -> eyre::Result<RegtestStandardFee> {
    if fee.estimator_version() != 0 {
        return Err(eyre!(
            "GetStandardFee reported estimator version {}; wallets honor only version 0",
            fee.estimator_version()
        ));
    }
    let at_or_above_nu7 = next_block_height >= nu7_activation_height;
    match (at_or_above_nu7, fee.fee_zat()) {
        (true, ZIP_317_REVISION_2_MARGINAL_FEE_ZAT)
        | (false, ZIP_317_REVISION_1_MARGINAL_FEE_ZAT) => Ok(RegtestStandardFee::WalletSchedule),
        (false, ZIP_317_REVISION_2_MARGINAL_FEE_ZAT) => Ok(RegtestStandardFee::Revision2BeforeNu7),
        (_, fee_zat) => Err(eyre!(
            "GetStandardFee reported {fee_zat} zatoshis per logical action for a block at height {}; \
             NU7 activates at {}; ZIP 317 Revision 2 is 1,000 from NU7 on Regtest",
            next_block_height.value(),
            nu7_activation_height.value()
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NU7: BlockHeight = BlockHeight::new(140);

    fn fee(fee_zat: u64, estimator_version: u32) -> eyre::Result<StandardFee> {
        StandardFee::new(fee_zat, estimator_version).ok_or_else(|| eyre!("zero fee"))
    }

    #[test]
    fn revision_2_from_nu7_is_the_wallet_schedule_fee() -> eyre::Result<()> {
        for height in [140, 141, 10_000] {
            assert_eq!(
                classify_regtest_standard_fee(fee(1_000, 0)?, BlockHeight::new(height), NU7)?,
                RegtestStandardFee::WalletSchedule
            );
            assert!(
                classify_regtest_standard_fee(fee(5_000, 0)?, BlockHeight::new(height), NU7)
                    .is_err(),
                "a node still reporting Revision 1 at height {height} makes wallets overpay"
            );
        }
        Ok(())
    }

    #[test]
    fn revision_1_below_nu7_is_the_wallet_schedule_fee() -> eyre::Result<()> {
        for height in [1, 121, 139] {
            assert_eq!(
                classify_regtest_standard_fee(fee(5_000, 0)?, BlockHeight::new(height), NU7)?,
                RegtestStandardFee::WalletSchedule
            );
        }
        Ok(())
    }

    #[test]
    fn revision_2_below_nu7_is_the_recorded_divergence() -> eyre::Result<()> {
        assert_eq!(
            classify_regtest_standard_fee(fee(1_000, 0)?, BlockHeight::new(139), NU7)?,
            RegtestStandardFee::Revision2BeforeNu7
        );
        Ok(())
    }

    #[test]
    fn other_fees_and_estimator_versions_are_errors() -> eyre::Result<()> {
        for (fee_zat, estimator_version, height) in [
            (400, 0, 139),
            (2_000, 0, 141),
            (1_000, 1, 141),
            (5_000, 3, 139),
        ] {
            assert!(
                classify_regtest_standard_fee(
                    fee(fee_zat, estimator_version)?,
                    BlockHeight::new(height),
                    NU7
                )
                .is_err(),
                "{fee_zat} zatoshis, version {estimator_version}, height {height}"
            );
        }
        Ok(())
    }
}
