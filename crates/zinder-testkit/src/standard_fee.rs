//! Expected `GetStandardFee` values for live tests on a Regtest chain.
//!
//! ZIP 2009 (ZIP 317 Revision 2) lowers the marginal fee, and the certified
//! node runtimes apply it differently below NU7 on Regtest. The live tests use
//! this module to hold every serving mode to one rule.

use eyre::eyre;
use zinder_core::{BlockHeight, StandardFee};

/// The ZIP 317 marginal fee before Revision 2, in zatoshis per logical action.
pub const ZIP_317_REVISION_1_MARGINAL_FEE_ZAT: u64 = 5_000;

/// The ZIP 317 marginal fee from Revision 2
/// ([ZIP 2009](https://zips.z.cash/zip-2009)), in zatoshis per logical action.
pub const ZIP_317_REVISION_2_MARGINAL_FEE_ZAT: u64 = 1_000;

/// How a `GetStandardFee` answer on a Regtest chain relates to ZIP 2009.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegtestStandardFee {
    /// The fee ZIP 2009 gives for the block height: Revision 1 below NU7 and
    /// Revision 2 from it.
    Zip2009,
    /// Revision 2 below NU7.
    ///
    /// ZIP 2009 schedules the Testnet switch at the Testnet NU7 height and
    /// does not name Regtest. Zebra 7.1.0 reports Revision 2 on every test
    /// network at every height, and Zakura 1.9.0 reports it on every network
    /// at every height, so both certified runtimes land here below NU7.
    Revision2BeforeNu7,
}

/// Classifies a `GetStandardFee` answer for a transaction mined at
/// `next_block_height` on a Regtest chain that activates NU7 at
/// `nu7_activation_height`.
///
/// ZIP 2009 gives Revision 2 (1,000 zatoshis, estimator version 0) from the
/// activation height, which wallets take to be NU7 on Regtest, and Revision 1
/// (5,000) before it. A fee of 1,000 below NU7 is a known divergence of the
/// certified runtimes, not an error. Every other fee, and any estimator
/// version other than 0, is an error.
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
            "GetStandardFee reported estimator version {}; ZIP 2009 wallets honor only version 0",
            fee.estimator_version()
        ));
    }
    let at_or_above_nu7 = next_block_height >= nu7_activation_height;
    match (at_or_above_nu7, fee.fee_zat()) {
        (true, ZIP_317_REVISION_2_MARGINAL_FEE_ZAT)
        | (false, ZIP_317_REVISION_1_MARGINAL_FEE_ZAT) => Ok(RegtestStandardFee::Zip2009),
        (false, ZIP_317_REVISION_2_MARGINAL_FEE_ZAT) => Ok(RegtestStandardFee::Revision2BeforeNu7),
        (_, fee_zat) => Err(eyre!(
            "GetStandardFee reported {fee_zat} zatoshis per logical action for a block at height {}; \
             NU7 activates at {}",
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
    fn revision_2_from_nu7_is_the_zip_2009_fee() -> eyre::Result<()> {
        for height in [140, 141, 10_000] {
            assert_eq!(
                classify_regtest_standard_fee(fee(1_000, 0)?, BlockHeight::new(height), NU7)?,
                RegtestStandardFee::Zip2009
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
    fn revision_1_below_nu7_is_the_zip_2009_fee() -> eyre::Result<()> {
        for height in [1, 121, 139] {
            assert_eq!(
                classify_regtest_standard_fee(fee(5_000, 0)?, BlockHeight::new(height), NU7)?,
                RegtestStandardFee::Zip2009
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
