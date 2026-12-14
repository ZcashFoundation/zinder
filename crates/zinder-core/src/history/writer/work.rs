//! Block work from a compact difficulty target, as Zebra derives it.

use primitive_types::U256;

use crate::history::HistoryError;

/// Sign bit of the compact mantissa. Zcash rejects negative targets.
const SIGN_BIT: u32 = 1 << 23;

/// Returns the work of a block with compact target `bits`.
///
/// Work is `2^256 / (target + 1)`. A negative, zero, or overflowing target
/// has no work, and Zebra also refuses work that exceeds `u128`.
pub(super) fn block_work(bits: u32) -> Result<U256, HistoryError> {
    let target = expanded_target(bits).ok_or(HistoryError::InvalidTarget)?;
    // `2^256` has no `U256` representation, but because `target + 1` divides
    // into it at least once, `2^256 / d == (2^256 - d) / d + 1 == !target / d + 1`.
    let divisor = target
        .checked_add(U256::one())
        .ok_or(HistoryError::InvalidTarget)?;
    let work = (!target / divisor)
        .checked_add(U256::one())
        .ok_or(HistoryError::InvalidTarget)?;
    if work > U256::from(u128::MAX) {
        return Err(HistoryError::InvalidTarget);
    }
    Ok(work)
}

/// Expands `bits` to its 256-bit target, or `None` when the target is
/// negative, zero, or loses set bits above `2^256`.
fn expanded_target(bits: u32) -> Option<U256> {
    if bits & SIGN_BIT != 0 {
        return None;
    }
    let mantissa = U256::from(bits & (SIGN_BIT - 1));
    // The target is `mantissa * 256^(exponent - 3)`.
    let exponent = bits >> 24;
    let target = if exponent < 3 {
        mantissa >> (8 * (3 - exponent))
    } else if exponent >= 35 {
        return None;
    } else {
        let shift = usize::try_from(8 * (exponent - 3)).ok()?;
        // zcashd accepts an overflowing exponent only when no set bit is lost.
        if mantissa.bits() + shift > 256 {
            return None;
        }
        mantissa << shift
    };
    (!target.is_zero()).then_some(target)
}

#[cfg(test)]
mod tests {
    use primitive_types::U256;

    use super::block_work;
    use crate::history::HistoryError;

    /// Work computed independently as `floor(2^256 / (target + 1))` with
    /// arbitrary-precision integers.
    const WORK_VECTORS: [(u32, u128); 10] = [
        // Mainnet genesis.
        (0x1f07_ffff, 8_192),
        // Zebra Regtest blocks.
        (0x200f_0f0f, 17),
        // The Testnet minimum difficulty.
        (0x2007_ffff, 32),
        // Mainnet-scale targets.
        (0x1c01_7bb2, 741_318_018_537),
        (0x1d00_ffff, 4_295_032_833),
        (0x1e51_cac4, 205_120),
        // The largest exponents that keep every mantissa bit.
        (0x2200_00ff, 1),
        (0x2100_ffff, 1),
        // The smallest targets whose work fits in `u128`.
        (0x1300_0001, u128::MAX),
        (0x1200_0100, u128::MAX),
    ];

    #[test]
    fn derives_work_like_zebra() {
        for (bits, work) in WORK_VECTORS {
            assert_eq!(block_work(bits), Ok(U256::from(work)), "bits {bits:#010x}");
        }
    }

    #[test]
    fn refuses_targets_without_work() {
        for bits in [
            // Negative mantissa.
            0x1d80_0000,
            0x1d8f_ffff,
            // Zero, including after an underflowing shift.
            0x1d00_0000,
            0x0000_ffff,
            0x0100_00ff,
            0x0200_00ff,
            // A set bit would be lost above `2^256`.
            0x2200_0100,
            0x2101_0000,
            0x2300_0001,
            0xff00_0001,
            // Work above `u128::MAX`, including after an underflowing shift.
            0x0300_0001,
            0x0201_0000,
            0x1000_0001,
            0x1200_00ff,
        ] {
            assert_eq!(
                block_work(bits),
                Err(HistoryError::InvalidTarget),
                "bits {bits:#010x}"
            );
        }
    }
}
