//! Compact difficulty targets and block work, as `zcashd` and Zebra read them.

use primitive_types::U256;

use crate::Network;

const SIGN_BIT: u32 = 0x0080_0000;
const MANTISSA_MASK: u32 = 0x007f_ffff;

/// Expands `nBits`, or returns `None` for a negative, zero, or overflowing target.
pub(super) fn expanded_target(bits: u32) -> Option<U256> {
    if bits & SIGN_BIT != 0 {
        return None;
    }
    let mantissa = (bits & MANTISSA_MASK).to_le_bytes();
    let exponent = usize::try_from(bits >> 24).ok()?;
    let mut target = [0_u8; 32];
    if exponent < 3 {
        let shifted = (bits & MANTISSA_MASK) >> (8 * (3 - exponent));
        target[..4].copy_from_slice(&shifted.to_le_bytes());
    } else {
        // The mantissa's three bytes land at little-endian offset `exponent - 3`;
        // a non-zero byte past the 32nd is an overflow.
        for (index, byte) in mantissa.iter().take(3).enumerate() {
            match target.get_mut(exponent - 3 + index) {
                Some(slot) => *slot = *byte,
                None if *byte == 0 => {}
                None => return None,
            }
        }
    }
    let target = U256::from_little_endian(&target);
    (!target.is_zero()).then_some(target)
}

/// Work a block with this `nBits` contributes: `2^256 / (target + 1)`.
pub(super) fn block_work(bits: u32) -> Option<U256> {
    let target = expanded_target(bits)?;
    let divisor = target.checked_add(U256::one())?;
    let work = (!target).checked_div(divisor)?.checked_add(U256::one())?;
    // Zebra represents per-block work in 128 bits, and aggregate work in 256.
    (work <= U256::from(u128::MAX)).then_some(work)
}

/// The easiest target a header may declare, in the compact form `zcashd` compares.
pub(super) fn target_limit(network: Network) -> Option<U256> {
    let bits = match network {
        // 2^243 - 1
        Network::ZcashMainnet => 0x1f07_ffff,
        // 2^251 - 1
        Network::ZcashTestnet => 0x2007_ffff,
        // 0x0f0f..0f
        Network::ZcashRegtest => 0x200f_0f0f,
    };
    expanded_target(bits)
}
