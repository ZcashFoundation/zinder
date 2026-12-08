//! Transaction version group ID hex conversions for Zcash wire dialects.
//!
//! zcashd and Zebra JSON-RPC (`getrawtransaction`'s `versiongroupid`) emit an
//! overwintered transaction's version group ID as 8 lowercase hex digits: the
//! `u32` value, zero-padded, with no byte reversal.

/// Encodes a transaction version group ID as 8 lowercase hex digits.
#[must_use]
pub fn encode_version_group_id_hex(version_group_id: u32) -> String {
    format!("{version_group_id:08x}")
}

#[cfg(test)]
mod tests {
    use super::encode_version_group_id_hex;

    #[test]
    fn version_group_ids_encode_as_eight_lowercase_hex_digits() {
        // The Sapling version group ID, and the draft version 7 placeholder.
        assert_eq!(encode_version_group_id_hex(0x892F_2085), "892f2085");
        assert_eq!(encode_version_group_id_hex(0xFFFF_FFF7), "fffffff7");
        assert_eq!(encode_version_group_id_hex(0x8787_A320), "8787a320");
        assert_eq!(encode_version_group_id_hex(1), "00000001");
    }
}
