//! The single-block fixtures the repository holds, captured from nodes.

use eyre::{Result, eyre};
use serde_json::Value;

/// Mainnet block 396, with a version-2 Sprout `JoinSplit` transaction.
pub const ZCASH_MAINNET_SPROUT_BLOCK_396: &str =
    include_str!("../fixtures/zcash-mainnet-sprout-block-396.json");

/// Mainnet block 419,202, with a version-4 Sapling transfer (one spend, two
/// outputs) and a version-4 Sprout `JoinSplit` transaction.
pub const ZCASH_MAINNET_SAPLING_SPEND_BLOCK_419202: &str =
    include_str!("../fixtures/zcash-mainnet-sapling-spend-block-419202.json");

/// Testnet block 1,842,432, captured from Zebra, with Sapling transactions.
pub const ZCASH_TESTNET_SAPLING_BLOCK_1842432: &str =
    include_str!("../fixtures/zcash-testnet-sapling-block-1842432.json");

/// Testnet block 1,842,462, captured from Zebra, with Orchard transactions.
pub const ZCASH_TESTNET_ORCHARD_BLOCK_1842462: &str =
    include_str!("../fixtures/zcash-testnet-orchard-block-1842462.json");

/// Regtest block 1, captured from a Z3 Zebra node.
pub const Z3_REGTEST_BLOCK_1: &str = include_str!("../fixtures/z3-regtest-block-1.json");

/// Regtest block 603 from Zebra 6.0.0-rc.0: the first version-6 Ironwood
/// (NU6.3) transaction, with two Ironwood actions.
pub const Z3_REGTEST_IRONWOOD_BLOCK_603: &str =
    include_str!("../fixtures/z3-regtest-ironwood-block-603.json");

/// Zakura 1.8.6 Regtest block 111 under NU6.2, with a version-5 shielding
/// spend into one Orchard note.
pub const ZAKURA_REGTEST_ORCHARD_BLOCK_111: &str =
    include_str!("../fixtures/zakura-1.8.6-regtest-orchard-block-111.json");

/// Zakura 1.8.6 Regtest block 132 under NU6.3, with version-6 Ironwood
/// shielding and transparent spends.
pub const ZAKURA_REGTEST_IRONWOOD_BLOCK_132: &str =
    include_str!("../fixtures/zakura-1.8.6-regtest-ironwood-block-132.json");

/// Zakura 1.8.6 Regtest block 162 under NU7, with version-6 Ironwood
/// shielding and transparent spends.
pub const ZAKURA_REGTEST_NU7_BLOCK_162: &str =
    include_str!("../fixtures/zakura-1.8.6-regtest-nu7-block-162.json");

/// Zebra 7.0.0 Regtest block 159 under NU7, with a version-6 transparent spend.
pub const ZEBRA_REGTEST_NU7_BLOCK_159: &str =
    include_str!("../fixtures/zebra-7.0.0-regtest-nu7-block-159.json");

/// Mainnet NU8 activation block 3,685,000.
///
/// Holds version-7, version-5, and version-6 transactions, eight Ironwood
/// actions, and three post-quantum outputs. Kept out of [`BLOCK_FIXTURES`],
/// whose consumers assume pre-NU8 versions.
pub const ZCASH_MAINNET_NU8_ACTIVATION_BLOCK_3685000: &str =
    include_str!("../fixtures/zcash-mainnet-nu8-block-3685000.json");

/// Mainnet NU8 transparent-spend block 3,685,001.
///
/// Holds a version-7 coinbase, a version-7 non-coinbase legacy transparent
/// spend with mixed legacy script outputs (`n = 0, 1`) and a post-quantum
/// output (`n = 2`), a version-7 Ironwood+`pqvout` transaction, and two
/// version-6 transparent spends into Ironwood. Kept out of [`BLOCK_FIXTURES`],
/// whose consumers assume pre-NU8 versions.
pub const ZCASH_MAINNET_NU8_TRANSPARENT_SPEND_BLOCK_3685001: &str =
    include_str!("../fixtures/zcash-mainnet-nu8-block-3685001.json");

/// Mainnet NU8 coinbase-only block 3,685,003.
///
/// Holds one version-7 coinbase transaction and no Ironwood actions or
/// post-quantum outputs. Kept out of [`BLOCK_FIXTURES`], whose consumers
/// assume pre-NU8 versions.
pub const ZCASH_MAINNET_NU8_COINBASE_ONLY_BLOCK_3685003: &str =
    include_str!("../fixtures/zcash-mainnet-nu8-block-3685003.json");

/// Every single-block fixture: Sprout, Sapling (v4), NU5 and NU6.2 (v5),
/// and Ironwood and NU7 (v6) transactions, each block with its coinbase.
pub const BLOCK_FIXTURES: [&str; 10] = [
    ZCASH_MAINNET_SPROUT_BLOCK_396,
    ZCASH_MAINNET_SAPLING_SPEND_BLOCK_419202,
    ZCASH_TESTNET_SAPLING_BLOCK_1842432,
    ZCASH_TESTNET_ORCHARD_BLOCK_1842462,
    Z3_REGTEST_BLOCK_1,
    Z3_REGTEST_IRONWOOD_BLOCK_603,
    ZAKURA_REGTEST_ORCHARD_BLOCK_111,
    ZAKURA_REGTEST_IRONWOOD_BLOCK_132,
    ZAKURA_REGTEST_NU7_BLOCK_162,
    ZEBRA_REGTEST_NU7_BLOCK_159,
];

/// The raw block bytes a block fixture holds.
///
/// # Errors
///
/// Returns an error when the fixture is not JSON or its `raw_block_hex` is
/// missing or not hex.
pub fn fixture_block_bytes(fixture_json: &str) -> Result<Vec<u8>> {
    let fixture: Value = serde_json::from_str(fixture_json)?;
    Ok(hex::decode(
        fixture
            .get("raw_block_hex")
            .and_then(Value::as_str)
            .ok_or_else(|| eyre!("fixture raw_block_hex is missing"))?,
    )?)
}
