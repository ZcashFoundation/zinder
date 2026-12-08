//! The single-block fixtures the repository holds, captured from nodes.

use eyre::{Result, eyre};
use serde_json::Value;

/// Every single-block fixture: Sprout, Sapling (v4), NU5 and NU6.2 (v5),
/// and Ironwood and NU7 (v6) transactions, each block with its coinbase.
pub const BLOCK_FIXTURES: [&str; 10] = [
    include_str!(
        "../../../services/zinder-ingest/tests/fixtures/zcash-mainnet-sprout-block-396.json"
    ),
    include_str!(
        "../../../services/zinder-ingest/tests/fixtures/zcash-mainnet-sapling-spend-block-419202.json"
    ),
    include_str!(
        "../../../services/zinder-ingest/tests/fixtures/zcash-testnet-sapling-block-1842432.json"
    ),
    include_str!(
        "../../../services/zinder-ingest/tests/fixtures/zcash-testnet-orchard-block-1842462.json"
    ),
    include_str!("../../../services/zinder-ingest/tests/fixtures/z3-regtest-block-1.json"),
    include_str!(
        "../../../services/zinder-ingest/tests/fixtures/z3-regtest-ironwood-block-603.json"
    ),
    include_str!(
        "../../../services/zinder-ingest/tests/fixtures/zakura-1.8.6-regtest-orchard-block-111.json"
    ),
    include_str!(
        "../../../services/zinder-ingest/tests/fixtures/zakura-1.8.6-regtest-ironwood-block-132.json"
    ),
    include_str!(
        "../../../services/zinder-ingest/tests/fixtures/zakura-1.8.6-regtest-nu7-block-162.json"
    ),
    include_str!(
        "../../../services/zinder-ingest/tests/fixtures/zebra-7.0.0-regtest-nu7-block-159.json"
    ),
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
