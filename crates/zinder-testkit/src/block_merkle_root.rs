//! Serialized block fixtures whose header Merkle root matches their
//! transactions.

use std::sync::Arc;

use eyre::{Result, ensure};
use zebra_chain::{
    block::{Block, merkle::Root},
    serialization::{ZcashDeserialize as _, ZcashSerialize as _},
};

/// Returns `raw_block_bytes` with the header Merkle root recomputed from the
/// block's transactions.
///
/// Canonical preparation rejects a block whose transaction IDs do not hash to
/// its header Merkle root. A fixture that edits transaction bytes, such as the
/// coinbase height, passes the edited block through this before building its
/// `SourceBlock`. The new root also changes the block hash.
///
/// # Errors
///
/// Returns an error when `raw_block_bytes` is not exactly one serialized
/// block.
pub fn recompute_block_merkle_root(raw_block_bytes: &[u8]) -> Result<Vec<u8>> {
    let mut reader = raw_block_bytes;
    let mut block = Block::zcash_deserialize(&mut reader)?;
    ensure!(
        reader.is_empty(),
        "{} bytes follow the serialized block",
        reader.len()
    );
    let merkle_root: Root = block.transactions.iter().collect();
    Arc::make_mut(&mut block.header).merkle_root = merkle_root;
    Ok(block.zcash_serialize_to_vec()?)
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;

    #[test]
    fn recomputing_an_untouched_block_keeps_its_bytes() -> Result<()> {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../services/zinder-ingest/tests/fixtures/zcash-mainnet-sapling-spend-block-419202.json"
        ))?;
        let raw_block_bytes = hex::decode(
            fixture
                .get("raw_block_hex")
                .and_then(Value::as_str)
                .ok_or_else(|| eyre::eyre!("fixture raw_block_hex is missing"))?,
        )?;

        assert_eq!(
            recompute_block_merkle_root(&raw_block_bytes)?,
            raw_block_bytes
        );
        Ok(())
    }
}
