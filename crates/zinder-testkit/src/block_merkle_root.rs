//! Serialized block fixtures whose header Merkle root matches their
//! transactions.

use std::sync::Arc;

use eyre::{OptionExt as _, Result, ensure};
use zebra_chain::{
    block::{Block, Hash, Height, genesis::regtest_genesis_block, merkle::Root},
    serialization::{ZcashDeserialize as _, ZcashSerialize as _},
    transparent::Input,
};
use zinder_core::{BlockHash, BlockHeight};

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

/// Returns the serialized Regtest genesis block.
///
/// # Errors
///
/// Returns an error when the genesis block does not serialize.
pub fn regtest_genesis_block_bytes() -> Result<Vec<u8>> {
    Ok(regtest_genesis_block().zcash_serialize_to_vec()?)
}

/// Returns a child of `parent_raw_block_bytes` at `height`: the parent's
/// coinbase with its encoded height replaced by `height`, under a header
/// that links to `parent_hash` and commits to the edited coinbase.
///
/// The child keeps only the coinbase. The parent's coinbase must be a
/// version 1 transaction, as Regtest genesis and every child built here are,
/// so its one input follows the four-byte header and the input count.
///
/// # Errors
///
/// Returns an error when `parent_raw_block_bytes` is not exactly one
/// serialized block with a coinbase input.
pub fn child_block_with_coinbase_height(
    parent_raw_block_bytes: &[u8],
    parent_hash: BlockHash,
    height: BlockHeight,
) -> Result<Vec<u8>> {
    let mut reader = parent_raw_block_bytes;
    let mut block = Block::zcash_deserialize(&mut reader)?;
    ensure!(
        reader.is_empty(),
        "{} bytes follow the serialized block",
        reader.len()
    );
    let coinbase = block
        .transactions
        .first()
        .ok_or_eyre("parent block has no coinbase")?;
    let input = coinbase
        .inputs()
        .into_iter()
        .next()
        .ok_or_eyre("parent coinbase has no input")?;
    let original = input.zcash_serialize_to_vec()?;
    let replacement = Input::Coinbase {
        height: Height(height.value()),
        data: vec![0],
        sequence: u32::MAX,
    };
    let input_range = 5..5 + original.len();
    let mut transaction = coinbase.zcash_serialize_to_vec()?;
    ensure!(
        transaction.get(input_range.clone()) == Some(original.as_slice()),
        "parent coinbase input does not follow its header and input count"
    );
    transaction.splice(input_range, replacement.zcash_serialize_to_vec()?);
    let mut transaction_reader = transaction.as_slice();
    block.transactions = vec![Arc::new(
        zebra_chain::transaction::Transaction::zcash_deserialize(&mut transaction_reader)?,
    )];
    let header = Arc::make_mut(&mut block.header);
    header.previous_block_hash = Hash(parent_hash.as_bytes());
    header.merkle_root = block.transactions.iter().collect::<Root>();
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
