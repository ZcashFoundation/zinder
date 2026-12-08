use eyre::{Result, ensure, eyre};
use serde_json::json;
use zinder_core::{
    BlockHeight, CanonicalBlockFacts, CanonicalTransactionFacts, Network, SerializedBytesDigest,
    TransactionId, TransactionIntrinsicValueBalances, TransactionVersion,
    wire::{encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex},
};
use zinder_testkit::{ChainFixture, synthetic_transaction_public_facts};

use crate::common::nu8_comparison::{Coverage, assert_stored_block_matches_node};

/// A stored block that differs from the node's fails the comparison with an
/// error rather than a panic, so a test that reorganized the node still
/// reconsiders the blocks it invalidated.
#[test]
fn a_stored_block_that_differs_from_the_node_fails_without_panicking() -> Result<()> {
    let fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let block = fixture
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre!("the fixture has no block 1"))?;
    let facts = CanonicalBlockFacts {
        block_header: block.block_header_artifact(),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
        transactions: Vec::new(),
    };
    let node = serde_json::from_value(json!({"hash": "00".repeat(32), "tx": []}))?;
    let mismatch = assert_stored_block_matches_node(&facts, &node, &mut Coverage::default());
    ensure!(
        mismatch.is_err(),
        "a block with another hash matched the node"
    );
    Ok(())
}

/// A version 7 transaction that is not a coinbase states a fee, so a node
/// answer without its fee bundle fails the comparison, even when the stored
/// transaction has no fee either.
#[test]
fn a_version_7_transaction_without_a_node_fee_bundle_fails() -> Result<()> {
    let fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let header = fixture
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre!("the fixture has no block 1"))?
        .block_header_artifact();
    let stored_transaction = |byte: u8, is_coinbase: bool, fee_zat: Option<u64>| {
        let mut public_facts =
            synthetic_transaction_public_facts(TransactionId::from_bytes([byte; 32]), 0);
        public_facts.version = TransactionVersion::V7;
        public_facts.is_coinbase = is_coinbase;
        public_facts.explicit_fee_zat = fee_zat;
        CanonicalTransactionFacts {
            public_facts,
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[byte]),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs: Vec::new(),
            transparent_outputs: Vec::new(),
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        }
    };
    let node_transaction = |byte: u8, fee_delta: Option<i64>| {
        json!({
            "txid": encode_rpc_transaction_id_hex(TransactionId::from_bytes([byte; 32])),
            "version": 7,
            "vout": [],
            "valuePoolDeltas": fee_delta
                .map(|delta| json!({"bundleType": 5, "bundleVariant": 0, "valueZat": delta}))
                .into_iter()
                .collect::<Vec<_>>(),
        })
    };
    let compare = |stored_fee_zat: Option<u64>, node_fee_delta: Option<i64>| {
        let facts = CanonicalBlockFacts {
            block_header: header.clone(),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
            transactions: vec![
                stored_transaction(0, true, None),
                stored_transaction(1, false, stored_fee_zat),
            ],
        };
        let node = serde_json::from_value(json!({
            "hash": encode_rpc_block_hash_hex(header.block_hash),
            "tx": [node_transaction(0, None), node_transaction(1, node_fee_delta)],
        }))?;
        assert_stored_block_matches_node(&facts, &node, &mut Coverage::default())
    };
    compare(Some(1_000), Some(-1_000))?;
    ensure!(
        compare(None, None).is_err(),
        "a version 7 transaction matched a node answer without a fee bundle"
    );
    Ok(())
}
