//! Captured block fixtures and synthetic Regtest blocks for canonical
//! construction tests.
//!
//! The ingest and materializer tests build canonical stores from these blocks
//! through the production writer. Note commitments come from the ingest
//! artifact builder, so this module needs the `construction-fixture` feature.

use std::sync::Arc;

use eyre::{Result, ensure, eyre};
use serde_json::Value;
use zcash_primitives::transaction::{
    Authorized, Transaction as ZcashTransaction, TransactionData, TxVersion,
};
use zcash_transparent::bundle::Bundle as TransparentBundle;
use zebra_chain::{
    block::Block as ZebraBlock,
    serialization::{ZcashDeserialize, ZcashDeserializeInto, ZcashSerialize},
    transaction::Transaction as ZebraTransaction,
};
use zinder_core::{BlockHash, BlockHeight, Network, NetworkUpgradeActivations};
use zinder_ingest::{RawBlobPolicy, prepare_canonical_block};
use zinder_source::{SourceBlock, decode_rpc_block_hash};

use crate::{recompute_block_merkle_root, sample_regtest_upgrade_activations};

const SERIALIZED_HEADER_PARENT_OFFSET: usize = 4;
const SERIALIZED_HEADER_PARENT_END: usize = SERIALIZED_HEADER_PARENT_OFFSET + 32;
const SERIALIZED_HEADER_TIME_OFFSET: usize = 100;
const COINBASE_SCRIPT_LENGTH_OFFSET: usize = 1_533;
const COINBASE_HEIGHT_OPCODE_OFFSET: usize = COINBASE_SCRIPT_LENGTH_OFFSET + 1;
const MAX_TWO_BYTE_SCRIPT_HEIGHT: u32 = 32_767;

/// Decodes a captured block fixture JSON payload into a [`SourceBlock`].
///
/// # Errors
///
/// Returns an error when the fixture is malformed, or when the decoded hash,
/// parent hash, or block time disagrees with the fields the node reported.
pub fn fixture_source_block_from(network: Network, fixture_json: &str) -> Result<SourceBlock> {
    let fixture: Value = serde_json::from_str(fixture_json)?;
    let raw_block_bytes = hex::decode(fixture_string_field(&fixture, "raw_block_hex")?)?;
    let height = fixture_u32_field(&fixture, "height")?;
    let source_block =
        SourceBlock::from_raw_block_bytes(network, BlockHeight::new(height), raw_block_bytes)?;

    ensure!(
        source_block.hash == decode_rpc_block_hash(fixture_string_field(&fixture, "hash")?)?,
        "fixture hash disagrees with its raw block"
    );
    ensure!(
        source_block.parent_hash
            == decode_rpc_block_hash(fixture_string_field(&fixture, "previousblockhash")?)?,
        "fixture previousblockhash disagrees with its raw block"
    );
    ensure!(
        source_block.block_time_seconds == fixture_u32_field(&fixture, "time")?,
        "fixture time disagrees with its raw block"
    );

    Ok(source_block)
}

/// Regtest block 1, which holds only its coinbase.
///
/// # Errors
///
/// Returns an error when the captured fixture does not decode.
pub fn fixture_source_block() -> Result<SourceBlock> {
    fixture_source_block_from(
        Network::ZcashRegtest,
        include_str!("../../../services/zinder-ingest/tests/fixtures/z3-regtest-block-1.json"),
    )
}

/// Testnet block 1,842,432, which holds a Sapling output.
///
/// # Errors
///
/// Returns an error when the captured fixture does not decode.
pub fn fixture_sapling_source_block() -> Result<SourceBlock> {
    fixture_source_block_from(
        Network::ZcashTestnet,
        include_str!(
            "../../../services/zinder-ingest/tests/fixtures/zcash-testnet-sapling-block-1842432.json"
        ),
    )
}

/// Testnet block 1,842,462, which holds an Orchard action.
///
/// # Errors
///
/// Returns an error when the captured fixture does not decode.
pub fn fixture_orchard_source_block() -> Result<SourceBlock> {
    fixture_source_block_from(
        Network::ZcashTestnet,
        include_str!(
            "../../../services/zinder-ingest/tests/fixtures/zcash-testnet-orchard-block-1842462.json"
        ),
    )
}

fn fixture_string_field<'fixture>(
    fixture: &'fixture Value,
    field_name: &'static str,
) -> Result<&'fixture str> {
    fixture
        .get(field_name)
        .and_then(Value::as_str)
        .ok_or_else(|| eyre!("fixture field {field_name} must be a string"))
}

fn fixture_u32_field(fixture: &Value, field_name: &'static str) -> Result<u32> {
    let number = fixture
        .get(field_name)
        .and_then(Value::as_u64)
        .ok_or_else(|| eyre!("fixture field {field_name} must be an integer"))?;

    Ok(u32::try_from(number)?)
}

/// Sapling, Orchard, and Ironwood note commitments extracted from one block.
#[derive(Clone, Debug, Default)]
pub struct PoolCommitments {
    /// Sapling output note commitments, in block order.
    pub sapling: Vec<[u8; 32]>,
    /// Orchard action note commitments, in block order.
    pub orchard: Vec<[u8; 32]>,
    /// Ironwood action note commitments, in block order.
    pub ironwood: Vec<[u8; 32]>,
}

/// Extracts per-pool note commitments from a [`SourceBlock`] under the sample
/// Regtest activation table.
///
/// # Errors
///
/// Returns an error when the ingest artifact builder rejects the block.
pub fn pool_commitments(source_block: &SourceBlock) -> Result<PoolCommitments> {
    pool_commitments_with_activations(source_block, &sample_regtest_upgrade_activations())
}

/// Extracts per-pool note commitments using an explicit activation table.
///
/// # Errors
///
/// Returns an error when the ingest artifact builder rejects the block.
pub fn pool_commitments_with_activations(
    source_block: &SourceBlock,
    activations: &NetworkUpgradeActivations,
) -> Result<PoolCommitments> {
    let compact_block = prepare_canonical_block(source_block, activations, RawBlobPolicy::None)?
        .partial_compact_block;
    let mut commitments = PoolCommitments::default();
    for transaction in compact_block.transactions() {
        commitments.sapling.extend(
            transaction
                .data
                .sapling_outputs
                .iter()
                .map(|output| output.commitment),
        );
        commitments.orchard.extend(
            transaction
                .data
                .orchard_actions
                .iter()
                .map(|action| action.commitment),
        );
        commitments.ironwood.extend(
            transaction
                .data
                .ironwood_actions
                .iter()
                .map(|action| action.commitment),
        );
    }
    Ok(commitments)
}

/// Lifts a fixture block's note-commitment-bearing transactions, without
/// their transparent inputs, so a synthetic chain can carry them.
///
/// # Errors
///
/// Returns an error when the block carries no such transaction, or when one
/// is not a v4 or v5 transaction.
pub fn shielded_transactions(fixture: &SourceBlock) -> Result<Vec<Arc<ZebraTransaction>>> {
    shielded_transactions_with_lock_time(fixture, None)
}

/// Lifts note-commitment-bearing transactions with an optional `lock_time`
/// override, which makes otherwise identical transactions distinct.
///
/// # Errors
///
/// Returns an error when the block carries no such transaction, or when one
/// is not a v4 or v5 transaction.
pub fn shielded_transactions_with_lock_time(
    fixture: &SourceBlock,
    lock_time: Option<u32>,
) -> Result<Vec<Arc<ZebraTransaction>>> {
    let block: ZebraBlock = fixture
        .raw_block_bytes
        .as_slice()
        .zcash_deserialize_into()?;
    let transactions = block
        .transactions
        .iter()
        .filter(|transaction| !transaction.is_coinbase() && creates_note_commitments(transaction))
        .map(|transaction| without_transparent_inputs(transaction, lock_time).map(Arc::new))
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        !transactions.is_empty(),
        "fixture must carry a note-commitment-bearing transaction"
    );
    Ok(transactions)
}

fn creates_note_commitments(transaction: &ZebraTransaction) -> bool {
    transaction.sapling_outputs().next().is_some() || transaction.orchard_actions().next().is_some()
}

fn without_transparent_inputs(
    transaction: &ZebraTransaction,
    lock_time: Option<u32>,
) -> Result<ZebraTransaction> {
    let mut bytes = Vec::new();
    transaction.zcash_serialize(&mut bytes)?;
    let transaction_data =
        ZcashTransaction::read(bytes.as_slice(), transaction.consensus_branch_id())?.into_data();
    ensure!(
        matches!(transaction_data.version(), TxVersion::V4 | TxVersion::V5),
        "fixture shielded transactions must be v4 or v5"
    );

    let transparent_bundle = transaction_data.transparent_bundle().map(|bundle| {
        TransparentBundle::from_legacy_parts(
            Vec::new(),
            bundle.vout().to_vec(),
            *bundle.authorization(),
        )
    });
    let rebuilt = TransactionData::<Authorized>::from_parts(
        transaction_data.version(),
        transaction_data.consensus_branch_id(),
        lock_time.unwrap_or_else(|| transaction_data.lock_time()),
        transaction_data.expiry_height(),
        transparent_bundle,
        transaction_data.sprout_bundle().cloned(),
        transaction_data.sapling_bundle().cloned(),
        transaction_data.orchard_bundle().cloned(),
    )?
    .freeze()?;
    let mut rebuilt_bytes = Vec::new();
    rebuilt.write(&mut rebuilt_bytes)?;
    Ok(ZebraTransaction::zcash_deserialize(
        rebuilt_bytes.as_slice(),
    )?)
}

/// Builds a synthetic Regtest block at `height`, chained to `parent_hash`,
/// from the Regtest block 1 fixture plus `extra_transactions`.
///
/// `time_nonce` offsets the block time so sibling blocks at one height get
/// distinct hashes. Heights above 255 with a zero nonce use the height
/// instead.
///
/// # Errors
///
/// Returns an error when `height` exceeds 32,767, the largest height a
/// two-byte coinbase script integer encodes, or when the rebuilt block does
/// not decode.
pub fn chained_source_block(
    height: BlockHeight,
    parent_hash: BlockHash,
    time_nonce: u8,
    extra_transactions: Vec<Arc<ZebraTransaction>>,
) -> Result<SourceBlock> {
    let fixture = fixture_source_block()?;
    let mut raw_block_bytes = fixture.raw_block_bytes;
    raw_block_bytes
        .get_mut(SERIALIZED_HEADER_PARENT_OFFSET..SERIALIZED_HEADER_PARENT_END)
        .ok_or_else(|| eyre!("fixture block is too short to carry a parent hash"))?
        .copy_from_slice(&parent_hash.as_bytes());
    let height_val = height.value();
    let delta_seconds = if height_val > u32::from(u8::MAX) && time_nonce == 0 {
        height_val
    } else {
        u32::from(time_nonce)
    };
    let time_bytes = fixture
        .block_time_seconds
        .wrapping_add(delta_seconds)
        .to_le_bytes();
    raw_block_bytes
        .get_mut(SERIALIZED_HEADER_TIME_OFFSET..SERIALIZED_HEADER_TIME_OFFSET + 4)
        .ok_or_else(|| eyre!("fixture block is too short to carry a block time"))?
        .copy_from_slice(&time_bytes);
    encode_coinbase_height(&mut raw_block_bytes, height_val)?;
    let mut block: ZebraBlock = raw_block_bytes.as_slice().zcash_deserialize_into()?;
    block.transactions.extend(extra_transactions);
    let raw_block_bytes = recompute_block_merkle_root(&block.zcash_serialize_to_vec()?)?;
    Ok(SourceBlock::from_raw_block_bytes(
        Network::ZcashRegtest,
        height,
        raw_block_bytes,
    )?)
}

/// Rewrites the fixture coinbase's BIP 34 height push for `height`.
fn encode_coinbase_height(raw_block_bytes: &mut Vec<u8>, height: u32) -> Result<()> {
    let coinbase_height_opcode = raw_block_bytes
        .get_mut(COINBASE_HEIGHT_OPCODE_OFFSET)
        .ok_or_else(|| eyre!("fixture block is too short to carry a coinbase height"))?;
    if height <= 16 {
        *coinbase_height_opcode = 0x50_u8.saturating_add(u8::try_from(height)?);
        return Ok(());
    }
    let pushed_bytes = if height <= 127 {
        vec![u8::try_from(height)?]
    } else {
        ensure!(
            height <= MAX_TWO_BYTE_SCRIPT_HEIGHT,
            "fixture needs a two-byte positive script integer, not height {height}"
        );
        u16::try_from(height)?.to_le_bytes().to_vec()
    };
    let pushed_len = u8::try_from(pushed_bytes.len())?;
    *coinbase_height_opcode = pushed_len;
    let insert_at = COINBASE_HEIGHT_OPCODE_OFFSET + 1;
    raw_block_bytes.splice(insert_at..insert_at, pushed_bytes);
    let script_length = raw_block_bytes
        .get_mut(COINBASE_SCRIPT_LENGTH_OFFSET)
        .ok_or_else(|| eyre!("fixture block is too short to carry a coinbase script length"))?;
    *script_length = script_length
        .checked_add(pushed_len)
        .ok_or_else(|| eyre!("fixture coinbase script is too long"))?;
    Ok(())
}
