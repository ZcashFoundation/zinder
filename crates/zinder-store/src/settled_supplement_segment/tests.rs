use std::{
    error::Error,
    fs::{self, File, OpenOptions},
    io::{self, Read as _, Seek as _, SeekFrom, Write as _},
    path::Path,
    sync::{Arc, atomic::Ordering},
};

use bytes::Bytes;
use parking_lot::Mutex;
use prost::{
    Message as _,
    encoding::{WireType, encode_key, encode_varint},
};
use sha2::{Digest as _, Sha256};
use tempfile::{NamedTempFile, TempDir};
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalTransactionFacts,
    SerializedBytesDigest,
};
use zinder_core::{
    ActionCountingRule, AuthDigest, BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange,
    BlockId, CompactBlock, CompactChainMetadata, CompactSaplingOutput, CompactSaplingSpend,
    CompactShieldedAction, CompactTransaction, CompactTransactionData, CompactTransparentInput,
    CompactTransparentOutput, ConsensusBranchId, LockTime, LockboxDeposit, Network, PrivacyShape,
    TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
    TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentLock,
    TransparentOutPoint, TransparentOutputFact, UnsupportedSection, Wtxid,
    wire::{encode_internal_block_hash, encode_internal_transaction_id},
};
use zinder_proto::compat::lightwalletd::{self, EncodedBlock};

use super::{
    ExplicitTransparentFacts, SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS,
    SETTLED_SUPPLEMENT_SEGMENT_MAGIC, SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES,
    SettledSupplementSegmentError, SettledSupplementSegmentIndex,
    SettledSupplementSegmentOpenOptions, SettledSupplementSegmentReader,
    SettledSupplementSegmentWriteOptions, SettledSupplementSegmentWriter,
    SupplementCompressionCodec, SupplementRowIndexSlice, SupplementSegmentHeader as SegmentHeader,
    SupplementSegmentHeaderFields, SupplementSegmentIdentity,
    format::{
        CHUNK_INDEX_ENTRY_LEN, CompactSupplementRow, DecodedChunkIndexEntry, DecodedRowIndexEntry,
        HEADER_LEN, INDEX_PAGE_ROWS, IndexedChunk, ROW_INDEX_ENTRY_LEN, TRAILER_LEN,
        VALIDATION_INVALID, max_chunk_bytes, max_compressed_chunk_bytes,
    },
    reconstruct_canonical_block_facts, reconstruct_compact_block_artifact,
    section::{
        BlockEnvelopeIdentity, BlockSupplementRecord, CanonicalBlockSupplement,
        CanonicalTransactionSupplement, CompactTransparentSupplementTx, SupplementShieldedAnchors,
        SupplementTxFeeAndBurn, Version7TransactionFacts, decode_block_record, encode_block_record,
        transparent_supplement_from_compact,
    },
    splice_compact_block_wire, validate_indices,
    wire_splice::CompactBlockSpliceSelection,
};
use crate::{
    HeightOrder, PositionalByteSource, SettledShieldedSegmentOpenOptions,
    SettledShieldedSegmentReader, SettledShieldedSegmentWriter, ShieldedProjectionSelection,
    ShieldedSegmentIdentity, positional_source::ByteRange,
};

type TestOutcome<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const fn det_block_hash(seed: u32) -> BlockHash {
    let mut bytes = [0_u8; 32];
    let be = seed.to_be_bytes();
    let le = seed.to_le_bytes();
    bytes[0] = be[0];
    bytes[1] = be[1];
    bytes[2] = be[2];
    bytes[3] = be[3];
    bytes[15] = 0x5A;
    bytes[28] = le[0];
    bytes[29] = le[1];
    bytes[30] = le[2];
    bytes[31] = le[3];
    BlockHash::from_bytes(bytes)
}

const fn det_txid(seed: u8) -> TransactionId {
    let mut bytes = [seed; 32];
    bytes[0] = seed.wrapping_add(1);
    bytes[31] = seed.wrapping_mul(3).wrapping_add(7);
    TransactionId::from_bytes(bytes)
}

const fn sapling_spend(seed: u8) -> CompactSaplingSpend {
    CompactSaplingSpend {
        nullifier: [seed; 32],
    }
}

const fn sapling_output(seed: u8) -> CompactSaplingOutput {
    CompactSaplingOutput {
        commitment: [seed; 32],
        ephemeral_key: [seed.wrapping_add(1); 32],
        ciphertext: [seed.wrapping_add(2); 52],
    }
}

const fn shielded_action(seed: u8) -> CompactShieldedAction {
    CompactShieldedAction {
        nullifier: [seed; 32],
        commitment: [seed.wrapping_add(1); 32],
        ephemeral_key: [seed.wrapping_add(2); 32],
        ciphertext: [seed.wrapping_add(3); 52],
    }
}

const fn t_in(seed: u8, vout_index: u32) -> CompactTransparentInput {
    CompactTransparentInput {
        previous_transaction_id: det_txid(seed),
        previous_output_index: vout_index,
    }
}

fn t_out(zats: u64, script_byte: u8) -> CompactTransparentOutput {
    CompactTransparentOutput {
        value_zat: zats,
        script_pub_key: vec![0x76, 0xa9, 0x14, script_byte, 0x88, 0xac],
    }
}

const fn make_meta(height: u32) -> CompactChainMetadata {
    CompactChainMetadata {
        sapling_commitment_tree_size: 100 + height,
        orchard_commitment_tree_size: 200 + height,
        ironwood_commitment_tree_size: 300 + height,
    }
}

fn empty_block(height: u32) -> CompactBlock {
    CompactBlock::empty(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height.saturating_sub(1)),
        1_735_000_000 + height,
        make_meta(height),
    )
}

fn transparent_only_block(height: u32) -> TestOutcome<CompactBlock> {
    let coinbase = CompactTransaction {
        index: 0,
        transaction_id: det_txid(1),
        data: CompactTransactionData {
            fee_zat: Some(0),
            transparent_outputs: vec![t_out(312_500_000, 0x10)],
            ..CompactTransactionData::default()
        },
    };
    let spend = CompactTransaction {
        index: 1,
        transaction_id: det_txid(2),
        data: CompactTransactionData {
            fee_zat: Some(10_000),
            transparent_inputs: vec![t_in(9, 0), t_in(10, 2)],
            transparent_outputs: vec![t_out(50_000, 0x20), t_out(0, 0x21)],
            ..CompactTransactionData::default()
        },
    };
    Ok(CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        vec![coinbase, spend],
        make_meta(height),
    )?)
}

fn shielded_only_block(height: u32) -> TestOutcome<CompactBlock> {
    let tx = CompactTransaction {
        index: 1,
        transaction_id: det_txid(3),
        data: CompactTransactionData {
            fee_zat: Some(15_000),
            sapling_spends: vec![sapling_spend(0x11)],
            sapling_outputs: vec![sapling_output(0x12)],
            orchard_actions: vec![shielded_action(0x13)],
            ironwood_actions: vec![shielded_action(0x14)],
            ..CompactTransactionData::default()
        },
    };
    Ok(CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        vec![tx],
        make_meta(height),
    )?)
}

fn sapling_deposit_block(height: u32) -> TestOutcome<CompactBlock> {
    let tx = CompactTransaction {
        index: 0,
        transaction_id: det_txid(4),
        data: CompactTransactionData {
            fee_zat: Some(0),
            sapling_outputs: vec![sapling_output(0x25)],
            ..CompactTransactionData::default()
        },
    };
    Ok(CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        vec![tx],
        make_meta(height),
    )?)
}

fn orchard_and_ironwood_block(height: u32) -> TestOutcome<CompactBlock> {
    let orchard_tx = CompactTransaction {
        index: 1,
        transaction_id: det_txid(5),
        data: CompactTransactionData {
            fee_zat: Some(5_000),
            orchard_actions: vec![shielded_action(0x31), shielded_action(0x32)],
            ..CompactTransactionData::default()
        },
    };
    let ironwood_tx = CompactTransaction {
        index: 2,
        transaction_id: det_txid(6),
        data: CompactTransactionData {
            fee_zat: Some(10_000),
            ironwood_actions: vec![shielded_action(0x41)],
            ..CompactTransactionData::default()
        },
    };
    Ok(CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        vec![orchard_tx, ironwood_tx],
        make_meta(height),
    )?)
}

fn mixed_interleaved_block(height: u32) -> TestOutcome<CompactBlock> {
    let coinbase = CompactTransaction {
        index: 0,
        transaction_id: det_txid(10),
        data: CompactTransactionData {
            fee_zat: None,
            transparent_outputs: vec![t_out(100_000, 0x51)],
            ..CompactTransactionData::default()
        },
    };
    let shielded = CompactTransaction {
        index: 1,
        transaction_id: det_txid(11),
        data: CompactTransactionData {
            fee_zat: Some(0),
            orchard_actions: vec![shielded_action(0x52)],
            ..CompactTransactionData::default()
        },
    };
    let mixed_one = CompactTransaction {
        index: 2,
        transaction_id: det_txid(12),
        data: CompactTransactionData {
            fee_zat: Some(20_000),
            sapling_spends: vec![sapling_spend(0x53)],
            orchard_actions: vec![shielded_action(0x54)],
            ironwood_actions: vec![shielded_action(0x55)],
            transparent_inputs: vec![t_in(22, 1)],
            transparent_outputs: vec![t_out(75_000, 0x56)],
            ..CompactTransactionData::default()
        },
    };
    let transparent_mid = CompactTransaction {
        index: 4,
        transaction_id: det_txid(13),
        data: CompactTransactionData {
            fee_zat: Some(5_000),
            transparent_inputs: vec![t_in(23, 0)],
            transparent_outputs: vec![t_out(40_000, 0x57)],
            ..CompactTransactionData::default()
        },
    };
    let deposit_tail = CompactTransaction {
        index: 6,
        transaction_id: det_txid(14),
        data: CompactTransactionData {
            fee_zat: Some(5_000),
            sapling_outputs: vec![sapling_output(0x58)],
            ..CompactTransactionData::default()
        },
    };
    let transparent_tail = CompactTransaction {
        index: 9,
        transaction_id: det_txid(15),
        data: CompactTransactionData {
            fee_zat: None,
            transparent_outputs: vec![t_out(1_000, 0x59)],
            ..CompactTransactionData::default()
        },
    };
    Ok(CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        vec![
            coinbase,
            shielded,
            mixed_one,
            transparent_mid,
            deposit_tail,
            transparent_tail,
        ],
        make_meta(height),
    )?)
}

fn build_rich_corpus(start: u32) -> TestOutcome<Vec<CompactBlock>> {
    Ok(vec![
        empty_block(start),
        transparent_only_block(start + 1)?,
        shielded_only_block(start + 2)?,
        sapling_deposit_block(start + 3)?,
        orchard_and_ironwood_block(start + 4)?,
        mixed_interleaved_block(start + 5)?,
        mixed_interleaved_block(start + 6)?,
    ])
}

fn make_canonical_facts(block: &CompactBlock) -> CanonicalBlockFacts {
    let header = BlockHeaderArtifact::new(
        block.height(),
        block.block_hash(),
        block.previous_block_hash(),
        [0xAA; 32],
        [0xBB; 32],
        i64::from(block.time()),
        0x1d00_ffff,
        [0xCC; 32],
        5,
        1_024,
    );
    let compact_txs = block.transactions();
    let dense_len = compact_txs
        .last()
        .and_then(|tx| usize::try_from(tx.index).ok())
        .map_or(0, |last_idx| last_idx + 1);
    let mut transactions = Vec::with_capacity(dense_len);
    let mut compact_cursor = 0_usize;
    for pos in 0..dense_len {
        let pos_u64 = u64::try_from(pos).unwrap_or(u64::MAX);
        let candidate = compact_txs.get(compact_cursor);
        let matched = candidate.filter(|tx| tx.index == pos_u64);
        if matched.is_some() {
            compact_cursor += 1;
        }
        transactions.push(make_tx_facts(block.height(), pos, matched));
    }
    CanonicalBlockFacts {
        block_header: header,
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[0x99; 8]),
        transactions,
    }
}

type TxFactsSummary = (
    TransactionId,
    TransactionComponentCounts,
    Option<i64>,
    Option<[u8; 32]>,
    Option<i64>,
    PrivacyShape,
);

fn count_entries<T>(entries: &[T]) -> u32 {
    u32::try_from(entries.len()).unwrap_or(0)
}

/// Serialized size of `outputs`: each an 8-byte value and a length-prefixed
/// script.
fn serialized_output_size(outputs: &[CompactTransparentOutput]) -> u32 {
    outputs
        .iter()
        .map(|output| {
            let script_len = count_entries(&output.script_pub_key);
            let length_prefix = if script_len < 253 { 1 } else { 3 };
            8 + length_prefix + script_len
        })
        .sum()
}

fn present_tx_tuple(tx: &CompactTransaction) -> TxFactsSummary {
    (
        tx.transaction_id,
        TransactionComponentCounts {
            transparent_input_count: count_entries(&tx.data.transparent_inputs),
            transparent_output_count: count_entries(&tx.data.transparent_outputs),
            sapling_spend_count: count_entries(&tx.data.sapling_spends),
            sapling_output_count: count_entries(&tx.data.sapling_outputs),
            orchard_action_count: count_entries(&tx.data.orchard_actions),
            ironwood_action_count: count_entries(&tx.data.ironwood_actions),
            sprout_joinsplit_count: 0,
            transparent_legacy_input_size_bytes: 148 * count_entries(&tx.data.transparent_inputs),
            transparent_pq_input_size_bytes: 0,
            transparent_output_size_bytes: serialized_output_size(&tx.data.transparent_outputs),
        },
        (!tx.data.orchard_actions.is_empty()).then_some(-50_000),
        (!tx.data.orchard_actions.is_empty()).then_some([0_u8; 32]),
        (!tx.data.ironwood_actions.is_empty()).then_some(0),
        PrivacyShape::Mixed,
    )
}

fn placeholder_tx_tuple(pos: usize) -> TxFactsSummary {
    (
        det_txid(200_u8.wrapping_add(u8::try_from(pos).unwrap_or(0))),
        TransactionComponentCounts {
            transparent_input_count: 0,
            transparent_output_count: 0,
            sapling_spend_count: 0,
            sapling_output_count: 0,
            orchard_action_count: 0,
            ironwood_action_count: 0,
            sprout_joinsplit_count: 0,
            transparent_legacy_input_size_bytes: 0,
            transparent_pq_input_size_bytes: 0,
            transparent_output_size_bytes: 0,
        },
        None,
        None,
        None,
        PrivacyShape::ShieldedOnly,
    )
}

fn derive_test_inputs(tx: &CompactTransaction) -> Vec<TransparentInputFact> {
    tx.data
        .transparent_inputs
        .iter()
        .enumerate()
        .map(|(idx, tx_in)| {
            TransparentInputFact::new(
                u32::try_from(idx).unwrap_or(0),
                TransparentOutPoint::new(
                    tx_in.previous_transaction_id,
                    tx_in.previous_output_index,
                ),
            )
        })
        .collect()
}

fn derive_test_outputs(tx: &CompactTransaction) -> Vec<TransparentOutputFact> {
    tx.data
        .transparent_outputs
        .iter()
        .enumerate()
        .map(|(idx, tx_out)| {
            TransparentOutputFact::script(
                u32::try_from(idx).unwrap_or(0),
                tx_out.value_zat,
                tx_out.script_pub_key.clone(),
            )
        })
        .collect()
}

fn make_tx_facts(
    block_height: BlockHeight,
    pos: usize,
    maybe_tx: Option<&CompactTransaction>,
) -> CanonicalTransactionFacts {
    let (transaction_id, counts, orchard_bal, orchard_anchor, ironwood_bal, privacy_shape) =
        maybe_tx.map_or_else(|| placeholder_tx_tuple(pos), present_tx_tuple);
    let (transparent_inputs, transparent_outputs) = maybe_tx.map_or_else(
        || (Vec::new(), Vec::new()),
        |tx| (derive_test_inputs(tx), derive_test_outputs(tx)),
    );
    CanonicalTransactionFacts {
        public_facts: TransactionPublicFacts {
            transaction_id,
            auth_digest: Some(AuthDigest::from_bytes([0x11; 32])),
            wtxid: Some(Wtxid::from_bytes([0x22; 64])),
            version: TransactionVersion::V5,
            consensus_branch_id: Some(ConsensusBranchId::new(0xC2D6_D0B4)),
            lock_time: LockTime::Height(block_height),
            expiry_height: Some(BlockHeight::new(block_height.value() + 40)),
            size_bytes: 420 + u32::try_from(pos).unwrap_or(0),
            counts,
            orchard_value_balance_zat: orchard_bal,
            orchard_anchor,
            ironwood_value_balance_zat: ironwood_bal,
            privacy_shape,
            is_coinbase: pos == 0,
            unsupported_sections: vec![UnsupportedSection::FutureShieldedProtocol],
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        },
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[0x33; 16]),
        intrinsic_value_balances: TransactionIntrinsicValueBalances::new(0, -10, 50_000, 0),
        transparent_inputs,
        transparent_outputs,
        post_quantum_inputs: Vec::new(),
        lockbox_deposits: Vec::new(),
    }
}

fn prost_compact_block(
    block: &CompactBlock,
    selection: CompactBlockSpliceSelection,
) -> TestOutcome<EncodedBlock> {
    let mut vtx = Vec::new();
    for tx in block.transactions() {
        if let Some(proto_tx) = prost_compact_tx(tx, selection)? {
            vtx.push(proto_tx);
        }
    }
    let meta = block.chain_metadata();
    let chain_metadata = if selection.nullifiers_only {
        Some(lightwalletd::ChainMetadata::default())
    } else {
        Some(lightwalletd::ChainMetadata {
            sapling_commitment_tree_size: meta.sapling_commitment_tree_size,
            orchard_commitment_tree_size: meta.orchard_commitment_tree_size,
            ironwood_commitment_tree_size: meta.ironwood_commitment_tree_size,
        })
    };
    let proto_block = lightwalletd::CompactBlock {
        height: u64::from(block.height().value()),
        hash: encode_internal_block_hash(block.block_hash()).to_vec(),
        prev_hash: encode_internal_block_hash(block.previous_block_hash()).to_vec(),
        time: block.time(),
        header: Vec::new(),
        vtx,
        chain_metadata,
    };
    Ok(EncodedBlock::encode(&proto_block)?)
}

fn prost_compact_tx(
    tx: &CompactTransaction,
    selection: CompactBlockSpliceSelection,
) -> TestOutcome<Option<lightwalletd::CompactTx>> {
    let has_shielded = !tx.data.sapling_spends.is_empty()
        || !tx.data.sapling_outputs.is_empty()
        || !tx.data.orchard_actions.is_empty()
        || !tx.data.ironwood_actions.is_empty();
    let fee = tx.data.fee_zat.map(u32::try_from).transpose()?.unwrap_or(0);
    let txid = encode_internal_transaction_id(tx.transaction_id).to_vec();
    if !has_shielded {
        return Ok(prost_transparent_only_tx(tx, fee, txid, selection));
    }
    let spends = tx
        .data
        .sapling_spends
        .iter()
        .map(|spend| lightwalletd::CompactSaplingSpend {
            nf: spend.nullifier.to_vec(),
        })
        .collect();
    let outputs = if selection.nullifiers_only {
        Vec::new()
    } else {
        tx.data
            .sapling_outputs
            .iter()
            .map(|output| lightwalletd::CompactSaplingOutput {
                cmu: output.commitment.to_vec(),
                ephemeral_key: output.ephemeral_key.to_vec(),
                ciphertext: output.ciphertext.to_vec(),
            })
            .collect()
    };
    let actions = tx
        .data
        .orchard_actions
        .iter()
        .map(|act| prost_action(act, selection.nullifiers_only))
        .collect();
    let ironwood_actions = tx
        .data
        .ironwood_actions
        .iter()
        .map(|act| prost_action(act, selection.nullifiers_only))
        .collect();
    let (vin, vout) = if !selection.nullifiers_only && selection.include_transparent {
        prost_transparent_parts(tx)
    } else {
        (Vec::new(), Vec::new())
    };
    Ok(Some(lightwalletd::CompactTx {
        index: tx.index,
        txid,
        fee,
        spends,
        outputs,
        actions,
        ironwood_actions,
        vin,
        vout,
        pq_vin: Vec::new(),
        pq_vout: Vec::new(),
    }))
}

fn prost_transparent_only_tx(
    tx: &CompactTransaction,
    fee: u32,
    txid: Vec<u8>,
    selection: CompactBlockSpliceSelection,
) -> Option<lightwalletd::CompactTx> {
    let has_transparent =
        !tx.data.transparent_inputs.is_empty() || !tx.data.transparent_outputs.is_empty();
    if selection.nullifiers_only {
        return selection
            .retain_all_transactions
            .then_some(lightwalletd::CompactTx {
                index: tx.index,
                txid,
                fee,
                spends: Vec::new(),
                outputs: Vec::new(),
                actions: Vec::new(),
                ironwood_actions: Vec::new(),
                vin: Vec::new(),
                vout: Vec::new(),
                pq_vin: Vec::new(),
                pq_vout: Vec::new(),
            });
    }
    if selection.include_transparent && has_transparent {
        let (vin, vout) = prost_transparent_parts(tx);
        return Some(lightwalletd::CompactTx {
            index: tx.index,
            txid,
            fee,
            spends: Vec::new(),
            outputs: Vec::new(),
            actions: Vec::new(),
            ironwood_actions: Vec::new(),
            vin,
            vout,
            pq_vin: Vec::new(),
            pq_vout: Vec::new(),
        });
    }
    selection
        .retain_all_transactions
        .then_some(lightwalletd::CompactTx {
            index: tx.index,
            txid,
            fee,
            spends: Vec::new(),
            outputs: Vec::new(),
            actions: Vec::new(),
            ironwood_actions: Vec::new(),
            vin: Vec::new(),
            vout: Vec::new(),
            pq_vin: Vec::new(),
            pq_vout: Vec::new(),
        })
}

fn prost_action(
    act: &CompactShieldedAction,
    nullifiers_only: bool,
) -> lightwalletd::CompactOrchardAction {
    if nullifiers_only {
        lightwalletd::CompactOrchardAction {
            nullifier: act.nullifier.to_vec(),
            cmx: Vec::new(),
            ephemeral_key: Vec::new(),
            ciphertext: Vec::new(),
        }
    } else {
        lightwalletd::CompactOrchardAction {
            nullifier: act.nullifier.to_vec(),
            cmx: act.commitment.to_vec(),
            ephemeral_key: act.ephemeral_key.to_vec(),
            ciphertext: act.ciphertext.to_vec(),
        }
    }
}

fn prost_transparent_parts(
    tx: &CompactTransaction,
) -> (Vec<lightwalletd::CompactTxIn>, Vec<lightwalletd::TxOut>) {
    let vin = tx
        .data
        .transparent_inputs
        .iter()
        .map(|tx_in| lightwalletd::CompactTxIn {
            prevout_txid: encode_internal_transaction_id(tx_in.previous_transaction_id).to_vec(),
            prevout_index: tx_in.previous_output_index,
        })
        .collect();
    let vout = tx
        .data
        .transparent_outputs
        .iter()
        .map(|tx_out| lightwalletd::TxOut {
            value: tx_out.value_zat,
            script_pub_key: tx_out.script_pub_key.clone(),
        })
        .collect();
    (vin, vout)
}

fn write_paired_segments(
    dir: &Path,
    blocks: &[CompactBlock],
    with_canonical: bool,
    options: SettledSupplementSegmentWriteOptions,
) -> TestOutcome<(
    std::path::PathBuf,
    SettledShieldedSegmentReader,
    SupplementSegmentIdentity,
    SettledSupplementSegmentReader,
)> {
    let first = &blocks[0];
    let last = &blocks[blocks.len() - 1];
    let end_id = BlockId::new(last.height(), last.block_hash());
    let shielded_path = dir.join("seg.zshrng01");
    let sup_path = dir.join("seg.zstsup01");

    let mut shielded_writer = SettledShieldedSegmentWriter::create(
        &shielded_path,
        NamedTempFile::new_in(dir)?,
        ShieldedSegmentIdentity::span(Network::ZcashMainnet, 1, first.height(), end_id),
    )?;
    let mut sup_writer = SettledSupplementSegmentWriter::create(
        &sup_path,
        SupplementSegmentIdentity::span(Network::ZcashMainnet, 1, first.height(), end_id),
        options,
    )?;
    for block in blocks {
        shielded_writer.push(block, 512 + block.transactions().len() * 256)?;
        let facts = with_canonical.then(|| make_canonical_facts(block));
        sup_writer.push(block, facts.as_ref())?;
    }
    let shielded_id = shielded_writer.finish()?;
    let sup_id = sup_writer.finish()?;

    let shielded_reader = SettledShieldedSegmentReader::open(
        &shielded_path,
        &shielded_id,
        SettledShieldedSegmentOpenOptions::default(),
    )?;
    let sup_reader = SettledSupplementSegmentReader::open(
        &sup_path,
        &sup_id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    Ok((sup_path, shielded_reader, sup_id, sup_reader))
}

#[allow(
    clippy::disallowed_methods,
    reason = "test constructs raw zstd test payloads directly"
)]
fn build_synthetic_segment_bytes(
    start_height: u32,
    records: &[(CompactBlock, BlockSupplementRecord)],
    codec: SupplementCompressionCodec,
    chunk_blocks: u16,
) -> TestOutcome<(Vec<u8>, SupplementSegmentIdentity)> {
    let mut chunks = Vec::new();
    let mut rows = Vec::new();
    let mut body_bytes = Vec::new();
    for group in records.chunks(usize::from(chunk_blocks)) {
        let mut raw_chunk = Vec::new();
        for (block, record) in group {
            let env = BlockEnvelopeIdentity {
                height: block.height(),
                block_hash_wire: encode_internal_block_hash(block.block_hash()),
                prev_hash_wire: encode_internal_block_hash(block.previous_block_hash()),
                block_time: block.time(),
            };
            let (encoded, row_flags) = encode_block_record(env, record)?;
            let chunk_rel_offset = u32::try_from(raw_chunk.len())?;
            let uncompressed_len = u32::try_from(encoded.len())?;
            let payload_sha256: [u8; 32] = Sha256::digest(&encoded).into();
            raw_chunk.extend_from_slice(&encoded);
            rows.push(DecodedRowIndexEntry {
                block_hash_wire: encode_internal_block_hash(block.block_hash()),
                payload_sha256,
                chunk_rel_offset,
                uncompressed_len,
                block_time: block.time(),
                row_flags,
            });
        }
        let chunk_uncompressed_len = u32::try_from(raw_chunk.len())?;
        #[allow(
            clippy::wildcard_enum_match_arm,
            reason = "SupplementCompressionCodec is #[non_exhaustive] across crate boundaries."
        )]
        let frame = match codec {
            SupplementCompressionCodec::None => raw_chunk,
            SupplementCompressionCodec::Zstd => zstd::bulk::compress(&raw_chunk, 3)?,
            other => {
                return Err(Box::new(SettledSupplementSegmentError::InvalidCodecId(
                    other.id(),
                )));
            }
        };
        let chunk_sha256: [u8; 32] = Sha256::digest(&frame).into();
        let data_rel_offset = u64::try_from(body_bytes.len())?;
        body_bytes.extend_from_slice(&frame);
        chunks.push(DecodedChunkIndexEntry {
            data_rel_offset,
            compressed_len: u32::try_from(frame.len())?,
            uncompressed_len: chunk_uncompressed_len,
            chunk_sha256,
        });
    }
    assemble_segment_file(
        start_height,
        records,
        (codec, chunk_blocks),
        (&body_bytes, &chunks, &rows),
    )
}

fn assemble_segment_file(
    start_height: u32,
    records: &[(CompactBlock, BlockSupplementRecord)],
    encoding: (SupplementCompressionCodec, u16),
    parts: (&[u8], &[DecodedChunkIndexEntry], &[DecodedRowIndexEntry]),
) -> TestOutcome<(Vec<u8>, SupplementSegmentIdentity)> {
    let first = &records[0].0;
    let last = &records[records.len() - 1].0;
    let (body_bytes, chunks, rows) = parts;
    let data_offset = HEADER_LEN as u64;
    let chunk_index_offset = data_offset + u64::try_from(body_bytes.len())?;
    let chunk_bytes = u64::try_from(chunks.len() * CHUNK_INDEX_ENTRY_LEN)?;
    let row_index_offset = chunk_index_offset + chunk_bytes;
    let header = SegmentHeader::new(SupplementSegmentHeaderFields {
        network_tag: Network::ZcashMainnet.id(),
        artifact_schema_version: 1,
        segment_flags: 0,
        codec_id: encoding.0.id(),
        chunk_blocks: encoding.1,
        start_height,
        block_count: u32::try_from(rows.len())?,
        first_prev_hash_wire: encode_internal_block_hash(first.previous_block_hash()),
        last_block_hash_wire: encode_internal_block_hash(last.block_hash()),
        data_offset,
        chunk_index_offset,
        row_index_offset,
    })?;
    let mut file_bytes = Vec::new();
    file_bytes.extend_from_slice(&header.encode());
    file_bytes.extend_from_slice(body_bytes);
    for entry in chunks {
        file_bytes.extend_from_slice(&entry.encode());
    }
    for entry in rows {
        file_bytes.extend_from_slice(&entry.encode());
    }
    let sha256: [u8; 32] = Sha256::digest(&file_bytes).into();
    file_bytes.extend_from_slice(&sha256);
    let mut index_digest = Sha256::new();
    index_digest.update(&file_bytes[..HEADER_LEN]);
    index_digest.update(&file_bytes[usize::try_from(chunk_index_offset)?..]);
    let mut identity = SupplementSegmentIdentity::span(
        Network::ZcashMainnet,
        1,
        BlockHeight::new(start_height),
        BlockId::new(last.height(), last.block_hash()),
    );
    identity.sha256 = sha256;
    identity.index_sha256 = index_digest.finalize().into();
    Ok((file_bytes, identity))
}

#[test]
fn splice_wire_matches_prost_across_all_block_shapes_and_modes() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = build_rich_corpus(500)?;
    let (_path, shielded_reader, _sup_id, sup_reader) = write_paired_segments(
        dir.path(),
        &blocks,
        true,
        SettledSupplementSegmentWriteOptions {
            codec: SupplementCompressionCodec::Zstd,
            chunk_blocks: 3,
        },
    )?;

    let range = BlockHeightRange::inclusive(BlockHeight::new(500), BlockHeight::new(506));
    let shielded_frames = shielded_reader.read_projected_range(
        range,
        HeightOrder::Ascending,
        ShieldedProjectionSelection::DEFAULT_SHIELDED,
    )?;

    let selections = [
        CompactBlockSpliceSelection::FULL_BLOCK,
        CompactBlockSpliceSelection::RANGE_WITH_TRANSPARENT,
        CompactBlockSpliceSelection::DEFAULT_SHIELDED,
        CompactBlockSpliceSelection::DEFAULT_NULLIFIERS,
        CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
    ];
    for selection in selections {
        let spliced = sup_reader.splice_encoded_range_wire(
            BlockHeight::new(500),
            &shielded_frames,
            selection,
        )?;
        assert_eq!(spliced.len(), blocks.len());
        for (block, (actual, shielded)) in blocks
            .iter()
            .zip(spliced.iter().zip(shielded_frames.iter()))
        {
            let oracle = prost_compact_block(block, selection)?;
            assert_eq!(actual.as_length_prefixed(), oracle.as_length_prefixed());
            let unary =
                sup_reader.splice_block_wire(block.height(), &shielded.payload(), selection)?;
            assert_eq!(unary.as_length_prefixed(), oracle.as_length_prefixed());
        }
    }
    Ok(())
}

#[test]
fn reconstruct_roundtrip_recovers_artifacts_and_preserves_zero_fee_vs_none() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = build_rich_corpus(700)?;
    let (_path, shielded_reader, _sup_id, sup_reader) = write_paired_segments(
        dir.path(),
        &blocks,
        true,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(700), BlockHeight::new(706));
    let shielded_frames = shielded_reader.read_projected_range(
        range,
        HeightOrder::Ascending,
        ShieldedProjectionSelection::DEFAULT_SHIELDED,
    )?;
    let payloads: Vec<bytes::Bytes> = shielded_frames.iter().map(EncodedBlock::payload).collect();
    let reconstructed = sup_reader.reconstruct_range(BlockHeight::new(700), &payloads)?;
    assert_eq!(reconstructed, blocks);

    for (block, payload) in blocks.iter().zip(payloads.iter()) {
        let single = sup_reader.reconstruct_block(block.height(), payload)?;
        assert_eq!(&single, block);
    }
    Ok(())
}

#[test]
fn chunked_zstd_and_none_roundtrip_across_chunk_boundaries() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = build_rich_corpus(1_000)?;
    for (label, codec, chunk_blocks) in [
        ("zstd-1", SupplementCompressionCodec::Zstd, 1),
        ("zstd-3", SupplementCompressionCodec::Zstd, 3),
        ("none-3", SupplementCompressionCodec::None, 3),
        ("zstd-16", SupplementCompressionCodec::Zstd, 16),
    ] {
        let sub = dir.path().join(label);
        fs::create_dir(&sub)?;
        let (_path, _shielded, _id, reader) = write_paired_segments(
            &sub,
            &blocks,
            true,
            SettledSupplementSegmentWriteOptions {
                codec,
                chunk_blocks,
            },
        )?;
        assert_eq!(reader.codec(), codec);
        assert_eq!(reader.chunk_blocks(), chunk_blocks);
        assert_eq!(reader.block_count(), blocks.len());
        let range = reader.read_range(BlockHeight::new(1_000), BlockHeight::new(1_006))?;
        assert_eq!(range.len(), blocks.len());
        assert!(!reader.has_transparent_at(BlockHeight::new(1_000))?);
        assert!(reader.has_transparent_at(BlockHeight::new(1_001))?);
        assert!(reader.has_transparent_at(BlockHeight::new(1_002))?);
        assert!(reader.has_transparent_at(BlockHeight::new(1_005))?);
        assert_eq!(
            reader.read_transparent_block(BlockHeight::new(1_001))?,
            range[1].transparent_transactions
        );
        let meta = reader.read_canonical_metadata(BlockHeight::new(1_005))?;
        assert!(meta.is_some());
        assert!(matches!(
            reader.read_block(BlockHeight::new(999)),
            Err(SettledSupplementSegmentError::HeightOutOfRange { .. })
        ));
        assert!(matches!(
            reader.read_range(BlockHeight::new(1_004), BlockHeight::new(1_002)),
            Err(SettledSupplementSegmentError::HeightOutOfRange { .. })
        ));
    }
    Ok(())
}

#[test]
fn tag2_canonical_metadata_and_explicit_zero_anchors_roundtrip() -> TestOutcome {
    let dir = TempDir::new()?;
    let block = mixed_interleaved_block(200)?;
    let facts = make_canonical_facts(&block);
    let mut canonical = CanonicalBlockSupplement::from_canonical_facts(&facts, Some(&block))?;
    canonical.transactions[0].shielded_anchors = SupplementShieldedAnchors {
        orchard: Some([0_u8; 32]),
        ironwood: Some([0_u8; 32]),
        sapling: Some([0x77; 32]),
    };
    canonical.transactions[0].public_facts.orchard_anchor = Some([0_u8; 32]);
    canonical.transactions[0].public_facts.version = TransactionVersion::Unsupported {
        effective_version: 7,
        version_group_id: Some(0xABCD_1234),
    };
    canonical.transactions[0].fee_and_burn = SupplementTxFeeAndBurn {
        fee_zat: Some(0),
        burn_zat: Some(12_345),
    };

    let path = dir.path().join("anchors.zstsup01");
    let end_id = BlockId::new(block.height(), block.block_hash());
    let mut writer = SettledSupplementSegmentWriter::create(
        &path,
        SupplementSegmentIdentity::span(Network::ZcashMainnet, 1, block.height(), end_id),
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(&block),
        canonical_metadata: Some(canonical.clone()),
    };
    writer.push_record(end_id, block.previous_block_hash(), block.time(), &record)?;
    let id = writer.finish()?;
    let reader = SettledSupplementSegmentReader::open(
        &path,
        &id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    let read_back = reader.read_canonical_metadata(block.height())?;
    assert_eq!(read_back.as_ref(), Some(&canonical));
    Ok(())
}

fn single_large_script_block(height: u32, script_len: usize) -> TestOutcome<CompactBlock> {
    let tx = CompactTransaction {
        index: 0,
        transaction_id: det_txid(90),
        data: CompactTransactionData {
            fee_zat: Some(1_000),
            transparent_outputs: vec![CompactTransparentOutput {
                value_zat: 50_000,
                script_pub_key: vec![0xAA; script_len],
            }],
            ..CompactTransactionData::default()
        },
    };
    Ok(CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        vec![tx],
        make_meta(height),
    )?)
}

#[test]
fn supports_over_2mib_block_and_enforces_16mib_cap() -> TestOutcome {
    let dir = TempDir::new()?;
    let big_block = single_large_script_block(42, 3 * 1024 * 1024)?;
    let ok_path = dir.path().join("over_2mib.zstsup01");
    let end_id = BlockId::new(big_block.height(), big_block.block_hash());
    let mut writer = SettledSupplementSegmentWriter::create(
        &ok_path,
        SupplementSegmentIdentity::span(Network::ZcashMainnet, 1, big_block.height(), end_id),
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    writer.push(&big_block, None)?;
    let id = writer.finish()?;
    let reader = SettledSupplementSegmentReader::open(
        &ok_path,
        &id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert_eq!(
        reader.read_transparent_block(BlockHeight::new(42))?.len(),
        1
    );

    let oversize_block = single_large_script_block(43, SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES)?;
    let mut fail_writer = SettledSupplementSegmentWriter::create(
        dir.path().join("too_big.zstsup01"),
        SupplementSegmentIdentity::span(
            Network::ZcashMainnet,
            1,
            oversize_block.height(),
            BlockId::new(oversize_block.height(), oversize_block.block_hash()),
        ),
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let outcome = fail_writer.push(&oversize_block, None);
    assert!(matches!(
        outcome,
        Err(SettledSupplementSegmentError::PayloadLimitExceeded { .. })
    ));
    Ok(())
}

fn synthetic_header(chunk_blocks: u16, data_len: u64) -> TestOutcome<SegmentHeader> {
    Ok(SegmentHeader::new(SupplementSegmentHeaderFields {
        network_tag: Network::ZcashMainnet.id(),
        artifact_schema_version: 1,
        segment_flags: 0,
        codec_id: 1,
        chunk_blocks,
        start_height: 10,
        block_count: 1,
        first_prev_hash_wire: [0x11; 32],
        last_block_hash_wire: [0x22; 32],
        data_offset: HEADER_LEN as u64,
        chunk_index_offset: HEADER_LEN as u64 + data_len,
        row_index_offset: HEADER_LEN as u64 + data_len + CHUNK_INDEX_ENTRY_LEN as u64,
    })?)
}

const fn synthetic_row(uncompressed_len: u32) -> DecodedRowIndexEntry {
    DecodedRowIndexEntry {
        block_hash_wire: [0x22; 32],
        payload_sha256: [0x33; 32],
        chunk_rel_offset: 0,
        uncompressed_len,
        block_time: 100,
        row_flags: 0,
    }
}

fn synthetic_chunk(compressed_len: u32, uncompressed_len: u32) -> IndexedChunk {
    IndexedChunk::from_entry(&DecodedChunkIndexEntry {
        data_rel_offset: 0,
        compressed_len,
        uncompressed_len,
        chunk_sha256: [0x44; 32],
    })
}

#[test]
fn validate_indices_rejects_oversized_bounds_before_allocation_on_both_paths() -> TestOutcome {
    let chunk_limit = max_chunk_bytes(16)?;
    let max_block_u32 = u32::try_from(SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES)?;
    let ok_header = synthetic_header(16, 128)?;
    validate_indices(
        &ok_header,
        SupplementCompressionCodec::Zstd,
        &[synthetic_chunk(128, max_block_u32)],
        &[synthetic_row(max_block_u32)],
        None,
    )?;

    assert!(matches!(
        validate_indices(
            &synthetic_header(16, u64::from(u32::MAX))?,
            SupplementCompressionCodec::Zstd,
            &[synthetic_chunk(u32::MAX, 1_024)],
            &[synthetic_row(1_024)],
            None,
        ),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));

    let digest = [0x44; 32];
    assert!(matches!(
        validate_indices(
            &synthetic_header(16, 128)?,
            SupplementCompressionCodec::Zstd,
            &[synthetic_chunk(128, chunk_limit + 1)],
            &[synthetic_row(128)],
            Some(&[digest]),
        ),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));

    assert!(matches!(
        validate_indices(
            &ok_header,
            SupplementCompressionCodec::Zstd,
            &[synthetic_chunk(128, max_block_u32 + 1)],
            &[synthetic_row(max_block_u32 + 1)],
            None,
        ),
        Err(SettledSupplementSegmentError::PayloadLimitExceeded { .. })
    ));

    assert!(matches!(
        validate_indices(
            &synthetic_header(16, 100)?,
            SupplementCompressionCodec::None,
            &[synthetic_chunk(100, 200)],
            &[synthetic_row(200)],
            None,
        ),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    Ok(())
}

#[test]
fn validate_indices_enforces_codec_specific_compressed_bounds() -> TestOutcome {
    let _ = max_compressed_chunk_bytes(
        SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS,
        SupplementCompressionCodec::Zstd,
    )?;
    let uncompressed_single = max_chunk_bytes(1)?;
    let zstd_single = max_compressed_chunk_bytes(1, SupplementCompressionCodec::Zstd)?;
    assert!(zstd_single > uncompressed_single);
    validate_indices(
        &synthetic_header(1, u64::from(zstd_single))?,
        SupplementCompressionCodec::Zstd,
        &[synthetic_chunk(zstd_single, uncompressed_single)],
        &[synthetic_row(uncompressed_single)],
        None,
    )?;
    assert!(matches!(
        validate_indices(
            &synthetic_header(1, u64::from(zstd_single) + 1)?,
            SupplementCompressionCodec::Zstd,
            &[synthetic_chunk(zstd_single + 1, uncompressed_single)],
            &[synthetic_row(uncompressed_single)],
            None,
        ),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    assert!(matches!(
        validate_indices(
            &synthetic_header(1, u64::from(uncompressed_single) + 1)?,
            SupplementCompressionCodec::None,
            &[synthetic_chunk(
                uncompressed_single + 1,
                uncompressed_single
            )],
            &[synthetic_row(uncompressed_single)],
            None,
        ),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    Ok(())
}

#[test]
fn header_flags_codec_reserved_bytes_and_writer_linkage_fail_closed() -> TestOutcome {
    let base = synthetic_header(16, 64)?.encode();
    assert_eq!(&base[..8], SETTLED_SUPPLEMENT_SEGMENT_MAGIC);
    assert!(SegmentHeader::decode_unchecked(&base).is_ok());

    let mut bad_flags = base;
    bad_flags[15] = 0x01;
    assert!(matches!(
        SegmentHeader::decode_unchecked(&bad_flags),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));

    let mut bad_codec = base;
    bad_codec[17] = 9;
    assert!(matches!(
        SegmentHeader::decode_unchecked(&bad_codec),
        Err(SettledSupplementSegmentError::InvalidCodecId(9))
    ));

    let mut non_zero_reserved = base;
    non_zero_reserved[127] = 1;
    assert!(matches!(
        SegmentHeader::decode_unchecked(&non_zero_reserved),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));

    let dir = TempDir::new()?;
    let b0 = empty_block(10);
    let b1 = empty_block(11);
    let mut writer = SettledSupplementSegmentWriter::create(
        dir.path().join("link.zstsup01"),
        SupplementSegmentIdentity::span(
            Network::ZcashMainnet,
            1,
            b0.height(),
            BlockId::new(b1.height(), b1.block_hash()),
        ),
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    writer.push(&b0, None)?;
    let wrong_prev = CompactBlock::empty(
        BlockId::new(b1.height(), b1.block_hash()),
        det_block_hash(999),
        123,
        make_meta(11),
    );
    assert!(matches!(
        writer.push(&wrong_prev, None),
        Err(SettledSupplementSegmentError::ChainLinkage(_))
    ));
    assert!(matches!(
        writer.finish(),
        Err(SettledSupplementSegmentError::ChainLinkage(_))
    ));
    Ok(())
}

#[test]
fn writer_rejects_sparse_or_mismatched_canonical_facts() -> TestOutcome {
    let dir = TempDir::new()?;
    let block = mixed_interleaved_block(450)?;
    let id = BlockId::new(block.height(), block.block_hash());
    let mut missing_facts = make_canonical_facts(&block);
    missing_facts.transactions.pop();
    let mut writer_missing = SettledSupplementSegmentWriter::create(
        dir.path().join("missing_fact.zstsup01"),
        SupplementSegmentIdentity::span(Network::ZcashMainnet, 1, block.height(), id),
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    assert!(matches!(
        writer_missing.push(&block, Some(&missing_facts)),
        Err(SettledSupplementSegmentError::ChainLinkage(_))
    ));

    let mut wrong_txid = make_canonical_facts(&block);
    wrong_txid.transactions[4].public_facts.transaction_id = det_txid(254);
    let mut writer_mismatch = SettledSupplementSegmentWriter::create(
        dir.path().join("wrong_txid.zstsup01"),
        SupplementSegmentIdentity::span(Network::ZcashMainnet, 1, block.height(), id),
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    assert!(matches!(
        writer_mismatch.push(&block, Some(&wrong_txid)),
        Err(SettledSupplementSegmentError::ChainLinkage(_))
    ));
    Ok(())
}

#[test]
fn envelope_and_section_tags_fail_closed_on_mandatory_and_skip_optional() -> TestOutcome {
    let dir = TempDir::new()?;
    let block = empty_block(80);
    let record = BlockSupplementRecord {
        transparent_transactions: Vec::new(),
        canonical_metadata: None,
    };
    let (mut bytes, _initial_id) = build_synthetic_segment_bytes(
        80,
        &[(block.clone(), record)],
        SupplementCompressionCodec::None,
        16,
    )?;

    let optional_payload = [0xAA, 0xBB];
    let header = SegmentHeader::decode_unchecked(bytes[..HEADER_LEN].try_into()?)?;
    let base_row = &bytes[HEADER_LEN..usize::try_from(header.chunk_index_offset())?];

    let mut opt_row = base_row.to_vec();
    opt_row.extend_from_slice(&build_section_bytes(0x8003, 1, 0, &optional_payload));
    let rebuilt_ok = rebuild_single_row_segment(&block, &opt_row)?;
    let ok_path = dir.path().join("opt_section.zstsup01");
    fs::write(&ok_path, &rebuilt_ok.0)?;
    let reader = SettledSupplementSegmentReader::open(
        &ok_path,
        &rebuilt_ok.1,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert_eq!(
        reader.read_transparent_block(BlockHeight::new(80))?.len(),
        0
    );

    let mut bad_row = base_row.to_vec();
    bad_row.extend_from_slice(&build_section_bytes(0x0003, 1, 0, &optional_payload));
    let bad_seg = rebuild_single_row_segment(&block, &bad_row)?;
    let bad_path = dir.path().join("mand_section.zstsup01");
    fs::write(&bad_path, &bad_seg.0)?;
    let bad_reader = SettledSupplementSegmentReader::open(
        &bad_path,
        &bad_seg.1,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert!(matches!(
        bad_reader.read_block(BlockHeight::new(80)),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));

    bytes[HEADER_LEN] = 2;
    let bad_ver_row = &bytes[HEADER_LEN..usize::try_from(header.chunk_index_offset())?];
    let bad_ver = rebuild_single_row_segment(&block, bad_ver_row)?;
    let ver_path = dir.path().join("bad_env_ver.zstsup01");
    fs::write(&ver_path, &bad_ver.0)?;
    let ver_reader = SettledSupplementSegmentReader::open(
        &ver_path,
        &bad_ver.1,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert!(matches!(
        ver_reader.read_block(BlockHeight::new(80)),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn tag2_extension_tlvs_fail_closed_on_mandatory_and_skip_optional() -> TestOutcome {
    let dir = TempDir::new()?;
    let block = shielded_only_block(81)?;
    let facts = make_canonical_facts(&block);
    let record = BlockSupplementRecord {
        transparent_transactions: Vec::new(),
        canonical_metadata: Some(CanonicalBlockSupplement::from_canonical_facts(
            &facts,
            Some(&block),
        )?),
    };
    let (bytes, _id) = build_synthetic_segment_bytes(
        81,
        &[(block.clone(), record)],
        SupplementCompressionCodec::None,
        16,
    )?;
    let header = SegmentHeader::decode_unchecked(bytes[..HEADER_LEN].try_into()?)?;
    let row_bytes = bytes[HEADER_LEN..usize::try_from(header.chunk_index_offset())?].to_vec();

    let opt_tlv = append_block_tlv(&row_bytes, 0x8001, &[0xDE, 0xAD])?;
    let opt_seg = rebuild_single_row_segment(&block, &opt_tlv)?;
    let opt_path = dir.path().join("tag2_opt_tlv.zstsup01");
    fs::write(&opt_path, &opt_seg.0)?;
    let opt_reader = SettledSupplementSegmentReader::open(
        &opt_path,
        &opt_seg.1,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    let opt_meta = opt_reader.read_canonical_metadata(BlockHeight::new(81))?;
    assert!(opt_meta.is_some());

    let mand_tlv = append_block_tlv(&row_bytes, 0x0001, &[0xDE, 0xAD])?;
    let mand_seg = rebuild_single_row_segment(&block, &mand_tlv)?;
    let mand_path = dir.path().join("tag2_mand_tlv.zstsup01");
    fs::write(&mand_path, &mand_seg.0)?;
    let mand_reader = SettledSupplementSegmentReader::open(
        &mand_path,
        &mand_seg.1,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert!(matches!(
        mand_reader.read_block(BlockHeight::new(81)),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn tag2_counts_without_transparent_sizes_fail_closed() -> TestOutcome {
    let dir = TempDir::new()?;
    let block = transparent_only_block(82)?;
    let facts = make_canonical_facts(&block);
    let mut canonical = CanonicalBlockSupplement::from_canonical_facts(&facts, Some(&block))?;
    let spend = canonical
        .transactions
        .iter_mut()
        .find(|tx| tx.public_facts.counts.transparent_input_count > 0)
        .ok_or("transparent block has no spend")?;
    spend
        .public_facts
        .counts
        .transparent_legacy_input_size_bytes = 0;

    let path = dir.path().join("tag2_unsized.zstsup01");
    let end_id = BlockId::new(block.height(), block.block_hash());
    let mut writer = SettledSupplementSegmentWriter::create(
        &path,
        SupplementSegmentIdentity::span(Network::ZcashMainnet, 82, block.height(), end_id),
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(&block),
        canonical_metadata: Some(canonical),
    };
    writer.push_record(end_id, block.previous_block_hash(), block.time(), &record)?;
    let id = writer.finish()?;
    let reader = SettledSupplementSegmentReader::open(
        &path,
        &id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert!(matches!(
        reader.read_canonical_metadata(block.height()),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

fn append_block_tlv(base_row: &[u8], ext_tag: u16, ext_payload: &[u8]) -> TestOutcome<Vec<u8>> {
    let env_hdr_len = 74;
    let tag1_len = u32::from_be_bytes(base_row[env_hdr_len + 5..env_hdr_len + 9].try_into()?);
    let tag2_hdr_off = env_hdr_len + 9 + usize::try_from(tag1_len)?;
    let tag2_len = u32::from_be_bytes(base_row[tag2_hdr_off + 5..tag2_hdr_off + 9].try_into()?);
    let mut out = base_row[..base_row.len() - 2].to_vec();
    out.extend_from_slice(&1_u16.to_be_bytes());
    out.extend_from_slice(&ext_tag.to_be_bytes());
    out.extend_from_slice(&u32::try_from(ext_payload.len())?.to_be_bytes());
    out.extend_from_slice(ext_payload);
    let new_tag2_len = u32::try_from(usize::try_from(tag2_len)? + 6 + ext_payload.len())?;
    out[tag2_hdr_off + 5..tag2_hdr_off + 9].copy_from_slice(&new_tag2_len.to_be_bytes());
    Ok(out)
}

/// Gives the last Tag 2 transaction of `base_row` the extension TLV
/// `ext_tag`, when neither that transaction nor the block has one yet.
fn append_last_transaction_tlv(
    base_row: &[u8],
    ext_tag: u16,
    ext_payload: &[u8],
) -> TestOutcome<Vec<u8>> {
    let env_hdr_len = 74;
    let tag1_len = u32::from_be_bytes(base_row[env_hdr_len + 5..env_hdr_len + 9].try_into()?);
    let tag2_hdr_off = env_hdr_len + 9 + usize::try_from(tag1_len)?;
    let tag2_len = u32::from_be_bytes(base_row[tag2_hdr_off + 5..tag2_hdr_off + 9].try_into()?);
    // The row ends with the last transaction's TLV count, then the block's.
    let counts_at = base_row.len().checked_sub(4).ok_or("row is too short")?;
    if base_row[counts_at..] != [0, 0, 0, 0] {
        return Err("the last transaction or the block already has an extension TLV".into());
    }
    let mut out = base_row[..counts_at].to_vec();
    out.extend_from_slice(&1_u16.to_be_bytes());
    out.extend_from_slice(&ext_tag.to_be_bytes());
    out.extend_from_slice(&u32::try_from(ext_payload.len())?.to_be_bytes());
    out.extend_from_slice(ext_payload);
    out.extend_from_slice(&0_u16.to_be_bytes());
    let new_tag2_len = u32::try_from(usize::try_from(tag2_len)? + 6 + ext_payload.len())?;
    out[tag2_hdr_off + 5..tag2_hdr_off + 9].copy_from_slice(&new_tag2_len.to_be_bytes());
    Ok(out)
}

fn build_section_bytes(tag: u16, version: u16, flags: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&tag.to_be_bytes());
    out.extend_from_slice(&version.to_be_bytes());
    out.push(flags);
    out.extend_from_slice(&u32::try_from(payload.len()).unwrap_or(0).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn rebuild_single_row_segment(
    block: &CompactBlock,
    row_bytes: &[u8],
) -> TestOutcome<(Vec<u8>, SupplementSegmentIdentity)> {
    let payload_sha256: [u8; 32] = Sha256::digest(row_bytes).into();
    let row_len = u32::try_from(row_bytes.len())?;
    let chunk = DecodedChunkIndexEntry {
        data_rel_offset: 0,
        compressed_len: row_len,
        uncompressed_len: row_len,
        chunk_sha256: payload_sha256,
    };
    let mut row = DecodedRowIndexEntry {
        block_hash_wire: encode_internal_block_hash(block.block_hash()),
        payload_sha256,
        chunk_rel_offset: 0,
        uncompressed_len: row_len,
        block_time: block.time(),
        row_flags: 0,
    };
    let tag1_count_off = 74 + 9;
    let tag1_count = u32::from_be_bytes(row_bytes[tag1_count_off..tag1_count_off + 4].try_into()?);
    let tag1_len = u32::from_be_bytes(row_bytes[74 + 5..74 + 9].try_into()?);
    let after_tag1 = 74 + 9 + usize::try_from(tag1_len)?;
    if tag1_count > 0 {
        row.row_flags |= 0x01;
    }
    if row_bytes.get(after_tag1..after_tag1 + 2) == Some(&2_u16.to_be_bytes()[..]) {
        row.row_flags |= 0x02;
    }
    assemble_segment_file(
        block.height().value(),
        &[(
            block.clone(),
            BlockSupplementRecord {
                transparent_transactions: Vec::new(),
                canonical_metadata: None,
            },
        )],
        (SupplementCompressionCodec::None, 16),
        (row_bytes, &[chunk], &[row]),
    )
}

#[test]
fn wire_splice_rejects_mismatched_txid_fee_unexpected_vin_or_wrong_hash() -> TestOutcome {
    let block = mixed_interleaved_block(300)?;
    let proto_mixed = prost_compact_block(&block, CompactBlockSpliceSelection::DEFAULT_SHIELDED)?;
    let sup = vec![CompactTransparentSupplementTx {
        index: 2,
        transaction_id: det_txid(99),
        fee_zat: Some(20_000),
        transparent_inputs: vec![t_in(22, 1)],
        transparent_outputs: vec![t_out(75_000, 0x56)],
        post_quantum_inputs: Vec::new(),
        post_quantum_outputs: Vec::new(),
    }];
    assert!(matches!(
        splice_compact_block_wire(
            &proto_mixed.payload(),
            &sup,
            CompactBlockSpliceSelection::FULL_BLOCK,
        ),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));

    let full_proto = prost_compact_block(&block, CompactBlockSpliceSelection::FULL_BLOCK)?;
    assert!(matches!(
        splice_compact_block_wire(
            &full_proto.payload(),
            &[],
            CompactBlockSpliceSelection::DEFAULT_SHIELDED,
        ),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));

    let dir = TempDir::new()?;
    let (_p, shielded_reader, _id, sup_reader) = write_paired_segments(
        dir.path(),
        &[empty_block(300), mixed_interleaved_block(301)?],
        false,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let wrong_height_payload = shielded_reader.read_projected_range(
        BlockHeightRange::inclusive(BlockHeight::new(300), BlockHeight::new(300)),
        HeightOrder::Ascending,
        ShieldedProjectionSelection::DEFAULT_SHIELDED,
    )?[0]
        .payload();
    assert!(matches!(
        sup_reader.splice_block_wire(
            BlockHeight::new(301),
            &wrong_height_payload,
            CompactBlockSpliceSelection::FULL_BLOCK,
        ),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(sup_reader.read_block(BlockHeight::new(301)).is_ok());
    Ok(())
}

fn assert_post_admit_chunk_tamper_sticky(
    seg_path: &Path,
    dir: &Path,
    seg_id: &SupplementSegmentIdentity,
    shielded_reader: &SettledShieldedSegmentReader,
    target_height: BlockHeight,
) -> TestOutcome {
    let post_path = dir.join("post_admit.zstsup01");
    fs::copy(seg_path, &post_path)?;
    let post_reader = SettledSupplementSegmentReader::open(
        &post_path,
        seg_id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    flip_byte_at(&post_path, u64::try_from(HEADER_LEN + 8)?)?;
    assert!(matches!(
        post_reader.read_block(target_height),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    let shielded_frame = shielded_reader.read_projected_range(
        BlockHeightRange::inclusive(target_height, target_height),
        HeightOrder::Ascending,
        ShieldedProjectionSelection::DEFAULT_SHIELDED,
    )?[0]
        .payload();
    assert!(matches!(
        post_reader.has_transparent_at(target_height),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(matches!(
        post_reader.splice_block_wire(
            target_height,
            &shielded_frame,
            CompactBlockSpliceSelection::DEFAULT_SHIELDED,
        ),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(matches!(
        post_reader.reconstruct_block(target_height, &shielded_frame),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn tamper_header_indexes_chunk_trailer_and_post_admission_sticky_invalid() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = build_rich_corpus(600)?;
    let (seg_path, shielded_reader, seg_id, reader) = write_paired_segments(
        dir.path(),
        &blocks,
        false,
        SettledSupplementSegmentWriteOptions {
            codec: SupplementCompressionCodec::Zstd,
            chunk_blocks: 3,
        },
    )?;
    let raw_bytes = fs::read(&seg_path)?;
    let raw_header = SegmentHeader::decode_unchecked(raw_bytes[..HEADER_LEN].try_into()?)?;
    for offset in [
        0_u64,
        raw_header.chunk_index_offset(),
        raw_header.row_index_offset(),
        u64::try_from(raw_bytes.len() - 1)?,
    ] {
        let tampered_path = dir.path().join(format!("tamper_idx_{offset}.zstsup01"));
        fs::copy(&seg_path, &tampered_path)?;
        flip_byte_at(&tampered_path, offset)?;
        assert!(
            SettledSupplementSegmentReader::open(
                &tampered_path,
                &seg_id,
                SettledSupplementSegmentOpenOptions::default(),
            )
            .is_err()
        );
    }

    let bad_chunk_path = dir.path().join("tamper_chunk_160.zstsup01");
    fs::copy(&seg_path, &bad_chunk_path)?;
    flip_byte_at(&bad_chunk_path, 160)?;
    assert!(
        SettledSupplementSegmentReader::open(
            &bad_chunk_path,
            &seg_id,
            SettledSupplementSegmentOpenOptions {
                require_fs_verity: false,
                verify_full_payload: true,
            },
        )
        .is_err()
    );
    let target_height = BlockHeight::new(600);
    let cold_chunk_reader = SettledSupplementSegmentReader::open(
        &bad_chunk_path,
        &seg_id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert!(matches!(
        cold_chunk_reader.read_block(target_height),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(matches!(
        cold_chunk_reader.has_transparent_at(target_height),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));

    if !reader.kernel_verified() {
        assert_post_admit_chunk_tamper_sticky(
            &seg_path,
            dir.path(),
            &seg_id,
            &shielded_reader,
            target_height,
        )?;
    }
    Ok(())
}

fn build_forged_interior_segment(
    b0: &CompactBlock,
    b1: &CompactBlock,
) -> TestOutcome<(Vec<u8>, SupplementSegmentIdentity)> {
    let sup_rec0 = BlockSupplementRecord {
        transparent_transactions: Vec::new(),
        canonical_metadata: None,
    };
    let sup_rec1 = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(b1),
        canonical_metadata: None,
    };
    let (mut bytes, mut id) = build_synthetic_segment_bytes(
        b0.height().value(),
        &[(b0.clone(), sup_rec0), (b1.clone(), sup_rec1)],
        SupplementCompressionCodec::None,
        16,
    )?;

    let header = SegmentHeader::decode_unchecked(bytes[..HEADER_LEN].try_into()?)?;
    let row_off = usize::try_from(header.row_index_offset())?;
    let row0_raw =
        DecodedRowIndexEntry::decode(bytes[row_off..row_off + ROW_INDEX_ENTRY_LEN].try_into()?)?;
    let row1_idx_off = row_off + ROW_INDEX_ENTRY_LEN;
    let mut row1_raw = DecodedRowIndexEntry::decode(
        bytes[row1_idx_off..row1_idx_off + ROW_INDEX_ENTRY_LEN].try_into()?,
    )?;
    let row1_data_off = HEADER_LEN + usize::try_from(row0_raw.uncompressed_len)?;
    let row1_data_end = row1_data_off + usize::try_from(row1_raw.uncompressed_len)?;
    bytes[row1_data_off + 2] ^= 0x01;
    row1_raw.payload_sha256 = Sha256::digest(&bytes[row1_data_off..row1_data_end]).into();
    bytes[row1_idx_off..row1_idx_off + ROW_INDEX_ENTRY_LEN].copy_from_slice(&row1_raw.encode());

    let chunk_off = usize::try_from(header.chunk_index_offset())?;
    let new_chunk_sha: [u8; 32] = Sha256::digest(&bytes[HEADER_LEN..chunk_off]).into();
    bytes[chunk_off + 16..chunk_off + 48].copy_from_slice(&new_chunk_sha);

    let body_end = bytes.len() - TRAILER_LEN;
    let new_trailer: [u8; 32] = Sha256::digest(&bytes[..body_end]).into();
    bytes[body_end..].copy_from_slice(&new_trailer);
    let mut idx_digest = Sha256::new();
    idx_digest.update(&bytes[..HEADER_LEN]);
    idx_digest.update(&bytes[chunk_off..]);
    id.sha256 = new_trailer;
    id.index_sha256 = idx_digest.finalize().into();
    Ok((bytes, id))
}

#[test]
fn forged_interior_envelope_sets_sticky_invalid_on_all_read_paths() -> TestOutcome {
    let dir = TempDir::new()?;
    let b0 = empty_block(400);
    let b1 = mixed_interleaved_block(401)?;
    let (bytes, id) = build_forged_interior_segment(&b0, &b1)?;
    let path = dir.path().join("forged_interior.zstsup01");
    fs::write(&path, &bytes)?;
    let reader = SettledSupplementSegmentReader::open(
        &path,
        &id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert!(reader.has_transparent_at(BlockHeight::new(401))?);
    assert!(matches!(
        reader.read_block(BlockHeight::new(401)),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(matches!(
        reader.has_transparent_at(BlockHeight::new(401)),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(matches!(
        reader.read_transparent_block(BlockHeight::new(401)),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(matches!(
        reader.read_canonical_metadata(BlockHeight::new(401)),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(matches!(
        reader.read_range(BlockHeight::new(400), BlockHeight::new(401)),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    let shielded = prost_compact_block(&b1, CompactBlockSpliceSelection::DEFAULT_SHIELDED)?;
    assert!(matches!(
        reader.splice_block_wire(
            BlockHeight::new(401),
            &shielded.payload(),
            CompactBlockSpliceSelection::DEFAULT_SHIELDED,
        ),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(matches!(
        reader.splice_range_wire(
            BlockHeight::new(401),
            &[shielded.payload()],
            CompactBlockSpliceSelection::FULL_BLOCK,
        ),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(matches!(
        reader.reconstruct_block(BlockHeight::new(401), &shielded.payload()),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "test constructs raw zstd test payloads directly"
)]
fn rejects_corrupt_zstd_stream_exceeding_declared_chunk_bound() -> TestOutcome {
    let dir = TempDir::new()?;
    let block = empty_block(250);
    let large_payload = vec![0x42_u8; 4_096];
    let oversized_zstd = zstd::bulk::compress(&large_payload, 3)?;
    let chunk_sha256: [u8; 32] = Sha256::digest(&oversized_zstd).into();
    let chunk = DecodedChunkIndexEntry {
        data_rel_offset: 0,
        compressed_len: u32::try_from(oversized_zstd.len())?,
        uncompressed_len: 128,
        chunk_sha256,
    };
    let row = DecodedRowIndexEntry {
        block_hash_wire: encode_internal_block_hash(block.block_hash()),
        payload_sha256: [0x11; 32],
        chunk_rel_offset: 0,
        uncompressed_len: 128,
        block_time: block.time(),
        row_flags: 0,
    };
    let (raw, id) = assemble_segment_file(
        250,
        &[(
            block,
            BlockSupplementRecord {
                transparent_transactions: Vec::new(),
                canonical_metadata: None,
            },
        )],
        (SupplementCompressionCodec::Zstd, 16),
        (&oversized_zstd, &[chunk], &[row]),
    )?;
    let path = dir.path().join("zstd_bomb.zstsup01");
    fs::write(&path, &raw)?;

    let reader = SettledSupplementSegmentReader::open(
        &path,
        &id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert!(matches!(
        reader.read_block(BlockHeight::new(250)),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    let state = reader.chunk_validation_state(0);
    assert_eq!(state, VALIDATION_INVALID);
    assert!(matches!(
        reader.has_transparent_at(BlockHeight::new(250)),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn truncation_mid_chunk_latches_sticky_invalid_on_shortcut_paths() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = build_rich_corpus(650)?;
    let (seg_path, shielded_reader, seg_id, reader) = write_paired_segments(
        dir.path(),
        &blocks,
        false,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    if reader.kernel_verified() {
        return Ok(());
    }
    let trunc_path = dir.path().join("truncated.zstsup01");
    fs::copy(&seg_path, &trunc_path)?;
    let trunc_reader = SettledSupplementSegmentReader::open(
        &trunc_path,
        &seg_id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    OpenOptions::new()
        .write(true)
        .open(&trunc_path)?
        .set_len(u64::try_from(HEADER_LEN + 4)?)?;

    let target = BlockHeight::new(650);
    assert!(matches!(
        trunc_reader.read_block(target),
        Err(SettledSupplementSegmentError::Io(_))
    ));
    assert!(matches!(
        trunc_reader.has_transparent_at(target),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    let shielded = shielded_reader.read_projected_range(
        BlockHeightRange::inclusive(target, target),
        HeightOrder::Ascending,
        ShieldedProjectionSelection::DEFAULT_SHIELDED,
    )?[0]
        .payload();
    assert!(matches!(
        trunc_reader.splice_block_wire(
            target,
            &shielded,
            CompactBlockSpliceSelection::DEFAULT_SHIELDED,
        ),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn open_respects_require_fs_verity_flag() -> TestOutcome {
    let dir = TempDir::new()?;
    let block = empty_block(900);
    let (path, _shielded, id, reader) = write_paired_segments(
        dir.path(),
        &[block],
        false,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let strict = SettledSupplementSegmentReader::open(
        &path,
        &id,
        SettledSupplementSegmentOpenOptions {
            require_fs_verity: true,
            ..SettledSupplementSegmentOpenOptions::default()
        },
    );
    if reader.kernel_verified() {
        assert!(strict?.kernel_verified());
    } else {
        assert!(matches!(
            strict,
            Err(SettledSupplementSegmentError::FsVerityRequired)
        ));
    }
    Ok(())
}

#[test]
fn admit_protected_rejects_mismatched_trailer_pin() -> TestOutcome {
    let block = empty_block(10);
    let record = BlockSupplementRecord {
        transparent_transactions: Vec::new(),
        canonical_metadata: None,
    };
    let (bytes, expected) = build_synthetic_segment_bytes(
        10,
        &[(block, record)],
        SupplementCompressionCodec::None,
        16,
    )?;
    let header_bytes: &[u8; HEADER_LEN] = bytes[..HEADER_LEN].try_into()?;
    let header = SegmentHeader::decode_unchecked(header_bytes)?;
    let idx_start = usize::try_from(header.chunk_index_offset())?;
    let idx_and_trailer = &bytes[idx_start..];
    let total_len = u64::try_from(bytes.len())?;

    assert!(
        SettledSupplementSegmentIndex::decode_index(
            header_bytes,
            idx_and_trailer,
            &expected,
            total_len,
            true,
        )
        .is_ok()
    );

    let mut wrong_trailer = expected;
    wrong_trailer.sha256[0] ^= 0xFF;
    assert!(matches!(
        SettledSupplementSegmentIndex::decode_index(
            header_bytes,
            idx_and_trailer,
            &wrong_trailer,
            total_len,
            true,
        ),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));

    let mut wrong_idx_pin = expected;
    wrong_idx_pin.index_sha256[0] ^= 0xFF;
    assert!(matches!(
        SettledSupplementSegmentIndex::decode_index(
            header_bytes,
            idx_and_trailer,
            &wrong_idx_pin,
            total_len,
            true,
        ),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn indexed_state_mark_valid_preserves_sticky_invalid() {
    let chunk = synthetic_chunk(64, 64);
    chunk.mark_invalid();
    chunk.mark_valid();
    assert_eq!(
        chunk.validation_state.load(Ordering::Acquire),
        VALIDATION_INVALID
    );

    let mut row_entry = synthetic_row(64);
    row_entry.row_flags = 0x05;
    let valid_row = CompactSupplementRow::from_entry(&row_entry);
    valid_row.mark_valid();
    assert_eq!(valid_row.row_flags(), 0x05);

    let invalid_row = CompactSupplementRow::from_entry(&row_entry);
    invalid_row.mark_invalid();
    invalid_row.mark_valid();
    assert_eq!(invalid_row.validation_state(), VALIDATION_INVALID);
    assert_eq!(invalid_row.row_flags(), 0x05);
}

fn flip_byte_at(path: &Path, offset: u64) -> TestOutcome {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut byte = [0_u8; 1];
    file.read_exact(&mut byte)?;
    byte[0] ^= 0xFF;
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(&byte)?;
    file.flush()?;
    Ok(())
}

fn mutate_shielded_wire(
    payload: &[u8],
    patch: impl FnOnce(&mut lightwalletd::CompactBlock),
) -> TestOutcome<Vec<u8>> {
    let mut block = lightwalletd::CompactBlock::decode(payload)?;
    patch(&mut block);
    Ok(block.encode_to_vec())
}

fn assert_splice_rejects_mutated_envelope(
    sup_reader: &SettledSupplementSegmentReader,
    row_height: BlockHeight,
    start_height: BlockHeight,
    payloads: &[bytes::Bytes],
    selection: CompactBlockSpliceSelection,
) -> TestOutcome {
    let row_offset = usize::try_from(row_height.value() - start_height.value())?;
    let target_payload = payloads[row_offset].as_ref();
    let mutated_cases = [
        mutate_shielded_wire(target_payload, |blk| blk.height += 1)?,
        mutate_shielded_wire(target_payload, |blk| blk.height = 0)?,
        mutate_shielded_wire(target_payload, |blk| blk.prev_hash[0] ^= 0x55)?,
        mutate_shielded_wire(target_payload, |blk| blk.time += 1)?,
        mutate_shielded_wire(target_payload, |blk| blk.time = 0)?,
    ];

    for bad_payload in mutated_cases {
        assert!(matches!(
            sup_reader.splice_block_wire(row_height, &bad_payload, selection),
            Err(SettledSupplementSegmentError::PayloadIntegrity(_))
        ));
        let mut altered_range: Vec<Vec<u8>> = payloads.iter().map(|p| p.to_vec()).collect();
        altered_range[row_offset] = bad_payload;
        assert!(matches!(
            sup_reader.splice_range_wire(start_height, &altered_range, selection),
            Err(SettledSupplementSegmentError::PayloadIntegrity(_))
        ));
    }
    Ok(())
}

#[test]
fn splice_wire_rejects_altered_envelope_with_and_without_tag1() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = vec![empty_block(510), mixed_interleaved_block(511)?];
    let (_p, shielded_reader, _id, sup_reader) = write_paired_segments(
        dir.path(),
        &blocks,
        false,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let start = BlockHeight::new(510);
    let end = BlockHeight::new(511);
    let payloads: Vec<bytes::Bytes> = shielded_reader
        .read_projected_range(
            BlockHeightRange::inclusive(start, end),
            HeightOrder::Ascending,
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
        )?
        .iter()
        .map(EncodedBlock::payload)
        .collect();

    assert_splice_rejects_mutated_envelope(
        &sup_reader,
        start,
        start,
        &payloads,
        CompactBlockSpliceSelection::FULL_BLOCK,
    )?;
    assert_splice_rejects_mutated_envelope(
        &sup_reader,
        end,
        start,
        &payloads,
        CompactBlockSpliceSelection::FULL_BLOCK,
    )?;
    assert_splice_rejects_mutated_envelope(
        &sup_reader,
        end,
        start,
        &payloads,
        CompactBlockSpliceSelection::DEFAULT_SHIELDED,
    )?;
    Ok(())
}

#[test]
fn reconstruct_rejects_altered_parent_hash_and_time_unary_and_range() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = vec![empty_block(520), mixed_interleaved_block(521)?];
    let (_p, shielded_reader, _id, sup_reader) = write_paired_segments(
        dir.path(),
        &blocks,
        false,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let start = BlockHeight::new(520);
    let end = BlockHeight::new(521);
    let payloads: Vec<bytes::Bytes> = shielded_reader
        .read_projected_range(
            BlockHeightRange::inclusive(start, end),
            HeightOrder::Ascending,
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
        )?
        .iter()
        .map(EncodedBlock::payload)
        .collect();

    for (idx, row_height) in [(0_usize, start), (1_usize, end)] {
        let altered_list = [
            mutate_shielded_wire(&payloads[idx], |blk| blk.prev_hash[0] ^= 0x33)?,
            mutate_shielded_wire(&payloads[idx], |blk| blk.time += 7)?,
        ];
        for bad_payload in altered_list {
            assert!(matches!(
                sup_reader.reconstruct_block(row_height, &bad_payload),
                Err(SettledSupplementSegmentError::PayloadIntegrity(_))
            ));
            let mut range_payloads: Vec<Vec<u8>> = payloads.iter().map(|p| p.to_vec()).collect();
            range_payloads[idx] = bad_payload;
            assert!(matches!(
                sup_reader.reconstruct_range(start, &range_payloads),
                Err(SettledSupplementSegmentError::PayloadIntegrity(_))
            ));
        }
    }
    Ok(())
}

#[test]
fn admit_portable_rejects_interleaved_row_flag_mutation_before_hash() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = vec![empty_block(530), mixed_interleaved_block(531)?];
    let (seg_path, _shielded, seg_id, _reader) = write_paired_segments(
        dir.path(),
        &blocks,
        false,
        SettledSupplementSegmentWriteOptions::default(),
    )?;

    let clean_bytes = fs::read(&seg_path)?;
    let header_bytes: &[u8; HEADER_LEN] = clean_bytes[..HEADER_LEN].try_into()?;
    let header = SegmentHeader::decode_unchecked(header_bytes)?;
    let chunk_off = usize::try_from(header.chunk_index_offset())?;
    let row0_flag_rel =
        usize::try_from(header.row_index_offset() - header.chunk_index_offset())? + 76;
    let mut mutated_idx = clean_bytes[chunk_off..].to_vec();
    mutated_idx[row0_flag_rel] ^= 0x01;
    let outcome = SettledSupplementSegmentIndex::decode_index(
        header_bytes,
        &mutated_idx,
        &seg_id,
        u64::try_from(clean_bytes.len())?,
        false,
    );
    assert!(matches!(
        outcome,
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

fn componentless_and_zero_fee_block(height: u32) -> TestOutcome<CompactBlock> {
    let txs = vec![
        CompactTransaction {
            index: 0,
            transaction_id: det_txid(61),
            data: CompactTransactionData {
                fee_zat: Some(0),
                ..CompactTransactionData::default()
            },
        },
        CompactTransaction {
            index: 1,
            transaction_id: det_txid(62),
            data: CompactTransactionData {
                fee_zat: Some(0),
                orchard_actions: vec![shielded_action(0x63)],
                ..CompactTransactionData::default()
            },
        },
        CompactTransaction {
            index: 2,
            transaction_id: det_txid(64),
            data: CompactTransactionData {
                fee_zat: None,
                sapling_outputs: vec![sapling_output(0x65)],
                ..CompactTransactionData::default()
            },
        },
        CompactTransaction {
            index: 3,
            transaction_id: det_txid(66),
            data: CompactTransactionData {
                fee_zat: Some(4_200),
                ..CompactTransactionData::default()
            },
        },
        CompactTransaction {
            index: 4,
            transaction_id: det_txid(67),
            data: CompactTransactionData {
                fee_zat: None,
                ..CompactTransactionData::default()
            },
        },
    ];
    Ok(CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        txs,
        make_meta(height),
    )?)
}

fn shielded_no_fee_block(height: u32) -> TestOutcome<CompactBlock> {
    let tx = CompactTransaction {
        index: 0,
        transaction_id: det_txid(68),
        data: CompactTransactionData {
            fee_zat: None,
            orchard_actions: vec![shielded_action(0x69)],
            ..CompactTransactionData::default()
        },
    };
    Ok(CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        vec![tx],
        make_meta(height),
    )?)
}

#[test]
fn preserves_shielded_zero_fee_without_tag2_and_componentless_txs() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = vec![
        componentless_and_zero_fee_block(540)?,
        shielded_no_fee_block(541)?,
    ];
    let selections = [
        CompactBlockSpliceSelection::FULL_BLOCK,
        CompactBlockSpliceSelection::RANGE_WITH_TRANSPARENT,
        CompactBlockSpliceSelection::DEFAULT_SHIELDED,
        CompactBlockSpliceSelection::DEFAULT_NULLIFIERS,
        CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
    ];
    for (label, with_canonical) in [("no_tag2", false), ("with_tag2", true)] {
        let sub = dir.path().join(label);
        fs::create_dir(&sub)?;
        let (_p, shielded_reader, _id, sup_reader) = write_paired_segments(
            &sub,
            &blocks,
            with_canonical,
            SettledSupplementSegmentWriteOptions::default(),
        )?;
        assert!(sup_reader.has_transparent_at(BlockHeight::new(540))?);
        assert!(!sup_reader.has_transparent_at(BlockHeight::new(541))?);

        let frames = shielded_reader.read_projected_range(
            BlockHeightRange::inclusive(BlockHeight::new(540), BlockHeight::new(541)),
            HeightOrder::Ascending,
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
        )?;
        let payloads: Vec<bytes::Bytes> = frames.iter().map(EncodedBlock::payload).collect();
        assert_eq!(
            sup_reader.reconstruct_range(BlockHeight::new(540), &payloads)?,
            blocks
        );
        for (block, payload) in blocks.iter().zip(payloads.iter()) {
            assert_eq!(
                &sup_reader.reconstruct_block(block.height(), payload)?,
                block
            );
        }
        for selection in selections {
            let spliced =
                sup_reader.splice_encoded_range_wire(BlockHeight::new(540), &frames, selection)?;
            for (block, actual) in blocks.iter().zip(spliced.iter()) {
                let oracle = prost_compact_block(block, selection)?;
                assert_eq!(actual.as_length_prefixed(), oracle.as_length_prefixed());
            }
        }
    }
    Ok(())
}

#[test]
fn reconstruct_rejects_non_ascending_tag2_tx_index() -> TestOutcome {
    let block = shielded_only_block(550)?;
    let shielded = prost_compact_block(&block, CompactBlockSpliceSelection::DEFAULT_SHIELDED)?;
    let facts = make_canonical_facts(&block);
    let base_entry = CanonicalBlockSupplement::from_canonical_facts(&facts, Some(&block))?
        .transactions
        .into_iter()
        .next()
        .ok_or("expected canonical tx")?;
    let second = CanonicalTransactionSupplement {
        tx_index: 2,
        ..base_entry.clone()
    };
    let first = CanonicalTransactionSupplement {
        tx_index: 1,
        ..base_entry
    };
    let bad_record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(&block),
        canonical_metadata: Some(CanonicalBlockSupplement {
            serialized_bytes_digest: facts.serialized_bytes_digest,
            transactions: vec![second, first],
        }),
    };
    assert!(matches!(
        reconstruct_compact_block_artifact(&shielded.payload(), &bad_record),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

fn sapling_plus_transparent_mix_block(height: u32) -> TestOutcome<CompactBlock> {
    let txs = vec![
        CompactTransaction {
            index: 0,
            transaction_id: det_txid(70),
            data: CompactTransactionData {
                fee_zat: Some(0),
                transparent_outputs: vec![t_out(100_000, 0x71)],
                ..CompactTransactionData::default()
            },
        },
        CompactTransaction {
            index: 1,
            transaction_id: det_txid(71),
            data: CompactTransactionData {
                fee_zat: Some(5_000),
                sapling_spends: vec![sapling_spend(0x72)],
                sapling_outputs: vec![sapling_output(0x73)],
                ..CompactTransactionData::default()
            },
        },
        CompactTransaction {
            index: 2,
            transaction_id: det_txid(72),
            data: CompactTransactionData {
                fee_zat: Some(0),
                orchard_actions: vec![shielded_action(0x74)],
                ..CompactTransactionData::default()
            },
        },
        CompactTransaction {
            index: 3,
            transaction_id: det_txid(73),
            data: CompactTransactionData {
                fee_zat: None,
                ..CompactTransactionData::default()
            },
        },
        CompactTransaction {
            index: 4,
            transaction_id: det_txid(74),
            data: CompactTransactionData {
                fee_zat: Some(7_000),
                sapling_outputs: vec![sapling_output(0x75)],
                transparent_inputs: vec![t_in(76, 1)],
                transparent_outputs: vec![t_out(25_000, 0x77)],
                ..CompactTransactionData::default()
            },
        },
        CompactTransaction {
            index: 5,
            transaction_id: det_txid(75),
            data: CompactTransactionData {
                fee_zat: Some(9_000),
                orchard_actions: vec![shielded_action(0x78)],
                transparent_inputs: vec![t_in(79, 0)],
                transparent_outputs: vec![t_out(10_000, 0x7A)],
                ..CompactTransactionData::default()
            },
        },
    ];
    Ok(CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        txs,
        make_meta(height),
    )?)
}

fn prost_sapling_plus_transparent_oracle(block: &CompactBlock) -> TestOutcome<EncodedBlock> {
    let mut vtx = Vec::new();
    for tx in block.transactions() {
        let has_sapling = !tx.data.sapling_spends.is_empty() || !tx.data.sapling_outputs.is_empty();
        let has_transparent =
            !tx.data.transparent_inputs.is_empty() || !tx.data.transparent_outputs.is_empty();
        if !has_sapling && !has_transparent {
            continue;
        }
        let filtered_tx = CompactTransaction {
            index: tx.index,
            transaction_id: tx.transaction_id,
            data: CompactTransactionData {
                fee_zat: tx.data.fee_zat,
                sapling_spends: tx.data.sapling_spends.clone(),
                sapling_outputs: tx.data.sapling_outputs.clone(),
                orchard_actions: Vec::new(),
                ironwood_actions: Vec::new(),
                transparent_inputs: tx.data.transparent_inputs.clone(),
                transparent_outputs: tx.data.transparent_outputs.clone(),
                ..CompactTransactionData::default()
            },
        };
        let (vin, vout) = prost_transparent_parts(&filtered_tx);
        let spends = filtered_tx
            .data
            .sapling_spends
            .iter()
            .map(|spend| lightwalletd::CompactSaplingSpend {
                nf: spend.nullifier.to_vec(),
            })
            .collect();
        let outputs = filtered_tx
            .data
            .sapling_outputs
            .iter()
            .map(|output| lightwalletd::CompactSaplingOutput {
                cmu: output.commitment.to_vec(),
                ephemeral_key: output.ephemeral_key.to_vec(),
                ciphertext: output.ciphertext.to_vec(),
            })
            .collect();
        vtx.push(lightwalletd::CompactTx {
            index: filtered_tx.index,
            txid: encode_internal_transaction_id(filtered_tx.transaction_id).to_vec(),
            fee: filtered_tx
                .data
                .fee_zat
                .map(u32::try_from)
                .transpose()?
                .unwrap_or(0),
            spends,
            outputs,
            actions: Vec::new(),
            ironwood_actions: Vec::new(),
            vin,
            vout,
            pq_vin: Vec::new(),
            pq_vout: Vec::new(),
        });
    }
    let meta = block.chain_metadata();
    let proto_block = lightwalletd::CompactBlock {
        height: u64::from(block.height().value()),
        hash: encode_internal_block_hash(block.block_hash()).to_vec(),
        prev_hash: encode_internal_block_hash(block.previous_block_hash()).to_vec(),
        time: block.time(),
        header: Vec::new(),
        vtx,
        chain_metadata: Some(lightwalletd::ChainMetadata {
            sapling_commitment_tree_size: meta.sapling_commitment_tree_size,
            orchard_commitment_tree_size: meta.orchard_commitment_tree_size,
            ironwood_commitment_tree_size: meta.ironwood_commitment_tree_size,
        }),
    };
    Ok(EncodedBlock::encode(&proto_block)?)
}

#[test]
fn sapling_plus_transparent_range_omits_orchard_fee_and_componentless_shells() -> TestOutcome {
    let dir = TempDir::new()?;
    let block = sapling_plus_transparent_mix_block(560)?;
    let (_p, shielded_reader, _id, sup_reader) = write_paired_segments(
        dir.path(),
        std::slice::from_ref(&block),
        false,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let range = BlockHeightRange::inclusive(block.height(), block.height());
    let sapling_frames = shielded_reader.read_projected_range(
        range,
        HeightOrder::Ascending,
        ShieldedProjectionSelection::new(true, false, false, false),
    )?;
    let spliced = sup_reader.splice_encoded_range_wire(
        block.height(),
        &sapling_frames,
        CompactBlockSpliceSelection::RANGE_WITH_TRANSPARENT,
    )?;
    let oracle = prost_sapling_plus_transparent_oracle(&block)?;
    assert_eq!(spliced[0].as_length_prefixed(), oracle.as_length_prefixed());
    let unary_range_mode = sup_reader.splice_block_wire(
        block.height(),
        &sapling_frames[0].payload(),
        CompactBlockSpliceSelection::RANGE_WITH_TRANSPARENT,
    )?;
    assert_eq!(
        unary_range_mode.as_length_prefixed(),
        oracle.as_length_prefixed()
    );
    let decoded = lightwalletd::CompactBlock::decode(spliced[0].payload().as_ref())?;
    let emitted_indices: Vec<u64> = decoded.vtx.iter().map(|tx| tx.index).collect();
    assert_eq!(emitted_indices, vec![0, 1, 4, 5]);

    let default_frames = shielded_reader.read_projected_range(
        range,
        HeightOrder::Ascending,
        ShieldedProjectionSelection::DEFAULT_SHIELDED,
    )?;
    let unary_full = sup_reader.splice_block_wire(
        block.height(),
        &default_frames[0].payload(),
        CompactBlockSpliceSelection::FULL_BLOCK,
    )?;
    let full_oracle = prost_compact_block(&block, CompactBlockSpliceSelection::FULL_BLOCK)?;
    assert_eq!(
        unary_full.as_length_prefixed(),
        full_oracle.as_length_prefixed()
    );
    let restored = sup_reader.reconstruct_block(block.height(), &default_frames[0].payload())?;
    assert_eq!(restored, block);
    assert_eq!(restored.transactions()[2].data.fee_zat, Some(0));
    Ok(())
}

fn wire_varint_field(tag: u32, num: u64, out: &mut Vec<u8>) {
    encode_key(tag, WireType::Varint, out);
    encode_varint(num, out);
}

fn wire_bytes_field(tag: u32, payload: &[u8], out: &mut Vec<u8>) {
    encode_key(tag, WireType::LengthDelimited, out);
    encode_varint(u64::try_from(payload.len()).unwrap_or(u64::MAX), out);
    out.extend_from_slice(payload);
}

fn empty_supplement_record() -> BlockSupplementRecord {
    BlockSupplementRecord {
        transparent_transactions: Vec::new(),
        canonical_metadata: None,
    }
}

fn wrap_tx_in_block_wire(height: u32, tx_wire: &[u8]) -> Vec<u8> {
    let mut blk = Vec::new();
    wire_varint_field(2, u64::from(height), &mut blk);
    let hash_wire = encode_internal_block_hash(det_block_hash(height));
    let prev_wire = encode_internal_block_hash(det_block_hash(height - 1));
    wire_bytes_field(3, &hash_wire, &mut blk);
    wire_bytes_field(4, &prev_wire, &mut blk);
    wire_varint_field(5, u64::from(1_735_000_000 + height), &mut blk);
    wire_bytes_field(7, tx_wire, &mut blk);
    let mut meta = Vec::new();
    wire_varint_field(1, 100, &mut meta);
    wire_bytes_field(8, &meta, &mut blk);
    blk
}

fn encode_valid_spend_bytes(seed: u8) -> Vec<u8> {
    let mut out = Vec::new();
    wire_bytes_field(1, &[seed; 32], &mut out);
    out
}

fn encode_valid_output_bytes(seed: u8) -> Vec<u8> {
    let mut out = Vec::new();
    wire_bytes_field(1, &[seed; 32], &mut out);
    wire_bytes_field(2, &[seed.wrapping_add(1); 32], &mut out);
    wire_bytes_field(3, &[seed.wrapping_add(2); 52], &mut out);
    out
}

fn encode_valid_action_bytes(seed: u8) -> Vec<u8> {
    let mut out = Vec::new();
    wire_bytes_field(1, &[seed; 32], &mut out);
    wire_bytes_field(2, &[seed.wrapping_add(1); 32], &mut out);
    wire_bytes_field(3, &[seed.wrapping_add(2); 32], &mut out);
    wire_bytes_field(4, &[seed.wrapping_add(3); 52], &mut out);
    out
}

fn assert_wire_rejected_everywhere(block_wire: &[u8], selections: &[CompactBlockSpliceSelection]) {
    let record = empty_supplement_record();
    for selection in selections {
        assert!(matches!(
            splice_compact_block_wire(block_wire, &[], *selection),
            Err(SettledSupplementSegmentError::PayloadIntegrity(_))
        ));
    }
    assert!(matches!(
        reconstruct_compact_block_artifact(block_wire, &record),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
}

#[test]
fn wire_validator_rejects_descending_tags_and_duplicate_singular_fields() -> TestOutcome {
    let txid = encode_internal_transaction_id(det_txid(80));
    let spend = encode_valid_spend_bytes(0x81);
    let output = encode_valid_output_bytes(0x82);
    let action = encode_valid_action_bytes(0x83);

    let mut desc_tx = Vec::new();
    wire_bytes_field(2, &txid, &mut desc_tx);
    wire_bytes_field(9, &action, &mut desc_tx);
    wire_bytes_field(4, &spend, &mut desc_tx);

    let mut dup_idx_tx = Vec::new();
    wire_varint_field(1, 0, &mut dup_idx_tx);
    wire_varint_field(1, 1, &mut dup_idx_tx);
    wire_bytes_field(2, &txid, &mut dup_idx_tx);

    let mut dup_txid_tx = Vec::new();
    wire_varint_field(1, 0, &mut dup_txid_tx);
    wire_bytes_field(2, &txid, &mut dup_txid_tx);
    wire_bytes_field(2, &txid, &mut dup_txid_tx);

    let mut dup_fee_tx = Vec::new();
    wire_varint_field(1, 0, &mut dup_fee_tx);
    wire_bytes_field(2, &txid, &mut dup_fee_tx);
    wire_varint_field(3, 1_000, &mut dup_fee_tx);
    wire_varint_field(3, 1_000, &mut dup_fee_tx);

    let all_modes = [
        CompactBlockSpliceSelection::FULL_BLOCK,
        CompactBlockSpliceSelection::DEFAULT_SHIELDED,
        CompactBlockSpliceSelection::DEFAULT_NULLIFIERS,
        CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
    ];
    for bad_tx in [desc_tx, dup_idx_tx, dup_txid_tx, dup_fee_tx] {
        let bad_block = wrap_tx_in_block_wire(570, &bad_tx);
        assert_wire_rejected_everywhere(&bad_block, &all_modes);
    }

    let mut repeated_pools_tx = Vec::new();
    wire_varint_field(1, 1, &mut repeated_pools_tx);
    wire_bytes_field(2, &txid, &mut repeated_pools_tx);
    wire_bytes_field(4, &spend, &mut repeated_pools_tx);
    wire_bytes_field(4, &spend, &mut repeated_pools_tx);
    wire_bytes_field(5, &output, &mut repeated_pools_tx);
    wire_bytes_field(5, &output, &mut repeated_pools_tx);
    wire_bytes_field(6, &action, &mut repeated_pools_tx);
    wire_bytes_field(6, &action, &mut repeated_pools_tx);
    wire_bytes_field(9, &action, &mut repeated_pools_tx);
    wire_bytes_field(9, &action, &mut repeated_pools_tx);
    let ok_block = wrap_tx_in_block_wire(571, &repeated_pools_tx);
    for selection in all_modes {
        splice_compact_block_wire(&ok_block, &[], selection)?;
    }
    reconstruct_compact_block_artifact(&ok_block, &empty_supplement_record())?;
    Ok(())
}

#[test]
fn wire_validator_rejects_block_and_metadata_tag_anomalies() {
    let txid = encode_internal_transaction_id(det_txid(84));
    let mut tx_bytes = Vec::new();
    wire_bytes_field(2, &txid, &mut tx_bytes);
    let mut bad_hash_first = Vec::new();
    let hash_wire = encode_internal_block_hash(det_block_hash(572));
    let prev_wire = encode_internal_block_hash(det_block_hash(571));
    wire_bytes_field(3, &hash_wire, &mut bad_hash_first);
    wire_varint_field(2, 572, &mut bad_hash_first);
    wire_bytes_field(4, &prev_wire, &mut bad_hash_first);

    let mut bad_meta_desc = Vec::new();
    wire_varint_field(2, 10, &mut bad_meta_desc);
    wire_varint_field(1, 20, &mut bad_meta_desc);
    let mut bad_meta_blk = Vec::new();
    wire_varint_field(2, 573, &mut bad_meta_blk);
    wire_bytes_field(3, &hash_wire, &mut bad_meta_blk);
    wire_bytes_field(4, &prev_wire, &mut bad_meta_blk);
    wire_bytes_field(7, &tx_bytes, &mut bad_meta_blk);
    wire_bytes_field(8, &bad_meta_desc, &mut bad_meta_blk);

    let mut dup_meta_entry = Vec::new();
    wire_varint_field(1, 10, &mut dup_meta_entry);
    wire_varint_field(1, 10, &mut dup_meta_entry);
    let mut dup_meta_blk = Vec::new();
    wire_varint_field(2, 574, &mut dup_meta_blk);
    wire_bytes_field(3, &hash_wire, &mut dup_meta_blk);
    wire_bytes_field(4, &prev_wire, &mut dup_meta_blk);
    wire_bytes_field(7, &tx_bytes, &mut dup_meta_blk);
    wire_bytes_field(8, &dup_meta_entry, &mut dup_meta_blk);

    let all_modes = [
        CompactBlockSpliceSelection::FULL_BLOCK,
        CompactBlockSpliceSelection::DEFAULT_SHIELDED,
        CompactBlockSpliceSelection::DEFAULT_NULLIFIERS,
        CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
    ];
    for bad_blk in [bad_hash_first, bad_meta_blk, dup_meta_blk] {
        assert_wire_rejected_everywhere(&bad_blk, &all_modes);
    }
}

fn malformed_crypto_cases(txid: &[u8]) -> Vec<Vec<u8>> {
    let mut short_nf = Vec::new();
    wire_bytes_field(1, &[0x11; 31], &mut short_nf);
    let mut long_nf = Vec::new();
    wire_bytes_field(1, &[0x11; 33], &mut long_nf);
    let bad_spends = [Vec::new(), short_nf, long_nf];

    let mut missing_cmu = Vec::new();
    wire_bytes_field(2, &[0x22; 32], &mut missing_cmu);
    wire_bytes_field(3, &[0x23; 52], &mut missing_cmu);
    let mut bad_epk = Vec::new();
    wire_bytes_field(1, &[0x21; 32], &mut bad_epk);
    wire_bytes_field(2, &[0x22; 31], &mut bad_epk);
    wire_bytes_field(3, &[0x23; 52], &mut bad_epk);
    let mut bad_ct = Vec::new();
    wire_bytes_field(1, &[0x21; 32], &mut bad_ct);
    wire_bytes_field(2, &[0x22; 32], &mut bad_ct);
    wire_bytes_field(3, &[0x23; 53], &mut bad_ct);
    let bad_outputs = [missing_cmu, bad_epk, bad_ct];

    let mut missing_nf = Vec::new();
    wire_bytes_field(2, &[0x32; 32], &mut missing_nf);
    wire_bytes_field(3, &[0x33; 32], &mut missing_nf);
    wire_bytes_field(4, &[0x34; 52], &mut missing_nf);
    let mut bad_cmx = Vec::new();
    wire_bytes_field(1, &[0x31; 32], &mut bad_cmx);
    wire_bytes_field(2, &[0x32; 33], &mut bad_cmx);
    wire_bytes_field(3, &[0x33; 32], &mut bad_cmx);
    wire_bytes_field(4, &[0x34; 52], &mut bad_cmx);
    let mut partial_triplet = Vec::new();
    wire_bytes_field(1, &[0x31; 32], &mut partial_triplet);
    wire_bytes_field(2, &[0x32; 32], &mut partial_triplet);
    let bad_actions = [missing_nf, bad_cmx, partial_triplet];

    let mut bad_txs = Vec::new();
    for spend in bad_spends {
        let mut tx = Vec::new();
        wire_bytes_field(2, txid, &mut tx);
        wire_bytes_field(4, &spend, &mut tx);
        bad_txs.push(tx);
    }
    for output in bad_outputs {
        let mut tx = Vec::new();
        wire_bytes_field(2, txid, &mut tx);
        wire_bytes_field(5, &output, &mut tx);
        bad_txs.push(tx);
    }
    for action in bad_actions {
        for tag in [6_u32, 9_u32] {
            let mut tx = Vec::new();
            wire_bytes_field(2, txid, &mut tx);
            wire_bytes_field(tag, &action, &mut tx);
            bad_txs.push(tx);
        }
    }
    bad_txs
}

#[test]
fn wire_validator_enforces_crypto_field_presence_lengths_and_nullifier_mode() -> TestOutcome {
    let txid = encode_internal_transaction_id(det_txid(85));
    let all_modes = [
        CompactBlockSpliceSelection::FULL_BLOCK,
        CompactBlockSpliceSelection::RANGE_WITH_TRANSPARENT,
        CompactBlockSpliceSelection::DEFAULT_SHIELDED,
        CompactBlockSpliceSelection::DEFAULT_NULLIFIERS,
        CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
    ];
    for bad_tx in malformed_crypto_cases(&txid) {
        let bad_block = wrap_tx_in_block_wire(580, &bad_tx);
        assert_wire_rejected_everywhere(&bad_block, &all_modes);
    }

    let mut nf_only_action = Vec::new();
    wire_bytes_field(1, &[0x44; 32], &mut nf_only_action);
    let mut nf_only_tx = Vec::new();
    wire_varint_field(1, 0, &mut nf_only_tx);
    wire_bytes_field(2, &txid, &mut nf_only_tx);
    wire_bytes_field(6, &nf_only_action, &mut nf_only_tx);
    let nf_only_block = wrap_tx_in_block_wire(581, &nf_only_tx);

    let full_modes = [
        CompactBlockSpliceSelection::FULL_BLOCK,
        CompactBlockSpliceSelection::RANGE_WITH_TRANSPARENT,
        CompactBlockSpliceSelection::DEFAULT_SHIELDED,
    ];
    assert_wire_rejected_everywhere(&nf_only_block, &full_modes);
    splice_compact_block_wire(
        &nf_only_block,
        &[],
        CompactBlockSpliceSelection::DEFAULT_NULLIFIERS,
    )?;
    splice_compact_block_wire(
        &nf_only_block,
        &[],
        CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
    )?;
    Ok(())
}

#[test]
fn push_record_rejects_conflicting_tag1_and_tag2_txids() -> TestOutcome {
    let temp = TempDir::new()?;
    let seg_path = temp.path().join("conflict.zstsup01");
    let first = empty_block(500);
    let second = transparent_only_block(501)?;
    let identity = SupplementSegmentIdentity::span(
        Network::ZcashMainnet,
        1,
        first.height(),
        BlockId::new(second.height(), second.block_hash()),
    );
    let mut writer = SettledSupplementSegmentWriter::create(
        &seg_path,
        identity,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    writer.push(&first, Some(&make_canonical_facts(&first)))?;

    let mut canonical_meta = CanonicalBlockSupplement::from_canonical_facts(
        &make_canonical_facts(&second),
        Some(&second),
    )?;
    canonical_meta.transactions[1].public_facts.transaction_id = det_txid(99);
    let bad_record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(&second),
        canonical_metadata: Some(canonical_meta),
    };
    let push_outcome = writer.push_record(
        BlockId::new(second.height(), second.block_hash()),
        second.previous_block_hash(),
        second.time(),
        &bad_record,
    );
    assert!(matches!(
        push_outcome,
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    let finish_outcome = writer.finish();
    assert!(matches!(
        finish_outcome,
        Err(SettledSupplementSegmentError::ChainLinkage(_))
    ));
    assert!(!seg_path.exists());
    Ok(())
}

#[test]
fn push_record_rejects_conflicting_tag1_and_tag2_fees() -> TestOutcome {
    let temp = TempDir::new()?;
    let seg_path = temp.path().join("conflict-fee.zstsup01");
    let first = empty_block(500);
    let second = transparent_only_block(501)?;
    let identity = SupplementSegmentIdentity::span(
        Network::ZcashMainnet,
        1,
        first.height(),
        BlockId::new(second.height(), second.block_hash()),
    );
    let mut writer = SettledSupplementSegmentWriter::create(
        &seg_path,
        identity,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    writer.push(&first, Some(&make_canonical_facts(&first)))?;

    let mut bad_meta = CanonicalBlockSupplement::from_canonical_facts(
        &make_canonical_facts(&second),
        Some(&second),
    )?;
    bad_meta.transactions[1].fee_and_burn.fee_zat = Some(20_000);
    let bad_record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(&second),
        canonical_metadata: Some(bad_meta),
    };
    let push_outcome = writer.push_record(
        BlockId::new(second.height(), second.block_hash()),
        second.previous_block_hash(),
        second.time(),
        &bad_record,
    );
    assert!(matches!(
        push_outcome,
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    let finish_outcome = writer.finish();
    assert!(matches!(
        finish_outcome,
        Err(SettledSupplementSegmentError::ChainLinkage(_))
    ));
    assert!(!seg_path.exists());

    let ok_path = temp.path().join("unknown-tag2-fee.zstsup01");
    let mut ok_writer = SettledSupplementSegmentWriter::create(
        &ok_path,
        identity,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    ok_writer.push(&first, Some(&make_canonical_facts(&first)))?;
    let unknown_fee_meta =
        CanonicalBlockSupplement::from_canonical_facts(&make_canonical_facts(&second), None)?;
    assert_eq!(unknown_fee_meta.transactions[1].fee_and_burn.fee_zat, None);
    let ok_record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(&second),
        canonical_metadata: Some(unknown_fee_meta),
    };
    ok_writer.push_record(
        BlockId::new(second.height(), second.block_hash()),
        second.previous_block_hash(),
        second.time(),
        &ok_record,
    )?;
    let _committed = ok_writer.finish()?;
    assert!(ok_path.exists());
    Ok(())
}

#[test]
fn decoded_record_rejects_conflicting_tag1_and_tag2_fees() -> TestOutcome {
    let block = transparent_only_block(501)?;
    let original_fee = 0x0123_4567_u64;
    let conflicting_fee = 0x0123_4568_u64;
    let mut txs = transparent_supplement_from_compact(&block);
    txs[1].fee_zat = Some(original_fee);
    let mut canonical_meta = CanonicalBlockSupplement::from_canonical_facts(
        &make_canonical_facts(&block),
        Some(&block),
    )?;
    canonical_meta.transactions[1].fee_and_burn.fee_zat = Some(original_fee);
    let matching_record = BlockSupplementRecord {
        transparent_transactions: txs,
        canonical_metadata: Some(canonical_meta),
    };
    let env = BlockEnvelopeIdentity {
        height: block.height(),
        block_hash_wire: encode_internal_block_hash(block.block_hash()),
        prev_hash_wire: encode_internal_block_hash(block.previous_block_hash()),
        block_time: block.time(),
    };
    let (mut tampered, row_flags) = encode_block_record(env, &matching_record)?;
    assert_eq!(
        decode_block_record(&tampered, env, row_flags)?,
        matching_record
    );

    let needle = original_fee.to_be_bytes();
    let positions: Vec<usize> = tampered
        .windows(needle.len())
        .enumerate()
        .filter_map(|(offset, window)| (window == needle).then_some(offset))
        .collect();
    assert_eq!(positions.len(), 2);
    tampered[positions[1]..positions[1] + 8].copy_from_slice(&conflicting_fee.to_be_bytes());
    assert!(matches!(
        decode_block_record(&tampered, env, row_flags),
        Err(zinder_segments::SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn partial_write_failure_poisons_writer_and_prevents_finish_publication() -> TestOutcome {
    let temp = TempDir::new()?;
    let seg_path = temp.path().join("poisoned.zstsup01");
    let first = empty_block(510);
    let second = transparent_only_block(511)?;
    let identity = SupplementSegmentIdentity::span(
        Network::ZcashMainnet,
        1,
        first.height(),
        BlockId::new(second.height(), second.block_hash()),
    );
    let mut writer = SettledSupplementSegmentWriter::create(
        &seg_path,
        identity,
        SettledSupplementSegmentWriteOptions {
            codec: SupplementCompressionCodec::None,
            chunk_blocks: 1,
        },
    )?;
    writer.push(&first, None)?;
    writer.inject_partial_write_failure(5);

    let failed_push = writer.push(&second, None);
    assert!(matches!(
        failed_push,
        Err(SettledSupplementSegmentError::Io(_))
    ));
    let retry_record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(&second),
        canonical_metadata: None,
    };
    let poisoned_push = writer.push_record(
        BlockId::new(second.height(), second.block_hash()),
        second.previous_block_hash(),
        second.time(),
        &retry_record,
    );
    assert!(matches!(
        poisoned_push,
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    let poisoned_finish = writer.finish();
    assert!(matches!(
        poisoned_finish,
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    assert!(!seg_path.exists());
    Ok(())
}

#[test]
fn reader_exposes_authenticated_boundary_hashes_and_bounded_metadata_visitor() -> TestOutcome {
    let temp = TempDir::new()?;
    let blocks = [
        empty_block(520),
        transparent_only_block(521)?,
        shielded_only_block(522)?,
        mixed_interleaved_block(523)?,
    ];
    let (_sup_path, _shielded_reader, _sup_id, sup_reader) = write_paired_segments(
        temp.path(),
        &blocks,
        true,
        SettledSupplementSegmentWriteOptions {
            codec: SupplementCompressionCodec::Zstd,
            chunk_blocks: 2,
        },
    )?;

    assert_eq!(
        sup_reader.first_previous_block_hash()?,
        blocks[0].previous_block_hash()
    );
    for block in &blocks {
        assert_eq!(
            sup_reader.block_hash_at(block.height())?,
            block.block_hash()
        );
    }

    let mut visited = Vec::new();
    sup_reader.visit_canonical_metadata_range::<SettledSupplementSegmentError, _>(
        BlockHeight::new(520),
        BlockHeight::new(523),
        |height, meta| {
            let digest = meta.map(|canonical| canonical.serialized_bytes_digest);
            visited.push((height, digest));
            Ok(())
        },
    )?;
    let expected: Vec<(BlockHeight, Option<SerializedBytesDigest>)> = blocks
        .iter()
        .map(|block| {
            (
                block.height(),
                Some(make_canonical_facts(block).serialized_bytes_digest),
            )
        })
        .collect();
    assert_eq!(visited, expected);
    Ok(())
}

fn wide_fee_corpus() -> TestOutcome<Vec<CompactBlock>> {
    let wide_transparent_fee = u64::from(u32::MAX) + 7;
    let wide_mixed_fee = u64::from(u32::MAX) + 11;
    let wide_shielded_fee = u64::from(u32::MAX) + 19;
    Ok(vec![
        CompactBlock::new(
            BlockId::new(BlockHeight::new(530), det_block_hash(530)),
            det_block_hash(529),
            1_735_000_530,
            vec![CompactTransaction {
                index: 0,
                transaction_id: det_txid(71),
                data: CompactTransactionData {
                    fee_zat: Some(wide_transparent_fee),
                    transparent_outputs: vec![t_out(10_000, 0x61)],
                    ..CompactTransactionData::default()
                },
            }],
            make_meta(530),
        )?,
        CompactBlock::new(
            BlockId::new(BlockHeight::new(531), det_block_hash(531)),
            det_block_hash(530),
            1_735_000_531,
            vec![CompactTransaction {
                index: 0,
                transaction_id: det_txid(72),
                data: CompactTransactionData {
                    fee_zat: Some(wide_mixed_fee),
                    sapling_outputs: vec![sapling_output(0x62)],
                    transparent_inputs: vec![t_in(17, 0)],
                    transparent_outputs: vec![t_out(20_000, 0x63)],
                    ..CompactTransactionData::default()
                },
            }],
            make_meta(531),
        )?,
        CompactBlock::new(
            BlockId::new(BlockHeight::new(532), det_block_hash(532)),
            det_block_hash(531),
            1_735_000_532,
            vec![CompactTransaction {
                index: 0,
                transaction_id: det_txid(73),
                data: CompactTransactionData {
                    fee_zat: Some(wide_shielded_fee),
                    orchard_actions: vec![shielded_action(0x64)],
                    ..CompactTransactionData::default()
                },
            }],
            make_meta(532),
        )?,
    ])
}

#[test]
fn reconstruct_preserves_shielded_and_transparent_wide_fees_while_splice_rejects() -> TestOutcome {
    let blocks = wide_fee_corpus()?;
    let temp = TempDir::new()?;
    let shielded_path = temp.path().join("wide-fees.zshrng01");
    let sup_path = temp.path().join("wide-fees.zstsup01");
    let end_id = BlockId::new(blocks[2].height(), blocks[2].block_hash());
    let shielded_req =
        ShieldedSegmentIdentity::span(Network::ZcashMainnet, 1, blocks[0].height(), end_id);
    let sup_id_req =
        SupplementSegmentIdentity::span(Network::ZcashMainnet, 1, blocks[0].height(), end_id);
    let mut shielded_writer = SettledShieldedSegmentWriter::create(
        &shielded_path,
        NamedTempFile::new_in(temp.path())?,
        shielded_req,
    )?;
    let mut sup_writer = SettledSupplementSegmentWriter::create(
        &sup_path,
        sup_id_req,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    for block in &blocks {
        let native_bytes = 512 + block.transactions().len() * 256;
        shielded_writer.push_with_supplement(block, native_bytes)?;
        sup_writer.push(block, Some(&make_canonical_facts(block)))?;
    }
    let shielded_id = shielded_writer.finish()?;
    let sup_id = sup_writer.finish()?;

    let shielded_reader = SettledShieldedSegmentReader::open(
        &shielded_path,
        &shielded_id,
        SettledShieldedSegmentOpenOptions::default(),
    )?;
    let sup_reader = SettledSupplementSegmentReader::open(
        &sup_path,
        &sup_id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert_wide_fee_shielded_and_splice_behavior(&shielded_reader, &sup_reader, &blocks)
}

fn assert_wide_fee_shielded_and_splice_behavior(
    shielded_reader: &SettledShieldedSegmentReader,
    sup_reader: &SettledSupplementSegmentReader,
    blocks: &[CompactBlock],
) -> TestOutcome {
    let range = BlockHeightRange::inclusive(BlockHeight::new(530), BlockHeight::new(532));
    assert!(
        shielded_reader
            .read_default_range(range, HeightOrder::Ascending)
            .is_err()
    );
    assert!(
        shielded_reader
            .read_projected_range(
                range,
                HeightOrder::Ascending,
                crate::settled_shielded_segment::ShieldedProjectionSelection::DEFAULT_NULLIFIERS
            )
            .is_err()
    );
    let range_530 = BlockHeightRange::inclusive(BlockHeight::new(530), BlockHeight::new(530));
    assert!(
        shielded_reader
            .read_default_range(range_530, HeightOrder::Ascending)
            .is_err()
    );
    assert_eq!(
        shielded_reader
            .read_default_range_for_reconstruction(range_530, HeightOrder::Ascending)?
            .len(),
        1
    );

    let frames =
        shielded_reader.read_default_range_for_reconstruction(range, HeightOrder::Ascending)?;
    let wires: Vec<bytes::Bytes> = frames.iter().map(EncodedBlock::payload).collect();
    for (block, wire) in blocks.iter().zip(wires.iter()) {
        assert_eq!(sup_reader.reconstruct_block(block.height(), wire)?, *block);
    }
    assert_eq!(
        sup_reader.reconstruct_range(BlockHeight::new(530), &wires)?,
        blocks
    );

    let all_modes = [
        CompactBlockSpliceSelection::FULL_BLOCK,
        CompactBlockSpliceSelection::RANGE_WITH_TRANSPARENT,
        CompactBlockSpliceSelection::DEFAULT_SHIELDED,
        CompactBlockSpliceSelection::DEFAULT_NULLIFIERS,
        CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
    ];
    for mode in all_modes {
        for (block, wire) in blocks.iter().zip(wires.iter()) {
            let single_err = sup_reader.splice_block_wire(block.height(), wire, mode);
            assert!(matches!(
                single_err,
                Err(SettledSupplementSegmentError::PayloadIntegrity(_))
            ));
        }
        let range_err = sup_reader.splice_range_wire(BlockHeight::new(530), &wires, mode);
        assert!(matches!(
            range_err,
            Err(SettledSupplementSegmentError::PayloadIntegrity(_))
        ));
    }
    Ok(())
}

fn fill_incompressible_splitmix64(bytes: &mut [u8]) {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    for chunk in bytes.chunks_mut(8) {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        let word = z.to_le_bytes();
        chunk.copy_from_slice(&word[..chunk.len()]);
    }
}

fn build_exact_max_incompressible_record(
    height: BlockHeight,
    block_hash: BlockHash,
    prev_hash: BlockHash,
    block_time: u32,
) -> TestOutcome<BlockSupplementRecord> {
    let probe_len = 1_000_000_usize;
    let mut record = BlockSupplementRecord {
        transparent_transactions: vec![CompactTransparentSupplementTx {
            index: 0,
            transaction_id: det_txid(88),
            fee_zat: Some(1_000),
            transparent_inputs: Vec::new(),
            transparent_outputs: vec![CompactTransparentOutput {
                value_zat: 50_000,
                script_pub_key: vec![0_u8; probe_len],
            }],
            post_quantum_inputs: Vec::new(),
            post_quantum_outputs: Vec::new(),
        }],
        canonical_metadata: None,
    };
    let identity = BlockEnvelopeIdentity {
        height,
        block_hash_wire: encode_internal_block_hash(block_hash),
        prev_hash_wire: encode_internal_block_hash(prev_hash),
        block_time,
    };
    let (probe_encoded, _) = encode_block_record(identity, &record)?;
    let target_script_len =
        probe_len + (SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES - probe_encoded.len());
    let mut script = vec![0_u8; target_script_len];
    fill_incompressible_splitmix64(&mut script);
    record.transparent_transactions[0].transparent_outputs[0].script_pub_key = script;
    let (final_encoded, _) = encode_block_record(identity, &record)?;
    assert_eq!(
        final_encoded.len(),
        SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES
    );
    Ok(record)
}

#[test]
fn near_limit_incompressible_record_roundtrips_with_single_block_zstd_chunk() -> TestOutcome {
    let dir = TempDir::new()?;
    let height = BlockHeight::new(600);
    let end_id = BlockId::new(height, det_block_hash(600));
    let prev_hash = det_block_hash(599);
    let block_time = 1_735_000_600;
    let record = build_exact_max_incompressible_record(height, end_id.hash, prev_hash, block_time)?;

    let seg_path = dir.path().join("incompressible-16mib.zstsup01");
    let mut writer = SettledSupplementSegmentWriter::create(
        &seg_path,
        SupplementSegmentIdentity::span(Network::ZcashMainnet, 1, height, end_id),
        SettledSupplementSegmentWriteOptions {
            codec: SupplementCompressionCodec::Zstd,
            chunk_blocks: 1,
        },
    )?;
    writer.push_record(end_id, prev_hash, block_time, &record)?;
    let id = writer.finish()?;

    let file = File::open(&seg_path)?;
    let mut header_bytes = [0_u8; HEADER_LEN];
    file.read_exact_at(0, &mut header_bytes)?;
    let header = SegmentHeader::decode_unchecked(&header_bytes)?;
    let idx_range = header.indexes_and_trailer_range()?;
    let idx_bytes = file.read_vec_at(idx_range.offset, idx_range.len)?;
    let decoded_chunk =
        DecodedChunkIndexEntry::decode(idx_bytes[..CHUNK_INDEX_ENTRY_LEN].try_into()?)?;
    assert_eq!(header.chunk_count()?, 1);
    assert_eq!(decoded_chunk.uncompressed_len, max_chunk_bytes(1)?);
    assert!(decoded_chunk.compressed_len > max_chunk_bytes(1)?);
    assert!(
        decoded_chunk.compressed_len
            <= max_compressed_chunk_bytes(1, SupplementCompressionCodec::Zstd)?
    );

    let reader = SettledSupplementSegmentReader::open(
        &seg_path,
        &id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert_eq!(reader.read_block(height)?, record);
    Ok(())
}

fn synthetic_tx_facts_with_scripts(
    block_height: BlockHeight,
    pos: u8,
    counts: TransactionComponentCounts,
    transparent_inputs: Vec<TransparentInputFact>,
    output_script_lens: &[usize],
) -> CanonicalTransactionFacts {
    let transparent_outputs = output_script_lens
        .iter()
        .enumerate()
        .map(|(idx, &len)| {
            let script = vec![0x51_u8.wrapping_add(pos); len];
            TransparentOutputFact::script(u32::try_from(idx).unwrap_or(0), 10_000, script)
        })
        .collect();
    CanonicalTransactionFacts {
        public_facts: TransactionPublicFacts {
            transaction_id: det_txid(pos),
            auth_digest: None,
            wtxid: None,
            version: TransactionVersion::V5,
            consensus_branch_id: Some(ConsensusBranchId::new(0xC2D6_D0B4)),
            lock_time: LockTime::Height(block_height),
            expiry_height: None,
            size_bytes: 512,
            counts,
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            privacy_shape: PrivacyShape::Mixed,
            is_coinbase: false,
            unsupported_sections: Vec::new(),
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        },
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[pos; 8]),
        intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
        transparent_inputs,
        transparent_outputs,
        post_quantum_inputs: Vec::new(),
        lockbox_deposits: Vec::new(),
    }
}

fn zip317_regression_facts(height: BlockHeight) -> CanonicalBlockFacts {
    let p2pkh_only = TransactionComponentCounts {
        transparent_output_count: 1,
        transparent_output_size_bytes: 34,
        ..TransactionComponentCounts::EMPTY
    };
    let large_script_with_orchard = TransactionComponentCounts {
        transparent_output_count: 1,
        transparent_output_size_bytes: 8 + 1 + 100,
        orchard_action_count: 1,
        ..TransactionComponentCounts::EMPTY
    };
    let varint3_script_with_sprout = TransactionComponentCounts {
        transparent_output_count: 1,
        transparent_output_size_bytes: 8 + 3 + 253,
        sprout_joinsplit_count: 1,
        ..TransactionComponentCounts::EMPTY
    };
    let p2pkh_spend = TransactionComponentCounts {
        transparent_input_count: 1,
        transparent_legacy_input_size_bytes: 148,
        transparent_output_count: 1,
        transparent_output_size_bytes: 34,
        ..TransactionComponentCounts::EMPTY
    };
    CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            height,
            det_block_hash(height.value()),
            det_block_hash(height.value() - 1),
            [0xAA; 32],
            [0xBB; 32],
            1_735_000_610,
            0x1d00_ffff,
            [0xCC; 32],
            1,
            1_024,
        ),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[0x77; 8]),
        transactions: vec![
            synthetic_tx_facts_with_scripts(height, 1, p2pkh_only, Vec::new(), &[25]),
            synthetic_tx_facts_with_scripts(
                height,
                2,
                large_script_with_orchard,
                Vec::new(),
                &[100],
            ),
            synthetic_tx_facts_with_scripts(
                height,
                3,
                varint3_script_with_sprout,
                Vec::new(),
                &[253],
            ),
            synthetic_tx_facts_with_scripts(
                height,
                4,
                p2pkh_spend,
                vec![TransparentInputFact::new(
                    0,
                    TransparentOutPoint::new(det_txid(99), 0),
                )],
                &[25],
            ),
        ],
    }
}

fn write_canonical_metadata_segment(
    path: &Path,
    facts: &CanonicalBlockFacts,
    meta: &CanonicalBlockSupplement,
) -> TestOutcome<SettledSupplementSegmentReader> {
    let height = facts.block_header.height;
    let end_id = BlockId::new(height, facts.block_header.block_hash);
    let mut writer = SettledSupplementSegmentWriter::create(
        path,
        SupplementSegmentIdentity::span(Network::ZcashMainnet, 1, height, end_id),
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    writer.push_record(
        end_id,
        facts.block_header.parent_hash,
        u32::try_from(facts.block_header.block_time)?,
        &BlockSupplementRecord {
            transparent_transactions: Vec::new(),
            canonical_metadata: Some(meta.clone()),
        },
    )?;
    let id = writer.finish()?;
    Ok(SettledSupplementSegmentReader::open(
        path,
        &id,
        SettledSupplementSegmentOpenOptions::default(),
    )?)
}

fn zip317_logical_actions(meta: &CanonicalBlockSupplement) -> Vec<u32> {
    meta.transactions
        .iter()
        .map(|tx| {
            tx.public_facts
                .counts
                .logical_actions(ActionCountingRule::PreNu8)
                .unwrap_or(0)
        })
        .collect()
}

#[test]
fn tag2_preserves_full_width_fees_without_a_compact_frame_and_refuses_drift() -> TestOutcome {
    let dir = TempDir::new()?;
    let height = BlockHeight::new(610);
    let mut facts = zip317_regression_facts(height);
    let tx = &mut facts.transactions[1];
    tx.public_facts.version = TransactionVersion::V7;
    tx.public_facts.unsupported_sections.clear();
    tx.public_facts.explicit_fee_zat = Some(u64::from(u32::MAX) + 1);
    tx.public_facts.zip233_amount_zat = Some(100);
    let expected = tx.fee_facts();
    assert_eq!(expected.paid_fee_zat, Some(u64::from(u32::MAX) + 1));
    assert_eq!(expected.burned_zat, Some(100));

    let meta = CanonicalBlockSupplement::from_canonical_facts(&facts, None)?;
    let reader =
        write_canonical_metadata_segment(&dir.path().join("fees.zstsup01"), &facts, &meta)?;
    let mut record = reader.read_block(height)?;
    let restored = reconstruct_canonical_block_facts(facts.block_header.clone(), &record)?;
    assert_eq!(restored.transactions[1].fee_facts(), expected);
    let stored = &mut record
        .canonical_metadata
        .as_mut()
        .ok_or("missing Tag 2")?
        .transactions[1];
    stored.encoded_fee_facts.clear();
    assert!(matches!(
        reconstruct_canonical_block_facts(facts.block_header, &record),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn tag2_round_trips_the_transparent_sizes_behind_zip317_logical_actions() -> TestOutcome {
    let dir = TempDir::new()?;
    let height = BlockHeight::new(610);
    let facts = zip317_regression_facts(height);
    let mut meta = CanonicalBlockSupplement::from_canonical_facts(&facts, None)?;
    assert_eq!(zip317_logical_actions(&meta), [1, 5, 10, 1]);

    let reader =
        write_canonical_metadata_segment(&dir.path().join("zip317.zstsup01"), &facts, &meta)?;
    let read_back = reader
        .read_canonical_metadata(height)?
        .ok_or("the segment holds the block's canonical metadata")?;
    assert_eq!(read_back, meta);
    assert_eq!(zip317_logical_actions(&read_back), [1, 5, 10, 1]);

    meta.transactions[3]
        .public_facts
        .counts
        .transparent_legacy_input_size_bytes = 0;
    let unsized_reader = write_canonical_metadata_segment(
        &dir.path().join("zip317-unsized.zstsup01"),
        &facts,
        &meta,
    )?;
    assert!(unsized_reader.read_canonical_metadata(height).is_err());
    Ok(())
}

struct CountingByteSource {
    bytes: Bytes,
    reads: Mutex<Vec<ByteRange>>,
}

impl CountingByteSource {
    fn new(bytes: Vec<u8>) -> Arc<Self> {
        Arc::new(Self {
            bytes: Bytes::from(bytes),
            reads: Mutex::new(Vec::new()),
        })
    }

    fn take_reads(&self) -> Vec<ByteRange> {
        std::mem::take(&mut *self.reads.lock())
    }
}

impl PositionalByteSource for CountingByteSource {
    fn total_len(&self) -> io::Result<u64> {
        self.bytes.total_len()
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.reads.lock().push(ByteRange::new(offset, buf.len()));
        self.bytes.read_exact_at(offset, buf)
    }

    fn read_vec_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.reads.lock().push(ByteRange::new(offset, len));
        self.bytes.read_vec_at(offset, len)
    }
}

#[test]
fn overlapping_reads_and_reopened_readers_reuse_verified_chunks_while_full_verify_checks_source()
-> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = build_rich_corpus(800)?;
    let (path, _, identity, _) = write_paired_segments(
        dir.path(),
        &blocks,
        true,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let mut raw = fs::read(path)?;
    let source = CountingByteSource::new(raw.clone());
    let reader = SettledSupplementSegmentReader::open_source(
        Arc::clone(&source),
        &identity,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    let start = BlockHeight::new(800);
    let next = BlockHeight::new(801);
    let plan = reader.index().plan_block_range(start, next)?;
    let [step] = plan.chunks() else {
        return Err("fixture needs two blocks in one chunk".into());
    };
    let chunk_range = step.compressed_range();
    source.take_reads();
    let first = reader.read_block(start)?;
    assert_eq!(source.take_reads(), [plan.row_index_range(), chunk_range]);
    assert_eq!(reader.read_range(start, next)?[0], first);
    assert_eq!(source.take_reads(), [plan.row_index_range()]);

    // A reopened reader for the same authenticated segment content identity
    // hits CHUNK_CACHE without re-reading or re-decompressing the chunk.
    let reopened_source = CountingByteSource::new(raw.clone());
    let reopened = SettledSupplementSegmentReader::open_source(
        Arc::clone(&reopened_source),
        &identity,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    reopened_source.take_reads();
    assert_eq!(reopened.read_block(start)?, first);
    assert_eq!(reopened.chunk_decodes(), 0);
    assert_eq!(reopened_source.take_reads(), [plan.row_index_range()]);

    // Full-payload verification always reads from the backing source and
    // rejects disk corruption even when the decoded chunk is cached.
    raw[usize::try_from(chunk_range.offset)?] ^= 0x55;
    let corrupt = SettledSupplementSegmentReader::open_source(
        Bytes::from(raw),
        &identity,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert!(matches!(
        corrupt.verify_full_payload(),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert_eq!(reader.read_block(start)?, first);
    Ok(())
}

#[test]
fn cold_open_source_reads_header_and_indexes_only_without_touching_chunks() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = build_rich_corpus(800)?;
    let (seg_path, _shielded, seg_id, _reader) = write_paired_segments(
        dir.path(),
        &blocks,
        true,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let raw = fs::read(&seg_path)?;
    let portable_id = SupplementSegmentIdentity {
        fs_verity_sha256: None,
        ..seg_id
    };
    let header_bytes: &[u8; HEADER_LEN] = raw[..HEADER_LEN].try_into()?;
    let header = SegmentHeader::decode(header_bytes, &portable_id, u64::try_from(raw.len())?)?;
    let expected_idx_range = header.indexes_and_trailer_range()?;

    let source = CountingByteSource::new(raw.clone());
    assert!(matches!(
        SettledSupplementSegmentReader::open_source(
            Arc::clone(&source),
            &portable_id,
            SettledSupplementSegmentOpenOptions {
                require_fs_verity: true,
                verify_full_payload: false,
            },
        ),
        Err(SettledSupplementSegmentError::FsVerityRequired)
    ));
    assert_eq!(source.take_reads(), Vec::new());

    let reader = SettledSupplementSegmentReader::open_source(
        Arc::clone(&source),
        &portable_id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    let reads = source.take_reads();
    assert_eq!(
        reads,
        vec![ByteRange::new(0, HEADER_LEN), expected_idx_range]
    );
    assert_eq!(reader.block_count(), blocks.len());

    let full_source = CountingByteSource::new(raw);
    let _verified = SettledSupplementSegmentReader::open_source(
        Arc::clone(&full_source),
        &portable_id,
        SettledSupplementSegmentOpenOptions {
            require_fs_verity: false,
            verify_full_payload: true,
        },
    )?;
    let full_reads = full_source.take_reads();
    let idx_reads = full_reads
        .iter()
        .filter(|span| **span == expected_idx_range)
        .count();
    assert_eq!(
        idx_reads, 1,
        "verify_full_payload must reuse initial index read"
    );
    Ok(())
}

fn build_mixed_chunk_pair(start_height: u32) -> TestOutcome<Vec<CompactBlock>> {
    let mut blocks = Vec::with_capacity(32);
    for idx in 0..32_u32 {
        let height = start_height + idx;
        let block = if idx < 16 {
            empty_block(height)
        } else {
            mixed_interleaved_block(height)?
        };
        blocks.push(block);
    }
    Ok(blocks)
}

fn assert_sans_io_block_hashes(
    index: &SettledSupplementSegmentIndex,
    raw: &[u8],
    blocks: &[CompactBlock],
) -> TestOutcome {
    for block in blocks {
        let hash_range = index.block_hash_byte_range(block.height())?;
        let start = usize::try_from(hash_range.offset)?;
        let decoded_hash = index.decode_block_hash_from_slice(
            block.height(),
            SupplementRowIndexSlice::new(hash_range.offset, &raw[start..start + hash_range.len]),
        )?;
        assert_eq!(decoded_hash, block.block_hash());
    }
    Ok(())
}

#[test]
fn sans_io_byte_range_roundtrip_and_splice_plan_skips_shielded_only_chunks() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = build_mixed_chunk_pair(2_000)?;
    let (seg_path, _shielded, seg_id, _reader) = write_paired_segments(
        dir.path(),
        &blocks,
        false,
        SettledSupplementSegmentWriteOptions {
            codec: SupplementCompressionCodec::Zstd,
            chunk_blocks: 16,
        },
    )?;
    let raw = fs::read(&seg_path)?;
    let header_bytes: &[u8; HEADER_LEN] = raw[..HEADER_LEN].try_into()?;
    let total_len = u64::try_from(raw.len())?;
    let header = SegmentHeader::decode(header_bytes, &seg_id, total_len)?;
    let idx_range = header.indexes_and_trailer_range()?;
    let idx_start = usize::try_from(idx_range.offset)?;
    let index = SettledSupplementSegmentIndex::decode_index(
        header_bytes,
        &raw[idx_start..idx_start + idx_range.len],
        &seg_id,
        total_len,
        false,
    )?;
    assert_sans_io_block_hashes(&index, &raw, &blocks)?;

    let range_plan = index.plan_block_range(BlockHeight::new(2_000), BlockHeight::new(2_031))?;
    let row_slice_range = range_plan.row_index_range();
    let row_slice_start = usize::try_from(row_slice_range.offset)?;
    let verified_rows = index.authenticate_row_index_slice(SupplementRowIndexSlice::new(
        row_slice_range.offset,
        &raw[row_slice_start..row_slice_start + row_slice_range.len],
    ))?;
    assert_eq!(range_plan.chunks().len(), 2);
    let mut decoded_records = Vec::new();
    for step in range_plan.chunks() {
        let compressed_span = step.compressed_range();
        let start = usize::try_from(compressed_span.offset)?;
        decoded_records.extend(index.verify_and_decode_chunk(
            step,
            &raw[start..start + compressed_span.len],
            verified_rows,
        )?);
    }
    assert_eq!(decoded_records.len(), 32);
    assert!(
        decoded_records[..16]
            .iter()
            .all(|rec| rec.transparent_transactions.is_empty())
    );
    assert!(
        decoded_records[16..]
            .iter()
            .all(|rec| !rec.transparent_transactions.is_empty())
    );

    let full_splice = index.plan_splice_range(
        BlockHeight::new(2_000),
        BlockHeight::new(2_031),
        CompactBlockSpliceSelection::FULL_BLOCK,
    )?;
    assert_eq!(full_splice.chunks()[0].compressed_range(), None);
    assert!(full_splice.chunks()[1].compressed_range().is_some());

    let shielded_splice = index.plan_splice_range(
        BlockHeight::new(2_000),
        BlockHeight::new(2_031),
        CompactBlockSpliceSelection::DEFAULT_SHIELDED,
    )?;
    assert!(
        shielded_splice
            .chunks()
            .iter()
            .all(|step| step.compressed_range().is_none())
    );
    Ok(())
}

#[test]
fn compact_4096_block_heap_metadata_budget() -> TestOutcome {
    let dir = TempDir::new()?;
    let path = dir.path().join("heap-4096.zstsup01");
    let start = BlockHeight::new(100);
    let end = BlockId::new(BlockHeight::new(4_195), det_block_hash(4_195));
    let mut writer = SettledSupplementSegmentWriter::create(
        &path,
        SupplementSegmentIdentity::span(Network::ZcashMainnet, 1, start, end),
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    for h in 100..=4_195_u32 {
        let block = if h % 8 == 0 {
            mixed_interleaved_block(h)?
        } else {
            empty_block(h)
        };
        writer.push(&block, None)?;
    }
    let identity = writer.finish()?;
    let raw = fs::read(&path)?;
    let header_bytes: &[u8; HEADER_LEN] = raw[..HEADER_LEN].try_into()?;
    let total_len = u64::try_from(raw.len())?;
    let header = SegmentHeader::decode(header_bytes, &identity, total_len)?;
    let idx_start = usize::try_from(header.chunk_index_offset())?;

    let kernel_index = SettledSupplementSegmentIndex::decode_index(
        header_bytes,
        &raw[idx_start..],
        &identity,
        total_len,
        true,
    )?;
    assert_eq!(kernel_index.heap_metadata_bytes(), 4_096 * 9 / 2);

    let portable_index = SettledSupplementSegmentIndex::decode_index(
        header_bytes,
        &raw[idx_start..],
        &identity,
        total_len,
        false,
    )?;
    let expected_pages = 4_096_usize.div_ceil(INDEX_PAGE_ROWS);
    assert_eq!(
        portable_index.heap_metadata_bytes(),
        4_096 * 9 / 2 + expected_pages * 32
    );
    assert!(portable_index.heap_metadata_bytes() <= 4_096 * 5);
    Ok(())
}

#[test]
fn portable_post_admission_row_index_page_tamper_fails_closed_and_latches_invalid() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = build_rich_corpus(850)?;
    let (seg_path, _shielded, seg_id, _) = write_paired_segments(
        dir.path(),
        &blocks,
        false,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let copy_path = dir.path().join("portable-idx-tamper.zstsup01");
    let original = fs::read(&seg_path)?;
    fs::write(&copy_path, &original)?;
    let portable_id = SupplementSegmentIdentity {
        fs_verity_sha256: None,
        ..seg_id
    };
    let reader = SettledSupplementSegmentReader::open(
        &copy_path,
        &portable_id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    let tamper_pos = usize::try_from(reader.index().header().row_index_offset())? + 10;
    let mut flip_file = OpenOptions::new().write(true).open(&copy_path)?;
    flip_file.seek(SeekFrom::Start(u64::try_from(tamper_pos)?))?;
    flip_file.write_all(&[original[tamper_pos] ^ 0x55])?;
    flip_file.sync_all()?;
    drop(flip_file);

    let target = BlockHeight::new(850);
    assert!(matches!(
        reader.block_hash_at(target),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));

    let mut restore_file = OpenOptions::new().write(true).open(&copy_path)?;
    restore_file.seek(SeekFrom::Start(u64::try_from(tamper_pos)?))?;
    restore_file.write_all(&[original[tamper_pos]])?;
    restore_file.sync_all()?;
    drop(restore_file);

    assert!(matches!(
        reader.block_hash_at(target),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(matches!(
        reader.has_transparent_at(target),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    assert!(matches!(
        reader.read_block(target),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn rejected_first_record_allows_retry_with_corrected_prev_hash() -> TestOutcome {
    let dir = TempDir::new()?;
    let path = dir.path().join("retry-first-record.zstsup01");
    let start = BlockHeight::new(500);
    let first_id = BlockId::new(start, det_block_hash(500));
    let second_id = BlockId::new(BlockHeight::new(501), det_block_hash(501));
    let mut writer = SettledSupplementSegmentWriter::create(
        &path,
        SupplementSegmentIdentity::span(Network::ZcashMainnet, 1, start, second_id),
        SettledSupplementSegmentWriteOptions::default(),
    )?;

    let invalid_first = BlockSupplementRecord {
        transparent_transactions: vec![
            CompactTransparentSupplementTx {
                index: 2,
                transaction_id: det_txid(2),
                fee_zat: Some(1_000),
                transparent_inputs: Vec::new(),
                transparent_outputs: vec![t_out(50_000, 0x22)],
                post_quantum_inputs: Vec::new(),
                post_quantum_outputs: Vec::new(),
            },
            CompactTransparentSupplementTx {
                index: 1,
                transaction_id: det_txid(1),
                fee_zat: Some(0),
                transparent_inputs: Vec::new(),
                transparent_outputs: vec![t_out(100_000, 0x11)],
                post_quantum_inputs: Vec::new(),
                post_quantum_outputs: Vec::new(),
            },
        ],
        canonical_metadata: None,
    };
    let rejected = writer.push_record(first_id, det_block_hash(498), 1_735_000_500, &invalid_first);
    assert!(rejected.is_err());

    writer.push_record(
        first_id,
        det_block_hash(499),
        1_735_000_500,
        &empty_supplement_record(),
    )?;
    writer.push_record(
        second_id,
        det_block_hash(500),
        1_735_000_501,
        &empty_supplement_record(),
    )?;
    let identity = writer.finish()?;

    let reader = SettledSupplementSegmentReader::open(
        &path,
        &identity,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    assert_eq!(reader.first_previous_block_hash()?, det_block_hash(499));
    assert_eq!(reader.read_block(start)?, empty_supplement_record());
    assert_eq!(
        reader.read_block(BlockHeight::new(501))?,
        empty_supplement_record()
    );
    Ok(())
}

fn expected_public_facts_len(facts: &TransactionPublicFacts) -> usize {
    let version_len = match facts.version {
        TransactionVersion::V1
        | TransactionVersion::V2
        | TransactionVersion::V3
        | TransactionVersion::V4
        | TransactionVersion::V5
        | TransactionVersion::V6 => 1,
        TransactionVersion::V7 => 2 + usize::from(facts.explicit_fee_zat.is_some()) * 8,
        TransactionVersion::Unsupported {
            version_group_id, ..
        } => 5 + usize::from(version_group_id.is_some()) * 4,
    };
    let lock_len = match facts.lock_time {
        LockTime::Unlocked => 1,
        LockTime::Height(_) => 5,
        LockTime::UnixSeconds(_) => 9,
    };
    32 + (1 + usize::from(facts.auth_digest.is_some()) * 32)
        + (1 + usize::from(facts.wtxid.is_some()) * 64)
        + version_len
        + (1 + usize::from(facts.consensus_branch_id.is_some()) * 4)
        + lock_len
        + (1 + usize::from(facts.expiry_height.is_some()) * 4)
        + 4
        + 40
        + (1 + usize::from(facts.orchard_value_balance_zat.is_some()) * 8)
        + (1 + usize::from(facts.ironwood_value_balance_zat.is_some()) * 8)
        + 1
        + 1
        + 4
        + facts.unsupported_sections.len()
}

fn expected_tag2_payload_len(canonical: &CanonicalBlockSupplement) -> usize {
    let mut total = 32 + 4 + 2;
    for tx in &canonical.transactions {
        let anchors_count = usize::from(tx.shielded_anchors.orchard.is_some())
            + usize::from(tx.shielded_anchors.ironwood.is_some())
            + usize::from(tx.shielded_anchors.sapling.is_some());
        let fee_burn_count = usize::from(tx.fee_and_burn.fee_zat.is_some())
            + usize::from(tx.fee_and_burn.burn_zat.is_some());
        total += 8
            + expected_public_facts_len(&tx.public_facts)
            + 32
            + 32
            + (3 + anchors_count * 32)
            + (2 + fee_burn_count * 8)
            + 4
            + tx.encoded_fee_facts.len()
            + 2;
    }
    total
}

fn assert_tag2_zero_extra_bytes(
    block: &CompactBlock,
    canonical: &CanonicalBlockSupplement,
) -> TestOutcome {
    let env = BlockEnvelopeIdentity {
        height: block.height(),
        block_hash_wire: encode_internal_block_hash(block.block_hash()),
        prev_hash_wire: encode_internal_block_hash(block.previous_block_hash()),
        block_time: block.time(),
    };
    let record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(block),
        canonical_metadata: Some(canonical.clone()),
    };
    let (encoded, _) = encode_block_record(env, &record)?;
    let tag1_len = usize::try_from(u32::from_be_bytes(encoded[79..83].try_into()?))?;
    let tag2_hdr_off = 74 + 9 + tag1_len;
    let tag2_payload_len = usize::try_from(u32::from_be_bytes(
        encoded[tag2_hdr_off + 5..tag2_hdr_off + 9].try_into()?,
    ))?;
    assert_eq!(encoded.len(), tag2_hdr_off + 9 + tag2_payload_len);
    assert_eq!(tag2_payload_len, expected_tag2_payload_len(canonical));
    if !canonical.transactions.is_empty() {
        assert_eq!(&encoded[encoded.len() - 4..], &[0_u8, 0, 0, 0]);
    }
    Ok(())
}

fn real_coinbase_and_spend_block(height: u32) -> TestOutcome<(CompactBlock, CanonicalBlockFacts)> {
    let coinbase = CompactTransaction {
        index: 0,
        transaction_id: det_txid(70),
        data: CompactTransactionData {
            fee_zat: None,
            transparent_outputs: vec![t_out(312_500_000, 0x71), t_out(0, 0x72)],
            ..CompactTransactionData::default()
        },
    };
    let spend = CompactTransaction {
        index: 1,
        transaction_id: det_txid(71),
        data: CompactTransactionData {
            fee_zat: Some(10_000),
            transparent_inputs: vec![t_in(31, 0), t_in(32, 3)],
            transparent_outputs: vec![t_out(25_000, 0x73)],
            ..CompactTransactionData::default()
        },
    };
    let block = CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        vec![coinbase, spend],
        make_meta(height),
    )?;
    let mut facts = make_canonical_facts(&block);
    let coinbase_counts = &mut facts.transactions[0].public_facts.counts;
    coinbase_counts.transparent_input_count = 1;
    // A null outpoint, a 4-byte height script, and a sequence number.
    coinbase_counts.transparent_legacy_input_size_bytes = 36 + 1 + 4 + 4;
    facts.transactions[0].public_facts.privacy_shape = PrivacyShape::Coinbase;
    facts.transactions[1].public_facts.privacy_shape = PrivacyShape::TransparentOnly;
    Ok((block, facts))
}

#[test]
fn real_shaped_blocks_roundtrip_canonical_facts_with_zero_extra_tag2_bytes() -> TestOutcome {
    let dir = TempDir::new()?;
    let corpus = build_rich_corpus(1_200)?;
    let mut pairs: Vec<(CompactBlock, CanonicalBlockFacts)> = corpus
        .into_iter()
        .map(|block| {
            let facts = make_canonical_facts(&block);
            (block, facts)
        })
        .collect();
    pairs.push(real_coinbase_and_spend_block(1_207)?);

    let first = &pairs[0].0;
    let last = &pairs[pairs.len() - 1].0;
    let seg_path = dir.path().join("real_shaped.zstsup01");
    let mut writer = SettledSupplementSegmentWriter::create(
        &seg_path,
        SupplementSegmentIdentity::span(
            Network::ZcashMainnet,
            1,
            first.height(),
            BlockId::new(last.height(), last.block_hash()),
        ),
        SettledSupplementSegmentWriteOptions {
            codec: SupplementCompressionCodec::Zstd,
            chunk_blocks: 3,
        },
    )?;
    for (block, facts) in &pairs {
        let sup = CanonicalBlockSupplement::from_canonical_facts(facts, Some(block))?;
        assert!(
            sup.transactions
                .iter()
                .all(|tx| tx.explicit_transparent_facts.is_none())
        );
        assert_tag2_zero_extra_bytes(block, &sup)?;
        writer.push(block, Some(facts))?;
    }
    let seg_id = writer.finish()?;
    let reader = SettledSupplementSegmentReader::open(
        &seg_path,
        &seg_id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;

    for (block, facts) in &pairs {
        let record = reader.read_block(block.height())?;
        assert!(record.canonical_metadata.as_ref().is_some_and(|meta| {
            meta.transactions
                .iter()
                .all(|tx| tx.explicit_transparent_facts.is_none())
        }));
        let reconstructed = reconstruct_canonical_block_facts(facts.block_header.clone(), &record)?;
        assert_eq!(&reconstructed, facts);
        assert_eq!(
            reconstructed.digest(CanonicalBlockFactsDigestVersion::CURRENT),
            facts.digest(CanonicalBlockFactsDigestVersion::CURRENT)
        );
    }
    Ok(())
}

fn build_divergent_sentinel_and_hash_block(
    height: u32,
) -> TestOutcome<(CompactBlock, CanonicalBlockFacts)> {
    let coinbase = CompactTransaction {
        index: 0,
        transaction_id: det_txid(80),
        data: CompactTransactionData {
            fee_zat: None,
            transparent_outputs: vec![t_out(312_500_000, 0x81)],
            ..CompactTransactionData::default()
        },
    };
    let synthetic_tx = CompactTransaction {
        index: 1,
        transaction_id: det_txid(81),
        data: CompactTransactionData {
            fee_zat: Some(5_000),
            transparent_inputs: vec![t_in(41, 0)],
            transparent_outputs: vec![t_out(75_000, 0x82)],
            ..CompactTransactionData::default()
        },
    };
    let matching_tx = CompactTransaction {
        index: 2,
        transaction_id: det_txid(82),
        data: CompactTransactionData {
            fee_zat: Some(2_500),
            transparent_inputs: vec![t_in(42, 1)],
            transparent_outputs: vec![t_out(20_000, 0x83)],
            ..CompactTransactionData::default()
        },
    };
    let block = CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        vec![coinbase, synthetic_tx, matching_tx],
        make_meta(height),
    )?;
    let mut facts = make_canonical_facts(&block);
    facts.transactions[0].transparent_inputs = vec![TransparentInputFact::new(
        0,
        TransparentOutPoint::COINBASE_SENTINEL,
    )];
    facts.transactions[1].transparent_inputs[0].input_index = 4;
    facts.transactions[1].transparent_outputs = vec![TransparentOutputFact::script(
        9,
        75_000,
        vec![0x76, 0xa9, 0x14, 0x82, 0x88, 0xac],
    )];
    Ok((block, facts))
}

fn build_divergent_omitted_and_cleared_block(
    height: u32,
) -> TestOutcome<(CompactBlock, CanonicalBlockFacts)> {
    let tx1 = CompactTransaction {
        index: 1,
        transaction_id: det_txid(84),
        data: CompactTransactionData {
            fee_zat: Some(1_000),
            transparent_outputs: vec![t_out(15_000, 0x85)],
            ..CompactTransactionData::default()
        },
    };
    let block = CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        vec![tx1],
        make_meta(height),
    )?;
    let mut facts = make_canonical_facts(&block);
    facts.transactions[0].transparent_inputs = vec![TransparentInputFact::new(
        0,
        TransparentOutPoint::new(det_txid(86), 2),
    )];
    facts.transactions[0].transparent_outputs =
        vec![TransparentOutputFact::script(0, 90_000, vec![0x51])];
    facts.transactions[1].transparent_inputs.clear();
    facts.transactions[1].transparent_outputs.clear();
    Ok((block, facts))
}

#[test]
fn divergent_blocks_roundtrip_canonical_facts_via_explicit_tlv() -> TestOutcome {
    let dir = TempDir::new()?;
    let (block0, facts0) = build_divergent_sentinel_and_hash_block(1_300)?;
    let (block1, facts1) = build_divergent_omitted_and_cleared_block(1_301)?;
    let seg_path = dir.path().join("divergent.zstsup01");
    let mut writer = SettledSupplementSegmentWriter::create(
        &seg_path,
        SupplementSegmentIdentity::span(
            Network::ZcashMainnet,
            1,
            block0.height(),
            BlockId::new(block1.height(), block1.block_hash()),
        ),
        SettledSupplementSegmentWriteOptions {
            codec: SupplementCompressionCodec::Zstd,
            chunk_blocks: 1,
        },
    )?;
    writer.push(&block0, Some(&facts0))?;
    writer.push(&block1, Some(&facts1))?;
    let seg_id = writer.finish()?;
    let reader = SettledSupplementSegmentReader::open(
        &seg_path,
        &seg_id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;

    let rec0 = reader.read_block(block0.height())?;
    let meta0 = rec0
        .canonical_metadata
        .as_ref()
        .ok_or("missing block0 tag2")?;
    assert!(meta0.transactions[0].explicit_transparent_facts.is_some());
    assert!(meta0.transactions[1].explicit_transparent_facts.is_some());
    assert!(meta0.transactions[2].explicit_transparent_facts.is_none());

    let rec1 = reader.read_block(block1.height())?;
    let meta1 = rec1
        .canonical_metadata
        .as_ref()
        .ok_or("missing block1 tag2")?;
    assert!(meta1.transactions[0].explicit_transparent_facts.is_some());
    assert!(meta1.transactions[1].explicit_transparent_facts.is_some());

    for (facts, record) in [(&facts0, &rec0), (&facts1, &rec1)] {
        let reconstructed = reconstruct_canonical_block_facts(facts.block_header.clone(), record)?;
        assert_eq!(&reconstructed, facts);
        assert_eq!(
            reconstructed.digest(CanonicalBlockFactsDigestVersion::CURRENT),
            facts.digest(CanonicalBlockFactsDigestVersion::CURRENT)
        );
    }

    let no_compact_meta = CanonicalBlockSupplement::from_canonical_facts(&facts0, None)?;
    assert!(
        no_compact_meta
            .transactions
            .iter()
            .all(|tx| tx.explicit_transparent_facts.is_some())
    );
    let pure_tag2_record = BlockSupplementRecord {
        transparent_transactions: Vec::new(),
        canonical_metadata: Some(no_compact_meta),
    };
    let reconstructed_pure =
        reconstruct_canonical_block_facts(facts0.block_header.clone(), &pure_tag2_record)?;
    assert_eq!(reconstructed_pure, facts0);
    assert_eq!(
        reconstructed_pure.digest(CanonicalBlockFactsDigestVersion::CURRENT),
        facts0.digest(CanonicalBlockFactsDigestVersion::CURRENT)
    );
    Ok(())
}

fn build_version_7_block(height: u32) -> TestOutcome<(CompactBlock, CanonicalBlockFacts)> {
    let coinbase = CompactTransaction {
        index: 0,
        transaction_id: det_txid(90),
        data: CompactTransactionData {
            fee_zat: None,
            transparent_outputs: vec![t_out(312_500_000, 0x91)],
            ..CompactTransactionData::default()
        },
    };
    let post_quantum_spend = CompactTransaction {
        index: 1,
        transaction_id: det_txid(91),
        data: CompactTransactionData {
            fee_zat: Some(21_200),
            transparent_outputs: vec![t_out(40_000, 0x92)],
            ..CompactTransactionData::default()
        },
    };
    let block = CompactBlock::new(
        BlockId::new(BlockHeight::new(height), det_block_hash(height)),
        det_block_hash(height - 1),
        1_735_000_000 + height,
        vec![coinbase, post_quantum_spend],
        make_meta(height),
    )?;
    let mut facts = make_canonical_facts(&block);
    for tx in &mut facts.transactions {
        tx.public_facts.version = TransactionVersion::V7;
        tx.public_facts.consensus_branch_id = Some(ConsensusBranchId::new(0x42E1_3092));
    }
    facts.transactions[0].lockbox_deposits = vec![LockboxDeposit::new(0, 12_500_000)];
    let spend = &mut facts.transactions[1];
    spend.public_facts.explicit_fee_zat = Some(21_200);
    spend.public_facts.zip233_amount_zat = Some(100);
    spend.public_facts.counts.transparent_input_count += 1;
    spend.public_facts.counts.transparent_pq_input_size_bytes = 7_903;
    spend.public_facts.counts.transparent_output_count += 1;
    spend.public_facts.counts.transparent_output_size_bytes += 42;
    spend.post_quantum_inputs = vec![TransparentInputFact::new(
        0,
        TransparentOutPoint::new(det_txid(89), 1),
    )];
    spend
        .transparent_outputs
        .push(TransparentOutputFact::post_quantum(
            1, 9_000, 1, 1, [0x93; 32],
        ));
    Ok((block, facts))
}

#[test]
fn version_7_blocks_roundtrip_post_quantum_facts_and_explicit_fees() -> TestOutcome {
    let dir = TempDir::new()?;
    let (block, facts) = build_version_7_block(1_400)?;
    let seg_path = dir.path().join("version7.zstsup01");
    let mut writer = SettledSupplementSegmentWriter::create(
        &seg_path,
        SupplementSegmentIdentity::span(
            Network::ZcashRegtest,
            1,
            block.height(),
            BlockId::new(block.height(), block.block_hash()),
        ),
        SettledSupplementSegmentWriteOptions {
            codec: SupplementCompressionCodec::Zstd,
            chunk_blocks: 1,
        },
    )?;
    writer.push(&block, Some(&facts))?;
    let seg_id = writer.finish()?;
    let reader = SettledSupplementSegmentReader::open(
        &seg_path,
        &seg_id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;

    let record = reader.read_block(block.height())?;
    let meta = record
        .canonical_metadata
        .as_ref()
        .ok_or("missing version 7 tag2")?;
    assert!(meta.transactions[0].explicit_transparent_facts.is_none());
    assert_eq!(
        meta.transactions[0]
            .version_7_facts
            .as_ref()
            .map(|facts| facts.lockbox_deposits.clone()),
        Some(vec![LockboxDeposit::new(0, 12_500_000)])
    );
    assert!(meta.transactions[1].explicit_transparent_facts.is_some());
    assert_eq!(
        meta.transactions[1].public_facts.explicit_fee_zat,
        Some(21_200)
    );
    assert_eq!(
        meta.transactions[1].public_facts.zip233_amount_zat,
        Some(100)
    );
    assert_eq!(meta.transactions[1].fee_and_burn.burn_zat, Some(100));
    let reconstructed = reconstruct_canonical_block_facts(facts.block_header.clone(), &record)?;
    assert_eq!(reconstructed, facts);
    Ok(())
}

fn version_7_test_record(
    block: &CompactBlock,
    facts: &CanonicalBlockFacts,
) -> TestOutcome<(BlockEnvelopeIdentity, BlockSupplementRecord)> {
    let env = BlockEnvelopeIdentity {
        height: block.height(),
        block_hash_wire: encode_internal_block_hash(block.block_hash()),
        prev_hash_wire: encode_internal_block_hash(block.previous_block_hash()),
        block_time: block.time(),
    };
    let record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(block),
        canonical_metadata: Some(CanonicalBlockSupplement::from_canonical_facts(
            facts,
            Some(block),
        )?),
    };
    Ok((env, record))
}

fn encode_refusal(
    env: BlockEnvelopeIdentity,
    record: &BlockSupplementRecord,
) -> TestOutcome<String> {
    let Err(error) = encode_block_record(env, record) else {
        return Err("an inconsistent version 7 shape encoded".into());
    };
    Ok(error.to_string())
}

#[test]
fn version_7_facts_on_an_earlier_transaction_version_are_refused() -> TestOutcome {
    let (block, mut facts) = build_version_7_block(1_401)?;

    // Lockbox deposits on a version 5 coinbase.
    facts.transactions[0].public_facts.version = TransactionVersion::V5;
    let (env, record) = version_7_test_record(&block, &facts)?;
    let error = encode_refusal(env, &record)?;
    assert!(
        error.contains("version 7 facts belong to an earlier transaction version"),
        "{error}"
    );

    // A post-quantum output, then a post-quantum input, then an explicit
    // fee, on a version 6 spend.
    facts.transactions[0].public_facts.version = TransactionVersion::V7;
    facts.transactions[1].public_facts.version = TransactionVersion::V6;
    let (env, record) = version_7_test_record(&block, &facts)?;
    let error = encode_refusal(env, &record)?;
    assert!(
        error.contains("post-quantum output belongs to an earlier transaction version"),
        "{error}"
    );
    facts.transactions[1]
        .transparent_outputs
        .retain(|output| matches!(output.lock, TransparentLock::Script { .. }));
    let (env, record) = version_7_test_record(&block, &facts)?;
    let error = encode_refusal(env, &record)?;
    assert!(
        error.contains("version 7 facts belong to an earlier transaction version"),
        "{error}"
    );
    facts.transactions[1].post_quantum_inputs = Vec::new();
    let (env, record) = version_7_test_record(&block, &facts)?;
    let error = encode_refusal(env, &record)?;
    assert!(
        error.contains("explicit fee requires a version 7 transaction"),
        "{error}"
    );
    facts.transactions[1].public_facts.explicit_fee_zat = None;
    let (env, record) = version_7_test_record(&block, &facts)?;
    let error = encode_refusal(env, &record)?;
    assert!(
        error.contains("zip233_amount_zat requires a version 7 transaction"),
        "{error}"
    );
    Ok(())
}

#[test]
fn empty_version_7_facts_are_never_encoded() -> TestOutcome {
    let (block, facts) = build_version_7_block(1_402)?;
    let (env, mut record) = version_7_test_record(&block, &facts)?;
    let transaction = record
        .canonical_metadata
        .as_mut()
        .and_then(|meta| meta.transactions.first_mut())
        .ok_or("version 7 record has no canonical transaction")?;
    transaction.version_7_facts = Some(Version7TransactionFacts {
        post_quantum_inputs: Vec::new(),
        lockbox_deposits: Vec::new(),
    });
    let error = encode_refusal(env, &record)?;
    assert!(
        error.contains("hold no post-quantum input or lockbox deposit"),
        "{error}"
    );
    Ok(())
}

/// Reads height `height` of a one-row segment whose last transaction gains
/// the extension TLV `ext_tag` with `ext_payload`.
fn read_block_with_appended_tlv(
    dir: &TempDir,
    block: &CompactBlock,
    row_bytes: &[u8],
    ext_tag: u16,
    ext_payload: &[u8],
) -> TestOutcome<Result<BlockSupplementRecord, SettledSupplementSegmentError>> {
    let row = append_last_transaction_tlv(row_bytes, ext_tag, ext_payload)?;
    let (segment, identity) = rebuild_single_row_segment(block, &row)?;
    let path = dir.path().join(format!("tlv_{ext_tag:04x}.zstsup01"));
    fs::write(&path, &segment)?;
    let reader = SettledSupplementSegmentReader::open(
        &path,
        &identity,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    Ok(reader.read_block(block.height()))
}

#[test]
fn version_7_only_tlvs_on_an_earlier_transaction_fail_decoding() -> TestOutcome {
    let dir = TempDir::new()?;
    let block = shielded_only_block(83)?;
    let facts = make_canonical_facts(&block);
    assert!(
        facts
            .transactions
            .iter()
            .all(|transaction| transaction.public_facts.version != TransactionVersion::V7)
    );
    let record = BlockSupplementRecord {
        transparent_transactions: Vec::new(),
        canonical_metadata: Some(CanonicalBlockSupplement::from_canonical_facts(
            &facts,
            Some(&block),
        )?),
    };
    let (bytes, _id) = build_synthetic_segment_bytes(
        83,
        &[(block.clone(), record)],
        SupplementCompressionCodec::None,
        16,
    )?;
    let header = SegmentHeader::decode_unchecked(bytes[..HEADER_LEN].try_into()?)?;
    let row_bytes = bytes[HEADER_LEN..usize::try_from(header.chunk_index_offset())?].to_vec();

    // Explicit transparent facts version 1: no inputs and one post-quantum
    // output.
    let mut post_quantum_output = vec![1];
    post_quantum_output.extend_from_slice(&0_u32.to_be_bytes());
    post_quantum_output.extend_from_slice(&1_u32.to_be_bytes());
    post_quantum_output.extend_from_slice(&0_u32.to_be_bytes());
    post_quantum_output.extend_from_slice(&9_000_u64.to_be_bytes());
    post_quantum_output.extend_from_slice(&[1, 1, 1]);
    post_quantum_output.extend_from_slice(&[0x5a; 32]);
    // Version 7 facts version 1: no post-quantum inputs and one deposit.
    let mut lockbox_deposit = vec![1];
    lockbox_deposit.extend_from_slice(&0_u32.to_be_bytes());
    lockbox_deposit.extend_from_slice(&1_u32.to_be_bytes());
    lockbox_deposit.extend_from_slice(&0_u32.to_be_bytes());
    lockbox_deposit.extend_from_slice(&12_500_000_u64.to_be_bytes());

    for (ext_tag, ext_payload, expected) in [
        (
            0x0001,
            post_quantum_output,
            "post-quantum output belongs to an earlier transaction version",
        ),
        (
            0x0002,
            lockbox_deposit,
            "version 7 facts belong to an earlier transaction version",
        ),
    ] {
        let decoded =
            read_block_with_appended_tlv(&dir, &block, &row_bytes, ext_tag, &ext_payload)?;
        assert!(
            matches!(
                &decoded,
                Err(SettledSupplementSegmentError::PayloadIntegrity(reason))
                    if reason.contains(expected)
            ),
            "{decoded:?}"
        );
    }
    Ok(())
}

fn build_valid_explicit_tlv_payload() -> Vec<u8> {
    let mut payload = vec![1];
    payload.extend_from_slice(&1_u32.to_be_bytes());
    payload.extend_from_slice(&0_u32.to_be_bytes());
    payload.extend_from_slice(&encode_internal_transaction_id(
        TransparentOutPoint::COINBASE_SENTINEL.transaction_id,
    ));
    payload.extend_from_slice(
        &TransparentOutPoint::COINBASE_SENTINEL
            .output_index
            .to_be_bytes(),
    );
    payload.extend_from_slice(&1_u32.to_be_bytes());
    payload.extend_from_slice(&2_u32.to_be_bytes());
    payload.extend_from_slice(&50_000_u64.to_be_bytes());
    payload.push(0);
    payload.extend_from_slice(&3_u32.to_be_bytes());
    payload.extend_from_slice(&[0x76, 0xa9, 0x14]);
    payload
}

fn replace_single_tx_ext_tlvs(base_row: &[u8], tlvs: &[(u16, &[u8])]) -> TestOutcome<Vec<u8>> {
    let env_hdr_len = 74;
    let tag1_len = u32::from_be_bytes(base_row[env_hdr_len + 5..env_hdr_len + 9].try_into()?);
    let tag2_hdr_off = env_hdr_len + 9 + usize::try_from(tag1_len)?;
    let tag2_len = u32::from_be_bytes(base_row[tag2_hdr_off + 5..tag2_hdr_off + 9].try_into()?);
    let mut out = base_row[..base_row.len() - 4].to_vec();
    let old_len = out.len();
    out.extend_from_slice(&u16::try_from(tlvs.len())?.to_be_bytes());
    for (ext_tag, ext_payload) in tlvs {
        out.extend_from_slice(&ext_tag.to_be_bytes());
        out.extend_from_slice(&u32::try_from(ext_payload.len())?.to_be_bytes());
        out.extend_from_slice(ext_payload);
    }
    let added = out.len() - old_len - 2;
    out.extend_from_slice(&0_u16.to_be_bytes());
    let new_tag2_len = u32::try_from(usize::try_from(tag2_len)? + added)?;
    out[tag2_hdr_off + 5..tag2_hdr_off + 9].copy_from_slice(&new_tag2_len.to_be_bytes());
    Ok(out)
}

fn read_single_row_block(
    dir: &Path,
    label: &str,
    block: &CompactBlock,
    row_bytes: &[u8],
) -> TestOutcome<Result<BlockSupplementRecord, SettledSupplementSegmentError>> {
    let (seg_bytes, seg_id) = rebuild_single_row_segment(block, row_bytes)?;
    let seg_path = dir.join(format!("{label}.zstsup01"));
    fs::write(&seg_path, &seg_bytes)?;
    let reader = SettledSupplementSegmentReader::open(
        &seg_path,
        &seg_id,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    Ok(reader.read_block(block.height()))
}

#[test]
fn tag2_explicit_transparent_tlv_rejects_malformed_truncated_trailing_and_duplicate() -> TestOutcome
{
    let dir = TempDir::new()?;
    let block = CompactBlock::new(
        BlockId::new(BlockHeight::new(82), det_block_hash(82)),
        det_block_hash(81),
        1_735_000_082,
        vec![CompactTransaction {
            index: 0,
            transaction_id: det_txid(91),
            data: CompactTransactionData {
                fee_zat: Some(1_000),
                sapling_outputs: vec![sapling_output(0x44)],
                ..CompactTransactionData::default()
            },
        }],
        make_meta(82),
    )?;
    let facts = make_canonical_facts(&block);
    let base_record = BlockSupplementRecord {
        transparent_transactions: Vec::new(),
        canonical_metadata: Some(CanonicalBlockSupplement::from_canonical_facts(
            &facts,
            Some(&block),
        )?),
    };
    let (seg_bytes, _id) = build_synthetic_segment_bytes(
        82,
        &[(block.clone(), base_record)],
        SupplementCompressionCodec::None,
        16,
    )?;
    let header = SegmentHeader::decode_unchecked(seg_bytes[..HEADER_LEN].try_into()?)?;
    let base_row = seg_bytes[HEADER_LEN..usize::try_from(header.chunk_index_offset())?].to_vec();

    let valid_tlv = build_valid_explicit_tlv_payload();
    let with_opt_row =
        replace_single_tx_ext_tlvs(&base_row, &[(0x0001, &valid_tlv), (0x8002, &[0xCA, 0xFE])])?;
    let valid_rec = read_single_row_block(dir.path(), "valid_opt", &block, &with_opt_row)??;
    let valid_meta = valid_rec.canonical_metadata.ok_or("missing tag2")?;
    assert_eq!(
        valid_meta.transactions[0].explicit_transparent_facts,
        Some(ExplicitTransparentFacts {
            transparent_inputs: vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            transparent_outputs: vec![TransparentOutputFact::script(
                2,
                50_000,
                vec![0x76, 0xa9, 0x14],
            )],
        })
    );

    assert_explicit_tlv_rejections(dir.path(), &block, &base_row, &valid_tlv)?;
    Ok(())
}

fn assert_explicit_tlv_rejections(
    dir: &Path,
    block: &CompactBlock,
    base_row: &[u8],
    valid_tlv: &[u8],
) -> TestOutcome {
    struct ExtTlvRejectionCase<'a> {
        label: &'a str,
        tlvs: &'a [(u16, &'a [u8])],
    }

    for bad_ver in [0_u8, 2, 3] {
        let mut bad = valid_tlv.to_vec();
        bad[0] = bad_ver;
        let row = replace_single_tx_ext_tlvs(base_row, &[(0x0001, &bad)])?;
        let outcome = read_single_row_block(dir, &format!("ver_{bad_ver}"), block, &row)?;
        assert!(matches!(
            outcome,
            Err(SettledSupplementSegmentError::PayloadIntegrity(_))
        ));
    }

    for cut in 0..valid_tlv.len() {
        let row = replace_single_tx_ext_tlvs(base_row, &[(0x0001, &valid_tlv[..cut])])?;
        let outcome = read_single_row_block(dir, &format!("trunc_{cut}"), block, &row)?;
        assert!(matches!(
            outcome,
            Err(SettledSupplementSegmentError::PayloadIntegrity(_))
        ));
    }

    let mut trailing = valid_tlv.to_vec();
    trailing.push(0x00);
    let trailing_row = replace_single_tx_ext_tlvs(base_row, &[(0x0001, &trailing)])?;
    assert!(matches!(
        read_single_row_block(dir, "trailing", block, &trailing_row)?,
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));

    let bad_inputs_count = [2_u8, 0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0];
    let bad_outputs_count = [2_u8, 0, 0, 0, 0, 0x00, 0x01, 0x86, 0xA0, 0, 0];
    let bad_cases = [
        ExtTlvRejectionCase {
            label: "in_count",
            tlvs: &[(0x0001, &bad_inputs_count[..])],
        },
        ExtTlvRejectionCase {
            label: "out_count",
            tlvs: &[(0x0001, &bad_outputs_count[..])],
        },
        ExtTlvRejectionCase {
            label: "dup_tlv",
            tlvs: &[(0x0001, valid_tlv), (0x0001, valid_tlv)],
        },
        ExtTlvRejectionCase {
            label: "mand_unknown",
            tlvs: &[(0x0002, &[0x01_u8, 0x02][..])],
        },
    ];
    for ExtTlvRejectionCase { label, tlvs } in bad_cases {
        let row = replace_single_tx_ext_tlvs(base_row, tlvs)?;
        assert!(matches!(
            read_single_row_block(dir, label, block, &row)?,
            Err(SettledSupplementSegmentError::PayloadIntegrity(_))
        ));
    }
    Ok(())
}

fn assert_reconstruct_rejects_integrity(
    header: &BlockHeaderArtifact,
    transparent_transactions: Vec<CompactTransparentSupplementTx>,
    canonical_metadata: Option<CanonicalBlockSupplement>,
) {
    assert!(matches!(
        reconstruct_canonical_block_facts(
            header.clone(),
            &BlockSupplementRecord {
                transparent_transactions,
                canonical_metadata,
            },
        ),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
}

#[test]
fn reconstruct_canonical_block_facts_rejects_inconsistent_records() -> TestOutcome {
    let (block, facts) = build_divergent_sentinel_and_hash_block(1_400)?;
    let base_meta = CanonicalBlockSupplement::from_canonical_facts(&facts, Some(&block))?;
    let header = facts.block_header;
    let base_sup = transparent_supplement_from_compact(&block);

    assert_reconstruct_rejects_integrity(&header, base_sup.clone(), None);

    let mut extra_sup = base_sup.clone();
    extra_sup.push(CompactTransparentSupplementTx {
        index: 99,
        transaction_id: det_txid(250),
        fee_zat: Some(0),
        transparent_inputs: Vec::new(),
        transparent_outputs: vec![t_out(1, 0x01)],
        post_quantum_inputs: Vec::new(),
        post_quantum_outputs: Vec::new(),
    });
    assert_reconstruct_rejects_integrity(&header, extra_sup, Some(base_meta.clone()));

    let mut mismatch_sup = base_sup.clone();
    mismatch_sup[0].transaction_id = det_txid(251);
    assert_reconstruct_rejects_integrity(&header, mismatch_sup, Some(base_meta.clone()));

    let mut gap_meta = base_meta.clone();
    let second = CanonicalTransactionSupplement {
        tx_index: 5,
        ..gap_meta.transactions[1].clone()
    };
    gap_meta.transactions = vec![gap_meta.transactions[0].clone(), second];
    assert_reconstruct_rejects_integrity(&header, Vec::new(), Some(gap_meta));

    let mut unordered_sup = base_sup;
    unordered_sup.swap(0, 1);
    assert!(matches!(
        reconstruct_canonical_block_facts(
            header,
            &BlockSupplementRecord {
                transparent_transactions: unordered_sup,
                canonical_metadata: Some(base_meta),
            },
        ),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    Ok(())
}

#[test]
fn reconstruct_preserves_transparent_only_fee_above_u32_while_wire_splice_rejects() -> TestOutcome {
    let height = BlockHeight::new(1_401);
    let block = CompactBlock::new(
        BlockId::new(height, det_block_hash(height.value())),
        det_block_hash(height.value() - 1),
        1_700_001_401,
        vec![CompactTransaction {
            index: 0,
            transaction_id: det_txid(201),
            data: CompactTransactionData {
                fee_zat: Some(u64::from(u32::MAX) + 1),
                transparent_outputs: vec![t_out(1, 0x51)],
                ..Default::default()
            },
        }],
        CompactChainMetadata {
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    )?;
    let empty_shielded = CompactBlock::new(
        BlockId::new(height, block.block_hash()),
        block.previous_block_hash(),
        block.time(),
        Vec::new(),
        block.chain_metadata(),
    )?;
    let shielded = prost_compact_block(
        &empty_shielded,
        CompactBlockSpliceSelection::DEFAULT_SHIELDED,
    )?;
    let sup = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(&block),
        canonical_metadata: None,
    };
    let reconstructed = reconstruct_compact_block_artifact(&shielded.payload(), &sup)?;
    assert_eq!(reconstructed, block);
    assert!(matches!(
        splice_compact_block_wire(
            &shielded.payload(),
            &sup.transparent_transactions,
            CompactBlockSpliceSelection::FULL_BLOCK,
        ),
        Err(SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn store_supplement_wrappers_preserve_store_error_type_via_question_mark()
-> Result<(), SettledSupplementSegmentError> {
    let outcome = reconstruct_compact_block_artifact(
        &[0xff],
        &BlockSupplementRecord {
            transparent_transactions: Vec::new(),
            canonical_metadata: None,
        },
    );
    assert!(matches!(
        outcome,
        Err(SettledSupplementSegmentError::InvalidFormat(_)
            | SettledSupplementSegmentError::PayloadIntegrity(_))
    ));
    if false {
        let _ = splice_compact_block_wire(&[], &[], CompactBlockSpliceSelection::DEFAULT_SHIELDED)?;
        let _ = reconstruct_compact_block_artifact(
            &[],
            &BlockSupplementRecord {
                transparent_transactions: Vec::new(),
                canonical_metadata: None,
            },
        )?;
    }
    Ok(())
}

#[test]
fn mixed_shielded_and_pq_coinbase_with_unknown_fee_and_decoupled_pq_row_flag() -> TestOutcome {
    use zinder_core::{CompactSaplingOutput, PostQuantumOutput};

    let height = BlockHeight::new(133);
    let block_hash = det_block_hash(133);
    let prev_hash = det_block_hash(132);
    let identity = BlockEnvelopeIdentity {
        height,
        block_hash_wire: encode_internal_block_hash(block_hash),
        prev_hash_wire: encode_internal_block_hash(prev_hash),
        block_time: 1_774_670_133,
    };

    // Mixed shielded + PQ coinbase with fee_zat = None must stay in Tag 1, and set ONLY
    // ROW_FLAG_HAS_PQ_TRANSPARENT (0x08), keeping ROW_FLAG_HAS_TRANSPARENT (0x01) unset.
    let coinbase_block = CompactBlock::new(
        BlockId::new(height, block_hash),
        prev_hash,
        identity.block_time,
        vec![CompactTransaction {
            index: 0,
            transaction_id: det_txid(133),
            data: CompactTransactionData {
                fee_zat: None,
                sapling_outputs: vec![CompactSaplingOutput {
                    commitment: [0x21; 32],
                    ephemeral_key: [0x22; 32],
                    ciphertext: [0x23; 52],
                }],
                post_quantum_outputs: vec![PostQuantumOutput {
                    value_zat: 312_500_000,
                    format: 0,
                    scheme: 1,
                    commitment: [0x31; 32],
                }],
                ..CompactTransactionData::default()
            },
        }],
        CompactChainMetadata {
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    )?;
    let sup = transparent_supplement_from_compact(&coinbase_block);
    assert_eq!(sup.len(), 1);
    let record = BlockSupplementRecord {
        transparent_transactions: sup,
        canonical_metadata: None,
    };
    let (encoded, row_flags) = encode_block_record(identity, &record)?;
    assert_eq!(row_flags, 0x08);

    // Mismatched row flags (missing 0x08, or spuriously setting 0x01) must fail closed.
    assert!(decode_block_record(&encoded, identity, 0x00).is_err());
    assert!(decode_block_record(&encoded, identity, 0x01).is_err());
    assert!(decode_block_record(&encoded, identity, 0x09).is_err());

    // Corrupt/truncated PQ trailer inside Tag 1 must fail closed.
    let mut truncated_tag1 = encoded[..encoded.len() - 10].to_vec();
    // Adjust Tag 1 section payload length header at offset 74+2+2+1 = 79 so frame parses into Tag 1.
    let new_sec_len = u32::try_from(truncated_tag1.len() - 83)?;
    truncated_tag1[79..83].copy_from_slice(&new_sec_len.to_be_bytes());
    assert!(decode_block_record(&truncated_tag1, identity, row_flags).is_err());
    Ok(())
}

#[test]
fn unknown_pq_supplement_row_flag_fails_closed() -> TestOutcome {
    use zinder_core::{CompactSaplingOutput, PostQuantumOutput};

    let height = BlockHeight::new(133);
    let block_hash = det_block_hash(133);
    let prev_hash = det_block_hash(132);
    let coinbase_block = CompactBlock::new(
        BlockId::new(height, block_hash),
        prev_hash,
        1_774_670_133,
        vec![CompactTransaction {
            index: 0,
            transaction_id: det_txid(133),
            data: CompactTransactionData {
                fee_zat: None,
                sapling_outputs: vec![CompactSaplingOutput {
                    commitment: [0x21; 32],
                    ephemeral_key: [0x22; 32],
                    ciphertext: [0x23; 52],
                }],
                post_quantum_outputs: vec![PostQuantumOutput {
                    value_zat: 312_500_000,
                    format: 0,
                    scheme: 1,
                    commitment: [0x31; 32],
                }],
                ..CompactTransactionData::default()
            },
        }],
        CompactChainMetadata {
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    )?;
    let record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(&coinbase_block),
        canonical_metadata: None,
    };
    let (mut bad_segment, mut seg_identity) = build_synthetic_segment_bytes(
        height.value(),
        &[(coinbase_block, record)],
        SupplementCompressionCodec::None,
        16,
    )?;
    let header = SegmentHeader::decode_unchecked(bad_segment[..HEADER_LEN].try_into()?)?;
    let row_off = usize::try_from(header.row_index_offset())?;
    let mut row = DecodedRowIndexEntry::decode(
        bad_segment[row_off..row_off + ROW_INDEX_ENTRY_LEN].try_into()?,
    )?;
    row.row_flags = 0x10;
    bad_segment[row_off..row_off + ROW_INDEX_ENTRY_LEN].copy_from_slice(&row.encode());
    let payload_end = bad_segment.len() - TRAILER_LEN;
    let sha256: [u8; 32] = Sha256::digest(&bad_segment[..payload_end]).into();
    bad_segment[payload_end..].copy_from_slice(&sha256);
    let chunk_index_offset = usize::try_from(header.chunk_index_offset())?;
    let mut index_digest = Sha256::new();
    index_digest.update(&bad_segment[..HEADER_LEN]);
    index_digest.update(&bad_segment[chunk_index_offset..]);
    seg_identity.sha256 = sha256;
    seg_identity.index_sha256 = index_digest.finalize().into();
    let dir = TempDir::new()?;
    let sup_path = dir.path().join("bad-flag.zstsup01");
    std::fs::write(&sup_path, &bad_segment)?;
    assert!(
        SettledSupplementSegmentReader::open(
            &sup_path,
            &seg_identity,
            SettledSupplementSegmentOpenOptions::default(),
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn decode_tag1_only_record_matches_full_decode_and_rejects_bad_framing() -> TestOutcome {
    use zinder_segments::supplement::decode_tag1_only_record;

    let block = transparent_only_block(201)?;
    let facts = make_canonical_facts(&block);
    let identity = BlockEnvelopeIdentity {
        height: block.height(),
        block_hash_wire: encode_internal_block_hash(block.block_hash()),
        prev_hash_wire: encode_internal_block_hash(block.previous_block_hash()),
        block_time: block.time(),
    };
    let canonical_metadata = CanonicalBlockSupplement::from_canonical_facts(&facts, Some(&block))?;
    let record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(&block),
        canonical_metadata: Some(canonical_metadata),
    };
    let (encoded, row_flags) = encode_block_record(identity, &record)?;
    let full = decode_block_record(&encoded, identity, row_flags)?;
    let tag1 = decode_tag1_only_record(&encoded, identity, row_flags)?;
    assert_eq!(tag1, full.transparent_transactions);

    // Wrong envelope, bad row flags, and truncated Tag-2 payload must fail closed.
    let mut wrong_env = identity;
    wrong_env.block_time = wrong_env.block_time.wrapping_add(1);
    assert!(decode_tag1_only_record(&encoded, wrong_env, row_flags).is_err());
    assert!(decode_tag1_only_record(&encoded, identity, row_flags ^ 0x02).is_err());
    assert!(decode_tag1_only_record(&encoded[..encoded.len() - 1], identity, row_flags).is_err());
    Ok(())
}

#[test]
fn portable_splice_rejects_disk_corruption_when_chunk_cache_misses() -> TestOutcome {
    let dir = TempDir::new()?;
    let block = transparent_only_block(210)?;
    let record = BlockSupplementRecord {
        transparent_transactions: transparent_supplement_from_compact(&block),
        canonical_metadata: None,
    };
    let (mut segment_bytes, seg_identity) = build_synthetic_segment_bytes(
        210,
        &[(block.clone(), record)],
        SupplementCompressionCodec::None,
        16,
    )?;
    let header = SegmentHeader::decode_unchecked(segment_bytes[..HEADER_LEN].try_into()?)?;
    let data_offset = usize::try_from(header.data_offset())?;
    let sup_path = dir.path().join("portable-corrupt.zstsup01");
    std::fs::write(&sup_path, &segment_bytes)?;
    let shielded = prost_compact_block(&block, CompactBlockSpliceSelection::DEFAULT_SHIELDED)?;

    // Flip one byte in the uncompressed chunk payload before opening a fresh
    // reader on a cold segment identity.
    segment_bytes[data_offset + 10] ^= 0x01;
    std::fs::write(&sup_path, &segment_bytes)?;
    let reader = SettledSupplementSegmentReader::open(
        &sup_path,
        &seg_identity,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    if !reader.kernel_verified() {
        let err = reader
            .splice_block_wire(
                block.height(),
                &shielded.payload(),
                CompactBlockSpliceSelection::FULL_BLOCK,
            )
            .err()
            .ok_or("portable reader must detect corrupted disk chunk on cache miss")?;
        assert!(
            matches!(err, SettledSupplementSegmentError::PayloadIntegrity(_)),
            "unexpected error: {err:?}"
        );
    }
    Ok(())
}

#[test]
fn chunk_cache_survives_reader_reopen_for_same_content_identity() -> TestOutcome {
    let dir = TempDir::new()?;
    let blocks = build_rich_corpus(910)?;
    let (path, _, identity, _) = write_paired_segments(
        dir.path(),
        &blocks,
        true,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let target_height = BlockHeight::new(910);

    let first_reader = SettledSupplementSegmentReader::open(
        &path,
        &identity,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    let expected = first_reader.read_block(target_height)?;
    assert_eq!(first_reader.chunk_decodes(), 1);
    drop(first_reader);

    let reopened = SettledSupplementSegmentReader::open(
        &path,
        &identity,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    let actual = reopened.read_block(target_height)?;
    assert_eq!(actual, expected);
    assert_eq!(reopened.chunk_decodes(), 0);
    Ok(())
}

struct BlockingChunkSource {
    bytes: Bytes,
    target_chunk_offset: u64,
    chunk_reads: std::sync::atomic::AtomicUsize,
    leader_entered: parking_lot::Mutex<bool>,
    leader_entered_cv: parking_lot::Condvar,
    release_leader: parking_lot::Mutex<bool>,
    release_leader_cv: parking_lot::Condvar,
    paused_once: std::sync::atomic::AtomicBool,
}

impl PositionalByteSource for BlockingChunkSource {
    fn total_len(&self) -> io::Result<u64> {
        self.bytes.total_len()
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.bytes.read_exact_at(offset, buf)
    }

    fn read_vec_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        use std::sync::atomic::Ordering;
        if offset == self.target_chunk_offset {
            self.chunk_reads.fetch_add(1, Ordering::AcqRel);
            if !self.paused_once.swap(true, Ordering::AcqRel) {
                let mut entered = self.leader_entered.lock();
                *entered = true;
                drop(entered);
                self.leader_entered_cv.notify_all();
                let mut released = self.release_leader.lock();
                while !*released {
                    self.release_leader_cv.wait(&mut released);
                }
            }
        }
        self.bytes.read_vec_at(offset, len)
    }
}

#[test]
fn concurrent_cold_chunk_misses_coalesce_to_single_decompress() -> TestOutcome {
    use parking_lot::{Condvar, Mutex as ParkingMutex};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    const WAITER_COUNT: usize = 3;

    let dir = TempDir::new()?;
    let blocks = build_rich_corpus(940)?;
    let (path, _, identity, _) = write_paired_segments(
        dir.path(),
        &blocks,
        true,
        SettledSupplementSegmentWriteOptions::default(),
    )?;
    let raw = fs::read(path)?;
    let target_height = BlockHeight::new(940);

    let probe = SettledSupplementSegmentReader::open_source(
        Bytes::from(raw.clone()),
        &identity,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    let plan = probe
        .index()
        .plan_block_range(target_height, target_height)?;
    let [step] = plan.chunks() else {
        return Err("fixture needs one chunk for single-block read".into());
    };
    let target_chunk_offset = step.compressed_range().offset;
    let chunk_idx = step.chunk_idx();
    drop(probe);

    let source = Arc::new(BlockingChunkSource {
        bytes: Bytes::from(raw),
        target_chunk_offset,
        chunk_reads: AtomicUsize::new(0),
        leader_entered: ParkingMutex::new(false),
        leader_entered_cv: Condvar::new(),
        release_leader: ParkingMutex::new(false),
        release_leader_cv: Condvar::new(),
        paused_once: AtomicBool::new(false),
    });
    let reader = Arc::new(SettledSupplementSegmentReader::open_source(
        Arc::clone(&source),
        &identity,
        SettledSupplementSegmentOpenOptions::default(),
    )?);

    let leader_reader = Arc::clone(&reader);
    let leader = std::thread::spawn(move || leader_reader.read_block(target_height));

    {
        let mut entered = source.leader_entered.lock();
        while !*entered {
            source.leader_entered_cv.wait(&mut entered);
        }
    }

    let waiters: Vec<_> = (0..WAITER_COUNT)
        .map(|_| {
            let waiter_reader = Arc::clone(&reader);
            std::thread::spawn(move || waiter_reader.read_block(target_height))
        })
        .collect();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while reader.in_flight_waiter_count(chunk_idx) < WAITER_COUNT
        && std::time::Instant::now() < deadline
    {
        std::thread::yield_now();
    }
    assert_eq!(reader.in_flight_waiter_count(chunk_idx), WAITER_COUNT);

    let mut released = source.release_leader.lock();
    *released = true;
    drop(released);
    source.release_leader_cv.notify_all();

    let leader_record = leader.join().map_err(|_| "leader thread panicked")??;
    for waiter in waiters {
        let record = waiter.join().map_err(|_| "waiter thread panicked")??;
        assert_eq!(record, leader_record);
    }

    assert_eq!(source.chunk_reads.load(Ordering::Acquire), 1);
    assert_eq!(reader.chunk_decodes(), 1);
    Ok(())
}
