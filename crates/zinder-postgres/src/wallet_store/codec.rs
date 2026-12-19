//! Binary encoding and PostgreSQL row-mapping helpers for [`super::PostgresWalletStore`].

use tokio_postgres::Row;
use zinder_canonical_facts::{
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
};
use zinder_core::{
    BlockHash, BlockHeight, BlockId, ChainEpochId, Network, TransactionId, TransparentInputKind,
    TransparentLockHash, TransparentOutPoint,
};
use zinder_wallet_projection::{
    REQUIRED_CANONICAL_CONTRACT_IDENTITY, REQUIRED_CANONICAL_FACTS_DIGEST_VERSION,
    REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION, REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
    StoredWalletSpentOutput, StoredWalletUnspentOutput, WalletAddressBalance,
    WalletAddressTransactionKey, WalletOutpointKey, WalletProjectionAccumulator,
    WalletProjectionBuildPlan, WalletProjectionBuildState, WalletProjectionEventCursor,
    WalletProjectionFamilyRowCounts, WalletProjectionReadyEvidence, WalletProjectionSourcePosition,
    WalletStoreControlRecord, WalletStoredTransactionPosition, WalletUtxoSetSummary,
};
use zinder_wallet_projection::{
    TransparentUtxoSetCommitment, UTXO_SET_COMMITMENT_LEN, UtxoSetCommitmentScheme,
};

use crate::PostgresStoreError;
use crate::wallet_schema::{
    BUILD_STATE_BUILDING, BUILD_STATE_READY, INPUT_KIND_POST_QUANTUM, INPUT_KIND_SCRIPT,
    WALLET_ACCUMULATOR_LEN, WALLET_ACCUMULATOR_VERSION, WALLET_EVENT_CURSOR_LEN,
    WALLET_PACKED_ENTRY_BYTES, WALLET_SCHEMA_FORMAT_VERSION, WALLET_STORE_IDENTITY_STR,
    WALLET_VALUE_ENCODING_VERSION,
};

pub(crate) const SEQUENCE_DIGEST_ENCODED_LEN: usize = 42;
pub(crate) const OUTPOINT_KEY_ENCODED_LEN: usize = 36;

pub(crate) fn u32_to_i64(value_u32: u32) -> i64 {
    i64::from(value_u32)
}

pub(crate) fn u64_to_i64(value_u64: u64, label: &'static str) -> Result<i64, PostgresStoreError> {
    i64::try_from(value_u64).map_err(|_| PostgresStoreError::InvalidRequest {
        reason: format!("{label} exceeds PostgreSQL INT8 bounds: {value_u64}"),
    })
}

pub(crate) fn i64_to_u32(raw: i64, label: &'static str) -> Result<u32, PostgresStoreError> {
    u32::try_from(raw)
        .map_err(|_| PostgresStoreError::wallet_corrupt(format!("{label} out of u32 range: {raw}")))
}

pub(crate) fn i64_to_u64(raw: i64, label: &'static str) -> Result<u64, PostgresStoreError> {
    u64::try_from(raw)
        .map_err(|_| PostgresStoreError::wallet_corrupt(format!("{label} out of u64 range: {raw}")))
}

pub(crate) fn slice_to_32(
    bytes: &[u8],
    label: &'static str,
) -> Result<[u8; 32], PostgresStoreError> {
    <[u8; 32]>::try_from(bytes).map_err(|_| {
        PostgresStoreError::wallet_corrupt(format!(
            "{label} expected 32 bytes, found {}",
            bytes.len()
        ))
    })
}

pub(crate) fn input_kind_to_i16(kind: TransparentInputKind) -> i16 {
    match kind {
        TransparentInputKind::Script => INPUT_KIND_SCRIPT,
        TransparentInputKind::PostQuantum => INPUT_KIND_POST_QUANTUM,
    }
}

pub(crate) fn i16_to_input_kind(raw: i16) -> Result<TransparentInputKind, PostgresStoreError> {
    match raw {
        INPUT_KIND_SCRIPT => Ok(TransparentInputKind::Script),
        INPUT_KIND_POST_QUANTUM => Ok(TransparentInputKind::PostQuantum),
        other => Err(PostgresStoreError::wallet_corrupt(format!(
            "unknown transparent input_kind {other}"
        ))),
    }
}

pub(crate) fn encode_physical_lock(
    output: &StoredWalletUnspentOutput,
) -> Result<Vec<u8>, PostgresStoreError> {
    let encoded_value = output.encode_value()?;
    let Some(&kind) = encoded_value.first() else {
        return Err(PostgresStoreError::wallet_corrupt(
            "encoded StoredWalletUnspentOutput is empty",
        ));
    };
    let mut offset = 1;
    skip_varint(&encoded_value, &mut offset, "value_zat")?;
    skip_varint(&encoded_value, &mut offset, "creating_height")?;
    skip_varint(&encoded_value, &mut offset, "creating_tx_index")?;
    let lock_body = encoded_value.get(offset..).ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("encoded StoredWalletUnspentOutput missing lock body")
    })?;
    let mut out = Vec::with_capacity(1 + lock_body.len());
    out.push(kind);
    out.extend_from_slice(lock_body);
    Ok(out)
}

#[derive(Clone, Copy)]
pub(crate) struct PhysicalUnspentRow<'a> {
    pub(crate) txid_bytes: &'a [u8],
    pub(crate) output_index_raw: i64,
    pub(crate) encoded_lock: &'a [u8],
    pub(crate) creating_height_raw: i64,
    pub(crate) creating_tx_index_raw: i64,
    pub(crate) value_zat_raw: i64,
}

pub(crate) fn decode_physical_unspent_row(
    row: PhysicalUnspentRow<'_>,
) -> Result<StoredWalletUnspentOutput, PostgresStoreError> {
    let txid = TransactionId::from_bytes(slice_to_32(row.txid_bytes, "creating_txid")?);
    let output_index = i64_to_u32(row.output_index_raw, "output_index")?;
    let creating_height = i64_to_u32(row.creating_height_raw, "creating_height")?;
    let creating_tx_index = i64_to_u32(row.creating_tx_index_raw, "creating_tx_index")?;
    let value_zat = i64_to_u64(row.value_zat_raw, "value_zat")?;
    let Some((&kind, lock_body)) = row.encoded_lock.split_first() else {
        return Err(PostgresStoreError::wallet_corrupt("empty encoded_lock"));
    };

    let mut reconstructed = Vec::with_capacity(16 + lock_body.len());
    reconstructed.push(kind);
    encode_varint_u64(value_zat, &mut reconstructed);
    encode_varint_u64(u64::from(creating_height), &mut reconstructed);
    encode_varint_u64(u64::from(creating_tx_index), &mut reconstructed);
    reconstructed.extend_from_slice(lock_body);

    let key = WalletOutpointKey::new(TransparentOutPoint::new(txid, output_index));
    Ok(StoredWalletUnspentOutput::decode_value(
        key,
        &reconstructed,
    )?)
}

pub(crate) fn decode_physical_spent_row(
    spending_txid_bytes: &[u8],
    spending_height_raw: i64,
    spending_tx_index_raw: i64,
    input_index_raw: i64,
    input_kind_raw: i16,
) -> Result<StoredWalletSpentOutput, PostgresStoreError> {
    let txid = TransactionId::from_bytes(slice_to_32(spending_txid_bytes, "spending_txid")?);
    let height = BlockHeight::new(i64_to_u32(spending_height_raw, "spending_height")?);
    let tx_index = i64_to_u32(spending_tx_index_raw, "spending_tx_index")?;
    let input_index = i64_to_u32(input_index_raw, "input_index")?;
    let input_kind = i16_to_input_kind(input_kind_raw)?;
    Ok(StoredWalletSpentOutput::new(
        WalletStoredTransactionPosition::new(txid, tx_index, height),
        input_kind,
        input_index,
    ))
}

pub(crate) fn encode_sequence_digest_42(
    digest: CanonicalBlockFactsSequenceDigest,
) -> [u8; SEQUENCE_DIGEST_ENCODED_LEN] {
    let mut out = [0_u8; SEQUENCE_DIGEST_ENCODED_LEN];
    out[..2].copy_from_slice(&digest.version().value().to_be_bytes());
    out[2..10].copy_from_slice(&digest.block_count().to_be_bytes());
    out[10..42].copy_from_slice(&digest.as_bytes());
    out
}

pub(crate) fn decode_sequence_digest_42(
    bytes: &[u8],
    label: &'static str,
) -> Result<CanonicalBlockFactsSequenceDigest, PostgresStoreError> {
    if bytes.len() != SEQUENCE_DIGEST_ENCODED_LEN {
        return Err(PostgresStoreError::wallet_corrupt(format!(
            "{label} expected {SEQUENCE_DIGEST_ENCODED_LEN} bytes, found {}",
            bytes.len()
        )));
    }
    let version = u16::from_be_bytes([bytes[0], bytes[1]]);
    if version != CanonicalBlockFactsSequenceDigestVersion::V1.value() {
        return Err(PostgresStoreError::wallet_corrupt(format!(
            "{label} has unsupported sequence digest version {version}"
        )));
    }
    let block_count = u64::from_be_bytes([
        bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7], bytes[8], bytes[9],
    ]);
    let mut digest_bytes = [0_u8; 32];
    digest_bytes.copy_from_slice(&bytes[10..42]);
    Ok(
        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::V1,
            block_count,
            digest_bytes,
        ),
    )
}

pub(crate) fn encode_outpoint_keys(keys: &[WalletOutpointKey]) -> Option<Vec<u8>> {
    if keys.is_empty() {
        return None;
    }
    let mut bytes = Vec::with_capacity(keys.len() * OUTPOINT_KEY_ENCODED_LEN);
    for key in keys {
        bytes.extend_from_slice(key.as_bytes());
    }
    Some(bytes)
}

pub(crate) fn decode_outpoint_keys(
    maybe_bytes: Option<&[u8]>,
) -> Result<Vec<WalletOutpointKey>, PostgresStoreError> {
    let Some(bytes) = maybe_bytes else {
        return Ok(Vec::new());
    };
    if bytes.len() % OUTPOINT_KEY_ENCODED_LEN != 0 {
        return Err(PostgresStoreError::wallet_corrupt(format!(
            "same_block_created_outpoints byte length {} is not a multiple of {OUTPOINT_KEY_ENCODED_LEN}",
            bytes.len()
        )));
    }
    let mut keys = Vec::with_capacity(bytes.len() / OUTPOINT_KEY_ENCODED_LEN);
    let (chunks, _) = bytes.as_chunks::<OUTPOINT_KEY_ENCODED_LEN>();
    for chunk in chunks {
        keys.push(WalletOutpointKey::decode(chunk)?);
    }
    Ok(keys)
}

fn chunk_slices(
    entries: &[u8],
    entry_count: i16,
) -> Result<&[[u8; WALLET_PACKED_ENTRY_BYTES]], PostgresStoreError> {
    let count = usize::try_from(entry_count).map_err(|_| {
        PostgresStoreError::wallet_corrupt(format!("negative chunk entry_count {entry_count}"))
    })?;
    let expected_len = count
        .checked_mul(WALLET_PACKED_ENTRY_BYTES)
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("chunk entry byte length overflow"))?;
    if entries.len() != expected_len {
        return Err(PostgresStoreError::wallet_corrupt(format!(
            "settled_address_tx_chunk bytes {} != {expected_len}",
            entries.len()
        )));
    }
    let (chunks, _) = entries.as_chunks::<WALLET_PACKED_ENTRY_BYTES>();
    Ok(chunks)
}

pub(crate) fn find_txid_in_chunk(
    entries: &[u8],
    entry_count: i16,
    target_height: u32,
    target_tx_index: u32,
) -> Result<Option<TransactionId>, PostgresStoreError> {
    let chunks = chunk_slices(entries, entry_count)?;
    let found = chunks.binary_search_by_key(&(target_height, target_tx_index), |entry| {
        let height = u32::from_be_bytes([entry[0], entry[1], entry[2], entry[3]]);
        let tx_index = u32::from_be_bytes([entry[4], entry[5], entry[6], entry[7]]);
        (height, tx_index)
    });
    match found {
        Ok(index) => {
            let entry = &chunks[index];
            Ok(Some(TransactionId::from_bytes(slice_to_32(
                &entry[8..40],
                "packed address_transaction txid",
            )?)))
        }
        Err(_) => Ok(None),
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ChunkRangeFilter {
    pub(crate) lock_hash: TransparentLockHash,
    pub(crate) settled_height: BlockHeight,
    pub(crate) min_pos: (u32, u32),
    pub(crate) max_pos: (u32, u32),
    pub(crate) max_take: usize,
}

pub(crate) fn decode_chunk_entries_in_range(
    entries: &[u8],
    entry_count: i16,
    filter: ChunkRangeFilter,
    out: &mut Vec<(WalletAddressTransactionKey, TransactionId)>,
) -> Result<(), PostgresStoreError> {
    let chunks = chunk_slices(entries, entry_count)?;
    let mut prev_pos: Option<(u32, u32)> = None;
    for entry in chunks {
        let height = u32::from_be_bytes([entry[0], entry[1], entry[2], entry[3]]);
        let tx_index = u32::from_be_bytes([entry[4], entry[5], entry[6], entry[7]]);
        let pos = (height, tx_index);
        if let Some(prev) = prev_pos
            && pos <= prev
        {
            return Err(PostgresStoreError::wallet_corrupt(
                "settled_address_tx_chunk entries are not strictly ordered",
            ));
        }
        prev_pos = Some(pos);
        if height > filter.settled_height.value() {
            return Err(PostgresStoreError::wallet_corrupt(format!(
                "settled_address_tx_chunk entry height {height} exceeds settled_tip {}",
                filter.settled_height.value()
            )));
        }
        if pos < filter.min_pos {
            continue;
        }
        if pos > filter.max_pos || out.len() >= filter.max_take {
            break;
        }
        let txid = TransactionId::from_bytes(slice_to_32(
            &entry[8..40],
            "packed address_transaction txid",
        )?);
        out.push((
            WalletAddressTransactionKey::new(filter.lock_hash, BlockHeight::new(height), tx_index),
            txid,
        ));
    }
    Ok(())
}

pub(crate) fn encode_packed_tx_entry(
    height: u32,
    tx_index: u32,
    txid: TransactionId,
    out: &mut Vec<u8>,
) {
    out.extend_from_slice(&height.to_be_bytes());
    out.extend_from_slice(&tx_index.to_be_bytes());
    out.extend_from_slice(&txid.as_bytes());
}

pub(crate) fn decode_lock_hash_key(key: &[u8]) -> Result<TransparentLockHash, PostgresStoreError> {
    if key.len() != 32 {
        return Err(
            zinder_wallet_projection::WalletProjectionContractError::DurableFieldLengthMismatch {
                field: "transparent_address_balance key",
                expected: 32,
                actual: key.len(),
            }
            .into(),
        );
    }
    Ok(TransparentLockHash::from_bytes(slice_to_32(
        key,
        "transparent_address_balance key",
    )?))
}

pub(crate) fn decode_height_key(
    key: &[u8],
    field: &'static str,
) -> Result<BlockHeight, PostgresStoreError> {
    let bytes: [u8; 4] = key.try_into().map_err(|_| {
        zinder_wallet_projection::WalletProjectionContractError::DurableFieldLengthMismatch {
            field,
            expected: 4,
            actual: key.len(),
        }
    })?;
    Ok(BlockHeight::new(u32::from_be_bytes(bytes)))
}

pub(crate) fn decode_address_balance(
    lock_hash: TransparentLockHash,
    net_balance: i64,
) -> Result<Option<WalletAddressBalance>, PostgresStoreError> {
    if net_balance < 0 {
        return Err(PostgresStoreError::wallet_corrupt(format!(
            "negative reconstructed transparent address balance {net_balance}"
        )));
    }
    if net_balance == 0 {
        return Ok(None);
    }
    Ok(Some(WalletAddressBalance {
        lock_hash,
        balance_zat: i64_to_u64(net_balance, "transparent_address_balance")?,
    }))
}

pub(crate) fn decode_control_row(
    row: &Row,
    expected_network: Network,
) -> Result<WalletStoreControlRecord, PostgresStoreError> {
    validate_control_header(row, expected_network)?;
    let network = expected_network;
    let supported_reorg_depth = i64_to_u32(
        row.get::<_, i64>("supported_reorg_depth"),
        "supported_reorg_depth",
    )?;
    let writer_generation =
        i64_to_u64(row.get::<_, i64>("writer_generation"), "writer_generation")?;
    let settled_tip = BlockId::new(
        BlockHeight::new(i64_to_u32(
            row.get::<_, i64>("settled_tip_height"),
            "settled_tip_height",
        )?),
        BlockHash::from_bytes(slice_to_32(
            row.get::<_, &[u8]>("settled_tip_hash"),
            "settled_tip_hash",
        )?),
    );
    let build_state = match row.get::<_, i16>("build_state") {
        BUILD_STATE_BUILDING => {
            WalletProjectionBuildState::Building(WalletProjectionBuildPlan::new(settled_tip))
        }
        BUILD_STATE_READY => {
            WalletProjectionBuildState::Ready(decode_ready_evidence(row, settled_tip)?)
        }
        other => {
            return Err(PostgresStoreError::wallet_corrupt(format!(
                "unsupported wallet_control.build_state {other}"
            )));
        }
    };
    let control = WalletStoreControlRecord {
        network,
        supported_reorg_depth,
        writer_generation,
        build_state,
    };
    let encoded = control.encode()?;
    let round_tripped = WalletStoreControlRecord::decode(&encoded)?;
    if round_tripped != control {
        return Err(PostgresStoreError::wallet_corrupt(
            "wallet_control row failed canonical round-trip validation",
        ));
    }
    Ok(control)
}

fn validate_control_header(row: &Row, expected_network: Network) -> Result<(), PostgresStoreError> {
    let store_identity: &str = row.get("store_identity");
    if store_identity != WALLET_STORE_IDENTITY_STR {
        return Err(PostgresStoreError::admission(format!(
            "unsupported wallet store_identity '{store_identity}'"
        )));
    }
    let schema_version: i32 = row.get("schema_version");
    if schema_version != WALLET_SCHEMA_FORMAT_VERSION {
        return Err(PostgresStoreError::admission(format!(
            "unsupported postgres wallet schema_version {schema_version} != {WALLET_SCHEMA_FORMAT_VERSION}"
        )));
    }
    let value_encoding_version: i32 = row.get("value_encoding_version");
    if value_encoding_version != i32::from(WALLET_VALUE_ENCODING_VERSION) {
        return Err(PostgresStoreError::admission(format!(
            "unsupported wallet value_encoding_version {value_encoding_version}"
        )));
    }
    let network_id = i64_to_u32(i64::from(row.get::<_, i32>("network_id")), "network_id")?;
    let persisted_network = Network::from_id(network_id).ok_or_else(|| {
        PostgresStoreError::admission(format!("unknown wallet network_id {network_id}"))
    })?;
    if persisted_network != expected_network {
        return Err(PostgresStoreError::admission(format!(
            "wallet store network mismatch: persisted {persisted_network:?}, expected {expected_network:?}"
        )));
    }
    let canonical_identity: &str = row.get("canonical_contract_identity");
    if canonical_identity != REQUIRED_CANONICAL_CONTRACT_IDENTITY {
        return Err(PostgresStoreError::admission(format!(
            "wallet canonical_contract_identity mismatch: '{canonical_identity}'"
        )));
    }
    let replay_fmt: i64 = row.get("required_canonical_replay_format_version");
    let facts_ver: i32 = row.get("required_canonical_facts_digest_version");
    let seq_ver: i32 = row.get("required_canonical_sequence_digest_version");
    if replay_fmt != i64::from(REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION)
        || facts_ver != i32::from(REQUIRED_CANONICAL_FACTS_DIGEST_VERSION)
        || seq_ver != i32::from(REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION)
    {
        return Err(PostgresStoreError::admission(
            "wallet canonical contract versions do not match runtime requirements",
        ));
    }
    Ok(())
}

fn decode_ready_evidence(
    row: &Row,
    settled_tip: BlockId,
) -> Result<WalletProjectionReadyEvidence, PostgresStoreError> {
    let source_position = decode_source_position(row)?;
    let source_sequence_digest = decode_ready_sequence_digest(row)?;
    let acc_ver = row.get::<_, i32>("accumulator_version");
    if acc_ver != i32::from(WALLET_ACCUMULATOR_VERSION) {
        return Err(PostgresStoreError::admission(format!(
            "unsupported wallet accumulator_version {acc_ver}"
        )));
    }
    let acc_bytes = require_col::<&[u8]>(row, "projection_accumulator")?;
    if acc_bytes.len() != WALLET_ACCUMULATOR_LEN {
        return Err(PostgresStoreError::wallet_corrupt(format!(
            "projection_accumulator length {} != {WALLET_ACCUMULATOR_LEN}",
            acc_bytes.len()
        )));
    }
    let projection_accumulator = WalletProjectionAccumulator::from_bytes(acc_bytes)?;
    let projection_digest = projection_accumulator.display_digest();
    let row_counts = decode_row_counts(row)?;
    let utxo_summary = decode_utxo_summary(row)?;
    Ok(WalletProjectionReadyEvidence {
        source_position,
        source_sequence_digest,
        settled_tip,
        projection_digest,
        projection_accumulator,
        row_counts,
        utxo_summary,
    })
}

fn decode_source_position(row: &Row) -> Result<WalletProjectionSourcePosition, PostgresStoreError> {
    let epoch_id = ChainEpochId::new(i64_to_u64(
        require_col::<i64>(row, "source_chain_epoch_id")?,
        "source_chain_epoch_id",
    )?);
    let tip = BlockId::new(
        BlockHeight::new(i64_to_u32(
            require_col::<i64>(row, "source_tip_height")?,
            "source_tip_height",
        )?),
        BlockHash::from_bytes(slice_to_32(
            require_col::<&[u8]>(row, "source_tip_hash")?,
            "source_tip_hash",
        )?),
    );
    let event_sequence = i64_to_u64(
        require_col::<i64>(row, "source_event_sequence")?,
        "source_event_sequence",
    )?;
    let cursor_slice = require_col::<&[u8]>(row, "source_event_cursor")?;
    let cursor_bytes: [u8; WALLET_EVENT_CURSOR_LEN] = cursor_slice.try_into().map_err(|_| {
        PostgresStoreError::wallet_corrupt(format!(
            "source_event_cursor length {} != {WALLET_EVENT_CURSOR_LEN}",
            cursor_slice.len()
        ))
    })?;
    let event_cursor = WalletProjectionEventCursor::from_bytes(cursor_bytes)?;
    Ok(WalletProjectionSourcePosition::with_event_cursor(
        epoch_id,
        tip,
        event_sequence,
        event_cursor,
    )?)
}

fn decode_ready_sequence_digest(
    row: &Row,
) -> Result<CanonicalBlockFactsSequenceDigest, PostgresStoreError> {
    let version = require_col::<i32>(row, "source_sequence_digest_version")?;
    if version != i32::from(REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION) {
        return Err(PostgresStoreError::admission(format!(
            "unsupported source_sequence_digest_version {version}"
        )));
    }
    let block_count = i64_to_u64(
        require_col::<i64>(row, "source_sequence_block_count")?,
        "source_sequence_block_count",
    )?;
    let digest = slice_to_32(
        require_col::<&[u8]>(row, "source_sequence_digest")?,
        "source_sequence_digest",
    )?;
    Ok(
        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::V1,
            block_count,
            digest,
        ),
    )
}

fn decode_row_counts(row: &Row) -> Result<WalletProjectionFamilyRowCounts, PostgresStoreError> {
    Ok(WalletProjectionFamilyRowCounts {
        transparent_unspent_output_count: i64_to_u64(
            require_col::<i64>(row, "transparent_unspent_output_count")?,
            "transparent_unspent_output_count",
        )?,
        transparent_unspent_output_by_address_count: i64_to_u64(
            require_col::<i64>(row, "transparent_unspent_output_by_address_count")?,
            "transparent_unspent_output_by_address_count",
        )?,
        transparent_spent_output_count: i64_to_u64(
            require_col::<i64>(row, "transparent_spent_output_count")?,
            "transparent_spent_output_count",
        )?,
        transparent_address_transaction_count: i64_to_u64(
            require_col::<i64>(row, "transparent_address_transaction_count")?,
            "transparent_address_transaction_count",
        )?,
        transparent_address_balance_count: i64_to_u64(
            require_col::<i64>(row, "transparent_address_balance_count")?,
            "transparent_address_balance_count",
        )?,
        reorg_undo_count: i64_to_u64(
            require_col::<i64>(row, "reorg_undo_count")?,
            "reorg_undo_count",
        )?,
        block_hash_by_height_count: i64_to_u64(
            require_col::<i64>(row, "block_hash_by_height_count")?,
            "block_hash_by_height_count",
        )?,
    })
}

fn decode_utxo_summary(row: &Row) -> Result<WalletUtxoSetSummary, PostgresStoreError> {
    let utxo_count = i64_to_u64(require_col::<i64>(row, "utxo_count")?, "utxo_count")?;
    let total_value_zat = i64_to_u64(
        require_col::<i64>(row, "total_value_zat")?,
        "total_value_zat",
    )?;
    let scheme_id = i64_to_u32(
        i64::from(require_col::<i32>(row, "utxo_commitment_scheme_id")?),
        "utxo_commitment_scheme_id",
    )?;
    let scheme = UtxoSetCommitmentScheme::from_id(scheme_id).ok_or_else(|| {
        PostgresStoreError::admission(format!("unsupported utxo_commitment_scheme_id {scheme_id}"))
    })?;
    let commitment_bytes = require_col::<&[u8]>(row, "utxo_commitment")?;
    let commitment = TransparentUtxoSetCommitment::from_parts(scheme, commitment_bytes)
        .ok_or_else(|| {
            PostgresStoreError::wallet_corrupt(format!(
                "utxo_commitment length {} != {UTXO_SET_COMMITMENT_LEN}",
                commitment_bytes.len()
            ))
        })?;
    Ok(WalletUtxoSetSummary {
        utxo_count,
        total_value_zat,
        commitment,
    })
}

fn require_col<'a, T: tokio_postgres::types::FromSql<'a>>(
    row: &'a Row,
    name: &'static str,
) -> Result<T, PostgresStoreError> {
    row.get::<_, Option<T>>(name).ok_or_else(|| {
        PostgresStoreError::wallet_corrupt(format!(
            "READY wallet_control row is missing column '{name}'"
        ))
    })
}

pub(crate) struct ControlReadyParams {
    pub(crate) source_chain_epoch_id: i64,
    pub(crate) source_tip_height: i64,
    pub(crate) source_tip_hash: [u8; 32],
    pub(crate) source_event_sequence: i64,
    pub(crate) source_event_cursor: [u8; WALLET_EVENT_CURSOR_LEN],
    pub(crate) source_sequence_digest_version: i32,
    pub(crate) source_sequence_block_count: i64,
    pub(crate) source_sequence_digest: [u8; 32],
    pub(crate) accumulator_version: i32,
    pub(crate) projection_accumulator: Vec<u8>,
    pub(crate) transparent_unspent_output_count: i64,
    pub(crate) transparent_unspent_output_by_address_count: i64,
    pub(crate) transparent_spent_output_count: i64,
    pub(crate) transparent_address_transaction_count: i64,
    pub(crate) transparent_address_balance_count: i64,
    pub(crate) reorg_undo_count: i64,
    pub(crate) block_hash_by_height_count: i64,
    pub(crate) utxo_count: i64,
    pub(crate) total_value_zat: i64,
    pub(crate) utxo_commitment_scheme_id: i32,
    pub(crate) utxo_commitment: Vec<u8>,
}

impl ControlReadyParams {
    pub(crate) fn from_evidence(
        evidence: &WalletProjectionReadyEvidence,
    ) -> Result<Self, PostgresStoreError> {
        let scheme_id = i32::try_from(evidence.utxo_summary.commitment.scheme().id())
            .map_err(|_| PostgresStoreError::config("utxo_commitment_scheme_id overflow"))?;
        Ok(Self {
            source_chain_epoch_id: u64_to_i64(
                evidence.source_position.chain_epoch_id.value(),
                "source_chain_epoch_id",
            )?,
            source_tip_height: u32_to_i64(evidence.source_position.tip.height.value()),
            source_tip_hash: evidence.source_position.tip.hash.as_bytes(),
            source_event_sequence: u64_to_i64(
                evidence.source_position.event_sequence,
                "source_event_sequence",
            )?,
            source_event_cursor: evidence.source_position.event_cursor.as_bytes(),
            source_sequence_digest_version: i32::from(
                evidence.source_sequence_digest.version().value(),
            ),
            source_sequence_block_count: u64_to_i64(
                evidence.source_sequence_digest.block_count(),
                "source_sequence_block_count",
            )?,
            source_sequence_digest: evidence.source_sequence_digest.as_bytes(),
            accumulator_version: i32::from(WALLET_ACCUMULATOR_VERSION),
            projection_accumulator: evidence.projection_accumulator.as_bytes().to_vec(),
            transparent_unspent_output_count: u64_to_i64(
                evidence.row_counts.transparent_unspent_output_count,
                "transparent_unspent_output_count",
            )?,
            transparent_unspent_output_by_address_count: u64_to_i64(
                evidence
                    .row_counts
                    .transparent_unspent_output_by_address_count,
                "transparent_unspent_output_by_address_count",
            )?,
            transparent_spent_output_count: u64_to_i64(
                evidence.row_counts.transparent_spent_output_count,
                "transparent_spent_output_count",
            )?,
            transparent_address_transaction_count: u64_to_i64(
                evidence.row_counts.transparent_address_transaction_count,
                "transparent_address_transaction_count",
            )?,
            transparent_address_balance_count: u64_to_i64(
                evidence.row_counts.transparent_address_balance_count,
                "transparent_address_balance_count",
            )?,
            reorg_undo_count: u64_to_i64(evidence.row_counts.reorg_undo_count, "reorg_undo_count")?,
            block_hash_by_height_count: u64_to_i64(
                evidence.row_counts.block_hash_by_height_count,
                "block_hash_by_height_count",
            )?,
            utxo_count: u64_to_i64(evidence.utxo_summary.utxo_count, "utxo_count")?,
            total_value_zat: u64_to_i64(evidence.utxo_summary.total_value_zat, "total_value_zat")?,
            utxo_commitment_scheme_id: scheme_id,
            utxo_commitment: evidence.utxo_summary.commitment.accumulator().to_vec(),
        })
    }
}

fn encode_varint_u64(mut number: u64, bytes: &mut Vec<u8>) {
    loop {
        let low = u8::try_from(number & 0x7f).unwrap_or(0);
        number >>= 7;
        if number == 0 {
            bytes.push(low);
            return;
        }
        bytes.push(low | 0x80);
    }
}

fn skip_varint(
    encoded: &[u8],
    offset: &mut usize,
    label: &'static str,
) -> Result<(), PostgresStoreError> {
    let mut shift = 0_u32;
    loop {
        let Some(&byte) = encoded.get(*offset) else {
            return Err(PostgresStoreError::wallet_corrupt(format!(
                "truncated varint for '{label}'"
            )));
        };
        *offset += 1;
        if (byte & 0x80) == 0 {
            return Ok(());
        }
        shift = shift
            .checked_add(7)
            .filter(|&bits| bits <= 63)
            .ok_or_else(|| {
                PostgresStoreError::wallet_corrupt(format!("varint overflow for '{label}'"))
            })?;
    }
}
