//! Wallet table encoding and SQL for the `PostgreSQL` benchmark arm.
//!
//! Settled address history is packed into `wallet_address_tx_chunk` rows of
//! [`WALLET_ADDRESS_TX_CHUNK_ENTRIES`] entries; blocks above the settled tip
//! keep one `wallet_live_address_tx` row per entry until a seal compacts them.
//! `wallet_unspent_output` holds only unspent outputs, `wallet_tx_spends`
//! packs every spend per creating transaction, and `wallet_live_spent_output`
//! keeps the outputs that spends above the settled tip displaced, so a reorg
//! above the settled tip restores them.

use std::collections::{BTreeMap, BTreeSet};

use tokio_postgres::Transaction;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;
use zinder_core::wire::{
    decode_internal_transaction_id, decode_transparent_lock_hash, encode_internal_transaction_id,
    encode_transparent_lock_hash,
};
use zinder_core::{BlockHeight, TransparentOutPoint};

use crate::error::BenchError;

use super::database::{candidate_error, i32_to_u32, postgres_error, slice_to_32_bytes, u32_to_i32};
use super::loader::byte_slices;
use super::schema::{WALLET_ADDRESS_TX_CHUNK_ENTRIES, WALLET_PACKED_ENTRY_BYTES};
use super::wallet_projection::{
    LiveUtxoEntry, WalletAddressTxRow, WalletBlockDelta, WalletOutpointSpend, WalletRollback,
    WalletUtxoRow,
};

/// One packed address-history entry.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct AddressHistoryEntry {
    /// Height of the block holding the transaction.
    pub height: u32,
    /// Position of the transaction in its block.
    pub tx_index: u32,
    /// Transaction identifier in internal byte order.
    pub txid: [u8; 32],
}

/// One packed spend of an output of a creating transaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OutputSpendEntry {
    /// Spent output's index in its creating transaction.
    pub output_index: u32,
    /// Height of the block holding the spending transaction.
    pub spending_height: u32,
    /// Spending transaction identifier in internal byte order.
    pub spending_txid: [u8; 32],
}

/// One `wallet_address_tx_chunk` row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AddressTxChunk {
    /// Address lock hash in wire byte order.
    pub address_key: [u8; 32],
    /// Entries in `(height, tx_index)` order, at most [`WALLET_ADDRESS_TX_CHUNK_ENTRIES`].
    pub entries: Vec<AddressHistoryEntry>,
}

impl AddressTxChunk {
    fn first(&self) -> Result<AddressHistoryEntry, BenchError> {
        self.entries
            .first()
            .copied()
            .ok_or_else(|| candidate_error("address-history chunk has no entries"))
    }

    fn last_height(&self) -> Result<u32, BenchError> {
        self.entries
            .last()
            .map(|entry| entry.height)
            .ok_or_else(|| candidate_error("address-history chunk has no entries"))
    }

    fn entry_count(&self) -> Result<i16, BenchError> {
        i16::try_from(self.entries.len())
            .map_err(|_| candidate_error("address-history chunk entry count exceeds SMALLINT"))
    }

    fn packed_entries(&self) -> Vec<u8> {
        let mut packed = Vec::with_capacity(self.entries.len() * WALLET_PACKED_ENTRY_BYTES);
        for entry in &self.entries {
            pack_entry(&mut packed, entry.height, entry.tx_index, &entry.txid);
        }
        packed
    }
}

/// Chunk writes a seal makes for one address: its last chunk rewritten, when
/// it had room, and new chunks after it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AddressChunkPlan {
    /// The address's previous last chunk with entries appended, keyed as before.
    pub updated: Option<AddressTxChunk>,
    /// New chunks, each full except possibly the last.
    pub inserted: Vec<AddressTxChunk>,
}

fn pack_entry(packed: &mut Vec<u8>, first: u32, second: u32, txid: &[u8; 32]) {
    packed.extend_from_slice(&first.to_be_bytes());
    packed.extend_from_slice(&second.to_be_bytes());
    packed.extend_from_slice(txid);
}

fn unpack_entries(packed: &[u8]) -> Result<Vec<(u32, u32, [u8; 32])>, BenchError> {
    if !packed.len().is_multiple_of(WALLET_PACKED_ENTRY_BYTES) {
        return Err(candidate_error(format!(
            "packed wallet entries hold {} bytes, not a multiple of {WALLET_PACKED_ENTRY_BYTES}",
            packed.len()
        )));
    }
    packed
        .as_chunks::<WALLET_PACKED_ENTRY_BYTES>()
        .0
        .iter()
        .map(|entry| {
            let first = u32::from_be_bytes(
                entry[0..4]
                    .try_into()
                    .map_err(|_| candidate_error("packed entry prefix"))?,
            );
            let second = u32::from_be_bytes(
                entry[4..8]
                    .try_into()
                    .map_err(|_| candidate_error("packed entry prefix"))?,
            );
            Ok((
                first,
                second,
                slice_to_32_bytes(&entry[8..], "packed entry txid")?,
            ))
        })
        .collect()
}

/// Decodes the packed entries of one `wallet_address_tx_chunk.entries` value.
pub fn decode_address_history(packed: &[u8]) -> Result<Vec<AddressHistoryEntry>, BenchError> {
    Ok(unpack_entries(packed)?
        .into_iter()
        .map(|(height, tx_index, txid)| AddressHistoryEntry {
            height,
            tx_index,
            txid,
        })
        .collect())
}

/// Decodes the packed entries of one `wallet_tx_spends.spends` value.
pub fn decode_output_spends(packed: &[u8]) -> Result<Vec<OutputSpendEntry>, BenchError> {
    Ok(unpack_entries(packed)?
        .into_iter()
        .map(
            |(output_index, spending_height, spending_txid)| OutputSpendEntry {
                output_index,
                spending_height,
                spending_txid,
            },
        )
        .collect())
}

/// Packs spends in `(spending_height, output_index)` order, the order
/// `wallet_tx_spends.spends` keeps.
#[must_use]
pub fn encode_output_spends(spends: &[OutputSpendEntry]) -> Vec<u8> {
    let mut ordered = spends.to_vec();
    ordered.sort_by_key(|spend| (spend.spending_height, spend.output_index));
    let mut packed = Vec::with_capacity(ordered.len() * WALLET_PACKED_ENTRY_BYTES);
    for spend in &ordered {
        pack_entry(
            &mut packed,
            spend.output_index,
            spend.spending_height,
            &spend.spending_txid,
        );
    }
    packed
}

/// Plans how `appended` entries extend an address's chunks.
///
/// The entries must all follow the address's existing history. Every chunk
/// but the last ends up with exactly [`WALLET_ADDRESS_TX_CHUNK_ENTRIES`]
/// entries, the layout a bulk build writes.
pub fn plan_address_chunk_appends(
    address_key: [u8; 32],
    last_chunk: Option<AddressTxChunk>,
    appended: &[AddressHistoryEntry],
) -> Result<AddressChunkPlan, BenchError> {
    let mut previous = last_chunk
        .as_ref()
        .and_then(|chunk| chunk.entries.last().copied());
    for entry in appended {
        if previous.is_some_and(|prior| prior >= *entry) {
            return Err(candidate_error(format!(
                "address-history entry {}:{} does not follow the address's earlier history",
                entry.height, entry.tx_index
            )));
        }
        previous = Some(*entry);
    }
    let mut plan = AddressChunkPlan::default();
    let mut remaining = appended;
    if let Some(mut chunk) =
        last_chunk.filter(|chunk| chunk.entries.len() < WALLET_ADDRESS_TX_CHUNK_ENTRIES)
    {
        let room = WALLET_ADDRESS_TX_CHUNK_ENTRIES - chunk.entries.len();
        let (filled, rest) = remaining.split_at(room.min(remaining.len()));
        if !filled.is_empty() {
            chunk.entries.extend_from_slice(filled);
            plan.updated = Some(chunk);
        }
        remaining = rest;
    }
    for entries in remaining.chunks(WALLET_ADDRESS_TX_CHUNK_ENTRIES) {
        plan.inserted.push(AddressTxChunk {
            address_key,
            entries: entries.to_vec(),
        });
    }
    Ok(plan)
}

/// Copies spent outputs into the bulk `wallet_spend_staging` table.
pub async fn copy_spend_staging(
    txn: &Transaction<'_>,
    schema: &str,
    spent_outputs: &[WalletUtxoRow],
) -> Result<(), BenchError> {
    if spent_outputs.is_empty() {
        return Ok(());
    }
    let sink = txn
        .copy_in(&format!(
            "COPY {schema}.wallet_spend_staging (creating_txid, output_index, spending_height, spending_txid, address_key, creating_height, value_zat) FROM STDIN BINARY"
        ))
        .await
        .map_err(|err| postgres_error("starting wallet_spend_staging COPY", &err))?;
    let writer = BinaryCopyInWriter::new(
        sink,
        &[
            Type::BYTEA,
            Type::INT4,
            Type::INT4,
            Type::BYTEA,
            Type::BYTEA,
            Type::INT4,
            Type::INT8,
        ],
    );
    futures_util::pin_mut!(writer);
    for output in spent_outputs {
        let (Some(spending_txid), Some(spending_height)) =
            (output.spent_by_txid, output.spent_at_height)
        else {
            return Err(candidate_error("staged spend has no spending transaction"));
        };
        writer
            .as_mut()
            .write(&[
                &encode_internal_transaction_id(output.txid).as_slice(),
                &u32_to_i32(output.output_index, "output_index")?,
                &u32_to_i32(spending_height.value(), "spending_height")?,
                &encode_internal_transaction_id(spending_txid).as_slice(),
                &encode_transparent_lock_hash(output.script_hash).as_slice(),
                &u32_to_i32(output.block_height.value(), "creating_height")?,
                &output.zatoshis,
            ])
            .await
            .map_err(|err| postgres_error("writing wallet_spend_staging COPY row", &err))?;
    }
    writer
        .finish()
        .await
        .map_err(|err| postgres_error("finishing wallet_spend_staging COPY", &err))?;
    Ok(())
}

/// Copies address-history entries into the bulk `wallet_address_tx_staging` table.
pub async fn copy_address_tx_staging(
    txn: &Transaction<'_>,
    schema: &str,
    address_txs: &[WalletAddressTxRow],
) -> Result<(), BenchError> {
    if address_txs.is_empty() {
        return Ok(());
    }
    let sink = txn
        .copy_in(&format!(
            "COPY {schema}.wallet_address_tx_staging (address_key, height, tx_index, txid) FROM STDIN BINARY"
        ))
        .await
        .map_err(|err| postgres_error("starting wallet_address_tx_staging COPY", &err))?;
    let writer = BinaryCopyInWriter::new(sink, &[Type::BYTEA, Type::INT4, Type::INT4, Type::BYTEA]);
    futures_util::pin_mut!(writer);
    for row in address_txs {
        writer
            .as_mut()
            .write(&[
                &encode_transparent_lock_hash(row.script_hash).as_slice(),
                &u32_to_i32(row.block_height.value(), "height")?,
                &u32_to_i32(row.tx_index, "tx_index")?,
                &encode_internal_transaction_id(row.txid).as_slice(),
            ])
            .await
            .map_err(|err| postgres_error("writing wallet_address_tx_staging COPY row", &err))?;
    }
    writer
        .finish()
        .await
        .map_err(|err| postgres_error("finishing wallet_address_tx_staging COPY", &err))?;
    Ok(())
}

/// Copies the unspent outputs, in primary-key order, into `wallet_unspent_output`.
pub async fn copy_unspent_outputs(
    txn: &Transaction<'_>,
    schema: &str,
    outputs: &[(&TransparentOutPoint, &LiveUtxoEntry)],
) -> Result<(), BenchError> {
    if outputs.is_empty() {
        return Ok(());
    }
    let sink = txn
        .copy_in(&format!(
            "COPY {schema}.wallet_unspent_output (address_key, creating_txid, output_index, creating_height, value_zat) FROM STDIN BINARY"
        ))
        .await
        .map_err(|err| postgres_error("starting wallet_unspent_output COPY", &err))?;
    let writer = BinaryCopyInWriter::new(
        sink,
        &[Type::BYTEA, Type::BYTEA, Type::INT4, Type::INT4, Type::INT8],
    );
    futures_util::pin_mut!(writer);
    for (outpoint, entry) in outputs {
        writer
            .as_mut()
            .write(&[
                &encode_transparent_lock_hash(entry.script_hash).as_slice(),
                &encode_internal_transaction_id(outpoint.transaction_id).as_slice(),
                &u32_to_i32(outpoint.output_index, "output_index")?,
                &u32_to_i32(entry.block_height.value(), "creating_height")?,
                &entry.zatoshis,
            ])
            .await
            .map_err(|err| postgres_error("writing wallet_unspent_output COPY row", &err))?;
    }
    writer
        .finish()
        .await
        .map_err(|err| postgres_error("finishing wallet_unspent_output COPY", &err))?;
    Ok(())
}

/// Column arrays of unspent outputs for one batched statement.
struct UnspentColumns {
    address_keys: Vec<[u8; 32]>,
    txids: Vec<[u8; 32]>,
    output_indexes: Vec<i32>,
    heights: Vec<i32>,
    values: Vec<i64>,
}

impl UnspentColumns {
    fn from_outputs(
        outputs: impl Iterator<Item = (TransparentOutPoint, LiveUtxoEntry)>,
    ) -> Result<Self, BenchError> {
        let mut columns = Self {
            address_keys: Vec::new(),
            txids: Vec::new(),
            output_indexes: Vec::new(),
            heights: Vec::new(),
            values: Vec::new(),
        };
        for (outpoint, entry) in outputs {
            columns
                .address_keys
                .push(encode_transparent_lock_hash(entry.script_hash));
            columns
                .txids
                .push(encode_internal_transaction_id(outpoint.transaction_id));
            columns
                .output_indexes
                .push(u32_to_i32(outpoint.output_index, "output_index")?);
            columns
                .heights
                .push(u32_to_i32(entry.block_height.value(), "creating_height")?);
            columns.values.push(entry.zatoshis);
        }
        Ok(columns)
    }

    fn len(&self) -> usize {
        self.txids.len()
    }

    fn is_empty(&self) -> bool {
        self.txids.is_empty()
    }
}

async fn insert_unspent_columns(
    txn: &Transaction<'_>,
    schema: &str,
    columns: &UnspentColumns,
) -> Result<(), BenchError> {
    if columns.is_empty() {
        return Ok(());
    }
    txn.execute(
        &format!(
            "INSERT INTO {schema}.wallet_unspent_output (address_key, creating_txid, output_index, creating_height, value_zat)
             SELECT * FROM UNNEST($1::BYTEA[], $2::BYTEA[], $3::INTEGER[], $4::INTEGER[], $5::BIGINT[])"
        ),
        &[
            &byte_slices(&columns.address_keys),
            &byte_slices(&columns.txids),
            &columns.output_indexes,
            &columns.heights,
            &columns.values,
        ],
    )
    .await
    .map_err(|err| postgres_error("inserting wallet_unspent_output rows", &err))?;
    Ok(())
}

async fn delete_unspent_columns(
    txn: &Transaction<'_>,
    schema: &str,
    columns: &UnspentColumns,
) -> Result<(), BenchError> {
    if columns.is_empty() {
        return Ok(());
    }
    let deleted = txn
        .execute(
            &format!(
                "DELETE FROM {schema}.wallet_unspent_output AS u
                 USING UNNEST($1::BYTEA[], $2::BYTEA[], $3::INTEGER[]) AS s(address_key, creating_txid, output_index)
                 WHERE u.address_key = s.address_key
                   AND u.creating_txid = s.creating_txid
                   AND u.output_index = s.output_index"
            ),
            &[
                &byte_slices(&columns.address_keys),
                &byte_slices(&columns.txids),
                &columns.output_indexes,
            ],
        )
        .await
        .map_err(|err| postgres_error("deleting wallet_unspent_output rows", &err))?;
    if usize::try_from(deleted).ok() != Some(columns.len()) {
        return Err(candidate_error(format!(
            "removing {} unspent outputs deleted {deleted} wallet_unspent_output rows",
            columns.len()
        )));
    }
    Ok(())
}

/// Writes one tip block's wallet delta: its new outputs, the outputs it
/// spends with their live-tail undo and packed spends, and its address history.
pub async fn persist_tip_wallet_delta(
    txn: &Transaction<'_>,
    schema: &str,
    delta: &WalletBlockDelta,
) -> Result<(), BenchError> {
    // Outputs are inserted before spends delete them, so an output created
    // and spent in the same block passes through the unspent set.
    let created = UnspentColumns::from_outputs(delta.created_utxos.iter().map(|utxo| {
        (
            TransparentOutPoint::new(utxo.txid, utxo.output_index),
            LiveUtxoEntry {
                script_hash: utxo.script_hash,
                block_height: utxo.block_height,
                zatoshis: utxo.zatoshis,
            },
        )
    }))?;
    insert_unspent_columns(txn, schema, &created).await?;
    if !delta.spent_utxos.is_empty() {
        let spent = UnspentColumns::from_outputs(
            delta
                .spent_utxos
                .iter()
                .map(|spend| (spend.outpoint, spend.spent_output)),
        )?;
        delete_unspent_columns(txn, schema, &spent).await?;
        insert_spend_undo(txn, schema, &spent, &delta.spent_utxos).await?;
        append_output_spends(txn, schema, &delta.spent_utxos).await?;
    }
    insert_live_address_history(txn, schema, &delta.address_tx_rows).await
}

async fn insert_spend_undo(
    txn: &Transaction<'_>,
    schema: &str,
    spent: &UnspentColumns,
    spends: &[WalletOutpointSpend],
) -> Result<(), BenchError> {
    let spending_heights = spends
        .iter()
        .map(|spend| u32_to_i32(spend.spent_at_height.value(), "spending_height"))
        .collect::<Result<Vec<_>, _>>()?;
    txn.execute(
        &format!(
            "INSERT INTO {schema}.wallet_live_spent_output (spending_height, creating_txid, output_index, address_key, creating_height, value_zat)
             SELECT * FROM UNNEST($1::INTEGER[], $2::BYTEA[], $3::INTEGER[], $4::BYTEA[], $5::INTEGER[], $6::BIGINT[])"
        ),
        &[
            &spending_heights,
            &byte_slices(&spent.txids),
            &spent.output_indexes,
            &byte_slices(&spent.address_keys),
            &spent.heights,
            &spent.values,
        ],
    )
    .await
    .map_err(|err| postgres_error("inserting wallet_live_spent_output undo rows", &err))?;
    Ok(())
}

async fn append_output_spends(
    txn: &Transaction<'_>,
    schema: &str,
    spends: &[WalletOutpointSpend],
) -> Result<(), BenchError> {
    let mut by_creator = BTreeMap::<[u8; 32], Vec<OutputSpendEntry>>::new();
    for spend in spends {
        by_creator
            .entry(encode_internal_transaction_id(
                spend.outpoint.transaction_id,
            ))
            .or_default()
            .push(OutputSpendEntry {
                output_index: spend.outpoint.output_index,
                spending_height: spend.spent_at_height.value(),
                spending_txid: encode_internal_transaction_id(spend.spent_by_txid),
            });
    }
    let creators: Vec<[u8; 32]> = by_creator.keys().copied().collect();
    let packed: Vec<Vec<u8>> = by_creator
        .values()
        .map(|entries| encode_output_spends(entries))
        .collect();
    let packed_slices: Vec<&[u8]> = packed.iter().map(Vec::as_slice).collect();
    txn.execute(
        &format!(
            "INSERT INTO {schema}.wallet_tx_spends AS t (creating_txid, spends)
             SELECT * FROM UNNEST($1::BYTEA[], $2::BYTEA[])
             ON CONFLICT (creating_txid) DO UPDATE SET spends = t.spends || EXCLUDED.spends"
        ),
        &[&byte_slices(&creators), &packed_slices],
    )
    .await
    .map_err(|err| postgres_error("appending wallet_tx_spends entries", &err))?;
    Ok(())
}

async fn insert_live_address_history(
    txn: &Transaction<'_>,
    schema: &str,
    rows: &[WalletAddressTxRow],
) -> Result<(), BenchError> {
    if rows.is_empty() {
        return Ok(());
    }
    let heights = rows
        .iter()
        .map(|row| u32_to_i32(row.block_height.value(), "height"))
        .collect::<Result<Vec<_>, _>>()?;
    let tx_indexes = rows
        .iter()
        .map(|row| u32_to_i32(row.tx_index, "tx_index"))
        .collect::<Result<Vec<_>, _>>()?;
    let address_keys: Vec<[u8; 32]> = rows
        .iter()
        .map(|row| encode_transparent_lock_hash(row.script_hash))
        .collect();
    let txids: Vec<[u8; 32]> = rows
        .iter()
        .map(|row| encode_internal_transaction_id(row.txid))
        .collect();
    txn.execute(
        &format!(
            "INSERT INTO {schema}.wallet_live_address_tx (height, tx_index, address_key, txid)
             SELECT * FROM UNNEST($1::INTEGER[], $2::INTEGER[], $3::BYTEA[], $4::BYTEA[])"
        ),
        &[
            &heights,
            &tx_indexes,
            &byte_slices(&address_keys),
            &byte_slices(&txids),
        ],
    )
    .await
    .map_err(|err| postgres_error("inserting wallet_live_address_tx rows", &err))?;
    Ok(())
}

/// Moves the wallet's live-tail rows of the sealed heights
/// `[first_sealed, settled]` into settled state: their address history into
/// chunks and their spend undo out of the live tail.
///
/// Returns how many address-history entries moved into chunks.
pub async fn seal_wallet_live_tail(
    txn: &Transaction<'_>,
    schema: &str,
    first_sealed: BlockHeight,
    settled: BlockHeight,
) -> Result<u64, BenchError> {
    let first_pg = u32_to_i32(first_sealed.value(), "first sealed height")?;
    let settled_pg = u32_to_i32(settled.value(), "settled height")?;
    let by_address = read_sealed_live_history(txn, schema, (first_pg, settled_pg)).await?;
    let entry_total: usize = by_address.values().map(Vec::len).sum();
    if !by_address.is_empty() {
        let last_chunks = read_last_open_chunks(txn, schema, by_address.keys()).await?;
        let mut updated = Vec::new();
        let mut inserted = Vec::new();
        for (address_key, entries) in &by_address {
            let plan = plan_address_chunk_appends(
                *address_key,
                last_chunks.get(address_key).cloned().flatten(),
                entries,
            )?;
            updated.extend(plan.updated);
            inserted.extend(plan.inserted);
        }
        update_chunks(txn, schema, &updated).await?;
        insert_chunks(txn, schema, &inserted).await?;
    }
    let deleted = txn
        .execute(
            &format!("DELETE FROM {schema}.wallet_live_address_tx WHERE height BETWEEN $1 AND $2"),
            &[&first_pg, &settled_pg],
        )
        .await
        .map_err(|err| postgres_error("evicting sealed wallet_live_address_tx rows", &err))?;
    if usize::try_from(deleted).ok() != Some(entry_total) {
        return Err(candidate_error(format!(
            "sealing wallet history moved {entry_total} entries but evicted {deleted} live rows"
        )));
    }
    txn.execute(
        &format!(
            "DELETE FROM {schema}.wallet_live_spent_output WHERE spending_height BETWEEN $1 AND $2"
        ),
        &[&first_pg, &settled_pg],
    )
    .await
    .map_err(|err| postgres_error("pruning sealed wallet_live_spent_output undo", &err))?;
    u64::try_from(entry_total).map_err(|_| candidate_error("sealed entry count"))
}

async fn read_sealed_live_history(
    txn: &Transaction<'_>,
    schema: &str,
    (first_pg, settled_pg): (i32, i32),
) -> Result<BTreeMap<[u8; 32], Vec<AddressHistoryEntry>>, BenchError> {
    let rows = txn
        .query(
            &format!(
                "SELECT address_key, height, tx_index, txid FROM {schema}.wallet_live_address_tx
                 WHERE height BETWEEN $1 AND $2
                 ORDER BY address_key, height, tx_index"
            ),
            &[&first_pg, &settled_pg],
        )
        .await
        .map_err(|err| postgres_error("reading sealed wallet_live_address_tx rows", &err))?;
    let mut by_address = BTreeMap::<[u8; 32], Vec<AddressHistoryEntry>>::new();
    for row in rows {
        by_address
            .entry(slice_to_32_bytes(row.get(0), "live address_key")?)
            .or_default()
            .push(AddressHistoryEntry {
                height: i32_to_u32(row.get(1), "live height")?,
                tx_index: i32_to_u32(row.get(2), "live tx_index")?,
                txid: slice_to_32_bytes(row.get(3), "live txid")?,
            });
    }
    Ok(by_address)
}

/// Each address's last chunk: `Some(chunk)` when it has room, `None` when it
/// is full; addresses without chunks are absent.
async fn read_last_open_chunks(
    txn: &Transaction<'_>,
    schema: &str,
    addresses: impl Iterator<Item = &[u8; 32]>,
) -> Result<BTreeMap<[u8; 32], Option<AddressTxChunk>>, BenchError> {
    let address_keys: Vec<[u8; 32]> = addresses.copied().collect();
    // A full last chunk's entries are never read, so they are never detoasted.
    let rows = txn
        .query(
            &format!(
                "SELECT a.address_key, c.entry_count,
                        CASE WHEN c.entry_count < {WALLET_ADDRESS_TX_CHUNK_ENTRIES} THEN c.entries END
                 FROM UNNEST($1::BYTEA[]) AS a(address_key)
                 CROSS JOIN LATERAL (
                     SELECT entry_count, entries FROM {schema}.wallet_address_tx_chunk AS chunk
                     WHERE chunk.address_key = a.address_key
                     ORDER BY first_height DESC, first_tx_index DESC
                     LIMIT 1
                 ) AS c"
            ),
            &[&byte_slices(&address_keys)],
        )
        .await
        .map_err(|err| postgres_error("reading last wallet_address_tx_chunk rows", &err))?;
    let mut chunks = BTreeMap::new();
    for row in rows {
        let address_key = slice_to_32_bytes(row.get(0), "chunk address_key")?;
        let open_chunk = row
            .get::<_, Option<&[u8]>>(2)
            .map(|packed| {
                decode_address_history(packed).map(|entries| AddressTxChunk {
                    address_key,
                    entries,
                })
            })
            .transpose()?;
        chunks.insert(address_key, open_chunk);
    }
    Ok(chunks)
}

/// Column arrays of address-history chunks for one batched statement.
struct ChunkColumns {
    address_keys: Vec<[u8; 32]>,
    first_heights: Vec<i32>,
    first_tx_indexes: Vec<i32>,
    last_heights: Vec<i32>,
    entry_counts: Vec<i16>,
    packed: Vec<Vec<u8>>,
}

impl ChunkColumns {
    fn from_chunks(chunks: &[AddressTxChunk]) -> Result<Self, BenchError> {
        let mut columns = Self {
            address_keys: Vec::with_capacity(chunks.len()),
            first_heights: Vec::with_capacity(chunks.len()),
            first_tx_indexes: Vec::with_capacity(chunks.len()),
            last_heights: Vec::with_capacity(chunks.len()),
            entry_counts: Vec::with_capacity(chunks.len()),
            packed: Vec::with_capacity(chunks.len()),
        };
        for chunk in chunks {
            let first = chunk.first()?;
            columns.address_keys.push(chunk.address_key);
            columns
                .first_heights
                .push(u32_to_i32(first.height, "first_height")?);
            columns
                .first_tx_indexes
                .push(u32_to_i32(first.tx_index, "first_tx_index")?);
            columns
                .last_heights
                .push(u32_to_i32(chunk.last_height()?, "last_height")?);
            columns.entry_counts.push(chunk.entry_count()?);
            columns.packed.push(chunk.packed_entries());
        }
        Ok(columns)
    }

    fn packed_slices(&self) -> Vec<&[u8]> {
        self.packed.iter().map(Vec::as_slice).collect()
    }
}

async fn update_chunks(
    txn: &Transaction<'_>,
    schema: &str,
    chunks: &[AddressTxChunk],
) -> Result<(), BenchError> {
    if chunks.is_empty() {
        return Ok(());
    }
    let columns = ChunkColumns::from_chunks(chunks)?;
    let updated = txn
        .execute(
            &format!(
                "UPDATE {schema}.wallet_address_tx_chunk AS c
                 SET last_height = u.last_height, entry_count = u.entry_count, entries = u.entries
                 FROM UNNEST($1::BYTEA[], $2::INTEGER[], $3::INTEGER[], $4::INTEGER[], $5::SMALLINT[], $6::BYTEA[])
                     AS u(address_key, first_height, first_tx_index, last_height, entry_count, entries)
                 WHERE c.address_key = u.address_key
                   AND c.first_height = u.first_height
                   AND c.first_tx_index = u.first_tx_index"
            ),
            &[
                &byte_slices(&columns.address_keys),
                &columns.first_heights,
                &columns.first_tx_indexes,
                &columns.last_heights,
                &columns.entry_counts,
                &columns.packed_slices(),
            ],
        )
        .await
        .map_err(|err| postgres_error("extending wallet_address_tx_chunk rows", &err))?;
    if usize::try_from(updated).ok() != Some(chunks.len()) {
        return Err(candidate_error(format!(
            "extending {} address-history chunks updated {updated} rows",
            chunks.len()
        )));
    }
    Ok(())
}

async fn insert_chunks(
    txn: &Transaction<'_>,
    schema: &str,
    chunks: &[AddressTxChunk],
) -> Result<(), BenchError> {
    if chunks.is_empty() {
        return Ok(());
    }
    let columns = ChunkColumns::from_chunks(chunks)?;
    txn.execute(
        &format!(
            "INSERT INTO {schema}.wallet_address_tx_chunk (address_key, first_height, first_tx_index, last_height, entry_count, entries)
             SELECT * FROM UNNEST($1::BYTEA[], $2::INTEGER[], $3::INTEGER[], $4::INTEGER[], $5::SMALLINT[], $6::BYTEA[])"
        ),
        &[
            &byte_slices(&columns.address_keys),
            &columns.first_heights,
            &columns.first_tx_indexes,
            &columns.last_heights,
            &columns.entry_counts,
            &columns.packed_slices(),
        ],
    )
    .await
    .map_err(|err| postgres_error("inserting wallet_address_tx_chunk rows", &err))?;
    Ok(())
}

/// One live-tail undo row a rollback removed.
struct DisplacedOutput {
    outpoint: TransparentOutPoint,
    entry: LiveUtxoEntry,
}

/// Rolls the wallet back to `fork_height`, at or above the settled tip.
///
/// It deletes the unspent outputs created above the fork, restores the
/// outputs spends above the fork displaced, strips those spends from
/// `wallet_tx_spends`, and deletes the history above the fork.
///
/// `unspent_created_above` lists the unspent outputs created above the fork,
/// from the writer's live projection.
pub async fn rollback_wallet_live_tail(
    txn: &Transaction<'_>,
    schema: &str,
    fork_height: BlockHeight,
    unspent_created_above: &[(TransparentOutPoint, LiveUtxoEntry)],
) -> Result<WalletRollback, BenchError> {
    let fork_pg = u32_to_i32(fork_height.value(), "fork height")?;
    let created = UnspentColumns::from_outputs(
        unspent_created_above
            .iter()
            .map(|(outpoint, entry)| (*outpoint, *entry)),
    )?;
    delete_unspent_columns(txn, schema, &created).await?;
    let displaced = take_spend_undo_above(txn, schema, fork_pg).await?;
    let restored: Vec<(TransparentOutPoint, LiveUtxoEntry)> = displaced
        .iter()
        .filter(|output| output.entry.block_height <= fork_height)
        .map(|output| (output.outpoint, output.entry))
        .collect();
    let restored_columns = UnspentColumns::from_outputs(restored.iter().copied())?;
    insert_unspent_columns(txn, schema, &restored_columns).await?;
    strip_output_spends_above(txn, schema, fork_height, &displaced).await?;
    let removed_history = txn
        .execute(
            &format!("DELETE FROM {schema}.wallet_live_address_tx WHERE height > $1"),
            &[&fork_pg],
        )
        .await
        .map_err(|err| postgres_error("rolling back wallet_live_address_tx rows", &err))?;
    let created_and_spent = displaced
        .iter()
        .filter(|output| output.entry.block_height > fork_height)
        .count();
    Ok(WalletRollback {
        removed_created_outputs: u64::try_from(created.len() + created_and_spent)
            .map_err(|_| candidate_error("removed output count"))?,
        restored_outputs: restored,
        removed_address_tx_rows: removed_history,
    })
}

async fn take_spend_undo_above(
    txn: &Transaction<'_>,
    schema: &str,
    fork_pg: i32,
) -> Result<Vec<DisplacedOutput>, BenchError> {
    let rows = txn
        .query(
            &format!(
                "DELETE FROM {schema}.wallet_live_spent_output WHERE spending_height > $1
                 RETURNING address_key, creating_txid, output_index, creating_height, value_zat"
            ),
            &[&fork_pg],
        )
        .await
        .map_err(|err| postgres_error("rolling back wallet_live_spent_output undo", &err))?;
    rows.iter()
        .map(|row| {
            let script_hash = decode_transparent_lock_hash(row.get(0))
                .map_err(|err| candidate_error(format!("invalid undo address_key: {err}")))?;
            let txid = decode_internal_transaction_id(row.get(1))
                .map_err(|err| candidate_error(format!("invalid undo creating_txid: {err}")))?;
            Ok(DisplacedOutput {
                outpoint: TransparentOutPoint::new(
                    txid,
                    i32_to_u32(row.get(2), "undo output_index")?,
                ),
                entry: LiveUtxoEntry {
                    script_hash,
                    block_height: BlockHeight::new(i32_to_u32(row.get(3), "undo creating_height")?),
                    zatoshis: row.get(4),
                },
            })
        })
        .collect()
}

async fn strip_output_spends_above(
    txn: &Transaction<'_>,
    schema: &str,
    fork_height: BlockHeight,
    displaced: &[DisplacedOutput],
) -> Result<(), BenchError> {
    if displaced.is_empty() {
        return Ok(());
    }
    let creators: BTreeSet<[u8; 32]> = displaced
        .iter()
        .map(|output| encode_internal_transaction_id(output.outpoint.transaction_id))
        .collect();
    let creator_keys: Vec<[u8; 32]> = creators.into_iter().collect();
    let rows = txn
        .query(
            &format!(
                "SELECT creating_txid, spends FROM {schema}.wallet_tx_spends
                 WHERE creating_txid = ANY($1::BYTEA[]) FOR UPDATE"
            ),
            &[&byte_slices(&creator_keys)],
        )
        .await
        .map_err(|err| postgres_error("reading rolled-back wallet_tx_spends rows", &err))?;
    let mut kept_rows = Vec::new();
    let mut emptied = Vec::new();
    let mut stripped = 0_usize;
    for row in rows {
        let creator = slice_to_32_bytes(row.get(0), "wallet_tx_spends creating_txid")?;
        let spends = decode_output_spends(row.get(1))?;
        let before = spends.len();
        let kept: Vec<OutputSpendEntry> = spends
            .into_iter()
            .filter(|spend| spend.spending_height <= fork_height.value())
            .collect();
        stripped += before - kept.len();
        if kept.is_empty() {
            emptied.push(creator);
        } else {
            kept_rows.push((creator, encode_output_spends(&kept)));
        }
    }
    if stripped != displaced.len() {
        return Err(candidate_error(format!(
            "rolling back {} live spends found {stripped} wallet_tx_spends entries above the fork",
            displaced.len()
        )));
    }
    rewrite_output_spends(txn, schema, &kept_rows, &emptied).await
}

async fn rewrite_output_spends(
    txn: &Transaction<'_>,
    schema: &str,
    kept_rows: &[([u8; 32], Vec<u8>)],
    emptied: &[[u8; 32]],
) -> Result<(), BenchError> {
    if !emptied.is_empty() {
        txn.execute(
            &format!(
                "DELETE FROM {schema}.wallet_tx_spends WHERE creating_txid = ANY($1::BYTEA[])"
            ),
            &[&byte_slices(emptied)],
        )
        .await
        .map_err(|err| postgres_error("deleting rolled-back wallet_tx_spends rows", &err))?;
    }
    if !kept_rows.is_empty() {
        let creators: Vec<[u8; 32]> = kept_rows.iter().map(|(creator, _)| *creator).collect();
        let packed: Vec<&[u8]> = kept_rows
            .iter()
            .map(|(_, spends)| spends.as_slice())
            .collect();
        txn.execute(
            &format!(
                "UPDATE {schema}.wallet_tx_spends AS t SET spends = k.spends
                 FROM UNNEST($1::BYTEA[], $2::BYTEA[]) AS k(creating_txid, spends)
                 WHERE t.creating_txid = k.creating_txid"
            ),
            &[&byte_slices(&creators), &packed],
        )
        .await
        .map_err(|err| postgres_error("rewriting rolled-back wallet_tx_spends rows", &err))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(height: u32, tx_index: u32) -> AddressHistoryEntry {
        let mut txid = [0_u8; 32];
        txid[..4].copy_from_slice(&height.to_be_bytes());
        txid[4..8].copy_from_slice(&tx_index.to_be_bytes());
        AddressHistoryEntry {
            height,
            tx_index,
            txid,
        }
    }

    fn entries(heights: std::ops::RangeInclusive<u32>) -> Vec<AddressHistoryEntry> {
        heights.map(|height| entry(height, 0)).collect()
    }

    #[test]
    fn packed_entries_round_trip_in_big_endian_order() -> Result<(), BenchError> {
        let chunk = AddressTxChunk {
            address_key: [9; 32],
            entries: vec![entry(1, 2), entry(0x0102_0304, 7)],
        };
        let packed = chunk.packed_entries();
        assert_eq!(packed.len(), 2 * WALLET_PACKED_ENTRY_BYTES);
        assert_eq!(&packed[40..44], &[1, 2, 3, 4]);
        assert_eq!(decode_address_history(&packed)?, chunk.entries);
        assert!(decode_address_history(&packed[..39]).is_err());

        let spends = vec![
            OutputSpendEntry {
                output_index: 3,
                spending_height: 9,
                spending_txid: [3; 32],
            },
            OutputSpendEntry {
                output_index: 1,
                spending_height: 9,
                spending_txid: [1; 32],
            },
            OutputSpendEntry {
                output_index: 0,
                spending_height: 8,
                spending_txid: [0; 32],
            },
        ];
        let decoded = decode_output_spends(&encode_output_spends(&spends))?;
        let order: Vec<u32> = decoded.iter().map(|spend| spend.output_index).collect();
        assert_eq!(order, vec![0, 1, 3]);
        Ok(())
    }

    #[test]
    fn appends_fill_the_open_chunk_then_cross_the_128_entry_boundary() -> Result<(), BenchError> {
        let address = [4; 32];
        let open = AddressTxChunk {
            address_key: address,
            entries: entries(1..=120),
        };
        let appended = entries(121..=400);
        let plan = plan_address_chunk_appends(address, Some(open), &appended)?;
        let updated = plan
            .updated
            .ok_or_else(|| candidate_error("open chunk must be extended"))?;
        assert_eq!(updated.entries.len(), WALLET_ADDRESS_TX_CHUNK_ENTRIES);
        assert_eq!(updated.first()?.height, 1);
        assert_eq!(updated.last_height()?, 128);
        let sizes: Vec<usize> = plan
            .inserted
            .iter()
            .map(|chunk| chunk.entries.len())
            .collect();
        assert_eq!(sizes, vec![128, 128, 16]);
        assert_eq!(plan.inserted[0].first()?.height, 129);
        assert_eq!(plan.inserted[2].last_height()?, 400);

        // The layout equals a bulk build's: entry i lands in chunk i / 128.
        let mut all = updated.entries;
        for chunk in &plan.inserted {
            all.extend_from_slice(&chunk.entries);
        }
        assert_eq!(all, entries(1..=400));
        Ok(())
    }

    #[test]
    fn appends_after_a_full_chunk_or_no_chunk_start_new_chunks() -> Result<(), BenchError> {
        let address = [5; 32];
        let full = AddressTxChunk {
            address_key: address,
            entries: entries(1..=128),
        };
        let plan = plan_address_chunk_appends(address, Some(full), &entries(129..=129))?;
        assert!(plan.updated.is_none());
        assert_eq!(plan.inserted.len(), 1);

        let fresh = plan_address_chunk_appends(address, None, &entries(1..=128))?;
        assert!(fresh.updated.is_none());
        assert_eq!(fresh.inserted.len(), 1);
        assert_eq!(fresh.inserted[0].entries.len(), 128);
        Ok(())
    }

    #[test]
    fn appends_that_do_not_follow_the_history_are_refused() {
        let address = [6; 32];
        let open = AddressTxChunk {
            address_key: address,
            entries: entries(1..=5),
        };
        assert!(plan_address_chunk_appends(address, Some(open), &entries(5..=6)).is_err());
        assert!(plan_address_chunk_appends(address, None, &[entry(3, 1), entry(3, 0)]).is_err());
    }
}
