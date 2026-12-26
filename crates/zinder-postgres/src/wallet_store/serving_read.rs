//! Logical as-of serving reads over an active `REPEATABLE READ READ ONLY`
//! [`super::PostgresWalletReadTxn`] snapshot.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroU16;

use tokio_postgres::Row;
use tokio_postgres::types::{ToSql, Type};
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, TransactionId, TransparentLockHash,
    TransparentOutPoint, TransparentOutpointSpendStatus,
    wire::{encode_internal_transaction_id, encode_transparent_lock_hash},
};
use zinder_wallet_projection::{
    WalletAddressTransaction, WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletOutpointKey,
    WalletUnspentOutput,
};

use crate::PostgresStoreError;
use crate::wallet_store::codec::{
    ChunkRangeFilter, PhysicalUnspentRow, decode_address_balance, decode_chunk_entries_in_range,
    decode_physical_unspent_row, find_spend_in_bucket, i16_to_input_kind, i32_to_u32,
    output_bucket_i32, slice_to_32, u32_to_i32, u32_to_i64,
};
use crate::wallet_store::read::{
    CachedPinnedFork, ForkPrefixBindings, ForkQuery, ReadTxnContext, fork_statement_check_sql,
    validate_fork_statement_in_txn,
};

const SETTLED_CHUNK_BATCH_LIMIT: usize = 512;

#[derive(Clone, Copy)]
pub(super) struct UnspentPageRequest {
    pub(super) lock_hash: TransparentLockHash,
    pub(super) start_height: BlockHeight,
    pub(super) after: Option<WalletAddressUnspentOutputKey>,
    pub(super) page_size: NonZeroU16,
}

#[derive(Clone, Copy)]
pub(super) struct HistoryRangePageRequest {
    pub(super) lock_hash: TransparentLockHash,
    pub(super) height_range: BlockHeightRange,
    pub(super) after: Option<WalletAddressTransactionKey>,
    pub(super) page_size: NonZeroU16,
}

pub(super) async fn read_unspent_outputs_page_from_height_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    req: UnspentPageRequest,
) -> Result<WalletAddressUnspentOutputsPage, PostgresStoreError> {
    let UnspentPageRequest {
        lock_hash,
        start_height,
        after,
        page_size,
    } = req;
    if after.is_some_and(|key| key.lock_hash() != lock_hash) {
        return Err(PostgresStoreError::InvalidRequest {
            reason: "address unspent continuation key does not match requested lock_hash"
                .to_owned(),
        });
    }

    let sql = unspent_outputs_page_sql(ctx.schema, fork, after.is_some(), ctx.expected_build_state);
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let lock_bytes = lock_hash.as_bytes();
    let lock_slice = lock_bytes.as_slice();
    let start_h = u32_to_i32(start_height.value(), "start_height")?;
    let page_limit = i64::from(page_size.get()) + 1;
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params: Vec<(&'_ (dyn ToSql + Sync), Type)> = Vec::with_capacity(11);
    prefix.push_to(&mut params);
    params.push((&lock_slice, Type::BYTEA));
    params.push((&start_h, Type::INT4));
    params.push((&page_limit, Type::INT8));

    let after_parts = after
        .map(|key| {
            let outpoint = key.outpoint();
            Ok::<_, PostgresStoreError>((
                u32_to_i32(key.creation_height().value(), "after.creating_height")?,
                outpoint.transaction_id.as_bytes(),
                u32_to_i32(outpoint.output_index, "after.output_index")?,
            ))
        })
        .transpose()?;
    if let Some((after_h, after_txid, after_idx)) = &after_parts {
        let after_txid_slice = after_txid.as_slice();
        params.push((after_h, Type::INT4));
        params.push((&after_txid_slice, Type::BYTEA));
        params.push((after_idx, Type::INT4));
        return execute_unspent_outputs_page(ctx, &sql, &params, lock_hash, page_size).await;
    }

    execute_unspent_outputs_page(ctx, &sql, &params, lock_hash, page_size).await
}

pub(super) async fn read_unspent_outputs_first_pages_from_height_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    lock_hashes: &[TransparentLockHash],
    start_height: BlockHeight,
    page_size: NonZeroU16,
) -> Result<Vec<WalletAddressUnspentOutputsPage>, PostgresStoreError> {
    if lock_hashes.is_empty() {
        validate_fork_statement_in_txn(ctx, fork).await?;
        return Ok(Vec::new());
    }

    let (unique_locks, request_slots) = deduplicate_lock_hashes(lock_hashes);
    let lock_params: Vec<Vec<u8>> = unique_locks
        .iter()
        .map(|lock_hash| encode_transparent_lock_hash(*lock_hash).to_vec())
        .collect();
    let sql = unspent_outputs_first_pages_sql(ctx.schema, ctx.expected_build_state);
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let start_h = u32_to_i64(start_height.value());
    let page_limit = i64::from(page_size.get()) + 1;
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params: Vec<(&'_ (dyn ToSql + Sync), Type)> = Vec::with_capacity(8);
    prefix.push_to(&mut params);
    params.push((&lock_params, Type::BYTEA_ARRAY));
    params.push((&start_h, Type::INT8));
    params.push((&page_limit, Type::INT8));

    let rows = ctx
        .query_typed(
            "reading wallet addresses unspent outputs first pages",
            &sql,
            &params,
        )
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt(
            "addresses unspent outputs first pages query returned zero rows",
        )
    })?;
    let _ = ctx.validate_row(first)?;

    let unique_pages = decode_unspent_first_pages_rows(&rows, &unique_locks, page_size)?;
    Ok(reconstruct_requested_pages(unique_pages, &request_slots))
}

fn deduplicate_lock_hashes(
    lock_hashes: &[TransparentLockHash],
) -> (Vec<TransparentLockHash>, Vec<usize>) {
    let mut unique_locks = Vec::with_capacity(lock_hashes.len());
    let mut slot_by_lock = HashMap::with_capacity(lock_hashes.len());
    let mut request_slots = Vec::with_capacity(lock_hashes.len());
    for &lock_hash in lock_hashes {
        let slot = *slot_by_lock.entry(lock_hash).or_insert_with(|| {
            let next_slot = unique_locks.len();
            unique_locks.push(lock_hash);
            next_slot
        });
        request_slots.push(slot);
    }
    (unique_locks, request_slots)
}

fn unspent_outputs_first_pages_sql(
    schema: &str,
    expected: crate::wallet_store::read::ExpectedBuildState,
) -> String {
    format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             req.ord,
             r.creating_txid, r.output_index, r.encoded_lock, r.creating_height,
             r.creating_tx_index, r.value_zat, r.block_hash
         FROM fork_valid AS fv
         CROSS JOIN unnest($6::bytea[]) WITH ORDINALITY AS req(lock_hash, ord)
         LEFT JOIN LATERAL (
             SELECT
                 u.creating_txid, u.output_index, u.encoded_lock, u.creating_height,
                 u.creating_tx_index, u.value_zat, u.block_hash
             FROM (
                 SELECT
                     suo.creating_txid, suo.output_index, suo.encoded_lock,
                     suo.creating_height, suo.creating_tx_index, suo.value_zat,
                     sbh.block_hash
                 FROM {schema}.settled_unspent_output AS suo
                 LEFT JOIN {schema}.settled_block_hash AS sbh
                     ON sbh.height = suo.creating_height
                 WHERE suo.lock_hash = req.lock_hash
                   AND suo.creating_height >= $7
                   AND NOT EXISTS (
                       SELECT 1
                       FROM {schema}.live_spent_output AS lso
                       WHERE lso.block_hash = ANY($3)
                         AND lso.creating_txid = suo.creating_txid
                         AND lso.output_index = suo.output_index
                   )
                 UNION ALL
                 SELECT
                     lco.creating_txid, lco.output_index, lco.encoded_lock,
                     lco.creating_height, lco.creating_tx_index, lco.value_zat,
                     lco.block_hash
                 FROM {schema}.live_created_output AS lco
                 WHERE lco.block_hash = ANY($3)
                   AND lco.lock_hash = req.lock_hash
                   AND lco.creating_height >= $7
                   AND NOT EXISTS (
                       SELECT 1
                       FROM {schema}.live_spent_output AS lso
                       WHERE lso.block_hash = ANY($3)
                         AND lso.creating_txid = lco.creating_txid
                         AND lso.output_index = lco.output_index
                   )
             ) AS u
             ORDER BY u.creating_height ASC, u.creating_txid ASC, u.output_index ASC
             LIMIT $8
         ) AS r ON fv.is_valid
         ORDER BY req.ord ASC,
                  r.creating_height ASC NULLS LAST,
                  r.creating_txid ASC NULLS LAST,
                  r.output_index ASC NULLS LAST",
        fork_statement_check_sql(schema, expected)
    )
}

fn decode_unspent_first_pages_rows(
    rows: &[Row],
    unique_locks: &[TransparentLockHash],
    page_size: NonZeroU16,
) -> Result<Vec<WalletAddressUnspentOutputsPage>, PostgresStoreError> {
    let max_outputs = usize::from(page_size.get());
    let mut outputs_by_slot: Vec<Vec<WalletUnspentOutput>> = vec![Vec::new(); unique_locks.len()];
    let mut has_more_by_slot = vec![false; unique_locks.len()];
    for row in rows {
        let ord_raw: i64 = row.get("ord");
        let slot = ord_raw
            .checked_sub(1)
            .and_then(|zero_based| usize::try_from(zero_based).ok())
            .filter(|&slot| slot < unique_locks.len())
            .ok_or_else(|| {
                PostgresStoreError::wallet_corrupt(
                    "addresses unspent outputs query returned out-of-range ordinality",
                )
            })?;
        let Some(output) = decode_unspent_page_row(row, unique_locks[slot])? else {
            continue;
        };
        if outputs_by_slot[slot].len() == max_outputs {
            has_more_by_slot[slot] = true;
            continue;
        }
        outputs_by_slot[slot].push(output);
    }
    Ok(outputs_by_slot
        .into_iter()
        .zip(has_more_by_slot)
        .map(|(outputs, has_more)| {
            let next_page_after = if has_more {
                outputs.last().map(WalletAddressUnspentOutputKey::new)
            } else {
                None
            };
            WalletAddressUnspentOutputsPage {
                outputs,
                next_page_after,
            }
        })
        .collect())
}

fn reconstruct_requested_pages(
    unique_pages: Vec<WalletAddressUnspentOutputsPage>,
    request_slots: &[usize],
) -> Vec<WalletAddressUnspentOutputsPage> {
    if unique_pages.len() == request_slots.len() {
        return unique_pages;
    }
    request_slots
        .iter()
        .map(|&slot| unique_pages[slot].clone())
        .collect()
}

fn unspent_outputs_page_sql(
    schema: &str,
    fork: &CachedPinnedFork,
    has_after: bool,
    expected: crate::wallet_store::read::ExpectedBuildState,
) -> String {
    let _ = fork;
    let settled_after = if has_after {
        "AND (suo.creating_height, suo.creating_txid, suo.output_index) > ($9, $10, $11)"
    } else {
        ""
    };
    let live_after = if has_after {
        "AND (lco.creating_height, lco.creating_txid, lco.output_index) > ($9, $10, $11)"
    } else {
        ""
    };
    format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             r.creating_txid, r.output_index, r.encoded_lock, r.creating_height,
             r.creating_tx_index, r.value_zat, r.block_hash
         FROM fork_valid AS fv
         LEFT JOIN LATERAL (
             SELECT
                 u.creating_txid, u.output_index, u.encoded_lock, u.creating_height,
                 u.creating_tx_index, u.value_zat, u.block_hash
             FROM (
                 SELECT
                     suo.creating_txid, suo.output_index, suo.encoded_lock,
                     suo.creating_height, suo.creating_tx_index, suo.value_zat,
                     sbh.block_hash
                 FROM {schema}.settled_unspent_output AS suo
                 LEFT JOIN {schema}.settled_block_hash AS sbh
                     ON sbh.height = suo.creating_height
                 WHERE suo.lock_hash = $6
                   AND suo.creating_height >= $7
                   {settled_after}
                   AND NOT EXISTS (
                       SELECT 1
                       FROM {schema}.live_spent_output AS lso
                       WHERE lso.block_hash = ANY($3)
                         AND lso.creating_txid = suo.creating_txid
                         AND lso.output_index = suo.output_index
                   )
                 UNION ALL
                 SELECT
                     lco.creating_txid, lco.output_index, lco.encoded_lock,
                     lco.creating_height, lco.creating_tx_index, lco.value_zat,
                     lco.block_hash
                 FROM {schema}.live_created_output AS lco
                 WHERE lco.block_hash = ANY($3)
                   AND lco.lock_hash = $6
                   AND lco.creating_height >= $7
                   {live_after}
                   AND NOT EXISTS (
                       SELECT 1
                       FROM {schema}.live_spent_output AS lso
                       WHERE lso.block_hash = ANY($3)
                         AND lso.creating_txid = lco.creating_txid
                         AND lso.output_index = lco.output_index
                   )
             ) AS u
             ORDER BY u.creating_height ASC, u.creating_txid ASC, u.output_index ASC
             LIMIT $8
         ) AS r ON fv.is_valid
         ORDER BY r.creating_height ASC NULLS LAST,
                  r.creating_txid ASC NULLS LAST,
                  r.output_index ASC NULLS LAST",
        fork_statement_check_sql(schema, expected)
    )
}

async fn execute_unspent_outputs_page(
    ctx: ReadTxnContext<'_>,
    sql: &str,
    params: &[(&(dyn ToSql + Sync), Type)],
    lock_hash: TransparentLockHash,
    page_size: NonZeroU16,
) -> Result<WalletAddressUnspentOutputsPage, PostgresStoreError> {
    let rows = ctx
        .query_typed("reading wallet address unspent outputs page", sql, params)
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("address unspent outputs query returned zero rows")
    })?;
    let _ = ctx.validate_row(first)?;

    let max_outputs = usize::from(page_size.get());
    let mut outputs = Vec::with_capacity(max_outputs);
    let mut has_more = false;
    for row in &rows {
        let Some(output) = decode_unspent_page_row(row, lock_hash)? else {
            continue;
        };
        if outputs.len() == max_outputs {
            has_more = true;
            break;
        }
        outputs.push(output);
    }
    let next_page_after = if has_more {
        outputs.last().map(WalletAddressUnspentOutputKey::new)
    } else {
        None
    };
    Ok(WalletAddressUnspentOutputsPage {
        outputs,
        next_page_after,
    })
}

fn decode_unspent_page_row(
    row: &Row,
    expected_lock_hash: TransparentLockHash,
) -> Result<Option<WalletUnspentOutput>, PostgresStoreError> {
    let Some(txid_bytes): Option<&[u8]> = row.get("creating_txid") else {
        return Ok(None);
    };
    let block_hash_bytes = row.get::<_, Option<&[u8]>>("block_hash").ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("missing block_hash for unspent output")
    })?;
    let block_hash = BlockHash::from_bytes(slice_to_32(block_hash_bytes, "block_hash")?);
    let stored = decode_physical_unspent_row(PhysicalUnspentRow {
        txid_bytes,
        output_index_raw: row
            .get::<_, Option<i32>>("output_index")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing output_index"))?,
        encoded_lock: row
            .get::<_, Option<&[u8]>>("encoded_lock")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing encoded_lock"))?,
        creating_height_raw: row
            .get::<_, Option<i32>>("creating_height")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing creating_height"))?,
        creating_tx_index_raw: row
            .get::<_, Option<i32>>("creating_tx_index")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing creating_tx_index"))?,
        value_zat_raw: row
            .get::<_, Option<i64>>("value_zat")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing value_zat"))?,
    })?;
    if stored.lock_hash() != expected_lock_hash {
        return Err(PostgresStoreError::wallet_corrupt(
            "unspent output lock_hash does not match requested address",
        ));
    }
    Ok(Some(stored.into_unspent(block_hash)))
}

pub(super) async fn read_address_transaction_history_range_page_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    req: HistoryRangePageRequest,
) -> Result<WalletAddressTransactionHistoryPage, PostgresStoreError> {
    let HistoryRangePageRequest {
        lock_hash,
        height_range,
        after,
        page_size,
    } = req;
    if after.is_some_and(|key| key.lock_hash() != lock_hash) {
        return Err(PostgresStoreError::InvalidRequest {
            reason: "address transaction continuation key does not match requested lock_hash"
                .to_owned(),
        });
    }
    let Some((min_pos, max_pos)) = compute_history_range_bounds(height_range, after) else {
        validate_fork_statement_in_txn(ctx, fork).await?;
        return Ok(WalletAddressTransactionHistoryPage {
            transactions: Vec::new(),
            next_page_after: None,
        });
    };

    let max_rows = usize::from(page_size.get());
    let need_rows = max_rows + 1;
    let settled_height = fork.settled_tip_height();
    let mut transactions = Vec::with_capacity(max_rows);

    if min_pos.0 <= settled_height.value() {
        let settled_max_pos = if max_pos.0 <= settled_height.value() {
            max_pos
        } else {
            (settled_height.value(), u32::MAX)
        };
        let has_more_in_settled = append_settled_history_entries(
            ctx,
            fork,
            ChunkRangeFilter {
                lock_hash,
                settled_height,
                min_pos,
                max_pos: settled_max_pos,
                max_take: need_rows,
            },
            &mut transactions,
        )
        .await?;
        if has_more_in_settled {
            let next_page_after = transactions.last().map(|tx| tx.key);
            return Ok(WalletAddressTransactionHistoryPage {
                transactions,
                next_page_after,
            });
        }
    }

    let mut has_more = false;
    if transactions.len() < need_rows && max_pos.0 > settled_height.value() {
        let live_min = if min_pos.0 > settled_height.value() {
            min_pos
        } else {
            (settled_height.value().saturating_add(1), 0)
        };
        let remaining_need = need_rows - transactions.len();
        let live_entries =
            read_live_history_entries(ctx, fork, lock_hash, (live_min, max_pos), remaining_need)
                .await?;
        for tx_entry in live_entries {
            if transactions.len() == max_rows {
                has_more = true;
                break;
            }
            transactions.push(tx_entry);
        }
    }

    let next_page_after = if has_more {
        transactions.last().map(|tx| tx.key)
    } else {
        None
    };
    Ok(WalletAddressTransactionHistoryPage {
        transactions,
        next_page_after,
    })
}

async fn append_settled_history_entries(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    filter: ChunkRangeFilter,
    transactions: &mut Vec<WalletAddressTransaction>,
) -> Result<bool, PostgresStoreError> {
    let max_rows = filter.max_take.saturating_sub(1);
    let settled_entries = read_settled_history_entries(ctx, fork, filter).await?;
    let has_more_in_settled = settled_entries.len() > max_rows;
    let kept_count = settled_entries.len().min(max_rows);
    if kept_count > 0 {
        let kept = &settled_entries[..kept_count];
        let heights: BTreeSet<BlockHeight> =
            kept.iter().map(|(key, _)| key.block_height()).collect();
        let block_hashes = resolve_settled_block_hashes_in_txn(ctx, fork, &heights).await?;
        for (key, txid) in kept {
            let block_hash = block_hashes
                .get(&key.block_height())
                .copied()
                .ok_or_else(|| {
                    PostgresStoreError::wallet_corrupt(
                        "missing settled_block_hash for settled address transaction",
                    )
                })?;
            transactions.push(WalletAddressTransaction::new(*key, *txid, block_hash));
        }
    }
    Ok(has_more_in_settled)
}

fn compute_history_range_bounds(
    height_range: BlockHeightRange,
    after: Option<WalletAddressTransactionKey>,
) -> Option<((u32, u32), (u32, u32))> {
    if height_range.start > height_range.end {
        return None;
    }
    let max_pos = (height_range.end.value(), u32::MAX);
    let min_pos = match after {
        Some(key) if key.block_height() >= height_range.start => {
            if key.block_height() > height_range.end {
                return None;
            }
            if key.tx_index_in_block() < u32::MAX {
                (key.block_height().value(), key.tx_index_in_block() + 1)
            } else if key.block_height() < height_range.end {
                (key.block_height().value() + 1, 0)
            } else {
                return None;
            }
        }
        _ => (height_range.start.value(), 0),
    };
    (min_pos <= max_pos).then_some((min_pos, max_pos))
}

fn settled_history_chunk_sql(
    schema: &str,
    expected: crate::wallet_store::read::ExpectedBuildState,
    has_cursor: bool,
) -> String {
    let cursor_pred = if has_cursor {
        "AND (satc.first_height, satc.first_tx_index) > ($12, $13)"
    } else {
        ""
    };
    format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             c.first_height, c.first_tx_index, c.entry_count, c.entries
         FROM fork_valid AS fv
         LEFT JOIN LATERAL (
             SELECT satc.first_height, satc.first_tx_index, satc.entry_count, satc.entries
             FROM {schema}.settled_address_tx_chunk AS satc
             WHERE satc.lock_hash = $6
               AND (satc.last_height, satc.last_tx_index) >= ($7, $8)
               AND (satc.first_height, satc.first_tx_index) <= ($9, $10)
               {cursor_pred}
             ORDER BY satc.first_height ASC, satc.first_tx_index ASC
             LIMIT $11
         ) AS c ON fv.is_valid
         ORDER BY c.first_height ASC NULLS LAST, c.first_tx_index ASC NULLS LAST",
        fork_statement_check_sql(schema, expected),
    )
}

async fn read_settled_history_entries(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    filter: ChunkRangeFilter,
) -> Result<Vec<(WalletAddressTransactionKey, TransactionId)>, PostgresStoreError> {
    let mut entries_out = Vec::with_capacity(filter.max_take.min(256));
    let mut chunk_cursor: Option<(i32, i32)> = None;
    let batch_limit_usize = filter.max_take.min(SETTLED_CHUNK_BATCH_LIMIT);
    let batch_limit = i64::try_from(batch_limit_usize)
        .map_err(|_| PostgresStoreError::wallet_corrupt("chunk batch limit overflow"))?;

    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let lock_bytes = filter.lock_hash.as_bytes();
    let lock_slice = lock_bytes.as_slice();
    let min_h = u32_to_i32(filter.min_pos.0, "min_height")?;
    let min_tx = u32_to_i32(filter.min_pos.1, "min_tx_index")?;
    let max_h = u32_to_i32(filter.max_pos.0, "max_height")?;
    let max_tx = i32::try_from(filter.max_pos.1).unwrap_or(i32::MAX);

    loop {
        let sql =
            settled_history_chunk_sql(ctx.schema, ctx.expected_build_state, chunk_cursor.is_some());
        let prefix = ForkPrefixBindings {
            pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
            pinned_hash: &pinned_hash,
            fork: ForkQuery::Cached(fork),
        };
        let mut params: Vec<(&'_ (dyn ToSql + Sync), Type)> = Vec::with_capacity(13);
        prefix.push_to(&mut params);
        params.push((&lock_slice, Type::BYTEA));
        params.push((&min_h, Type::INT4));
        params.push((&min_tx, Type::INT4));
        params.push((&max_h, Type::INT4));
        params.push((&max_tx, Type::INT4));
        params.push((&batch_limit, Type::INT8));
        if let Some((cursor_h, cursor_tx)) = &chunk_cursor {
            params.push((cursor_h, Type::INT4));
            params.push((cursor_tx, Type::INT4));
        }

        let rows = ctx
            .query_typed("reading settled address transaction chunks", &sql, &params)
            .await?;
        let first = rows.first().ok_or_else(|| {
            PostgresStoreError::wallet_corrupt("settled address tx chunk query returned zero rows")
        })?;
        let _ = ctx.validate_row(first)?;

        let (chunks_seen, last_chunk_key) =
            collect_settled_chunk_rows(&rows, filter, &mut entries_out)?;
        if entries_out.len() >= filter.max_take || chunks_seen < batch_limit_usize {
            break;
        }
        chunk_cursor = last_chunk_key;
    }

    Ok(entries_out)
}

fn collect_settled_chunk_rows(
    rows: &[Row],
    filter: ChunkRangeFilter,
    entries_out: &mut Vec<(WalletAddressTransactionKey, TransactionId)>,
) -> Result<(usize, Option<(i32, i32)>), PostgresStoreError> {
    let mut chunks_seen = 0_usize;
    let mut last_chunk_key: Option<(i32, i32)> = None;
    for row in rows {
        let Some(entries): Option<&[u8]> = row.get("entries") else {
            continue;
        };
        chunks_seen += 1;
        let first_h: i32 = row
            .get::<_, Option<i32>>("first_height")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing chunk first_height"))?;
        let first_tx: i32 = row
            .get::<_, Option<i32>>("first_tx_index")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing chunk first_tx_index"))?;
        let entry_count: i16 = row
            .get::<_, Option<i16>>("entry_count")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing chunk entry_count"))?;
        last_chunk_key = Some((first_h, first_tx));
        decode_chunk_entries_in_range(entries, entry_count, filter, entries_out)?;
        if entries_out.len() >= filter.max_take {
            break;
        }
    }
    Ok((chunks_seen, last_chunk_key))
}

async fn resolve_settled_block_hashes_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    heights: &BTreeSet<BlockHeight>,
) -> Result<BTreeMap<BlockHeight, BlockHash>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             sbh.height, sbh.block_hash
         FROM fork_valid AS fv
         LEFT JOIN {schema}.settled_block_hash AS sbh
             ON fv.is_valid AND sbh.height = ANY($6::int4[])",
        fork_statement_check_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let height_params: Vec<i32> = heights
        .iter()
        .map(|height| u32_to_i32(height.value(), "settled_block_hash.height"))
        .collect::<Result<_, _>>()?;
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params: Vec<(&'_ (dyn ToSql + Sync), Type)> = Vec::with_capacity(6);
    prefix.push_to(&mut params);
    params.push((&height_params, Type::INT4_ARRAY));

    let rows = ctx
        .query_typed("resolving settled block hashes", &sql, &params)
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("settled block hash lookup returned zero rows")
    })?;
    let _ = ctx.validate_row(first)?;

    let mut resolved = BTreeMap::new();
    for row in &rows {
        let Some(height_raw): Option<i32> = row.get("height") else {
            continue;
        };
        let height = BlockHeight::new(i32_to_u32(height_raw, "settled_block_hash.height")?);
        let hash_bytes = slice_to_32(
            row.get::<_, Option<&[u8]>>("block_hash").ok_or_else(|| {
                PostgresStoreError::wallet_corrupt("missing settled_block_hash.block_hash")
            })?,
            "settled_block_hash.block_hash",
        )?;
        resolved.insert(height, BlockHash::from_bytes(hash_bytes));
    }
    Ok(resolved)
}

fn live_history_sql(
    schema: &str,
    expected: crate::wallet_store::read::ExpectedBuildState,
) -> String {
    format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             lat.block_height, lat.tx_index_in_block, lat.transaction_id, lat.block_hash
         FROM fork_valid AS fv
         LEFT JOIN LATERAL (
             SELECT lat.block_height, lat.tx_index_in_block, lat.transaction_id, lat.block_hash
             FROM {schema}.live_address_transaction AS lat
             WHERE lat.block_hash = ANY($3)
               AND lat.lock_hash = $6
               AND (lat.block_height, lat.tx_index_in_block) >= ($7, $8)
               AND (lat.block_height, lat.tx_index_in_block) <= ($9, $10)
             ORDER BY lat.block_height ASC, lat.tx_index_in_block ASC
             LIMIT $11
         ) AS lat ON fv.is_valid
         ORDER BY lat.block_height ASC NULLS LAST, lat.tx_index_in_block ASC NULLS LAST",
        fork_statement_check_sql(schema, expected),
    )
}

async fn read_live_history_entries(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    lock_hash: TransparentLockHash,
    bounds: ((u32, u32), (u32, u32)),
    limit: usize,
) -> Result<Vec<WalletAddressTransaction>, PostgresStoreError> {
    let sql = live_history_sql(ctx.schema, ctx.expected_build_state);
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let lock_bytes = lock_hash.as_bytes();
    let lock_slice = lock_bytes.as_slice();
    let ((min_h, min_tx), (max_h, max_tx)) = bounds;
    let min_h_i32 = u32_to_i32(min_h, "min_height")?;
    let min_tx_i32 = u32_to_i32(min_tx, "min_tx_index")?;
    let max_h_i32 = u32_to_i32(max_h, "max_height")?;
    let max_tx_i32 = i32::try_from(max_tx).unwrap_or(i32::MAX);
    let limit_i64 = i64::try_from(limit)
        .map_err(|_| PostgresStoreError::wallet_corrupt("live history limit overflow"))?;

    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params: Vec<(&'_ (dyn ToSql + Sync), Type)> = Vec::with_capacity(11);
    prefix.push_to(&mut params);
    params.push((&lock_slice, Type::BYTEA));
    params.push((&min_h_i32, Type::INT4));
    params.push((&min_tx_i32, Type::INT4));
    params.push((&max_h_i32, Type::INT4));
    params.push((&max_tx_i32, Type::INT4));
    params.push((&limit_i64, Type::INT8));

    let rows = ctx
        .query_typed("reading live address transactions", &sql, &params)
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("live address transaction query returned zero rows")
    })?;
    let _ = ctx.validate_row(first)?;

    let mut entries = Vec::new();
    for row in &rows {
        if let Some(entry) = decode_live_history_row(row, fork, lock_hash)? {
            entries.push(entry);
        }
    }
    Ok(entries)
}

fn decode_live_history_row(
    row: &Row,
    fork: &CachedPinnedFork,
    lock_hash: TransparentLockHash,
) -> Result<Option<WalletAddressTransaction>, PostgresStoreError> {
    let Some(height_raw): Option<i32> = row.get("block_height") else {
        return Ok(None);
    };
    let height = BlockHeight::new(i32_to_u32(height_raw, "live_address_transaction.height")?);
    let tx_index = i32_to_u32(
        row.get::<_, Option<i32>>("tx_index_in_block")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing tx_index_in_block"))?,
        "live_address_transaction.tx_index_in_block",
    )?;
    let txid = TransactionId::from_bytes(slice_to_32(
        row.get::<_, Option<&[u8]>>("transaction_id")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing transaction_id"))?,
        "live_address_transaction.transaction_id",
    )?);
    let block_hash_bytes = slice_to_32(
        row.get::<_, Option<&[u8]>>("block_hash")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing block_hash"))?,
        "live_address_transaction.block_hash",
    )?;
    if fork.hash_at(height) != Some(block_hash_bytes.as_slice()) {
        return Err(PostgresStoreError::wallet_corrupt(
            "live_address_transaction block_hash disagrees with pinned fork",
        ));
    }
    Ok(Some(WalletAddressTransaction::new(
        WalletAddressTransactionKey::new(lock_hash, height, tx_index),
        txid,
        BlockHash::from_bytes(block_hash_bytes),
    )))
}

pub(super) async fn read_address_balances_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    addresses: &[TransparentLockHash],
) -> Result<BTreeMap<TransparentLockHash, u64>, PostgresStoreError> {
    let unique: BTreeSet<TransparentLockHash> = addresses.iter().copied().collect();
    let lock_params: Vec<Vec<u8>> = unique
        .iter()
        .map(|lock_hash| encode_transparent_lock_hash(*lock_hash).to_vec())
        .collect();
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             req.lock_hash,
             (
                 COALESCE(sab.balance_zat, 0)::INT8
                 + COALESCE(deltas.delta_sum, 0)::INT8
             ) AS net_balance
         FROM fork_valid AS fv
         LEFT JOIN unnest($6::bytea[]) AS req(lock_hash) ON fv.is_valid
         LEFT JOIN {schema}.settled_address_balance AS sab
             ON sab.lock_hash = req.lock_hash
         LEFT JOIN (
             SELECT d.lock_hash, SUM(d.balance_delta)::INT8 AS delta_sum
             FROM {schema}.live_address_balance_delta AS d
             WHERE d.block_hash = ANY($3)
               AND d.lock_hash = ANY($6::bytea[])
             GROUP BY d.lock_hash
         ) AS deltas ON deltas.lock_hash = req.lock_hash",
        fork_statement_check_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params: Vec<(&'_ (dyn ToSql + Sync), Type)> = Vec::with_capacity(6);
    prefix.push_to(&mut params);
    params.push((&lock_params, Type::BYTEA_ARRAY));

    let rows = ctx
        .query_typed("reading wallet address balances", &sql, &params)
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("wallet address balances query returned zero rows")
    })?;
    let _ = ctx.validate_row(first)?;

    let mut balances = BTreeMap::new();
    for row in &rows {
        let Some(lock_bytes): Option<&[u8]> = row.get("lock_hash") else {
            continue;
        };
        let lock_hash = TransparentLockHash::from_bytes(slice_to_32(lock_bytes, "lock_hash")?);
        let net_balance: i64 = row
            .get::<_, Option<i64>>("net_balance")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing net_balance"))?;
        if let Some(decoded) = decode_address_balance(lock_hash, net_balance)? {
            balances.insert(lock_hash, decoded.balance_zat);
        }
    }
    Ok(balances)
}

enum DecodedOutpointSpend {
    Resolved(TransparentOutpointSpendStatus),
    SettledSpend(zinder_wallet_projection::StoredWalletSpentOutput),
}

pub(super) async fn read_outpoint_spend_statuses_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    outpoints: &[TransparentOutPoint],
) -> Result<Vec<TransparentOutpointSpendStatus>, PostgresStoreError> {
    let mut unique = Vec::with_capacity(outpoints.len());
    let mut seen = BTreeSet::new();
    for &outpoint in outpoints {
        if seen.insert(WalletOutpointKey::new(outpoint)) {
            unique.push(outpoint);
        }
    }
    let txid_params: Vec<Vec<u8>> = unique
        .iter()
        .map(|outpoint| encode_internal_transaction_id(outpoint.transaction_id).to_vec())
        .collect();
    let idx_params: Vec<i32> = unique
        .iter()
        .map(|outpoint| u32_to_i32(outpoint.output_index, "output_index"))
        .collect::<Result<_, _>>()?;
    let bucket_params: Vec<i32> = unique
        .iter()
        .map(|outpoint| output_bucket_i32(outpoint.output_index))
        .collect::<Result<_, _>>()?;

    let sql = outpoint_spend_statuses_sql(ctx.schema, ctx.expected_build_state);
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params: Vec<(&'_ (dyn ToSql + Sync), Type)> = Vec::with_capacity(8);
    prefix.push_to(&mut params);
    params.push((&txid_params, Type::BYTEA_ARRAY));
    params.push((&idx_params, Type::INT4_ARRAY));
    params.push((&bucket_params, Type::INT4_ARRAY));

    let rows = ctx
        .query_typed("reading wallet outpoint spend statuses", &sql, &params)
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt(
            "wallet outpoint spend statuses query returned zero rows",
        )
    })?;
    let _ = ctx.validate_row(first)?;

    let mut decoded_map = HashMap::with_capacity(unique.len());
    let mut settled_heights = BTreeSet::new();
    for row in &rows {
        let Some((outpoint, decoded)) = decode_outpoint_spend_status_row(row, fork)? else {
            continue;
        };
        if let DecodedOutpointSpend::SettledSpend(spent) = decoded {
            settled_heights.insert(spent.spent_at.block_height);
        }
        if decoded_map.insert(outpoint, decoded).is_some() {
            return Err(PostgresStoreError::wallet_corrupt(
                "duplicate outpoint row along pinned fork",
            ));
        }
    }

    let settled_hashes = if settled_heights.is_empty() {
        BTreeMap::new()
    } else {
        resolve_settled_block_hashes_in_txn(ctx, fork, &settled_heights).await?
    };
    finalize_outpoint_spend_statuses(outpoints, &decoded_map, &settled_hashes)
}

fn finalize_outpoint_spend_statuses(
    outpoints: &[TransparentOutPoint],
    decoded_map: &HashMap<TransparentOutPoint, DecodedOutpointSpend>,
    settled_hashes: &BTreeMap<BlockHeight, BlockHash>,
) -> Result<Vec<TransparentOutpointSpendStatus>, PostgresStoreError> {
    let mut ordered = Vec::with_capacity(outpoints.len());
    for outpoint in outpoints {
        let decoded = decoded_map.get(outpoint).ok_or_else(|| {
            PostgresStoreError::wallet_corrupt("missing outpoint spend status row")
        })?;
        let status = match *decoded {
            DecodedOutpointSpend::Resolved(status) => status,
            DecodedOutpointSpend::SettledSpend(spent) => {
                let block_hash = settled_hashes
                    .get(&spent.spent_at.block_height)
                    .copied()
                    .ok_or_else(|| {
                        PostgresStoreError::wallet_corrupt(
                            "missing settled_block_hash for settled_tx_spends entry",
                        )
                    })?;
                TransparentOutpointSpendStatus::SpentBy {
                    transaction_id: spent.spent_at.transaction_id,
                    input_kind: spent.input_kind,
                    input_index: spent.input_index,
                    block: BlockId::new(spent.spent_at.block_height, block_hash),
                }
            }
        };
        ordered.push(status);
    }
    Ok(ordered)
}

fn outpoint_spend_statuses_sql(
    schema: &str,
    expected: crate::wallet_store::read::ExpectedBuildState,
) -> String {
    format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             req.idx,
             req.creating_txid,
             req.output_index,
             req.output_bucket,
             (suo.creating_txid IS NOT NULL) AS has_settled_unspent,
             (lco.creating_txid IS NOT NULL) AS has_live_created,
             sts.entry_count AS s_entry_count,
             sts.spends AS s_spends,
             lso.spending_txid AS l_txid,
             lso.spending_height AS l_height,
             lso.input_index AS l_input_index,
             lso.input_kind AS l_input_kind,
             lso.block_hash AS l_block_hash
         FROM fork_valid AS fv
         LEFT JOIN unnest($6::bytea[], $7::int4[], $8::int4[]) WITH ORDINALITY
             AS req(creating_txid, output_index, output_bucket, idx) ON fv.is_valid
         LEFT JOIN {schema}.settled_unspent_output AS suo
             ON suo.creating_txid = req.creating_txid
            AND suo.output_index = req.output_index
         LEFT JOIN {schema}.live_created_output AS lco
             ON lco.block_hash = ANY($3)
            AND lco.creating_txid = req.creating_txid
            AND lco.output_index = req.output_index
         LEFT JOIN {schema}.settled_tx_spends AS sts
             ON sts.creating_txid = req.creating_txid
            AND sts.output_bucket = req.output_bucket
         LEFT JOIN {schema}.live_spent_output AS lso
             ON lso.block_hash = ANY($3)
            AND lso.creating_txid = req.creating_txid
            AND lso.output_index = req.output_index
         ORDER BY req.idx ASC NULLS LAST",
        fork_statement_check_sql(schema, expected),
    )
}

fn decode_outpoint_spend_status_row(
    row: &Row,
    fork: &CachedPinnedFork,
) -> Result<Option<(TransparentOutPoint, DecodedOutpointSpend)>, PostgresStoreError> {
    let Some(txid_bytes): Option<&[u8]> = row.get("creating_txid") else {
        return Ok(None);
    };
    let output_index_raw = row
        .get::<_, Option<i32>>("output_index")
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing requested output_index"))?;
    let output_bucket = row
        .get::<_, Option<i32>>("output_bucket")
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing requested output_bucket"))?;
    let output_index = i32_to_u32(output_index_raw, "output_index")?;
    let outpoint = TransparentOutPoint::new(
        TransactionId::from_bytes(slice_to_32(txid_bytes, "creating_txid")?),
        output_index,
    );

    let has_settled_unspent: bool = row.get("has_settled_unspent");
    let has_live_created: bool = row.get("has_live_created");
    if has_settled_unspent && has_live_created {
        return Err(PostgresStoreError::wallet_corrupt(
            "outpoint exists in both settled_unspent_output and pinned live_created_output",
        ));
    }

    let settled_spent = match (
        row.get::<_, Option<&[u8]>>("s_spends"),
        row.get::<_, Option<i16>>("s_entry_count"),
    ) {
        (Some(spends), Some(count)) => {
            find_spend_in_bucket(spends, count, output_bucket, output_index)?
        }
        (None, None) => None,
        _ => {
            return Err(PostgresStoreError::wallet_corrupt(
                "partial settled_tx_spends row columns",
            ));
        }
    };
    let l_txid: Option<&[u8]> = row.get("l_txid");
    if settled_spent.is_some() && l_txid.is_some() {
        return Err(PostgresStoreError::wallet_corrupt(
            "outpoint exists in both settled_tx_spends and pinned live_spent_output",
        ));
    }
    if settled_spent.is_some() && (has_settled_unspent || has_live_created) {
        return Err(PostgresStoreError::wallet_corrupt(
            "outpoint exists in both unspent/live_created and settled_tx_spends",
        ));
    }

    let decoded = if let Some(spending_txid_bytes) = l_txid {
        let spent = decode_live_spend_cols(row, spending_txid_bytes)?;
        if let TransparentOutpointSpendStatus::SpentBy { block, .. } = spent
            && fork.hash_at(block.height) != Some(block.hash.as_bytes().as_slice())
        {
            return Err(PostgresStoreError::wallet_corrupt(
                "live_spent_output block_hash disagrees with pinned fork",
            ));
        }
        DecodedOutpointSpend::Resolved(spent)
    } else if let Some(spent) = settled_spent {
        DecodedOutpointSpend::SettledSpend(spent)
    } else if has_settled_unspent || has_live_created {
        DecodedOutpointSpend::Resolved(TransparentOutpointSpendStatus::Unspent)
    } else {
        DecodedOutpointSpend::Resolved(TransparentOutpointSpendStatus::NotFound)
    };

    Ok(Some((outpoint, decoded)))
}

fn decode_live_spend_cols(
    row: &Row,
    spending_txid_bytes: &[u8],
) -> Result<TransparentOutpointSpendStatus, PostgresStoreError> {
    let height_raw = row
        .get::<_, Option<i32>>("l_height")
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing spending_height"))?;
    let input_idx_raw = row
        .get::<_, Option<i32>>("l_input_index")
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing input_index"))?;
    let input_kind_raw = row
        .get::<_, Option<i16>>("l_input_kind")
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing input_kind"))?;
    let block_hash_bytes = row
        .get::<_, Option<&[u8]>>("l_block_hash")
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing spend block_hash"))?;

    let transaction_id =
        TransactionId::from_bytes(slice_to_32(spending_txid_bytes, "spending_txid")?);
    let height = BlockHeight::new(i32_to_u32(height_raw, "spending_height")?);
    let input_index = i32_to_u32(input_idx_raw, "input_index")?;
    let input_kind = i16_to_input_kind(input_kind_raw)?;
    let block_hash = BlockHash::from_bytes(slice_to_32(block_hash_bytes, "spend block_hash")?);

    Ok(TransparentOutpointSpendStatus::SpentBy {
        transaction_id,
        input_kind,
        input_index,
        block: BlockId::new(height, block_hash),
    })
}
