//! Snapshot admission and `REPEATABLE READ READ ONLY` fork-validated reads.

use std::collections::BTreeSet;

use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Row, Transaction};
use zinder_core::{
    BlockHash, BlockHeight, BlockId, Network, TransactionId, TransparentLockHash,
    TransparentOutPoint,
};
use zinder_wallet_projection::{
    StoredWalletSpentOutput, StoredWalletUnspentOutput, WalletAddressBalance,
    WalletAddressTransactionKey, WalletAddressUnspentOutputKey, WalletBlockHash, WalletOutpointKey,
    WalletProjectionBuildState, WalletReorgUndo, WalletStoreControlRecord, logical_entry_bytes,
};

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::wallet_schema::BUILD_STATE_READY;
use crate::wallet_store::codec::{
    PhysicalUnspentRow, decode_address_balance, decode_control_row, decode_outpoint_keys,
    decode_physical_spent_row, decode_physical_unspent_row, decode_sequence_digest_42,
    find_txid_in_chunk, i64_to_u32, slice_to_32, u32_to_i64,
};

fn fork_cte_sql(schema: &str) -> String {
    format!(
        "WITH RECURSIVE
         ctrl AS (
             SELECT expected.expected_id,
                    c.id AS ctrl_id,
                    c.schema_version,
                    c.value_encoding_version,
                    c.network_id,
                    c.build_state,
                    c.settled_tip_height,
                    c.settled_tip_hash
             FROM (SELECT 1::smallint AS expected_id) AS expected
             LEFT JOIN {schema}.wallet_control AS c ON c.id = expected.expected_id
         ),
         pinned_fork AS (
             SELECT lb.block_hash, lb.height, lb.parent_hash,
                    ctrl.settled_tip_height, ctrl.settled_tip_hash
             FROM {schema}.live_block AS lb
             CROSS JOIN ctrl
             WHERE ctrl.ctrl_id IS NOT NULL
               AND ctrl.build_state = {BUILD_STATE_READY}
               AND ctrl.settled_tip_height < $1
               AND lb.block_hash = $2
               AND lb.height = $1
             UNION ALL
             SELECT parent.block_hash, parent.height, parent.parent_hash,
                    child.settled_tip_height, child.settled_tip_hash
             FROM {schema}.live_block AS parent
             JOIN pinned_fork AS child
               ON child.parent_hash = parent.block_hash
              AND parent.height = child.height - 1
             WHERE parent.height > child.settled_tip_height
         ),
         fork_stats AS (
             SELECT
                 COUNT(*)::INT8 AS fork_len,
                 MIN(height) AS min_height,
                 (ARRAY_AGG(parent_hash ORDER BY height ASC))[1] AS base_parent_hash
             FROM pinned_fork
         ),
         fork_valid AS (
             SELECT
                 (ctrl.ctrl_id IS NOT NULL) AS ctrl_present,
                 ctrl.schema_version,
                 ctrl.value_encoding_version,
                 ctrl.network_id,
                 ctrl.build_state,
                 ctrl.settled_tip_height,
                 ctrl.settled_tip_hash,
                 (
                     ctrl.ctrl_id IS NOT NULL
                     AND ctrl.build_state = {BUILD_STATE_READY}
                     AND ctrl.settled_tip_height <= $1
                     AND (
                         (ctrl.settled_tip_height = $1 AND ctrl.settled_tip_hash = $2)
                         OR (
                             ctrl.settled_tip_height < $1
                             AND fork_stats.fork_len = ($1 - ctrl.settled_tip_height)
                             AND fork_stats.min_height = ctrl.settled_tip_height + 1
                             AND fork_stats.base_parent_hash = ctrl.settled_tip_hash
                         )
                     )
                 ) AS is_valid
             FROM ctrl
             CROSS JOIN fork_stats
         )"
    )
}

fn validate_fork_row(
    row: &Row,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
) -> Result<BlockHeight, PostgresStoreError> {
    let ctrl_present: bool = row.get("ctrl_present");
    if !ctrl_present {
        return Err(PostgresStoreError::StoreNotReady {
            schema: schema.to_owned(),
        });
    }
    let schema_version: Option<i32> = row.get("schema_version");
    if schema_version != Some(crate::wallet_schema::WALLET_SCHEMA_FORMAT_VERSION) {
        return Err(PostgresStoreError::admission(format!(
            "unsupported postgres wallet schema_version {schema_version:?}"
        )));
    }
    let value_ver: Option<i32> = row.get("value_encoding_version");
    if value_ver
        != Some(i32::from(
            crate::wallet_schema::WALLET_VALUE_ENCODING_VERSION,
        ))
    {
        return Err(PostgresStoreError::admission(format!(
            "unsupported wallet value_encoding_version {value_ver:?}"
        )));
    }
    let net_id: Option<i32> = row.get("network_id");
    let expected_net_id = i32::try_from(expected_network.id())
        .map_err(|_| PostgresStoreError::config("expected network id overflow"))?;
    if net_id != Some(expected_net_id) {
        return Err(PostgresStoreError::admission(format!(
            "wallet store network_id {net_id:?} != expected {expected_net_id}"
        )));
    }
    let build_state: Option<i16> = row.get("build_state");
    if build_state != Some(BUILD_STATE_READY) {
        return Err(PostgresStoreError::StoreNotReady {
            schema: schema.to_owned(),
        });
    }
    let settled_height_raw: i64 = row
        .get::<_, Option<i64>>("settled_tip_height")
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing settled_tip_height"))?;
    let settled_height = BlockHeight::new(i64_to_u32(settled_height_raw, "settled_tip_height")?);
    let is_valid: bool = row.get("is_valid");
    if !is_valid {
        let reason = if settled_height > pinned_tip.height {
            format!(
                "settled tip {} advanced past pinned tip {}",
                settled_height.value(),
                pinned_tip.height.value()
            )
        } else {
            format!(
                "pinned fork ending at ({}, {}) is absent or disconnected from settled tip {}",
                pinned_tip.height.value(),
                hex::encode(pinned_tip.hash.as_bytes()),
                settled_height.value()
            )
        };
        return Err(PostgresStoreError::wallet_snapshot_invalidated(
            pinned_tip.height,
            reason,
        ));
    }
    Ok(settled_height)
}

async fn query_one_checked(
    txn: &Transaction<'_>,
    operation: &'static str,
    sql: &str,
    params: &[(&(dyn ToSql + Sync), Type)],
) -> Result<Row, PostgresStoreError> {
    let rows = txn
        .query_typed(sql, params)
        .await
        .map_err(|err| PostgresStoreError::sql(operation, &err))?;
    let mut iter = rows.into_iter();
    let Some(first) = iter.next() else {
        return Err(PostgresStoreError::wallet_corrupt(format!(
            "{operation} returned zero rows"
        )));
    };
    if iter.next().is_some() {
        return Err(PostgresStoreError::wallet_corrupt(format!(
            "{operation} returned duplicate rows along pinned fork"
        )));
    }
    Ok(first)
}

pub(crate) async fn admit_wallet_snapshot(
    pool: &PostgresClientPool,
    expected_network: Network,
    requested_tip: Option<BlockId>,
) -> Result<(WalletStoreControlRecord, BlockId), PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    pool.with_read_transaction("admitting postgres wallet snapshot", move |txn| {
        Box::pin(async move {
            let table_name = format!("{schema}.wallet_control");
            let exists: Option<String> = txn
                .query_typed_one("SELECT to_regclass($1)::text", &[(&table_name, Type::TEXT)])
                .await
                .map_err(|err| PostgresStoreError::sql("probing wallet_control existence", &err))?
                .get(0);
            if exists.is_none() {
                return Err(PostgresStoreError::StoreNotReady { schema });
            }

            let row = txn
                .query_typed_opt(
                    &format!("SELECT * FROM {schema}.wallet_control WHERE id = 1"),
                    &[],
                )
                .await
                .map_err(|err| PostgresStoreError::sql("reading wallet_control row", &err))?
                .ok_or_else(|| PostgresStoreError::StoreNotReady {
                    schema: schema.clone(),
                })?;

            let control = decode_control_row(&row, expected_network)?;
            let WalletProjectionBuildState::Ready(ready) = &control.build_state else {
                return Err(PostgresStoreError::StoreNotReady { schema });
            };
            let pinned_tip = requested_tip.unwrap_or(ready.source_position.tip);
            let fork_sql = format!(
                "{} SELECT ctrl_present, schema_version, value_encoding_version, \
                        network_id, build_state, settled_tip_height, is_valid \
                 FROM fork_valid",
                fork_cte_sql(&schema)
            );
            let pinned_height = u32_to_i64(pinned_tip.height.value());
            let pinned_hash = pinned_tip.hash.as_bytes();
            let fork_row = query_one_checked(
                &txn,
                "verifying wallet snapshot fork",
                &fork_sql,
                &[
                    (&pinned_height, Type::INT8),
                    (&pinned_hash.as_slice(), Type::BYTEA),
                ],
            )
            .await?;
            let _ = validate_fork_row(&fork_row, &schema, expected_network, pinned_tip)?;
            Ok((txn, (control, pinned_tip)))
        })
    })
    .await
}

pub(crate) async fn read_unspent_output_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    key: WalletOutpointKey,
) -> Result<Option<StoredWalletUnspentOutput>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             EXISTS (
                 SELECT 1
                 FROM {schema}.live_spent_output AS lso
                 JOIN pinned_fork AS pf ON pf.block_hash = lso.block_hash
                 WHERE fv.is_valid AND lso.creating_txid = $3 AND lso.output_index = $4
             ) AS is_spent,
             suo.encoded_lock AS s_lock, suo.creating_height AS s_height,
             suo.creating_tx_index AS s_tx_index, suo.value_zat AS s_value,
             lco.encoded_lock AS l_lock, lco.creating_height AS l_height,
             lco.creating_tx_index AS l_tx_index, lco.value_zat AS l_value
         FROM fork_valid AS fv
         LEFT JOIN {schema}.settled_unspent_output AS suo
             ON fv.is_valid AND suo.creating_txid = $3 AND suo.output_index = $4
         LEFT JOIN (
             SELECT lco.encoded_lock, lco.creating_height, lco.creating_tx_index, lco.value_zat
             FROM {schema}.live_created_output AS lco
             JOIN pinned_fork AS pf ON pf.block_hash = lco.block_hash
             WHERE lco.creating_txid = $3 AND lco.output_index = $4
         ) AS lco ON fv.is_valid",
        fork_cte_sql(schema)
    );
    let outpoint = key.outpoint();
    let pinned_height = u32_to_i64(pinned_tip.height.value());
    let pinned_hash = pinned_tip.hash.as_bytes();
    let txid = outpoint.transaction_id.as_bytes();
    let output_index = u32_to_i64(outpoint.output_index);

    let row = query_one_checked(
        txn,
        "reading wallet unspent output",
        &sql,
        &[
            (&pinned_height, Type::INT8),
            (&pinned_hash.as_slice(), Type::BYTEA),
            (&txid.as_slice(), Type::BYTEA),
            (&output_index, Type::INT8),
        ],
    )
    .await?;
    let _ = validate_fork_row(&row, schema, expected_network, pinned_tip)?;
    let is_spent: bool = row.get("is_spent");
    if is_spent {
        return Ok(None);
    }

    let settled_lock: Option<&[u8]> = row.get("s_lock");
    let live_lock: Option<&[u8]> = row.get("l_lock");
    match (settled_lock, live_lock) {
        (Some(_), Some(_)) => Err(PostgresStoreError::wallet_corrupt(
            "outpoint exists in both settled_unspent_output and pinned live_created_output",
        )),
        (Some(lock), None) => Ok(Some(decode_physical_unspent_row(PhysicalUnspentRow {
            txid_bytes: &txid,
            output_index_raw: output_index,
            encoded_lock: lock,
            creating_height_raw: row.get("s_height"),
            creating_tx_index_raw: row.get("s_tx_index"),
            value_zat_raw: row.get("s_value"),
        })?)),
        (None, Some(lock)) => Ok(Some(decode_physical_unspent_row(PhysicalUnspentRow {
            txid_bytes: &txid,
            output_index_raw: output_index,
            encoded_lock: lock,
            creating_height_raw: row.get("l_height"),
            creating_tx_index_raw: row.get("l_tx_index"),
            value_zat_raw: row.get("l_value"),
        })?)),
        (None, None) => Ok(None),
    }
}

pub(crate) async fn read_unspent_output_by_address_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    key: WalletAddressUnspentOutputKey,
) -> Result<bool, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             EXISTS (
                 SELECT 1
                 FROM {schema}.live_spent_output AS lso
                 JOIN pinned_fork AS pf ON pf.block_hash = lso.block_hash
                 WHERE fv.is_valid AND lso.creating_txid = $3 AND lso.output_index = $4
             ) AS is_spent,
             EXISTS (
                 SELECT 1
                 FROM {schema}.settled_unspent_output AS suo
                 WHERE fv.is_valid
                   AND suo.creating_txid = $3
                   AND suo.output_index = $4
                   AND suo.lock_hash = $5
                   AND suo.creating_height = $6
             ) AS has_settled,
             EXISTS (
                 SELECT 1
                 FROM {schema}.live_created_output AS lco
                 JOIN pinned_fork AS pf ON pf.block_hash = lco.block_hash
                 WHERE fv.is_valid
                   AND lco.creating_txid = $3
                   AND lco.output_index = $4
                   AND lco.lock_hash = $5
                   AND lco.creating_height = $6
             ) AS has_live
         FROM fork_valid AS fv",
        fork_cte_sql(schema)
    );
    let outpoint = key.outpoint();
    let pinned_height = u32_to_i64(pinned_tip.height.value());
    let pinned_hash = pinned_tip.hash.as_bytes();
    let txid = outpoint.transaction_id.as_bytes();
    let output_index = u32_to_i64(outpoint.output_index);
    let lock_hash = key.lock_hash().as_bytes();
    let creating_height = u32_to_i64(key.creation_height().value());

    let row = query_one_checked(
        txn,
        "reading wallet address unspent output index",
        &sql,
        &[
            (&pinned_height, Type::INT8),
            (&pinned_hash.as_slice(), Type::BYTEA),
            (&txid.as_slice(), Type::BYTEA),
            (&output_index, Type::INT8),
            (&lock_hash.as_slice(), Type::BYTEA),
            (&creating_height, Type::INT8),
        ],
    )
    .await?;
    let _ = validate_fork_row(&row, schema, expected_network, pinned_tip)?;
    let is_spent: bool = row.get("is_spent");
    let has_settled: bool = row.get("has_settled");
    let has_live: bool = row.get("has_live");
    if has_settled && has_live {
        return Err(PostgresStoreError::wallet_corrupt(
            "address unspent outpoint exists in both settled and live tables",
        ));
    }
    Ok(!is_spent && (has_settled || has_live))
}

pub(crate) async fn read_spent_output_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    key: WalletOutpointKey,
) -> Result<Option<StoredWalletSpentOutput>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             sso.spending_txid AS s_txid, sso.spending_height AS s_height,
             sso.spending_tx_index AS s_tx_index, sso.input_index AS s_input_index,
             sso.input_kind AS s_input_kind,
             lso.spending_txid AS l_txid, lso.spending_height AS l_height,
             lso.spending_tx_index AS l_tx_index, lso.input_index AS l_input_index,
             lso.input_kind AS l_input_kind
         FROM fork_valid AS fv
         LEFT JOIN {schema}.settled_spent_output AS sso
             ON fv.is_valid AND sso.creating_txid = $3 AND sso.output_index = $4
         LEFT JOIN (
             SELECT lso.spending_txid, lso.spending_height, lso.spending_tx_index,
                    lso.input_index, lso.input_kind
             FROM {schema}.live_spent_output AS lso
             JOIN pinned_fork AS pf ON pf.block_hash = lso.block_hash
             WHERE lso.creating_txid = $3 AND lso.output_index = $4
         ) AS lso ON fv.is_valid",
        fork_cte_sql(schema)
    );
    let outpoint = key.outpoint();
    let pinned_height = u32_to_i64(pinned_tip.height.value());
    let pinned_hash = pinned_tip.hash.as_bytes();
    let txid = outpoint.transaction_id.as_bytes();
    let output_index = u32_to_i64(outpoint.output_index);

    let row = query_one_checked(
        txn,
        "reading wallet spent output",
        &sql,
        &[
            (&pinned_height, Type::INT8),
            (&pinned_hash.as_slice(), Type::BYTEA),
            (&txid.as_slice(), Type::BYTEA),
            (&output_index, Type::INT8),
        ],
    )
    .await?;
    let _ = validate_fork_row(&row, schema, expected_network, pinned_tip)?;

    let settled_txid: Option<&[u8]> = row.get("s_txid");
    let live_txid: Option<&[u8]> = row.get("l_txid");
    match (settled_txid, live_txid) {
        (Some(_), Some(_)) => Err(PostgresStoreError::wallet_corrupt(
            "outpoint exists in both settled_spent_output and pinned live_spent_output",
        )),
        (Some(txid_bytes), None) => Ok(Some(decode_physical_spent_row(
            txid_bytes,
            row.get("s_height"),
            row.get("s_tx_index"),
            row.get("s_input_index"),
            row.get("s_input_kind"),
        )?)),
        (None, Some(txid_bytes)) => Ok(Some(decode_physical_spent_row(
            txid_bytes,
            row.get("l_height"),
            row.get("l_tx_index"),
            row.get("l_input_index"),
            row.get("l_input_kind"),
        )?)),
        (None, None) => Ok(None),
    }
}

pub(crate) async fn read_address_transaction_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    key: WalletAddressTransactionKey,
) -> Result<Option<TransactionId>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             satc.entries, satc.entry_count,
             lat.transaction_id
         FROM fork_valid AS fv
         LEFT JOIN LATERAL (
             SELECT satc.entries, satc.entry_count, satc.last_height, satc.last_tx_index
             FROM {schema}.settled_address_tx_chunk AS satc
             WHERE fv.is_valid
               AND $4 <= fv.settled_tip_height
               AND satc.lock_hash = $3
               AND (satc.first_height, satc.first_tx_index) <= ($4, $5)
             ORDER BY satc.first_height DESC, satc.first_tx_index DESC
             LIMIT 1
         ) AS satc ON (satc.last_height, satc.last_tx_index) >= ($4, $5)
         LEFT JOIN (
             SELECT lat.transaction_id
             FROM {schema}.live_address_transaction AS lat
             JOIN pinned_fork AS pf ON pf.block_hash = lat.block_hash
             WHERE lat.lock_hash = $3 AND lat.block_height = $4 AND lat.tx_index_in_block = $5
         ) AS lat ON fv.is_valid AND $4 > fv.settled_tip_height AND $4 <= $1",
        fork_cte_sql(schema)
    );
    let pinned_height = u32_to_i64(pinned_tip.height.value());
    let pinned_hash = pinned_tip.hash.as_bytes();
    let lock_hash = key.lock_hash().as_bytes();
    let block_height = u32_to_i64(key.block_height().value());
    let tx_index = u32_to_i64(key.tx_index_in_block());

    let row = query_one_checked(
        txn,
        "reading wallet address transaction",
        &sql,
        &[
            (&pinned_height, Type::INT8),
            (&pinned_hash.as_slice(), Type::BYTEA),
            (&lock_hash.as_slice(), Type::BYTEA),
            (&block_height, Type::INT8),
            (&tx_index, Type::INT8),
        ],
    )
    .await?;
    let settled_height = validate_fork_row(&row, schema, expected_network, pinned_tip)?;

    if key.block_height() <= settled_height {
        let Some(entries): Option<&[u8]> = row.get("entries") else {
            return Ok(None);
        };
        let entry_count: i16 = row
            .get::<_, Option<i16>>("entry_count")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing chunk entry_count"))?;
        return find_txid_in_chunk(
            entries,
            entry_count,
            key.block_height().value(),
            key.tx_index_in_block(),
        );
    }
    if key.block_height() <= pinned_tip.height {
        let maybe_txid: Option<&[u8]> = row.get("transaction_id");
        return maybe_txid
            .map(|bytes| {
                Ok(TransactionId::from_bytes(slice_to_32(
                    bytes,
                    "transaction_id",
                )?))
            })
            .transpose();
    }
    Ok(None)
}

pub(crate) async fn read_address_balance_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    lock_hash: TransparentLockHash,
) -> Result<Option<WalletAddressBalance>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             (
                 COALESCE((
                     SELECT sab.balance_zat
                     FROM {schema}.settled_address_balance AS sab
                     WHERE fv.is_valid AND sab.lock_hash = $3
                 ), 0)::INT8
                 + COALESCE((
                     SELECT SUM(d.balance_delta)::INT8
                     FROM {schema}.live_address_balance_delta AS d
                     JOIN pinned_fork AS pf ON pf.block_hash = d.block_hash
                     WHERE fv.is_valid AND d.lock_hash = $3
                 ), 0)::INT8
             ) AS net_balance
         FROM fork_valid AS fv",
        fork_cte_sql(schema)
    );
    let pinned_height = u32_to_i64(pinned_tip.height.value());
    let pinned_hash = pinned_tip.hash.as_bytes();
    let lock_bytes = lock_hash.as_bytes();

    let row = query_one_checked(
        txn,
        "reading wallet address balance",
        &sql,
        &[
            (&pinned_height, Type::INT8),
            (&pinned_hash.as_slice(), Type::BYTEA),
            (&lock_bytes.as_slice(), Type::BYTEA),
        ],
    )
    .await?;
    let _ = validate_fork_row(&row, schema, expected_network, pinned_tip)?;
    let net_balance: i64 = row.get("net_balance");
    decode_address_balance(lock_hash, net_balance)
}

pub(crate) async fn read_block_hash_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    height: BlockHeight,
) -> Result<Option<WalletBlockHash>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             sbh.block_hash AS s_hash,
             pf.block_hash AS l_hash
         FROM fork_valid AS fv
         LEFT JOIN {schema}.settled_block_hash AS sbh
             ON fv.is_valid AND $3 <= fv.settled_tip_height AND sbh.height = $3
         LEFT JOIN pinned_fork AS pf
             ON fv.is_valid AND $3 > fv.settled_tip_height AND pf.height = $3",
        fork_cte_sql(schema)
    );
    let pinned_height = u32_to_i64(pinned_tip.height.value());
    let pinned_hash = pinned_tip.hash.as_bytes();
    let query_height = u32_to_i64(height.value());

    let row = query_one_checked(
        txn,
        "reading wallet block hash",
        &sql,
        &[
            (&pinned_height, Type::INT8),
            (&pinned_hash.as_slice(), Type::BYTEA),
            (&query_height, Type::INT8),
        ],
    )
    .await?;
    let _ = validate_fork_row(&row, schema, expected_network, pinned_tip)?;
    let s_hash: Option<&[u8]> = row.get("s_hash");
    let l_hash: Option<&[u8]> = row.get("l_hash");
    let maybe_hash = match (s_hash, l_hash) {
        (Some(_), Some(_)) => {
            return Err(PostgresStoreError::wallet_corrupt(
                "block height exists in both settled_block_hash and pinned_fork",
            ));
        }
        (Some(hash), None) | (None, Some(hash)) => Some(hash),
        (None, None) => None,
    };
    maybe_hash
        .map(|bytes| {
            let block_hash = BlockHash::from_bytes(slice_to_32(bytes, "block_hash")?);
            Ok(WalletBlockHash::new(BlockId::new(height, block_hash)))
        })
        .transpose()
}

pub(crate) async fn read_reorg_undo_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    height: BlockHeight,
) -> Result<Option<WalletReorgUndo>, PostgresStoreError> {
    let Some(header) =
        read_undo_block_header(txn, schema, expected_network, pinned_tip, height).await?
    else {
        return Ok(None);
    };
    let same_block_set: BTreeSet<WalletOutpointKey> =
        header.same_block_created.iter().copied().collect();
    let mut created_outpoints = read_undo_created_outpoints(
        txn,
        schema,
        expected_network,
        pinned_tip,
        &header.block_hash,
    )
    .await?;
    created_outpoints.extend(header.same_block_created);
    created_outpoints.sort_unstable();
    created_outpoints.dedup();

    let ctx = UndoBlockQuery {
        schema,
        expected_network,
        pinned_tip,
        block_hash: &header.block_hash,
        undo_height: height,
    };
    let displaced_outputs = read_undo_displaced_outputs(txn, &ctx, &same_block_set).await?;
    let address_transaction_keys = read_undo_addr_tx_keys(
        txn,
        schema,
        expected_network,
        pinned_tip,
        &header.block_hash,
    )
    .await?;

    Ok(Some(WalletReorgUndo {
        block: BlockId::new(height, BlockHash::from_bytes(header.block_hash)),
        parent_hash: header.parent_hash,
        source_sequence_digest_before: header.digest_before,
        source_sequence_digest_after: header.digest_after,
        created_outpoints,
        displaced_outputs,
        address_transaction_keys,
    }))
}

struct UndoBlockHeader {
    block_hash: [u8; 32],
    parent_hash: BlockHash,
    digest_before: zinder_core::CanonicalBlockFactsSequenceDigest,
    digest_after: zinder_core::CanonicalBlockFactsSequenceDigest,
    same_block_created: Vec<WalletOutpointKey>,
}

struct UndoBlockQuery<'a> {
    schema: &'a str,
    expected_network: Network,
    pinned_tip: BlockId,
    block_hash: &'a [u8; 32],
    undo_height: BlockHeight,
}

async fn read_undo_block_header(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    height: BlockHeight,
) -> Result<Option<UndoBlockHeader>, PostgresStoreError> {
    let header_sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             lb.block_hash, lb.parent_hash,
             lb.source_sequence_digest_before, lb.source_sequence_digest_after,
             lb.same_block_created_outpoints
         FROM fork_valid AS fv
         LEFT JOIN pinned_fork AS pf
             ON fv.is_valid AND pf.height = $3 AND $3 > fv.settled_tip_height
         LEFT JOIN {schema}.live_block AS lb ON lb.block_hash = pf.block_hash",
        fork_cte_sql(schema)
    );
    let pinned_height = u32_to_i64(pinned_tip.height.value());
    let pinned_hash = pinned_tip.hash.as_bytes();
    let query_height = u32_to_i64(height.value());

    let row = query_one_checked(
        txn,
        "reading wallet reorg_undo live_block",
        &header_sql,
        &[
            (&pinned_height, Type::INT8),
            (&pinned_hash.as_slice(), Type::BYTEA),
            (&query_height, Type::INT8),
        ],
    )
    .await?;
    let _ = validate_fork_row(&row, schema, expected_network, pinned_tip)?;

    let Some(block_hash_bytes): Option<&[u8]> = row.get("block_hash") else {
        return Ok(None);
    };
    let block_hash = slice_to_32(block_hash_bytes, "live_block.block_hash")?;
    let parent_hash = BlockHash::from_bytes(slice_to_32(
        row.get::<_, Option<&[u8]>>("parent_hash")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing live_block.parent_hash"))?,
        "live_block.parent_hash",
    )?);
    let digest_before = decode_sequence_digest_42(
        row.get::<_, Option<&[u8]>>("source_sequence_digest_before")
            .ok_or_else(|| {
                PostgresStoreError::wallet_corrupt(
                    "missing live_block.source_sequence_digest_before",
                )
            })?,
        "source_sequence_digest_before",
    )?;
    let digest_after = decode_sequence_digest_42(
        row.get::<_, Option<&[u8]>>("source_sequence_digest_after")
            .ok_or_else(|| {
                PostgresStoreError::wallet_corrupt(
                    "missing live_block.source_sequence_digest_after",
                )
            })?,
        "source_sequence_digest_after",
    )?;
    let same_block_created = decode_outpoint_keys(row.get("same_block_created_outpoints"))?;
    Ok(Some(UndoBlockHeader {
        block_hash,
        parent_hash,
        digest_before,
        digest_after,
        same_block_created,
    }))
}

async fn read_undo_created_outpoints(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    block_hash: &[u8; 32],
) -> Result<Vec<WalletOutpointKey>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             lco.creating_txid, lco.output_index
         FROM fork_valid AS fv
         LEFT JOIN {schema}.live_created_output AS lco
             ON fv.is_valid AND lco.block_hash = $3",
        fork_cte_sql(schema)
    );
    let pinned_height = u32_to_i64(pinned_tip.height.value());
    let pinned_hash = pinned_tip.hash.as_bytes();
    let rows = txn
        .query_typed(
            &sql,
            &[
                (&pinned_height, Type::INT8),
                (&pinned_hash.as_slice(), Type::BYTEA),
                (&block_hash.as_slice(), Type::BYTEA),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading undo created outpoints", &err))?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("undo created outpoints returned zero rows")
    })?;
    let _ = validate_fork_row(first, schema, expected_network, pinned_tip)?;
    let mut keys = Vec::new();
    for row in &rows {
        let Some(txid_bytes): Option<&[u8]> = row.get("creating_txid") else {
            continue;
        };
        let out_idx_raw: i64 = row
            .get::<_, Option<i64>>("output_index")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing output_index"))?;
        let txid = TransactionId::from_bytes(slice_to_32(txid_bytes, "creating_txid")?);
        let out_idx = i64_to_u32(out_idx_raw, "output_index")?;
        keys.push(WalletOutpointKey::new(TransparentOutPoint::new(
            txid, out_idx,
        )));
    }
    Ok(keys)
}

async fn read_undo_displaced_outputs(
    txn: &Transaction<'_>,
    ctx: &UndoBlockQuery<'_>,
    same_block_set: &BTreeSet<WalletOutpointKey>,
) -> Result<Vec<StoredWalletUnspentOutput>, PostgresStoreError> {
    let schema = ctx.schema;
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             lso.creating_txid, lso.output_index,
             suo.encoded_lock AS s_lock, suo.creating_height AS s_height,
             suo.creating_tx_index AS s_tx_index, suo.value_zat AS s_value,
             lco.encoded_lock AS l_lock, lco.creating_height AS l_height,
             lco.creating_tx_index AS l_tx_index, lco.value_zat AS l_value
         FROM fork_valid AS fv
         LEFT JOIN {schema}.live_spent_output AS lso
             ON fv.is_valid AND lso.block_hash = $3
         LEFT JOIN {schema}.settled_unspent_output AS suo
             ON fv.is_valid AND suo.creating_txid = lso.creating_txid
            AND suo.output_index = lso.output_index
         LEFT JOIN (
             SELECT lco.creating_txid, lco.output_index, lco.encoded_lock,
                    lco.creating_height, lco.creating_tx_index, lco.value_zat
             FROM {schema}.live_created_output AS lco
             JOIN pinned_fork AS pf ON pf.block_hash = lco.block_hash
             WHERE lco.creating_height < $4
         ) AS lco ON fv.is_valid
                AND lco.creating_txid = lso.creating_txid
                AND lco.output_index = lso.output_index",
        fork_cte_sql(schema)
    );
    let pinned_height = u32_to_i64(ctx.pinned_tip.height.value());
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let undo_height_i64 = u32_to_i64(ctx.undo_height.value());
    let rows = txn
        .query_typed(
            &sql,
            &[
                (&pinned_height, Type::INT8),
                (&pinned_hash.as_slice(), Type::BYTEA),
                (&ctx.block_hash.as_slice(), Type::BYTEA),
                (&undo_height_i64, Type::INT8),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading undo displaced outputs", &err))?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("undo displaced outputs returned zero rows")
    })?;
    let _ = validate_fork_row(first, schema, ctx.expected_network, ctx.pinned_tip)?;

    let mut displaced = Vec::new();
    for row in &rows {
        if let Some(output) = decode_displaced_output_row(row, same_block_set)? {
            displaced.push(output);
        }
    }
    displaced.sort_unstable_by_key(|output| WalletOutpointKey::new(output.outpoint));
    Ok(displaced)
}

fn decode_displaced_output_row(
    row: &Row,
    same_block_set: &BTreeSet<WalletOutpointKey>,
) -> Result<Option<StoredWalletUnspentOutput>, PostgresStoreError> {
    let Some(txid_bytes): Option<&[u8]> = row.get("creating_txid") else {
        return Ok(None);
    };
    let out_idx_raw: i64 = row
        .get::<_, Option<i64>>("output_index")
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing output_index"))?;
    let outpoint_key = WalletOutpointKey::new(TransparentOutPoint::new(
        TransactionId::from_bytes(slice_to_32(txid_bytes, "creating_txid")?),
        i64_to_u32(out_idx_raw, "output_index")?,
    ));
    if same_block_set.contains(&outpoint_key) {
        return Ok(None);
    }
    let s_lock: Option<&[u8]> = row.get("s_lock");
    let l_lock: Option<&[u8]> = row.get("l_lock");
    let (encoded_lock, prefix) = match (s_lock, l_lock) {
        (Some(_), Some(_)) => {
            return Err(PostgresStoreError::wallet_corrupt(
                "displaced outpoint exists in both settled and live tables",
            ));
        }
        (Some(lock), None) => (lock, "s"),
        (None, Some(lock)) => (lock, "l"),
        (None, None) => {
            return Err(PostgresStoreError::wallet_corrupt(
                "live_spent_output references missing predecessor output",
            ));
        }
    };
    let (h_col, tx_col, val_col) = if prefix == "s" {
        ("s_height", "s_tx_index", "s_value")
    } else {
        ("l_height", "l_tx_index", "l_value")
    };
    let output = decode_physical_unspent_row(PhysicalUnspentRow {
        txid_bytes,
        output_index_raw: out_idx_raw,
        encoded_lock,
        creating_height_raw: row.get::<_, Option<i64>>(h_col).ok_or_else(|| {
            PostgresStoreError::wallet_corrupt("missing displaced creating_height")
        })?,
        creating_tx_index_raw: row
            .get::<_, Option<i64>>(tx_col)
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing displaced tx_index"))?,
        value_zat_raw: row
            .get::<_, Option<i64>>(val_col)
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing displaced value_zat"))?,
    })?;
    Ok(Some(output))
}

async fn read_undo_addr_tx_keys(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    block_hash: &[u8; 32],
) -> Result<Vec<WalletAddressTransactionKey>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             lat.lock_hash, lat.block_height, lat.tx_index_in_block
         FROM fork_valid AS fv
         LEFT JOIN {schema}.live_address_transaction AS lat
             ON fv.is_valid AND lat.block_hash = $3",
        fork_cte_sql(schema)
    );
    let pinned_height = u32_to_i64(pinned_tip.height.value());
    let pinned_hash = pinned_tip.hash.as_bytes();
    let rows = txn
        .query_typed(
            &sql,
            &[
                (&pinned_height, Type::INT8),
                (&pinned_hash.as_slice(), Type::BYTEA),
                (&block_hash.as_slice(), Type::BYTEA),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading undo address transaction keys", &err))?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("undo address transaction keys returned zero rows")
    })?;
    let _ = validate_fork_row(first, schema, expected_network, pinned_tip)?;

    let mut keys = Vec::new();
    for row in &rows {
        let Some(lock_bytes): Option<&[u8]> = row.get("lock_hash") else {
            continue;
        };
        let height_raw: i64 = row
            .get::<_, Option<i64>>("block_height")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing block_height"))?;
        let tx_idx_raw: i64 = row
            .get::<_, Option<i64>>("tx_index_in_block")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing tx_index_in_block"))?;
        let lock_hash = TransparentLockHash::from_bytes(slice_to_32(lock_bytes, "lock_hash")?);
        let height = BlockHeight::new(i64_to_u32(height_raw, "block_height")?);
        let tx_idx = i64_to_u32(tx_idx_raw, "tx_index_in_block")?;
        keys.push(WalletAddressTransactionKey::new(lock_hash, height, tx_idx));
    }
    keys.sort_unstable();
    Ok(keys)
}

pub(crate) async fn reorg_undo_logical_bytes_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
) -> Result<u64, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             pf.height
         FROM fork_valid AS fv
         LEFT JOIN pinned_fork AS pf ON fv.is_valid
         ORDER BY pf.height ASC",
        fork_cte_sql(schema)
    );
    let pinned_height = u32_to_i64(pinned_tip.height.value());
    let pinned_hash = pinned_tip.hash.as_bytes();
    let rows = txn
        .query_typed(
            &sql,
            &[
                (&pinned_height, Type::INT8),
                (&pinned_hash.as_slice(), Type::BYTEA),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("listing pinned live block heights", &err))?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("pinned live block heights returned zero rows")
    })?;
    let _ = validate_fork_row(first, schema, expected_network, pinned_tip)?;

    let mut total = 0_u64;
    for row in &rows {
        let Some(height_raw): Option<i64> = row.get("height") else {
            continue;
        };
        let height = BlockHeight::new(i64_to_u32(height_raw, "live_block.height")?);
        let Some(undo) =
            read_reorg_undo_in_txn(txn, schema, expected_network, pinned_tip, height).await?
        else {
            return Err(PostgresStoreError::wallet_corrupt(format!(
                "missing live_block undo row at pinned height {}",
                height.value()
            )));
        };
        let encoded = undo.encode_value()?;
        let entry_bytes =
            logical_entry_bytes::<PostgresStoreError>(&undo.encode_key(), Some(&encoded)).map_err(
                |err| {
                    PostgresStoreError::wallet_corrupt(format!(
                        "reorg_undo logical byte accounting failed: {err}"
                    ))
                },
            )?;
        total = total.checked_add(entry_bytes).ok_or_else(|| {
            PostgresStoreError::wallet_corrupt("reorg_undo logical byte total overflow")
        })?;
    }
    Ok(total)
}

pub(crate) async fn read_control_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    admitted_control: &WalletStoreControlRecord,
) -> Result<WalletStoreControlRecord, PostgresStoreError> {
    let fork_sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid
         FROM fork_valid AS fv",
        fork_cte_sql(schema)
    );
    let pinned_height = u32_to_i64(pinned_tip.height.value());
    let pinned_hash = pinned_tip.hash.as_bytes();
    let fork_row = query_one_checked(
        txn,
        "verifying wallet_control fork",
        &fork_sql,
        &[
            (&pinned_height, Type::INT8),
            (&pinned_hash.as_slice(), Type::BYTEA),
        ],
    )
    .await?;
    let _ = validate_fork_row(&fork_row, schema, expected_network, pinned_tip)?;

    let WalletProjectionBuildState::Ready(admitted_ready) = &admitted_control.build_state else {
        return Err(PostgresStoreError::StoreNotReady {
            schema: schema.to_owned(),
        });
    };
    if admitted_ready.source_position.tip != pinned_tip {
        return Err(PostgresStoreError::InvalidRequest {
            reason: format!(
                "read_control is only supported at the admitted current tip ({}, {}), not historical pin ({}, {})",
                admitted_ready.source_position.tip.height.value(),
                hex::encode(admitted_ready.source_position.tip.hash.as_bytes()),
                pinned_tip.height.value(),
                hex::encode(pinned_tip.hash.as_bytes()),
            ),
        });
    }

    let ctrl_row = txn
        .query_typed_opt(
            &format!("SELECT * FROM {schema}.wallet_control WHERE id = 1"),
            &[],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading wallet_control", &err))?
        .ok_or_else(|| PostgresStoreError::StoreNotReady {
            schema: schema.to_owned(),
        })?;
    let current = decode_control_row(&ctrl_row, expected_network)?;
    if let WalletProjectionBuildState::Ready(ready) = &current.build_state
        && ready.source_position.tip == pinned_tip
    {
        return Ok(current);
    }
    Ok(admitted_control.clone())
}
