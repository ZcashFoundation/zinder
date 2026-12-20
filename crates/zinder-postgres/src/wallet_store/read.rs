//! Snapshot admission and `REPEATABLE READ READ ONLY` fork-validated reads.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};

use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Row, Transaction};
use zinder_core::{
    BlockHash, BlockHeight, BlockId, Network, TransactionId, TransparentLockHash,
    TransparentOutPoint,
};
use zinder_store::schema_admission::AdmissionRole;
use zinder_wallet_projection::{
    StoredWalletSpentOutput, StoredWalletUnspentOutput, WalletAddressBalance,
    WalletAddressTransactionKey, WalletAddressUnspentOutputKey, WalletBlockHash, WalletOutpointKey,
    WalletProjectionBuildState, WalletReorgUndo, WalletStoreControlRecord,
};

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::wallet_admission::admit_wallet_in_txn;
use crate::wallet_schema::{BUILD_STATE_BUILDING, BUILD_STATE_READY};
use crate::wallet_store::codec::{
    PhysicalUnspentRow, decode_address_balance, decode_control_row, decode_outpoint_keys,
    decode_physical_spent_row, decode_physical_unspent_row, decode_sequence_digest_42,
    find_spend_in_bucket, find_txid_in_chunk, i32_to_u32, i64_to_u32, i64_to_u64,
    output_bucket_i32, slice_to_32, u32_to_i32, u32_to_i64,
};

#[derive(Clone, Debug)]
pub(crate) struct CachedPinnedFork {
    settled_tip_height: i64,
    settled_tip_height_u32: BlockHeight,
    settled_tip_hash: Vec<u8>,
    fork_hashes: Vec<Vec<u8>>,
    height_to_hash: BTreeMap<BlockHeight, [u8; 32]>,
    any_displaced: bool,
}

impl CachedPinnedFork {
    pub(super) fn hash_at(&self, height: BlockHeight) -> Option<&[u8]> {
        self.height_to_hash.get(&height).map(<[u8; 32]>::as_slice)
    }

    pub(super) const fn settled_tip_height(&self) -> BlockHeight {
        self.settled_tip_height_u32
    }

    pub(super) const fn any_displaced(&self) -> bool {
        self.any_displaced
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ExpectedBuildState {
    Ready,
    Building,
}

impl ExpectedBuildState {
    pub(crate) const fn sql_value(self) -> i16 {
        match self {
            Self::Ready => BUILD_STATE_READY,
            Self::Building => BUILD_STATE_BUILDING,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ReadTxnContext<'a> {
    pub(crate) txn: &'a Transaction<'a>,
    pub(crate) schema: &'a str,
    pub(crate) expected_network: Network,
    pub(crate) pinned_tip: BlockId,
    pub(crate) expected_build_state: ExpectedBuildState,
    pub(crate) statement_count: Option<&'a AtomicU64>,
}

impl ReadTxnContext<'_> {
    pub(super) async fn query_typed(
        self,
        operation: &'static str,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<Vec<Row>, PostgresStoreError> {
        if let Some(counter) = self.statement_count {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        self.txn
            .query_typed(sql, params)
            .await
            .map_err(|err| PostgresStoreError::sql(operation, &err))
    }

    pub(super) async fn query_typed_opt(
        self,
        operation: &'static str,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<Option<Row>, PostgresStoreError> {
        if let Some(counter) = self.statement_count {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        self.txn
            .query_typed_opt(sql, params)
            .await
            .map_err(|err| PostgresStoreError::sql(operation, &err))
    }

    pub(super) async fn query_one_checked(
        self,
        operation: &'static str,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<Row, PostgresStoreError> {
        let rows = self.query_typed(operation, sql, params).await?;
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

    pub(super) fn validate_row(self, row: &Row) -> Result<BlockHeight, PostgresStoreError> {
        validate_fork_row(
            row,
            self.schema,
            self.expected_network,
            self.pinned_tip,
            self.expected_build_state,
        )
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ForkQuery<'a> {
    Recursive,
    Cached(&'a CachedPinnedFork),
}

impl ForkQuery<'_> {
    fn cte_sql(self, schema: &str, expected: ExpectedBuildState) -> String {
        match self {
            Self::Recursive => fork_cte_sql(schema, expected),
            Self::Cached(_) => fork_statement_check_sql(schema, expected),
        }
    }

    fn live_block_hash_pred(self, alias: &str) -> String {
        match self {
            Self::Recursive => format!(
                "EXISTS (SELECT 1 FROM pinned_fork AS pf WHERE pf.block_hash = {alias}.block_hash)"
            ),
            Self::Cached(_) => format!("{alias}.block_hash = ANY($3)"),
        }
    }

    const fn next_param(self) -> usize {
        match self {
            Self::Recursive => 3,
            Self::Cached(_) => 6,
        }
    }
}

pub(super) struct ForkPrefixBindings<'a> {
    pub(super) pinned_height: i64,
    pub(super) pinned_hash: &'a [u8],
    pub(super) fork: ForkQuery<'a>,
}

impl ForkPrefixBindings<'_> {
    pub(super) fn push_to<'b>(&'b self, params: &mut Vec<(&'b (dyn ToSql + Sync), Type)>) {
        params.push((&self.pinned_height, Type::INT8));
        params.push((&self.pinned_hash, Type::BYTEA));
        if let ForkQuery::Cached(cached) = self.fork {
            params.push((&cached.fork_hashes, Type::BYTEA_ARRAY));
            params.push((&cached.settled_tip_height, Type::INT8));
            params.push((&cached.settled_tip_hash, Type::BYTEA));
        }
    }
}

fn ctrl_cte_sql(schema: &str) -> String {
    format!(
        "ctrl AS (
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
         )"
    )
}

fn fork_cte_sql(schema: &str, expected: ExpectedBuildState) -> String {
    let ctrl_cte = ctrl_cte_sql(schema);
    let expected_state = expected.sql_value();
    format!(
        "WITH RECURSIVE
         {ctrl_cte},
         pinned_fork AS (
             SELECT lb.block_hash, lb.height, lb.parent_hash, lb.displaced,
                    ctrl.settled_tip_height, ctrl.settled_tip_hash
             FROM {schema}.live_block AS lb
             CROSS JOIN ctrl
             WHERE ctrl.ctrl_id IS NOT NULL
               AND ctrl.build_state = {expected_state}
               AND ctrl.settled_tip_height < $1
               AND lb.block_hash = $2
               AND lb.height = $1
             UNION ALL
             SELECT parent.block_hash, parent.height, parent.parent_hash, parent.displaced,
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
                     AND ctrl.build_state = {expected_state}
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

pub(super) fn fork_statement_check_sql(schema: &str, expected: ExpectedBuildState) -> String {
    let ctrl_cte = ctrl_cte_sql(schema);
    let expected_state = expected.sql_value();
    format!(
        "WITH
         {ctrl_cte},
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
                     AND ctrl.build_state = {expected_state}
                     AND ctrl.settled_tip_height <= $1
                     AND (
                         (
                             ctrl.settled_tip_height = $1
                             AND ctrl.settled_tip_hash = $2
                             AND $4 = $1
                             AND $5 = $2
                             AND cardinality($3::bytea[]) = 0
                         )
                         OR (
                             ctrl.settled_tip_height < $1
                             AND ctrl.settled_tip_height = $4
                             AND ctrl.settled_tip_hash = $5
                             AND cardinality($3::bytea[]) = ($1 - ctrl.settled_tip_height)
                             AND EXISTS (
                                 SELECT 1
                                 FROM {schema}.live_block AS lb
                                 WHERE lb.block_hash = $2 AND lb.height = $1
                             )
                         )
                     )
                 ) AS is_valid
             FROM ctrl
         )"
    )
}

fn validate_fork_row(
    row: &Row,
    schema: &str,
    expected_network: Network,
    pinned_tip: BlockId,
    expected_build_state: ExpectedBuildState,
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
    let encoding_ver: Option<i32> = row.get("value_encoding_version");
    if encoding_ver
        != Some(i32::from(
            crate::wallet_schema::WALLET_VALUE_ENCODING_VERSION,
        ))
    {
        return Err(PostgresStoreError::admission(format!(
            "unsupported wallet value_encoding_version {encoding_ver:?}"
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
    if build_state != Some(expected_build_state.sql_value()) {
        if expected_build_state == ExpectedBuildState::Building
            && build_state == Some(BUILD_STATE_READY)
        {
            return Err(PostgresStoreError::StoreAlreadyReady {
                schema: schema.to_owned(),
            });
        }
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

pub(crate) async fn inspect_wallet_control_state(
    pool: &PostgresClientPool,
    expected_network: Network,
) -> Result<Option<WalletStoreControlRecord>, PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    pool.with_read_transaction("inspecting postgres wallet control state", move |txn| {
        Box::pin(async move {
            let control = read_wallet_control_opt_in_txn(&txn, &schema, expected_network).await?;
            Ok((txn, control))
        })
    })
    .await
}

async fn read_wallet_control_opt_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: Network,
) -> Result<Option<WalletStoreControlRecord>, PostgresStoreError> {
    if !admit_wallet_in_txn(txn, schema, expected_network, AdmissionRole::Reader).await? {
        return Ok(None);
    }

    let Some(row) = txn
        .query_typed_opt(
            &format!("SELECT * FROM {schema}.wallet_control WHERE id = 1"),
            &[],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading wallet_control row", &err))?
    else {
        return Ok(None);
    };

    decode_control_row(&row, expected_network).map(Some)
}

pub(crate) async fn admit_wallet_snapshot(
    pool: &PostgresClientPool,
    expected_network: Network,
    requested_tip: Option<BlockId>,
) -> Result<(WalletStoreControlRecord, BlockId), PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    pool.with_read_transaction("admitting postgres wallet snapshot", move |txn| {
        Box::pin(async move {
            let control = read_wallet_control_opt_in_txn(&txn, &schema, expected_network)
                .await?
                .ok_or_else(|| PostgresStoreError::StoreNotReady {
                    schema: schema.clone(),
                })?;
            let WalletProjectionBuildState::Ready(ready) = &control.build_state else {
                return Err(PostgresStoreError::StoreNotReady { schema });
            };
            let pinned_tip = requested_tip.unwrap_or(ready.source_position.tip);
            let fork_sql = format!(
                "{} SELECT ctrl_present, schema_version, value_encoding_version, \
                        network_id, build_state, settled_tip_height, is_valid \
                 FROM fork_valid",
                fork_cte_sql(&schema, ExpectedBuildState::Ready)
            );
            let pinned_height = u32_to_i64(pinned_tip.height.value());
            let pinned_hash = pinned_tip.hash.as_bytes();
            let ctx = ReadTxnContext {
                txn: &txn,
                schema: &schema,
                expected_network,
                pinned_tip,
                expected_build_state: ExpectedBuildState::Ready,
                statement_count: None,
            };
            let fork_row = ctx
                .query_one_checked(
                    "verifying wallet snapshot fork",
                    &fork_sql,
                    &[
                        (&pinned_height, Type::INT8),
                        (&pinned_hash.as_slice(), Type::BYTEA),
                    ],
                )
                .await?;
            let _ = validate_fork_row(
                &fork_row,
                &schema,
                expected_network,
                pinned_tip,
                ExpectedBuildState::Ready,
            )?;
            Ok((txn, (control, pinned_tip)))
        })
    })
    .await
}

pub(crate) async fn collect_pinned_fork_in_txn(
    ctx: ReadTxnContext<'_>,
) -> Result<CachedPinnedFork, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.settled_tip_hash, fv.is_valid,
             pf.height AS fork_height, pf.block_hash AS fork_hash, pf.displaced AS fork_displaced
         FROM fork_valid AS fv
         LEFT JOIN pinned_fork AS pf ON fv.is_valid
         ORDER BY pf.height ASC",
        fork_cte_sql(ctx.schema, ctx.expected_build_state)
    );
    let pinned_height = u32_to_i64(ctx.pinned_tip.height.value());
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let rows = ctx
        .query_typed(
            "collecting pinned wallet fork",
            &sql,
            &[
                (&pinned_height, Type::INT8),
                (&pinned_hash.as_slice(), Type::BYTEA),
            ],
        )
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("collecting pinned wallet fork returned zero rows")
    })?;
    let settled_height = validate_fork_row(
        first,
        ctx.schema,
        ctx.expected_network,
        ctx.pinned_tip,
        ctx.expected_build_state,
    )?;
    let settled_hash_bytes = slice_to_32(
        first
            .get::<_, Option<&[u8]>>("settled_tip_hash")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing settled_tip_hash"))?,
        "settled_tip_hash",
    )?;
    decode_collected_fork_rows(&rows, ctx.pinned_tip, settled_height, &settled_hash_bytes)
}

fn decode_collected_fork_rows(
    rows: &[Row],
    pinned_tip: BlockId,
    settled_height: BlockHeight,
    settled_hash_bytes: &[u8; 32],
) -> Result<CachedPinnedFork, PostgresStoreError> {
    let expected_len = usize::try_from(pinned_tip.height.value() - settled_height.value())
        .map_err(|_| PostgresStoreError::wallet_corrupt("pinned fork window length overflow"))?;
    let mut fork_hashes = Vec::with_capacity(expected_len);
    let mut height_to_hash = BTreeMap::new();
    let mut expected_height = settled_height.value().saturating_add(1);
    let mut any_displaced = false;

    for row in rows {
        let Some(height_raw): Option<i32> = row.get("fork_height") else {
            continue;
        };
        let height_val = i32_to_u32(height_raw, "live_block.height")?;
        if height_val != expected_height {
            return Err(PostgresStoreError::wallet_corrupt(format!(
                "pinned fork height gap: expected {expected_height}, found {height_val}"
            )));
        }
        let hash_bytes = slice_to_32(
            row.get::<_, Option<&[u8]>>("fork_hash").ok_or_else(|| {
                PostgresStoreError::wallet_corrupt("missing live_block.block_hash")
            })?,
            "live_block.block_hash",
        )?;
        let displaced = row
            .get::<_, Option<bool>>("fork_displaced")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing live_block.displaced"))?;
        any_displaced |= displaced;
        fork_hashes.push(hash_bytes.to_vec());
        height_to_hash.insert(BlockHeight::new(height_val), hash_bytes);
        expected_height = expected_height.saturating_add(1);
    }

    if fork_hashes.len() != expected_len {
        return Err(PostgresStoreError::wallet_corrupt(format!(
            "pinned fork block count {} != expected {expected_len}",
            fork_hashes.len()
        )));
    }

    Ok(CachedPinnedFork {
        settled_tip_height: u32_to_i64(settled_height.value()),
        settled_tip_height_u32: settled_height,
        settled_tip_hash: settled_hash_bytes.to_vec(),
        fork_hashes,
        height_to_hash,
        any_displaced,
    })
}

pub(super) async fn validate_fork_statement_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
) -> Result<(), PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid
         FROM fork_valid AS fv",
        fork_statement_check_sql(ctx.schema, ctx.expected_build_state)
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params = Vec::with_capacity(5);
    prefix.push_to(&mut params);
    let row = ctx
        .query_one_checked("verifying wallet pinned fork", &sql, &params)
        .await?;
    let _ = ctx.validate_row(&row)?;
    Ok(())
}

pub(crate) async fn read_unspent_output_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    key: WalletOutpointKey,
) -> Result<Option<StoredWalletUnspentOutput>, PostgresStoreError> {
    let p_txid = fork.next_param();
    let p_idx = p_txid + 1;
    let spent_pred = fork.live_block_hash_pred("lso");
    let created_pred = fork.live_block_hash_pred("lco");
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             EXISTS (
                 SELECT 1
                 FROM {schema}.live_spent_output AS lso
                 WHERE fv.is_valid AND {spent_pred}
                   AND lso.creating_txid = ${p_txid} AND lso.output_index = ${p_idx}
             ) AS is_spent,
             suo.encoded_lock AS s_lock, suo.creating_height AS s_height,
             suo.creating_tx_index AS s_tx_index, suo.value_zat AS s_value,
             lco.encoded_lock AS l_lock, lco.creating_height AS l_height,
             lco.creating_tx_index AS l_tx_index, lco.value_zat AS l_value
         FROM fork_valid AS fv
         LEFT JOIN {schema}.settled_unspent_output AS suo
             ON fv.is_valid AND suo.creating_txid = ${p_txid} AND suo.output_index = ${p_idx}
         LEFT JOIN (
             SELECT lco.encoded_lock, lco.creating_height, lco.creating_tx_index, lco.value_zat
             FROM {schema}.live_created_output AS lco
             WHERE {created_pred} AND lco.creating_txid = ${p_txid} AND lco.output_index = ${p_idx}
         ) AS lco ON fv.is_valid",
        fork.cte_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let outpoint = key.outpoint();
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let txid = outpoint.transaction_id.as_bytes();
    let txid_slice = txid.as_slice();
    let output_index = u32_to_i32(outpoint.output_index, "output_index")?;
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(7);
    prefix.push_to(&mut params);
    params.push((&txid_slice, Type::BYTEA));
    params.push((&output_index, Type::INT4));

    let row = ctx
        .query_one_checked("reading wallet unspent output", &sql, &params)
        .await?;
    let _ = ctx.validate_row(&row)?;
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
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    key: WalletAddressUnspentOutputKey,
) -> Result<bool, PostgresStoreError> {
    let p_txid = fork.next_param();
    let p_idx = p_txid + 1;
    let p_lock = p_txid + 2;
    let p_height = p_txid + 3;
    let spent_pred = fork.live_block_hash_pred("lso");
    let created_pred = fork.live_block_hash_pred("lco");
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             EXISTS (
                 SELECT 1
                 FROM {schema}.live_spent_output AS lso
                 WHERE fv.is_valid AND {spent_pred}
                   AND lso.creating_txid = ${p_txid} AND lso.output_index = ${p_idx}
             ) AS is_spent,
             EXISTS (
                 SELECT 1
                 FROM {schema}.settled_unspent_output AS suo
                 WHERE fv.is_valid
                   AND suo.creating_txid = ${p_txid}
                   AND suo.output_index = ${p_idx}
                   AND suo.lock_hash = ${p_lock}
                   AND suo.creating_height = ${p_height}
             ) AS has_settled,
             EXISTS (
                 SELECT 1
                 FROM {schema}.live_created_output AS lco
                 WHERE fv.is_valid AND {created_pred}
                   AND lco.creating_txid = ${p_txid}
                   AND lco.output_index = ${p_idx}
                   AND lco.lock_hash = ${p_lock}
                   AND lco.creating_height = ${p_height}
             ) AS has_live
         FROM fork_valid AS fv",
        fork.cte_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let outpoint = key.outpoint();
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let txid = outpoint.transaction_id.as_bytes();
    let txid_slice = txid.as_slice();
    let output_index = u32_to_i32(outpoint.output_index, "output_index")?;
    let lock_hash = key.lock_hash().as_bytes();
    let lock_slice = lock_hash.as_slice();
    let creating_height = u32_to_i32(key.creation_height().value(), "creating_height")?;
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(9);
    prefix.push_to(&mut params);
    params.push((&txid_slice, Type::BYTEA));
    params.push((&output_index, Type::INT4));
    params.push((&lock_slice, Type::BYTEA));
    params.push((&creating_height, Type::INT4));

    let row = ctx
        .query_one_checked("reading wallet address unspent output index", &sql, &params)
        .await?;
    let _ = validate_fork_row(
        &row,
        ctx.schema,
        ctx.expected_network,
        ctx.pinned_tip,
        ctx.expected_build_state,
    )?;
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
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    key: WalletOutpointKey,
) -> Result<Option<StoredWalletSpentOutput>, PostgresStoreError> {
    let p_txid = fork.next_param();
    let p_idx = p_txid + 1;
    let p_bucket = p_txid + 2;
    let spent_pred = fork.live_block_hash_pred("lso");
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             sts.entry_count AS s_entry_count, sts.spends AS s_spends,
             lso.spending_txid AS l_txid, lso.spending_height AS l_height,
             lso.spending_tx_index AS l_tx_index, lso.input_index AS l_input_index,
             lso.input_kind AS l_input_kind
         FROM fork_valid AS fv
         LEFT JOIN {schema}.settled_tx_spends AS sts
             ON fv.is_valid AND sts.creating_txid = ${p_txid} AND sts.output_bucket = ${p_bucket}
         LEFT JOIN (
             SELECT lso.spending_txid, lso.spending_height, lso.spending_tx_index,
                    lso.input_index, lso.input_kind
             FROM {schema}.live_spent_output AS lso
             WHERE {spent_pred} AND lso.creating_txid = ${p_txid} AND lso.output_index = ${p_idx}
         ) AS lso ON fv.is_valid",
        fork.cte_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let outpoint = key.outpoint();
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let txid = outpoint.transaction_id.as_bytes();
    let txid_slice = txid.as_slice();
    let output_index = u32_to_i32(outpoint.output_index, "output_index")?;
    let output_bucket = output_bucket_i32(outpoint.output_index)?;
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(8);
    prefix.push_to(&mut params);
    params.push((&txid_slice, Type::BYTEA));
    params.push((&output_index, Type::INT4));
    params.push((&output_bucket, Type::INT4));

    let row = ctx
        .query_one_checked("reading wallet spent output", &sql, &params)
        .await?;
    let _ = validate_fork_row(
        &row,
        ctx.schema,
        ctx.expected_network,
        ctx.pinned_tip,
        ctx.expected_build_state,
    )?;

    let settled_spent = decode_optional_settled_spend(&row, output_bucket, outpoint.output_index)?;
    let live_txid: Option<&[u8]> = row.get("l_txid");
    match (settled_spent, live_txid) {
        (Some(_), Some(_)) => Err(PostgresStoreError::wallet_corrupt(
            "outpoint exists in both settled_tx_spends and pinned live_spent_output",
        )),
        (Some(spent), None) => Ok(Some(spent)),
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

fn decode_optional_settled_spend(
    row: &Row,
    output_bucket: i32,
    output_index: u32,
) -> Result<Option<StoredWalletSpentOutput>, PostgresStoreError> {
    match (
        row.get::<_, Option<&[u8]>>("s_spends"),
        row.get::<_, Option<i16>>("s_entry_count"),
    ) {
        (Some(spends), Some(count)) => {
            find_spend_in_bucket(spends, count, output_bucket, output_index)
        }
        (None, None) => Ok(None),
        _ => Err(PostgresStoreError::wallet_corrupt(
            "partial settled_tx_spends row columns",
        )),
    }
}

pub(crate) async fn read_address_transaction_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    key: WalletAddressTransactionKey,
) -> Result<Option<TransactionId>, PostgresStoreError> {
    let p_lock = fork.next_param();
    let p_height = p_lock + 1;
    let p_tx_idx = p_lock + 2;
    let lat_pred = fork.live_block_hash_pred("lat");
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
               AND ${p_height} <= fv.settled_tip_height
               AND satc.lock_hash = ${p_lock}
               AND (satc.first_height, satc.first_tx_index) <= (${p_height}, ${p_tx_idx})
             ORDER BY satc.first_height DESC, satc.first_tx_index DESC
             LIMIT 1
         ) AS satc ON (satc.last_height, satc.last_tx_index) >= (${p_height}, ${p_tx_idx})
         LEFT JOIN (
             SELECT lat.transaction_id
             FROM {schema}.live_address_transaction AS lat
             WHERE {lat_pred}
               AND lat.lock_hash = ${p_lock}
               AND lat.block_height = ${p_height}
               AND lat.tx_index_in_block = ${p_tx_idx}
         ) AS lat ON fv.is_valid AND ${p_height} > fv.settled_tip_height AND ${p_height} <= $1",
        fork.cte_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let lock_hash = key.lock_hash().as_bytes();
    let lock_slice = lock_hash.as_slice();
    let block_height = u32_to_i32(key.block_height().value(), "block_height")?;
    let tx_index = u32_to_i32(key.tx_index_in_block(), "tx_index_in_block")?;
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(8);
    prefix.push_to(&mut params);
    params.push((&lock_slice, Type::BYTEA));
    params.push((&block_height, Type::INT4));
    params.push((&tx_index, Type::INT4));

    let row = ctx
        .query_one_checked("reading wallet address transaction", &sql, &params)
        .await?;
    let settled_height = ctx.validate_row(&row)?;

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
    if key.block_height() <= ctx.pinned_tip.height {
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
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    lock_hash: TransparentLockHash,
) -> Result<Option<WalletAddressBalance>, PostgresStoreError> {
    let p_lock = fork.next_param();
    let delta_pred = fork.live_block_hash_pred("d");
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             (
                 COALESCE((
                     SELECT sab.balance_zat
                     FROM {schema}.settled_address_balance AS sab
                     WHERE fv.is_valid AND sab.lock_hash = ${p_lock}
                 ), 0)::INT8
                 + COALESCE((
                     SELECT SUM(d.balance_delta)::INT8
                     FROM {schema}.live_address_balance_delta AS d
                     WHERE fv.is_valid AND {delta_pred} AND d.lock_hash = ${p_lock}
                 ), 0)::INT8
             ) AS net_balance
         FROM fork_valid AS fv",
        fork.cte_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let lock_bytes = lock_hash.as_bytes();
    let lock_slice = lock_bytes.as_slice();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(6);
    prefix.push_to(&mut params);
    params.push((&lock_slice, Type::BYTEA));

    let row = ctx
        .query_one_checked("reading wallet address balance", &sql, &params)
        .await?;
    let _ = validate_fork_row(
        &row,
        ctx.schema,
        ctx.expected_network,
        ctx.pinned_tip,
        ctx.expected_build_state,
    )?;
    let net_balance: i64 = row.get("net_balance");
    decode_address_balance(lock_hash, net_balance)
}

pub(crate) async fn read_block_hash_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    height: BlockHeight,
) -> Result<Option<WalletBlockHash>, PostgresStoreError> {
    let p_height = fork.next_param();
    let p_cand = p_height + 1;
    let live_join = match fork {
        ForkQuery::Recursive => format!(
            "LEFT JOIN pinned_fork AS pf
                 ON fv.is_valid AND ${p_height} > fv.settled_tip_height AND pf.height = ${p_height}"
        ),
        ForkQuery::Cached(_) => format!(
            "LEFT JOIN {schema}.live_block AS pf
                 ON fv.is_valid
                AND ${p_height} > fv.settled_tip_height
                AND ${p_cand}::bytea IS NOT NULL
                AND pf.block_hash = ${p_cand}
                AND pf.height = ${p_height}",
            schema = ctx.schema,
        ),
    };
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             sbh.block_hash AS s_hash,
             pf.block_hash AS l_hash
         FROM fork_valid AS fv
         LEFT JOIN {schema}.settled_block_hash AS sbh
             ON fv.is_valid AND ${p_height} <= fv.settled_tip_height AND sbh.height = ${p_height}
         {live_join}",
        fork.cte_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let query_height = u32_to_i32(height.value(), "height")?;
    let candidate_hash = match fork {
        ForkQuery::Recursive => None,
        ForkQuery::Cached(cached) => cached.hash_at(height),
    };
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(7);
    prefix.push_to(&mut params);
    params.push((&query_height, Type::INT4));
    if matches!(fork, ForkQuery::Cached(_)) {
        params.push((&candidate_hash, Type::BYTEA));
    }

    let row = ctx
        .query_one_checked("reading wallet block hash", &sql, &params)
        .await?;
    let _ = validate_fork_row(
        &row,
        ctx.schema,
        ctx.expected_network,
        ctx.pinned_tip,
        ctx.expected_build_state,
    )?;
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
    ctx: ReadTxnContext<'_>,
    cached_fork: Option<&CachedPinnedFork>,
    height: BlockHeight,
) -> Result<Option<WalletReorgUndo>, PostgresStoreError> {
    let owned_fork;
    let fork = if let Some(fork) = cached_fork {
        fork
    } else {
        owned_fork = collect_pinned_fork_in_txn(ctx).await?;
        &owned_fork
    };
    let Some(header) = read_undo_block_header(ctx, fork, height).await? else {
        return Ok(None);
    };
    let same_block_set: BTreeSet<WalletOutpointKey> =
        header.same_block_created.iter().copied().collect();
    let mut created_outpoints = read_undo_created_outpoints(ctx, fork, &header.block_hash).await?;
    created_outpoints.extend(header.same_block_created);
    created_outpoints.sort_unstable();
    created_outpoints.dedup();

    let displaced_outputs =
        read_undo_displaced_outputs(ctx, fork, &header.block_hash, height, &same_block_set).await?;
    let address_transaction_keys = read_undo_addr_tx_keys(ctx, fork, &header.block_hash).await?;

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
    digest_before: zinder_canonical_facts::CanonicalBlockFactsSequenceDigest,
    digest_after: zinder_canonical_facts::CanonicalBlockFactsSequenceDigest,
    same_block_created: Vec<WalletOutpointKey>,
}

async fn read_undo_block_header(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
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
         LEFT JOIN {schema}.live_block AS lb
             ON fv.is_valid
            AND $6::bytea IS NOT NULL
            AND lb.block_hash = $6
            AND lb.height = $7
            AND $7 > fv.settled_tip_height",
        fork_statement_check_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let candidate_hash = fork.hash_at(height);
    let query_height = u32_to_i32(height.value(), "live_block.height")?;
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params = Vec::with_capacity(7);
    prefix.push_to(&mut params);
    params.push((&candidate_hash, Type::BYTEA));
    params.push((&query_height, Type::INT4));

    let row = ctx
        .query_one_checked("reading wallet reorg_undo live_block", &header_sql, &params)
        .await?;
    let _ = validate_fork_row(
        &row,
        ctx.schema,
        ctx.expected_network,
        ctx.pinned_tip,
        ctx.expected_build_state,
    )?;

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
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    block_hash: &[u8; 32],
) -> Result<Vec<WalletOutpointKey>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             lco.creating_txid, lco.output_index
         FROM fork_valid AS fv
         LEFT JOIN {schema}.live_created_output AS lco
             ON fv.is_valid AND lco.block_hash = $6",
        fork_statement_check_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let block_slice = block_hash.as_slice();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params = Vec::with_capacity(6);
    prefix.push_to(&mut params);
    params.push((&block_slice, Type::BYTEA));

    let rows = ctx
        .query_typed("reading undo created outpoints", &sql, &params)
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("undo created outpoints returned zero rows")
    })?;
    let _ = validate_fork_row(
        first,
        ctx.schema,
        ctx.expected_network,
        ctx.pinned_tip,
        ctx.expected_build_state,
    )?;
    let mut keys = Vec::new();
    for row in &rows {
        let Some(txid_bytes): Option<&[u8]> = row.get("creating_txid") else {
            continue;
        };
        let out_idx_raw: i32 = row
            .get::<_, Option<i32>>("output_index")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing output_index"))?;
        let txid = TransactionId::from_bytes(slice_to_32(txid_bytes, "creating_txid")?);
        let out_idx = i32_to_u32(out_idx_raw, "output_index")?;
        keys.push(WalletOutpointKey::new(TransparentOutPoint::new(
            txid, out_idx,
        )));
    }
    Ok(keys)
}

async fn read_undo_displaced_outputs(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    block_hash: &[u8; 32],
    undo_height: BlockHeight,
    same_block_set: &BTreeSet<WalletOutpointKey>,
) -> Result<Vec<StoredWalletUnspentOutput>, PostgresStoreError> {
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
             ON fv.is_valid AND lso.block_hash = $6
         LEFT JOIN {schema}.settled_unspent_output AS suo
             ON fv.is_valid AND suo.creating_txid = lso.creating_txid
            AND suo.output_index = lso.output_index
         LEFT JOIN (
             SELECT lco.creating_txid, lco.output_index, lco.encoded_lock,
                    lco.creating_height, lco.creating_tx_index, lco.value_zat
             FROM {schema}.live_created_output AS lco
             WHERE lco.block_hash = ANY($3) AND lco.creating_height < $7
         ) AS lco ON fv.is_valid
                AND lco.creating_txid = lso.creating_txid
                AND lco.output_index = lso.output_index",
        fork_statement_check_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let block_slice = block_hash.as_slice();
    let undo_height_i32 = u32_to_i32(undo_height.value(), "undo_height")?;
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params = Vec::with_capacity(7);
    prefix.push_to(&mut params);
    params.push((&block_slice, Type::BYTEA));
    params.push((&undo_height_i32, Type::INT4));

    let rows = ctx
        .query_typed("reading undo displaced outputs", &sql, &params)
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("undo displaced outputs returned zero rows")
    })?;
    let _ = validate_fork_row(
        first,
        ctx.schema,
        ctx.expected_network,
        ctx.pinned_tip,
        ctx.expected_build_state,
    )?;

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
    let out_idx_raw: i32 = row
        .get::<_, Option<i32>>("output_index")
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing output_index"))?;
    let outpoint_key = WalletOutpointKey::new(TransparentOutPoint::new(
        TransactionId::from_bytes(slice_to_32(txid_bytes, "creating_txid")?),
        i32_to_u32(out_idx_raw, "output_index")?,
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
        creating_height_raw: row.get::<_, Option<i32>>(h_col).ok_or_else(|| {
            PostgresStoreError::wallet_corrupt("missing displaced creating_height")
        })?,
        creating_tx_index_raw: row
            .get::<_, Option<i32>>(tx_col)
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing displaced tx_index"))?,
        value_zat_raw: row
            .get::<_, Option<i64>>(val_col)
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing displaced value_zat"))?,
    })?;
    Ok(Some(output))
}

async fn read_undo_addr_tx_keys(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    block_hash: &[u8; 32],
) -> Result<Vec<WalletAddressTransactionKey>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             lat.lock_hash, lat.block_height, lat.tx_index_in_block
         FROM fork_valid AS fv
         LEFT JOIN {schema}.live_address_transaction AS lat
             ON fv.is_valid AND lat.block_hash = $6",
        fork_statement_check_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let block_slice = block_hash.as_slice();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params = Vec::with_capacity(6);
    prefix.push_to(&mut params);
    params.push((&block_slice, Type::BYTEA));

    let rows = ctx
        .query_typed("reading undo address transaction keys", &sql, &params)
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("undo address transaction keys returned zero rows")
    })?;
    let _ = validate_fork_row(
        first,
        ctx.schema,
        ctx.expected_network,
        ctx.pinned_tip,
        ctx.expected_build_state,
    )?;

    let mut keys = Vec::new();
    for row in &rows {
        let Some(lock_bytes): Option<&[u8]> = row.get("lock_hash") else {
            continue;
        };
        let height_raw: i32 = row
            .get::<_, Option<i32>>("block_height")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing block_height"))?;
        let tx_idx_raw: i32 = row
            .get::<_, Option<i32>>("tx_index_in_block")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing tx_index_in_block"))?;
        let lock_hash = TransparentLockHash::from_bytes(slice_to_32(lock_bytes, "lock_hash")?);
        let height = BlockHeight::new(i32_to_u32(height_raw, "block_height")?);
        let tx_idx = i32_to_u32(tx_idx_raw, "tx_index_in_block")?;
        keys.push(WalletAddressTransactionKey::new(lock_hash, height, tx_idx));
    }
    keys.sort_unstable();
    Ok(keys)
}

fn varint_u64_sql(col: &str) -> String {
    format!(
        "CASE
            WHEN {col} < 128 THEN 1::INT8
            WHEN {col} < 16384 THEN 2::INT8
            WHEN {col} < 2097152 THEN 3::INT8
            WHEN {col} < 268435456 THEN 4::INT8
            WHEN {col} < 34359738368 THEN 5::INT8
            WHEN {col} < 4398046511104 THEN 6::INT8
            WHEN {col} < 562949953421312 THEN 7::INT8
            WHEN {col} < 72057594037927936 THEN 8::INT8
            ELSE 9::INT8
        END"
    )
}

fn varint_u32_sql(col: &str) -> String {
    format!(
        "CASE
            WHEN {col} < 128 THEN 1::INT8
            WHEN {col} < 16384 THEN 2::INT8
            WHEN {col} < 2097152 THEN 3::INT8
            WHEN {col} < 268435456 THEN 4::INT8
            ELSE 5::INT8
        END"
    )
}

fn reorg_undo_displaced_cte_sql(schema: &str) -> String {
    let val_varint = varint_u64_sql("value_zat");
    let height_varint = varint_u32_sql("creating_height");
    let tx_idx_varint = varint_u32_sql("creating_tx_index");
    format!(
        "displaced_rows AS (
             SELECT
                 (suo.creating_txid IS NOT NULL AND lco.creating_txid IS NOT NULL) AS dup_predecessor,
                 (suo.creating_txid IS NULL AND lco.creating_txid IS NULL) AS missing_predecessor,
                 COALESCE(octet_length(suo.encoded_lock), octet_length(lco.encoded_lock), 0)::INT8 AS lock_bytes,
                 COALESCE(suo.value_zat, lco.value_zat, 0)::INT8 AS value_zat,
                 COALESCE(suo.creating_height, lco.creating_height, 0)::INT8 AS creating_height,
                 COALESCE(suo.creating_tx_index, lco.creating_tx_index, 0)::INT8 AS creating_tx_index
             FROM {schema}.live_spent_output AS lso
             JOIN fork_blocks AS fb
               ON fb.block_hash = lso.block_hash
             LEFT JOIN {schema}.settled_unspent_output AS suo
               ON suo.creating_txid = lso.creating_txid
              AND suo.output_index = lso.output_index
             LEFT JOIN {schema}.live_created_output AS lco
               ON lco.block_hash = ANY($3)
              AND lco.creating_txid = lso.creating_txid
              AND lco.output_index = lso.output_index
              AND lco.creating_height < fb.height
             WHERE NOT (
                 fb.same_block_created_outpoints IS NOT NULL
                 AND EXISTS (
                     SELECT 1
                     FROM generate_series(0, octet_length(fb.same_block_created_outpoints) / 36 - 1) AS gs(i)
                     WHERE substr(fb.same_block_created_outpoints, gs.i * 36 + 1, 32) = lso.creating_txid
                       AND substr(fb.same_block_created_outpoints, gs.i * 36 + 33, 4) = int4send(lso.output_index)
                 )
             )
         ),
         displaced_totals AS (
             SELECT
                 COALESCE(BOOL_OR(dup_predecessor), FALSE) AS any_dup_predecessor,
                 COALESCE(BOOL_OR(missing_predecessor), FALSE) AS any_missing_predecessor,
                 COALESCE(SUM(
                     40::INT8
                     + lock_bytes
                     + {val_varint}
                     + {height_varint}
                     + {tx_idx_varint}
                 ), 0)::INT8 AS displaced_bytes
             FROM displaced_rows
         )"
    )
}

fn reorg_undo_logical_bytes_sql(schema: &str, expected: ExpectedBuildState) -> String {
    let displaced_cte = reorg_undo_displaced_cte_sql(schema);
    // Exact byte equivalence with WalletReorgUndo::encode_key() + encode_value():
    // 4-byte height key + 160-byte fixed value header = 164 bytes per live_block,
    // plus 36 bytes per created outpoint, 40 bytes per address tx key, and
    // 40 + encoded_unspent_value_bytes per displaced output.
    format!(
        "{},
         fork_blocks AS (
             SELECT
                 lb.block_hash,
                 lb.height,
                 lb.same_block_created_outpoints,
                 (lb.source_sequence_digest_before IS NULL
                     OR lb.source_sequence_digest_after IS NULL) AS missing_digest
             FROM {schema}.live_block AS lb
             CROSS JOIN fork_valid AS fv
             WHERE fv.is_valid AND lb.block_hash = ANY($3)
         ),
         block_totals AS (
             SELECT
                 COUNT(*)::INT8 AS block_count,
                 COALESCE(BOOL_OR(fb.missing_digest), FALSE) AS any_missing_digest,
                 COALESCE(SUM(
                     164::INT8
                     + COALESCE(octet_length(fb.same_block_created_outpoints), 0)::INT8
                 ), 0)::INT8 AS fixed_and_same_block_bytes
             FROM fork_blocks AS fb
         ),
         created_totals AS (
             SELECT (COUNT(*) * 36)::INT8 AS created_bytes
             FROM {schema}.live_created_output AS lco
             CROSS JOIN fork_valid AS fv
             WHERE fv.is_valid AND lco.block_hash = ANY($3)
         ),
         addr_tx_totals AS (
             SELECT (COUNT(*) * 40)::INT8 AS addr_tx_bytes
             FROM {schema}.live_address_transaction AS lat
             CROSS JOIN fork_valid AS fv
             WHERE fv.is_valid AND lat.block_hash = ANY($3)
         ),
         {displaced_cte}
         SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             bt.block_count,
             bt.any_missing_digest,
             dt.any_dup_predecessor,
             dt.any_missing_predecessor,
             (
                 bt.fixed_and_same_block_bytes
                 + ct.created_bytes
                 + at.addr_tx_bytes
                 + dt.displaced_bytes
             )::INT8 AS total_bytes
         FROM fork_valid AS fv
         CROSS JOIN block_totals AS bt
         CROSS JOIN created_totals AS ct
         CROSS JOIN addr_tx_totals AS at
         CROSS JOIN displaced_totals AS dt",
        fork_statement_check_sql(schema, expected)
    )
}

pub(crate) async fn reorg_undo_logical_bytes_in_txn(
    ctx: ReadTxnContext<'_>,
    cached_fork: Option<&CachedPinnedFork>,
) -> Result<u64, PostgresStoreError> {
    let owned_fork;
    let fork = if let Some(fork) = cached_fork {
        fork
    } else {
        owned_fork = collect_pinned_fork_in_txn(ctx).await?;
        &owned_fork
    };
    let sql = reorg_undo_logical_bytes_sql(ctx.schema, ctx.expected_build_state);
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params = Vec::with_capacity(5);
    prefix.push_to(&mut params);

    let row = ctx
        .query_one_checked("computing wallet reorg_undo logical bytes", &sql, &params)
        .await?;
    let _ = validate_fork_row(
        &row,
        ctx.schema,
        ctx.expected_network,
        ctx.pinned_tip,
        ctx.expected_build_state,
    )?;

    let block_count = i64_to_u64(row.get::<_, i64>("block_count"), "live_block count")?;
    let expected_blocks = u64::try_from(fork.fork_hashes.len())
        .map_err(|_| PostgresStoreError::wallet_corrupt("fork length overflow"))?;
    if block_count != expected_blocks {
        return Err(PostgresStoreError::wallet_corrupt(format!(
            "reorg_undo aggregate block_count {block_count} != expected {expected_blocks}"
        )));
    }
    if row.get::<_, bool>("any_missing_digest") {
        return Err(PostgresStoreError::wallet_corrupt(
            "missing live_block source_sequence_digest",
        ));
    }
    if row.get::<_, bool>("any_dup_predecessor") {
        return Err(PostgresStoreError::wallet_corrupt(
            "displaced outpoint exists in both settled and live tables",
        ));
    }
    if row.get::<_, bool>("any_missing_predecessor") {
        return Err(PostgresStoreError::wallet_corrupt(
            "live_spent_output references missing predecessor output",
        ));
    }
    i64_to_u64(row.get::<_, i64>("total_bytes"), "reorg_undo_logical_bytes")
}

pub(crate) async fn read_control_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    admitted_control: &WalletStoreControlRecord,
) -> Result<WalletStoreControlRecord, PostgresStoreError> {
    let fork_sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid
         FROM fork_valid AS fv",
        fork.cte_sql(ctx.schema, ctx.expected_build_state)
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(5);
    prefix.push_to(&mut params);

    let fork_row = ctx
        .query_one_checked("verifying wallet_control fork", &fork_sql, &params)
        .await?;
    let _ = validate_fork_row(
        &fork_row,
        ctx.schema,
        ctx.expected_network,
        ctx.pinned_tip,
        ctx.expected_build_state,
    )?;

    if ctx.expected_build_state == ExpectedBuildState::Ready {
        let WalletProjectionBuildState::Ready(admitted_ready) = &admitted_control.build_state
        else {
            return Err(PostgresStoreError::StoreNotReady {
                schema: ctx.schema.to_owned(),
            });
        };
        if admitted_ready.source_position.tip != ctx.pinned_tip {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "read_control is only supported at the admitted current tip ({}, {}), not historical pin ({}, {})",
                    admitted_ready.source_position.tip.height.value(),
                    hex::encode(admitted_ready.source_position.tip.hash.as_bytes()),
                    ctx.pinned_tip.height.value(),
                    hex::encode(ctx.pinned_tip.hash.as_bytes()),
                ),
            });
        }
    }

    let ctrl_row = ctx
        .query_typed_opt(
            "reading wallet_control",
            &format!(
                "SELECT * FROM {schema}.wallet_control WHERE id = 1",
                schema = ctx.schema
            ),
            &[],
        )
        .await?
        .ok_or_else(|| PostgresStoreError::StoreNotReady {
            schema: ctx.schema.to_owned(),
        })?;
    let current = decode_control_row(&ctrl_row, ctx.expected_network)?;
    if ctx.expected_build_state == ExpectedBuildState::Building {
        return Ok(current);
    }
    if let WalletProjectionBuildState::Ready(ready) = &current.build_state
        && ready.source_position.tip == ctx.pinned_tip
    {
        return Ok(current);
    }
    Ok(admitted_control.clone())
}

fn deduplicate_preserving_order<K: Ord + Copy>(keys: &[K]) -> (Vec<K>, Vec<usize>) {
    let mut unique = Vec::with_capacity(keys.len());
    let mut index_map = BTreeMap::new();
    let mut order = Vec::with_capacity(keys.len());
    for &key in keys {
        let idx = *index_map.entry(key).or_insert_with(|| {
            let next = unique.len();
            unique.push(key);
            next
        });
        order.push(idx);
    }
    (unique, order)
}

fn expand_ordered<T: Clone>(
    unique_outcomes: &[T],
    order: &[usize],
    operation: &'static str,
) -> Result<Vec<T>, PostgresStoreError> {
    let mut out = Vec::with_capacity(order.len());
    for &idx in order {
        let entry = unique_outcomes.get(idx).cloned().ok_or_else(|| {
            PostgresStoreError::wallet_corrupt(format!("{operation} missing deduplicated index"))
        })?;
        out.push(entry);
    }
    Ok(out)
}

fn validate_ordinality_batch(
    ctx: ReadTxnContext<'_>,
    rows: &[Row],
    expected_len: usize,
    operation: &'static str,
) -> Result<BlockHeight, PostgresStoreError> {
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt(format!("{operation} returned zero rows"))
    })?;
    let settled_height = ctx.validate_row(first)?;
    if rows.len() != expected_len {
        return Err(PostgresStoreError::wallet_corrupt(format!(
            "{operation} returned {} rows for {expected_len} unique keys along pinned fork",
            rows.len()
        )));
    }
    for (idx, row) in rows.iter().enumerate() {
        let expected_ord = i64::try_from(idx + 1).map_err(|_| {
            PostgresStoreError::wallet_corrupt(format!("{operation} ordinality overflow"))
        })?;
        let observed_ord: Option<i64> = row.get("ord");
        if observed_ord != Some(expected_ord) {
            return Err(PostgresStoreError::wallet_corrupt(format!(
                "{operation} ordinality mismatch: expected {expected_ord}, got {observed_ord:?}"
            )));
        }
    }
    Ok(settled_height)
}

pub(crate) async fn read_unspent_outputs_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    keys: &[WalletOutpointKey],
) -> Result<Vec<Option<StoredWalletUnspentOutput>>, PostgresStoreError> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let (unique, order) = deduplicate_preserving_order(keys);
    let sql = batched_unspent_outputs_sql(ctx.schema, fork, ctx.expected_build_state);
    let txids: Vec<[u8; 32]> = unique
        .iter()
        .map(|k| k.outpoint().transaction_id.as_bytes())
        .collect();
    let txid_slices: Vec<&[u8]> = txids.iter().map(<[u8; 32]>::as_slice).collect();
    let idxs: Vec<i32> = unique
        .iter()
        .map(|k| u32_to_i32(k.outpoint().output_index, "output_index"))
        .collect::<Result<_, _>>()?;
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(7);
    prefix.push_to(&mut params);
    params.push((&txid_slices, Type::BYTEA_ARRAY));
    params.push((&idxs, Type::INT4_ARRAY));

    let rows = ctx
        .query_typed("reading wallet unspent outputs", &sql, &params)
        .await?;
    let _ = validate_ordinality_batch(ctx, &rows, unique.len(), "reading wallet unspent outputs")?;
    let mut decoded = Vec::with_capacity(unique.len());
    for ((txid, &output_index), row) in txids.iter().zip(&idxs).zip(&rows) {
        decoded.push(decode_batched_unspent_row(row, txid, output_index)?);
    }
    expand_ordered(&decoded, &order, "reading wallet unspent outputs")
}

fn batched_unspent_outputs_sql(
    schema: &str,
    fork: ForkQuery<'_>,
    expected: ExpectedBuildState,
) -> String {
    let p_txids = fork.next_param();
    let p_idxs = p_txids + 1;
    let spent_pred = fork.live_block_hash_pred("lso");
    let created_pred = fork.live_block_hash_pred("lco");
    format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             req.ord,
             EXISTS (
                 SELECT 1
                 FROM {schema}.live_spent_output AS lso
                 WHERE fv.is_valid AND {spent_pred}
                   AND lso.creating_txid = req.creating_txid
                   AND lso.output_index = req.output_index
             ) AS is_spent,
             suo.encoded_lock AS s_lock, suo.creating_height AS s_height,
             suo.creating_tx_index AS s_tx_index, suo.value_zat AS s_value,
             lco.encoded_lock AS l_lock, lco.creating_height AS l_height,
             lco.creating_tx_index AS l_tx_index, lco.value_zat AS l_value
         FROM fork_valid AS fv
         LEFT JOIN unnest(${p_txids}::bytea[], ${p_idxs}::int4[]) WITH ORDINALITY
             AS req(creating_txid, output_index, ord) ON fv.is_valid
         LEFT JOIN {schema}.settled_unspent_output AS suo
             ON fv.is_valid AND suo.creating_txid = req.creating_txid AND suo.output_index = req.output_index
         LEFT JOIN {schema}.live_created_output AS lco
             ON fv.is_valid AND {created_pred}
            AND lco.creating_txid = req.creating_txid AND lco.output_index = req.output_index
         ORDER BY req.ord ASC NULLS LAST",
        fork.cte_sql(schema, expected),
    )
}

fn decode_batched_unspent_row(
    row: &Row,
    txid: &[u8; 32],
    output_index: i32,
) -> Result<Option<StoredWalletUnspentOutput>, PostgresStoreError> {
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
            txid_bytes: txid,
            output_index_raw: output_index,
            encoded_lock: lock,
            creating_height_raw: row
                .get::<_, Option<i32>>("s_height")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing s_height"))?,
            creating_tx_index_raw: row
                .get::<_, Option<i32>>("s_tx_index")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing s_tx_index"))?,
            value_zat_raw: row
                .get::<_, Option<i64>>("s_value")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing s_value"))?,
        })?)),
        (None, Some(lock)) => Ok(Some(decode_physical_unspent_row(PhysicalUnspentRow {
            txid_bytes: txid,
            output_index_raw: output_index,
            encoded_lock: lock,
            creating_height_raw: row
                .get::<_, Option<i32>>("l_height")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing l_height"))?,
            creating_tx_index_raw: row
                .get::<_, Option<i32>>("l_tx_index")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing l_tx_index"))?,
            value_zat_raw: row
                .get::<_, Option<i64>>("l_value")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing l_value"))?,
        })?)),
        (None, None) => Ok(None),
    }
}

pub(crate) async fn read_unspent_outputs_by_address_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    keys: &[WalletAddressUnspentOutputKey],
) -> Result<Vec<bool>, PostgresStoreError> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let (unique, order) = deduplicate_preserving_order(keys);
    let sql = batched_unspent_by_address_sql(ctx.schema, fork, ctx.expected_build_state);
    let txids: Vec<[u8; 32]> = unique
        .iter()
        .map(|k| k.outpoint().transaction_id.as_bytes())
        .collect();
    let txid_slices: Vec<&[u8]> = txids.iter().map(<[u8; 32]>::as_slice).collect();
    let idxs: Vec<i32> = unique
        .iter()
        .map(|k| u32_to_i32(k.outpoint().output_index, "output_index"))
        .collect::<Result<_, _>>()?;
    let locks: Vec<[u8; 32]> = unique.iter().map(|k| k.lock_hash().as_bytes()).collect();
    let lock_slices: Vec<&[u8]> = locks.iter().map(<[u8; 32]>::as_slice).collect();
    let heights: Vec<i32> = unique
        .iter()
        .map(|k| u32_to_i32(k.creation_height().value(), "creating_height"))
        .collect::<Result<_, _>>()?;
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(9);
    prefix.push_to(&mut params);
    params.push((&txid_slices, Type::BYTEA_ARRAY));
    params.push((&idxs, Type::INT4_ARRAY));
    params.push((&lock_slices, Type::BYTEA_ARRAY));
    params.push((&heights, Type::INT4_ARRAY));

    let rows = ctx
        .query_typed(
            "reading wallet address unspent output indexes",
            &sql,
            &params,
        )
        .await?;
    let _ = validate_ordinality_batch(
        ctx,
        &rows,
        unique.len(),
        "reading wallet address unspent output indexes",
    )?;
    let mut decoded = Vec::with_capacity(unique.len());
    for row in &rows {
        let is_spent: bool = row.get("is_spent");
        let has_settled: bool = row.get("has_settled");
        let has_live: bool = row.get("has_live");
        if has_settled && has_live {
            return Err(PostgresStoreError::wallet_corrupt(
                "address unspent outpoint exists in both settled and live tables",
            ));
        }
        decoded.push(!is_spent && (has_settled || has_live));
    }
    expand_ordered(
        &decoded,
        &order,
        "reading wallet address unspent output indexes",
    )
}

fn batched_unspent_by_address_sql(
    schema: &str,
    fork: ForkQuery<'_>,
    expected: ExpectedBuildState,
) -> String {
    let p_txids = fork.next_param();
    let p_idxs = p_txids + 1;
    let p_locks = p_txids + 2;
    let p_heights = p_txids + 3;
    let spent_pred = fork.live_block_hash_pred("lso");
    let created_pred = fork.live_block_hash_pred("lco");
    format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             req.ord,
             EXISTS (
                 SELECT 1
                 FROM {schema}.live_spent_output AS lso
                 WHERE fv.is_valid AND {spent_pred}
                   AND lso.creating_txid = req.creating_txid
                   AND lso.output_index = req.output_index
             ) AS is_spent,
             EXISTS (
                 SELECT 1
                 FROM {schema}.settled_unspent_output AS suo
                 WHERE fv.is_valid
                   AND suo.creating_txid = req.creating_txid
                   AND suo.output_index = req.output_index
                   AND suo.lock_hash = req.lock_hash
                   AND suo.creating_height = req.creating_height
             ) AS has_settled,
             EXISTS (
                 SELECT 1
                 FROM {schema}.live_created_output AS lco
                 WHERE fv.is_valid AND {created_pred}
                   AND lco.creating_txid = req.creating_txid
                   AND lco.output_index = req.output_index
                   AND lco.lock_hash = req.lock_hash
                   AND lco.creating_height = req.creating_height
             ) AS has_live
         FROM fork_valid AS fv
         LEFT JOIN unnest(
             ${p_txids}::bytea[], ${p_idxs}::int4[], ${p_locks}::bytea[], ${p_heights}::int4[]
         ) WITH ORDINALITY AS req(creating_txid, output_index, lock_hash, creating_height, ord)
             ON fv.is_valid
         ORDER BY req.ord ASC NULLS LAST",
        fork.cte_sql(schema, expected),
    )
}

pub(crate) async fn read_spent_outputs_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    keys: &[WalletOutpointKey],
) -> Result<Vec<Option<StoredWalletSpentOutput>>, PostgresStoreError> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let (unique, order) = deduplicate_preserving_order(keys);
    let sql = batched_spent_outputs_sql(ctx.schema, fork, ctx.expected_build_state);
    let txids: Vec<[u8; 32]> = unique
        .iter()
        .map(|k| k.outpoint().transaction_id.as_bytes())
        .collect();
    let txid_slices: Vec<&[u8]> = txids.iter().map(<[u8; 32]>::as_slice).collect();
    let idxs: Vec<i32> = unique
        .iter()
        .map(|k| u32_to_i32(k.outpoint().output_index, "output_index"))
        .collect::<Result<_, _>>()?;
    let buckets: Vec<i32> = unique
        .iter()
        .map(|k| output_bucket_i32(k.outpoint().output_index))
        .collect::<Result<_, _>>()?;
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(8);
    prefix.push_to(&mut params);
    params.push((&txid_slices, Type::BYTEA_ARRAY));
    params.push((&idxs, Type::INT4_ARRAY));
    params.push((&buckets, Type::INT4_ARRAY));

    let rows = ctx
        .query_typed("reading wallet spent outputs", &sql, &params)
        .await?;
    let _ = validate_ordinality_batch(ctx, &rows, unique.len(), "reading wallet spent outputs")?;
    let mut decoded = Vec::with_capacity(unique.len());
    for ((key, &bucket), row) in unique.iter().zip(&buckets).zip(&rows) {
        decoded.push(decode_batched_spent_row(
            row,
            bucket,
            key.outpoint().output_index,
        )?);
    }
    expand_ordered(&decoded, &order, "reading wallet spent outputs")
}

fn batched_spent_outputs_sql(
    schema: &str,
    fork: ForkQuery<'_>,
    expected: ExpectedBuildState,
) -> String {
    let p_txids = fork.next_param();
    let p_idxs = p_txids + 1;
    let p_buckets = p_txids + 2;
    let spent_pred = fork.live_block_hash_pred("lso");
    format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             req.ord,
             sts.entry_count AS s_entry_count, sts.spends AS s_spends,
             lso.spending_txid AS l_txid, lso.spending_height AS l_height,
             lso.spending_tx_index AS l_tx_index, lso.input_index AS l_input_index,
             lso.input_kind AS l_input_kind
         FROM fork_valid AS fv
         LEFT JOIN unnest(${p_txids}::bytea[], ${p_idxs}::int4[], ${p_buckets}::int4[]) WITH ORDINALITY
             AS req(creating_txid, output_index, output_bucket, ord) ON fv.is_valid
         LEFT JOIN {schema}.settled_tx_spends AS sts
             ON fv.is_valid AND sts.creating_txid = req.creating_txid AND sts.output_bucket = req.output_bucket
         LEFT JOIN {schema}.live_spent_output AS lso
             ON fv.is_valid AND {spent_pred}
            AND lso.creating_txid = req.creating_txid AND lso.output_index = req.output_index
         ORDER BY req.ord ASC NULLS LAST",
        fork.cte_sql(schema, expected),
    )
}

fn decode_batched_spent_row(
    row: &Row,
    output_bucket: i32,
    output_index: u32,
) -> Result<Option<StoredWalletSpentOutput>, PostgresStoreError> {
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
    let live_txid: Option<&[u8]> = row.get("l_txid");
    match (settled_spent, live_txid) {
        (Some(_), Some(_)) => Err(PostgresStoreError::wallet_corrupt(
            "outpoint exists in both settled_tx_spends and pinned live_spent_output",
        )),
        (Some(spent), None) => Ok(Some(spent)),
        (None, Some(txid_bytes)) => Ok(Some(decode_physical_spent_row(
            txid_bytes,
            row.get::<_, Option<i32>>("l_height")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing l_height"))?,
            row.get::<_, Option<i32>>("l_tx_index")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing l_tx_index"))?,
            row.get::<_, Option<i32>>("l_input_index")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing l_input_index"))?,
            row.get::<_, Option<i16>>("l_input_kind")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing l_input_kind"))?,
        )?)),
        (None, None) => Ok(None),
    }
}

pub(crate) async fn read_address_transactions_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    keys: &[WalletAddressTransactionKey],
) -> Result<Vec<Option<TransactionId>>, PostgresStoreError> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let (unique, order) = deduplicate_preserving_order(keys);
    let sql = batched_address_transactions_sql(ctx.schema, fork, ctx.expected_build_state);
    let locks: Vec<[u8; 32]> = unique.iter().map(|k| k.lock_hash().as_bytes()).collect();
    let lock_slices: Vec<&[u8]> = locks.iter().map(<[u8; 32]>::as_slice).collect();
    let heights: Vec<i32> = unique
        .iter()
        .map(|k| u32_to_i32(k.block_height().value(), "block_height"))
        .collect::<Result<_, _>>()?;
    let tx_idxs: Vec<i32> = unique
        .iter()
        .map(|k| u32_to_i32(k.tx_index_in_block(), "tx_index_in_block"))
        .collect::<Result<_, _>>()?;
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(8);
    prefix.push_to(&mut params);
    params.push((&lock_slices, Type::BYTEA_ARRAY));
    params.push((&heights, Type::INT4_ARRAY));
    params.push((&tx_idxs, Type::INT4_ARRAY));

    let rows = ctx
        .query_typed("reading wallet address transactions", &sql, &params)
        .await?;
    let settled_height = validate_ordinality_batch(
        ctx,
        &rows,
        unique.len(),
        "reading wallet address transactions",
    )?;
    let mut decoded = Vec::with_capacity(unique.len());
    for (&key, row) in unique.iter().zip(&rows) {
        decoded.push(decode_batched_addr_tx_row(
            row,
            key,
            settled_height,
            ctx.pinned_tip.height,
        )?);
    }
    expand_ordered(&decoded, &order, "reading wallet address transactions")
}

fn batched_address_transactions_sql(
    schema: &str,
    fork: ForkQuery<'_>,
    expected: ExpectedBuildState,
) -> String {
    let p_locks = fork.next_param();
    let p_heights = p_locks + 1;
    let p_tx_idxs = p_locks + 2;
    let lat_pred = fork.live_block_hash_pred("lat");
    format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             req.ord,
             satc.entries, satc.entry_count,
             lat.transaction_id
         FROM fork_valid AS fv
         LEFT JOIN unnest(${p_locks}::bytea[], ${p_heights}::int4[], ${p_tx_idxs}::int4[])
             WITH ORDINALITY AS req(lock_hash, block_height, tx_index_in_block, ord)
             ON fv.is_valid
         LEFT JOIN LATERAL (
             SELECT satc.entries, satc.entry_count, satc.last_height, satc.last_tx_index
             FROM {schema}.settled_address_tx_chunk AS satc
             WHERE fv.is_valid
               AND req.block_height <= fv.settled_tip_height
               AND satc.lock_hash = req.lock_hash
               AND (satc.first_height, satc.first_tx_index) <= (req.block_height, req.tx_index_in_block)
             ORDER BY satc.first_height DESC, satc.first_tx_index DESC
             LIMIT 1
         ) AS satc ON (satc.last_height, satc.last_tx_index) >= (req.block_height, req.tx_index_in_block)
         LEFT JOIN {schema}.live_address_transaction AS lat
             ON fv.is_valid
            AND req.block_height > fv.settled_tip_height
            AND req.block_height <= $1
            AND {lat_pred}
            AND lat.lock_hash = req.lock_hash
            AND lat.block_height = req.block_height
            AND lat.tx_index_in_block = req.tx_index_in_block
         ORDER BY req.ord ASC NULLS LAST",
        fork.cte_sql(schema, expected),
    )
}

fn decode_batched_addr_tx_row(
    row: &Row,
    key: WalletAddressTransactionKey,
    settled_height: BlockHeight,
    pinned_height: BlockHeight,
) -> Result<Option<TransactionId>, PostgresStoreError> {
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
    if key.block_height() <= pinned_height {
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

pub(crate) async fn read_address_balances_vec_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    addresses: &[TransparentLockHash],
) -> Result<Vec<Option<WalletAddressBalance>>, PostgresStoreError> {
    if addresses.is_empty() {
        return Ok(Vec::new());
    }
    let (unique, order) = deduplicate_preserving_order(addresses);
    let sql = batched_address_balances_sql(ctx.schema, fork, ctx.expected_build_state);
    let locks: Vec<[u8; 32]> = unique.iter().map(|a| a.as_bytes()).collect();
    let lock_slices: Vec<&[u8]> = locks.iter().map(<[u8; 32]>::as_slice).collect();
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(6);
    prefix.push_to(&mut params);
    params.push((&lock_slices, Type::BYTEA_ARRAY));

    let rows = ctx
        .query_typed("reading wallet address balances", &sql, &params)
        .await?;
    let _ = validate_ordinality_batch(ctx, &rows, unique.len(), "reading wallet address balances")?;
    let mut decoded = Vec::with_capacity(unique.len());
    for (&lock_hash, row) in unique.iter().zip(&rows) {
        let net_balance: i64 = row
            .get::<_, Option<i64>>("net_balance")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing net_balance"))?;
        decoded.push(decode_address_balance(lock_hash, net_balance)?);
    }
    expand_ordered(&decoded, &order, "reading wallet address balances")
}

fn batched_address_balances_sql(
    schema: &str,
    fork: ForkQuery<'_>,
    expected: ExpectedBuildState,
) -> String {
    let p_locks = fork.next_param();
    let delta_pred = fork.live_block_hash_pred("d");
    format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             req.ord,
             (
                 COALESCE(sab.balance_zat, 0)::INT8
                 + COALESCE(deltas.delta_sum, 0)::INT8
             ) AS net_balance
         FROM fork_valid AS fv
         LEFT JOIN unnest(${p_locks}::bytea[]) WITH ORDINALITY AS req(lock_hash, ord) ON fv.is_valid
         LEFT JOIN {schema}.settled_address_balance AS sab
             ON sab.lock_hash = req.lock_hash
         LEFT JOIN (
             SELECT d.lock_hash, SUM(d.balance_delta)::INT8 AS delta_sum
             FROM {schema}.live_address_balance_delta AS d
             WHERE {delta_pred}
               AND d.lock_hash = ANY(${p_locks}::bytea[])
             GROUP BY d.lock_hash
         ) AS deltas ON deltas.lock_hash = req.lock_hash
         ORDER BY req.ord ASC NULLS LAST",
        fork.cte_sql(schema, expected),
    )
}

pub(crate) async fn read_block_hashes_in_txn(
    ctx: ReadTxnContext<'_>,
    fork: ForkQuery<'_>,
    heights: &[BlockHeight],
) -> Result<Vec<Option<WalletBlockHash>>, PostgresStoreError> {
    if heights.is_empty() {
        return Ok(Vec::new());
    }
    let (unique, order) = deduplicate_preserving_order(heights);
    let sql = batched_block_hashes_sql(ctx.schema, fork, ctx.expected_build_state);
    let query_heights: Vec<i32> = unique
        .iter()
        .map(|h| u32_to_i32(h.value(), "height"))
        .collect::<Result<_, _>>()?;
    let cand_hashes: Vec<Option<&[u8]>> = match fork {
        ForkQuery::Recursive => Vec::new(),
        ForkQuery::Cached(cached) => unique.iter().map(|&h| cached.hash_at(h)).collect(),
    };
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork,
    };
    let mut params = Vec::with_capacity(7);
    prefix.push_to(&mut params);
    params.push((&query_heights, Type::INT4_ARRAY));
    if matches!(fork, ForkQuery::Cached(_)) {
        params.push((&cand_hashes, Type::BYTEA_ARRAY));
    }

    let rows = ctx
        .query_typed("reading wallet block hashes", &sql, &params)
        .await?;
    let _ = validate_ordinality_batch(ctx, &rows, unique.len(), "reading wallet block hashes")?;
    let mut decoded = Vec::with_capacity(unique.len());
    for (&height, row) in unique.iter().zip(&rows) {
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
        let block_hash_entry = maybe_hash
            .map(|bytes| {
                let block_hash = BlockHash::from_bytes(slice_to_32(bytes, "block_hash")?);
                Ok::<_, PostgresStoreError>(WalletBlockHash::new(BlockId::new(height, block_hash)))
            })
            .transpose()?;
        decoded.push(block_hash_entry);
    }
    expand_ordered(&decoded, &order, "reading wallet block hashes")
}

fn batched_block_hashes_sql(
    schema: &str,
    fork: ForkQuery<'_>,
    expected: ExpectedBuildState,
) -> String {
    let p_heights = fork.next_param();
    let p_cand = p_heights + 1;
    let (unnest_clause, live_join) = match fork {
        ForkQuery::Recursive => (
            format!(
                "LEFT JOIN unnest(${p_heights}::int4[]) WITH ORDINALITY AS req(height, ord) ON fv.is_valid"
            ),
            "LEFT JOIN pinned_fork AS pf
                 ON fv.is_valid AND req.height > fv.settled_tip_height AND pf.height = req.height"
                .to_owned(),
        ),
        ForkQuery::Cached(_) => (
            format!(
                "LEFT JOIN unnest(${p_heights}::int4[], ${p_cand}::bytea[]) WITH ORDINALITY AS req(height, cand_hash, ord) ON fv.is_valid"
            ),
            format!(
                "LEFT JOIN {schema}.live_block AS pf
                 ON fv.is_valid
                AND req.height > fv.settled_tip_height
                AND req.cand_hash IS NOT NULL
                AND pf.block_hash = req.cand_hash
                AND pf.height = req.height"
            ),
        ),
    };
    format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             req.ord,
             sbh.block_hash AS s_hash,
             pf.block_hash AS l_hash
         FROM fork_valid AS fv
         {unnest_clause}
         LEFT JOIN {schema}.settled_block_hash AS sbh
             ON fv.is_valid AND req.height <= fv.settled_tip_height AND sbh.height = req.height
         {live_join}
         ORDER BY req.ord ASC NULLS LAST",
        fork.cte_sql(schema, expected),
    )
}

pub(crate) async fn read_reorg_undos_in_txn(
    ctx: ReadTxnContext<'_>,
    cached_fork: Option<&CachedPinnedFork>,
    heights: &[BlockHeight],
) -> Result<Vec<Option<WalletReorgUndo>>, PostgresStoreError> {
    if heights.is_empty() {
        return Ok(Vec::new());
    }
    let (unique, order) = deduplicate_preserving_order(heights);
    let owned_fork;
    let fork = if let Some(fork) = cached_fork {
        fork
    } else {
        owned_fork = collect_pinned_fork_in_txn(ctx).await?;
        &owned_fork
    };

    let headers = read_undo_block_headers_batch(ctx, fork, &unique).await?;
    let mut block_hashes = Vec::new();
    let mut undo_heights = Vec::new();
    let mut same_block_sets = BTreeMap::new();
    for (&height, maybe_header) in unique.iter().zip(&headers) {
        if let Some(header) = maybe_header {
            block_hashes.push(header.block_hash);
            undo_heights.push(height);
            let same_set: BTreeSet<WalletOutpointKey> =
                header.same_block_created.iter().copied().collect();
            same_block_sets.insert(header.block_hash, same_set);
        }
    }
    if block_hashes.is_empty() {
        return Ok(vec![None; heights.len()]);
    }

    let mut created_map = read_undo_created_outpoints_batch(ctx, fork, &block_hashes).await?;
    let mut displaced_map = read_undo_displaced_outputs_batch(
        ctx,
        fork,
        &block_hashes,
        &undo_heights,
        &same_block_sets,
    )
    .await?;
    let mut addr_tx_map = read_undo_addr_tx_keys_batch(ctx, fork, &block_hashes).await?;

    let mut decoded = Vec::with_capacity(unique.len());
    for (&height, maybe_header) in unique.iter().zip(headers) {
        let Some(header) = maybe_header else {
            decoded.push(None);
            continue;
        };
        let mut created_outpoints = created_map.remove(&header.block_hash).unwrap_or_default();
        created_outpoints.extend(header.same_block_created);
        created_outpoints.sort_unstable();
        created_outpoints.dedup();
        let displaced_outputs = displaced_map.remove(&header.block_hash).unwrap_or_default();
        let address_transaction_keys = addr_tx_map.remove(&header.block_hash).unwrap_or_default();
        decoded.push(Some(WalletReorgUndo {
            block: BlockId::new(height, BlockHash::from_bytes(header.block_hash)),
            parent_hash: header.parent_hash,
            source_sequence_digest_before: header.digest_before,
            source_sequence_digest_after: header.digest_after,
            created_outpoints,
            displaced_outputs,
            address_transaction_keys,
        }));
    }
    expand_ordered(&decoded, &order, "reading wallet reorg undos")
}

async fn read_undo_block_headers_batch(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    heights: &[BlockHeight],
) -> Result<Vec<Option<UndoBlockHeader>>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             req.ord,
             lb.block_hash, lb.parent_hash,
             lb.source_sequence_digest_before, lb.source_sequence_digest_after,
             lb.same_block_created_outpoints
         FROM fork_valid AS fv
         LEFT JOIN unnest($6::int4[], $7::bytea[]) WITH ORDINALITY AS req(height, cand_hash, ord)
             ON fv.is_valid
         LEFT JOIN {schema}.live_block AS lb
             ON fv.is_valid
            AND req.cand_hash IS NOT NULL
            AND lb.block_hash = req.cand_hash
            AND lb.height = req.height
            AND req.height > fv.settled_tip_height
         ORDER BY req.ord ASC NULLS LAST",
        fork_statement_check_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let query_heights: Vec<i32> = heights
        .iter()
        .map(|h| u32_to_i32(h.value(), "live_block.height"))
        .collect::<Result<_, _>>()?;
    let cand_hashes: Vec<Option<&[u8]>> = heights.iter().map(|&h| fork.hash_at(h)).collect();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params = Vec::with_capacity(7);
    prefix.push_to(&mut params);
    params.push((&query_heights, Type::INT4_ARRAY));
    params.push((&cand_hashes, Type::BYTEA_ARRAY));

    let rows = ctx
        .query_typed("reading wallet reorg_undo live_blocks", &sql, &params)
        .await?;
    let _ = validate_ordinality_batch(
        ctx,
        &rows,
        heights.len(),
        "reading wallet reorg_undo live_blocks",
    )?;
    let mut headers = Vec::with_capacity(heights.len());
    for row in &rows {
        headers.push(decode_undo_block_header_row(row)?);
    }
    Ok(headers)
}

fn decode_undo_block_header_row(row: &Row) -> Result<Option<UndoBlockHeader>, PostgresStoreError> {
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

async fn read_undo_created_outpoints_batch(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    block_hashes: &[[u8; 32]],
) -> Result<BTreeMap<[u8; 32], Vec<WalletOutpointKey>>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             lco.block_hash, lco.creating_txid, lco.output_index
         FROM fork_valid AS fv
         LEFT JOIN {schema}.live_created_output AS lco
             ON fv.is_valid AND lco.block_hash = ANY($6::bytea[])",
        fork_statement_check_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let block_slices: Vec<&[u8]> = block_hashes.iter().map(<[u8; 32]>::as_slice).collect();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params = Vec::with_capacity(6);
    prefix.push_to(&mut params);
    params.push((&block_slices, Type::BYTEA_ARRAY));

    let rows = ctx
        .query_typed("reading batch undo created outpoints", &sql, &params)
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("batch undo created outpoints returned zero rows")
    })?;
    let _ = ctx.validate_row(first)?;

    let mut grouped: BTreeMap<[u8; 32], Vec<WalletOutpointKey>> = BTreeMap::new();
    for row in &rows {
        let Some(txid_bytes): Option<&[u8]> = row.get("creating_txid") else {
            continue;
        };
        let bhash = slice_to_32(
            row.get::<_, Option<&[u8]>>("block_hash")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing lco.block_hash"))?,
            "lco.block_hash",
        )?;
        let out_idx_raw: i32 = row
            .get::<_, Option<i32>>("output_index")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing output_index"))?;
        let txid = TransactionId::from_bytes(slice_to_32(txid_bytes, "creating_txid")?);
        let out_idx = i32_to_u32(out_idx_raw, "output_index")?;
        grouped
            .entry(bhash)
            .or_default()
            .push(WalletOutpointKey::new(TransparentOutPoint::new(
                txid, out_idx,
            )));
    }
    Ok(grouped)
}

async fn read_undo_displaced_outputs_batch(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    block_hashes: &[[u8; 32]],
    undo_heights: &[BlockHeight],
    same_block_sets: &BTreeMap<[u8; 32], BTreeSet<WalletOutpointKey>>,
) -> Result<BTreeMap<[u8; 32], Vec<StoredWalletUnspentOutput>>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             lso.block_hash AS spent_block_hash,
             lso.creating_txid, lso.output_index,
             suo.encoded_lock AS s_lock, suo.creating_height AS s_height,
             suo.creating_tx_index AS s_tx_index, suo.value_zat AS s_value,
             lco.encoded_lock AS l_lock, lco.creating_height AS l_height,
             lco.creating_tx_index AS l_tx_index, lco.value_zat AS l_value
         FROM fork_valid AS fv
         LEFT JOIN unnest($6::bytea[], $7::int4[]) AS req(block_hash, undo_height)
             ON fv.is_valid
         LEFT JOIN {schema}.live_spent_output AS lso
             ON fv.is_valid AND lso.block_hash = req.block_hash
         LEFT JOIN {schema}.settled_unspent_output AS suo
             ON fv.is_valid AND suo.creating_txid = lso.creating_txid
            AND suo.output_index = lso.output_index
         LEFT JOIN {schema}.live_created_output AS lco
             ON fv.is_valid
            AND lco.block_hash = ANY($3)
            AND lco.creating_height < req.undo_height
            AND lco.creating_txid = lso.creating_txid
            AND lco.output_index = lso.output_index",
        fork_statement_check_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let block_slices: Vec<&[u8]> = block_hashes.iter().map(<[u8; 32]>::as_slice).collect();
    let height_vals: Vec<i32> = undo_heights
        .iter()
        .map(|h| u32_to_i32(h.value(), "undo_height"))
        .collect::<Result<_, _>>()?;
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params = Vec::with_capacity(7);
    prefix.push_to(&mut params);
    params.push((&block_slices, Type::BYTEA_ARRAY));
    params.push((&height_vals, Type::INT4_ARRAY));

    let rows = ctx
        .query_typed("reading batch undo displaced outputs", &sql, &params)
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("batch undo displaced outputs returned zero rows")
    })?;
    let _ = ctx.validate_row(first)?;

    let mut grouped: BTreeMap<[u8; 32], Vec<StoredWalletUnspentOutput>> = BTreeMap::new();
    for row in &rows {
        let Some(spent_block_bytes): Option<&[u8]> = row.get("spent_block_hash") else {
            continue;
        };
        let bhash = slice_to_32(spent_block_bytes, "lso.block_hash")?;
        let empty_set = BTreeSet::new();
        let same_set = same_block_sets.get(&bhash).unwrap_or(&empty_set);
        if let Some(output) = decode_displaced_output_row(row, same_set)? {
            grouped.entry(bhash).or_default().push(output);
        }
    }
    for displaced in grouped.values_mut() {
        displaced.sort_unstable_by_key(|output| WalletOutpointKey::new(output.outpoint));
    }
    Ok(grouped)
}

async fn read_undo_addr_tx_keys_batch(
    ctx: ReadTxnContext<'_>,
    fork: &CachedPinnedFork,
    block_hashes: &[[u8; 32]],
) -> Result<BTreeMap<[u8; 32], Vec<WalletAddressTransactionKey>>, PostgresStoreError> {
    let sql = format!(
        "{} SELECT
             fv.ctrl_present, fv.schema_version, fv.value_encoding_version,
             fv.network_id, fv.build_state, fv.settled_tip_height, fv.is_valid,
             lat.block_hash, lat.lock_hash, lat.block_height, lat.tx_index_in_block
         FROM fork_valid AS fv
         LEFT JOIN {schema}.live_address_transaction AS lat
             ON fv.is_valid AND lat.block_hash = ANY($6::bytea[])",
        fork_statement_check_sql(ctx.schema, ctx.expected_build_state),
        schema = ctx.schema,
    );
    let pinned_hash = ctx.pinned_tip.hash.as_bytes();
    let block_slices: Vec<&[u8]> = block_hashes.iter().map(<[u8; 32]>::as_slice).collect();
    let prefix = ForkPrefixBindings {
        pinned_height: u32_to_i64(ctx.pinned_tip.height.value()),
        pinned_hash: &pinned_hash,
        fork: ForkQuery::Cached(fork),
    };
    let mut params = Vec::with_capacity(6);
    prefix.push_to(&mut params);
    params.push((&block_slices, Type::BYTEA_ARRAY));

    let rows = ctx
        .query_typed("reading batch undo address transaction keys", &sql, &params)
        .await?;
    let first = rows.first().ok_or_else(|| {
        PostgresStoreError::wallet_corrupt("batch undo address transaction keys returned zero rows")
    })?;
    let _ = ctx.validate_row(first)?;

    let mut grouped: BTreeMap<[u8; 32], Vec<WalletAddressTransactionKey>> = BTreeMap::new();
    for row in &rows {
        let Some(lock_bytes): Option<&[u8]> = row.get("lock_hash") else {
            continue;
        };
        let bhash = slice_to_32(
            row.get::<_, Option<&[u8]>>("block_hash")
                .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing lat.block_hash"))?,
            "lat.block_hash",
        )?;
        let height_raw: i32 = row
            .get::<_, Option<i32>>("block_height")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing block_height"))?;
        let tx_idx_raw: i32 = row
            .get::<_, Option<i32>>("tx_index_in_block")
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing tx_index_in_block"))?;
        let lock_hash = TransparentLockHash::from_bytes(slice_to_32(lock_bytes, "lock_hash")?);
        let height = BlockHeight::new(i32_to_u32(height_raw, "block_height")?);
        let tx_idx = i32_to_u32(tx_idx_raw, "tx_index_in_block")?;
        grouped
            .entry(bhash)
            .or_default()
            .push(WalletAddressTransactionKey::new(lock_hash, height, tx_idx));
    }
    for keys in grouped.values_mut() {
        keys.sort_unstable();
    }
    Ok(grouped)
}
