//! PostgreSQL canonical schema definition and least-privilege setup.

use tokio_postgres::types::Type;
use tokio_postgres::{Row, Transaction};

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;

/// Durable PostgreSQL physical schema version identifier.
pub const CANONICAL_SCHEMA_FORMAT_VERSION: i32 = 13;

/// [`CANONICAL_SCHEMA_FORMAT_VERSION`] as `u16` for engine fence construction.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "compile-time assertions prove CANONICAL_SCHEMA_FORMAT_VERSION fits in u16"
)]
pub const CANONICAL_SCHEMA_FORMAT_VERSION_U16: u16 = {
    assert!(CANONICAL_SCHEMA_FORMAT_VERSION >= 0);
    assert!(CANONICAL_SCHEMA_FORMAT_VERSION <= u16::MAX as i32);
    CANONICAL_SCHEMA_FORMAT_VERSION as u16
};

/// Canonical replay contract implied by [`CANONICAL_SCHEMA_FORMAT_VERSION`].
///
/// PostgreSQL stores no separate replay or block-digest version: admitting the
/// physical schema admits this contract. The assertions below stop the build
/// when a canonical contract version moves without a PostgreSQL schema
/// decision, so a fence never reports a contract the stored rows cannot hold.
pub const CANONICAL_SCHEMA_REPLAY_CONTRACT: zinder_core::CanonicalReplayContract =
    zinder_core::CanonicalReplayContract::new(zinder_core::CANONICAL_CONTRACT_IDENTITY, 5, 5, 1);

const _: () = {
    assert!(CANONICAL_SCHEMA_FORMAT_VERSION == 13);
    assert!(
        CANONICAL_SCHEMA_REPLAY_CONTRACT.replay_format_version()
            == zinder_core::CanonicalBlockReplayFormatVersion::CURRENT.value()
    );
    assert!(
        CANONICAL_SCHEMA_REPLAY_CONTRACT.block_digest_version()
            == zinder_core::CanonicalBlockFactsDigestVersion::CURRENT.value()
    );
    assert!(
        CANONICAL_SCHEMA_REPLAY_CONTRACT.sequence_digest_version()
            == zinder_core::CanonicalBlockFactsSequenceDigestVersion::CURRENT.value()
    );
};

const REQUIRED_TABLES: &[&str] = &[
    "store_metadata",
    "canonical_writer_fence",
    "chain_epoch",
    "settled_segment_catalog",
    "block_header",
    "light_client_proof",
    "live_tail_block",
    "transaction_location",
    "subtree_root",
    "tree_state_checkpoint",
    "chain_event",
    "displaced_block",
    "displaced_root",
    "mempool_writer_state",
    "mempool_tx",
    "mempool_event",
    "canonical_standard_fee",
    "canonical_writer_park",
    "canonical_writer_reorg_halt",
    "tree_state_verification",
    "block_spent_output",
    "block_spent_output_script",
    "writer_freshness",
];

/// Validates that a PostgreSQL schema identifier is a clean unquoted identifier (`^[a-z_][a-z0-9_]{0,62}$`).
pub fn validate_schema_name(raw: &str) -> Result<&str, PostgresStoreError> {
    let valid_len = (1..=63).contains(&raw.len());
    let valid_first = raw
        .bytes()
        .next()
        .is_some_and(|ch| ch.is_ascii_lowercase() || ch == b'_');
    let valid_rest = raw
        .bytes()
        .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'_');
    if !valid_len || !valid_first || !valid_rest {
        return Err(PostgresStoreError::config(format!(
            "invalid postgres schema name '{raw}' (expected lowercase ASCII identifier ^[a-z_][a-z0-9_]{{0,62}}$)"
        )));
    }
    Ok(raw)
}

/// Verifies all required canonical tables exist or creates them when absent.
///
/// Pre-provisioned least-privilege schemas owned by a separate role (where the
/// writer lacks `CREATE` privileges) pass via `to_regclass` probes without running DDL.
pub(crate) async fn ensure_schema_initialized(
    pool: &PostgresClientPool,
) -> Result<(), PostgresStoreError> {
    let schema = validate_schema_name(pool.schema_name())?;
    let probe_name = format!("{schema}.store_metadata");
    let exists: Option<String> = pool
        .query_typed_opt(
            "checking postgres canonical schema existence",
            "SELECT to_regclass($1)::text",
            &[(&probe_name, Type::TEXT)],
        )
        .await?
        .and_then(|row| row.get(0));

    if exists.is_some() {
        let version = pool
            .query_typed_opt(
                "checking existing canonical schema version",
                &format!("SELECT schema_version FROM {schema}.store_metadata WHERE id = 1"),
                &[],
            )
            .await?
            .map(|row| row.get::<_, i32>(0));
        if let Some(version) = version
            && version != CANONICAL_SCHEMA_FORMAT_VERSION
        {
            return Err(PostgresStoreError::admission(format!(
                "unsupported schema_version {version}"
            )));
        }
        // Only a matching layout may receive an additive upgrade. A missing
        // metadata row can also mean a populated store lost its identity.
        if version.is_some() {
            add_writer_freshness_table(pool, schema).await?;
        }
        verify_required_tables_present(pool, schema).await?;
        if version.is_none() {
            initialize_empty_schema(pool, schema, None).await?;
        }
        return add_missing_mempool_columns(pool, schema).await;
    }

    let schema_exists: bool = pool
        .query_typed_opt(
            "checking postgres schema namespace existence",
            "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
            &[(&schema, Type::TEXT)],
        )
        .await?
        .is_some_and(|row| row.get(0));

    let ddl = if schema_exists {
        render_tables_ddl(schema)
    } else {
        render_schema_ddl(schema)
    };
    initialize_empty_schema(pool, schema, Some(ddl)).await
}

async fn initialize_empty_schema(
    pool: &PostgresClientPool,
    schema: &str,
    ddl: Option<String>,
) -> Result<(), PostgresStoreError> {
    let schema = schema.to_owned();
    pool.with_write_transaction("initializing postgres canonical schema", move |txn| {
        Box::pin(async move {
            // IF NOT EXISTS can also recreate a lost metadata table in a populated schema.
            if let Some(ddl) = ddl {
                txn.batch_execute(&ddl).await.map_err(|err| {
                    PostgresStoreError::sql("initializing postgres canonical schema DDL", &err)
                })?;
            }
            require_empty_store(&txn, &schema).await?;
            Ok((txn, ()))
        })
    })
    .await
}

pub(crate) async fn schema_has_non_fence_rows(
    txn: &Transaction<'_>,
    schema: &str,
    tables: &[&str],
    exempt_fence_table: &str,
    sql_context: &'static str,
) -> Result<bool, PostgresStoreError> {
    // The fence commits separately and can survive an interrupted first construction.
    let rows = tables
        .iter()
        .filter(|table| **table != exempt_fence_table)
        .map(|table| format!("SELECT 1 FROM {schema}.{table}"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let populated = txn
        .query_typed_one(&format!("SELECT EXISTS ({rows})"), &[])
        .await
        .map_err(|err| PostgresStoreError::sql(sql_context, &err))?;
    Ok(populated.get(0))
}

pub(crate) async fn require_empty_store(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    if schema_has_non_fence_rows(
        txn,
        schema,
        REQUIRED_TABLES,
        "canonical_writer_fence",
        "checking for existing canonical rows",
    )
    .await?
    {
        return Err(PostgresStoreError::admission(format!(
            "schema '{schema}' contains canonical rows without store_metadata row 1"
        )));
    }
    Ok(())
}

const REQUIRED_TABLES_OPERATION: &str = "verifying pre-created postgres canonical tables";
const REQUIRED_TABLES_SQL: &str =
    "SELECT req, to_regclass(req)::text FROM unnest($1::text[]) AS req";

pub(crate) async fn verify_required_tables_present(
    pool: &PostgresClientPool,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let qualified = required_table_names(schema);
    let rows = pool
        .query_typed(
            REQUIRED_TABLES_OPERATION,
            REQUIRED_TABLES_SQL,
            &[(&qualified, Type::TEXT_ARRAY)],
        )
        .await?;
    require_listed_tables(rows, schema)
}

/// [`verify_required_tables_present`] inside a transaction the caller
/// holds, such as the snapshot that just admitted the store, so the
/// inventory is checked after the admission and before any versioned read.
///
/// `to_regclass` resolves each name against the current catalog, not the
/// transaction's snapshot, so the inventory reports the tables as they
/// exist when it runs.
pub(crate) async fn verify_required_tables_present_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let qualified = required_table_names(schema);
    let rows = txn
        .query_typed(REQUIRED_TABLES_SQL, &[(&qualified, Type::TEXT_ARRAY)])
        .await
        .map_err(|err| PostgresStoreError::sql(REQUIRED_TABLES_OPERATION, &err))?;
    require_listed_tables(rows, schema)
}

fn required_table_names(schema: &str) -> Vec<String> {
    REQUIRED_TABLES
        .iter()
        .map(|table| format!("{schema}.{table}"))
        .collect()
}

fn require_listed_tables(rows: Vec<Row>, schema: &str) -> Result<(), PostgresStoreError> {
    for row in rows {
        let name: String = row.get(0);
        let regclass: Option<String> = row.get(1);
        if regclass.is_none() {
            return Err(PostgresStoreError::AdmissionRefused {
                reason: format!(
                    "required table {name} is missing in pre-created schema '{schema}'"
                ),
            });
        }
    }
    Ok(())
}

/// Mempool columns a store created before them lacks, as table, column, and
/// definition.
///
/// All stay nullable, so an earlier writer redeployed against the store can
/// still write its rows. Readers count a snapshot's age from
/// `snapshot_certified_at` only while `snapshot_certified_term` names the
/// current lease, because an earlier writer that takes the lease leaves both
/// untouched. A `mempool_tx` row without `snapshot_wire_bytes` fills a
/// snapshot page alone.
const ADDED_MEMPOOL_COLUMNS: [(&str, &str, &str); 3] = [
    (
        "mempool_writer_state",
        "snapshot_certified_at",
        "TIMESTAMPTZ",
    ),
    ("mempool_writer_state", "snapshot_certified_term", "INT8"),
    (
        "mempool_tx",
        "snapshot_wire_bytes",
        "INT8 CHECK (snapshot_wire_bytes > 0)",
    ),
];

/// Adds the [`ADDED_MEMPOOL_COLUMNS`] a store created before them lacks, or
/// names the statement the schema owner must run.
async fn add_missing_mempool_columns(
    pool: &PostgresClientPool,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let mut statements = Vec::new();
    let mut owned = true;
    for (table, column, column_type) in ADDED_MEMPOOL_COLUMNS {
        // ALTER takes an ACCESS EXCLUSIVE lock even when the column exists, so
        // it runs only for a store that lacks the column, with a bounded lock
        // wait.
        let (missing, table_owned) = pool
            .query_typed_opt(
                "checking postgres mempool columns",
                "SELECT NOT EXISTS (SELECT 1 FROM pg_attribute \
                         WHERE attrelid = to_regclass($1 || '.' || $2) \
                           AND attname = $3 AND NOT attisdropped), \
                        EXISTS (SELECT 1 FROM pg_tables \
                         WHERE schemaname = $1 AND tablename = $2 \
                           AND tableowner = current_user)",
                &[
                    (&schema, Type::TEXT),
                    (&table, Type::TEXT),
                    (&column, Type::TEXT),
                ],
            )
            .await?
            .map_or((false, false), |row| (row.get(0), row.get(1)));
        if missing {
            owned &= table_owned;
            statements.push(format!(
                "ALTER TABLE {schema}.{table} ADD COLUMN IF NOT EXISTS {column} {column_type};"
            ));
        }
    }
    if statements.is_empty() {
        return Ok(());
    }
    let ddl = statements.join(" ");
    if !owned {
        return Err(PostgresStoreError::admission(format!(
            "the mempool tables lack columns this release reads; the schema owner must run: {ddl}"
        )));
    }
    let ddl = format!("SET LOCAL lock_timeout = '5s'; {ddl}");
    pool.with_write_transaction("adding postgres mempool columns", |txn| {
        Box::pin(async move {
            txn.batch_execute(&ddl)
                .await
                .map_err(|err| PostgresStoreError::sql("adding postgres mempool columns", &err))?;
            Ok((txn, ()))
        })
    })
    .await
}

/// Creates `writer_freshness` in a store created before it, or names the
/// statement the schema owner must run.
async fn add_writer_freshness_table(
    pool: &PostgresClientPool,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let (missing, can_create) = pool
        .query_typed_opt(
            "checking postgres writer freshness table",
            "SELECT to_regclass($1 || '.writer_freshness') IS NULL, \
                    has_schema_privilege(current_user, $1, 'CREATE')",
            &[(&schema, Type::TEXT)],
        )
        .await?
        .map_or((false, false), |row| (row.get(0), row.get(1)));
    if !missing {
        return Ok(());
    }
    let ddl = render_writer_freshness_ddl(schema);
    if !can_create {
        return Err(PostgresStoreError::admission(format!(
            "the store lacks writer_freshness; the schema owner must run: {ddl} \
             and grant the writer SELECT, INSERT, and UPDATE and the reader SELECT on it"
        )));
    }
    pool.batch_execute("creating postgres writer freshness table", &ddl)
        .await
}

/// Renders the idempotent PostgreSQL DDL for `schema`.
#[must_use]
pub fn render_schema_ddl(schema: &str) -> String {
    format!(
        "\nCREATE SCHEMA IF NOT EXISTS {schema};\n{}",
        render_tables_ddl(schema),
    )
}

fn render_tables_ddl(schema: &str) -> String {
    format!(
        "{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}",
        render_metadata_and_header_ddl(schema),
        render_segment_and_live_ddl(schema),
        render_archive_and_mempool_ddl(schema),
        render_standard_fee_ddl(schema),
        render_writer_park_ddl(schema),
        render_writer_reorg_halt_ddl(schema),
        render_tree_state_verification_ddl(schema),
        render_spent_output_ddl(schema),
        render_writer_freshness_ddl(schema),
    )
}

/// The outputs each block spends, one encoded row per block keyed by height,
/// and the block's scripts in the chunks its row locates.
///
/// The row holds every spent output's value, creating height, and lock kind
/// without its script, so a values-only read never reads a script chunk.
fn render_spent_output_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {schema}.block_spent_output (
            height INT8 PRIMARY KEY,
            row_bytes BYTEA NOT NULL
        );

        CREATE TABLE IF NOT EXISTS {schema}.block_spent_output_script (
            height INT8 NOT NULL,
            chunk_index INT4 NOT NULL CHECK (chunk_index >= 0),
            chunk_bytes BYTEA NOT NULL,
            PRIMARY KEY (height, chunk_index)
        );"
    )
}

/// The first block a writer's build cannot decode, and whether the writer's
/// node abandoned the visible tip at or above it.
///
/// The row outlives the lease term that wrote it: a successor writer clears
/// it only once it commits a block at or above `undecodable_height` or finds
/// that no upgrade table activates an undecodable branch at or below it, and
/// otherwise records it again.
fn render_writer_park_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {schema}.canonical_writer_park (
            id SMALLINT PRIMARY KEY CHECK (id = 1),
            undecodable_height INT8 NOT NULL CHECK (undecodable_height BETWEEN 0 AND 4294967295),
            consensus_branch_id INT8 NOT NULL CHECK (consensus_branch_id BETWEEN 0 AND 4294967295),
            transaction_version INT8 NULL CHECK (transaction_version BETWEEN 0 AND 4294967295),
            tip_unconfirmed BOOLEAN NOT NULL,
            lease_term INT8 NOT NULL,
            observed_at TIMESTAMPTZ NOT NULL
        );"
    )
}

/// The writer's halt on a node fork deeper than its reorg window, which
/// readers read with the writer fence.
///
/// The detail columns are all set while the writer is halted and all `NULL`
/// once a writer cleared the halt. The row outlives the lease term that wrote
/// it, and every write raises `revision`, so a reader can tell an older copy
/// of the row from a clear.
fn render_writer_reorg_halt_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {schema}.canonical_writer_reorg_halt (
            id SMALLINT PRIMARY KEY CHECK (id = 1),
            required_depth INT8 NULL CHECK (required_depth BETWEEN 0 AND 4294967295),
            configured_window_blocks INT8 NULL
                CHECK (configured_window_blocks BETWEEN 0 AND 4294967295),
            covered_depth_blocks INT8 NULL CHECK (covered_depth_blocks BETWEEN 0 AND 4294967295),
            lease_term INT8 NOT NULL,
            revision INT8 NOT NULL CHECK (revision >= 1),
            recorded_at TIMESTAMPTZ NOT NULL,
            CHECK ((required_depth IS NULL) = (configured_window_blocks IS NULL)),
            CHECK ((required_depth IS NULL) = (covered_depth_blocks IS NULL))
        );"
    )
}

/// Where the tree-state verification pass continues its cycle, and the
/// damage it found, which every reader refuses traffic over.
///
/// A damage site names a height unless it is `unknown`. The row outlives the
/// lease term that wrote it, and only a pass that finds the damaged row
/// intact again clears its damage.
fn render_tree_state_verification_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {schema}.tree_state_verification (
            id SMALLINT PRIMARY KEY CHECK (id = 1),
            next_height INT8 NOT NULL CHECK (next_height BETWEEN 0 AND 4294967295),
            damage_site TEXT NULL CHECK (damage_site IN ('row', 'at_or_above', 'unknown')),
            damage_height INT8 NULL CHECK (damage_height BETWEEN 0 AND 4294967295),
            damage_pool TEXT NULL,
            lease_term INT8 NOT NULL,
            revision INT8 NOT NULL CHECK (revision >= 1),
            recorded_at TIMESTAMPTZ NOT NULL,
            CHECK ((damage_height IS NULL) = (damage_site IS NULL OR damage_site = 'unknown')),
            CHECK (damage_pool IS NULL OR damage_site IS NOT NULL)
        );"
    )
}

/// The writer's latest freshness attestation, which readers relay as
/// `ChainFreshness` with an age measured by the database clock.
///
/// `state` holds the `zinder.v1.chain.ChainFreshnessState` wire value. Only
/// the writer holding the live lease replaces the row; a row whose writer
/// stopped ages until readers report it as unknown.
fn render_writer_freshness_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {schema}.writer_freshness (
            id SMALLINT PRIMARY KEY CHECK (id = 1),
            state INT2 NOT NULL,
            confirmed_height INT8 NULL CHECK (confirmed_height BETWEEN 0 AND 4294967295),
            confirmed_hash BYTEA NULL CHECK (octet_length(confirmed_hash) = 32),
            upstream_committed_height INT8 NULL
                CHECK (upstream_committed_height BETWEEN 0 AND 4294967295),
            upstream_estimated_height INT8 NULL
                CHECK (upstream_estimated_height BETWEEN 0 AND 4294967295),
            lease_term INT8 NOT NULL,
            observed_at TIMESTAMPTZ NOT NULL,
            CHECK ((confirmed_height IS NULL) = (confirmed_hash IS NULL))
        );"
    )
}

fn render_standard_fee_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {schema}.canonical_standard_fee (
            id SMALLINT PRIMARY KEY CHECK (id = 1),
            standard_fee_zatoshis INT8 NOT NULL CHECK (standard_fee_zatoshis > 0),
            estimator_version INT8 NOT NULL CHECK (estimator_version BETWEEN 0 AND 4294967295),
            epoch_id INT8 NOT NULL,
            tip_height INT8 NOT NULL,
            tip_hash BYTEA NOT NULL,
            lease_term INT8 NOT NULL,
            observed_at TIMESTAMPTZ NOT NULL
        );"
    )
}

fn render_metadata_and_header_ddl(schema: &str) -> String {
    format!(
        r"
CREATE TABLE IF NOT EXISTS {schema}.store_metadata (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    canonical_identity TEXT NOT NULL,
    schema_version INT4 NOT NULL,
    network TEXT NOT NULL,
    raw_blob_retention TEXT NOT NULL,
    light_client_proofs BOOLEAN NOT NULL,
    reorg_window_blocks INT4 NOT NULL,
    history_first_height INT8 NOT NULL,
    history_predecessor_height INT8 NOT NULL,
    history_predecessor_hash BYTEA NOT NULL,
    history_predecessor_timestamp INT8 NOT NULL,
    history_predecessor_seed BYTEA NOT NULL,
    history_predecessor_digest BYTEA NOT NULL,
    construction_manifest_version INT4 NOT NULL,
    construction_manifest_sha256 BYTEA NOT NULL,
    cursor_auth_key BYTEA NOT NULL,
    activation_schedule_json TEXT NULL,
    segment_blocks INT4 NOT NULL,
    ready BOOLEAN NOT NULL,
    visible_epoch_id INT8 NOT NULL,
    visible_tip_height INT8 NOT NULL,
    visible_tip_hash BYTEA NOT NULL,
    visible_tip_time INT8 NOT NULL,
    visible_tip_commitment_sizes BYTEA NOT NULL,
    visible_tip_frontiers BYTEA NOT NULL,
    visible_event_sequence INT8 NOT NULL,
    settled_tip_height INT8 NOT NULL,
    settled_tip_hash BYTEA NOT NULL,
    sequence_digest_version INT4 NOT NULL,
    sequence_block_count INT8 NOT NULL,
    sequence_digest BYTEA NOT NULL,
    visible_sequence_digest_version INT4 NOT NULL,
    visible_sequence_block_count INT8 NOT NULL,
    visible_sequence_digest BYTEA NOT NULL,
    oldest_retained_event_sequence INT8 NOT NULL,
    epoch_created_at_ms INT8 NOT NULL,
    visible_tip_published_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT light_client_proofs_need_complete_history
        CHECK (NOT light_client_proofs OR history_predecessor_height = 0)
);

CREATE TABLE IF NOT EXISTS {schema}.canonical_writer_fence (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    owner_id TEXT NOT NULL,
    instance_id UUID NOT NULL DEFAULT pg_catalog.gen_random_uuid(),
    lease_term INT8 NOT NULL,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    fenced_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS {schema}.chain_epoch (
    epoch_id INT8 PRIMARY KEY,
    visible_tip_height INT8 NOT NULL,
    visible_tip_hash BYTEA NOT NULL,
    settled_tip_height INT8 NOT NULL,
    settled_tip_hash BYTEA NOT NULL,
    event_sequence INT8 NOT NULL,
    created_at_ms INT8 NOT NULL,
    visible_tip_frontiers BYTEA NOT NULL,
    sequence_digest_version INT4 NOT NULL,
    sequence_block_count INT8 NOT NULL,
    sequence_digest BYTEA NOT NULL,
    visible_sequence_digest_version INT4 NOT NULL,
    visible_sequence_block_count INT8 NOT NULL,
    visible_sequence_digest BYTEA NOT NULL
);
"
    )
}

fn render_segment_and_live_ddl(schema: &str) -> String {
    format!(
        r"
CREATE TABLE IF NOT EXISTS {schema}.settled_segment_catalog (
    start_height INT8 PRIMARY KEY,
    end_height INT8 NOT NULL UNIQUE,
    end_hash BYTEA NOT NULL,
    segment_blocks INT4 NOT NULL,
    modules_mask INT4 NOT NULL,
    shielded_content_sha256 BYTEA NOT NULL,
    shielded_file_sha256 BYTEA NOT NULL,
    shielded_index_sha256 BYTEA NOT NULL,
    shielded_byte_len INT8 NOT NULL,
    supplement_content_sha256 BYTEA NULL,
    supplement_file_sha256 BYTEA NULL,
    supplement_index_sha256 BYTEA NULL,
    supplement_byte_len INT8 NULL,
    raw_block_content_sha256 BYTEA NULL,
    raw_block_file_sha256 BYTEA NULL,
    raw_block_index_sha256 BYTEA NULL,
    raw_block_byte_len INT8 NULL,
    end_sequence_digest_version INT4 NOT NULL,
    end_sequence_block_count INT8 NOT NULL,
    end_sequence_digest BYTEA NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.block_header (
    height INT8 PRIMARY KEY,
    block_hash BYTEA NOT NULL UNIQUE,
    previous_block_hash BYTEA NOT NULL,
    block_time INT8 NOT NULL,
    header_bytes BYTEA NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.light_client_proof (
    height INT8 PRIMARY KEY,
    proof_row BYTEA NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.live_tail_block (
    height INT8 PRIMARY KEY,
    block_hash BYTEA NOT NULL,
    previous_block_hash BYTEA NOT NULL,
    compact_block_bytes BYTEA NOT NULL,
    compact_block_proto BYTEA NOT NULL,
    canonical_replay_bytes BYTEA NOT NULL,
    raw_block_bytes BYTEA NULL,
    raw_tx_slices_bytes BYTEA NULL
);

ALTER TABLE {schema}.live_tail_block ALTER COLUMN raw_block_bytes SET STORAGE EXTERNAL;

CREATE TABLE IF NOT EXISTS {schema}.transaction_location (
    transaction_id BYTEA PRIMARY KEY,
    block_height INT8 NOT NULL,
    block_hash BYTEA NOT NULL,
    tx_index INT4 NOT NULL,
    is_coinbase BOOLEAN NOT NULL,
    raw_offset INT8 NOT NULL,
    raw_len INT8 NOT NULL,
    serialized_digest BYTEA NULL
);

CREATE INDEX IF NOT EXISTS idx_transaction_location_height
    ON {schema}.transaction_location (block_height);
"
    )
}

fn render_archive_and_mempool_ddl(schema: &str) -> String {
    format!(
        r"
CREATE TABLE IF NOT EXISTS {schema}.subtree_root (
    protocol INT2 NOT NULL,
    subtree_index INT4 NOT NULL,
    root_hash BYTEA NOT NULL,
    completing_height INT8 NOT NULL,
    PRIMARY KEY (protocol, subtree_index)
);

CREATE TABLE IF NOT EXISTS {schema}.tree_state_checkpoint (
    height INT8 PRIMARY KEY,
    block_hash BYTEA NOT NULL,
    block_time INT8 NOT NULL,
    frontiers_bytes BYTEA NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.chain_event (
    event_sequence INT8 PRIMARY KEY,
    event_kind INT2 NOT NULL,
    epoch_id INT8 NOT NULL,
    payload_bytes BYTEA NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.displaced_block (
    displacement_event_sequence INT8 NOT NULL,
    block_height INT8 NOT NULL,
    block_hash BYTEA NOT NULL,
    summary_payload BYTEA NOT NULL,
    detail_payload BYTEA NOT NULL,
    PRIMARY KEY (displacement_event_sequence, block_height, block_hash)
);

CREATE INDEX IF NOT EXISTS idx_displaced_block_hash
    ON {schema}.displaced_block (block_hash, displacement_event_sequence DESC);

CREATE TABLE IF NOT EXISTS {schema}.displaced_root (
    final_root_bytes BYTEA NOT NULL,
    protocol INT2 NOT NULL,
    displacement_event_sequence INT8 NOT NULL,
    block_height INT8 NOT NULL,
    block_hash BYTEA NOT NULL,
    PRIMARY KEY (final_root_bytes, protocol, displacement_event_sequence, block_height, block_hash)
);

CREATE TABLE IF NOT EXISTS {schema}.mempool_writer_state (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    writer_term INT8 NOT NULL,
    writer_identity TEXT NOT NULL,
    snapshot_epoch INT8 NOT NULL,
    certified_tip_height INT8,
    certified_tip_hash BYTEA,
    certification_lost_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    snapshot_certified_at TIMESTAMPTZ,
    snapshot_certified_term INT8,
    CHECK ((certified_tip_height IS NULL) = (certified_tip_hash IS NULL)),
    latest_sequence INT8 NOT NULL,
    oldest_retained_sequence INT8 NOT NULL,
    heartbeat_expires_at TIMESTAMPTZ NOT NULL,
    network TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS {schema}.mempool_tx (
    transaction_id BYTEA PRIMARY KEY,
    added_sequence INT8 NOT NULL,
    entry_bytes BYTEA NOT NULL,
    snapshot_wire_bytes INT8 CHECK (snapshot_wire_bytes > 0)
);

CREATE TABLE IF NOT EXISTS {schema}.mempool_event (
    event_sequence INT8 PRIMARY KEY,
    envelope_bytes BYTEA NOT NULL
);
"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_index_names_stay_within_postgres_identifier_limit_for_max_schema() {
        let max_schema = "s".repeat(63);
        assert!(validate_schema_name(&max_schema).is_ok());
        let ddl = render_schema_ddl(&max_schema);
        assert!(ddl.contains("CREATE INDEX IF NOT EXISTS idx_transaction_location_height"));
        assert!(ddl.contains("CREATE INDEX IF NOT EXISTS idx_displaced_block_hash"));
        assert!(!ddl.contains(&format!("idx_{max_schema}_")));
    }
}
