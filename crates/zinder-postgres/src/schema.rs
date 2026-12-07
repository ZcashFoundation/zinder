//! PostgreSQL canonical schema definition (`postgres-canonical-v3`) and least-privilege setup.

use tokio_postgres::types::Type;

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;

/// Durable PostgreSQL physical schema version identifier.
pub const CANONICAL_SCHEMA_FORMAT_VERSION: i32 = 3;

/// Logical schema format label persisted in `store_metadata`.
pub const CANONICAL_SCHEMA_LABEL: &str = "postgres-canonical-v3";

const REQUIRED_TABLES: &[&str] = &[
    "store_metadata",
    "canonical_writer_fence",
    "chain_epoch",
    "settled_segment_catalog",
    "block_header",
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
    "canonical_writer_park",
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

/// Verifies all `postgres-canonical-v3` tables exist or creates them when absent.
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
        add_mempool_certification_timestamps(pool, schema).await?;
        verify_required_tables_present(pool, schema).await?;
        initialize_optional_table(
            pool,
            schema,
            "canonical_standard_fee",
            &render_standard_fee_ddl(schema),
        )
        .await;
        return Ok(());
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
    pool.batch_execute("initializing postgres canonical schema DDL", &ddl)
        .await
}

/// Creates the optional table `name` with `ddl` in a store created before
/// it existed, when this role may create tables in `schema`.
///
/// Readers and writers treat a missing optional table as an older store, so
/// a failure here is logged and opening continues.
async fn initialize_optional_table(
    pool: &PostgresClientPool,
    schema: &str,
    name: &'static str,
    ddl: &str,
) {
    let table = format!("{schema}.{name}");
    let provision = async {
        let can_create = pool
            .query_typed_opt(
                "checking postgres optional table provisioning",
                "SELECT to_regclass($1) IS NULL AND has_schema_privilege($2, 'CREATE')",
                &[(&table, Type::TEXT), (&schema, Type::TEXT)],
            )
            .await?
            .is_some_and(|row| row.get::<_, bool>(0));
        if can_create {
            pool.batch_execute("provisioning postgres optional table", ddl)
                .await?;
        }
        Ok::<(), PostgresStoreError>(())
    };
    if let Err(error) = provision.await {
        tracing::warn!(%error, table = name, "could not provision optional postgres table");
    }
}

/// Adds the mempool certification timestamp columns to a store created
/// before they existed, when this role owns both tables.
async fn add_mempool_certification_timestamps(
    pool: &PostgresClientPool,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    // ALTER takes an ACCESS EXCLUSIVE lock even when the column exists, so
    // only run it for a store that lacks a column, and bound the lock wait.
    let missing_and_owned = pool
        .query_typed_opt(
            "checking postgres mempool certification columns",
            "SELECT (SELECT COUNT(*) FROM pg_tables \
                     WHERE schemaname = $1 \
                       AND tablename IN ('store_metadata', 'mempool_writer_state') \
                       AND tableowner = current_user) = 2 \
                AND (SELECT COUNT(*) FROM pg_attribute \
                     WHERE NOT attisdropped AND ( \
                       (attrelid = to_regclass($1 || '.store_metadata') \
                          AND attname = 'visible_tip_published_at') \
                       OR (attrelid = to_regclass($1 || '.mempool_writer_state') \
                          AND attname = 'certification_lost_at'))) < 2",
            &[(&schema, Type::TEXT)],
        )
        .await?
        .is_some_and(|row| row.get::<_, bool>(0));
    if missing_and_owned {
        let ddl = format!(
            "SET LOCAL lock_timeout = '5s'; {}",
            render_certification_timestamp_ddl(schema)
        );
        pool.with_write_transaction("adding postgres mempool certification timestamps", |txn| {
            Box::pin(async move {
                txn.batch_execute(&ddl).await.map_err(|err| {
                    PostgresStoreError::sql(
                        "adding postgres mempool certification timestamps",
                        &err,
                    )
                })?;
                Ok((txn, ()))
            })
        })
        .await?;
    }
    Ok(())
}

fn render_certification_timestamp_ddl(schema: &str) -> String {
    format!(
        "ALTER TABLE {schema}.store_metadata ADD COLUMN IF NOT EXISTS \
             visible_tip_published_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(); \
         ALTER TABLE {schema}.mempool_writer_state ADD COLUMN IF NOT EXISTS \
             certification_lost_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();"
    )
}

async fn verify_required_tables_present(
    pool: &PostgresClientPool,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let qualified: Vec<String> = REQUIRED_TABLES
        .iter()
        .map(|table| format!("{schema}.{table}"))
        .collect();
    let rows = pool
        .query_typed(
            "verifying pre-created postgres canonical tables",
            "SELECT req, to_regclass(req)::text FROM unnest($1::text[]) AS req",
            &[(&qualified, Type::TEXT_ARRAY)],
        )
        .await?;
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
    let mempool_table = format!("{schema}.mempool_writer_state");
    let metadata_table = format!("{schema}.store_metadata");
    let certified_columns = pool
        .query_typed_opt(
            "verifying PostgreSQL mempool certification columns",
            "SELECT COUNT(*) FROM pg_attribute WHERE NOT attisdropped AND (
                (attrelid = to_regclass($1) AND attname IN (
                    'certified_tip_height', 'certified_tip_hash', 'certification_lost_at'
                )) OR (attrelid = to_regclass($2) AND attname = 'visible_tip_published_at')
            )",
            &[(&mempool_table, Type::TEXT), (&metadata_table, Type::TEXT)],
        )
        .await?
        .map(|row| row.get::<_, i64>(0));
    if certified_columns != Some(4) {
        return Err(PostgresStoreError::admission(format!(
            "schema '{schema}' lacks mempool certification columns; as its owner run: {}",
            render_certification_timestamp_ddl(schema)
        )));
    }
    Ok(())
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
        "{}\n{}\n{}\n{}\n{}",
        render_metadata_and_header_ddl(schema),
        render_segment_and_live_ddl(schema),
        render_archive_and_mempool_ddl(schema),
        render_standard_fee_ddl(schema),
        render_writer_park_ddl(schema),
    )
}

/// The first block a writer cannot decode because a network upgrade
/// activates a consensus branch its build does not support, and whether the
/// writer's node abandoned the visible tip at or above it.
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
    oldest_retained_event_sequence INT8 NOT NULL,
    epoch_created_at_ms INT8 NOT NULL,
    visible_tip_published_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS {schema}.canonical_writer_fence (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    owner_id TEXT NOT NULL,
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
    visible_tip_frontiers BYTEA NOT NULL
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

CREATE INDEX IF NOT EXISTS idx_{schema}_transaction_location_height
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

CREATE INDEX IF NOT EXISTS idx_{schema}_displaced_block_hash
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
    entry_bytes BYTEA NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.mempool_event (
    event_sequence INT8 PRIMARY KEY,
    envelope_bytes BYTEA NOT NULL
);
"
    )
}
