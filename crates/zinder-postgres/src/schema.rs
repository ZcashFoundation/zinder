//! PostgreSQL canonical schema definition (`postgres-canonical-v1`) and least-privilege setup.

use tokio_postgres::Transaction;
use tokio_postgres::types::Type;
use zinder_store::StoreAdmissionError;

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;

/// Durable PostgreSQL physical schema version identifier.
pub const CANONICAL_SCHEMA_FORMAT_VERSION: u16 = 1;

const POSTGRES_HEADER: zinder_store::StoreHeader = zinder_store::StoreHeader {
    identity: zinder_store::CANONICAL_STORE_IDENTITY.as_bytes(),
    schema_version: CANONICAL_SCHEMA_FORMAT_VERSION,
    compat_floor: 1,
};

pub(crate) fn admit_header(row: &tokio_postgres::Row) -> Result<(), PostgresStoreError> {
    let invalid = |_| StoreAdmissionError::RebuildRequired;
    let version = |name: &str| {
        let recorded_version = row.try_get::<_, i32>(name).map_err(invalid)?;
        u16::try_from(recorded_version).map_err(|_| StoreAdmissionError::RebuildRequired)
    };
    POSTGRES_HEADER.admit(
        row.try_get::<_, &str>("store_identity")
            .map_err(invalid)?
            .as_bytes(),
        version("schema_version")?,
        version("compat_floor")?,
        row.try_get("migrating").map_err(invalid)?,
    )?;
    Ok(())
}

fn header_sql(schema: &str) -> String {
    format!("SELECT store_identity, schema_version, compat_floor, migration_journal IS NOT NULL AS migrating
             FROM {schema}.store_metadata WHERE id = 1")
}

pub(crate) async fn admit_transaction_header(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let header = read_header(txn, schema)
        .await?
        .ok_or(StoreAdmissionError::RebuildRequired)?;
    admit_header(&header)
}

async fn read_header(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<Option<tokio_postgres::Row>, PostgresStoreError> {
    txn.query_typed_opt(&header_sql(schema), &[])
        .await
        .map_err(|err| PostgresStoreError::sql("admitting the canonical header", &err))
}

pub(crate) enum HeaderProbe {
    MissingSchema,
    EmptyTables,
    Admitted,
}

/// A missing header is safe only before the first construction.
pub(crate) async fn probe_header(
    pool: &PostgresClientPool,
) -> Result<HeaderProbe, PostgresStoreError> {
    let schema = validate_schema_name(pool.schema_name())?.to_owned();
    // A concurrent first construction may publish the header between queries.
    pool.with_read_transaction("probing the canonical header", move |txn| {
        Box::pin(async move {
            let probe = probe_schema(&txn, &schema).await?;
            Ok((txn, probe))
        })
    })
    .await
}

async fn probe_schema(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<HeaderProbe, PostgresStoreError> {
    let shape = txn.query_typed_one(
        "SELECT EXISTS (SELECT 1 FROM pg_class WHERE relnamespace = to_regnamespace($1)),
                (SELECT count(*) FROM pg_attribute
                 WHERE attrelid = to_regclass($1 || '.store_metadata') AND NOT attisdropped
                   AND attname IN ('id', 'store_identity', 'schema_version', 'compat_floor', 'migration_journal'))",
        &[(&schema, Type::TEXT)],
    ).await.map_err(|err| PostgresStoreError::sql("locating the canonical header", &err))?;
    if !shape.get::<_, bool>(0) {
        return Ok(HeaderProbe::MissingSchema);
    }
    if shape.get::<_, i64>(1) != 5 {
        return Err(StoreAdmissionError::RebuildRequired.into());
    }
    if let Some(row) = read_header(txn, schema).await? {
        admit_header(&row)?;
        return Ok(HeaderProbe::Admitted);
    }

    // Only the complete, empty schema provisioned by an administrator can
    // lack a header. An empty metadata table alone does not establish this.
    let tables = txn
        .query_typed(
            "SELECT relname::text FROM pg_class WHERE relnamespace = to_regnamespace($1)
         AND relkind IN ('r', 'p', 'f', 'm')",
            &[(&schema, Type::TEXT)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("identifying pre-created canonical tables", &err))?;
    if tables.len() != REQUIRED_TABLES.len()
        || tables
            .iter()
            .any(|row| !REQUIRED_TABLES.contains(&row.get(0)))
    {
        return Err(StoreAdmissionError::RebuildRequired.into());
    }
    let sql = format!(
        "SELECT EXISTS (SELECT 1 FROM {schema}.canonical_writer_fence) OR ({})",
        application_rows_sql(schema)
    );
    let populated = txn
        .query_typed_one(&sql, &[])
        .await
        .map_err(|err| PostgresStoreError::sql("checking for existing canonical rows", &err))?;
    if populated.get(0) {
        return Err(StoreAdmissionError::RebuildRequired.into());
    }
    Ok(HeaderProbe::EmptyTables)
}

/// The reset transaction already owns the writer fence when it rechecks for data.
pub(crate) fn application_rows_sql(schema: &str) -> String {
    let rows = REQUIRED_TABLES
        .iter()
        .filter(|table| **table != "canonical_writer_fence")
        .map(|table| format!("SELECT 1 FROM {schema}.{table}"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    format!("SELECT EXISTS ({rows})")
}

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
    "canonical_standard_fee",
    "canonical_writer_park",
    "tree_state_verification",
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

/// Ensures the canonical tables exist and returns whether a header was admitted.
///
/// Pre-provisioned least-privilege schemas owned by a separate role (where the
/// writer lacks `CREATE` privileges) pass via `to_regclass` probes without running DDL.
pub(crate) async fn ensure_schema_initialized(
    pool: &PostgresClientPool,
) -> Result<bool, PostgresStoreError> {
    let schema = validate_schema_name(pool.schema_name())?;
    match probe_header(pool).await? {
        HeaderProbe::Admitted => {
            verify_required_tables_present(pool, schema).await?;
            return Ok(true);
        }
        HeaderProbe::EmptyTables => return Ok(false),
        HeaderProbe::MissingSchema => {}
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
        .await?;
    Ok(false)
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
        "{}\n{}\n{}\n{}\n{}\n{}",
        render_metadata_and_header_ddl(schema),
        render_segment_and_live_ddl(schema),
        render_archive_and_mempool_ddl(schema),
        render_standard_fee_ddl(schema),
        render_writer_park_ddl(schema),
        render_tree_state_verification_ddl(schema),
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
    let identity = zinder_store::CANONICAL_STORE_IDENTITY;
    let floor = POSTGRES_HEADER.compat_floor;
    format!(
        r"
CREATE TABLE IF NOT EXISTS {schema}.store_metadata (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    canonical_identity TEXT NOT NULL,
    store_identity TEXT NOT NULL DEFAULT '{identity}',
    schema_version INT4 NOT NULL,
    compat_floor INT4 NOT NULL DEFAULT {floor},
    migration_journal BYTEA,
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
