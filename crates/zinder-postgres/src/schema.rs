//! PostgreSQL canonical schema definition and provisioning.

use tokio_postgres::types::Type;
use tokio_postgres::{Row, Transaction};
use zinder_core::Network;
use zinder_store::schema_admission::{SchemaSupport, StoreIdentity};

use crate::PostgresStoreError;
use crate::canonical_admission::require_empty_in_txn;
use crate::connection::PostgresClientPool;
use crate::schema_inspection::{HEADER_TABLE, LEDGER_TABLE};
use crate::schema_upgrade::canonical_schema_support;

/// Version of the PostgreSQL canonical row encodings, as event fences report it.
///
/// The store's schema is the one in `store_header_v1`. A schema step never changes
/// an existing row, so it leaves this version alone.
pub const CANONICAL_SCHEMA_FORMAT_VERSION: i32 = 1;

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
pub const CANONICAL_SCHEMA_REPLAY_CONTRACT: zinder_canonical_facts::CanonicalReplayContract =
    zinder_canonical_facts::CanonicalReplayContract::new(
        zinder_canonical_facts::CANONICAL_CONTRACT_IDENTITY,
        1,
        1,
        1,
    );

const _: () = {
    assert!(CANONICAL_SCHEMA_FORMAT_VERSION == 1);
    assert!(
        CANONICAL_SCHEMA_REPLAY_CONTRACT.replay_format_version()
            == zinder_canonical_facts::CanonicalBlockReplayFormatVersion::CURRENT.value()
    );
    assert!(
        CANONICAL_SCHEMA_REPLAY_CONTRACT.block_digest_version()
            == zinder_canonical_facts::CanonicalBlockFactsDigestVersion::CURRENT.value()
    );
    assert!(
        CANONICAL_SCHEMA_REPLAY_CONTRACT.sequence_digest_version()
            == zinder_canonical_facts::CanonicalBlockFactsSequenceDigestVersion::CURRENT.value()
    );
};

const REQUIRED_TABLES: &[&str] = &[
    "store_metadata",
    "canonical_writer_fence",
    "chain_epoch",
    "settled_segment_catalog",
    "settled_raw_block_segment_catalog",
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
    #[cfg(zinder_migration_rehearsal)]
    REHEARSAL_TABLE,
];

/// The table the migration rehearsal's sample step adds. It holds each block
/// header's hash and its parent's hash.
#[cfg(zinder_migration_rehearsal)]
pub(crate) const REHEARSAL_TABLE: &str = "rehearsal_block_summary";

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

/// Creates the canonical tables and their header in an empty schema.
///
/// One transaction creates all of them, so the schema either holds a store
/// with its header or stays empty. A relation that already exists fails it.
pub(crate) async fn provision_schema(
    pool: &PostgresClientPool,
    network: Network,
) -> Result<(), PostgresStoreError> {
    const OPERATION: &str = "creating postgres canonical schema";
    let schema = validate_schema_name(pool.schema_name())?;
    let namespace_exists: bool = pool
        .query_typed_opt(
            OPERATION,
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1)",
            &[(&schema, Type::TEXT)],
        )
        .await?
        .is_some_and(|row| row.get(0));
    // CREATE SCHEMA IF NOT EXISTS needs CREATE on the database even when the
    // schema exists, which a role that owns only the schema lacks.
    let ddl = if namespace_exists {
        render_tables_ddl(schema, network)
    } else {
        render_schema_ddl(schema, network)
    };
    let schema_owned = schema.to_owned();
    pool.with_write_transaction(OPERATION, move |txn| {
        Box::pin(async move {
            require_empty_in_txn(&txn, &schema_owned).await?;
            txn.batch_execute(&ddl)
                .await
                .map_err(|err| PostgresStoreError::sql(OPERATION, &err))?;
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
const REQUIRED_RAW_BLOCK_CATALOG_COLUMNS: &[&str] = &[
    "start_height",
    "end_height",
    "end_hash",
    "segment_blocks",
    "raw_block_content_sha256",
    "raw_block_file_sha256",
    "raw_block_index_sha256",
    "raw_block_byte_len",
];
const OBSOLETE_SETTLED_SEGMENT_CATALOG_COLUMNS: &[&str] = &[
    "raw_block_content_sha256",
    "raw_block_file_sha256",
    "raw_block_index_sha256",
    "raw_block_byte_len",
];
const TABLE_COLUMNS_SQL: &str = "SELECT attname \
    FROM pg_catalog.pg_attribute \
    WHERE attrelid = to_regclass($1) \
      AND attnum > 0 \
      AND NOT attisdropped \
    ORDER BY attname";

/// Verifies the full PostgreSQL canonical table and column layout inside a
/// transaction the caller holds:
/// 1. Every table in [`REQUIRED_TABLES`] exists (including
///    `settled_raw_block_segment_catalog`).
/// 2. `settled_raw_block_segment_catalog` carries all required columns.
/// 3. `settled_segment_catalog` does not carry the obsolete pre-split
///    `raw_block_*` columns.
///
/// `to_regclass` and `pg_catalog.pg_attribute` resolve against the current
/// catalog, so the check reflects the schema layout as it exists when it runs.
pub(crate) async fn verify_canonical_layout_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let qualified = required_table_names(schema);
    let rows = txn
        .query_typed(REQUIRED_TABLES_SQL, &[(&qualified, Type::TEXT_ARRAY)])
        .await
        .map_err(|err| PostgresStoreError::sql(REQUIRED_TABLES_OPERATION, &err))?;
    require_listed_tables(rows, schema)?;

    let raw_catalog_table = format!("{schema}.settled_raw_block_segment_catalog");
    let raw_column_rows = txn
        .query_typed(TABLE_COLUMNS_SQL, &[(&raw_catalog_table, Type::TEXT)])
        .await
        .map_err(|err| PostgresStoreError::sql(REQUIRED_TABLES_OPERATION, &err))?;
    let present_raw_columns: Vec<String> = raw_column_rows
        .into_iter()
        .map(|row| row.get::<_, String>(0))
        .collect();
    let missing_raw_columns: Vec<&str> = REQUIRED_RAW_BLOCK_CATALOG_COLUMNS
        .iter()
        .copied()
        .filter(|col| !present_raw_columns.iter().any(|present| present == col))
        .collect();
    if !missing_raw_columns.is_empty() {
        return Err(PostgresStoreError::AdmissionRefused {
            reason: format!(
                "incompatible pre-split canonical layout in schema '{schema}': \
                 table {raw_catalog_table} is missing required column(s) [{}]; \
                 a canonical rebuild is required",
                missing_raw_columns.join(", ")
            ),
        });
    }

    let settled_catalog_table = format!("{schema}.settled_segment_catalog");
    let settled_column_rows = txn
        .query_typed(TABLE_COLUMNS_SQL, &[(&settled_catalog_table, Type::TEXT)])
        .await
        .map_err(|err| PostgresStoreError::sql(REQUIRED_TABLES_OPERATION, &err))?;
    let obsolete_columns: Vec<String> = settled_column_rows
        .into_iter()
        .map(|row| row.get::<_, String>(0))
        .filter(|col| {
            OBSOLETE_SETTLED_SEGMENT_CATALOG_COLUMNS
                .iter()
                .any(|obsolete| col == obsolete)
        })
        .collect();
    if !obsolete_columns.is_empty() {
        return Err(PostgresStoreError::AdmissionRefused {
            reason: format!(
                "incompatible pre-split canonical layout in schema '{schema}': \
                 table {settled_catalog_table} still has obsolete pre-split raw-block column(s) [{}]; \
                 a canonical rebuild is required",
                obsolete_columns.join(", ")
            ),
        });
    }

    Ok(())
}

/// Verifies the full PostgreSQL canonical table and column layout on `pool`
/// inside a read transaction.
pub(crate) async fn verify_canonical_layout_with_pool(
    pool: &PostgresClientPool,
) -> Result<(), PostgresStoreError> {
    let schema = validate_schema_name(pool.schema_name())?.to_owned();
    pool.with_read_transaction(REQUIRED_TABLES_OPERATION, move |txn| {
        Box::pin(async move {
            verify_canonical_layout_in_txn(&txn, &schema).await?;
            Ok((txn, ()))
        })
    })
    .await
}

/// Requires every canonical table and its split catalog layout inside `txn`.
///
/// Checked after admission and before the first versioned read or write.
pub(crate) async fn verify_required_tables_present_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    verify_canonical_layout_in_txn(txn, schema).await
}

fn required_table_names(schema: &str) -> Vec<String> {
    REQUIRED_TABLES
        .iter()
        .map(|table| format!("{schema}.{table}"))
        .collect()
}

fn require_listed_tables(rows: Vec<Row>, schema: &str) -> Result<(), PostgresStoreError> {
    let raw_catalog_qualified = format!("{schema}.settled_raw_block_segment_catalog");
    for row in rows {
        let name: String = row.get(0);
        let regclass: Option<String> = row.get(1);
        if regclass.is_none() {
            if name == raw_catalog_qualified {
                return Err(PostgresStoreError::AdmissionRefused {
                    reason: format!(
                        "incompatible pre-split canonical layout in schema '{schema}': \
                         required table {name} is missing; a canonical rebuild is required"
                    ),
                });
            }
            return Err(PostgresStoreError::AdmissionRefused {
                reason: format!(
                    "required table {name} is missing in pre-created schema '{schema}'"
                ),
            });
        }
    }
    Ok(())
}

/// Renders the DDL that creates the canonical store of `network` in an empty
/// or missing `schema`, with its header.
///
/// A schema owner that keeps `CREATE` from the writer role runs it in one
/// transaction before the first build, and grants the writer and reader roles
/// `SELECT` on `store_header_v1` and `schema_migrations_v1`. It fails on a schema
/// that already holds any canonical table, so it never gives an older store a
/// header.
#[must_use]
pub fn render_schema_ddl(schema: &str, network: Network) -> String {
    format!(
        "\nCREATE SCHEMA IF NOT EXISTS {schema};\n{}",
        render_tables_ddl(schema, network),
    )
}

fn render_tables_ddl(schema: &str, network: Network) -> String {
    format!(
        "{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}{}",
        render_metadata_and_header_ddl(schema),
        render_segment_and_live_ddl(schema),
        render_archive_and_mempool_ddl(schema),
        render_standard_fee_ddl(schema),
        render_writer_park_ddl(schema),
        render_writer_reorg_halt_ddl(schema),
        render_tree_state_verification_ddl(schema),
        render_spent_output_ddl(schema),
        render_writer_freshness_ddl(schema),
        render_header_ddl(schema, network),
        render_rehearsal_table_ddl(schema),
    )
}

#[cfg(zinder_migration_rehearsal)]
fn render_rehearsal_table_ddl(schema: &str) -> String {
    format!(
        "\n\nCREATE TABLE {schema}.{REHEARSAL_TABLE} (
    height INT8 PRIMARY KEY,
    block_hash BYTEA NOT NULL,
    parent_hash BYTEA NOT NULL
);"
    )
}

#[cfg(not(zinder_migration_rehearsal))]
const fn render_rehearsal_table_ddl(_schema: &str) -> &'static str {
    ""
}

/// The store's header and its migration ledger, which schema inspection reads.
///
/// The header records the schema this binary builds. Only the schema owner
/// changes either table afterwards, so no runtime role writes them. The
/// ledger of a store created at its schema is empty.
fn render_header_ddl(schema: &str, network: Network) -> String {
    let header = render_store_header_ddl(
        schema,
        StoreIdentity::Canonical,
        &canonical_schema_support(),
        network,
    );
    format!("{header}\n\n{}", render_ledger_ddl(schema))
}

/// The migration ledger of the store in `schema`, with no step recorded.
pub(crate) fn render_ledger_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE {schema}.{LEDGER_TABLE} (
            from_schema INT4 NOT NULL,
            to_schema INT4 PRIMARY KEY CHECK (to_schema > from_schema),
            compat_floor INT4 NOT NULL,
            step_checksum BYTEA NOT NULL CHECK (octet_length(step_checksum) = 32),
            step_compatibility TEXT NOT NULL CHECK (step_compatibility IN ('blocking', 'online')),
            completed_units INT8 NULL,
            total_units INT8 NULL,
            started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            finished_at TIMESTAMPTZ NULL,
            CHECK ((completed_units IS NULL) = (total_units IS NULL))
        );"
    )
}

/// The single-row header table of an `identity` store, recorded at the schema
/// this binary builds.
pub(crate) fn render_store_header_ddl(
    schema: &str,
    identity: StoreIdentity,
    support: &SchemaSupport,
    network: Network,
) -> String {
    let identity = identity.as_str();
    let (written, floor) = (support.schema().get(), support.compat_floor().get());
    let network = zinder_core::wire::encode_zinder_native_chain_name(network);
    format!(
        "CREATE TABLE {schema}.{HEADER_TABLE} (
            id SMALLINT PRIMARY KEY CHECK (id = 1),
            identity TEXT NOT NULL,
            network TEXT NOT NULL,
            schema_version INT4 NOT NULL CHECK (schema_version >= 1),
            compat_floor INT4 NOT NULL CHECK (compat_floor BETWEEN 1 AND schema_version)
        );

        INSERT INTO {schema}.{HEADER_TABLE} (id, identity, network, schema_version, compat_floor)
            VALUES (1, '{identity}', '{network}', {written}, {floor});"
    )
}

/// The outputs each block spends, one encoded row per block keyed by height,
/// and the block's scripts in the chunks its row locates.
///
/// The row holds every spent output's value, creating height, and lock kind
/// without its script, so a values-only read never reads a script chunk.
fn render_spent_output_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE {schema}.block_spent_output (
            height INT8 PRIMARY KEY,
            row_bytes BYTEA NOT NULL
        );

        CREATE TABLE {schema}.block_spent_output_script (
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
        "CREATE TABLE {schema}.canonical_writer_park (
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
        "CREATE TABLE {schema}.canonical_writer_reorg_halt (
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
        "CREATE TABLE {schema}.tree_state_verification (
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
        "CREATE TABLE {schema}.writer_freshness (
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
        "CREATE TABLE {schema}.canonical_standard_fee (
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
CREATE TABLE {schema}.store_metadata (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    canonical_identity TEXT NOT NULL,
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

CREATE TABLE {schema}.canonical_writer_fence (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    owner_id TEXT NOT NULL,
    instance_id UUID NOT NULL DEFAULT pg_catalog.gen_random_uuid(),
    lease_term INT8 NOT NULL,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    fenced_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE {schema}.chain_epoch (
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
CREATE TABLE {schema}.settled_segment_catalog (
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
    end_sequence_digest_version INT4 NOT NULL,
    end_sequence_block_count INT8 NOT NULL,
    end_sequence_digest BYTEA NOT NULL
);

CREATE TABLE {schema}.settled_raw_block_segment_catalog (
    start_height INT8 PRIMARY KEY,
    end_height INT8 NOT NULL UNIQUE,
    end_hash BYTEA NOT NULL,
    segment_blocks INT4 NOT NULL,
    raw_block_content_sha256 BYTEA NOT NULL,
    raw_block_file_sha256 BYTEA NOT NULL,
    raw_block_index_sha256 BYTEA NOT NULL,
    raw_block_byte_len INT8 NOT NULL
);

CREATE TABLE {schema}.block_header (
    height INT8 PRIMARY KEY,
    block_hash BYTEA NOT NULL UNIQUE,
    previous_block_hash BYTEA NOT NULL,
    block_time INT8 NOT NULL,
    header_bytes BYTEA NOT NULL
);

CREATE TABLE {schema}.light_client_proof (
    height INT8 PRIMARY KEY,
    proof_row BYTEA NOT NULL
);

CREATE TABLE {schema}.live_tail_block (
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

CREATE TABLE {schema}.transaction_location (
    transaction_id BYTEA PRIMARY KEY,
    block_height INT8 NOT NULL,
    block_hash BYTEA NOT NULL,
    tx_index INT4 NOT NULL,
    is_coinbase BOOLEAN NOT NULL,
    raw_offset INT8 NOT NULL,
    raw_len INT8 NOT NULL,
    serialized_digest BYTEA NULL
);

CREATE INDEX idx_transaction_location_height
    ON {schema}.transaction_location (block_height);
"
    )
}

fn render_archive_and_mempool_ddl(schema: &str) -> String {
    format!(
        r"
CREATE TABLE {schema}.subtree_root (
    protocol INT2 NOT NULL,
    subtree_index INT4 NOT NULL,
    root_hash BYTEA NOT NULL,
    completing_height INT8 NOT NULL,
    PRIMARY KEY (protocol, subtree_index)
);

CREATE TABLE {schema}.tree_state_checkpoint (
    height INT8 PRIMARY KEY,
    block_hash BYTEA NOT NULL,
    block_time INT8 NOT NULL,
    frontiers_bytes BYTEA NOT NULL
);

CREATE TABLE {schema}.chain_event (
    event_sequence INT8 PRIMARY KEY,
    event_kind INT2 NOT NULL,
    epoch_id INT8 NOT NULL,
    payload_bytes BYTEA NOT NULL
);

CREATE TABLE {schema}.displaced_block (
    displacement_event_sequence INT8 NOT NULL,
    block_height INT8 NOT NULL,
    block_hash BYTEA NOT NULL,
    summary_payload BYTEA NOT NULL,
    detail_payload BYTEA NOT NULL,
    PRIMARY KEY (displacement_event_sequence, block_height, block_hash)
);

CREATE INDEX idx_displaced_block_hash
    ON {schema}.displaced_block (block_hash, displacement_event_sequence DESC);

CREATE TABLE {schema}.displaced_root (
    final_root_bytes BYTEA NOT NULL,
    protocol INT2 NOT NULL,
    displacement_event_sequence INT8 NOT NULL,
    block_height INT8 NOT NULL,
    block_hash BYTEA NOT NULL,
    PRIMARY KEY (final_root_bytes, protocol, displacement_event_sequence, block_height, block_hash)
);

CREATE TABLE {schema}.mempool_writer_state (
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

CREATE TABLE {schema}.mempool_tx (
    transaction_id BYTEA PRIMARY KEY,
    added_sequence INT8 NOT NULL,
    entry_bytes BYTEA NOT NULL,
    snapshot_wire_bytes INT8 CHECK (snapshot_wire_bytes > 0)
);

CREATE TABLE {schema}.mempool_event (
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
        let ddl = render_schema_ddl(&max_schema, Network::ZcashMainnet);
        assert!(ddl.contains("CREATE INDEX idx_transaction_location_height"));
        assert!(ddl.contains("CREATE INDEX idx_displaced_block_hash"));
        assert!(!ddl.contains(&format!("idx_{max_schema}_")));
    }
}
