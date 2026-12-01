//! Schema constants, DDL builders, and schema-name validation for the
//! segmented `PostgreSQL` benchmark arm.

use zinder_core::BlockHeight;

use crate::error::BenchError;

/// Schema contract revision for `postgres-segmented-storage` reports.
///
/// Version 4 externalizes settled segment blobs into [`super::segment_blob_store::SegmentBlobStore`] and
/// compacts wallet history into `wallet_address_tx_chunk` (`K = 128`),
/// `wallet_tx_spends`, `wallet_unspent_output`, and bounded live-tail tables.
pub const POSTGRES_SEGMENTED_SCHEMA_VERSION: u16 = 4;

/// Address-history entries packed into one full `wallet_address_tx_chunk` row.
pub const WALLET_ADDRESS_TX_CHUNK_ENTRIES: usize = 128;

/// Bytes of one packed address-history or spend entry: two `u32` and a txid.
pub const WALLET_PACKED_ENTRY_BYTES: usize = 40;

/// Wallet tables the footprint charges to the wallet rather than the canonical store.
pub const WALLET_PROJECTION_TABLES: [&str; 5] = [
    "wallet_unspent_output",
    "wallet_tx_spends",
    "wallet_address_tx_chunk",
    "wallet_live_address_tx",
    "wallet_live_spent_output",
];

/// Default schema name isolated from application and `v1` diagnostic tables.
pub const DEFAULT_POSTGRES_SEGMENTED_SCHEMA: &str = "zinder_bench_segmented";

/// Stable contract identity stamped into `{schema}.schema_meta`.
///
/// This layout keeps settled segment bytes in the segment blob store, serves
/// block-hash lookups from `block_header`, and stores the wallet as unspent
/// outputs, packed spends, and chunked address history with live-tail undo;
/// attach and validation refuse a schema with any other identity.
pub const POSTGRES_SEGMENTED_CONTRACT_IDENTITY: &str =
    "postgres-segmented-blob-store-chunked-wallet-benchmark";

/// Candidate identifier stamped into benchmark reports and errors.
pub const POSTGRES_SEGMENTED_CANDIDATE_ID: &str = "postgres-segmented-storage";

/// Hard upper bound for any settled segment payload (`256 MiB`).
pub const MAX_SETTLED_SEGMENT_BYTES: u64 = 256 * 1024 * 1024;

/// Default block span per settled segment sealed by the benchmark harness.
pub const DEFAULT_SETTLED_SEGMENT_BLOCKS: u32 = 1_000;

/// Default maximum block count retained in `{schema}.canonical_live_tail`.
pub const DEFAULT_LIVE_TAIL_MAX_BLOCKS: u32 = 128;

/// Writer identity stamped into `{schema}.canonical_writer_fence`.
pub const BENCHMARK_WRITER_ID: &str = "zinder-bench-segmented-writer";

/// Single-writer fence lease lifetime in milliseconds during active writes.
pub const BENCHMARK_LEASE_DURATION_MS: i64 = 30_000;

const MAX_POSTGRES_IDENTIFIER_LEN: usize = 63;

/// Validates an operator-supplied PostgreSQL schema identifier before DDL interpolation.
///
/// Only lowercase ASCII letters, ASCII digits, and underscores are accepted so
/// unquoted schema qualification behaves identically in SQL and catalog views.
pub fn validate_schema_name(schema_name: &str) -> Result<&str, BenchError> {
    if schema_name.is_empty() || schema_name.len() > MAX_POSTGRES_IDENTIFIER_LEN {
        return Err(BenchError::invalid_argument(format!(
            "postgres-segmented schema name `{schema_name}` must be 1..={MAX_POSTGRES_IDENTIFIER_LEN} bytes"
        )));
    }
    let mut chars = schema_name.chars();
    let first = chars.next().ok_or_else(|| {
        BenchError::invalid_argument("postgres-segmented schema name must not be empty")
    })?;
    if !(first.is_ascii_lowercase() || first == '_') {
        return Err(BenchError::invalid_argument(format!(
            "postgres-segmented schema name `{schema_name}` must start with lowercase ASCII letter or `_`"
        )));
    }
    if !chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_') {
        return Err(BenchError::invalid_argument(format!(
            "postgres-segmented schema name `{schema_name}` may only contain lowercase ASCII letters, digits, and `_`"
        )));
    }
    if schema_name.starts_with("pg_") || schema_name == "information_schema" {
        return Err(BenchError::invalid_argument(format!(
            "postgres-segmented schema name `{schema_name}` targets a reserved PostgreSQL namespace"
        )));
    }
    Ok(schema_name)
}

/// Builds DDL statements that create an isolated schema and unindexed bulk-load
/// tables. Settled segment bytes live in the segment blob store, so the
/// segment catalog holds only their identities.
///
/// Autovacuum stays off for every table until the post-build `VACUUM (FREEZE)`
/// resets it. The bulk `COPY` commits before the indexes are built, so
/// otherwise insert-triggered autovacuum scans the loaded tables during the
/// compared index build until each index build cancels it.
pub fn build_create_schema_sql(schema_name: &str) -> Result<String, BenchError> {
    let schema = validate_schema_name(schema_name)?;
    Ok([
        create_core_control_tables_sql(schema),
        create_settled_segment_table_sql(schema),
        create_canonical_tail_and_index_tables_sql(schema),
        create_mempool_tables_sql(schema),
        create_wallet_tables_sql(schema),
        disable_build_autovacuum_sql(schema),
    ]
    .join("\n"))
}

fn disable_build_autovacuum_sql(schema: &str) -> String {
    format!(
        r"
DO $$
DECLARE
    built_table TEXT;
BEGIN
    FOR built_table IN
        SELECT format('%I.%I', schemaname, tablename) FROM pg_tables WHERE schemaname = '{schema}'
    LOOP
        EXECUTE 'ALTER TABLE ' || built_table
            || ' SET (autovacuum_enabled = false, toast.autovacuum_enabled = false)';
    END LOOP;
END
$$;
"
    )
}

fn create_core_control_tables_sql(schema: &str) -> String {
    format!(
        r"
CREATE SCHEMA {schema};

CREATE TABLE {schema}.schema_meta (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    contract_identity TEXT NOT NULL,
    schema_version INTEGER NOT NULL CHECK (schema_version = {POSTGRES_SEGMENTED_SCHEMA_VERSION}),
    network TEXT NOT NULL,
    artifact_schema_version INTEGER NOT NULL,
    full_blocks BOOLEAN NOT NULL,
    max_segment_bytes BIGINT NOT NULL CHECK (max_segment_bytes > 0 AND max_segment_bytes <= {MAX_SETTLED_SEGMENT_BYTES}),
    settled_segment_blocks BIGINT NOT NULL CHECK (settled_segment_blocks > 0),
    live_tail_max_blocks BIGINT NOT NULL CHECK (live_tail_max_blocks > 0),
    completed BOOLEAN NOT NULL DEFAULT FALSE,
    build_report_validated BOOLEAN NOT NULL DEFAULT FALSE,
    first_height BIGINT NOT NULL,
    settled_tip_height BIGINT,
    live_tail_base_anchor_json TEXT NOT NULL,
    canonical_tip_height BIGINT NOT NULL,
    canonical_tip_hash BYTEA NOT NULL,
    expected_sequence_digest TEXT NOT NULL,
    fixture_format_version INTEGER NOT NULL,
    fixture_manifest_sha256 TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE {schema}.canonical_writer_fence (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    writer_epoch BIGINT NOT NULL CHECK (writer_epoch >= 1),
    writer_id TEXT NOT NULL,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE {schema}.chain_epoch (
    epoch BIGINT PRIMARY KEY,
    network TEXT NOT NULL,
    genesis_hash BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE {schema}.chain_event (
    sequence_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    epoch BIGINT NOT NULL REFERENCES {schema}.chain_epoch(epoch),
    event_kind TEXT NOT NULL CHECK (event_kind IN ('bulk_seed', 'tip_append', 'segment_seal', 'reorg_rollback')),
    height BIGINT NOT NULL,
    block_hash BYTEA NOT NULL,
    previous_hash BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
"
    )
}

fn create_settled_segment_table_sql(schema: &str) -> String {
    format!(
        r"
CREATE TABLE {schema}.canonical_settled_segment (
    segment_kind TEXT NOT NULL CHECK (segment_kind IN ('shielded', 'supplement', 'raw_block')),
    start_height BIGINT NOT NULL,
    end_height BIGINT NOT NULL,
    artifact_schema_version INTEGER NOT NULL,
    compression_codec TEXT NOT NULL CHECK (compression_codec IN ('none', 'zstd')),
    chunk_blocks INTEGER CHECK (
        (segment_kind = 'supplement' AND chunk_blocks = 16)
        OR (segment_kind <> 'supplement' AND chunk_blocks IS NULL)
    ),
    per_block_framing BOOLEAN NOT NULL CHECK (
        (segment_kind = 'raw_block' AND per_block_framing)
        OR (segment_kind <> 'raw_block' AND NOT per_block_framing)
    ),
    segment_sha256 BYTEA NOT NULL CHECK (octet_length(segment_sha256) = 32),
    index_sha256 BYTEA NOT NULL CHECK (octet_length(index_sha256) = 32),
    content_sha256 BYTEA NOT NULL CHECK (octet_length(content_sha256) = 32),
    segment_byte_len BIGINT NOT NULL CHECK (segment_byte_len > 0 AND segment_byte_len <= {MAX_SETTLED_SEGMENT_BYTES}),
    PRIMARY KEY (segment_kind, start_height, end_height),
    CHECK (start_height >= 0 AND end_height >= start_height)
);
"
    )
}

fn create_canonical_tail_and_index_tables_sql(schema: &str) -> String {
    format!(
        r"
CREATE TABLE {schema}.canonical_live_tail (
    height BIGINT PRIMARY KEY,
    block_hash BYTEA NOT NULL UNIQUE,
    previous_hash BYTEA NOT NULL,
    epoch BIGINT NOT NULL,
    compact_block_bytes BYTEA NOT NULL,
    canonical_facts_bytes BYTEA NOT NULL,
    raw_block_bytes BYTEA
);
ALTER TABLE {schema}.canonical_live_tail ALTER COLUMN raw_block_bytes SET STORAGE EXTERNAL;

CREATE TABLE {schema}.block_header (
    height BIGINT NOT NULL,
    block_hash BYTEA NOT NULL,
    previous_hash BYTEA NOT NULL,
    epoch BIGINT NOT NULL,
    version BIGINT NOT NULL,
    time_unix BIGINT NOT NULL,
    bits BIGINT NOT NULL,
    nonce BYTEA NOT NULL,
    merkle_root BYTEA NOT NULL,
    final_sapling_root BYTEA NOT NULL,
    sapling_commitment_tree_size BIGINT NOT NULL,
    orchard_commitment_tree_size BIGINT NOT NULL,
    ironwood_commitment_tree_size BIGINT NOT NULL,
    block_size_bytes BIGINT NOT NULL,
    transaction_count BIGINT NOT NULL
);

CREATE TABLE {schema}.tree_state_checkpoint (
    height BIGINT PRIMARY KEY,
    block_hash BYTEA NOT NULL UNIQUE,
    sapling_tree_size BIGINT NOT NULL,
    orchard_tree_size BIGINT NOT NULL,
    ironwood_tree_size BIGINT NOT NULL,
    commitment_bytes BYTEA NOT NULL,
    sapling_frontier BYTEA,
    orchard_frontier BYTEA,
    ironwood_frontier BYTEA
);

CREATE TABLE {schema}.transaction_location (
    txid BYTEA NOT NULL,
    block_height BIGINT NOT NULL,
    block_hash BYTEA NOT NULL,
    tx_index BIGINT NOT NULL,
    segment_kind SMALLINT NOT NULL DEFAULT 1
);

CREATE TABLE {schema}.subtree_root (
    pool SMALLINT NOT NULL CHECK (pool IN (1, 2, 3)),
    subtree_index BIGINT NOT NULL,
    root_hash BYTEA NOT NULL,
    completing_block_height BIGINT NOT NULL,
    completing_block_hash BYTEA NOT NULL,
    PRIMARY KEY (pool, subtree_index)
);
"
    )
}

fn create_mempool_tables_sql(schema: &str) -> String {
    format!(
        r"
CREATE TABLE {schema}.mempool_active_entry (
    txid BYTEA PRIMARY KEY,
    raw_tx_bytes BYTEA NOT NULL,
    tx_byte_len BIGINT NOT NULL CHECK (tx_byte_len > 0),
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE {schema}.mempool_event (
    sequence_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_kind TEXT NOT NULL CHECK (event_kind IN ('admit', 'evict_mined', 'evict_expired')),
    txid BYTEA NOT NULL,
    block_height BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
"
    )
}

/// Wallet tables.
///
/// - `wallet_unspent_output` holds only the outputs unspent at the tip.
/// - `wallet_tx_spends` packs, per creating transaction, one
///   `[output_index: u32 BE][spending_height: u32 BE][spending_txid: 32]`
///   entry per spent output in `(spending_height, output_index)` order.
/// - `wallet_address_tx_chunk` packs up to `K` settled address-history
///   entries `[height: u32 BE][tx_index: u32 BE][txid: 32]`; every chunk of
///   an address except its last holds exactly `K`.
/// - `wallet_live_address_tx` and `wallet_live_spent_output` hold the
///   history and the displaced outputs of blocks above the settled tip, so a
///   reorg above it restores the exact prior state.
fn create_wallet_tables_sql(schema: &str) -> String {
    let entry_bytes = WALLET_PACKED_ENTRY_BYTES;
    let chunk_entries = WALLET_ADDRESS_TX_CHUNK_ENTRIES;
    format!(
        r"
CREATE TABLE {schema}.wallet_unspent_output (
    address_key BYTEA NOT NULL,
    creating_txid BYTEA NOT NULL,
    output_index INTEGER NOT NULL CHECK (output_index >= 0),
    creating_height INTEGER NOT NULL CHECK (creating_height >= 0),
    value_zat BIGINT NOT NULL CHECK (value_zat >= 0)
);

CREATE TABLE {schema}.wallet_tx_spends (
    creating_txid BYTEA NOT NULL,
    spends BYTEA NOT NULL CHECK (
        octet_length(spends) > 0 AND octet_length(spends) % {entry_bytes} = 0
    )
);

CREATE TABLE {schema}.wallet_address_tx_chunk (
    address_key BYTEA NOT NULL,
    first_height INTEGER NOT NULL,
    first_tx_index INTEGER NOT NULL,
    last_height INTEGER NOT NULL,
    entry_count SMALLINT NOT NULL CHECK (entry_count BETWEEN 1 AND {chunk_entries}),
    entries BYTEA NOT NULL,
    CHECK (octet_length(entries) = {entry_bytes} * entry_count),
    CHECK (last_height >= first_height)
);
ALTER TABLE {schema}.wallet_address_tx_chunk ALTER COLUMN entries SET STORAGE EXTERNAL;

CREATE TABLE {schema}.wallet_live_address_tx (
    height INTEGER NOT NULL,
    tx_index INTEGER NOT NULL,
    address_key BYTEA NOT NULL,
    txid BYTEA NOT NULL,
    PRIMARY KEY (height, tx_index, address_key)
);
CREATE INDEX wallet_live_address_tx_address_idx
    ON {schema}.wallet_live_address_tx (address_key, height, tx_index);

CREATE TABLE {schema}.wallet_live_spent_output (
    spending_height INTEGER NOT NULL,
    creating_txid BYTEA NOT NULL,
    output_index INTEGER NOT NULL,
    address_key BYTEA NOT NULL,
    creating_height INTEGER NOT NULL,
    value_zat BIGINT NOT NULL,
    PRIMARY KEY (spending_height, creating_txid, output_index)
);

CREATE UNLOGGED TABLE {schema}.wallet_address_tx_staging (
    address_key BYTEA NOT NULL,
    height INTEGER NOT NULL,
    tx_index INTEGER NOT NULL,
    txid BYTEA NOT NULL
);

CREATE UNLOGGED TABLE {schema}.wallet_spend_staging (
    creating_txid BYTEA NOT NULL,
    output_index INTEGER NOT NULL,
    spending_height INTEGER NOT NULL,
    spending_txid BYTEA NOT NULL,
    address_key BYTEA NOT NULL,
    creating_height INTEGER NOT NULL,
    value_zat BIGINT NOT NULL
);
"
    )
}

/// Builds finalization DDL that adds canonical primary keys and secondary
/// lookup indexes after bulk `COPY` ingest completes.
///
/// Block-hash lookups use the `block_header_hash_key` unique index; no
/// second hash-keyed copy of the headers exists.
pub fn build_finalize_schema_sql(schema_name: &str) -> Result<String, BenchError> {
    let schema = validate_schema_name(schema_name)?;
    Ok(format!(
        r"
ALTER TABLE {schema}.block_header
    ADD CONSTRAINT block_header_pkey PRIMARY KEY (height),
    ADD CONSTRAINT block_header_hash_key UNIQUE (block_hash);

CREATE UNIQUE INDEX canonical_settled_segment_end_height_idx
    ON {schema}.canonical_settled_segment (segment_kind, end_height DESC, start_height ASC);

ALTER TABLE {schema}.transaction_location
    ADD CONSTRAINT transaction_location_pkey PRIMARY KEY (txid, block_height, tx_index);

CREATE INDEX transaction_location_height_idx
    ON {schema}.transaction_location (block_height, tx_index);
"
    ))
}

/// Builds the wallet finalization, timed apart from the canonical tables so
/// wallet and canonical build costs separate.
///
/// It folds the staged settled history into `K`-entry chunks per address,
/// moves the history above `settled_tip` to the live table, packs every
/// staged spend per creating transaction, keeps the displaced outputs of the
/// spends above `settled_tip` as live undo, drops the staging tables, and
/// adds the primary keys.
pub fn build_wallet_finalize_schema_sql(
    schema_name: &str,
    settled_tip: Option<BlockHeight>,
) -> Result<String, BenchError> {
    let schema = validate_schema_name(schema_name)?;
    let settled = settled_tip.map_or(-1, |height| i64::from(height.value()));
    let chunk_entries = WALLET_ADDRESS_TX_CHUNK_ENTRIES;
    Ok(format!(
        r"
INSERT INTO {schema}.wallet_address_tx_chunk
    (address_key, first_height, first_tx_index, last_height, entry_count, entries)
SELECT
    address_key,
    (MIN(first_key) >> 32)::INTEGER,
    (MIN(first_key) & 4294967295)::INTEGER,
    MAX(height),
    COUNT(*)::SMALLINT,
    string_agg(int4send(height) || int4send(tx_index) || txid, ''::BYTEA ORDER BY height, tx_index)
FROM (
    SELECT
        address_key, height, tx_index, txid,
        ((height::BIGINT << 32) | tx_index::BIGINT) AS first_key,
        (row_number() OVER (PARTITION BY address_key ORDER BY height, tx_index) - 1)
            / {chunk_entries} AS chunk_ordinal
    FROM {schema}.wallet_address_tx_staging
    WHERE height <= {settled}
) AS staged
GROUP BY address_key, chunk_ordinal;

INSERT INTO {schema}.wallet_live_address_tx (height, tx_index, address_key, txid)
SELECT height, tx_index, address_key, txid
FROM {schema}.wallet_address_tx_staging
WHERE height > {settled};

INSERT INTO {schema}.wallet_tx_spends (creating_txid, spends)
SELECT
    creating_txid,
    string_agg(
        int4send(output_index) || int4send(spending_height) || spending_txid,
        ''::BYTEA ORDER BY spending_height, output_index
    )
FROM {schema}.wallet_spend_staging
GROUP BY creating_txid;

INSERT INTO {schema}.wallet_live_spent_output
    (spending_height, creating_txid, output_index, address_key, creating_height, value_zat)
SELECT spending_height, creating_txid, output_index, address_key, creating_height, value_zat
FROM {schema}.wallet_spend_staging
WHERE spending_height > {settled};

DROP TABLE {schema}.wallet_address_tx_staging;
DROP TABLE {schema}.wallet_spend_staging;

ALTER TABLE {schema}.wallet_unspent_output
    ADD CONSTRAINT wallet_unspent_output_pkey PRIMARY KEY (address_key, creating_txid, output_index);
ALTER TABLE {schema}.wallet_tx_spends
    ADD CONSTRAINT wallet_tx_spends_pkey PRIMARY KEY (creating_txid);
ALTER TABLE {schema}.wallet_address_tx_chunk
    ADD CONSTRAINT wallet_address_tx_chunk_pkey PRIMARY KEY (address_key, first_height, first_tx_index);
"
    ))
}

/// Builds `ANALYZE` statements covering every canonical and operational table
/// before steady-state reads and tip-following begin.
pub fn build_analyze_sql(schema_name: &str) -> Result<String, BenchError> {
    let schema = validate_schema_name(schema_name)?;
    Ok(format!(
        r"
ANALYZE {schema}.schema_meta;
ANALYZE {schema}.canonical_writer_fence;
ANALYZE {schema}.chain_epoch;
ANALYZE {schema}.chain_event;
ANALYZE {schema}.canonical_settled_segment;
ANALYZE {schema}.canonical_live_tail;
ANALYZE {schema}.block_header;
ANALYZE {schema}.tree_state_checkpoint;
ANALYZE {schema}.transaction_location;
ANALYZE {schema}.subtree_root;
ANALYZE {schema}.mempool_active_entry;
ANALYZE {schema}.mempool_event;
"
    ))
}

/// Builds `ANALYZE` statements for the wallet tables.
pub fn build_wallet_analyze_sql(schema_name: &str) -> Result<String, BenchError> {
    let schema = validate_schema_name(schema_name)?;
    Ok(WALLET_PROJECTION_TABLES
        .map(|table| format!("ANALYZE {schema}.{table};"))
        .join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_name_validation_accepts_and_rejects_boundaries() -> Result<(), BenchError> {
        assert_eq!(
            validate_schema_name(DEFAULT_POSTGRES_SEGMENTED_SCHEMA)?,
            DEFAULT_POSTGRES_SEGMENTED_SCHEMA
        );
        assert!(validate_schema_name("").is_err());
        assert!(validate_schema_name("UpperCase").is_err());
        assert!(validate_schema_name("123start").is_err());
        assert!(validate_schema_name("bad-dash").is_err());
        assert!(validate_schema_name("bad;sql").is_err());
        assert!(validate_schema_name("pg_catalog_copy").is_err());
        assert!(validate_schema_name("information_schema").is_err());
        assert!(validate_schema_name(&"a".repeat(64)).is_err());
        assert_eq!(validate_schema_name(&"a".repeat(63))?.len(), 63);
        Ok(())
    }

    #[test]
    fn generated_ddl_enforces_external_toast_constraints_and_pooler_safety()
    -> Result<(), BenchError> {
        let create_sql = build_create_schema_sql(DEFAULT_POSTGRES_SEGMENTED_SCHEMA)?;
        let finalize_sql = build_finalize_schema_sql(DEFAULT_POSTGRES_SEGMENTED_SCHEMA)?
            + &build_wallet_finalize_schema_sql(
                DEFAULT_POSTGRES_SEGMENTED_SCHEMA,
                Some(BlockHeight::new(9)),
            )?;
        let analyze_sql = build_analyze_sql(DEFAULT_POSTGRES_SEGMENTED_SCHEMA)?
            + &build_wallet_analyze_sql(DEFAULT_POSTGRES_SEGMENTED_SCHEMA)?;

        for expected_fragment in [
            "SET STORAGE EXTERNAL",
            "chunk_blocks = 16",
            "per_block_framing",
            "clock_timestamp()",
            "268435456",
            "zinder_bench_segmented.canonical_settled_segment",
            "zinder_bench_segmented.canonical_live_tail",
            "zinder_bench_segmented.tree_state_checkpoint",
            "zinder_bench_segmented.wallet_address_tx_chunk",
            "zinder_bench_segmented.wallet_live_spent_output",
            "zinder_bench_segmented.transaction_location",
        ] {
            assert!(
                create_sql.contains(expected_fragment),
                "missing `{expected_fragment}` in create SQL"
            );
        }

        for forbidden_session_feature in ["LISTEN ", "NOTIFY ", "CREATE TEMP TABLE", "pg_advisory"]
        {
            assert!(!create_sql.contains(forbidden_session_feature));
            assert!(!finalize_sql.contains(forbidden_session_feature));
            assert!(!analyze_sql.contains(forbidden_session_feature));
        }

        assert!(!create_sql.contains("segment_bytes BYTEA"));
        assert!(!create_sql.contains("block_hash_index"));
        assert!(finalize_sql.contains("canonical_settled_segment_end_height_idx"));
        assert!(finalize_sql.contains("transaction_location_height_idx"));
        assert!(finalize_sql.contains("WHERE height <= 9"));
        assert!(finalize_sql.contains("/ 128 AS chunk_ordinal"));
        assert!(finalize_sql.contains("DROP TABLE zinder_bench_segmented.wallet_spend_staging"));
        for table in WALLET_PROJECTION_TABLES {
            assert!(analyze_sql.contains(&format!("ANALYZE zinder_bench_segmented.{table};")));
        }
        Ok(())
    }

    #[test]
    fn generated_ddl_disables_autovacuum_on_every_built_table_after_creating_it()
    -> Result<(), BenchError> {
        let create_sql = build_create_schema_sql(DEFAULT_POSTGRES_SEGMENTED_SCHEMA)?;
        let disable = create_sql
            .find("autovacuum_enabled = false, toast.autovacuum_enabled = false")
            .ok_or_else(|| BenchError::invalid_argument("create SQL keeps autovacuum enabled"))?;
        let last_table = create_sql
            .rfind("CREATE TABLE")
            .ok_or_else(|| BenchError::invalid_argument("create SQL creates no table"))?;
        assert!(
            last_table < disable,
            "autovacuum is disabled before every table exists"
        );
        assert!(create_sql.contains("WHERE schemaname = 'zinder_bench_segmented'"));
        Ok(())
    }
}
