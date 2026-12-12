//! PostgreSQL canonical schema definition (`postgres-canonical-v1`) and least-privilege setup.

use sha2::{Digest, Sha256};
use tokio_postgres::{Transaction, types::Type};
use zinder_store::StoreAdmissionError;

use crate::connection::PostgresClientPool;
use crate::{PostgresPoolConfig, PostgresStoreError};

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
    Admitted(u16),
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
        "SELECT EXISTS (SELECT FROM pg_class WHERE relnamespace = to_regnamespace($1))
             OR EXISTS (SELECT FROM pg_proc WHERE pronamespace = to_regnamespace($1))
             OR EXISTS (SELECT FROM pg_type WHERE typnamespace = to_regnamespace($1)),
             (SELECT count(*) FROM pg_attribute
              WHERE attrelid = to_regclass($1 || '.store_metadata') AND NOT attisdropped
                AND attname IN ('id','store_identity','schema_version','compat_floor','migration_journal')),
             to_regclass($1 || '.schema_migrations') IS NOT NULL",
        &[(&schema, Type::TEXT)],
    ).await.map_err(|err| PostgresStoreError::sql("locating canonical header", &err))?;
    if !shape.get::<_, bool>(0) {
        return Ok(HeaderProbe::MissingSchema);
    }
    if shape.get::<_, i64>(1) != 5 || !shape.get::<_, bool>(2) {
        return Err(StoreAdmissionError::RebuildRequired.into());
    }
    let header = read_header(txn, schema).await?;
    if let Some(row) = &header {
        admit_header(row)?;
    }
    verify_ledger(txn, schema).await?;
    if let Some(row) = header {
        verify_required_tables(txn, schema).await?;
        let version = u16::try_from(row.get::<_, i32>("schema_version"))
            .map_err(|_| StoreAdmissionError::RebuildRequired)?;
        return Ok(HeaderProbe::Admitted(version));
    }
    check_empty_tables(txn, schema).await?;
    Ok(HeaderProbe::EmptyTables)
}

async fn check_empty_tables(txn: &Transaction<'_>, schema: &str) -> Result<(), PostgresStoreError> {
    // Only the complete, empty schema provisioned by migration 1 can
    // lack a header. An empty metadata table alone does not establish this.
    let tables = txn
        .query_typed(
            "SELECT relname::text FROM pg_class WHERE relnamespace = to_regnamespace($1)
         AND relname <> 'schema_migrations' AND relkind IN ('r', 'p', 'f', 'm')",
            &[(&schema, Type::TEXT)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("identifying migrated canonical tables", &err))?;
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
    Ok(())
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

async fn verify_ledger(txn: &Transaction<'_>, schema: &str) -> Result<(), PostgresStoreError> {
    let ledger = txn.query_typed_opt(&format!(
        "SELECT checksum, backfill_cursor IS NOT NULL FROM {schema}.schema_migrations WHERE version = 1"
    ), &[]).await.map_err(|err| PostgresStoreError::sql("reading migration ledger", &err))?
        .ok_or(StoreAdmissionError::RebuildRequired)?;
    if ledger.get::<_, bool>(1) {
        return Err(StoreAdmissionError::MigrationInProgress.into());
    }
    if ledger.try_get::<_, &[u8]>(0).ok() != Some(Sha256::digest(BASELINE).as_slice()) {
        return Err(PostgresStoreError::admission(
            "migration 1 checksum mismatch",
        ));
    }
    Ok(())
}

async fn verify_required_tables(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let qualified: Vec<_> = REQUIRED_TABLES
        .iter()
        .map(|name| format!("{schema}.{name}"))
        .collect();
    if let Some(row) = txn
        .query_typed_opt(
            "SELECT name FROM unnest($1::text[]) AS name WHERE to_regclass(name) IS NULL LIMIT 1",
            &[(&qualified, Type::TEXT_ARRAY)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("checking required tables", &err))?
    {
        return Err(PostgresStoreError::admission(format!(
            "required table {} is missing",
            row.get::<_, &str>(0)
        )));
    }
    Ok(())
}

const BASELINE: &str = include_str!("../migrations/0001_canonical.sql");

/// Applies the embedded baseline and grants in the same transaction as its ledger entry.
/// An existing store must already have a valid ledger. No 0.x schema is modified.
pub async fn apply_migrations(config: PostgresPoolConfig) -> Result<(), PostgresStoreError> {
    let pool = PostgresClientPool::new_async(config).await?;
    let schema = pool.schema_name().to_owned();
    pool.with_write_transaction("applying canonical migrations", move |txn| {
        Box::pin(async move {
            // Role creation is shared across schemas in this database.
            txn.batch_execute("SELECT pg_advisory_xact_lock(917661204, 1)")
                .await
                .map_err(|err| PostgresStoreError::sql("locking canonical migrations", &err))?;
            if matches!(
                probe_schema(&txn, &schema).await?,
                HeaderProbe::MissingSchema
            ) {
                let exists = txn
                    .query_one("SELECT to_regnamespace($1) IS NOT NULL", &[&schema])
                    .await
                    .map_err(|err| PostgresStoreError::sql("locating schema", &err))?
                    .get::<_, bool>(0);
                if !exists {
                    txn.batch_execute(&format!("CREATE SCHEMA {schema}"))
                        .await
                        .map_err(|err| {
                            PostgresStoreError::sql("creating canonical schema", &err)
                        })?;
                }
                txn.batch_execute(&BASELINE.replace("@schema@", &schema))
                    .await
                    .map_err(|err| PostgresStoreError::sql("applying canonical baseline", &err))?;
                txn.execute(
                    &format!(
                        "INSERT INTO {schema}.schema_migrations (version, checksum) VALUES (1, $1)"
                    ),
                    &[&Sha256::digest(BASELINE).as_slice()],
                )
                .await
                .map_err(|err| PostgresStoreError::sql("recording canonical migration", &err))?;
                probe_schema(&txn, &schema).await?;
            }
            Ok((txn, ()))
        })
    })
    .await
}

/// Returns the verified schema version, or `None` for an empty namespace.
pub async fn migration_status(
    config: PostgresPoolConfig,
) -> Result<Option<u16>, PostgresStoreError> {
    let pool = PostgresClientPool::new_async(config).await?;
    Ok(match probe_header(&pool).await? {
        HeaderProbe::MissingSchema => None,
        HeaderProbe::EmptyTables => Some(CANONICAL_SCHEMA_FORMAT_VERSION),
        HeaderProbe::Admitted(version) => Some(version),
    })
}

/// Refuses runtime credentials with object creation or ownership rights.
/// Membership includes roles reached through `SET ROLE` without inherited privileges.
pub async fn check_runtime_role(config: PostgresPoolConfig) -> Result<(), PostgresStoreError> {
    let pool = PostgresClientPool::new_async(config).await?;
    let row = pool
        .query_typed_opt(
            "checking runtime privileges",
            "SELECT rolcreatedb OR rolcreaterole OR rolsuper
             OR has_database_privilege(current_database(), 'CREATE,TEMP')
             OR EXISTS (SELECT FROM pg_namespace WHERE has_schema_privilege(oid, 'CREATE'))
             OR EXISTS (SELECT FROM pg_namespace WHERE oid = to_regnamespace($1)
                        AND pg_has_role(current_user, nspowner, 'MEMBER'))
             OR EXISTS (SELECT FROM pg_class WHERE relnamespace = to_regnamespace($1)
                        AND pg_has_role(current_user, relowner, 'MEMBER'))
         FROM pg_roles WHERE rolname = current_user",
            &[(&pool.schema_name(), Type::TEXT)],
        )
        .await?;
    if row.is_none_or(|row| row.get::<_, bool>(0)) {
        return Err(PostgresStoreError::admission(
            "runtime role can create objects or assume ownership rights. Remove CREATE, TEMP, role administration, and membership in schema or relation owner roles",
        ));
    }
    Ok(())
}

/// Returns whether the migrated schema has a canonical header.
pub(crate) async fn require_schema(pool: &PostgresClientPool) -> Result<bool, PostgresStoreError> {
    match probe_header(pool).await? {
        HeaderProbe::MissingSchema => Err(PostgresStoreError::admission(
            "empty PostgreSQL schema: run zinder migrate apply before starting Zinder",
        )),
        HeaderProbe::EmptyTables => Ok(false),
        HeaderProbe::Admitted(_) => Ok(true),
    }
}
