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
    let invalid = |_| zinder_store::StoreAdmissionError::RebuildRequired;
    let version = |name: &str| {
        let recorded_version = row.try_get::<_, i32>(name).map_err(invalid)?;
        u16::try_from(recorded_version)
            .map_err(|_| zinder_store::StoreAdmissionError::RebuildRequired)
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
            if inspect(&txn, &schema).await?.is_none() {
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
                inspect(&txn, &schema).await?;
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
    inspect_pool(&pool).await
}

/// Refuses runtime credentials that can create objects, including inherited privileges.
pub async fn check_runtime_role(config: PostgresPoolConfig) -> Result<(), PostgresStoreError> {
    let pool = PostgresClientPool::new_async(config).await?;
    let row = pool
        .query_typed_opt(
            "checking runtime privileges",
            "SELECT rolcreatedb OR rolcreaterole OR rolsuper
             OR has_database_privilege(current_database(), 'CREATE,TEMP')
             OR EXISTS (SELECT FROM pg_namespace WHERE has_schema_privilege(oid, 'CREATE'))
         FROM pg_roles WHERE rolname = current_user",
            &[],
        )
        .await?;
    if row.is_none_or(|row| row.get::<_, bool>(0)) {
        return Err(PostgresStoreError::admission(
            "runtime role can create objects: remove CREATE, TEMP, and role administration privileges, and use the schema owner only for zinder migrate",
        ));
    }
    require_schema(&pool).await
}

pub(crate) async fn require_schema(pool: &PostgresClientPool) -> Result<(), PostgresStoreError> {
    if !probe_header(pool).await? {
        return Err(PostgresStoreError::admission(
            "empty PostgreSQL schema: run zinder migrate apply before starting Zinder",
        ));
    }
    Ok(())
}

pub(crate) async fn probe_header(pool: &PostgresClientPool) -> Result<bool, PostgresStoreError> {
    Ok(inspect_pool(pool).await?.is_some())
}

async fn inspect_pool(pool: &PostgresClientPool) -> Result<Option<u16>, PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    pool.with_read_transaction("admitting canonical schema", move |txn| {
        Box::pin(async move {
            let version = inspect(&txn, &schema).await?;
            Ok((txn, version))
        })
    })
    .await
}

async fn inspect(txn: &Transaction<'_>, schema: &str) -> Result<Option<u16>, PostgresStoreError> {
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
        return Ok(None);
    }
    if shape.get::<_, i64>(1) != 5 || !shape.get::<_, bool>(2) {
        return Err(StoreAdmissionError::RebuildRequired.into());
    }
    let header = txn.query_typed_opt(
        &format!("SELECT store_identity, schema_version, compat_floor, migration_journal IS NOT NULL AS migrating
                  FROM {schema}.store_metadata WHERE id = 1"), &[],
    ).await.map_err(|err| PostgresStoreError::sql("admitting canonical header", &err))?;
    let version = if let Some(row) = header {
        admit_header(&row)?;
        u16::try_from(row.get::<_, i32>("schema_version"))
            .map_err(|_| StoreAdmissionError::RebuildRequired)?
    } else {
        CANONICAL_SCHEMA_FORMAT_VERSION
    };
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
    Ok(Some(version))
}
