//! PostgreSQL canonical schema definition (`postgres-canonical-v1`) and least-privilege setup.

use sha2::{Digest, Sha256};
use tokio_postgres::{Transaction, types::Type};
use zinder_core::Network;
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

// Operators and the checksummed migration SQL also use the search path.
// Listing pg_temp last prevents implicit precedence over the catalog.
async fn use_catalog_path(txn: &Transaction<'_>) -> Result<(), PostgresStoreError> {
    txn.batch_execute("SET LOCAL search_path = pg_catalog, pg_temp")
        .await
        .map_err(|err| PostgresStoreError::sql("setting the catalog search path", &err))
}

async fn probe_schema(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<HeaderProbe, PostgresStoreError> {
    use_catalog_path(txn).await?;
    // Namespace dependencies cover schema objects such as collations, operators,
    // and text search configurations. Pinned system relations can lack a dependency.
    let shape = txn.query_typed_one(
        "SELECT EXISTS (SELECT FROM pg_catalog.pg_class WHERE relnamespace = pg_catalog.to_regnamespace($1))
             OR EXISTS (SELECT FROM pg_catalog.pg_depend
                        WHERE refclassid = 'pg_catalog.pg_namespace'::pg_catalog.regclass
                          AND refobjid = pg_catalog.to_regnamespace($1)),
             (SELECT pg_catalog.count(*) FROM pg_catalog.pg_attribute
              WHERE attrelid = pg_catalog.to_regclass($1 || '.store_metadata') AND NOT attisdropped
                AND attname IN ('id','store_identity','schema_version','compat_floor','migration_journal')),
             pg_catalog.to_regclass($1 || '.schema_migrations') IS NOT NULL",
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
            "SELECT relname::pg_catalog.text FROM pg_catalog.pg_class
             WHERE relnamespace = pg_catalog.to_regnamespace($1)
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
            "SELECT name FROM pg_catalog.unnest($1::pg_catalog.text[]) AS name
             WHERE pg_catalog.to_regclass(name) IS NULL LIMIT 1",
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

pub(crate) enum SchemaOperation {
    Migration,
    Construction,
}

/// Serialize migration probes with first-header publication. Independent
/// constructions can share the database lock and still take their own fences.
pub(crate) async fn lock_schema(
    txn: &Transaction<'_>,
    operation: SchemaOperation,
) -> Result<(), PostgresStoreError> {
    let sql = match operation {
        SchemaOperation::Migration => "SELECT pg_catalog.pg_advisory_xact_lock(917661204, 1)",
        SchemaOperation::Construction => {
            "SELECT pg_catalog.pg_advisory_xact_lock_shared(917661204, 1)"
        }
    };
    txn.batch_execute(sql)
        .await
        .map_err(|err| PostgresStoreError::sql("locking canonical schema initialization", &err))
}

const BASELINE: &str = include_str!("../migrations/0001_canonical.sql");

pub(crate) fn admit_network(name: &str, expected: Network) -> Result<(), PostgresStoreError> {
    let stored = zinder_core::wire::decode_zinder_native_chain_name(name)
        .map_err(|err| PostgresStoreError::admission(err.to_string()))?;
    if stored != expected {
        return Err(PostgresStoreError::admission(format!(
            "stored network {stored:?} != {expected:?}"
        )));
    }
    Ok(())
}

async fn probe_migration_schema(
    txn: &Transaction<'_>,
    schema: &str,
    network: Network,
) -> Result<HeaderProbe, PostgresStoreError> {
    let probe = probe_schema(txn, schema).await?;
    if let HeaderProbe::Admitted(_) = probe {
        // Only the writer's first construction binds an empty schema to a network.
        let row = txn
            .query_typed_one(
                &format!("SELECT network FROM {schema}.store_metadata WHERE id = 1"),
                &[],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("reading the migration network", &err))?;
        let name = row
            .try_get::<_, &str>(0)
            .map_err(|_| StoreAdmissionError::RebuildRequired)?;
        admit_network(name, network)?;
    }
    Ok(probe)
}

/// Applies the embedded baseline and grants in the same transaction as its ledger entry.
/// An existing store must have a valid ledger and match the configured network.
pub async fn apply_migrations(
    config: PostgresPoolConfig,
    network: Network,
) -> Result<(), PostgresStoreError> {
    apply_baseline(config, network, BASELINE).await
}

async fn apply_baseline(
    config: PostgresPoolConfig,
    network: Network,
    sql: &str,
) -> Result<(), PostgresStoreError> {
    let pool = PostgresClientPool::new_async(config).await?;
    let schema = pool.schema_name().to_owned();
    let ddl = sql.replace("@schema@", &schema);
    pool.with_bounded_write_transaction("applying canonical migrations", move |txn| {
        Box::pin(async move {
            lock_schema(&txn, SchemaOperation::Migration).await?;
            if matches!(
                probe_migration_schema(&txn, &schema, network).await?,
                HeaderProbe::MissingSchema
            ) {
                let exists = txn
                    .query_one(
                        "SELECT pg_catalog.to_regnamespace($1) IS NOT NULL",
                        &[&schema],
                    )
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
                txn.batch_execute(&ddl)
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
                probe_migration_schema(&txn, &schema, network).await?;
            }
            Ok((txn, ()))
        })
    })
    .await
}

/// Returns the verified schema version for this network, or `None` for an empty namespace.
pub async fn migration_status(
    config: PostgresPoolConfig,
    network: Network,
) -> Result<Option<u16>, PostgresStoreError> {
    let pool = PostgresClientPool::new_async(config).await?;
    let schema = pool.schema_name().to_owned();
    let probe = pool
        .with_read_transaction("checking migration status", move |txn| {
            Box::pin(async move {
                let probe = probe_migration_schema(&txn, &schema, network).await?;
                Ok((txn, probe))
            })
        })
        .await?;
    Ok(match probe {
        HeaderProbe::MissingSchema => None,
        HeaderProbe::EmptyTables => Some(CANONICAL_SCHEMA_FORMAT_VERSION),
        HeaderProbe::Admitted(version) => Some(version),
    })
}

/// Maximum privileges for a runtime connection, independent of the login's role names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PostgresRuntimeRole {
    /// Serving processes may read canonical data and the migration ledger.
    Reader,
    /// Ingest may also change canonical data and reset incomplete construction.
    Writer,
}

/// Refuses credentials that can administer the database or exceed the runtime's data grants.
pub async fn check_runtime_role(
    config: PostgresPoolConfig,
    role: PostgresRuntimeRole,
) -> Result<(), PostgresStoreError> {
    let pool = PostgresClientPool::new_async(config).await?;
    let schema = pool.schema_name().to_owned();
    let privileges = pool
        .with_read_transaction("checking runtime privileges", move |txn| {
            Box::pin(async move {
                use_catalog_path(&txn).await?;
                let row = txn
                    .query_typed_one(
                        include_str!("runtime_privileges.sql"),
                        &[
                            (&schema, Type::TEXT),
                            (&(role == PostgresRuntimeRole::Writer), Type::BOOL),
                            (&REQUIRED_TABLES, Type::TEXT_ARRAY),
                            (
                                &crate::writer::CONSTRUCTION_RESET_TABLES.as_slice(),
                                Type::TEXT_ARRAY,
                            ),
                        ],
                    )
                    .await
                    .map_err(|err| PostgresStoreError::sql("checking runtime privileges", &err))?;
                Ok((txn, row))
            })
        })
        .await?;
    if privileges.get::<_, bool>("can_administer") {
        return Err(PostgresStoreError::admission(
            "runtime role can create objects or assume ownership rights. Remove CREATE, TEMP, role administration, and membership in database, schema, or relation owner roles",
        ));
    }
    if privileges.get::<_, bool>("has_privileged_role") {
        return Err(PostgresStoreError::admission(
            "runtime login or one of its roles has REPLICATION or BYPASSRLS, or is a predefined PostgreSQL role. Remove the attribute or role membership",
        ));
    }
    if privileges.get::<_, bool>("excess_data_privileges") {
        return Err(PostgresStoreError::admission(
            "runtime role exceeds the permitted PostgreSQL data grants. Check the runtime URL and restore the migration grants",
        ));
    }
    Ok(())
}

/// Waits for role admission during startup, retrying transient failures.
///
/// Drop the future on shutdown to interrupt an in-flight read or retry delay.
/// One-shot probes can use [`check_runtime_role`] for a single bounded attempt.
pub async fn wait_for_runtime_role(
    config: &PostgresPoolConfig,
    role: PostgresRuntimeRole,
) -> Result<(), PostgresStoreError> {
    loop {
        match check_runtime_role(config.clone(), role).await {
            Err(error) if !error.is_fatal_for_reader() => {
                tracing::warn!(
                    target: "zinder::postgres",
                    %error,
                    "PostgreSQL role check unavailable, retrying"
                );
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
            outcome => return outcome,
        }
    }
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use zinder_testkit::postgres::with_runtime_database;

    use super::*;

    async fn blocked_by(client: &tokio_postgres::Client, pid: i32) -> eyre::Result<i32> {
        Ok(tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(row) = client
                    .query_opt(
                        "SELECT pid FROM pg_catalog.pg_locks WHERE NOT granted AND $1 = ANY(pg_catalog.pg_blocking_pids(pid)) LIMIT 1",
                        &[&pid],
                    ).await? {
                    return Ok::<i32, tokio_postgres::Error>(row.get(0));
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await??)
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn concurrent_first_migrations_share_cluster_roles() -> eyre::Result<()> {
        with_runtime_database(async |first| {
            let sql = BASELINE
                .replace("zinder_reader", &first.fresh_role_name())
                .replace("zinder_writer", &first.fresh_role_name());
            with_runtime_database(async |second| {
                let left = PostgresPoolConfig::new(first.url.as_str().to_owned().into(), "canonical");
                let right = PostgresPoolConfig::new(second.url.as_str().to_owned().into(), "canonical");
                // Hold the first transaction after CREATE ROLE until the other database
                // has attempted to insert the same role into the shared catalog.
                let paused = format!("{sql}\nSELECT pg_catalog.pg_advisory_xact_lock(917661204, 2);");
                let pid: i32 = first.admin.query_one(
                    "SELECT pg_catalog.pg_backend_pid(), pg_catalog.pg_advisory_lock(917661204, 2)", &[]
                ).await?.get(0);
                let first_apply = apply_baseline(left.clone(), Network::ZcashRegtest, &paused);
                tokio::pin!(first_apply);
                let blocking_pid = tokio::select! {
                    result = &mut first_apply => eyre::bail!("first migration ended early: {result:?}"),
                    waiting = blocked_by(&first.admin, pid) => waiting?,
                };
                let second_apply = apply_baseline(right.clone(), Network::ZcashRegtest, &sql);
                tokio::pin!(second_apply);
                tokio::select! {
                    result = &mut second_apply => eyre::bail!("second migration ended early: {result:?}"),
                    waiting = blocked_by(&first.admin, blocking_pid) => { waiting?; }
                }
                first.admin.batch_execute("SELECT pg_catalog.pg_advisory_unlock(917661204, 2)").await?;
                tokio::try_join!(first_apply, second_apply)?;
                assert_eq!(migration_status(left, Network::ZcashRegtest).await?, Some(1));
                assert_eq!(migration_status(right, Network::ZcashRegtest).await?, Some(1));
                Ok(())
            }).await
        }).await
    }
}
