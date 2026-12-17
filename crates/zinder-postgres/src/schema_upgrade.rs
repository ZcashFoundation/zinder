//! In-place schema upgrades of the PostgreSQL canonical store.
//!
//! The schema owner runs them with `zinder migrate apply`. Each step creates
//! one table and fills it from an existing one. It never changes or removes a
//! row the source schema wrote.
//!
//! 1. One transaction ends both writer terms, records the step in the ledger,
//!    and creates the table. From its commit on, no writer or reader opens
//!    the store, and the ended writers' commits fail.
//! 2. Each batch commits its rows together with the ledger's progress.
//! 3. One transaction checks that every row is there, finishes the ledger
//!    row, and records the new schema in the header.
//!
//! An interrupted step stays recorded. The next run continues after the last
//! row the new table holds.

use sha2::{Digest as _, Sha256};
use tokio_postgres::{Transaction, types::Type};
use zinder_core::Network;
use zinder_store::schema_admission::{
    AdmissionContext, AdmissionRole, Disposition, MigrationStep, SchemaSupport, SchemaVersion,
    SchemaWork, StepCompatibility, StoreEngine, StoreIdentity, StoreObservation, UpgradePlan,
};

use crate::{
    PostgresPoolConfig, PostgresStoreError,
    canonical_admission::require_open,
    connection::PostgresClientPool,
    schema::validate_schema_name,
    schema_inspection::{
        HEADER_TABLE, LEDGER_TABLE, inspect_canonical_store_in_txn,
        inspect_canonical_store_with_pool,
    },
};

const OPERATION: &str = "upgrading postgres canonical schema";
/// Rows one transaction copies. Unit-test stores hold only a few rows.
const BATCH_ROWS: u32 = if cfg!(test) { 2 } else { 256 };

/// One step: a table added to the store and filled from another, both keyed
/// by `height`.
#[derive(Clone, Debug)]
pub(crate) struct TableBackfill {
    step: MigrationStep,
    source: &'static str,
    target: &'static str,
    /// Column definitions of the new table, starting with its `height` key.
    columns: &'static str,
    /// Select list over the source that fills `columns`, in their order.
    selected: &'static str,
}

impl TableBackfill {
    /// Declares the step from `from` to the next schema.
    ///
    /// An older writer would not fill the new table, so the step raises the
    /// floor to its target schema.
    #[cfg_attr(
        not(any(test, zinder_migration_rehearsal)),
        expect(dead_code, reason = "no released schema has a step yet")
    )]
    pub(crate) fn new(
        from: SchemaVersion,
        (source, target): (&'static str, &'static str),
        columns: &'static str,
        selected: &'static str,
    ) -> Option<Self> {
        let to = SchemaVersion::new(from.get().checked_add(1)?)?;
        let definition = format!("{from}>{to}:{source}>{target}:{columns}:{selected}");
        let checksum = Sha256::digest(definition.as_bytes()).into();
        Some(Self {
            step: MigrationStep::new(from, to, to, checksum)?,
            source,
            target,
            columns,
            selected,
        })
    }
}

/// What [`upgrade_canonical_schema`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CanonicalSchemaUpgrade {
    /// The store already opens with this binary.
    NotNeeded,
    /// Every pending step finished, and the store records this schema.
    Finished(SchemaVersion),
}

/// The steps this binary can run, oldest first.
fn steps() -> Vec<TableBackfill> {
    #[cfg(zinder_migration_rehearsal)]
    return TableBackfill::new(
        SchemaVersion::BASELINE,
        ("block_header", crate::schema::REHEARSAL_TABLE),
        "height INT8 PRIMARY KEY, block_hash BYTEA NOT NULL, parent_hash BYTEA NOT NULL",
        // The sleep lets the rehearsal kill the owner's process mid-step.
        "height, CASE WHEN pg_catalog.pg_sleep(0.005) IS NULL THEN NULL ELSE block_hash END, \
         previous_block_hash",
    )
    .into_iter()
    .collect();
    #[cfg(not(zinder_migration_rehearsal))]
    Vec::new()
}

const BASELINE: SchemaSupport =
    SchemaSupport::baseline(StoreEngine::Postgres, StoreIdentity::Canonical);

/// The schema support that `steps` give a binary, or `None` when they do not
/// form one chain.
fn support_with(steps: &[TableBackfill]) -> Option<SchemaSupport> {
    let Some(last) = steps.last() else {
        return Some(BASELINE);
    };
    SchemaSupport::new(
        StoreEngine::Postgres,
        StoreIdentity::Canonical,
        last.step.to(),
        last.step.compat_floor(),
        steps.iter().map(|step| step.step.clone()).collect(),
    )
}

/// Returns the canonical PostgreSQL schema this binary supports, with the
/// steps that upgrade an older store to it.
#[must_use]
pub fn canonical_schema_support() -> SchemaSupport {
    support_with(&steps()).unwrap_or(BASELINE)
}

/// Upgrades the canonical schema `pool_config` names to this binary's schema,
/// in place, and continues a step an earlier run left unfinished.
///
/// The role must be a member of the role that owns the store's tables. Every
/// statement runs as that owner, and a new table gets the grants its source
/// table has.
///
/// # Errors
///
/// Returns the admission's refusal when the store is not one this binary can
/// upgrade, [`PostgresStoreError::SerializationFailure`] when another run
/// changed the store first, and any SQL failure. A recorded step stays, so a
/// later run continues.
pub async fn upgrade_canonical_schema(
    pool_config: &PostgresPoolConfig,
    network: Network,
) -> Result<CanonicalSchemaUpgrade, PostgresStoreError> {
    upgrade_with(pool_config, network, &steps()).await
}

async fn upgrade_with(
    pool_config: &PostgresPoolConfig,
    network: Network,
    steps: &[TableBackfill],
) -> Result<CanonicalSchemaUpgrade, PostgresStoreError> {
    let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
    let observation = inspect_canonical_store_with_pool(&pool).await?;
    let Some(plan) = pending_plan(&observation, network, steps)? else {
        return Ok(CanonicalSchemaUpgrade::NotNeeded);
    };
    let mut resumes = plan.resumes().is_some();
    for step in plan.steps() {
        let backfill = steps
            .iter()
            .find(|backfill| backfill.step == *step)
            .ok_or_else(|| PostgresStoreError::InvalidRequest {
                reason: "the planned upgrade step has no runner".to_owned(),
            })?;
        let run = StepRun {
            pool: &pool,
            schema: validate_schema_name(pool.schema_name())?.to_owned(),
            network,
            backfill,
            to: i32::from(step.to().get()),
        };
        if !resumes {
            run.begin(steps).await?;
        }
        resumes = false;
        while run.copy_batch().await? {}
        run.finish().await?;
    }
    Ok(CanonicalSchemaUpgrade::Finished(plan.target_schema()))
}

/// The upgrade the owner performs now, or `None` for a store that opens.
fn pending_plan(
    observation: &StoreObservation,
    network: Network,
    steps: &[TableBackfill],
) -> Result<Option<UpgradePlan>, PostgresStoreError> {
    let support = support_with(steps).ok_or_else(|| PostgresStoreError::InvalidRequest {
        reason: "this binary's upgrade steps do not form one chain".to_owned(),
    })?;
    let assessment = AdmissionContext::new(support, network)
        .with_owner_job()
        .assess(*observation);
    let disposition = assessment.disposition(AdmissionRole::SchemaOwner);
    if let Disposition::Perform(SchemaWork::Upgrade(plan)) = disposition {
        return Ok(Some(plan));
    }
    require_open(&assessment, disposition).map(|_| None)
}

fn changed(detail: String) -> PostgresStoreError {
    PostgresStoreError::SerializationFailure {
        operation: OPERATION,
        detail,
    }
}

struct StepRun<'run> {
    pool: &'run PostgresClientPool,
    schema: String,
    network: Network,
    backfill: &'run TableBackfill,
    to: i32,
}

impl StepRun<'_> {
    /// Ends both writer terms, records the step, and creates its table.
    async fn begin(&self, steps: &[TableBackfill]) -> Result<(), PostgresStoreError> {
        let (schema, backfill, network) =
            (self.schema.clone(), self.backfill.clone(), self.network);
        let steps = steps.to_vec();
        self.pool
            .with_write_transaction(OPERATION, move |txn| {
                Box::pin(async move {
                    fence_store_in_txn(&txn, &schema).await?;
                    let observed = inspect_canonical_store_in_txn(&txn, &schema).await?;
                    let next = pending_plan(&observed, network, &steps)?;
                    let still_first = next.is_some_and(|plan| {
                        plan.resumes().is_none() && plan.steps().first() == Some(&backfill.step)
                    });
                    if !still_first {
                        return Err(changed("another run changed the store first".to_owned()));
                    }
                    record_step_in_txn(&txn, &schema, &backfill).await?;
                    create_table_in_txn(&txn, &schema, &backfill).await?;
                    Ok((txn, ()))
                })
            })
            .await?;
        tracing::info!(
            target: "zinder::postgres",
            event = "canonical_schema_step_started",
            to_schema = self.to,
            "fenced both writers and recorded the canonical schema step"
        );
        Ok(())
    }

    /// Copies the next rows. Returns `false` when none were left.
    async fn copy_batch(&self) -> Result<bool, PostgresStoreError> {
        let (schema, backfill, to) = (self.schema.clone(), self.backfill.clone(), self.to);
        self.pool
            .with_write_transaction(OPERATION, move |txn| {
                Box::pin(async move {
                    assume_owner_in_txn(&txn, &schema).await?;
                    lock_unfinished_step_in_txn(&txn, &schema, to).await?;
                    let TableBackfill {
                        source,
                        target,
                        selected,
                        ..
                    } = backfill;
                    let copied = txn
                        .execute_typed(
                            &format!(
                                "INSERT INTO {schema}.{target} SELECT {selected} FROM \
                                 (SELECT * FROM {schema}.{source} WHERE height > \
                                      coalesce((SELECT max(height) FROM {schema}.{target}), -1) \
                                  ORDER BY height LIMIT {BATCH_ROWS}) next_rows"
                            ),
                            &[],
                        )
                        .await
                        .map_err(|error| sql(&error))?;
                    let copied =
                        i64::try_from(copied).map_err(|error| changed(error.to_string()))?;
                    txn.execute_typed(
                        &format!(
                            "UPDATE {schema}.{LEDGER_TABLE} \
                             SET completed_units = completed_units + $1 WHERE to_schema = $2"
                        ),
                        &[(&copied, Type::INT8), (&to, Type::INT4)],
                    )
                    .await
                    .map_err(|error| sql(&error))?;
                    Ok((txn, copied > 0))
                })
            })
            .await
    }

    /// Checks the rows, then records the new schema.
    async fn finish(&self) -> Result<(), PostgresStoreError> {
        let (schema, backfill, to) = (self.schema.clone(), self.backfill.clone(), self.to);
        self.pool
            .with_write_transaction(OPERATION, move |txn| {
                Box::pin(async move {
                    fence_store_in_txn(&txn, &schema).await?;
                    lock_unfinished_step_in_txn(&txn, &schema, to).await?;
                    let expected = count_in_txn(&txn, &schema, backfill.source).await?;
                    let found = count_in_txn(&txn, &schema, backfill.target).await?;
                    if expected != found {
                        return Err(changed(format!(
                            "the step to schema {to} filled {found} of {expected} rows"
                        )));
                    }
                    let floor = i32::from(backfill.step.compat_floor().get());
                    txn.execute_typed(
                        &format!(
                            "UPDATE {schema}.{LEDGER_TABLE} \
                             SET finished_at = clock_timestamp() WHERE to_schema = $1"
                        ),
                        &[(&to, Type::INT4)],
                    )
                    .await
                    .map_err(|error| sql(&error))?;
                    txn.execute_typed(
                        &format!(
                            "UPDATE {schema}.{HEADER_TABLE} \
                             SET schema_version = $1, compat_floor = $2 WHERE id = 1"
                        ),
                        &[(&to, Type::INT4), (&floor, Type::INT4)],
                    )
                    .await
                    .map_err(|error| sql(&error))?;
                    Ok((txn, ()))
                })
            })
            .await?;
        tracing::info!(
            target: "zinder::postgres",
            event = "canonical_schema_step_finished",
            to_schema = self.to,
            "upgraded the canonical store"
        );
        Ok(())
    }
}

fn sql(error: &tokio_postgres::Error) -> PostgresStoreError {
    PostgresStoreError::sql(OPERATION, error)
}

/// Runs the rest of `txn` as the role that owns the store's header table, so
/// every table of the store keeps one owner.
async fn assume_owner_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let row = txn
        .query_typed_one(
            "SELECT pg_catalog.quote_ident(pg_catalog.pg_get_userbyid(c.relowner)) \
             FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2",
            &[(&schema, Type::TEXT), (&HEADER_TABLE, Type::TEXT)],
        )
        .await
        .map_err(|error| sql(&error))?;
    let owner: String = row.get(0);
    txn.batch_execute(&format!("SET LOCAL ROLE {owner}"))
        .await
        .map_err(|error| sql(&error))
}

/// Takes the owner's locks in their fixed order and ends both writer terms.
///
/// The fence row comes first because each writer commit holds it: the wait
/// ends once the commit in progress does, and every later one fails.
async fn fence_store_in_txn(txn: &Transaction<'_>, schema: &str) -> Result<(), PostgresStoreError> {
    assume_owner_in_txn(txn, schema).await?;
    txn.batch_execute(&format!(
        "UPDATE {schema}.canonical_writer_fence
             SET lease_term = lease_term + 1,
                 lease_expires_at = clock_timestamp() - interval '1 millisecond'
             WHERE id = 1;
         UPDATE {schema}.mempool_writer_state
             SET writer_term = writer_term + 1,
                 heartbeat_expires_at = clock_timestamp() - interval '1 millisecond',
                 certification_lost_at = CASE WHEN certified_tip_height IS NOT NULL
                     THEN clock_timestamp() ELSE certification_lost_at END,
                 certified_tip_height = NULL, certified_tip_hash = NULL
             WHERE id = 1;
         LOCK TABLE {schema}.{HEADER_TABLE} IN ACCESS EXCLUSIVE MODE;"
    ))
    .await
    .map_err(|error| sql(&error))
}

async fn record_step_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    backfill: &TableBackfill,
) -> Result<(), PostgresStoreError> {
    let step = &backfill.step;
    let total = count_in_txn(txn, schema, backfill.source).await?;
    let compatibility = if step.compatibility() == StepCompatibility::Online {
        "online"
    } else {
        "blocking"
    };
    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.{LEDGER_TABLE} \
                 (from_schema, to_schema, compat_floor, step_checksum, step_compatibility, \
                  completed_units, total_units) \
             VALUES ($1, $2, $3, $4, $5, CASE WHEN $6 > 0 THEN 0 END, nullif($6, 0))"
        ),
        &[
            (&i32::from(step.from().get()), Type::INT4),
            (&i32::from(step.to().get()), Type::INT4),
            (&i32::from(step.compat_floor().get()), Type::INT4),
            (&step.checksum().as_slice(), Type::BYTEA),
            (&compatibility, Type::TEXT),
            (&total, Type::INT8),
        ],
    )
    .await
    .map_err(|error| sql(&error))?;
    Ok(())
}

/// Creates the step's table with the grants its source table has.
async fn create_table_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    backfill: &TableBackfill,
) -> Result<(), PostgresStoreError> {
    let TableBackfill {
        source,
        target,
        columns,
        ..
    } = backfill;
    txn.batch_execute(&format!("CREATE TABLE {schema}.{target} ({columns})"))
        .await
        .map_err(|error| sql(&error))?;
    let grants = txn
        .query_typed(
            "SELECT pg_catalog.format('GRANT %s ON %I.%I TO %s', g.privilege_type, $1, $3, \
                 CASE g.grantee WHEN 0 THEN 'PUBLIC' \
                     ELSE pg_catalog.quote_ident(pg_catalog.pg_get_userbyid(g.grantee)) END) \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) g \
             WHERE n.nspname = $1 AND c.relname = $2 AND g.grantee <> c.relowner",
            &[
                (&schema, Type::TEXT),
                (source, Type::TEXT),
                (target, Type::TEXT),
            ],
        )
        .await
        .map_err(|error| sql(&error))?;
    for grant in grants {
        txn.batch_execute(grant.get(0))
            .await
            .map_err(|error| sql(&error))?;
    }
    Ok(())
}

/// Locks the step's ledger row, so runs of the same step take turns.
async fn lock_unfinished_step_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    to: i32,
) -> Result<(), PostgresStoreError> {
    txn.query_typed_opt(
        &format!(
            "SELECT 1 FROM {schema}.{LEDGER_TABLE} \
             WHERE to_schema = $1 AND finished_at IS NULL FOR UPDATE"
        ),
        &[(&to, Type::INT4)],
    )
    .await
    .map_err(|error| sql(&error))?
    .map(|_| ())
    .ok_or_else(|| changed("another run already finished the step".to_owned()))
}

async fn count_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    table: &str,
) -> Result<i64, PostgresStoreError> {
    txn.query_typed_one(&format!("SELECT count(*) FROM {schema}.{table}"), &[])
        .await
        .map(|row| row.get(0))
        .map_err(|error| sql(&error))
}

#[cfg(test)]
#[path = "schema_upgrade_tests.rs"]
mod tests;
