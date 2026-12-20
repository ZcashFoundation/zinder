//! In-place schema upgrades of the PostgreSQL canonical store and wallet.
//!
//! The schema owner runs them with `zinder migrate apply`. Each store keeps
//! its own header, ledger, and writer fence in its own schema, and one runner
//! upgrades either. Each step creates one table and fills it from an existing
//! one. It never changes or removes a row the source schema wrote.
//!
//! 1. One transaction ends the store's writer terms, records the step in the
//!    ledger, and creates the table. From its commit on, no writer or reader
//!    opens the store, and the ended writers' commits fail.
//! 2. Each batch commits its rows together with the ledger's progress.
//! 3. One transaction checks that every row is there, finishes the ledger
//!    row, and records the new schema in the header. A wallet's
//!    `wallet_control` row records it in the same transaction.
//!
//! Every transaction runs as the store's owner with `row_security` off, so a
//! row-level security policy that would filter the owner's rows fails the
//! step instead of shortening what it counts and copies.
//!
//! An interrupted step stays recorded. The next run continues after the last
//! row the new table holds.

use sha2::{Digest as _, Sha256};
use tokio_postgres::{Transaction, types::Type};
use zinder_core::Network;
use zinder_store::schema_admission::{
    AdmissionContext, AdmissionRole, Disposition, MigrationStep, SchemaSupport, SchemaVersion,
    SchemaWork, StepCompatibility, StoreEngine, StoreIdentity, StoreObservation,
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

/// Rows one transaction copies. Unit-test stores hold only a few rows.
const BATCH_ROWS: u32 = if cfg!(test) { 2 } else { 256 };

/// The store a run upgrades.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum UpgradedStore {
    /// The chain store, which the canonical and mempool writers write.
    Canonical,
    /// The wallet projection, which the projector writes.
    Wallet,
}

impl UpgradedStore {
    const fn identity(self) -> StoreIdentity {
        match self {
            Self::Canonical => StoreIdentity::Canonical,
            Self::Wallet => StoreIdentity::Wallet,
        }
    }

    const fn operation(self) -> &'static str {
        match self {
            Self::Canonical => "upgrading postgres canonical schema",
            Self::Wallet => "upgrading postgres wallet schema",
        }
    }

    const fn baseline(self) -> SchemaSupport {
        SchemaSupport::baseline(StoreEngine::Postgres, self.identity())
    }

    /// The steps this binary can run on the store, oldest first.
    fn steps(self) -> Vec<TableBackfill> {
        match self {
            Self::Canonical => canonical_steps(),
            Self::Wallet => wallet_steps(),
        }
    }

    fn sql(self, error: &tokio_postgres::Error) -> PostgresStoreError {
        PostgresStoreError::sql(self.operation(), error)
    }

    fn changed(self, detail: String) -> PostgresStoreError {
        PostgresStoreError::SerializationFailure {
            operation: self.operation(),
            detail,
        }
    }

    /// The statements that end the store's writer terms and then lock its
    /// header, in the owner's fixed lock order.
    ///
    /// The fence row comes first because each writer commit holds it: the
    /// wait ends once the commit in progress does, and every later one fails.
    ///
    /// A wallet that no projector has claimed has no fence row, and a claim
    /// could insert one while the step is recorded. The owner therefore
    /// inserts the row itself, with an expired lease. Its insert waits for a
    /// claim in progress and then ends that claim's term.
    fn fence_sql(self, schema: &str) -> String {
        match self {
            Self::Canonical => format!(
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
            ),
            Self::Wallet => format!(
                "INSERT INTO {schema}.wallet_writer_fence AS fence
                         (id, owner_id, lease_term, lease_expires_at)
                     VALUES (1, '{WALLET_OWNER_FENCE_ID}', 1,
                             clock_timestamp() - interval '1 millisecond')
                     ON CONFLICT (id) DO UPDATE
                     SET lease_term = fence.lease_term + 1,
                         lease_expires_at = clock_timestamp() - interval '1 millisecond';
                 LOCK TABLE {schema}.{HEADER_TABLE} IN ACCESS EXCLUSIVE MODE;"
            ),
        }
    }
}

/// The `owner_id` of a wallet fence row the schema owner inserted.
const WALLET_OWNER_FENCE_ID: &str = "zinder-schema-owner";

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

/// What [`upgrade_canonical_schema`] or [`upgrade_wallet_schema`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum SchemaUpgrade {
    /// The store already opens with this binary.
    NotNeeded,
    /// An empty schema was provisioned at this schema.
    Initialized(SchemaVersion),
    /// Every pending step finished, and the store records this schema.
    Finished(SchemaVersion),
}

/// The canonical steps this binary can run, oldest first.
fn canonical_steps() -> Vec<TableBackfill> {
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

/// The wallet steps this binary can run, oldest first.
///
/// Every wallet step raises the floor to its target schema, so a binary
/// opens a wallet only at its own schema. `wallet_control.schema_version`
/// records that schema, and every pinned read and every writer commit
/// requires it.
fn wallet_steps() -> Vec<TableBackfill> {
    #[cfg(zinder_migration_rehearsal)]
    return TableBackfill::new(
        SchemaVersion::BASELINE,
        (
            "settled_block_hash",
            crate::wallet_schema::WALLET_REHEARSAL_TABLE,
        ),
        "height INT8 PRIMARY KEY, block_hash BYTEA NOT NULL",
        // The sleep lets the rehearsal kill the owner's process mid-step.
        "height, CASE WHEN pg_catalog.pg_sleep(0.005) IS NULL THEN NULL ELSE block_hash END",
    )
    .into_iter()
    .collect();
    #[cfg(not(zinder_migration_rehearsal))]
    Vec::new()
}

/// The schema support that `steps` give a binary for `store`, or `None` when
/// they do not form one chain.
fn support_with(store: UpgradedStore, steps: &[TableBackfill]) -> Option<SchemaSupport> {
    let Some(last) = steps.last() else {
        return Some(store.baseline());
    };
    SchemaSupport::new(
        StoreEngine::Postgres,
        store.identity(),
        last.step.to(),
        last.step.compat_floor(),
        steps.iter().map(|step| step.step.clone()).collect(),
    )
}

/// Returns the canonical PostgreSQL schema this binary supports, with the
/// steps that upgrade an older store to it.
#[must_use]
pub fn canonical_schema_support() -> SchemaSupport {
    schema_support(UpgradedStore::Canonical)
}

/// Returns the PostgreSQL wallet schema this binary builds and reads, with
/// the steps that upgrade an older wallet to it.
#[must_use]
pub fn wallet_schema_support() -> SchemaSupport {
    schema_support(UpgradedStore::Wallet)
}

fn schema_support(store: UpgradedStore) -> SchemaSupport {
    support_with(store, &store.steps()).unwrap_or_else(|| store.baseline())
}

/// Upgrades the canonical schema `pool_config` names to this binary's schema,
/// in place, initializes it when absent or empty, and continues a step an
/// earlier run left unfinished.
///
/// The role must be a member of the role that owns the store's tables (or hold
/// `CREATE` on the database/schema when initializing an empty schema). Every
/// upgrade statement runs as that owner with `row_security` off, so a
/// row-level security policy that would filter the owner's rows fails the
/// step. A new table gets exactly the grants its source table has.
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
) -> Result<SchemaUpgrade, PostgresStoreError> {
    let store = UpgradedStore::Canonical;
    upgrade_with(store, pool_config, None, network, &store.steps()).await
}

/// Upgrades the wallet schema `pool_config` names to this binary's schema, in
/// place, initializes it when absent or empty, and continues a step an earlier
/// run left unfinished.
///
/// The role must be a member of the role that owns the wallet's tables (or hold
/// `CREATE` when initializing an empty schema), as for
/// [`upgrade_canonical_schema`]. `canonical_schema` must differ from the
/// wallet schema name and is recorded in the schema comment on initialization.
///
/// # Errors
///
/// As [`upgrade_canonical_schema`].
pub async fn upgrade_wallet_schema(
    pool_config: &PostgresPoolConfig,
    canonical_schema: &str,
    network: Network,
) -> Result<SchemaUpgrade, PostgresStoreError> {
    let store = UpgradedStore::Wallet;
    upgrade_with(
        store,
        pool_config,
        Some(canonical_schema),
        network,
        &store.steps(),
    )
    .await
}

async fn upgrade_with(
    store: UpgradedStore,
    pool_config: &PostgresPoolConfig,
    canonical_schema: Option<&str>,
    network: Network,
    steps: &[TableBackfill],
) -> Result<SchemaUpgrade, PostgresStoreError> {
    let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
    if store == UpgradedStore::Wallet {
        let wallet = validate_schema_name(pool.schema_name())?;
        let canonical = canonical_schema
            .map(validate_schema_name)
            .transpose()?
            .ok_or_else(|| {
                PostgresStoreError::config("wallet initialization requires a canonical schema name")
            })?;
        if wallet == canonical {
            return Err(PostgresStoreError::config(format!(
                "wallet schema '{wallet}' must not match canonical schema '{canonical}'"
            )));
        }
    }
    let observation = inspect_canonical_store_with_pool(&pool).await?;
    let Some(work) = pending_owner_work(store, &observation, network, steps)? else {
        if store == UpgradedStore::Canonical {
            crate::verify_canonical_layout_with_pool(&pool).await?;
        }
        return Ok(SchemaUpgrade::NotNeeded);
    };
    let plan = match work {
        SchemaWork::Initialize(target) => {
            return initialize_store(&pool, store, canonical_schema, network, target.schema())
                .await;
        }
        SchemaWork::Upgrade(plan) => plan,
        SchemaWork::RequestReplacement(_)
        | SchemaWork::PrepareRebuild(_)
        | SchemaWork::RebuildDerived(_)
        | SchemaWork::ReplaceDerived(_)
        | SchemaWork::CheckStagedSource(_)
        | SchemaWork::CatchUpDerived(_)
        | SchemaWork::PromoteDerived(_)
        | _ => {
            return Err(PostgresStoreError::InvalidRequest {
                reason: "the planned owner work is not supported by this runner".to_owned(),
            });
        }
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
            scope: StepScope {
                store,
                schema: validate_schema_name(pool.schema_name())?.to_owned(),
            },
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
    Ok(SchemaUpgrade::Finished(plan.target_schema()))
}

/// Provisions an empty canonical or wallet schema at the compiled initializer's version.
async fn initialize_store(
    pool: &PostgresClientPool,
    store: UpgradedStore,
    canonical_schema: Option<&str>,
    network: Network,
    target: SchemaVersion,
) -> Result<SchemaUpgrade, PostgresStoreError> {
    let initialized = schema_support(store).schema();
    if target != initialized {
        return Err(PostgresStoreError::InvalidRequest {
            reason: format!(
                "schema initializer produces schema {initialized}, not planned target {target}"
            ),
        });
    }
    match store {
        UpgradedStore::Canonical => {
            crate::schema::provision_schema(pool, network).await?;
        }
        UpgradedStore::Wallet => {
            let wallet = validate_schema_name(pool.schema_name())?;
            let canonical = canonical_schema.ok_or_else(|| {
                PostgresStoreError::config("wallet initialization requires a canonical schema name")
            })?;
            crate::wallet_schema::create_wallet_schema(pool, (wallet, canonical), network).await?;
        }
    }
    Ok(SchemaUpgrade::Initialized(target))
}

/// The owner work to perform now, or `None` for a store that opens.
fn pending_owner_work(
    store: UpgradedStore,
    observation: &StoreObservation,
    network: Network,
    steps: &[TableBackfill],
) -> Result<Option<SchemaWork>, PostgresStoreError> {
    let support = support_with(store, steps).ok_or_else(|| PostgresStoreError::InvalidRequest {
        reason: "this binary's upgrade steps do not form one chain".to_owned(),
    })?;
    let assessment = AdmissionContext::new(support, network)
        .with_owner_job()
        .assess(*observation);
    let disposition = assessment.disposition(AdmissionRole::SchemaOwner);
    if let Disposition::Perform(work @ (SchemaWork::Initialize(_) | SchemaWork::Upgrade(_))) =
        disposition
    {
        return Ok(Some(work));
    }
    require_open(&assessment, disposition).map(|_| None)
}

/// The store and schema one step run changes.
#[derive(Clone, Debug)]
struct StepScope {
    store: UpgradedStore,
    schema: String,
}

struct StepRun<'run> {
    pool: &'run PostgresClientPool,
    scope: StepScope,
    network: Network,
    backfill: &'run TableBackfill,
    to: i32,
}

impl StepRun<'_> {
    /// Ends the store's writer terms, records the step, and creates its table.
    async fn begin(&self, steps: &[TableBackfill]) -> Result<(), PostgresStoreError> {
        let (scope, backfill, network) = (self.scope.clone(), self.backfill.clone(), self.network);
        let steps = steps.to_vec();
        self.pool
            .with_write_transaction(scope.store.operation(), move |txn| {
                Box::pin(async move {
                    scope.fence_in_txn(&txn).await?;
                    let observed = inspect_canonical_store_in_txn(&txn, &scope.schema).await?;
                    let next = pending_owner_work(scope.store, &observed, network, &steps)?;
                    let still_first = matches!(
                        next,
                        Some(SchemaWork::Upgrade(plan))
                            if plan.resumes().is_none()
                                && plan.steps().first() == Some(&backfill.step)
                    );
                    if !still_first {
                        return Err(scope
                            .store
                            .changed("another run changed the store first".to_owned()));
                    }
                    scope.record_step_in_txn(&txn, &backfill).await?;
                    scope.create_table_in_txn(&txn, &backfill).await?;
                    Ok((txn, ()))
                })
            })
            .await?;
        match self.scope.store {
            UpgradedStore::Canonical => tracing::info!(
                target: "zinder::postgres",
                event = "canonical_schema_step_started",
                to_schema = self.to,
                "fenced both writers and recorded the canonical schema step"
            ),
            UpgradedStore::Wallet => tracing::info!(
                target: "zinder::postgres",
                event = "wallet_schema_step_started",
                to_schema = self.to,
                "fenced the projector and recorded the wallet schema step"
            ),
        }
        Ok(())
    }

    /// Copies the next rows. Returns `false` when none were left.
    async fn copy_batch(&self) -> Result<bool, PostgresStoreError> {
        let (scope, backfill, to) = (self.scope.clone(), self.backfill.clone(), self.to);
        self.pool
            .with_write_transaction(scope.store.operation(), move |txn| {
                Box::pin(async move {
                    scope.assume_owner_in_txn(&txn).await?;
                    scope.lock_unfinished_step_in_txn(&txn, to).await?;
                    let (store, schema) = (scope.store, &scope.schema);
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
                        .map_err(|error| store.sql(&error))?;
                    let copied =
                        i64::try_from(copied).map_err(|error| store.changed(error.to_string()))?;
                    txn.execute_typed(
                        &format!(
                            "UPDATE {schema}.{LEDGER_TABLE} \
                             SET completed_units = completed_units + $1 WHERE to_schema = $2"
                        ),
                        &[(&copied, Type::INT8), (&to, Type::INT4)],
                    )
                    .await
                    .map_err(|error| store.sql(&error))?;
                    Ok((txn, copied > 0))
                })
            })
            .await
    }

    /// Checks the rows, then records the new schema.
    async fn finish(&self) -> Result<(), PostgresStoreError> {
        let (scope, backfill, to) = (self.scope.clone(), self.backfill.clone(), self.to);
        self.pool
            .with_write_transaction(scope.store.operation(), move |txn| {
                Box::pin(async move {
                    scope.fence_in_txn(&txn).await?;
                    scope.lock_unfinished_step_in_txn(&txn, to).await?;
                    let expected = scope.count_in_txn(&txn, backfill.source).await?;
                    let found = scope.count_in_txn(&txn, backfill.target).await?;
                    if expected != found {
                        return Err(scope.store.changed(format!(
                            "the step to schema {to} filled {found} of {expected} rows"
                        )));
                    }
                    let floor = i32::from(backfill.step.compat_floor().get());
                    scope.record_schema_in_txn(&txn, to, floor).await?;
                    Ok((txn, ()))
                })
            })
            .await?;
        match self.scope.store {
            UpgradedStore::Canonical => tracing::info!(
                target: "zinder::postgres",
                event = "canonical_schema_step_finished",
                to_schema = self.to,
                "upgraded the canonical store"
            ),
            UpgradedStore::Wallet => tracing::info!(
                target: "zinder::postgres",
                event = "wallet_schema_step_finished",
                to_schema = self.to,
                "upgraded the wallet"
            ),
        }
        Ok(())
    }
}

impl StepScope {
    /// Runs the rest of `txn` as the role that owns the store's header table,
    /// so every table of the store keeps one owner, and with `row_security`
    /// off.
    ///
    /// Every step transaction starts here. A row-level security policy that
    /// applies to the owner, as under `FORCE ROW LEVEL SECURITY`, would
    /// otherwise filter the rows a step counts and copies, and the step
    /// would publish a partial table. With the setting off, a statement such
    /// a policy would filter fails instead.
    async fn assume_owner_in_txn(&self, txn: &Transaction<'_>) -> Result<(), PostgresStoreError> {
        let row = txn
            .query_typed_one(
                "SELECT pg_catalog.quote_ident(pg_catalog.pg_get_userbyid(c.relowner)) \
                 FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2",
                &[(&self.schema, Type::TEXT), (&HEADER_TABLE, Type::TEXT)],
            )
            .await
            .map_err(|error| self.store.sql(&error))?;
        let owner: String = row.get(0);
        txn.batch_execute(&format!(
            "SET LOCAL row_security = off; SET LOCAL ROLE {owner}"
        ))
        .await
        .map_err(|error| self.store.sql(&error))
    }

    /// Takes the owner's locks in their fixed order and ends the store's
    /// writer terms. See [`UpgradedStore::fence_sql`].
    async fn fence_in_txn(&self, txn: &Transaction<'_>) -> Result<(), PostgresStoreError> {
        self.assume_owner_in_txn(txn).await?;
        txn.batch_execute(&self.store.fence_sql(&self.schema))
            .await
            .map_err(|error| self.store.sql(&error))
    }

    async fn record_step_in_txn(
        &self,
        txn: &Transaction<'_>,
        backfill: &TableBackfill,
    ) -> Result<(), PostgresStoreError> {
        let schema = &self.schema;
        let step = &backfill.step;
        let total = self.count_in_txn(txn, backfill.source).await?;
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
        .map_err(|error| self.store.sql(&error))?;
        Ok(())
    }

    /// Creates the step's table with exactly the grants its source table
    /// has.
    ///
    /// The owner's default privileges can grant more on a new table than the
    /// source table carries, so the grants creation made are revoked first.
    async fn create_table_in_txn(
        &self,
        txn: &Transaction<'_>,
        backfill: &TableBackfill,
    ) -> Result<(), PostgresStoreError> {
        let schema = &self.schema;
        let TableBackfill {
            source,
            target,
            columns,
            ..
        } = backfill;
        txn.batch_execute(&format!("CREATE TABLE {schema}.{target} ({columns})"))
            .await
            .map_err(|error| self.store.sql(&error))?;
        // The revocations sort first. Each names one privilege the catalog
        // lists, so the statement holds on every server version.
        let statements = txn
            .query_typed(
                "SELECT pg_catalog.format( \
                     CASE WHEN c.relname = $3 THEN 'REVOKE %s ON %I.%I FROM %s CASCADE' \
                          WHEN g.is_grantable THEN 'GRANT %s ON %I.%I TO %s WITH GRANT OPTION' \
                          ELSE 'GRANT %s ON %I.%I TO %s' END, \
                     g.privilege_type, $1, $3, \
                     CASE g.grantee WHEN 0 THEN 'PUBLIC' \
                         ELSE pg_catalog.quote_ident(pg_catalog.pg_get_userbyid(g.grantee)) END) \
                 FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) g \
                 WHERE n.nspname = $1 AND c.relname IN ($2, $3) AND g.grantee <> c.relowner \
                 ORDER BY c.relname = $3 DESC",
                &[
                    (schema, Type::TEXT),
                    (source, Type::TEXT),
                    (target, Type::TEXT),
                ],
            )
            .await
            .map_err(|error| self.store.sql(&error))?;
        for statement in statements {
            txn.batch_execute(statement.get(0))
                .await
                .map_err(|error| self.store.sql(&error))?;
        }
        Ok(())
    }

    /// Locks the step's ledger row, so runs of the same step take turns.
    async fn lock_unfinished_step_in_txn(
        &self,
        txn: &Transaction<'_>,
        to: i32,
    ) -> Result<(), PostgresStoreError> {
        let schema = &self.schema;
        txn.query_typed_opt(
            &format!(
                "SELECT 1 FROM {schema}.{LEDGER_TABLE} \
                 WHERE to_schema = $1 AND finished_at IS NULL FOR UPDATE"
            ),
            &[(&to, Type::INT4)],
        )
        .await
        .map_err(|error| self.store.sql(&error))?
        .map(|_| ())
        .ok_or_else(|| {
            self.store
                .changed("another run already finished the step".to_owned())
        })
    }

    async fn count_in_txn(
        &self,
        txn: &Transaction<'_>,
        table: &str,
    ) -> Result<i64, PostgresStoreError> {
        let schema = &self.schema;
        txn.query_typed_one(&format!("SELECT count(*) FROM {schema}.{table}"), &[])
            .await
            .map(|row| row.get(0))
            .map_err(|error| self.store.sql(&error))
    }

    /// Finishes the step's ledger row and records schema `to` at `floor`,
    /// the header last. A wallet's `wallet_control` row records `to` first,
    /// so its pinned reads and its writer's commits change schema with the
    /// header.
    async fn record_schema_in_txn(
        &self,
        txn: &Transaction<'_>,
        to: i32,
        floor: i32,
    ) -> Result<(), PostgresStoreError> {
        let schema = &self.schema;
        txn.execute_typed(
            &format!(
                "UPDATE {schema}.{LEDGER_TABLE} \
                 SET finished_at = clock_timestamp() WHERE to_schema = $1"
            ),
            &[(&to, Type::INT4)],
        )
        .await
        .map_err(|error| self.store.sql(&error))?;
        if self.store == UpgradedStore::Wallet {
            txn.execute_typed(
                &format!("UPDATE {schema}.wallet_control SET schema_version = $1 WHERE id = 1"),
                &[(&to, Type::INT4)],
            )
            .await
            .map_err(|error| self.store.sql(&error))?;
        }
        txn.execute_typed(
            &format!(
                "UPDATE {schema}.{HEADER_TABLE} \
                 SET schema_version = $1, compat_floor = $2 WHERE id = 1"
            ),
            &[(&to, Type::INT4), (&floor, Type::INT4)],
        )
        .await
        .map_err(|error| self.store.sql(&error))?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "schema_upgrade_tests.rs"]
mod tests;
