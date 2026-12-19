//! Header admission for the PostgreSQL canonical store.
//!
//! Every open of the writer, the builder, and the reader inspects the schema
//! with the same inspection as [`crate::inspect_canonical_store`], assesses
//! the observation with the shared [`zinder_store::schema_admission`]
//! decision, and continues only on [`Disposition::Open`]. Every other
//! disposition becomes a typed error before the open takes the writer lease
//! or reads a layout-specific row. Only the builder creates a schema, and
//! only in an empty location.
//!
//! A reader's open and each of its refreshes decide admission inside the
//! repeatable-read transaction that reads the versioned state, before any
//! other statement, so the admission and the state it serves come from one
//! snapshot. The first statement locks the header table `ACCESS SHARE`,
//! which takes no snapshot, so the snapshot is taken only once any owner
//! transaction holding the header table `ACCESS EXCLUSIVE` has ended, and no
//! such transaction can start before this one ends. See
//! [`admit_reader_in_txn`].
//!
//! Inspection takes some twenty round trips, so a read of a retained
//! snapshot does not repeat it. The read checks, under the same lock and in
//! its own database snapshot, that the header is the one it was issued on
//! and that no step fences it, and inspects again only when that check does
//! not hold. See [`RetainedAdmission`].
//!
//! A writer's preflight inspection runs in its own snapshot, so the owner
//! can overtake it. The writer therefore inspects and assesses again inside
//! the transaction that claims the writer fence, after the claim holds the
//! fence row, and commits the claim only when that assessment still opens
//! the writer on the preflight's admission.

use tokio_postgres::Transaction;
use tokio_postgres::error::SqlState;
use zinder_core::Network;
use zinder_store::schema_admission::{
    AdmissionContext, AdmissionRole, AdmittedSchema, Disposition, ReasonCode, SchemaAssessment,
    StoreContents, StoreObservation,
};

use crate::PostgresStoreError;
use crate::connection::{PostgresClientPool, PreludeFuture, ReadPrelude};
use crate::schema::provision_schema;
use crate::schema_inspection::{
    HEADER_TABLE, LEDGER_TABLE, inspect_canonical_store_in_txn, inspect_canonical_store_with_pool,
    ledger_blocks_fast_admission_sql, ledger_row_has_inconsistent_finished_progress_sql,
};
use crate::schema_upgrade::canonical_schema_support;

const RECHECK_OPERATION: &str = "rechecking postgres canonical admission under the writer fence";
const READER_OPERATION: &str = "admitting a postgres canonical reader snapshot";
/// A location with nothing in it, where a builder may create a store.
const EMPTY: StoreObservation = StoreObservation::new(StoreContents::Empty);
const HEADER_LOCK_SAVEPOINT: &str = "zinder_reader_header_lock";

/// Inspects the pool's canonical schema in its own snapshot and returns the
/// admission the writer opens on.
///
/// # Errors
///
/// Returns the inspection's read error, or
/// [`PostgresStoreError::SchemaAdmissionWait`] or
/// [`PostgresStoreError::SchemaAdmissionRefused`] when the decision does not
/// open the store for the writer.
pub(crate) async fn admit_writer(
    pool: &PostgresClientPool,
    network: Network,
) -> Result<AdmittedSchema, PostgresStoreError> {
    let observation = inspect_canonical_store_with_pool(pool).await?;
    let assessment = AdmissionContext::new(canonical_schema_support(), network).assess(observation);
    require_open(&assessment, assessment.disposition(AdmissionRole::Writer))
}

/// Like [`admit_writer`], and first creates the store's tables and header
/// when the schema is missing or holds nothing.
///
/// A schema its owner created with [`crate::render_schema_ddl`] already has
/// its header, so the writer role then needs no `CREATE` privilege.
///
/// # Errors
///
/// As [`admit_writer`], and the error that kept an empty schema from being
/// created unless another builder created it first.
pub(crate) async fn admit_builder(
    pool: &PostgresClientPool,
    network: Network,
) -> Result<AdmittedSchema, PostgresStoreError> {
    let observation = inspect_canonical_store_with_pool(pool).await?;
    if observation != EMPTY {
        return admit_writer(pool, network).await;
    }
    let provisioned = provision_schema(pool, network).await;
    let admitted = admit_writer(pool, network).await;
    if admitted.is_err() {
        provisioned?;
    }
    admitted
}

/// Like [`admit_reader_in_txn`] for a new open, but returns `false` for a
/// schema that is missing or holds nothing, and for one whose header appeared
/// while the probe ran: its store is yet to be built.
pub(crate) async fn probe_reader_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    network: Network,
) -> Result<bool, PostgresStoreError> {
    let locked = lock_header_in_txn(txn, schema).await?;
    let observation = inspect_canonical_store_in_txn(txn, schema).await?;
    probe_observation(schema, network, (locked, observation))
}

/// Decides a probe's `observation`, whose header it `locked` first.
fn probe_observation(
    schema: &str,
    network: Network,
    (locked, observation): (bool, StoreObservation),
) -> Result<bool, PostgresStoreError> {
    if observation == EMPTY {
        return Ok(false);
    }
    match admit_observation(
        schema,
        network,
        ReaderAdmission::Open,
        (locked, observation),
    ) {
        Ok(_) => Ok(true),
        Err(PostgresStoreError::StoreNotReady { .. }) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Requires the schema to hold nothing, as the last statements of `txn`
/// before it creates the store.
///
/// The preflight's observation can be out of date by then. A conflicting
/// relation still fails the creation, but any other object would not.
pub(crate) async fn require_empty_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    if inspect_canonical_store_in_txn(txn, schema).await? == EMPTY {
        return Ok(());
    }
    Err(PostgresStoreError::SerializationFailure {
        operation: "creating postgres store schema",
        detail: "the schema is no longer empty".to_owned(),
    })
}

/// The admission a reader asks of one snapshot.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ReaderAdmission {
    /// A new open, under the reader disposition.
    Open,
    /// A refresh of a reader that serves this admission, under
    /// [`SchemaAssessment::serving_reader_disposition`].
    Serving(AdmittedSchema),
}

/// Locks the header table and inspects the canonical schema as the first
/// statements of the reader's repeatable-read `txn`, and returns the
/// admission the snapshot opens on.
///
/// The `ACCESS SHARE` lock comes first and takes no snapshot, so the
/// snapshot inspection takes next includes every owner transaction that
/// held the header table `ACCESS EXCLUSIVE` when the lock was asked for.
/// The lock lasts until `txn` ends, so no such transaction can begin, and
/// no blocking step can be recorded, while `txn` still reads the state it
/// admitted. A schema or header that does not exist cannot be locked; the
/// inspection then still runs, and a header that appears before its
/// snapshot, which the lock does not hold, returns
/// [`PostgresStoreError::StoreNotReady`] instead of an admission.
///
/// A serving reader never moves back to an older header: a snapshot that
/// admits a header with a lower schema or floor than the held one comes from
/// a replica that has not replayed the held header yet, or from a store
/// replaced underneath the reader, and is not served.
///
/// # Errors
///
/// As [`admit_writer`], under the disposition `admission` selects, and
/// [`PostgresStoreError::StoreNotReady`] for a snapshot older than the held
/// header or a header the lock did not hold.
pub(crate) async fn admit_reader_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    network: Network,
    admission: ReaderAdmission,
) -> Result<AdmittedSchema, PostgresStoreError> {
    let locked = lock_header_in_txn(txn, schema).await?;
    let observation = inspect_canonical_store_in_txn(txn, schema).await?;
    admit_observation(schema, network, admission, (locked, observation))
}

/// Decides a reader's `observation`, whose header it `locked` first.
fn admit_observation(
    schema: &str,
    network: Network,
    admission: ReaderAdmission,
    (locked, observation): (bool, StoreObservation),
) -> Result<AdmittedSchema, PostgresStoreError> {
    let assessment = AdmissionContext::new(canonical_schema_support(), network).assess(observation);
    let disposition = match admission {
        ReaderAdmission::Open => assessment.disposition(AdmissionRole::Reader),
        ReaderAdmission::Serving(held) => assessment.serving_reader_disposition(held),
    };
    let admitted = require_open(&assessment, disposition)?;
    if !locked {
        tracing::debug!(
            target: "zinder::postgres",
            operation = READER_OPERATION,
            "a header appeared after the reader asked to lock it"
        );
        return Err(PostgresStoreError::StoreNotReady {
            schema: schema.to_owned(),
        });
    }
    if let ReaderAdmission::Serving(held) = admission
        && is_older(admitted, held)
    {
        tracing::debug!(
            target: "zinder::postgres",
            operation = READER_OPERATION,
            "snapshot admits an older canonical header than the reader serves"
        );
        return Err(PostgresStoreError::StoreNotReady {
            schema: schema.to_owned(),
        });
    }
    Ok(admitted)
}

fn header_lock_sql(schema: &str) -> String {
    format!("LOCK TABLE ONLY \"{schema}\".{HEADER_TABLE} IN ACCESS SHARE MODE")
}

/// Takes `ACCESS SHARE` on the header table as `txn`'s first statement,
/// and returns whether the table existed to lock.
///
/// `LOCK TABLE` takes no snapshot, and neither do the savepoint statements
/// around it, so a missing schema or table, or a name that is not a table
/// or view, rolls back to the savepoint and leaves `txn` without a
/// snapshot. The lock needs the `SELECT` grant inspection needs anyway, and
/// a read-only transaction or a hot standby may take it.
async fn lock_header_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<bool, PostgresStoreError> {
    const NOT_LOCKABLE: [SqlState; 3] = [
        SqlState::INVALID_SCHEMA_NAME,
        SqlState::UNDEFINED_TABLE,
        SqlState::WRONG_OBJECT_TYPE,
    ];
    execute(txn, &format!("SAVEPOINT {HEADER_LOCK_SAVEPOINT}")).await?;
    let locked = match txn.batch_execute(&header_lock_sql(schema)).await {
        Ok(()) => true,
        Err(error) if error.code().is_some_and(|code| NOT_LOCKABLE.contains(code)) => {
            execute(
                txn,
                &format!("ROLLBACK TO SAVEPOINT {HEADER_LOCK_SAVEPOINT}"),
            )
            .await?;
            false
        }
        Err(error) => return Err(PostgresStoreError::sql(READER_OPERATION, &error)),
    };
    execute(txn, &format!("RELEASE SAVEPOINT {HEADER_LOCK_SAVEPOINT}")).await?;
    Ok(locked)
}

async fn execute(txn: &Transaction<'_>, sql: &str) -> Result<(), PostgresStoreError> {
    txn.batch_execute(sql)
        .await
        .map_err(|error| PostgresStoreError::sql(READER_OPERATION, &error))
}

/// The admission a reader's snapshot was issued on, which every transaction
/// that later reads its versioned state proves still holds.
///
/// [`Self::unchanged_sql`] proves the common case in one boolean: the header
/// is the admitted one, and no unfinished step fences it. It must run under
/// the lock of [`Self::lock_sql`], in a database snapshot taken after that
/// lock. When it does not hold, [`Self::readmit_in_txn`] inspects the store
/// again and decides, because a newer header or step may still admit the
/// snapshot.
#[derive(Clone, Debug)]
pub(crate) struct RetainedAdmission {
    schema: String,
    network: Network,
    held: AdmittedSchema,
}

impl RetainedAdmission {
    pub(crate) fn new(schema: &str, network: Network, held: AdmittedSchema) -> Self {
        Self {
            schema: schema.to_owned(),
            network,
            held,
        }
    }

    /// The statement that keeps the owner from recording a blocking step or
    /// changing the header until the transaction ends. It takes no snapshot.
    pub(crate) fn lock_sql(&self) -> String {
        header_lock_sql(&self.schema)
    }

    /// A boolean subquery that holds while the admitted header is the
    /// store's, no step is unfinished, and no finished step goes past the
    /// header, which keeps the snapshot's data as it was admitted.
    ///
    /// An unfinished online step may still admit the snapshot, and only
    /// inspection checks such a step against the header and this binary.
    ///
    /// A statement that names the header table locks it before a
    /// `READ COMMITTED` transaction takes the statement's snapshot. A
    /// `REPEATABLE READ` transaction takes its snapshot first, so it must
    /// run [`Self::lock_sql`] before any statement.
    pub(crate) fn unchanged_sql(&self) -> String {
        let Self {
            schema,
            network,
            held,
        } = self;
        let header = held.store();
        let version = header.schema().get();
        format!(
            "(SELECT pg_catalog.count(*) = 1 AND pg_catalog.bool_and(
                         identity = '{}' AND network = '{}'
                         AND schema_version = {version} AND compat_floor = {})
              FROM ONLY \"{schema}\".{HEADER_TABLE})
             AND NOT EXISTS (
                 SELECT 1 FROM ONLY \"{schema}\".{LEDGER_TABLE}
                 WHERE {})
             AND {}",
            header.identity().as_str(),
            zinder_core::wire::encode_zinder_native_chain_name(*network),
            header.compat_floor().get(),
            ledger_blocks_fast_admission_sql("", &version.to_string()),
            admission_tables_are_plain_sql(schema),
        )
    }

    /// Locks the header table as the first statement of `txn` and returns
    /// whether [`Self::unchanged_sql`] holds.
    ///
    /// A table that no longer resolves is `false`: the caller then ends
    /// `txn`, which a failed statement has aborted, and reads again after
    /// [`Self::readmit_in_txn`], which reports why.
    ///
    /// # Errors
    ///
    /// Returns any other failure, such as a lock the owner held past the
    /// read's deadline, because it says nothing about the header.
    pub(crate) async fn is_unchanged_in_txn(
        &self,
        txn: &Transaction<'_>,
    ) -> Result<bool, PostgresStoreError> {
        let lock = self.lock_sql();
        let check = format!("SELECT {}", self.unchanged_sql());
        // The lock is sent first, so the check's snapshot follows it.
        let (locked, unchanged) = tokio::join!(
            biased;
            txn.batch_execute(&lock),
            txn.query_typed_one(&check, &[]),
        );
        let checked = locked
            .and(unchanged)
            .and_then(|row| row.try_get::<_, Option<bool>>(0));
        match checked.map_err(|error| PostgresStoreError::sql(READER_OPERATION, &error)) {
            Ok(unchanged) => Ok(unchanged == Some(true)),
            Err(error) if error.is_unresolved_name() => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Readmits the snapshot's header as the first statements of `txn`,
    /// under [`SchemaAssessment::serving_reader_disposition`].
    ///
    /// # Errors
    ///
    /// As [`admit_reader_in_txn`] for [`ReaderAdmission::Serving`].
    pub(crate) async fn readmit_in_txn(
        &self,
        txn: &Transaction<'_>,
    ) -> Result<(), PostgresStoreError> {
        admit_reader_in_txn(
            txn,
            &self.schema,
            self.network,
            ReaderAdmission::Serving(self.held),
        )
        .await
        .map(drop)
    }
}

/// A boolean that holds while the header and the ledger are tables that no
/// row-level security policy can filter. A view or a policy could hide an
/// unfinished step, and only inspection reports one.
///
/// Wallet admission carries it too: a wallet schema keeps the same two
/// tables under the same names.
pub(crate) fn admission_tables_are_plain_sql(schema: &str) -> String {
    format!(
        "(SELECT pg_catalog.count(*) = 2 FROM pg_catalog.pg_class relation
          WHERE relation.relnamespace = '\"{schema}\"'::pg_catalog.regnamespace
            AND relation.relname IN ('{HEADER_TABLE}', '{LEDGER_TABLE}')
            AND relation.relkind = 'r' AND NOT relation.relrowsecurity)"
    )
}

/// The lock of [`store_admits_sql`], for a transaction that takes its
/// snapshot with its first query.
pub(crate) fn store_admission_lock_sql(schema: &str) -> String {
    header_lock_sql(schema)
}

/// A boolean that holds while the store's header admits this binary and no
/// blocking step is unfinished.
///
/// A read that holds no [`AdmittedSchema`] and decodes only rows it reads in
/// the same statement or transaction carries it, such as a mempool read. The
/// locking rule is that of [`RetainedAdmission::unchanged_sql`].
pub(crate) fn store_admits_sql(schema: &str, network: Network) -> String {
    let binary = canonical_schema_support().schema().get();
    let inconsistent_progress = ledger_row_has_inconsistent_finished_progress_sql("step.");
    format!(
        "(SELECT pg_catalog.count(*) = 1 AND pg_catalog.bool_and(
                     store.identity = '{}' AND store.network = '{}'
                     AND store.compat_floor <= {binary} AND store.schema_version >= {binary}
                     AND NOT EXISTS (
                         SELECT 1 FROM ONLY \"{schema}\".{LEDGER_TABLE} step
                         WHERE (step.finished_at IS NULL
                                AND step.step_compatibility IS DISTINCT FROM 'online')
                            OR (step.finished_at IS NOT NULL
                                AND (step.to_schema > store.schema_version
                                     OR {inconsistent_progress}))))
          FROM ONLY \"{schema}\".{HEADER_TABLE} store)
         AND {}",
        zinder_store::schema_admission::StoreIdentity::Canonical.as_str(),
        zinder_core::wire::encode_zinder_native_chain_name(network),
        admission_tables_are_plain_sql(schema),
    )
}

impl ReadPrelude for RetainedAdmission {
    fn run<'t>(&'t self, txn: &'t Transaction<'t>) -> PreludeFuture<'t> {
        Box::pin(self.readmit_in_txn(txn))
    }
}

/// Whether a serving reader must see `error` again in a snapshot that
/// includes its opening position before it reports or latches it.
///
/// A standby that has not replayed through the position the reader opened
/// on can show an older store, such as one without its header, that the
/// decision refuses. Every other error is reported as it is.
pub(crate) const fn needs_confirmed_snapshot(error: &PostgresStoreError) -> bool {
    matches!(
        error,
        PostgresStoreError::AdmissionRefused { .. }
            | PostgresStoreError::SchemaAdmissionRefused { .. }
    )
}

/// Whether `admitted` records an older header than `held`.
fn is_older(admitted: AdmittedSchema, held: AdmittedSchema) -> bool {
    let (admitted, held) = (admitted.store(), held.store());
    admitted.schema() < held.schema() || admitted.compat_floor() < held.compat_floor()
}

/// A runtime role performs no schema work on PostgreSQL, so any disposition
/// other than open or refuse leaves it waiting on the store's code.
pub(crate) fn require_open(
    assessment: &SchemaAssessment,
    disposition: Disposition,
) -> Result<AdmittedSchema, PostgresStoreError> {
    match disposition {
        Disposition::Open(admitted) => Ok(admitted),
        Disposition::Refuse(reason) => Err(PostgresStoreError::SchemaAdmissionRefused { reason }),
        Disposition::Wait(code) => Err(PostgresStoreError::SchemaAdmissionWait { code }),
        Disposition::Perform(_)
        | Disposition::CheckInputs(_)
        | Disposition::NoOwnerWork
        | Disposition::Report => Err(PostgresStoreError::SchemaAdmissionWait {
            code: assessment.code().unwrap_or(ReasonCode::MigrationInProgress),
        }),
    }
}

/// Requires the store to still open the writer on exactly `admitted`,
/// inspected and assessed again inside `txn`.
///
/// The caller runs this in the read-committed transaction that claimed the
/// writer fence, after the claim, so every statement sees every owner
/// transaction that held the fence row before the claim. The inspection is
/// the shared one, with its pinned `search_path`, `row_security` off, quoted
/// schema, `ONLY` reads, and relation-binding proofs; the fence relations
/// the claim locked pass those proofs as the caller's own.
///
/// Read committed gives each inspection statement its own snapshot, so an
/// owner transaction that commits between them can mix two states. Only an
/// assessment that opens the writer on the admitted header passes; any other
/// observation, mixed or not, is a retryable
/// [`PostgresStoreError::SerializationFailure`]: the caller's transaction
/// rolls back, and the next open assesses the store again and reports the
/// typed refusal or wait itself.
pub(crate) async fn recheck_writer_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    network: Network,
    admitted: AdmittedSchema,
) -> Result<(), PostgresStoreError> {
    let observation = inspect_canonical_store_in_txn(txn, schema).await?;
    let assessment = AdmissionContext::new(canonical_schema_support(), network).assess(observation);
    let disposition = assessment.disposition(AdmissionRole::Writer);
    if let Disposition::Open(rechecked) = disposition
        && rechecked == admitted
    {
        return Ok(());
    }
    Err(PostgresStoreError::SerializationFailure {
        operation: RECHECK_OPERATION,
        detail: format!(
            "the store no longer opens the writer on its admitted header: {disposition:?}"
        ),
    })
}

#[cfg(test)]
mod tests {
    use zinder_core::Network;
    use zinder_store::schema_admission::{
        StoreContents, StoreHeader, StoreIdentity, StoreObservation,
    };

    use super::{EMPTY, probe_observation};
    use crate::{PostgresStoreError, canonical_schema_support};

    const NETWORK: Network = Network::ZcashRegtest;

    fn header_on(network: Network) -> Result<StoreObservation, PostgresStoreError> {
        let schema = canonical_schema_support().schema();
        let header = StoreHeader::new(StoreIdentity::Canonical, network, schema, schema)
            .ok_or_else(|| PostgresStoreError::admission("invalid header"))?;
        Ok(StoreObservation::new(StoreContents::Header(header)))
    }

    /// A builder can commit the store between the probe's lock, which finds
    /// no header table, and the inspection that then reads the header.
    #[test]
    fn a_header_that_appears_during_a_probe_is_a_store_not_ready_yet()
    -> Result<(), PostgresStoreError> {
        let probe =
            |locked, observation| probe_observation("store", NETWORK, (locked, observation));

        assert!(!probe(false, EMPTY)?);
        assert!(!probe(false, header_on(NETWORK)?)?);
        assert!(probe(true, header_on(NETWORK)?)?);
        assert!(probe(false, header_on(Network::ZcashTestnet)?).is_err());
        Ok(())
    }

    #[test]
    fn fast_path_admission_sql_checks_finished_ledger_progress() -> Result<(), PostgresStoreError> {
        use zinder_store::schema_admission::{AdmissionContext, AdmissionRole, Disposition};

        let assessment =
            AdmissionContext::new(canonical_schema_support(), NETWORK).assess(header_on(NETWORK)?);
        let Disposition::Open(admitted) = assessment.disposition(AdmissionRole::Reader) else {
            return Err(PostgresStoreError::admission("expected open disposition"));
        };
        let retained = super::RetainedAdmission::new("store", NETWORK, admitted);
        let unchanged = retained.unchanged_sql();
        let store_admits = super::store_admits_sql("store", NETWORK);
        for sql in [&unchanged, &store_admits] {
            assert!(sql.contains("completed_units"), "{sql}");
            assert!(sql.contains("total_units"), "{sql}");
            assert!(sql.contains("to_schema >"), "{sql}");
            assert!(sql.contains("IS NULL) <>"), "{sql}");
        }
        Ok(())
    }
}
