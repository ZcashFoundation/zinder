//! Candidate 1.x header admission for the PostgreSQL canonical runtime opens.
//!
//! The shipped 0.x opens never call this module. A writer opened with
//! [`crate::PostgresCanonicalWriter::open_ready_with_candidate_header_admission`]
//! and a reader opened with
//! [`crate::PostgresCanonicalReader::open_with_candidate_header_admission`]
//! inspect the schema with the same inspection as
//! [`crate::inspect_canonical_store`], assess the observation with the shared
//! [`zinder_store::schema_admission`] decision, and continue only on
//! [`Disposition::Open`]. Every other disposition becomes a typed error
//! before the open takes the writer lease or reads a layout-specific row.
//!
//! A reader decides admission inside every repeatable-read transaction that
//! reads its versioned state, before any other statement, so the admission
//! and the state it serves come from one snapshot. Its first statement
//! locks the header table `ACCESS SHARE`, which takes no snapshot, so the
//! snapshot is taken only once any owner transaction holding the header
//! table `ACCESS EXCLUSIVE` has ended, and no such transaction can start
//! before this one ends. See [`admit_reader_in_txn`].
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
};

use crate::PostgresStoreError;
use crate::connection::{PostgresClientPool, PreludeFuture, ReadPrelude};
use crate::schema_inspection::{
    HEADER_TABLE, canonical_schema_support, inspect_canonical_store_in_txn,
    inspect_canonical_store_with_pool,
};

const RECHECK_OPERATION: &str = "rechecking postgres canonical admission under the writer fence";
const READER_OPERATION: &str = "admitting a postgres canonical reader snapshot";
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

/// The admission a candidate reader asks of one snapshot.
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
    let locked = match txn
        .batch_execute(&format!(
            "LOCK TABLE ONLY \"{schema}\".{HEADER_TABLE} IN ACCESS SHARE MODE"
        ))
        .await
    {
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

/// The admission a candidate reader's snapshot was issued on, readmitted in
/// every transaction that later reads its versioned state.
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
fn require_open(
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
