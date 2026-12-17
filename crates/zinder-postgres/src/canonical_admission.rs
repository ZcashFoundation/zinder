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
//! A reader inspects inside the repeatable-read transaction that captures
//! its versioned state, before any other statement, so the admission and
//! the state it serves come from one snapshot.
//!
//! A writer's preflight inspection runs in its own snapshot, so the owner
//! can overtake it. The writer therefore inspects and assesses again inside
//! the transaction that claims the writer fence, after the claim holds the
//! fence row, and commits the claim only when that assessment still opens
//! the writer on the preflight's admission.

use tokio_postgres::Transaction;
use zinder_core::Network;
use zinder_store::schema_admission::{
    AdmissionContext, AdmissionRole, AdmittedSchema, Disposition, ReasonCode, SchemaAssessment,
};

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::schema_inspection::{
    canonical_schema_support, inspect_canonical_store_in_txn, inspect_canonical_store_with_pool,
};

const RECHECK_OPERATION: &str = "rechecking postgres canonical admission under the writer fence";
const READER_OPERATION: &str = "admitting a postgres canonical reader snapshot";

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

/// Inspects the canonical schema as the first statements of the reader's
/// repeatable-read `txn`, and returns the admission the snapshot opens on.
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
/// header.
pub(crate) async fn admit_reader_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    network: Network,
    admission: ReaderAdmission,
) -> Result<AdmittedSchema, PostgresStoreError> {
    let observation = inspect_canonical_store_in_txn(txn, schema).await?;
    let assessment = AdmissionContext::new(canonical_schema_support(), network).assess(observation);
    let disposition = match admission {
        ReaderAdmission::Open => assessment.disposition(AdmissionRole::Reader),
        ReaderAdmission::Serving(held) => assessment.serving_reader_disposition(held),
    };
    let admitted = require_open(&assessment, disposition)?;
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
