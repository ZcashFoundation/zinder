//! Engine-neutral schema admission for every Zinder store.
//!
//! An engine reads the frozen [`StoreHeader`], any migration journal, and any
//! derived-store rebuild state without decoding layout-specific records,
//! describes them as a [`StoreObservation`], and asks an [`AdmissionContext`]
//! for a [`SchemaAssessment`]. The assessment holds one [`AdmissionDecision`], the
//! same for every caller: a writer starting normally, a reader, the schema
//! owner, a readiness probe, or `zinder migrate status`. It serializes as the
//! status document, and [`SchemaAssessment::disposition`] says what one
//! process in its [`AdmissionRole`] does. Deciding never changes the store.
//!
//! ```
//! use zinder_core::Network;
//! use zinder_store::schema_admission::{
//!     AdmissionContext, AdmissionRole, Disposition, ReasonCode, SchemaSupport, SchemaWork,
//!     StoreContents, StoreEngine, StoreIdentity, StoreObservation,
//! };
//!
//! // A PostgreSQL ingest process finds an empty schema. Only the schema
//! // owner provisions it, so ingest stays unready and assesses again.
//! let support = SchemaSupport::baseline(StoreEngine::Postgres, StoreIdentity::Canonical);
//! let assessment = AdmissionContext::new(support, Network::ZcashRegtest)
//!     .assess(StoreObservation::new(StoreContents::Empty));
//! assert_eq!(
//!     assessment.disposition(AdmissionRole::Writer),
//!     Disposition::Wait(ReasonCode::StoreUninitialized)
//! );
//! assert!(matches!(
//!     assessment.disposition(AdmissionRole::SchemaOwner),
//!     Disposition::Perform(SchemaWork::Initialize(_))
//! ));
//! assert_eq!(assessment.disposition(AdmissionRole::Inspector), Disposition::Report);
//! ```

mod assess;
mod header;
mod plan;
mod report;
#[cfg(test)]
mod tests;

pub use assess::{
    Actor, AdmissionContext, AdmissionDecision, AdmissionRole, AdmittedSchema, Disposition,
    JournalConflict, JournalState, POSTGRES_OWNER_COMMAND, ReasonCode, RebuildCause, RebuildState,
    RefusalReason, Remedy, SchemaAssessment, SchemaWork, StoreContents, StoreObservation,
};
pub use header::{HeaderDefect, STORE_HEADER_MAGIC, SchemaVersion, StoreHeader, StoreIdentity};
pub use plan::{
    Estimate, MigrationJournal, MigrationStep, RequiredInput, SchemaSupport, StepProgress,
    StoreEngine, UpgradePlan,
};
