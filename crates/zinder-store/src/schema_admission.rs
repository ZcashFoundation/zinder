//! Engine-neutral schema admission for every Zinder store.
//!
//! An engine reads the frozen [`StoreHeader`], any migration journal, and any
//! derived-store rebuild state without decoding layout-specific records,
//! describes them as a [`StoreObservation`], and asks an [`AdmissionContext`]
//! for a [`SchemaAssessment`]. A derived store's observation pairs its
//! active generation with the staged one beside it, each a
//! [`GenerationObservation`], read in one snapshot and passed unchanged by
//! every role. The assessment holds one [`AdmissionDecision`], the
//! same for every caller: a writer starting normally, a reader, the schema
//! owner, a readiness probe, or `zinder migrate status`. It serializes as the
//! status document, and [`SchemaAssessment::disposition`] says what one
//! process in its [`AdmissionRole`] does. Only an open decision yields
//! [`Disposition::Open`], and the actor performs work that reads inputs
//! only after its process observed them
//! ([`AdmissionContext::with_available_inputs`]). Deciding never changes the
//! store.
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
//!
//! A derived store's engine reports both generations its active-generation
//! pointer names, and every role assesses the same pair:
//!
//! ```
//! use zinder_core::Network;
//! use zinder_store::schema_admission::{
//!     AdmissionContext, AdmissionRole, Disposition, GenerationObservation, ReasonCode,
//!     RebuildState, RequiredInput, SchemaSupport, SchemaVersion, SchemaWork, StoreContents,
//!     StoreEngine, StoreHeader, StoreIdentity, StoreObservation,
//! };
//!
//! let header = |schema| {
//!     let schema = SchemaVersion::new(schema)?;
//!     StoreHeader::new(StoreIdentity::Wallet, Network::ZcashRegtest, schema, schema)
//! };
//! let (Some(active), Some(staged)) = (header(1), header(2)) else {
//!     return;
//! };
//! // A READY schema-1 active generation, and a schema-2 one being rebuilt.
//! let observation = StoreObservation::from(GenerationObservation::new(StoreContents::Header(
//!     active,
//! )))
//! .with_staged_generation(
//!     GenerationObservation::new(StoreContents::Header(staged))
//!         .with_rebuild(RebuildState::Unfinished),
//! );
//! let Some(support) = SchemaSupport::new(
//!     StoreEngine::Postgres,
//!     StoreIdentity::Wallet,
//!     staged.schema(),
//!     staged.compat_floor(),
//!     Vec::new(),
//! ) else {
//!     return;
//! };
//! let context = AdmissionContext::new(support, Network::ZcashRegtest);
//! // The rebuild reads the canonical store. Until the projector observes
//! // that it has it, it checks instead of building.
//! assert_eq!(
//!     context.assess(observation).disposition(AdmissionRole::Writer),
//!     Disposition::CheckInputs(vec![RequiredInput::CanonicalStore])
//! );
//! let assessment = context
//!     .with_available_inputs([RequiredInput::CanonicalStore])
//!     .assess(observation);
//! // The schema-2 projector then resumes the staged generation; its readers
//! // wait on it, never on owner work that is already done.
//! assert_eq!(
//!     assessment.disposition(AdmissionRole::Writer),
//!     Disposition::Perform(SchemaWork::RebuildDerived(staged))
//! );
//! assert_eq!(
//!     assessment.disposition(AdmissionRole::Reader),
//!     Disposition::Wait(ReasonCode::RebuildRequired)
//! );
//! // The owner already provisioned the staged generation, so it has no
//! // work and is admitted to nothing.
//! assert_eq!(
//!     assessment.disposition(AdmissionRole::SchemaOwner),
//!     Disposition::NoOwnerWork
//! );
//! ```

mod assess;
mod header;
mod plan;
mod report;
#[cfg(test)]
mod tests;

pub use assess::{
    Actor, AdmissionContext, AdmissionDecision, AdmissionRole, AdmittedSchema, Disposition,
    GenerationObservation, JournalConflict, JournalState, POSTGRES_OWNER_COMMAND, ReasonCode,
    RebuildCause, RebuildState, RefusalReason, Remedy, SchemaAssessment, SchemaWork, StoreContents,
    StoreObservation,
};
pub use header::{
    DefectiveHeader, HeaderDefect, STORE_HEADER_MAGIC, SchemaVersion, StoreHeader, StoreIdentity,
};
pub use plan::{
    Estimate, MigrationJournal, MigrationStep, RebuildRequirements, RequiredInput, SchemaSupport,
    StepCompatibility, StepProgress, StoreEngine, UpgradePlan,
};
