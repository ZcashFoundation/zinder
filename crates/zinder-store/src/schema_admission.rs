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
//! process in its [`AdmissionRole`] does. Only an open decision, or for
//! readers the READY active generation an observed [`RebuildTrigger`] or a
//! writer's [`ReplacementRequest`] retires, yields [`Disposition::Open`],
//! and the actor performs work that
//! reads inputs only after its process observed them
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
//!
//! A READY derived generation whose header still admits the binary is
//! replaced only when the engine observes a [`RebuildTrigger`], such as a
//! changed canonical replay contract. Readers keep serving it meanwhile, and
//! a finished replacement switches only on current [`SourceEvidence`]:
//!
//! ```
//! use std::num::NonZeroU64;
//!
//! use zinder_core::Network;
//! use zinder_store::schema_admission::{
//!     ActiveCursor, AdmissionContext, AdmissionRole, CursorHistory, Disposition,
//!     GenerationObservation, RebuildTrigger, RequiredInput, SchemaSupport, SchemaVersion,
//!     SchemaWork, SourceBinding, SourceEvidence, StoreContents, StoreEngine, StoreHeader,
//!     StoreIdentity, StoreObservation,
//! };
//!
//! let baseline = SchemaVersion::BASELINE;
//! let Some(active) =
//!     StoreHeader::new(StoreIdentity::Wallet, Network::ZcashRegtest, baseline, baseline)
//! else {
//!     return;
//! };
//! let support = SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::Wallet);
//! let context = AdmissionContext::new(support, Network::ZcashRegtest)
//!     .with_available_inputs([RequiredInput::CanonicalStore]);
//! let retired = StoreObservation::new(StoreContents::Header(active))
//!     .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged);
//! let assessment = context.assess(retired);
//! // Readers keep serving the active generation at its unchanged schema...
//! assert!(matches!(
//!     assessment.disposition(AdmissionRole::Reader),
//!     Disposition::Open(admitted) if admitted.store() == active
//! ));
//! // ...while the writer builds a fresh one beside it at the same header.
//! assert_eq!(
//!     assessment.disposition(AdmissionRole::Writer),
//!     Disposition::Perform(SchemaWork::ReplaceDerived(active))
//! );
//! // A READY replacement and its header alone switch nothing: the writer
//! // validates its source first.
//! let finished =
//!     retired.with_staged_generation(GenerationObservation::new(StoreContents::Header(active)));
//! assert_eq!(
//!     context.assess(finished).disposition(AdmissionRole::Writer),
//!     Disposition::Perform(SchemaWork::CheckStagedSource(active))
//! );
//! // Its cursor verified in the serving source's history, bound to the
//! // source, its next event retained, and not behind the active
//! // generation, whose cursor is verified in the same history, it may be
//! // promoted; the writer revalidates all of this under exclusivity before
//! // it switches.
//! let Some(oldest_retained) = NonZeroU64::new(30) else {
//!     return;
//! };
//! let current = SourceEvidence::new(
//!     CursorHistory::Verified,
//!     SourceBinding::Matches,
//!     42,
//!     oldest_retained,
//! )
//! .with_active_cursor(ActiveCursor::new(CursorHistory::Verified, 40));
//! assert_eq!(
//!     context
//!         .assess(finished.with_staged_source_evidence(current))
//!         .disposition(AdmissionRole::Writer),
//!     Disposition::Perform(SchemaWork::PromoteDerived(active))
//! );
//! ```
//!
//! On PostgreSQL only the derived writer reads the canonical source, so only
//! it observes a trigger or source evidence. When either requires a fresh
//! generation that only the source-blind schema owner can stage, the writer
//! records a [`ReplacementRequest`] bound to the observed pair, naming the
//! exact header to stage, and the owner stages that header:
//!
//! ```
//! use zinder_core::Network;
//! use zinder_store::schema_admission::{
//!     AdmissionContext, AdmissionRole, Disposition, RebuildTrigger, ReplacementRequest,
//!     SchemaSupport, SchemaVersion, SchemaWork, StoreContents, StoreEngine, StoreHeader,
//!     StoreIdentity, StoreObservation,
//! };
//!
//! let baseline = SchemaVersion::BASELINE;
//! let Some(active) =
//!     StoreHeader::new(StoreIdentity::Wallet, Network::ZcashRegtest, baseline, baseline)
//! else {
//!     return;
//! };
//! let support = SchemaSupport::baseline(StoreEngine::Postgres, StoreIdentity::Wallet);
//! let context = AdmissionContext::new(support, Network::ZcashRegtest).with_owner_job();
//! let owner_view = StoreObservation::new(StoreContents::Header(active));
//! let trigger = RebuildTrigger::ReplayContractChanged;
//! // The writer observed the trigger and asks; the owner has nothing yet.
//! let writer_view = owner_view.with_rebuild_trigger(trigger);
//! // The work carries the exact request the writer records, with the
//! // header the owner must stage.
//! let request = ReplacementRequest::for_trigger(active, trigger);
//! assert_eq!(
//!     context.assess(writer_view).disposition(AdmissionRole::Writer),
//!     Disposition::Perform(SchemaWork::RequestReplacement(request))
//! );
//! // The recorded request is what the owner stages on, while readers keep
//! // serving the active generation and the writer waits.
//! let requested = context.assess(owner_view.with_replacement_request(request));
//! assert_eq!(
//!     requested.disposition(AdmissionRole::SchemaOwner),
//!     Disposition::Perform(SchemaWork::PrepareRebuild(active))
//! );
//! assert!(matches!(
//!     requested.disposition(AdmissionRole::Reader),
//!     Disposition::Open(admitted) if admitted.store() == active
//! ));
//! ```

mod assess;
mod header;
mod plan;
mod report;
mod source;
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
pub use source::{
    ActiveCursor, ConsumerHistory, CursorHistory, FenceOrder, RebuildTrigger, ReplacementReason,
    ReplacementRequest, RequestDefect, SourceBinding, SourceEvidence, SourceStanding,
    TransitionProgress,
};
