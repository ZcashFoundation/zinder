//! The read-only admission decision shared by writers, readers, the schema
//! owner, and inspection.

use serde::Serialize;
use thiserror::Error;
use zinder_core::Network;

use super::header::{
    DefectiveHeader, HeaderDefect, HeaderFields, SchemaVersion, StoreHeader, StoreIdentity,
    serialize_network,
};
use super::plan::{
    MigrationJournal, RebuildRequirements, RequiredInput, SchemaSupport, StepCompatibility,
    StoreEngine, UpgradePlan,
};
use super::source::{
    RebuildTrigger, ReplacementReason, ReplacementRequest, RequestDefect, SourceEvidence,
    SourceStanding,
};

/// The command the PostgreSQL schema owner runs when no owner job is
/// configured. It runs the same plan the owner job would.
pub const POSTGRES_OWNER_COMMAND: &str = "zinder migrate apply";

/// What an engine found at the store location, read without decoding any
/// layout-specific record and without changing anything.
///
/// Every variant describes persisted state. A transient failure to read it,
/// such as a lost connection or an I/O error, is the engine's own error: it
/// returns that error to its caller before building an observation, and
/// the caller retries or stops. It is never reported as an observation.
///
/// A location without a usable header is reported by what the engine
/// found there. A store that holds a record only a 1.x store writes, such
/// as a migration journal, but no header is missing a record it requires:
/// the engine reports [`Self::InvalidHeader`] with
/// [`HeaderDefect::MissingHeader`], beside the journal state it observed.
/// A header record that exists but whose magic, length, or checksum is wrong
/// is malformed framing: [`Self::InvalidHeader`] with
/// [`HeaderDefect::MissingMagic`], [`HeaderDefect::Length`], or
/// [`HeaderDefect::ChecksumMismatch`]. A location
/// with nothing in it is [`Self::Empty`], and one that holds anything else,
/// a 0.x store included, is [`Self::Unrecognized`]. Of these headerless
/// cases, only [`Self::Empty`] can become a fresh store; the decision
/// refuses the others with a rebuild.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "state")]
#[non_exhaustive]
pub enum StoreContents {
    /// Nothing is there: a fresh destination.
    Empty,
    /// A decoded frozen header.
    Header(StoreHeader),
    /// A header record that cannot be read and of which no field is
    /// recognized: its frame is broken, or the engine found no record where
    /// one must exist.
    InvalidHeader {
        /// Why it cannot be read.
        defect: HeaderDefect,
    },
    /// A header record whose frame is intact but whose fields cannot all be
    /// admitted. Its recognized identity and network are checked like a
    /// valid header's before any other fact, so a foreign store is refused
    /// as foreign; otherwise it is refused like
    /// [`Self::InvalidHeader`]. It reports the same `invalid_header` state,
    /// with its `identity` and `network` beside the `defect`, each `null`
    /// when not recognized.
    #[serde(rename = "invalid_header")]
    DefectiveHeader(DefectiveHeader),
    /// Something non-empty without any 1.x metadata, such as a 0.x store.
    Unrecognized,
}

impl StoreContents {
    /// Classifies an encoded header record: [`Self::Header`] for a valid
    /// one, [`Self::DefectiveHeader`] for an intact frame with a defective
    /// field, keeping the fields recognized on their own, and
    /// [`Self::InvalidHeader`] for a broken frame, of which nothing is
    /// recognized. The defect is the one [`StoreHeader::decode`] reports.
    #[must_use]
    pub fn from_encoded_header(encoded: &[u8]) -> Self {
        match HeaderFields::decode(encoded) {
            Ok(fields) => Self::from_fields(fields),
            Err(defect) => Self::InvalidHeader { defect },
        }
    }

    /// Classifies a PostgreSQL 1.x header row, read as
    /// [`StoreHeader::from_postgres_row`] reads it: [`Self::Header`] for a
    /// valid row, and otherwise [`Self::DefectiveHeader`] with the
    /// identity and network recognized on their own and the defect
    /// [`StoreHeader::from_postgres_row`] reports.
    #[must_use]
    pub fn from_postgres_header_row(
        identity: &str,
        network: &str,
        schema_version: i32,
        compat_floor: i32,
    ) -> Self {
        Self::from_fields(HeaderFields::from_postgres_row(
            identity,
            network,
            schema_version,
            compat_floor,
        ))
    }

    fn from_fields(fields: HeaderFields<'_>) -> Self {
        fields
            .parse()
            .map_or_else(Self::DefectiveHeader, Self::Header)
    }
}

/// The journal state an engine found beside the header.
///
/// The engine, not the decision, validates the persisted journal: it reads
/// the whole record and checks it against the header before it reports one
/// of these states. On a store that keeps a ledger of applied steps, the
/// PostgreSQL canonical store's `schema_migrations_v1`, the ledger is the
/// journal, and it must prove its state: a missing ledger, an undecodable
/// row, a finished history that contradicts the header, or more than one
/// unfinished step is [`Self::Unreadable`], never [`Self::Absent`]. A store
/// the owner provisioned directly at its header has an empty finished
/// history, which is consistent; one reached by steps records each of them
/// up to the header. The
/// decision then refuses with `MIGRATION_IN_PROGRESS` and `recover_journal`
/// before comparing schemas or planning any work, whatever S and F say, so
/// an incomplete or corrupt store is never opened or upgraded. Identity and
/// network are still checked first and take precedence.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "state")]
pub enum JournalState {
    /// The engine verified that no step is unfinished. Where the store keeps
    /// a ledger, the ledger exists and its finished history is either empty,
    /// for a store provisioned directly at its header, or leads exactly to
    /// the header. A store kind that keeps no journal reports this state.
    Absent,
    /// Exactly one unfinished, well-formed step. The decision judges it
    /// against the header and this binary's steps.
    Recorded(MigrationJournal),
    /// The journal cannot prove its state: a record that cannot be decoded,
    /// or, on a store that keeps a ledger, a ledger that is missing or
    /// contradicts the header. A transient failure to read it never becomes
    /// this state; see [`StoreContents`].
    Unreadable,
}

/// Whether a derived store generation's data is still being built.
///
/// The engine projects this from the generation's own persisted readiness
/// record, never from a separate flag that could disagree with it. For a
/// derived store, [`Self::Absent`] means the generation is READY and
/// [`Self::Unfinished`] means its header is recorded and it is not yet
/// READY. A canonical store is never rebuilt: its engine reports
/// [`Self::Absent`] whether or not its writer has reached READY, and
/// readers wait for READY through their normal epoch checks.
///
/// A readiness record that exists but cannot be decoded, or contradicts
/// itself, is [`Self::Unreadable`] on either kind of store. It is never
/// treated as unfinished, because a writer that resumed it would write over
/// state it cannot interpret. A transient failure to read it is the
/// engine's own error, returned before any assessment; see
/// [`StoreContents`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "state")]
pub enum RebuildState {
    /// A derived store is READY, or the store is canonical.
    Absent,
    /// A derived store's header is recorded and it is not yet READY.
    Unfinished,
    /// The persisted readiness record cannot be decoded. Every role but
    /// inspection refuses, whatever the store's schema.
    Unreadable,
}

/// What an engine found in one store generation: its contents, the journal
/// beside them, and the rebuild state projected from its readiness record.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct GenerationObservation {
    #[serde(rename = "store")]
    contents: StoreContents,
    journal: JournalState,
    rebuild: RebuildState,
}

impl GenerationObservation {
    /// Describes a READY generation with no journal.
    #[must_use]
    pub const fn new(contents: StoreContents) -> Self {
        Self {
            contents,
            journal: JournalState::Absent,
            rebuild: RebuildState::Absent,
        }
    }

    /// Adds the journal state the engine found.
    #[must_use]
    pub const fn with_journal(mut self, journal: JournalState) -> Self {
        self.journal = journal;
        self
    }

    /// Adds the rebuild state the engine projected from the generation's
    /// readiness record.
    #[must_use]
    pub const fn with_rebuild(mut self, rebuild: RebuildState) -> Self {
        self.rebuild = rebuild;
        self
    }

    /// Returns what the engine found at the generation.
    #[must_use]
    pub const fn contents(&self) -> StoreContents {
        self.contents
    }

    /// Returns the journal state the engine found.
    #[must_use]
    pub const fn journal(&self) -> JournalState {
        self.journal
    }

    /// Returns the rebuild state the engine projected.
    #[must_use]
    pub const fn rebuild(&self) -> RebuildState {
        self.rebuild
    }
}

impl From<GenerationObservation> for StoreObservation {
    fn from(active: GenerationObservation) -> Self {
        Self {
            active,
            staged: None,
            staged_source: None,
            trigger: None,
            request: None,
        }
    }
}

/// The facts an admission decision needs about a store: the active
/// generation readers serve and, for a derived store being rebuilt, the
/// staged generation beside it.
///
/// Every role observes the same pair from one snapshot: writers, readers,
/// the schema owner, readiness probes, and inspection. A rebuild never
/// happens in the generation readers serve, and the staged data is never
/// admitted for serving; the pair lets every role validate both
/// generations' identity and network before anything writes, refuse a
/// damaged staged generation wherever the decision depends on it, and name
/// who acts next. A canonical store has no staged generation and no
/// [`RebuildTrigger`].
///
/// Build it in snapshot order: the active generation, then any staged
/// generation, then the staged generation's [`SourceEvidence`] and any
/// [`ReplacementRequest`]. Evidence and a request describe the pair they
/// were recorded against, so adding or replacing the staged generation
/// discards both, and changing the active generation's readiness discards
/// both. Evidence attached without a staged generation describes nothing
/// and is dropped. A request is a recorded fact, so it is kept even when it
/// names a staged generation the snapshot does not hold, and the decision
/// refuses it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoreObservation {
    active: GenerationObservation,
    staged: Option<GenerationObservation>,
    staged_source: Option<SourceEvidence>,
    trigger: Option<RebuildTrigger>,
    request: Option<ReplacementRequest>,
}

impl StoreObservation {
    pub(crate) const fn active(&self) -> &GenerationObservation {
        &self.active
    }

    pub(super) const fn staged(&self) -> Option<&GenerationObservation> {
        self.staged.as_ref()
    }

    pub(super) const fn trigger(&self) -> Option<RebuildTrigger> {
        self.trigger
    }

    pub(super) const fn staged_source(&self) -> Option<SourceEvidence> {
        self.staged_source
    }

    pub(super) const fn request(&self) -> Option<ReplacementRequest> {
        self.request
    }

    /// The floor of the READY active generation, or `None` when the active
    /// generation is not READY. A READY generation has published its
    /// floor: it admits exactly the binaries at or above it, so nothing
    /// that replaces it may admit an older one. An unfinished generation
    /// never served, so its floor binds nothing.
    pub(super) const fn published_floor(&self) -> Option<SchemaVersion> {
        if let (StoreContents::Header(header), RebuildState::Absent) =
            (self.active.contents, self.active.rebuild)
        {
            Some(header.compat_floor())
        } else {
            None
        }
    }

    /// The standing of the staged generation's source evidence, or `None`
    /// without a staged generation. Only an active generation with a valid
    /// header and no unfinished or unreadable readiness record is READY and
    /// serving a position the stage must not fall behind.
    pub(super) fn staged_standing(&self, identity: StoreIdentity) -> Option<SourceStanding> {
        let active_ready = self.active.rebuild == RebuildState::Absent
            && matches!(self.active.contents, StoreContents::Header(_));
        self.staged.map(|_| {
            self.staged_source
                .map_or(SourceStanding::Unknown, |evidence| {
                    evidence.standing(identity, active_ready)
                })
        })
    }

    /// Describes a store whose only generation is READY, with no journal.
    #[must_use]
    pub const fn new(contents: StoreContents) -> Self {
        Self {
            active: GenerationObservation::new(contents),
            staged: None,
            staged_source: None,
            trigger: None,
            request: None,
        }
    }

    /// Adds the source evidence the derived writer validated for the staged
    /// generation in the same snapshot as that generation. It decides
    /// whether a stage at the binary's schema is promoted, caught up,
    /// validated first, or replaced; without it the evidence is unknown and
    /// nothing switches.
    ///
    /// Call it after [`Self::with_staged_generation`] and
    /// [`Self::with_rebuild`]. It attaches only to the staged generation
    /// already observed: without one it describes nothing and is dropped,
    /// so a stage added later never inherits it. It replaces evidence
    /// attached earlier for the same stage.
    #[must_use]
    pub const fn with_staged_source_evidence(mut self, evidence: SourceEvidence) -> Self {
        if self.staged.is_some() {
            self.staged_source = Some(evidence);
        }
        self
    }

    /// Adds a rebuild trigger the engine observed for the active derived
    /// generation in the same snapshot. Beside a READY active generation
    /// that admits the binary, the writer replaces it side by side while
    /// readers keep serving it; the decision never infers a trigger from S
    /// or F. Beside a canonical store or an empty location it is refused,
    /// and beside any other derived generation it changes nothing, because
    /// that generation serves no reader the trigger would retire and is
    /// already being built or replaced.
    #[must_use]
    pub const fn with_rebuild_trigger(mut self, trigger: RebuildTrigger) -> Self {
        self.trigger = Some(trigger);
        self
    }

    /// Adds the replacement request a PostgreSQL derived writer recorded
    /// against the pair this snapshot observed. The engine reports one only
    /// while the active-generation pointer still names that pair; the
    /// owner's [`SchemaWork::PrepareRebuild`] clears exactly that request.
    /// The writer records one only where the pointer records none, so an
    /// observed request is never overwritten.
    ///
    /// Call it after [`Self::with_staged_generation`]: a later stage
    /// discards it. The request is kept as recorded, whatever the pair: a
    /// [`ReplacementReason::StagedSource`] request beside no staged
    /// generation is an orphan that no release records, and the decision
    /// refuses it ([`RequestDefect::StagedSourceWithoutStage`]) instead of
    /// letting anything honor or ignore it. A request is not evidence: it
    /// never changes the staged standing and never promotes anything.
    /// Beside a READY active generation, or a staged one, on PostgreSQL it
    /// asks the owner to stage a fresh generation; beside an unfinished
    /// active generation and no stage, a canonical store, or an empty
    /// location it is refused, and beside a `RocksDB` derived store, whose
    /// writer stages its own replacements, it changes nothing.
    #[must_use]
    pub const fn with_replacement_request(mut self, request: ReplacementRequest) -> Self {
        self.request = Some(request);
        self
    }

    /// Adds the staged generation that the derived store's
    /// active-generation pointer names beside the active one, with its own
    /// journal and rebuild state, read in the same snapshot.
    ///
    /// It discards any source evidence and replacement request attached
    /// earlier, even when the new stage's header equals the previous one's,
    /// because they were recorded against another pair. Attach the stage's
    /// own evidence and request afterwards with
    /// [`Self::with_staged_source_evidence`] and
    /// [`Self::with_replacement_request`].
    #[must_use]
    pub const fn with_staged_generation(mut self, staged: GenerationObservation) -> Self {
        self.staged = Some(staged);
        self.staged_source = None;
        self.request = None;
        self
    }

    /// Adds the journal state the engine found in the active generation.
    #[must_use]
    pub const fn with_journal(mut self, journal: JournalState) -> Self {
        self.active = self.active.with_journal(journal);
        self
    }

    /// Adds the rebuild state the engine projected from the active
    /// generation's readiness record.
    ///
    /// It discards any staged source evidence and replacement request
    /// attached earlier, which were recorded beside the active generation
    /// as it was observed then.
    #[must_use]
    pub const fn with_rebuild(mut self, rebuild: RebuildState) -> Self {
        self.active = self.active.with_rebuild(rebuild);
        self.staged_source = None;
        self.request = None;
        self
    }
}

/// The process's configuration that an admission decision depends on.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AdmissionContext {
    support: SchemaSupport,
    network: Network,
    owner_job: bool,
    free_bytes: Option<u64>,
    available_inputs: Option<Vec<RequiredInput>>,
}

impl AdmissionContext {
    /// Describes a process that expects `network` and supports `support`.
    /// Free space starts unmeasured and never blocks. Inputs start
    /// unobserved, which is not evidence that any input exists: the actor of
    /// work that reads inputs gets [`Disposition::CheckInputs`] until
    /// [`Self::with_available_inputs`] records what this process has.
    #[must_use]
    pub const fn new(support: SchemaSupport, network: Network) -> Self {
        Self {
            support,
            network,
            owner_job: false,
            free_bytes: None,
            available_inputs: None,
        }
    }

    /// Records that the deployment runs a PostgreSQL owner job. It changes
    /// only which owner the report names; without it the report names
    /// [`POSTGRES_OWNER_COMMAND`]. A `RocksDB` store has no owner job.
    #[must_use]
    pub const fn with_owner_job(mut self) -> Self {
        self.owner_job = true;
        self
    }

    /// Records the free space this process measured where it would write
    /// as the actor. Only the actor refuses on it; other roles wait.
    #[must_use]
    pub const fn with_free_bytes(mut self, free_bytes: u64) -> Self {
        self.free_bytes = Some(free_bytes);
        self
    }

    /// Records every input this process observed that it has, which is the
    /// evidence the actor needs before it performs work that reads inputs.
    /// Work that reads any other input blocks this process as the actor;
    /// other roles wait. An empty list is an observation that the process
    /// has no inputs, not an omitted one.
    #[must_use]
    pub fn with_available_inputs(
        mut self,
        inputs: impl IntoIterator<Item = RequiredInput>,
    ) -> Self {
        self.available_inputs = Some(inputs.into_iter().collect());
        self
    }

    /// Decides admission. The decision only reads its inputs.
    #[must_use]
    pub fn assess(&self, observation: StoreObservation) -> SchemaAssessment {
        let Decided { decision, serving } = self.decide(&observation);
        let unobserved_inputs = match (&self.available_inputs, &decision) {
            (None, AdmissionDecision::Pending { actor, work }) => self
                .actor_requirements(*actor, work)
                .map_or_default(|(inputs, _)| inputs),
            _ => Vec::new(),
        };
        SchemaAssessment {
            engine: self.support.engine(),
            identity: self.support.identity(),
            network: self.network,
            binary_schema: self.support.schema(),
            rebuild_requirements: self.support.rebuild_requirements().cloned(),
            observation,
            decision,
            serving,
            unobserved_inputs,
        }
    }

    /// The actor for schema changes: DDL, S and F, and the ledger.
    const fn schema_actor(&self) -> Actor {
        match self.support.engine() {
            StoreEngine::RocksDb => Actor::StoreWriter,
            StoreEngine::Postgres if self.owner_job => Actor::OwnerJob,
            StoreEngine::Postgres => Actor::OwnerCommand,
        }
    }

    /// The actor for a derived store's data rebuild.
    const fn data_actor(&self) -> Actor {
        match self.support.engine() {
            StoreEngine::RocksDb => Actor::StoreWriter,
            StoreEngine::Postgres => Actor::DerivedWriter,
        }
    }

    /// The inputs `actor` reads and the space it reserves to perform
    /// `work`, or `None` for work that reads no input and reserves no space.
    ///
    /// An upgrade or resumed plan needs its steps' inputs and space. Derived
    /// data is built only by the data actor, which needs the rebuild's
    /// requirements for a first population, a resumed rebuild, and a
    /// replacement, including the `RocksDB` writer's initialization of an
    /// empty derived store. Catching up a finished staged store reads the
    /// same sources but reserves no rebuild space. Validating a staged
    /// store's source and switching to it read the canonical store and
    /// reserve nothing. Canonical initialization, PostgreSQL owner work
    /// (initializing or preparing a generation, which reads no canonical
    /// data), and the derived writer's request for a fresh generation, which
    /// records what it already observed, need neither.
    fn actor_requirements(
        &self,
        actor: Actor,
        work: &SchemaWork,
    ) -> Option<(Vec<RequiredInput>, u128)> {
        let rebuild = self.support.rebuild_requirements();
        match work {
            SchemaWork::Upgrade(plan) => {
                Some((plan.required_inputs(), plan.reserved_space_bytes()))
            }
            SchemaWork::Initialize(_)
            | SchemaWork::RebuildDerived(_)
            | SchemaWork::ReplaceDerived(_)
                if actor == self.data_actor() =>
            {
                rebuild.map(|requirements| {
                    (
                        requirements.required_inputs(),
                        requirements.reserved_space_bytes(),
                    )
                })
            }
            SchemaWork::CatchUpDerived(_) => {
                rebuild.map(|requirements| (requirements.required_inputs(), 0))
            }
            SchemaWork::CheckStagedSource(_) | SchemaWork::PromoteDerived(_) => {
                Some((vec![RequiredInput::CanonicalStore], 0))
            }
            SchemaWork::Initialize(_)
            | SchemaWork::RebuildDerived(_)
            | SchemaWork::ReplaceDerived(_)
            | SchemaWork::PrepareRebuild(_)
            | SchemaWork::RequestReplacement(_) => None,
        }
    }

    /// Pending work, checked against this process's observed inputs and
    /// measured space when the actor needs them. The requirements of owner
    /// work that prepares derived data are still reported.
    fn pending(&self, actor: Actor, work: SchemaWork) -> AdmissionDecision {
        match self.actor_requirements(actor, &work) {
            Some((inputs, reserved_bytes)) => self.checked(actor, work, &inputs, reserved_bytes),
            None => AdmissionDecision::Pending { actor, work },
        }
    }

    fn decide(&self, observation: &StoreObservation) -> Decided {
        // Both generations' recognized identity and network are checked
        // before any other fact, even in a defective header, so no role
        // writes either generation beside a foreign one and no defect or
        // READY active generation hides a foreign stage.
        let mut generations = std::iter::once(observation.active).chain(observation.staged);
        if let Some(foreign) = generations.find_map(|generation| self.foreign(generation.contents))
        {
            return foreign.into();
        }
        let active = observation.active;
        // A trigger or a replacement request retires READY derived data.
        // Nothing else can carry one.
        let rebuilding = active.rebuild != RebuildState::Absent
            || observation.staged.is_some()
            || observation.trigger.is_some()
            || observation.request.is_some();
        let header = match active.contents {
            StoreContents::Header(header) => header,
            StoreContents::Empty if active.rebuild == RebuildState::Unreadable => {
                return rebuild(RebuildCause::UnreadableReadiness).into();
            }
            StoreContents::Empty if active.journal != JournalState::Absent => {
                return rebuild(RebuildCause::UnexpectedJournal).into();
            }
            StoreContents::Empty if rebuilding => {
                return rebuild(RebuildCause::UnexpectedRebuild).into();
            }
            StoreContents::Empty => {
                return self
                    .pending(
                        self.schema_actor(),
                        SchemaWork::Initialize(self.support.fresh_header(self.network)),
                    )
                    .into();
            }
            StoreContents::Unrecognized => return rebuild(RebuildCause::Unrecognized).into(),
            StoreContents::InvalidHeader { defect } => {
                return rebuild(RebuildCause::InvalidHeader { defect }).into();
            }
            StoreContents::DefectiveHeader(defective) => {
                return rebuild(RebuildCause::InvalidHeader {
                    defect: defective.defect(),
                })
                .into();
            }
        };
        // Persisted state this binary cannot interpret stops every role
        // before any schema comparison or work.
        if active.rebuild == RebuildState::Unreadable {
            return rebuild(RebuildCause::UnreadableReadiness).into();
        }
        if header.identity().is_derived() {
            return self.derived(header, observation);
        }
        if rebuilding {
            return rebuild(RebuildCause::UnexpectedRebuild).into();
        }
        match active.journal {
            JournalState::Absent => self.without_journal(header),
            JournalState::Recorded(journal) => self.with_journal(header, journal),
            JournalState::Unreadable => in_progress(JournalConflict::Unreadable, None),
        }
        .into()
    }

    /// Refuses contents whose header, valid or defective, names another
    /// lineage or network. A defective header's unrecognized fields name
    /// nothing, so they never make it foreign.
    fn foreign(&self, contents: StoreContents) -> Option<AdmissionDecision> {
        let (identity, network) = match contents {
            StoreContents::Header(header) => (Some(header.identity()), Some(header.network())),
            StoreContents::DefectiveHeader(defective) => {
                (defective.identity(), defective.network())
            }
            StoreContents::Empty
            | StoreContents::InvalidHeader { .. }
            | StoreContents::Unrecognized => return None,
        };
        if let Some(found) = identity.filter(|found| *found != self.support.identity()) {
            return Some(AdmissionDecision::Refused(
                RefusalReason::StoreIdentityMismatch { found },
            ));
        }
        network.filter(|found| *found != self.network).map(|found| {
            AdmissionDecision::Refused(RefusalReason::ChainEpochNetworkMismatch { found })
        })
    }

    /// The staged generation, or why it cannot be built on. Its identity
    /// and network were already checked.
    ///
    /// A staged generation is always newer than the active one and
    /// journal-free. On PostgreSQL it is also unfinished: promotion marks it
    /// READY and makes it active in one transaction, so a READY staged
    /// generation is contradictory. A `RocksDB` writer marks the staged store
    /// READY durably before it switches the separate active-set pointer, so
    /// a crash between the two leaves a READY staged store whose promotion
    /// is still owed.
    ///
    /// Beside a READY active generation, a stage at the active schema is the
    /// replacement of that generation: valid while an observed trigger, or
    /// on PostgreSQL a writer's request, retires it, and stale for a binary
    /// newer than both, which replaces it at its own header. `replacing`
    /// says which applies. Otherwise the stage is newer.
    fn staged_generation(
        &self,
        active: StoreHeader,
        staged: GenerationObservation,
        replacing: bool,
    ) -> Result<StagedGeneration, RebuildCause> {
        let header = match staged.contents {
            StoreContents::Header(header) => header,
            StoreContents::Empty => return Err(RebuildCause::MissingHeader),
            StoreContents::Unrecognized => return Err(RebuildCause::Unrecognized),
            StoreContents::InvalidHeader { defect } => {
                return Err(RebuildCause::InvalidHeader { defect });
            }
            StoreContents::DefectiveHeader(defective) => {
                return Err(RebuildCause::InvalidHeader {
                    defect: defective.defect(),
                });
            }
        };
        let ready = match (staged.rebuild, staged.journal) {
            (RebuildState::Unreadable, _) => return Err(RebuildCause::UnreadableReadiness),
            (_, JournalState::Recorded(_) | JournalState::Unreadable) => {
                return Err(RebuildCause::UnexpectedJournal);
            }
            (RebuildState::Absent, JournalState::Absent)
                if self.support.engine() == StoreEngine::Postgres =>
            {
                return Err(RebuildCause::ReadyStagedGeneration);
            }
            (RebuildState::Absent, JournalState::Absent) => true,
            (RebuildState::Unfinished, JournalState::Absent) => false,
        };
        let older = header.schema() < active.schema();
        let same_schema = header.schema() == active.schema();
        if older || (same_schema && !replacing) {
            return Err(RebuildCause::StagedNotNewer);
        }
        // A replacement keeps the active header, floor included, so
        // promoting it never changes which binaries the store admits. A
        // binary newer than both replaces a stale stage instead, whatever
        // its floor.
        if same_schema
            && header.compat_floor() != active.compat_floor()
            && self.support.schema() <= header.schema()
        {
            return Err(RebuildCause::ReplacementFloorDiffers);
        }
        Ok(if ready {
            StagedGeneration::Ready(header)
        } else {
            StagedGeneration::Unfinished(header)
        })
    }

    /// A derived store is upgraded in place by the steps its binary
    /// declares and rebuilt otherwise. A journal on a READY active
    /// generation with no stage beside it is an unfinished step and decides
    /// as on the canonical store ([`Self::with_journal`]); any other journal
    /// is unexpected, readable or not.
    ///
    /// Runs after both generations' identity and network and the active
    /// readiness record were checked. A READY active generation then
    /// decides first, whatever the staged generation holds: one whose floor
    /// is above the binary refuses it with `STORE_NEWER_THAN_BINARY` at that
    /// floor, and one that admits the binary serves it. Only an observed
    /// [`RebuildTrigger`], or on PostgreSQL a writer's
    /// [`ReplacementRequest`], retires a READY active generation that admits
    /// the binary: readers keep serving it while the writer replaces it side
    /// by side, on PostgreSQL through the owner ([`Self::triggered`]).
    /// Otherwise the staged generation, when one exists, decides who acts
    /// next, and a damaged one refuses. A READY active generation may have
    /// a staged generation at its own schema, the interrupted replacement a
    /// trigger or request started. A binary newer than both treats it as
    /// stale, with or without that trigger or request, and replaces it at
    /// its own header through the ordinary path ([`Self::replacement`]), so
    /// no writer requests across versions. On PostgreSQL the first
    /// population of an initialized derived store is also
    /// [`SchemaWork::RebuildDerived`]: the owner's [`SchemaWork::Initialize`]
    /// leaves the first generation active and unfinished, and the derived
    /// writer builds it unless a newer staged generation has superseded it.
    /// A request beside that generation and no stage is refused before the
    /// population ([`RequestDefect::StagedSourceWithoutStage`],
    /// [`RequestDefect::TriggerBesideUnfinished`], or a foreign target),
    /// because no release records one there.
    fn derived(&self, header: StoreHeader, observation: &StoreObservation) -> Decided {
        let active = observation.active;
        let binary = self.support.schema();
        let ready = active.rebuild == RebuildState::Absent;
        // A step runs only on a READY generation with no stage beside it,
        // so a journal anywhere else belongs to no step.
        let steppable = ready && observation.staged.is_none();
        match active.journal {
            JournalState::Absent => {}
            JournalState::Recorded(journal) if steppable => {
                return self.with_journal(header, journal).into();
            }
            JournalState::Unreadable if steppable => {
                return in_progress(JournalConflict::Unreadable, None).into();
            }
            JournalState::Recorded(_) | JournalState::Unreadable => {
                return rebuild(RebuildCause::UnexpectedJournal).into();
            }
        }
        // A READY active generation whose floor excludes this binary is
        // answered by its own floor: no staged work, damaged or not, can
        // make an older binary usable, so its remedy is a compatible binary.
        if ready && binary < header.compat_floor() {
            return AdmissionDecision::Refused(RefusalReason::StoreNewerThanBinary {
                minimum_schema: header.compat_floor(),
            })
            .into();
        }
        if ready && header.admits(binary) {
            let admitted = AdmittedSchema {
                engine: self.support.engine(),
                store: header,
                binary_schema: binary,
            };
            let decision = match (self.retirement(header, observation), observation.staged) {
                (None, _) => return AdmissionDecision::Open(admitted).into(),
                // A stage beside a retired generation is validated before
                // any request is weighed, because retiring the stage also
                // ends every request bound to it. A damaged stage therefore
                // gets the same remedy whether a trigger, a request, or
                // both retire the active generation, and a valid one
                // validates the request against itself.
                (Some(_), Some(staged)) => self.staged_decision(header, observation, staged, true),
                (Some(Ok(reason)), None) => self.triggered(header, observation, reason),
                // Nothing honors a request that does not fit the pair, and
                // readers keep serving the generation it would retire.
                (Some(Err(defect)), None) => invalid_request(defect),
            };
            return Decided {
                decision,
                serving: Some(admitted),
            };
        }
        if let Some(staged) = observation.staged {
            // A READY active generation that does not admit this binary,
            // whose floor does, is older than it. A same-schema stage beside
            // it is an interrupted replacement that is stale for this
            // binary, whether or not it observes the trigger or request.
            let replacing = ready && binary > header.schema();
            return self
                .staged_decision(header, observation, staged, replacing)
                .into();
        }
        if header.admits(binary) {
            // The active generation is unfinished: its first population. No
            // release records a request beside it without a stage, so one
            // is refused before the population starts. Left in place, it
            // would retire the generation as soon as the population marked
            // it READY.
            if let Err(defect) = self.recorded_request(header, observation) {
                return invalid_request(defect).into();
            }
            return self.unfinished(header).into();
        }
        if binary < header.compat_floor() {
            return AdmissionDecision::Refused(RefusalReason::StoreNewerThanBinary {
                minimum_schema: header.compat_floor(),
            })
            .into();
        }
        // A READY generation older than this binary is upgraded in place
        // when this binary's steps start at its schema, and replaced by a
        // rebuild otherwise. A trigger or a writer's request already asks
        // for a fresh generation, which a step would only delay.
        let keeps_its_rows =
            ready && observation.trigger.is_none() && observation.request.is_none();
        if let Some(plan) = self.support.plan_from(header).filter(|_| keeps_its_rows) {
            return self
                .pending(self.schema_actor(), SchemaWork::Upgrade(plan))
                .into();
        }
        self.replacement(observation).into()
    }

    /// The PostgreSQL derived writer's [`ReplacementRequest`] recorded for
    /// the observed pair, or the [`RequestDefect`] that keeps anything from
    /// honoring it. A `RocksDB` writer stages its own replacements, so a
    /// request there changes nothing.
    fn recorded_request(
        &self,
        active: StoreHeader,
        observation: &StoreObservation,
    ) -> Result<Option<ReplacementRequest>, RequestDefect> {
        if self.support.engine() != StoreEngine::Postgres {
            return Ok(None);
        }
        observation.request.map_or(Ok(None), |request| {
            self.request_defect(request, active, observation)
                .map_or(Ok(Some(request)), Err)
        })
    }

    /// Why `request` does not fit the observed pair, or `None` when the
    /// owner may stage exactly its target.
    ///
    /// The target names this store. A trigger's request is recorded beside
    /// no stage and replaces the READY active generation at its own header,
    /// floor included. A staged-source request is recorded beside the stage
    /// it names. Beside a newer stage it targets the stage's schema at
    /// whatever floor the writer built for it declares, never below a READY
    /// active generation's floor, and beside a stage at the active schema
    /// the active header.
    fn request_defect(
        &self,
        request: ReplacementRequest,
        active: StoreHeader,
        observation: &StoreObservation,
    ) -> Option<RequestDefect> {
        let target = request.target();
        if target.identity() != self.support.identity() || target.network() != self.network {
            return Some(RequestDefect::ForeignTarget);
        }
        let replaced = match (
            request.reason(),
            observation.staged.map(|stage| stage.contents),
        ) {
            (ReplacementReason::RebuildTrigger(_), Some(_)) => {
                return Some(RequestDefect::TriggerBesideStage);
            }
            // A trigger retires only a READY active generation.
            (ReplacementReason::RebuildTrigger(_), None)
                if observation.active.rebuild != RebuildState::Absent =>
            {
                return Some(RequestDefect::TriggerBesideUnfinished);
            }
            // No release records a staged-source request without the stage
            // it names, so the owner never stages on an orphan.
            (ReplacementReason::StagedSource(_), None) => {
                return Some(RequestDefect::StagedSourceWithoutStage);
            }
            (ReplacementReason::StagedSource(_), Some(StoreContents::Header(stage)))
                if stage.schema() != active.schema() =>
            {
                return if target.schema() != stage.schema() {
                    Some(RequestDefect::SchemaDiffers)
                } else if observation
                    .published_floor()
                    .is_some_and(|floor| target.compat_floor() < floor)
                {
                    Some(RequestDefect::FloorBelowActive)
                } else {
                    None
                };
            }
            // A stage at the active schema replaces the active generation. A
            // damaged stage is refused before any request is honored.
            (ReplacementReason::RebuildTrigger(_) | ReplacementReason::StagedSource(_), _) => {
                active
            }
        };
        if target.schema() != replaced.schema() {
            Some(RequestDefect::SchemaDiffers)
        } else if target.compat_floor() != replaced.compat_floor() {
            Some(RequestDefect::FloorDiffers)
        } else {
            None
        }
    }

    /// Why the READY `active` generation stops opening for the writer and
    /// owner, or `None` while it keeps opening for every role. A request
    /// that acts on it but does not fit the pair is its [`RequestDefect`].
    ///
    /// An observed trigger retires it. So does a recorded
    /// [`ReplacementReason::RebuildTrigger`] request on PostgreSQL. A
    /// [`ReplacementReason::StagedSource`] request names only the stage, so
    /// it is left to the binaries built for that stage only when the stage
    /// has a valid header above the active schema, such as a newer binary's
    /// upgrade: the active generation keeps serving every binary it admits,
    /// whether or not the request fits, because none of them acts on it.
    /// Any other staged-source request is this binary's to settle. Beside a
    /// stage at the active schema, which exists only to replace the active
    /// generation, it retires it once its target fits. Beside no stage it
    /// is an orphan, refused here so that no owner stages on it.
    ///
    /// Whenever a stage exists beside a retired generation, the caller
    /// validates the stage before the request ([`Self::staged_decision`]):
    /// a stage with no valid header, a damaged journal or readiness record,
    /// a schema below the active one, or a floor that differs from the
    /// active floor at the active schema is refused as unusable, whatever
    /// retired the generation and whether or not the request fits, because
    /// retiring the stage also ends the request bound to it. In each case
    /// readers keep serving the active generation.
    fn retirement(
        &self,
        active: StoreHeader,
        observation: &StoreObservation,
    ) -> Option<Result<ReplacementReason, RequestDefect>> {
        if let Some(trigger) = observation.trigger {
            return Some(Ok(ReplacementReason::RebuildTrigger(trigger)));
        }
        if self.support.engine() != StoreEngine::Postgres {
            return None;
        }
        let request = observation.request?;
        if let (ReplacementReason::StagedSource(_), Some(StoreContents::Header(stage))) = (
            request.reason(),
            observation.staged.map(|staged| staged.contents),
        ) && stage.schema() > active.schema()
        {
            return None;
        }
        Some(
            self.request_defect(request, active, observation)
                .map_or_else(|| Ok(request.reason()), Err),
        )
    }

    /// The work a trigger, or on PostgreSQL a writer's request, requires of
    /// a READY active generation that admits this binary, which keeps
    /// serving readers meanwhile.
    ///
    /// A staged generation at or above the active schema is the
    /// replacement and decides as usual. Without one, a binary built for
    /// exactly the active schema replaces it at its own header: the
    /// `RocksDB` writer builds a fresh store beside it
    /// ([`SchemaWork::ReplaceDerived`]), and on PostgreSQL the derived
    /// writer requests a fresh generation that the owner then stages
    /// ([`Self::fresh_work`]). An older binary the floor admits never
    /// replaces newer data at its own, lower schema, so it is blocked until
    /// a writer built for the active schema acts.
    ///
    /// `reason` is what retires the active generation, which a PostgreSQL
    /// writer records when it has to request the fresh generation.
    fn triggered(
        &self,
        active: StoreHeader,
        observation: &StoreObservation,
        reason: ReplacementReason,
    ) -> AdmissionDecision {
        if let Some(staged) = observation.staged {
            return self.staged_decision(active, observation, staged, true);
        }
        let recorded = match self.recorded_request(active, observation) {
            Ok(recorded) => recorded,
            Err(defect) => return invalid_request(defect),
        };
        let (actor, work) = self.fresh_work(recorded, active, reason);
        if active.schema() == self.support.schema() {
            return self.pending(actor, work);
        }
        AdmissionDecision::Blocked {
            actor,
            work,
            unmet: vec![RefusalReason::RebuildUnfinished {
                rebuild_schema: active.schema(),
            }],
        }
    }

    /// The decision a staged generation drives, or why it is unusable.
    /// `replacing` says that a trigger or a request retires the READY active
    /// generation, so the stage may have its schema.
    fn staged_decision(
        &self,
        active: StoreHeader,
        observation: &StoreObservation,
        staged: GenerationObservation,
        replacing: bool,
    ) -> AdmissionDecision {
        match self.staged_generation(active, staged, replacing) {
            Ok(generation) => self.staged_work(active, observation, generation),
            Err(cause) => {
                AdmissionDecision::Refused(RefusalReason::StagedGenerationUnusable { cause })
            }
        }
    }

    /// The decision for a binary whose active derived generation does not
    /// serve its writer while a staged generation is rebuilt, or awaits
    /// promotion, beside it. The staged data is never admitted here; the
    /// decision only names who acts next.
    ///
    /// A stage that cannot admit this binary is stale when older, and
    /// replaced at this binary's header, or refuses when its floor is above
    /// the binary. Otherwise the work is the one the stage's standing
    /// requires. Source evidence that it can never become current, or on
    /// PostgreSQL a writer's request, replaces it with a fresh one
    /// ([`Self::fresh_work`]), whether it is finished or not. A finished
    /// `RocksDB` stage is validated, caught up, or promoted on its evidence
    /// ([`promotion_work`]), and an unfinished one is resumed, because its
    /// writer validates the source as it builds and again at the switch.
    /// Only a binary built for exactly the stage's schema performs that
    /// work; an older binary the stage's floor admits is blocked on it.
    ///
    /// A fresh generation at the active schema is a replacement of the
    /// active generation and keeps its header, floor included. Only a newer
    /// stage at this binary's schema is replaced at this binary's own
    /// header, as an ordinary upgrade is.
    fn staged_work(
        &self,
        active: StoreHeader,
        observation: &StoreObservation,
        staged: StagedGeneration,
    ) -> AdmissionDecision {
        let binary = self.support.schema();
        let (target, ready) = match staged {
            StagedGeneration::Unfinished(header) => (header, false),
            StagedGeneration::Ready(header) => (header, true),
        };
        if !target.admits(binary) {
            return if binary > target.schema() {
                // A staged generation older than this binary is stale and
                // never resumed, whatever its source: a fresh one at this
                // binary's header replaces it through the ordinary upgrade
                // path, so no role needs the writer's trigger or request.
                self.replacement(observation)
            } else {
                AdmissionDecision::Refused(RefusalReason::StoreNewerThanBinary {
                    minimum_schema: target.compat_floor(),
                })
            };
        }
        let recorded = match self.recorded_request(active, observation) {
            Ok(recorded) => recorded,
            Err(defect) => return invalid_request(defect),
        };
        let standing = observation
            .staged_standing(self.support.identity())
            .unwrap_or(SourceStanding::Unknown);
        let at_binary = target.schema() == binary;
        // The stage's own standing says why it is replaced; a request
        // another writer recorded already names its own reason and target.
        let fresh_reason = if standing.requires_fresh_generation() {
            Some(ReplacementReason::StagedSource(standing))
        } else {
            recorded.map(ReplacementRequest::reason)
        };
        let (actor, work) = match (fresh_reason, ready) {
            (Some(reason), _) => {
                // A newer stage at this binary's schema is replaced at this
                // binary's own header, its floor raised to a READY active
                // generation's floor above it. A stage at the active schema replaces
                // the active generation and keeps its header, which the stage
                // was validated to equal. Above this binary, only the stage's
                // own writer could build it, at its own fresh header, so the
                // blocked work reports the observed stage header instead,
                // its floor raised to a READY active generation's floor
                // above it: that writer never builds below the published
                // floor. The reported target is provisional, and that
                // writer's floor can be below the stage's; only the
                // published floor bounds it. A recorded request already
                // names the exact target and replaces both.
                let fresh = if at_binary && target.schema() != active.schema() {
                    self.support
                        .fresh_header_keeping(self.network, observation.published_floor())
                } else {
                    target.with_floor_at_least(observation.published_floor())
                };
                self.fresh_work(recorded, fresh, reason)
            }
            // A newer stage whose floor is below the READY active
            // generation's would, once promoted, admit binaries the
            // published generation refuses. It is never resumed or
            // promoted; a same-schema stage was already held to the active
            // floor exactly.
            (None, _)
                if observation
                    .published_floor()
                    .is_some_and(|floor| target.compat_floor() < floor) =>
            {
                return AdmissionDecision::Refused(RefusalReason::StagedGenerationUnusable {
                    cause: RebuildCause::StagedFloorBelowActive,
                });
            }
            (None, true) => (Actor::StoreWriter, promotion_work(target, standing)),
            (None, false) => (self.data_actor(), SchemaWork::RebuildDerived(target)),
        };
        if at_binary {
            self.pending(actor, work)
        } else {
            AdmissionDecision::Blocked {
                actor,
                work,
                unmet: vec![RefusalReason::RebuildUnfinished {
                    rebuild_schema: target.schema(),
                }],
            }
        }
    }

    /// An unfinished generation that admits this binary. Only a binary
    /// built for exactly its schema writes its layout.
    fn unfinished(&self, target: StoreHeader) -> AdmissionDecision {
        let work = SchemaWork::RebuildDerived(target);
        if target.schema() == self.support.schema() {
            self.pending(self.data_actor(), work)
        } else {
            AdmissionDecision::Blocked {
                actor: self.data_actor(),
                work,
                unmet: vec![RefusalReason::RebuildUnfinished {
                    rebuild_schema: target.schema(),
                }],
            }
        }
    }

    /// Replaces an obsolete or stale generation at this binary's header:
    /// the owner prepares a staged generation on PostgreSQL, and the
    /// `RocksDB` writer rebuilds beside the active store. The active
    /// generation stays untouched. The schema comparison alone justifies
    /// it, so no PostgreSQL writer request precedes it.
    ///
    /// The fresh header keeps a READY active generation's floor when it is
    /// above this binary's own, so the upgrade never admits a binary the
    /// published generation refuses. A stale stage it supersedes was never
    /// published, so its floor binds nothing.
    fn replacement(&self, observation: &StoreObservation) -> AdmissionDecision {
        let target = self
            .support
            .fresh_header_keeping(self.network, observation.published_floor());
        let (actor, work) = match self.support.engine() {
            StoreEngine::RocksDb => (Actor::StoreWriter, SchemaWork::RebuildDerived(target)),
            StoreEngine::Postgres => (self.schema_actor(), SchemaWork::PrepareRebuild(target)),
        };
        self.pending(actor, work)
    }

    /// The work that replaces a generation that already exists with a fresh
    /// one at `target`: the READY active one under a trigger, or a staged
    /// one that can never become current. The `RocksDB` writer discards any
    /// staged store and builds a fresh one beside the active store, and on
    /// PostgreSQL the owner stages a fresh generation once the writer,
    /// which alone observed why, requested it.
    ///
    /// `target` is the header the acting binary gives the fresh generation:
    /// the active header for a replacement at the active schema, and a
    /// binary built for a newer stage's schema's own fresh header, with its
    /// floor raised to a READY active generation's floor above it, so its
    /// floor can differ from the stage's. Work an older binary is blocked on
    /// passes the observed stage header instead, its floor raised to a
    /// READY active generation's floor above it, so it never proposes a
    /// target the published generation's floor rules out. That target is
    /// provisional: the stage's own writer can build a lower floor than the
    /// stage's, and only the published floor bounds it. A recorded request
    /// overrides `target`: its exact target is reported, blocked or not.
    ///
    /// The reason is a [`RebuildTrigger`] or [`SourceEvidence`], which the
    /// source-blind PostgreSQL owner learns of only from the writer's
    /// [`ReplacementRequest`] for the observed pair. Until that request is
    /// `recorded` the writer performs [`SchemaWork::RequestReplacement`]
    /// with `target` and `reason`, and the owner has no work; once it is,
    /// the owner performs [`SchemaWork::PrepareRebuild`] at exactly the
    /// recorded target, never at a header it computes from its own floor,
    /// and the writer waits. The caller validated the recorded request
    /// against the pair. The active generation stays untouched and keeps
    /// serving the readers it admits until the switch.
    ///
    /// `reason` is what the writer records: the trigger that retires the
    /// active generation when no stage exists, and otherwise the standing
    /// that rules the stage out. A newer stage that cannot become current
    /// is therefore requested as a staged-source replacement even while a
    /// trigger is observed, so its request never retires the active
    /// generation an older fleet still serves.
    fn fresh_work(
        &self,
        recorded: Option<ReplacementRequest>,
        target: StoreHeader,
        reason: ReplacementReason,
    ) -> (Actor, SchemaWork) {
        match (self.support.engine(), recorded) {
            (StoreEngine::RocksDb, _) => (Actor::StoreWriter, SchemaWork::ReplaceDerived(target)),
            (StoreEngine::Postgres, None) => (
                Actor::DerivedWriter,
                SchemaWork::RequestReplacement(ReplacementRequest::new(target, reason)),
            ),
            (StoreEngine::Postgres, Some(request)) => (
                self.schema_actor(),
                SchemaWork::PrepareRebuild(request.target()),
            ),
        }
    }

    fn without_journal(&self, header: StoreHeader) -> AdmissionDecision {
        let binary = self.support.schema();
        if header.admits(binary) {
            return AdmissionDecision::Open(AdmittedSchema {
                engine: self.support.engine(),
                store: header,
                binary_schema: binary,
            });
        }
        if binary < header.compat_floor() {
            return AdmissionDecision::Refused(RefusalReason::StoreNewerThanBinary {
                minimum_schema: header.compat_floor(),
            });
        }
        self.support.plan_from(header).map_or_else(
            || {
                AdmissionDecision::Refused(RefusalReason::MigrationRequired {
                    from: header.schema(),
                    to: binary,
                })
            },
            |plan| self.pending(self.schema_actor(), SchemaWork::Upgrade(plan)),
        )
    }

    fn with_journal(&self, header: StoreHeader, journal: MigrationJournal) -> AdmissionDecision {
        if !journal.is_adjacent() {
            return in_progress(JournalConflict::NotAdjacent, Some(journal));
        }
        let continues_header = journal.from() == header.schema();
        let keeps_floor = journal.permits_floor_of(header);
        if !(continues_header && keeps_floor) {
            return in_progress(JournalConflict::InconsistentWithHeader, Some(journal));
        }
        // Compare with this binary's own step from the same source even when
        // no plan exists, so a differing step is never mistaken for one this
        // binary does not know. A recorded step equal to a declared one passes
        // the same floor rule against the header, so the plan from the header
        // always exists.
        if let Some(known) = self.support.step_from(journal.from()) {
            return self
                .support
                .plan_from(header)
                .filter(|_| journal.records(known))
                .and_then(|plan| plan.resuming(journal))
                .map_or_else(
                    || in_progress(JournalConflict::StepMismatch, Some(journal)),
                    |remaining| self.pending(self.schema_actor(), SchemaWork::Upgrade(remaining)),
                );
        }
        let binary = self.support.schema();
        if journal.admits_after(binary) {
            AdmissionDecision::AwaitingRecordedStep {
                actor: self.schema_actor(),
                journal,
            }
        } else if binary < journal.compat_floor() {
            AdmissionDecision::Refused(RefusalReason::StoreNewerThanBinary {
                minimum_schema: journal.compat_floor(),
            })
        } else {
            in_progress(JournalConflict::UnknownStep, Some(journal))
        }
    }

    /// The shared check of an upgrade plan or a derived rebuild against
    /// this process's observed inputs and measured free space. The space
    /// checked is a conservative reservation, the sum of the measured upper
    /// bounds, so work whose total is unknown still blocks when its measured
    /// part alone exceeds the free space, and work that would in fact fit
    /// may block; an unmeasured part never blocks. A shortfall blocks only
    /// the actor: the work, its target, and the shortfall stay in the
    /// decision. Inputs that were never observed block nothing here, and
    /// the work stays pending for every role; the assessment withholds it
    /// from the actor with [`Disposition::CheckInputs`] instead.
    fn checked(
        &self,
        actor: Actor,
        work: SchemaWork,
        required_inputs: &[RequiredInput],
        reserved_bytes: u128,
    ) -> AdmissionDecision {
        let mut unmet = Vec::new();
        if let Some(available) = &self.available_inputs {
            let missing: Vec<RequiredInput> = required_inputs
                .iter()
                .filter(|input| !available.contains(input))
                .copied()
                .collect();
            if !missing.is_empty() {
                unmet.push(RefusalReason::UpgradeInputMissing { missing });
            }
        }
        if let Some(available_bytes) = self.free_bytes
            && reserved_bytes > u128::from(available_bytes)
        {
            unmet.push(RefusalReason::InsufficientSpace {
                required_bytes: u64::try_from(reserved_bytes).unwrap_or(u64::MAX),
                available_bytes,
            });
        }
        if unmet.is_empty() {
            AdmissionDecision::Pending { actor, work }
        } else {
            AdmissionDecision::Blocked { actor, work, unmet }
        }
    }
}

/// A staged generation that passed validation.
#[derive(Clone, Copy)]
enum StagedGeneration {
    /// Its data is still being built.
    Unfinished(StoreHeader),
    /// `RocksDB` only: READY, and its promotion is still owed.
    Ready(StoreHeader),
}

/// The work a READY `RocksDB` staged store at `target` needs, by its
/// source standing.
///
/// Its data is finished, so the writer built for exactly its schema never
/// rebuilds it, but its READY record and header alone never switch readers
/// to it: the switch needs current source evidence. With none, the writer
/// validates the source first ([`SchemaWork::CheckStagedSource`]); behind
/// the READY active generation, behind the source's tip when the active
/// fence left the source's branch, on a branch a recoverable reorg
/// abandoned, partway through a materialized-view transition, or with an
/// independently replayed consumer behind the READY active generation's
/// within retained events ([`SourceStanding::ConsumerHistoryBehind`]), it
/// catches up first ([`SchemaWork::CatchUpDerived`]); a materialized-view
/// stage without proof that it holds the READY active generation's
/// independently replayed consumer history is validated again and never
/// promoted ([`SourceStanding::ConsumerHistoryUnproven`]); a stage
/// that can never become current, such as a materialized-view stage whose
/// replay stopped, is replaced ([`SchemaWork::ReplaceDerived`]); and only
/// current evidence promotes it.
const fn promotion_work(target: StoreHeader, standing: SourceStanding) -> SchemaWork {
    match standing {
        SourceStanding::Current => SchemaWork::PromoteDerived(target),
        SourceStanding::BehindActive
        | SourceStanding::BehindSource
        | SourceStanding::FenceReorganized
        | SourceStanding::TransitionUnfinished
        | SourceStanding::ConsumerHistoryBehind => SchemaWork::CatchUpDerived(target),
        SourceStanding::Unknown | SourceStanding::ConsumerHistoryUnproven => {
            SchemaWork::CheckStagedSource(target)
        }
        SourceStanding::CursorExpired
        | SourceStanding::CursorExhausted
        | SourceStanding::FenceDiverged
        | SourceStanding::ReplayContractDiffers
        | SourceStanding::LineageDiffers
        | SourceStanding::CursorEventDiffers
        | SourceStanding::CursorUnrecorded
        | SourceStanding::ReplayStopped => SchemaWork::ReplaceDerived(target),
    }
}

/// A decision, and optionally the READY active generation that readers
/// keep serving beside it.
///
/// `serving` names that generation in either of these cases:
///
/// - A trigger or a fitting request retires it, and the replacement is
///   pending, blocked, or refused.
/// - A request that does not fit the pair is refused, an orphan
///   staged-source request included.
/// - A trigger or a request that is this binary's to settle retires it
///   beside an unusable stage, and that stage is refused before the
///   request.
struct Decided {
    decision: AdmissionDecision,
    serving: Option<AdmittedSchema>,
}

impl From<AdmissionDecision> for Decided {
    fn from(decision: AdmissionDecision) -> Self {
        Self {
            decision,
            serving: None,
        }
    }
}

const fn invalid_request(defect: RequestDefect) -> AdmissionDecision {
    AdmissionDecision::Refused(RefusalReason::ReplacementRequestInvalid {
        request_defect: defect,
    })
}

const fn rebuild(cause: RebuildCause) -> AdmissionDecision {
    AdmissionDecision::Refused(RefusalReason::RebuildRequired { cause })
}

const fn in_progress(
    cause: JournalConflict,
    journal: Option<MigrationJournal>,
) -> AdmissionDecision {
    AdmissionDecision::Refused(RefusalReason::MigrationInProgress { cause, journal })
}

/// A store the binary may use, bound to the engine whose assessment
/// admitted it.
///
/// Only an assessment creates one: an [`AdmissionDecision::Open`], or the
/// READY active derived generation that admits the binary and that readers
/// keep serving while an observed [`RebuildTrigger`], or a PostgreSQL
/// writer's [`ReplacementRequest`], has it replaced. Both admit exactly the
/// header the store records, so no trigger, request, staged generation, or
/// evidence widens what a binary is admitted to.
///
/// The caller then validates the inventory of [`Self::binary_schema`]
/// strictly before decoding rows. When [`Self::store`] records a newer
/// schema, the floor promises that the additions are safe to ignore; a
/// writer must preserve them and must leave the header unchanged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AdmittedSchema {
    engine: StoreEngine,
    store: StoreHeader,
    binary_schema: SchemaVersion,
}

impl AdmittedSchema {
    /// Returns the engine whose assessment admitted the store.
    #[must_use]
    pub const fn engine(self) -> StoreEngine {
        self.engine
    }

    /// Returns the store's header, which an admitted writer preserves.
    #[must_use]
    pub const fn store(self) -> StoreHeader {
        self.store
    }

    /// Returns the schema whose inventory the binary validates.
    #[must_use]
    pub const fn binary_schema(self) -> SchemaVersion {
        self.binary_schema
    }

    /// Whether the store's schema is newer than the binary's.
    #[must_use]
    pub fn has_newer_additions(self) -> bool {
        self.store.schema() > self.binary_schema
    }
}

/// Who performs pending work. The engine and the kind of work decide it.
///
/// PostgreSQL schema changes belong to the schema owner, whose role has no
/// access to the canonical schema; a derived store's data rebuild belongs to
/// its writer, whose role reads its sources. No reader or serving runtime
/// performs either.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Actor {
    /// The `RocksDB` store's writer (ingest, projector, or materializer) on its
    /// normal start, or `zinder migrate apply` holding the writer's
    /// exclusive ownership.
    StoreWriter,
    /// The PostgreSQL wallet projector or materializer, building a derived
    /// store's data under its own role in a generation the schema owner
    /// provisioned. It holds no schema privileges and runs no DDL; it
    /// switches readers to the generation with DML on the owner's
    /// active-generation pointer, and records a [`ReplacementRequest`] there
    /// when only the owner can stage the fresh generation it needs. The
    /// schema owner never performs this work.
    DerivedWriter,
    /// The configured PostgreSQL owner job.
    OwnerJob,
    /// The PostgreSQL schema owner running [`POSTGRES_OWNER_COMMAND`].
    OwnerCommand,
}

impl Actor {
    /// Returns the command an operator runs to perform this actor's
    /// work, only when one is required. The status document names it only
    /// while the schema owner's disposition is [`Disposition::Perform`].
    #[must_use]
    pub const fn command(self) -> Option<&'static str> {
        match self {
            Self::OwnerCommand => Some(POSTGRES_OWNER_COMMAND),
            Self::StoreWriter | Self::DerivedWriter | Self::OwnerJob => None,
        }
    }

    const fn performed_by(self, role: AdmissionRole) -> bool {
        match self {
            Self::StoreWriter => matches!(role, AdmissionRole::Writer | AdmissionRole::SchemaOwner),
            Self::DerivedWriter => matches!(role, AdmissionRole::Writer),
            Self::OwnerJob | Self::OwnerCommand => matches!(role, AdmissionRole::SchemaOwner),
        }
    }
}

/// Work this binary can perform as the actor.
///
/// Each kind of work that changes a derived store's generations is fenced
/// transactionally, so an actor acting on an assessment that a concurrent
/// actor has since superseded changes nothing. The engine implements these
/// guards; the decision only names the work.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum SchemaWork {
    /// Provision a fresh store at this header. On `RocksDB` the writer
    /// records the header with the store's first control record in one
    /// batch. On PostgreSQL the schema owner provisions the schema, writes
    /// its immutable header row, and grants the runtime roles their table
    /// privileges; it writes no control record. A canonical store then
    /// opens for its writer, which creates its construction and control
    /// records and marks it READY. A derived store is provisioned as the
    /// first generation, already named by its active-generation pointer and
    /// unfinished, so its writer populates it through
    /// [`Self::RebuildDerived`] while readers wait.
    Initialize(StoreHeader),
    /// Run the plan, journaling each step. [`UpgradePlan::resumes`] names a
    /// recorded first step.
    Upgrade(UpgradePlan),
    /// PostgreSQL derived writer only: record this request on the
    /// owner-provisioned active-generation pointer, asking the schema owner
    /// to stage a fresh generation at exactly its
    /// [`ReplacementRequest::target`].
    ///
    /// The writer performs it when its own observation, a
    /// [`RebuildTrigger`] or a staged generation's [`SourceEvidence`],
    /// requires a fresh generation that only the source-blind owner can
    /// stage. It is DML only: one atomic `UPDATE` records why, and commits
    /// only while all of these still hold:
    ///
    /// - the writer's fence is the current one, so a writer another writer
    ///   superseded records nothing;
    /// - the pointer names the active and staged generations this
    ///   assessment observed, so the request is bound to that pair;
    /// - the pointer records no request, as this assessment observed, so no
    ///   writer overwrites a request or records a second one.
    ///
    /// Generation names are never reused, so a pair that matches was not
    /// staged again in between. If any guard fails, the `UPDATE` changes
    /// nothing and the writer assesses again. It changes no generation,
    /// header, or readiness record, admits nothing, and promotes nothing. The owner then performs [`Self::PrepareRebuild`]
    /// on it, which clears it, and the writer waits.
    ///
    /// The writer records exactly this request, target included: a
    /// [`ReplacementReason::StagedSource`] request when a staged generation
    /// can never become current, even while a trigger is observed, and a
    /// [`ReplacementReason::RebuildTrigger`] request when a trigger retires
    /// the READY active generation and no stage exists. The owner's
    /// assessment of the recorded request then stages exactly its target,
    /// even when the owner's own binary declares another floor.
    RequestReplacement(ReplacementRequest),
    /// PostgreSQL schema owner only: in one transaction, provision a new
    /// generation schema beside the derived store's active one, write its
    /// immutable header row with this header and no READY control record,
    /// grant the writer DML on its data and control tables and the readers
    /// `SELECT` on them, and name it as the staged generation in the
    /// owner-provisioned active-generation pointer.
    ///
    /// The pointer update is conditional on the pointer still naming the
    /// active and staged generations this assessment observed, on it
    /// recording exactly the [`ReplacementRequest`] this assessment
    /// observed, or none when it observed none, and on the active
    /// generation's readiness still being the one this assessment observed.
    /// So two owners never both stage, no owner stages on a request it did
    /// not read, and no owner stages a header it chose beside an unfinished
    /// active generation once that generation is READY. That last guard
    /// matters because the target depends on readiness: beside an
    /// unfinished first generation the fresh header takes this binary's own
    /// floor, and once the first population marks it READY the fresh header
    /// keeps its published floor ([`Self::RebuildDerived`]). The staging
    /// and the first population's READY mark are serialized: each commits
    /// only under a guard the other also takes, such as a lock on the
    /// pointer row, so exactly one of them commits on a given pair. When a
    /// guard fails, it changes nothing and the owner assesses again. Naming a new staged generation also
    /// invalidates every writer fence taken on the one it replaces, so a
    /// writer still building a stale staged generation, or populating an
    /// unfinished first generation, can never promote it afterwards. The
    /// active generation is never touched and keeps serving the readers it
    /// admits. The same pointer update clears the observed
    /// [`ReplacementRequest`], the only one its guard allows. The writer then rebuilds the
    /// data.
    ///
    /// On a recorded request the header is exactly the request's validated
    /// target. Otherwise it is this binary's own fresh header, for an
    /// obsolete or stale generation the schema comparison alone replaces,
    /// with its floor raised to a READY active generation's floor above
    /// it, so the upgrade never admits a binary the published generation
    /// refuses.
    PrepareRebuild(StoreHeader),
    /// Build a derived store's data from its sources and admit it at this
    /// header: the first population of an unfinished first generation, a
    /// resumed rebuild of the staged generation, or, on `RocksDB`, a
    /// replacement built beside the active store. Only a binary built for
    /// exactly this header's schema performs it, and only after its
    /// [`RebuildRequirements`] pass.
    ///
    /// On PostgreSQL promotion is one transaction with three guards: the
    /// active-generation pointer must still name, as its staged generation,
    /// exactly the generation this writer built, with the identity,
    /// network, schema, and floor of this header; the pointer must record
    /// no [`ReplacementRequest`], which the switch would orphan; and the
    /// writer's fence must still be the current one. The transaction marks
    /// the generation READY and updates the pointer to make it active
    /// together; if any guard fails it rolls both back, so a superseded
    /// writer neither marks its generation READY nor switches readers to
    /// it. The first population of a first
    /// generation is fenced the same way: it marks the generation READY only
    /// while the pointer still names it as active with no staged generation
    /// beside it, records no [`ReplacementRequest`], and the writer's fence
    /// holds, serialized with the owner's
    /// [`Self::PrepareRebuild`] under a guard both take. If the owner staged
    /// first, the superseded population never marks READY; if the
    /// population marked READY first, the owner's staging fails its
    /// readiness guard, and its next assessment keeps the published floor.
    ///
    /// On PostgreSQL the writer holds no schema privileges and runs no DDL;
    /// that pointer `UPDATE`, and one on the active generation's writer
    /// fence row, are the only DML it is granted outside the generation's
    /// tables. On `RocksDB` the writer first marks the verified
    /// store READY durably and then swaps it in through the same guarded
    /// compare-and-switch on its separate active-set pointer; a crash between
    /// the two leaves [`Self::PromoteDerived`] to finish. The previous
    /// generation stays intact for the schema owner to retire.
    /// Until promotion the generation serves nothing; a failure leaves the
    /// active generation intact.
    ///
    /// Building and switching are separate. Whatever the rebuild validated
    /// while it built, the switch revalidates under the writer's
    /// exclusivity, in the switching transaction on PostgreSQL:
    ///
    /// - that the generation's cursor resumes the serving canonical
    ///   history, carrying its lineage with the event it numbers having
    ///   committed the cursor's tip there (ADR-0013 decision 8), and for
    ///   materialized views every independent consumer's cursor too;
    /// - the canonical source's fence and replay contract;
    /// - that the source still retains the event after the generation's
    ///   cursor;
    /// - the generation's position: not behind a READY active generation
    ///   verified in the same history, at or ahead of its fence on the
    ///   current branch when that history differs, or, when the active
    ///   fence left the source's branch, at the event that committed the
    ///   source's tip;
    /// - for a materialized-view generation, that its replay-stop marker
    ///   is absent, read in the same snapshot or transaction as the
    ///   generation it switches to; a marker it cannot read stops the
    ///   switch;
    /// - for a materialized-view generation replacing a READY active one,
    ///   that it still covers or holds the rows and cursor the active
    ///   generation's independently replayed consumers retain
    ///   ([`super::ConsumerHistory`]), read in the same snapshot or
    ///   transaction as both generations; a proof it cannot read, or one
    ///   the active generation has outdated, stops the switch;
    /// - the pointer and fence guards above.
    ///
    /// The same [`SourceEvidence`] rules decide each check, so any check
    /// whose standing is not current switches nothing.
    ///
    /// On PostgreSQL another writer can still commit to the READY active
    /// generation, so the switching transaction takes that generation's
    /// writer fence before it reads its position or rows, and holds it
    /// through its commit. It advances that fence's token in the same
    /// transaction, so a writer that was waiting for it finds its term
    /// ended and never changes the previous generation. It compares retained consumer history under that
    /// fence, before it takes the source fence below, so the source fence
    /// covers only checks of bounded size. Under the source fence it then
    /// verifies every cursor of both generations again, each independent
    /// consumer's included, because a restored canonical store can
    /// invalidate one after the comparison. A changed verdict switches
    /// nothing.
    ///
    /// The derived writer's own guards do not protect the source checks:
    /// the canonical writer can commit between those checks and the
    /// switch's commit. An ordinary append moves the source's tip, which
    /// leaves a stage placed at the previous tip behind it
    /// ([`SourceStanding::BehindSource`]); a reorganization moves the
    /// branch; pruning raises the oldest retained event; and the replay
    /// contract or the history itself can change. The switch therefore
    /// holds a canonical source fence from its source checks through its
    /// commit. It is a guard that every canonical commit, an ordinary
    /// append included, must also take, so none of them commits in between.
    /// An equivalent is a validation that commits atomically with the
    /// switch and fails when any canonical commit landed after the source
    /// checks.
    ///
    /// On PostgreSQL the switching transaction takes the fence. Taking a
    /// lock does not refresh a snapshot taken before it, so the transaction
    /// runs at `READ COMMITTED` and reads everything a fence protects in
    /// statements that start after it holds that fence. At a higher
    /// isolation level a commit that landed while it waited stays invisible
    /// and the checks pass on stale rows.
    ///
    /// On `RocksDB`, whose canonical store another process writes, the
    /// canonical writer grants the fence. A writer that cannot hold the fence, or finds that it
    /// moved, switches nothing and assesses again, and the active
    /// generation keeps serving. A canonical change after the commit
    /// reaches the promoted generation as it reaches any active one: its
    /// writer follows an ordinary reorg, and a [`RebuildTrigger`] retires
    /// it otherwise.
    RebuildDerived(StoreHeader),
    /// `RocksDB` only: discard any staged store and build a fresh generation
    /// at this header beside the active store. It replaces the READY active
    /// generation, which an observed [`RebuildTrigger`] retires, or a staged
    /// one whose source evidence shows it can never become current. The
    /// active store beside a failed newer stage may itself be unfinished,
    /// such as a first generation the stage superseded.
    ///
    /// The header is the one the fresh generation gets, and no generation
    /// need exist at exactly that header. A replacement at the active
    /// schema keeps the active header, floor included. A newer stage at
    /// the performing binary's schema is replaced at that binary's own
    /// fresh header, its floor raised to a READY active generation's floor
    /// above it, so its floor can differ from the stage's. An older
    /// binary blocked on the replacement of a newer stage reports the
    /// observed stage header, its floor raised to a READY active
    /// generation's floor above it. That header is provisional: the fresh
    /// header the stage's own writer builds can have a lower floor, bounded
    /// only by the published floor.
    ///
    /// Only a binary built for exactly this header's schema performs it,
    /// after its [`RebuildRequirements`] pass; an older binary that this
    /// header's floor admits is blocked on it. It never touches the active
    /// store. Only a READY active generation keeps serving the readers it
    /// admits meanwhile; readers beside an unfinished one wait. It switches
    /// exactly as [`Self::RebuildDerived`] does.
    ReplaceDerived(StoreHeader),
    /// `RocksDB` only: validate a READY staged store at this header against
    /// its canonical source and the READY active generation, and record the
    /// [`super::SourceEvidence`] the next assessment reads. It changes no
    /// generation or pointer. A READY record and a header alone never
    /// promote a staged store, so this is what an interrupted promotion
    /// gets until its evidence is known.
    CheckStagedSource(StoreHeader),
    /// `RocksDB` only: extend a READY staged store at this header from its
    /// canonical source until it is no longer behind the READY active
    /// generation, or, when the active fence left the source's branch,
    /// until it applied the event that committed the source's tip, then
    /// assess again. A stage whose own fence a recoverable reorg left
    /// behind ([`SourceStanding::FenceReorganized`]) is first unwound to the
    /// fork point with its undo data and then follows the current branch.
    /// A materialized-view stage partway through a multi-batch transition
    /// ([`SourceStanding::TransitionUnfinished`]) finishes it first. A
    /// materialized-view stage whose independently replayed consumer is
    /// behind the READY active generation's within retained events
    /// ([`SourceStanding::ConsumerHistoryBehind`]) replays that consumer
    /// until it holds the active generation's history. It reads the rebuild's sources but reserves no rebuild space, and it
    /// never switches the pointer.
    CatchUpDerived(StoreHeader),
    /// `RocksDB` only: finish the promotion of a staged store that is already
    /// READY at this header, which a crash interrupted after the writer
    /// durably marked it READY and before it switched the active-set
    /// pointer. It is decided only on current source evidence: the staged
    /// store's cursor resumes the serving canonical history, it binds the
    /// source's fence and replay contract, the source still retains its
    /// next event, and it is not behind the READY active generation, or is
    /// at the source's tip when the active fence left the source's branch.
    /// A materialized-view stage whose replay-stop marker is present is
    /// never promoted: its standing is [`SourceStanding::ReplayStopped`],
    /// and a fresh store replaces it. Nor is one beside a READY active
    /// generation without a proven [`super::ConsumerHistory`].
    ///
    /// The decision is not the switch. The writer built for exactly this
    /// header's schema takes the store's exclusive writer ownership, then
    /// revalidates the staged store's header, READY record, identity,
    /// network, schema, and floor, and every check listed under
    /// [`Self::RebuildDerived`]: the cursor's lineage and the event that
    /// committed its tip, its position, and for materialized views the
    /// absence of a replay-stop marker and the consumer-history proof. It
    /// holds the canonical source fence
    /// described there from those checks through the switch, and switches
    /// the pointer only while it still names the same active and staged
    /// generations this assessment observed and the writer's fence is still
    /// the current one; otherwise it changes nothing and assesses again. It
    /// never rebuilds the finished data and reserves no space, but it reads
    /// the canonical store to revalidate. Readers keep serving the
    /// active generation it admits until the switch, and wait otherwise. A
    /// PostgreSQL staged generation is never READY, so this work never
    /// appears there.
    PromoteDerived(StoreHeader),
}

impl SchemaWork {
    /// Returns the code other roles report while the work is pending.
    #[must_use]
    pub fn code(&self) -> ReasonCode {
        match self {
            Self::Initialize(_) => ReasonCode::StoreUninitialized,
            Self::Upgrade(plan) if plan.resumes().is_some() => ReasonCode::MigrationInProgress,
            Self::Upgrade(_) => ReasonCode::MigrationRequired,
            Self::PrepareRebuild(_)
            | Self::RequestReplacement(_)
            | Self::RebuildDerived(_)
            | Self::ReplaceDerived(_)
            | Self::CheckStagedSource(_)
            | Self::CatchUpDerived(_)
            | Self::PromoteDerived(_) => ReasonCode::RebuildRequired,
        }
    }
}

/// The single decision for a store and a binary, independent of the caller.
/// It drives both the report and every role's [`Disposition`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdmissionDecision {
    /// The binary may use the store.
    Open(AdmittedSchema),
    /// Work is pending. The actor performs it once this process has
    /// observed every input it reads, and otherwise checks them first
    /// ([`Disposition::CheckInputs`]). Other roles stay unready and assess
    /// again, except a PostgreSQL schema owner beside a derived writer's
    /// rebuild, which has no work and no admission
    /// ([`Disposition::NoOwnerWork`]).
    Pending {
        /// Who performs the work.
        actor: Actor,
        /// The work.
        work: SchemaWork,
    },
    /// Work is pending, but this process lacks the space or inputs for an
    /// upgrade or a derived rebuild, or the binary schema needed to finish a
    /// rebuild or an interrupted `RocksDB` promotion.
    /// If this process is the actor, it refuses with the first unmet
    /// requirement; other roles wait, because what they lack does not
    /// matter. A PostgreSQL schema owner beside a derived writer's blocked
    /// rebuild has no work in it and gets [`Disposition::NoOwnerWork`],
    /// which admits it to nothing.
    Blocked {
        /// Who performs the work.
        actor: Actor,
        /// The work, with its full plan.
        work: SchemaWork,
        /// Each unmet requirement: [`RefusalReason::UpgradeInputMissing`]
        /// and then [`RefusalReason::InsufficientSpace`] for an upgrade or a
        /// derived rebuild this binary can build, or
        /// [`RefusalReason::RebuildUnfinished`] for one it cannot.
        unmet: Vec<RefusalReason>,
    },
    /// A recorded step this binary cannot run is unfinished, and the store
    /// admits this binary once it finishes. Non-actors wait; the actor
    /// refuses, because only a release that knows the step can finish it.
    /// A reader already serving the step's unchanged source keeps serving
    /// through [`SchemaAssessment::serving_reader_disposition`] when the
    /// journal records the step as [`StepCompatibility::Online`].
    AwaitingRecordedStep {
        /// The role that must finish the step, with another release.
        actor: Actor,
        /// The recorded step.
        journal: MigrationJournal,
    },
    /// The binary must not use the store, and assessing again cannot change
    /// that until an operator acts.
    Refused(RefusalReason),
}

impl AdmissionDecision {
    /// The reason an acting role refuses, which the report also shows.
    pub(super) fn actor_refusal(&self) -> Option<RefusalReason> {
        match self {
            Self::Open(_) | Self::Pending { .. } => None,
            Self::Blocked { unmet, .. } => unmet.first().cloned(),
            Self::AwaitingRecordedStep { journal, .. } => {
                Some(RefusalReason::MigrationInProgress {
                    cause: JournalConflict::UnknownStep,
                    journal: Some(*journal),
                })
            }
            Self::Refused(reason) => Some(reason.clone()),
        }
    }
}

/// A stable reason code, the same in logs, readiness, and status output.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[non_exhaustive]
pub enum ReasonCode {
    /// A fresh store is waiting for its actor to initialize it.
    StoreUninitialized,
    /// The store is older than the binary.
    MigrationRequired,
    /// A recorded step is unfinished, or its journal is unusable.
    MigrationInProgress,
    /// The store, or its data, must be built again.
    RebuildRequired,
    /// The store records another lineage.
    StoreIdentityMismatch,
    /// The store records another network.
    ChainEpochNetworkMismatch,
    /// The store's floor excludes the binary.
    StoreNewerThanBinary,
    /// The plan's or rebuild's space reservation exceeds the actor's free
    /// space.
    InsufficientSpace,
    /// The plan or rebuild reads an input the actor lacks.
    UpgradeInputMissing,
}

impl ReasonCode {
    /// Returns the stable code.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StoreUninitialized => "STORE_UNINITIALIZED",
            Self::MigrationRequired => "MIGRATION_REQUIRED",
            Self::MigrationInProgress => "MIGRATION_IN_PROGRESS",
            Self::RebuildRequired => "REBUILD_REQUIRED",
            Self::StoreIdentityMismatch => "STORE_IDENTITY_MISMATCH",
            Self::ChainEpochNetworkMismatch => "CHAIN_EPOCH_NETWORK_MISMATCH",
            Self::StoreNewerThanBinary => "STORE_NEWER_THAN_BINARY",
            Self::InsufficientSpace => "INSUFFICIENT_SPACE",
            Self::UpgradeInputMissing => "UPGRADE_INPUT_MISSING",
        }
    }
}

impl std::fmt::Display for ReasonCode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// What an operator does to resolve a refusal.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Remedy {
    /// Build the store again on an empty path; the old store stays untouched.
    RebuildOnFreshPath,
    /// Point the configuration at the store this process expects.
    CheckStorePath,
    /// Run a binary whose schema is at least the reported minimum, or
    /// restore a compatible generation.
    UseCompatibleBinary,
    /// Run a release that carries the adjacent steps from the store's
    /// schema.
    ObtainMigrationPath,
    /// Finish or abort the recorded step with the release that started it.
    ResolveRecordedStep,
    /// The journal is unreadable, contradicts the header, or records a step
    /// no release declares: abort the step
    /// with the release that started it, or restore the previous generation
    /// or a backup.
    RecoverJournal,
    /// Run the derived store's writer, or the PostgreSQL owner, from a
    /// release built for the reported schema. It finishes the unfinished
    /// rebuild, or, for a READY `RocksDB` staged store, validates, catches
    /// up, or promotes it, or replaces a READY active generation a trigger
    /// retired or a staged one that can never become current.
    /// A generation older than the binary is never finished this way: the
    /// binary replaces it.
    RunRebuildSchema,
    /// The staged generation is damaged: retire it, which on PostgreSQL the
    /// schema owner does by dropping its schema and clearing the pointer's
    /// staged name, and on `RocksDB` means removing the staged store beside
    /// the active one. The active generation is untouched, and the next
    /// assessment prepares or rebuilds a fresh staged generation.
    RetireStagedGeneration,
    /// The PostgreSQL active-generation pointer records a replacement
    /// request that does not fit the generations it is bound to: the schema
    /// owner clears it from the pointer, which changes no generation. The
    /// writer records a fresh request on its next assessment if it still
    /// observes why a fresh generation is needed.
    ClearReplacementRequest,
    /// Free the reported space for the actor, then restart it.
    FreeSpace,
    /// Configure the reported inputs for the actor, then restart it.
    ProvideInputs,
}

/// Why a store with an absent or unusable header must be rebuilt.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
#[non_exhaustive]
pub enum RebuildCause {
    /// A non-empty location without any 1.x metadata.
    Unrecognized,
    /// A header record that cannot be read.
    InvalidHeader {
        /// Why it cannot be read.
        defect: HeaderDefect,
    },
    /// A migration journal, readable or not, where none can exist: beside
    /// no header, or in a derived generation that is unfinished or has a
    /// staged generation beside it.
    UnexpectedJournal,
    /// An unfinished rebuild, staged generation, rebuild trigger, or
    /// replacement request where none can exist: beside no header, or in a
    /// canonical store, which is migrated rather than rebuilt.
    UnexpectedRebuild,
    /// A persisted readiness record that cannot be decoded, on any store and
    /// at any schema. Never resumed as an unfinished rebuild.
    UnreadableReadiness,
    /// A staged generation that records no header, although its owner
    /// writes the header in the transaction that names it.
    MissingHeader,
    /// A PostgreSQL staged generation already marked READY, although
    /// promotion there marks it READY and makes it active in one
    /// transaction. A READY `RocksDB` staged store is an interrupted
    /// promotion instead; see [`SchemaWork::PromoteDerived`].
    ReadyStagedGeneration,
    /// A staged generation whose schema is below the active one's, or equal
    /// to it beside an active generation that is not READY, or beside a
    /// READY one that neither an observed [`RebuildTrigger`] nor, on
    /// PostgreSQL, a writer's [`ReplacementRequest`] retires, for a binary
    /// that is not newer than it. A binary newer than a same-schema stage
    /// beside a READY active generation replaces it as stale instead.
    /// No rebuild stages a generation that would not replace the active one.
    StagedNotNewer,
    /// A staged generation at the active schema, the replacement of the
    /// READY active generation, whose floor differs from the active one's.
    /// A replacement keeps the active header, so promoting this stage would
    /// change which binaries the store admits. A binary newer than both
    /// replaces it as stale instead.
    ReplacementFloorDiffers,
    /// A staged generation newer than the READY active one, whose floor is
    /// below the active floor. Promoting it would admit binaries the
    /// published generation refuses, so it is never resumed or promoted.
    /// A binary newer than the stage replaces it as stale instead, and a
    /// stage that can never become current is replaced; either fresh
    /// generation keeps the active floor.
    StagedFloorBelowActive,
}

/// Why a recorded journal prevents work or admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum JournalConflict {
    /// The journal cannot be read.
    Unreadable,
    /// The journal's source is not the header's schema, its floor is below
    /// the header's, or it records an online step that changes the header's
    /// floor.
    InconsistentWithHeader,
    /// This binary's step from the same source differs in target, floor,
    /// checksum, or compatibility class.
    StepMismatch,
    /// This binary has no step from the journal's source.
    UnknownStep,
    /// The journal records a step that skips a schema. No release declares
    /// such a step, so none can finish it.
    NotAdjacent,
}

/// Why a binary must not use a store, or why the actor in this process
/// cannot perform its work. Each reason is permanent for the running
/// process and names its [`Remedy`].
#[derive(Clone, Debug, Eq, Error, PartialEq, Serialize)]
#[serde(untagged)]
#[non_exhaustive]
pub enum RefusalReason {
    /// The store cannot be admitted and must be built again.
    #[error("REBUILD_REQUIRED: {cause:?}")]
    RebuildRequired {
        /// The cause.
        cause: RebuildCause,
    },
    /// The store records another lineage.
    #[error("STORE_IDENTITY_MISMATCH: the store is a {} store", found.as_str())]
    StoreIdentityMismatch {
        /// The recorded lineage.
        found: StoreIdentity,
    },
    /// The store records another network.
    #[error(
        "CHAIN_EPOCH_NETWORK_MISMATCH: the store belongs to {}",
        zinder_core::wire::encode_zinder_native_chain_name(*found)
    )]
    ChainEpochNetworkMismatch {
        /// The recorded network.
        #[serde(serialize_with = "serialize_network")]
        found: Network,
    },
    /// The store, or the step recorded in it, requires a newer binary.
    #[error("STORE_NEWER_THAN_BINARY: the store requires schema {minimum_schema} or newer")]
    StoreNewerThanBinary {
        /// The smallest binary schema the store admits.
        minimum_schema: SchemaVersion,
    },
    /// The store is older than the binary and this binary has no admissible
    /// upgrade path from it: no declared steps lead from the store's schema,
    /// or the first of them would lower the store's floor or change it
    /// while online.
    #[error(
        "MIGRATION_REQUIRED: no admissible upgrade path from schema {from} to {to}: a step is missing, or the first step would lower the store's floor or change it while online"
    )]
    MigrationRequired {
        /// The store's schema.
        from: SchemaVersion,
        /// The binary's schema.
        to: SchemaVersion,
    },
    /// A recorded step prevents work or admission.
    #[error("MIGRATION_IN_PROGRESS: {cause:?}")]
    MigrationInProgress {
        /// Why the journal cannot be resumed here.
        cause: JournalConflict,
        /// The recorded step, when the journal is readable.
        journal: Option<MigrationJournal>,
    },
    /// The staged generation this binary's admission depends on is damaged
    /// or contradicts the active one. Readers the READY active generation
    /// admits keep serving; every role that depends on the staged
    /// generation refuses until it is retired.
    #[error("REBUILD_REQUIRED: the staged generation is unusable: {cause:?}")]
    StagedGenerationUnusable {
        /// What is wrong with the staged generation.
        cause: RebuildCause,
    },
    /// Work on a derived generation whose schema is newer than the
    /// binary's, which that generation's floor admits: an unfinished
    /// rebuild; a `RocksDB` staged store whose source must be validated or
    /// caught up, or whose interrupted promotion is owed; or the
    /// replacement of a READY active generation a trigger retires, or of a
    /// staged one that can never become current. Only the writer, or on
    /// PostgreSQL the owner, built for that schema performs it; an older
    /// binary never writes the newer layout or replaces newer data at its
    /// own schema.
    #[error(
        "REBUILD_REQUIRED: only a schema {rebuild_schema} writer or owner can finish the rebuild, promotion, or replacement"
    )]
    RebuildUnfinished {
        /// The unfinished store's schema.
        rebuild_schema: SchemaVersion,
    },
    /// The replacement request recorded on the PostgreSQL
    /// active-generation pointer does not fit the pair it is bound to, so
    /// nothing honors it. The writer and the owner that would act on it
    /// refuse; readers of a READY active generation that admits them keep
    /// serving it, and a binary newer than both generations replaces them
    /// through the ordinary path, which clears the request.
    #[error("REBUILD_REQUIRED: the recorded replacement request does not fit: {request_defect:?}")]
    ReplacementRequestInvalid {
        /// What is wrong with the request.
        request_defect: RequestDefect,
    },
    /// The conservative space reservation of the plan or rebuild exceeds
    /// the actor's free space.
    #[error("INSUFFICIENT_SPACE: {required_bytes} bytes required, {available_bytes} available")]
    InsufficientSpace {
        /// The reservation: the sum of the measured upper bounds. The work
        /// may consume less, and unmeasured parts are not reserved; a sum
        /// above `u64::MAX` reports `u64::MAX`.
        required_bytes: u64,
        /// The measured free space.
        available_bytes: u64,
    },
    /// The plan or rebuild reads inputs the actor does not have.
    #[error("UPGRADE_INPUT_MISSING: {missing:?}")]
    UpgradeInputMissing {
        /// The missing inputs.
        missing: Vec<RequiredInput>,
    },
}

impl RefusalReason {
    /// Returns the stable reason code.
    #[must_use]
    pub const fn code(&self) -> ReasonCode {
        match self {
            Self::RebuildRequired { .. }
            | Self::StagedGenerationUnusable { .. }
            | Self::ReplacementRequestInvalid { .. }
            | Self::RebuildUnfinished { .. } => ReasonCode::RebuildRequired,
            Self::StoreIdentityMismatch { .. } => ReasonCode::StoreIdentityMismatch,
            Self::ChainEpochNetworkMismatch { .. } => ReasonCode::ChainEpochNetworkMismatch,
            Self::StoreNewerThanBinary { .. } => ReasonCode::StoreNewerThanBinary,
            Self::MigrationRequired { .. } => ReasonCode::MigrationRequired,
            Self::MigrationInProgress { .. } => ReasonCode::MigrationInProgress,
            Self::InsufficientSpace { .. } => ReasonCode::InsufficientSpace,
            Self::UpgradeInputMissing { .. } => ReasonCode::UpgradeInputMissing,
        }
    }

    /// Returns what the operator does.
    #[must_use]
    pub const fn remedy(&self) -> Remedy {
        match self {
            Self::RebuildRequired { .. } => Remedy::RebuildOnFreshPath,
            Self::StoreIdentityMismatch { .. } | Self::ChainEpochNetworkMismatch { .. } => {
                Remedy::CheckStorePath
            }
            Self::StoreNewerThanBinary { .. } => Remedy::UseCompatibleBinary,
            Self::MigrationRequired { .. } => Remedy::ObtainMigrationPath,
            Self::MigrationInProgress { cause, .. } => match cause {
                JournalConflict::Unreadable
                | JournalConflict::InconsistentWithHeader
                | JournalConflict::NotAdjacent => Remedy::RecoverJournal,
                JournalConflict::StepMismatch | JournalConflict::UnknownStep => {
                    Remedy::ResolveRecordedStep
                }
            },
            Self::StagedGenerationUnusable { .. } => Remedy::RetireStagedGeneration,
            Self::ReplacementRequestInvalid { .. } => Remedy::ClearReplacementRequest,
            Self::RebuildUnfinished { .. } => Remedy::RunRebuildSchema,
            Self::InsufficientSpace { .. } => Remedy::FreeSpace,
            Self::UpgradeInputMissing { .. } => Remedy::ProvideInputs,
        }
    }
}

/// The part a process plays when it assesses a store. Distinct from
/// [`crate::StoreRole`], which labels `RocksDB` resource gauges.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionRole {
    /// The single store writer: ingest, the projector, or the materializer.
    Writer,
    /// A reader: a secondary or a serving runtime.
    Reader,
    /// The PostgreSQL owner job or `zinder migrate apply`, holding schema
    /// authority. On `RocksDB` it holds the writer's exclusive ownership.
    SchemaOwner,
    /// Read-only inspection: `zinder migrate status` and `plan`, readiness
    /// and health probes, and restore inspection. It never waits or acts,
    /// and its report shows any refusal. It observes the same active and
    /// staged generations as every other role.
    Inspector,
}

/// What one process does with an assessment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Disposition {
    /// Validate the admitted inventory and use the store. It carries the
    /// admission of an [`AdmissionDecision::Open`] unchanged to every role
    /// but inspection, or, for a reader only, the admission of the READY
    /// active derived generation that keeps serving while an observed
    /// [`RebuildTrigger`] or a writer's [`ReplacementRequest`] has it
    /// replaced. Either admits exactly the header the active generation
    /// records.
    Open(AdmittedSchema),
    /// Perform the work as its actor. The actor of work that reads inputs
    /// gets this only after this process recorded the inputs it observed
    /// with [`AdmissionContext::with_available_inputs`], and all of them
    /// were there.
    Perform(SchemaWork),
    /// The actor's pending work reads these inputs, and this process
    /// assessed without observing which inputs it has. It performs nothing
    /// on this assessment: it checks the inputs, records the ones it has
    /// with [`AdmissionContext::with_available_inputs`], and assesses again,
    /// which then performs the work or refuses with
    /// [`RefusalReason::UpgradeInputMissing`]. Only the actor gets this;
    /// other roles wait or report as usual.
    CheckInputs(Vec<RequiredInput>),
    /// The PostgreSQL schema owner has no work: a derived store's writer
    /// owns the pending or blocked work, either the rebuild of a generation
    /// the owner already provisioned or the [`SchemaWork::RequestReplacement`]
    /// the owner acts on once it is recorded. The owner job finishes without
    /// opening the store, and `zinder migrate apply` has nothing to apply.
    /// Readers wait on that writer, or keep serving a READY active
    /// generation it is replacing.
    NoOwnerWork,
    /// Stay unready, report the code, and assess again later.
    Wait(ReasonCode),
    /// Stop with the reason; retrying in this process cannot succeed.
    Refuse(RefusalReason),
    /// Inspection only: report the assessment and open nothing.
    Report,
}

/// One read-only admission decision, with what was observed. It serializes
/// as the `zinder migrate status --json` document.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SchemaAssessment {
    engine: StoreEngine,
    identity: StoreIdentity,
    network: Network,
    binary_schema: SchemaVersion,
    rebuild_requirements: Option<RebuildRequirements>,
    observation: StoreObservation,
    decision: AdmissionDecision,
    /// The READY active generation readers keep serving while a trigger's
    /// or a PostgreSQL request's replacement is decided, or while a request
    /// that does not fit the pair is refused; `None` otherwise.
    serving: Option<AdmittedSchema>,
    /// The inputs the actor's pending work reads, when this process never
    /// observed its inputs; empty otherwise.
    unobserved_inputs: Vec<RequiredInput>,
}

impl SchemaAssessment {
    /// Returns the decision.
    #[must_use]
    pub const fn decision(&self) -> &AdmissionDecision {
        &self.decision
    }

    /// Returns the store's stable reason code, or `None` when the store is
    /// open. Blocked work reports its own code; the shortfall that blocks
    /// the actor is its [`Disposition::Refuse`] reason. While readers keep
    /// serving a READY active generation that an observed [`RebuildTrigger`]
    /// or a writer's [`ReplacementRequest`] retires, the code is that of the
    /// replacement, which every other role follows.
    #[must_use]
    pub fn code(&self) -> Option<ReasonCode> {
        match &self.decision {
            AdmissionDecision::Open(_) => None,
            AdmissionDecision::Pending { work, .. } | AdmissionDecision::Blocked { work, .. } => {
                Some(work.code())
            }
            AdmissionDecision::AwaitingRecordedStep { .. } => Some(ReasonCode::MigrationInProgress),
            AdmissionDecision::Refused(reason) => Some(reason.code()),
        }
    }

    /// Returns what a process in `role` does. Only the actor performs work
    /// or refuses on its own shortfall, and it performs work that reads
    /// inputs only with positive evidence of them, getting
    /// [`Disposition::CheckInputs`] when its inputs were never observed.
    /// Other roles wait only while the work will admit them, and inspection
    /// never acts or waits. An open decision yields [`Disposition::Open`]
    /// for every role; while an observed [`RebuildTrigger`] or a writer's
    /// [`ReplacementRequest`] retires a READY active generation that admits
    /// the binary, only readers get [`Disposition::Open`] on it, whatever
    /// the replacement's decision, and the writer and owner follow that
    /// decision. A PostgreSQL schema owner beside a derived writer's pending
    /// or blocked work gets [`Disposition::NoOwnerWork`].
    #[must_use]
    pub fn disposition(&self, role: AdmissionRole) -> Disposition {
        if role == AdmissionRole::Inspector {
            return Disposition::Report;
        }
        if let (AdmissionRole::Reader, Some(serving)) = (role, self.serving) {
            return Disposition::Open(serving);
        }
        match &self.decision {
            AdmissionDecision::Open(admitted) => Disposition::Open(*admitted),
            AdmissionDecision::Pending { actor, work } if actor.performed_by(role) => {
                if self.unobserved_inputs.is_empty() {
                    Disposition::Perform(work.clone())
                } else {
                    Disposition::CheckInputs(self.unobserved_inputs.clone())
                }
            }
            AdmissionDecision::Pending {
                actor: Actor::DerivedWriter,
                ..
            }
            | AdmissionDecision::Blocked {
                actor: Actor::DerivedWriter,
                ..
            } if role == AdmissionRole::SchemaOwner => Disposition::NoOwnerWork,
            AdmissionDecision::Blocked { actor, work, .. } if actor.performed_by(role) => self
                .decision
                .actor_refusal()
                .map_or_else(|| Disposition::Perform(work.clone()), Disposition::Refuse),
            AdmissionDecision::Pending { work, .. } | AdmissionDecision::Blocked { work, .. } => {
                Disposition::Wait(work.code())
            }
            AdmissionDecision::AwaitingRecordedStep { actor, .. } if actor.performed_by(role) => {
                self.decision.actor_refusal().map_or(
                    Disposition::Wait(ReasonCode::MigrationInProgress),
                    Disposition::Refuse,
                )
            }
            AdmissionDecision::AwaitingRecordedStep { .. } => {
                Disposition::Wait(ReasonCode::MigrationInProgress)
            }
            AdmissionDecision::Refused(reason) => Disposition::Refuse(reason.clone()),
        }
    }

    /// Returns what a reader that is already serving `admitted` does when
    /// it assesses the store again.
    ///
    /// It differs from [`Self::disposition`] for
    /// [`AdmissionRole::Reader`], which governs a new open, in one case: a
    /// step this binary cannot run is recorded on the very header the reader
    /// was admitted at, the journal records the step as
    /// [`StepCompatibility::Online`], and the finished step will still admit
    /// this binary. The reader then keeps serving its source with
    /// [`Disposition::Open`] while new opens wait. An older reader learns the
    /// class only from the journal its engine reports, so a blocking,
    /// unclassified, mismatched, or unreadable journal, any other header, or
    /// any staged or unfinished generation falls back to the new-open
    /// disposition and fails closed, as does an admission another engine
    /// granted.
    ///
    /// The caller passes the admission it holds for the same store this
    /// assessment observed. The admission binds the engine, the header, and
    /// the binary schema, but not the store's location, so a process that
    /// serves several stores keeps each admission with its own store and
    /// never passes it to another store's assessment.
    #[must_use]
    pub fn serving_reader_disposition(&self, admitted: AdmittedSchema) -> Disposition {
        if self.keeps_serving(admitted) {
            Disposition::Open(admitted)
        } else {
            self.disposition(AdmissionRole::Reader)
        }
    }

    fn keeps_serving(&self, admitted: AdmittedSchema) -> bool {
        // The decision already guarantees the rest: a well-formed journal
        // that continues the observed header and keeps its floor, a finished
        // step that admits this binary, and no unfinished or staged
        // generation beside it. Only admission creates an `AdmittedSchema`,
        // so its header admits its binary schema.
        let AdmissionDecision::AwaitingRecordedStep { journal, .. } = &self.decision else {
            return false;
        };
        let source = admitted.store();
        journal.compatibility() == StepCompatibility::Online
            && admitted.engine() == self.engine
            && admitted.binary_schema() == self.binary_schema
            && self.observation.active().contents() == StoreContents::Header(source)
    }
}

impl Serialize for SchemaAssessment {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        super::report::Report::new(self).serialize(serializer)
    }
}

impl SchemaAssessment {
    pub(super) const fn engine(&self) -> StoreEngine {
        self.engine
    }

    pub(super) const fn identity(&self) -> StoreIdentity {
        self.identity
    }

    pub(super) const fn network(&self) -> Network {
        self.network
    }

    pub(super) const fn binary_schema(&self) -> SchemaVersion {
        self.binary_schema
    }

    pub(super) const fn observation(&self) -> &StoreObservation {
        &self.observation
    }

    pub(super) const fn serving(&self) -> Option<AdmittedSchema> {
        self.serving
    }

    /// Returns what rebuilding the derived store needs, which the data
    /// actor's assessment checks and the report shows; `None` for the
    /// canonical store.
    #[must_use]
    pub const fn rebuild_requirements(&self) -> Option<&RebuildRequirements> {
        self.rebuild_requirements.as_ref()
    }
}
