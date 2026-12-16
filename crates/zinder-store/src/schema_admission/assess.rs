//! The read-only admission decision shared by writers, readers, the schema
//! owner, and inspection.

use serde::Serialize;
use thiserror::Error;
use zinder_core::Network;

use super::header::{HeaderDefect, SchemaVersion, StoreHeader, StoreIdentity, serialize_network};
use super::plan::{MigrationJournal, RequiredInput, SchemaSupport, StoreEngine, UpgradePlan};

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
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "state")]
#[non_exhaustive]
pub enum StoreContents {
    /// Nothing is there: a fresh destination.
    Empty,
    /// A decoded frozen header.
    Header(StoreHeader),
    /// A header record that cannot be read.
    InvalidHeader {
        /// Why it cannot be read.
        defect: HeaderDefect,
    },
    /// A recognized store written before the 1.0 baseline, which has no
    /// frozen header.
    PreBaseline,
    /// Something non-empty that is neither a Zinder header nor a recognized
    /// earlier store.
    Unrecognized,
}

/// The journal state an engine found beside the header.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "state")]
pub enum JournalState {
    /// No migration is recorded.
    Absent,
    /// An unfinished blocking step.
    Recorded(MigrationJournal),
    /// A persisted journal record exists but cannot be decoded. A transient
    /// failure to read it never becomes this state; see [`StoreContents`].
    Unreadable,
}

/// Whether the observed derived store's data is still being built.
///
/// The engine projects this from the store's own persisted readiness record,
/// never from a separate flag that could disagree with it. For a derived
/// store, [`Self::Absent`] means the observed store is READY and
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
///
/// A rebuild never happens in the store readers serve. The writer, the
/// schema owner, and owner-side inspection observe the staged store while
/// one exists; readers and their readiness probes observe the active store,
/// with the staged generation's header beside it
/// ([`StoreObservation::with_staged_generation`]). The active store keeps
/// serving every binary it admits until the writer switches to the verified
/// staged store at READY.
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

/// The facts an admission decision needs about a store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoreObservation {
    contents: StoreContents,
    journal: JournalState,
    rebuild: RebuildState,
    staged: Option<StoreHeader>,
}

impl StoreObservation {
    pub(super) const fn contents(&self) -> &StoreContents {
        &self.contents
    }

    pub(super) const fn journal(&self) -> &JournalState {
        &self.journal
    }

    pub(super) const fn rebuild(&self) -> &RebuildState {
        &self.rebuild
    }

    pub(super) const fn staged(&self) -> Option<&StoreHeader> {
        self.staged.as_ref()
    }

    /// Describes a READY store with no journal and no staged generation.
    #[must_use]
    pub const fn new(contents: StoreContents) -> Self {
        Self {
            contents,
            journal: JournalState::Absent,
            rebuild: RebuildState::Absent,
            staged: None,
        }
    }

    /// Adds the header of the unfinished staged generation that the active
    /// derived store's generation pointer names beside it.
    ///
    /// Only an observation of the active store carries it: readers and
    /// their readiness probes report it so that, while their binary waits
    /// for the staged data, the decision names the writer rebuilding it
    /// instead of owner work that is already done. The staged data is never
    /// admitted from here. The writer, the schema owner, and owner-side
    /// inspection observe the staged store itself, as
    /// [`RebuildState::Unfinished`] contents, and never add this.
    #[must_use]
    pub const fn with_staged_generation(mut self, staged: StoreHeader) -> Self {
        self.staged = Some(staged);
        self
    }

    /// Adds the journal state the engine found.
    #[must_use]
    pub const fn with_journal(mut self, journal: JournalState) -> Self {
        self.journal = journal;
        self
    }

    /// Adds the rebuild state the engine projected from the store's
    /// readiness.
    #[must_use]
    pub const fn with_rebuild(mut self, rebuild: RebuildState) -> Self {
        self.rebuild = rebuild;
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
    /// Free space and inputs start unmeasured, so neither can block.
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

    /// Records every input this process has. A plan that reads any other
    /// input blocks this process as the actor; other roles wait.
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
        SchemaAssessment {
            engine: self.support.engine(),
            identity: self.support.identity(),
            network: self.network,
            binary_schema: self.support.schema(),
            observation,
            decision: self.decide(observation),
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

    const fn pending(actor: Actor, work: SchemaWork) -> AdmissionDecision {
        AdmissionDecision::Pending { actor, work }
    }

    fn decide(&self, observation: StoreObservation) -> AdmissionDecision {
        let header = match observation.contents {
            StoreContents::Header(header) => header,
            StoreContents::Empty if observation.rebuild == RebuildState::Unreadable => {
                return rebuild(RebuildCause::UnreadableReadiness);
            }
            StoreContents::Empty if observation.journal != JournalState::Absent => {
                return rebuild(RebuildCause::UnexpectedJournal);
            }
            StoreContents::Empty
                if observation.rebuild != RebuildState::Absent || observation.staged.is_some() =>
            {
                return rebuild(RebuildCause::UnexpectedRebuild);
            }
            StoreContents::Empty => {
                return Self::pending(
                    self.schema_actor(),
                    SchemaWork::Initialize(self.support.fresh_header(self.network)),
                );
            }
            StoreContents::PreBaseline => return rebuild(RebuildCause::PreBaseline),
            StoreContents::Unrecognized => return rebuild(RebuildCause::Unrecognized),
            StoreContents::InvalidHeader { defect } => {
                return rebuild(RebuildCause::InvalidHeader { defect });
            }
        };
        if let Some(foreign) = self.foreign(header) {
            return foreign;
        }
        // Persisted state this binary cannot interpret stops every role
        // before any schema comparison or work.
        if observation.rebuild == RebuildState::Unreadable {
            return rebuild(RebuildCause::UnreadableReadiness);
        }
        if header.identity().is_derived() {
            return self.derived(header, observation);
        }
        if observation.rebuild != RebuildState::Absent || observation.staged.is_some() {
            return rebuild(RebuildCause::UnexpectedRebuild);
        }
        match observation.journal {
            JournalState::Absent => self.without_journal(header),
            JournalState::Recorded(journal) => self.with_journal(header, journal),
            JournalState::Unreadable => in_progress(JournalConflict::Unreadable, None),
        }
    }

    /// Refuses a header that names another lineage or network.
    fn foreign(&self, header: StoreHeader) -> Option<AdmissionDecision> {
        if header.identity() != self.support.identity() {
            return Some(AdmissionDecision::Refused(
                RefusalReason::StoreIdentityMismatch {
                    found: header.identity(),
                },
            ));
        }
        (header.network() != self.network).then_some(AdmissionDecision::Refused(
            RefusalReason::ChainEpochNetworkMismatch {
                found: header.network(),
            },
        ))
    }

    /// A derived store is rebuilt rather than migrated, so any journal is
    /// unexpected, readable or not.
    ///
    /// On PostgreSQL the first population of an initialized derived store is
    /// also [`SchemaWork::RebuildDerived`]: the owner's
    /// [`SchemaWork::Initialize`] leaves it unfinished, and the derived
    /// writer builds it.
    fn derived(&self, header: StoreHeader, observation: StoreObservation) -> AdmissionDecision {
        if observation.journal != JournalState::Absent {
            return rebuild(RebuildCause::UnexpectedJournal);
        }
        if let Some(staged) = observation.staged {
            // A staged generation exists only beside a READY active one.
            if observation.rebuild != RebuildState::Absent {
                return rebuild(RebuildCause::UnexpectedRebuild);
            }
            if let Some(foreign) = self.foreign(staged) {
                return foreign;
            }
        }
        let binary = self.support.schema();
        if header.admits(binary) {
            let work = SchemaWork::RebuildDerived(header);
            return match observation.rebuild {
                RebuildState::Absent => AdmissionDecision::Open(AdmittedSchema {
                    store: header,
                    binary_schema: binary,
                }),
                // Only a binary built for the target writes its layout.
                RebuildState::Unfinished if binary == header.schema() => {
                    Self::pending(self.data_actor(), work)
                }
                RebuildState::Unfinished => AdmissionDecision::Blocked {
                    actor: self.data_actor(),
                    work,
                    unmet: vec![RefusalReason::RebuildUnfinished {
                        rebuild_schema: header.schema(),
                    }],
                },
                // Refused in `decide` before any work; kept for exhaustiveness.
                RebuildState::Unreadable => rebuild(RebuildCause::UnreadableReadiness),
            };
        }
        if binary < header.compat_floor() {
            return AdmissionDecision::Refused(RefusalReason::StoreNewerThanBinary {
                minimum_schema: header.compat_floor(),
            });
        }
        // The active store is older than this binary. A staged generation
        // at or above this binary's schema is the rebuild that will admit
        // it, so the writer building that generation acts next.
        if let Some(staged) = observation.staged
            && staged.schema() >= binary
        {
            return self.staged_rebuild(staged);
        }
        // An unfinished store older than this binary, observed or staged,
        // is stale and never resumed: the owner prepares a staged generation
        // at this binary's header in its place, or the RocksDB writer
        // rebuilds afresh. The active store stays untouched.
        let target = self.support.fresh_header(self.network);
        match self.support.engine() {
            StoreEngine::RocksDb => {
                Self::pending(Actor::StoreWriter, SchemaWork::RebuildDerived(target))
            }
            StoreEngine::Postgres => {
                Self::pending(self.schema_actor(), SchemaWork::PrepareRebuild(target))
            }
        }
    }

    /// The decision for a binary whose active derived store is obsolete
    /// while a staged generation at `staged` is rebuilt beside it. The staged
    /// data is never admitted here; the decision only names who acts next.
    fn staged_rebuild(&self, staged: StoreHeader) -> AdmissionDecision {
        let binary = self.support.schema();
        let work = SchemaWork::RebuildDerived(staged);
        if staged.schema() == binary {
            Self::pending(self.data_actor(), work)
        } else if staged.admits(binary) {
            AdmissionDecision::Blocked {
                actor: self.data_actor(),
                work,
                unmet: vec![RefusalReason::RebuildUnfinished {
                    rebuild_schema: staged.schema(),
                }],
            }
        } else {
            AdmissionDecision::Refused(RefusalReason::StoreNewerThanBinary {
                minimum_schema: staged.compat_floor(),
            })
        }
    }

    fn without_journal(&self, header: StoreHeader) -> AdmissionDecision {
        let binary = self.support.schema();
        if header.admits(binary) {
            return AdmissionDecision::Open(AdmittedSchema {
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
            |plan| self.checked_upgrade(plan),
        )
    }

    fn with_journal(&self, header: StoreHeader, journal: MigrationJournal) -> AdmissionDecision {
        if !journal.is_adjacent() {
            return in_progress(JournalConflict::NotAdjacent, Some(journal));
        }
        let continues_header = journal.from() == header.schema();
        let keeps_floor = journal.compat_floor() >= header.compat_floor();
        if !(continues_header && keeps_floor) {
            return in_progress(JournalConflict::InconsistentWithHeader, Some(journal));
        }
        // Compare with this binary's own step from the same source even when
        // no plan exists, so a differing step is never mistaken for one this
        // binary does not know. A recorded step equal to a declared one keeps
        // the header's floor, so the plan from the header always exists.
        if let Some(known) = self.support.step_from(journal.from()) {
            return self
                .support
                .plan_from(header)
                .filter(|_| journal.records(known))
                .and_then(|plan| plan.resuming(journal))
                .map_or_else(
                    || in_progress(JournalConflict::StepMismatch, Some(journal)),
                    |remaining| self.checked_upgrade(remaining),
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

    /// Rechecks the whole remaining plan against this process's measured
    /// inputs and space. The space checked is the measured steps' sum, so a
    /// plan whose total is unknown still blocks when its measured steps
    /// alone exceed the free space. A shortfall blocks only the actor: the
    /// plan, its target, and the shortfall stay in the decision.
    fn checked_upgrade(&self, plan: UpgradePlan) -> AdmissionDecision {
        let mut unmet = Vec::new();
        if let Some(available) = &self.available_inputs {
            let missing: Vec<RequiredInput> = plan
                .required_inputs()
                .into_iter()
                .filter(|input| !available.contains(input))
                .collect();
            if !missing.is_empty() {
                unmet.push(RefusalReason::UpgradeInputMissing { missing });
            }
        }
        // An unmeasured step leaves the total unknown, but never hides a
        // shortfall among the measured ones.
        let measured_bytes = plan.measured_space_bytes();
        if let Some(available_bytes) = self.free_bytes
            && measured_bytes > u128::from(available_bytes)
        {
            unmet.push(RefusalReason::InsufficientSpace {
                required_bytes: u64::try_from(measured_bytes).unwrap_or(u64::MAX),
                available_bytes,
            });
        }
        let actor = self.schema_actor();
        let work = SchemaWork::Upgrade(plan);
        if unmet.is_empty() {
            Self::pending(actor, work)
        } else {
            AdmissionDecision::Blocked { actor, work, unmet }
        }
    }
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

/// A store the binary may use.
///
/// The caller then validates the inventory of [`Self::binary_schema`]
/// strictly before decoding rows. When [`Self::store`] records a newer
/// schema, the floor promises that the additions are safe to ignore; a
/// writer must preserve them and must leave the header unchanged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AdmittedSchema {
    store: StoreHeader,
    binary_schema: SchemaVersion,
}

impl AdmittedSchema {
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
    /// active-generation pointer. The schema owner never performs this work.
    DerivedWriter,
    /// The configured PostgreSQL owner job.
    OwnerJob,
    /// The PostgreSQL schema owner running [`POSTGRES_OWNER_COMMAND`].
    OwnerCommand,
}

impl Actor {
    /// Returns the command an operator runs while this actor's work is
    /// pending, only when one is required.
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
    /// PostgreSQL schema owner only: in one transaction, provision a new
    /// generation schema beside the obsolete derived store's active one,
    /// write its immutable header row with this header and no READY control
    /// record, grant the writer DML on its data and control tables and the
    /// readers `SELECT` on them, and name it as the staged generation in
    /// the owner-provisioned active-generation pointer. A stale unfinished
    /// staged generation from an older binary is replaced as the staged
    /// one. The active generation is never touched and keeps serving the
    /// readers it admits. The writer then rebuilds the data.
    PrepareRebuild(StoreHeader),
    /// Build a derived store's data from its sources and admit it at this
    /// header. The writer builds beside the active store, verifies it, and
    /// makes it active together with READY. On `RocksDB` it swaps the
    /// verified store in. On PostgreSQL it holds no schema privileges and
    /// runs no DDL: in one transaction it marks the staged generation READY
    /// and updates the active-generation pointer, the only DML it is granted
    /// outside the generation's tables. The previous generation stays
    /// intact for the schema owner to retire. Until then the staged store
    /// serves nothing; a failure leaves the active store intact. Only a
    /// binary built for exactly this header's schema performs it.
    RebuildDerived(StoreHeader),
}

impl SchemaWork {
    /// Returns the code other roles report while the work is pending.
    #[must_use]
    pub fn code(&self) -> ReasonCode {
        match self {
            Self::Initialize(_) => ReasonCode::StoreUninitialized,
            Self::Upgrade(plan) if plan.resumes().is_some() => ReasonCode::MigrationInProgress,
            Self::Upgrade(_) => ReasonCode::MigrationRequired,
            Self::PrepareRebuild(_) | Self::RebuildDerived(_) => ReasonCode::RebuildRequired,
        }
    }
}

/// The single decision for a store and a binary, independent of the caller.
/// It drives both the report and every role's [`Disposition`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdmissionDecision {
    /// The binary may use the store.
    Open(AdmittedSchema),
    /// Work is pending. The actor performs it; other roles stay unready and
    /// assess again.
    Pending {
        /// Who performs the work.
        actor: Actor,
        /// The work.
        work: SchemaWork,
    },
    /// Work is pending, but this process lacks what the actor needs: space,
    /// inputs, or, for an unfinished derived rebuild, the target's schema.
    /// If this process is the actor, it refuses with the first unmet
    /// requirement; other roles wait, because what they lack does not
    /// matter. A PostgreSQL schema owner opens a blocked derived rebuild,
    /// because it has no work in it.
    Blocked {
        /// Who performs the work.
        actor: Actor,
        /// The work, with its full plan.
        work: SchemaWork,
        /// Each unmet requirement: [`RefusalReason::UpgradeInputMissing`]
        /// and then [`RefusalReason::InsufficientSpace`] for an upgrade, or
        /// [`RefusalReason::RebuildUnfinished`] for a derived rebuild.
        unmet: Vec<RefusalReason>,
    },
    /// A recorded step this binary cannot run is unfinished, and the store
    /// admits this binary once it finishes. Non-actors wait; the actor
    /// refuses, because only a release that knows the step can finish it.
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
    /// A blocking step is unfinished, or its journal is unusable.
    MigrationInProgress,
    /// The store, or its data, must be built again.
    RebuildRequired,
    /// The store records another lineage.
    StoreIdentityMismatch,
    /// The store records another network.
    ChainEpochNetworkMismatch,
    /// The store's floor excludes the binary.
    StoreNewerThanBinary,
    /// The plan needs more space than the actor has free.
    InsufficientSpace,
    /// The plan reads an input the actor lacks.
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
    /// Run the derived store's writer from a release built for the
    /// reported schema, which finishes the rebuild.
    RunRebuildSchema,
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
    /// A store written before the 1.0 baseline.
    PreBaseline,
    /// A non-empty location that is not a Zinder store.
    Unrecognized,
    /// A header record that cannot be read.
    InvalidHeader {
        /// Why it cannot be read.
        defect: HeaderDefect,
    },
    /// A migration journal, readable or not, where none can exist: beside
    /// no header, or in a derived store, which is rebuilt rather than
    /// migrated.
    UnexpectedJournal,
    /// An unfinished rebuild where none can exist: beside no header, or in
    /// a canonical store, which is migrated rather than rebuilt.
    UnexpectedRebuild,
    /// A persisted readiness record that cannot be decoded, on any store and
    /// at any schema. Never resumed as an unfinished rebuild.
    UnreadableReadiness,
}

/// Why a recorded journal prevents work or admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum JournalConflict {
    /// The journal cannot be read.
    Unreadable,
    /// The journal's source is not the header's schema, or its floor is
    /// below the header's.
    InconsistentWithHeader,
    /// This binary's step from the same source differs in target, floor, or
    /// checksum.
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
    /// The store is older than the binary and this binary has no steps from
    /// its schema.
    #[error("MIGRATION_REQUIRED: no steps from schema {from} to {to}")]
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
    /// A derived store's data rebuild is unfinished at a schema newer than
    /// the binary's. Only a writer built for that schema finishes it.
    #[error(
        "REBUILD_REQUIRED: only a schema {rebuild_schema} writer can finish the unfinished rebuild"
    )]
    RebuildUnfinished {
        /// The unfinished store's schema.
        rebuild_schema: SchemaVersion,
    },
    /// The plan's measured space exceeds the actor's free space.
    #[error("INSUFFICIENT_SPACE: {required_bytes} bytes required, {available_bytes} available")]
    InsufficientSpace {
        /// The measured steps' total, the least the plan needs. Unmeasured
        /// steps can only add to it; a total above `u64::MAX` reports
        /// `u64::MAX`.
        required_bytes: u64,
        /// The measured free space.
        available_bytes: u64,
    },
    /// The plan reads inputs the actor does not have.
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
            Self::RebuildRequired { .. } | Self::RebuildUnfinished { .. } => {
                ReasonCode::RebuildRequired
            }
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
    /// and its report shows any refusal. It observes the store of the role
    /// it reports on: `zinder migrate` and restore inspection observe the
    /// staged store while one exists, as the writer and owner do, and a
    /// reader's readiness probe observes the active store.
    Inspector,
}

/// What one process does with an assessment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Disposition {
    /// Validate the admitted inventory and use the store. A PostgreSQL
    /// schema owner has nothing to do, including while a derived store's
    /// writer rebuilds the data of a schema the owner prepared, or while
    /// that rebuild waits for a writer built for its schema.
    Open(AdmittedSchema),
    /// Perform the work as its actor.
    Perform(SchemaWork),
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
    observation: StoreObservation,
    decision: AdmissionDecision,
}

impl SchemaAssessment {
    /// Returns the decision.
    #[must_use]
    pub const fn decision(&self) -> &AdmissionDecision {
        &self.decision
    }

    /// Returns the store's stable reason code, or `None` when the store is
    /// open. Blocked work reports its own code; the shortfall that blocks
    /// the actor is its [`Disposition::Refuse`] reason.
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
    /// or refuses on its own shortfall, other roles wait only while the work
    /// will admit them, and inspection never acts or waits.
    #[must_use]
    pub fn disposition(&self, role: AdmissionRole) -> Disposition {
        if role == AdmissionRole::Inspector {
            return Disposition::Report;
        }
        match &self.decision {
            AdmissionDecision::Open(admitted) => Disposition::Open(*admitted),
            AdmissionDecision::Pending { actor, work } if actor.performed_by(role) => {
                Disposition::Perform(work.clone())
            }
            AdmissionDecision::Pending {
                actor: Actor::DerivedWriter,
                work: SchemaWork::RebuildDerived(store),
            }
            | AdmissionDecision::Blocked {
                actor: Actor::DerivedWriter,
                work: SchemaWork::RebuildDerived(store),
                ..
            } if role == AdmissionRole::SchemaOwner => Disposition::Open(AdmittedSchema {
                store: *store,
                binary_schema: self.binary_schema,
            }),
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
}
