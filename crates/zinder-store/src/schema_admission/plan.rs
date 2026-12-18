//! What a binary knows about upgrading a store, and the plans it derives.
//!
//! A declared step is a blocking schema transition by default: it holds the
//! store exclusively, and readers wait until it finishes. A step declared
//! [`StepCompatibility::Online`] still fences new opens, but a reader already
//! serving the step's source keeps serving while it runs. A reader serves
//! through a later step only if it is admitted again at that step's source,
//! so a plan's [`UpgradePlan::downtime_seconds`] counts every step after an
//! online first step. A backfill that
//! runs under supervision on an already admitted schema is not a step and
//! records no journal here.

use std::fmt::Write as _;

use serde::Serialize;
use zinder_core::Network;

use super::header::{SchemaVersion, StoreHeader, StoreIdentity};

/// The storage engine a store lives on.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StoreEngine {
    /// A local `RocksDB` store.
    #[serde(rename = "rocksdb")]
    RocksDb,
    /// A PostgreSQL schema.
    Postgres,
}

/// A quantity measured for one store, or `Unknown` when it is not known.
///
/// It is unknown when nobody measured it, or when a sum of measured bounds
/// exceeds `u64::MAX`. Unknown serializes as `null`, never becomes zero,
/// and never changes who performs a step.
///
/// A measured value is an upper bound, so a sum of them is a conservative
/// reservation: the most the measured work can need, never the least it
/// will consume. Admission reserves that much free space before the actor
/// starts, and may therefore refuse work that would in fact have fit.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Estimate {
    /// Not measured, or a sum of measured bounds that exceeds `u64::MAX`.
    Unknown,
    /// A measured upper bound, never a minimum.
    AtMost(u64),
}

impl Estimate {
    /// The sum of two bounds, unknown when either is or when the sum
    /// exceeds `u64::MAX`, because a saturated sum would understate the
    /// bound. Reservations that must stay exact sum in `u128` instead.
    const fn plus(self, other: Self) -> Self {
        match (self, other) {
            (Self::AtMost(left), Self::AtMost(right)) => match left.checked_add(right) {
                Some(sum) => Self::AtMost(sum),
                None => Self::Unknown,
            },
            (Self::Unknown, Self::Unknown | Self::AtMost(_)) | (Self::AtMost(_), Self::Unknown) => {
                Self::Unknown
            }
        }
    }
}

/// Something outside the store that a step or a derived rebuild reads. Work
/// whose input the actor does not have is refused; it never fetches or
/// rebuilds the input.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RequiredInput {
    /// The configured node's JSON-RPC endpoint.
    Node,
    /// The admitted canonical store a derived store is built from. Every
    /// derived rebuild reads it.
    CanonicalStore,
}

/// What building a derived store's data needs from the actor that builds
/// it: the sources it reads and the space it reserves where it writes.
///
/// The same requirements apply to a first population, a resumed rebuild,
/// and a replacement, on both engines. Every derived store is built from
/// the canonical store, so [`RequiredInput::CanonicalStore`] is always
/// required. The space stays [`Estimate::Unknown`] until the engine
/// measures it for this store; an unknown estimate never blocks and never
/// becomes zero in a report.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RebuildRequirements {
    space_bytes: Estimate,
    other_inputs: Vec<RequiredInput>,
}

impl RebuildRequirements {
    /// Requirements that read the canonical store and whose space is not
    /// measured.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            space_bytes: Estimate::Unknown,
            other_inputs: Vec::new(),
        }
    }

    /// Sets the upper bound of the space the rebuild adds, measured for this
    /// store. Admission reserves it in full before the rebuild starts.
    #[must_use]
    pub const fn with_space_bytes(mut self, space_bytes: Estimate) -> Self {
        self.space_bytes = space_bytes;
        self
    }

    /// Declares another source the rebuild reads.
    #[must_use]
    pub fn requiring(mut self, input: RequiredInput) -> Self {
        if input != RequiredInput::CanonicalStore && !self.other_inputs.contains(&input) {
            self.other_inputs.push(input);
        }
        self
    }

    /// Returns the upper bound of the space the rebuild adds, unknown until
    /// measured.
    #[must_use]
    pub const fn space_bytes(&self) -> Estimate {
        self.space_bytes
    }

    /// Returns every source the rebuild reads, without repeats, starting
    /// with [`RequiredInput::CanonicalStore`].
    #[must_use]
    pub fn required_inputs(&self) -> Vec<RequiredInput> {
        let mut inputs = vec![RequiredInput::CanonicalStore];
        inputs.extend_from_slice(&self.other_inputs);
        inputs
    }

    /// The conservative reservation the actor must have free before it
    /// builds: the measured upper bound, or zero when unmeasured, because an
    /// unknown estimate never blocks. The rebuild may consume less.
    pub(super) fn reserved_space_bytes(&self) -> u128 {
        match self.space_bytes {
            Estimate::AtMost(bytes) => u128::from(bytes),
            Estimate::Unknown => 0,
        }
    }
}

impl Default for RebuildRequirements {
    fn default() -> Self {
        Self::new()
    }
}

impl Serialize for RebuildRequirements {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct as _;
        let mut fields = serializer.serialize_struct("RebuildRequirements", 2)?;
        fields.serialize_field("space_bytes", &self.space_bytes)?;
        fields.serialize_field("required_inputs", &self.required_inputs())?;
        fields.end()
    }
}

/// Whether `to` is the schema right after `from`. Schema `u16::MAX` has no
/// successor.
const fn is_adjacent(from: SchemaVersion, to: SchemaVersion) -> bool {
    match from.get().checked_add(1) {
        Some(next) => next == to.get(),
        None => false,
    }
}

/// Whether readers already serving a step's source keep serving while the
/// step runs.
///
/// The class is trusted evidence, never an inference: the release that
/// declares the step asserts it, backed by tests showing that every reader
/// binary the step's floor admits reads the source correctly throughout the
/// step and after it. An unchanged floor alone is not that evidence, so the
/// default is [`Self::Blocking`].
///
/// An older reader cannot declare a step it does not know. It learns the
/// class only from the recorded [`MigrationJournal`], which the step's runner
/// copies from its declaration, and an engine whose journal record carries no
/// class reports [`Self::Blocking`]. A step declared online therefore needs an
/// engine that records the class; otherwise the binary that declares it
/// refuses its own journal as a mismatch rather than resuming it.
///
/// An online step never changes the floor of the store it runs on: a reader
/// the source admitted keeps serving only because the finished step admits
/// exactly the same binaries. A declaration, a plan, and a recorded journal
/// are each held to that rule; a step that raises the floor is blocking.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StepCompatibility {
    /// Every open waits until the step finishes. The safe default.
    #[default]
    Blocking,
    /// New opens still wait, but a reader the step's source already admitted
    /// keeps serving that unchanged source while the step runs, when the
    /// finished step also admits it.
    Online,
}

impl StepCompatibility {
    /// Whether a step of this class may take a store whose floor is
    /// `source_floor` to `target_floor`. No step lowers a floor, and an
    /// online step keeps it unchanged. Declarations, plans, and recorded
    /// journals all check this one rule.
    pub(super) fn permits_floor(
        self,
        source_floor: SchemaVersion,
        target_floor: SchemaVersion,
    ) -> bool {
        match self {
            Self::Blocking => source_floor <= target_floor,
            Self::Online => source_floor == target_floor,
        }
    }
}

/// One adjacent schema step a binary can perform.
///
/// The engine that implements the step declares it, with the checksum of its
/// definition (for example the SHA-256 of its SQL file) and the costs it
/// measured for this store.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct MigrationStep {
    from: SchemaVersion,
    to: SchemaVersion,
    compat_floor: SchemaVersion,
    #[serde(serialize_with = "serialize_checksum")]
    checksum: [u8; 32],
    compatibility: StepCompatibility,
    space_bytes: Estimate,
    duration_seconds: Estimate,
    required_inputs: Vec<RequiredInput>,
}

impl MigrationStep {
    /// Declares a blocking step from `from` to `to` that leaves the floor at
    /// `compat_floor`, with unknown costs and no outside inputs. Returns
    /// `None` unless `to` is the schema right after `from` and
    /// `compat_floor <= to`: a step never skips a schema.
    #[must_use]
    pub const fn new(
        from: SchemaVersion,
        to: SchemaVersion,
        compat_floor: SchemaVersion,
        checksum: [u8; 32],
    ) -> Option<Self> {
        if !is_adjacent(from, to) || compat_floor.get() > to.get() {
            return None;
        }
        Some(Self {
            from,
            to,
            compat_floor,
            checksum,
            compatibility: StepCompatibility::Blocking,
            space_bytes: Estimate::Unknown,
            duration_seconds: Estimate::Unknown,
            required_inputs: Vec::new(),
        })
    }

    /// Declares the step's [`StepCompatibility`], which its tests establish.
    #[must_use]
    pub const fn with_compatibility(mut self, compatibility: StepCompatibility) -> Self {
        self.compatibility = compatibility;
        self
    }

    /// Sets the upper bound of the space the step adds, measured for this
    /// store.
    #[must_use]
    pub const fn with_space_bytes(mut self, space_bytes: Estimate) -> Self {
        self.space_bytes = space_bytes;
        self
    }

    /// Sets the step's elapsed time measured for this store. New opens wait
    /// for the whole of it whatever the step's class. It counts toward the
    /// plan's [`UpgradePlan::downtime_seconds`] unless the step is the
    /// plan's online first step. It never changes who performs the step.
    #[must_use]
    pub const fn with_duration_seconds(mut self, duration_seconds: Estimate) -> Self {
        self.duration_seconds = duration_seconds;
        self
    }

    /// Declares an input the step reads.
    #[must_use]
    pub fn requiring(mut self, input: RequiredInput) -> Self {
        if !self.required_inputs.contains(&input) {
            self.required_inputs.push(input);
        }
        self
    }

    /// Returns the source schema.
    #[must_use]
    pub const fn from(&self) -> SchemaVersion {
        self.from
    }

    /// Returns the target schema.
    #[must_use]
    pub const fn to(&self) -> SchemaVersion {
        self.to
    }

    /// Returns the compatibility floor after the step.
    #[must_use]
    pub const fn compat_floor(&self) -> SchemaVersion {
        self.compat_floor
    }

    /// Returns the checksum of the step's definition.
    #[must_use]
    pub const fn checksum(&self) -> [u8; 32] {
        self.checksum
    }

    /// Returns whether serving readers keep serving while the step runs.
    #[must_use]
    pub const fn compatibility(&self) -> StepCompatibility {
        self.compatibility
    }
}

/// What one binary supports for one store lineage on one engine.
///
/// It holds the binary's schema (B), the floor it writes into a fresh store,
/// and its contiguous chain of adjacent steps ending at B. A derived store
/// also declares the [`RebuildRequirements`] of the rebuild that replaces it
/// where no step applies. Each engine numbers its schemas independently.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SchemaSupport {
    engine: StoreEngine,
    identity: StoreIdentity,
    schema: SchemaVersion,
    compat_floor: SchemaVersion,
    steps: Vec<MigrationStep>,
    rebuild: Option<RebuildRequirements>,
}

impl SchemaSupport {
    /// Declares a binary's support. Returns `None` unless the floor is at
    /// most the schema and the steps form one contiguous chain that ends at
    /// the schema, with floors that never decrease and a last floor equal to
    /// the fresh floor. An online step keeps its predecessor's floor, and an
    /// online first step has a floor no higher than its source schema, the
    /// highest floor a store at that schema can record.
    ///
    /// A derived store may declare steps as well. Its writer rebuilds it
    /// from a schema no step starts at, with [`RebuildRequirements::new`]
    /// until [`Self::with_rebuild_requirements`] declares measured ones.
    #[must_use]
    pub fn new(
        engine: StoreEngine,
        identity: StoreIdentity,
        schema: SchemaVersion,
        compat_floor: SchemaVersion,
        steps: Vec<MigrationStep>,
    ) -> Option<Self> {
        let chained = steps.windows(2).all(|pair| match pair {
            [earlier, later] => {
                let adjacent = earlier.to == later.from;
                let floor_holds = later
                    .compatibility
                    .permits_floor(earlier.compat_floor, later.compat_floor);
                adjacent && floor_holds
            }
            _ => false,
        });
        let ends_at_binary = steps
            .last()
            .is_none_or(|last| last.to == schema && last.compat_floor == compat_floor);
        // A store at the first step's source records a floor at most that
        // schema; the step must keep at least one such floor.
        let first_holds = steps.first().is_none_or(|first| {
            first
                .compatibility
                .permits_floor(first.compat_floor.min(first.from), first.compat_floor)
        });
        let valid = compat_floor <= schema && first_holds && chained && ends_at_binary;
        valid.then(|| Self {
            engine,
            identity,
            schema,
            compat_floor,
            steps,
            rebuild: Self::default_rebuild(identity),
        })
    }

    /// Declares baseline support: schema 1, floor 1, and no steps.
    #[must_use]
    pub const fn baseline(engine: StoreEngine, identity: StoreIdentity) -> Self {
        Self {
            engine,
            identity,
            schema: SchemaVersion::BASELINE,
            compat_floor: SchemaVersion::BASELINE,
            steps: Vec::new(),
            rebuild: Self::default_rebuild(identity),
        }
    }

    const fn default_rebuild(identity: StoreIdentity) -> Option<RebuildRequirements> {
        if identity.is_derived() {
            Some(RebuildRequirements::new())
        } else {
            None
        }
    }

    /// Declares what rebuilding this derived store needs, as the engine
    /// measured it for this store. Returns `None` for the canonical store,
    /// which is migrated and never rebuilt.
    #[must_use]
    pub fn with_rebuild_requirements(mut self, requirements: RebuildRequirements) -> Option<Self> {
        let derived = self.identity.is_derived();
        derived.then(|| {
            self.rebuild = Some(requirements);
            self
        })
    }

    /// The requirements of a derived store's rebuild, or `None` for the
    /// canonical store.
    pub(super) const fn rebuild_requirements(&self) -> Option<&RebuildRequirements> {
        self.rebuild.as_ref()
    }

    pub(super) const fn engine(&self) -> StoreEngine {
        self.engine
    }

    pub(super) const fn identity(&self) -> StoreIdentity {
        self.identity
    }

    /// Returns the schema this binary writes.
    #[must_use]
    pub const fn schema(&self) -> SchemaVersion {
        self.schema
    }

    /// Returns the compatibility floor a fresh store records.
    #[must_use]
    pub const fn compat_floor(&self) -> SchemaVersion {
        self.compat_floor
    }

    /// The header a fresh store of this binary records.
    pub(super) const fn fresh_header(&self, network: Network) -> StoreHeader {
        StoreHeader::trusted(self.identity, network, self.schema, self.compat_floor)
    }

    /// The header this binary gives a fresh derived generation that will
    /// replace a published one whose floor is `published_floor`: its own
    /// fresh header, with the floor raised to `published_floor` when that
    /// is higher, so promoting it never lowers which binaries the store
    /// admits. A floor above this binary's schema cannot be published
    /// beside its work, because that generation refuses this binary first,
    /// so the binary's own floor is kept for it.
    pub(super) fn fresh_header_keeping(
        &self,
        network: Network,
        published_floor: Option<SchemaVersion>,
    ) -> StoreHeader {
        let floor = published_floor
            .filter(|floor| *floor > self.compat_floor && *floor <= self.schema)
            .unwrap_or(self.compat_floor);
        StoreHeader::trusted(self.identity, network, self.schema, floor)
    }

    /// Returns this binary's step from `source`, whether or not a plan from
    /// a store at `source` would keep that store's floor.
    pub(super) fn step_from(&self, source: SchemaVersion) -> Option<&MigrationStep> {
        self.steps.iter().find(|step| step.from == source)
    }

    /// Chains the declared steps from `source` up to this binary's schema.
    /// Returns `None` when a step is missing or the first step would lower
    /// the source's floor, or change it while online. A plan that starts
    /// partway along the chain is held to the same rule.
    pub(super) fn plan_from(&self, source: StoreHeader) -> Option<UpgradePlan> {
        let start = self
            .steps
            .iter()
            .position(|step| step.from == source.schema())?;
        let steps = self.steps[start..].to_vec();
        let keeps_floor = steps.first().is_some_and(|first| {
            first
                .compatibility
                .permits_floor(source.compat_floor(), first.compat_floor)
        });
        keeps_floor.then_some(UpgradePlan {
            source,
            steps,
            resumes: None,
        })
    }
}

/// The ordered steps that bring a store from its schema to the binary's.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpgradePlan {
    source: StoreHeader,
    steps: Vec<MigrationStep>,
    resumes: Option<MigrationJournal>,
}

impl UpgradePlan {
    /// Returns the header the plan starts from.
    #[must_use]
    pub const fn source(&self) -> StoreHeader {
        self.source
    }

    /// Returns the steps in order. A plan always has at least one.
    #[must_use]
    pub fn steps(&self) -> &[MigrationStep] {
        &self.steps
    }

    /// Returns the recorded journal the first step resumes, if any.
    #[must_use]
    pub const fn resumes(&self) -> Option<MigrationJournal> {
        self.resumes
    }

    /// Returns the schema the plan reaches.
    #[must_use]
    pub fn target_schema(&self) -> SchemaVersion {
        self.steps
            .last()
            .map_or_else(|| self.source.schema(), |step| step.to)
    }

    /// Returns the compatibility floor after the plan.
    #[must_use]
    pub fn target_compat_floor(&self) -> SchemaVersion {
        self.steps
            .last()
            .map_or_else(|| self.source.compat_floor(), |step| step.compat_floor)
    }

    /// Returns the conservative reservation for the whole plan: the sum of
    /// every step's upper bound, unknown if any step's is or if the sum
    /// exceeds `u64::MAX`. The plan may consume less. The actor's own
    /// reservation stays exact past `u64::MAX`.
    #[must_use]
    pub fn space_bytes(&self) -> Estimate {
        self.steps.iter().fold(Estimate::AtMost(0), |total, step| {
            total.plus(step.space_bytes)
        })
    }

    /// Returns the conservative reservation the actor must have free before
    /// it starts or resumes: the sum of the measured steps' upper bounds,
    /// ignoring unmeasured ones, because an unknown estimate never blocks.
    /// The steps may consume less, and an unmeasured step may add more, so
    /// the reservation is neither a minimum nor a total; it is checked
    /// whatever [`Self::space_bytes`] reports, so an unmeasured step never
    /// hides a measured shortfall. The sum is exact: at most `u16::MAX` steps
    /// of at most `u64::MAX` bytes each fit in a `u128`.
    pub(super) fn reserved_space_bytes(&self) -> u128 {
        self.steps
            .iter()
            .map(|step| match step.space_bytes {
                Estimate::AtMost(bytes) => u128::from(bytes),
                Estimate::Unknown => 0,
            })
            .sum()
    }

    /// Returns a conservative bound on how long the migration steps
    /// interrupt a reader already admitted at [`Self::source`] whose binary
    /// [`Self::target_compat_floor`] still admits: the sum of the counted
    /// steps' elapsed times.
    ///
    /// An online first step is not counted, because such a reader keeps
    /// serving the unchanged source while it runs. Every later step is
    /// counted, online or not: the header changes when a step finishes, and
    /// a reader that misses the journal-free gap before the next step, or
    /// that is already waiting, no longer holds an admission at that step's
    /// source and waits through it. The bound is unknown when any counted
    /// step is unmeasured or the sum exceeds `u64::MAX`; an unmeasured
    /// online first step leaves it known, so a single online step reports
    /// zero.
    ///
    /// The bound covers only the steps' own elapsed times. It excludes the
    /// time before the actor starts, between steps, and before a waiting
    /// reader assesses again, including scheduling and retry delays. A
    /// reader whose binary the target floor excludes is refused once the
    /// step that raises the floor is recorded, and serves again only
    /// through a compatible binary, so the bound promises it no return.
    /// New opens wait through every step whatever its class; each step's
    /// own estimate stays in [`Self::steps`].
    ///
    /// A plan that [`Self::resumes`] a journal starts at the header the
    /// journal was recorded on, so it is bounded as a fresh plan from that
    /// header: a recorded online step is excluded, and the time readers
    /// already waited is not part of the bound. The estimate is the
    /// recorded step's full elapsed time, not the remainder its progress
    /// suggests.
    #[must_use]
    pub fn downtime_seconds(&self) -> Estimate {
        let skipped = self.steps.first().map_or(0, |first| {
            usize::from(first.compatibility == StepCompatibility::Online)
        });
        self.steps
            .iter()
            .skip(skipped)
            .try_fold(0_u64, |total, step| match step.duration_seconds {
                Estimate::AtMost(seconds) => total.checked_add(seconds),
                Estimate::Unknown => None,
            })
            .map_or(Estimate::Unknown, Estimate::AtMost)
    }

    /// Returns every input any step reads, without repeats.
    #[must_use]
    pub fn required_inputs(&self) -> Vec<RequiredInput> {
        let mut inputs: Vec<RequiredInput> = Vec::new();
        for input in self.steps.iter().flat_map(|step| &step.required_inputs) {
            if !inputs.contains(input) {
                inputs.push(*input);
            }
        }
        inputs
    }

    /// Returns the plan that resumes `journal`, or `None` unless the journal
    /// records exactly this plan's first step: the same source, target,
    /// floor, checksum, and compatibility class.
    pub(super) fn resuming(mut self, journal: MigrationJournal) -> Option<Self> {
        let first = self.steps.first()?;
        journal.records(first).then(|| {
            self.resumes = Some(journal);
            self
        })
    }
}

/// An unfinished step recorded in the store.
///
/// Its presence fences every new open until the step finishes or is
/// aborted. A step recorded as [`StepCompatibility::Online`] lets a reader
/// that already serves the step's source keep serving it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct MigrationJournal {
    from: SchemaVersion,
    to: SchemaVersion,
    compat_floor: SchemaVersion,
    #[serde(serialize_with = "serialize_checksum")]
    checksum: [u8; 32],
    compatibility: StepCompatibility,
    progress: Option<StepProgress>,
}

impl MigrationJournal {
    /// Describes a recorded blocking step with unknown progress. Returns `None`
    /// unless `from < to` and `compat_floor <= to`; an engine reports such a
    /// record as [`JournalState::Unreadable`](super::JournalState::Unreadable).
    ///
    /// A recorded step that skips a schema is still described, because it is
    /// persisted state that admission must refuse rather than an engine
    /// error: no release declares such a step, so no release can finish it.
    #[must_use]
    pub const fn new(
        from: SchemaVersion,
        to: SchemaVersion,
        compat_floor: SchemaVersion,
        checksum: [u8; 32],
    ) -> Option<Self> {
        if from.get() >= to.get() || compat_floor.get() > to.get() {
            return None;
        }
        Some(Self {
            from,
            to,
            compat_floor,
            checksum,
            compatibility: StepCompatibility::Blocking,
            progress: None,
        })
    }

    /// Adds the compatibility class the step's runner recorded from its
    /// declaration. An engine whose record carries no class leaves the
    /// default, [`StepCompatibility::Blocking`].
    #[must_use]
    pub const fn with_compatibility(mut self, compatibility: StepCompatibility) -> Self {
        self.compatibility = compatibility;
        self
    }

    /// Adds the recorded progress.
    #[must_use]
    pub const fn with_progress(mut self, progress: StepProgress) -> Self {
        self.progress = Some(progress);
        self
    }

    /// Returns the step's source schema.
    #[must_use]
    pub const fn from(self) -> SchemaVersion {
        self.from
    }

    /// Returns the step's target schema.
    #[must_use]
    pub const fn to(self) -> SchemaVersion {
        self.to
    }

    /// Returns the floor the store records when the step finishes.
    #[must_use]
    pub const fn compat_floor(self) -> SchemaVersion {
        self.compat_floor
    }

    /// Returns the checksum of the recorded step's definition.
    #[must_use]
    pub const fn checksum(self) -> [u8; 32] {
        self.checksum
    }

    /// Returns the recorded compatibility class.
    #[must_use]
    pub const fn compatibility(self) -> StepCompatibility {
        self.compatibility
    }

    /// Whether the recorded step's class permits its floor change from
    /// `header`'s floor. A recorded online step that changes the floor
    /// contradicts its own class, so no release can have written it.
    pub(super) fn permits_floor_of(self, header: StoreHeader) -> bool {
        self.compatibility
            .permits_floor(header.compat_floor(), self.compat_floor)
    }

    /// Returns the recorded progress, or `None` when it is unknown.
    #[must_use]
    pub const fn progress(self) -> Option<StepProgress> {
        self.progress
    }

    /// Whether the recorded step goes to the schema right after its source,
    /// as every declared step does.
    pub(super) const fn is_adjacent(self) -> bool {
        is_adjacent(self.from, self.to)
    }

    /// Whether the journal records exactly `step`: the same source, target,
    /// floor, checksum, and compatibility class.
    pub(super) fn records(self, step: &MigrationStep) -> bool {
        self.from == step.from
            && self.to == step.to
            && self.compat_floor == step.compat_floor
            && self.checksum == step.checksum
            && self.compatibility == step.compatibility
    }

    /// Whether the store admits `binary_schema` once the step finishes.
    pub(super) fn admits_after(self, binary_schema: SchemaVersion) -> bool {
        self.compat_floor <= binary_schema && binary_schema <= self.to
    }
}

/// Work units a step has completed out of a known, non-zero total.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct StepProgress {
    completed_units: u64,
    total_units: u64,
}

impl StepProgress {
    /// Returns the progress, or `None` unless `0 < total_units` and
    /// `completed_units <= total_units`.
    #[must_use]
    pub const fn new(completed_units: u64, total_units: u64) -> Option<Self> {
        if total_units == 0 || completed_units > total_units {
            return None;
        }
        Some(Self {
            completed_units,
            total_units,
        })
    }

    /// Returns the completed units.
    #[must_use]
    pub const fn completed_units(self) -> u64 {
        self.completed_units
    }

    /// Returns the total units.
    #[must_use]
    pub const fn total_units(self) -> u64 {
        self.total_units
    }
}

fn serialize_checksum<S: serde::Serializer>(
    checksum: &[u8; 32],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut hex = String::with_capacity(64);
    for byte in checksum {
        write!(hex, "{byte:02x}").map_err(serde::ser::Error::custom)?;
    }
    serializer.serialize_str(&hex)
}
