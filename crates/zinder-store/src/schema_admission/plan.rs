//! What a binary knows about upgrading a store, and the plans it derives.
//!
//! Every declared step is a blocking schema transition: it holds the store
//! exclusively, and readers wait until it finishes. A backfill that runs
//! under supervision on an already admitted schema is not a step and records
//! no journal here.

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

/// A quantity measured for one store, or `Unknown` when nobody measured it.
/// Unknown serializes as `null`, never becomes zero, and never changes who
/// performs a step.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Estimate {
    /// Not measured.
    Unknown,
    /// A measured upper bound.
    AtMost(u64),
}

impl Estimate {
    const fn plus(self, other: Self) -> Self {
        match (self, other) {
            (Self::AtMost(left), Self::AtMost(right)) => Self::AtMost(left.saturating_add(right)),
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
/// it: the sources it reads and the space it adds where it writes.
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

    /// Sets the space the rebuild adds, measured for this store.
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

    /// Returns the space the rebuild adds, unknown until measured.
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

    /// The measured space, or zero when unmeasured: the least the actor
    /// needs free.
    pub(super) fn measured_space_bytes(&self) -> u128 {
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
    space_bytes: Estimate,
    duration_seconds: Estimate,
    required_inputs: Vec<RequiredInput>,
}

impl MigrationStep {
    /// Declares a step from `from` to `to` that leaves the floor at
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
            space_bytes: Estimate::Unknown,
            duration_seconds: Estimate::Unknown,
            required_inputs: Vec::new(),
        })
    }

    /// Sets the added space measured for this store.
    #[must_use]
    pub const fn with_space_bytes(mut self, space_bytes: Estimate) -> Self {
        self.space_bytes = space_bytes;
        self
    }

    /// Sets the elapsed time measured for this store. It is reported as
    /// downtime and never changes who performs the step.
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
}

/// What one binary supports for one store lineage on one engine.
///
/// It holds the binary's schema (B), the floor it writes into a fresh store,
/// and its contiguous chain of adjacent steps ending at B. A derived store
/// declares its [`RebuildRequirements`] instead of steps. Each engine
/// numbers its schemas independently.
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
    /// the fresh floor. A derived store declares no steps: its writer
    /// rebuilds it, with [`RebuildRequirements::new`] until
    /// [`Self::with_rebuild_requirements`] declares measured ones.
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
                let floor_holds = earlier.compat_floor <= later.compat_floor;
                adjacent && floor_holds
            }
            _ => false,
        });
        let ends_at_binary = steps
            .last()
            .is_none_or(|last| last.to == schema && last.compat_floor == compat_floor);
        let valid = compat_floor <= schema
            && chained
            && ends_at_binary
            && (steps.is_empty() || !identity.is_derived());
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

    pub(super) const fn schema(&self) -> SchemaVersion {
        self.schema
    }

    /// The header a fresh store of this binary records.
    pub(super) const fn fresh_header(&self, network: Network) -> StoreHeader {
        StoreHeader::trusted(self.identity, network, self.schema, self.compat_floor)
    }

    /// Returns this binary's step from `source`, whether or not a plan from
    /// a store at `source` would keep that store's floor.
    pub(super) fn step_from(&self, source: SchemaVersion) -> Option<&MigrationStep> {
        self.steps.iter().find(|step| step.from == source)
    }

    /// Chains the declared steps from `source` up to this binary's schema.
    /// Returns `None` when a step is missing or the first step would lower
    /// the source's floor.
    pub(super) fn plan_from(&self, source: StoreHeader) -> Option<UpgradePlan> {
        let start = self
            .steps
            .iter()
            .position(|step| step.from == source.schema())?;
        let steps = self.steps[start..].to_vec();
        let keeps_floor = steps
            .first()
            .is_some_and(|first| first.compat_floor >= source.compat_floor());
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

    /// Returns the total added space, unknown if any step's is.
    #[must_use]
    pub fn space_bytes(&self) -> Estimate {
        self.steps.iter().fold(Estimate::AtMost(0), |total, step| {
            total.plus(step.space_bytes)
        })
    }

    /// Returns the exact sum of the measured steps' space, ignoring
    /// unmeasured ones. An unmeasured step can only add to it, so the actor
    /// needs at least this much free whatever [`Self::space_bytes`] reports.
    /// The sum is exact: at most `u16::MAX` steps of at most `u64::MAX`
    /// bytes each fit in a `u128`.
    pub(super) fn measured_space_bytes(&self) -> u128 {
        self.steps
            .iter()
            .map(|step| match step.space_bytes {
                Estimate::AtMost(bytes) => u128::from(bytes),
                Estimate::Unknown => 0,
            })
            .sum()
    }

    /// Returns the total time the store is unavailable, unknown if any
    /// step's is.
    #[must_use]
    pub fn downtime_seconds(&self) -> Estimate {
        self.steps.iter().fold(Estimate::AtMost(0), |total, step| {
            total.plus(step.duration_seconds)
        })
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
    /// floor, and checksum.
    pub(super) fn resuming(mut self, journal: MigrationJournal) -> Option<Self> {
        let first = self.steps.first()?;
        journal.records(first).then(|| {
            self.resumes = Some(journal);
            self
        })
    }
}

/// An unfinished blocking step recorded in the store. Its presence fences
/// every normal open until the step finishes or is aborted.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct MigrationJournal {
    from: SchemaVersion,
    to: SchemaVersion,
    compat_floor: SchemaVersion,
    #[serde(serialize_with = "serialize_checksum")]
    checksum: [u8; 32],
    progress: Option<StepProgress>,
}

impl MigrationJournal {
    /// Describes a recorded step with unknown progress. Returns `None`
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
            progress: None,
        })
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
    /// floor, and checksum.
    pub(super) fn records(self, step: &MigrationStep) -> bool {
        self.from == step.from
            && self.to == step.to
            && self.compat_floor == step.compat_floor
            && self.checksum == step.checksum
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
