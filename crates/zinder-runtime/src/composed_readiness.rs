//! Composition of independently owned readiness inputs.
//!
//! A runtime whose readiness depends on more than one owner (a storage,
//! serving-pair, or canonical-writer admission plus probes of its
//! dependencies) publishes each
//! owner's observation as a separate input here. One pure precedence function
//! projects the inputs onto the runtime's [`Readiness`], so no writer can erase
//! another writer's failure. Each runtime still decides which cause each of its
//! inputs reports, and whether an input gates traffic or only reports a
//! dependency the runtime serves without; this module only composes them.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use tonic_types::StatusExt as _;
use zinder_proto::{
    ZINDER_ERROR_DOMAIN,
    v1::ops::{ErrorReason, UpgradeNotDecodableDetail},
    wire::{READINESS_CAUSE_KEY, upgrade_not_decodable_refusal, upstream_tip_regressed_refusal},
};

use crate::readiness::{Readiness, ReadinessCause, ReadinessDependency, ReadinessState};

/// Named readiness input composed beside a runtime's admission state.
///
/// Declaration order is the precedence among failing inputs: when several
/// inputs refuse traffic, the earliest declared one supplies the cause. It is
/// also the order of a report's degraded dependencies.
///
/// Wire shape: the snake-case [`Self::wire_label`] on `/readyz` JSON, the
/// proto report, and the `input` label of
/// `zinder_readiness_dependency_state`.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ReadinessInput {
    /// Liveness and upstream synchronization of the admitted node source.
    NodeSource,
    /// Health of the admitted authenticated ingest-control channel.
    IngestControl,
    /// Outcome of the latest canonical secondary catch-up of a reader that
    /// serves canonical reads from its own secondary.
    CanonicalCatchup,
    /// Outcome of the latest materialized-view secondary catch-up.
    MaterializedViewCatchup,
    /// Whether the `ChainIndex` a composing runtime calls confirms the
    /// canonical tip it serves, as [`follow_wallet_upgrade_hold`] records it.
    WalletQueryTip,
}

impl ReadinessInput {
    /// Stable snake-case label used on `/readyz` JSON, the proto report, and
    /// metric label sets.
    #[must_use]
    pub const fn wire_label(self) -> &'static str {
        match self {
            Self::NodeSource => "node_source",
            Self::IngestControl => "ingest_control",
            Self::CanonicalCatchup => "canonical_catchup",
            Self::MaterializedViewCatchup => "materialized_view_catchup",
            Self::WalletQueryTip => "wallet_query_tip",
        }
    }
}

/// Readiness owner that projects an admission state and named inputs onto one
/// [`Readiness`] handle.
///
/// The admission state is the runtime's storage, serving-pair, or
/// canonical-writer readiness and carries the reported heights. An input is
/// either required, so its refusing cause closes the traffic gate, or a
/// dependency, declared with [`Self::with_dependency_inputs`], whose refusing
/// cause is reported as degraded while the runtime keeps serving. A dependency
/// passed to [`Self::holding_traffic_while_starting`] refuses traffic like a
/// required input until its first cause other than `starting`.
///
/// Precedence is fixed: shutdown first, then any input, required or
/// dependency, reporting a canonical writer's `reorg_window_exceeded` halt,
/// then a refusing admission state, then refusing required inputs and held
/// starting dependencies in [`ReadinessInput`] declaration order. Otherwise the admission state,
/// including a warning that still admits traffic, is the projection, unless
/// a reader recorded a writer held at an undecodable upgrade with
/// [`Self::publish_writer_upgrade_park`], whose `upgrade_not_decodable`
/// replaces it.
#[derive(Clone, Debug)]
pub struct ComposedReadiness {
    runtime: Readiness,
    composition: Arc<Mutex<Composition>>,
}

#[derive(Clone, Debug)]
struct Composition {
    is_shutting_down: bool,
    is_parked: bool,
    admission: ReadinessState,
    inputs: BTreeMap<ReadinessInput, ReadinessCause>,
    dependency_inputs: BTreeSet<ReadinessInput>,
    /// Dependency inputs that refuse traffic while they report `starting`.
    startup_held_inputs: BTreeSet<ReadinessInput>,
    writer_upgrade_park: Option<UpgradeNotDecodableDetail>,
    /// When an admission owner last wrote the admission state, parked or not.
    admission_written_at: Option<Instant>,
}

impl ComposedReadiness {
    /// Starts with the admission state and every required input in `starting`.
    ///
    /// An input omitted from `required_inputs` does not gate readiness until
    /// its first publication.
    #[must_use]
    pub fn new(runtime: Readiness, required_inputs: &[ReadinessInput]) -> Self {
        Self::compose(runtime, required_inputs, BTreeSet::new())
    }

    /// Starts with the admission state and every dependency input in
    /// `starting`.
    ///
    /// A dependency input reports something the runtime can serve without,
    /// such as the node behind a few node-backed methods. Its refusing cause
    /// never closes the traffic gate: the report lists it under
    /// [`ReadinessReport::degraded`](crate::ReadinessReport::degraded)
    /// instead. A canonical writer's `reorg_window_exceeded` halt is the
    /// exception, because it is the cause of the admission failures that
    /// follow it, and it refuses traffic from any input. A dependency can also
    /// refuse traffic until its first observation with
    /// [`Self::holding_traffic_while_starting`].
    #[must_use]
    pub fn with_dependency_inputs(
        runtime: Readiness,
        dependency_inputs: &[ReadinessInput],
    ) -> Self {
        Self::compose(
            runtime,
            dependency_inputs,
            dependency_inputs.iter().copied().collect(),
        )
    }

    /// Starts with the admission state and every required input in
    /// `starting`, and declares `dependency_inputs` as dependencies.
    ///
    /// A dependency input reports nothing until its first publication, so a
    /// dependency the runtime may never acquire, such as a store it attaches
    /// later, does not appear as degraded before it exists.
    #[must_use]
    pub fn with_required_and_dependency_inputs(
        runtime: Readiness,
        required_inputs: &[ReadinessInput],
        dependency_inputs: &[ReadinessInput],
    ) -> Self {
        Self::compose(
            runtime,
            required_inputs,
            dependency_inputs.iter().copied().collect(),
        )
    }

    fn compose(
        runtime: Readiness,
        starting_inputs: &[ReadinessInput],
        dependency_inputs: BTreeSet<ReadinessInput>,
    ) -> Self {
        let composed = Self {
            runtime,
            composition: Arc::new(Mutex::new(Composition {
                is_shutting_down: false,
                is_parked: false,
                admission: ReadinessState::starting(),
                inputs: starting_inputs
                    .iter()
                    .map(|input| (*input, ReadinessCause::Starting))
                    .collect(),
                dependency_inputs,
                startup_held_inputs: BTreeSet::new(),
                writer_upgrade_park: None,
                admission_written_at: None,
            })),
        };
        composed.publish_with(|_| {});
        composed
    }

    /// Refuses traffic while the dependency `input` still reports `starting`.
    ///
    /// For a dependency whose first observation prepares what traffic needs,
    /// such as the node connection behind node-backed reads. The first cause
    /// the dependency publishes other than `starting` releases the hold for
    /// the rest of the process, so one that fails at startup degrades the
    /// runtime as a later failure would instead of keeping it out of traffic.
    #[must_use]
    pub fn holding_traffic_while_starting(self, input: ReadinessInput) -> Self {
        self.publish_with(|composition| {
            let cause = composition
                .inputs
                .entry(input)
                .or_insert(ReadinessCause::Starting);
            if *cause == ReadinessCause::Starting {
                composition.startup_held_inputs.insert(input);
            }
        });
        self
    }

    /// Returns the projected handle served by `/readyz` and gRPC traffic gates.
    #[must_use]
    pub fn runtime_readiness(&self) -> Readiness {
        self.runtime.clone()
    }

    /// Replaces the admission state with the rule [`Readiness::set`] applies.
    ///
    /// The admission keeps its last ingest phase when `admission` carries
    /// none, and keeps its observed target across a warning that does not
    /// observe one.
    ///
    /// A [parked](Self::park_admission) admission ignores the write.
    pub fn publish_admission(&self, admission: ReadinessState) {
        self.publish_with(|composition| {
            composition.admission_written_at = Some(Instant::now());
            if !composition.is_parked {
                composition.admission = admission.replacing(&composition.admission);
            }
        });
    }

    /// Replaces the admission state with a terminal state that later admission
    /// writes cannot replace until the process restarts.
    ///
    /// A canonical writer parked on a reorg deeper than its window keeps
    /// serving its control plane while other workers still run; none of them
    /// may replace the halt with a recoverable cause, and the ingest phase it
    /// was parked in stays fixed. Inputs keep recording their causes, but the
    /// parked admission refuses traffic and so supplies the projection. Only
    /// shutdown and a later park replace it, and a shutdown already in
    /// progress keeps its cause. A park that must not replace another uses
    /// [`Self::park_admission_unless_parked`].
    pub fn park_admission(&self, admission: ReadinessState) {
        self.publish_with(|composition| {
            composition.admission_written_at = Some(Instant::now());
            composition.park(admission);
        });
    }

    /// Parks the admission state as [`Self::park_admission`] does unless it
    /// is already parked, and returns whether it parked.
    ///
    /// A second terminal cause never replaces the first: a canonical writer
    /// already parked on a reorg deeper than its window keeps that typed
    /// halt when ingest then finds damage in its store.
    #[must_use]
    pub fn park_admission_unless_parked(&self, admission: ReadinessState) -> bool {
        let mut parked = false;
        self.publish_with(|composition| {
            composition.admission_written_at = Some(Instant::now());
            if !composition.is_parked {
                composition.park(admission);
                parked = true;
            }
        });
        parked
    }

    /// Atomically mutates the admission state.
    ///
    /// Use when an admission write depends on fields it does not change, such
    /// as a traffic-admitting warning that a second admission owner raises
    /// and the primary owner must keep.
    ///
    /// A [parked](Self::park_admission) admission ignores the update.
    pub fn update_admission(&self, update: impl FnOnce(&mut ReadinessState)) {
        self.publish_with(|composition| {
            composition.admission_written_at = Some(Instant::now());
            if !composition.is_parked {
                update(&mut composition.admission);
            }
        });
    }

    /// Returns one input's latest published cause, whether or not it currently
    /// supplies the projected cause.
    ///
    /// A refusing admission state or shutdown hides every required input from
    /// [`Self::runtime_readiness`]; this accessor still reports the input, so
    /// a status surface can expose a dependency observation independently of
    /// the admission state.
    #[must_use]
    pub fn input_cause(&self, input: ReadinessInput) -> Option<ReadinessCause> {
        self.composition.lock().inputs.get(&input).cloned()
    }

    /// Returns the admission state as it was last published.
    ///
    /// Shutdown and refusing required inputs replace the cause and clear the
    /// target height of [`Self::runtime_readiness`]; this accessor still
    /// reports both, such as the node tip a canonical writer follows while
    /// its node-health probe reports not ready, or a follower's
    /// `node_unavailable` during a shutdown drain. It reads them under one
    /// lock, so the cause and target belong to the same publication.
    #[must_use]
    pub fn admission_state(&self) -> ReadinessState {
        self.composition.lock().admission.clone()
    }

    /// Returns the admission state with the time an admission owner last
    /// wrote it, read under one lock.
    ///
    /// A canonical writer writes its admission after every node observation,
    /// so the time dates its latest observation. A parked admission ignores
    /// later writes but still records their time. The time is `None` before
    /// the first write.
    #[must_use]
    pub fn admission_observation(&self) -> (ReadinessState, Option<Instant>) {
        let composition = self.composition.lock();
        (
            composition.admission.clone(),
            composition.admission_written_at,
        )
    }

    /// Replaces one input's latest cause.
    pub fn publish_input(&self, input: ReadinessInput, cause: ReadinessCause) {
        self.publish_with(|composition| composition.record_input(input, cause));
    }

    /// Reports a failed writer observation without clearing a recorded reorg halt.
    ///
    /// Only a successful refresh can establish that the writer cleared the halt.
    pub fn publish_input_unless_writer_halted(&self, input: ReadinessInput, cause: ReadinessCause) {
        self.publish_with(|composition| {
            if !matches!(
                composition.inputs.get(&input),
                Some(ReadinessCause::ReorgWindowExceeded { .. })
            ) {
                composition.record_input(input, cause);
            }
        });
    }

    /// Irreversibly drains readiness before graceful task and server shutdown.
    pub fn publish_shutting_down(&self) {
        self.publish_with(|composition| composition.is_shutting_down = true);
    }

    /// Records the block the canonical writer holds below because it cannot
    /// decode it, or `None` once the writer no longer holds.
    ///
    /// The canonical writer records its own hold here, and a reader records
    /// every writer report it accepts. The record is independent of the
    /// admission state, so a node outage or a sync wait during the hold does
    /// not clear it. The runtime publishes the record as
    /// [`ReadinessReport::upgrade_hold`](crate::ReadinessReport::upgrade_hold)
    /// in the same update as the projected cause, whatever that cause is, so
    /// request gates and open streams read the hold from it. While an
    /// admission state that admits traffic projects, the recorded block also
    /// replaces its cause with `upgrade_not_decodable`, so the runtime keeps
    /// serving its chain view but its tip-dependent calls refuse. A refusing
    /// admission or input still supplies the projected cause.
    pub fn publish_writer_upgrade_park(&self, park: Option<UpgradeNotDecodableDetail>) {
        self.publish_with(|composition| composition.writer_upgrade_park = park);
    }

    /// Replaces the admission state as [`Self::publish_admission`] does and
    /// records `park` as [`Self::publish_writer_upgrade_park`] does, in one
    /// publication.
    ///
    /// A reader that learns a refusal and the end of a hold from the same
    /// writer status uses it, so no projection between the two writes admits
    /// traffic with the admission state the hold replaced.
    pub fn publish_admission_and_writer_upgrade_park(
        &self,
        admission: ReadinessState,
        park: Option<UpgradeNotDecodableDetail>,
    ) {
        self.update_admission_and_writer_upgrade_park(
            |current| *current = admission.replacing(current),
            park,
        );
    }

    /// Mutates the admission state and records the writer's hold in one publication.
    pub fn update_admission_and_writer_upgrade_park(
        &self,
        update: impl FnOnce(&mut ReadinessState),
        park: Option<UpgradeNotDecodableDetail>,
    ) {
        self.publish_with(|composition| {
            composition.admission_written_at = Some(Instant::now());
            if !composition.is_parked {
                update(&mut composition.admission);
            }
            composition.writer_upgrade_park = park;
        });
    }

    /// Replaces one input's latest cause as [`Self::publish_input`] does and
    /// records `park` as [`Self::publish_writer_upgrade_park`] does, in one
    /// publication.
    ///
    /// A reader that learns a refusing input cause and a hold from the same
    /// observation uses it, so the refusal reaches request gates no later
    /// than the hold.
    pub fn publish_input_and_writer_upgrade_park(
        &self,
        input: ReadinessInput,
        cause: ReadinessCause,
        park: Option<UpgradeNotDecodableDetail>,
    ) {
        self.publish_with(|composition| {
            composition.record_input(input, cause);
            composition.writer_upgrade_park = park;
        });
    }

    fn finish_wallet_tip_startup_without_confirmation(&self) {
        self.publish_with(|composition| {
            let input = ReadinessInput::WalletQueryTip;
            if !composition.dependency_inputs.contains(&input)
                && composition.inputs.get(&input) == Some(&ReadinessCause::Starting)
            {
                composition.inputs.remove(&input);
            }
        });
    }

    /// Returns the block last recorded with
    /// [`Self::publish_writer_upgrade_park`], whatever the admission state.
    #[must_use]
    pub fn writer_upgrade_park(&self) -> Option<UpgradeNotDecodableDetail> {
        self.composition.lock().writer_upgrade_park
    }

    #[allow(
        clippy::significant_drop_tightening,
        reason = "the composition lock must cover runtime publication so a stale projection cannot overtake a concurrent failure"
    )]
    fn publish_with(&self, update: impl FnOnce(&mut Composition)) {
        let mut composition = self.composition.lock();
        update(&mut composition);
        let projected = project(&composition);
        self.runtime.publish_composition(
            projected,
            dependencies(&composition),
            composition.writer_upgrade_park,
        );
    }
}

impl Composition {
    /// Records `input`'s latest cause; any cause other than `starting` ends
    /// its startup hold for good.
    fn record_input(&mut self, input: ReadinessInput, cause: ReadinessCause) {
        if cause != ReadinessCause::Starting {
            self.startup_held_inputs.remove(&input);
        }
        self.inputs.insert(input, cause);
    }

    /// Whether `input`, reporting `cause`, closes the traffic gate.
    fn gates_traffic(&self, input: ReadinessInput, cause: &ReadinessCause) -> bool {
        let held = !self.dependency_inputs.contains(&input)
            || (*cause == ReadinessCause::Starting && self.startup_held_inputs.contains(&input));
        held && !cause.permits_traffic()
    }

    /// Replaces the admission with the terminal `admission`, keeping the last
    /// ingest phase when `admission` carries none.
    fn park(&mut self, admission: ReadinessState) {
        let phase = admission.phase.or(self.admission.phase);
        self.admission = admission;
        self.admission.phase = phase;
        self.is_parked = true;
    }
}

fn project(composition: &Composition) -> ReadinessState {
    let mut projected = composition.admission.clone();
    let overriding_cause = if composition.is_shutting_down {
        Some(ReadinessCause::ShuttingDown)
    } else if let Some(halt) = composition
        .inputs
        .values()
        .find(|cause| cause.reorg_window_exceeded_detail().is_some())
    {
        // A parked canonical writer is the root cause of the admission
        // failures that follow it, so its typed halt wins over them.
        Some(halt.clone())
    } else if !composition.admission.cause.permits_traffic() {
        None
    } else {
        composition
            .inputs
            .iter()
            .find(|(input, cause)| composition.gates_traffic(**input, cause))
            .map(|(_, cause)| cause.clone())
    };
    if let Some(cause) = overriding_cause {
        projected.target_height = cause
            .upstream_tip_regressed_detail()
            .map(|detail| detail.observed_tip_height);
        projected.cause = cause;
    } else if let Some(park) = composition.writer_upgrade_park
        && projected.cause.permits_traffic()
    {
        projected.cause = ReadinessCause::upgrade_not_decodable(park);
    }
    projected
}

/// Returns every dependency input's latest cause in declaration order.
fn dependencies(composition: &Composition) -> Vec<ReadinessDependency> {
    composition
        .inputs
        .iter()
        .filter(|(input, _)| composition.dependency_inputs.contains(input))
        .map(|(input, cause)| ReadinessDependency {
            input: *input,
            cause: cause.clone(),
        })
        .collect()
}

/// How often [`follow_wallet_upgrade_hold`] asks the composed `ChainIndex`
/// for its visible tip.
pub const WALLET_UPGRADE_HOLD_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Records on `readiness`, until `stopping` is cancelled, whether the
/// canonical writer behind a `ChainIndex` this runtime composes holds below
/// a block it cannot decode.
///
/// A runtime that reads its chain through another runtime's `ChainIndex`,
/// such as the Explorer or the Cipherscan adapter, learns the hold from the
/// service it calls. Every `poll_interval`, `visible_tip` asks for the
/// unpinned visible tip. A refusal with readiness cause
/// `upgrade_not_decodable` records the held block, and an answer clears it.
///
/// A refusal with readiness cause `canonical_tip_unconfirmed`, which a held
/// writer reports once its node abandons the stored tip, sets the
/// [`ReadinessInput::WalletQueryTip`] input to that cause and keeps the
/// recorded block. An answer or an `upgrade_not_decodable` refusal sets it
/// back to `ready`, in the same publication that records the hold. A runtime
/// that serves its own copy of the chain leaves the input required, so it
/// refuses traffic while the tip is unconfirmed, and a runtime that forwards
/// every call declares it a dependency.
///
/// An inconclusive probe leaves the writer's recorded status alone. If a
/// required input is still starting, a failure or no answer within
/// `poll_interval` ends the startup wait without recording a confirmation.
pub async fn follow_wallet_upgrade_hold<Probe, Answer>(
    readiness: ComposedReadiness,
    poll_interval: Duration,
    stopping: CancellationToken,
    mut visible_tip: Probe,
) where
    Probe: FnMut() -> Answer,
    Answer: Future<Output = Result<(), Status>>,
{
    loop {
        let answer = tokio::select! {
            () = stopping.cancelled() => return,
            answer = tokio::time::timeout(poll_interval, visible_tip()) => answer,
        };
        match answer {
            Ok(Ok(())) => readiness.publish_input_and_writer_upgrade_park(
                ReadinessInput::WalletQueryTip,
                ReadinessCause::Ready,
                None,
            ),
            Ok(Err(status)) => {
                if let Some(park) = upgrade_not_decodable_refusal(&status) {
                    readiness.publish_input_and_writer_upgrade_park(
                        ReadinessInput::WalletQueryTip,
                        ReadinessCause::Ready,
                        Some(park),
                    );
                } else if let Some(regression) = upstream_tip_regressed_refusal(&status) {
                    readiness.publish_input(
                        ReadinessInput::WalletQueryTip,
                        ReadinessCause::upstream_tip_regressed(regression),
                    );
                } else if refuses_with_unconfirmed_tip(&status) {
                    readiness.publish_input(
                        ReadinessInput::WalletQueryTip,
                        ReadinessCause::CanonicalTipUnconfirmed,
                    );
                } else {
                    readiness.finish_wallet_tip_startup_without_confirmation();
                }
            }
            Err(_elapsed) => readiness.finish_wallet_tip_startup_without_confirmation(),
        }
        tokio::select! {
            () = stopping.cancelled() => return,
            () = tokio::time::sleep(poll_interval) => {}
        }
    }
}

/// Whether `status` is a `SERVICE_NOT_READY` refusal whose readiness cause is
/// `canonical_tip_unconfirmed`.
fn refuses_with_unconfirmed_tip(status: &Status) -> bool {
    status
        .get_error_details()
        .error_info()
        .is_some_and(|error_info| {
            error_info.domain == ZINDER_ERROR_DOMAIN
                && error_info.reason == ErrorReason::ServiceNotReady.as_str_name()
                && error_info
                    .metadata
                    .get(READINESS_CAUSE_KEY)
                    .map(String::as_str)
                    == Some(ReadinessCause::CanonicalTipUnconfirmed.metric_label())
        })
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use super::*;
    use crate::readiness::NodeUnavailableDetail;

    fn node_unavailable() -> ReadinessCause {
        ReadinessCause::NodeUnavailable(NodeUnavailableDetail::first_iteration(
            "node_unreachable",
            "test outage",
        ))
    }

    const fn writer_halt() -> ReadinessCause {
        ReadinessCause::ReorgWindowExceeded {
            depth: 1_001,
            configured: 1_000,
            covered: Some(1_000),
        }
    }

    const fn stale_pair() -> ReadinessCause {
        ReadinessCause::ServingPairStale {
            lag_chain_epochs: 2,
            staleness_seconds: 5,
        }
    }

    /// One precedence case: name, shutdown flag, admission cause, inputs, expected cause.
    type PrecedenceCase = (
        &'static str,
        bool,
        ReadinessCause,
        Vec<(ReadinessInput, ReadinessCause)>,
        ReadinessCause,
    );

    #[allow(
        clippy::too_many_lines,
        reason = "the precedence table reads as one auditable contract"
    )]
    fn precedence_cases() -> Vec<PrecedenceCase> {
        use ReadinessCause::{
            IngestControlUnavailable as IngestDown, Ready, SchemaMismatch, ShuttingDown, Starting,
            StorageUnavailable,
        };
        use ReadinessInput::{IngestControl as Ingest, MaterializedViewCatchup as Catchup};
        let node = ReadinessInput::NodeSource;
        vec![
            (
                "all ready",
                false,
                Ready,
                vec![(node, Ready), (Ingest, Ready)],
                Ready,
            ),
            ("no inputs", false, Ready, vec![], Ready),
            (
                "shutdown beats ready",
                true,
                Ready,
                vec![(node, Ready)],
                ShuttingDown,
            ),
            (
                "shutdown beats admission",
                true,
                SchemaMismatch,
                vec![],
                ShuttingDown,
            ),
            (
                "admission beats inputs",
                false,
                SchemaMismatch,
                vec![(Ingest, IngestDown)],
                SchemaMismatch,
            ),
            (
                "starting admission beats inputs",
                false,
                Starting,
                vec![(node, node_unavailable())],
                Starting,
            ),
            (
                "failing input beats ready",
                false,
                Ready,
                vec![(node, Ready), (Ingest, IngestDown)],
                IngestDown,
            ),
            (
                "failing input beats warning",
                false,
                stale_pair(),
                vec![(node, node_unavailable())],
                node_unavailable(),
            ),
            (
                "earliest declared input wins",
                false,
                Ready,
                vec![
                    (Catchup, StorageUnavailable),
                    (Ingest, IngestDown),
                    (node, Starting),
                ],
                Starting,
            ),
            (
                "later input fails alone",
                false,
                Ready,
                vec![(node, Ready), (Catchup, SchemaMismatch)],
                SchemaMismatch,
            ),
            (
                "warning survives ready inputs",
                false,
                stale_pair(),
                vec![(node, Ready)],
                stale_pair(),
            ),
            (
                "input writer halt beats refusing admission",
                false,
                ReadinessCause::WriterStatusUnavailable,
                vec![(node, node_unavailable()), (Ingest, writer_halt())],
                writer_halt(),
            ),
            (
                "shutdown beats input writer halt",
                true,
                SchemaMismatch,
                vec![(Ingest, writer_halt())],
                ShuttingDown,
            ),
        ]
    }

    #[test]
    fn projection_applies_fixed_precedence() {
        for (name, is_shutting_down, admission_cause, inputs, expected) in precedence_cases() {
            let mut admission = ReadinessState::ready_with_target(Some(10), Some(12));
            admission.cause = admission_cause;
            let composition = Composition {
                is_shutting_down,
                is_parked: false,
                admission,
                admission_written_at: None,
                inputs: inputs.into_iter().collect(),
                dependency_inputs: BTreeSet::new(),
                startup_held_inputs: BTreeSet::new(),
                writer_upgrade_park: None,
            };
            assert_eq!(project(&composition).cause, expected, "case: {name}");
        }
    }

    /// One dependency case: name, shutdown flag, admission cause, inputs,
    /// expected cause, expected degraded inputs. Node source and ingest
    /// control are dependencies; materialized-view catch-up stays required.
    type DependencyCase = (
        &'static str,
        bool,
        ReadinessCause,
        Vec<(ReadinessInput, ReadinessCause)>,
        ReadinessCause,
        Vec<ReadinessInput>,
    );

    #[allow(
        clippy::too_many_lines,
        reason = "the dependency precedence table reads as one auditable contract"
    )]
    fn dependency_cases() -> Vec<DependencyCase> {
        use ReadinessCause::{
            IngestControlUnavailable as IngestDown, Ready, SchemaMismatch, ShuttingDown, Starting,
            StorageUnavailable,
        };
        use ReadinessInput::{IngestControl as Ingest, MaterializedViewCatchup as Catchup};
        let node = ReadinessInput::NodeSource;
        vec![
            (
                "healthy dependencies are not degraded",
                false,
                Ready,
                vec![(node, Ready), (Ingest, Ready)],
                Ready,
                vec![],
            ),
            (
                "failing dependency leaves ready admitting",
                false,
                Ready,
                vec![(node, node_unavailable()), (Ingest, Ready)],
                Ready,
                vec![node],
            ),
            (
                "failing dependency leaves a warning admitting",
                false,
                stale_pair(),
                vec![(node, Starting), (Ingest, IngestDown)],
                stale_pair(),
                vec![node, Ingest],
            ),
            (
                "refusing admission keeps dependencies reported",
                false,
                SchemaMismatch,
                vec![(node, node_unavailable())],
                SchemaMismatch,
                vec![node],
            ),
            (
                "dependency writer halt still refuses",
                false,
                Ready,
                vec![(node, Ready), (Ingest, writer_halt())],
                writer_halt(),
                vec![],
            ),
            (
                "dependency writer halt beats refusing admission",
                false,
                ReadinessCause::WriterStatusUnavailable,
                vec![(node, node_unavailable()), (Ingest, writer_halt())],
                writer_halt(),
                vec![node],
            ),
            (
                "required input gates beside dependencies",
                false,
                Ready,
                vec![(node, node_unavailable()), (Catchup, StorageUnavailable)],
                StorageUnavailable,
                vec![node],
            ),
            (
                "shutdown keeps dependencies reported",
                true,
                Ready,
                vec![(node, Starting)],
                ShuttingDown,
                vec![node],
            ),
        ]
    }

    #[test]
    fn dependencies_report_degradation_without_refusing_traffic() {
        for (name, is_shutting_down, admission_cause, inputs, expected, expected_degraded) in
            dependency_cases()
        {
            let mut admission = ReadinessState::ready(Some(10));
            admission.cause = admission_cause;
            let composition = Composition {
                is_shutting_down,
                is_parked: false,
                admission,
                admission_written_at: None,
                inputs: inputs.into_iter().collect(),
                dependency_inputs: BTreeSet::from([
                    ReadinessInput::NodeSource,
                    ReadinessInput::IngestControl,
                ]),
                startup_held_inputs: BTreeSet::new(),
                writer_upgrade_park: None,
            };
            assert_eq!(project(&composition).cause, expected, "case: {name}");
            let degraded = dependencies(&composition)
                .into_iter()
                .filter(ReadinessDependency::is_degraded)
                .map(|dependency| dependency.input)
                .collect::<Vec<_>>();
            assert_eq!(degraded, expected_degraded, "case: {name}");
        }
    }

    #[test]
    fn dependency_inputs_start_degraded_and_never_close_the_traffic_gate()
    -> Result<(), tonic::Status> {
        use tonic::service::Interceptor as _;

        let runtime = Readiness::default();
        let composed = ComposedReadiness::with_dependency_inputs(
            runtime.clone(),
            &[ReadinessInput::NodeSource, ReadinessInput::IngestControl],
        );
        let mut traffic_gate = crate::TrafficReadinessInterceptor::new(runtime.clone());
        let starting = runtime.report();
        assert_eq!(starting.cause, ReadinessCause::Starting);
        assert_eq!(starting.degraded.len(), 2);

        composed.publish_admission(ReadinessState::ready(Some(5)));
        let report = runtime.report();
        assert!(report.is_ready);
        assert_eq!(
            report.degraded,
            vec![
                ReadinessDependency {
                    input: ReadinessInput::NodeSource,
                    cause: ReadinessCause::Starting,
                },
                ReadinessDependency {
                    input: ReadinessInput::IngestControl,
                    cause: ReadinessCause::Starting,
                },
            ]
        );
        traffic_gate.call(tonic::Request::new(()))?;

        composed.publish_input(ReadinessInput::NodeSource, node_unavailable());
        composed.publish_input(
            ReadinessInput::IngestControl,
            ReadinessCause::IngestControlUnavailable,
        );
        let report = runtime.report();
        assert!(report.is_ready);
        assert_eq!(report.current_height, Some(5));
        assert_eq!(report.target_height, Some(5));
        assert_eq!(report.degraded.len(), 2);
        traffic_gate.call(tonic::Request::new(()))?;

        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        assert_eq!(
            runtime.report().degraded,
            vec![ReadinessDependency {
                input: ReadinessInput::IngestControl,
                cause: ReadinessCause::IngestControlUnavailable,
            }]
        );
        composed.publish_input(ReadinessInput::IngestControl, ReadinessCause::Ready);
        assert_eq!(runtime.report().degraded, []);
        assert_eq!(
            composed.input_cause(ReadinessInput::IngestControl),
            Some(ReadinessCause::Ready)
        );

        composed.publish_input(ReadinessInput::IngestControl, writer_halt());
        let halted = runtime.report();
        assert!(!halted.is_ready);
        assert_eq!(halted.cause, writer_halt());
        assert_eq!(halted.degraded, []);
        Ok(())
    }

    #[test]
    fn a_held_dependency_refuses_traffic_until_its_first_cause() {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::with_dependency_inputs(
            runtime.clone(),
            &[ReadinessInput::NodeSource, ReadinessInput::IngestControl],
        )
        .holding_traffic_while_starting(ReadinessInput::NodeSource);
        composed.publish_admission(ReadinessState::ready(Some(5)));
        let warming = runtime.report();
        assert!(!warming.is_ready);
        assert_eq!(warming.cause, ReadinessCause::Starting);
        assert_eq!(warming.degraded.len(), 2);

        // A failed first observation releases the hold and degrades instead.
        composed.publish_input(ReadinessInput::NodeSource, node_unavailable());
        let degraded = runtime.report();
        assert!(degraded.is_ready);
        assert_eq!(degraded.current_height, Some(5));
        assert_eq!(
            degraded.degraded.first(),
            Some(&ReadinessDependency {
                input: ReadinessInput::NodeSource,
                cause: node_unavailable(),
            })
        );

        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        assert!(runtime.report().is_ready);

        // The hold applies only at startup.
        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Starting);
        assert!(runtime.report().is_ready);
    }

    #[test]
    fn a_held_dependency_refuses_traffic_before_its_first_publication() {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::with_required_and_dependency_inputs(
            runtime.clone(),
            &[],
            &[ReadinessInput::NodeSource],
        )
        .holding_traffic_while_starting(ReadinessInput::NodeSource);
        composed.publish_admission(ReadinessState::ready(Some(5)));
        assert_eq!(runtime.report().cause, ReadinessCause::Starting);

        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        assert!(runtime.report().is_ready);
    }

    #[test]
    fn projection_keeps_admission_heights_and_clears_target_on_override() {
        let ready_admission = ReadinessState::ready_with_target(Some(10), Some(12));
        let mut composition = Composition {
            is_shutting_down: false,
            is_parked: false,
            admission: ready_admission.clone(),
            admission_written_at: None,
            inputs: BTreeMap::from([(ReadinessInput::NodeSource, ReadinessCause::Ready)]),
            dependency_inputs: BTreeSet::new(),
            startup_held_inputs: BTreeSet::new(),
            writer_upgrade_park: None,
        };
        assert_eq!(project(&composition), ready_admission);

        composition
            .inputs
            .insert(ReadinessInput::NodeSource, node_unavailable());
        let projected = project(&composition);
        assert_eq!(projected.current_height, Some(10));
        assert_eq!(projected.target_height, None);

        composition.admission = ReadinessState::syncing(Some(2), Some(10), Some(12));
        assert_eq!(project(&composition), composition.admission);

        composition.is_shutting_down = true;
        let projected = project(&composition);
        assert_eq!(projected.cause, ReadinessCause::ShuttingDown);
        assert_eq!(projected.current_height, Some(10));
        assert_eq!(projected.target_height, None);
    }

    #[test]
    fn required_inputs_gate_until_published_and_shutdown_is_irreversible() {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[ReadinessInput::NodeSource]);
        composed.publish_admission(ReadinessState::ready(Some(5)));
        assert_eq!(runtime.report().cause, ReadinessCause::Starting);

        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        assert!(runtime.report().is_ready);

        composed.publish_input(
            ReadinessInput::MaterializedViewCatchup,
            ReadinessCause::StorageUnavailable,
        );
        assert_eq!(runtime.report().cause, ReadinessCause::StorageUnavailable);
        composed.publish_input(
            ReadinessInput::MaterializedViewCatchup,
            ReadinessCause::Ready,
        );
        assert!(runtime.report().is_ready);

        composed.publish_shutting_down();
        composed.publish_admission(ReadinessState::ready(Some(6)));
        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        assert_eq!(runtime.report().cause, ReadinessCause::ShuttingDown);
    }

    #[test]
    fn a_writer_upgrade_park_replaces_only_a_cause_that_admits_traffic() {
        let park = UpgradeNotDecodableDetail {
            height: 12,
            consensus_branch_id: 0xFFFF_FFF0,
            transaction_version: None,
        };
        let held = ReadinessCause::upgrade_not_decodable(park);
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[ReadinessInput::NodeSource]);
        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        composed.publish_admission(ReadinessState::ready(Some(11)));
        composed.publish_writer_upgrade_park(Some(park));
        let report = runtime.report();
        assert_eq!(report.cause, held);
        assert!(report.is_ready);
        assert_eq!(report.current_height, Some(11));

        composed.update_admission(|admission| admission.cause = stale_pair());
        assert_eq!(runtime.report().cause, held);

        composed.publish_admission(ReadinessState::not_ready(
            ReadinessCause::CanonicalTipUnconfirmed,
        ));
        assert_eq!(
            runtime.report().cause,
            ReadinessCause::CanonicalTipUnconfirmed
        );
        composed.publish_admission(ReadinessState::ready(Some(11)));
        composed.publish_input(ReadinessInput::NodeSource, node_unavailable());
        assert_eq!(runtime.report().cause, node_unavailable());
        // The record outlives a refusing cause that hides it.
        assert_eq!(composed.writer_upgrade_park(), Some(park));

        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        assert_eq!(runtime.report().cause, held);
        composed.publish_writer_upgrade_park(None);
        assert_eq!(runtime.report().cause, ReadinessCause::Ready);
        assert_eq!(composed.writer_upgrade_park(), None);
    }

    /// A composing runtime records the hold its `ChainIndex` refuses with,
    /// including the refused transaction version, keeps it through an
    /// unrelated failure, and clears it on an answer.
    #[tokio::test(start_paused = true)]
    async fn a_composing_runtime_follows_the_hold_of_the_wallet_query_it_calls() {
        let park = UpgradeNotDecodableDetail {
            height: 12,
            consensus_branch_id: 0x42e1_3092,
            transaction_version: Some(7),
        };
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(None));
        let answers = Arc::new(Mutex::new(vec![
            Ok(()),
            Err(Status::unavailable("the wallet query is restarting")),
            Err(crate::not_ready_status(
                &ReadinessCause::upgrade_not_decodable(park),
            )),
        ]));
        let stopping = CancellationToken::new();
        let follower = tokio::spawn(follow_wallet_upgrade_hold(
            composed.clone(),
            WALLET_UPGRADE_HOLD_POLL_INTERVAL,
            stopping.clone(),
            move || {
                let answer = answers.lock().pop().unwrap_or(Ok(()));
                async move { answer }
            },
        ));
        tokio::task::yield_now().await;
        assert_eq!(composed.writer_upgrade_park(), Some(park));
        let report = runtime.report();
        assert!(report.is_ready);
        assert_eq!(report.upgrade_hold, Some(park));
        assert_eq!(
            serde_json::to_value(&report)
                .map_err(|error| error.to_string())
                .map(|rendered| rendered["upgrade_hold"]["transaction_version"].clone()),
            Ok(serde_json::json!(7))
        );
        tokio::time::sleep(WALLET_UPGRADE_HOLD_POLL_INTERVAL).await;
        tokio::task::yield_now().await;
        assert_eq!(composed.writer_upgrade_park(), Some(park));
        tokio::time::sleep(WALLET_UPGRADE_HOLD_POLL_INTERVAL).await;
        tokio::task::yield_now().await;
        assert_eq!(composed.writer_upgrade_park(), None);
        assert_eq!(runtime.report().cause, ReadinessCause::Ready);
        stopping.cancel();
        assert!(follower.await.is_ok());
    }

    /// A runtime serving its own chain copy refuses while its `ChainIndex`
    /// reports the held writer's tip unconfirmed.
    ///
    /// It keeps the hold through that refusal and an unrelated failure, and
    /// admits again once the `ChainIndex` confirms the tip. A runtime that
    /// forwards every call reports the same input as degraded.
    #[tokio::test(start_paused = true)]
    async fn an_unconfirmed_wallet_query_tip_refuses_until_the_wallet_query_confirms_it() {
        let park = UpgradeNotDecodableDetail {
            height: 12,
            consensus_branch_id: 0xFFFF_FFF0,
            transaction_version: None,
        };
        let held = ReadinessCause::upgrade_not_decodable(park);
        let unconfirmed = ReadinessCause::CanonicalTipUnconfirmed;
        let serving = Readiness::default();
        let forwarding = Readiness::default();
        let compositions = [
            ComposedReadiness::new(serving.clone(), &[]),
            ComposedReadiness::with_required_and_dependency_inputs(
                forwarding.clone(),
                &[],
                &[ReadinessInput::WalletQueryTip],
            ),
        ];
        let stopping = CancellationToken::new();
        let followers = compositions.clone().map(|composed| {
            composed.publish_admission(ReadinessState::ready(None));
            spawn_scripted_follower(
                composed,
                &stopping,
                vec![
                    Ok(()),
                    Err(crate::not_ready_status(&held)),
                    Err(Status::unavailable("the wallet query is restarting")),
                    Err(crate::not_ready_status(&unconfirmed)),
                    Err(crate::not_ready_status(&held)),
                ],
            )
        });
        let unconfirmed_tip = vec![ReadinessDependency {
            input: ReadinessInput::WalletQueryTip,
            cause: unconfirmed.clone(),
        }];

        for (step, (recorded, serving_cause, degraded)) in [
            (Some(park), held.clone(), Vec::new()),
            (Some(park), unconfirmed.clone(), unconfirmed_tip.clone()),
            (Some(park), unconfirmed.clone(), unconfirmed_tip),
            (Some(park), held.clone(), Vec::new()),
            (None, ReadinessCause::Ready, Vec::new()),
        ]
        .into_iter()
        .enumerate()
        {
            tokio::task::yield_now().await;
            for composed in &compositions {
                assert_eq!(composed.writer_upgrade_park(), recorded, "step {step}");
            }
            let report = serving.report();
            assert_eq!(report.cause, serving_cause, "step {step}");
            assert_eq!(
                report.is_ready,
                serving_cause.permits_traffic(),
                "step {step}"
            );
            let report = forwarding.report();
            assert!(report.is_ready, "step {step}");
            assert_eq!(
                report.cause,
                if recorded.is_some() {
                    held.clone()
                } else {
                    ReadinessCause::Ready
                },
                "step {step}"
            );
            assert_eq!(report.degraded, degraded, "step {step}");
            tokio::time::sleep(WALLET_UPGRADE_HOLD_POLL_INTERVAL).await;
        }
        stopping.cancel();
        for follower in followers {
            assert!(follower.await.is_ok());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_inconclusive_first_wallet_tip_probe_ends_the_startup_wait() {
        for times_out in [false, true] {
            let runtime = Readiness::default();
            let composed =
                ComposedReadiness::new(runtime.clone(), &[ReadinessInput::WalletQueryTip]);
            composed.publish_admission(ReadinessState::ready(None));
            assert_eq!(runtime.report().cause, ReadinessCause::Starting);

            let stopping = CancellationToken::new();
            let follower = tokio::spawn(follow_wallet_upgrade_hold(
                composed.clone(),
                WALLET_UPGRADE_HOLD_POLL_INTERVAL,
                stopping.clone(),
                move || async move {
                    if times_out {
                        std::future::pending().await
                    } else {
                        Err(Status::unavailable("ChainIndex is unreachable"))
                    }
                },
            ));
            tokio::task::yield_now().await;
            if times_out {
                assert_eq!(runtime.report().cause, ReadinessCause::Starting);
                tokio::time::sleep(WALLET_UPGRADE_HOLD_POLL_INTERVAL).await;
                tokio::task::yield_now().await;
            }
            assert!(runtime.report().is_ready);
            assert_eq!(composed.input_cause(ReadinessInput::WalletQueryTip), None);
            assert_eq!(composed.writer_upgrade_park(), None);

            stopping.cancel();
            assert!(follower.await.is_ok());
        }
    }

    /// Follows a `ChainIndex` that gives `answers` from the last.
    fn spawn_scripted_follower(
        composed: ComposedReadiness,
        stopping: &CancellationToken,
        answers: Vec<Result<(), Status>>,
    ) -> tokio::task::JoinHandle<()> {
        let answers = Arc::new(Mutex::new(answers));
        tokio::spawn(follow_wallet_upgrade_hold(
            composed,
            WALLET_UPGRADE_HOLD_POLL_INTERVAL,
            stopping.clone(),
            move || {
                let answer = answers.lock().pop().unwrap_or(Ok(()));
                async move { answer }
            },
        ))
    }

    #[test]
    fn input_cause_reports_an_input_hidden_by_a_refusing_admission() {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[ReadinessInput::IngestControl]);
        assert_eq!(
            composed.input_cause(ReadinessInput::IngestControl),
            Some(ReadinessCause::Starting)
        );
        assert_eq!(composed.input_cause(ReadinessInput::NodeSource), None);

        composed.publish_admission(ReadinessState::syncing(Some(2), Some(10), Some(12)));
        composed.publish_input(ReadinessInput::NodeSource, node_unavailable());
        assert!(matches!(
            runtime.report().cause,
            ReadinessCause::Syncing { .. }
        ));
        assert_eq!(
            composed.input_cause(ReadinessInput::NodeSource),
            Some(node_unavailable())
        );
    }

    #[test]
    fn admission_writes_keep_phase_and_warning_target_through_input_overrides() {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[]);
        composed.publish_admission(
            ReadinessState::ready_with_target(Some(90), Some(100))
                .with_phase(crate::IngestPhase::FollowingTip),
        );
        composed.update_admission(|admission| {
            admission.cause = ReadinessCause::CursorAtRisk {
                oldest_retained_age_hours: 25,
                retention_hours: 168,
            };
        });
        composed.publish_input(ReadinessInput::NodeSource, node_unavailable());
        assert_eq!(runtime.report().target_height, None);

        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        let report = runtime.report();
        assert!(matches!(report.cause, ReadinessCause::CursorAtRisk { .. }));
        assert_eq!(report.target_height, Some(100));
        assert_eq!(report.phase, Some(crate::IngestPhase::FollowingTip));

        composed.publish_admission(ReadinessState::syncing(Some(3), Some(97), Some(100)));
        let report = runtime.report();
        assert!(matches!(report.cause, ReadinessCause::Syncing { .. }));
        assert_eq!(report.phase, Some(crate::IngestPhase::FollowingTip));
    }

    #[test]
    fn parked_admission_keeps_its_halt_and_phase_until_shutdown() {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(Some(10)));
        composed.park_admission(
            ReadinessState::reorg_window_exceeded(1_001, 1_000, Some(1_000), Some(10))
                .with_phase(crate::IngestPhase::FollowingTip),
        );

        composed.publish_admission(ReadinessState::ready(Some(11)));
        composed.update_admission(|admission| {
            admission.cause = ReadinessCause::Ready;
            admission.phase = Some(crate::IngestPhase::BulkCatchup);
        });
        composed.publish_input(ReadinessInput::NodeSource, node_unavailable());
        composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        let report = runtime.report();
        assert!(!report.is_ready);
        assert!(matches!(
            report.cause,
            ReadinessCause::ReorgWindowExceeded {
                depth: 1_001,
                configured: 1_000,
                ..
            }
        ));
        assert_eq!(report.current_height, Some(10));
        assert_eq!(report.phase, Some(crate::IngestPhase::FollowingTip));

        composed.publish_shutting_down();
        assert_eq!(runtime.report().cause, ReadinessCause::ShuttingDown);
    }

    #[test]
    fn a_park_that_must_not_replace_another_keeps_the_first_halt() {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(Some(10)));
        composed.park_admission(ReadinessState::reorg_window_exceeded(
            1_001,
            1_000,
            Some(1_000),
            Some(10),
        ));

        let parked = composed.park_admission_unless_parked(ReadinessState::not_ready(
            ReadinessCause::CanonicalStoreDamaged {
                height: Some(5),
                pool: None,
            },
        ));

        assert!(!parked);
        assert!(matches!(
            runtime.report().cause,
            ReadinessCause::ReorgWindowExceeded { depth: 1_001, .. }
        ));

        let unparked = ComposedReadiness::new(Readiness::default(), &[]);
        assert!(
            unparked.park_admission_unless_parked(ReadinessState::not_ready(
                ReadinessCause::CanonicalStoreDamaged {
                    height: Some(5),
                    pool: None,
                },
            ))
        );
        unparked.publish_admission(ReadinessState::ready(Some(11)));
        assert!(matches!(
            unparked.admission_state().cause,
            ReadinessCause::CanonicalStoreDamaged {
                height: Some(5),
                ..
            }
        ));
    }

    #[test]
    fn parking_during_shutdown_keeps_the_shutdown_cause() {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(Some(10)));
        composed.publish_shutting_down();
        composed.park_admission(ReadinessState::reorg_window_exceeded(
            1_001,
            1_000,
            Some(1_000),
            Some(10),
        ));
        assert_eq!(runtime.report().cause, ReadinessCause::ShuttingDown);
        composed.publish_admission(ReadinessState::ready(Some(11)));
        assert_eq!(runtime.report().cause, ReadinessCause::ShuttingDown);
    }

    #[test]
    fn concurrent_recovery_cannot_erase_another_input_failure() {
        const ITERATIONS: usize = 1_024;

        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(
            runtime.clone(),
            &[ReadinessInput::NodeSource, ReadinessInput::IngestControl],
        );
        composed.publish_admission(ReadinessState::ready(Some(42)));
        let iteration_start = Barrier::new(3);
        let iteration_complete = Barrier::new(3);

        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..ITERATIONS {
                    iteration_start.wait();
                    composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
                    iteration_complete.wait();
                }
            });
            scope.spawn(|| {
                for _ in 0..ITERATIONS {
                    iteration_start.wait();
                    composed.publish_input(
                        ReadinessInput::IngestControl,
                        ReadinessCause::IngestControlUnavailable,
                    );
                    iteration_complete.wait();
                }
            });

            for iteration in 0..ITERATIONS {
                composed.publish_input(ReadinessInput::NodeSource, node_unavailable());
                composed.publish_input(ReadinessInput::IngestControl, ReadinessCause::Ready);
                iteration_start.wait();
                iteration_complete.wait();
                assert_eq!(
                    runtime.report().cause,
                    ReadinessCause::IngestControlUnavailable,
                    "concurrent node recovery erased ingest failure at iteration {iteration}"
                );
            }
        });
    }

    #[test]
    fn concurrent_recovery_cannot_erase_another_dependency_failure() {
        const ITERATIONS: usize = 1_024;

        let runtime = Readiness::default();
        let composed = ComposedReadiness::with_dependency_inputs(
            runtime.clone(),
            &[ReadinessInput::NodeSource, ReadinessInput::IngestControl],
        );
        composed.publish_admission(ReadinessState::ready(Some(42)));
        let iteration_start = Barrier::new(3);
        let iteration_complete = Barrier::new(3);
        let ingest_down = ReadinessDependency {
            input: ReadinessInput::IngestControl,
            cause: ReadinessCause::IngestControlUnavailable,
        };

        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..ITERATIONS {
                    iteration_start.wait();
                    composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
                    iteration_complete.wait();
                }
            });
            scope.spawn(|| {
                for _ in 0..ITERATIONS {
                    iteration_start.wait();
                    composed.publish_input(
                        ReadinessInput::IngestControl,
                        ReadinessCause::IngestControlUnavailable,
                    );
                    iteration_complete.wait();
                }
            });

            for iteration in 0..ITERATIONS {
                composed.publish_input(ReadinessInput::NodeSource, node_unavailable());
                composed.publish_input(ReadinessInput::IngestControl, ReadinessCause::Ready);
                iteration_start.wait();
                iteration_complete.wait();
                let report = runtime.report();
                assert!(report.is_ready);
                assert_eq!(
                    report.degraded,
                    vec![ingest_down.clone()],
                    "concurrent node recovery erased ingest degradation at iteration {iteration}"
                );
            }
        });
    }

    #[tokio::test(start_paused = true)]
    async fn follow_wallet_upgrade_hold_propagates_upstream_tip_regressed_and_target() {
        let regression = zinder_proto::v1::ops::UpstreamTipRegressedDetail {
            local_tip_height: 255,
            observed_tip_height: 252,
        };
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(Some(255)));
        let answers = Arc::new(Mutex::new(vec![
            Ok(()),
            Err(crate::not_ready_status(
                &ReadinessCause::upstream_tip_regressed(regression),
            )),
        ]));
        let stopping = CancellationToken::new();
        let follower = tokio::spawn(follow_wallet_upgrade_hold(
            composed.clone(),
            WALLET_UPGRADE_HOLD_POLL_INTERVAL,
            stopping.clone(),
            move || {
                let answer = answers.lock().pop().unwrap_or(Ok(()));
                async move { answer }
            },
        ));
        tokio::task::yield_now().await;
        let report = runtime.report();
        assert!(!report.is_ready);
        assert_eq!(
            report.cause,
            ReadinessCause::upstream_tip_regressed(regression)
        );
        assert_eq!(report.target_height, Some(252));

        tokio::time::sleep(WALLET_UPGRADE_HOLD_POLL_INTERVAL).await;
        tokio::task::yield_now().await;
        assert!(runtime.report().is_ready);
        assert_eq!(runtime.report().cause, ReadinessCause::Ready);
        stopping.cancel();
        assert!(follower.await.is_ok());
    }
}
