//! The `zinder migrate status --json` document. Every key is always present
//! and appears once; `null` means not applicable or, for an estimate,
//! unmeasured or a sum beyond `u64::MAX`.

use std::borrow::Cow;

use serde::Serialize;
use zinder_core::Network;

use super::assess::{
    Actor, AdmissionDecision, AdmissionRole, Disposition, GenerationObservation, JournalState,
    ReasonCode, RebuildState, RefusalReason, Remedy, SchemaAssessment, SchemaWork, StoreContents,
};
use super::header::{SchemaVersion, StoreHeader, StoreIdentity, serialize_network};
use super::plan::{
    Estimate, MigrationStep, RebuildRequirements, RequiredInput, StoreEngine, UpgradePlan,
};
use super::source::{RebuildTrigger, ReplacementRequest, SourceEvidence, SourceStanding};

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    Open,
    /// The actor can perform the work; other roles wait.
    Pending,
    /// The actor in this process cannot perform the work; other roles wait.
    Blocked,
    Refused,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Work {
    Initialize,
    Upgrade,
    Resume,
    PrepareRebuild,
    RequestReplacement,
    RebuildDerived,
    ReplaceDerived,
    CheckStagedSource,
    CatchUpDerived,
    PromoteDerived,
    FinishRecordedStep,
}

#[derive(Serialize)]
struct Target {
    schema: SchemaVersion,
    compat_floor: SchemaVersion,
}

impl From<StoreHeader> for Target {
    fn from(header: StoreHeader) -> Self {
        Self {
            schema: header.schema(),
            compat_floor: header.compat_floor(),
        }
    }
}

#[derive(Serialize)]
struct Plan<'a> {
    steps: &'a [MigrationStep],
    space_bytes: Estimate,
    downtime_seconds: Estimate,
    required_inputs: Vec<RequiredInput>,
}

impl<'a> From<&'a UpgradePlan> for Plan<'a> {
    fn from(plan: &'a UpgradePlan) -> Self {
        Self {
            steps: plan.steps(),
            space_bytes: plan.space_bytes(),
            downtime_seconds: plan.downtime_seconds(),
            required_inputs: plan.required_inputs(),
        }
    }
}

/// One requirement the actor in this process lacks.
#[derive(Serialize)]
struct Unmet<'a> {
    code: ReasonCode,
    remedy: Remedy,
    #[serde(flatten)]
    detail: &'a RefusalReason,
}

#[derive(Serialize)]
pub(super) struct Report<'a> {
    engine: StoreEngine,
    identity: StoreIdentity,
    #[serde(serialize_with = "serialize_network")]
    network: Network,
    binary_schema: SchemaVersion,
    store: StoreContents,
    journal: JournalState,
    rebuild: RebuildState,
    rebuild_trigger: Option<RebuildTrigger>,
    staged: Option<&'a GenerationObservation>,
    staged_source: Option<SourceEvidence>,
    staged_standing: Option<SourceStanding>,
    /// The request recorded on the pointer, as observed.
    replacement_request: Option<ReplacementRequest>,
    /// The request the pending or blocked `request_replacement` work would
    /// record; never one already recorded.
    proposed_replacement_request: Option<ReplacementRequest>,
    outcome: Outcome,
    code: Option<ReasonCode>,
    /// The READY active generation readers keep serving while a trigger or
    /// request retires it: the work below replaces it, or the refusal below
    /// says why nothing does yet, such as a request that does not fit the
    /// pair.
    serving: Option<Target>,
    actor: Option<Actor>,
    /// The owner command an operator runs, only while the schema owner's
    /// disposition on this assessment is to perform the pending work.
    command: Option<&'static str>,
    work: Option<Work>,
    target: Option<Target>,
    plan: Option<Plan<'a>>,
    rebuild_requirements: Option<Cow<'a, RebuildRequirements>>,
    unmet: Option<Vec<Unmet<'a>>>,
    remedy: Option<Remedy>,
    refusal: Option<RefusalReason>,
}

impl<'a> Report<'a> {
    pub(super) fn new(assessment: &'a SchemaAssessment) -> Self {
        let observation = assessment.observation();
        let decision = assessment.decision();
        let refusal = decision.actor_refusal();
        let requirements = assessment.rebuild_requirements();
        let mut report = Self {
            engine: assessment.engine(),
            identity: assessment.identity(),
            network: assessment.network(),
            binary_schema: assessment.binary_schema(),
            store: observation.active().contents(),
            journal: observation.active().journal(),
            rebuild: observation.active().rebuild(),
            rebuild_trigger: observation.trigger(),
            staged: observation.staged(),
            staged_source: observation.staged_source(),
            staged_standing: observation.staged_standing(assessment.identity()),
            replacement_request: observation.request(),
            proposed_replacement_request: None,
            outcome: Outcome::Open,
            code: assessment.code(),
            serving: assessment
                .serving()
                .map(|admitted| Target::from(admitted.store())),
            actor: None,
            command: None,
            work: None,
            target: None,
            plan: None,
            rebuild_requirements: None,
            unmet: None,
            remedy: refusal.as_ref().map(RefusalReason::remedy),
            refusal,
        };
        match decision {
            AdmissionDecision::Open(_) => {}
            AdmissionDecision::Pending { actor, work } => {
                report.outcome = Outcome::Pending;
                report.actor = Some(*actor);
                // Running the command performs the work only when the owner
                // would perform it here, not while it still has to check
                // inputs this process never observed.
                report.command = match assessment.disposition(AdmissionRole::SchemaOwner) {
                    Disposition::Perform(_) => actor.command(),
                    Disposition::Open(_)
                    | Disposition::CheckInputs(_)
                    | Disposition::NoOwnerWork
                    | Disposition::Wait(_)
                    | Disposition::Refuse(_)
                    | Disposition::Report => None,
                };
                report.describe(work, requirements);
            }
            AdmissionDecision::Blocked { actor, work, unmet } => {
                // The actor here cannot run the work, so no command is offered.
                report.outcome = Outcome::Blocked;
                report.actor = Some(*actor);
                report.describe(work, requirements);
                report.unmet = Some(
                    unmet
                        .iter()
                        .map(|detail| Unmet {
                            code: detail.code(),
                            remedy: detail.remedy(),
                            detail,
                        })
                        .collect(),
                );
            }
            AdmissionDecision::AwaitingRecordedStep { actor, journal } => {
                // Only another release can finish the step: no command here.
                report.outcome = Outcome::Blocked;
                report.actor = Some(*actor);
                report.work = Some(Work::FinishRecordedStep);
                report.target = Some(Target {
                    schema: journal.to(),
                    compat_floor: journal.compat_floor(),
                });
            }
            AdmissionDecision::Refused(_) => report.outcome = Outcome::Refused,
        }
        report
    }

    /// Describes pending or blocked work. Derived-store work that builds
    /// data, provisions or requests a generation for it, or catches it up
    /// also reports what the rebuild needs, even when another actor performs
    /// it. Catching up reads the rebuild's sources but reserves no rebuild
    /// space, so its `space_bytes` is `null`. Validating a finished staged
    /// store and switching to it build nothing.
    fn describe(&mut self, work: &'a SchemaWork, requirements: Option<&'a RebuildRequirements>) {
        self.rebuild_requirements = match work {
            SchemaWork::Upgrade(_)
            | SchemaWork::CheckStagedSource(_)
            | SchemaWork::PromoteDerived(_) => None,
            SchemaWork::CatchUpDerived(_) => requirements.map(|requirements| {
                Cow::Owned(requirements.clone().with_space_bytes(Estimate::Unknown))
            }),
            SchemaWork::Initialize(_)
            | SchemaWork::PrepareRebuild(_)
            | SchemaWork::RequestReplacement(_)
            | SchemaWork::RebuildDerived(_)
            | SchemaWork::ReplaceDerived(_) => requirements.map(Cow::Borrowed),
        };
        let (kind, target) = match work {
            SchemaWork::Initialize(header) => (Work::Initialize, Target::from(*header)),
            SchemaWork::PrepareRebuild(header) => (Work::PrepareRebuild, Target::from(*header)),
            SchemaWork::RequestReplacement(request) => {
                self.proposed_replacement_request = Some(*request);
                (Work::RequestReplacement, Target::from(request.target()))
            }
            SchemaWork::RebuildDerived(header) => (Work::RebuildDerived, Target::from(*header)),
            SchemaWork::ReplaceDerived(header) => (Work::ReplaceDerived, Target::from(*header)),
            SchemaWork::CheckStagedSource(header) => {
                (Work::CheckStagedSource, Target::from(*header))
            }
            SchemaWork::CatchUpDerived(header) => (Work::CatchUpDerived, Target::from(*header)),
            SchemaWork::PromoteDerived(header) => (Work::PromoteDerived, Target::from(*header)),
            SchemaWork::Upgrade(plan) => {
                self.plan = Some(Plan::from(plan));
                (
                    if plan.resumes().is_some() {
                        Work::Resume
                    } else {
                        Work::Upgrade
                    },
                    Target {
                        schema: plan.target_schema(),
                        compat_floor: plan.target_compat_floor(),
                    },
                )
            }
        };
        self.work = Some(kind);
        self.target = Some(target);
    }
}
