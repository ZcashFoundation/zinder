//! Text renderings of assessments built with the shared admission model.
//!
//! They include outcomes that inspecting a real store cannot reach:
//! inspection measures neither free space nor inputs, and this binary
//! declares no migration steps, and it inspects only the canonical store and
//! the deployment's wallet store (on PostgreSQL or `RocksDB`), so no real
//! store reaches an online step, an interrupted promotion, a rebuild trigger,
//! staged source evidence, or a replacement request.

use serde_json::{Value as JsonDocument, json};
use std::num::NonZeroU64;
use zinder_core::Network;

use zinder_store::schema_admission::{
    ActiveCursor, AdmissionContext, CursorHistory, Estimate, FenceOrder, GenerationObservation,
    JournalState, MigrationJournal, MigrationStep, RebuildRequirements, RebuildState,
    RebuildTrigger, ReplacementRequest, RequiredInput, SchemaSupport, SchemaVersion, SourceBinding,
    SourceEvidence, SourceStanding, StepCompatibility, StepProgress, StoreContents, StoreEngine,
    StoreHeader, StoreIdentity, StoreObservation,
};

use super::{describe_inputs, describe_reason, render_plan, render_status};

type TestResult<T = ()> = Result<T, String>;

const NETWORK: Network = Network::ZcashRegtest;
const ENGINE: StoreEngine = StoreEngine::RocksDb;

fn schema(number: u16) -> TestResult<SchemaVersion> {
    SchemaVersion::new(number).ok_or_else(|| format!("invalid schema {number}"))
}

fn store_header(identity: StoreIdentity, store: u16, floor: u16) -> TestResult<StoreHeader> {
    StoreHeader::new(identity, NETWORK, schema(store)?, schema(floor)?)
        .ok_or_else(|| "invalid header".to_owned())
}

fn header(identity: StoreIdentity, store: u16, floor: u16) -> TestResult<StoreContents> {
    store_header(identity, store, floor).map(StoreContents::Header)
}

/// A wallet writer's request for a fresh generation at `store` and `floor`
/// that `trigger` requires.
fn trigger_request(
    store: u16,
    floor: u16,
    trigger: RebuildTrigger,
) -> TestResult<ReplacementRequest> {
    Ok(ReplacementRequest::for_trigger(
        store_header(StoreIdentity::Wallet, store, floor)?,
        trigger,
    ))
}

/// A wallet writer's request for a fresh generation at `store` and `floor`
/// in place of a stage with `standing`.
fn stage_request(
    store: u16,
    floor: u16,
    standing: SourceStanding,
) -> TestResult<ReplacementRequest> {
    ReplacementRequest::for_staged_source(
        store_header(StoreIdentity::Wallet, store, floor)?,
        standing,
    )
    .ok_or_else(|| "invalid staged-source request".to_owned())
}

fn step(from: u16, to: u16, floor: u16, seed: u8) -> TestResult<MigrationStep> {
    MigrationStep::new(schema(from)?, schema(to)?, schema(floor)?, [seed; 32])
        .ok_or_else(|| format!("invalid step {from} -> {to}"))
}

/// A canonical binary at schema 2 that carries the step from schema 1.
fn upgrading(step: MigrationStep) -> TestResult<SchemaSupport> {
    SchemaSupport::new(
        ENGINE,
        StoreIdentity::Canonical,
        schema(2)?,
        schema(1)?,
        vec![step],
    )
    .ok_or_else(|| "invalid support".to_owned())
}

fn baseline() -> AdmissionContext {
    AdmissionContext::new(
        SchemaSupport::baseline(ENGINE, StoreIdentity::Canonical),
        NETWORK,
    )
}

/// The `status` and `plan` renderings of one assessment's document.
#[allow(
    clippy::large_types_passed_by_value,
    reason = "mirrors AdmissionContext::assess, which consumes the observation"
)]
fn render(
    context: &AdmissionContext,
    observation: StoreObservation,
) -> TestResult<(String, String)> {
    let document =
        serde_json::to_value(context.assess(observation)).map_err(|error| error.to_string())?;
    Ok((render_status(&document), render_plan(&document)))
}

fn require_line(rendered: &str, line: &str) -> TestResult {
    if rendered.lines().any(|rendered_line| rendered_line == line) {
        Ok(())
    } else {
        Err(format!("missing line {line:?} in:\n{rendered}"))
    }
}

/// Both renderings carry `line`.
fn require_in_both(renderings: &(String, String), line: &str) -> TestResult {
    require_line(&renderings.0, line)?;
    require_line(&renderings.1, line)
}

fn forbid_prefix(renderings: &(String, String), prefix: &str) -> TestResult {
    for rendered in [&renderings.0, &renderings.1] {
        if rendered.lines().any(|line| line.starts_with(prefix)) {
            return Err(format!("unexpected {prefix:?} line in:\n{rendered}"));
        }
    }
    Ok(())
}

#[test]
fn blocked_upgrade_shows_every_unmet_requirement() -> TestResult {
    let step = step(1, 2, 1, 7)?
        .with_space_bytes(Estimate::AtMost(4096))
        .requiring(RequiredInput::Node);
    let context = AdmissionContext::new(upgrading(step)?, NETWORK)
        .with_free_bytes(1024)
        .with_available_inputs([]);
    let renderings = render(
        &context,
        StoreObservation::new(header(StoreIdentity::Canonical, 1, 1)?),
    )?;
    require_in_both(&renderings, "Outcome:     blocked (MIGRATION_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Unmet:       UPGRADE_INPUT_MISSING: missing inputs: node; configure the reported inputs for the actor, then restart it",
    )?;
    require_in_both(
        &renderings,
        "Unmet:       INSUFFICIENT_SPACE: a conservative reservation of 4096 bytes exceeds the 1024 bytes available; free the reported space for the actor, then restart it",
    )?;
    // The refusal duplicates the first unmet requirement.
    forbid_prefix(&renderings, "Reason:")?;
    require_line(
        &renderings.1,
        "Space:       at most 4096 bytes, reserved in full before the actor starts; the work may use less",
    )?;
    require_line(
        &renderings.1,
        "Node:        not contacted by inspection; the plan reads node",
    )
}

#[test]
fn known_plan_without_inputs_reads_no_node() -> TestResult {
    let context = AdmissionContext::new(upgrading(step(1, 2, 1, 7)?)?, NETWORK);
    let renderings = render(
        &context,
        StoreObservation::new(header(StoreIdentity::Canonical, 1, 1)?),
    )?;
    require_in_both(&renderings, "Outcome:     pending (MIGRATION_REQUIRED)")?;
    forbid_prefix(&renderings, "Unmet:")?;
    forbid_prefix(&renderings, "Reason:")?;
    require_line(
        &renderings.1,
        "Node:        not contacted by inspection; no planned step reads it",
    )
}

#[test]
fn unfinished_rebuild_names_the_schema_that_can_finish_it() -> TestResult {
    let context = AdmissionContext::new(
        SchemaSupport::baseline(ENGINE, StoreIdentity::Wallet),
        NETWORK,
    );
    let renderings = render(
        &context,
        StoreObservation::new(header(StoreIdentity::Wallet, 2, 1)?)
            .with_rebuild(RebuildState::Unfinished),
    )?;
    require_in_both(
        &renderings,
        "Unmet:       REBUILD_REQUIRED: only a writer built for schema 2 can finish the unfinished rebuild; run the writer, or the PostgreSQL schema owner, from a release built for the reported schema, which finishes the rebuild, replacement, or promotion",
    )?;
    require_line(
        &renderings.1,
        "Sources:     the rebuild reads canonical_store",
    )?;
    require_line(&renderings.1, "Space:       unknown (not measured)")?;
    require_line(
        &renderings.1,
        "Node:        not contacted by inspection; the rebuild does not read it",
    )
}

#[test]
fn blocked_rebuild_shows_its_measured_requirements() -> TestResult {
    let requirements = RebuildRequirements::new()
        .with_space_bytes(Estimate::AtMost(100))
        .requiring(RequiredInput::Node);
    let support = SchemaSupport::baseline(ENGINE, StoreIdentity::Wallet)
        .with_rebuild_requirements(requirements)
        .ok_or_else(|| "invalid rebuild requirements".to_owned())?;
    let context = AdmissionContext::new(support, NETWORK)
        .with_free_bytes(1)
        .with_available_inputs([RequiredInput::CanonicalStore]);
    let renderings = render(&context, StoreObservation::new(StoreContents::Empty))?;
    require_in_both(
        &renderings,
        "Unmet:       UPGRADE_INPUT_MISSING: missing inputs: node; configure the reported inputs for the actor, then restart it",
    )?;
    require_in_both(
        &renderings,
        "Unmet:       INSUFFICIENT_SPACE: a conservative reservation of 100 bytes exceeds the 1 byte available; free the reported space for the actor, then restart it",
    )?;
    require_line(
        &renderings.1,
        "Sources:     the rebuild reads canonical_store, node",
    )?;
    require_line(
        &renderings.1,
        "Space:       at most 100 bytes, reserved in full before the actor starts; the work may use less",
    )?;
    require_line(
        &renderings.1,
        "Node:        not contacted by inspection; the rebuild reads it",
    )
}

#[test]
fn unusable_staged_generation_names_its_cause_and_retirement() -> TestResult {
    let context = AdmissionContext::new(
        SchemaSupport::baseline(ENGINE, StoreIdentity::Wallet),
        NETWORK,
    );
    let StoreContents::Header(staged) = header(StoreIdentity::Wallet, 2, 2)? else {
        return Err("invalid staged header".to_owned());
    };
    let observation = StoreObservation::new(header(StoreIdentity::Wallet, 1, 1)?)
        .with_rebuild(RebuildState::Unfinished)
        .with_staged_generation(
            GenerationObservation::new(StoreContents::Header(staged))
                .with_journal(JournalState::Unreadable)
                .with_rebuild(RebuildState::Unfinished),
        );
    let renderings = render(&context, observation)?;
    require_in_both(
        &renderings,
        "Staged:      1.x wallet store on zcash-regtest, schema 2, compatibility floor 2; journal present but unreadable; rebuild unfinished",
    )?;
    require_in_both(&renderings, "Outcome:     refused (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Reason:      the staged generation is unusable: a migration journal exists where none can",
    )?;
    require_in_both(
        &renderings,
        "Remedy:      retire the staged generation; the active generation stays untouched and the next assessment stages a fresh one",
    )
}

#[test]
fn refusals_show_their_detail() -> TestResult {
    let recorded = MigrationJournal::new(schema(1)?, schema(2)?, schema(1)?, [8; 32])
        .ok_or_else(|| "invalid journal".to_owned())?;
    let canonical = header(StoreIdentity::Canonical, 1, 1)?;
    let without_steps = SchemaSupport::new(
        ENGINE,
        StoreIdentity::Canonical,
        schema(2)?,
        schema(2)?,
        Vec::new(),
    )
    .ok_or_else(|| "invalid support".to_owned())?;
    let cases = [
        (
            baseline(),
            StoreObservation::new(header(StoreIdentity::Wallet, 1, 1)?),
            "the store is a wallet store",
        ),
        (
            AdmissionContext::new(without_steps, NETWORK),
            StoreObservation::new(canonical),
            "this binary has no admissible upgrade path from schema 1 to 2: it declares no step from schema 1, or that step would lower the store's compatibility floor or change it while online",
        ),
        (
            AdmissionContext::new(upgrading(step(1, 2, 1, 7)?)?, NETWORK),
            StoreObservation::new(canonical).with_journal(JournalState::Recorded(recorded)),
            "this binary's step from the recorded schema differs in target, floor, checksum, or online or blocking class; unfinished blocking step from schema 1 to 2 (floor 1), progress unknown",
        ),
        (
            baseline(),
            StoreObservation::new(canonical).with_journal(JournalState::Recorded(
                MigrationJournal::new(schema(2)?, schema(3)?, schema(1)?, [8; 32])
                    .ok_or_else(|| "invalid journal".to_owned())?,
            )),
            "the recorded step does not continue the header's schema and floor; unfinished blocking step from schema 2 to 3 (floor 1), progress unknown",
        ),
        (
            baseline(),
            StoreObservation::new(canonical).with_journal(JournalState::Recorded(
                MigrationJournal::new(schema(1)?, schema(3)?, schema(1)?, [8; 32])
                    .ok_or_else(|| "invalid journal".to_owned())?,
            )),
            "the recorded step skips a schema, so no release can finish it; unfinished blocking step from schema 1 to 3 (floor 1), progress unknown",
        ),
        (
            baseline(),
            StoreObservation::new(StoreContents::Empty).with_journal(JournalState::Unreadable),
            "a migration journal exists where none can",
        ),
        (
            baseline(),
            StoreObservation::new(StoreContents::Empty).with_rebuild(RebuildState::Unfinished),
            "an unfinished rebuild exists where none can",
        ),
        (
            baseline(),
            StoreObservation::new(canonical).with_rebuild(RebuildState::Unreadable),
            "the persisted readiness record cannot be decoded",
        ),
    ];
    for (context, observation, detail) in cases {
        let renderings = render(&context, observation)?;
        require_in_both(&renderings, &format!("Reason:      {detail}"))?;
        forbid_prefix(&renderings, "Unmet:")?;
    }
    Ok(())
}

#[test]
fn open_store_reads_no_inputs() -> TestResult {
    let renderings = render(
        &baseline(),
        StoreObservation::new(header(StoreIdentity::Canonical, 1, 1)?),
    )?;
    forbid_prefix(&renderings, "Reason:")?;
    require_line(
        &renderings.1,
        "Node:        not contacted by inspection; not applicable, no work is pending",
    )
}

#[test]
fn unknown_values_are_reported_not_dropped() -> TestResult {
    let detail = json!({ "limit": 3 });
    let described = describe_reason(&json!({}), "FUTURE_REASON", "future_remedy", &detail);
    if described != detail.to_string().as_str() {
        return Err(format!("unknown reason lost its detail: {described}"));
    }
    let future = json!({ "work": "future_work", "plan": JsonDocument::Null });
    let inputs = describe_inputs(&future, None);
    if inputs != "not contacted by inspection; unknown" {
        return Err(format!("unknown work claimed its inputs: {inputs}"));
    }
    Ok(())
}

fn wallet_binary(number: u16, floor: u16) -> TestResult<AdmissionContext> {
    SchemaSupport::new(
        ENGINE,
        StoreIdentity::Wallet,
        schema(number)?,
        schema(floor)?,
        Vec::new(),
    )
    .map(|support| AdmissionContext::new(support, NETWORK))
    .ok_or_else(|| "invalid wallet support".to_owned())
}

/// An active wallet generation beside a READY staged one at schema 2: the
/// state a crash leaves between marking the stage READY and switching the
/// active-set pointer.
fn interrupted_promotion(active_rebuild: RebuildState) -> TestResult<StoreObservation> {
    Ok(StoreObservation::new(header(StoreIdentity::Wallet, 1, 1)?)
        .with_rebuild(active_rebuild)
        .with_staged_generation(GenerationObservation::new(header(
            StoreIdentity::Wallet,
            2,
            1,
        )?)))
}

/// A wallet binary at schema 2 and floor 1 with 1 free byte.
///
/// Its rebuild reads the node and reserves 100 bytes, so only work that
/// builds a fresh generation reports the space as unmet; finished data
/// reserves none.
fn finishing_binary() -> TestResult<AdmissionContext> {
    let requirements = RebuildRequirements::new()
        .with_space_bytes(Estimate::AtMost(100))
        .requiring(RequiredInput::Node);
    let support = SchemaSupport::new(
        ENGINE,
        StoreIdentity::Wallet,
        schema(2)?,
        schema(1)?,
        Vec::new(),
    )
    .and_then(|support| support.with_rebuild_requirements(requirements))
    .ok_or_else(|| "invalid wallet support".to_owned())?;
    Ok(AdmissionContext::new(support, NETWORK)
        .with_free_bytes(1)
        .with_available_inputs([RequiredInput::CanonicalStore, RequiredInput::Node]))
}

/// Source evidence for the READY stage, its cursor verified in the serving
/// history, that applied `applied` beside a READY active generation, its
/// cursor verified in the same history, that applied `active`.
fn evidence(binding: SourceBinding, applied: u64, active: u64) -> TestResult<SourceEvidence> {
    Ok(history_evidence(CursorHistory::Verified, binding, applied)?
        .with_active_cursor(ActiveCursor::new(CursorHistory::Verified, active)))
}

/// Source evidence for the READY stage whose cursor has `history`, without
/// the active generation's cursor.
fn history_evidence(
    history: CursorHistory,
    binding: SourceBinding,
    applied: u64,
) -> TestResult<SourceEvidence> {
    let oldest = NonZeroU64::new(30).ok_or_else(|| "invalid oldest event".to_owned())?;
    Ok(SourceEvidence::new(history, binding, applied, oldest))
}

#[test]
fn ready_stage_without_evidence_is_validated_before_any_switch() -> TestResult {
    let renderings = render(
        &finishing_binary()?,
        interrupted_promotion(RebuildState::Absent)?,
    )?;
    require_in_both(
        &renderings,
        "Staged:      1.x wallet store on zcash-regtest, schema 2, compatibility floor 1; journal none; marked ready",
    )?;
    require_in_both(
        &renderings,
        "Evidence:    none observed; standing unknown: nothing switches until the writer validates it",
    )?;
    require_in_both(&renderings, "Outcome:     pending (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Work:        validate the READY staged generation against its canonical source and the active generation; it switches nothing",
    )?;
    forbid_prefix(&renderings, "Unmet:")?;
    forbid_prefix(&renderings, "Sources:")?;
    forbid_prefix(&renderings, "Serving:")?;
    require_line(
        &renderings.1,
        "Space:       not applicable, validation reserves no space and changes no generation",
    )?;
    require_line(
        &renderings.1,
        "Node:        not contacted by inspection; validation does not read it; it reads the canonical store and switches nothing",
    )
}

/// The `current` standing, which a materialized-view stage reaches only on
/// its own finished transition and, at or past the active cursor, proof of
/// the active generation's published position.
const CURRENT: &str = "standing current: verified in the serving history, bound to the source, its next event retained, and not behind the active generation, or at the source's tip when the active fence left the source's branch; a materialized-view stage, whose rows can lead its cursor, also finished its own transition, and level with or past a verified active cursor needs the active generation's finished transition, a published position compared at or ahead, or the source's tip when the active fence left the source's branch, and beside a READY active generation also proof that it holds the history that generation's independently replayed consumers retain; the writer revalidates it under exclusivity before any switch";

/// The `behind_active` standing, which an explicit `behind` fence order and
/// a materialized-view active generation partway through a transition also
/// reach.
const BEHIND_ACTIVE: &str = "standing behind_active: behind the active generation by its cursor or published position, or level with a materialized-view active generation partway through a transition, so the writer catches it up before any switch";

#[test]
fn current_stage_is_promoted_without_rebuilding() -> TestResult {
    let observation = interrupted_promotion(RebuildState::Absent)?
        .with_staged_source_evidence(evidence(SourceBinding::Matches, 42, 40)?);
    let renderings = render(&finishing_binary()?, observation)?;
    require_in_both(
        &renderings,
        &format!(
            "Evidence:    cursor verified in the serving history, fence and replay contract match the source, applied source event 42, source retains events from 30, source tip committed by event unknown; active generation cursor verified in the serving history, applied event 40 of the history that numbered it, fence order not observed; {CURRENT}"
        ),
    )?;
    require_in_both(
        &renderings,
        "Work:        switch to the READY staged generation on current source evidence, revalidated under the writer's exclusivity, without rebuilding its data",
    )?;
    forbid_prefix(&renderings, "Unmet:")?;
    forbid_prefix(&renderings, "Sources:")?;
    require_line(
        &renderings.1,
        "Target:      schema 2, compatibility floor 1",
    )?;
    require_line(
        &renderings.1,
        "Space:       not applicable, promotion reserves no space for finished data",
    )?;
    require_line(
        &renderings.1,
        "Node:        not contacted by inspection; promotion rebuilds nothing and does not read it; it revalidates against the canonical store before the switch",
    )
}

#[test]
fn stage_behind_the_active_generation_is_caught_up_first() -> TestResult {
    let observation = interrupted_promotion(RebuildState::Absent)?
        .with_staged_source_evidence(evidence(SourceBinding::Matches, 35, 40)?);
    let renderings = render(&finishing_binary()?, observation)?;
    require_in_both(
        &renderings,
        &format!(
            "Evidence:    cursor verified in the serving history, fence and replay contract match the source, applied source event 35, source retains events from 30, source tip committed by event unknown; active generation cursor verified in the serving history, applied event 40 of the history that numbered it, fence order not observed; {BEHIND_ACTIVE}"
        ),
    )?;
    require_in_both(
        &renderings,
        "Work:        extend the READY staged generation from its canonical source until it is no longer behind the active generation, or, when the active fence left the source's branch, until it applied the event that committed the source's tip",
    )?;
    require_line(
        &renderings.1,
        "Sources:     catching up reads canonical_store, node",
    )?;
    require_line(
        &renderings.1,
        "Space:       not applicable, catching up extends the finished staged data and reserves no rebuild space",
    )?;
    require_line(
        &renderings.1,
        "Node:        not contacted by inspection; catching up reads it",
    )
}

#[test]
fn stage_that_can_never_become_current_is_replaced() -> TestResult {
    let observation = interrupted_promotion(RebuildState::Absent)?
        .with_staged_source_evidence(evidence(SourceBinding::FenceDiverged, 42, 40)?);
    let renderings = render(&finishing_binary()?, observation)?;
    require_in_both(
        &renderings,
        "Evidence:    cursor verified in the serving history, fence left the source's branch and cannot follow it back, applied source event 42, source retains events from 30, source tip committed by event unknown; active generation cursor verified in the serving history, applied event 40 of the history that numbered it, fence order not observed; standing fence_diverged: its recorded fence left the source's branch and it cannot follow the source back, so a fresh generation replaces it",
    )?;
    require_in_both(
        &renderings,
        "Work:        build a fresh generation at the target beside the active one, discarding any staged store",
    )?;
    require_line(
        &renderings.1,
        "Sources:     the rebuild reads canonical_store, node",
    )?;
    require_in_both(
        &renderings,
        "Unmet:       INSUFFICIENT_SPACE: a conservative reservation of 100 bytes exceeds the 1 byte available; free the reported space for the actor, then restart it",
    )
}

#[test]
fn older_binary_is_blocked_on_an_interrupted_promotion() -> TestResult {
    let renderings = render(
        &wallet_binary(1, 1)?,
        interrupted_promotion(RebuildState::Unfinished)?,
    )?;
    require_in_both(&renderings, "Outcome:     blocked (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Unmet:       REBUILD_REQUIRED: only a writer built for schema 2 can finish the interrupted promotion of the READY staged generation; run the writer, or the PostgreSQL schema owner, from a release built for the reported schema, which finishes the rebuild, replacement, or promotion",
    )?;
    forbid_prefix(&renderings, "Reason:")?;
    require_line(&renderings.1, "Downtime:    unknown (not measured)")?;
    require_line(
        &renderings.1,
        "Space:       not applicable, validation reserves no space and changes no generation",
    )
}

/// A READY wallet generation at schema 1 and floor 1.
fn ready_wallet() -> TestResult<StoreObservation> {
    Ok(StoreObservation::new(header(StoreIdentity::Wallet, 1, 1)?))
}

#[test]
fn trigger_keeps_readers_serving_while_the_writer_replaces() -> TestResult {
    let observation = ready_wallet()?.with_rebuild_trigger(RebuildTrigger::ReplayContractChanged);
    let renderings = render(&wallet_binary(1, 1)?, observation)?;
    require_in_both(
        &renderings,
        "Trigger:     the canonical replay contract differs from the one the active generation binds",
    )?;
    require_in_both(
        &renderings,
        "Serving:     the READY active generation at schema 1, compatibility floor 1, which readers keep serving until a replacement is promoted",
    )?;
    require_in_both(&renderings, "Outcome:     pending (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Work:        build a fresh generation at the target beside the active one, discarding any staged store",
    )?;
    forbid_prefix(&renderings, "Handoff:")?;
    require_line(
        &renderings.1,
        "Readiness:   not admitted yet: roles of this candidate binary stay unready until the actor finishes; completion is published only after verification; readers keep serving the READY active generation at schema 1, compatibility floor 1 until a replacement is promoted",
    )?;
    require_line(
        &renderings.1,
        "Downtime:    none for readers the READY active generation at schema 1, compatibility floor 1 admits, which keep serving it until the switch",
    )
}

/// A PostgreSQL wallet binary at schema 1 beside its configured owner job.
fn postgres_wallet() -> AdmissionContext {
    AdmissionContext::new(
        SchemaSupport::baseline(StoreEngine::Postgres, StoreIdentity::Wallet),
        NETWORK,
    )
    .with_owner_job()
}

#[test]
fn postgres_writer_requests_the_replacement_the_owner_stages() -> TestResult {
    let trigger = RebuildTrigger::SourceCursorExpired;
    let renderings = render(
        &postgres_wallet(),
        ready_wallet()?.with_rebuild_trigger(trigger),
    )?;
    require_in_both(&renderings, "Next actor:  the derived store's writer")?;
    require_in_both(
        &renderings,
        "Work:        record a request that the schema owner stage a fresh generation; it changes no generation",
    )?;
    require_in_both(
        &renderings,
        "Handoff:     the schema owner, which cannot read the canonical source, has no work until the writer records the request; it then stages exactly the recorded target and the writer rebuilds it",
    )?;
    require_line(
        &renderings.1,
        "Space:       recording the request reserves none; the space the derived writer later reserves before it rebuilds is unknown (not measured)",
    )?;
    require_line(
        &renderings.1,
        "Sources:     the requested rebuild reads canonical_store",
    )?;

    // The owner reads only the recorded request, never the trigger.
    let requested = ready_wallet()?.with_replacement_request(trigger_request(1, 1, trigger)?);
    let renderings = render(&postgres_wallet(), requested)?;
    forbid_prefix(&renderings, "Trigger:")?;
    require_in_both(
        &renderings,
        "Request:     the derived writer asked the schema owner to stage a fresh wallet generation on zcash-regtest at schema 1, compatibility floor 1; observed trigger: the canonical source no longer retains the event after the active generation's cursor",
    )?;
    require_in_both(
        &renderings,
        "Next actor:  the configured PostgreSQL owner job",
    )?;
    require_in_both(
        &renderings,
        "Work:        provision a staged generation for a rebuild",
    )?;
    require_in_both(&renderings, HONORED)?;
    require_in_both(
        &renderings,
        "Serving:     the READY active generation at schema 1, compatibility floor 1, which readers keep serving until a replacement is promoted",
    )
}

/// A PostgreSQL wallet binary at `number` and floor 1 beside its configured
/// owner job, whose rebuild reserves `space` when it is measured.
fn postgres_wallet_binary(number: u16, space: Option<u64>) -> TestResult<AdmissionContext> {
    let support = SchemaSupport::new(
        StoreEngine::Postgres,
        StoreIdentity::Wallet,
        schema(number)?,
        schema(1)?,
        Vec::new(),
    )
    .ok_or_else(|| "invalid wallet support".to_owned())?;
    let support = match space {
        Some(bytes) => support
            .with_rebuild_requirements(
                RebuildRequirements::new().with_space_bytes(Estimate::AtMost(bytes)),
            )
            .ok_or_else(|| "invalid rebuild requirements".to_owned())?,
        None => support,
    };
    Ok(AdmissionContext::new(support, NETWORK).with_owner_job())
}

/// A READY wallet generation at schema 2 and floor 1.
fn ready_wallet_at_two() -> TestResult<StoreObservation> {
    Ok(StoreObservation::new(header(StoreIdentity::Wallet, 2, 1)?))
}

/// The handoff of an owner that stages exactly the recorded target.
const HONORED: &str = "Handoff:     the schema owner stages exactly the target the writer recorded, never a header computed from its own floor, which clears the request; the writer waits, then rebuilds it";

#[test]
fn newer_binary_upgrade_supersedes_a_stale_request() -> TestResult {
    const SUPERSEDING: &str = "Handoff:     the schema owner stages a fresh generation at schema 3 for the ordinary upgrade, which supersedes the request recorded for schema 2, compatibility floor 1 and clears it; the writer waits, then rebuilds it";
    let context = postgres_wallet_binary(3, None)?;

    // A trigger request against the active generation, with no stage.
    let triggered = ready_wallet_at_two()?.with_replacement_request(trigger_request(
        2,
        1,
        RebuildTrigger::SourceCursorExpired,
    )?);
    let renderings = render(&context, triggered)?;
    require_in_both(
        &renderings,
        "Work:        provision a staged generation for a rebuild",
    )?;
    require_line(
        &renderings.1,
        "Target:      schema 3, compatibility floor 1",
    )?;
    require_in_both(&renderings, SUPERSEDING)?;

    // A staged-source request against a stage at the active schema.
    let request = stage_request(2, 1, SourceStanding::FenceDiverged)?;
    let staged = ready_wallet_at_two()?
        .with_staged_generation(
            GenerationObservation::new(header(StoreIdentity::Wallet, 2, 1)?)
                .with_rebuild(RebuildState::Unfinished),
        )
        .with_replacement_request(request);
    let renderings = render(&context, staged)?;
    require_in_both(
        &renderings,
        "Work:        provision a staged generation for a rebuild",
    )?;
    require_in_both(&renderings, SUPERSEDING)?;

    // A request for an unfinished stage at this binary's schema is honored
    // at exactly the recorded target: a schema 3 writer at floor 2 asked,
    // and this owner, at floor 1, stages floor 2 rather than its own.
    let honored = ready_wallet_at_two()?
        .with_staged_generation(
            GenerationObservation::new(header(StoreIdentity::Wallet, 3, 1)?)
                .with_rebuild(RebuildState::Unfinished),
        )
        .with_replacement_request(stage_request(3, 2, SourceStanding::CursorExpired)?);
    let renderings = render(&context, honored)?;
    require_in_both(
        &renderings,
        "Work:        provision a staged generation for a rebuild",
    )?;
    require_in_both(&renderings, "Target:      schema 3, compatibility floor 2")?;
    require_in_both(
        &renderings,
        "Request:     the derived writer asked the schema owner to stage a fresh wallet generation on zcash-regtest at schema 3, compatibility floor 2; staged generation's standing cursor_expired: the source no longer retains its next event, so a fresh generation replaces it",
    )?;
    require_in_both(&renderings, HONORED)
}

#[test]
fn older_binary_blocked_on_a_trigger_names_the_active_generation() -> TestResult {
    let triggered = || {
        Ok::<_, String>(
            ready_wallet_at_two()?.with_rebuild_trigger(RebuildTrigger::ReplayContractChanged),
        )
    };
    let renderings = render(&wallet_binary(1, 1)?, triggered()?)?;
    require_in_both(&renderings, "Outcome:     blocked (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Unmet:       REBUILD_REQUIRED: only a writer built for schema 2 can finish the replacement of the active generation; run the writer, or the PostgreSQL schema owner, from a release built for the reported schema, which finishes the rebuild, replacement, or promotion",
    )?;
    let renderings = render(&postgres_wallet_binary(1, None)?, triggered()?)?;
    require_in_both(
        &renderings,
        "Work:        record a request that the schema owner stage a fresh generation; it changes no generation",
    )?;
    require_in_both(
        &renderings,
        "Unmet:       REBUILD_REQUIRED: only a writer built for schema 2 can finish the request for a fresh generation in place of the active one; run the writer, or the PostgreSQL schema owner, from a release built for the reported schema, which finishes the rebuild, replacement, or promotion",
    )
}

#[test]
fn postgres_owner_and_request_work_leave_the_reservation_to_the_writer() -> TestResult {
    let measured = "the derived writer later reserves at most 100 bytes, in full, before it rebuilds; the rebuild may use less";
    let unmeasured =
        "the space the derived writer later reserves before it rebuilds is unknown (not measured)";
    for (space, later) in [(Some(100), measured), (None, unmeasured)] {
        let initialize = render(
            &postgres_wallet_binary(1, space)?,
            StoreObservation::new(StoreContents::Empty),
        )?;
        require_in_both(&initialize, "Work:        initialize the empty store")?;
        require_line(
            &initialize.1,
            &format!("Space:       initializing the generation reserves none; {later}"),
        )?;

        let upgrade = render(&postgres_wallet_binary(2, space)?, ready_wallet()?)?;
        require_in_both(
            &upgrade,
            "Work:        provision a staged generation for a rebuild",
        )?;
        require_line(
            &upgrade.1,
            &format!("Space:       staging the generation reserves none; {later}"),
        )?;

        let request = render(
            &postgres_wallet_binary(1, space)?,
            ready_wallet()?.with_rebuild_trigger(RebuildTrigger::SourceCursorExpired),
        )?;
        require_line(
            &request.1,
            &format!("Space:       recording the request reserves none; {later}"),
        )?;
    }
    Ok(())
}

/// A READY wallet generation at schema 1 beside an unfinished staged one
/// at the same schema: an interrupted same-schema replacement.
fn same_schema_stage() -> TestResult<StoreObservation> {
    Ok(ready_wallet()?.with_staged_generation(
        GenerationObservation::new(header(StoreIdentity::Wallet, 1, 1)?)
            .with_rebuild(RebuildState::Unfinished),
    ))
}

#[test]
fn newer_binary_replaces_a_same_schema_stage_as_stale() -> TestResult {
    let renderings = render(&wallet_binary(2, 1)?, same_schema_stage()?)?;
    require_in_both(&renderings, "Outcome:     pending (REBUILD_REQUIRED)")?;
    require_in_both(&renderings, "Work:        rebuild the derived data")?;
    require_line(
        &renderings.1,
        "Target:      schema 2, compatibility floor 1",
    )?;
    forbid_prefix(&renderings, "Serving:")?;
    forbid_prefix(&renderings, "Request:")
}

#[test]
fn same_schema_stage_beside_an_unfinished_active_generation_is_refused() -> TestResult {
    let observation = StoreObservation::new(header(StoreIdentity::Wallet, 1, 1)?)
        .with_rebuild(RebuildState::Unfinished)
        .with_staged_generation(
            GenerationObservation::new(header(StoreIdentity::Wallet, 1, 1)?)
                .with_rebuild(RebuildState::Unfinished),
        );
    let renderings = render(&wallet_binary(1, 1)?, observation)?;
    require_in_both(&renderings, "Outcome:     refused (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Reason:      the staged generation is unusable: its schema is below the active generation's, or equal to it while nothing retires the active generation",
    )
}

#[test]
fn stage_from_a_replaced_source_history_is_replaced() -> TestResult {
    for (history, standing) in [
        (
            CursorHistory::LineageDiffers,
            "cursor from another canonical store's lineage, fence and replay contract match the source, applied source event 42, source retains events from 30, source tip committed by event unknown; active generation cursor unknown; standing lineage_differs: its cursor carries another canonical store's lineage, so a fresh generation replaces it",
        ),
        (
            CursorHistory::EventDiffers,
            "cursor whose event did not commit its tip in the serving store, fence and replay contract match the source, applied source event 42, source retains events from 30, source tip committed by event unknown; active generation cursor unknown; standing cursor_event_differs: the event its cursor numbers did not commit its tip in the serving canonical store, so a fresh generation replaces it",
        ),
        (
            CursorHistory::Unrecorded,
            "cursor with no recorded lineage or tip, fence and replay contract match the source, applied source event 42, source retains events from 30, source tip committed by event unknown; active generation cursor unknown; standing cursor_unrecorded: its cursor records no lineage or tip and can never be verified, so a fresh generation replaces it",
        ),
    ] {
        let observation = interrupted_promotion(RebuildState::Absent)?
            .with_staged_source_evidence(history_evidence(history, SourceBinding::Matches, 42)?);
        let renderings = render(&finishing_binary()?, observation)?;
        require_in_both(&renderings, &format!("Evidence:    {standing}"))?;
        require_in_both(
            &renderings,
            "Work:        build a fresh generation at the target beside the active one, discarding any staged store",
        )?;
    }
    Ok(())
}

/// Evidence for a stage verified in the serving history beside an active
/// generation whose fence left the source's branch.
///
/// The stage applied `applied`, the active cursor comes from a replaced
/// history, and `tip` is the event that committed the source's tip.
fn off_branch_evidence(applied: u64, tip: Option<u64>) -> TestResult<SourceEvidence> {
    let active = ActiveCursor::new(CursorHistory::LineageDiffers, 1000)
        .with_fence_order(FenceOrder::ActiveOffBranch);
    let evidence = history_evidence(CursorHistory::Verified, SourceBinding::Matches, applied)?
        .with_active_cursor(active);
    Ok(tip.map_or(evidence, |tip| evidence.with_source_tip_event(tip)))
}

#[test]
fn stage_beside_an_off_branch_active_fence_is_placed_by_the_source_tip() -> TestResult {
    const ACTIVE: &str = "active generation cursor from another canonical store's lineage, applied event 1000 of the history that numbered it, active fence off the source's branch";
    let behind = interrupted_promotion(RebuildState::Absent)?
        .with_staged_source_evidence(off_branch_evidence(42, Some(50))?);
    let renderings = render(&finishing_binary()?, behind)?;
    require_in_both(
        &renderings,
        &format!(
            "Evidence:    cursor verified in the serving history, fence and replay contract match the source, applied source event 42, source retains events from 30, source tip committed by event 50; {ACTIVE}; standing behind_source: the active fence left the source's branch and it has not applied the event that committed the source's tip, so the writer catches it up before any switch"
        ),
    )?;
    require_in_both(
        &renderings,
        "Work:        extend the READY staged generation from its canonical source until it is no longer behind the active generation, or, when the active fence left the source's branch, until it applied the event that committed the source's tip",
    )?;

    // At the source's tip the stage is current, although it applied far
    // fewer events than the abandoned active generation's history.
    let at_tip = interrupted_promotion(RebuildState::Absent)?
        .with_staged_source_evidence(off_branch_evidence(50, Some(50))?);
    let renderings = render(&finishing_binary()?, at_tip)?;
    require_in_both(
        &renderings,
        "Work:        switch to the READY staged generation on current source evidence, revalidated under the writer's exclusivity, without rebuilding its data",
    )?;

    // Without the tip, divergence alone never promotes it.
    let unplaced = interrupted_promotion(RebuildState::Absent)?
        .with_staged_source_evidence(off_branch_evidence(50, None)?);
    let renderings = render(&finishing_binary()?, unplaced)?;
    require_in_both(
        &renderings,
        &format!(
            "Evidence:    cursor verified in the serving history, fence and replay contract match the source, applied source event 50, source retains events from 30, source tip committed by event unknown; {ACTIVE}; standing unknown: nothing switches until the writer validates it"
        ),
    )?;
    require_in_both(
        &renderings,
        "Work:        validate the READY staged generation against its canonical source and the active generation; it switches nothing",
    )
}

#[test]
fn history_and_fence_triggers_name_their_cause() -> TestResult {
    for (trigger, line) in [
        (
            RebuildTrigger::SourceHistoryReplaced,
            "Trigger:     the active generation's cursor no longer resumes the serving canonical store's event history",
        ),
        (
            RebuildTrigger::FenceDiverged,
            "Trigger:     the active generation's recorded fence left the source's branch, and no retained transition leads back to the current branch",
        ),
    ] {
        let renderings = render(
            &wallet_binary(1, 1)?,
            ready_wallet()?.with_rebuild_trigger(trigger),
        )?;
        require_in_both(&renderings, line)?;
        require_in_both(
            &renderings,
            "Work:        build a fresh generation at the target beside the active one, discarding any staged store",
        )?;
    }
    Ok(())
}

#[test]
fn proposed_request_is_reported_apart_from_the_recorded_one() -> TestResult {
    let triggered = ready_wallet()?.with_rebuild_trigger(RebuildTrigger::FenceDiverged);
    let renderings = render(&postgres_wallet(), triggered)?;
    forbid_prefix(&renderings, "Request:")?;
    require_in_both(
        &renderings,
        "Proposed:    not yet recorded; the derived writer's request asks the schema owner to stage a fresh wallet generation on zcash-regtest at schema 1, compatibility floor 1 in place of the active one; observed trigger: the active generation's recorded fence left the source's branch, and no retained transition leads back to the current branch",
    )?;

    // Once recorded, the owner stages it and nothing is proposed.
    let recorded = ready_wallet()?.with_replacement_request(trigger_request(
        1,
        1,
        RebuildTrigger::FenceDiverged,
    )?);
    let renderings = render(&postgres_wallet(), recorded)?;
    forbid_prefix(&renderings, "Proposed:")?;
    require_in_both(
        &renderings,
        "Request:     the derived writer asked the schema owner to stage a fresh wallet generation on zcash-regtest at schema 1, compatibility floor 1; observed trigger: the active generation's recorded fence left the source's branch, and no retained transition leads back to the current branch",
    )
}

/// A READY wallet generation at schema 1 beside an unfinished upgrade stage
/// at schema 2.
fn unfinished_upgrade_stage() -> TestResult<StoreObservation> {
    Ok(ready_wallet()?.with_staged_generation(
        GenerationObservation::new(header(StoreIdentity::Wallet, 2, 1)?)
            .with_rebuild(RebuildState::Unfinished),
    ))
}

/// A trigger beside a newer stage that can never become current: the
/// writer requests the stage's replacement, not the trigger's, so its
/// request never retires the active generation an older fleet serves.
#[test]
fn trigger_beside_an_unusable_newer_stage_requests_the_stage() -> TestResult {
    let context = postgres_wallet_binary(2, None)?;
    let observation = unfinished_upgrade_stage()?
        .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged)
        .with_staged_source_evidence(evidence(SourceBinding::FenceDiverged, 42, 40)?);
    let renderings = render(&context, observation)?;
    require_in_both(
        &renderings,
        "Trigger:     the canonical replay contract differs from the one the active generation binds",
    )?;
    require_in_both(
        &renderings,
        "Work:        record a request that the schema owner stage a fresh generation; it changes no generation",
    )?;
    require_in_both(
        &renderings,
        "Proposed:    not yet recorded; the derived writer's request asks the schema owner to stage a fresh wallet generation on zcash-regtest at schema 2, compatibility floor 1 in place of the staged one; staged generation's standing fence_diverged: its recorded fence left the source's branch and it cannot follow the source back, so a fresh generation replaces it",
    )?;
    forbid_prefix(&renderings, "Request:")?;

    // The owner reads exactly that recorded request and stages on it.
    let request = stage_request(2, 1, SourceStanding::FenceDiverged)?;
    let renderings = render(
        &context,
        unfinished_upgrade_stage()?.with_replacement_request(request),
    )?;
    forbid_prefix(&renderings, "Proposed:")?;
    require_in_both(
        &renderings,
        "Request:     the derived writer asked the schema owner to stage a fresh wallet generation on zcash-regtest at schema 2, compatibility floor 1; staged generation's standing fence_diverged: its recorded fence left the source's branch and it cannot follow the source back, so a fresh generation replaces it",
    )?;
    require_in_both(&renderings, HONORED)?;

    // An older binary is blocked on the same request and names the stage.
    let renderings = render(
        &postgres_wallet_binary(1, None)?,
        unfinished_upgrade_stage()?
            .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged)
            .with_staged_source_evidence(evidence(SourceBinding::FenceDiverged, 42, 40)?),
    )?;
    require_in_both(&renderings, "Outcome:     blocked (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Unmet:       REBUILD_REQUIRED: only a writer built for schema 2 can finish the request for a fresh generation in place of the staged one; run the writer, or the PostgreSQL schema owner, from a release built for the reported schema, which finishes the rebuild, replacement, or promotion",
    )?;
    require_in_both(
        &renderings,
        "Proposed:    not yet recorded; the derived writer's request asks the schema owner to stage a fresh generation at schema 2 in place of the staged one, at the compatibility floor that schema's writer declares, raised to the READY active generation's floor 1 when it declares a lower one; staged generation's standing fence_diverged: its recorded fence left the source's branch and it cannot follow the source back, so a fresh generation replaces it",
    )?;
    require_in_both(&renderings, PUBLISHED_PROVISIONAL_TARGET)
}

/// The target of an older binary blocked on a newer stage's replacement
/// beside an unfinished active generation.
///
/// Only the stage's own writer chooses the replacement's floor, because an
/// unpublished floor binds nothing.
const PROVISIONAL_TARGET: &str = "Target:      schema 2, at the compatibility floor that schema's writer declares; the provisional target and the observed stage record floor 1, which can differ from the floor that writer builds";

/// The same target beside a READY active generation at floor 1, which the
/// stage's writer never builds below.
const PUBLISHED_PROVISIONAL_TARGET: &str = "Target:      schema 2, at the compatibility floor that schema's writer declares, raised to the READY active generation's floor 1 when it declares a lower one; the provisional target and the observed stage record floor 1, which can differ from the floor that writer builds";

#[test]
fn replacement_with_another_floor_is_unusable() -> TestResult {
    let observation = ready_wallet_at_two()?
        .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged)
        .with_staged_generation(
            GenerationObservation::new(header(StoreIdentity::Wallet, 2, 2)?)
                .with_rebuild(RebuildState::Unfinished),
        );
    let renderings = render(&wallet_binary(2, 1)?, observation)?;
    require_in_both(&renderings, "Outcome:     refused (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Reason:      the staged generation is unusable: it has the active generation's schema but another compatibility floor, and a replacement keeps the active header",
    )
}

/// A canonical binary at schema 3 with floor `floor` and the given steps
/// from schema 1.
fn chained_to_floor(floor: u16, steps: Vec<MigrationStep>) -> TestResult<AdmissionContext> {
    SchemaSupport::new(
        ENGINE,
        StoreIdentity::Canonical,
        schema(3)?,
        schema(floor)?,
        steps,
    )
    .map(|support| AdmissionContext::new(support, NETWORK))
    .ok_or_else(|| "invalid support".to_owned())
}

/// A canonical binary at schema 3, floor 1, with the given steps from
/// schema 1.
fn chained(steps: Vec<MigrationStep>) -> TestResult<AdmissionContext> {
    chained_to_floor(1, steps)
}

fn online(step: MigrationStep, seconds: Estimate) -> MigrationStep {
    step.with_compatibility(StepCompatibility::Online)
        .with_duration_seconds(seconds)
}

fn blocking(step: MigrationStep, seconds: Estimate) -> MigrationStep {
    step.with_duration_seconds(seconds)
}

/// The `plan` rendering for a store at schema 1, floor 1.
fn plan_from_baseline(context: &AdmissionContext) -> TestResult<String> {
    render(
        context,
        StoreObservation::new(header(StoreIdentity::Canonical, 1, 1)?),
    )
    .map(|(_, plan)| plan)
}

/// The downtime line for a known bound of `seconds` from schema 1 to a
/// target floor `floor`.
fn bounded(seconds: u64, floor: u16, excluded: &str) -> String {
    bounded_from(1, seconds, floor, "", excluded)
}

/// The downtime line for a known bound of `seconds` from schema `source`
/// to a target floor `floor`, with the resumed-step and excluded-reader
/// clauses.
fn bounded_from(source: u16, seconds: u64, floor: u16, resumed: &str, excluded: &str) -> String {
    format!(
        "Downtime:    at most {seconds} seconds for readers already admitted at schema {source} and built for schema {floor} or later, counting only the steps' own elapsed times{resumed}, not scheduling, retries, reassessment, or delays between steps{excluded}; new opens built for schema {floor} or later wait through every step"
    )
}

/// The clause naming the readers a raised target floor `floor` excludes
/// while others it still admits return.
fn excluded_below(floor: u16) -> String {
    format!(
        "; readers built for a schema below {floor} are refused once a step raising the floor above theirs is recorded, and serve again only through a compatible binary"
    )
}

/// The downtime line when the target floor is above the source schema, so
/// no reader admitted at the source can return.
fn no_bound(source: u16, floor: u16) -> String {
    format!(
        "Downtime:    no bound applies, because the target floor {floor} is above the source schema {source}: every reader admitted at schema {source} is refused once a step raising the floor above its schema is recorded, and serves again only through a compatible binary built for schema {floor} or later; new opens built for schema {floor} or later wait through every step"
    )
}

/// The `plan` rendering of a canonical store at `store` and `floor`, with an
/// optional recorded journal.
fn plan_from(
    context: &AdmissionContext,
    store: u16,
    floor: u16,
    journal: Option<JournalState>,
) -> TestResult<String> {
    let observation = StoreObservation::new(header(StoreIdentity::Canonical, store, floor)?);
    let observation = journal.map_or(observation, |journal| observation.with_journal(journal));
    render(context, observation).map(|(_, plan)| plan)
}

/// A canonical binary at `binary` and `floor` with the given steps.
fn binary(binary: u16, floor: u16, steps: Vec<MigrationStep>) -> TestResult<AdmissionContext> {
    SchemaSupport::new(
        ENGINE,
        StoreIdentity::Canonical,
        schema(binary)?,
        schema(floor)?,
        steps,
    )
    .map(|support| AdmissionContext::new(support, NETWORK))
    .ok_or_else(|| "invalid support".to_owned())
}

const UNKNOWN_DOWNTIME: &str = "Downtime:    unknown for readers already admitted at schema 1 and built for schema 1 or later, because a counted step is not measured or the total overflows; new opens built for schema 1 or later wait through every step";

#[test]
fn online_step_after_an_online_first_step_still_interrupts_serving_readers() -> TestResult {
    let plan = plan_from_baseline(&chained(vec![
        online(step(1, 2, 1, 7)?, Estimate::AtMost(10)),
        online(step(2, 3, 1, 8)?, Estimate::AtMost(20)),
    ])?)?;
    require_line(
        &plan,
        "Step:        schema 1 to 2 (floor 1), online: readers holding an admission at schema 1 keep serving, and other readers built for schema 1 or later wait; at most 10 seconds",
    )?;
    // Only readers admitted again at schema 2 keep serving through the
    // second step; one that missed the gap waits through it.
    require_line(
        &plan,
        "Step:        schema 2 to 3 (floor 1), online: readers holding an admission at schema 2 keep serving, and other readers built for schema 1 or later wait; at most 20 seconds",
    )?;
    require_line(&plan, &bounded(20, 1, ""))
}

#[test]
fn online_step_after_a_blocking_step_counts_toward_the_interruption() -> TestResult {
    let plan = plan_from_baseline(&chained(vec![
        blocking(step(1, 2, 1, 7)?, Estimate::AtMost(30)).with_space_bytes(Estimate::AtMost(10)),
        online(step(2, 3, 1, 8)?, Estimate::AtMost(600)).with_space_bytes(Estimate::AtMost(20)),
    ])?)?;
    require_line(
        &plan,
        "Step:        schema 1 to 2 (floor 1), blocking: readers built for schema 1 or later wait; at most 30 seconds",
    )?;
    require_line(&plan, &bounded(630, 1, ""))?;
    require_line(
        &plan,
        "Space:       at most 30 bytes, reserved in full before the actor starts; the work may use less",
    )
}

#[test]
fn blocking_step_after_an_online_first_step_raises_the_floor() -> TestResult {
    let plan = plan_from_baseline(&chained_to_floor(
        2,
        vec![
            online(step(1, 2, 1, 7)?, Estimate::AtMost(600)),
            blocking(step(2, 3, 2, 8)?, Estimate::AtMost(30)),
        ],
    )?)?;
    require_line(
        &plan,
        "Step:        schema 2 to 3 (floor 2), blocking: readers built for schema 2 or later wait, and readers built below schema 2 are refused once it is recorded; at most 30 seconds",
    )?;
    // Every reader admitted at schema 1 is built below the target floor 2,
    // so the 30-second bound covers nobody and is not printed.
    require_line(&plan, &no_bound(1, 2))
}

#[test]
fn unmeasured_later_online_step_leaves_the_interruption_unknown() -> TestResult {
    let plan = plan_from_baseline(&chained(vec![
        online(step(1, 2, 1, 7)?, Estimate::AtMost(10)).with_space_bytes(Estimate::AtMost(4096)),
        step(2, 3, 1, 8)?.with_compatibility(StepCompatibility::Online),
    ])?)?;
    require_line(&plan, UNKNOWN_DOWNTIME)?;
    require_line(
        &plan,
        "Space:       unknown, because a step is not measured; the actor reserves the measured 4096 bytes before it starts",
    )
}

#[test]
fn overflowing_interruption_is_unknown() -> TestResult {
    let plan = plan_from_baseline(&chained(vec![
        blocking(step(1, 2, 1, 7)?, Estimate::AtMost(u64::MAX)),
        blocking(step(2, 3, 1, 8)?, Estimate::AtMost(1)),
    ])?)?;
    require_line(&plan, UNKNOWN_DOWNTIME)
}

#[test]
fn single_online_step_interrupts_no_admitted_reader() -> TestResult {
    let plan = plan_from_baseline(&AdmissionContext::new(
        upgrading(step(1, 2, 1, 7)?.with_compatibility(StepCompatibility::Online))?,
        NETWORK,
    ))?;
    require_line(
        &plan,
        "Step:        schema 1 to 2 (floor 1), online: readers holding an admission at schema 1 keep serving, and other readers built for schema 1 or later wait; elapsed time not measured",
    )?;
    require_line(
        &plan,
        "Downtime:    none for readers already admitted at schema 1 and built for schema 1 or later, which keep serving through the online step; new opens built for schema 1 or later wait through every step",
    )
}

#[test]
fn zero_second_blocking_step_is_a_bound_not_no_interruption() -> TestResult {
    let plan = plan_from_baseline(&AdmissionContext::new(
        upgrading(blocking(step(1, 2, 1, 7)?, Estimate::AtMost(0)))?,
        NETWORK,
    ))?;
    require_line(
        &plan,
        "Step:        schema 1 to 2 (floor 1), blocking: readers built for schema 1 or later wait; at most 0 seconds",
    )?;
    require_line(&plan, &bounded(0, 1, ""))
}

#[test]
fn raised_floor_names_the_readers_it_refuses() -> TestResult {
    let support = SchemaSupport::new(
        ENGINE,
        StoreIdentity::Canonical,
        schema(2)?,
        schema(2)?,
        vec![blocking(step(1, 2, 2, 7)?, Estimate::AtMost(30))],
    )
    .ok_or_else(|| "invalid support".to_owned())?;
    let context = AdmissionContext::new(support, NETWORK);
    let plan = plan_from_baseline(&context)?;
    require_line(
        &plan,
        "Step:        schema 1 to 2 (floor 2), blocking: readers built for schema 2 or later wait, and readers built below schema 2 are refused once it is recorded; at most 30 seconds",
    )?;
    require_line(&plan, &no_bound(1, 2))?;
    // The JSON document keeps the model's number; only the text withholds it.
    let document = serde_json::to_value(context.assess(StoreObservation::new(header(
        StoreIdentity::Canonical,
        1,
        1,
    )?)))
    .map_err(|error| error.to_string())?;
    if document.pointer("/plan/downtime_seconds") == Some(&json!(30)) {
        Ok(())
    } else {
        Err(format!("unexpected plan in {document}"))
    }
}

/// From schema 2 at floor 1 to floor 2, readers built for schema 2 return
/// within the bound and readers built for schema 1 are refused.
#[test]
fn raised_floor_bounds_only_the_readers_it_still_admits() -> TestResult {
    let context = binary(
        3,
        2,
        vec![blocking(step(2, 3, 2, 7)?, Estimate::AtMost(30))],
    )?;
    let plan = plan_from(&context, 2, 1, None)?;
    require_line(
        &plan,
        "Step:        schema 2 to 3 (floor 2), blocking: readers built for schema 2 or later wait, and readers built below schema 2 are refused once it is recorded; at most 30 seconds",
    )?;
    require_line(&plan, &bounded_from(2, 30, 2, "", &excluded_below(2)))
}

/// Each raise refuses the readers below its own floor once it is recorded;
/// the bound covers only readers the last floor admits, and none when that
/// floor is above the source schema.
#[test]
fn multiple_floor_raises_exclude_readers_step_by_step() -> TestResult {
    let steps = || -> TestResult<Vec<MigrationStep>> {
        Ok(vec![
            blocking(step(3, 4, 2, 7)?, Estimate::AtMost(10)),
            blocking(step(4, 5, 3, 8)?, Estimate::AtMost(20)),
        ])
    };
    let plan = plan_from(&binary(5, 3, steps()?)?, 3, 1, None)?;
    require_line(
        &plan,
        "Step:        schema 3 to 4 (floor 2), blocking: readers built for schema 2 or later wait, and readers built below schema 2 are refused once it is recorded; at most 10 seconds",
    )?;
    require_line(
        &plan,
        "Step:        schema 4 to 5 (floor 3), blocking: readers built for schema 3 or later wait, and readers built below schema 3 are refused once it is recorded; at most 20 seconds",
    )?;
    require_line(&plan, &bounded_from(3, 30, 3, "", &excluded_below(3)))?;

    let plan = plan_from(
        &binary(
            4,
            3,
            vec![
                blocking(step(2, 3, 2, 7)?, Estimate::AtMost(10)),
                blocking(step(3, 4, 3, 8)?, Estimate::AtMost(20)),
            ],
        )?,
        2,
        1,
        None,
    )?;
    require_line(&plan, &no_bound(2, 3))
}

fn journal(floor: u16, compatibility: StepCompatibility) -> TestResult<JournalState> {
    MigrationJournal::new(schema(1)?, schema(2)?, schema(floor)?, [8; 32])
        .map(|journal| JournalState::Recorded(journal.with_compatibility(compatibility)))
        .ok_or_else(|| "invalid journal".to_owned())
}

fn online_journal(floor: u16) -> TestResult<JournalState> {
    journal(floor, StepCompatibility::Online)
}

#[test]
fn resumed_plan_is_bounded_from_the_recorded_header() -> TestResult {
    // The recorded online step is this binary's first step, so the plan
    // resumes it and counts only the later blocking step.
    let context = chained(vec![
        online(step(1, 2, 1, 8)?, Estimate::AtMost(600)),
        blocking(step(2, 3, 1, 9)?, Estimate::AtMost(30)),
    ])?;
    let (status, plan) = render(
        &context,
        StoreObservation::new(header(StoreIdentity::Canonical, 1, 1)?)
            .with_journal(online_journal(1)?),
    )?;
    require_line(
        &status,
        "Work:        resume the recorded step, then any later steps",
    )?;
    require_line(&plan, &bounded(30, 1, ""))?;

    // A resumed blocking step raising the floor above every reader
    // admitted at schema 1 leaves no reader the bound covers.
    let context = chained_to_floor(
        2,
        vec![
            blocking(step(1, 2, 2, 8)?, Estimate::AtMost(40)),
            online(step(2, 3, 2, 9)?, Estimate::AtMost(5)),
        ],
    )?;
    let plan = plan_from(
        &context,
        1,
        1,
        Some(journal(2, StepCompatibility::Blocking)?),
    )?;
    require_line(&plan, &no_bound(1, 2))?;

    // From schema 2 at floor 1, the resumed blocking step counts in full
    // whatever its progress, and readers built for schema 2 return.
    let recorded = MigrationJournal::new(schema(2)?, schema(3)?, schema(2)?, [8; 32])
        .and_then(|journal| {
            StepProgress::new(9, 10).map(|progress| journal.with_progress(progress))
        })
        .ok_or_else(|| "invalid journal".to_owned())?;
    let context = binary(
        4,
        2,
        vec![
            blocking(step(2, 3, 2, 8)?, Estimate::AtMost(40)),
            online(step(3, 4, 2, 9)?, Estimate::AtMost(5)),
        ],
    )?;
    let plan = plan_from(&context, 2, 1, Some(JournalState::Recorded(recorded)))?;
    require_line(
        &plan,
        "Journal:     unfinished blocking step from schema 2 to 3 (floor 2), 9 of 10 units done",
    )?;
    require_line(
        &plan,
        &bounded_from(
            2,
            45,
            2,
            ", the resumed step's in full rather than the remainder its progress suggests",
            &excluded_below(2),
        ),
    )
}

#[test]
fn recorded_online_step_is_scoped_to_readers_at_its_source() -> TestResult {
    let renderings = render(
        &baseline(),
        StoreObservation::new(header(StoreIdentity::Canonical, 1, 1)?)
            .with_journal(online_journal(1)?),
    )?;
    require_in_both(
        &renderings,
        "Journal:     unfinished online step from schema 1 to 2 (floor 1), progress unknown",
    )?;
    require_in_both(&renderings, "Outcome:     blocked (MIGRATION_IN_PROGRESS)")?;
    require_line(
        &renderings.1,
        "Downtime:    for the recorded online step only: readers holding an admission at its source, schema 1, keep serving while it runs, and other readers built for schema 1 or later wait; new opens built for schema 1 or later wait at least until it finishes; later steps, if any, are unknown to this binary",
    )
}

#[test]
fn recorded_blocking_step_names_the_floor_after_it() -> TestResult {
    // A baseline binary waits on a recorded step that keeps the floor. A
    // schema-2 binary without the step is the only one that waits on a
    // recorded step raising the floor to 2: the record already refuses the
    // baseline binary.
    let without_steps = SchemaSupport::new(
        ENGINE,
        StoreIdentity::Canonical,
        schema(2)?,
        schema(2)?,
        Vec::new(),
    )
    .map(|support| AdmissionContext::new(support, NETWORK))
    .ok_or_else(|| "invalid support".to_owned())?;
    let refused = ", and readers built for a schema below 2 are already refused and serve again only through a compatible binary";
    for (context, floor, refused) in [(baseline(), 1, ""), (without_steps, 2, refused)] {
        let renderings = render(
            &context,
            StoreObservation::new(header(StoreIdentity::Canonical, 1, 1)?)
                .with_journal(journal(floor, StepCompatibility::Blocking)?),
        )?;
        require_in_both(
            &renderings,
            &format!(
                "Journal:     unfinished blocking step from schema 1 to 2 (floor {floor}), progress unknown"
            ),
        )?;
        require_in_both(&renderings, "Outcome:     blocked (MIGRATION_IN_PROGRESS)")?;
        require_line(
            &renderings.1,
            &format!("Target:      schema 2, compatibility floor {floor}"),
        )?;
        require_line(
            &renderings.1,
            &format!(
                "Downtime:    for the recorded blocking step only: unknown (not measured); readers built for schema {floor} or later wait while it runs{refused}; new opens built for schema {floor} or later wait at least until it finishes; later steps, if any, are unknown to this binary"
            ),
        )?;
    }
    let renderings = render(
        &baseline(),
        StoreObservation::new(header(StoreIdentity::Canonical, 1, 1)?)
            .with_journal(journal(2, StepCompatibility::Blocking)?),
    )?;
    require_in_both(
        &renderings,
        "Outcome:     refused (STORE_NEWER_THAN_BINARY)",
    )
}

#[test]
fn journal_conflicts_name_the_recorded_class() -> TestResult {
    let canonical = header(StoreIdentity::Canonical, 1, 1)?;
    let cases = [
        // This binary declares the step blocking; the journal records it online.
        (
            AdmissionContext::new(upgrading(step(1, 2, 1, 8)?)?, NETWORK),
            online_journal(1)?,
            "this binary's step from the recorded schema differs in target, floor, checksum, or online or blocking class; unfinished online step from schema 1 to 2 (floor 1), progress unknown",
        ),
        (
            baseline(),
            online_journal(2)?,
            "the recorded online step changes the header's compatibility floor, which no online step does; unfinished online step from schema 1 to 2 (floor 2), progress unknown",
        ),
    ];
    for (context, journal, detail) in cases {
        let renderings = render(
            &context,
            StoreObservation::new(canonical).with_journal(journal),
        )?;
        require_in_both(&renderings, "Outcome:     refused (MIGRATION_IN_PROGRESS)")?;
        require_in_both(&renderings, &format!("Reason:      {detail}"))?;
    }
    Ok(())
}

/// A wallet binary at schema 2 and floor 2 on `engine`, beside a configured
/// PostgreSQL owner job.
fn floor_raising_wallet(engine: StoreEngine) -> TestResult<AdmissionContext> {
    SchemaSupport::new(
        engine,
        StoreIdentity::Wallet,
        schema(2)?,
        schema(2)?,
        Vec::new(),
    )
    .map(|support| AdmissionContext::new(support, NETWORK).with_owner_job())
    .ok_or_else(|| "invalid wallet support".to_owned())
}

/// A READY wallet generation at schema 1 and floor 1 beside a failed
/// upgrade stage at schema 2 and floor 1 whose source cursor expired.
fn expired_upgrade_stage() -> TestResult<StoreObservation> {
    Ok(ready_wallet()?
        .with_staged_generation(
            GenerationObservation::new(header(StoreIdentity::Wallet, 2, 1)?)
                .with_rebuild(RebuildState::Unfinished),
        )
        .with_staged_source_evidence(history_evidence(
            CursorHistory::Verified,
            SourceBinding::Matches,
            10,
        )?))
}

/// The replacement's target is the model's, not the replaced header.
///
/// A trigger keeps the active floor, and a failed upgrade stage at another
/// floor is replaced at this binary's floor. Both text forms print it on
/// both engines, for the writer's request and the owner's staging.
#[test]
fn replacement_prints_its_target_in_both_text_forms() -> TestResult {
    const KEPT_FLOOR: &str = "Target:      schema 2, compatibility floor 1";
    const RAISED_FLOOR: &str = "Target:      schema 2, compatibility floor 2";
    const REPLACE: &str = "Work:        build a fresh generation at the target beside the active one, discarding any staged store";
    const REQUEST: &str = "Work:        record a request that the schema owner stage a fresh generation; it changes no generation";
    const STAGE: &str = "Work:        provision a staged generation for a rebuild";
    let trigger = RebuildTrigger::SourceCursorExpired;
    let triggered = || Ok::<_, String>(ready_wallet_at_two()?.with_rebuild_trigger(trigger));
    let trigger_request = || {
        Ok::<_, String>(
            ready_wallet_at_two()?.with_replacement_request(trigger_request(2, 1, trigger)?),
        )
    };
    let stage_request = || {
        // A writer built for schema 2 at floor 2 records its own header.
        let request = stage_request(2, 2, SourceStanding::CursorExpired)?;
        Ok::<_, String>(
            ready_wallet()?
                .with_staged_generation(
                    GenerationObservation::new(header(StoreIdentity::Wallet, 2, 1)?)
                        .with_rebuild(RebuildState::Unfinished),
                )
                .with_replacement_request(request),
        )
    };
    for (engine, observation, target, work) in [
        (ENGINE, triggered()?, KEPT_FLOOR, REPLACE),
        (ENGINE, expired_upgrade_stage()?, RAISED_FLOOR, REPLACE),
        (StoreEngine::Postgres, triggered()?, KEPT_FLOOR, REQUEST),
        (StoreEngine::Postgres, trigger_request()?, KEPT_FLOOR, STAGE),
        (
            StoreEngine::Postgres,
            expired_upgrade_stage()?,
            RAISED_FLOOR,
            REQUEST,
        ),
        (StoreEngine::Postgres, stage_request()?, RAISED_FLOOR, STAGE),
    ] {
        let renderings = render(&floor_raising_wallet(engine)?, observation)?;
        require_in_both(&renderings, target)?;
        require_in_both(&renderings, work)?;
        require_in_both(&renderings, "Outcome:     pending (REBUILD_REQUIRED)")?;
    }
    Ok(())
}

#[test]
fn store_writer_is_named_for_the_store_it_writes() -> TestResult {
    let derived = render(&floor_raising_wallet(ENGINE)?, expired_upgrade_stage()?)?;
    require_in_both(
        &derived,
        "Next actor:  the wallet store's writer on its normal start",
    )?;
    let canonical = render(&baseline(), StoreObservation::new(StoreContents::Empty))?;
    require_in_both(
        &canonical,
        "Next actor:  the canonical writer (`zinder index`, `zinder run ingest`, or `zinder serve` with ingest) on its normal start",
    )?;
    require_in_both(&canonical, "Target:      schema 1, compatibility floor 1")
}

/// A document without a target keeps the status text it had.
#[test]
fn status_without_a_target_prints_no_target_line() -> TestResult {
    let refused = render(
        &floor_raising_wallet(StoreEngine::Postgres)?,
        ready_wallet()?.with_staged_generation(GenerationObservation::new(header(
            StoreIdentity::Wallet,
            2,
            1,
        )?)),
    )?;
    require_in_both(&refused, "Outcome:     refused (REBUILD_REQUIRED)")?;
    forbid_prefix(&refused, "Target:")?;
    let open = render(
        &baseline(),
        StoreObservation::new(header(StoreIdentity::Canonical, 1, 1)?),
    )?;
    forbid_prefix(&open, "Target:")
}

/// A recorded request that does not fit the pair it is bound to is refused
/// with its defect, while readers of the READY active generation keep
/// serving it.
#[test]
fn invalid_request_is_refused_with_its_defect_until_cleared() -> TestResult {
    let foreign = ReplacementRequest::for_trigger(
        StoreHeader::new(
            StoreIdentity::Wallet,
            Network::ZcashTestnet,
            schema(1)?,
            schema(1)?,
        )
        .ok_or_else(|| "invalid header".to_owned())?,
        RebuildTrigger::SourceCursorExpired,
    );
    let cases = [
        (
            postgres_wallet(),
            ready_wallet()?.with_replacement_request(foreign),
            "foreign_target",
            "its target names another store identity or network",
            "schema 1, compatibility floor 1",
        ),
        (
            postgres_wallet(),
            same_schema_stage()?.with_replacement_request(trigger_request(
                1,
                1,
                RebuildTrigger::SourceCursorExpired,
            )?),
            "trigger_beside_stage",
            "it asks for a trigger's replacement beside a staged generation, where no writer records one",
            "schema 1, compatibility floor 1",
        ),
        (
            postgres_wallet(),
            ready_wallet()?.with_replacement_request(trigger_request(
                2,
                1,
                RebuildTrigger::SourceCursorExpired,
            )?),
            "schema_differs",
            "its target schema is not the replaced generation's: the active schema for a trigger, or the staged schema for a staged generation",
            "schema 1, compatibility floor 1",
        ),
        (
            postgres_wallet_binary(2, None)?,
            ready_wallet_at_two()?.with_replacement_request(trigger_request(
                2,
                2,
                RebuildTrigger::SourceCursorExpired,
            )?),
            "floor_differs",
            "it replaces the active generation at another compatibility floor, which would change which binaries the store admits",
            "schema 2, compatibility floor 1",
        ),
        (
            postgres_wallet(),
            ready_wallet()?.with_replacement_request(stage_request(
                1,
                1,
                SourceStanding::FenceDiverged,
            )?),
            "staged_source_without_stage",
            "it asks to replace a staged generation, and the store holds none",
            "schema 1, compatibility floor 1",
        ),
    ];
    for (context, observation, defect, reason, serving) in cases {
        require_invalid_request(&context, observation, defect, reason, serving)?;
    }
    Ok(())
}

/// A trigger retires only a READY generation, so a trigger's request beside
/// an unfinished one is refused with its defect.
#[test]
fn trigger_request_beside_an_unfinished_generation_is_refused() -> TestResult {
    let renderings = render(
        &postgres_wallet(),
        StoreObservation::new(header(StoreIdentity::Wallet, 1, 1)?)
            .with_rebuild(RebuildState::Unfinished)
            .with_replacement_request(trigger_request(1, 1, RebuildTrigger::SourceCursorExpired)?),
    )?;
    require_in_both(
        &renderings,
        "Reason:      the recorded replacement request does not fit the generations it is bound to, so nothing honors it: it asks for a trigger's replacement of an active generation that is not READY, where no writer records one",
    )
}

/// The refusal of a request with `defect`, which no actor honors, beside a
/// READY active generation at `serving`.
#[allow(
    clippy::large_types_passed_by_value,
    reason = "mirrors AdmissionContext::assess, which consumes the observation"
)]
fn require_invalid_request(
    context: &AdmissionContext,
    observation: StoreObservation,
    defect: &str,
    reason: &str,
    serving: &str,
) -> TestResult {
    const REMEDY: &str = "Remedy:      have the PostgreSQL schema owner clear the request from the active-generation pointer, which changes no generation; the writer records a fresh request if it still observes why one is needed";
    let document =
        serde_json::to_value(context.assess(observation)).map_err(|error| error.to_string())?;
    if document.get("refusal") != Some(&json!({ "request_defect": defect }))
        || document.get("remedy") != Some(&json!("clear_replacement_request"))
        || !document.get("actor").is_some_and(JsonDocument::is_null)
    {
        return Err(format!("{defect}: unexpected document {document}"));
    }
    let renderings = (render_status(&document), render_plan(&document));
    require_in_both(&renderings, "Outcome:     refused (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        &format!(
            "Reason:      the recorded replacement request does not fit the generations it is bound to, so nothing honors it: {reason}"
        ),
    )?;
    require_in_both(&renderings, REMEDY)?;
    require_in_both(
        &renderings,
        &format!(
            "Serving:     the READY active generation at {serving}, which readers keep serving until a replacement is promoted"
        ),
    )?;
    forbid_prefix(&renderings, "Next actor:")?;
    forbid_prefix(&renderings, "Handoff:")
}

/// The recorded target of a request the owner refuses is printed as
/// recorded, so an operator sees what it asked for before clearing it.
#[test]
fn invalid_request_prints_its_recorded_target() -> TestResult {
    let renderings = render(
        &postgres_wallet_binary(2, None)?,
        ready_wallet_at_two()?.with_replacement_request(trigger_request(
            2,
            2,
            RebuildTrigger::ReplayContractChanged,
        )?),
    )?;
    require_in_both(
        &renderings,
        "Request:     the derived writer asked the schema owner to stage a fresh wallet generation on zcash-regtest at schema 2, compatibility floor 2; observed trigger: the canonical replay contract differs from the one the active generation binds",
    )?;
    forbid_prefix(&renderings, "Target:")
}

/// A reorganized stage is caught up or resumed, never replaced.
///
/// Its fence is on a branch the source abandoned in a reorg its writer can
/// follow, so it is unwound even level with or past the active generation.
/// A diverged fence is replaced.
#[test]
fn reorganized_stage_is_caught_up_or_resumed_and_a_diverged_one_replaced() -> TestResult {
    const STANDING: &str = "standing fence_reorganized: its recorded fence is on a branch the source abandoned in a reorg its writer can follow, so the writer unwinds it to the fork point and follows the current branch before any switch, even when its applied event is level with or past the active generation's; the reorg alone never replaces it";
    let ready = interrupted_promotion(RebuildState::Absent)?.with_staged_source_evidence(evidence(
        SourceBinding::FenceReorganized,
        42,
        40,
    )?);
    let renderings = render(&finishing_binary()?, ready)?;
    require_in_both(
        &renderings,
        &format!(
            "Evidence:    cursor verified in the serving history, fence on a branch the source abandoned in a reorg the writer can follow, applied source event 42, source retains events from 30, source tip committed by event unknown; active generation cursor verified in the serving history, applied event 40 of the history that numbered it, fence order not observed; {STANDING}"
        ),
    )?;
    require_in_both(
        &renderings,
        "Work:        unwind the READY staged generation to the fork point of the reorg its fence is on, then extend it along the source's current branch; it switches nothing",
    )?;
    forbid_prefix(&renderings, "Unmet:")?;
    require_line(
        &renderings.1,
        "Space:       not applicable, catching up extends the finished staged data and reserves no rebuild space",
    )?;

    let unfinished = ready_wallet()?
        .with_staged_generation(
            GenerationObservation::new(header(StoreIdentity::Wallet, 2, 1)?)
                .with_rebuild(RebuildState::Unfinished),
        )
        .with_staged_source_evidence(evidence(SourceBinding::FenceReorganized, 42, 40)?);
    let renderings = render(&finishing_binary()?, unfinished)?;
    require_in_both(
        &renderings,
        "Work:        resume the unfinished staged generation: unwind it to the fork point of the reorg its fence is on, then build along the source's current branch",
    )?;
    forbid_prefix(&renderings, "Proposed:")?;

    // On PostgreSQL the writer resumes it too, and requests nothing.
    let unfinished = ready_wallet()?
        .with_staged_generation(
            GenerationObservation::new(header(StoreIdentity::Wallet, 2, 1)?)
                .with_rebuild(RebuildState::Unfinished),
        )
        .with_staged_source_evidence(evidence(SourceBinding::FenceReorganized, 42, 40)?);
    let renderings = render(&postgres_wallet_binary(2, None)?, unfinished)?;
    require_in_both(&renderings, "Next actor:  the derived store's writer")?;
    forbid_prefix(&renderings, "Proposed:")?;
    forbid_prefix(&renderings, "Handoff:")?;

    let diverged = interrupted_promotion(RebuildState::Absent)?
        .with_staged_source_evidence(evidence(SourceBinding::FenceDiverged, 42, 40)?);
    let renderings = render(&finishing_binary()?, diverged)?;
    require_in_both(
        &renderings,
        "Work:        build a fresh generation at the target beside the active one, discarding any staged store",
    )
}

/// An older binary blocked on a failed newer stage, beside an unfinished
/// active generation, reports the observed stage header, but the stage's
/// writer chooses the replacement's floor.
#[test]
fn older_binary_blocked_on_a_failed_newer_stage_names_no_final_floor() -> TestResult {
    let failed = interrupted_promotion(RebuildState::Unfinished)?
        .with_staged_source_evidence(evidence(SourceBinding::FenceDiverged, 42, 40)?);
    let renderings = render(&wallet_binary(1, 1)?, failed)?;
    require_in_both(&renderings, "Outcome:     blocked (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Work:        build a fresh generation at the target beside the active one, discarding any staged store",
    )?;
    require_in_both(&renderings, PROVISIONAL_TARGET)?;

    // A binary built for the stage's schema replaces it at its own floor.
    let failed = interrupted_promotion(RebuildState::Unfinished)?
        .with_staged_source_evidence(evidence(SourceBinding::FenceDiverged, 42, 40)?);
    let renderings = render(&floor_raising_wallet(ENGINE)?, failed)?;
    require_in_both(&renderings, "Target:      schema 2, compatibility floor 2")
}

/// A plan whose measured bounds sum past `u64::MAX` reports its space as
/// unknown, and the actor reserves the exact sum.
#[test]
fn plan_space_beyond_u64_is_unknown_and_reserved_exactly() -> TestResult {
    let steps = vec![
        step(1, 2, 1, 7)?.with_space_bytes(Estimate::AtMost(u64::MAX)),
        step(2, 3, 1, 8)?.with_space_bytes(Estimate::AtMost(2)),
    ];
    let plan = plan_from_baseline(&chained(steps.clone())?)?;
    require_line(
        &plan,
        "Space:       unknown, because the measured bounds sum past 18446744073709551615 bytes; the actor reserves the exact sum, 18446744073709551617 bytes, before it starts",
    )?;
    let renderings = render(
        &chained(steps)?.with_free_bytes(1),
        StoreObservation::new(header(StoreIdentity::Canonical, 1, 1)?),
    )?;
    require_in_both(
        &renderings,
        "Unmet:       INSUFFICIENT_SPACE: a conservative reservation of at least 18446744073709551615 bytes exceeds the 1 byte available; free the reported space for the actor, then restart it",
    )
}

/// A binary built for the failed stage's schema knows its replacement's
/// exact header, even when its rebuild is blocked on space, so it never
/// reports the observed stage's floor as provisional.
#[test]
fn matching_writer_blocked_on_space_names_its_exact_target() -> TestResult {
    let requirements = RebuildRequirements::new()
        .with_space_bytes(Estimate::AtMost(100))
        .requiring(RequiredInput::Node);
    let support = SchemaSupport::new(
        ENGINE,
        StoreIdentity::Wallet,
        schema(2)?,
        schema(2)?,
        Vec::new(),
    )
    .and_then(|support| support.with_rebuild_requirements(requirements))
    .ok_or_else(|| "invalid wallet support".to_owned())?;
    let context = AdmissionContext::new(support, NETWORK)
        .with_free_bytes(2)
        .with_available_inputs([RequiredInput::CanonicalStore, RequiredInput::Node]);
    let failed = interrupted_promotion(RebuildState::Unfinished)?
        .with_staged_source_evidence(evidence(SourceBinding::FenceDiverged, 42, 40)?);
    let renderings = render(&context, failed)?;
    require_in_both(&renderings, "Outcome:     blocked (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Unmet:       INSUFFICIENT_SPACE: a conservative reservation of 100 bytes exceeds the 2 bytes available; free the reported space for the actor, then restart it",
    )?;
    require_in_both(
        &renderings,
        "Work:        build a fresh generation at the target beside the active one, discarding any staged store",
    )?;
    require_in_both(&renderings, "Target:      schema 2, compatibility floor 2")?;
    forbid_text(&renderings, "provisional target")?;
    forbid_text(&renderings, "that schema's writer declares")
}

/// An older PostgreSQL binary blocked on a newer stage names only the
/// stage's schema before the writer records its request, then the exact
/// recorded target, whose floor differs from the observed stage's.
#[test]
fn older_binary_after_a_recorded_request_names_the_exact_target() -> TestResult {
    let observation = || -> TestResult<StoreObservation> {
        Ok(unfinished_upgrade_stage()?
            .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged)
            .with_staged_source_evidence(evidence(SourceBinding::FenceDiverged, 42, 40)?))
    };
    let older = postgres_wallet_binary(1, None)?;

    // Before recording, only the stage's own writer chooses the floor, never
    // below the READY active generation's.
    let renderings = render(&older, observation()?)?;
    require_in_both(&renderings, "Outcome:     blocked (REBUILD_REQUIRED)")?;
    require_in_both(&renderings, PUBLISHED_PROVISIONAL_TARGET)?;

    // Once recorded, the owner stages exactly that target, at floor 2.
    let recorded = || -> TestResult<StoreObservation> {
        Ok(observation()?.with_replacement_request(stage_request(
            2,
            2,
            SourceStanding::FenceDiverged,
        )?))
    };
    let renderings = render(&older, recorded()?)?;
    require_in_both(&renderings, "Outcome:     blocked (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Work:        provision a staged generation for a rebuild",
    )?;
    require_in_both(&renderings, "Target:      schema 2, compatibility floor 2")?;
    forbid_text(&renderings, "provisional target")?;
    forbid_prefix(&renderings, "Proposed:")?;

    // The owner job's view of the same request names the same target.
    let renderings = render(&postgres_wallet_binary(2, None)?, recorded()?)?;
    require_in_both(&renderings, "Target:      schema 2, compatibility floor 2")?;
    require_in_both(&renderings, HONORED)
}

fn forbid_text(renderings: &(String, String), needle: &str) -> TestResult {
    for rendered in [&renderings.0, &renderings.1] {
        if rendered.contains(needle) {
            return Err(format!("unexpected {needle:?} in:\n{rendered}"));
        }
    }
    Ok(())
}

/// An ordinary upgrade supersedes a stale request that happens to name
/// this binary's fresh header.
///
/// The owner honors neither a foreign nor a malformed request at schema 3,
/// compatibility floor 1, because that target is above every observed
/// generation.
#[test]
fn upgrade_supersedes_a_stale_request_that_matches_its_target() -> TestResult {
    const SUPERSEDING: &str = "Handoff:     the schema owner stages a fresh generation at schema 3 for the ordinary upgrade, which supersedes the request recorded for schema 3, compatibility floor 1 and clears it; the writer waits, then rebuilds it";
    let foreign = ReplacementRequest::for_trigger(
        StoreHeader::new(
            StoreIdentity::Wallet,
            Network::ZcashTestnet,
            schema(3)?,
            schema(1)?,
        )
        .ok_or_else(|| "invalid header".to_owned())?,
        RebuildTrigger::SourceCursorExpired,
    );
    let malformed = trigger_request(3, 1, RebuildTrigger::SourceCursorExpired)?;
    for request in [foreign, malformed] {
        let document = serde_json::to_value(
            postgres_wallet_binary(3, None)?
                .assess(ready_wallet_at_two()?.with_replacement_request(request)),
        )
        .map_err(|error| error.to_string())?;
        if document.get("work") != Some(&json!("prepare_rebuild"))
            || document.get("target") != Some(&json!({ "schema": 3, "compat_floor": 1 }))
        {
            return Err(format!("unexpected document {document}"));
        }
        let renderings = (render_status(&document), render_plan(&document));
        require_in_both(&renderings, SUPERSEDING)?;
        forbid_text(&renderings, "stages exactly the target the writer recorded")?;
    }
    Ok(())
}

/// A binary newer than a reorganized stage rebuilds fresh at its own
/// schema rather than unwinding and resuming the stale stage, READY or
/// unfinished.
#[test]
fn newer_binary_rebuilds_fresh_instead_of_resuming_a_reorganized_stage() -> TestResult {
    let ready = interrupted_promotion(RebuildState::Absent)?.with_staged_source_evidence(evidence(
        SourceBinding::FenceReorganized,
        42,
        40,
    )?);
    let unfinished = ready_wallet()?
        .with_staged_generation(
            GenerationObservation::new(header(StoreIdentity::Wallet, 2, 1)?)
                .with_rebuild(RebuildState::Unfinished),
        )
        .with_staged_source_evidence(evidence(SourceBinding::FenceReorganized, 42, 40)?);
    for stage in [ready, unfinished] {
        let document = serde_json::to_value(wallet_binary(3, 1)?.assess(stage))
            .map_err(|error| error.to_string())?;
        if document.get("work") != Some(&json!("rebuild_derived"))
            || document.get("target") != Some(&json!({ "schema": 3, "compat_floor": 1 }))
        {
            return Err(format!("unexpected document {document}"));
        }
        let renderings = (render_status(&document), render_plan(&document));
        require_in_both(&renderings, "Work:        rebuild the derived data")?;
        forbid_prefix(&renderings, "Work:        resume")?;
        forbid_prefix(&renderings, "Work:        unwind")?;
    }
    Ok(())
}

/// A declared step the floor rules forbid leaves no admissible path, so
/// the refusal never claims the binary declares no step.
#[test]
fn declared_step_that_breaks_the_floor_rules_is_no_admissible_path() -> TestResult {
    const REFUSAL: &str = "Reason:      this binary has no admissible upgrade path from schema 2 to 3: it declares no step from schema 2, or that step would lower the store's compatibility floor or change it while online";
    // A blocking step from schema 2 that lowers a store's floor 2 to 1.
    let lowers = SchemaSupport::new(
        ENGINE,
        StoreIdentity::Canonical,
        schema(3)?,
        schema(1)?,
        vec![step(2, 3, 1, 4)?],
    )
    .ok_or_else(|| "invalid lowering support".to_owned())?;
    // An online step from schema 2 that raises a store's floor 1 to 2.
    let raises_online = SchemaSupport::new(
        ENGINE,
        StoreIdentity::Canonical,
        schema(3)?,
        schema(2)?,
        vec![online(step(2, 3, 2, 5)?, Estimate::AtMost(1))],
    )
    .ok_or_else(|| "invalid online support".to_owned())?;
    for (support, floor) in [(lowers, 2), (raises_online, 1)] {
        let renderings = render(
            &AdmissionContext::new(support, NETWORK),
            StoreObservation::new(header(StoreIdentity::Canonical, 2, floor)?),
        )?;
        require_in_both(&renderings, "Outcome:     refused (MIGRATION_REQUIRED)")?;
        require_in_both(&renderings, REFUSAL)?;
    }
    Ok(())
}

const VIEWS: StoreIdentity = StoreIdentity::MaterializedViews;

/// Evidence and standing of a materialized-view stage whose terminal
/// replay-stop marker is present, its cursor otherwise current.
const STOPPED_EVIDENCE: &str = "Evidence:    cursor verified in the serving history, replay-stop marker present, so its replay never resumes, applied source event 42, source retains events from 30, source tip committed by event unknown; active generation cursor verified in the serving history, applied event 40 of the history that numbered it, fence order not observed; standing replay_stopped: its terminal replay-stop marker is present, so it can never serve its views again, whatever its cursor, fence, and replay contract say, and a fresh generation replaces it";

/// The standing a request names for a stage whose replay stopped.
const STOPPED_STANDING: &str = "staged generation's standing replay_stopped: its terminal replay-stop marker is present, so it can never serve its views again, whatever its cursor, fence, and replay contract say, and a fresh generation replaces it";

/// A materialized-view binary on `engine` at schema 2, floor 1.
fn views_binary(engine: StoreEngine) -> TestResult<AdmissionContext> {
    let support = SchemaSupport::new(engine, VIEWS, schema(2)?, schema(1)?, Vec::new())
        .ok_or_else(|| "invalid views support".to_owned())?;
    let context = AdmissionContext::new(support, NETWORK);
    Ok(if engine == StoreEngine::Postgres {
        context.with_owner_job()
    } else {
        context
    })
}

/// A READY materialized-view generation at schema 1 beside a stage at
/// schema 2 marked `rebuild`.
fn views_stage(rebuild: RebuildState) -> TestResult<StoreObservation> {
    Ok(
        StoreObservation::new(header(VIEWS, 1, 1)?).with_staged_generation(
            GenerationObservation::new(header(VIEWS, 2, 1)?).with_rebuild(rebuild),
        ),
    )
}

/// The marker replaces a READY `RocksDB` stage even though its cursor is
/// ahead of the active generation and its fence and contract match.
#[test]
fn stopped_view_stage_is_replaced_even_when_its_cursor_is_current() -> TestResult {
    let observation = views_stage(RebuildState::Absent)?.with_staged_source_evidence(evidence(
        SourceBinding::ReplayStopped,
        42,
        40,
    )?);
    let renderings = render(&views_binary(StoreEngine::RocksDb)?, observation)?;
    require_in_both(&renderings, STOPPED_EVIDENCE)?;
    require_in_both(
        &renderings,
        "Work:        build a fresh generation at the target beside the active one, discarding any staged store",
    )?;
    forbid_text(&renderings, "switch to the READY staged generation")
}

/// On PostgreSQL the writer proposes, and the owner later reads, a
/// staged-source request that names the stopped replay as its reason.
#[test]
fn stopped_view_stage_is_the_reason_of_its_replacement_request() -> TestResult {
    let context = views_binary(StoreEngine::Postgres)?;
    let observation = views_stage(RebuildState::Unfinished)?.with_staged_source_evidence(evidence(
        SourceBinding::ReplayStopped,
        42,
        40,
    )?);
    let renderings = render(&context, observation)?;
    require_in_both(&renderings, STOPPED_EVIDENCE)?;
    require_in_both(
        &renderings,
        &format!(
            "Proposed:    not yet recorded; the derived writer's request asks the schema owner to stage a fresh materialized-views generation on zcash-regtest at schema 2, compatibility floor 1 in place of the staged one; {STOPPED_STANDING}"
        ),
    )?;

    let request = ReplacementRequest::for_staged_source(
        store_header(VIEWS, 2, 1)?,
        SourceStanding::ReplayStopped,
    )
    .ok_or_else(|| "invalid staged-source request".to_owned())?;
    let renderings = render(
        &context,
        views_stage(RebuildState::Unfinished)?.with_replacement_request(request),
    )?;
    require_in_both(
        &renderings,
        &format!(
            "Request:     the derived writer asked the schema owner to stage a fresh materialized-views generation on zcash-regtest at schema 2, compatibility floor 1; {STOPPED_STANDING}"
        ),
    )
}

const SCOPE: &str = "Scope:       schema admission of this candidate binary only; the store's inventory and runtime readiness are not checked";

/// A baseline binary for `identity` on `engine`.
fn baseline_on(engine: StoreEngine, identity: StoreIdentity) -> AdmissionContext {
    AdmissionContext::new(SchemaSupport::baseline(engine, identity), NETWORK)
}

#[test]
fn admitted_header_claims_no_runtime_readiness() -> TestResult {
    for engine in [StoreEngine::RocksDb, StoreEngine::Postgres] {
        let renderings = render(
            &baseline_on(engine, StoreIdentity::Canonical),
            StoreObservation::new(header(StoreIdentity::Canonical, 1, 1)?),
        )?;
        require_in_both(&renderings, SCOPE)?;
        require_line(
            &renderings.1,
            "Readiness:   schema admitted: this candidate binary's schema admits the store and no schema work is pending; the store's inventory and runtime readiness are not checked",
        )?;
        forbid_text(&renderings, "Readiness:   ready")?;
        forbid_text(&renderings, "Readiness:   not ready")?;
    }
    Ok(())
}

#[test]
fn fresh_build_names_the_empty_location_of_each_engine() -> TestResult {
    let untouched = "the existing store stays untouched";
    let postgres = "to run this candidate binary, build the store again in an empty PostgreSQL schema: set `storage.postgres.schema` to a schema that is absent or empty";
    let rocksdb = "to run this candidate binary, build the store again at an empty RocksDB path: set `storage.path`, or `storage.data_dir` whose `canonical` subdirectory the store uses, to a location that is absent or empty";
    let cases = [
        (
            StoreEngine::Postgres,
            StoreContents::Unrecognized,
            postgres,
            untouched,
        ),
        (
            StoreEngine::RocksDb,
            StoreContents::Unrecognized,
            rocksdb,
            untouched,
        ),
    ];
    for (engine, contents, location, existing) in cases {
        let renderings = render(
            &baseline_on(engine, StoreIdentity::Canonical),
            StoreObservation::new(contents),
        )?;
        require_in_both(&renderings, SCOPE)?;
        require_in_both(&renderings, &format!("Remedy:      {location}; {existing}"))?;
        require_line(
            &renderings.1,
            "Readiness:   not admitted: this candidate binary refuses the store, and assessing again cannot change this until an operator acts",
        )?;
        forbid_text(&renderings, "empty path;")?;
        forbid_text(&renderings, "not ready")?;
    }
    Ok(())
}

#[test]
fn fresh_wallet_build_names_the_wallet_location() -> TestResult {
    let cases = [
        (
            StoreEngine::Postgres,
            "in an empty PostgreSQL schema: set `wallet.postgres.schema` to a schema that is absent or empty",
        ),
        (
            StoreEngine::RocksDb,
            "at an empty RocksDB path: set `wallet.path`, or `storage.data_dir` whose `wallet` subdirectory the store uses, to a location that is absent or empty",
        ),
    ];
    for (engine, location) in cases {
        let renderings = render(
            &baseline_on(engine, StoreIdentity::Wallet),
            StoreObservation::new(StoreContents::Unrecognized),
        )?;
        require_in_both(
            &renderings,
            &format!(
                "Remedy:      to run this candidate binary, build the store again {location}; the existing store stays untouched"
            ),
        )?;
    }
    Ok(())
}

fn rocksdb_fixture() -> TestResult<(
    tempfile::TempDir,
    std::path::PathBuf,
    std::path::PathBuf,
    StoreHeader,
)> {
    use zinder_store::store_header_file::{Rebuild, replace};

    let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
    let canonical = directory.path().join("canonical");
    let wallet = directory.path().join("wallet");
    std::fs::create_dir(&canonical).map_err(|error| error.to_string())?;
    std::fs::create_dir(&wallet).map_err(|error| error.to_string())?;
    let wallet_schema = zinder_wallet_rocksdb::RocksDbWalletStore::schema_support()
        .schema()
        .get();
    let canonical_schema = zinder_store::RocksDbCanonicalStore::schema_support()
        .schema()
        .get();
    let wallet_header = store_header(StoreIdentity::Wallet, wallet_schema, wallet_schema)?;
    replace(
        &canonical,
        store_header(StoreIdentity::Canonical, canonical_schema, canonical_schema)?,
        Rebuild::Finished,
        None,
    )
    .map_err(|error| error.to_string())?;
    replace(&wallet, wallet_header, Rebuild::Finished, None).map_err(|error| error.to_string())?;
    Ok((directory, canonical, wallet, wallet_header))
}

async fn assess_rocksdb(
    canonical: &std::path::Path,
    wallet_path: Option<std::path::PathBuf>,
) -> TestResult<(JsonDocument, Vec<JsonDocument>)> {
    let (printed, documents) = super::InspectionTarget::RocksDb {
        path: canonical.to_path_buf(),
        wallet_path,
        network: NETWORK,
    }
    .assess()
    .await
    .map_err(|error| error.to_string())?;
    let parsed: JsonDocument = serde_json::from_str(&printed).map_err(|error| error.to_string())?;
    Ok((parsed, documents))
}

#[tokio::test]
async fn rocksdb_target_assesses_clean_wallet_and_omits_when_disabled() -> TestResult {
    let (_directory, canonical, wallet, _header) = rocksdb_fixture()?;

    let (parsed, documents) = assess_rocksdb(&canonical, Some(wallet)).await?;
    assert_eq!(parsed.get("outcome"), Some(&json!("open")));
    assert_eq!(
        parsed
            .pointer("/wallet/identity")
            .and_then(JsonDocument::as_str),
        Some("wallet")
    );
    assert_eq!(
        parsed
            .pointer("/wallet/outcome")
            .and_then(JsonDocument::as_str),
        Some("open")
    );
    assert_eq!(documents.len(), 2);

    let (parsed, documents) = assess_rocksdb(&canonical, None).await?;
    assert!(parsed.get("wallet").is_none());
    assert_eq!(documents.len(), 1);
    Ok(())
}

#[tokio::test]
async fn rocksdb_target_reports_unfinished_wallet_step_and_rebuild() -> TestResult {
    use zinder_store::store_header_file::{Rebuild, replace};

    let (_directory, canonical, wallet, wallet_header) = rocksdb_fixture()?;

    let from = wallet_header.schema().get();
    let to = from + 1;
    let recorded = MigrationJournal::new(schema(from)?, schema(to)?, schema(from)?, [7; 32])
        .ok_or_else(|| "invalid journal".to_owned())?
        .with_progress(StepProgress::new(3, 8).ok_or_else(|| "invalid progress".to_owned())?);
    replace(&wallet, wallet_header, Rebuild::Finished, Some(recorded))
        .map_err(|error| error.to_string())?;
    let (parsed, documents) = assess_rocksdb(&canonical, Some(wallet.clone())).await?;
    assert_eq!(
        parsed
            .pointer("/wallet/code")
            .and_then(JsonDocument::as_str),
        Some("MIGRATION_IN_PROGRESS")
    );
    assert_eq!(
        parsed
            .pointer("/wallet/journal/progress/completed_units")
            .and_then(JsonDocument::as_u64),
        Some(3)
    );
    require_line(
        &render_status(&documents[1]),
        &format!(
            "Journal:     unfinished blocking step from schema {from} to {to} (floor {from}), 3 of 8 units done"
        ),
    )?;

    replace(&wallet, wallet_header, Rebuild::Unfinished, None)
        .map_err(|error| error.to_string())?;
    let (parsed, documents) = assess_rocksdb(&canonical, Some(wallet)).await?;
    assert_eq!(
        parsed
            .pointer("/wallet/rebuild/state")
            .and_then(JsonDocument::as_str),
        Some("unfinished")
    );
    assert_eq!(
        parsed
            .pointer("/wallet/work")
            .and_then(JsonDocument::as_str),
        Some("rebuild_derived")
    );
    require_line(
        &render_status(&documents[1]),
        "Outcome:     pending (REBUILD_REQUIRED)",
    )?;
    Ok(())
}

mod published_floor;
mod transition_evidence;
