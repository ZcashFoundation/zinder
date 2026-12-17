//! Text of the floor a READY active generation has published.
//!
//! A newer stage or a recorded request below it is refused, and a
//! provisional target never falls below it. The observed stage's floor
//! comes from its own header, and only the published floor bounds the one
//! the stage's writer builds.

use super::{
    AdmissionContext, ENGINE, GenerationObservation, JsonDocument, NETWORK, RebuildState,
    RebuildTrigger, SchemaSupport, SourceBinding, SourceStanding, StoreIdentity, StoreObservation,
    TestResult, evidence, forbid_prefix, forbid_text, header, json, postgres_wallet_binary, render,
    render_plan, render_status, require_in_both, schema, stage_request,
};

/// A READY wallet generation at schema 2 and floor 2 beside a stage at
/// schema 3 and `floor`, its rebuild in `rebuild`.
fn floor_pair(floor: u16, rebuild: RebuildState) -> TestResult<StoreObservation> {
    Ok(
        StoreObservation::new(header(StoreIdentity::Wallet, 2, 2)?).with_staged_generation(
            GenerationObservation::new(header(StoreIdentity::Wallet, 3, floor)?)
                .with_rebuild(rebuild),
        ),
    )
}

/// A newer stage below the READY active floor is refused for the stage's
/// own writer, with or without current evidence, and retired.
#[test]
fn newer_stage_below_the_published_floor_is_retired() -> TestResult {
    let writer = SchemaSupport::new(
        ENGINE,
        StoreIdentity::Wallet,
        schema(3)?,
        schema(1)?,
        Vec::new(),
    )
    .map(|support| AdmissionContext::new(support, NETWORK))
    .ok_or_else(|| "invalid wallet support".to_owned())?;
    for observation in [
        floor_pair(1, RebuildState::Absent)?,
        floor_pair(1, RebuildState::Absent)?.with_staged_source_evidence(evidence(
            SourceBinding::Matches,
            42,
            40,
        )?),
        floor_pair(1, RebuildState::Unfinished)?,
    ] {
        let renderings = render(&writer, observation)?;
        require_in_both(&renderings, "Outcome:     refused (REBUILD_REQUIRED)")?;
        require_in_both(
            &renderings,
            "Reason:      the staged generation is unusable: it is newer than the READY active generation but its compatibility floor is below the active one's, so promoting it would admit binaries the published generation refuses",
        )?;
        require_in_both(
            &renderings,
            "Remedy:      retire the staged generation; the active generation stays untouched and the next assessment stages a fresh one",
        )?;
    }
    Ok(())
}

/// A recorded request below the READY active floor is refused until cleared.
///
/// It replaces a newer stage, so it concerns only the stage, and no reader
/// of the active generation is named as serving through it.
#[test]
fn request_below_the_published_floor_is_refused_until_cleared() -> TestResult {
    let observation = floor_pair(2, RebuildState::Unfinished)?
        .with_replacement_request(stage_request(3, 1, SourceStanding::FenceDiverged)?);
    let document = serde_json::to_value(postgres_wallet_binary(3, None)?.assess(observation))
        .map_err(|error| error.to_string())?;
    if document.get("refusal") != Some(&json!({ "request_defect": "floor_below_active" }))
        || document.get("remedy") != Some(&json!("clear_replacement_request"))
        || !document.get("serving").is_some_and(JsonDocument::is_null)
    {
        return Err(format!("unexpected document {document}"));
    }
    let renderings = (render_status(&document), render_plan(&document));
    require_in_both(&renderings, "Outcome:     refused (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Reason:      the recorded replacement request does not fit the generations it is bound to, so nothing honors it: it replaces the newer staged generation at a compatibility floor below the READY active generation's, which would admit binaries the published generation refuses",
    )?;
    require_in_both(
        &renderings,
        "Request:     the derived writer asked the schema owner to stage a fresh wallet generation on zcash-regtest at schema 3, compatibility floor 1; staged generation's standing fence_diverged: its recorded fence left the source's branch and it cannot follow the source back, so a fresh generation replaces it",
    )?;
    forbid_prefix(&renderings, "Serving:")?;
    forbid_prefix(&renderings, "Next actor:")
}

/// An older binary blocked on a newer stage's replacement names the floor
/// the stage's writer declares, raised to the READY active floor, beside a
/// stage already at that floor.
#[test]
fn provisional_target_keeps_the_published_floor() -> TestResult {
    let renderings = render(
        &postgres_wallet_binary(2, None)?,
        floor_pair(2, RebuildState::Unfinished)?
            .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged)
            .with_staged_source_evidence(evidence(SourceBinding::FenceDiverged, 42, 40)?),
    )?;
    require_in_both(&renderings, "Outcome:     blocked (REBUILD_REQUIRED)")?;
    require_in_both(
        &renderings,
        "Target:      schema 3, at the compatibility floor that schema's writer declares, raised to the READY active generation's floor 2 when it declares a lower one; the provisional target and the observed stage record floor 2, which can differ from the floor that writer builds",
    )?;
    require_in_both(
        &renderings,
        "Proposed:    not yet recorded; the derived writer's request asks the schema owner to stage a fresh generation at schema 3 in place of the staged one, at the compatibility floor that schema's writer declares, raised to the READY active generation's floor 2 when it declares a lower one; staged generation's standing fence_diverged: its recorded fence left the source's branch and it cannot follow the source back, so a fresh generation replaces it",
    )
}

/// A READY wallet generation at schema 2 and `active` floor beside a failed
/// schema-4 stage at `staged` floor.
///
/// The stage is unfinished, under a replay contract change, and its fence
/// left the source's branch, so only the schema-4 writer can replace it.
fn failed_newer_stage(active: u16, staged: u16) -> TestResult<StoreObservation> {
    Ok(
        StoreObservation::new(header(StoreIdentity::Wallet, 2, active)?)
            .with_staged_generation(
                GenerationObservation::new(header(StoreIdentity::Wallet, 4, staged)?)
                    .with_rebuild(RebuildState::Unfinished),
            )
            .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged)
            .with_staged_source_evidence(evidence(SourceBinding::FenceDiverged, 42, 40)?),
    )
}

/// A schema-3 binary blocked on a schema-4 stage's replacement separates
/// the provisional, observed, and recorded floors.
///
/// It shows the provisional floor from the target and the observed floor
/// from the stage's header, then the exact floor the schema-4 writer
/// records.
///
/// Beside READY S2/F2, a failed S4/F1 stage is reported provisionally at
/// floor 2, while the stage still records floor 1. Beside READY S2/F1, a
/// failed S4/F3 stage keeps floor 3 for both. Neither number bounds the
/// writer's floor beyond the published one: its recorded request at floor
/// 3 sits above both of the first pair's, and at floor 2 below both of the
/// second's, and each binary then names that request exactly.
#[test]
fn provisional_and_observed_floors_differ_from_the_recorded_floor() -> TestResult {
    let older = postgres_wallet_binary(3, None)?;
    let cases = [
        (
            2,
            1,
            "Target:      schema 4, at the compatibility floor that schema's writer declares, raised to the READY active generation's floor 2 when it declares a lower one; the provisional target records floor 2 and the observed stage floor 1, and either can differ from the floor that writer builds",
            3,
        ),
        (
            1,
            3,
            "Target:      schema 4, at the compatibility floor that schema's writer declares, raised to the READY active generation's floor 1 when it declares a lower one; the provisional target and the observed stage record floor 3, which can differ from the floor that writer builds",
            2,
        ),
    ];
    for (active, staged, provisional, recorded) in cases {
        let document = serde_json::to_value(older.assess(failed_newer_stage(active, staged)?))
            .map_err(|error| error.to_string())?;
        let reported = document
            .get("target")
            .and_then(|target| target.get("compat_floor"));
        let observed = document
            .get("staged")
            .and_then(|stage| stage.get("store"))
            .and_then(|store| store.get("compat_floor"));
        if reported != Some(&json!(active.max(staged))) || observed != Some(&json!(staged)) {
            return Err(format!("unexpected document {document}"));
        }
        let renderings = (render_status(&document), render_plan(&document));
        require_in_both(&renderings, "Outcome:     blocked (REBUILD_REQUIRED)")?;
        require_in_both(&renderings, provisional)?;

        let renderings = render(
            &older,
            failed_newer_stage(active, staged)?.with_replacement_request(stage_request(
                4,
                recorded,
                SourceStanding::FenceDiverged,
            )?),
        )?;
        require_in_both(&renderings, "Outcome:     blocked (REBUILD_REQUIRED)")?;
        require_in_both(
            &renderings,
            "Work:        provision a staged generation for a rebuild",
        )?;
        require_in_both(
            &renderings,
            &format!("Target:      schema 4, compatibility floor {recorded}"),
        )?;
        forbid_prefix(&renderings, "Proposed:")?;
        forbid_text(&renderings, "provisional target")?;
    }
    Ok(())
}
