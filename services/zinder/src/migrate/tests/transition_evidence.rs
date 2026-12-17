//! Text and JSON of a materialized-view stage's proof of position.
//!
//! The stage's verified cursor is level with or past the READY active
//! generation's, and only the stage's own finished transition, with proof
//! of the active generation's published position, promotes it.

use super::{
    ActiveCursor, AdmissionContext, BEHIND_ACTIVE, CURRENT, CursorHistory, ENGINE, FenceOrder,
    GenerationObservation, JsonDocument, NETWORK, NonZeroU64, RequiredInput, SchemaSupport,
    SourceBinding, SourceEvidence, StoreIdentity, StoreObservation, TestResult, header,
    render_plan, render_status, require_in_both, schema,
};
use zinder_store::schema_admission::{ConsumerHistory, TransitionProgress};

const FINISHED: &str = ", transition finished, so its rows stop at its cursor";
const UNFINISHED: &str = ", transition unfinished, so its rows lead its cursor into the next event";
const PROMOTE: &str = "Work:        switch to the READY staged generation on current source evidence, revalidated under the writer's exclusivity, without rebuilding its data";
const CATCH_UP: &str = "Work:        extend the READY staged generation from its canonical source until it is no longer behind the active generation, or, when the active fence left the source's branch, until it applied the event that committed the source's tip";
const CHECK: &str = "Work:        validate the READY staged generation against its canonical source and the active generation; it switches nothing";
const FINISH_TRANSITION: &str = "Work:        finish the READY staged generation's unfinished view transition from its canonical source, then check its position again and extend it while it is behind the active generation, or behind the source's tip when the active fence left the source's branch; it switches nothing";
const UNKNOWN: &str = "standing unknown: nothing switches until the writer validates it";
const TRANSITION_UNFINISHED: &str = "standing transition_unfinished: the materialized-view stage is partway through a multi-batch transition, so its rows lead its cursor into an event it has not finished; the writer finishes the transition whatever its position, then checks its position again before any switch, and the unfinished transition alone never replaces it";

/// A materialized-view writer at schema 2 that has observed the canonical
/// store.
fn views_writer() -> TestResult<AdmissionContext> {
    SchemaSupport::new(
        ENGINE,
        StoreIdentity::MaterializedViews,
        schema(2)?,
        schema(1)?,
        Vec::new(),
    )
    .map(|support| {
        AdmissionContext::new(support, NETWORK)
            .with_available_inputs([RequiredInput::CanonicalStore])
    })
    .ok_or_else(|| "invalid views support".to_owned())
}

/// A READY materialized-view generation at schema 1 beside a READY stage at
/// schema 2, carrying `evidence`.
fn views_pair(evidence: SourceEvidence) -> TestResult<StoreObservation> {
    Ok(
        StoreObservation::new(header(StoreIdentity::MaterializedViews, 1, 1)?)
            .with_staged_generation(GenerationObservation::new(header(
                StoreIdentity::MaterializedViews,
                2,
                1,
            )?))
            .with_staged_source_evidence(evidence),
    )
}

/// Evidence for a view stage that applied `applied` with `staged` progress
/// beside a verified active cursor at event 40 with `active` progress and
/// fence order `order`, each only where the engine read it.
///
/// Its own replay covers the active generation's consumer history.
fn view_evidence(
    applied: u64,
    staged: Option<TransitionProgress>,
    active: Option<TransitionProgress>,
    order: Option<FenceOrder>,
) -> TestResult<SourceEvidence> {
    let oldest = NonZeroU64::new(30).ok_or_else(|| "invalid oldest event".to_owned())?;
    let mut cursor = ActiveCursor::new(CursorHistory::Verified, 40);
    if let Some(progress) = active {
        cursor = cursor.with_transition_progress(progress);
    }
    if let Some(order) = order {
        cursor = cursor.with_fence_order(order);
    }
    let found = SourceEvidence::new(
        CursorHistory::Verified,
        SourceBinding::Matches,
        applied,
        oldest,
    )
    .with_active_cursor(cursor)
    .with_consumer_history(ConsumerHistory::Covered);
    Ok(staged.map_or(found, |progress| found.with_transition_progress(progress)))
}

/// The `Evidence` line for a view stage at `applied` with the `staged`
/// clause, beside the active cursor with the `active` clause and `fence`
/// order, and `standing`.
fn evidence_line(applied: u64, staged: &str, active: &str, fence: &str, standing: &str) -> String {
    format!(
        "Evidence:    cursor verified in the serving history, fence and replay contract match the source, applied source event {applied}{staged}, source retains events from 30, source tip committed by event unknown, consumer history covered by its own replay; active generation cursor verified in the serving history, applied event 40 of the history that numbered it{active}, {fence}; {standing}"
    )
}

/// The status document of `evidence` beside the view pair, and both of its
/// text renderings.
fn assess(evidence: SourceEvidence) -> TestResult<(JsonDocument, (String, String))> {
    let document = serde_json::to_value(views_writer()?.assess(views_pair(evidence)?))
        .map_err(|error| error.to_string())?;
    let renderings = (render_status(&document), render_plan(&document));
    Ok((document, renderings))
}

/// A level view stage is promoted only on its own finished transition.
///
/// The active generation must also have finished one, or the engine
/// compared published positions at or ahead. Without the stage's own
/// finished transition even `at_or_ahead` leaves its position unknown, and
/// progress read on one side only does too.
#[test]
fn level_view_stage_is_promoted_only_on_proof_of_position() -> TestResult {
    let finished = Some(TransitionProgress::Finished);
    let at_or_ahead = "staged published position at or ahead of the active one";
    let unobserved = "fence order not observed";
    let cases = [
        (
            view_evidence(40, finished, finished, None)?,
            evidence_line(40, FINISHED, FINISHED, unobserved, CURRENT),
            PROMOTE,
        ),
        (
            view_evidence(40, finished, None, Some(FenceOrder::AtOrAhead))?,
            evidence_line(40, FINISHED, "", at_or_ahead, CURRENT),
            PROMOTE,
        ),
        (
            view_evidence(40, None, None, Some(FenceOrder::AtOrAhead))?,
            evidence_line(40, "", "", at_or_ahead, UNKNOWN),
            CHECK,
        ),
        (
            view_evidence(40, None, finished, Some(FenceOrder::AtOrAhead))?,
            evidence_line(40, "", FINISHED, at_or_ahead, UNKNOWN),
            CHECK,
        ),
        (
            view_evidence(40, finished, None, None)?,
            evidence_line(40, FINISHED, "", unobserved, UNKNOWN),
            CHECK,
        ),
        (
            view_evidence(40, None, finished, None)?,
            evidence_line(40, "", FINISHED, unobserved, UNKNOWN),
            CHECK,
        ),
        (
            view_evidence(40, None, None, None)?,
            evidence_line(40, "", "", unobserved, UNKNOWN),
            CHECK,
        ),
    ];
    for (evidence, line, work) in cases {
        let (_, renderings) = assess(evidence)?;
        require_in_both(&renderings, &line)?;
        require_in_both(&renderings, work)?;
    }
    Ok(())
}

/// A view stage whose verified cursor is past the active generation's is
/// promoted on the same proof as a level one.
///
/// One synthetic view transition can span several events, so the later
/// event proves nothing alone: beside an active generation partway through
/// a transition, or one whose progress the engine did not read, the stage's
/// position stays unknown without `at_or_ahead`, and a stage without its own
/// finished transition stays unknown whatever else is proven.
#[test]
fn later_view_stage_needs_the_same_proof_of_position() -> TestResult {
    let finished = Some(TransitionProgress::Finished);
    let unfinished = Some(TransitionProgress::Unfinished);
    let at_or_ahead = "staged published position at or ahead of the active one";
    let unobserved = "fence order not observed";
    let cases = [
        (
            view_evidence(41, finished, finished, None)?,
            evidence_line(41, FINISHED, FINISHED, unobserved, CURRENT),
            PROMOTE,
        ),
        (
            view_evidence(41, finished, unfinished, Some(FenceOrder::AtOrAhead))?,
            evidence_line(41, FINISHED, UNFINISHED, at_or_ahead, CURRENT),
            PROMOTE,
        ),
        (
            view_evidence(41, finished, unfinished, None)?,
            evidence_line(41, FINISHED, UNFINISHED, unobserved, UNKNOWN),
            CHECK,
        ),
        (
            view_evidence(41, finished, None, None)?,
            evidence_line(41, FINISHED, "", unobserved, UNKNOWN),
            CHECK,
        ),
        (
            view_evidence(41, None, finished, Some(FenceOrder::AtOrAhead))?,
            evidence_line(41, "", FINISHED, at_or_ahead, UNKNOWN),
            CHECK,
        ),
        (
            view_evidence(41, None, None, None)?,
            evidence_line(41, "", "", unobserved, UNKNOWN),
            CHECK,
        ),
    ];
    for (evidence, line, work) in cases {
        let (_, renderings) = assess(evidence)?;
        require_in_both(&renderings, &line)?;
        require_in_both(&renderings, work)?;
    }
    Ok(())
}

/// A partial or behind view stage catches up instead of switching.
///
/// A stage partway through its own transition finishes it first. One level
/// with an active generation partway through a transition, or explicitly
/// behind it by published position even with a cursor ahead, catches up.
#[test]
fn partial_or_behind_view_stage_catches_up() -> TestResult {
    let finished = Some(TransitionProgress::Finished);
    let unfinished = Some(TransitionProgress::Unfinished);
    let cases = [
        (
            view_evidence(40, unfinished, finished, Some(FenceOrder::AtOrAhead))?,
            evidence_line(
                40,
                UNFINISHED,
                FINISHED,
                "staged published position at or ahead of the active one",
                TRANSITION_UNFINISHED,
            ),
            FINISH_TRANSITION,
        ),
        (
            view_evidence(40, finished, unfinished, None)?,
            evidence_line(
                40,
                FINISHED,
                UNFINISHED,
                "fence order not observed",
                BEHIND_ACTIVE,
            ),
            CATCH_UP,
        ),
        (
            view_evidence(41, finished, finished, Some(FenceOrder::Behind))?,
            evidence_line(
                41,
                FINISHED,
                FINISHED,
                "staged published position below the active one",
                BEHIND_ACTIVE,
            ),
            CATCH_UP,
        ),
    ];
    for (evidence, line, work) in cases {
        let (_, renderings) = assess(evidence)?;
        require_in_both(&renderings, &line)?;
        require_in_both(&renderings, work)?;
    }
    Ok(())
}

/// A view stage that is otherwise current switches only once it holds the
/// history the active generation's independent consumers retain.
#[test]
fn view_stage_is_promoted_only_on_proof_of_consumer_history() -> TestResult {
    const REPLAY_CONSUMER: &str = "Work:        replay the READY staged generation's lagging consumer from its canonical source until it holds the active generation's history; it switches nothing";
    let finished = Some(TransitionProgress::Finished);
    for (history, clause, standing, work) in [
        (
            ConsumerHistory::Transferred,
            "consumer history transferred and verified",
            "standing current: ",
            PROMOTE,
        ),
        (
            ConsumerHistory::Behind,
            "consumer history behind the active generation's within retained events",
            "standing consumer_history_behind: ",
            REPLAY_CONSUMER,
        ),
        (
            ConsumerHistory::Stale,
            "consumer-history proof older than the active generation's state",
            "standing consumer_history_unproven: ",
            CHECK,
        ),
        (
            ConsumerHistory::Incomplete,
            "consumer history missing rows whose events the source pruned",
            "standing consumer_history_unproven: ",
            CHECK,
        ),
    ] {
        let evidence = view_evidence(40, finished, finished, None)?.with_consumer_history(history);
        let (_, renderings) = assess(evidence)?;
        for rendered in [&renderings.0, &renderings.1] {
            for expected in [clause, standing] {
                if !rendered.contains(expected) {
                    return Err(format!("missing {expected:?} in:\n{rendered}"));
                }
            }
        }
        require_in_both(&renderings, work)?;
    }
    Ok(())
}

/// A level or later view stage beside a verified active cursor whose fence
/// left the source's branch is placed by the source's tip.
///
/// Once the stage finished its own transition, the tip decides whatever the
/// active generation's progress: at the tip it is promoted, and below it it
/// catches up.
#[test]
fn off_branch_view_stage_is_placed_by_the_source_tip() -> TestResult {
    let behind_source = "standing behind_source: the active fence left the source's branch and it has not applied the event that committed the source's tip, so the writer catches it up before any switch";
    for (applied, tip, standing, work) in [
        (40, 40, CURRENT, PROMOTE),
        (41, 41, CURRENT, PROMOTE),
        (41, 42, behind_source, CATCH_UP),
    ] {
        let evidence = view_evidence(
            applied,
            Some(TransitionProgress::Finished),
            Some(TransitionProgress::Unfinished),
            Some(FenceOrder::ActiveOffBranch),
        )?
        .with_source_tip_event(tip);
        let line = evidence_line(
            applied,
            FINISHED,
            UNFINISHED,
            "active fence off the source's branch",
            standing,
        )
        .replace(
            "source tip committed by event unknown",
            &format!("source tip committed by event {tip}"),
        );
        let (_, renderings) = assess(evidence)?;
        require_in_both(&renderings, &line)?;
        require_in_both(&renderings, work)?;
    }
    Ok(())
}

/// The text names transition progress exactly where the status document
/// carries it, and the document carries it only where the engine read it.
#[test]
fn transition_progress_is_printed_only_where_the_document_carries_it() -> TestResult {
    let (read, _) = assess(view_evidence(
        40,
        Some(TransitionProgress::Unfinished),
        Some(TransitionProgress::Finished),
        None,
    )?)?;
    let source = read
        .get("staged_source")
        .ok_or_else(|| format!("no staged_source in {read}"))?;
    if source.get("transition") != Some(&JsonDocument::from("unfinished"))
        || source
            .get("active_cursor")
            .and_then(|cursor| cursor.get("transition"))
            != Some(&JsonDocument::from("finished"))
        || read.get("staged_standing") != Some(&JsonDocument::from("transition_unfinished"))
    {
        return Err(format!("unexpected document {read}"));
    }

    let (unread, renderings) = assess(view_evidence(40, None, None, None)?)?;
    let source = unread
        .get("staged_source")
        .ok_or_else(|| format!("no staged_source in {unread}"))?;
    if source.get("transition").is_some()
        || source
            .get("active_cursor")
            .is_some_and(|cursor| cursor.get("transition").is_some())
    {
        return Err(format!("unread progress reported in {unread}"));
    }
    for rendered in [&renderings.0, &renderings.1] {
        if rendered.contains("transition") {
            return Err(format!("unread progress printed in:\n{rendered}"));
        }
    }
    Ok(())
}
