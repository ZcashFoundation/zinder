//! A materialized-view stage replaces a serving generation only on proof
//! that it keeps the history its independently replayed consumers retain.
//!
//! The reorg-incident log follows its own event cursor and keeps incidents
//! after the canonical store prunes their events, so a replacement that
//! replays only the retained events can lack incidents the READY active
//! generation serves, and no replay rebuilds them. Beside a READY active
//! generation, a view stage that every other verdict places current is
//! current only when its engine proved that the stage covers that history
//! itself or holds a verified transfer of it, with each such consumer's
//! cursor at or past the active generation's. A consumer that lags within
//! retained events is caught up. A missing, stale, or incomplete proof
//! holds the stage, and the writer validates again. Across histories only a
//! verified transfer proves anything, because replay never rebuilds rows
//! recorded from another history. The proof decides nothing else: every
//! earlier verdict keeps its precedence, a wallet never needs it, and a
//! stage beside no READY active generation replaces nothing that serves.

use super::*;

const VIEWS: StoreIdentity = StoreIdentity::MaterializedViews;
const UNPROVEN: SourceStanding = SourceStanding::ConsumerHistoryUnproven;

/// Current evidence for a finished view stage at the READY active
/// generation's verified, finished event 9, with `proof` when given.
fn current_with(proof: Option<ConsumerHistory>) -> TestResult<SourceEvidence> {
    let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
    let evidence = SourceEvidence::new(CursorHistory::Verified, SourceBinding::Matches, 9, floor)
        .with_transition_progress(TransitionProgress::Finished)
        .with_active_cursor(
            ActiveCursor::new(CursorHistory::Verified, 9)
                .with_transition_progress(TransitionProgress::Finished),
        );
    Ok(proof.map_or(evidence, |proof| evidence.with_consumer_history(proof)))
}

const BEHIND: SourceStanding = SourceStanding::ConsumerHistoryBehind;

/// Each proof the engine can report, or none, and the standing it gives a
/// placed view stage beside a READY active generation on a shared history.
const PROOFS: [(Option<ConsumerHistory>, SourceStanding); 6] = [
    (None, UNPROVEN),
    (Some(ConsumerHistory::Stale), UNPROVEN),
    (Some(ConsumerHistory::Incomplete), UNPROVEN),
    (Some(ConsumerHistory::Behind), BEHIND),
    (Some(ConsumerHistory::Covered), SourceStanding::Current),
    (Some(ConsumerHistory::Transferred), SourceStanding::Current),
];

/// The work a READY view stage at `staged` gets for a proof's standing.
const fn proof_work(standing: SourceStanding, staged: StoreHeader) -> SchemaWork {
    if matches!(standing, SourceStanding::Current) {
        SchemaWork::PromoteDerived(staged)
    } else if matches!(standing, SourceStanding::ConsumerHistoryBehind) {
        SchemaWork::CatchUpDerived(staged)
    } else {
        SchemaWork::CheckStagedSource(staged)
    }
}

/// Only a covered or transferred history makes a placed view stage current
/// beside a READY active generation; a wallet stage and a view stage beside
/// no READY active generation never need it.
#[test]
fn a_view_stage_is_current_only_on_proven_consumer_history() -> TestResult {
    for (proof, expected) in PROOFS {
        let found = current_with(proof)?;
        assert_eq!(found.standing(VIEWS, true), expected, "{proof:?}");
        assert_eq!(
            found.standing(VIEWS, false),
            SourceStanding::Current,
            "{proof:?}: nothing serves beside the stage"
        );
        assert_eq!(
            found.standing(StoreIdentity::Wallet, true),
            SourceStanding::Current,
            "{proof:?}: a wallet keeps no independently replayed history"
        );
    }
    assert!(!UNPROVEN.requires_fresh_generation());
    assert!(!BEHIND.requires_fresh_generation());
    let target = header(VIEWS, 2, 2)?;
    assert_eq!(
        ReplacementRequest::for_staged_source(target, UNPROVEN),
        None,
        "a fresh generation would replay the same retained events"
    );
    Ok(())
}

/// Every earlier verdict decides before the proof, which only holds a stage
/// that would otherwise switch.
#[test]
fn consumer_history_never_overrides_an_earlier_verdict() -> TestResult {
    let floor = NonZeroU64::new(1).ok_or("nonzero")?;
    let verified = |binding, applied| {
        SourceEvidence::new(CursorHistory::Verified, binding, applied, floor)
            .with_transition_progress(TransitionProgress::Finished)
            .with_active_cursor(
                ActiveCursor::new(CursorHistory::Verified, 9)
                    .with_transition_progress(TransitionProgress::Finished),
            )
    };
    let expired = SourceEvidence::new(
        CursorHistory::Verified,
        SourceBinding::Matches,
        8,
        NonZeroU64::new(10).ok_or("nonzero")?,
    )
    .with_transition_progress(TransitionProgress::Finished);
    let cases = [
        (
            verified(SourceBinding::ReplayStopped, 9),
            SourceStanding::ReplayStopped,
        ),
        (
            SourceEvidence::new(
                CursorHistory::LineageDiffers,
                SourceBinding::Matches,
                9,
                floor,
            ),
            SourceStanding::LineageDiffers,
        ),
        (
            verified(SourceBinding::FenceDiverged, 9),
            SourceStanding::FenceDiverged,
        ),
        (expired, SourceStanding::CursorExpired),
        (
            verified(SourceBinding::FenceReorganized, 9),
            SourceStanding::FenceReorganized,
        ),
        (
            verified(SourceBinding::Matches, 9)
                .with_transition_progress(TransitionProgress::Unfinished),
            SourceStanding::TransitionUnfinished,
        ),
        (
            verified(SourceBinding::Matches, 8),
            SourceStanding::BehindActive,
        ),
        (
            SourceEvidence::new(CursorHistory::Verified, SourceBinding::Matches, 9, floor)
                .with_active_cursor(
                    ActiveCursor::new(CursorHistory::Verified, 9)
                        .with_transition_progress(TransitionProgress::Finished),
                ),
            SourceStanding::Unknown,
        ),
    ];
    for (found, standing) in cases {
        for (proof, _) in PROOFS {
            let found = proof.map_or(found, |proof| found.with_consumer_history(proof));
            assert_eq!(found.standing(VIEWS, true), standing, "{proof:?}");
        }
    }
    Ok(())
}

/// A READY view stage without proven history is validated, not promoted.
///
/// At the binary's schema it is promoted only on proven history. The same
/// proof holds the replacement of a view generation a trigger retires,
/// while its readers keep serving it, and an older binary is blocked on the
/// validation, never on a promotion.
#[test]
fn a_ready_view_stage_without_proof_is_validated_again() -> TestResult {
    let active = header(VIEWS, 1, 1)?;
    let staged = header(VIEWS, 2, 2)?;
    let upgrade = derived_context(StoreEngine::RocksDb, VIEWS, 2, 2)?;
    let replacing = derived_context(StoreEngine::RocksDb, VIEWS, 1, 1)?;
    let older = derived_context(StoreEngine::RocksDb, VIEWS, 2, 2)?;
    let newer = header(VIEWS, 3, 2)?;
    for (proof, standing) in PROOFS {
        let found = current_with(proof)?;
        let label = format!("{proof:?}");
        let upgraded = upgrade.assess(
            StoreObservation::new(StoreContents::Header(active))
                .with_staged_generation(ready(staged))
                .with_staged_source_evidence(found),
        );
        let work = |header| proof_work(standing, header);
        assert_eq!(
            upgraded.disposition(AdmissionRole::Writer),
            Disposition::Perform(work(staged)),
            "{label}"
        );
        let retired = replacing.assess(
            StoreObservation::new(StoreContents::Header(active))
                .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged)
                .with_staged_generation(ready(active))
                .with_staged_source_evidence(found),
        );
        assert_eq!(
            retired.disposition(AdmissionRole::Writer),
            Disposition::Perform(work(active)),
            "{label}: a retired generation's replacement"
        );
        assert!(
            matches!(
                retired.disposition(AdmissionRole::Reader),
                Disposition::Open(admitted) if admitted.store() == active
            ),
            "{label}: readers keep serving the retired generation"
        );
        let blocked = older.assess(
            StoreObservation::new(StoreContents::Header(active))
                .with_staged_generation(ready(newer))
                .with_staged_source_evidence(found),
        );
        assert!(
            matches!(
                blocked.decision(),
                AdmissionDecision::Blocked { work: blocked_work, .. } if *blocked_work == work(newer)
            ),
            "{label}: {:?}",
            blocked.decision()
        );
    }
    Ok(())
}

/// An unfinished view stage keeps building whatever its proof says, on
/// either engine, because its switch revalidates the proof.
#[test]
fn an_unfinished_view_stage_keeps_building_without_proof() -> TestResult {
    let active = header(VIEWS, 1, 1)?;
    let staged = header(VIEWS, 2, 2)?;
    for engine in ENGINES {
        let context = derived_context(engine, VIEWS, 2, 2)?;
        for (proof, _) in PROOFS {
            let observation =
                staged_beside(active, staged).with_staged_source_evidence(current_with(proof)?);
            assert_eq!(
                context
                    .assess(observation)
                    .disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::RebuildDerived(staged)),
                "{engine:?} {proof:?}"
            );
        }
    }
    Ok(())
}

/// The status document reports the proof inside the staged evidence, omits
/// it where none was read, and names the unproven standing.
#[test]
fn the_status_document_reports_the_consumer_history_proof() -> TestResult {
    let active = header(VIEWS, 1, 1)?;
    let staged = header(VIEWS, 2, 2)?;
    let context = derived_context(StoreEngine::RocksDb, VIEWS, 2, 2)?;
    let pair =
        StoreObservation::new(StoreContents::Header(active)).with_staged_generation(ready(staged));
    let incomplete = json(&context.assess(
        pair.with_staged_source_evidence(current_with(Some(ConsumerHistory::Incomplete))?),
    ))?;
    assert!(
        incomplete.contains(r#""transition":"finished","consumer_history":"incomplete"},"#)
            && incomplete.contains(r#""staged_standing":"consumer_history_unproven","#)
            && incomplete.contains(r#""work":"check_staged_source","#),
        "{incomplete}"
    );
    let missing = json(&context.assess(pair.with_staged_source_evidence(current_with(None)?)))?;
    assert!(
        !missing.contains("consumer_history\":")
            && missing.contains(r#""staged_standing":"consumer_history_unproven","#),
        "{missing}"
    );
    let transferred = json(&context.assess(
        pair.with_staged_source_evidence(current_with(Some(ConsumerHistory::Transferred))?),
    ))?;
    assert!(
        transferred.contains(r#""consumer_history":"transferred"},"staged_standing":"current","#)
            && transferred.contains(r#""work":"promote_derived","#),
        "{transferred}"
    );
    Ok(())
}

/// Replay proves consumer history only within one history.
///
/// A READY view generation whose cursor belongs to a replaced, restored, or
/// unrecorded history is replaced by a stage that replays the serving
/// history, which the fence order places at or past it. Replay never
/// rebuilds rows recorded from the old history, so `covered` and `behind`
/// prove nothing there, and nothing transfers the history implicitly: only
/// a verified `transferred` proof promotes the stage. Every other proof
/// holds it for validation, never for a catch-up that could not restore
/// the history, while readers keep serving the retired generation.
#[test]
fn across_histories_only_a_verified_transfer_proves_consumer_history() -> TestResult {
    let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
    let active = header(VIEWS, 1, 1)?;
    let context = derived_context(StoreEngine::RocksDb, VIEWS, 1, 1)?;
    for history in [
        CursorHistory::LineageDiffers,
        CursorHistory::EventDiffers,
        CursorHistory::Unrecorded,
    ] {
        let trigger = RebuildTrigger::for_cursor_history(history)
            .ok_or("an unverified active cursor retires its generation")?;
        let placed =
            SourceEvidence::new(CursorHistory::Verified, SourceBinding::Matches, 50, floor)
                .with_transition_progress(TransitionProgress::Finished)
                .with_active_cursor(
                    ActiveCursor::new(history, 1000).with_fence_order(FenceOrder::AtOrAhead),
                );
        for (proof, _) in PROOFS {
            let found = proof.map_or(placed, |proof| placed.with_consumer_history(proof));
            let expected = if matches!(proof, Some(ConsumerHistory::Transferred)) {
                SourceStanding::Current
            } else {
                UNPROVEN
            };
            let label = format!("{history:?} {proof:?}");
            assert_eq!(found.standing(VIEWS, true), expected, "{label}");
            let assessment = context.assess(
                StoreObservation::new(StoreContents::Header(active))
                    .with_rebuild_trigger(trigger)
                    .with_staged_generation(ready(active))
                    .with_staged_source_evidence(found),
            );
            assert_eq!(
                assessment.disposition(AdmissionRole::Writer),
                Disposition::Perform(proof_work(expected, active)),
                "{label}"
            );
            assert!(
                matches!(
                    assessment.disposition(AdmissionRole::Reader),
                    Disposition::Open(admitted) if admitted.store() == active
                ),
                "{label}: readers keep serving the retired generation"
            );
        }
    }
    Ok(())
}

/// A consumer that lags within retained events is caught up, not held for
/// validation, and its standing is reported.
#[test]
fn a_replayable_consumer_lag_is_caught_up() -> TestResult {
    let active = header(VIEWS, 1, 1)?;
    let staged = header(VIEWS, 2, 2)?;
    let context = derived_context(StoreEngine::RocksDb, VIEWS, 2, 2)?;
    let assessment = context.assess(
        StoreObservation::new(StoreContents::Header(active))
            .with_staged_generation(ready(staged))
            .with_staged_source_evidence(current_with(Some(ConsumerHistory::Behind))?),
    );
    assert_eq!(
        assessment.disposition(AdmissionRole::Writer),
        Disposition::Perform(SchemaWork::CatchUpDerived(staged))
    );
    let document = json(&assessment)?;
    assert!(
        document.contains(
            r#""consumer_history":"behind"},"staged_standing":"consumer_history_behind","#
        ) && document.contains(r#""work":"catch_up_derived","#),
        "{document}"
    );
    Ok(())
}
