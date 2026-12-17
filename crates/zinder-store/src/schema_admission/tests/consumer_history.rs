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
//! cursor. A missing, stale, or incomplete proof holds the stage, and the
//! writer validates again. The proof decides nothing else: every earlier
//! verdict keeps its precedence, a wallet never needs it, and a stage beside
//! no READY active generation replaces nothing that serves.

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

/// Each proof the engine can report, or none, and whether it lets a view
/// stage switch.
const PROOFS: [(Option<ConsumerHistory>, bool); 5] = [
    (None, false),
    (Some(ConsumerHistory::Stale), false),
    (Some(ConsumerHistory::Incomplete), false),
    (Some(ConsumerHistory::Covered), true),
    (Some(ConsumerHistory::Transferred), true),
];

/// Only a covered or transferred history makes a placed view stage current
/// beside a READY active generation; a wallet stage and a view stage beside
/// no READY active generation never need it.
#[test]
fn a_view_stage_is_current_only_on_proven_consumer_history() -> TestResult {
    for (proof, proven) in PROOFS {
        let found = current_with(proof)?;
        let expected = if proven {
            SourceStanding::Current
        } else {
            UNPROVEN
        };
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
    for (proof, proven) in PROOFS {
        let found = current_with(proof)?;
        let label = format!("{proof:?}");
        let upgraded = upgrade.assess(
            StoreObservation::new(StoreContents::Header(active))
                .with_staged_generation(ready(staged))
                .with_staged_source_evidence(found),
        );
        let work = |header| {
            if proven {
                SchemaWork::PromoteDerived(header)
            } else {
                SchemaWork::CheckStagedSource(header)
            }
        };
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
