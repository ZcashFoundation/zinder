//! A materialized-view stage whose replay stopped is replaced, never
//! promoted.
//!
//! The replay-stop marker is terminal, and the stage's cursor, fence, and
//! replay contract can still match the source after it is written. The
//! engine reports the marker as the stage's `replay_stopped` binding, and
//! reports any other binding only after it read the marker absent. A
//! marker it could not read omits the evidence, so the stage's standing is
//! unknown and nothing switches.

use super::*;

const VIEWS: StoreIdentity = StoreIdentity::MaterializedViews;

/// Verified evidence for a stage at the READY active generation's event 9,
/// both with finished transitions, so only the binding tells a stopped
/// stage from a current one.
fn level_with_active(binding: SourceBinding) -> TestResult<SourceEvidence> {
    finished_evidence(binding, 9, 1)
}

/// A stopped replay outranks every verdict on the source, and every other
/// verdict on a stage whose marker was read absent keeps its meaning.
#[test]
fn a_stopped_replay_requires_a_fresh_generation_whatever_its_source_says() -> TestResult {
    let stopped = level_with_active(SourceBinding::ReplayStopped)?;
    for active_ready in [true, false] {
        assert_eq!(
            stopped.standing(VIEWS, active_ready),
            SourceStanding::ReplayStopped
        );
    }
    let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
    for history in [
        CursorHistory::LineageDiffers,
        CursorHistory::EventDiffers,
        CursorHistory::Unrecorded,
    ] {
        let foreign = SourceEvidence::new(history, SourceBinding::ReplayStopped, 9, floor);
        assert_eq!(foreign.standing(VIEWS, true), SourceStanding::ReplayStopped);
    }
    // An exhausted or expired cursor changes nothing about a stopped stage.
    for (applied, oldest) in [(u64::MAX, 1), (8, 10)] {
        assert_eq!(
            evidence(SourceBinding::ReplayStopped, applied, oldest, Some(9))?.standing(VIEWS, true),
            SourceStanding::ReplayStopped
        );
    }
    assert!(SourceStanding::ReplayStopped.requires_fresh_generation());
    for (binding, healthy) in [
        (SourceBinding::Matches, SourceStanding::Current),
        (
            SourceBinding::FenceReorganized,
            SourceStanding::FenceReorganized,
        ),
    ] {
        let found = level_with_active(binding)?;
        assert_eq!(found.standing(VIEWS, true), healthy, "{binding:?}");
        assert!(!healthy.requires_fresh_generation(), "{binding:?}");
    }
    Ok(())
}

/// A READY `RocksDB` view stage at a fully matching position is promoted
/// only while its marker was read absent.
///
/// A stopped stage is replaced at the binary's header, a reorganized one
/// catches up, and one whose marker could not be read is validated first.
/// Readers wait throughout, and the status document reports the stop as
/// the stage's binding and standing.
#[test]
fn a_finished_stopped_stage_is_replaced_and_a_healthy_one_promoted() -> TestResult {
    let active = header(VIEWS, 1, 1)?;
    let staged = header(VIEWS, 2, 2)?;
    let context = derived_context(StoreEngine::RocksDb, VIEWS, 2, 2)?;
    let beside = StoreObservation::new(StoreContents::Header(active));
    for (found, work) in [
        (
            Some(level_with_active(SourceBinding::ReplayStopped)?),
            SchemaWork::ReplaceDerived(staged),
        ),
        (
            Some(level_with_active(SourceBinding::Matches)?),
            SchemaWork::PromoteDerived(staged),
        ),
        (
            Some(level_with_active(SourceBinding::FenceReorganized)?),
            SchemaWork::CatchUpDerived(staged),
        ),
        // An unreadable marker omits the evidence: never a promotion.
        (None, SchemaWork::CheckStagedSource(staged)),
    ] {
        let assessment = context.assess(staged_with(&beside, ready(staged), found));
        let label = format!("{found:?}");
        for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
            assert_eq!(
                assessment.disposition(role),
                Disposition::Perform(work.clone()),
                "{label}: {role:?}"
            );
        }
        assert_eq!(
            assessment.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{label}"
        );
    }
    let stopped = context.assess(staged_with(
        &beside,
        ready(staged),
        Some(level_with_active(SourceBinding::ReplayStopped)?),
    ));
    let document = json(&stopped)?;
    assert!(
        document.contains(r#""binding":"replay_stopped","applied_event":9,"#)
            && document.contains(concat!(
                r#""staged_standing":"replay_stopped","replacement_request":null,"#,
                r#""proposed_replacement_request":null,"outcome":"pending","#,
                r#""code":"REBUILD_REQUIRED","serving":null,"actor":"store_writer","#,
                r#""command":null,"work":"replace_derived","#,
                r#""target":{"schema":2,"compat_floor":2},"#
            )),
        "{document}"
    );
    Ok(())
}

/// An unfinished view stage whose replay stopped is replaced on both
/// engines instead of resumed.
///
/// The `RocksDB` writer builds a fresh store. On PostgreSQL the writer
/// requests one with the stop as its reason, the owner has no work until
/// the request is recorded, and then stages exactly its target. A healthy
/// stage resumes.
#[test]
fn an_unfinished_stopped_stage_is_replaced_through_each_engines_actor() -> TestResult {
    let active = header(VIEWS, 1, 1)?;
    let staged = header(VIEWS, 2, 2)?;
    let stopped = level_with_active(SourceBinding::ReplayStopped)?;
    let request = ReplacementRequest::for_staged_source(staged, SourceStanding::ReplayStopped)
        .ok_or("a stopped replay requires a fresh generation")?;
    for engine in ENGINES {
        let binary = support(engine, VIEWS, 2, 2, Vec::new())?;
        for context in engine_contexts(&binary, engine) {
            let owner_view = StoreObservation::new(StoreContents::Header(active))
                .with_staged_generation(unfinished(staged));
            let writer_view = owner_view.with_staged_source_evidence(stopped);
            let assessment = context.assess(writer_view);
            let label = format!("{engine:?} {context:?}");
            let replacement = match engine {
                StoreEngine::RocksDb => SchemaWork::ReplaceDerived(staged),
                StoreEngine::Postgres => SchemaWork::RequestReplacement(request),
            };
            assert_eq!(
                assessment.disposition(AdmissionRole::Writer),
                Disposition::Perform(replacement),
                "{label}"
            );
            assert_eq!(
                assessment.disposition(AdmissionRole::Reader),
                Disposition::Wait(ReasonCode::RebuildRequired),
                "{label}"
            );
            assert_eq!(
                context
                    .assess(
                        owner_view.with_staged_source_evidence(level_with_active(
                            SourceBinding::Matches
                        )?)
                    )
                    .disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::RebuildDerived(staged)),
                "{label}: a healthy stage resumes"
            );
            if engine == StoreEngine::Postgres {
                assert_eq!(
                    assessment.disposition(AdmissionRole::SchemaOwner),
                    Disposition::NoOwnerWork,
                    "{label}"
                );
                let document = json(&assessment)?;
                assert!(
                    document.contains(
                        r#""reason":{"staged_source":"replay_stopped"}},"outcome":"pending","#
                    ),
                    "{label}: {document}"
                );
                assert_eq!(
                    context
                        .assess(owner_view.with_replacement_request(request))
                        .disposition(AdmissionRole::SchemaOwner),
                    Disposition::Perform(SchemaWork::PrepareRebuild(staged)),
                    "{label}"
                );
            }
        }
    }
    Ok(())
}

/// A stopped replacement of a READY view generation that a trigger
/// retires is replaced at the active header, while readers keep serving
/// the active generation; a healthy one is promoted.
#[test]
fn a_stopped_same_schema_replacement_keeps_readers_on_the_active_generation() -> TestResult {
    let active = header(VIEWS, 1, 1)?;
    let context = derived_context(StoreEngine::RocksDb, VIEWS, 1, 1)?;
    let retired = StoreObservation::new(StoreContents::Header(active))
        .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged);
    for (binding, work) in [
        (
            SourceBinding::ReplayStopped,
            SchemaWork::ReplaceDerived(active),
        ),
        (SourceBinding::Matches, SchemaWork::PromoteDerived(active)),
    ] {
        let assessment = context.assess(staged_with(
            &retired,
            ready(active),
            Some(level_with_active(binding)?),
        ));
        assert_eq!(
            assessment.disposition(AdmissionRole::Writer),
            Disposition::Perform(work),
            "{binding:?}"
        );
        assert!(
            matches!(
                assessment.disposition(AdmissionRole::Reader),
                Disposition::Open(admitted) if admitted.store() == active
            ),
            "{binding:?}"
        );
    }
    Ok(())
}

/// An older binary the stage's floor admits is blocked on replacing a
/// stopped newer stage, never on promoting it.
#[test]
fn an_older_binary_is_blocked_on_replacing_a_stopped_stage() -> TestResult {
    let active = header(VIEWS, 1, 1)?;
    let newer = header(VIEWS, 3, 2)?;
    let context = derived_context(StoreEngine::RocksDb, VIEWS, 2, 2)?;
    let assessment = context.assess(staged_with(
        &StoreObservation::new(StoreContents::Header(active)),
        ready(newer),
        Some(level_with_active(SourceBinding::ReplayStopped)?),
    ));
    assert_eq!(
        assessment.decision(),
        &AdmissionDecision::Blocked {
            actor: Actor::StoreWriter,
            work: SchemaWork::ReplaceDerived(newer),
            unmet: vec![RefusalReason::RebuildUnfinished {
                rebuild_schema: schema(3),
            }],
        }
    );
    assert_eq!(
        refusal(&assessment.disposition(AdmissionRole::Writer)).map(RefusalReason::remedy),
        Some(Remedy::RunRebuildSchema)
    );
    assert_eq!(
        assessment.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired)
    );
    let document = json(&assessment)?;
    assert!(
        document.contains(r#""staged_standing":"replay_stopped","#)
            && document.contains(r#""outcome":"blocked","#)
            && document
                .contains(r#""work":"replace_derived","target":{"schema":3,"compat_floor":2},"#),
        "{document}"
    );
    Ok(())
}
