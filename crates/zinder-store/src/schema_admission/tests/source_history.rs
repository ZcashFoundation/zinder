//! A derived generation resumes only the source history that numbered its
//! cursor, and a replacement never changes the store's compatibility.
//!
//! A cursor's event numbers mean something only in the canonical history
//! that numbered them (ADR-0013 decision 8). A stage switches only on an
//! explicit verdict that its cursor resumes the serving history, its event
//! numbers are compared with the active generation's only inside one
//! history, and across histories only a verified fence order places it. An
//! active generation whose history was replaced, or whose fence diverged
//! beyond recovery, is retired by an explicit trigger. A same-schema
//! replacement keeps the active header, floor included, and a PostgreSQL
//! writer's work names the exact request it records.

use super::*;

fn verified_evidence(applied: u64, active: ActiveCursor) -> TestResult<SourceEvidence> {
    let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
    Ok(SourceEvidence::new(
        CursorHistory::Verified,
        SourceBinding::Matches,
        applied,
        floor,
    )
    .with_active_cursor(active))
}

fn engine_work(engine: StoreEngine, request: ReplacementRequest) -> SchemaWork {
    match engine {
        StoreEngine::RocksDb => SchemaWork::ReplaceDerived(request.target()),
        StoreEngine::Postgres => SchemaWork::RequestReplacement(request),
    }
}

fn assert_serves(disposition: &Disposition, active: StoreHeader, label: &str) {
    assert!(
        matches!(disposition, Disposition::Open(admitted) if admitted.store() == active),
        "{label}: expected the READY active generation to open, got {disposition:?}"
    );
}

/// A replacement at the active schema keeps the active floor.
///
/// The active generation is schema 2 at floor 1, and the binary's own fresh
/// header is schema 2 at floor 2. A trigger, a stage that can never become
/// current, and the PostgreSQL owner's staging all keep floor 1, so a
/// schema-1 binary the store admits is never locked out by a replacement.
#[test]
fn a_same_schema_replacement_keeps_the_active_floor() -> TestResult {
    let trigger = RebuildTrigger::ReplayContractChanged;
    let standing = SourceStanding::CursorExpired;
    let expired = evidence(SourceBinding::Matches, 8, 10, Some(9))?;
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 2, 1)?;
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            for context in engine_contexts(&binary, engine) {
                let context = with_every_input(context);
                let label = format!("{engine:?} {identity:?} {context:?}");
                let triggered = StoreObservation::new(StoreContents::Header(active))
                    .with_rebuild_trigger(trigger);
                assert_eq!(
                    context.assess(triggered).disposition(AdmissionRole::Writer),
                    Disposition::Perform(engine_work(
                        engine,
                        ReplacementRequest::for_trigger(active, trigger)
                    )),
                    "{label}: a trigger replaces at the active header"
                );
                let staged = triggered.with_staged_generation(unfinished(active));
                assert_eq!(
                    context.assess(staged).disposition(AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::RebuildDerived(active)),
                    "{label}: the replacement stage resumes at the active header"
                );
                let failed = staged.with_staged_source_evidence(expired);
                let assessment = context.assess(failed);
                let request = staged_source_request(active, standing)?;
                assert_eq!(
                    assessment.disposition(AdmissionRole::Writer),
                    Disposition::Perform(engine_work(engine, request)),
                    "{label}: a failed replacement stage is replaced at the active header"
                );
                assert_serves(
                    &assessment.disposition(AdmissionRole::Reader),
                    active,
                    &label,
                );
                if engine == StoreEngine::Postgres {
                    let owner_view = StoreObservation::new(StoreContents::Header(active))
                        .with_staged_generation(unfinished(active))
                        .with_replacement_request(request);
                    assert_eq!(
                        context
                            .assess(owner_view)
                            .disposition(AdmissionRole::SchemaOwner),
                        Disposition::Perform(SchemaWork::PrepareRebuild(active)),
                        "{label}: the owner stages the active header, never the binary's floor"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A same-schema stage whose floor differs from the active one never
/// resumes or switches.
///
/// Promoting it would silently change which binaries the store admits, so
/// every acting role refuses it as unusable while readers keep serving the
/// active generation. A binary newer than both replaces it as stale through
/// the ordinary upgrade path instead.
#[test]
fn a_replacement_stage_with_another_floor_never_resumes_or_switches() -> TestResult {
    let trigger = RebuildTrigger::SourceCursorExpired;
    let current = finished_evidence(SourceBinding::Matches, 9, 1)?;
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 2, 1)?;
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            let newer = support(engine, identity, 3, 3, Vec::new())?;
            let conflicting = header(identity, 2, 2)?;
            for stage in [unfinished(conflicting), ready(conflicting)] {
                for context in engine_contexts(&binary, engine) {
                    let context = with_every_input(context);
                    let label = format!("{engine:?} {identity:?} {stage:?} {context:?}");
                    let observation = StoreObservation::new(StoreContents::Header(active))
                        .with_rebuild_trigger(trigger)
                        .with_staged_generation(stage)
                        .with_staged_source_evidence(current);
                    let assessment = context.assess(observation);
                    let expected = if engine == StoreEngine::Postgres
                        && stage.rebuild() == RebuildState::Absent
                    {
                        RebuildCause::ReadyStagedGeneration
                    } else {
                        RebuildCause::ReplacementFloorDiffers
                    };
                    assert_eq!(
                        assessment.decision(),
                        &AdmissionDecision::Refused(RefusalReason::StagedGenerationUnusable {
                            cause: expected
                        }),
                        "{label}"
                    );
                    assert_serves(
                        &assessment.disposition(AdmissionRole::Reader),
                        active,
                        &label,
                    );
                }
                for context in engine_contexts(&newer, engine) {
                    let label = format!("{engine:?} {identity:?} B3 {stage:?} {context:?}");
                    if engine == StoreEngine::Postgres && stage.rebuild() == RebuildState::Absent {
                        continue;
                    }
                    let observation = StoreObservation::new(StoreContents::Header(active))
                        .with_staged_generation(stage);
                    let fresh = header(identity, 3, 3)?;
                    let AdmissionDecision::Pending { work, .. } =
                        context.assess(observation).decision().clone()
                    else {
                        return Err(format!("{label}: a newer binary replaces the stale stage"));
                    };
                    let expected = match engine {
                        StoreEngine::RocksDb => SchemaWork::RebuildDerived(fresh),
                        StoreEngine::Postgres => SchemaWork::PrepareRebuild(fresh),
                    };
                    assert_eq!(work, expected, "{label}");
                }
            }
        }
    }
    Ok(())
}

/// An ordinary upgrade still replaces a failed newer stage at the binary's
/// own header.
#[test]
fn an_upgrade_stage_is_still_replaced_at_the_binary_header() -> TestResult {
    let expired = evidence(SourceBinding::Matches, 8, 10, Some(9))?;
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 1, 1)?;
            let fresh = header(identity, 2, 2)?;
            let request = staged_source_request(fresh, SourceStanding::CursorExpired)?;
            let context = derived_context(engine, identity, 2, 2)?;
            let observation = StoreObservation::new(StoreContents::Header(active))
                .with_staged_generation(unfinished(header(identity, 2, 1)?))
                .with_staged_source_evidence(expired);
            assert_eq!(
                context
                    .assess(observation)
                    .disposition(AdmissionRole::Writer),
                Disposition::Perform(engine_work(engine, request)),
                "{engine:?} {identity:?}"
            );
        }
    }
    Ok(())
}

/// A stage switches only when its cursor resumes the serving history.
///
/// A stage whose cursor carries another lineage, a restored store's stage
/// whose numbered event no longer committed its tip, and a stage that
/// recorded neither are replaced even while their binding matches, their
/// next event is retained, and they are ahead of the active generation. A
/// READY one is never promoted.
#[test]
fn a_stage_from_another_history_is_replaced_never_promoted() -> TestResult {
    let cases = [
        (
            CursorHistory::LineageDiffers,
            SourceStanding::LineageDiffers,
        ),
        (
            CursorHistory::EventDiffers,
            SourceStanding::CursorEventDiffers,
        ),
        (CursorHistory::Unrecorded, SourceStanding::CursorUnrecorded),
    ];
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let staged = header(identity, 2, 2)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        for (history, standing) in cases {
            let floor = NonZeroU64::new(1).ok_or("nonzero")?;
            let found = SourceEvidence::new(history, SourceBinding::Matches, 50, floor)
                .with_active_cursor(ActiveCursor::new(CursorHistory::Verified, 9));
            assert_eq!(
                found.standing(StoreIdentity::Wallet, true),
                standing,
                "{history:?}"
            );
            assert_eq!(
                found.standing(StoreIdentity::Wallet, false),
                standing,
                "{history:?}: unserved too"
            );
            let observation = StoreObservation::new(StoreContents::Header(active))
                .with_staged_generation(ready(staged))
                .with_staged_source_evidence(found);
            assert_eq!(
                context
                    .assess(observation)
                    .disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::ReplaceDerived(staged)),
                "{identity:?} {history:?}"
            );
        }
    }
    Ok(())
}

/// The work a READY stage at `staged` gets for a standing that only its
/// position decides; any other standing is validated again here.
const fn placed_work(standing: SourceStanding, staged: StoreHeader) -> SchemaWork {
    match standing {
        SourceStanding::Current => SchemaWork::PromoteDerived(staged),
        SourceStanding::BehindActive
        | SourceStanding::BehindSource
        | SourceStanding::FenceReorganized
        | SourceStanding::TransitionUnfinished
        | SourceStanding::ConsumerHistoryBehind => SchemaWork::CatchUpDerived(staged),
        SourceStanding::Unknown
        | SourceStanding::ConsumerHistoryUnproven
        | SourceStanding::CursorExpired
        | SourceStanding::CursorExhausted
        | SourceStanding::FenceDiverged
        | SourceStanding::ReplayContractDiffers
        | SourceStanding::LineageDiffers
        | SourceStanding::CursorEventDiffers
        | SourceStanding::CursorUnrecorded
        | SourceStanding::ReplayStopped => SchemaWork::CheckStagedSource(staged),
    }
}

/// Event numbers compare only inside one history.
///
/// Beside an active generation verified in the serving history, the stage's
/// event number decides, whatever fence order is also reported. Beside an
/// active generation from a replaced history, a caught-up stage at event 50
/// of the new history is current although the active one applied event
/// 1000 of the old one, a stage whose fence is genuinely below the active
/// fence catches up, and without a fence order the position is unknown.
#[test]
fn event_numbers_compare_only_on_a_shared_history() -> TestResult {
    let shared = ActiveCursor::new(CursorHistory::Verified, 1000);
    let replaced = ActiveCursor::new(CursorHistory::LineageDiffers, 1000);
    let restored = ActiveCursor::new(CursorHistory::EventDiffers, 1000);
    let cases = [
        (
            shared,
            SourceStanding::BehindActive,
            "shared history, behind",
        ),
        (
            shared.with_fence_order(FenceOrder::AtOrAhead),
            SourceStanding::BehindActive,
            "a fence order never overrides shared event numbers",
        ),
        (
            replaced.with_fence_order(FenceOrder::AtOrAhead),
            SourceStanding::Current,
            "caught up on the new history",
        ),
        (
            restored.with_fence_order(FenceOrder::AtOrAhead),
            SourceStanding::Current,
            "caught up past a restored history",
        ),
        (
            replaced.with_fence_order(FenceOrder::Behind),
            SourceStanding::BehindActive,
            "genuinely behind",
        ),
        (replaced, SourceStanding::Unknown, "no comparable position"),
        (
            ActiveCursor::new(CursorHistory::Unrecorded, 0),
            SourceStanding::Unknown,
            "an unrecorded active cursor never compares by number",
        ),
    ];
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let staged = header(identity, 2, 2)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        for (cursor, standing, label) in cases {
            let found = transferred_by(identity, verified_evidence(50, cursor)?);
            assert_eq!(
                found.standing(StoreIdentity::Wallet, true),
                standing,
                "{label}"
            );
            let work = placed_work(standing, staged);
            let observation = StoreObservation::new(StoreContents::Header(active))
                .with_staged_generation(ready(staged))
                .with_staged_source_evidence(found);
            assert_eq!(
                context
                    .assess(observation)
                    .disposition(AdmissionRole::Writer),
                Disposition::Perform(work),
                "{identity:?} {label}"
            );
        }
    }
    // A stage ahead on the shared history is current.
    assert_eq!(
        verified_evidence(1001, shared)?.standing(StoreIdentity::Wallet, true),
        SourceStanding::Current
    );
    Ok(())
}

/// No builder order lets a stage switch on evidence it was not validated
/// with.
///
/// Evidence attached before its stage, or before the active generation's
/// readiness, is discarded, and a later stage never inherits it. Retention
/// and overflow still rule once the history is verified.
#[test]
fn no_builder_order_promotes_without_proof() -> TestResult {
    let current = verified_evidence(1001, ActiveCursor::new(CursorHistory::Verified, 1000))?;
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let staged = header(identity, 2, 2)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        let beside = StoreObservation::new(StoreContents::Header(active));
        let check = Disposition::Perform(SchemaWork::CheckStagedSource(staged));
        let early = beside
            .with_staged_source_evidence(current)
            .with_staged_generation(ready(staged));
        let restaged = beside
            .with_staged_generation(ready(staged))
            .with_staged_source_evidence(current)
            .with_staged_generation(ready(staged));
        let reread = beside
            .with_staged_generation(ready(staged))
            .with_staged_source_evidence(current)
            .with_rebuild(RebuildState::Absent);
        for (observation, label) in [(early, "early"), (restaged, "restaged"), (reread, "reread")] {
            assert_eq!(
                context
                    .assess(observation)
                    .disposition(AdmissionRole::Writer),
                check,
                "{identity:?} {label}"
            );
        }
    }
    let floor = NonZeroU64::new(20).ok_or("nonzero")?;
    let gapped = SourceEvidence::new(CursorHistory::Verified, SourceBinding::Matches, 10, floor)
        .with_active_cursor(
            ActiveCursor::new(CursorHistory::LineageDiffers, 1000)
                .with_fence_order(FenceOrder::AtOrAhead),
        );
    assert_eq!(
        gapped.standing(StoreIdentity::Wallet, true),
        SourceStanding::CursorExpired
    );
    let exhausted = verified_evidence(u64::MAX, ActiveCursor::new(CursorHistory::Verified, 1))?;
    assert_eq!(
        exhausted.standing(StoreIdentity::Wallet, true),
        SourceStanding::CursorExhausted
    );
    Ok(())
}

/// The status document reports the verdicts, never the lineage or tip.
#[test]
fn the_status_document_reports_history_verdicts_only() -> TestResult {
    let identity = StoreIdentity::Wallet;
    let active = header(identity, 1, 1)?;
    let staged = header(identity, 2, 2)?;
    let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
    let found = verified_evidence(
        50,
        ActiveCursor::new(CursorHistory::LineageDiffers, 1000)
            .with_fence_order(FenceOrder::AtOrAhead),
    )?;
    let observation = StoreObservation::new(StoreContents::Header(active))
        .with_staged_generation(ready(staged))
        .with_staged_source_evidence(found);
    let document = json(&context.assess(observation))?;
    assert!(
        document.contains(concat!(
            r#""staged_source":{"history":"verified","binding":"matches","applied_event":50,"#,
            r#""oldest_retained_event":1,"source_tip_event":null,"active_cursor":{"history":"lineage_differs","#,
            r#""applied_event":1000,"fence_order":"at_or_ahead"}},"staged_standing":"current","#
        )),
        "{document}"
    );
    Ok(())
}

/// An active generation whose source history was replaced, or whose fence
/// diverged beyond recovery, is retired by an explicit trigger.
///
/// A verified cursor yields no trigger, as an ordinary reorg the writer
/// follows does not. Every other verdict on the active cursor yields
/// `SourceHistoryReplaced`, which retires the generation even though its
/// replay contract matches and its next event is retained.
#[test]
fn a_replaced_source_history_retires_the_active_generation() -> TestResult {
    assert_eq!(
        RebuildTrigger::for_cursor_history(CursorHistory::Verified),
        None
    );
    for history in [
        CursorHistory::LineageDiffers,
        CursorHistory::EventDiffers,
        CursorHistory::Unrecorded,
    ] {
        assert_eq!(
            RebuildTrigger::for_cursor_history(history),
            Some(RebuildTrigger::SourceHistoryReplaced),
            "{history:?}"
        );
    }
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 2, 2)?;
            let context = derived_context(engine, identity, 2, 2)?;
            let ready_view = StoreObservation::new(StoreContents::Header(active));
            assert_serves(
                &context
                    .assess(ready_view)
                    .disposition(AdmissionRole::Writer),
                active,
                "an ordinary reorg retires nothing",
            );
            for trigger in [
                RebuildTrigger::SourceHistoryReplaced,
                RebuildTrigger::FenceDiverged,
            ] {
                let assessment = context.assess(ready_view.with_rebuild_trigger(trigger));
                let label = format!("{engine:?} {identity:?} {trigger:?}");
                assert_eq!(
                    assessment.disposition(AdmissionRole::Writer),
                    Disposition::Perform(engine_work(
                        engine,
                        ReplacementRequest::for_trigger(active, trigger)
                    )),
                    "{label}"
                );
                assert_serves(
                    &assessment.disposition(AdmissionRole::Reader),
                    active,
                    &label,
                );
            }
        }
    }
    Ok(())
}

/// A PostgreSQL writer requests exactly what forces the fresh generation.
///
/// With no stage, a trigger is requested as a trigger. A newer stage that
/// can never become current is requested as a staged-source replacement
/// even while a trigger is observed, so the recorded request never retires
/// the READY active generation the older fleet serves. Each owner mode
/// stages exactly the requested target on the recorded request, and the
/// status document keeps the proposed request apart from the recorded one.
#[test]
fn a_writer_requests_exactly_what_forces_the_fresh_generation() -> TestResult {
    let trigger = RebuildTrigger::SourceHistoryReplaced;
    let expired = evidence(SourceBinding::Matches, 8, 10, Some(9))?;
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let stage = header(identity, 2, 1)?;
        let fresh = header(identity, 2, 2)?;
        let staged_request = staged_source_request(fresh, SourceStanding::CursorExpired)?;
        let upgrade = support(StoreEngine::Postgres, identity, 2, 2, Vec::new())?;
        let older = support(StoreEngine::Postgres, identity, 1, 1, Vec::new())?;
        let owner_view = StoreObservation::new(StoreContents::Header(active))
            .with_staged_generation(unfinished(stage));
        let writer_view = StoreObservation::new(StoreContents::Header(active))
            .with_rebuild_trigger(trigger)
            .with_staged_generation(unfinished(stage))
            .with_staged_source_evidence(expired);
        for context in engine_contexts(&upgrade, StoreEngine::Postgres) {
            let context = with_every_input(context);
            let label = format!("{identity:?} {context:?}");
            let proposal = context.assess(writer_view);
            let Disposition::Perform(SchemaWork::RequestReplacement(request)) =
                proposal.disposition(AdmissionRole::Writer)
            else {
                return Err(format!("{label}: the writer requests"));
            };
            assert_eq!(request, staged_request, "{label}");
            let target = request.target();
            let proposed = serde_json::to_string(&request).map_err(|error| error.to_string())?;
            let document = json(&proposal)?;
            assert!(
                document.contains(&format!(
                    r#""replacement_request":null,"proposed_replacement_request":{proposed},"#
                )) && document.contains(
                    r#""work":"request_replacement","target":{"schema":2,"compat_floor":2},"#
                ),
                "{label}: {document}"
            );
            // The owner reads the recorded request and stages exactly it.
            let recorded = owner_view.with_replacement_request(request);
            let staging = context.assess(recorded);
            assert_eq!(
                staging.disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(target)),
                "{label}"
            );
            assert!(
                json(&staging)?.contains(&format!(
                    r#""replacement_request":{proposed},"proposed_replacement_request":null,"#
                )),
                "{label}"
            );
            for older_context in engine_contexts(&older, StoreEngine::Postgres) {
                let older_label = format!("{label} B1 {older_context:?}");
                let assessment = older_context.assess(recorded);
                for role in SERVING_ROLES {
                    assert_serves(&assessment.disposition(role), active, &older_label);
                }
                // A trigger request against the same pair would have
                // retired the active generation under the older writer.
                let retiring = owner_view
                    .with_replacement_request(ReplacementRequest::for_trigger(active, trigger));
                let disposition = older_context
                    .assess(retiring)
                    .disposition(AdmissionRole::Writer);
                assert!(
                    !matches!(disposition, Disposition::Open(_)),
                    "{older_label}: {disposition:?}"
                );
            }
        }
    }
    Ok(())
}

/// Without a stage, a PostgreSQL writer records the trigger itself, and
/// the same-schema owner stages the active header on it in either mode.
#[test]
fn a_trigger_without_a_stage_is_requested_as_a_trigger() -> TestResult {
    let trigger = RebuildTrigger::SourceHistoryReplaced;
    for identity in DERIVED {
        let upgrade = support(StoreEngine::Postgres, identity, 2, 2, Vec::new())?;
        let same = header(identity, 2, 2)?;
        for context in engine_contexts(&upgrade, StoreEngine::Postgres) {
            let label = format!("{identity:?} {context:?} no stage");
            let triggered =
                StoreObservation::new(StoreContents::Header(same)).with_rebuild_trigger(trigger);
            let request = ReplacementRequest::for_trigger(same, trigger);
            let proposal = context.assess(triggered);
            assert_eq!(
                proposal.disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::RequestReplacement(request)),
                "{label}"
            );
            assert!(
                json(&proposal)?
                    .contains(r#""reason":{"rebuild_trigger":"source_history_replaced"}},"#),
                "{label}"
            );
            let recorded = StoreObservation::new(StoreContents::Header(same))
                .with_replacement_request(request);
            assert_eq!(
                context
                    .assess(recorded)
                    .disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(same)),
                "{label}"
            );
        }
    }
    Ok(())
}

fn staged_source_request(
    target: StoreHeader,
    standing: SourceStanding,
) -> TestResult<ReplacementRequest> {
    ReplacementRequest::for_staged_source(target, standing)
        .ok_or_else(|| format!("{standing:?} requires a fresh generation"))
}
