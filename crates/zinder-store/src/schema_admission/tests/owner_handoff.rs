//! A PostgreSQL derived writer hands a replacement only it can justify to
//! the source-blind schema owner.
//!
//! A rebuild trigger and a staged generation's source evidence are facts the
//! writer reads from the canonical source, which the owner cannot read. When
//! either requires a fresh generation that only the owner can stage, the
//! writer records a `ReplacementRequest` bound to the observed pair, the
//! owner stages the fresh generation on it, and the stage replacement clears
//! it. Each test walks the writer's and the owner's own observations through
//! the whole exchange, so neither role ever waits on the other forever.

use super::*;

const FRESH_STANDINGS: [SourceStanding; 8] = [
    SourceStanding::CursorExpired,
    SourceStanding::CursorExhausted,
    SourceStanding::FenceDiverged,
    SourceStanding::ReplayContractDiffers,
    SourceStanding::LineageDiffers,
    SourceStanding::CursorEventDiffers,
    SourceStanding::CursorUnrecorded,
    SourceStanding::ReplayStopped,
];

/// Evidence with `standing` for a stage beside a READY active generation
/// that applied through event 9.
fn evidence_for(standing: SourceStanding) -> TestResult<SourceEvidence> {
    match standing {
        SourceStanding::CursorExpired => evidence(SourceBinding::Matches, 8, 10, Some(9)),
        SourceStanding::CursorExhausted => evidence(SourceBinding::Matches, u64::MAX, 1, Some(9)),
        SourceStanding::FenceDiverged => evidence(SourceBinding::FenceDiverged, 9, 1, Some(9)),
        SourceStanding::ReplayContractDiffers => {
            evidence(SourceBinding::ReplayContractDiffers, 9, 1, Some(9))
        }
        SourceStanding::Current => finished_evidence(SourceBinding::Matches, 9, 1),
        SourceStanding::BehindActive => evidence(SourceBinding::Matches, 8, 1, Some(9)),
        SourceStanding::BehindSource => off_branch_evidence(8, Some(9)),
        SourceStanding::FenceReorganized => {
            evidence(SourceBinding::FenceReorganized, 9, 1, Some(9))
        }
        SourceStanding::Unknown => evidence(SourceBinding::Matches, 9, 1, None),
        SourceStanding::LineageDiffers => evidence_with_history(CursorHistory::LineageDiffers),
        SourceStanding::CursorEventDiffers => evidence_with_history(CursorHistory::EventDiffers),
        SourceStanding::CursorUnrecorded => evidence_with_history(CursorHistory::Unrecorded),
        SourceStanding::ReplayStopped => evidence(SourceBinding::ReplayStopped, 9, 1, Some(9)),
        SourceStanding::TransitionUnfinished => {
            Ok(evidence(SourceBinding::Matches, 9, 1, Some(9))?
                .with_transition_progress(TransitionProgress::Unfinished))
        }
        // Behind for a materialized-view stage; a wallet stage is current.
        SourceStanding::ConsumerHistoryBehind => {
            Ok(finished_evidence(SourceBinding::Matches, 9, 1)?
                .with_consumer_history(ConsumerHistory::Behind))
        }
        // Unproven for a materialized-view stage; a wallet stage is current.
        SourceStanding::ConsumerHistoryUnproven => {
            Ok(finished_evidence(SourceBinding::Matches, 9, 1)?
                .with_consumer_history(ConsumerHistory::Incomplete))
        }
    }
}

fn staged_request(target: StoreHeader, standing: SourceStanding) -> TestResult<ReplacementRequest> {
    ReplacementRequest::for_staged_source(target, standing)
        .ok_or_else(|| format!("{standing:?} requires a fresh generation"))
}

/// The role's disposition on its own observation.
fn on(
    context: &AdmissionContext,
    observation: &StoreObservation,
    role: AdmissionRole,
) -> Disposition {
    let observation = *observation;
    context.assess(observation).disposition(role)
}

fn assert_serving(disposition: &Disposition, active: StoreHeader, label: &str) {
    assert!(
        matches!(disposition, Disposition::Open(admitted) if admitted.store() == active),
        "{label}: the READY active generation keeps serving, got {disposition:?}"
    );
}

/// A PostgreSQL trigger passes from the writer to the owner and back.
///
/// The writer requests, the owner stages on the request, the stage
/// replacement clears it, and the writer fills the fresh stage. A later
/// source failure of that stage repeats the exchange.
#[test]
fn a_triggered_replacement_hands_off_from_writer_to_owner() -> TestResult {
    let trigger = RebuildTrigger::SourceCursorExpired;
    for identity in DERIVED {
        let active = header(identity, 2, 2)?;
        let binary = support(StoreEngine::Postgres, identity, 2, 2, Vec::new())?;
        for context in engine_contexts(&binary, StoreEngine::Postgres) {
            let label = format!("{identity:?} {context:?}");
            // 1. Only the writer observes the trigger, and asks.
            let owner_view = StoreObservation::new(StoreContents::Header(active));
            let writer_view = owner_view.with_rebuild_trigger(trigger);
            assert_eq!(
                on(&context, &writer_view, AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::RequestReplacement(
                    ReplacementRequest::for_trigger(active, trigger)
                )),
                "{label}"
            );
            assert_eq!(
                on(&context, &writer_view, AdmissionRole::SchemaOwner),
                Disposition::NoOwnerWork,
                "{label}: the writer's request is not owner work"
            );
            assert_serving(
                &on(&context, &writer_view, AdmissionRole::Reader),
                active,
                &label,
            );
            assert_serving(
                &on(&context, &owner_view, AdmissionRole::SchemaOwner),
                active,
                &label,
            );
            // 2. The recorded request is what the owner acts on.
            let request = ReplacementRequest::for_trigger(active, trigger);
            let requested_owner = owner_view.with_replacement_request(request);
            let requested_writer = writer_view.with_replacement_request(request);
            assert_eq!(
                on(&context, &requested_owner, AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(active)),
                "{label}"
            );
            assert_eq!(
                on(&context, &requested_writer, AdmissionRole::Writer),
                Disposition::Wait(ReasonCode::RebuildRequired),
                "{label}: the writer never requests twice"
            );
            for observation in [requested_owner, requested_writer] {
                assert_serving(
                    &on(&context, &observation, AdmissionRole::Reader),
                    active,
                    &label,
                );
            }
            let document = json(&context.assess(requested_owner))?;
            let recorded = serde_json::to_string(&request).map_err(|error| error.to_string())?;
            assert!(
                document.contains(&format!(
                    concat!(
                        r#""rebuild_trigger":null,"staged":null,"staged_source":null,"#,
                        r#""staged_standing":null,"#,
                        r#""replacement_request":{},"proposed_replacement_request":null,"#,
                        r#""outcome":"pending","code":"REBUILD_REQUIRED","#,
                        r#""serving":{{"schema":2,"compat_floor":2}},"#
                    ),
                    recorded
                )) && document.contains(
                    r#""work":"prepare_rebuild","target":{"schema":2,"compat_floor":2},"#
                ),
                "{label}: {document}"
            );
            // 3. Staging replaces the pair, which clears the request.
            assert_fresh_stage_resumes(&context, &writer_view, &requested_owner, active, &label)?;
        }
    }
    Ok(())
}

/// After the owner staged, the request is gone, the writer fills the fresh
/// stage without asking again, and a source failure of that stage starts a
/// new exchange bound to the new pair.
fn assert_fresh_stage_resumes(
    context: &AdmissionContext,
    writer_view: &StoreObservation,
    requested_owner: &StoreObservation,
    active: StoreHeader,
    label: &str,
) -> TestResult {
    let writer_view = *writer_view;
    let requested_owner = *requested_owner;
    let staged_owner = requested_owner.with_staged_generation(unfinished(active));
    let staged_writer = writer_view.with_staged_generation(unfinished(active));
    assert_eq!(
        staged_owner,
        StoreObservation::new(StoreContents::Header(active))
            .with_staged_generation(unfinished(active)),
        "{label}: a request never survives the stage it was not recorded against"
    );
    for standing in [None, Some(SourceStanding::Current)] {
        let found = standing.map(evidence_for).transpose()?;
        let resumed = staged_with(&writer_view, unfinished(active), found);
        assert_eq!(
            on(context, &resumed, AdmissionRole::Writer),
            Disposition::Perform(SchemaWork::RebuildDerived(active)),
            "{label} {standing:?}: the fresh stage resumes"
        );
    }
    assert_serving(
        &on(context, &staged_owner, AdmissionRole::SchemaOwner),
        active,
        label,
    );
    for standing in FRESH_STANDINGS {
        let failed = staged_writer.with_staged_source_evidence(evidence_for(standing)?);
        assert_eq!(
            on(context, &failed, AdmissionRole::Writer),
            Disposition::Perform(SchemaWork::RequestReplacement(staged_request(
                active, standing
            )?)),
            "{label} {standing:?}"
        );
        let request = staged_request(active, standing)?;
        assert_eq!(
            on(
                context,
                &staged_owner.with_replacement_request(request),
                AdmissionRole::SchemaOwner
            ),
            Disposition::Perform(SchemaWork::PrepareRebuild(active)),
            "{label} {standing:?}"
        );
        assert_eq!(
            on(
                context,
                &failed.with_replacement_request(request),
                AdmissionRole::Writer
            ),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{label} {standing:?}"
        );
        let restaged = failed
            .with_replacement_request(request)
            .with_staged_generation(unfinished(active));
        assert_eq!(
            on(context, &restaged, AdmissionRole::Writer),
            Disposition::Perform(SchemaWork::RebuildDerived(active)),
            "{label} {standing:?}: the replacement stage resumes"
        );
    }
    Ok(())
}

/// A stage that can never become current passes to the owner.
///
/// Its source expired or diverged while it was built: the writer requests,
/// the owner stages a fresh one, and the writer resumes the fresh one. The
/// request never becomes the owner's evidence.
#[test]
fn a_stage_that_can_never_become_current_hands_off_to_the_owner() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let staged = header(identity, 2, 2)?;
        let binary = support(StoreEngine::Postgres, identity, 2, 2, Vec::new())?;
        for context in engine_contexts(&binary, StoreEngine::Postgres) {
            let owner_view = StoreObservation::new(StoreContents::Header(active))
                .with_staged_generation(unfinished(staged));
            for standing in FRESH_STANDINGS {
                let label = format!("{identity:?} {standing:?} {context:?}");
                let writer_view = owner_view.with_staged_source_evidence(evidence_for(standing)?);
                assert_eq!(
                    on(&context, &writer_view, AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::RequestReplacement(staged_request(
                        staged, standing
                    )?)),
                    "{label}"
                );
                assert_eq!(
                    on(&context, &owner_view, AdmissionRole::SchemaOwner),
                    Disposition::NoOwnerWork,
                    "{label}: the owner sees only the unfinished stage"
                );
                let request = staged_request(staged, standing)?;
                let requested = owner_view.with_replacement_request(request);
                let assessment = context.assess(requested);
                assert_eq!(
                    assessment.disposition(AdmissionRole::SchemaOwner),
                    Disposition::Perform(SchemaWork::PrepareRebuild(staged)),
                    "{label}"
                );
                assert_eq!(
                    on(
                        &context,
                        &writer_view.with_replacement_request(request),
                        AdmissionRole::Writer
                    ),
                    Disposition::Wait(ReasonCode::RebuildRequired),
                    "{label}"
                );
                for observation in [writer_view, requested] {
                    assert_eq!(
                        on(&context, &observation, AdmissionRole::Reader),
                        Disposition::Wait(ReasonCode::RebuildRequired),
                        "{label}"
                    );
                }
                let document = json(&assessment)?;
                assert!(
                    document.contains(r#""staged_source":null,"staged_standing":"unknown","replacement_request":{"target":{"#),
                    "{label}: a request is reported beside, never as, evidence: {document}"
                );
                let restaged = requested.with_staged_generation(unfinished(staged));
                assert_eq!(
                    on(&context, &restaged, AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::RebuildDerived(staged)),
                    "{label}: the fresh stage resumes"
                );
                assert_eq!(
                    on(&context, &restaged, AdmissionRole::SchemaOwner),
                    Disposition::NoOwnerWork,
                    "{label}"
                );
            }
        }
    }
    Ok(())
}

/// A request asks for a fresh generation and nothing else.
///
/// It is built only for standings that rule a stage out, never survives a
/// new stage, changes nothing on `RocksDB`, and is refused where no derived
/// data can exist. An orphan staged-source request is kept as recorded,
/// and a binary newer than the active generation replaces it through the
/// ordinary path, whose staging clears it.
#[test]
fn a_request_only_ever_stages_a_fresh_generation() -> TestResult {
    for standing in [
        SourceStanding::Unknown,
        SourceStanding::Current,
        SourceStanding::BehindActive,
        SourceStanding::BehindSource,
        SourceStanding::FenceReorganized,
    ] {
        assert_eq!(
            ReplacementRequest::for_staged_source(header(StoreIdentity::Wallet, 2, 2)?, standing),
            None,
            "{standing:?}"
        );
    }
    for identity in DERIVED {
        let request = staged_request(header(identity, 2, 2)?, SourceStanding::FenceDiverged)?;
        let active = header(identity, 1, 1)?;
        let alone = StoreObservation::new(StoreContents::Header(active));
        let orphan = alone.with_replacement_request(request);
        assert_ne!(orphan, alone, "{identity:?}: a recorded request is kept");
        for context in engine_contexts(
            &support(StoreEngine::Postgres, identity, 2, 2, Vec::new())?,
            StoreEngine::Postgres,
        ) {
            assert_eq!(
                context.assess(orphan).decision(),
                context.assess(alone).decision(),
                "{identity:?}: a newer binary supersedes an orphan through the ordinary path"
            );
        }
        let beside = alone.with_staged_generation(ready(header(identity, 2, 2)?));
        let rocksdb = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        let evidenced = beside.with_staged_source_evidence(evidence_for(SourceStanding::Current)?);
        for observation in [beside, evidenced] {
            assert_eq!(
                rocksdb
                    .assess(observation.with_replacement_request(request))
                    .decision(),
                rocksdb.assess(observation).decision(),
                "{identity:?}: a RocksDB writer acts on its own evidence"
            );
        }
    }
    for engine in ENGINES {
        let context = with_every_input(AdmissionContext::new(canonical_v3(engine)?, NETWORK));
        for contents in [canonical(3, 3)?, StoreContents::Empty] {
            let assessment =
                context.assess(StoreObservation::new(contents).with_replacement_request(
                    ReplacementRequest::for_trigger(
                        header(StoreIdentity::Canonical, 3, 3)?,
                        RebuildTrigger::ReplayContractChanged,
                    ),
                ));
            assert_refused_everywhere(
                &assessment,
                ReasonCode::RebuildRequired,
                Remedy::RebuildOnFreshPath,
            );
        }
    }
    Ok(())
}

/// A newer binary replaces an interrupted same-schema replacement at its
/// own header, through the ordinary upgrade path.
///
/// The stage was replacing a READY active generation that a trigger
/// retired, and the owner's `PrepareRebuild` cleared the writer's request.
/// A binary newer than both treats the stage as stale whether or not it
/// observes the trigger or a request: on PostgreSQL its owner, in either
/// mode, stages at its own header without a writer request, and on `RocksDB`
/// its writer rebuilds. Readers wait. The newer writer never records a
/// request against the older pair, whether it starts before or after its
/// owner, and an older or excluded binary never acts.
#[test]
fn a_newer_binary_replaces_an_interrupted_same_schema_replacement() -> TestResult {
    let trigger = RebuildTrigger::ReplayContractChanged;
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 2, 2)?;
            let fresh = header(identity, 3, 3)?;
            let mut stages = vec![unfinished(active)];
            if engine == StoreEngine::RocksDb {
                stages.push(ready(active));
            }
            for context in engine_contexts(&support(engine, identity, 3, 3, Vec::new())?, engine) {
                for stage in &stages {
                    let label = format!("{engine:?} {identity:?} {stage:?} {context:?}");
                    let interrupted = StoreObservation::new(StoreContents::Header(active))
                        .with_staged_generation(*stage);
                    let triggered = interrupted.with_rebuild_trigger(trigger);
                    for view in same_schema_views(engine, active, &interrupted, trigger)? {
                        assert_replaced_at_own_header(&context, engine, &view, fresh, &label);
                    }
                    if engine == StoreEngine::Postgres {
                        assert_newer_stage_handed_back(identity, &triggered, fresh, &label)?;
                    }
                    assert_older_binaries_never_replace(engine, identity, &triggered, &label)?;
                }
            }
        }
    }
    Ok(())
}

/// What any role can observe of an interrupted same-schema replacement.
///
/// That is nothing beside the stage, the writer's trigger, and on
/// PostgreSQL a request the same-schema writer recorded before the newer
/// binary started.
fn same_schema_views(
    engine: StoreEngine,
    active: StoreHeader,
    interrupted: &StoreObservation,
    trigger: RebuildTrigger,
) -> TestResult<Vec<StoreObservation>> {
    let interrupted = *interrupted;
    let triggered = interrupted.with_rebuild_trigger(trigger);
    let mut views = vec![interrupted, triggered];
    if engine == StoreEngine::Postgres {
        for request in [
            ReplacementRequest::for_trigger(active, trigger),
            staged_request(active, SourceStanding::CursorExpired)?,
        ] {
            views.push(interrupted.with_replacement_request(request));
            views.push(triggered.with_replacement_request(request));
        }
    }
    Ok(views)
}

/// The newer binary's actor replaces the stage at its own header, its
/// writer never requests, and its readers wait.
fn assert_replaced_at_own_header(
    context: &AdmissionContext,
    engine: StoreEngine,
    view: &StoreObservation,
    fresh: StoreHeader,
    label: &str,
) {
    let view = *view;
    let assessment = context.assess(view);
    match engine {
        StoreEngine::RocksDb => assert_eq!(
            assessment.disposition(AdmissionRole::Writer),
            Disposition::Perform(SchemaWork::RebuildDerived(fresh)),
            "{label} {view:?}"
        ),
        StoreEngine::Postgres => {
            assert_eq!(
                assessment.disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(fresh)),
                "{label} {view:?}: the owner stages without a writer request"
            );
            assert_eq!(
                assessment.disposition(AdmissionRole::Writer),
                Disposition::Wait(ReasonCode::RebuildRequired),
                "{label} {view:?}: the writer waits for its owner"
            );
        }
    }
    assert_eq!(
        assessment.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired),
        "{label} {view:?}"
    );
}

/// The newer PostgreSQL writer fills the stage its owner prepared.
///
/// The same-schema binaries step aside: their readers keep serving the
/// READY active generation, their owner is not handed the newer stage, and
/// their writer is excluded from it.
fn assert_newer_stage_handed_back(
    identity: StoreIdentity,
    triggered: &StoreObservation,
    fresh: StoreHeader,
    label: &str,
) -> TestResult {
    let triggered = *triggered;
    let active = header(identity, 2, 2)?;
    let newer = support(StoreEngine::Postgres, identity, 3, 3, Vec::new())?;
    let same = support(StoreEngine::Postgres, identity, 2, 2, Vec::new())?;
    let restaged = StoreObservation::new(StoreContents::Header(active))
        .with_staged_generation(unfinished(fresh));
    for context in engine_contexts(&newer, StoreEngine::Postgres) {
        assert_eq!(
            on(&context, &restaged, AdmissionRole::Writer),
            Disposition::Perform(SchemaWork::RebuildDerived(fresh)),
            "{label}: the newer writer fills its own stage"
        );
        assert_eq!(
            on(&context, &restaged, AdmissionRole::SchemaOwner),
            Disposition::NoOwnerWork,
            "{label}"
        );
    }
    for context in engine_contexts(&same, StoreEngine::Postgres) {
        for role in SERVING_ROLES {
            assert_serving(&on(&context, &restaged, role), active, label);
        }
        let writer = context.assess(triggered.with_staged_generation(unfinished(fresh)));
        assert_eq!(
            writer.disposition(AdmissionRole::Writer),
            Disposition::Refuse(RefusalReason::StoreNewerThanBinary {
                minimum_schema: schema(3)
            }),
            "{label}: the same-schema writer never rebuilds the newer stage"
        );
        assert_serving(&writer.disposition(AdmissionRole::Reader), active, label);
    }
    Ok(())
}

/// A request against a newer stage leaves the READY active generation
/// serving the binaries it admits.
///
/// A schema-2 binary upgraded a schema-1 store: its owner staged schema 2,
/// at floor 1 or 2, and its writer found the stage's source expired and
/// requested a fresh one. The schema-2 owner, in either mode, stages it.
/// The schema-1 writer, owner, and readers keep opening the READY schema-1
/// generation beside that request, and beside a schema-2 stage damaged in
/// its readiness or journal, which only schema-2 binaries act on; the
/// schema-1 owner never restages at its own lower schema. Beside a stage
/// with no valid header, which no newer binary can claim, the request is
/// the schema-1 binary's to settle: its writer and owner refuse on the
/// unusable stage while its readers keep serving. A request against a
/// stage at the active schema still retires the active generation, so the
/// same-schema handoff keeps working.
#[test]
fn a_request_against_a_newer_stage_never_retires_the_active_generation() -> TestResult {
    let standing = SourceStanding::CursorExpired;
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let fresh = header(identity, 2, 2)?;
        let request = staged_request(fresh, standing)?;
        let upgrade = support(StoreEngine::Postgres, identity, 2, 2, Vec::new())?;
        let older = support(StoreEngine::Postgres, identity, 1, 1, Vec::new())?;
        for floor in [1, 2] {
            let staged = header(identity, 2, floor)?;
            let owner_view = StoreObservation::new(StoreContents::Header(active))
                .with_staged_generation(unfinished(staged));
            let writer_view = owner_view.with_staged_source_evidence(evidence_for(standing)?);
            let requested = owner_view.with_replacement_request(request);
            for context in engine_contexts(&upgrade, StoreEngine::Postgres) {
                let label = format!("{identity:?} F{floor} {context:?}");
                assert_eq!(
                    on(&context, &writer_view, AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::RequestReplacement(request)),
                    "{label}"
                );
                assert_eq!(
                    on(&context, &requested, AdmissionRole::SchemaOwner),
                    Disposition::Perform(SchemaWork::PrepareRebuild(fresh)),
                    "{label}: the upgrade's owner replaces its stage"
                );
            }
            for context in engine_contexts(&older, StoreEngine::Postgres) {
                let label = format!("{identity:?} F{floor} {context:?}");
                for view in [requested, writer_view.with_replacement_request(request)] {
                    for role in SERVING_ROLES {
                        assert_serving(&on(&context, &view, role), active, &label);
                    }
                }
            }
        }
        for context in engine_contexts(&older, StoreEngine::Postgres) {
            for (stage, cause) in damaged_stages(StoreEngine::Postgres, identity)? {
                if cause == RebuildCause::StagedNotNewer {
                    // A stage at the active schema is the same-schema
                    // handoff below, not damage.
                    continue;
                }
                let label = format!("{identity:?} {cause:?} {context:?}");
                let damaged = StoreObservation::new(StoreContents::Header(active))
                    .with_staged_generation(stage)
                    .with_replacement_request(request);
                assert_serving(
                    &on(&context, &damaged, AdmissionRole::Reader),
                    active,
                    &label,
                );
                let newer_header = matches!(stage.contents(), StoreContents::Header(_));
                for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
                    let disposition = on(&context, &damaged, role);
                    if newer_header {
                        assert_serving(&disposition, active, &label);
                    } else {
                        assert_eq!(
                            disposition,
                            Disposition::Refuse(RefusalReason::StagedGenerationUnusable { cause }),
                            "{label} {role:?}"
                        );
                    }
                }
            }
            let same_schema = StoreObservation::new(StoreContents::Header(active))
                .with_staged_generation(unfinished(active))
                .with_replacement_request(staged_request(active, standing)?);
            assert_eq!(
                on(&context, &same_schema, AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(active)),
                "{identity:?} {context:?}: the same-schema handoff still works"
            );
            assert_serving(
                &on(&context, &same_schema, AdmissionRole::Reader),
                active,
                &format!("{identity:?} {context:?}"),
            );
        }
    }
    Ok(())
}

/// A request is bound to the active readiness it was recorded beside.
///
/// Observing the active generation's readiness again discards a request
/// attached earlier, as it discards evidence, and a request never weakens
/// the active floor or makes an unfinished active generation serve.
/// Beside an unfinished active generation and no stage, a trigger's request
/// is refused instead of being left for the first population's READY mark.
#[test]
fn a_request_is_bound_to_the_observed_active_readiness() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 2, 2)?;
        let trigger =
            ReplacementRequest::for_trigger(active, RebuildTrigger::ReplayContractChanged);
        let staged_source = staged_request(active, SourceStanding::FenceDiverged)?;
        let alone = StoreObservation::new(StoreContents::Header(active));
        let beside = alone.with_staged_generation(unfinished(active));
        for (observation, request) in [(alone, trigger), (beside, staged_source)] {
            let requested = observation.with_replacement_request(request);
            assert_ne!(requested, observation, "{identity:?} {request:?}");
            for rebuild in [RebuildState::Absent, RebuildState::Unfinished] {
                assert_eq!(
                    requested.with_rebuild(rebuild),
                    observation.with_rebuild(rebuild),
                    "{identity:?} {request:?} {rebuild:?}: a readiness edit drops the request"
                );
            }
        }
        let excluded = derived_context(StoreEngine::Postgres, identity, 1, 1)?;
        for observation in [
            alone.with_replacement_request(trigger),
            beside.with_replacement_request(staged_source),
        ] {
            assert_refused_everywhere(
                &excluded.assess(observation),
                ReasonCode::StoreNewerThanBinary,
                Remedy::UseCompatibleBinary,
            );
        }
        let building = StoreObservation::from(unfinished(active)).with_replacement_request(trigger);
        let context = derived_context(StoreEngine::Postgres, identity, 2, 2)?;
        assert_eq!(
            context.assess(building).decision(),
            &AdmissionDecision::Refused(RefusalReason::ReplacementRequestInvalid {
                request_defect: RequestDefect::TriggerBesideUnfinished,
            }),
            "{identity:?}: a request never retires an unfinished active generation, \
             and is refused before its first population"
        );
    }
    Ok(())
}

/// The downgrade guards around a triggered same-schema stage hold.
///
/// A binary the active floor excludes is refused, an older one it admits is
/// blocked on the newer writer's work, and a stage below the active schema
/// is refused.
fn assert_older_binaries_never_replace(
    engine: StoreEngine,
    identity: StoreIdentity,
    triggered: &StoreObservation,
    label: &str,
) -> TestResult {
    let triggered = *triggered;
    let excluded = derived_context(engine, identity, 1, 1)?.assess(triggered);
    assert_refused_everywhere(
        &excluded,
        ReasonCode::StoreNewerThanBinary,
        Remedy::UseCompatibleBinary,
    );
    let below = triggered.with_staged_generation(unfinished(header(identity, 1, 1)?));
    let below_stage = derived_context(engine, identity, 3, 3)?.assess(below);
    assert_eq!(
        below_stage.decision(),
        &AdmissionDecision::Refused(RefusalReason::StagedGenerationUnusable {
            cause: RebuildCause::StagedNotNewer,
        }),
        "{label}"
    );
    let admitted = header(identity, 3, 2)?;
    let older = derived_context(engine, identity, 2, 2)?.assess(
        StoreObservation::new(StoreContents::Header(admitted))
            .with_staged_generation(unfinished(admitted))
            .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged),
    );
    assert!(
        matches!(
            older.decision(),
            AdmissionDecision::Blocked { work: SchemaWork::RebuildDerived(target), unmet, .. }
                if *target == admitted
                    && unmet == &[RefusalReason::RebuildUnfinished { rebuild_schema: schema(3) }]
        ),
        "{label}: {:?}",
        older.decision()
    );
    assert_serving(&older.disposition(AdmissionRole::Reader), admitted, label);
    Ok(())
}

/// Catching up reserves no rebuild space, and the status document says so:
/// its requirements keep the sources and report no space.
#[test]
fn catching_up_reports_no_reserved_space() -> TestResult {
    let identity = StoreIdentity::Wallet;
    let active = header(identity, 1, 1)?;
    let staged = header(identity, 2, 1)?;
    let lagging = StoreObservation::new(StoreContents::Header(active))
        .with_staged_generation(ready(staged))
        .with_staged_source_evidence(evidence_for(SourceStanding::BehindActive)?);
    let context = short_rebuild_context(StoreEngine::RocksDb, identity, 2)?
        .with_available_inputs([RequiredInput::Node, RequiredInput::CanonicalStore]);
    let assessment = context.assess(lagging);
    assert_eq!(
        assessment.disposition(AdmissionRole::Writer),
        Disposition::Perform(SchemaWork::CatchUpDerived(staged)),
        "the measured rebuild space does not block a catch-up"
    );
    let document = json(&assessment)?;
    assert!(
        document.contains(concat!(
            r#""work":"catch_up_derived","target":{"schema":2,"compat_floor":1},"plan":null,"#,
            r#""rebuild_requirements":{"space_bytes":null,"required_inputs":["canonical_store","node"]},"#
        )),
        "{document}"
    );
    let rebuilding = context.assess(
        StoreObservation::new(StoreContents::Header(active))
            .with_staged_generation(unfinished(staged)),
    );
    assert!(
        json(&rebuilding)?.contains(r#""rebuild_requirements":{"space_bytes":100,"#),
        "a rebuild still reports the space it reserves"
    );
    Ok(())
}

/// Source standing counts a READY active position only beside a valid
/// header, so evidence beside an unusable active generation is never
/// classified against a position nothing serves.
#[test]
fn standing_needs_a_valid_active_header() -> TestResult {
    let identity = StoreIdentity::Wallet;
    let staged = header(identity, 2, 2)?;
    let lagging = evidence_for(SourceStanding::BehindActive)?;
    for contents in [
        StoreContents::Empty,
        StoreContents::Unrecognized,
        StoreContents::InvalidHeader {
            defect: HeaderDefect::MissingHeader,
        },
    ] {
        let assessment = derived_context(StoreEngine::RocksDb, identity, 2, 2)?.assess(
            StoreObservation::new(contents)
                .with_staged_generation(ready(staged))
                .with_staged_source_evidence(lagging),
        );
        assert!(
            json(&assessment)?.contains(r#""staged_standing":"current","#),
            "{contents:?}"
        );
    }
    Ok(())
}
