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

const FRESH_STANDINGS: [SourceStanding; 4] = [
    SourceStanding::CursorExpired,
    SourceStanding::CursorExhausted,
    SourceStanding::FenceDiverged,
    SourceStanding::ReplayContractDiffers,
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
        SourceStanding::Current => evidence(SourceBinding::Matches, 9, 1, Some(9)),
        SourceStanding::BehindActive => evidence(SourceBinding::Matches, 8, 1, Some(9)),
        SourceStanding::Unknown => evidence(SourceBinding::Matches, 9, 1, None),
    }
}

fn staged_request(standing: SourceStanding) -> TestResult<ReplacementRequest> {
    ReplacementRequest::for_staged_source(standing)
        .ok_or_else(|| format!("{standing:?} requires a fresh generation"))
}

/// The role's disposition on its own observation.
fn on(
    context: &AdmissionContext,
    observation: StoreObservation,
    role: AdmissionRole,
) -> Disposition {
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
                on(&context, writer_view, AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::RequestReplacement(active)),
                "{label}"
            );
            assert_eq!(
                on(&context, writer_view, AdmissionRole::SchemaOwner),
                Disposition::NoOwnerWork,
                "{label}: the writer's request is not owner work"
            );
            assert_serving(
                &on(&context, writer_view, AdmissionRole::Reader),
                active,
                &label,
            );
            assert_serving(
                &on(&context, owner_view, AdmissionRole::SchemaOwner),
                active,
                &label,
            );
            // 2. The recorded request is what the owner acts on.
            let request = ReplacementRequest::for_trigger(trigger);
            let requested_owner = owner_view.with_replacement_request(request);
            let requested_writer = writer_view.with_replacement_request(request);
            assert_eq!(
                on(&context, requested_owner, AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(active)),
                "{label}"
            );
            assert_eq!(
                on(&context, requested_writer, AdmissionRole::Writer),
                Disposition::Wait(ReasonCode::RebuildRequired),
                "{label}: the writer never requests twice"
            );
            for observation in [requested_owner, requested_writer] {
                assert_serving(
                    &on(&context, observation, AdmissionRole::Reader),
                    active,
                    &label,
                );
            }
            let document = json(&context.assess(requested_owner))?;
            assert!(
                document.contains(concat!(
                    r#""rebuild_trigger":null,"staged":null,"staged_source":null,"#,
                    r#""staged_standing":null,"#,
                    r#""replacement_request":{"rebuild_trigger":"source_cursor_expired"},"#,
                    r#""outcome":"pending","code":"REBUILD_REQUIRED","#,
                    r#""serving":{"schema":2,"compat_floor":2},"#
                )) && document.contains(r#""work":"prepare_rebuild","#),
                "{label}: {document}"
            );
            // 3. Staging replaces the pair, which clears the request.
            assert_fresh_stage_resumes(&context, writer_view, requested_owner, active, &label)?;
        }
    }
    Ok(())
}

/// After the owner staged, the request is gone, the writer fills the fresh
/// stage without asking again, and a source failure of that stage starts a
/// new exchange bound to the new pair.
fn assert_fresh_stage_resumes(
    context: &AdmissionContext,
    writer_view: StoreObservation,
    requested_owner: StoreObservation,
    active: StoreHeader,
    label: &str,
) -> TestResult {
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
        let resumed = staged_with(writer_view, unfinished(active), found);
        assert_eq!(
            on(context, resumed, AdmissionRole::Writer),
            Disposition::Perform(SchemaWork::RebuildDerived(active)),
            "{label} {standing:?}: the fresh stage resumes"
        );
    }
    assert_serving(
        &on(context, staged_owner, AdmissionRole::SchemaOwner),
        active,
        label,
    );
    for standing in FRESH_STANDINGS {
        let failed = staged_writer.with_staged_source_evidence(evidence_for(standing)?);
        assert_eq!(
            on(context, failed, AdmissionRole::Writer),
            Disposition::Perform(SchemaWork::RequestReplacement(active)),
            "{label} {standing:?}"
        );
        let request = staged_request(standing)?;
        assert_eq!(
            on(
                context,
                staged_owner.with_replacement_request(request),
                AdmissionRole::SchemaOwner
            ),
            Disposition::Perform(SchemaWork::PrepareRebuild(active)),
            "{label} {standing:?}"
        );
        assert_eq!(
            on(
                context,
                failed.with_replacement_request(request),
                AdmissionRole::Writer
            ),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{label} {standing:?}"
        );
        let restaged = failed
            .with_replacement_request(request)
            .with_staged_generation(unfinished(active));
        assert_eq!(
            on(context, restaged, AdmissionRole::Writer),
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
                    on(&context, writer_view, AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::RequestReplacement(staged)),
                    "{label}"
                );
                assert_eq!(
                    on(&context, owner_view, AdmissionRole::SchemaOwner),
                    Disposition::NoOwnerWork,
                    "{label}: the owner sees only the unfinished stage"
                );
                let request = staged_request(standing)?;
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
                        writer_view.with_replacement_request(request),
                        AdmissionRole::Writer
                    ),
                    Disposition::Wait(ReasonCode::RebuildRequired),
                    "{label}"
                );
                for observation in [writer_view, requested] {
                    assert_eq!(
                        on(&context, observation, AdmissionRole::Reader),
                        Disposition::Wait(ReasonCode::RebuildRequired),
                        "{label}"
                    );
                }
                let document = json(&assessment)?;
                assert!(
                    document.contains(r#""staged_source":null,"staged_standing":"unknown","replacement_request":{"staged_source":"#),
                    "{label}: a request is reported beside, never as, evidence: {document}"
                );
                let restaged = requested.with_staged_generation(unfinished(staged));
                assert_eq!(
                    on(&context, restaged, AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::RebuildDerived(staged)),
                    "{label}: the fresh stage resumes"
                );
                assert_eq!(
                    on(&context, restaged, AdmissionRole::SchemaOwner),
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
/// data can exist.
#[test]
fn a_request_only_ever_stages_a_fresh_generation() -> TestResult {
    for standing in [
        SourceStanding::Unknown,
        SourceStanding::Current,
        SourceStanding::BehindActive,
    ] {
        assert_eq!(
            ReplacementRequest::for_staged_source(standing),
            None,
            "{standing:?}"
        );
    }
    let request = staged_request(SourceStanding::FenceDiverged)?;
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let alone = StoreObservation::new(StoreContents::Header(active));
        assert_eq!(
            alone.with_replacement_request(request),
            alone,
            "{identity:?}: a staged-source request needs a stage"
        );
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
                    ReplacementRequest::for_trigger(RebuildTrigger::ReplayContractChanged),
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

/// A newer binary replaces a triggered same-schema stage at its own header.
///
/// The stage was replacing a READY active generation a trigger retired. On
/// both engines a newer binary replaces both at its own header. Without a
/// trigger or request the same-schema stage is still refused, and an older
/// or excluded binary never acts.
#[test]
fn a_newer_binary_replaces_a_triggered_same_schema_stage() -> TestResult {
    let trigger = RebuildTrigger::ReplayContractChanged;
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 2, 2)?;
            let fresh = header(identity, 3, 3)?;
            let context = derived_context(engine, identity, 3, 3)?;
            let mut stages = vec![unfinished(active)];
            if engine == StoreEngine::RocksDb {
                stages.push(ready(active));
            }
            for stage in stages {
                let label = format!("{engine:?} {identity:?} {stage:?}");
                let untriggered = StoreObservation::new(StoreContents::Header(active))
                    .with_staged_generation(stage);
                let triggered = untriggered.with_rebuild_trigger(trigger);
                let expected = match engine {
                    StoreEngine::RocksDb => SchemaWork::RebuildDerived(fresh),
                    StoreEngine::Postgres => SchemaWork::RequestReplacement(fresh),
                };
                assert_eq!(
                    on(&context, triggered, AdmissionRole::Writer),
                    Disposition::Perform(expected),
                    "{label}"
                );
                assert_eq!(
                    on(&context, triggered, AdmissionRole::Reader),
                    Disposition::Wait(ReasonCode::RebuildRequired),
                    "{label}"
                );
                assert_eq!(
                    context.assess(untriggered).decision(),
                    &AdmissionDecision::Refused(RefusalReason::StagedGenerationUnusable {
                        cause: RebuildCause::StagedNotNewer,
                    }),
                    "{label}: the stage needs a trigger or a request"
                );
                if engine == StoreEngine::Postgres {
                    let request = ReplacementRequest::for_trigger(trigger);
                    assert_eq!(
                        on(
                            &context,
                            untriggered.with_replacement_request(request),
                            AdmissionRole::SchemaOwner
                        ),
                        Disposition::Perform(SchemaWork::PrepareRebuild(fresh)),
                        "{label}"
                    );
                    assert_eq!(
                        on(
                            &context,
                            triggered.with_replacement_request(request),
                            AdmissionRole::Writer
                        ),
                        Disposition::Wait(ReasonCode::RebuildRequired),
                        "{label}"
                    );
                }
                assert_older_binaries_never_replace(engine, identity, triggered, &label)?;
            }
        }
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
    triggered: StoreObservation,
    label: &str,
) -> TestResult {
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
        StoreContents::PreBaseline,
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
