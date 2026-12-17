//! An observed rebuild trigger retires a READY derived generation that
//! still admits the binary.
//!
//! Such a generation may be bound to a replay contract the canonical store
//! no longer has. Its writer, or on PostgreSQL its owner
//! first, replaces it side by side at the unchanged schema while readers
//! keep serving it. Without a trigger nothing changes, and a trigger never
//! weakens the identity, network, floor, journal, or staged checks.

use super::*;

const TRIGGERS: [RebuildTrigger; 4] = [
    RebuildTrigger::ReplayContractChanged,
    RebuildTrigger::SourceCursorExpired,
    RebuildTrigger::SourceHistoryReplaced,
    RebuildTrigger::FenceDiverged,
];

fn ready_active(header: StoreHeader) -> StoreObservation {
    StoreObservation::new(StoreContents::Header(header))
}

/// Every reader keeps serving `active`, whatever the writer does.
fn assert_readers_serve(assessment: &SchemaAssessment, active: StoreHeader, label: &str) {
    let disposition = assessment.disposition(AdmissionRole::Reader);
    assert!(
        matches!(disposition, Disposition::Open(admitted) if admitted.store() == active),
        "{label}: readers keep serving the READY active generation, got {disposition:?}"
    );
    assert_eq!(
        assessment.disposition(AdmissionRole::Inspector),
        Disposition::Report,
        "{label}"
    );
}

/// The owner-side actor of PostgreSQL schema work in `context`.
fn postgres_owner(context: &AdmissionContext, label: &str) -> TestResult<Actor> {
    let probe = context.assess(StoreObservation::new(StoreContents::Empty));
    if let AdmissionDecision::Pending { actor, .. } = probe.decision() {
        Ok(*actor)
    } else {
        Err(format!(
            "{label}: expected owner initialization, got {:?}",
            probe.decision()
        ))
    }
}

/// Without a trigger, a READY active generation that admits the binary
/// opens for every role, even beside a same-schema stage. The decision
/// never invents a trigger from an unchanged schema.
#[test]
fn without_a_trigger_a_ready_admitting_generation_opens_for_every_role() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 2, 2)?;
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            for context in engine_contexts(&binary, engine) {
                for observation in [
                    ready_active(active),
                    ready_active(active).with_staged_generation(unfinished(active)),
                ] {
                    let assessment = context.assess(observation);
                    assert!(
                        matches!(assessment.decision(), AdmissionDecision::Open(admitted) if admitted.store() == active),
                        "{engine:?} {identity:?}"
                    );
                    for role in SERVING_ROLES {
                        assert!(
                            matches!(assessment.disposition(role), Disposition::Open(_)),
                            "{engine:?} {identity:?} {role:?}"
                        );
                    }
                    let document = json(&assessment)?;
                    assert!(
                        document.contains(r#""rebuild_trigger":null,"#)
                            && document.contains(r#""outcome":"open","code":null,"serving":null,"#),
                        "{document}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A trigger replaces a READY active generation at its unchanged schema.
///
/// On `RocksDB` the writer, which is also what `zinder migrate apply` runs
/// as, builds a fresh store beside the active one at the same header. On
/// PostgreSQL the writer that observed the trigger requests a fresh
/// generation, and the owner, which cannot observe the trigger, has no work
/// until that request is recorded. Readers keep serving the active
/// generation throughout.
#[test]
fn a_trigger_replaces_a_ready_generation_side_by_side_at_its_schema() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 2, 2)?;
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            for context in engine_contexts(&binary, engine) {
                for trigger in TRIGGERS {
                    let label = format!("{engine:?} {identity:?} {trigger:?}");
                    let observation = ready_active(active).with_rebuild_trigger(trigger);
                    let assessment = context.assess(observation);
                    assert_readers_serve(&assessment, active, &label);
                    assert_eq!(assessment.code(), Some(ReasonCode::RebuildRequired));
                    match engine {
                        StoreEngine::RocksDb => {
                            let work = SchemaWork::ReplaceDerived(active);
                            for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
                                assert_eq!(
                                    assessment.disposition(role),
                                    Disposition::Perform(work.clone()),
                                    "{label}: {role:?}"
                                );
                            }
                        }
                        StoreEngine::Postgres => {
                            assert_eq!(
                                assessment.disposition(AdmissionRole::Writer),
                                Disposition::Perform(SchemaWork::RequestReplacement {
                                    target: active,
                                    request: ReplacementRequest::for_trigger(trigger),
                                }),
                                "{label}: the writer asks the source-blind owner"
                            );
                            assert_eq!(
                                assessment.disposition(AdmissionRole::SchemaOwner),
                                Disposition::NoOwnerWork,
                                "{label}"
                            );
                        }
                    }
                    let work_name = match engine {
                        StoreEngine::RocksDb => "replace_derived",
                        StoreEngine::Postgres => "request_replacement",
                    };
                    let document = json(&assessment)?;
                    let trigger_name = match trigger {
                        RebuildTrigger::ReplayContractChanged => "replay_contract_changed",
                        RebuildTrigger::SourceCursorExpired => "source_cursor_expired",
                        RebuildTrigger::SourceHistoryReplaced => "source_history_replaced",
                        RebuildTrigger::FenceDiverged => "fence_diverged",
                    };
                    assert!(
                        document.contains(&format!(r#""rebuild_trigger":"{trigger_name}","#))
                            && document.contains(concat!(
                                r#""outcome":"pending","code":"REBUILD_REQUIRED","#,
                                r#""serving":{"schema":2,"compat_floor":2},"#
                            ))
                            && document.contains(&format!(r#""work":"{work_name}","#))
                            && document.contains(r#""target":{"schema":2,"compat_floor":2}"#),
                        "{label}: {document}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// The writer fills an owner-staged same-schema replacement with DML.
///
/// Once the PostgreSQL owner staged the replacement, it has no work left,
/// and the writer resumes it, on `RocksDB` too. Readers keep serving the
/// active generation; the unfinished stage is never admitted.
#[test]
fn a_staged_replacement_at_the_same_schema_is_filled_by_the_writer() -> TestResult {
    for engine in ENGINES {
        let (writer, _) = data_writer(engine);
        for identity in DERIVED {
            let active = header(identity, 2, 2)?;
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            for context in engine_contexts(&binary, engine) {
                let label = format!("{engine:?} {identity:?}");
                let observation = ready_active(active)
                    .with_staged_generation(unfinished(active))
                    .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged);
                let assessment = context.assess(observation);
                assert_eq!(
                    assessment.decision(),
                    &AdmissionDecision::Pending {
                        actor: writer,
                        work: SchemaWork::RebuildDerived(active),
                    },
                    "{label}"
                );
                assert_eq!(
                    assessment.disposition(AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::RebuildDerived(active)),
                    "{label}"
                );
                let owner = assessment.disposition(AdmissionRole::SchemaOwner);
                match engine {
                    StoreEngine::RocksDb => assert_eq!(
                        owner,
                        Disposition::Perform(SchemaWork::RebuildDerived(active)),
                        "{label}"
                    ),
                    StoreEngine::Postgres => {
                        assert_eq!(owner, Disposition::NoOwnerWork, "{label}");
                    }
                }
                assert_readers_serve(&assessment, active, &label);
                // Unobserved inputs make the writer check them first, and
                // readers still serve.
                let unchecked = AdmissionContext::new(binary.clone(), NETWORK).assess(observation);
                assert_eq!(
                    unchecked.disposition(AdmissionRole::Writer),
                    Disposition::CheckInputs(vec![RequiredInput::CanonicalStore]),
                    "{label}"
                );
                assert_readers_serve(&unchecked, active, &label);
            }
        }
    }
    Ok(())
}

/// A finished same-schema stage needs evidence on `RocksDB` and is
/// contradictory on PostgreSQL; readers serve the active generation either
/// way.
#[test]
fn a_ready_same_schema_stage_switches_only_on_evidence() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 2, 2)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        let pair = |(stage, found)| {
            staged_with(ready_active(active), stage, found)
                .with_rebuild_trigger(RebuildTrigger::SourceCursorExpired)
        };
        let cases = [
            ((ready(active), None), SchemaWork::CheckStagedSource(active)),
            (
                (
                    ready(active),
                    Some(evidence(SourceBinding::Matches, 7, 1, Some(9))?),
                ),
                SchemaWork::CatchUpDerived(active),
            ),
            (
                (
                    ready(active),
                    Some(evidence(SourceBinding::Matches, 9, 1, Some(9))?),
                ),
                SchemaWork::PromoteDerived(active),
            ),
            (
                (
                    ready(active),
                    Some(evidence(SourceBinding::Matches, 3, 5, Some(9))?),
                ),
                SchemaWork::ReplaceDerived(active),
            ),
        ];
        for (stage, work) in cases {
            let assessment = context.assess(pair(stage));
            assert_eq!(
                assessment.disposition(AdmissionRole::Writer),
                Disposition::Perform(work.clone()),
                "{identity:?}"
            );
            assert_readers_serve(&assessment, active, &format!("{identity:?} {work:?}"));
        }
        let postgres = derived_context(StoreEngine::Postgres, identity, 2, 2)?;
        let contradictory = postgres.assess(pair((ready(active), None)));
        for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
            assert_eq!(
                refusal(&contradictory.disposition(role)).map(RefusalReason::remedy),
                Some(Remedy::RetireStagedGeneration),
                "{identity:?} {role:?}"
            );
        }
        assert_readers_serve(&contradictory, active, &format!("{identity:?} postgres"));
    }
    Ok(())
}

/// An older binary the floor admits never replaces newer data at its own,
/// lower schema; only a writer or owner built for the active schema acts.
#[test]
fn an_older_binary_never_replaces_newer_data() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 3, 2)?;
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            for context in engine_contexts(&binary, engine) {
                let label = format!("{engine:?} {identity:?}");
                let triggered = ready_active(active)
                    .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged);
                let unmet = vec![RefusalReason::RebuildUnfinished {
                    rebuild_schema: schema(3),
                }];
                // On PostgreSQL the blocked work follows the handoff: the
                // schema-3 writer requests the replacement, then the
                // schema-3 owner stages it.
                let mut cases = vec![(
                    triggered,
                    match engine {
                        StoreEngine::RocksDb => (
                            Actor::StoreWriter,
                            SchemaWork::ReplaceDerived(active),
                            vec![AdmissionRole::Writer, AdmissionRole::SchemaOwner],
                        ),
                        StoreEngine::Postgres => (
                            Actor::DerivedWriter,
                            SchemaWork::RequestReplacement {
                                target: active,
                                request: ReplacementRequest::for_trigger(
                                    RebuildTrigger::ReplayContractChanged,
                                ),
                            },
                            vec![AdmissionRole::Writer],
                        ),
                    },
                )];
                if engine == StoreEngine::Postgres {
                    cases.push((
                        triggered.with_replacement_request(ReplacementRequest::for_trigger(
                            RebuildTrigger::ReplayContractChanged,
                        )),
                        (
                            postgres_owner(&context, &label)?,
                            SchemaWork::PrepareRebuild(active),
                            vec![AdmissionRole::SchemaOwner],
                        ),
                    ));
                }
                for (observation, (actor, work, acting_roles)) in cases {
                    let assessment = context.assess(observation);
                    assert_eq!(
                        assessment.decision(),
                        &AdmissionDecision::Blocked {
                            actor,
                            work,
                            unmet: unmet.clone(),
                        },
                        "{label}: the target stays the active schema, never the binary's"
                    );
                    for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
                        let disposition = assessment.disposition(role);
                        if acting_roles.contains(&role) {
                            assert_eq!(
                                refusal(&disposition).map(RefusalReason::remedy),
                                Some(Remedy::RunRebuildSchema),
                                "{label}: {role:?}"
                            );
                        } else {
                            assert!(
                                matches!(
                                    disposition,
                                    Disposition::Wait(ReasonCode::RebuildRequired)
                                        | Disposition::NoOwnerWork
                                ),
                                "{label}: {role:?} {disposition:?}"
                            );
                        }
                    }
                    assert_readers_serve(&assessment, active, &label);
                }
            }
        }
    }
    Ok(())
}

/// A trigger never admits anything a missing trigger would refuse.
///
/// Foreign generations, an active journal, and an active floor above the
/// binary refuse every role; a damaged or older stage refuses only the roles
/// that depend on it while readers serve the READY active generation.
#[test]
fn a_trigger_never_weakens_foreign_floor_journal_or_stage_checks() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 2, 2)?;
            let context = derived_context(engine, identity, 2, 2)?;
            let trigger = RebuildTrigger::ReplayContractChanged;
            let foreign_stage =
                StoreHeader::new(identity, Network::ZcashTestnet, schema(2), schema(2))
                    .ok_or("foreign header")?;
            let everywhere = [
                (
                    ready_active(active)
                        .with_staged_generation(unfinished(foreign_stage))
                        .with_rebuild_trigger(trigger),
                    ReasonCode::ChainEpochNetworkMismatch,
                    Remedy::CheckStorePath,
                ),
                (
                    ready_active(active)
                        .with_journal(JournalState::Unreadable)
                        .with_rebuild_trigger(trigger),
                    ReasonCode::RebuildRequired,
                    Remedy::RebuildOnFreshPath,
                ),
                (
                    ready_active(header(identity, 3, 3)?).with_rebuild_trigger(trigger),
                    ReasonCode::StoreNewerThanBinary,
                    Remedy::UseCompatibleBinary,
                ),
            ];
            for (observation, code, remedy) in everywhere {
                assert_refused_everywhere(&context.assess(observation), code, remedy);
            }
            let older_stage = header(identity, 1, 1)?;
            let damaged = [
                unfinished(older_stage),
                unfinished(active).with_journal(JournalState::Unreadable),
                unfinished(active).with_rebuild(RebuildState::Unreadable),
                GenerationObservation::new(StoreContents::InvalidHeader {
                    defect: HeaderDefect::MissingHeader,
                }),
            ];
            for stage in damaged {
                let label = format!("{engine:?} {identity:?} {stage:?}");
                let assessment = context.assess(
                    ready_active(active)
                        .with_staged_generation(stage)
                        .with_rebuild_trigger(trigger),
                );
                assert!(
                    matches!(
                        assessment.decision(),
                        AdmissionDecision::Refused(RefusalReason::StagedGenerationUnusable { .. })
                    ),
                    "{label}"
                );
                for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
                    assert_eq!(
                        refusal(&assessment.disposition(role)).map(RefusalReason::remedy),
                        Some(Remedy::RetireStagedGeneration),
                        "{label}: {role:?}"
                    );
                }
                assert_readers_serve(&assessment, active, &label);
            }
        }
    }
    Ok(())
}

/// A trigger beside data that serves no reader changes nothing, and a
/// trigger where no derived data can exist is refused.
#[test]
fn a_trigger_only_retires_ready_derived_data() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let context = derived_context(engine, identity, 2, 2)?;
            let first_population = StoreObservation::from(unfinished(header(identity, 2, 2)?));
            let obsolete = ready_active(header(identity, 1, 1)?);
            for observation in [first_population, obsolete] {
                let plain = context.assess(observation);
                let triggered = context
                    .assess(observation.with_rebuild_trigger(RebuildTrigger::SourceCursorExpired));
                assert_eq!(
                    plain.decision(),
                    triggered.decision(),
                    "{engine:?} {identity:?}"
                );
                for role in SERVING_ROLES {
                    assert_eq!(
                        plain.disposition(role),
                        triggered.disposition(role),
                        "{engine:?} {identity:?} {role:?}"
                    );
                }
            }
        }
        let canonical_context =
            with_every_input(AdmissionContext::new(canonical_v3(engine)?, NETWORK));
        for contents in [canonical(3, 3)?, StoreContents::Empty] {
            let assessment = canonical_context.assess(
                StoreObservation::new(contents)
                    .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged),
            );
            assert_eq!(
                assessment.decision(),
                &AdmissionDecision::Refused(RefusalReason::RebuildRequired {
                    cause: RebuildCause::UnexpectedRebuild,
                }),
                "{engine:?} {contents:?}"
            );
            assert_refused_everywhere(
                &assessment,
                ReasonCode::RebuildRequired,
                Remedy::RebuildOnFreshPath,
            );
        }
    }
    Ok(())
}

/// The replacement's rebuild requirements block only its actor; readers
/// keep serving the active generation through the shortfall.
#[test]
fn a_replacement_shortfall_blocks_only_its_actor() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 2, 1)?;
        let observation =
            ready_active(active).with_rebuild_trigger(RebuildTrigger::ReplayContractChanged);
        let assessment =
            short_rebuild_context(StoreEngine::RocksDb, identity, 2)?.assess(observation);
        assert_eq!(
            assessment.decision(),
            &AdmissionDecision::Blocked {
                actor: Actor::StoreWriter,
                work: SchemaWork::ReplaceDerived(active),
                unmet: rebuild_shortfalls(),
            },
            "{identity:?}"
        );
        assert_eq!(
            refusal(&assessment.disposition(AdmissionRole::Writer)).map(RefusalReason::code),
            Some(ReasonCode::UpgradeInputMissing)
        );
        assert_readers_serve(&assessment, active, &format!("{identity:?}"));
        let document = json(&assessment)?;
        assert!(
            document.contains(r#""outcome":"blocked","code":"REBUILD_REQUIRED","serving":{"schema":2,"compat_floor":1},"#),
            "{document}"
        );
    }
    Ok(())
}
