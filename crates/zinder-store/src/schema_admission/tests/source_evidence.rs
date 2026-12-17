//! A staged generation replaces the active one only on validated source
//! evidence.
//!
//! A READY record and a header alone never switch readers;
//! unknown evidence is validated first, a stage behind the active
//! generation catches up, and a stage that can never become current is
//! replaced by a fresh one while the active generation stays in place.

use super::*;

/// Every standing, with evidence that produces it beside a READY active
/// generation that applied through event 9.
fn standings() -> TestResult<Vec<(Option<SourceEvidence>, SourceStanding)>> {
    Ok(vec![
        (None, SourceStanding::Unknown),
        (
            Some(evidence(SourceBinding::Matches, 9, 1, None)?),
            SourceStanding::Unknown,
        ),
        (
            Some(finished_evidence(SourceBinding::Matches, 9, 10)?),
            SourceStanding::Current,
        ),
        (
            Some(finished_evidence(SourceBinding::Matches, 12, 1)?),
            SourceStanding::Current,
        ),
        (
            Some(evidence(SourceBinding::Matches, 8, 9, Some(9))?),
            SourceStanding::BehindActive,
        ),
        (
            Some(off_branch_evidence(8, Some(9))?),
            SourceStanding::BehindSource,
        ),
        (
            Some(evidence(SourceBinding::Matches, 8, 10, Some(9))?),
            SourceStanding::CursorExpired,
        ),
        (
            Some(evidence(SourceBinding::Matches, u64::MAX, 1, Some(9))?),
            SourceStanding::CursorExhausted,
        ),
        (
            Some(evidence(SourceBinding::FenceDiverged, 9, 1, Some(9))?),
            SourceStanding::FenceDiverged,
        ),
        // A recoverable reorg catches up even level with or past the active
        // generation.
        (
            Some(evidence(SourceBinding::FenceReorganized, 9, 1, Some(9))?),
            SourceStanding::FenceReorganized,
        ),
        (
            Some(evidence(SourceBinding::FenceReorganized, 12, 1, Some(9))?),
            SourceStanding::FenceReorganized,
        ),
        (
            Some(evidence(
                SourceBinding::ReplayContractDiffers,
                9,
                1,
                Some(9),
            )?),
            SourceStanding::ReplayContractDiffers,
        ),
        (
            Some(evidence_with_history(CursorHistory::LineageDiffers)?),
            SourceStanding::LineageDiffers,
        ),
        (
            Some(evidence_with_history(CursorHistory::EventDiffers)?),
            SourceStanding::CursorEventDiffers,
        ),
        (
            Some(evidence_with_history(CursorHistory::Unrecorded)?),
            SourceStanding::CursorUnrecorded,
        ),
        // A stopped replay is replaced even at a fully matching position.
        (
            Some(evidence(SourceBinding::ReplayStopped, 9, 1, Some(9))?),
            SourceStanding::ReplayStopped,
        ),
    ])
}

/// The binding decides first, then the retained next event, then the
/// position against the READY active generation.
#[test]
fn evidence_classifies_binding_then_retention_then_lag() -> TestResult {
    for (evidence, expected) in standings()? {
        let standing = evidence.map_or(SourceStanding::Unknown, |found| {
            found.standing(StoreIdentity::Wallet, true)
        });
        assert_eq!(standing, expected, "{evidence:?}");
    }
    // The next event retained exactly at the floor is still retained.
    let at_floor = evidence(SourceBinding::Matches, 4, 5, Some(4))?;
    assert_eq!(
        at_floor.standing(StoreIdentity::Wallet, true),
        SourceStanding::Current
    );
    // Beside an active generation that is not READY there is no served
    // position to fall behind, but a gap and a divergence still rule.
    let unserved = evidence(SourceBinding::Matches, 1, 1, None)?;
    assert_eq!(
        unserved.standing(StoreIdentity::Wallet, false),
        SourceStanding::Current
    );
    let gapped = evidence(SourceBinding::Matches, 1, 3, None)?;
    assert_eq!(
        gapped.standing(StoreIdentity::Wallet, false),
        SourceStanding::CursorExpired
    );
    let diverged = evidence(SourceBinding::FenceDiverged, 1, 1, None)?;
    assert_eq!(
        diverged.standing(StoreIdentity::Wallet, false),
        SourceStanding::FenceDiverged
    );
    Ok(())
}

/// A READY `RocksDB` stage at the binary's schema switches only on current
/// evidence.
///
/// Unknown evidence validates first, a stage behind the active generation
/// catches up, and a stage that can never become current is replaced by a
/// fresh store at the same header. Readers of the binary wait throughout,
/// and the status document shows the standing.
#[test]
fn a_finished_stage_switches_only_on_current_evidence() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let staged = header(identity, 2, 2)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        for (found, standing) in standings()? {
            let beside = StoreObservation::new(StoreContents::Header(active));
            let observation = staged_with(&beside, ready(staged), found);
            let assessment = context.assess(observation);
            let work = match standing {
                SourceStanding::Unknown | SourceStanding::ConsumerHistoryUnproven => {
                    SchemaWork::CheckStagedSource(staged)
                }
                SourceStanding::Current => SchemaWork::PromoteDerived(staged),
                SourceStanding::BehindActive
                | SourceStanding::BehindSource
                | SourceStanding::FenceReorganized
                | SourceStanding::TransitionUnfinished
                | SourceStanding::ConsumerHistoryBehind => SchemaWork::CatchUpDerived(staged),
                SourceStanding::CursorExpired
                | SourceStanding::CursorExhausted
                | SourceStanding::FenceDiverged
                | SourceStanding::ReplayContractDiffers
                | SourceStanding::LineageDiffers
                | SourceStanding::CursorEventDiffers
                | SourceStanding::CursorUnrecorded
                | SourceStanding::ReplayStopped => SchemaWork::ReplaceDerived(staged),
            };
            let label = format!("{identity:?} {standing:?}");
            assert_eq!(
                assessment.decision(),
                &AdmissionDecision::Pending {
                    actor: Actor::StoreWriter,
                    work: work.clone(),
                },
                "{label}"
            );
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
            let standing_name =
                serde_json::to_string(&standing).map_err(|error| error.to_string())?;
            let document = json(&assessment)?;
            assert!(
                document.contains(&format!(r#""staged_standing":{standing_name},"#)),
                "{label}: {document}"
            );
        }
    }
    Ok(())
}

/// Without observed inputs, every finished-stage step checks the canonical
/// store before it acts; no evidence is ever trusted without reading it.
#[test]
fn a_finished_stage_never_switches_without_reading_its_source() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let staged = header(identity, 2, 2)?;
        let binary = support(StoreEngine::RocksDb, identity, 2, 2, Vec::new())?;
        let current = finished_evidence(SourceBinding::Matches, 9, 1)?;
        for found in [None, Some(current)] {
            let beside = StoreObservation::new(StoreContents::Header(active));
            let observation = staged_with(&beside, ready(staged), found);
            let unobserved = AdmissionContext::new(binary.clone(), NETWORK).assess(observation);
            assert_eq!(
                unobserved.disposition(AdmissionRole::Writer),
                Disposition::CheckInputs(vec![RequiredInput::CanonicalStore]),
                "{identity:?}"
            );
            let without = AdmissionContext::new(binary.clone(), NETWORK)
                .with_available_inputs([])
                .assess(observation);
            assert_eq!(
                refusal(&without.disposition(AdmissionRole::Writer)).map(RefusalReason::remedy),
                Some(Remedy::ProvideInputs),
                "{identity:?}"
            );
        }
    }
    Ok(())
}

/// An unfinished stage at the binary's schema resumes unless its evidence
/// rules it out, on both engines.
///
/// Its writer validates the source as it builds and again at the switch, so
/// unknown, current, and lagging evidence all resume it. Evidence that it
/// can never become current replaces it with a fresh generation: the
/// `RocksDB` writer builds one beside the active store, and on PostgreSQL
/// the writer requests one that the owner then stages, which fences off the
/// stale stage's writer.
#[test]
fn an_unfinished_stage_resumes_unless_evidence_rules_it_out() -> TestResult {
    for engine in ENGINES {
        let (writer, _) = data_writer(engine);
        for identity in DERIVED {
            let active = header(identity, 1, 1)?;
            let staged = header(identity, 2, 2)?;
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            for context in engine_contexts(&binary, engine) {
                for (found, standing) in standings()? {
                    let beside = StoreObservation::new(StoreContents::Header(active));
                    let observation = staged_with(&beside, unfinished(staged), found);
                    let assessment = context.assess(observation);
                    let label = format!("{engine:?} {identity:?} {standing:?}");
                    let AdmissionDecision::Pending { actor, work } = assessment.decision() else {
                        return Err(format!("{label}: {:?}", assessment.decision()));
                    };
                    if standing.requires_fresh_generation() {
                        let expected = match engine {
                            StoreEngine::RocksDb => SchemaWork::ReplaceDerived(staged),
                            StoreEngine::Postgres => SchemaWork::RequestReplacement(
                                ReplacementRequest::for_staged_source(staged, standing)
                                    .ok_or("a fresh standing yields a request")?,
                            ),
                        };
                        assert_eq!(work, &expected, "{label}");
                    } else {
                        assert_eq!(work, &SchemaWork::RebuildDerived(staged), "{label}");
                    }
                    assert_eq!(*actor, writer, "{label}");
                    assert_eq!(
                        assessment.disposition(AdmissionRole::Reader),
                        Disposition::Wait(ReasonCode::RebuildRequired),
                        "{label}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// Evidence never lets a binary act on a stage it was not built for.
#[test]
fn evidence_never_lets_another_schema_switch_or_replace() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let newer = header(identity, 3, 2)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        for (found, standing) in standings()? {
            let beside = StoreObservation::new(StoreContents::Header(active));
            let assessment = context.assess(staged_with(&beside, ready(newer), found));
            // The blocked work is what the stage's own writer would do with
            // this evidence, never a promotion the evidence does not allow.
            let work = match standing {
                SourceStanding::Unknown | SourceStanding::ConsumerHistoryUnproven => {
                    SchemaWork::CheckStagedSource(newer)
                }
                SourceStanding::Current => SchemaWork::PromoteDerived(newer),
                SourceStanding::BehindActive
                | SourceStanding::BehindSource
                | SourceStanding::FenceReorganized
                | SourceStanding::TransitionUnfinished
                | SourceStanding::ConsumerHistoryBehind => SchemaWork::CatchUpDerived(newer),
                SourceStanding::CursorExpired
                | SourceStanding::CursorExhausted
                | SourceStanding::FenceDiverged
                | SourceStanding::ReplayContractDiffers
                | SourceStanding::LineageDiffers
                | SourceStanding::CursorEventDiffers
                | SourceStanding::CursorUnrecorded
                | SourceStanding::ReplayStopped => SchemaWork::ReplaceDerived(newer),
            };
            assert_eq!(
                assessment.decision(),
                &AdmissionDecision::Blocked {
                    actor: Actor::StoreWriter,
                    work,
                    unmet: vec![RefusalReason::RebuildUnfinished {
                        rebuild_schema: schema(3),
                    }],
                },
                "{identity:?} {found:?}"
            );
        }
    }
    Ok(())
}

/// The status document shows the evidence exactly as observed.
#[test]
fn staged_evidence_is_reported_as_observed() -> TestResult {
    let active = header(StoreIdentity::Wallet, 1, 1)?;
    let staged = header(StoreIdentity::Wallet, 2, 2)?;
    let assessment = derived_context(StoreEngine::RocksDb, StoreIdentity::Wallet, 2, 2)?.assess(
        StoreObservation::new(StoreContents::Header(active))
            .with_staged_generation(ready(staged))
            .with_staged_source_evidence(evidence(SourceBinding::Matches, 8, 9, Some(9))?),
    );
    let document = json(&assessment)?;
    assert!(
        document.contains(concat!(
            r#""rebuild":{"state":"absent"}},"staged_source":{"history":"verified","#,
            r#""binding":"matches","applied_event":8,"oldest_retained_event":9,"source_tip_event":null,"#,
            r#""active_cursor":{"history":"verified","applied_event":9,"fence_order":null}},"#,
            r#""staged_standing":"behind_active","replacement_request":null,"proposed_replacement_request":null,"outcome":"pending","code":"REBUILD_REQUIRED","#,
            r#""serving":null,"actor":"store_writer","command":null,"work":"catch_up_derived","#,
            r#""target":{"schema":2,"compat_floor":2},"plan":null,"#,
            r#""rebuild_requirements":{"space_bytes":null,"required_inputs":["canonical_store"]},"#
        )),
        "{document}"
    );
    Ok(())
}

/// Evidence without a staged generation describes nothing: the decision
/// and the report ignore it, and a READY active generation still opens.
#[test]
fn evidence_without_a_stage_changes_nothing() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let context = derived_context(engine, identity, 2, 2)?;
            for contents in [
                StoreContents::Header(header(identity, 2, 2)?),
                StoreContents::Header(header(identity, 1, 1)?),
            ] {
                let plain = StoreObservation::new(contents);
                let stray = plain.with_staged_source_evidence(evidence(
                    SourceBinding::Matches,
                    9,
                    1,
                    Some(9),
                )?);
                assert_eq!(
                    context.assess(plain).decision(),
                    context.assess(stray).decision(),
                    "{engine:?} {identity:?}"
                );
                assert_eq!(json(&context.assess(plain))?, json(&context.assess(stray))?);
            }
        }
    }
    Ok(())
}

/// Adding or replacing a stage discards evidence validated for an earlier
/// one, even when the new stage has an identical header.
///
/// Evidence attached before any stage, or for a stage that was then
/// replaced, never promotes the stage observed now; the writer validates
/// it first. Evidence attached again for the new stage applies.
#[test]
fn a_new_stage_never_inherits_earlier_evidence() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let staged = header(identity, 2, 2)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        let current = finished_evidence(SourceBinding::Matches, 9, 1)?;
        let beside = StoreObservation::new(StoreContents::Header(active));
        let unvalidated = beside.with_staged_generation(ready(staged));
        let validated = unvalidated.with_staged_source_evidence(current);
        let promote = Disposition::Perform(SchemaWork::PromoteDerived(staged));
        let check = Disposition::Perform(SchemaWork::CheckStagedSource(staged));
        assert_eq!(
            context.assess(validated).disposition(AdmissionRole::Writer),
            promote,
            "{identity:?}"
        );
        let cases = [
            (
                "replaced by an identical header",
                validated.with_staged_generation(ready(staged)),
            ),
            (
                "replaced by an unfinished stage that then finished",
                validated
                    .with_staged_generation(unfinished(staged))
                    .with_staged_generation(ready(staged)),
            ),
            (
                "attached before any stage",
                beside
                    .with_staged_source_evidence(current)
                    .with_staged_generation(ready(staged)),
            ),
        ];
        for (label, observation) in cases {
            let assessment = context.assess(observation);
            assert_eq!(
                assessment.disposition(AdmissionRole::Writer),
                check,
                "{identity:?} {label}"
            );
            assert_eq!(
                json(&assessment)?,
                json(&context.assess(unvalidated))?,
                "{identity:?} {label}"
            );
            assert_eq!(
                context
                    .assess(observation.with_staged_source_evidence(current))
                    .disposition(AdmissionRole::Writer),
                promote,
                "{identity:?} {label}: evidence for the observed stage applies"
            );
        }
    }
    Ok(())
}

/// Changing the active generation's readiness discards the stage's
/// evidence, whose lag was validated against the active generation as it
/// was observed.
///
/// Evidence validated while the active generation was READY and ahead
/// never promotes once the active generation is reported unfinished, and
/// evidence validated beside an unfinished active generation never
/// promotes once it is reported READY. Evidence attached after the edit
/// applies.
#[test]
fn an_active_readiness_edit_discards_lag_evidence() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let staged = header(identity, 2, 2)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        let behind = reported_by(identity, evidence(SourceBinding::Matches, 8, 1, Some(9))?);
        // Past an active generation whose last transition finished, so a
        // materialized-view stage is placed as a wallet stage is.
        let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
        let unserved = reported_by(
            identity,
            SourceEvidence::new(CursorHistory::Verified, SourceBinding::Matches, 8, floor)
                .with_active_cursor(
                    ActiveCursor::new(CursorHistory::Verified, 7)
                        .with_transition_progress(TransitionProgress::Finished),
                ),
        );
        let cases = [
            (RebuildState::Absent, behind, RebuildState::Unfinished),
            (RebuildState::Unfinished, unserved, RebuildState::Absent),
        ];
        for (validated_beside, found, edited) in cases {
            let label = format!("{identity:?} {validated_beside:?} -> {edited:?}");
            let stale = StoreObservation::new(StoreContents::Header(active))
                .with_rebuild(validated_beside)
                .with_staged_generation(ready(staged))
                .with_staged_source_evidence(found)
                .with_rebuild(edited);
            let unvalidated = StoreObservation::new(StoreContents::Header(active))
                .with_rebuild(edited)
                .with_staged_generation(ready(staged));
            let assessment = context.assess(stale);
            assert_eq!(
                assessment.disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::CheckStagedSource(staged)),
                "{label}"
            );
            assert_eq!(
                json(&assessment)?,
                json(&context.assess(unvalidated))?,
                "{label}"
            );
            let revalidated = context.assess(stale.with_staged_source_evidence(found));
            assert_ne!(
                revalidated.disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::CheckStagedSource(staged)),
                "{label}: evidence attached after the edit applies"
            );
        }
    }
    Ok(())
}

/// A stage whose fence an ordinary reorg left behind is caught up, never
/// replaced and never promoted before its writer follows the reorg.
///
/// The source still retains the transitions from the stage's fence to the
/// current branch and the stage keeps the undo data to unwind to the fork
/// point. Its writer unwinds and catches up even when the stage is level
/// with or past the READY active generation, or beside an active
/// generation that serves nothing. An invalid history, another replay
/// contract, or an expired or exhausted cursor still replaces it, and so
/// does a fence no retained transition leads back from.
#[test]
fn a_recoverable_stage_reorg_catches_up_before_anything_switches() -> TestResult {
    let reorganized = |applied, oldest, active| {
        evidence(SourceBinding::FenceReorganized, applied, oldest, active)
    };
    // Level with or past the active generation, and with no READY active
    // generation at all, the reorg still rules.
    for found in [reorganized(9, 1, Some(9))?, reorganized(12, 1, Some(9))?] {
        assert_eq!(
            found.standing(StoreIdentity::Wallet, true),
            SourceStanding::FenceReorganized
        );
    }
    assert_eq!(
        reorganized(12, 1, None)?.standing(StoreIdentity::Wallet, false),
        SourceStanding::FenceReorganized
    );
    let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
    let replaced = [
        (reorganized(8, 10, Some(9))?, SourceStanding::CursorExpired),
        (
            reorganized(u64::MAX, 1, Some(9))?,
            SourceStanding::CursorExhausted,
        ),
        (
            SourceEvidence::new(
                CursorHistory::LineageDiffers,
                SourceBinding::FenceReorganized,
                9,
                floor,
            ),
            SourceStanding::LineageDiffers,
        ),
        (
            SourceEvidence::new(
                CursorHistory::Unrecorded,
                SourceBinding::FenceReorganized,
                9,
                floor,
            ),
            SourceStanding::CursorUnrecorded,
        ),
        (
            evidence(SourceBinding::FenceDiverged, 12, 1, Some(9))?,
            SourceStanding::FenceDiverged,
        ),
    ];
    for (found, standing) in replaced {
        assert_eq!(
            found.standing(StoreIdentity::Wallet, true),
            standing,
            "{found:?}"
        );
        assert!(standing.requires_fresh_generation(), "{standing:?}");
    }
    // An abandoned active fence keeps placing a stage against the source's
    // tip, but a stage that must itself follow a reorg catches up first.
    let off_branch = ActiveCursor::new(CursorHistory::EventDiffers, 9)
        .with_fence_order(FenceOrder::ActiveOffBranch);
    for (binding, standing) in [
        (SourceBinding::Matches, SourceStanding::Current),
        (
            SourceBinding::FenceReorganized,
            SourceStanding::FenceReorganized,
        ),
    ] {
        let at_tip = SourceEvidence::new(CursorHistory::Verified, binding, 20, floor)
            .with_active_cursor(off_branch)
            .with_source_tip_event(20);
        assert_eq!(
            at_tip.standing(StoreIdentity::Wallet, true),
            standing,
            "{binding:?}"
        );
    }
    for identity in DERIVED {
        assert_reorganized_stage_catches_up(identity)?;
    }
    Ok(())
}

fn assert_reorganized_stage_catches_up(identity: StoreIdentity) -> TestResult {
    let active = header(identity, 1, 1)?;
    let staged = header(identity, 2, 2)?;
    let ahead = evidence(SourceBinding::FenceReorganized, 12, 1, Some(9))?;
    let unserved = evidence(SourceBinding::FenceReorganized, 12, 1, None)?;
    let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
    let beside = StoreObservation::new(StoreContents::Header(active));
    let cases = [
        ("ahead of a READY active generation", beside, ahead),
        (
            "beside an unfinished active generation",
            beside.with_rebuild(RebuildState::Unfinished),
            unserved,
        ),
    ];
    for (label, active_view, found) in cases {
        let assessment = context.assess(staged_with(&active_view, ready(staged), Some(found)));
        assert_eq!(
            assessment.disposition(AdmissionRole::Writer),
            Disposition::Perform(SchemaWork::CatchUpDerived(staged)),
            "{identity:?} {label}"
        );
        assert_eq!(
            assessment.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{identity:?} {label}"
        );
        let document = json(&assessment)?;
        assert!(
            document.contains(r#""binding":"fence_reorganized","#)
                && document.contains(r#""staged_standing":"fence_reorganized","#),
            "{identity:?} {label}: {document}"
        );
    }
    // A replacement of a retired active generation follows its own reorg
    // the same way, while readers keep serving the active generation. On
    // PostgreSQL the writer resumes it and asks the owner for nothing.
    let retired = beside.with_rebuild_trigger(RebuildTrigger::ReplayContractChanged);
    let same_schema = evidence(SourceBinding::FenceReorganized, 12, 1, Some(9))?;
    for engine in ENGINES {
        let binary = support(engine, identity, 1, 1, Vec::new())?;
        for context in engine_contexts(&binary, engine) {
            let label = format!("{identity:?} {engine:?} {context:?}");
            let (stage, work) = match engine {
                StoreEngine::RocksDb => (ready(active), SchemaWork::CatchUpDerived(active)),
                StoreEngine::Postgres => (unfinished(active), SchemaWork::RebuildDerived(active)),
            };
            let assessment = context.assess(staged_with(&retired, stage, Some(same_schema)));
            assert_eq!(
                assessment.disposition(AdmissionRole::Writer),
                Disposition::Perform(work),
                "{label}"
            );
            assert!(
                matches!(
                    assessment.disposition(AdmissionRole::Reader),
                    Disposition::Open(admitted) if admitted.store() == active
                ),
                "{label}"
            );
            if engine == StoreEngine::Postgres {
                assert_eq!(
                    assessment.disposition(AdmissionRole::SchemaOwner),
                    Disposition::NoOwnerWork,
                    "{label}"
                );
            }
        }
    }
    Ok(())
}
