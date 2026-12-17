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
            Some(evidence(SourceBinding::Matches, 9, 10, Some(9))?),
            SourceStanding::Current,
        ),
        (
            Some(evidence(SourceBinding::Matches, 12, 1, Some(9))?),
            SourceStanding::Current,
        ),
        (
            Some(evidence(SourceBinding::Matches, 8, 9, Some(9))?),
            SourceStanding::BehindActive,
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
        (
            Some(evidence(
                SourceBinding::ReplayContractDiffers,
                9,
                1,
                Some(9),
            )?),
            SourceStanding::ReplayContractDiffers,
        ),
    ])
}

/// The binding decides first, then the retained next event, then the
/// position against the READY active generation.
#[test]
fn evidence_classifies_binding_then_retention_then_lag() -> TestResult {
    for (evidence, expected) in standings()? {
        let standing = evidence.map_or(SourceStanding::Unknown, |found| found.standing(true));
        assert_eq!(standing, expected, "{evidence:?}");
    }
    // The next event retained exactly at the floor is still retained.
    let at_floor = evidence(SourceBinding::Matches, 4, 5, Some(4))?;
    assert_eq!(at_floor.standing(true), SourceStanding::Current);
    // Beside an active generation that is not READY there is no served
    // position to fall behind, but a gap and a divergence still rule.
    let unserved = evidence(SourceBinding::Matches, 1, 1, None)?;
    assert_eq!(unserved.standing(false), SourceStanding::Current);
    let gapped = evidence(SourceBinding::Matches, 1, 3, None)?;
    assert_eq!(gapped.standing(false), SourceStanding::CursorExpired);
    let diverged = evidence(SourceBinding::FenceDiverged, 1, 1, None)?;
    assert_eq!(diverged.standing(false), SourceStanding::FenceDiverged);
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
            let observation = staged_with(beside, ready(staged), found);
            let assessment = context.assess(observation);
            let work = match standing {
                SourceStanding::Unknown => SchemaWork::CheckStagedSource(staged),
                SourceStanding::Current => SchemaWork::PromoteDerived(staged),
                SourceStanding::BehindActive => SchemaWork::CatchUpDerived(staged),
                SourceStanding::CursorExpired
                | SourceStanding::CursorExhausted
                | SourceStanding::FenceDiverged
                | SourceStanding::ReplayContractDiffers => SchemaWork::ReplaceDerived(staged),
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
        let current = evidence(SourceBinding::Matches, 9, 1, Some(9))?;
        for found in [None, Some(current)] {
            let beside = StoreObservation::new(StoreContents::Header(active));
            let observation = staged_with(beside, ready(staged), found);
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
/// `RocksDB` writer builds one beside the active store, and the PostgreSQL
/// owner stages one, which fences off the stale stage's writer.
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
                    let observation = staged_with(beside, unfinished(staged), found);
                    let assessment = context.assess(observation);
                    let label = format!("{engine:?} {identity:?} {standing:?}");
                    let AdmissionDecision::Pending { actor, work } = assessment.decision() else {
                        return Err(format!("{label}: {:?}", assessment.decision()));
                    };
                    if standing.requires_fresh_generation() {
                        let expected = match engine {
                            StoreEngine::RocksDb => SchemaWork::ReplaceDerived(staged),
                            StoreEngine::Postgres => SchemaWork::PrepareRebuild(staged),
                        };
                        assert_eq!(work, &expected, "{label}");
                        assert_ne!(*actor, Actor::DerivedWriter, "{label}");
                    } else {
                        assert_eq!(work, &SchemaWork::RebuildDerived(staged), "{label}");
                        assert_eq!(*actor, writer, "{label}");
                    }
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
        for (found, _) in standings()? {
            let beside = StoreObservation::new(StoreContents::Header(active));
            let assessment = context.assess(staged_with(beside, ready(newer), found));
            assert_eq!(
                assessment.decision(),
                &AdmissionDecision::Blocked {
                    actor: Actor::StoreWriter,
                    work: SchemaWork::PromoteDerived(newer),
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
            r#""rebuild":{"state":"absent"}},"staged_source":{"binding":"matches","#,
            r#""applied_event":8,"oldest_retained_event":9,"active_applied_event":9},"#,
            r#""staged_standing":"behind_active","outcome":"pending","code":"REBUILD_REQUIRED","#,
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
