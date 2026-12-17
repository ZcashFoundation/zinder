//! A derived upgrade never lowers the floor a READY active generation
//! published.
//!
//! A READY active generation admits exactly the binaries at or above its
//! floor. Every fresh generation that replaces it at a newer schema takes
//! the higher of that floor and the acting binary's own fresh-store floor,
//! on both engines and for both derived identities: a direct upgrade, the
//! supersession of a stale stage, and the replacement of a newer stage that
//! can never become current. A newer stage below the published floor is
//! never resumed or promoted, and a PostgreSQL request whose target would
//! lower it is never honored. A floor nothing published, such as a
//! superseded stage's or an unfinished active generation's, binds nothing.

use super::*;

const EXPIRED: SourceStanding = SourceStanding::CursorExpired;

/// The role that performs the fresh generation's first work on `engine`:
/// the `RocksDB` writer, or the PostgreSQL owner.
const fn staging_role(engine: StoreEngine) -> AdmissionRole {
    match engine {
        StoreEngine::RocksDb => AdmissionRole::Writer,
        StoreEngine::Postgres => AdmissionRole::SchemaOwner,
    }
}

/// The work that stages a fresh generation at `target` without a writer
/// request, on `engine`.
const fn upgrade_work(engine: StoreEngine, target: StoreHeader) -> SchemaWork {
    match engine {
        StoreEngine::RocksDb => SchemaWork::RebuildDerived(target),
        StoreEngine::Postgres => SchemaWork::PrepareRebuild(target),
    }
}

fn ready(header: StoreHeader) -> StoreObservation {
    StoreObservation::new(StoreContents::Header(header))
}

fn expired_request(target: StoreHeader) -> TestResult<ReplacementRequest> {
    ReplacementRequest::for_staged_source(target, EXPIRED)
        .ok_or_else(|| "an expired cursor requires a fresh generation".to_owned())
}

/// An upgrade keeps a READY active generation's floor.
///
/// A schema-3 binary upgrading a READY schema-2 active generation at floor
/// 2 keeps floor 2 when its own fresh floor is 1, and keeps its own floor
/// when that is 2 or 3. Beside an unfinished schema-2 active generation,
/// which never served, it uses its own floor 1.
#[test]
fn an_upgrade_keeps_the_published_floor() -> TestResult {
    for identity in DERIVED {
        for engine in ENGINES {
            let active = header(identity, 2, 2)?;
            for (writer_floor, kept_floor) in [(1, 2), (2, 2), (3, 3)] {
                let target = header(identity, 3, kept_floor)?;
                let context = derived_context(engine, identity, 3, writer_floor)?;
                let label = format!("{identity:?} {engine:?} B3 F{writer_floor}");
                for observation in [
                    ready(active),
                    // A stale schema-2 replacement stage beside the READY
                    // active generation carries the active floor already.
                    ready(active).with_staged_generation(unfinished(active)),
                ] {
                    assert_eq!(
                        context
                            .assess(observation)
                            .disposition(staging_role(engine)),
                        Disposition::Perform(upgrade_work(engine, target)),
                        "{label}"
                    );
                }
            }
            // An unfinished active generation published nothing.
            let first_population = StoreObservation::from(unfinished(active));
            let context = derived_context(engine, identity, 3, 1)?;
            assert_eq!(
                context
                    .assess(first_population)
                    .disposition(staging_role(engine)),
                Disposition::Perform(upgrade_work(engine, header(identity, 3, 1)?)),
                "{identity:?} {engine:?}: an unpublished floor binds nothing"
            );
        }
    }
    Ok(())
}

/// A stale stage's floor never decides.
///
/// A schema-4 binary that supersedes a stale schema-3 stage keeps the READY
/// active generation's floor, never the stage's. The stage never served,
/// so neither its lower floor 1 nor its higher floor 3 decides.
#[test]
fn superseding_a_stale_stage_keeps_the_active_floor_only() -> TestResult {
    for identity in DERIVED {
        for engine in ENGINES {
            let active = header(identity, 2, 2)?;
            let target = header(identity, 4, 2)?;
            let context = derived_context(engine, identity, 4, 1)?;
            for stage_floor in [1, 2, 3] {
                let stale = staged_beside(active, header(identity, 3, stage_floor)?);
                assert_eq!(
                    context.assess(stale).disposition(staging_role(engine)),
                    Disposition::Perform(upgrade_work(engine, target)),
                    "{identity:?} {engine:?} stale stage F{stage_floor}"
                );
            }
        }
    }
    Ok(())
}

/// A failed newer stage is replaced at the published floor or above.
///
/// A schema-3 writer replaces a schema-3 stage whose cursor expired at the
/// published floor 2 when its own fresh floor is 1, whatever floor the
/// failed stage had, and at its own floor 3 when that is higher.
#[test]
fn a_failed_newer_stage_is_replaced_at_the_published_floor() -> TestResult {
    let expired = evidence(SourceBinding::Matches, 8, 10, Some(9))?;
    for identity in DERIVED {
        let active = header(identity, 2, 2)?;
        for (writer_floor, kept_floor) in [(1, 2), (2, 2), (3, 3)] {
            let target = header(identity, 3, kept_floor)?;
            for stage_floor in [1, 2, 3] {
                let observation = staged_beside(active, header(identity, 3, stage_floor)?)
                    .with_staged_source_evidence(expired);
                for engine in ENGINES {
                    let context = derived_context(engine, identity, 3, writer_floor)?;
                    let work = match engine {
                        StoreEngine::RocksDb => SchemaWork::ReplaceDerived(target),
                        StoreEngine::Postgres => {
                            SchemaWork::RequestReplacement(expired_request(target)?)
                        }
                    };
                    assert_eq!(
                        context
                            .assess(observation)
                            .disposition(AdmissionRole::Writer),
                        Disposition::Perform(work),
                        "{identity:?} {engine:?} writer F{writer_floor} stage F{stage_floor}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A newer stage below the published floor is never resumed or promoted.
///
/// The schema-3 writer and owner refuse it with `retire_staged_generation`,
/// finished or not, while the schema-2 fleet keeps serving the READY active
/// generation. A stage at or above the floor is resumed, and beside an
/// unfinished active generation, which published nothing, even the lower
/// floor is.
#[test]
fn a_stage_below_the_published_floor_is_never_resumed_or_promoted() -> TestResult {
    let current = evidence(SourceBinding::Matches, 9, 1, Some(9))?;
    for identity in DERIVED {
        let active = header(identity, 2, 2)?;
        for engine in ENGINES {
            let context = derived_context(engine, identity, 3, 1)?;
            let (data_actor, _) = data_writer(engine);
            let lowered = header(identity, 3, 1)?;
            let mut lowered_stages = vec![staged_beside(active, lowered)];
            if engine == StoreEngine::RocksDb {
                lowered_stages.push(
                    ready(active)
                        .with_staged_generation(GenerationObservation::new(StoreContents::Header(
                            lowered,
                        )))
                        .with_staged_source_evidence(current),
                );
            }
            for observation in lowered_stages {
                let assessment = context.assess(observation);
                assert_eq!(
                    assessment.decision(),
                    &AdmissionDecision::Refused(RefusalReason::StagedGenerationUnusable {
                        cause: RebuildCause::StagedFloorBelowActive,
                    }),
                    "{identity:?} {engine:?}"
                );
                assert!(
                    json(&assessment)?.contains(r#""cause":{"kind":"staged_floor_below_active"}"#),
                    "{identity:?} {engine:?}"
                );
                for older in engine_contexts(&support(engine, identity, 2, 2, Vec::new())?, engine)
                {
                    assert!(
                        matches!(
                            older.assess(observation).disposition(AdmissionRole::Reader),
                            Disposition::Open(admitted) if admitted.store() == active
                        ),
                        "{identity:?} {engine:?}: the schema-2 fleet keeps serving"
                    );
                }
            }
            for stage_floor in [2, 3] {
                let stage = header(identity, 3, stage_floor)?;
                assert_eq!(
                    context.assess(staged_beside(active, stage)).decision(),
                    &AdmissionDecision::Pending {
                        actor: data_actor,
                        work: SchemaWork::RebuildDerived(stage),
                    },
                    "{identity:?} {engine:?} stage F{stage_floor}"
                );
            }
            let unpublished = StoreObservation::from(unfinished(active))
                .with_staged_generation(unfinished(lowered));
            assert_eq!(
                context.assess(unpublished).decision(),
                &AdmissionDecision::Pending {
                    actor: data_actor,
                    work: SchemaWork::RebuildDerived(lowered),
                },
                "{identity:?} {engine:?}: an unpublished floor binds nothing"
            );
        }
    }
    Ok(())
}

/// The PostgreSQL owner never stages a recorded target below the
/// published floor.
///
/// Beside a READY schema-2 active generation at floor 2 and a failed
/// schema-3 stage, a request for schema 3 at floor 1 is refused with
/// `floor_below_active` in either owner mode, while requests at floor 2
/// or 3 are staged exactly. Beside an unfinished active generation the
/// floor-1 request is staged, because nothing published floor 2.
#[test]
fn the_owner_never_stages_a_target_below_the_published_floor() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 2, 2)?;
        let stage = unfinished(header(identity, 3, 2)?);
        let published = ready(active).with_staged_generation(stage);
        let owners = engine_contexts(
            &support(StoreEngine::Postgres, identity, 3, 1, Vec::new())?,
            StoreEngine::Postgres,
        );
        for owner in &owners {
            let lowered = expired_request(header(identity, 3, 1)?)?;
            let refused = owner.assess(published.with_replacement_request(lowered));
            for role in [AdmissionRole::SchemaOwner, AdmissionRole::Writer] {
                assert_eq!(
                    refused.disposition(role),
                    Disposition::Refuse(RefusalReason::ReplacementRequestInvalid {
                        request_defect: RequestDefect::FloorBelowActive,
                    }),
                    "{identity:?} {role:?}"
                );
            }
            assert!(
                json(&refused)?.contains(r#""request_defect":"floor_below_active""#),
                "{identity:?}"
            );
            for floor in [2, 3] {
                let target = header(identity, 3, floor)?;
                assert_eq!(
                    owner
                        .assess(published.with_replacement_request(expired_request(target)?))
                        .disposition(AdmissionRole::SchemaOwner),
                    Disposition::Perform(SchemaWork::PrepareRebuild(target)),
                    "{identity:?} F{floor}"
                );
            }
            let unpublished = StoreObservation::from(unfinished(active))
                .with_staged_generation(stage)
                .with_replacement_request(lowered);
            assert_eq!(
                owner
                    .assess(unpublished)
                    .disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(lowered.target())),
                "{identity:?}: an unpublished floor binds nothing"
            );
        }
        // The schema-2 fleet never acts on a newer stage's request, valid
        // or not, and keeps serving the READY active generation.
        let lowered = expired_request(header(identity, 3, 1)?)?;
        for older in engine_contexts(
            &support(StoreEngine::Postgres, identity, 2, 2, Vec::new())?,
            StoreEngine::Postgres,
        ) {
            for role in SERVING_ROLES {
                assert!(
                    matches!(
                        older
                            .assess(published.with_replacement_request(lowered))
                            .disposition(role),
                        Disposition::Open(admitted) if admitted.store() == active
                    ),
                    "{identity:?} {role:?}"
                );
            }
        }
    }
    Ok(())
}

/// An older binary blocked on replacing a failed newer stage never
/// proposes a target below the published floor.
///
/// Beside a READY schema-2 active generation at floor 2 and a schema-4
/// stage at floor 1 whose cursor expired, a schema-3 binary the stage
/// admits is blocked on its replacement. Without a request, the blocked
/// work names the observed stage's identity, network, and schema with the
/// floor raised to 2, a provisional target the schema-4 writer may build
/// differently, never the stage's floor 1. A stage floor already at or above 2
/// is reported unchanged, and beside an unfinished active generation,
/// which published nothing, floor 1 stays. Once a request is recorded, its
/// exact target is reported instead, in either owner mode.
#[test]
fn an_older_binary_never_proposes_a_target_below_the_published_floor() -> TestResult {
    let expired = evidence(SourceBinding::Matches, 8, 10, Some(9))?;
    let unmet = vec![RefusalReason::RebuildUnfinished {
        rebuild_schema: schema(4),
    }];
    let blocked_work = |engine: StoreEngine, target: StoreHeader| -> TestResult<SchemaWork> {
        Ok(match engine {
            StoreEngine::RocksDb => SchemaWork::ReplaceDerived(target),
            StoreEngine::Postgres => SchemaWork::RequestReplacement(expired_request(target)?),
        })
    };
    for identity in DERIVED {
        let active = header(identity, 2, 2)?;
        for engine in ENGINES {
            let (actor, _) = data_writer(engine);
            for writer_floor in [1, 2, 3] {
                let older = derived_context(engine, identity, 3, writer_floor)?;
                let label = format!("{identity:?} {engine:?} B3 F{writer_floor}");
                for (stage_floor, reported_floor) in [(1, 2), (2, 2), (3, 3)] {
                    let stage = header(identity, 4, stage_floor)?;
                    let failed = staged_beside(active, stage).with_staged_source_evidence(expired);
                    let assessment = older.assess(failed);
                    assert_eq!(
                        assessment.decision(),
                        &AdmissionDecision::Blocked {
                            actor,
                            work: blocked_work(engine, header(identity, 4, reported_floor)?)?,
                            unmet: unmet.clone(),
                        },
                        "{label} stage F{stage_floor}"
                    );
                    assert!(
                        json(&assessment)?.contains(&format!(
                            r#""target":{{"schema":4,"compat_floor":{reported_floor}}},"#
                        )),
                        "{label} stage F{stage_floor}"
                    );
                }
                // An unfinished active generation published no floor.
                let lowered = header(identity, 4, 1)?;
                let unpublished = StoreObservation::from(unfinished(active))
                    .with_staged_generation(unfinished(lowered))
                    .with_staged_source_evidence(expired);
                assert_eq!(
                    older.assess(unpublished).decision(),
                    &AdmissionDecision::Blocked {
                        actor,
                        work: blocked_work(engine, lowered)?,
                        unmet: unmet.clone(),
                    },
                    "{label}: an unpublished floor binds nothing"
                );
            }
        }
    }
    Ok(())
}

/// An older binary's unrecorded target is provisional, not a lower bound.
///
/// Beside a READY schema-2 active generation at floor 1 and a schema-4
/// stage at floor 3 whose cursor expired, a schema-3 binary the stage
/// admits reports the observed stage header, floor 3, while the schema-4
/// writer with fresh floor 1 replaces the stage at floor 1. Only the
/// published floor bounds that writer's target from below.
#[test]
fn an_older_binary_target_can_exceed_the_writer_target() -> TestResult {
    let expired = evidence(SourceBinding::Matches, 8, 10, Some(9))?;
    let unmet = vec![RefusalReason::RebuildUnfinished {
        rebuild_schema: schema(4),
    }];
    let replacement = |engine: StoreEngine, target: StoreHeader| -> TestResult<SchemaWork> {
        Ok(match engine {
            StoreEngine::RocksDb => SchemaWork::ReplaceDerived(target),
            StoreEngine::Postgres => SchemaWork::RequestReplacement(expired_request(target)?),
        })
    };
    for identity in DERIVED {
        let stage = header(identity, 4, 3)?;
        let failed =
            staged_beside(header(identity, 2, 1)?, stage).with_staged_source_evidence(expired);
        for engine in ENGINES {
            let (actor, _) = data_writer(engine);
            let label = format!("{identity:?} {engine:?}");
            assert_eq!(
                derived_context(engine, identity, 3, 1)?
                    .assess(failed)
                    .decision(),
                &AdmissionDecision::Blocked {
                    actor,
                    work: replacement(engine, stage)?,
                    unmet: unmet.clone(),
                },
                "{label} B3 reports the stage floor"
            );
            assert_eq!(
                derived_context(engine, identity, 4, 1)?
                    .assess(failed)
                    .disposition(AdmissionRole::Writer),
                Disposition::Perform(replacement(engine, header(identity, 4, 1)?)?),
                "{label} B4 builds below the stage floor"
            );
        }
    }
    Ok(())
}

/// A recorded request names the exact target an older binary reports.
///
/// Beside the same READY schema-2 active generation at floor 2 and failed
/// schema-4 stage at floor 1, a schema-3 binary blocked on the replacement
/// reports the recorded request's exact target, whatever its own floor or
/// the stage's, in either owner mode.
#[test]
fn an_older_binary_reports_the_recorded_target_exactly() -> TestResult {
    let expired = evidence(SourceBinding::Matches, 8, 10, Some(9))?;
    let unmet = vec![RefusalReason::RebuildUnfinished {
        rebuild_schema: schema(4),
    }];
    for identity in DERIVED {
        let active = header(identity, 2, 2)?;
        let failed =
            staged_beside(active, header(identity, 4, 1)?).with_staged_source_evidence(expired);
        for floor in [2, 3, 4] {
            let target = header(identity, 4, floor)?;
            let recorded = failed.with_replacement_request(expired_request(target)?);
            let owners = [Actor::OwnerCommand, Actor::OwnerJob];
            let contexts = engine_contexts(
                &support(StoreEngine::Postgres, identity, 3, 1, Vec::new())?,
                StoreEngine::Postgres,
            );
            assert_eq!(
                contexts.len(),
                owners.len(),
                "{identity:?}: both owner modes"
            );
            for (older, owner) in contexts.into_iter().zip(owners) {
                assert_eq!(
                    older.assess(recorded).decision(),
                    &AdmissionDecision::Blocked {
                        actor: owner,
                        work: SchemaWork::PrepareRebuild(target),
                        unmet: unmet.clone(),
                    },
                    "{identity:?} {owner:?} request F{floor}"
                );
            }
        }
    }
    Ok(())
}
