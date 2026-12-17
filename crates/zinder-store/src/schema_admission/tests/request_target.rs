//! A PostgreSQL replacement request binds the exact header the owner stages.
//!
//! A writer and an owner built for the same schema can declare different
//! floors, so the owner never recomputes the fresh header from its own
//! floor: it stages the target the writer recorded. The decision validates
//! that target against the observed pair first, refuses only the roles
//! that would act on a request that does not fit, and lets readers of a
//! READY active generation, older binaries a newer stage's request never
//! concerns, and binaries newer than both generations carry on.

use super::*;

const EXPIRED: SourceStanding = SourceStanding::CursorExpired;

fn expired_request(target: StoreHeader) -> TestResult<ReplacementRequest> {
    ReplacementRequest::for_staged_source(target, EXPIRED)
        .ok_or_else(|| "an expired cursor requires a fresh generation".to_owned())
}

fn postgres_contexts(
    binary: u16,
    floor: u16,
    identity: StoreIdentity,
) -> TestResult<Vec<AdmissionContext>> {
    Ok(engine_contexts(
        &support(StoreEngine::Postgres, identity, binary, floor, Vec::new())?,
        StoreEngine::Postgres,
    ))
}

fn assert_serving(disposition: &Disposition, active: StoreHeader, label: &str) {
    assert!(
        matches!(disposition, Disposition::Open(admitted) if admitted.store() == active),
        "{label}: the READY active generation keeps serving, got {disposition:?}"
    );
}

/// The owner stages the writer's target, whatever floor its own binary
/// declares.
///
/// The READY schema-1 active generation sits beside a schema-2 stage
/// whose cursor expired. A schema-2 writer requests a fresh generation at
/// its own header, and a schema-2 owner whose binary declares the other
/// floor stages exactly that header in either owner mode. The status
/// document keeps the writer's proposed request apart from the recorded
/// one, and the schema-1 fleet keeps serving the active generation. A
/// writer beside any recorded request, its own or another writer's, waits
/// and proposes nothing, so no writer overwrites a request.
#[test]
fn the_owner_stages_the_writers_exact_target() -> TestResult {
    let expired = evidence(SourceBinding::Matches, 8, 10, Some(9))?;
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        for (stage_floor, writer_floor, owner_floor) in [(1, 2, 1), (1, 1, 2), (2, 2, 1), (2, 1, 2)]
        {
            let stage = header(identity, 2, stage_floor)?;
            let target = header(identity, 2, writer_floor)?;
            let label = format!(
                "{identity:?} stage F{stage_floor} writer F{writer_floor} owner F{owner_floor}"
            );
            let owner_view = StoreObservation::new(StoreContents::Header(active))
                .with_staged_generation(unfinished(stage));
            let writer_view = owner_view.with_staged_source_evidence(expired);
            let request = expired_request(target)?;
            for writer in postgres_contexts(2, writer_floor, identity)? {
                let proposal = writer.assess(writer_view);
                assert_eq!(
                    proposal.disposition(AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::RequestReplacement(request)),
                    "{label}"
                );
                let document = json(&proposal)?;
                assert!(
                    document.contains(&format!(
                        concat!(
                            r#""replacement_request":null,"proposed_replacement_request":"#,
                            r#"{{"target":{{"identity":"{}","network":"zcash-regtest","schema":2,"compat_floor":{}}},"#,
                            r#""reason":{{"staged_source":"cursor_expired"}}}},"#
                        ),
                        identity.as_str(),
                        writer_floor
                    )) && document.contains(&format!(
                        r#""work":"request_replacement","target":{{"schema":2,"compat_floor":{writer_floor}}},"#
                    )),
                    "{label}: {document}"
                );
                assert_eq!(
                    writer
                        .assess(writer_view.with_replacement_request(request))
                        .disposition(AdmissionRole::Writer),
                    Disposition::Wait(ReasonCode::RebuildRequired),
                    "{label}: the writer never requests twice"
                );
                // Another writer, built with the other floor, recorded its
                // request first. This writer waits instead of overwriting
                // it.
                let other = expired_request(header(identity, 2, 3 - writer_floor)?)?;
                let theirs = writer.assess(writer_view.with_replacement_request(other));
                assert_eq!(
                    theirs.disposition(AdmissionRole::Writer),
                    Disposition::Wait(ReasonCode::RebuildRequired),
                    "{label}: a writer never replaces a recorded request"
                );
                assert!(
                    json(&theirs)?.contains(r#""proposed_replacement_request":null,"#),
                    "{label}"
                );
            }
            let recorded = owner_view.with_replacement_request(request);
            for owner in postgres_contexts(2, owner_floor, identity)? {
                let staging = owner.assess(recorded);
                assert_eq!(
                    staging.disposition(AdmissionRole::SchemaOwner),
                    Disposition::Perform(SchemaWork::PrepareRebuild(target)),
                    "{label} {owner:?}: the owner never recomputes the target"
                );
                let document = json(&staging)?;
                assert!(
                    document.contains(r#""proposed_replacement_request":null,"#)
                        && document.contains(&format!(
                            r#""work":"prepare_rebuild","target":{{"schema":2,"compat_floor":{writer_floor}}},"#
                        )),
                    "{label}: {document}"
                );
            }
            for older in postgres_contexts(1, 1, identity)? {
                for role in SERVING_ROLES {
                    assert_serving(&older.assess(recorded).disposition(role), active, &label);
                }
            }
        }
    }
    Ok(())
}

/// Work an older binary is blocked on reports the recorded request's exact
/// target once a request exists.
///
/// The READY schema-1 active generation sits beside an unfinished schema-3
/// stage at floor 2 whose cursor expired. A schema-2 binary the stage's
/// floor admits is blocked on replacing it. Before any request, the blocked
/// work is the writer's request at the observed stage header. Once a
/// schema-3 writer records its request at its own header with floor 3, the
/// blocked work is the owner staging exactly that header, in either owner
/// mode, and the status document reports it as the target.
#[test]
fn blocked_work_reports_the_recorded_requests_exact_target() -> TestResult {
    let expired = evidence(SourceBinding::Matches, 8, 10, Some(9))?;
    let unmet = vec![RefusalReason::RebuildUnfinished {
        rebuild_schema: schema(3),
    }];
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let stage = header(identity, 3, 2)?;
        let target = header(identity, 3, 3)?;
        let failed = StoreObservation::new(StoreContents::Header(active))
            .with_staged_generation(unfinished(stage))
            .with_staged_source_evidence(expired);
        let request = expired_request(target)?;
        let recorded = failed.with_replacement_request(request);
        let owners = [Actor::OwnerCommand, Actor::OwnerJob];
        let contexts = postgres_contexts(2, 2, identity)?;
        assert_eq!(
            contexts.len(),
            owners.len(),
            "{identity:?}: both owner modes"
        );
        for (older, owner) in contexts.into_iter().zip(owners) {
            let label = format!("{identity:?} {owner:?}");
            let before = older.assess(failed);
            assert_eq!(
                before.decision(),
                &AdmissionDecision::Blocked {
                    actor: Actor::DerivedWriter,
                    work: SchemaWork::RequestReplacement(expired_request(stage)?),
                    unmet: unmet.clone(),
                },
                "{label}: without a request, the observed stage header"
            );
            let document = json(&before)?;
            assert!(
                document.contains(&format!(
                    concat!(
                        r#""replacement_request":null,"proposed_replacement_request":"#,
                        r#"{{"target":{{"identity":"{}","network":"zcash-regtest","schema":3,"compat_floor":2}},"#,
                        r#""reason":{{"staged_source":"cursor_expired"}}}},"#,
                        r#""outcome":"blocked","code":"REBUILD_REQUIRED","serving":null,"#,
                        r#""actor":"derived_writer","command":null,"work":"request_replacement","#,
                        r#""target":{{"schema":3,"compat_floor":2}},"#
                    ),
                    identity.as_str()
                )),
                "{label}: {document}"
            );
            let after = older.assess(recorded);
            assert_eq!(
                after.decision(),
                &AdmissionDecision::Blocked {
                    actor: owner,
                    work: SchemaWork::PrepareRebuild(target),
                    unmet: unmet.clone(),
                },
                "{label}: a recorded request names the exact target"
            );
            let document = json(&after)?;
            assert!(
                document.contains(&format!(
                    concat!(
                        r#""replacement_request":{{"target":{{"identity":"{}","network":"zcash-regtest","#,
                        r#""schema":3,"compat_floor":3}},"reason":{{"staged_source":"cursor_expired"}}}},"#,
                        r#""proposed_replacement_request":null,"#,
                        r#""outcome":"blocked","code":"REBUILD_REQUIRED","serving":null,"#
                    ),
                    identity.as_str()
                )) && document.contains(concat!(
                    r#""work":"prepare_rebuild","target":{"schema":3,"compat_floor":3},"#,
                    r#""plan":null,"#
                )),
                "{label}: {document}"
            );
        }
    }
    Ok(())
}

/// Requests whose target does not fit the pair they are bound to.
///
/// Each case is a pair, a request recorded against it, and the defect.
fn misfits(
    identity: StoreIdentity,
) -> TestResult<Vec<(StoreObservation, ReplacementRequest, RequestDefect)>> {
    let other = if identity == StoreIdentity::Wallet {
        StoreIdentity::MaterializedViews
    } else {
        StoreIdentity::Wallet
    };
    let active = header(identity, 2, 1)?;
    let alone = StoreObservation::new(StoreContents::Header(active));
    let same_schema = alone.with_staged_generation(unfinished(active));
    let trigger = RebuildTrigger::ReplayContractChanged;
    let testnet = StoreHeader::new(identity, Network::ZcashTestnet, schema(2), schema(1))
        .ok_or("a valid header")?;
    Ok(vec![
        (
            alone,
            ReplacementRequest::for_trigger(header(other, 2, 1)?, trigger),
            RequestDefect::ForeignTarget,
        ),
        (
            alone,
            ReplacementRequest::for_trigger(testnet, trigger),
            RequestDefect::ForeignTarget,
        ),
        (
            alone,
            ReplacementRequest::for_trigger(header(identity, 3, 1)?, trigger),
            RequestDefect::SchemaDiffers,
        ),
        (
            alone,
            ReplacementRequest::for_trigger(header(identity, 2, 2)?, trigger),
            RequestDefect::FloorDiffers,
        ),
        (
            same_schema,
            ReplacementRequest::for_trigger(active, trigger),
            RequestDefect::TriggerBesideStage,
        ),
        (
            same_schema,
            expired_request(header(identity, 2, 2)?)?,
            RequestDefect::FloorDiffers,
        ),
        (
            same_schema,
            expired_request(header(identity, 1, 1)?)?,
            RequestDefect::SchemaDiffers,
        ),
    ])
}

/// A request that does not fit its pair is refused by the roles that would
/// act on it, while readers keep serving the READY active generation.
///
/// The writer and the owner of the active schema refuse with
/// `clear_replacement_request` in either owner mode, and so do an older
/// binary's, which a valid request would also have blocked. Readers of
/// both keep serving, a binary newer than both generations replaces them
/// through the ordinary path, and a `RocksDB` store ignores the request.
#[test]
fn a_misfit_request_on_the_active_generation_is_refused_and_readers_keep_serving() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 2, 1)?;
        for (pair, request, defect) in misfits(identity)? {
            let label = format!("{identity:?} {defect:?} {request:?}");
            let recorded = pair.with_replacement_request(request);
            let refused = RefusalReason::ReplacementRequestInvalid {
                request_defect: defect,
            };
            for (binary, floor) in [(2, 1), (2, 2), (1, 1)] {
                for context in postgres_contexts(binary, floor, identity)? {
                    let assessment = context.assess(recorded);
                    for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
                        assert_eq!(
                            assessment.disposition(role),
                            Disposition::Refuse(refused.clone()),
                            "{label} B{binary}F{floor} {context:?} {role:?}"
                        );
                    }
                    assert_serving(
                        &assessment.disposition(AdmissionRole::Reader),
                        active,
                        &label,
                    );
                    let document = json(&assessment)?;
                    let defect_name =
                        serde_json::to_string(&defect).map_err(|error| error.to_string())?;
                    assert!(
                        document.contains(&format!(
                            r#""remedy":"clear_replacement_request","refusal":{{"request_defect":{defect_name}}}}}"#
                        )) && document.contains(r#""outcome":"refused","code":"REBUILD_REQUIRED","serving":{"schema":2,"compat_floor":1},"#),
                        "{label}: {document}"
                    );
                }
            }
            for newer in postgres_contexts(3, 3, identity)? {
                assert_eq!(
                    newer
                        .assess(recorded)
                        .disposition(AdmissionRole::SchemaOwner),
                    Disposition::Perform(SchemaWork::PrepareRebuild(header(identity, 3, 3)?)),
                    "{label}: a newer binary supersedes the pair"
                );
            }
            let rocksdb = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
            assert_eq!(
                rocksdb.assess(recorded).decision(),
                rocksdb.assess(pair).decision(),
                "{label}"
            );
        }
    }
    Ok(())
}

/// A request against a newer stage concerns only binaries built for that
/// stage's schema.
///
/// A target at another schema refuses the schema-2 writer and owner, while
/// the schema-1 fleet keeps opening the READY active generation and a
/// schema-3 binary replaces the stale stage at its own header.
#[test]
fn a_misfit_request_on_a_newer_stage_refuses_only_its_schema() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let stage = header(identity, 2, 1)?;
        let observed = StoreObservation::new(StoreContents::Header(active))
            .with_staged_generation(unfinished(stage));
        for target in [header(identity, 3, 3)?, header(identity, 1, 1)?] {
            let recorded = observed.with_replacement_request(expired_request(target)?);
            let label = format!("{identity:?} {target:?}");
            for context in postgres_contexts(2, 2, identity)? {
                let assessment = context.assess(recorded);
                for role in SERVING_ROLES {
                    assert_eq!(
                        assessment.disposition(role),
                        Disposition::Refuse(RefusalReason::ReplacementRequestInvalid {
                            request_defect: RequestDefect::SchemaDiffers,
                        }),
                        "{label} {role:?}"
                    );
                }
            }
            for older in postgres_contexts(1, 1, identity)? {
                for role in SERVING_ROLES {
                    assert_serving(&older.assess(recorded).disposition(role), active, &label);
                }
            }
            for newer in postgres_contexts(3, 3, identity)? {
                assert_eq!(
                    newer
                        .assess(recorded)
                        .disposition(AdmissionRole::SchemaOwner),
                    Disposition::Perform(SchemaWork::PrepareRebuild(header(identity, 3, 3)?)),
                    "{label}"
                );
            }
        }
    }
    Ok(())
}

/// The request's reason serializes beside its target.
#[test]
fn a_request_reports_its_target_and_reason() -> TestResult {
    let target = header(StoreIdentity::Wallet, 2, 1)?;
    let trigger = ReplacementRequest::for_trigger(target, RebuildTrigger::SourceCursorExpired);
    assert_eq!(trigger.target(), target);
    assert_eq!(
        trigger.reason(),
        ReplacementReason::RebuildTrigger(RebuildTrigger::SourceCursorExpired)
    );
    assert_eq!(
        serde_json::to_string(&trigger).map_err(|error| error.to_string())?,
        concat!(
            r#"{"target":{"identity":"wallet","network":"zcash-regtest","schema":2,"compat_floor":1},"#,
            r#""reason":{"rebuild_trigger":"source_cursor_expired"}}"#
        )
    );
    Ok(())
}
