//! A recorded replacement request is a fact the decision never drops.
//!
//! The observation keeps every request the engine reports, even one that
//! names a staged generation the snapshot does not hold. Beside a READY
//! active generation that admits the binary, a staged-source request is
//! left to the binaries of a valid newer stage it names. Every other one is
//! settled by the binaries the active generation admits. Their writer and
//! owner refuse an orphan request, or the unusable stage it names, and
//! never stage on it, while their readers keep serving the active
//! generation. A binary newer than both generations supersedes the request
//! through the ordinary path.

use super::*;

const EXPIRED: SourceStanding = SourceStanding::CursorExpired;

fn expired_request(target: StoreHeader) -> TestResult<ReplacementRequest> {
    ReplacementRequest::for_staged_source(target, EXPIRED)
        .ok_or_else(|| "an expired cursor requires a fresh generation".to_owned())
}

/// The PostgreSQL contexts of a binary at `binary` and `floor`, with and
/// without an owner job.
fn postgres_contexts(
    identity: StoreIdentity,
    binary: u16,
    floor: u16,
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

/// The writer and owner refuse with `reason`, never perform or wait, and
/// readers keep serving `active`.
fn assert_settled_by_refusal(
    assessment: &SchemaAssessment,
    active: StoreHeader,
    reason: &RefusalReason,
    label: &str,
) {
    assert_eq!(
        assessment.decision(),
        &AdmissionDecision::Refused(reason.clone()),
        "{label}"
    );
    for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
        assert_eq!(
            assessment.disposition(role),
            Disposition::Refuse(reason.clone()),
            "{label}: {role:?}"
        );
    }
    assert_serving(
        &assessment.disposition(AdmissionRole::Reader),
        active,
        label,
    );
}

/// An orphan staged-source request is kept and refused, never staged on.
///
/// A READY schema-2 active generation at floor 1 has no staged generation,
/// but the pointer records a staged-source request. The observation keeps
/// it, and the status document reports it as recorded. The schema-2 and
/// the older schema-1 writer and owner, in either owner mode, refuse with
/// `staged_source_without_stage` and `clear_replacement_request`, whatever
/// the request's target, while their readers keep serving. A writer that
/// also observes a trigger refuses the same way instead of letting its
/// owner stage on the orphan.
#[test]
fn an_orphan_staged_source_request_is_refused_and_never_staged_on() -> TestResult {
    let orphan = RefusalReason::ReplacementRequestInvalid {
        request_defect: RequestDefect::StagedSourceWithoutStage,
    };
    for identity in DERIVED {
        let active = header(identity, 2, 1)?;
        let alone = StoreObservation::new(StoreContents::Header(active));
        for target in [active, header(identity, 3, 2)?] {
            let request = expired_request(target)?;
            let recorded = alone.with_replacement_request(request);
            assert_ne!(recorded, alone, "{identity:?}: the request is kept");
            for (binary, floor) in [(2, 1), (1, 1)] {
                for context in postgres_contexts(identity, binary, floor)? {
                    let label = format!("{identity:?} {target:?} B{binary} {context:?}");
                    let assessment = context.assess(recorded);
                    assert_settled_by_refusal(&assessment, active, &orphan, &label);
                    assert_eq!(orphan.remedy(), Remedy::ClearReplacementRequest, "{label}");
                    let document = json(&assessment)?;
                    assert!(
                        document.contains(r#""replacement_request":{"target":"#)
                            && document
                                .contains(r#""request_defect":"staged_source_without_stage""#),
                        "{label}: {document}"
                    );
                    let triggered =
                        recorded.with_rebuild_trigger(RebuildTrigger::ReplayContractChanged);
                    assert_settled_by_refusal(
                        &context.assess(triggered),
                        active,
                        &orphan,
                        &format!("{label} with a trigger"),
                    );
                }
            }
        }
    }
    Ok(())
}

/// A request beside an unusable stage refuses on that stage.
///
/// A READY schema-2 active generation at floor 2 sits beside a staged
/// generation that has no header, a malformed or defective one, or a
/// schema-1 header below the active schema, and the pointer records a
/// staged-source request. Only the binaries the active generation admits
/// could settle it, so their writer and owner refuse with
/// `retire_staged_generation` for the stage's own cause, whatever the
/// request's target and whether or not a trigger is observed. Retiring the
/// stage also ends the request bound to it. Readers keep serving.
#[test]
fn a_request_beside_an_unusable_stage_refuses_on_the_stage() -> TestResult {
    let defect = HeaderDefect::Length { found: 3 };
    for identity in DERIVED {
        let active = header(identity, 2, 2)?;
        let defective = StoreContents::from_postgres_header_row(
            identity.as_str(),
            zinder_core::wire::encode_zinder_native_chain_name(NETWORK),
            0,
            1,
        );
        let StoreContents::DefectiveHeader(defective_fields) = defective else {
            return Err(format!("expected a defective header, got {defective:?}"));
        };
        let stages = [
            (
                GenerationObservation::new(StoreContents::Empty)
                    .with_rebuild(RebuildState::Unfinished),
                RebuildCause::MissingHeader,
            ),
            (
                GenerationObservation::new(StoreContents::InvalidHeader { defect }),
                RebuildCause::InvalidHeader { defect },
            ),
            (
                GenerationObservation::new(defective),
                RebuildCause::InvalidHeader {
                    defect: defective_fields.defect(),
                },
            ),
            (
                unfinished(header(identity, 1, 1)?),
                RebuildCause::StagedNotNewer,
            ),
        ];
        for (stage, cause) in stages {
            let unusable = RefusalReason::StagedGenerationUnusable { cause };
            let beside =
                StoreObservation::new(StoreContents::Header(active)).with_staged_generation(stage);
            for target in [active, header(identity, 3, 2)?] {
                let recorded = beside.with_replacement_request(expired_request(target)?);
                for context in postgres_contexts(identity, 2, 2)? {
                    let label = format!("{identity:?} {cause:?} {target:?} {context:?}");
                    assert_settled_by_refusal(&context.assess(recorded), active, &unusable, &label);
                    assert_settled_by_refusal(
                        &context.assess(
                            recorded.with_rebuild_trigger(RebuildTrigger::ReplayContractChanged),
                        ),
                        active,
                        &unusable,
                        &format!("{label} with a trigger"),
                    );
                    // Without the request, the binary the active generation
                    // admits does not depend on the stage.
                    assert!(
                        matches!(
                            context.assess(beside).decision(),
                            AdmissionDecision::Open(admitted) if admitted.store() == active
                        ),
                        "{label}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A request against a valid newer stage concerns only that stage's
/// binaries.
///
/// Beside a READY schema-2 active generation and an unfinished schema-3
/// stage, a staged-source request, fitting or not, never retires the
/// active generation: the schema-2 writer, owner, and readers keep opening
/// it. The schema-3 owner stages exactly the fitting request's target, and
/// refuses one whose floor is below the active floor.
#[test]
fn a_request_against_a_valid_newer_stage_retires_nothing() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 2, 2)?;
        let stage = header(identity, 3, 2)?;
        let beside = staged_beside(active, stage);
        let fitting = expired_request(header(identity, 3, 3)?)?;
        let below_floor = expired_request(header(identity, 3, 1)?)?;
        for request in [fitting, below_floor] {
            for context in postgres_contexts(identity, 2, 2)? {
                let label = format!("{identity:?} {request:?} {context:?}");
                for role in SERVING_ROLES {
                    assert_serving(
                        &context
                            .assess(beside.with_replacement_request(request))
                            .disposition(role),
                        active,
                        &label,
                    );
                }
            }
        }
        for context in postgres_contexts(identity, 3, 2)? {
            let label = format!("{identity:?} {context:?}");
            assert_eq!(
                context
                    .assess(beside.with_replacement_request(fitting))
                    .disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(fitting.target())),
                "{label}"
            );
            assert_eq!(
                context
                    .assess(beside.with_replacement_request(below_floor))
                    .disposition(AdmissionRole::SchemaOwner),
                Disposition::Refuse(RefusalReason::ReplacementRequestInvalid {
                    request_defect: RequestDefect::FloorBelowActive,
                }),
                "{label}"
            );
        }
    }
    Ok(())
}

/// Supersession ends a request without honoring it.
///
/// A schema-3 binary, newer than the READY schema-2 active generation,
/// replaces it through the ordinary path beside an orphan request: its
/// owner stages its own fresh header at the published floor, never the
/// request's target, and the staging clears the request.
/// A stage observed after the request supersedes it, and on `RocksDB` an
/// orphan request changes nothing. Beside a canonical store a request of
/// any reason is refused.
#[test]
fn supersession_ends_a_request_without_honoring_it() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 2, 2)?;
        let alone = StoreObservation::new(StoreContents::Header(active));
        let orphan = alone.with_replacement_request(expired_request(active)?);
        for context in postgres_contexts(identity, 3, 1)? {
            let label = format!("{identity:?} {context:?}");
            assert_eq!(
                context
                    .assess(orphan)
                    .disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(header(identity, 3, 2)?)),
                "{label}: the newer owner stages its own header at the published floor"
            );
        }
        let restaged = orphan.with_staged_generation(unfinished(header(identity, 3, 2)?));
        assert_eq!(
            restaged,
            alone.with_staged_generation(unfinished(header(identity, 3, 2)?)),
            "{identity:?}: a later stage discards the request"
        );
        let rocksdb = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        assert_eq!(
            rocksdb.assess(orphan).decision(),
            rocksdb.assess(alone).decision(),
            "{identity:?}: a RocksDB writer stages its own replacements"
        );
    }
    for engine in ENGINES {
        let context = with_every_input(AdmissionContext::new(canonical_v3(engine)?, NETWORK));
        let request = expired_request(header(StoreIdentity::Canonical, 3, 3)?)?;
        assert_refused_everywhere(
            &context
                .assess(StoreObservation::new(canonical(3, 3)?).with_replacement_request(request)),
            ReasonCode::RebuildRequired,
            Remedy::RebuildOnFreshPath,
        );
    }
    Ok(())
}
