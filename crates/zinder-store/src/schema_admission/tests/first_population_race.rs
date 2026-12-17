//! A PostgreSQL owner's staging and a first population's READY mark race
//! on one pair, and the owner's target depends on which commits first.
//!
//! The model cannot run the race. These tests pin the assessment of each
//! state either order leaves, which is why `PrepareRebuild` guards the
//! active generation's readiness as well as the pointer and request, and is
//! serialized with the first population's READY mark.

use super::*;

/// The state either commit order leaves, and the stale staging the
/// readiness guard prevents.
///
/// The schema-2 owner initialized an S2/F2 first generation, and its writer
/// is populating it. A schema-3 owner whose own floor is 1 assesses the
/// unfinished generation, whose floor is not yet published, and plans S3/F1.
///
/// - Staging first: the pair is the unfinished S2/F2 beside an unfinished
///   S3/F1 stage. The schema-3 writer builds the stage, the superseded
///   schema-2 writer refuses instead of marking its generation READY, and
///   readers wait.
/// - READY first: the owner's reassessment of the READY S2/F2 generation,
///   whose pointer and request are unchanged, stages S3/F2 at the
///   published floor, and the schema-2 fleet opens it. The stale S3/F1
///   plan differs, so a staging guarded only by the pointer and request
///   would commit the wrong header.
/// - That wrong header beside the READY S2/F2 generation would be refused
///   by every schema-3 role as `staged_floor_below_active`.
#[test]
fn staging_and_a_first_population_leave_one_admissible_pair() -> TestResult {
    for identity in DERIVED {
        let first = header(identity, 2, 2)?;
        let stale_target = header(identity, 3, 1)?;
        let published_target = header(identity, 3, 2)?;
        let populating = StoreObservation::from(unfinished(first));
        let populated = StoreObservation::new(StoreContents::Header(first));
        for owner in engine_contexts(
            &support(StoreEngine::Postgres, identity, 3, 1, Vec::new())?,
            StoreEngine::Postgres,
        ) {
            let label = format!("{identity:?} {owner:?}");
            assert_eq!(
                owner
                    .assess(populating)
                    .disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(stale_target)),
                "{label}: beside the unfinished generation no floor is published"
            );
            assert_eq!(
                owner
                    .assess(populated)
                    .disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(published_target)),
                "{label}: the reassessment keeps the published floor"
            );
            assert_eq!(
                populated.with_rebuild(RebuildState::Unfinished),
                populating,
                "{label}: the two observations differ only in active readiness"
            );
        }
        assert_staged_first(identity, first, stale_target)?;
        assert_ready_first(identity, first, stale_target, published_target)?;
    }
    Ok(())
}

/// The owner staged S3/F1 before the first population marked S2/F2 READY.
fn assert_staged_first(
    identity: StoreIdentity,
    first: StoreHeader,
    staged: StoreHeader,
) -> TestResult {
    let pair = StoreObservation::from(unfinished(first)).with_staged_generation(unfinished(staged));
    let label = format!("{identity:?} staged first");
    let newer = derived_context(StoreEngine::Postgres, identity, 3, 1)?.assess(pair);
    assert_eq!(
        newer.disposition(AdmissionRole::Writer),
        Disposition::Perform(SchemaWork::RebuildDerived(staged)),
        "{label}: the schema-3 writer builds the stage"
    );
    let superseded = derived_context(StoreEngine::Postgres, identity, 2, 2)?.assess(pair);
    assert_eq!(
        superseded.disposition(AdmissionRole::Writer),
        Disposition::Refuse(RefusalReason::RebuildUnfinished {
            rebuild_schema: schema(3),
        }),
        "{label}: the superseded population never marks READY"
    );
    for assessment in [&newer, &superseded] {
        assert_eq!(
            assessment.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{label}: nothing serves the unfinished generation"
        );
    }
    Ok(())
}

/// The first population marked S2/F2 READY before the owner staged.
fn assert_ready_first(
    identity: StoreIdentity,
    first: StoreHeader,
    stale: StoreHeader,
    published: StoreHeader,
) -> TestResult {
    let label = format!("{identity:?} READY first");
    let populated = StoreObservation::new(StoreContents::Header(first));
    let older = derived_context(StoreEngine::Postgres, identity, 2, 2)?;
    for role in SERVING_ROLES {
        assert!(
            matches!(
                older.assess(populated).disposition(role),
                Disposition::Open(admitted) if admitted.store() == first
            ),
            "{label}: {role:?} opens the populated generation"
        );
    }
    let newer = derived_context(StoreEngine::Postgres, identity, 3, 1)?;
    let fresh = newer.assess(populated.with_staged_generation(unfinished(published)));
    assert_eq!(
        fresh.disposition(AdmissionRole::Writer),
        Disposition::Perform(SchemaWork::RebuildDerived(published)),
        "{label}: the reassessed staging is built"
    );
    let unguarded = newer.assess(populated.with_staged_generation(unfinished(stale)));
    assert_refused_everywhere(
        &unguarded,
        ReasonCode::RebuildRequired,
        Remedy::RetireStagedGeneration,
    );
    assert_eq!(
        unguarded.decision(),
        &AdmissionDecision::Refused(RefusalReason::StagedGenerationUnusable {
            cause: RebuildCause::StagedFloorBelowActive,
        }),
        "{label}: a staging without the readiness guard leaves a refused pair"
    );
    Ok(())
}
