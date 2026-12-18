//! Admission as its callers use it, through the public re-exports only.

use std::num::NonZeroU64;

use zinder_core::Network;

use crate::schema_admission::{
    ActiveCursor, Actor, AdmissionContext, AdmissionDecision, AdmissionRole, AdmittedSchema,
    ConsumerHistory, CursorHistory, Disposition, Estimate, FenceOrder, GenerationObservation,
    HeaderDefect, JournalConflict, JournalState, MigrationJournal, MigrationStep,
    POSTGRES_OWNER_COMMAND, ReasonCode, RebuildCause, RebuildRequirements, RebuildState,
    RebuildTrigger, RefusalReason, Remedy, ReplacementReason, ReplacementRequest, RequestDefect,
    RequiredInput, STORE_HEADER_MAGIC, SchemaAssessment, SchemaSupport, SchemaVersion, SchemaWork,
    SourceBinding, SourceEvidence, SourceStanding, StepCompatibility, StepProgress, StoreContents,
    StoreEngine, StoreHeader, StoreIdentity, StoreObservation, TransitionProgress, UpgradePlan,
};

mod actor_inputs;
mod consumer_history;
mod defective_headers;
mod first_population_race;
mod off_branch_fence;
mod owner_handoff;
mod published_floor;
mod rebuild_triggers;
mod recorded_requests;
mod replay_health;
mod request_target;
mod source_evidence;
mod source_history;
mod view_transition;

type TestResult<T = ()> = Result<T, String>;

const NETWORK: Network = Network::ZcashRegtest;
const ENGINES: [StoreEngine; 2] = [StoreEngine::RocksDb, StoreEngine::Postgres];
/// Roles that act or wait; inspection always reports.
const SERVING_ROLES: [AdmissionRole; 3] = [
    AdmissionRole::Writer,
    AdmissionRole::Reader,
    AdmissionRole::SchemaOwner,
];

const fn schema(number: u16) -> SchemaVersion {
    match SchemaVersion::new(number) {
        Some(version) => version,
        None => SchemaVersion::BASELINE,
    }
}

const fn checksum(seed: u8) -> [u8; 32] {
    [seed; 32]
}

fn step(from: u16, to: u16, floor: u16) -> TestResult<MigrationStep> {
    MigrationStep::new(
        schema(from),
        schema(to),
        schema(floor),
        checksum(to.to_le_bytes()[0]),
    )
    .ok_or_else(|| format!("invalid step {from} -> {to}"))
}

/// Schema 1 to 2 keeps floor 1; schema 2 to 3 raises it to 3.
fn canonical_steps() -> TestResult<Vec<MigrationStep>> {
    Ok(vec![step(1, 2, 1)?, step(2, 3, 3)?])
}

fn support(
    engine: StoreEngine,
    identity: StoreIdentity,
    binary: u16,
    floor: u16,
    steps: Vec<MigrationStep>,
) -> TestResult<SchemaSupport> {
    SchemaSupport::new(engine, identity, schema(binary), schema(floor), steps)
        .ok_or_else(|| "invalid support".to_owned())
}

fn canonical_v3(engine: StoreEngine) -> TestResult<SchemaSupport> {
    support(engine, StoreIdentity::Canonical, 3, 3, canonical_steps()?)
}

fn header(identity: StoreIdentity, store: u16, floor: u16) -> TestResult<StoreHeader> {
    StoreHeader::new(identity, NETWORK, schema(store), schema(floor))
        .ok_or_else(|| "invalid header".to_owned())
}

fn canonical(store: u16, floor: u16) -> TestResult<StoreContents> {
    Ok(StoreContents::Header(header(
        StoreIdentity::Canonical,
        store,
        floor,
    )?))
}

fn journal(from: u16, to: u16, floor: u16) -> TestResult<MigrationJournal> {
    MigrationJournal::new(
        schema(from),
        schema(to),
        schema(floor),
        checksum(to.to_le_bytes()[0]),
    )
    .ok_or_else(|| "invalid journal".to_owned())
}

fn journaled(contents: StoreContents, recorded: MigrationJournal) -> StoreObservation {
    StoreObservation::new(contents).with_journal(JournalState::Recorded(recorded))
}

/// Every input any step or rebuild in these tests reads.
const EVERY_INPUT: [RequiredInput; 2] = [RequiredInput::Node, RequiredInput::CanonicalStore];

/// A context whose process observed that it has every input, so its actor
/// performs work that reads inputs instead of checking them first.
fn with_every_input(context: AdmissionContext) -> AdmissionContext {
    context.with_available_inputs(EVERY_INPUT)
}

fn assess(context: &AdmissionContext, contents: StoreContents) -> SchemaAssessment {
    context.assess(StoreObservation::new(contents))
}

fn json(assessment: &SchemaAssessment) -> TestResult<String> {
    serde_json::to_string(assessment).map_err(|error| error.to_string())
}

fn refusal(disposition: &Disposition) -> Option<&RefusalReason> {
    match disposition {
        Disposition::Refuse(reason) => Some(reason),
        Disposition::Open(_)
        | Disposition::Perform(_)
        | Disposition::CheckInputs(_)
        | Disposition::NoOwnerWork
        | Disposition::Wait(_)
        | Disposition::Report => None,
    }
}

fn performed_plan(disposition: Disposition) -> TestResult<UpgradePlan> {
    if let Disposition::Perform(SchemaWork::Upgrade(plan)) = disposition {
        Ok(plan)
    } else {
        Err(format!("expected an upgrade, got {disposition:?}"))
    }
}

/// A refusal is permanent for every role that would act or wait, and
/// inspection only reports it.
fn assert_refused_everywhere(assessment: &SchemaAssessment, code: ReasonCode, remedy: Remedy) {
    assert_eq!(assessment.code(), Some(code));
    for role in SERVING_ROLES {
        let disposition = assessment.disposition(role);
        let reason = refusal(&disposition);
        assert_eq!(reason.map(RefusalReason::code), Some(code), "{role:?}");
        assert_eq!(reason.map(RefusalReason::remedy), Some(remedy), "{role:?}");
    }
    assert_eq!(
        assessment.disposition(AdmissionRole::Inspector),
        Disposition::Report
    );
}

#[test]
fn header_round_trips_its_frozen_shape() -> TestResult {
    for identity in [
        StoreIdentity::Canonical,
        StoreIdentity::Wallet,
        StoreIdentity::MaterializedViews,
    ] {
        let original = header(identity, 3, 2)?;
        let encoded = original.encode();
        assert!(encoded.starts_with(&STORE_HEADER_MAGIC));
        assert_eq!(StoreHeader::decode(&encoded), Ok(original));
    }
    let mut expected = b"ZNDRSH01\x09canonical".to_vec();
    expected.extend_from_slice(&[0, 0, 0, 3, 0, 1, 0, 1]);
    assert_eq!(
        header(StoreIdentity::Canonical, 1, 1)?.encode(),
        expected,
        "the byte shape is frozen"
    );
    Ok(())
}

#[test]
fn header_decoding_rejects_damaged_records() -> TestResult {
    assert_eq!(
        StoreHeader::decode(b"canonical\x01\x00\x03\x00\x00\x00"),
        Err(HeaderDefect::MissingMagic)
    );
    let valid = header(StoreIdentity::Canonical, 1, 1)?.encode();
    let mut trailing = valid.clone();
    trailing.push(0);
    for damaged in [&valid[..valid.len() - 1], &trailing[..], &valid[..8]] {
        assert!(matches!(
            StoreHeader::decode(damaged),
            Err(HeaderDefect::Length { .. })
        ));
    }
    let mut no_network = valid;
    if let Some(byte) = no_network.get_mut(STORE_HEADER_MAGIC.len() + 1 + 9 + 3) {
        *byte = 0;
    }
    assert_eq!(
        StoreHeader::decode(&no_network),
        Err(HeaderDefect::UnknownNetwork)
    );
    Ok(())
}

#[test]
fn postgres_rows_carry_the_network_as_its_native_chain_name() -> TestResult {
    assert_eq!(
        StoreHeader::from_postgres_row("wallet", "zcash-regtest", 3, 2),
        Ok(header(StoreIdentity::Wallet, 3, 2)?)
    );
    for (identity, network, store, floor, expected) in [
        ("", "zcash-regtest", 1, 1, HeaderDefect::MissingIdentity),
        (
            "canonical-v0",
            "zcash-regtest",
            1,
            1,
            HeaderDefect::UnknownIdentity,
        ),
        ("wallet", "", 1, 1, HeaderDefect::UnknownNetwork),
        ("wallet", "regtest", 1, 1, HeaderDefect::UnknownNetwork),
        (
            "wallet",
            "zcash-regtest",
            0,
            1,
            HeaderDefect::InvalidSchema { schema: 0 },
        ),
        (
            "wallet",
            "zcash-regtest",
            70_000,
            1,
            HeaderDefect::InvalidSchema { schema: 70_000 },
        ),
        (
            "wallet",
            "zcash-regtest",
            1,
            0,
            HeaderDefect::InvalidCompatFloor { compat_floor: 0 },
        ),
        (
            "wallet",
            "zcash-regtest",
            1,
            2,
            HeaderDefect::InvalidCompatFloor { compat_floor: 2 },
        ),
        (
            "wallet",
            "zcash-regtest",
            1,
            -1,
            HeaderDefect::InvalidCompatFloor { compat_floor: -1 },
        ),
    ] {
        assert_eq!(
            StoreHeader::from_postgres_row(identity, network, store, floor),
            Err(expected)
        );
    }
    Ok(())
}

#[test]
fn declarations_reject_gaps_lowered_floors_and_invalid_progress() -> TestResult {
    assert_eq!(
        MigrationStep::new(schema(2), schema(2), schema(1), checksum(0)),
        None
    );
    assert_eq!(
        MigrationStep::new(schema(1), schema(2), schema(3), checksum(0)),
        None
    );
    assert_eq!(
        MigrationJournal::new(schema(2), schema(1), schema(1), checksum(0)),
        None
    );
    assert_eq!(StepProgress::new(5, 4), None);
    assert_eq!(StepProgress::new(0, 0), None);
    assert!(StepProgress::new(4, 4).is_some());
    for (binary, floor, steps) in [
        (3, 2, canonical_steps()?), // last floor differs from the fresh floor
        (4, 4, canonical_steps()?), // the chain stops below the binary
        // Each case below breaks only the rule it names: the chain still ends
        // at the binary's schema with its fresh floor.
        (4, 4, vec![step(1, 2, 1)?, step(3, 4, 4)?]), // a gap
        (3, 1, vec![step(1, 2, 2)?, step(2, 3, 1)?]), // a lowered floor
        (1, 2, Vec::new()),                           // a fresh floor above the schema
    ] {
        assert_eq!(
            SchemaSupport::new(
                StoreEngine::RocksDb,
                StoreIdentity::Canonical,
                schema(binary),
                schema(floor),
                steps
            ),
            None,
            "B={binary} F={floor}"
        );
    }
    for identity in DERIVED {
        assert!(
            support(StoreEngine::RocksDb, identity, 2, 1, vec![step(1, 2, 1)?]).is_ok(),
            "{identity:?} declares steps as the canonical store does"
        );
        assert_eq!(
            SchemaSupport::new(
                StoreEngine::RocksDb,
                identity,
                schema(3),
                schema(1),
                vec![step(1, 2, 1)?]
            ),
            None,
            "{identity:?}: the chain stops below the binary"
        );
    }
    canonical_v3(StoreEngine::RocksDb).map(drop)
}

#[test]
fn only_the_inclusive_compatibility_window_opens() -> TestResult {
    for engine in ENGINES {
        let binary = support(engine, StoreIdentity::Canonical, 2, 1, vec![step(1, 2, 1)?])?;
        let context = AdmissionContext::new(binary, NETWORK);
        for (store, floor) in [(2, 1), (2, 2), (3, 2)] {
            let assessment = assess(&context, canonical(store, floor)?);
            assert_eq!(assessment.code(), None);
            for role in SERVING_ROLES {
                let Disposition::Open(admitted) = assessment.disposition(role) else {
                    return Err(format!("{engine:?} S={store} F={floor} opens for {role:?}"));
                };
                assert_eq!(
                    admitted.store().schema(),
                    schema(store),
                    "the writer preserves S"
                );
                assert_eq!(
                    admitted.binary_schema(),
                    schema(2),
                    "inventory of B is validated"
                );
                assert_eq!(admitted.has_newer_additions(), store > 2);
            }
            assert_eq!(
                assessment.disposition(AdmissionRole::Inspector),
                Disposition::Report
            );
        }
        let newer = assess(&context, canonical(3, 3)?);
        assert_refused_everywhere(
            &newer,
            ReasonCode::StoreNewerThanBinary,
            Remedy::UseCompatibleBinary,
        );
    }
    Ok(())
}

#[test]
fn identity_and_network_are_checked_before_the_journal_and_schema() -> TestResult {
    let context = AdmissionContext::new(canonical_v3(StoreEngine::RocksDb)?, NETWORK);
    let testnet = StoreHeader::new(
        StoreIdentity::Canonical,
        Network::ZcashTestnet,
        schema(2),
        schema(1),
    )
    .ok_or("invalid header")?;
    for (found, code) in [
        (
            header(StoreIdentity::Wallet, 2, 1)?,
            ReasonCode::StoreIdentityMismatch,
        ),
        (testnet, ReasonCode::ChainEpochNetworkMismatch),
    ] {
        let assessment = context.assess(journaled(StoreContents::Header(found), journal(2, 3, 3)?));
        assert_refused_everywhere(&assessment, code, Remedy::CheckStorePath);
    }
    Ok(())
}

#[test]
fn unusable_contents_are_refused_and_never_become_a_fresh_destination() -> TestResult {
    for engine in ENGINES {
        let context = AdmissionContext::new(canonical_v3(engine)?, NETWORK);
        for observation in [
            StoreObservation::new(StoreContents::Unrecognized),
            StoreObservation::new(StoreContents::InvalidHeader {
                defect: HeaderDefect::MissingMagic,
            }),
            StoreObservation::new(StoreContents::Empty).with_journal(JournalState::Unreadable),
            journaled(StoreContents::Empty, journal(1, 2, 1)?),
        ] {
            let assessment = context.assess(observation);
            assert_refused_everywhere(
                &assessment,
                ReasonCode::RebuildRequired,
                Remedy::RebuildOnFreshPath,
            );
        }
    }
    Ok(())
}

/// A canonical store with 1.x metadata but no active header is missing a
/// required record.
///
/// Such a store, for example one holding a journal, is never empty or
/// unrecognized. On either engine the writer, the reader, and the schema
/// owner refuse it as an invalid header, inspection reports that refusal,
/// and the status keeps the journal state the engine observed.
#[test]
fn missing_required_header_is_refused_on_both_engines() -> TestResult {
    let missing = StoreContents::InvalidHeader {
        defect: HeaderDefect::MissingHeader,
    };
    let expected_refusal = RefusalReason::RebuildRequired {
        cause: RebuildCause::InvalidHeader {
            defect: HeaderDefect::MissingHeader,
        },
    };
    let recorded_journal = concat!(
        r#"{"state":"recorded","from":2,"to":3,"compat_floor":3,"#,
        r#""checksum":"0303030303030303030303030303030303030303030303030303030303030303","#,
        r#""compatibility":"blocking","progress":null}"#,
    );
    for (engine, engine_name) in [
        (StoreEngine::RocksDb, "rocksdb"),
        (StoreEngine::Postgres, "postgres"),
    ] {
        let context = with_every_input(AdmissionContext::new(canonical_v3(engine)?, NETWORK));
        for (observation, expected_journal) in [
            (StoreObservation::new(missing), r#"{"state":"absent"}"#),
            (
                StoreObservation::new(missing).with_journal(JournalState::Unreadable),
                r#"{"state":"unreadable"}"#,
            ),
            (journaled(missing, journal(2, 3, 3)?), recorded_journal),
        ] {
            let assessment = context.assess(observation);
            assert_refused_everywhere(
                &assessment,
                ReasonCode::RebuildRequired,
                Remedy::RebuildOnFreshPath,
            );
            for role in SERVING_ROLES {
                let disposition = assessment.disposition(role);
                assert_eq!(
                    refusal(&disposition),
                    Some(&expected_refusal),
                    "{engine:?} {role:?} {expected_journal}"
                );
            }

            let expected = [
                r#"{"engine":""#,
                engine_name,
                r#"","identity":"canonical","network":"zcash-regtest","binary_schema":3,"#,
                r#""store":{"state":"invalid_header","defect":{"kind":"missing_header"}},"#,
                r#""journal":"#,
                expected_journal,
                r#","rebuild":{"state":"absent"},"rebuild_trigger":null,"staged":null,"staged_source":null,"staged_standing":null,"replacement_request":null,"proposed_replacement_request":null,"outcome":"refused","#,
                r#""code":"REBUILD_REQUIRED","serving":null,"actor":null,"command":null,"work":null,"target":null,"#,
                r#""plan":null,"rebuild_requirements":null,"unmet":null,"#,
                r#""remedy":"rebuild_on_fresh_path","#,
                r#""refusal":{"cause":{"kind":"invalid_header","defect":{"kind":"missing_header"}}}}"#,
            ]
            .concat();
            assert_eq!(json(&assessment)?, expected, "{engine:?}");
        }
    }
    Ok(())
}

/// `zinder index`, `zinder run ingest`, and `zinder serve` with ingest all
/// open the canonical `RocksDB` store as its writer.
#[test]
fn rocksdb_ingest_upgrades_on_restart_and_readers_wait() -> TestResult {
    let slow = vec![
        step(1, 2, 1)?
            .with_duration_seconds(Estimate::AtMost(u64::MAX))
            .requiring(RequiredInput::Node),
        step(2, 3, 3)?,
    ];
    for steps in [canonical_steps()?, slow] {
        let binary = support(StoreEngine::RocksDb, StoreIdentity::Canonical, 3, 3, steps)?;
        // The writer has every input and measured no space it could refuse
        // on.
        let context = with_every_input(AdmissionContext::new(binary, NETWORK));
        let assessment = assess(&context, canonical(1, 1)?);
        assert_eq!(assessment.code(), Some(ReasonCode::MigrationRequired));
        assert!(matches!(
            assessment.decision(),
            AdmissionDecision::Pending {
                actor: Actor::StoreWriter,
                ..
            }
        ));
        for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
            let plan = performed_plan(assessment.disposition(role))?;
            assert_eq!(plan.resumes(), None);
            assert_eq!(plan.steps().len(), 2);
            assert_eq!(plan.target_schema(), schema(3));
            assert_eq!(plan.target_compat_floor(), schema(3));
            assert_eq!(
                plan.space_bytes(),
                Estimate::Unknown,
                "unknown stays unknown"
            );
        }
        assert_eq!(
            assessment.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::MigrationRequired)
        );
        assert_eq!(
            assessment.disposition(AdmissionRole::Inspector),
            Disposition::Report
        );
    }
    Ok(())
}

#[test]
fn postgres_schema_work_belongs_only_to_the_owner() -> TestResult {
    let binary = canonical_v3(StoreEngine::Postgres)?;
    for (context, actor) in [
        (
            AdmissionContext::new(binary.clone(), NETWORK),
            Actor::OwnerCommand,
        ),
        (
            AdmissionContext::new(binary, NETWORK).with_owner_job(),
            Actor::OwnerJob,
        ),
    ] {
        for (contents, code) in [
            (StoreContents::Empty, ReasonCode::StoreUninitialized),
            (canonical(1, 1)?, ReasonCode::MigrationRequired),
        ] {
            let assessment = assess(&context, contents);
            let AdmissionDecision::Pending { actor: found, work } = assessment.decision() else {
                return Err("owner work is pending".to_owned());
            };
            assert_eq!(*found, actor);
            assert_eq!(
                found.command(),
                (actor == Actor::OwnerCommand).then_some("zinder migrate apply")
            );
            assert_eq!(
                assessment.disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(work.clone()),
                "the owner job and the owner command run the same plan"
            );
            for role in [AdmissionRole::Writer, AdmissionRole::Reader] {
                assert_eq!(
                    assessment.disposition(role),
                    Disposition::Wait(code),
                    "{role:?}"
                );
            }
        }
        let current = assess(&context, canonical(3, 3)?);
        assert!(matches!(
            current.disposition(AdmissionRole::Writer),
            Disposition::Open(_)
        ));
        assert!(
            json(&current)?.contains(r#""actor":null,"command":null"#),
            "no owner command is shown when no owner work is pending"
        );
    }
    Ok(())
}

#[test]
fn missing_steps_are_never_fabricated() -> TestResult {
    for engine in ENGINES {
        let gap = support(engine, StoreIdentity::Canonical, 3, 3, vec![step(2, 3, 3)?])?;
        let assessment = assess(&AdmissionContext::new(gap, NETWORK), canonical(1, 1)?);
        assert_refused_everywhere(
            &assessment,
            ReasonCode::MigrationRequired,
            Remedy::ObtainMigrationPath,
        );
        // The store's floor is above this binary's step: the plan would lower it.
        let from_two = support(engine, StoreIdentity::Canonical, 3, 3, vec![step(2, 3, 3)?])?;
        let raised = assess(&AdmissionContext::new(from_two, NETWORK), canonical(2, 2)?);
        assert!(matches!(
            raised.disposition(AdmissionRole::SchemaOwner),
            Disposition::Perform(SchemaWork::Upgrade(_))
        ));
        let lowered_floor = support(engine, StoreIdentity::Canonical, 3, 1, vec![step(2, 3, 1)?])?;
        let refused = assess(
            &AdmissionContext::new(lowered_floor, NETWORK),
            canonical(2, 2)?,
        );
        assert_refused_everywhere(
            &refused,
            ReasonCode::MigrationRequired,
            Remedy::ObtainMigrationPath,
        );
        // An online first step that would change the floor is no path
        // either.
        let online_raise = support(
            engine,
            StoreIdentity::Canonical,
            3,
            2,
            vec![
                step(1, 2, 2)?,
                step(2, 3, 2)?.with_compatibility(StepCompatibility::Online),
            ],
        )?;
        let changed = assess(
            &AdmissionContext::new(online_raise, NETWORK),
            canonical(2, 1)?,
        );
        assert_refused_everywhere(
            &changed,
            ReasonCode::MigrationRequired,
            Remedy::ObtainMigrationPath,
        );
        // Every case names a missing admissible path, never only missing
        // steps, and keeps its stable code.
        for (assessment, from) in [(&assessment, 1), (&refused, 2), (&changed, 2)] {
            let disposition = assessment.disposition(AdmissionRole::Writer);
            let reason = refusal(&disposition).ok_or("the writer refuses")?;
            assert_eq!(
                reason.to_string(),
                format!(
                    "MIGRATION_REQUIRED: no admissible upgrade path from schema {from} to 3: \
                     a step is missing, or the first step would lower the store's floor or \
                     change it while online"
                )
            );
            assert!(
                reason
                    .to_string()
                    .starts_with(ReasonCode::MigrationRequired.as_str())
            );
        }
    }
    Ok(())
}

const DERIVED: [StoreIdentity; 2] = [StoreIdentity::Wallet, StoreIdentity::MaterializedViews];

#[test]
fn obsolete_rocksdb_derived_stores_rebuild_automatically_in_their_writer() -> TestResult {
    for identity in DERIVED {
        let binary = support(StoreEngine::RocksDb, identity, 2, 2, Vec::new())?;
        let context = with_every_input(AdmissionContext::new(binary, NETWORK));
        let target = header(identity, 2, 2)?;
        let obsolete = assess(&context, StoreContents::Header(header(identity, 1, 1)?));
        assert_eq!(obsolete.code(), Some(ReasonCode::RebuildRequired));
        assert_eq!(
            obsolete.decision(),
            &AdmissionDecision::Pending {
                actor: Actor::StoreWriter,
                work: SchemaWork::RebuildDerived(target),
            }
        );
        for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
            assert_eq!(
                obsolete.disposition(role),
                Disposition::Perform(SchemaWork::RebuildDerived(target)),
                "the projector or materializer rebuilds on restart without an operator"
            );
        }
        assert_eq!(
            obsolete.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::RebuildRequired)
        );
        assert!(json(&obsolete)?.contains(r#""command":null,"work":"rebuild_derived""#));

        let fenced = context.assess(
            StoreObservation::new(StoreContents::Header(target))
                .with_rebuild(RebuildState::Unfinished),
        );
        assert_eq!(
            fenced.disposition(AdmissionRole::Writer),
            Disposition::Perform(SchemaWork::RebuildDerived(target)),
            "an interrupted rebuild resumes in the writer"
        );
        assert_eq!(
            fenced.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::RebuildRequired)
        );
    }
    Ok(())
}

/// The wallet schema owner holds no canonical grants, so it only prepares
/// the schema; the projector, which reads canonical, rebuilds the data.
#[test]
fn postgres_derived_rebuild_splits_owner_schema_from_writer_data() -> TestResult {
    for identity in DERIVED {
        let binary = support(StoreEngine::Postgres, identity, 2, 2, Vec::new())?;
        assert_postgres_derived_rebuild(
            &with_every_input(AdmissionContext::new(binary.clone(), NETWORK)),
            identity,
            Actor::OwnerCommand,
        )?;
        assert_postgres_derived_rebuild(
            &with_every_input(AdmissionContext::new(binary, NETWORK).with_owner_job()),
            identity,
            Actor::OwnerJob,
        )?;
    }
    Ok(())
}

fn assert_postgres_derived_rebuild(
    context: &AdmissionContext,
    identity: StoreIdentity,
    owner: Actor,
) -> TestResult {
    let target = header(identity, 2, 2)?;
    let obsolete = assess(context, StoreContents::Header(header(identity, 1, 1)?));
    assert_eq!(
        obsolete.decision(),
        &AdmissionDecision::Pending {
            actor: owner,
            work: SchemaWork::PrepareRebuild(target),
        }
    );
    assert_eq!(
        obsolete.disposition(AdmissionRole::SchemaOwner),
        Disposition::Perform(SchemaWork::PrepareRebuild(target))
    );
    for role in [AdmissionRole::Writer, AdmissionRole::Reader] {
        assert_eq!(
            obsolete.disposition(role),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{role:?} never prepares the schema"
        );
    }
    let command = owner.command().map_or_else(
        || r#""command":null"#.to_owned(),
        |command| format!(r#""command":"{command}""#),
    );
    assert!(json(&obsolete)?.contains(&format!(
        r#""actor":"{}",{command},"work":"prepare_rebuild""#,
        if owner == Actor::OwnerJob {
            "owner_job"
        } else {
            "owner_command"
        }
    )));

    // The owner provisioned the staged generation at the target header
    // beside the READY active one; its writer has not marked it READY.
    let active = header(identity, 1, 1)?;
    let prepared = context.assess(staged_beside(active, target));
    assert_eq!(prepared.code(), Some(ReasonCode::RebuildRequired));
    assert_eq!(
        prepared.decision(),
        &AdmissionDecision::Pending {
            actor: Actor::DerivedWriter,
            work: SchemaWork::RebuildDerived(target),
        }
    );
    assert_eq!(
        prepared.disposition(AdmissionRole::Writer),
        Disposition::Perform(SchemaWork::RebuildDerived(target))
    );
    assert_eq!(
        prepared.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired),
        "no reader is admitted before the data is whole"
    );
    assert_eq!(
        prepared.disposition(AdmissionRole::SchemaOwner),
        Disposition::NoOwnerWork,
        "the owner has nothing left to do and is admitted to nothing"
    );
    assert!(json(&prepared)?.contains(concat!(
        r#""rebuild":{"state":"unfinished"}},"staged_source":null,"staged_standing":"unknown","replacement_request":null,"proposed_replacement_request":null,"outcome":"pending","#,
        r#""code":"REBUILD_REQUIRED","serving":null,"actor":"derived_writer","command":null,"#,
        r#""work":"rebuild_derived""#
    )));

    // The writer verified the staged generation and, in one guarded
    // transaction, marked it READY and switched the pointer to it.
    let rebuilt = assess(context, StoreContents::Header(target));
    for role in SERVING_ROLES {
        assert!(
            matches!(rebuilt.disposition(role), Disposition::Open(_)),
            "{role:?}"
        );
    }
    Ok(())
}

/// A binary the unfinished store's floor admits, but built for an older
/// schema, cannot write the target layout. It neither finishes nor restarts
/// the rebuild, and it keeps opening a READY store it admits.
#[test]
fn only_a_binary_built_for_the_target_finishes_an_unfinished_rebuild() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let older = support(engine, identity, 1, 1, Vec::new())?;
            let matching = support(engine, identity, 2, 1, Vec::new())?;
            let mut contexts = vec![AdmissionContext::new(older.clone(), NETWORK)];
            if engine == StoreEngine::Postgres {
                contexts.push(AdmissionContext::new(older, NETWORK).with_owner_job());
            }
            for context in &contexts {
                assert_older_binary_waits_for_the_rebuild(engine, identity, context)?;
            }

            let target = header(identity, 2, 1)?;
            let unfinished = StoreObservation::new(StoreContents::Header(target))
                .with_rebuild(RebuildState::Unfinished);
            let finishing =
                with_every_input(AdmissionContext::new(matching, NETWORK)).assess(unfinished);
            assert_eq!(
                finishing.disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::RebuildDerived(target)),
                "{engine:?} {identity:?}: the writer built for schema 2 finishes it"
            );

            let below_floor =
                AdmissionContext::new(support(engine, identity, 1, 1, Vec::new())?, NETWORK)
                    .assess(
                        StoreObservation::new(StoreContents::Header(header(identity, 2, 2)?))
                            .with_rebuild(RebuildState::Unfinished),
                    );
            assert_refused_everywhere(
                &below_floor,
                ReasonCode::StoreNewerThanBinary,
                Remedy::UseCompatibleBinary,
            );
        }
    }
    Ok(())
}

fn assert_older_binary_waits_for_the_rebuild(
    engine: StoreEngine,
    identity: StoreIdentity,
    context: &AdmissionContext,
) -> TestResult {
    let target = header(identity, 2, 1)?;
    let assessment = context.assess(
        StoreObservation::new(StoreContents::Header(target)).with_rebuild(RebuildState::Unfinished),
    );
    let (actor, actor_name) = match engine {
        StoreEngine::RocksDb => (Actor::StoreWriter, "store_writer"),
        StoreEngine::Postgres => (Actor::DerivedWriter, "derived_writer"),
    };
    let reason = RefusalReason::RebuildUnfinished {
        rebuild_schema: schema(2),
    };
    assert_eq!(
        assessment.decision(),
        &AdmissionDecision::Blocked {
            actor,
            work: SchemaWork::RebuildDerived(target),
            unmet: vec![reason.clone()],
        },
        "{engine:?} {identity:?}"
    );
    assert_eq!(assessment.code(), Some(ReasonCode::RebuildRequired));
    assert_eq!(reason.code(), ReasonCode::RebuildRequired);
    assert_eq!(reason.remedy(), Remedy::RunRebuildSchema);
    assert_eq!(
        assessment.disposition(AdmissionRole::Writer),
        Disposition::Refuse(reason.clone()),
        "the older writer never writes the staged store"
    );
    assert_eq!(
        assessment.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired)
    );
    match (engine, assessment.disposition(AdmissionRole::SchemaOwner)) {
        (StoreEngine::RocksDb, Disposition::Refuse(refused)) => assert_eq!(refused, reason),
        (StoreEngine::Postgres, Disposition::NoOwnerWork) => {}
        (_, other) => return Err(format!("{engine:?} schema owner: {other:?}")),
    }
    assert_eq!(
        assessment.disposition(AdmissionRole::Inspector),
        Disposition::Report
    );
    let document = json(&assessment)?;
    assert!(
        document.contains(&format!(
            concat!(
                r#""outcome":"blocked","code":"REBUILD_REQUIRED","serving":null,"actor":"{}","#,
                r#""command":null,"work":"rebuild_derived","#,
                r#""target":{{"schema":2,"compat_floor":1}},"plan":null,"#,
                r#""rebuild_requirements":{{"space_bytes":null,"required_inputs":["canonical_store"]}},"#,
                r#""unmet":[{{"code":"REBUILD_REQUIRED","remedy":"run_rebuild_schema","#,
                r#""rebuild_schema":2}}],"remedy":"run_rebuild_schema","#,
                r#""refusal":{{"rebuild_schema":2}}"#
            ),
            actor_name
        )),
        "{document}"
    );

    // The same binary keeps opening READY stores it admits.
    for ready in [header(identity, 1, 1)?, target] {
        let open = context.assess(StoreObservation::new(StoreContents::Header(ready)));
        for role in SERVING_ROLES {
            assert!(
                matches!(open.disposition(role), Disposition::Open(_)),
                "{engine:?} {role:?} {ready:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn derived_stores_admit_a_journal_only_as_an_unfinished_step() -> TestResult {
    let testnet = |identity| {
        StoreHeader::new(identity, Network::ZcashTestnet, schema(2), schema(2))
            .ok_or_else(|| "invalid header".to_owned())
    };
    for engine in ENGINES {
        for identity in DERIVED {
            let context = with_every_input(AdmissionContext::new(
                support(engine, identity, 2, 2, vec![step(1, 2, 2)?])?,
                NETWORK,
            ));
            let (source, recorded) = (header(identity, 1, 1)?, journal(1, 2, 2)?);
            let label = format!("{engine:?} {identity:?}");

            // The step this binary declares continues where it stopped.
            let resumed = context.assess(journaled(StoreContents::Header(source), recorded));
            let actor = match engine {
                StoreEngine::RocksDb => AdmissionRole::Writer,
                StoreEngine::Postgres => AdmissionRole::SchemaOwner,
            };
            let plan = performed_plan(resumed.disposition(actor))?;
            assert_eq!(plan.resumes(), Some(recorded), "{label}");
            assert_eq!(
                resumed.disposition(AdmissionRole::Reader),
                Disposition::Wait(ReasonCode::MigrationInProgress),
                "{label}"
            );

            // A journal the header does not continue, or one that cannot be
            // read, stops every role with the journal's own recovery.
            for (observation, remedy) in [
                (
                    journaled(StoreContents::Header(header(identity, 2, 2)?), recorded),
                    Remedy::RecoverJournal,
                ),
                (
                    StoreObservation::new(StoreContents::Header(source))
                        .with_journal(JournalState::Unreadable),
                    Remedy::RecoverJournal,
                ),
            ] {
                assert_refused_everywhere(
                    &context.assess(observation),
                    ReasonCode::MigrationInProgress,
                    remedy,
                );
            }

            // No step runs on a generation that is still being built, or
            // beside a staged one, so a journal there belongs to nothing.
            let building = StoreObservation::from(
                unfinished(source).with_journal(JournalState::Recorded(recorded)),
            );
            let beside_a_stage = journaled(StoreContents::Header(source), recorded)
                .with_staged_generation(unfinished(header(identity, 2, 2)?));
            for observation in [building, beside_a_stage] {
                let assessment = context.assess(observation);
                assert_eq!(
                    assessment.decision(),
                    &AdmissionDecision::Refused(RefusalReason::RebuildRequired {
                        cause: RebuildCause::UnexpectedJournal
                    }),
                    "{label} {observation:?}"
                );
                assert_refused_everywhere(
                    &assessment,
                    ReasonCode::RebuildRequired,
                    Remedy::RebuildOnFreshPath,
                );
            }

            for found in [JournalState::Recorded(recorded), JournalState::Unreadable] {
                let elsewhere = context.assess(
                    StoreObservation::new(StoreContents::Header(testnet(identity)?))
                        .with_journal(found),
                );
                assert_refused_everywhere(
                    &elsewhere,
                    ReasonCode::ChainEpochNetworkMismatch,
                    Remedy::CheckStorePath,
                );
            }
        }
    }
    Ok(())
}

#[test]
fn a_canonical_store_refuses_an_unfinished_rebuild() -> TestResult {
    for engine in ENGINES {
        let canonical_context = AdmissionContext::new(canonical_v3(engine)?, NETWORK);
        for contents in [canonical(3, 3)?, StoreContents::Empty] {
            let fenced = canonical_context
                .assess(StoreObservation::new(contents).with_rebuild(RebuildState::Unfinished));
            assert_eq!(
                fenced.decision(),
                &AdmissionDecision::Refused(RefusalReason::RebuildRequired {
                    cause: RebuildCause::UnexpectedRebuild
                })
            );
        }
    }
    Ok(())
}

#[test]
fn an_older_ready_derived_store_is_upgraded_by_a_declared_step() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let label = format!("{engine:?} {identity:?}");
            let older = header(identity, 1, 1)?;
            let stepping = with_every_input(AdmissionContext::new(
                support(engine, identity, 2, 2, vec![step(1, 2, 2)?])?,
                NETWORK,
            ));
            let assessment = stepping.assess(StoreObservation::new(StoreContents::Header(older)));
            let (actor, waiting) = match engine {
                StoreEngine::RocksDb => (AdmissionRole::Writer, AdmissionRole::Reader),
                StoreEngine::Postgres => (AdmissionRole::SchemaOwner, AdmissionRole::Writer),
            };
            let plan = performed_plan(assessment.disposition(actor))?;
            assert_eq!((plan.source(), plan.resumes()), (older, None), "{label}");
            assert_eq!(plan.target_schema(), schema(2), "{label}");
            for role in [waiting, AdmissionRole::Reader] {
                assert_eq!(
                    assessment.disposition(role),
                    Disposition::Wait(ReasonCode::MigrationRequired),
                    "{label} {role:?}"
                );
            }

            // A generation that a trigger retires gets a fresh one, so no
            // step runs on it. A generation that never finished its build
            // holds nothing a step could keep, and a binary with no step
            // from the stored schema has no way to keep the data either.
            // All three rebuild.
            let rebuilding = [
                (
                    stepping.clone(),
                    StoreObservation::new(StoreContents::Header(older))
                        .with_rebuild_trigger(RebuildTrigger::SourceCursorExpired),
                ),
                (stepping, StoreObservation::from(unfinished(older))),
                (
                    derived_context(engine, identity, 2, 2)?,
                    StoreObservation::new(StoreContents::Header(older)),
                ),
            ];
            for (context, observation) in rebuilding {
                assert_eq!(
                    context.assess(observation).code(),
                    Some(ReasonCode::RebuildRequired),
                    "{label} {observation:?}"
                );
            }
        }
    }
    Ok(())
}

/// Every context that could act on a store of `identity` built for schema 2.
fn contexts_at_schema_two(
    engine: StoreEngine,
    identity: StoreIdentity,
) -> TestResult<Vec<AdmissionContext>> {
    let binary = if identity == StoreIdentity::Canonical {
        support(engine, identity, 2, 1, vec![step(1, 2, 1)?])?
    } else {
        support(engine, identity, 2, 1, Vec::new())?
    };
    let mut contexts = vec![AdmissionContext::new(binary.clone(), NETWORK)];
    if engine == StoreEngine::Postgres {
        contexts.push(AdmissionContext::new(binary, NETWORK).with_owner_job());
    }
    Ok(contexts)
}

/// An undecodable readiness record is never resumed as unfinished.
///
/// Every acting or waiting role refuses before any schema comparison or
/// work, and inspection reports the refusal.
#[test]
fn unreadable_readiness_is_refused_at_every_schema() -> TestResult {
    let unreadable = RebuildCause::UnreadableReadiness;
    for engine in ENGINES {
        for identity in [StoreIdentity::Canonical, DERIVED[0], DERIVED[1]] {
            for context in contexts_at_schema_two(engine, identity)? {
                let mut observations = vec![StoreObservation::new(StoreContents::Empty)];
                // Older than the binary (B > S), exactly B, and newer but
                // admitted by the floor; with and without a journal.
                for (store, floor) in [(1, 1), (2, 1), (3, 1)] {
                    let found = StoreObservation::new(StoreContents::Header(header(
                        identity, store, floor,
                    )?));
                    observations.push(found);
                    observations.push(found.with_journal(JournalState::Unreadable));
                    observations
                        .push(found.with_journal(JournalState::Recorded(journal(1, 2, 1)?)));
                }
                for observation in observations {
                    let assessment =
                        context.assess(observation.with_rebuild(RebuildState::Unreadable));
                    assert_eq!(
                        assessment.decision(),
                        &AdmissionDecision::Refused(RefusalReason::RebuildRequired {
                            cause: unreadable
                        }),
                        "{engine:?} {identity:?} {observation:?}"
                    );
                    assert_refused_everywhere(
                        &assessment,
                        ReasonCode::RebuildRequired,
                        Remedy::RebuildOnFreshPath,
                    );
                    let document = json(&assessment)?;
                    assert!(
                        document.contains(
                            r#""rebuild":{"state":"unreadable"},"rebuild_trigger":null,"staged":null,"staged_source":null,"staged_standing":null,"replacement_request":null,"proposed_replacement_request":null,"outcome":"refused""#
                        ),
                        "{document}"
                    );
                    assert!(
                        document.contains(concat!(
                            r#""remedy":"rebuild_on_fresh_path","#,
                            r#""refusal":{"cause":{"kind":"unreadable_readiness"}}"#
                        )),
                        "{document}"
                    );
                }

                let elsewhere = context.assess(
                    StoreObservation::new(StoreContents::Header(
                        StoreHeader::new(identity, Network::ZcashTestnet, schema(2), schema(1))
                            .ok_or_else(|| "invalid header".to_owned())?,
                    ))
                    .with_rebuild(RebuildState::Unreadable),
                );
                assert_refused_everywhere(
                    &elsewhere,
                    ReasonCode::ChainEpochNetworkMismatch,
                    Remedy::CheckStorePath,
                );
            }
        }
    }
    Ok(())
}

/// An unfinished generation older than the binary is stale.
///
/// The newer binary never resumes it; it starts its own rebuild at its own
/// header beside it, which on PostgreSQL the owner stages.
#[test]
fn a_newer_binary_replaces_a_stale_unfinished_generation() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            let target = header(identity, 2, 2)?;
            let stale = StoreObservation::new(StoreContents::Header(header(identity, 1, 1)?))
                .with_rebuild(RebuildState::Unfinished);
            let assessment = with_every_input(AdmissionContext::new(binary, NETWORK)).assess(stale);
            let (actor, work) = match engine {
                StoreEngine::RocksDb => (Actor::StoreWriter, SchemaWork::RebuildDerived(target)),
                StoreEngine::Postgres => (Actor::OwnerCommand, SchemaWork::PrepareRebuild(target)),
            };
            assert_eq!(
                assessment.decision(),
                &AdmissionDecision::Pending {
                    actor,
                    work: work.clone(),
                },
                "{engine:?} {identity:?}"
            );
            assert_eq!(
                assessment.disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(work),
                "{engine:?} {identity:?}: the unfinished schema-1 generation is never resumed"
            );
            assert_eq!(
                assessment.disposition(AdmissionRole::Reader),
                Disposition::Wait(ReasonCode::RebuildRequired)
            );
            assert_eq!(
                assessment.disposition(AdmissionRole::Inspector),
                Disposition::Report
            );
        }
    }
    Ok(())
}

/// The roles that perform an engine's canonical schema work.
fn acting_roles(engine: StoreEngine) -> &'static [AdmissionRole] {
    match engine {
        StoreEngine::RocksDb => &[AdmissionRole::Writer, AdmissionRole::SchemaOwner],
        StoreEngine::Postgres => &[AdmissionRole::SchemaOwner],
    }
}

fn blocked_unmet(assessment: &SchemaAssessment) -> TestResult<Vec<RefusalReason>> {
    let AdmissionDecision::Blocked {
        work: SchemaWork::Upgrade(plan),
        unmet,
        ..
    } = assessment.decision()
    else {
        return Err(format!(
            "expected a blocked upgrade, got {:?}",
            assessment.decision()
        ));
    };
    assert_eq!(plan.steps().len(), 2, "the blocked plan is kept whole");
    Ok(unmet.clone())
}

/// Only the actor's own space and inputs matter. Readers, a PostgreSQL
/// writer, and inspection never refuse on them, and the status document
/// keeps the plan without offering a command it cannot run.
#[test]
fn local_shortfalls_block_only_the_actor_and_keep_the_plan() -> TestResult {
    let steps = vec![
        step(1, 2, 1)?
            .requiring(RequiredInput::Node)
            .with_space_bytes(Estimate::AtMost(600)),
        step(2, 3, 3)?.with_space_bytes(Estimate::AtMost(400)),
    ];
    let older = canonical(1, 1)?;
    for engine in ENGINES {
        let binary = support(engine, StoreIdentity::Canonical, 3, 3, steps.clone())?;
        let mut contexts = vec![AdmissionContext::new(binary.clone(), NETWORK)];
        if engine == StoreEngine::Postgres {
            contexts.push(AdmissionContext::new(binary, NETWORK).with_owner_job());
        }
        for base in &contexts {
            let fresh = StoreObservation::new(older);
            let resume = journaled(older, journal(1, 2, 1)?);
            assert_shortfalls_block_only_the_actor(
                engine,
                base,
                &fresh,
                (ReasonCode::MigrationRequired, "upgrade"),
            )?;
            assert_shortfalls_block_only_the_actor(
                engine,
                base,
                &resume,
                (ReasonCode::MigrationInProgress, "resume"),
            )?;
        }
    }
    Ok(())
}

fn assert_shortfalls_block_only_the_actor(
    engine: StoreEngine,
    base: &AdmissionContext,
    observation: &StoreObservation,
    (code, work): (ReasonCode, &str),
) -> TestResult {
    let observation = *observation;
    let missing_node = RefusalReason::UpgradeInputMissing {
        missing: vec![RequiredInput::Node],
    };
    let short = RefusalReason::InsufficientSpace {
        required_bytes: 1_000,
        available_bytes: 999,
    };
    let both = base
        .clone()
        .with_available_inputs([])
        .with_free_bytes(999)
        .assess(observation);
    assert_eq!(both.code(), Some(code), "the store's code is unchanged");
    assert_eq!(
        blocked_unmet(&both)?,
        vec![missing_node.clone(), short.clone()]
    );
    for role in SERVING_ROLES {
        let expected = if acting_roles(engine).contains(&role) {
            Disposition::Refuse(missing_node.clone())
        } else {
            Disposition::Wait(code)
        };
        assert_eq!(both.disposition(role), expected, "{engine:?} {role:?}");
    }
    assert_eq!(
        both.disposition(AdmissionRole::Inspector),
        Disposition::Report
    );
    let document = json(&both)?;
    let work_fragment = format!(r#""work":"{work}""#);
    for fragment in [
        r#""outcome":"blocked""#,
        r#""command":null"#,
        work_fragment.as_str(),
        r#""target":{"schema":3,"compat_floor":3}"#,
        r#""plan":{"steps":[{"from":1"#,
        concat!(
            r#""unmet":[{"code":"UPGRADE_INPUT_MISSING","remedy":"provide_inputs","#,
            r#""missing":["node"]},{"code":"INSUFFICIENT_SPACE","#,
            r#""remedy":"free_space","required_bytes":1000,"available_bytes":999}],"#,
            r#""remedy":"provide_inputs","refusal":{"missing":["node"]}}"#
        ),
    ] {
        assert!(document.contains(fragment), "{fragment} in {document}");
    }

    let space_only = base
        .clone()
        .with_available_inputs([RequiredInput::Node])
        .with_free_bytes(999)
        .assess(observation);
    assert_eq!(blocked_unmet(&space_only)?, vec![short.clone()]);
    for role in acting_roles(engine) {
        assert_eq!(
            space_only.disposition(*role),
            Disposition::Refuse(short.clone())
        );
    }
    assert_eq!(
        space_only.disposition(AdmissionRole::Reader),
        Disposition::Wait(code)
    );

    let ready = base
        .clone()
        .with_available_inputs([RequiredInput::Node])
        .with_free_bytes(1_000)
        .assess(observation);
    for role in acting_roles(engine) {
        let plan = performed_plan(ready.disposition(*role))?;
        assert_eq!(plan.space_bytes(), Estimate::AtMost(1_000));
        assert_eq!(plan.required_inputs(), vec![RequiredInput::Node]);
    }

    assert_unobserved_inputs_are_checked(engine, base, &observation, code)
}

/// Unobserved inputs and unmeasured space: the plan stays pending and
/// reported, and the actor checks the node before it performs anything.
fn assert_unobserved_inputs_are_checked(
    engine: StoreEngine,
    base: &AdmissionContext,
    observation: &StoreObservation,
    code: ReasonCode,
) -> TestResult {
    let observation = *observation;
    let unobserved = base.assess(observation);
    for role in acting_roles(engine) {
        assert_eq!(
            unobserved.disposition(*role),
            Disposition::CheckInputs(vec![RequiredInput::Node])
        );
    }
    assert_eq!(
        unobserved.disposition(AdmissionRole::Reader),
        Disposition::Wait(code)
    );
    let document = json(&unobserved)?;
    assert!(
        document.contains(r#""outcome":"pending""#) && document.contains(r#""unmet":null"#),
        "{document}"
    );
    Ok(())
}

#[test]
fn a_matching_journal_resumes_and_rechecks_the_remaining_path() -> TestResult {
    let steps = vec![
        step(1, 2, 1)?.requiring(RequiredInput::Node),
        step(2, 3, 3)?.with_space_bytes(Estimate::AtMost(10)),
    ];
    for engine in ENGINES {
        let binary = support(engine, StoreIdentity::Canonical, 3, 3, steps.clone())?;
        let recorded = journal(2, 3, 3)?.with_progress(StepProgress::new(4, 9).ok_or("progress")?);
        let observation = journaled(canonical(2, 1)?, recorded);
        let assessment = AdmissionContext::new(binary.clone(), NETWORK)
            .with_available_inputs([])
            .assess(observation);
        assert_eq!(assessment.code(), Some(ReasonCode::MigrationInProgress));
        let actor = match engine {
            StoreEngine::RocksDb => AdmissionRole::Writer,
            StoreEngine::Postgres => AdmissionRole::SchemaOwner,
        };
        let plan = performed_plan(assessment.disposition(actor))?;
        assert_eq!(plan.resumes(), Some(recorded));
        assert_eq!(
            plan.steps().len(),
            1,
            "only the recorded step remains, so the node is not needed"
        );
        assert_eq!(
            assessment.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::MigrationInProgress)
        );
        let short = AdmissionContext::new(binary, NETWORK)
            .with_free_bytes(9)
            .assess(observation);
        assert_eq!(
            short.disposition(actor),
            Disposition::Refuse(RefusalReason::InsufficientSpace {
                required_bytes: 10,
                available_bytes: 9
            })
        );
        assert_eq!(
            short.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::MigrationInProgress)
        );
    }
    Ok(())
}

#[test]
fn a_mismatched_or_unreadable_journal_stops_with_its_recovery() -> TestResult {
    let context = AdmissionContext::new(canonical_v3(StoreEngine::RocksDb)?, NETWORK);
    let store = canonical(2, 1)?;
    let foreign_checksum = MigrationJournal::new(schema(2), schema(3), schema(3), checksum(0xee))
        .ok_or("invalid journal")?;
    let cases = [
        (
            journaled(store, foreign_checksum),
            JournalConflict::StepMismatch,
            Remedy::ResolveRecordedStep,
        ),
        (
            journaled(store, journal(2, 3, 2)?),
            JournalConflict::StepMismatch,
            Remedy::ResolveRecordedStep,
        ),
        (
            journaled(store, journal(2, 4, 3)?),
            JournalConflict::NotAdjacent,
            Remedy::RecoverJournal,
        ),
        (
            journaled(store, journal(1, 2, 1)?),
            JournalConflict::InconsistentWithHeader,
            Remedy::RecoverJournal,
        ),
        (
            journaled(canonical(2, 2)?, journal(2, 3, 1)?),
            JournalConflict::InconsistentWithHeader,
            Remedy::RecoverJournal,
        ),
        (
            StoreObservation::new(store).with_journal(JournalState::Unreadable),
            JournalConflict::Unreadable,
            Remedy::RecoverJournal,
        ),
    ];
    for (observation, cause, remedy) in cases {
        let assessment = context.assess(observation);
        assert_refused_everywhere(&assessment, ReasonCode::MigrationInProgress, remedy);
        assert!(
            matches!(
                assessment.decision(),
                AdmissionDecision::Refused(RefusalReason::MigrationInProgress { cause: found, .. }) if *found == cause
            ),
            "{cause:?}"
        );
    }
    Ok(())
}

#[test]
fn an_older_binary_never_passes_an_unfinished_step() -> TestResult {
    for engine in ENGINES {
        // A schema 2 binary that knows no step from 3, on a store it admits.
        let binary = support(engine, StoreIdentity::Canonical, 2, 1, vec![step(1, 2, 1)?])?;
        let context = AdmissionContext::new(binary, NETWORK);
        let store = canonical(3, 2)?;

        let compatible = context.assess(journaled(store, journal(3, 4, 2)?));
        assert_eq!(compatible.code(), Some(ReasonCode::MigrationInProgress));
        let actor = match engine {
            StoreEngine::RocksDb => AdmissionRole::Writer,
            StoreEngine::Postgres => AdmissionRole::SchemaOwner,
        };
        let refused = compatible.disposition(actor);
        assert_eq!(
            refusal(&refused).map(RefusalReason::remedy),
            Some(Remedy::ResolveRecordedStep)
        );
        assert_eq!(
            compatible.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::MigrationInProgress)
        );
        if engine == StoreEngine::Postgres {
            assert_eq!(
                compatible.disposition(AdmissionRole::Writer),
                Disposition::Wait(ReasonCode::MigrationInProgress)
            );
        }
        // Without an owner job the document still offers no command: this
        // binary cannot run the step, and the remedy matches the refusal.
        let document = json(&compatible)?;
        let actor_name = match engine {
            StoreEngine::RocksDb => "store_writer",
            StoreEngine::Postgres => "owner_command",
        };
        let expected = format!(
            concat!(
                r#""outcome":"blocked","code":"MIGRATION_IN_PROGRESS","serving":null,"actor":"{}","#,
                r#""command":null,"work":"finish_recorded_step","#,
                r#""target":{{"schema":4,"compat_floor":2}},"plan":null,"rebuild_requirements":null,"unmet":null,"#,
                r#""remedy":"resolve_recorded_step","refusal":{{"cause":"unknown_step","#,
                r#""journal":{{"from":3,"to":4,"compat_floor":2,"checksum":"#
            ),
            actor_name
        );
        assert!(document.contains(&expected), "{document}");
        assert_eq!(
            refused,
            Disposition::Refuse(RefusalReason::MigrationInProgress {
                cause: JournalConflict::UnknownStep,
                journal: Some(journal(3, 4, 2)?),
            })
        );

        // The step raises the floor above this binary, so nobody here waits.
        let raising = context.assess(journaled(store, journal(3, 4, 4)?));
        assert_refused_everywhere(
            &raising,
            ReasonCode::StoreNewerThanBinary,
            Remedy::UseCompatibleBinary,
        );
        // The header already excludes this binary.
        let excluded = context.assess(journaled(canonical(3, 3)?, journal(3, 4, 3)?));
        assert_refused_everywhere(
            &excluded,
            ReasonCode::StoreNewerThanBinary,
            Remedy::UseCompatibleBinary,
        );
    }
    // A newer binary without the recorded step cannot finish it.
    let newer = support(
        StoreEngine::RocksDb,
        StoreIdentity::Canonical,
        5,
        5,
        vec![step(4, 5, 5)?],
    )?;
    let assessment = AdmissionContext::new(newer, NETWORK)
        .assess(journaled(canonical(3, 3)?, journal(3, 4, 3)?));
    assert_refused_everywhere(
        &assessment,
        ReasonCode::MigrationInProgress,
        Remedy::ResolveRecordedStep,
    );
    Ok(())
}

#[test]
fn the_four_admission_refusals_hold_on_both_engines() -> TestResult {
    for engine in ENGINES {
        let context = AdmissionContext::new(
            support(engine, StoreIdentity::Canonical, 2, 1, Vec::new())?,
            NETWORK,
        );
        for (observation, code) in [
            (
                StoreObservation::new(canonical(1, 1)?),
                ReasonCode::MigrationRequired,
            ),
            (
                StoreObservation::new(StoreContents::Unrecognized),
                ReasonCode::RebuildRequired,
            ),
            (
                StoreObservation::new(canonical(4, 3)?),
                ReasonCode::StoreNewerThanBinary,
            ),
            (
                StoreObservation::new(canonical(2, 1)?).with_journal(JournalState::Unreadable),
                ReasonCode::MigrationInProgress,
            ),
        ] {
            let assessment = context.assess(observation);
            assert_eq!(assessment.code(), Some(code), "{engine:?}");
            for role in SERVING_ROLES {
                assert_eq!(
                    refusal(&assessment.disposition(role)).map(RefusalReason::code),
                    Some(code),
                    "{engine:?} {role:?}"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn reason_codes_serialize_as_their_stable_strings() -> TestResult {
    for code in [
        ReasonCode::StoreUninitialized,
        ReasonCode::MigrationRequired,
        ReasonCode::MigrationInProgress,
        ReasonCode::RebuildRequired,
        ReasonCode::StoreIdentityMismatch,
        ReasonCode::ChainEpochNetworkMismatch,
        ReasonCode::StoreNewerThanBinary,
        ReasonCode::InsufficientSpace,
        ReasonCode::UpgradeInputMissing,
    ] {
        let serialized = serde_json::to_string(&code).map_err(|error| error.to_string())?;
        assert_eq!(serialized, format!("\"{code}\""));
    }
    Ok(())
}

const FROZEN_V1_STORE: &str = concat!(
    r#""store":{"state":"header","identity":"canonical","network":"zcash-regtest","#,
    r#""schema":1,"compat_floor":1},"journal":{"state":"absent"},"#,
    r#""rebuild":{"state":"absent"},"rebuild_trigger":null,"staged":null,"staged_source":null,"staged_standing":null,"replacement_request":null,"proposed_replacement_request":null,"#
);

#[test]
fn status_documents_have_one_key_per_field_and_stable_text() -> TestResult {
    let sized = vec![
        step(1, 2, 1)?
            .requiring(RequiredInput::Node)
            .with_space_bytes(Estimate::AtMost(4096)),
    ];
    let rocksdb = AdmissionContext::new(
        support(StoreEngine::RocksDb, StoreIdentity::Canonical, 2, 1, sized)?,
        NETWORK,
    );
    let rocksdb_prefix = concat!(
        r#"{"engine":"rocksdb","identity":"canonical","network":"zcash-regtest","#,
        r#""binary_schema":2,"#
    );

    let upgrade = json(&assess(&rocksdb, canonical(1, 1)?))?;
    let expected = [
        rocksdb_prefix,
        FROZEN_V1_STORE,
        r#""outcome":"pending","code":"MIGRATION_REQUIRED","serving":null,"actor":"store_writer","#,
        r#""command":null,"work":"upgrade","target":{"schema":2,"compat_floor":1},"#,
        r#""plan":{"steps":[{"from":1,"to":2,"compat_floor":1,"checksum":""#,
        "0202020202020202020202020202020202020202020202020202020202020202",
        r#"","compatibility":"blocking","space_bytes":4096,"duration_seconds":null,"required_inputs":["node"]}],"#,
        r#""space_bytes":4096,"downtime_seconds":null,"required_inputs":["node"]},"#,
        r#""rebuild_requirements":null,"unmet":null,"remedy":null,"refusal":null}"#,
    ]
    .concat();
    assert_eq!(upgrade, expected);

    let owner = json(&assess(
        &AdmissionContext::new(canonical_v3(StoreEngine::Postgres)?, NETWORK),
        StoreContents::Empty,
    ))?;
    let expected = concat!(
        r#"{"engine":"postgres","identity":"canonical","network":"zcash-regtest","#,
        r#""binary_schema":3,"store":{"state":"empty"},"journal":{"state":"absent"},"#,
        r#""rebuild":{"state":"absent"},"rebuild_trigger":null,"staged":null,"staged_source":null,"staged_standing":null,"replacement_request":null,"proposed_replacement_request":null,"outcome":"pending","#,
        r#""code":"STORE_UNINITIALIZED","#,
        r#""serving":null,"actor":"owner_command","command":"zinder migrate apply","work":"initialize","#,
        r#""target":{"schema":3,"compat_floor":3},"plan":null,"rebuild_requirements":null,"unmet":null,"remedy":null,"#,
        r#""refusal":null}"#
    );
    assert_eq!(owner, expected);

    let short = json(&assess(
        &rocksdb.clone().with_free_bytes(1),
        canonical(1, 1)?,
    ))?;
    let expected = [
        rocksdb_prefix,
        FROZEN_V1_STORE,
        r#""outcome":"blocked","code":"MIGRATION_REQUIRED","serving":null,"actor":"store_writer","#,
        r#""command":null,"work":"upgrade","target":{"schema":2,"compat_floor":1},"#,
        r#""plan":{"steps":[{"from":1,"to":2,"compat_floor":1,"checksum":""#,
        "0202020202020202020202020202020202020202020202020202020202020202",
        r#"","compatibility":"blocking","space_bytes":4096,"duration_seconds":null,"required_inputs":["node"]}],"#,
        r#""space_bytes":4096,"downtime_seconds":null,"required_inputs":["node"]},"#,
        r#""rebuild_requirements":null,"unmet":[{"code":"INSUFFICIENT_SPACE","remedy":"free_space","#,
        r#""required_bytes":4096,"available_bytes":1}],"remedy":"free_space","#,
        r#""refusal":{"required_bytes":4096,"available_bytes":1}}"#,
    ]
    .concat();
    assert_eq!(short, expected);

    let damaged = json(&assess(
        &rocksdb,
        StoreContents::InvalidHeader {
            defect: HeaderDefect::Length { found: 3 },
        },
    ))?;
    let expected = [
        rocksdb_prefix,
        r#""store":{"state":"invalid_header","defect":{"kind":"length","found":3}},"#,
        r#""journal":{"state":"absent"},"rebuild":{"state":"absent"},"rebuild_trigger":null,"staged":null,"staged_source":null,"staged_standing":null,"replacement_request":null,"proposed_replacement_request":null,"#,
        r#""outcome":"refused","#,
        r#""code":"REBUILD_REQUIRED","serving":null,"actor":null,"command":null,"work":null,"target":null,"#,
        r#""plan":null,"rebuild_requirements":null,"unmet":null,"#,
        r#""remedy":"rebuild_on_fresh_path","#,
        r#""refusal":{"cause":{"kind":"invalid_header","defect":{"kind":"length","found":3}}}}"#,
    ]
    .concat();
    assert_eq!(damaged, expected);
    Ok(())
}

/// The PostgreSQL contexts carry an owner job or not; `RocksDB` has none.
/// Each observed that it has every input.
fn engine_contexts(binary: &SchemaSupport, engine: StoreEngine) -> Vec<AdmissionContext> {
    let mut contexts = vec![with_every_input(AdmissionContext::new(
        binary.clone(),
        NETWORK,
    ))];
    if engine == StoreEngine::Postgres {
        contexts.push(with_every_input(
            AdmissionContext::new(binary.clone(), NETWORK).with_owner_job(),
        ));
    }
    contexts
}

/// A declared step names the schema right after its source.
///
/// A chain therefore never skips a schema. A persisted journal that skips one is still
/// described, because admission must refuse it with a recovery remedy.
#[test]
fn steps_never_skip_a_schema_and_skipping_journals_are_refused() -> TestResult {
    assert_eq!(
        MigrationStep::new(schema(1), schema(3), schema(1), checksum(3)),
        None
    );
    assert_eq!(
        MigrationStep::new(schema(u16::MAX), schema(u16::MAX), schema(1), checksum(0)),
        None,
        "the last schema has no successor"
    );
    assert!(
        MigrationStep::new(
            schema(u16::MAX - 1),
            schema(u16::MAX),
            schema(1),
            checksum(0)
        )
        .is_some()
    );
    let skipping = journal(1, 3, 1)?;
    for engine in ENGINES {
        let binary = support(engine, StoreIdentity::Canonical, 3, 3, canonical_steps()?)?;
        for context in engine_contexts(&binary, engine) {
            let assessment = context.assess(journaled(canonical(1, 1)?, skipping));
            assert_eq!(
                assessment.decision(),
                &AdmissionDecision::Refused(RefusalReason::MigrationInProgress {
                    cause: JournalConflict::NotAdjacent,
                    journal: Some(skipping),
                }),
                "{engine:?}"
            );
            assert_refused_everywhere(
                &assessment,
                ReasonCode::MigrationInProgress,
                Remedy::RecoverJournal,
            );
            let document = json(&assessment)?;
            assert!(
                document
                    .contains(r#""remedy":"recover_journal","refusal":{"cause":"not_adjacent","#),
                "{document}"
            );
        }
    }
    Ok(())
}

/// A step whose space nobody measured leaves the plan's total unknown, but
/// never hides a measured shortfall, whether the plan starts or resumes.
#[test]
fn an_unmeasured_step_never_hides_a_measured_shortfall() -> TestResult {
    let steps = vec![
        step(1, 2, 1)?.with_space_bytes(Estimate::AtMost(600)),
        step(2, 3, 3)?,
    ];
    let short = RefusalReason::InsufficientSpace {
        required_bytes: 600,
        available_bytes: 599,
    };
    for engine in ENGINES {
        let binary = support(engine, StoreIdentity::Canonical, 3, 3, steps.clone())?;
        for context in engine_contexts(&binary, engine) {
            for (observation, code) in [
                (
                    StoreObservation::new(canonical(1, 1)?),
                    ReasonCode::MigrationRequired,
                ),
                (
                    journaled(canonical(1, 1)?, journal(1, 2, 1)?),
                    ReasonCode::MigrationInProgress,
                ),
            ] {
                let blocked = context.clone().with_free_bytes(599).assess(observation);
                assert_eq!(blocked_unmet(&blocked)?, vec![short.clone()], "{engine:?}");
                for role in SERVING_ROLES {
                    let expected = if acting_roles(engine).contains(&role) {
                        Disposition::Refuse(short.clone())
                    } else {
                        Disposition::Wait(code)
                    };
                    assert_eq!(blocked.disposition(role), expected, "{engine:?} {role:?}");
                }
                let document = json(&blocked)?;
                for fragment in [
                    r#""space_bytes":null,"downtime_seconds":null,"required_inputs":[]},"#,
                    r#""unmet":[{"code":"INSUFFICIENT_SPACE","remedy":"free_space","#,
                    r#""refusal":{"required_bytes":600,"available_bytes":599}}"#,
                ] {
                    assert!(document.contains(fragment), "{fragment} in {document}");
                }

                let enough = context.clone().with_free_bytes(600).assess(observation);
                for role in acting_roles(engine) {
                    let plan = performed_plan(enough.disposition(*role))?;
                    assert_eq!(
                        plan.space_bytes(),
                        Estimate::Unknown,
                        "the total stays unknown"
                    );
                }
            }
            // Only the unmeasured step remains, so nothing measured binds.
            let remaining = context
                .with_free_bytes(0)
                .assess(journaled(canonical(2, 1)?, journal(2, 3, 3)?));
            for role in acting_roles(engine) {
                performed_plan(remaining.disposition(*role))?;
            }
        }
    }
    Ok(())
}

/// Measured space that sums past `u64::MAX` still exceeds any free space.
#[test]
fn measured_space_beyond_u64_still_blocks_the_actor() -> TestResult {
    let steps = vec![
        step(1, 2, 1)?.with_space_bytes(Estimate::AtMost(u64::MAX)),
        step(2, 3, 3)?.with_space_bytes(Estimate::AtMost(1)),
    ];
    for engine in ENGINES {
        let binary = support(engine, StoreIdentity::Canonical, 3, 3, steps.clone())?;
        let assessment = AdmissionContext::new(binary, NETWORK)
            .with_free_bytes(u64::MAX)
            .assess(StoreObservation::new(canonical(1, 1)?));
        assert_eq!(
            blocked_unmet(&assessment)?,
            vec![RefusalReason::InsufficientSpace {
                required_bytes: u64::MAX,
                available_bytes: u64::MAX,
            }],
            "{engine:?}"
        );
    }
    Ok(())
}

/// A plan's reported space past `u64::MAX` is unknown, never saturated.
///
/// A sum of upper bounds that exceeds `u64::MAX` cannot be reported as a
/// bound, so the plan and the status document report it as unknown, while
/// a sum of exactly `u64::MAX` stays measured. The actor's reservation is
/// exact either way.
#[test]
fn plan_space_past_u64_is_unknown_and_still_reserved_exactly() -> TestResult {
    for (last_step_bytes, reported, document_space) in [
        (
            0,
            Estimate::AtMost(u64::MAX),
            r#""space_bytes":18446744073709551615,"#,
        ),
        (1, Estimate::Unknown, r#""space_bytes":null,"#),
    ] {
        let steps = vec![
            step(1, 2, 1)?.with_space_bytes(Estimate::AtMost(u64::MAX)),
            step(2, 3, 3)?.with_space_bytes(Estimate::AtMost(last_step_bytes)),
        ];
        for engine in ENGINES {
            let label = format!("{engine:?} +{last_step_bytes}");
            let binary = support(engine, StoreIdentity::Canonical, 3, 3, steps.clone())?;
            let context = with_every_input(AdmissionContext::new(binary, NETWORK));
            let assessment = context.assess(StoreObservation::new(canonical(1, 1)?));
            let AdmissionDecision::Pending {
                work: SchemaWork::Upgrade(plan),
                ..
            } = assessment.decision()
            else {
                return Err(format!("{label}: expected a pending upgrade"));
            };
            assert_eq!(plan.space_bytes(), reported, "{label}");
            let document = json(&assessment)?;
            assert!(
                document.contains(&format!(
                    r#"{document_space}"downtime_seconds":null,"required_inputs":[]"#
                )),
                "{label}: {document}"
            );
            // The reservation is exact: one byte short of it blocks.
            let short = u128::from(u64::MAX) + u128::from(last_step_bytes) - 1;
            let free = u64::try_from(short).unwrap_or(u64::MAX);
            let blocked = context
                .with_free_bytes(free)
                .assess(StoreObservation::new(canonical(1, 1)?));
            assert_eq!(
                blocked_unmet(&blocked)?,
                vec![RefusalReason::InsufficientSpace {
                    required_bytes: u64::MAX,
                    available_bytes: free,
                }],
                "{label}"
            );
        }
    }
    Ok(())
}

/// A recorded step that differs from this binary's own is a mismatch.
///
/// That holds even where a plan from the header would lower its
/// floor and so does not exist. It is never an unknown step readers wait on.
#[test]
fn a_differing_known_step_is_a_mismatch_even_without_a_plan() -> TestResult {
    for engine in ENGINES {
        // B=3 declares 2 -> 3 with floor 1; the store records floor 2.
        let binary = support(engine, StoreIdentity::Canonical, 3, 1, vec![step(2, 3, 1)?])?;
        for context in engine_contexts(&binary, engine) {
            let recorded = journal(2, 3, 2)?;
            let assessment = context.assess(journaled(canonical(2, 2)?, recorded));
            assert_eq!(
                assessment.decision(),
                &AdmissionDecision::Refused(RefusalReason::MigrationInProgress {
                    cause: JournalConflict::StepMismatch,
                    journal: Some(recorded),
                }),
                "{engine:?}"
            );
            assert_refused_everywhere(
                &assessment,
                ReasonCode::MigrationInProgress,
                Remedy::ResolveRecordedStep,
            );
            assert!(json(&assessment)?.contains(r#""outcome":"refused""#));

            // Without a journal the plan would lower the floor, so none exists.
            assert_refused_everywhere(
                &assess(&context, canonical(2, 2)?),
                ReasonCode::MigrationRequired,
                Remedy::ObtainMigrationPath,
            );
        }
    }
    Ok(())
}

/// An unfinished staged generation at `staged` beside a READY active one.
fn staged_beside(active: StoreHeader, staged: StoreHeader) -> StoreObservation {
    StoreObservation::new(StoreContents::Header(active)).with_staged_generation(unfinished(staged))
}

fn unfinished(header: StoreHeader) -> GenerationObservation {
    GenerationObservation::new(StoreContents::Header(header)).with_rebuild(RebuildState::Unfinished)
}

/// The actor that builds derived data on `engine`, and its report name.
const fn data_writer(engine: StoreEngine) -> (Actor, &'static str) {
    match engine {
        StoreEngine::RocksDb => (Actor::StoreWriter, "store_writer"),
        StoreEngine::Postgres => (Actor::DerivedWriter, "derived_writer"),
    }
}

/// A derived store's context whose process observed that it has every
/// input.
fn derived_context(
    engine: StoreEngine,
    identity: StoreIdentity,
    binary: u16,
    floor: u16,
) -> TestResult<AdmissionContext> {
    Ok(with_every_input(AdmissionContext::new(
        support(engine, identity, binary, floor, Vec::new())?,
        NETWORK,
    )))
}

const DEFAULT_REQUIREMENTS: &str =
    r#""rebuild_requirements":{"space_bytes":null,"required_inputs":["canonical_store"]},"#;

/// A reader waits on the writer building a staged generation.
///
/// Its active derived store is obsolete and the staged generation is at its
/// own schema, so it waits on that writer and never on owner work that is
/// already done. The staged data is never admitted to it, and every role
/// sees the same pair.
#[test]
fn readers_beside_a_staged_generation_wait_on_its_writer() -> TestResult {
    for engine in ENGINES {
        let writer = data_writer(engine);
        for identity in DERIVED {
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            for context in engine_contexts(&binary, engine) {
                let active = header(identity, 1, 1)?;
                let staged = header(identity, 2, 2)?;
                let assessment = context.assess(staged_beside(active, staged));
                assert_eq!(
                    assessment.decision(),
                    &AdmissionDecision::Pending {
                        actor: writer.0,
                        work: SchemaWork::RebuildDerived(staged),
                    },
                    "{engine:?} {identity:?}"
                );
                assert_eq!(
                    assessment.disposition(AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::RebuildDerived(staged)),
                    "the writer resumes the staged generation"
                );
                assert_eq!(
                    assessment.disposition(AdmissionRole::Reader),
                    Disposition::Wait(ReasonCode::RebuildRequired),
                    "the unfinished staged data is never admitted"
                );
                let document = json(&assessment)?;
                let expected = format!(
                    concat!(
                        r#""rebuild":{{"state":"absent"}},"rebuild_trigger":null,"staged":{{"store":{{"state":"header","#,
                        r#""identity":"{}","network":"zcash-regtest","schema":2,"compat_floor":2}},"#,
                        r#""journal":{{"state":"absent"}},"rebuild":{{"state":"unfinished"}}}},"staged_source":null,"staged_standing":"unknown","replacement_request":null,"proposed_replacement_request":null,"#,
                        r#""outcome":"pending","code":"REBUILD_REQUIRED","serving":null,"actor":"{}","#,
                        r#""command":null,"work":"rebuild_derived","#,
                        r#""target":{{"schema":2,"compat_floor":2}},"plan":null,{}"#,
                        r#""unmet":null,"remedy":null,"refusal":null}}"#
                    ),
                    identity.as_str(),
                    writer.1,
                    DEFAULT_REQUIREMENTS,
                );
                assert!(document.ends_with(&expected), "{document}");
                assert!(!document.contains("prepare_rebuild"));

                // Without a staged generation the owner still prepares one.
                let absent = assess(&context, StoreContents::Header(active));
                assert!(
                    matches!(
                        absent.decision(),
                        AdmissionDecision::Pending {
                            work: SchemaWork::PrepareRebuild(_),
                            ..
                        }
                    ) == (engine == StoreEngine::Postgres),
                    "{engine:?} {:?}",
                    absent.decision()
                );
            }
            assert_staged_generation_edges(engine, identity, writer.0)?;
        }
    }
    Ok(())
}

fn assert_staged_generation_edges(
    engine: StoreEngine,
    identity: StoreIdentity,
    writer: Actor,
) -> TestResult {
    let active = header(identity, 1, 1)?;

    // An active store the binary admits keeps serving every role.
    let serving = derived_context(engine, identity, 1, 1)?
        .assess(staged_beside(active, header(identity, 2, 1)?));
    for role in SERVING_ROLES {
        let Disposition::Open(admitted) = serving.disposition(role) else {
            return Err(format!(
                "{engine:?} {identity:?} {role:?}: the active store serves"
            ));
        };
        assert_eq!(admitted.store(), active);
    }

    // A stale staged generation is replaced at this binary's header.
    let target = header(identity, 3, 3)?;
    let stale = derived_context(engine, identity, 3, 3)?
        .assess(staged_beside(active, header(identity, 2, 2)?));
    let replacement = match engine {
        StoreEngine::RocksDb => SchemaWork::RebuildDerived(target),
        StoreEngine::Postgres => SchemaWork::PrepareRebuild(target),
    };
    assert!(
        matches!(stale.decision(), AdmissionDecision::Pending { work, .. } if *work == replacement)
    );
    let owner_role = match engine {
        StoreEngine::RocksDb => AdmissionRole::Writer,
        StoreEngine::Postgres => AdmissionRole::SchemaOwner,
    };
    assert_eq!(
        stale.disposition(owner_role),
        Disposition::Perform(replacement)
    );

    // A newer staged generation that will admit this binary blocks it.
    let newer = header(identity, 3, 1)?;
    let blocked = derived_context(engine, identity, 2, 1)?.assess(staged_beside(active, newer));
    let unfinished_rebuild = RefusalReason::RebuildUnfinished {
        rebuild_schema: schema(3),
    };
    assert_eq!(
        blocked.decision(),
        &AdmissionDecision::Blocked {
            actor: writer,
            work: SchemaWork::RebuildDerived(newer),
            unmet: vec![unfinished_rebuild.clone()],
        }
    );
    assert_eq!(
        blocked.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired)
    );
    assert_eq!(
        blocked.disposition(AdmissionRole::Writer),
        Disposition::Refuse(unfinished_rebuild)
    );

    // One that will exclude it refuses.
    assert_refused_everywhere(
        &derived_context(engine, identity, 2, 1)?
            .assess(staged_beside(active, header(identity, 3, 3)?)),
        ReasonCode::StoreNewerThanBinary,
        Remedy::UseCompatibleBinary,
    );
    Ok(())
}

/// Both generations' identity and network are validated before any role
/// writes or serves, whatever the other generation holds, on both engines.
#[test]
fn both_generations_are_validated_before_any_write() -> TestResult {
    let at = |identity, network, store, floor| {
        StoreHeader::new(identity, network, schema(store), schema(floor))
            .ok_or_else(|| "invalid header".to_owned())
    };
    for engine in ENGINES {
        for identity in DERIVED {
            let other = if identity == StoreIdentity::Wallet {
                StoreIdentity::MaterializedViews
            } else {
                StoreIdentity::Wallet
            };
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            let mainnet = AdmissionContext::new(binary.clone(), Network::ZcashMainnet);
            // A valid mainnet stage that this writer would otherwise build
            // and promote, beside an active generation from testnet.
            let stage = at(identity, Network::ZcashMainnet, 2, 2)?;
            for (ready, rebuild) in [
                (true, RebuildState::Absent),
                (false, RebuildState::Unfinished),
            ] {
                let foreign_active = StoreObservation::from(
                    GenerationObservation::new(StoreContents::Header(at(
                        identity,
                        Network::ZcashTestnet,
                        1,
                        1,
                    )?))
                    .with_rebuild(rebuild),
                )
                .with_staged_generation(unfinished(stage));
                let assessment = mainnet.assess(foreign_active);
                assert_eq!(
                    assessment.decision(),
                    &AdmissionDecision::Refused(RefusalReason::ChainEpochNetworkMismatch {
                        found: Network::ZcashTestnet
                    }),
                    "{engine:?} {identity:?} ready={ready}"
                );
                assert_refused_everywhere(
                    &assessment,
                    ReasonCode::ChainEpochNetworkMismatch,
                    Remedy::CheckStorePath,
                );
            }

            // A foreign stage refuses even binaries the READY active
            // generation admits, before they write it.
            let context = AdmissionContext::new(binary, NETWORK);
            let active = header(identity, 2, 2)?;
            for (stage, code) in [
                (
                    at(identity, Network::ZcashTestnet, 3, 3)?,
                    ReasonCode::ChainEpochNetworkMismatch,
                ),
                (header(other, 3, 3)?, ReasonCode::StoreIdentityMismatch),
            ] {
                assert_refused_everywhere(
                    &context.assess(staged_beside(active, stage)),
                    code,
                    Remedy::CheckStorePath,
                );
                // Damage elsewhere never hides the foreign stage.
                let damaged = StoreObservation::new(StoreContents::Header(active))
                    .with_staged_generation(
                        unfinished(stage).with_journal(JournalState::Unreadable),
                    );
                assert_eq!(context.assess(damaged).code(), Some(code));
            }
        }
    }
    Ok(())
}

/// A newer staged generation supersedes an unfinished first generation.
///
/// A PostgreSQL first generation is initialized active and unfinished. A
/// newer binary's owner may then stage a replacement beside it before the
/// first population finishes. Every role waits on the writer built for the
/// staged schema, nothing serves the unfinished active generation, and the
/// superseded writer never finishes it.
#[test]
fn a_superseded_first_generation_waits_on_the_staged_writer() -> TestResult {
    for engine in ENGINES {
        let writer = data_writer(engine).0;
        for identity in DERIVED {
            let first = header(identity, 1, 1)?;
            let first_unfinished = StoreObservation::from(unfinished(first));

            // The transition: a schema-2 binary finds the first generation
            // unfinished and stages a replacement beside it.
            let newer = derived_context(engine, identity, 2, 1)?;
            let staging = newer.assess(first_unfinished);
            let replacement = match engine {
                StoreEngine::RocksDb => SchemaWork::RebuildDerived(header(identity, 2, 1)?),
                StoreEngine::Postgres => SchemaWork::PrepareRebuild(header(identity, 2, 1)?),
            };
            assert!(
                matches!(staging.decision(), AdmissionDecision::Pending { work, .. } if *work == replacement),
                "{engine:?} {:?}",
                staging.decision()
            );
            assert_eq!(
                staging.disposition(AdmissionRole::Reader),
                Disposition::Wait(ReasonCode::RebuildRequired)
            );

            for floor in [1, 2] {
                let staged = header(identity, 2, floor)?;
                let pair = first_unfinished.with_staged_generation(unfinished(staged));
                let rebuilding = derived_context(engine, identity, 2, floor)?.assess(pair);
                assert_eq!(
                    rebuilding.disposition(AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::RebuildDerived(staged)),
                    "{engine:?} {identity:?}: the schema-2 writer builds the stage"
                );
                assert_eq!(
                    rebuilding.disposition(AdmissionRole::Reader),
                    Disposition::Wait(ReasonCode::RebuildRequired)
                );
                assert_superseded_writer_never_finishes(engine, identity, writer, &pair, staged)?;
            }
        }
    }
    Ok(())
}

fn assert_superseded_writer_never_finishes(
    engine: StoreEngine,
    identity: StoreIdentity,
    writer: Actor,
    pair: &StoreObservation,
    staged: StoreHeader,
) -> TestResult {
    let pair = *pair;
    let mut contexts = vec![derived_context(engine, identity, 1, 1)?];
    if engine == StoreEngine::Postgres {
        contexts.push(derived_context(engine, identity, 1, 1)?.with_owner_job());
    }
    for context in contexts {
        let superseded = context.assess(pair);
        if staged.compat_floor() > schema(1) {
            assert_refused_everywhere(
                &superseded,
                ReasonCode::StoreNewerThanBinary,
                Remedy::UseCompatibleBinary,
            );
            continue;
        }
        let reason = RefusalReason::RebuildUnfinished {
            rebuild_schema: schema(2),
        };
        assert_eq!(
            superseded.decision(),
            &AdmissionDecision::Blocked {
                actor: writer,
                work: SchemaWork::RebuildDerived(staged),
                unmet: vec![reason.clone()],
            },
            "{engine:?} {identity:?}"
        );
        assert_eq!(
            superseded.disposition(AdmissionRole::Writer),
            Disposition::Refuse(reason.clone()),
            "the schema-1 writer never finishes its superseded generation"
        );
        assert_eq!(
            superseded.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "nothing serves the unfinished active generation"
        );
        match (engine, superseded.disposition(AdmissionRole::SchemaOwner)) {
            (StoreEngine::RocksDb, Disposition::Refuse(refused)) => assert_eq!(refused, reason),
            (StoreEngine::Postgres, Disposition::NoOwnerWork) => {}
            (_, other) => return Err(format!("{engine:?} schema owner: {other:?}")),
        }
    }
    Ok(())
}

/// Every way a staged generation can be damaged or contradict the active
/// one, with the cause it is refused with.
///
/// A READY stage is damaged only on PostgreSQL, whose promotion marks it
/// READY and switches the pointer in one transaction; on `RocksDB` it is an
/// interrupted promotion, damaged only when it is not newer than the active
/// generation or carries a journal.
fn damaged_stages(
    engine: StoreEngine,
    identity: StoreIdentity,
) -> TestResult<Vec<(GenerationObservation, RebuildCause)>> {
    let stage = unfinished(header(identity, 2, 2)?);
    let ready = stage.with_rebuild(RebuildState::Absent);
    let defect = HeaderDefect::Length { found: 3 };
    let ready_cases = match engine {
        StoreEngine::Postgres => vec![(ready, RebuildCause::ReadyStagedGeneration)],
        StoreEngine::RocksDb => vec![
            (
                GenerationObservation::new(StoreContents::Header(header(identity, 1, 1)?)),
                RebuildCause::StagedNotNewer,
            ),
            (
                ready.with_journal(JournalState::Recorded(journal(1, 2, 1)?)),
                RebuildCause::UnexpectedJournal,
            ),
        ],
    };
    Ok([
        ready_cases,
        vec![
            (
                stage.with_rebuild(RebuildState::Unreadable),
                RebuildCause::UnreadableReadiness,
            ),
            (
                stage.with_journal(JournalState::Unreadable),
                RebuildCause::UnexpectedJournal,
            ),
            (
                stage.with_journal(JournalState::Recorded(journal(1, 2, 1)?)),
                RebuildCause::UnexpectedJournal,
            ),
            (
                unfinished(header(identity, 1, 1)?),
                RebuildCause::StagedNotNewer,
            ),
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
                GenerationObservation::new(StoreContents::Unrecognized),
                RebuildCause::Unrecognized,
            ),
        ],
    ]
    .concat())
}

/// A stage at the READY active generation's schema is an interrupted
/// replacement of it, which a schema-2 binary replaces at its own header
/// through the ordinary path instead of refusing it as damaged.
fn assert_stale_for_newer_binary(
    assessment: &SchemaAssessment,
    engine: StoreEngine,
    identity: StoreIdentity,
    pair: &StoreObservation,
) -> TestResult {
    let fresh = header(identity, 2, 2)?;
    let (role, work) = match engine {
        StoreEngine::RocksDb => (AdmissionRole::Writer, SchemaWork::RebuildDerived(fresh)),
        StoreEngine::Postgres => (
            AdmissionRole::SchemaOwner,
            SchemaWork::PrepareRebuild(fresh),
        ),
    };
    assert_eq!(
        assessment.disposition(role),
        Disposition::Perform(work),
        "{engine:?} {identity:?} {pair:?}"
    );
    assert_eq!(
        assessment.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired),
        "{engine:?} {identity:?} {pair:?}"
    );
    Ok(())
}

/// A damaged staged generation refuses only the roles that depend on it.
///
/// Those roles include readers, and they refuse before any actor builds or
/// promotes the staged generation. Readers and writers that the READY active generation admits keep
/// serving from it.
#[test]
fn damaged_staged_generations_refuse_only_the_roles_that_depend_on_them() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 1, 1)?;
            for (stage, cause) in damaged_stages(engine, identity)? {
                let reason = RefusalReason::StagedGenerationUnusable { cause };
                let beside_ready = StoreObservation::new(StoreContents::Header(active))
                    .with_staged_generation(stage);
                let beside_unfinished =
                    StoreObservation::from(unfinished(active)).with_staged_generation(stage);
                for (binary, pair) in [
                    (2, beside_ready),
                    (1, beside_unfinished),
                    (2, beside_unfinished),
                ] {
                    for context in engine_contexts(
                        &support(engine, identity, binary, binary, Vec::new())?,
                        engine,
                    ) {
                        let dependent = context.assess(pair);
                        if cause == RebuildCause::StagedNotNewer && pair == beside_ready {
                            assert_stale_for_newer_binary(&dependent, engine, identity, &pair)?;
                            continue;
                        }
                        assert_eq!(
                            dependent.decision(),
                            &AdmissionDecision::Refused(reason.clone()),
                            "{engine:?} {identity:?} B={binary} {pair:?}"
                        );
                        assert_refused_everywhere(
                            &dependent,
                            ReasonCode::RebuildRequired,
                            Remedy::RetireStagedGeneration,
                        );
                    }
                }
                let compatible = derived_context(engine, identity, 1, 1)?.assess(beside_ready);
                for role in SERVING_ROLES {
                    assert!(
                        matches!(compatible.disposition(role), Disposition::Open(admitted) if admitted.store() == active),
                        "{engine:?} {identity:?} {role:?} {cause:?}: the READY active generation keeps serving"
                    );
                }
            }
        }
    }
    let document = json(
        &derived_context(StoreEngine::Postgres, StoreIdentity::Wallet, 2, 2)?.assess(
            staged_beside(
                header(StoreIdentity::Wallet, 1, 1)?,
                header(StoreIdentity::Wallet, 2, 2)?,
            )
            .with_staged_generation(
                unfinished(header(StoreIdentity::Wallet, 2, 2)?)
                    .with_journal(JournalState::Unreadable),
            ),
        ),
    )?;
    assert!(
        document.contains(concat!(
            r#""journal":{"state":"unreadable"},"rebuild":{"state":"unfinished"}},"staged_source":null,"staged_standing":"unknown","replacement_request":null,"proposed_replacement_request":null,"#,
            r#""outcome":"refused","code":"REBUILD_REQUIRED","#
        )),
        "{document}"
    );
    assert!(
        document.ends_with(concat!(
            r#""remedy":"retire_staged_generation","#,
            r#""refusal":{"cause":{"kind":"unexpected_journal"}}}"#
        )),
        "{document}"
    );
    Ok(())
}

/// A READY active generation's floor answers a binary it excludes.
///
/// No staged generation, healthy or damaged, at a floor that admits the
/// binary or one that excludes it, makes an older binary usable, so every
/// role is refused at the active floor with `use_compatible_binary`, never
/// told to retire the stage or to wait on its writer. Identity and network
/// are still checked first.
#[test]
fn a_ready_active_floor_refuses_an_older_binary_whatever_is_staged() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let active = header(identity, 2, 2)?;
            let mut stages = vec![
                unfinished(header(identity, 3, 3)?),
                unfinished(header(identity, 3, 1)?),
                GenerationObservation::new(StoreContents::Header(header(identity, 3, 1)?)),
            ];
            stages.extend(
                damaged_stages(engine, identity)?
                    .into_iter()
                    .map(|(stage, _)| stage),
            );
            let binary = support(engine, identity, 1, 1, Vec::new())?;
            for context in engine_contexts(&binary, engine) {
                for stage in &stages {
                    let pair = StoreObservation::new(StoreContents::Header(active))
                        .with_staged_generation(*stage);
                    let assessment = context.assess(pair);
                    assert_eq!(
                        assessment.decision(),
                        &AdmissionDecision::Refused(RefusalReason::StoreNewerThanBinary {
                            minimum_schema: schema(2),
                        }),
                        "{engine:?} {identity:?} {stage:?}"
                    );
                    assert_refused_everywhere(
                        &assessment,
                        ReasonCode::StoreNewerThanBinary,
                        Remedy::UseCompatibleBinary,
                    );
                    let document = json(&assessment)?;
                    assert!(
                        document
                            .contains(r#""outcome":"refused","code":"STORE_NEWER_THAN_BINARY","#),
                        "{document}"
                    );
                    assert!(
                        document.ends_with(concat!(
                            r#""remedy":"use_compatible_binary","#,
                            r#""refusal":{"minimum_schema":2}}"#
                        )),
                        "{document}"
                    );
                }
                // Without a stage the floor refuses the same way.
                assert_refused_everywhere(
                    &assess(&context, StoreContents::Header(active)),
                    ReasonCode::StoreNewerThanBinary,
                    Remedy::UseCompatibleBinary,
                );
                // A foreign stage still refuses first.
                let foreign =
                    StoreHeader::new(identity, Network::ZcashTestnet, schema(3), schema(3))
                        .ok_or_else(|| "invalid header".to_owned())?;
                assert_refused_everywhere(
                    &context.assess(staged_beside(active, foreign)),
                    ReasonCode::ChainEpochNetworkMismatch,
                    Remedy::CheckStorePath,
                );
            }
        }
    }
    Ok(())
}

#[test]
fn staged_generations_never_appear_where_none_can_exist() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let context = derived_context(engine, identity, 2, 2)?;
            let staged = unfinished(header(identity, 2, 2)?);
            let canonical_context = AdmissionContext::new(canonical_v3(engine)?, NETWORK);
            for (context, observation) in [
                (
                    &context,
                    StoreObservation::new(StoreContents::Empty).with_staged_generation(staged),
                ),
                (
                    &canonical_context,
                    StoreObservation::new(canonical(3, 3)?).with_staged_generation(unfinished(
                        header(StoreIdentity::Canonical, 4, 3)?,
                    )),
                ),
            ] {
                assert_eq!(
                    context.assess(observation).decision(),
                    &AdmissionDecision::Refused(RefusalReason::RebuildRequired {
                        cause: RebuildCause::UnexpectedRebuild
                    }),
                    "{engine:?} {identity:?} {observation:?}"
                );
            }
        }
    }
    Ok(())
}

/// Requirements a measured rebuild cannot meet in a process that lacks the
/// canonical store and has 99 bytes free.
fn short_rebuild_context(
    engine: StoreEngine,
    identity: StoreIdentity,
    binary: u16,
) -> TestResult<AdmissionContext> {
    let requirements = RebuildRequirements::new()
        .with_space_bytes(Estimate::AtMost(100))
        .requiring(RequiredInput::Node);
    let support = support(engine, identity, binary, 1, Vec::new())?
        .with_rebuild_requirements(requirements)
        .ok_or("derived stores declare rebuild requirements")?;
    Ok(AdmissionContext::new(support, NETWORK)
        .with_available_inputs([RequiredInput::Node])
        .with_free_bytes(99))
}

fn rebuild_shortfalls() -> Vec<RefusalReason> {
    vec![
        RefusalReason::UpgradeInputMissing {
            missing: vec![RequiredInput::CanonicalStore],
        },
        RefusalReason::InsufficientSpace {
            required_bytes: 100,
            available_bytes: 99,
        },
    ]
}

/// Rebuild requirements block only the data actor.
///
/// The data actor checks its rebuild's sources and measured space before
/// a first population, a resume, or a replacement, on both engines. Only
/// the actor refuses; readers keep waiting, and a PostgreSQL owner keeps
/// its own work, which reads no canonical data.
#[test]
fn rebuild_requirements_block_only_the_data_actor() -> TestResult {
    for engine in ENGINES {
        let (writer, writer_name) = data_writer(engine);
        for identity in DERIVED {
            let first = header(identity, 1, 1)?;
            let stage = header(identity, 2, 1)?;
            let mut cases = vec![
                // A first population and a resumed staged rebuild.
                (
                    1,
                    StoreObservation::from(unfinished(first)),
                    SchemaWork::RebuildDerived(first),
                ),
                (
                    2,
                    staged_beside(first, stage),
                    SchemaWork::RebuildDerived(stage),
                ),
            ];
            if engine == StoreEngine::RocksDb {
                // A replacement beside a READY active store, and a fresh
                // store, which the `RocksDB` writer populates itself.
                cases.push((
                    2,
                    StoreObservation::new(StoreContents::Header(first)),
                    SchemaWork::RebuildDerived(stage),
                ));
                cases.push((
                    2,
                    StoreObservation::new(StoreContents::Empty),
                    SchemaWork::Initialize(stage),
                ));
            }
            for (binary, observation, work) in cases {
                let blocked = short_rebuild_context(engine, identity, binary)?.assess(observation);
                assert_eq!(
                    blocked.decision(),
                    &AdmissionDecision::Blocked {
                        actor: writer,
                        work: work.clone(),
                        unmet: rebuild_shortfalls(),
                    },
                    "{engine:?} {identity:?} {observation:?}"
                );
                assert_eq!(
                    blocked.disposition(AdmissionRole::Writer),
                    Disposition::Refuse(rebuild_shortfalls()[0].clone())
                );
                assert_eq!(
                    blocked.disposition(AdmissionRole::Reader),
                    Disposition::Wait(work.code())
                );
                let owner = blocked.disposition(AdmissionRole::SchemaOwner);
                assert!(
                    match engine {
                        StoreEngine::RocksDb =>
                            owner == Disposition::Refuse(rebuild_shortfalls()[0].clone()),
                        StoreEngine::Postgres => owner == Disposition::NoOwnerWork,
                    },
                    "{engine:?} owner: {owner:?}"
                );
                assert_rebuild_shortfall_document(&blocked, &work, writer_name)?;
            }
        }
    }
    Ok(())
}

fn assert_rebuild_shortfall_document(
    blocked: &SchemaAssessment,
    work: &SchemaWork,
    writer_name: &str,
) -> TestResult {
    let document = json(blocked)?;
    assert!(
        document.contains(&format!(
            r#""outcome":"blocked","code":"{}","serving":null,"actor":"{}","command":null,"#,
            work.code(),
            writer_name
        )),
        "{document}"
    );
    assert!(
        document.contains(concat!(
            r#""rebuild_requirements":{"space_bytes":100,"#,
            r#""required_inputs":["canonical_store","node"]},"#,
            r#""unmet":[{"code":"UPGRADE_INPUT_MISSING","remedy":"provide_inputs","#,
            r#""missing":["canonical_store"]},{"code":"INSUFFICIENT_SPACE","#,
            r#""remedy":"free_space","required_bytes":100,"available_bytes":99}],"#,
            r#""remedy":"provide_inputs","refusal":{"missing":["canonical_store"]}"#
        )),
        "{document}"
    );
    Ok(())
}

/// Owner work reports rebuild requirements without being blocked by them.
///
/// A PostgreSQL owner initializing or preparing a generation reads no
/// canonical data, so the data actor's shortfall never blocks it, while
/// the report still names what the rebuild will need. An unmeasured space
/// never blocks, and the canonical store never declares a rebuild.
#[test]
fn rebuild_requirements_are_reported_without_blocking_owner_work() -> TestResult {
    for identity in DERIVED {
        for (observation, work) in [
            (
                StoreObservation::new(StoreContents::Empty),
                SchemaWork::Initialize(header(identity, 2, 1)?),
            ),
            (
                StoreObservation::new(StoreContents::Header(header(identity, 1, 1)?)),
                SchemaWork::PrepareRebuild(header(identity, 2, 1)?),
            ),
        ] {
            let assessment =
                short_rebuild_context(StoreEngine::Postgres, identity, 2)?.assess(observation);
            assert_eq!(
                assessment.disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(work)
            );
            assert!(json(&assessment)?.contains(concat!(
                r#""plan":null,"rebuild_requirements":{"space_bytes":100,"#,
                r#""required_inputs":["canonical_store","node"]},"unmet":null,"#
            )));
        }
        for engine in ENGINES {
            let unmeasured =
                AdmissionContext::new(support(engine, identity, 1, 1, Vec::new())?, NETWORK)
                    .with_free_bytes(0)
                    .with_available_inputs([RequiredInput::CanonicalStore]);
            let first = header(identity, 1, 1)?;
            assert_eq!(
                unmeasured
                    .assess(StoreObservation::from(unfinished(first)))
                    .disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::RebuildDerived(first)),
                "{engine:?}: an unmeasured rebuild never blocks on space"
            );
        }
    }
    for engine in ENGINES {
        assert_eq!(
            canonical_v3(engine)?.with_rebuild_requirements(RebuildRequirements::new()),
            None
        );
        let canonical_open = AdmissionContext::new(canonical_v3(engine)?, NETWORK)
            .assess(StoreObservation::new(canonical(3, 3)?));
        assert_eq!(canonical_open.rebuild_requirements(), None);
    }
    Ok(())
}

/// Every serving and acting role assessed with what each would do; no
/// role may open or perform work.
fn assert_no_role_opens_or_acts(assessment: &SchemaAssessment, label: &str) {
    for role in SERVING_ROLES {
        assert!(
            matches!(assessment.disposition(role), Disposition::Refuse(_)),
            "{label} {role:?}: {:?}",
            assessment.disposition(role)
        );
    }
}

/// A canonical journal that cannot prove its state stops every role.
///
/// The PostgreSQL engine reports a missing or contradictory canonical
/// ledger as an unreadable journal. Whatever the header says, a store the
/// binary would open, upgrade, or open with newer additions is refused with
/// `recover_journal` before any schema comparison or plan, on both engines
/// and with or without an owner job, measured space, or inputs. Identity and
/// network still take precedence.
#[test]
fn an_unreadable_journal_refuses_before_any_open_or_plan() -> TestResult {
    for engine in ENGINES {
        let binary = canonical_v3(engine)?;
        let mut contexts = engine_contexts(&binary, engine);
        contexts.push(
            AdmissionContext::new(binary, NETWORK)
                .with_free_bytes(u64::MAX)
                .with_available_inputs([RequiredInput::Node, RequiredInput::CanonicalStore]),
        );
        for context in &contexts {
            // Matching, older with a plan, older at the plan's start, and
            // newer but admitted: each would open or upgrade without the
            // ledger.
            for (store, floor) in [(3, 3), (2, 1), (1, 1), (4, 3)] {
                let found = canonical(store, floor)?;
                assert!(
                    matches!(
                        context.assess(StoreObservation::new(found)).decision(),
                        AdmissionDecision::Open(_) | AdmissionDecision::Pending { .. }
                    ),
                    "{engine:?} S={store}: a valid ledger opens or plans"
                );
                let assessment = context
                    .assess(StoreObservation::new(found).with_journal(JournalState::Unreadable));
                assert_eq!(
                    assessment.decision(),
                    &AdmissionDecision::Refused(RefusalReason::MigrationInProgress {
                        cause: JournalConflict::Unreadable,
                        journal: None,
                    }),
                    "{engine:?} S={store} F={floor}"
                );
                assert_refused_everywhere(
                    &assessment,
                    ReasonCode::MigrationInProgress,
                    Remedy::RecoverJournal,
                );
                assert_no_role_opens_or_acts(&assessment, &format!("{engine:?} S={store}"));
                let document = json(&assessment)?;
                assert!(
                    document.contains(concat!(
                        r#""journal":{"state":"unreadable"},"rebuild":{"state":"absent"},"#,
                        r#""rebuild_trigger":null,"staged":null,"staged_source":null,"staged_standing":null,"replacement_request":null,"proposed_replacement_request":null,"outcome":"refused","code":"MIGRATION_IN_PROGRESS","#,
                        r#""serving":null,"actor":null,"command":null,"work":null,"target":null,"plan":null,"#
                    )),
                    "{document}"
                );
            }
            let testnet = StoreHeader::new(
                StoreIdentity::Canonical,
                Network::ZcashTestnet,
                schema(3),
                schema(3),
            )
            .ok_or("invalid header")?;
            for (found, code) in [
                (
                    header(StoreIdentity::Wallet, 3, 3)?,
                    ReasonCode::StoreIdentityMismatch,
                ),
                (testnet, ReasonCode::ChainEpochNetworkMismatch),
            ] {
                let assessment = context.assess(
                    StoreObservation::new(StoreContents::Header(found))
                        .with_journal(JournalState::Unreadable),
                );
                assert_refused_everywhere(&assessment, code, Remedy::CheckStorePath);
            }
        }
    }
    Ok(())
}

fn ready(header: StoreHeader) -> GenerationObservation {
    GenerationObservation::new(StoreContents::Header(header))
}

/// `observation` with `stage` beside it and, when given, the stage's source
/// evidence.
fn staged_with(
    observation: &StoreObservation,
    stage: GenerationObservation,
    found: Option<SourceEvidence>,
) -> StoreObservation {
    let observation = *observation;
    let staged = observation.with_staged_generation(stage);
    found.map_or(staged, |evidence| {
        staged.with_staged_source_evidence(evidence)
    })
}

/// Source evidence for a staged generation.
///
/// The stage's cursor is verified in the serving history. It applied events
/// through `applied`, beside a source retaining events from
/// `oldest_retained`, and, when given, a READY active generation whose
/// cursor is verified in the same history applied through `active`.
fn evidence(
    binding: SourceBinding,
    applied: u64,
    oldest_retained: u64,
    active: Option<u64>,
) -> TestResult<SourceEvidence> {
    let floor = NonZeroU64::new(oldest_retained).ok_or("a source retains a nonzero floor")?;
    let evidence = SourceEvidence::new(CursorHistory::Verified, binding, applied, floor);
    Ok(active.map_or(evidence, |active| {
        evidence.with_active_cursor(ActiveCursor::new(CursorHistory::Verified, active))
    }))
}

/// Verified evidence for a stage that applied through `applied`, beside a
/// READY active generation that applied through event 9, both reporting
/// finished transitions.
///
/// A level verified cursor places a wallet stage alone, but a
/// materialized-view stage only with this proof and the proof that it
/// covers the active generation's independently replayed consumer history,
/// so it is the current evidence every identity shares.
fn finished_evidence(
    binding: SourceBinding,
    applied: u64,
    oldest_retained: u64,
) -> TestResult<SourceEvidence> {
    let floor = NonZeroU64::new(oldest_retained).ok_or("a source retains a nonzero floor")?;
    Ok(
        SourceEvidence::new(CursorHistory::Verified, binding, applied, floor)
            .with_transition_progress(TransitionProgress::Finished)
            .with_consumer_history(ConsumerHistory::Covered)
            .with_active_cursor(
                ActiveCursor::new(CursorHistory::Verified, 9)
                    .with_transition_progress(TransitionProgress::Finished),
            ),
    )
}

/// `evidence` as an engine of `identity` reports it for a finished stage.
///
/// A materialized-view engine read no transition record and proved that the
/// stage covers the active generation's independently replayed consumer
/// history, and says so, while a wallet engine reports neither.
fn reported_by(identity: StoreIdentity, evidence: SourceEvidence) -> SourceEvidence {
    if matches!(identity, StoreIdentity::MaterializedViews) {
        evidence
            .with_transition_progress(TransitionProgress::Finished)
            .with_consumer_history(ConsumerHistory::Covered)
    } else {
        evidence
    }
}

/// `evidence` as an engine of `identity` reports it for a finished stage
/// beside an active generation whose cursor may belong to another history.
///
/// Replay never rebuilds rows the active generation recorded from another
/// history, so a materialized-view engine proves the consumer history only
/// by a verified transfer.
fn transferred_by(identity: StoreIdentity, evidence: SourceEvidence) -> SourceEvidence {
    if matches!(identity, StoreIdentity::MaterializedViews) {
        evidence
            .with_transition_progress(TransitionProgress::Finished)
            .with_consumer_history(ConsumerHistory::Transferred)
    } else {
        evidence
    }
}

/// Source evidence whose stage cursor has `history`, and is otherwise
/// current beside a READY active generation that applied through event 9.
fn evidence_with_history(history: CursorHistory) -> TestResult<SourceEvidence> {
    let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
    Ok(
        SourceEvidence::new(history, SourceBinding::Matches, 9, floor)
            .with_active_cursor(ActiveCursor::new(CursorHistory::Verified, 9)),
    )
}

/// Verified evidence for a stage that applied through `applied`.
///
/// The READY active generation beside it is from a restored history, and
/// its fence at event 9 of that history left the source's branch. When
/// given, the serving history's event `tip` committed the source's tip.
fn off_branch_evidence(applied: u64, tip: Option<u64>) -> TestResult<SourceEvidence> {
    let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
    let evidence = SourceEvidence::new(
        CursorHistory::Verified,
        SourceBinding::Matches,
        applied,
        floor,
    )
    .with_active_cursor(
        ActiveCursor::new(CursorHistory::EventDiffers, 9)
            .with_fence_order(FenceOrder::ActiveOffBranch),
    );
    Ok(tip.map_or(evidence, |tip| evidence.with_source_tip_event(tip)))
}

/// A `RocksDB` writer finishes a promotion a crash interrupted.
///
/// The writer marks the staged store READY durably before it switches the
/// active-set pointer, so a READY staged store at exactly the writer's
/// schema whose source evidence is current is promoted, not rebuilt: its
/// rebuild space is not required, even in a process that lacks it, and the
/// switch reads only the canonical store it revalidates. Readers keep
/// serving a READY active generation that admits them and otherwise wait,
/// an older binary the staged floor admits is blocked, a floor that
/// excludes the binary refuses, and a stage older than the binary is
/// replaced.
#[test]
fn rocksdb_finishes_an_interrupted_promotion_without_rebuilding() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let staged = header(identity, 2, 2)?;
        let current = finished_evidence(SourceBinding::Matches, 9, 1)?;
        for active_generation in [ready(active), unfinished(active)] {
            let pair = StoreObservation::from(active_generation)
                .with_staged_generation(ready(staged))
                .with_staged_source_evidence(current);
            for context in [
                derived_context(StoreEngine::RocksDb, identity, 2, 2)?,
                with_every_input(short_rebuild_context(StoreEngine::RocksDb, identity, 2)?),
            ] {
                let assessment = context.assess(pair);
                let work = SchemaWork::PromoteDerived(staged);
                assert_eq!(
                    assessment.decision(),
                    &AdmissionDecision::Pending {
                        actor: Actor::StoreWriter,
                        work: work.clone(),
                    },
                    "{identity:?} {pair:?}"
                );
                for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
                    assert_eq!(
                        assessment.disposition(role),
                        Disposition::Perform(work.clone())
                    );
                }
                assert_eq!(
                    assessment.disposition(AdmissionRole::Reader),
                    Disposition::Wait(ReasonCode::RebuildRequired)
                );
                assert_eq!(
                    assessment.disposition(AdmissionRole::Inspector),
                    Disposition::Report
                );
                let document = json(&assessment)?;
                assert!(
                    document.contains(concat!(
                        r#""outcome":"pending","code":"REBUILD_REQUIRED","serving":null,"actor":"store_writer","#,
                        r#""command":null,"work":"promote_derived","#,
                        r#""target":{"schema":2,"compat_floor":2},"plan":null,"#,
                        r#""rebuild_requirements":null,"unmet":null,"remedy":null,"refusal":null}"#
                    )),
                    "{document}"
                );
            }
        }
        assert_ready_stage_edges(identity, active, staged)?;
    }
    Ok(())
}

/// Every binary other than the staged schema's writer, beside a READY
/// `RocksDB` stage, and the same pair on PostgreSQL.
fn assert_ready_stage_edges(
    identity: StoreIdentity,
    active: StoreHeader,
    staged: StoreHeader,
) -> TestResult {
    let beside_ready =
        StoreObservation::new(StoreContents::Header(active)).with_staged_generation(ready(staged));
    let serving = derived_context(StoreEngine::RocksDb, identity, 1, 1)?.assess(beside_ready);
    for role in SERVING_ROLES {
        assert!(
            matches!(serving.disposition(role), Disposition::Open(admitted) if admitted.store() == active),
            "{identity:?} {role:?}: the active generation keeps serving"
        );
    }
    let stale = derived_context(StoreEngine::RocksDb, identity, 3, 3)?.assess(beside_ready);
    assert_eq!(
        stale.disposition(AdmissionRole::Writer),
        Disposition::Perform(SchemaWork::RebuildDerived(header(identity, 3, 3)?)),
        "{identity:?}: a stage older than the binary is replaced"
    );
    let newer = StoreObservation::new(StoreContents::Header(active))
        .with_staged_generation(ready(header(identity, 3, 2)?));
    let older = derived_context(StoreEngine::RocksDb, identity, 2, 2)?.assess(newer);
    assert_eq!(
        older.decision(),
        &AdmissionDecision::Blocked {
            actor: Actor::StoreWriter,
            work: SchemaWork::CheckStagedSource(header(identity, 3, 2)?),
            unmet: vec![RefusalReason::RebuildUnfinished {
                rebuild_schema: schema(3),
            }],
        }
    );
    assert_eq!(
        refusal(&older.disposition(AdmissionRole::Writer)).map(RefusalReason::remedy),
        Some(Remedy::RunRebuildSchema)
    );
    assert_eq!(
        older.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired)
    );
    let excluding = StoreObservation::new(StoreContents::Header(active))
        .with_staged_generation(ready(header(identity, 3, 3)?));
    assert_refused_everywhere(
        &derived_context(StoreEngine::RocksDb, identity, 2, 2)?.assess(excluding),
        ReasonCode::StoreNewerThanBinary,
        Remedy::UseCompatibleBinary,
    );
    // PostgreSQL promotes in one transaction, so its READY stage is
    // contradictory wherever it is observed.
    let postgres = derived_context(StoreEngine::Postgres, identity, 2, 2)?;
    assert_refused_everywhere(
        &postgres.assess(beside_ready),
        ReasonCode::RebuildRequired,
        Remedy::RetireStagedGeneration,
    );
    Ok(())
}

fn online_journal(from: u16, to: u16, floor: u16) -> TestResult<MigrationJournal> {
    Ok(journal(from, to, floor)?.with_compatibility(StepCompatibility::Online))
}

fn serving_admission(
    context: &AdmissionContext,
    store: StoreContents,
) -> TestResult<AdmittedSchema> {
    let disposition = context
        .assess(StoreObservation::new(store))
        .disposition(AdmissionRole::Reader);
    if let Disposition::Open(admitted) = disposition {
        Ok(admitted)
    } else {
        Err(format!("expected an open, got {disposition:?}"))
    }
}

/// A reader already serving a step's source keeps serving an online step.
///
/// Only a journal that records the step as online, on the unchanged header
/// the reader was admitted at, with a finished step that still admits the
/// reader, lets it continue. New opens wait, the actor still refuses or
/// waits as before, and inspection reports. A blocking journal with an
/// unchanged floor, a floor the finished step raises above the reader, a
/// changed header, and an unreadable or contradictory journal all fall
/// back to the new-open disposition.
#[test]
fn an_admitted_reader_keeps_serving_through_an_online_step() -> TestResult {
    for engine in ENGINES {
        let binary = support(engine, StoreIdentity::Canonical, 2, 1, vec![step(1, 2, 1)?])?;
        for context in engine_contexts(&binary, engine) {
            let source = canonical(2, 1)?;
            let admitted = serving_admission(&context, source)?;
            let online = context.assess(journaled(source, online_journal(2, 3, 1)?));
            assert_eq!(
                online.disposition(AdmissionRole::Reader),
                Disposition::Wait(ReasonCode::MigrationInProgress),
                "{engine:?}: a new open waits"
            );
            assert_eq!(
                online.serving_reader_disposition(admitted),
                Disposition::Open(admitted),
                "{engine:?}: the serving reader continues"
            );
            let actor = match engine {
                StoreEngine::RocksDb => AdmissionRole::Writer,
                StoreEngine::Postgres => AdmissionRole::SchemaOwner,
            };
            assert_eq!(
                refusal(&online.disposition(actor)).map(RefusalReason::remedy),
                Some(Remedy::ResolveRecordedStep)
            );
            assert_eq!(
                online.disposition(AdmissionRole::Inspector),
                Disposition::Report
            );
            let document = json(&online)?;
            assert!(
                document.contains(r#""compatibility":"online","progress":null}"#),
                "{document}"
            );

            let fallbacks = [
                journaled(source, journal(2, 3, 1)?),
                journaled(source, online_journal(2, 3, 3)?),
                journaled(canonical(2, 2)?, online_journal(2, 3, 2)?),
                journaled(canonical(3, 1)?, online_journal(3, 4, 1)?),
                journaled(source, online_journal(1, 2, 1)?),
                journaled(source, online_journal(2, 4, 1)?),
                StoreObservation::new(source).with_journal(JournalState::Unreadable),
            ];
            // A reader of another binary that the same header admitted is
            // not this process's reader.
            let baseline = AdmissionContext::new(
                SchemaSupport::baseline(engine, StoreIdentity::Canonical),
                NETWORK,
            );
            let other_binary = serving_admission(&baseline, source)?;
            assert_eq!(
                online.serving_reader_disposition(other_binary),
                Disposition::Wait(ReasonCode::MigrationInProgress)
            );
            for observation in fallbacks {
                let assessment = context.assess(observation);
                assert_eq!(
                    assessment.serving_reader_disposition(admitted),
                    assessment.disposition(AdmissionRole::Reader),
                    "{engine:?} {observation:?}"
                );
                assert_ne!(
                    assessment.serving_reader_disposition(admitted),
                    Disposition::Open(admitted),
                    "{engine:?} {observation:?}"
                );
            }
        }
    }
    Ok(())
}

/// The release that declares an online step resumes only a journal that
/// records the same class, so an engine that drops the class fails closed.
#[test]
fn a_step_resumes_only_a_journal_with_its_compatibility() -> TestResult {
    for engine in ENGINES {
        let online_step = step(2, 3, 1)?.with_compatibility(StepCompatibility::Online);
        let binary = support(
            engine,
            StoreIdentity::Canonical,
            3,
            1,
            vec![step(1, 2, 1)?, online_step],
        )?;
        let context = AdmissionContext::new(binary, NETWORK);
        let store = canonical(2, 1)?;
        let resumed = performed_plan(
            context
                .assess(journaled(store, online_journal(2, 3, 1)?))
                .disposition(match engine {
                    StoreEngine::RocksDb => AdmissionRole::Writer,
                    StoreEngine::Postgres => AdmissionRole::SchemaOwner,
                }),
        )?;
        assert_eq!(resumed.resumes(), Some(online_journal(2, 3, 1)?));
        let unclassified = context.assess(journaled(store, journal(2, 3, 1)?));
        assert_refused_everywhere(
            &unclassified,
            ReasonCode::MigrationInProgress,
            Remedy::ResolveRecordedStep,
        );

        let blocking = AdmissionContext::new(
            support(
                engine,
                StoreIdentity::Canonical,
                3,
                1,
                vec![step(1, 2, 1)?, step(2, 3, 1)?],
            )?,
            NETWORK,
        );
        assert_refused_everywhere(
            &blocking.assess(journaled(store, online_journal(2, 3, 1)?)),
            ReasonCode::MigrationInProgress,
            Remedy::ResolveRecordedStep,
        );
    }
    Ok(())
}

/// An online step never changes the floor of the store it runs on.
///
/// A declaration whose online step would raise a floor is rejected: a first
/// step whose floor is above its source schema, which no source floor can
/// equal, and a later step whose floor differs from its predecessor's. A
/// plan whose first online step would raise the observed store's floor,
/// including a plan that starts partway along the chain, does not exist,
/// while a blocking step still raises the floor.
#[test]
fn an_online_step_keeps_the_source_floor() -> TestResult {
    let online = |from, to, floor| -> TestResult<MigrationStep> {
        Ok(step(from, to, floor)?.with_compatibility(StepCompatibility::Online))
    };
    for (binary, floor, steps) in [
        (2, 2, vec![online(1, 2, 2)?]), // above every source floor
        (3, 2, vec![step(1, 2, 1)?, online(2, 3, 2)?]), // raises its predecessor's
        (3, 3, vec![step(1, 2, 2)?, online(2, 3, 3)?]), // raises above the source
    ] {
        assert_eq!(
            SchemaSupport::new(
                StoreEngine::RocksDb,
                StoreIdentity::Canonical,
                schema(binary),
                schema(floor),
                steps
            ),
            None,
            "B={binary} F={floor}"
        );
    }
    for engine in ENGINES {
        // Blocking 1 -> 2 raises the floor to 2; online 2 -> 3 keeps it.
        let binary = support(
            engine,
            StoreIdentity::Canonical,
            3,
            2,
            vec![step(1, 2, 2)?, online(2, 3, 2)?],
        )?;
        for context in engine_contexts(&binary, engine) {
            assert!(
                matches!(
                    assess(&context, canonical(1, 1)?).decision(),
                    AdmissionDecision::Pending { .. }
                ),
                "{engine:?}: a blocking step raises the floor"
            );
            assert!(
                matches!(
                    assess(&context, canonical(2, 2)?).decision(),
                    AdmissionDecision::Pending { .. }
                ),
                "{engine:?}: an online suffix keeps the floor"
            );
            assert_refused_everywhere(
                &assess(&context, canonical(2, 1)?),
                ReasonCode::MigrationRequired,
                Remedy::ObtainMigrationPath,
            );
        }
    }
    Ok(())
}

/// A persisted journal that records an online step changing the header's
/// floor contradicts the header.
///
/// It is refused with `recover_journal` before it is resumed or awaited, so
/// neither its runner nor a reader already serving the header continues,
/// including a reader whose binary the finished step would still admit.
#[test]
fn an_online_journal_that_changes_the_floor_is_refused() -> TestResult {
    for engine in ENGINES {
        let reader = support(engine, StoreIdentity::Canonical, 2, 1, vec![step(1, 2, 1)?])?;
        let runner = support(
            engine,
            StoreIdentity::Canonical,
            3,
            2,
            vec![
                step(1, 2, 2)?,
                step(2, 3, 2)?.with_compatibility(StepCompatibility::Online),
            ],
        )?;
        let source = canonical(2, 1)?;
        let raising = journaled(source, online_journal(2, 3, 2)?);
        for binary in [&reader, &runner] {
            for context in engine_contexts(binary, engine) {
                let assessment = context.assess(raising);
                assert_eq!(
                    assessment.decision(),
                    &AdmissionDecision::Refused(RefusalReason::MigrationInProgress {
                        cause: JournalConflict::InconsistentWithHeader,
                        journal: Some(online_journal(2, 3, 2)?),
                    }),
                    "{engine:?}"
                );
                assert_refused_everywhere(
                    &assessment,
                    ReasonCode::MigrationInProgress,
                    Remedy::RecoverJournal,
                );
            }
        }
        let context = AdmissionContext::new(reader, NETWORK);
        let admitted = serving_admission(&context, source)?;
        assert!(
            matches!(
                context.assess(raising).serving_reader_disposition(admitted),
                Disposition::Refuse(_)
            ),
            "{engine:?}: the serving reader stops"
        );
        // The same step recorded as blocking still raises the floor.
        assert_eq!(
            context
                .assess(journaled(source, journal(2, 3, 2)?))
                .decision(),
            &AdmissionDecision::AwaitingRecordedStep {
                actor: match engine {
                    StoreEngine::RocksDb => Actor::StoreWriter,
                    StoreEngine::Postgres => Actor::OwnerCommand,
                },
                journal: journal(2, 3, 2)?,
            }
        );
    }
    Ok(())
}

fn online_step(from: u16, to: u16, floor: u16) -> TestResult<MigrationStep> {
    Ok(step(from, to, floor)?.with_compatibility(StepCompatibility::Online))
}

/// The role that performs a canonical upgrade on `engine`.
const fn upgrade_actor(engine: StoreEngine) -> AdmissionRole {
    match engine {
        StoreEngine::RocksDb => AdmissionRole::Writer,
        StoreEngine::Postgres => AdmissionRole::SchemaOwner,
    }
}

/// The plan the actor of a binary at `binary` with floor `floor` performs
/// from `observation`.
fn actor_plan(
    engine: StoreEngine,
    binary: u16,
    floor: u16,
    steps: Vec<MigrationStep>,
    observation: &StoreObservation,
) -> TestResult<UpgradePlan> {
    let observation = *observation;
    let context = AdmissionContext::new(
        support(engine, StoreIdentity::Canonical, binary, floor, steps)?,
        NETWORK,
    );
    performed_plan(
        context
            .assess(observation)
            .disposition(upgrade_actor(engine)),
    )
}

/// Plans of measured steps in each order, as `(binary schema, steps,
/// downtime)`, that a store at schema 1 and floor 1 upgrades through.
fn downtime_cases() -> TestResult<Vec<(u16, Vec<MigrationStep>, Estimate)>> {
    let seconds = Estimate::AtMost;
    Ok(vec![
        // all online, 1 -> 2 -> 3: only the first step is excluded
        (
            3,
            vec![
                online_step(1, 2, 1)?.with_duration_seconds(seconds(10)),
                online_step(2, 3, 1)?.with_duration_seconds(seconds(20)),
            ],
            seconds(20),
        ),
        // blocking then online: the online step still counts
        (
            3,
            vec![
                step(1, 2, 1)?.with_duration_seconds(seconds(10)),
                online_step(2, 3, 1)?.with_duration_seconds(seconds(20)),
            ],
            seconds(30),
        ),
        // online then blocking
        (
            3,
            vec![
                online_step(1, 2, 1)?.with_duration_seconds(seconds(10)),
                step(2, 3, 1)?.with_duration_seconds(seconds(20)),
            ],
            seconds(20),
        ),
        (
            3,
            vec![
                step(1, 2, 1)?.with_duration_seconds(seconds(10)),
                step(2, 3, 1)?.with_duration_seconds(seconds(20)),
            ],
            seconds(30),
        ),
    ])
}

/// Plans whose bound depends on which steps are measured, as in
/// [`downtime_cases`].
fn downtime_estimate_cases() -> TestResult<Vec<(u16, Vec<MigrationStep>, Estimate)>> {
    let seconds = Estimate::AtMost;
    Ok(vec![
        // an unmeasured online first step is excluded, not unknown
        (
            3,
            vec![
                online_step(1, 2, 1)?,
                online_step(2, 3, 1)?.with_duration_seconds(seconds(20)),
            ],
            seconds(20),
        ),
        // an unmeasured later online step is counted, so unknown
        (
            3,
            vec![
                online_step(1, 2, 1)?.with_duration_seconds(seconds(10)),
                online_step(2, 3, 1)?,
            ],
            Estimate::Unknown,
        ),
        // an unmeasured blocking first step
        (
            3,
            vec![
                step(1, 2, 1)?,
                online_step(2, 3, 1)?.with_duration_seconds(seconds(20)),
            ],
            Estimate::Unknown,
        ),
        // a sum past u64::MAX is unknown, never saturated
        (
            3,
            vec![
                step(1, 2, 1)?.with_duration_seconds(seconds(u64::MAX)),
                online_step(2, 3, 1)?.with_duration_seconds(seconds(1)),
            ],
            Estimate::Unknown,
        ),
        // an excluded first step cannot overflow the bound
        (
            4,
            vec![
                online_step(1, 2, 1)?.with_duration_seconds(seconds(u64::MAX)),
                online_step(2, 3, 1)?.with_duration_seconds(seconds(1)),
                step(3, 4, 1)?.with_duration_seconds(seconds(2)),
            ],
            seconds(3),
        ),
        // a single online step, measured or not
        (2, vec![online_step(1, 2, 1)?], seconds(0)),
        (
            2,
            vec![online_step(1, 2, 1)?.with_duration_seconds(seconds(10))],
            seconds(0),
        ),
        (
            2,
            vec![step(1, 2, 1)?.with_duration_seconds(seconds(10))],
            seconds(10),
        ),
    ])
}

/// A plan's downtime bounds how long a reader already admitted at its
/// source, whose binary the target still admits, is interrupted.
///
/// An online first step interrupts no such reader. Every later step counts,
/// online or not, because a reader that missed the journal-free gap after
/// an earlier step, or that was already waiting, cannot keep serving
/// through it. An unmeasured counted step, or a sum past `u64::MAX`, leaves
/// the bound unknown, and every step keeps its own elapsed estimate.
#[test]
fn downtime_bounds_every_step_after_an_online_first_step() -> TestResult {
    let mut cases = downtime_cases()?;
    cases.extend(downtime_estimate_cases()?);
    for engine in ENGINES {
        for (binary, steps, downtime) in &cases {
            let found = actor_plan(
                engine,
                *binary,
                1,
                steps.clone(),
                &StoreObservation::new(canonical(1, 1)?),
            )?;
            assert_eq!(found.downtime_seconds(), *downtime, "{engine:?} {steps:?}");
            assert_eq!(found.steps(), steps.as_slice(), "{engine:?}");
        }
    }
    Ok(())
}

/// A reader that misses the gap between online steps waits through the
/// later one.
///
/// In an all-online 1 -> 2 -> 3 plan, a schema-1 reader keeps serving the
/// second step only if it refreshed its admission during the journal-free
/// gap after the first. One that missed the gap waits through the second
/// step, which is why the plan's downtime counts it.
#[test]
fn a_reader_that_misses_the_gap_waits_through_a_later_online_step() -> TestResult {
    let seconds = Estimate::AtMost;
    for engine in ENGINES {
        let steps = vec![
            online_step(1, 2, 1)?.with_duration_seconds(seconds(10)),
            online_step(2, 3, 1)?.with_duration_seconds(seconds(20)),
        ];
        let plan = actor_plan(
            engine,
            3,
            1,
            steps,
            &StoreObservation::new(canonical(1, 1)?),
        )?;
        assert_eq!(plan.downtime_seconds(), seconds(20), "{engine:?}");
        let reader = SchemaSupport::baseline(engine, StoreIdentity::Canonical);
        for context in engine_contexts(&reader, engine) {
            let admitted = serving_admission(&context, canonical(1, 1)?)?;

            let first = context.assess(journaled(canonical(1, 1)?, online_journal(1, 2, 1)?));
            assert_eq!(
                first.serving_reader_disposition(admitted),
                Disposition::Open(admitted),
                "{engine:?}: the first online step interrupts no serving reader"
            );
            assert_eq!(
                first.disposition(AdmissionRole::Reader),
                Disposition::Wait(ReasonCode::MigrationInProgress),
                "{engine:?}: a new open waits"
            );

            // The gap between the steps records no journal. A reader that
            // assesses here is admitted again at the new header.
            let gap = context.assess(StoreObservation::new(canonical(2, 1)?));
            let refreshed = serving_admission(&context, canonical(2, 1)?)?;
            assert_eq!(
                gap.serving_reader_disposition(admitted),
                Disposition::Open(refreshed),
                "{engine:?}"
            );

            let second = context.assess(journaled(canonical(2, 1)?, online_journal(2, 3, 1)?));
            assert_eq!(
                second.serving_reader_disposition(refreshed),
                Disposition::Open(refreshed),
                "{engine:?}: the refreshed reader keeps serving"
            );
            assert_eq!(
                second.serving_reader_disposition(admitted),
                Disposition::Wait(ReasonCode::MigrationInProgress),
                "{engine:?}: the reader that missed the gap waits"
            );

            let finished = serving_admission(&context, canonical(3, 1)?)?;
            assert_eq!(
                context
                    .assess(StoreObservation::new(canonical(3, 1)?))
                    .serving_reader_disposition(admitted),
                Disposition::Open(finished),
                "{engine:?}: the target admits the reader again"
            );
        }
    }
    Ok(())
}

/// Blocking and online steps in either order interrupt serving readers.
///
/// A blocking step interrupts every reader, and a reader still waiting when
/// it finishes may also wait through a following online step. After an
/// online first step, a later blocking step interrupts even a refreshed
/// reader.
#[test]
fn blocking_and_online_steps_interrupt_serving_readers_in_sequence() -> TestResult {
    for engine in ENGINES {
        let reader = SchemaSupport::baseline(engine, StoreIdentity::Canonical);
        for context in engine_contexts(&reader, engine) {
            let admitted = serving_admission(&context, canonical(1, 1)?)?;
            // blocking 1 -> 2, then online 2 -> 3
            assert_eq!(
                context
                    .assess(journaled(canonical(1, 1)?, journal(1, 2, 1)?))
                    .serving_reader_disposition(admitted),
                Disposition::Wait(ReasonCode::MigrationInProgress),
                "{engine:?}: the blocking step interrupts the reader"
            );
            assert_eq!(
                context
                    .assess(journaled(canonical(2, 1)?, online_journal(2, 3, 1)?))
                    .serving_reader_disposition(admitted),
                Disposition::Wait(ReasonCode::MigrationInProgress),
                "{engine:?}: a reader still waiting misses the online step"
            );

            // online 1 -> 2, then blocking 2 -> 3
            let refreshed = serving_admission(&context, canonical(2, 1)?)?;
            for holder in [admitted, refreshed] {
                assert_eq!(
                    context
                        .assess(journaled(canonical(2, 1)?, journal(2, 3, 1)?))
                        .serving_reader_disposition(holder),
                    Disposition::Wait(ReasonCode::MigrationInProgress),
                    "{engine:?} {holder:?}: the blocking step interrupts every reader"
                );
            }
        }
    }
    Ok(())
}

/// The bound covers only readers the target still admits.
///
/// Two readers serve the plan's source: B1 at schema 1, which a floor of
/// 2 excludes, and B2 at schema 2, which it admits. Both keep serving the
/// first, online step. The blocking step that raises the floor refuses B1
/// with `use_compatible_binary`, and so does the target, so the plan's
/// downtime promises B1 no return. B2 waits through that step and returns
/// at the target.
#[test]
fn downtime_excludes_readers_a_raised_floor_refuses() -> TestResult {
    let seconds = Estimate::AtMost;
    for engine in ENGINES {
        let plan = actor_plan(
            engine,
            4,
            2,
            vec![
                step(1, 2, 1)?,
                online_step(2, 3, 1)?.with_duration_seconds(seconds(10)),
                step(3, 4, 2)?.with_duration_seconds(seconds(20)),
            ],
            &StoreObservation::new(canonical(2, 1)?),
        )?;
        assert_eq!(plan.target_compat_floor(), schema(2));
        assert_eq!(plan.downtime_seconds(), seconds(20), "{engine:?}");

        let b1 = SchemaSupport::baseline(engine, StoreIdentity::Canonical);
        let b2 = support(
            engine,
            StoreIdentity::Canonical,
            2,
            1,
            vec![online_step(1, 2, 1)?],
        )?;
        let online = journaled(canonical(2, 1)?, online_journal(2, 3, 1)?);
        let raising = journaled(canonical(3, 1)?, journal(3, 4, 2)?);
        let target = StoreObservation::new(canonical(4, 2)?);
        for (reader, excluded) in [(&b1, true), (&b2, false)] {
            for context in engine_contexts(reader, engine) {
                let admitted = serving_admission(&context, canonical(2, 1)?)?;
                assert_eq!(
                    context.assess(online).serving_reader_disposition(admitted),
                    Disposition::Open(admitted),
                    "{engine:?} {admitted:?}: the online step interrupts no serving reader"
                );
                let during = context.assess(raising).serving_reader_disposition(admitted);
                let after = context.assess(target).serving_reader_disposition(admitted);
                if excluded {
                    for disposition in [&during, &after] {
                        assert_eq!(
                            refusal(disposition).map(RefusalReason::remedy),
                            Some(Remedy::UseCompatibleBinary),
                            "{engine:?}: {disposition:?}"
                        );
                    }
                } else {
                    assert_eq!(
                        during,
                        Disposition::Wait(ReasonCode::MigrationInProgress),
                        "{engine:?}"
                    );
                    let returned = serving_admission(&context, canonical(4, 2)?)?;
                    assert_eq!(after, Disposition::Open(returned), "{engine:?}");
                    assert_eq!(returned.binary_schema(), schema(2));
                }
            }
        }
    }
    Ok(())
}

/// A plan is bounded from its own source. A plan that resumes a recorded
/// online step excludes that step, as a fresh plan from the same header
/// does, and counts the steps after it.
#[test]
fn a_resumed_plan_bounds_downtime_from_its_source() -> TestResult {
    let seconds = Estimate::AtMost;
    for engine in ENGINES {
        let steps = vec![
            step(1, 2, 1)?.with_duration_seconds(seconds(5)),
            online_step(2, 3, 1)?.with_duration_seconds(seconds(10)),
            online_step(3, 4, 1)?.with_duration_seconds(seconds(20)),
        ];
        let from_start = actor_plan(
            engine,
            4,
            1,
            steps.clone(),
            &StoreObservation::new(canonical(1, 1)?),
        )?;
        assert_eq!(from_start.downtime_seconds(), seconds(35), "{engine:?}");
        let resumed = actor_plan(
            engine,
            4,
            1,
            steps.clone(),
            &journaled(canonical(2, 1)?, online_journal(2, 3, 1)?),
        )?;
        assert_eq!(resumed.resumes(), Some(online_journal(2, 3, 1)?));
        assert_eq!(resumed.source(), header(StoreIdentity::Canonical, 2, 1)?);
        assert_eq!(resumed.downtime_seconds(), seconds(20), "{engine:?}");
        let fresh = actor_plan(
            engine,
            4,
            1,
            steps,
            &StoreObservation::new(canonical(2, 1)?),
        )?;
        assert_eq!(fresh.downtime_seconds(), resumed.downtime_seconds());
    }
    Ok(())
}

/// The status document keeps the plan's shape on both engines: each step
/// reports its own `duration_seconds`, and `downtime_seconds` is the
/// bound, `null` when unknown.
#[test]
fn the_status_document_reports_the_downtime_bound() -> TestResult {
    let seconds = Estimate::AtMost;
    for engine in ENGINES {
        for (steps, expected) in [
            (
                vec![
                    online_step(1, 2, 1)?.with_duration_seconds(seconds(10)),
                    online_step(2, 3, 1)?.with_duration_seconds(seconds(20)),
                ],
                concat!(
                    r#""compatibility":"online","space_bytes":null,"duration_seconds":20,"#,
                    r#""required_inputs":[]}],"space_bytes":null,"downtime_seconds":20,"#,
                    r#""required_inputs":[]}"#,
                ),
            ),
            (
                vec![
                    online_step(1, 2, 1)?.with_duration_seconds(seconds(10)),
                    online_step(2, 3, 1)?,
                ],
                concat!(
                    r#""compatibility":"online","space_bytes":null,"duration_seconds":null,"#,
                    r#""required_inputs":[]}],"space_bytes":null,"downtime_seconds":null,"#,
                    r#""required_inputs":[]}"#,
                ),
            ),
            (
                vec![online_step(1, 2, 1)?, online_step(2, 3, 1)?],
                concat!(
                    r#""compatibility":"online","space_bytes":null,"duration_seconds":null,"#,
                    r#""required_inputs":[]}],"space_bytes":null,"downtime_seconds":null,"#,
                    r#""required_inputs":[]}"#,
                ),
            ),
        ] {
            let context = AdmissionContext::new(
                support(engine, StoreIdentity::Canonical, 3, 1, steps)?,
                NETWORK,
            );
            let document = json(&assess(&context, canonical(1, 1)?))?;
            assert!(document.contains(expected), "{engine:?}: {document}");
        }
        let single = AdmissionContext::new(
            support(
                engine,
                StoreIdentity::Canonical,
                2,
                1,
                vec![online_step(1, 2, 1)?],
            )?,
            NETWORK,
        );
        let document = json(&assess(&single, canonical(1, 1)?))?;
        assert!(
            document.contains(concat!(
                r#""compatibility":"online","space_bytes":null,"duration_seconds":null,"#,
                r#""required_inputs":[]}],"space_bytes":null,"downtime_seconds":0,"#
            )),
            "{engine:?}: {document}"
        );
    }
    Ok(())
}

/// An admission binds the engine that granted it.
///
/// A reader admitted on one engine never keeps serving through an online
/// step observed on the other, even with the same header and binary schema,
/// in both directions.
#[test]
fn a_serving_reader_keeps_serving_only_on_its_own_engine() -> TestResult {
    let source = canonical(2, 1)?;
    let admissions = ENGINES
        .iter()
        .map(|engine| {
            let binary = support(
                *engine,
                StoreIdentity::Canonical,
                2,
                1,
                vec![step(1, 2, 1)?],
            )?;
            let context = AdmissionContext::new(binary, NETWORK);
            Ok((
                *engine,
                context.clone(),
                serving_admission(&context, source)?,
            ))
        })
        .collect::<TestResult<Vec<_>>>()?;
    for (engine, context, admitted) in &admissions {
        assert_eq!(admitted.engine(), *engine);
        let online = context.assess(journaled(source, online_journal(2, 3, 1)?));
        assert_eq!(
            online.serving_reader_disposition(*admitted),
            Disposition::Open(*admitted)
        );
        for (other, _, foreign) in admissions.iter().filter(|(other, ..)| other != engine) {
            assert_eq!(foreign.store(), admitted.store());
            assert_eq!(foreign.binary_schema(), admitted.binary_schema());
            assert_eq!(
                online.serving_reader_disposition(*foreign),
                Disposition::Wait(ReasonCode::MigrationInProgress),
                "{other:?} admission on {engine:?}"
            );
        }
    }
    Ok(())
}

/// An unreadable PostgreSQL ledger refuses with `recover_journal` even when
/// the header's floor is above the binary, because the journal is checked
/// before any schema comparison.
#[test]
fn an_unreadable_ledger_refuses_before_a_newer_floor() -> TestResult {
    let binary = canonical_v3(StoreEngine::Postgres)?;
    for context in engine_contexts(&binary, StoreEngine::Postgres) {
        let newer = canonical(5, 4)?;
        assert_refused_everywhere(
            &assess(&context, newer),
            ReasonCode::StoreNewerThanBinary,
            Remedy::UseCompatibleBinary,
        );
        let assessment =
            context.assess(StoreObservation::new(newer).with_journal(JournalState::Unreadable));
        assert_eq!(
            assessment.decision(),
            &AdmissionDecision::Refused(RefusalReason::MigrationInProgress {
                cause: JournalConflict::Unreadable,
                journal: None,
            })
        );
        assert_refused_everywhere(
            &assessment,
            ReasonCode::MigrationInProgress,
            Remedy::RecoverJournal,
        );
    }
    Ok(())
}

/// An older binary reports a READY stage's work by its standing.
///
/// Beside a READY `RocksDB` stage that its floor admits, it reports as
/// blocked the work the stage's standing requires: a stage without evidence
/// is validated first, never promoted. Both acting roles refuse with
/// `run_rebuild_schema`.
#[test]
fn a_blocked_ready_stage_reports_its_standing_and_refuses_every_actor() -> TestResult {
    for identity in DERIVED {
        let staged = header(identity, 3, 2)?;
        let pair = StoreObservation::new(StoreContents::Header(header(identity, 1, 1)?))
            .with_staged_generation(ready(staged));
        let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        let current = context.assess(pair.with_staged_source_evidence(finished_evidence(
            SourceBinding::Matches,
            9,
            1,
        )?));
        assert!(
            json(&current)?.contains(r#""work":"promote_derived","#),
            "{identity:?}: only current evidence reports a promotion"
        );
        let assessment = context.assess(pair);
        for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
            assert_eq!(
                assessment.disposition(role),
                Disposition::Refuse(RefusalReason::RebuildUnfinished {
                    rebuild_schema: schema(3),
                }),
                "{identity:?} {role:?}"
            );
        }
        let document = json(&assessment)?;
        assert!(
            document.contains(concat!(
                r#""outcome":"blocked","code":"REBUILD_REQUIRED","serving":null,"actor":"store_writer","#,
                r#""command":null,"work":"check_staged_source","#,
                r#""target":{"schema":3,"compat_floor":2},"plan":null,"#,
                r#""rebuild_requirements":null,"#,
                r#""unmet":[{"code":"REBUILD_REQUIRED","remedy":"run_rebuild_schema","rebuild_schema":3}],"#,
                r#""remedy":"run_rebuild_schema","refusal":{"rebuild_schema":3}}"#
            )),
            "{document}"
        );
    }
    Ok(())
}

/// Every observation of a derived store this module distinguishes: an empty
/// location, and each active generation, READY or unfinished, alone or
/// beside each staged generation.
fn derived_observations(identity: StoreIdentity) -> TestResult<Vec<StoreObservation>> {
    let headers = [
        header(identity, 1, 1)?,
        header(identity, 2, 1)?,
        header(identity, 2, 2)?,
        header(identity, 3, 2)?,
    ];
    let mut observations = vec![StoreObservation::new(StoreContents::Empty)];
    for active in headers {
        for active_generation in [ready(active), unfinished(active)] {
            let alone = StoreObservation::from(active_generation);
            observations.push(alone);
            for staged in headers {
                for staged_generation in [ready(staged), unfinished(staged)] {
                    observations.push(alone.with_staged_generation(staged_generation));
                }
            }
        }
    }
    Ok(observations)
}

/// Every context that assesses a derived store: each binary schema and
/// floor, one that lacks the rebuild's inputs and space, and on PostgreSQL
/// each of those with a configured owner job.
fn derived_contexts(
    engine: StoreEngine,
    identity: StoreIdentity,
) -> TestResult<Vec<AdmissionContext>> {
    let mut contexts = Vec::new();
    for binary in 1..=3 {
        for floor in 1..=binary {
            contexts.push(derived_context(engine, identity, binary, floor)?);
        }
        contexts.push(short_rebuild_context(engine, identity, binary)?);
    }
    if engine == StoreEngine::Postgres {
        let with_job = contexts
            .iter()
            .cloned()
            .map(AdmissionContext::with_owner_job)
            .collect::<Vec<_>>();
        contexts.extend(with_job);
    }
    Ok(contexts)
}

/// `Disposition::Open` is only ever an admission the decision granted.
///
/// No role, the PostgreSQL schema owner included, receives an
/// `AdmittedSchema` for a store the decision did not open, so a caller that
/// holds one may validate and use exactly that header.
#[test]
fn no_role_is_admitted_unless_the_decision_opens_the_store() -> TestResult {
    let mut opened = 0_usize;
    for engine in ENGINES {
        for identity in DERIVED {
            let observations = derived_observations(identity)?;
            for context in derived_contexts(engine, identity)? {
                for observation in &observations {
                    let assessment = context.assess(*observation);
                    for role in SERVING_ROLES {
                        let Disposition::Open(admitted) = assessment.disposition(role) else {
                            continue;
                        };
                        opened += 1;
                        if assessment.decision() != &AdmissionDecision::Open(admitted) {
                            return Err(format!(
                                "{engine:?} {identity:?} {role:?} opened {admitted:?} under {:?} \
                                 for {observation:?}",
                                assessment.decision()
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(opened > 0, "the observations include stores that open");
    Ok(())
}

/// A derived store's rebuild that the data writer owns, as one role matrix
/// case: what the writer does, and whether the rebuild is pending.
struct DataWriterCase {
    label: &'static str,
    context: AdmissionContext,
    observation: StoreObservation,
    writer: Disposition,
    work: SchemaWork,
    pending: bool,
}

/// The data writer's pending and blocked rebuilds, of an unfinished active
/// generation and of a staged one.
fn data_writer_cases(
    engine: StoreEngine,
    identity: StoreIdentity,
) -> TestResult<Vec<DataWriterCase>> {
    let older = header(identity, 1, 1)?;
    let target = header(identity, 2, 1)?;
    let first = StoreObservation::from(unfinished(target));
    let staged = staged_beside(older, target);
    let superseded =
        StoreObservation::from(unfinished(older)).with_staged_generation(unfinished(target));
    let rebuild = SchemaWork::RebuildDerived(target);
    let unfinished_rebuild = Disposition::Refuse(RefusalReason::RebuildUnfinished {
        rebuild_schema: schema(2),
    });
    let shortfall = Disposition::Refuse(rebuild_shortfalls()[0].clone());
    let case = |label, context, observation, writer: &Disposition, pending| DataWriterCase {
        label,
        context,
        observation,
        writer: writer.clone(),
        work: rebuild.clone(),
        pending,
    };
    let perform = Disposition::Perform(rebuild.clone());
    Ok(vec![
        case(
            "pending first population",
            derived_context(engine, identity, 2, 1)?,
            first,
            &perform,
            true,
        ),
        case(
            "pending staged rebuild",
            derived_context(engine, identity, 2, 1)?,
            staged,
            &perform,
            true,
        ),
        case(
            "pending staged rebuild beside an unfinished active",
            derived_context(engine, identity, 2, 1)?,
            superseded,
            &perform,
            true,
        ),
        case(
            "first population an older binary cannot write",
            derived_context(engine, identity, 1, 1)?,
            first,
            &unfinished_rebuild,
            false,
        ),
        case(
            "staged rebuild an older binary cannot finish",
            derived_context(engine, identity, 1, 1)?,
            superseded,
            &unfinished_rebuild,
            false,
        ),
        case(
            "first population short of inputs and space",
            short_rebuild_context(engine, identity, 2)?,
            first,
            &shortfall,
            false,
        ),
        case(
            "staged rebuild short of inputs and space",
            short_rebuild_context(engine, identity, 2)?,
            staged,
            &shortfall,
            false,
        ),
    ])
}

/// While the data writer's rebuild is pending or blocked, every role keeps
/// its part and no role is admitted to the store.
///
/// The writer performs or refuses, readers wait, inspection reports, and
/// the status document names the writer and no command. On PostgreSQL the
/// schema owner, with or without an owner job, has no work and holds no
/// admission. On `RocksDB` the schema owner holds the writer's exclusive
/// ownership, so it does exactly what the writer does.
#[test]
fn the_schema_owner_has_no_work_while_the_data_writer_rebuilds() -> TestResult {
    for engine in ENGINES {
        let (actor, actor_name) = data_writer(engine);
        for identity in DERIVED {
            for case in data_writer_cases(engine, identity)? {
                let label = format!("{engine:?} {identity:?} {}", case.label);
                let mut contexts = vec![case.context.clone()];
                if engine == StoreEngine::Postgres {
                    contexts.push(case.context.with_owner_job());
                }
                for context in contexts {
                    let assessment = context.assess(case.observation);
                    let rebuild_owner = match assessment.decision() {
                        AdmissionDecision::Pending { actor, work } => Some((*actor, work, true)),
                        AdmissionDecision::Blocked { actor, work, .. } => {
                            Some((*actor, work, false))
                        }
                        AdmissionDecision::Open(_)
                        | AdmissionDecision::AwaitingRecordedStep { .. }
                        | AdmissionDecision::Refused(_) => None,
                    };
                    assert_eq!(
                        rebuild_owner,
                        Some((actor, &case.work, case.pending)),
                        "{label}: {:?}",
                        assessment.decision()
                    );
                    assert_eq!(
                        assessment.code(),
                        Some(ReasonCode::RebuildRequired),
                        "{label}"
                    );
                    assert_eq!(
                        assessment.disposition(AdmissionRole::Writer),
                        case.writer,
                        "{label}"
                    );
                    assert_eq!(
                        assessment.disposition(AdmissionRole::Reader),
                        Disposition::Wait(ReasonCode::RebuildRequired),
                        "{label}"
                    );
                    let owner = match engine {
                        StoreEngine::RocksDb => case.writer.clone(),
                        StoreEngine::Postgres => Disposition::NoOwnerWork,
                    };
                    assert_eq!(
                        assessment.disposition(AdmissionRole::SchemaOwner),
                        owner,
                        "{label}"
                    );
                    assert_eq!(
                        assessment.disposition(AdmissionRole::Inspector),
                        Disposition::Report,
                        "{label}"
                    );
                    let document = json(&assessment)?;
                    let outcome = if case.pending { "pending" } else { "blocked" };
                    assert!(
                        document.contains(&format!(
                            r#""outcome":"{outcome}","code":"REBUILD_REQUIRED","serving":null,"actor":"{actor_name}","command":null,"work":"rebuild_derived""#
                        )),
                        "{label}: {document}"
                    );
                }
            }
        }
    }
    Ok(())
}
