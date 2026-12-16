//! Admission as its callers use it, through the public re-exports only.

use zinder_core::Network;

use crate::schema_admission::{
    Actor, AdmissionContext, AdmissionDecision, AdmissionRole, Disposition, Estimate, HeaderDefect,
    JournalConflict, JournalState, MigrationJournal, MigrationStep, ReasonCode, RebuildCause,
    RebuildState, RefusalReason, Remedy, RequiredInput, STORE_HEADER_MAGIC, SchemaAssessment,
    SchemaSupport, SchemaVersion, SchemaWork, StepProgress, StoreContents, StoreEngine,
    StoreHeader, StoreIdentity, StoreObservation, UpgradePlan,
};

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
    let mut expected = b"ZNDRSTHD\x09canonical".to_vec();
    expected.extend_from_slice(&[0, 0, 0, 3, 0, 1, 0, 1]);
    assert_eq!(
        header(StoreIdentity::Canonical, 1, 1)?.encode(),
        expected,
        "the byte shape is frozen"
    );
    Ok(())
}

#[test]
fn header_decoding_rejects_pre_baseline_and_damaged_records() -> TestResult {
    // A 0.x canonical control record: identity, then a little-endian schema 1.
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
        (3, 3, vec![step(1, 2, 1)?, step(3, 4, 4)?]), // a gap
        (3, 2, vec![step(1, 2, 2)?, step(2, 3, 1)?]), // a lowered floor
        (1, 2, Vec::new()),         // a fresh floor above the schema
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
    assert_eq!(
        SchemaSupport::new(
            StoreEngine::RocksDb,
            StoreIdentity::Wallet,
            schema(2),
            schema(1),
            vec![step(1, 2, 1)?]
        ),
        None,
        "derived stores are rebuilt, never migrated"
    );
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
            StoreObservation::new(StoreContents::PreBaseline),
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
        // The writer measured nothing it could refuse on.
        let context = AdmissionContext::new(binary, NETWORK);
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
    }
    Ok(())
}

const DERIVED: [StoreIdentity; 2] = [StoreIdentity::Wallet, StoreIdentity::MaterializedViews];

#[test]
fn obsolete_rocksdb_derived_stores_rebuild_automatically_in_their_writer() -> TestResult {
    for identity in DERIVED {
        let binary = support(StoreEngine::RocksDb, identity, 2, 2, Vec::new())?;
        let context = AdmissionContext::new(binary, NETWORK);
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
            &AdmissionContext::new(binary.clone(), NETWORK),
            identity,
            Actor::OwnerCommand,
        )?;
        assert_postgres_derived_rebuild(
            &AdmissionContext::new(binary, NETWORK).with_owner_job(),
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

    // The owner provisioned the staged generation at the target header; its
    // writer has not marked it READY.
    let prepared = context.assess(
        StoreObservation::new(StoreContents::Header(target)).with_rebuild(RebuildState::Unfinished),
    );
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
    let Disposition::Open(admitted) = prepared.disposition(AdmissionRole::SchemaOwner) else {
        return Err("the owner has nothing left to do".to_owned());
    };
    assert_eq!(admitted.store(), target);
    assert!(json(&prepared)?.contains(concat!(
        r#""rebuild":{"state":"unfinished"},"staged":null,"outcome":"pending","#,
        r#""code":"REBUILD_REQUIRED","actor":"derived_writer","command":null,"#,
        r#""work":"rebuild_derived""#
    )));

    // The writer verified the staged generation and switched the pointer
    // to it at READY.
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
            let finishing = AdmissionContext::new(matching, NETWORK).assess(unfinished);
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
        (StoreEngine::Postgres, Disposition::Open(admitted)) => {
            assert_eq!(admitted.store(), target, "the owner has no work");
            assert_eq!(admitted.binary_schema(), schema(1));
        }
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
                r#""outcome":"blocked","code":"REBUILD_REQUIRED","actor":"{}","#,
                r#""command":null,"work":"rebuild_derived","#,
                r#""target":{{"schema":2,"compat_floor":1}},"plan":null,"#,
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
fn derived_stores_refuse_every_journal_after_identity_and_network() -> TestResult {
    let testnet = |identity| {
        StoreHeader::new(identity, Network::ZcashTestnet, schema(2), schema(2))
            .ok_or_else(|| "invalid header".to_owned())
    };
    for engine in ENGINES {
        for identity in DERIVED {
            let context =
                AdmissionContext::new(support(engine, identity, 2, 2, Vec::new())?, NETWORK);
            for recorded in [
                JournalState::Recorded(journal(1, 2, 1)?),
                JournalState::Unreadable,
            ] {
                for found in [header(identity, 1, 1)?, header(identity, 2, 2)?] {
                    let assessment = context.assess(
                        StoreObservation::new(StoreContents::Header(found)).with_journal(recorded),
                    );
                    assert_refused_everywhere(
                        &assessment,
                        ReasonCode::RebuildRequired,
                        Remedy::RebuildOnFreshPath,
                    );
                    assert_eq!(
                        assessment.decision(),
                        &AdmissionDecision::Refused(RefusalReason::RebuildRequired {
                            cause: RebuildCause::UnexpectedJournal
                        }),
                        "{engine:?} {identity:?} {recorded:?}"
                    );
                }
                let elsewhere = context.assess(
                    StoreObservation::new(StoreContents::Header(testnet(identity)?))
                        .with_journal(recorded),
                );
                assert_refused_everywhere(
                    &elsewhere,
                    ReasonCode::ChainEpochNetworkMismatch,
                    Remedy::CheckStorePath,
                );
            }
        }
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
                            r#""rebuild":{"state":"unreadable"},"staged":null,"outcome":"refused""#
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

/// An unfinished staged store older than the binary is stale. The newer
/// binary never resumes it; it starts its own rebuild at its own header.
#[test]
fn a_newer_binary_replaces_a_stale_unfinished_staged_store() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            let target = header(identity, 2, 2)?;
            let stale = StoreObservation::new(StoreContents::Header(header(identity, 1, 1)?))
                .with_rebuild(RebuildState::Unfinished);
            let assessment = AdmissionContext::new(binary, NETWORK).assess(stale);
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
                "{engine:?} {identity:?}: the schema-1 staged store is never resumed"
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
                fresh,
                (ReasonCode::MigrationRequired, "upgrade"),
            )?;
            assert_shortfalls_block_only_the_actor(
                engine,
                base,
                resume,
                (ReasonCode::MigrationInProgress, "resume"),
            )?;
        }
    }
    Ok(())
}

fn assert_shortfalls_block_only_the_actor(
    engine: StoreEngine,
    base: &AdmissionContext,
    observation: StoreObservation,
    (code, work): (ReasonCode, &str),
) -> TestResult {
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

    for ready in [
        base.clone()
            .with_available_inputs([RequiredInput::Node])
            .with_free_bytes(1_000),
        base.clone(),
    ] {
        let assessment = ready.assess(observation);
        for role in acting_roles(engine) {
            let plan = performed_plan(assessment.disposition(*role))?;
            assert_eq!(plan.space_bytes(), Estimate::AtMost(1_000));
            assert_eq!(plan.required_inputs(), vec![RequiredInput::Node]);
        }
    }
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
                r#""outcome":"blocked","code":"MIGRATION_IN_PROGRESS","actor":"{}","#,
                r#""command":null,"work":"finish_recorded_step","#,
                r#""target":{{"schema":4,"compat_floor":2}},"plan":null,"unmet":null,"#,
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
                StoreObservation::new(StoreContents::PreBaseline),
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
    r#""rebuild":{"state":"absent"},"staged":null,"#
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
        r#""outcome":"pending","code":"MIGRATION_REQUIRED","actor":"store_writer","#,
        r#""command":null,"work":"upgrade","target":{"schema":2,"compat_floor":1},"#,
        r#""plan":{"steps":[{"from":1,"to":2,"compat_floor":1,"checksum":""#,
        "0202020202020202020202020202020202020202020202020202020202020202",
        r#"","space_bytes":4096,"duration_seconds":null,"required_inputs":["node"]}],"#,
        r#""space_bytes":4096,"downtime_seconds":null,"required_inputs":["node"]},"#,
        r#""unmet":null,"remedy":null,"refusal":null}"#,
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
        r#""rebuild":{"state":"absent"},"staged":null,"outcome":"pending","#,
        r#""code":"STORE_UNINITIALIZED","#,
        r#""actor":"owner_command","command":"zinder migrate apply","work":"initialize","#,
        r#""target":{"schema":3,"compat_floor":3},"plan":null,"unmet":null,"remedy":null,"#,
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
        r#""outcome":"blocked","code":"MIGRATION_REQUIRED","actor":"store_writer","#,
        r#""command":null,"work":"upgrade","target":{"schema":2,"compat_floor":1},"#,
        r#""plan":{"steps":[{"from":1,"to":2,"compat_floor":1,"checksum":""#,
        "0202020202020202020202020202020202020202020202020202020202020202",
        r#"","space_bytes":4096,"duration_seconds":null,"required_inputs":["node"]}],"#,
        r#""space_bytes":4096,"downtime_seconds":null,"required_inputs":["node"]},"#,
        r#""unmet":[{"code":"INSUFFICIENT_SPACE","remedy":"free_space","#,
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
        r#""journal":{"state":"absent"},"rebuild":{"state":"absent"},"staged":null,"#,
        r#""outcome":"refused","#,
        r#""code":"REBUILD_REQUIRED","actor":null,"command":null,"work":null,"target":null,"#,
        r#""plan":null,"unmet":null,"#,
        r#""remedy":"rebuild_on_fresh_path","#,
        r#""refusal":{"cause":{"kind":"invalid_header","defect":{"kind":"length","found":3}}}}"#,
    ]
    .concat();
    assert_eq!(damaged, expected);
    Ok(())
}

/// The PostgreSQL contexts carry an owner job or not; `RocksDB` has none.
fn engine_contexts(binary: &SchemaSupport, engine: StoreEngine) -> Vec<AdmissionContext> {
    let mut contexts = vec![AdmissionContext::new(binary.clone(), NETWORK)];
    if engine == StoreEngine::Postgres {
        contexts.push(AdmissionContext::new(binary.clone(), NETWORK).with_owner_job());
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

fn staged_beside(active: StoreHeader, staged: StoreHeader) -> StoreObservation {
    StoreObservation::new(StoreContents::Header(active)).with_staged_generation(staged)
}

/// A reader waits on the writer building a staged generation.
///
/// Its active derived store is obsolete and the staged generation is at its
/// own schema, so it waits on that writer and never on owner work that is already done. The staged data is never
/// admitted to it.
#[test]
fn readers_beside_a_staged_generation_wait_on_its_writer() -> TestResult {
    for engine in ENGINES {
        let writer = match engine {
            StoreEngine::RocksDb => (Actor::StoreWriter, "store_writer"),
            StoreEngine::Postgres => (Actor::DerivedWriter, "derived_writer"),
        };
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
                    assessment.disposition(AdmissionRole::Reader),
                    Disposition::Wait(ReasonCode::RebuildRequired),
                    "the unfinished staged data is never admitted"
                );
                let document = json(&assessment)?;
                let expected = format!(
                    concat!(
                        r#""rebuild":{{"state":"absent"}},"staged":{{"identity":"{}","#,
                        r#""network":"zcash-regtest","schema":2,"compat_floor":2}},"#,
                        r#""outcome":"pending","code":"REBUILD_REQUIRED","actor":"{}","#,
                        r#""command":null,"work":"rebuild_derived","#,
                        r#""target":{{"schema":2,"compat_floor":2}},"plan":null,"#,
                        r#""unmet":null,"remedy":null,"refusal":null}}"#
                    ),
                    identity.as_str(),
                    writer.1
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
    let at = |binary, floor| -> TestResult<AdmissionContext> {
        Ok(AdmissionContext::new(
            support(engine, identity, binary, floor, Vec::new())?,
            NETWORK,
        ))
    };
    let active = header(identity, 1, 1)?;

    // An active store the binary admits keeps serving it.
    let serving = at(1, 1)?.assess(staged_beside(active, header(identity, 2, 1)?));
    let Disposition::Open(admitted) = serving.disposition(AdmissionRole::Reader) else {
        return Err(format!("{engine:?} {identity:?}: the active store serves"));
    };
    assert_eq!(admitted.store(), active);

    // A stale staged generation is replaced at this binary's header.
    let target = header(identity, 3, 3)?;
    let stale = at(3, 3)?.assess(staged_beside(active, header(identity, 2, 2)?));
    let replacement = match engine {
        StoreEngine::RocksDb => SchemaWork::RebuildDerived(target),
        StoreEngine::Postgres => SchemaWork::PrepareRebuild(target),
    };
    assert!(
        matches!(stale.decision(), AdmissionDecision::Pending { work, .. } if *work == replacement)
    );

    // A newer staged generation that will admit this binary blocks it.
    let newer = header(identity, 3, 1)?;
    let blocked = at(2, 1)?.assess(staged_beside(active, newer));
    let unfinished = RefusalReason::RebuildUnfinished {
        rebuild_schema: schema(3),
    };
    assert_eq!(
        blocked.decision(),
        &AdmissionDecision::Blocked {
            actor: writer,
            work: SchemaWork::RebuildDerived(newer),
            unmet: vec![unfinished.clone()],
        }
    );
    assert_eq!(
        blocked.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired)
    );
    assert_eq!(
        blocked.disposition(AdmissionRole::Writer),
        Disposition::Refuse(unfinished)
    );

    // One that will exclude it refuses.
    assert_refused_everywhere(
        &at(2, 1)?.assess(staged_beside(active, header(identity, 3, 3)?)),
        ReasonCode::StoreNewerThanBinary,
        Remedy::UseCompatibleBinary,
    );
    assert_staged_generation_contradictions(engine, identity)
}

fn assert_staged_generation_contradictions(
    engine: StoreEngine,
    identity: StoreIdentity,
) -> TestResult {
    let context = AdmissionContext::new(support(engine, identity, 2, 2, Vec::new())?, NETWORK);
    let active = header(identity, 1, 1)?;
    let other = if identity == StoreIdentity::Wallet {
        StoreIdentity::MaterializedViews
    } else {
        StoreIdentity::Wallet
    };
    let testnet = StoreHeader::new(identity, Network::ZcashTestnet, schema(2), schema(2))
        .ok_or("invalid header")?;
    assert_refused_everywhere(
        &context.assess(staged_beside(active, header(other, 2, 2)?)),
        ReasonCode::StoreIdentityMismatch,
        Remedy::CheckStorePath,
    );
    assert_refused_everywhere(
        &context.assess(staged_beside(active, testnet)),
        ReasonCode::ChainEpochNetworkMismatch,
        Remedy::CheckStorePath,
    );
    let staged = header(identity, 2, 2)?;
    let canonical_context = AdmissionContext::new(canonical_v3(engine)?, NETWORK);
    for (context, observation) in [
        (
            &context,
            staged_beside(active, staged).with_rebuild(RebuildState::Unfinished),
        ),
        (
            &context,
            StoreObservation::new(StoreContents::Empty).with_staged_generation(staged),
        ),
        (
            &canonical_context,
            staged_beside(header(StoreIdentity::Canonical, 3, 3)?, staged),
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
    Ok(())
}
