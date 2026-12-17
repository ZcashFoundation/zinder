//! Wallet schema probe behavior on real ephemeral `RocksDB` stores,
//! on Unix targets.

use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    path::{Path, PathBuf},
    time::SystemTime,
};

use rust_rocksdb::{DB, Options};
use tempfile::TempDir;
use zinder_core::{BlockHash, BlockHeight, BlockId, Network};
use zinder_store::rocksdb_schema_probe::{
    MAXIMUM_PROBED_COLUMN_FAMILIES, MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES,
    RocksDbSchemaProbeError,
};
use zinder_store::{
    RocksDbResourceBudget,
    rocksdb_schema_probe::{
        DerivedStoreReadiness, MIGRATION_JOURNAL_KEY, STORE_HEADER_KEY, STORE_READINESS_KEY,
    },
    schema_admission::{
        ActiveCursor, Actor, AdmissionContext, AdmissionDecision, AdmissionRole, AdmittedSchema,
        CursorHistory, Disposition, Estimate, FenceOrder, GenerationObservation, HeaderDefect,
        JournalState, ReasonCode, RebuildCause, RebuildRequirements, RebuildState, RefusalReason,
        RequiredInput, STORE_HEADER_MAGIC, SchemaAssessment, SchemaSupport, SchemaVersion,
        SchemaWork, SourceBinding, SourceEvidence, StoreContents, StoreEngine, StoreHeader,
        StoreIdentity, StoreObservation,
    },
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture,
    network_upgrade_fixtures::sample_regtest_upgrade_activations,
};
use zinder_wallet_projection::{WALLET_STORE_CONTROL_KEY, WalletProjectionBuildPlan};

use crate::schema_probe::PRE_BASELINE_WALLET_FAMILIES;
use crate::{
    RocksDbWalletBuildOptions, RocksDbWalletBuildStore, RocksDbWalletError, RocksDbWalletStore,
    build_wallet_from_canonical,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const NETWORK: Network = Network::ZcashRegtest;

fn schema(number: u16) -> TestResult<SchemaVersion> {
    SchemaVersion::new(number).ok_or_else(|| "schema zero".into())
}

fn header(identity: StoreIdentity, network: Network, s: u16, f: u16) -> TestResult<StoreHeader> {
    StoreHeader::new(identity, network, schema(s)?, schema(f)?)
        .ok_or_else(|| "floor above schema".into())
}

fn wallet_header(s: u16, f: u16) -> TestResult<Vec<u8>> {
    Ok(header(StoreIdentity::Wallet, NETWORK, s, f)?.encode())
}

fn context() -> AdmissionContext {
    AdmissionContext::new(RocksDbWalletStore::schema_support(), NETWORK)
}

fn decision(observation: &StoreObservation) -> AdmissionDecision {
    context().assess(*observation).decision().clone()
}

/// What a binary built for wallet schema `binary` supports.
fn support_at(binary: u16) -> TestResult<SchemaSupport> {
    SchemaSupport::new(
        StoreEngine::RocksDb,
        StoreIdentity::Wallet,
        schema(binary)?,
        schema(binary)?,
        Vec::new(),
    )
    .ok_or_else(|| "invalid support".into())
}

/// The decision of a binary built for wallet schema `binary`.
fn decision_at(binary: u16, observation: &StoreObservation) -> TestResult<AdmissionDecision> {
    Ok(AdmissionContext::new(support_at(binary)?, NETWORK)
        .assess(*observation)
        .decision()
        .clone())
}

/// A writer built for wallet schema `binary` that lacks every rebuild
/// prerequisite: its rebuild reads the node and the canonical store and
/// reserves 100 bytes, and it has only the node and 99 free bytes.
fn short_context(binary: u16) -> TestResult<AdmissionContext> {
    let requirements = RebuildRequirements::new()
        .with_space_bytes(Estimate::AtMost(100))
        .requiring(RequiredInput::Node);
    let support = support_at(binary)?
        .with_rebuild_requirements(requirements)
        .ok_or("derived stores declare rebuild requirements")?;
    Ok(AdmissionContext::new(support, NETWORK)
        .with_available_inputs([RequiredInput::Node])
        .with_free_bytes(99))
}

/// The writer performs `work`, a rebuild that reads the canonical store,
/// only once its process recorded that it observed that store.
///
/// Unobserved inputs make it check them, an explicit empty observation
/// refuses it, and a confirmed one performs. Readers wait every time.
fn assert_rebuild_needs_observed_inputs(observation: &StoreObservation, work: SchemaWork) {
    let canonical = vec![RequiredInput::CanonicalStore];
    let pending = AdmissionDecision::Pending {
        actor: Actor::StoreWriter,
        work: work.clone(),
    };
    let unobserved = context().assess(*observation);
    assert_eq!(unobserved.decision(), &pending);
    assert_eq!(
        unobserved.disposition(AdmissionRole::Writer),
        Disposition::CheckInputs(canonical.clone())
    );
    let missing_input = RefusalReason::UpgradeInputMissing {
        missing: canonical.clone(),
    };
    let missing = context()
        .with_available_inputs(Vec::new())
        .assess(*observation);
    assert_eq!(
        missing.decision(),
        &AdmissionDecision::Blocked {
            actor: Actor::StoreWriter,
            work: work.clone(),
            unmet: vec![missing_input.clone()],
        }
    );
    assert_eq!(
        missing.disposition(AdmissionRole::Writer),
        Disposition::Refuse(missing_input)
    );
    let confirmed = context()
        .with_available_inputs(canonical)
        .assess(*observation);
    assert_eq!(confirmed.decision(), &pending);
    assert_eq!(
        confirmed.disposition(AdmissionRole::Writer),
        Disposition::Perform(work)
    );
    for assessment in [&unobserved, &missing, &confirmed] {
        assert_eq!(
            assessment.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::RebuildRequired)
        );
    }
}

/// The generation the probe observed at `path`, taken from the probe's own
/// observation through [`StoreObservation::active`], so a pair composed
/// from it holds exactly the facts the probe read.
///
/// The probe must also have observed `expected` and nothing else: a lone
/// store carries no staged generation, evidence, trigger, or request.
fn observed_generation(
    path: &Path,
    expected: GenerationObservation,
) -> TestResult<GenerationObservation> {
    let observation = observe_unchanged(path)?;
    if observation != StoreObservation::from(expected) {
        return Err(format!(
            "{}: observed {observation:?}, expected {expected:?}",
            path.display()
        )
        .into());
    }
    Ok(*observation.active())
}

fn admitted(observation: &StoreObservation) -> TestResult<AdmittedSchema> {
    let found = decision(observation);
    if let AdmissionDecision::Open(admitted) = found {
        return Ok(admitted);
    }
    Err(format!("expected an admitted store, found {found:?}").into())
}

fn readiness(state: DerivedStoreReadiness) -> (&'static [u8], Vec<u8>) {
    (STORE_READINESS_KEY, state.encode().to_vec())
}

fn rebuild_required(cause: RebuildCause) -> AdmissionDecision {
    AdmissionDecision::Refused(RefusalReason::RebuildRequired { cause })
}

/// A file's bytes and mtime.
type FileState = (Vec<u8>, SystemTime);

/// Every file under `path` with its state.
fn snapshot(path: &Path) -> TestResult<BTreeMap<PathBuf, FileState>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![path.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory)? {
            let entry = entry?;
            // `DirEntry::metadata` does not follow a symbolic link, so a
            // link records its target and a FIFO is never opened.
            let metadata = entry.metadata()?;
            if metadata.is_dir() {
                pending.push(entry.path());
                continue;
            }
            let state = if metadata.is_file() {
                std::fs::read(entry.path())?
            } else if metadata.is_symlink() {
                std::fs::read_link(entry.path())?
                    .into_os_string()
                    .into_encoded_bytes()
            } else {
                format!("{:?}", metadata.file_type()).into_bytes()
            };
            files.insert(
                entry.path().strip_prefix(path)?.to_path_buf(),
                (state, metadata.modified()?),
            );
        }
    }
    Ok(files)
}

/// Observes `path` and requires that nothing under it changed.
fn observe_unchanged(path: &Path) -> TestResult<StoreObservation> {
    let before = snapshot(path)?;
    let observation = RocksDbWalletStore::observe_schema(path)?;
    assert_eq!(snapshot(path)?, before, "the probe changed the store");
    Ok(observation)
}

/// Opens every family of the store at `path` as a raw primary.
fn open_raw(path: &Path) -> TestResult<DB> {
    let families = DB::list_cf(&Options::default(), path)?;
    Ok(DB::open_cf(&Options::default(), path, families)?)
}

/// Writes `records` into the default family of the store at `path`, creating
/// it when needed, and closes it.
fn put_closed(path: &Path, records: &[(&[u8], Vec<u8>)]) -> TestResult {
    put_closed_with(path, &[], records)
}

/// Writes `records` into the default family of the store at `path`, creating
/// it and `families` when needed, and closes it.
fn put_closed_with(path: &Path, families: &[&str], records: &[(&[u8], Vec<u8>)]) -> TestResult {
    let db = if path.join("CURRENT").is_file() {
        open_raw(path)?
    } else {
        let mut options = Options::default();
        options.create_if_missing(true);
        options.create_missing_column_families(true);
        DB::open_cf(&options, path, families)?
    };
    for (key, record) in records {
        db.put(key, record)?;
    }
    db.flush()?;
    Ok(())
}

fn delete_closed(path: &Path, key: &[u8]) -> TestResult {
    let db = open_raw(path)?;
    db.delete(key)?;
    db.flush()?;
    Ok(())
}

/// Creates a 0.x BUILDING wallet store through the production builder.
fn building_store(path: &Path) -> TestResult {
    let settled_tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));
    drop(RocksDbWalletBuildStore::create_fresh(
        path,
        NETWORK,
        WalletProjectionBuildPlan::new(settled_tip),
        0,
        RocksDbResourceBudget::for_local_tests(),
    )?);
    Ok(())
}

/// Builds a READY 0.x wallet store from a published canonical store and
/// returns the canonical fixture that keeps its source alive.
fn ready_store(path: &Path) -> TestResult<CanonicalWriterFixture> {
    let chain = ChainFixture::new(NETWORK).extend_blocks(3);
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain),
        &sample_regtest_upgrade_activations(),
    )?;
    let outcome = build_wallet_from_canonical(
        writer.canonical_primary()?,
        path,
        RocksDbWalletBuildOptions::for_local_tests(),
    )?;
    drop(outcome.store);
    Ok(writer)
}

fn control(path: &Path) -> TestResult<Vec<u8>> {
    open_raw(path)?
        .get(WALLET_STORE_CONTROL_KEY)?
        .ok_or_else(|| "wallet control missing".into())
}

#[test]
fn missing_and_empty_locations_are_empty_and_anything_else_is_unrecognized() -> TestResult {
    let temporary = TempDir::new()?;
    let missing = temporary.path().join("missing");
    assert_eq!(
        RocksDbWalletStore::observe_schema(&missing)?,
        StoreObservation::new(StoreContents::Empty)
    );
    assert!(!missing.exists(), "the probe created the path");
    let empty = temporary.path().join("empty");
    std::fs::create_dir(&empty)?;
    assert_eq!(
        observe_unchanged(&empty)?,
        StoreObservation::new(StoreContents::Empty)
    );

    let file = temporary.path().join("file");
    std::fs::write(&file, b"wallet")?;
    let foreign = temporary.path().join("foreign");
    std::fs::create_dir(&foreign)?;
    std::fs::write(foreign.join("notes"), b"wallet")?;
    let recordless = temporary.path().join("recordless");
    put_closed(&recordless, &[])?;
    for location in [&file, &foreign, &recordless] {
        assert_eq!(
            RocksDbWalletStore::observe_schema(location)?,
            StoreObservation::new(StoreContents::Unrecognized),
            "{}",
            location.display()
        );
    }
    Ok(())
}

#[test]
fn zero_x_building_and_ready_wallets_are_pre_baseline_and_still_open_as_before() -> TestResult {
    let temporary = TempDir::new()?;
    let building = temporary.path().join("building");
    building_store(&building)?;
    let ready = temporary.path().join("ready");
    let _canonical = ready_store(&ready)?;

    for path in [&building, &ready] {
        let observation = observe_unchanged(path)?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::PreBaseline)
        );
        assert_eq!(
            decision(&observation),
            rebuild_required(RebuildCause::PreBaseline)
        );
    }

    // The 0.x runtime admits its own stores exactly as before the probe.
    drop(RocksDbWalletBuildStore::open(
        &building,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
    )?);
    assert!(crate::RocksDbWalletSecondary::primary_is_ready(
        &ready, NETWORK
    )?);
    drop(RocksDbWalletStore::open_ready_for_following(
        &ready,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
    )?);
    Ok(())
}

/// The prefix every 0.x wallet control shares, for `schema` and the test
/// network, followed by `rest`.
fn zero_x_control(schema: u16, value_encoding: u16, network: u32, rest: &[u8]) -> Vec<u8> {
    [
        b"wallet".as_slice(),
        &schema.to_be_bytes(),
        &value_encoding.to_be_bytes(),
        &network.to_be_bytes(),
        rest,
    ]
    .concat()
}

#[test]
fn zero_x_recognition_needs_the_shared_prefix_the_families_and_a_lone_control() -> TestResult {
    let temporary = TempDir::new()?;
    let regtest = NETWORK.id();
    let cases: [(&str, Vec<u8>, StoreContents); 9] = [
        (
            "schema-1",
            zero_x_control(1, 1, regtest, b"rest"),
            StoreContents::PreBaseline,
        ),
        (
            "schema-6-prefix-only",
            zero_x_control(6, 4, regtest, b""),
            StoreContents::PreBaseline,
        ),
        (
            "schema-0",
            zero_x_control(0, 4, regtest, b"rest"),
            StoreContents::Unrecognized,
        ),
        (
            "value-encoding-0",
            zero_x_control(6, 0, regtest, b"rest"),
            StoreContents::Unrecognized,
        ),
        (
            "unknown-network",
            zero_x_control(6, 4, 0xdead_beef, b"rest"),
            StoreContents::Unrecognized,
        ),
        (
            "eight-byte-prefix",
            b"wallet\x00\x06".to_vec(),
            StoreContents::Unrecognized,
        ),
        (
            "truncated-network",
            zero_x_control(6, 4, regtest, b"")[..13].to_vec(),
            StoreContents::Unrecognized,
        ),
        (
            "canonical",
            b"canonical\x09\x00rest-of-a-control".to_vec(),
            StoreContents::Unrecognized,
        ),
        (
            "other",
            b"walrus\x00\x06\x00\x04\x00\x00\x00\x00".to_vec(),
            StoreContents::Unrecognized,
        ),
    ];
    for (name, record, expected) in cases {
        let path = temporary.path().join(name);
        put_closed_with(
            &path,
            &PRE_BASELINE_WALLET_FAMILIES,
            &[(WALLET_STORE_CONTROL_KEY, record)],
        )?;
        assert_eq!(
            observe_unchanged(&path)?,
            StoreObservation::new(expected),
            "{name}"
        );
    }
    Ok(())
}

#[test]
fn a_valid_zero_x_control_needs_the_shared_families_and_a_lone_default_record() -> TestResult {
    let temporary = TempDir::new()?;
    let regtest = NETWORK.id();
    // The same valid control is not a 0.x wallet without every family all
    // 0.x schemas created, or beside any other default-family record.
    let valid = zero_x_control(6, 4, regtest, b"rest");
    let without_family = temporary.path().join("without-family");
    put_closed_with(
        &without_family,
        &PRE_BASELINE_WALLET_FAMILIES[1..],
        &[(WALLET_STORE_CONTROL_KEY, valid.clone())],
    )?;
    let beside_other = temporary.path().join("beside-other");
    put_closed_with(
        &beside_other,
        &PRE_BASELINE_WALLET_FAMILIES,
        &[
            (WALLET_STORE_CONTROL_KEY, valid.clone()),
            (b"another_key", b"x".to_vec()),
        ],
    )?;
    let control_elsewhere = temporary.path().join("control-elsewhere");
    put_closed_with(
        &control_elsewhere,
        &PRE_BASELINE_WALLET_FAMILIES,
        &[(b"store_contro", valid)],
    )?;
    for path in [&without_family, &beside_other, &control_elsewhere] {
        assert_eq!(
            observe_unchanged(path)?,
            StoreObservation::new(StoreContents::Unrecognized),
            "{}",
            path.display()
        );
    }
    Ok(())
}

#[test]
fn the_stable_readiness_record_decides_a_header_never_the_zero_x_control() -> TestResult {
    let temporary = TempDir::new()?;
    let baseline = header(StoreIdentity::Wallet, NETWORK, 1, 1)?;
    // A 0.x BUILDING control beside READY readiness opens, and a 0.x READY
    // control beside BUILDING readiness is unfinished: only the stable record
    // is a header-bearing store's readiness.
    let ready = temporary.path().join("ready");
    building_store(&ready)?;
    put_closed(
        &ready,
        &[
            (STORE_HEADER_KEY, baseline.encode()),
            readiness(DerivedStoreReadiness::Ready),
        ],
    )?;
    let building = temporary.path().join("building");
    let _canonical = ready_store(&building)?;
    put_closed(
        &building,
        &[
            (STORE_HEADER_KEY, baseline.encode()),
            readiness(DerivedStoreReadiness::Building),
        ],
    )?;

    let observation = observe_unchanged(&ready)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(baseline))
    );
    assert_eq!(admitted(&observation)?.store(), baseline);

    let observation = observe_unchanged(&building)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(baseline))
            .with_rebuild(RebuildState::Unfinished)
    );
    assert_rebuild_needs_observed_inputs(&observation, SchemaWork::RebuildDerived(baseline));

    // The 0.x runtime refuses the 1.x layout rather than admitting it.
    assert!(matches!(
        RocksDbWalletBuildStore::open(&ready, NETWORK, RocksDbResourceBudget::for_local_tests()),
        Err(RocksDbWalletError::StoreControlCardinalityMismatch)
    ));
    Ok(())
}

#[test]
fn unreadable_readiness_refuses_at_every_schema_and_is_never_ready() -> TestResult {
    let temporary = TempDir::new()?;
    let source = temporary.path().join("source");
    building_store(&source)?;
    let mut truncated = DerivedStoreReadiness::Ready.encode().to_vec();
    truncated.pop();
    let mut unknown_state = DerivedStoreReadiness::Ready.encode();
    unknown_state[8] = 9;
    let mut foreign_magic = DerivedStoreReadiness::Building.encode();
    foreign_magic[..4].copy_from_slice(b"ZNDR");
    foreign_magic[4..8].copy_from_slice(b"XXXX");

    for (name, record) in [
        ("missing", None),
        ("truncated", Some(truncated)),
        ("unknown-state", Some(unknown_state.to_vec())),
        ("foreign-magic", Some(foreign_magic.to_vec())),
        ("zero-x-control", Some(control(&source)?)),
    ] {
        let path = temporary.path().join(name);
        let mut records: Vec<(&[u8], Vec<u8>)> = vec![(STORE_HEADER_KEY, wallet_header(1, 1)?)];
        if let Some(record) = record {
            records.push((STORE_READINESS_KEY, record));
        }
        put_closed(&path, &records)?;
        let observation = observe_unchanged(&path)?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::Header(header(
                StoreIdentity::Wallet,
                NETWORK,
                1,
                1
            )?))
            .with_rebuild(RebuildState::Unreadable),
            "{name}"
        );
        let assessment = context().assess(observation);
        assert_eq!(
            assessment.decision(),
            &rebuild_required(RebuildCause::UnreadableReadiness),
            "{name}"
        );
        for role in [AdmissionRole::Writer, AdmissionRole::Reader] {
            assert!(
                matches!(assessment.disposition(role), Disposition::Refuse(_)),
                "{name}"
            );
        }
        // A newer binary refuses the stale store's unreadable readiness too,
        // rather than rebuilding over it.
        assert_eq!(
            decision_at(2, &observation)?,
            rebuild_required(RebuildCause::UnreadableReadiness),
            "{name}"
        );
    }
    Ok(())
}

#[test]
fn readiness_follows_the_floor_and_schema_relation() -> TestResult {
    let temporary = TempDir::new()?;
    let store = |name: &str, s: u16, f: u16, state| -> TestResult<StoreObservation> {
        let path = temporary.path().join(name);
        put_closed(
            &path,
            &[(STORE_HEADER_KEY, wallet_header(s, f)?), readiness(state)],
        )?;
        observe_unchanged(&path)
    };

    // F <= B < S: a READY newer store opens and keeps its additions; an
    // unfinished one waits for a writer of its own schema.
    assert!(matches!(
        decision(&store("newer-ready", 2, 1, DerivedStoreReadiness::Ready)?),
        AdmissionDecision::Open(admitted) if admitted.has_newer_additions()
    ));
    let newer = header(StoreIdentity::Wallet, NETWORK, 2, 1)?;
    assert_eq!(
        decision(&store(
            "newer-building",
            2,
            1,
            DerivedStoreReadiness::Building
        )?),
        AdmissionDecision::Blocked {
            actor: Actor::StoreWriter,
            work: SchemaWork::RebuildDerived(newer),
            unmet: vec![RefusalReason::RebuildUnfinished {
                rebuild_schema: schema(2)?,
            }],
        }
    );

    // B > S: a binary built for schema 2 never resumes a stale schema-1
    // store, finished or not; its writer rebuilds afresh.
    let fresh = header(StoreIdentity::Wallet, NETWORK, 2, 2)?;
    for (name, state, rebuild) in [
        (
            "stale-building",
            DerivedStoreReadiness::Building,
            RebuildState::Unfinished,
        ),
        (
            "stale-ready",
            DerivedStoreReadiness::Ready,
            RebuildState::Absent,
        ),
    ] {
        let observation = store(name, 1, 1, state)?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::Header(header(
                StoreIdentity::Wallet,
                NETWORK,
                1,
                1
            )?))
            .with_rebuild(rebuild),
            "{name}"
        );
        assert_eq!(
            decision_at(2, &observation)?,
            AdmissionDecision::Pending {
                actor: Actor::StoreWriter,
                work: SchemaWork::RebuildDerived(fresh),
            },
            "{name}"
        );
    }

    // B < F: refused whatever the readiness.
    for state in [
        DerivedStoreReadiness::Building,
        DerivedStoreReadiness::Ready,
    ] {
        assert_eq!(
            decision(&store(&format!("floor-{state:?}"), 3, 2, state)?),
            AdmissionDecision::Refused(RefusalReason::StoreNewerThanBinary {
                minimum_schema: schema(2)?,
            })
        );
    }
    Ok(())
}

/// Source evidence for a staged store, without a READY active cursor.
///
/// The stage's cursor has `history` and applied source events through
/// `applied`, beside a source whose oldest retained event is `oldest`.
fn stage_evidence(history: CursorHistory, applied: u64, oldest: u64) -> TestResult<SourceEvidence> {
    let oldest = NonZeroU64::new(oldest).ok_or("a source retains an event")?;
    Ok(SourceEvidence::new(
        history,
        SourceBinding::Matches,
        applied,
        oldest,
    ))
}

/// Source evidence for a staged store beside a verified READY active store.
///
/// The stage's cursor has `history` and applied source events through
/// `applied`, beside a source whose oldest retained event is `oldest` and a
/// READY active store verified in the serving history that applied through
/// event 9.
fn evidence_beside_verified(
    history: CursorHistory,
    applied: u64,
    oldest: u64,
) -> TestResult<SourceEvidence> {
    Ok(stage_evidence(history, applied, oldest)?
        .with_active_cursor(ActiveCursor::new(CursorHistory::Verified, 9)))
}

/// Source evidence for a stage verified in the serving history.
///
/// The stage applied source events through `applied`, beside a source whose
/// oldest retained event is `oldest` and a READY active store verified there
/// that applied through event 9.
fn staged_evidence(applied: u64, oldest: u64) -> TestResult<SourceEvidence> {
    evidence_beside_verified(CursorHistory::Verified, applied, oldest)
}

/// Source evidence for a stage level with a verified READY active store
/// whose recorded fence has `binding` on the source's current branch.
///
/// Both cursors are verified in the serving history and applied through
/// event 9, and the source retains every event.
fn fence_evidence(binding: SourceBinding) -> TestResult<SourceEvidence> {
    let oldest = NonZeroU64::new(1).ok_or("a source retains an event")?;
    Ok(
        SourceEvidence::new(CursorHistory::Verified, binding, 9, oldest)
            .with_active_cursor(ActiveCursor::new(CursorHistory::Verified, 9)),
    )
}

/// The event that committed the serving source's tip beside an active store
/// whose fence the source abandoned.
const SOURCE_TIP: u64 = 104;

/// Source evidence for a verified stage beside an abandoned active fence.
///
/// The stage applied source events through `applied` of the serving
/// history, beside a READY active store at event 105 of a replaced history
/// whose fence left the source's branch, and the event `tip` that committed
/// the source's tip when the engine read it. Event numbers of the two
/// histories never compare; only `tip` places the stage.
fn off_branch_evidence(applied: u64, tip: Option<u64>) -> TestResult<SourceEvidence> {
    let found = stage_evidence(CursorHistory::Verified, applied, 1)?.with_active_cursor(
        ActiveCursor::new(CursorHistory::LineageDiffers, 105)
            .with_fence_order(FenceOrder::ActiveOffBranch),
    );
    Ok(tip.map_or(found, |tip| found.with_source_tip_event(tip)))
}

/// The writer built for the staged schema performs `work` on the READY
/// stage observed in `observed` only once it reads the canonical store.
///
/// A `writer` that recorded no inputs checks them first, and readers of the
/// staged schema wait. Without the canonical store nothing is checked,
/// promoted, caught up, or replaced; with it, only work that
/// `reserves_space` still needs the free space a replacement reserves.
fn assert_finished_stage_step(
    writer: &AdmissionContext,
    observed: &StoreObservation,
    work: SchemaWork,
    reserves_space: bool,
) -> TestResult {
    let label = format!("{work:?}");
    let unconfirmed = writer.assess(*observed);
    assert_eq!(
        unconfirmed.decision(),
        &AdmissionDecision::Pending {
            actor: Actor::StoreWriter,
            work: work.clone(),
        },
        "{label}"
    );
    assert_eq!(
        unconfirmed.disposition(AdmissionRole::Writer),
        Disposition::CheckInputs(vec![RequiredInput::CanonicalStore]),
        "{label}"
    );
    let confirmed = writer
        .clone()
        .with_available_inputs([RequiredInput::CanonicalStore])
        .assess(*observed);
    assert_eq!(
        confirmed.disposition(AdmissionRole::Writer),
        Disposition::Perform(work.clone()),
        "{label}"
    );
    for assessment in [&unconfirmed, &confirmed] {
        assert_eq!(
            assessment.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{label}"
        );
    }

    assert_short_stage_step(observed, work, reserves_space, &label)
}

/// A stage step short of free space blocks its writer and keeps readers
/// waiting.
///
/// Without the canonical store the writer is refused with that missing
/// input first. With it, only work that `reserves_space` stays blocked, on
/// the free space a replacement reserves.
fn assert_short_stage_step(
    observed: &StoreObservation,
    work: SchemaWork,
    reserves_space: bool,
    label: &str,
) -> TestResult {
    let short_space = RefusalReason::InsufficientSpace {
        required_bytes: 100,
        available_bytes: 99,
    };
    let short = short_context(2)?;
    let mut unmet = vec![RefusalReason::UpgradeInputMissing {
        missing: vec![RequiredInput::CanonicalStore],
    }];
    unmet.extend(reserves_space.then(|| short_space.clone()));
    let without_inputs = short.assess(*observed);
    assert_eq!(
        without_inputs.decision(),
        &AdmissionDecision::Blocked {
            actor: Actor::StoreWriter,
            work: work.clone(),
            unmet,
        },
        "{label}"
    );
    assert_blocked_roles(
        &without_inputs,
        &RefusalReason::UpgradeInputMissing {
            missing: vec![RequiredInput::CanonicalStore],
        },
        label,
    );
    let with_inputs = short
        .with_available_inputs([RequiredInput::Node, RequiredInput::CanonicalStore])
        .assess(*observed);
    if reserves_space {
        assert_eq!(
            with_inputs.decision(),
            &AdmissionDecision::Blocked {
                actor: Actor::StoreWriter,
                work,
                unmet: vec![short_space.clone()],
            },
            "{label}"
        );
        assert_blocked_roles(&with_inputs, &short_space, label);
    } else {
        assert_eq!(
            with_inputs.decision(),
            &AdmissionDecision::Pending {
                actor: Actor::StoreWriter,
                work: work.clone(),
            },
            "{label}"
        );
        assert_eq!(
            with_inputs.disposition(AdmissionRole::Writer),
            Disposition::Perform(work),
            "{label}"
        );
    }
    Ok(())
}

/// A blocked stage step refuses its writer with the first unmet
/// prerequisite, `refusal`, and keeps readers waiting for the rebuild.
fn assert_blocked_roles(assessment: &SchemaAssessment, refusal: &RefusalReason, label: &str) {
    assert_eq!(
        assessment.disposition(AdmissionRole::Writer),
        Disposition::Refuse(refusal.clone()),
        "{label}"
    );
    assert_eq!(
        assessment.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired),
        "{label}"
    );
}

/// The work each source evidence asks of the writer for a READY stage at
/// `staged_header`, and whether that work reserves a replacement's space.
///
/// The probe reports no source evidence, so the first step is the stage
/// check the writer performs without any.
fn ready_stage_steps(
    staged_header: StoreHeader,
) -> TestResult<Vec<(Option<SourceEvidence>, SchemaWork, bool)>> {
    Ok(vec![
        (None, SchemaWork::CheckStagedSource(staged_header), false),
        (
            Some(staged_evidence(9, 1)?),
            SchemaWork::PromoteDerived(staged_header),
            false,
        ),
        (
            Some(staged_evidence(8, 9)?),
            SchemaWork::CatchUpDerived(staged_header),
            false,
        ),
        (
            Some(staged_evidence(8, 10)?),
            SchemaWork::ReplaceDerived(staged_header),
            true,
        ),
        (
            Some(evidence_beside_verified(
                CursorHistory::LineageDiffers,
                9,
                1,
            )?),
            SchemaWork::ReplaceDerived(staged_header),
            true,
        ),
        (
            Some(evidence_beside_verified(CursorHistory::EventDiffers, 9, 1)?),
            SchemaWork::ReplaceDerived(staged_header),
            true,
        ),
        (
            Some(fence_evidence(SourceBinding::FenceReorganized)?),
            SchemaWork::CatchUpDerived(staged_header),
            false,
        ),
        (
            Some(fence_evidence(SourceBinding::FenceDiverged)?),
            SchemaWork::ReplaceDerived(staged_header),
            true,
        ),
        (
            Some(off_branch_evidence(SOURCE_TIP, Some(SOURCE_TIP))?),
            SchemaWork::PromoteDerived(staged_header),
            false,
        ),
        (
            Some(off_branch_evidence(SOURCE_TIP - 1, Some(SOURCE_TIP))?),
            SchemaWork::CatchUpDerived(staged_header),
            false,
        ),
        (
            Some(off_branch_evidence(SOURCE_TIP, None)?),
            SchemaWork::CheckStagedSource(staged_header),
            false,
        ),
    ])
}

/// The staged schema's writer switches to a READY stage only on current
/// source evidence, and rebuilds an unfinished stage only with the rebuild's
/// prerequisites.
///
/// Beside `ready_pair`, a READY stage and its header alone switch nothing:
/// the probe reports no source evidence, so without the engine's evidence
/// the writer checks the stage's source ([`ready_stage_steps`]). Current evidence promotes it, a
/// stage behind the READY active store catches up, and one whose next event
/// the source no longer retains is replaced by a fresh store. A stage whose
/// cursor carries another lineage, or whose event did not commit its tip,
/// is replaced even when its numbers look current. A stage whose fence
/// left the source's branch in a reorg its writer can follow catches up
/// even level with the active store, and one whose fence the source can no
/// longer move back is replaced. Beside an active store of a replaced
/// history whose fence left the source's branch, only the source's tip
/// places the stage: at the tip it is promoted, below it it catches up, and
/// without the tip its position stays unknown. The unfinished stage beside
/// `building_pair` is rebuilt.
fn assert_writer_work(
    writer: &AdmissionContext,
    ready_pair: &StoreObservation,
    building_pair: &StoreObservation,
    staged_header: StoreHeader,
) -> TestResult {
    for (evidence, work, reserves_space) in ready_stage_steps(staged_header)? {
        let observed = evidence.map_or(*ready_pair, |found| {
            ready_pair.with_staged_source_evidence(found)
        });
        assert_finished_stage_step(writer, &observed, work, reserves_space)?;
    }

    let rebuild = SchemaWork::RebuildDerived(staged_header);
    let staged = writer.assess(*building_pair);
    assert_eq!(
        staged.decision(),
        &AdmissionDecision::Pending {
            actor: Actor::StoreWriter,
            work: rebuild.clone(),
        }
    );
    assert_eq!(
        staged.disposition(AdmissionRole::Writer),
        Disposition::CheckInputs(vec![RequiredInput::CanonicalStore])
    );
    let confirmed = writer
        .clone()
        .with_available_inputs([RequiredInput::CanonicalStore])
        .assess(*building_pair);
    assert_eq!(confirmed.decision(), staged.decision());
    assert_eq!(
        confirmed.disposition(AdmissionRole::Writer),
        Disposition::Perform(rebuild.clone())
    );
    let blocked = short_context(2)?.assess(*building_pair);
    assert_blocked_roles(
        &blocked,
        &RefusalReason::UpgradeInputMissing {
            missing: vec![RequiredInput::CanonicalStore],
        },
        "unfinished stage",
    );
    assert_eq!(
        blocked.decision(),
        &AdmissionDecision::Blocked {
            actor: Actor::StoreWriter,
            work: rebuild,
            unmet: vec![
                RefusalReason::UpgradeInputMissing {
                    missing: vec![RequiredInput::CanonicalStore],
                },
                RefusalReason::InsufficientSpace {
                    required_bytes: 100,
                    available_bytes: 99,
                },
            ],
        }
    );
    Ok(())
}

/// A stage probed as a store of its own keeps its journal and readiness.
///
/// The pair composes the probed active generation with the staged
/// generation the stage's own probe returned, never one the caller built.
#[test]
fn a_probed_stage_keeps_its_journal_and_readiness_in_the_pair() -> TestResult {
    let temporary = TempDir::new()?;
    let active_path = temporary.path().join("active");
    put_closed(
        &active_path,
        &[
            (STORE_HEADER_KEY, wallet_header(1, 1)?),
            readiness(DerivedStoreReadiness::Ready),
        ],
    )?;
    let staged_path = temporary.path().join("staged");
    put_closed(
        &staged_path,
        &[
            (STORE_HEADER_KEY, wallet_header(2, 2)?),
            readiness(DerivedStoreReadiness::Building),
            (MIGRATION_JOURNAL_KEY, b"not a journal".to_vec()),
        ],
    )?;
    let active = observe_unchanged(&active_path)?;
    let staged = *observe_unchanged(&staged_path)?.active();
    assert_eq!(staged.journal(), JournalState::Unreadable);
    assert_eq!(staged.rebuild(), RebuildState::Unfinished);
    let staged_header = header(StoreIdentity::Wallet, NETWORK, 2, 2)?;
    assert_eq!(
        active.with_staged_generation(staged),
        StoreObservation::new(StoreContents::Header(header(
            StoreIdentity::Wallet,
            NETWORK,
            1,
            1
        )?))
        .with_staged_generation(
            GenerationObservation::new(StoreContents::Header(staged_header))
                .with_journal(JournalState::Unreadable)
                .with_rebuild(RebuildState::Unfinished)
        )
    );
    let writer = AdmissionContext::new(support_at(2)?, NETWORK)
        .with_available_inputs([RequiredInput::CanonicalStore]);
    let without_journal = active.with_staged_generation(staged.with_journal(JournalState::Absent));
    assert_ne!(
        writer
            .assess(active.with_staged_generation(staged))
            .decision(),
        writer.assess(without_journal).decision(),
        "the stage's journal must reach the decision"
    );
    Ok(())
}

/// Observed active and staged wallet stores compose with the replacement model.
///
/// The writer marks a staged wallet store READY before it switches the active-set
/// pointer, but a READY newer stage and its header alone never switch
/// readers: the staged schema's writer validates the stage against the
/// canonical store and promotes it only on current source evidence, and
/// the rebuild's inputs and space still gate building an unfinished stage.
/// A stage whose readiness cannot be read is refused, never promoted or
/// rebuilt, and a binary the READY active wallet store admits keeps serving it
/// whatever the stage holds, evidence included.
#[test]
fn observed_wallet_generations_compose_into_promotion_and_rebuild() -> TestResult {
    let temporary = TempDir::new()?;
    let observe = |name: &str, s: u16, readiness: Option<Vec<u8>>, rebuild| -> TestResult<_> {
        let path = temporary.path().join(name);
        let mut records: Vec<(&[u8], Vec<u8>)> = vec![(STORE_HEADER_KEY, wallet_header(s, s)?)];
        records.extend(readiness.map(|record| (STORE_READINESS_KEY, record)));
        put_closed(&path, &records)?;
        let found = header(StoreIdentity::Wallet, NETWORK, s, s)?;
        observed_generation(
            &path,
            GenerationObservation::new(StoreContents::Header(found)).with_rebuild(rebuild),
        )
    };
    let ready = || Some(DerivedStoreReadiness::Ready.encode().to_vec());
    let building = Some(DerivedStoreReadiness::Building.encode().to_vec());
    let active = observe("active", 1, ready(), RebuildState::Absent)?;
    let staged_ready = observe("staged-ready", 2, ready(), RebuildState::Absent)?;
    let staged_building = observe("staged-building", 2, building, RebuildState::Unfinished)?;
    let unreadable = [
        observe(
            "staged-garbage",
            2,
            Some(b"garbage".to_vec()),
            RebuildState::Unreadable,
        )?,
        observe("staged-missing", 2, None, RebuildState::Unreadable)?,
    ];
    let beside = |staged| StoreObservation::from(active).with_staged_generation(staged);
    let active_header = header(StoreIdentity::Wallet, NETWORK, 1, 1)?;
    let staged_header = header(StoreIdentity::Wallet, NETWORK, 2, 2)?;
    let writer = AdmissionContext::new(support_at(2)?, NETWORK);
    assert_writer_work(
        &writer,
        &beside(staged_ready),
        &beside(staged_building),
        staged_header,
    )?;

    for staged in unreadable {
        for context in [&writer, &short_context(2)?] {
            assert_eq!(
                context.assess(beside(staged)).decision(),
                &AdmissionDecision::Refused(RefusalReason::StagedGenerationUnusable {
                    cause: RebuildCause::UnreadableReadiness,
                }),
                "{staged:?}"
            );
        }
    }

    let current = staged_evidence(9, 1)?;
    let at_source_tip = off_branch_evidence(SOURCE_TIP, Some(SOURCE_TIP))?;
    for observed in [staged_ready, staged_building]
        .into_iter()
        .chain(unreadable)
        .flat_map(|staged| {
            [
                beside(staged),
                beside(staged).with_staged_source_evidence(current),
                beside(staged).with_staged_source_evidence(at_source_tip),
            ]
        })
    {
        let assessment = context().assess(observed);
        for role in [
            AdmissionRole::Writer,
            AdmissionRole::Reader,
            AdmissionRole::SchemaOwner,
        ] {
            assert!(
                matches!(
                    assessment.disposition(role),
                    Disposition::Open(admitted) if admitted.store() == active_header
                ),
                "{role:?} {observed:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn foreign_headers_refuse_before_readiness_matters() -> TestResult {
    let temporary = TempDir::new()?;
    let garbage: (&[u8], Vec<u8>) = (STORE_READINESS_KEY, b"garbage".to_vec());
    let cases = [
        (
            "canonical",
            header(StoreIdentity::Canonical, NETWORK, 1, 1)?,
            AdmissionDecision::Refused(RefusalReason::StoreIdentityMismatch {
                found: StoreIdentity::Canonical,
            }),
            RebuildState::Unreadable,
        ),
        (
            "views",
            header(StoreIdentity::MaterializedViews, NETWORK, 1, 1)?,
            AdmissionDecision::Refused(RefusalReason::StoreIdentityMismatch {
                found: StoreIdentity::MaterializedViews,
            }),
            RebuildState::Absent,
        ),
        (
            "testnet",
            header(StoreIdentity::Wallet, Network::ZcashTestnet, 1, 1)?,
            AdmissionDecision::Refused(RefusalReason::ChainEpochNetworkMismatch {
                found: Network::ZcashTestnet,
            }),
            RebuildState::Unreadable,
        ),
    ];
    // A canonical header has no readiness, so any record beside it is
    // unreadable. Another derived lineage's readiness is not this layout's to
    // read. A wallet header's is read whatever its network. The decision
    // refuses the lineage or network first in every case.
    for (name, found, expected, rebuild) in cases {
        let path = temporary.path().join(name);
        put_closed(
            &path,
            &[(STORE_HEADER_KEY, found.encode()), garbage.clone()],
        )?;
        let observation = observe_unchanged(&path)?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::Header(found)).with_rebuild(rebuild),
            "{name}"
        );
        assert_eq!(decision(&observation), expected, "{name}");
    }
    Ok(())
}

#[test]
fn damaged_one_x_metadata_is_never_pre_baseline() -> TestResult {
    let temporary = TempDir::new()?;
    let zero_x = temporary.path().join("zero-x");
    building_store(&zero_x)?;

    // A journal without a header beside a real 0.x control.
    put_closed(
        &zero_x,
        &[(MIGRATION_JOURNAL_KEY, b"not a journal".to_vec())],
    )?;
    let observation = observe_unchanged(&zero_x)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::InvalidHeader {
            defect: HeaderDefect::MissingHeader,
        })
        .with_journal(JournalState::Unreadable)
    );
    assert_eq!(
        decision(&observation),
        rebuild_required(RebuildCause::InvalidHeader {
            defect: HeaderDefect::MissingHeader,
        })
    );
    delete_closed(&zero_x, MIGRATION_JOURNAL_KEY)?;

    // A header defect outranks the 0.x control, readiness, and a journal.
    let mut collided = wallet_header(1, 1)?;
    collided[0] ^= 0xff;
    let oversized = [wallet_header(1, 1)?, vec![0; 300]].concat();
    for (record, defect) in [
        (collided, HeaderDefect::MissingMagic),
        (
            oversized.clone(),
            HeaderDefect::Length {
                found: oversized.len(),
            },
        ),
    ] {
        put_closed(
            &zero_x,
            &[
                (STORE_HEADER_KEY, record),
                readiness(DerivedStoreReadiness::Ready),
            ],
        )?;
        assert_eq!(
            observe_unchanged(&zero_x)?,
            StoreObservation::new(StoreContents::InvalidHeader { defect })
        );
    }

    // A derived store never migrates, so any journal beside its header refuses.
    put_closed(
        &zero_x,
        &[
            (STORE_HEADER_KEY, wallet_header(1, 1)?),
            (MIGRATION_JOURNAL_KEY, b"not a journal".to_vec()),
        ],
    )?;
    let observation = observe_unchanged(&zero_x)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(header(
            StoreIdentity::Wallet,
            NETWORK,
            1,
            1
        )?))
        .with_journal(JournalState::Unreadable)
    );
    assert_eq!(
        decision(&observation),
        rebuild_required(RebuildCause::UnexpectedJournal)
    );
    Ok(())
}

/// The readiness records a headerless store may hold: both stable states,
/// a corrupt record, and an empty one.
fn headless_readiness_records() -> [Vec<u8>; 4] {
    [
        DerivedStoreReadiness::Building.encode().to_vec(),
        DerivedStoreReadiness::Ready.encode().to_vec(),
        b"corrupt".to_vec(),
        Vec::new(),
    ]
}

#[test]
fn readiness_without_a_header_is_a_missing_header_whatever_the_layout() -> TestResult {
    let temporary = TempDir::new()?;
    let building = temporary.path().join("zero-x-building");
    building_store(&building)?;
    let ready = temporary.path().join("zero-x-ready");
    let _canonical = ready_store(&ready)?;
    let unrecognized = temporary.path().join("unrecognized");
    put_closed(&unrecognized, &[(b"anything", b"else".to_vec())])?;
    let bare = temporary.path().join("bare");
    put_closed(&bare, &[])?;
    let bases = [
        (&building, StoreContents::PreBaseline),
        (&ready, StoreContents::PreBaseline),
        (&unrecognized, StoreContents::Unrecognized),
        (&bare, StoreContents::Unrecognized),
    ];
    let missing_header = StoreContents::InvalidHeader {
        defect: HeaderDefect::MissingHeader,
    };
    for (path, without_readiness) in bases {
        for record in headless_readiness_records() {
            put_closed(path, &[(STORE_READINESS_KEY, record.clone())])?;
            let observation = observe_unchanged(path)?;
            assert_eq!(
                observation,
                StoreObservation::new(missing_header).with_rebuild(RebuildState::Unreadable),
                "{} {record:?}",
                path.display()
            );
            assert_eq!(
                decision(&observation),
                rebuild_required(RebuildCause::InvalidHeader {
                    defect: HeaderDefect::MissingHeader,
                }),
                "{} {record:?}",
                path.display()
            );
            // A journal beside it keeps its own state.
            put_closed(path, &[(MIGRATION_JOURNAL_KEY, b"not a journal".to_vec())])?;
            assert_eq!(
                observe_unchanged(path)?,
                StoreObservation::new(missing_header)
                    .with_journal(JournalState::Unreadable)
                    .with_rebuild(RebuildState::Unreadable),
                "{} {record:?}",
                path.display()
            );
            delete_closed(path, MIGRATION_JOURNAL_KEY)?;
            delete_closed(path, STORE_READINESS_KEY)?;
            let observation = observe_unchanged(path)?;
            assert_eq!(
                observation,
                StoreObservation::new(without_readiness),
                "{}",
                path.display()
            );
        }
    }
    Ok(())
}

#[test]
fn the_probe_reads_a_live_writers_unflushed_records() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("wallet");
    building_store(&path)?;

    let writer = open_raw(&path)?;
    writer.put(STORE_HEADER_KEY, wallet_header(1, 1)?)?;
    writer.put(
        STORE_READINESS_KEY,
        DerivedStoreReadiness::Building.encode(),
    )?;
    let observation = observe_unchanged(&path)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(header(
            StoreIdentity::Wallet,
            NETWORK,
            1,
            1
        )?))
        .with_rebuild(RebuildState::Unfinished)
    );
    drop(writer);
    Ok(())
}

#[test]
fn unreadable_stores_are_errors_never_observations() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("wallet");
    building_store(&path)?;
    std::fs::write(path.join("CURRENT"), b"MANIFEST-999999\n")?;
    let before = snapshot(&path)?;
    let outcome = RocksDbWalletStore::observe_schema(&path);
    assert_eq!(
        snapshot(&path)?,
        before,
        "the failed probe changed the store"
    );
    let Err(error) = outcome else {
        return Err(format!("expected a read error, found {outcome:?}").into());
    };
    // A manifest the writer may have just rolled is worth a bounded retry.
    assert!(error.is_transient_read_failure(), "{error}");

    std::fs::write(path.join("CURRENT"), b"not a manifest name")?;
    let Err(error) = RocksDbWalletStore::observe_schema(&path) else {
        return Err("a corrupt CURRENT must not become an observation".into());
    };
    assert!(!error.is_transient_read_failure(), "{error}");
    Ok(())
}

#[test]
fn the_admitted_inventory_is_strict_and_keeps_only_newer_additions() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("wallet");
    let _canonical = ready_store(&path)?;
    put_closed(
        &path,
        &[
            (STORE_HEADER_KEY, wallet_header(1, 1)?),
            readiness(DerivedStoreReadiness::Ready),
        ],
    )?;
    let baseline = admitted(&observe_unchanged(&path)?)?;
    let before = snapshot(&path)?;
    let inventory = RocksDbWalletStore::admitted_inventory(&path, baseline)?;
    assert_eq!(snapshot(&path)?, before, "the inventory changed the store");
    assert_eq!(inventory.preserved().len(), 0);
    assert_eq!(inventory.column_families().len(), 8);

    // Another identity's admission has no wallet inventory.
    let canonical = AdmissionContext::new(
        SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::Canonical),
        NETWORK,
    )
    .assess(StoreObservation::new(StoreContents::Header(header(
        StoreIdentity::Canonical,
        NETWORK,
        1,
        1,
    )?)))
    .decision()
    .clone();
    let AdmissionDecision::Open(canonical) = canonical else {
        return Err("a canonical header must open its own binary".into());
    };
    assert!(matches!(
        RocksDbWalletStore::admitted_inventory(&path, canonical),
        Err(RocksDbWalletError::SchemaAdmission { .. })
    ));

    // An unknown family refuses at the binary's own schema and is kept for a
    // newer one.
    open_raw(&path)?.create_cf("newer_rows", &Options::default())?;
    assert!(matches!(
        RocksDbWalletStore::admitted_inventory(&path, baseline),
        Err(RocksDbWalletError::SchemaAdmission { .. })
    ));
    put_closed(&path, &[(STORE_HEADER_KEY, wallet_header(2, 1)?)])?;
    let newer = admitted(&observe_unchanged(&path)?)?;
    let inventory = RocksDbWalletStore::admitted_inventory(&path, newer)?;
    assert_eq!(inventory.preserved(), ["newer_rows".to_owned()]);

    // A missing family refuses whatever the schema.
    open_raw(&path)?.drop_cf("reorg_undo")?;
    let Err(RocksDbWalletError::SchemaAdmission { reason }) =
        RocksDbWalletStore::admitted_inventory(&path, newer)
    else {
        return Err("a missing family must refuse".into());
    };
    assert!(reason.contains("reorg_undo"), "{reason}");
    Ok(())
}

/// A PostgreSQL admission has no `RocksDB` inventory.
///
/// An admission of the same identity and binary schema from another engine
/// is refused before the location is read, so a missing path is refused the
/// same way and nothing is created or changed.
#[test]
fn the_admitted_inventory_refuses_another_engine_before_reading_the_path() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("wallet");
    let _canonical = ready_store(&path)?;
    put_closed(
        &path,
        &[
            (STORE_HEADER_KEY, wallet_header(1, 1)?),
            readiness(DerivedStoreReadiness::Ready),
        ],
    )?;
    let rocksdb = admitted(&observe_unchanged(&path)?)?;
    let AdmissionDecision::Open(postgres) = AdmissionContext::new(
        SchemaSupport::baseline(StoreEngine::Postgres, StoreIdentity::Wallet),
        NETWORK,
    )
    .assess(StoreObservation::new(StoreContents::Header(header(
        StoreIdentity::Wallet,
        NETWORK,
        1,
        1,
    )?)))
    .decision()
    .clone() else {
        return Err("a PostgreSQL wallet baseline must open".into());
    };
    assert_eq!(postgres.engine(), StoreEngine::Postgres);
    assert_eq!(postgres.store(), rocksdb.store());
    assert_eq!(postgres.binary_schema(), rocksdb.binary_schema());
    RocksDbWalletStore::admitted_inventory(&path, rocksdb)?;

    let missing = temporary.path().join("missing");
    for location in [&path, &missing] {
        let before = snapshot(temporary.path())?;
        let Err(RocksDbWalletError::SchemaAdmission { reason }) =
            RocksDbWalletStore::admitted_inventory(location, postgres)
        else {
            return Err(format!(
                "{} must refuse the PostgreSQL admission",
                location.display()
            )
            .into());
        };
        assert!(reason.contains("Postgres"), "{reason}");
        assert_eq!(
            snapshot(temporary.path())?,
            before,
            "{}",
            location.display()
        );
    }
    assert!(!missing.exists());
    Ok(())
}

#[test]
fn zero_x_header_and_headerless_wallets_classify_and_the_inventory_admits() -> TestResult {
    let temporary = TempDir::new()?;

    let zero_x = temporary.path().join("zero-x");
    building_store(&zero_x)?;
    assert_eq!(
        RocksDbWalletStore::observe_schema(&zero_x)?,
        StoreObservation::new(StoreContents::PreBaseline)
    );

    // A header, and 1.x metadata without one, classify the store.
    let headed = temporary.path().join("headed");
    let _canonical = ready_store(&headed)?;
    put_closed(
        &headed,
        &[
            (STORE_HEADER_KEY, wallet_header(1, 1)?),
            readiness(DerivedStoreReadiness::Ready),
        ],
    )?;
    let observation = RocksDbWalletStore::observe_schema(&headed)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(header(
            StoreIdentity::Wallet,
            NETWORK,
            1,
            1
        )?))
    );
    let journaled = temporary.path().join("journaled");
    building_store(&journaled)?;
    put_closed(
        &journaled,
        &[(MIGRATION_JOURNAL_KEY, b"not a journal".to_vec())],
    )?;
    let readied = temporary.path().join("readied");
    building_store(&readied)?;
    put_closed(&readied, &[readiness(DerivedStoreReadiness::Ready)])?;
    let missing_header = StoreObservation::new(StoreContents::InvalidHeader {
        defect: HeaderDefect::MissingHeader,
    });
    for (path, expected) in [
        (
            &journaled,
            missing_header.with_journal(JournalState::Unreadable),
        ),
        (
            &readied,
            missing_header.with_rebuild(RebuildState::Unreadable),
        ),
    ] {
        assert_eq!(
            RocksDbWalletStore::observe_schema(path)?,
            expected,
            "{}",
            path.display()
        );
    }

    let admitted = admitted(&observation)?;
    let inventory = RocksDbWalletStore::admitted_inventory(&headed, admitted)?;
    assert_eq!(inventory.preserved(), Vec::<String>::new());
    Ok(())
}

/// Makes a FIFO at `path`, failing the test when `mkfifo` cannot, so no FIFO
/// case is skipped.
fn make_fifo(path: &Path) -> TestResult {
    use std::os::unix::fs::FileTypeExt;

    let status = std::process::Command::new("mkfifo").arg(path).status()?;
    if !status.success() {
        return Err(format!("mkfifo {} failed: {status}", path.display()).into());
    }
    if !std::fs::symlink_metadata(path)?.file_type().is_fifo() {
        return Err(format!("mkfifo made no FIFO at {}", path.display()).into());
    }
    Ok(())
}

/// Takes the admitted inventory of `path` within ten seconds.
///
/// The inventory runs on its own thread, so one that blocks opening a FIFO
/// fails instead of hanging. Requires that nothing under `path`'s parent
/// changed, so no directory was created either.
fn inventory_bounded(
    path: &Path,
    admitted: AdmittedSchema,
) -> TestResult<Result<usize, RocksDbWalletError>> {
    let watched = path.parent().ok_or("no parent")?;
    let before = snapshot(watched)?;
    let (sender, receiver) = std::sync::mpsc::channel();
    let probe_path = path.to_path_buf();
    std::thread::spawn(move || {
        let outcome = RocksDbWalletStore::admitted_inventory(&probe_path, admitted)
            .map(|inventory| inventory.column_families().len());
        // The receiver is gone only when the test already failed.
        let _ignored = sender.send(outcome);
    });
    let outcome = receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .map_err(|_| format!("the inventory of {} blocked", path.display()))?;
    assert_eq!(
        snapshot(watched)?,
        before,
        "the inventory changed the store"
    );
    Ok(outcome)
}

/// Copies the closed store at `from` to the new path `to`.
fn copy_store(from: &Path, to: &Path) -> TestResult {
    std::fs::create_dir(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        std::fs::copy(entry.path(), to.join(entry.file_name()))?;
    }
    Ok(())
}

#[test]
fn the_admitted_inventory_refuses_special_current_and_manifest_before_listing() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let template = temporary.path().join("template");
    let _canonical = ready_store(&template)?;
    put_closed(
        &template,
        &[
            (STORE_HEADER_KEY, wallet_header(1, 1)?),
            readiness(DerivedStoreReadiness::Ready),
        ],
    )?;
    let baseline = admitted(&observe_unchanged(&template)?)?;
    let cases = temporary.path().join("cases");
    std::fs::create_dir(&cases)?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;
    let manifest_name = std::fs::read_to_string(template.join("CURRENT"))?;
    let manifest_name = manifest_name.trim_end();

    for (case, target, linked) in [
        ("fifo-current", "CURRENT", false),
        ("linked-fifo-current", "CURRENT", true),
        ("fifo-manifest", manifest_name, false),
        ("linked-fifo-manifest", manifest_name, true),
    ] {
        let path = cases.join(case);
        copy_store(&template, &path)?;
        let special = path.join(target);
        std::fs::remove_file(&special)?;
        if linked {
            let fifo = elsewhere.join(case);
            make_fifo(&fifo)?;
            symlink(&fifo, &special)?;
        } else {
            make_fifo(&special)?;
        }
        let outcome = inventory_bounded(&path, baseline)?;
        let Err(RocksDbWalletError::SchemaProbe { source }) = &outcome else {
            return Err(format!("{case}: expected a probe refusal, found {outcome:?}").into());
        };
        assert!(
            matches!(source, RocksDbSchemaProbeError::PathUnavailable { path: failed, source }
                if failed == &special && source.kind() == std::io::ErrorKind::InvalidData),
            "{case}: {source:?}"
        );
        assert!(!source.is_transient_read_failure(), "{case}: {source:?}");
    }

    // The inventory only lists the families, which replays no log, so a FIFO
    // named as a log does not concern it.
    let path = cases.join("fifo-log");
    copy_store(&template, &path)?;
    make_fifo(&path.join("999999.log"))?;
    assert_eq!(inventory_bounded(&path, baseline)??, 8);

    // A missing path is the listing's own error and creates nothing.
    let missing = cases.join("missing");
    let outcome = inventory_bounded(&missing, baseline)?;
    assert!(
        matches!(
            &outcome,
            Err(RocksDbWalletError::SchemaProbe {
                source: RocksDbSchemaProbeError::RocksDb { .. }
            })
        ),
        "{outcome:?}"
    );
    assert!(!missing.exists());
    Ok(())
}

/// The lineage this layout's binary admits.
const OWN_IDENTITY: StoreIdentity = StoreIdentity::Wallet;
/// A derived lineage that is not this layout's.
const FOREIGN_IDENTITY: StoreIdentity = StoreIdentity::MaterializedViews;

/// Encodes the frozen frame around arbitrary field values.
fn framed(identity: &str, network_id: u32, store: u16, floor: u16) -> Vec<u8> {
    let mut encoded = STORE_HEADER_MAGIC.to_vec();
    encoded.push(u8::try_from(identity.len()).unwrap_or(u8::MAX));
    encoded.extend_from_slice(identity.as_bytes());
    encoded.extend_from_slice(&network_id.to_be_bytes());
    encoded.extend_from_slice(&store.to_be_bytes());
    encoded.extend_from_slice(&floor.to_be_bytes());
    encoded
}

/// Header records that cannot be admitted, each with the refusal it earns
/// in this layout's binary on [`NETWORK`].
///
/// Defective headers that name a foreign lineage or network are refused as
/// foreign, one that names only this lineage and network is a rebuild, and
/// a broken frame around foreign fields names nothing.
fn unadmittable_headers() -> Vec<(&'static str, Vec<u8>, RefusalReason)> {
    let own = OWN_IDENTITY.as_str();
    let invalid = |defect| RefusalReason::RebuildRequired {
        cause: RebuildCause::InvalidHeader { defect },
    };
    let mut truncated = framed(FOREIGN_IDENTITY.as_str(), Network::ZcashTestnet.id(), 1, 1);
    truncated.pop();
    vec![
        (
            "foreign-lineage-schema-zero",
            framed(FOREIGN_IDENTITY.as_str(), NETWORK.id(), 0, 1),
            RefusalReason::StoreIdentityMismatch {
                found: FOREIGN_IDENTITY,
            },
        ),
        (
            "foreign-network-floor-above-schema",
            framed(own, Network::ZcashTestnet.id(), 1, 2),
            RefusalReason::ChainEpochNetworkMismatch {
                found: Network::ZcashTestnet,
            },
        ),
        (
            "foreign-network-unknown-lineage",
            framed("zinder-v0", Network::ZcashTestnet.id(), 1, 1),
            RefusalReason::ChainEpochNetworkMismatch {
                found: Network::ZcashTestnet,
            },
        ),
        (
            "own-lineage-schema-zero",
            framed(own, NETWORK.id(), 0, 1),
            invalid(HeaderDefect::InvalidSchema { schema: 0 }),
        ),
        (
            "broken-foreign-frame",
            truncated.clone(),
            invalid(HeaderDefect::Length {
                found: truncated.len(),
            }),
        ),
    ]
}

#[test]
fn a_defective_header_beside_ready_readiness_is_refused_as_foreign_first() -> TestResult {
    let temporary = TempDir::new()?;
    // A READY active generation that serves this layout's schema-1 binary.
    let active_path = temporary.path().join("active");
    let active_header = header(StoreIdentity::Wallet, NETWORK, 1, 1)?;
    put_closed(
        &active_path,
        &[
            (STORE_HEADER_KEY, active_header.encode()),
            readiness(DerivedStoreReadiness::Ready),
        ],
    )?;
    let active = observed_generation(
        &active_path,
        GenerationObservation::new(StoreContents::Header(active_header)),
    )?;
    for (name, record, refusal) in unadmittable_headers() {
        for state in [
            DerivedStoreReadiness::Ready,
            DerivedStoreReadiness::Building,
        ] {
            let label = format!("{name} beside {state:?}");
            let path = temporary.path().join(format!("{name}-{state:?}"));
            put_closed(
                &path,
                &[(STORE_HEADER_KEY, record.clone()), readiness(state)],
            )?;
            // Readiness is never read beside a header that cannot be
            // admitted, so READY cannot make it usable.
            let staged = observed_generation(
                &path,
                GenerationObservation::new(StoreContents::from_encoded_header(&record)),
            )?;
            assert_staged_beside_ready(active, staged, &refusal, &label)?;
            let observation = StoreObservation::from(staged);
            let canonical = [RequiredInput::CanonicalStore];
            for context in [
                context(),
                context().with_available_inputs(Vec::new()),
                context().with_available_inputs(canonical),
            ] {
                let assessment = context.assess(observation);
                assert_eq!(
                    assessment.decision(),
                    &AdmissionDecision::Refused(refusal.clone()),
                    "{label}"
                );
                for role in [AdmissionRole::Writer, AdmissionRole::Reader] {
                    assert_eq!(
                        assessment.disposition(role),
                        Disposition::Refuse(refusal.clone()),
                        "{label} {role:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A stage observed from a header that cannot be admitted, beside a READY
/// active generation that serves this layout's schema-1 binary.
///
/// A foreign stage refuses every role as foreign, so a serving store never
/// hides it. Any other defect leaves the READY active generation serving
/// every role, and a writer built for a newer schema refuses the stage as
/// unusable.
fn assert_staged_beside_ready(
    active: GenerationObservation,
    staged: GenerationObservation,
    refusal: &RefusalReason,
    label: &str,
) -> TestResult {
    let observation = StoreObservation::from(active).with_staged_generation(staged);
    let foreign = matches!(
        refusal,
        RefusalReason::StoreIdentityMismatch { .. }
            | RefusalReason::ChainEpochNetworkMismatch { .. }
    );
    let serving =
        AdmissionContext::new(RocksDbWalletStore::schema_support(), NETWORK).assess(observation);
    let newer = AdmissionContext::new(support_at(2)?, NETWORK)
        .with_available_inputs([RequiredInput::CanonicalStore])
        .assess(observation);
    if foreign {
        for assessment in [&serving, &newer] {
            assert_eq!(
                assessment.decision(),
                &AdmissionDecision::Refused(refusal.clone()),
                "{label} staged"
            );
        }
        return Ok(());
    }
    let RefusalReason::RebuildRequired { cause } = refusal.clone() else {
        return Err(format!("{label}: unexpected refusal {refusal:?}").into());
    };
    for role in [AdmissionRole::Writer, AdmissionRole::Reader] {
        assert!(
            matches!(serving.disposition(role), Disposition::Open(_)),
            "{label} staged {role:?}: {:?}",
            serving.decision()
        );
    }
    assert_eq!(
        newer.decision(),
        &AdmissionDecision::Refused(RefusalReason::StagedGenerationUnusable { cause }),
        "{label} staged at schema 2"
    );
    Ok(())
}

/// Requires that the listing's `bound` refuses the 0.x wallet at `path`.
///
/// Without a header the wallet is not recognized. Once a READY 1.x header
/// admits it, its inventory refuses it permanently. Neither read changes the
/// store.
fn assert_listing_refused(path: &Path, bound: &str) -> TestResult {
    assert_eq!(
        observe_unchanged(path)?,
        StoreObservation::new(StoreContents::Unrecognized),
        "{bound}"
    );
    put_closed(
        path,
        &[
            (STORE_HEADER_KEY, wallet_header(1, 1)?),
            readiness(DerivedStoreReadiness::Ready),
        ],
    )?;
    let admission = admitted(&observe_unchanged(path)?)?;
    let before = snapshot(path)?;
    let inventory = RocksDbWalletStore::admitted_inventory(path, admission);
    assert_eq!(snapshot(path)?, before, "the inventory changed the store");
    match inventory {
        Err(RocksDbWalletError::SchemaProbe {
            source: source @ RocksDbSchemaProbeError::BoundExceeded { bound: found },
        }) => {
            assert_eq!(found, bound);
            assert!(!source.is_transient_read_failure(), "{bound}");
            Ok(())
        }
        other => Err(format!("expected {bound}, found {other:?}").into()),
    }
}

/// A 0.x wallet past the listing's name or family-count bound is not
/// recognized, and its admitted inventory refuses it permanently.
#[test]
fn listing_bounds_leave_a_wallet_unrecognized_and_its_inventory_refused() -> TestResult {
    let temporary = TempDir::new()?;
    let control = (
        WALLET_STORE_CONTROL_KEY,
        zero_x_control(6, 4, NETWORK.id(), b"rest"),
    );
    let at_limit = "n".repeat(MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES);
    let named = temporary.path().join("long-name");
    put_closed_with(
        &named,
        &[
            PRE_BASELINE_WALLET_FAMILIES.as_slice(),
            &[at_limit.as_str()],
        ]
        .concat(),
        std::slice::from_ref(&control),
    )?;
    // The same wallet with only the 255-byte name is a 0.x wallet.
    assert_eq!(
        observe_unchanged(&named)?,
        StoreObservation::new(StoreContents::PreBaseline)
    );
    open_raw(&named)?.create_cf(
        "o".repeat(MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES + 1),
        &Options::default(),
    )?;
    assert_listing_refused(&named, "column family name length")?;

    // `default` and the four 0.x families make five.
    let extra: Vec<String> = (0..MAXIMUM_PROBED_COLUMN_FAMILIES - 4)
        .map(|index| format!("extra_{index:04}"))
        .collect();
    let crowded = temporary.path().join("crowded");
    put_closed_with(
        &crowded,
        &PRE_BASELINE_WALLET_FAMILIES
            .into_iter()
            .chain(extra.iter().map(String::as_str))
            .collect::<Vec<_>>(),
        &[control],
    )?;
    assert_listing_refused(&crowded, "column family count")
}
