//! View-container schema probe behavior on real ephemeral `RocksDB` stores,
//! on Unix targets.

use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    path::{Path, PathBuf},
    time::SystemTime,
};

use rust_rocksdb::{DB, Options};
use tempfile::TempDir;
use zinder_core::Network;
use zinder_store::rocksdb_schema_probe::{
    MAXIMUM_PROBED_COLUMN_FAMILIES, MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES,
    RocksDbSchemaProbeError,
};
use zinder_store::{
    rocksdb_schema_probe::{
        DerivedStoreReadiness, MIGRATION_JOURNAL_KEY, STORE_HEADER_KEY, STORE_READINESS_KEY,
    },
    schema_admission::{
        ActiveCursor, Actor, AdmissionContext, AdmissionDecision, AdmissionRole, AdmittedSchema,
        CursorHistory, Disposition, Estimate, FenceOrder, GenerationObservation, HeaderDefect,
        JournalState, ReasonCode, RebuildCause, RebuildRequirements, RebuildState, RefusalReason,
        RequiredInput, STORE_HEADER_MAGIC, SchemaAssessment, SchemaSupport, SchemaVersion,
        SchemaWork, SourceBinding, SourceEvidence, StoreContents, StoreEngine, StoreHeader,
        StoreIdentity, StoreObservation, TransitionProgress,
    },
};

use super::{
    BUNDLED_CONSUMERS, MaterializedViewSchemaState, MaterializedViewStore,
    MaterializedViewStoreOptions, STORE_FORMAT_VERSION_KEY, consumer_schema_manifest_key,
    encode_manifest_entry,
};
use crate::error::MaterializedViewStoreError;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
/// `consumer_metadata` records to write.
type Metadata = Vec<(Vec<u8>, Vec<u8>)>;
/// Damage a test applies to an admitted container.
type Damage = Box<dyn FnOnce(&Path) -> TestResult>;

const NETWORK: Network = Network::ZcashRegtest;
const CONSUMER_METADATA: &str = "consumer_metadata";
const CONTAINER_FAMILIES: [&str; 3] = [
    "chain_event_cursor",
    "mempool_event_cursor",
    CONSUMER_METADATA,
];

fn schema(number: u16) -> TestResult<SchemaVersion> {
    SchemaVersion::new(number).ok_or_else(|| "schema zero".into())
}

fn header(identity: StoreIdentity, network: Network, s: u16, f: u16) -> TestResult<StoreHeader> {
    StoreHeader::new(identity, network, schema(s)?, schema(f)?)
        .ok_or_else(|| "floor above schema".into())
}

fn views_header() -> TestResult<StoreHeader> {
    header(StoreIdentity::MaterializedViews, NETWORK, 1, 1)
}

fn context() -> AdmissionContext {
    AdmissionContext::new(MaterializedViewStore::schema_support(), NETWORK)
}

fn decision(observation: &StoreObservation) -> AdmissionDecision {
    context().assess(*observation).decision().clone()
}

/// What a binary built for container schema `binary` supports.
fn support_at(binary: u16) -> TestResult<SchemaSupport> {
    SchemaSupport::new(
        StoreEngine::RocksDb,
        StoreIdentity::MaterializedViews,
        schema(binary)?,
        schema(binary)?,
        Vec::new(),
    )
    .ok_or_else(|| "invalid support".into())
}

/// The decision of a binary built for container schema `binary`.
fn decision_at(binary: u16, observation: &StoreObservation) -> TestResult<AdmissionDecision> {
    Ok(AdmissionContext::new(support_at(binary)?, NETWORK)
        .assess(*observation)
        .decision()
        .clone())
}

/// A writer built for container schema `binary` that lacks every rebuild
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

fn readiness(state: DerivedStoreReadiness) -> (&'static [u8], Vec<u8>) {
    (STORE_READINESS_KEY, state.encode().to_vec())
}

/// Marks the store at `path` as a READY 1.x container at schema `s` and
/// floor `f`.
fn mark_one_x(path: &Path, s: u16, f: u16) -> TestResult {
    let encoded = header(StoreIdentity::MaterializedViews, NETWORK, s, f)?.encode();
    write_closed(
        path,
        &[],
        &[
            (STORE_HEADER_KEY, encoded),
            readiness(DerivedStoreReadiness::Ready),
        ],
        &[],
        &[],
    )
}

fn rebuild_required(cause: RebuildCause) -> AdmissionDecision {
    AdmissionDecision::Refused(RefusalReason::RebuildRequired { cause })
}

/// A file's bytes and mtime.
type FileState = (Vec<u8>, SystemTime);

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

fn observe_unchanged(path: &Path) -> TestResult<StoreObservation> {
    let before = snapshot(path)?;
    let observation = MaterializedViewStore::observe_schema(path)?;
    assert_eq!(snapshot(path)?, before, "the probe changed the store");
    Ok(observation)
}

/// Creates a 0.x container with every bundled view through the production
/// writer and closes it.
fn zero_x_container(path: &Path) -> TestResult {
    drop(MaterializedViewStore::open_explorer_views(
        path,
        MaterializedViewStoreOptions::default(),
    )?);
    Ok(())
}

/// Writes `default` and `consumer_metadata` records into the store at
/// `path`, creating it, `families`, and `consumer_metadata` when needed, and
/// deletes `removed` metadata keys.
fn write_closed(
    path: &Path,
    families: &[&str],
    default: &[(&[u8], Vec<u8>)],
    metadata: &[(Vec<u8>, Vec<u8>)],
    removed: &[Vec<u8>],
) -> TestResult {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let mut existing = if path.join("CURRENT").is_file() {
        DB::list_cf(&Options::default(), path)?
    } else {
        vec!["default".to_owned()]
    };
    let mut wanted: Vec<&str> = families.to_vec();
    if !metadata.is_empty() {
        wanted.push(CONSUMER_METADATA);
    }
    for family in wanted {
        if !existing.iter().any(|found| found == family) {
            existing.push(family.to_owned());
        }
    }
    let families = existing;
    let db = DB::open_cf(&options, path, &families)?;
    for (key, record) in default {
        db.put(key, record)?;
    }
    if let Some(family) = db.cf_handle(CONSUMER_METADATA) {
        for (key, record) in metadata {
            db.put_cf(&family, key, record)?;
        }
        for key in removed {
            db.delete_cf(&family, key)?;
        }
    }
    db.flush()?;
    Ok(())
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

/// Creates one closed 0.x container that a test copies for each case.
fn template(temporary: &TempDir) -> TestResult<PathBuf> {
    let path = temporary.path().join("template");
    zero_x_container(&path)?;
    Ok(path)
}

/// A minimal 0.x container: its three families, a version, and one view
/// that owns `view_rows`.
fn minimal_zero_x(path: &Path, version: Vec<u8>) -> TestResult {
    write_closed(
        path,
        &[CONTAINER_FAMILIES.as_slice(), &["view_rows"]].concat(),
        &[],
        &[
            (STORE_FORMAT_VERSION_KEY.to_vec(), version),
            (
                consumer_schema_manifest_key("view"),
                encode_manifest_entry(1, &["view_rows"])?,
            ),
        ],
        &[],
    )
}

fn admitted(path: &Path) -> TestResult<AdmittedSchema> {
    let found = decision(&observe_unchanged(path)?);
    if let AdmissionDecision::Open(admitted) = found {
        return Ok(admitted);
    }
    Err(format!("expected an open decision, found {found:?}").into())
}

#[test]
fn zero_x_containers_are_pre_baseline_beside_a_live_writer_and_still_open() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("views");
    let writer =
        MaterializedViewStore::open_explorer_views(&path, MaterializedViewStoreOptions::default())?;
    let observation = MaterializedViewStore::observe_schema(&path)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::PreBaseline)
    );
    drop(writer);

    let observation = observe_unchanged(&path)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::PreBaseline)
    );
    assert_eq!(
        decision(&observation),
        rebuild_required(RebuildCause::PreBaseline)
    );
    // The 0.x runtime admits its own container exactly as before the probe.
    assert!(MaterializedViewStore::exists_at_path(&path)?);
    drop(MaterializedViewStore::open_explorer_views(
        &path,
        MaterializedViewStoreOptions::default(),
    )?);
    Ok(())
}

#[test]
fn zero_x_recognition_needs_a_version_the_container_families_and_a_manifest() -> TestResult {
    let temporary = TempDir::new()?;
    for (name, version, expected) in [
        ("version-1", vec![0, 1], StoreContents::PreBaseline),
        ("version-2", vec![0, 2], StoreContents::PreBaseline),
        ("version-0", vec![0, 0], StoreContents::Unrecognized),
        ("long", vec![0, 0, 2], StoreContents::Unrecognized),
        ("short", vec![2], StoreContents::Unrecognized),
    ] {
        let path = temporary.path().join(name);
        minimal_zero_x(&path, version)?;
        assert_eq!(
            observe_unchanged(&path)?,
            StoreObservation::new(expected),
            "{name}"
        );
    }

    let version = (STORE_FORMAT_VERSION_KEY.to_vec(), vec![0, 2]);
    let view = (
        consumer_schema_manifest_key("view"),
        encode_manifest_entry(1, &["view_rows"])?,
    );
    let families = [CONTAINER_FAMILIES.as_slice(), &["view_rows"]].concat();
    let cases: [(&str, Vec<&str>, Metadata); 6] = [
        ("version-only", families.clone(), vec![version.clone()]),
        ("manifest-only", families.clone(), vec![view.clone()]),
        (
            "view-family-missing",
            CONTAINER_FAMILIES.to_vec(),
            vec![version.clone(), view.clone()],
        ),
        (
            "cursor-family-missing",
            vec![CONSUMER_METADATA, "mempool_event_cursor", "view_rows"],
            vec![version.clone(), view],
        ),
        (
            "malformed-manifest",
            families.clone(),
            vec![
                version.clone(),
                (consumer_schema_manifest_key("view"), vec![0, 1, 0, 9]),
            ],
        ),
        (
            "schema-zero-view",
            families,
            vec![
                version,
                (
                    consumer_schema_manifest_key("view"),
                    encode_manifest_entry(0, &["view_rows"])?,
                ),
            ],
        ),
    ];
    for (name, families, metadata) in cases {
        let path = temporary.path().join(name);
        write_closed(&path, &families, &[], &metadata, &[])?;
        assert_eq!(
            observe_unchanged(&path)?,
            StoreObservation::new(StoreContents::Unrecognized),
            "{name}"
        );
    }
    // A version in the wrong family is not a view container.
    let path = temporary.path().join("default-version");
    write_closed(
        &path,
        &CONTAINER_FAMILIES,
        &[(STORE_FORMAT_VERSION_KEY, vec![0, 2])],
        &[],
        &[],
    )?;
    assert_eq!(
        observe_unchanged(&path)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    Ok(())
}

#[test]
fn the_stable_readiness_record_decides_a_header_never_the_manifest() -> TestResult {
    let temporary = TempDir::new()?;
    let template = template(&temporary)?;
    let path = temporary.path().join("views");
    copy_store(&template, &path)?;
    let encoded = views_header()?.encode();

    write_closed(
        &path,
        &[],
        &[
            (STORE_HEADER_KEY, encoded.clone()),
            readiness(DerivedStoreReadiness::Building),
        ],
        &[],
        &[],
    )?;
    let observation = observe_unchanged(&path)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(views_header()?))
            .with_rebuild(RebuildState::Unfinished)
    );
    assert_rebuild_needs_observed_inputs(&observation, SchemaWork::RebuildDerived(views_header()?));

    write_closed(
        &path,
        &[],
        &[readiness(DerivedStoreReadiness::Ready)],
        &[],
        &[],
    )?;
    assert_eq!(
        observe_unchanged(&path)?,
        StoreObservation::new(StoreContents::Header(views_header()?))
    );

    // An intact manifest without the readiness record is not READY.
    let mut damaged = DerivedStoreReadiness::Ready.encode().to_vec();
    damaged.push(0);
    for (name, record) in [("missing", None), ("trailing", Some(damaged))] {
        let path = temporary.path().join(name);
        copy_store(&template, &path)?;
        let mut records: Vec<(&[u8], Vec<u8>)> = vec![(STORE_HEADER_KEY, encoded.clone())];
        if let Some(record) = record {
            records.push((STORE_READINESS_KEY, record));
        }
        write_closed(&path, &[], &records, &[], &[])?;
        let observation = observe_unchanged(&path)?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::Header(views_header()?))
                .with_rebuild(RebuildState::Unreadable),
            "{name}"
        );
        for binary in [1, 2] {
            assert_eq!(
                decision_at(binary, &observation)?,
                rebuild_required(RebuildCause::UnreadableReadiness),
                "{name} at {binary}"
            );
        }
    }
    Ok(())
}

#[test]
fn an_admitted_container_compares_each_view_with_the_bundle() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("views");
    zero_x_container(&path)?;
    mark_one_x(&path, 1, 1)?;

    let inventory = MaterializedViewStore::admitted_view_schemas(&path, admitted(&path)?)?;
    assert!(inventory.is_current());
    assert_eq!(inventory.preserved().len(), 0);
    assert_eq!(inventory.views().len(), BUNDLED_CONSUMERS.len());

    let [changed, dropped, ..] = BUNDLED_CONSUMERS;
    write_closed(
        &path,
        &["retired_rows"],
        &[],
        &[
            (
                consumer_schema_manifest_key(changed.name.as_str()),
                encode_manifest_entry(changed.schema_version + 1, changed.column_families)?,
            ),
            (
                consumer_schema_manifest_key("retired_view"),
                encode_manifest_entry(1, &["retired_rows"])?,
            ),
        ],
        &[consumer_schema_manifest_key(dropped.name.as_str())],
    )?;
    // The dropped view's families stay on disk without an owner, so this
    // binary refuses them at its own schema; drop them like a retirement.
    let families = DB::list_cf(&Options::default(), &path)?;
    let db = DB::open_cf(&Options::default(), &path, &families)?;
    for family in dropped.column_families {
        db.drop_cf(family)?;
    }
    drop(db);

    let before = snapshot(&path)?;
    let inventory = MaterializedViewStore::admitted_view_schemas(&path, admitted(&path)?)?;
    assert_eq!(snapshot(&path)?, before, "the inventory changed the store");
    assert!(!inventory.is_current());
    let state = |name: &str| {
        inventory
            .views()
            .iter()
            .find(|view| view.name() == name)
            .map(|view| (view.state(), view.recorded_schema(), view.bundled_schema()))
    };
    assert_eq!(
        state(changed.name.as_str()),
        Some((
            MaterializedViewSchemaState::SchemaDiffers,
            Some(changed.schema_version + 1),
            Some(changed.schema_version)
        ))
    );
    assert_eq!(
        state(dropped.name.as_str()),
        Some((
            MaterializedViewSchemaState::NotRecorded,
            None,
            Some(dropped.schema_version)
        ))
    );
    assert_eq!(
        state("retired_view"),
        Some((MaterializedViewSchemaState::NotBundled, Some(1), None))
    );
    let retired = inventory
        .views()
        .iter()
        .find(|view| view.name() == "retired_view")
        .ok_or("retired view missing")?;
    assert_eq!(retired.recorded_column_families(), ["retired_rows"]);
    let names: Vec<&str> = inventory
        .views()
        .iter()
        .map(super::MaterializedViewSchemaEntry::name)
        .collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(names, sorted);
    assert_eq!(names.len(), BUNDLED_CONSUMERS.len() + 1);
    Ok(())
}

/// Builds an admitted container at `name`, applies `damage`, and returns the
/// inventory's outcome.
fn inventory_after(
    template: &Path,
    name: &str,
    damage: impl FnOnce(&Path) -> TestResult,
) -> TestResult<Result<super::MaterializedViewSchemaInventory, MaterializedViewStoreError>> {
    let path = template.with_file_name(name);
    copy_store(template, &path)?;
    let admission = admitted(&path)?;
    damage(&path)?;
    let before = snapshot(&path)?;
    let outcome = MaterializedViewStore::admitted_view_schemas(&path, admission);
    assert_eq!(snapshot(&path)?, before, "the inventory changed the store");
    Ok(outcome)
}

fn put_manifest(path: &Path, families: &[&str], name: &str, entry: Vec<u8>) -> TestResult {
    write_closed(
        path,
        families,
        &[],
        &[(consumer_schema_manifest_key(name), entry)],
        &[],
    )
}

#[test]
fn the_physical_inventory_refuses_what_the_manifest_does_not_explain() -> TestResult {
    let temporary = TempDir::new()?;
    let template = template(&temporary)?;
    mark_one_x(&template, 1, 1)?;
    let [first, ..] = BUNDLED_CONSUMERS;
    let first_family = first.column_families.first().copied().ok_or("no family")?;
    let refused_by_admission: [(&str, Damage); 5] = [
        (
            "missing-view-family",
            Box::new(|path| put_manifest(path, &[], "extra", encode_manifest_entry(1, &["gone"])?)),
        ),
        (
            "claimed-twice",
            Box::new(move |path| {
                put_manifest(
                    path,
                    &[],
                    "extra",
                    encode_manifest_entry(1, &[first_family])?,
                )
            }),
        ),
        (
            "claims-container-family",
            Box::new(|path| {
                put_manifest(
                    path,
                    &[],
                    "extra",
                    encode_manifest_entry(1, &[CONSUMER_METADATA])?,
                )
            }),
        ),
        (
            "claims-default",
            Box::new(|path| {
                put_manifest(path, &[], "extra", encode_manifest_entry(1, &["default"])?)
            }),
        ),
        (
            "unowned-family",
            Box::new(|path| write_closed(path, &["stray_rows"], &[], &[], &[])),
        ),
    ];
    for (name, damage) in refused_by_admission {
        assert!(
            matches!(
                inventory_after(&template, name, damage)?,
                Err(MaterializedViewStoreError::SchemaAdmission { .. })
            ),
            "{name}"
        );
    }
    let missing_cursor = inventory_after(&template, "missing-cursor-family", |path| {
        let families = DB::list_cf(&Options::default(), path)?;
        DB::open_cf(&Options::default(), path, &families)?.drop_cf("mempool_event_cursor")?;
        Ok(())
    })?;
    assert!(matches!(
        missing_cursor,
        Err(MaterializedViewStoreError::SchemaAdmission { reason }) if reason.contains("mempool_event_cursor")
    ));

    Ok(())
}

#[test]
fn malformed_or_oversized_manifests_are_refused() -> TestResult {
    let temporary = TempDir::new()?;
    let template = template(&temporary)?;
    mark_one_x(&template, 1, 1)?;
    let [_, second, ..] = BUNDLED_CONSUMERS;
    let second_name = second.name.as_str();
    let malformed: [(&str, Vec<u8>); 6] = [
        (
            "schema-zero",
            encode_manifest_entry(0, second.column_families)?,
        ),
        ("truncated", vec![0, 1, 0]),
        (
            "trailing",
            [encode_manifest_entry(1, &["x_rows"])?, vec![0]].concat(),
        ),
        ("count-past-entry", vec![0, 1, 0xff, 0xff, 0, 1, b'x']),
        ("empty-family", encode_manifest_entry(1, &[""])?),
        (
            "family-twice",
            encode_manifest_entry(1, &["x_rows", "x_rows"])?,
        ),
    ];
    for (name, entry) in malformed {
        let outcome = inventory_after(&template, name, |path| {
            put_manifest(path, &["x_rows"], second_name, entry)
        })?;
        assert!(
            matches!(
                outcome,
                Err(MaterializedViewStoreError::ConsumerManifest { .. })
            ),
            "{name}: {outcome:?}"
        );
    }

    // More views than any release records stop the scan before reading them all.
    let crowded = inventory_after(&template, "crowded", |path| {
        let metadata: Vec<(Vec<u8>, Vec<u8>)> = (0..300)
            .map(|index| {
                Ok((
                    consumer_schema_manifest_key(&format!("view_{index:03}")),
                    encode_manifest_entry(1, &[])?,
                ))
            })
            .collect::<Result<_, String>>()?;
        write_closed(path, &[], &[], &metadata, &[])
    })?;
    assert!(matches!(
        crowded,
        Err(MaterializedViewStoreError::ConsumerManifest { .. })
    ));
    Ok(())
}

#[test]
fn a_newer_container_keeps_its_additions_and_opens_only_when_ready() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("views");
    zero_x_container(&path)?;
    write_closed(&path, &["newer_rows"], &[], &[], &[])?;
    mark_one_x(&path, 1, 1)?;
    assert!(matches!(
        MaterializedViewStore::admitted_view_schemas(&path, admitted(&path)?),
        Err(MaterializedViewStoreError::SchemaAdmission { .. })
    ));

    mark_one_x(&path, 2, 1)?;
    let newer = admitted(&path)?;
    assert!(newer.has_newer_additions());
    let inventory = MaterializedViewStore::admitted_view_schemas(&path, newer)?;
    assert_eq!(inventory.preserved(), ["newer_rows".to_owned()]);
    assert!(inventory.is_current());

    write_closed(
        &path,
        &[],
        &[readiness(DerivedStoreReadiness::Building)],
        &[],
        &[],
    )?;
    assert_eq!(
        decision(&observe_unchanged(&path)?),
        AdmissionDecision::Blocked {
            actor: Actor::StoreWriter,
            work: SchemaWork::RebuildDerived(header(
                StoreIdentity::MaterializedViews,
                NETWORK,
                2,
                1
            )?),
            unmet: vec![RefusalReason::RebuildUnfinished {
                rebuild_schema: schema(2)?,
            }],
        }
    );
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
/// that applied through event 9. Neither generation reports its transition
/// progress, so at or past event 9 nothing proves the stage's published
/// position, and it is never promoted.
fn staged_evidence(applied: u64, oldest: u64) -> TestResult<SourceEvidence> {
    evidence_beside_verified(CursorHistory::Verified, applied, oldest)
}

/// Source evidence for a verified stage that applied events through
/// `applied` beside a verified READY active store through event 9, and a
/// source that retains every event.
///
/// The stage reports `staged` transition progress and the active store
/// `active`, each only where the engine read it, and the engine's comparison
/// of published positions is `order` when it made one.
fn verified_view_evidence(
    applied: u64,
    staged: Option<TransitionProgress>,
    active: Option<TransitionProgress>,
    order: Option<FenceOrder>,
) -> TestResult<SourceEvidence> {
    let mut cursor = ActiveCursor::new(CursorHistory::Verified, 9);
    if let Some(progress) = active {
        cursor = cursor.with_transition_progress(progress);
    }
    if let Some(order) = order {
        cursor = cursor.with_fence_order(order);
    }
    let found = stage_evidence(CursorHistory::Verified, applied, 1)?.with_active_cursor(cursor);
    Ok(staged.map_or(found, |progress| found.with_transition_progress(progress)))
}

/// [`verified_view_evidence`] for a stage level with the active store at
/// event 9.
fn level_evidence(
    staged: Option<TransitionProgress>,
    active: Option<TransitionProgress>,
    order: Option<FenceOrder>,
) -> TestResult<SourceEvidence> {
    verified_view_evidence(9, staged, active, order)
}

/// Source evidence that proves a level stage current: both generations
/// finished their transitions, so each one's rows stop at event 9.
fn finished_level_evidence() -> TestResult<SourceEvidence> {
    level_evidence(
        Some(TransitionProgress::Finished),
        Some(TransitionProgress::Finished),
        None,
    )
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
            SchemaWork::CheckStagedSource(staged_header),
            false,
        ),
        (
            Some(staged_evidence(10, 1)?),
            SchemaWork::CheckStagedSource(staged_header),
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
            Some(fence_evidence(SourceBinding::ReplayStopped)?),
            SchemaWork::ReplaceDerived(staged_header),
            true,
        ),
        (
            Some(off_branch_evidence(SOURCE_TIP, Some(SOURCE_TIP))?),
            SchemaWork::CheckStagedSource(staged_header),
            false,
        ),
        (
            Some(
                off_branch_evidence(SOURCE_TIP, Some(SOURCE_TIP))?
                    .with_transition_progress(TransitionProgress::Finished),
            ),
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

/// Source evidence for a level stage partway through a transition beside an
/// active store that finished its own: the stage's rows lead its cursor into
/// event 10, which it has not finished.
fn partial_level_evidence() -> TestResult<SourceEvidence> {
    level_evidence(
        Some(TransitionProgress::Unfinished),
        Some(TransitionProgress::Finished),
        None,
    )
}

/// The work each proof of a level stage's published position asks of the
/// writer for a READY stage at `staged_header`. None reserves space.
///
/// Both cursors are verified at event 9. The stage is promoted only when it
/// reports its own finished transition and the active store either reports
/// a finished one too or the engine compares published positions at or
/// ahead. Without the stage's own finished transition even `AtOrAhead`
/// leaves its position unknown, as does progress read on one side only, so
/// the writer checks the stage. An active store partway
/// through a transition already serves rows past the stage, and a stage
/// partway through its own (partial) is finished first, so both catch up. An
/// explicit `Behind` catches up whatever else is proven, even for a stage
/// whose cursor is ahead.
fn level_stage_steps(staged_header: StoreHeader) -> TestResult<Vec<(SourceEvidence, SchemaWork)>> {
    let finished = Some(TransitionProgress::Finished);
    let unfinished = Some(TransitionProgress::Unfinished);
    let check = SchemaWork::CheckStagedSource(staged_header);
    let promote = SchemaWork::PromoteDerived(staged_header);
    let catch_up = SchemaWork::CatchUpDerived(staged_header);
    let ahead_but_behind = stage_evidence(CursorHistory::Verified, 10, 1)?.with_active_cursor(
        ActiveCursor::new(CursorHistory::Verified, 9).with_fence_order(FenceOrder::Behind),
    );
    Ok(vec![
        (finished_level_evidence()?, promote.clone()),
        (level_evidence(finished, None, None)?, check.clone()),
        (level_evidence(None, finished, None)?, check.clone()),
        (
            level_evidence(None, None, Some(FenceOrder::AtOrAhead))?,
            check.clone(),
        ),
        (
            level_evidence(None, finished, Some(FenceOrder::AtOrAhead))?,
            check,
        ),
        (
            level_evidence(finished, None, Some(FenceOrder::AtOrAhead))?,
            promote,
        ),
        (
            level_evidence(finished, unfinished, None)?,
            catch_up.clone(),
        ),
        (
            level_evidence(unfinished, finished, None)?,
            catch_up.clone(),
        ),
        (level_evidence(unfinished, None, None)?, catch_up.clone()),
        (
            level_evidence(unfinished, finished, Some(FenceOrder::AtOrAhead))?,
            catch_up.clone(),
        ),
        (
            level_evidence(finished, finished, Some(FenceOrder::Behind))?,
            catch_up.clone(),
        ),
        (ahead_but_behind, catch_up),
    ])
}

/// The work each proof of a later stage's published position asks of the
/// writer for a READY stage at `staged_header`. None reserves space.
///
/// The stage's cursor is verified at event 10 and the active store's at
/// event 9. One synthetic view transition can span several events, so the
/// later event proves nothing alone: the stage is promoted only when it
/// reports its own finished transition and the active store reports a
/// finished one, or the engine compares published positions at or ahead.
/// Beside an active store partway through a transition, or one whose
/// progress the engine did not read, the stage's position stays unknown
/// without that comparison, and a stage without its own finished
/// transition stays unknown whatever else is proven.
fn later_stage_steps(staged_header: StoreHeader) -> TestResult<Vec<(SourceEvidence, SchemaWork)>> {
    let finished = Some(TransitionProgress::Finished);
    let unfinished = Some(TransitionProgress::Unfinished);
    let at_or_ahead = Some(FenceOrder::AtOrAhead);
    let later = |staged, active, order| verified_view_evidence(10, staged, active, order);
    let check = SchemaWork::CheckStagedSource(staged_header);
    let promote = SchemaWork::PromoteDerived(staged_header);
    Ok(vec![
        (later(finished, finished, None)?, promote.clone()),
        (later(finished, None, None)?, check.clone()),
        (later(finished, unfinished, None)?, check.clone()),
        (later(finished, None, at_or_ahead)?, promote.clone()),
        (later(finished, unfinished, at_or_ahead)?, promote),
        (later(None, finished, None)?, check.clone()),
        (later(None, finished, at_or_ahead)?, check.clone()),
        (later(None, None, at_or_ahead)?, check),
    ])
}

/// The staged schema's writer switches to a READY stage only on current
/// source evidence, and rebuilds an unfinished stage only with the rebuild's
/// prerequisites.
///
/// Beside `ready_pair`, a READY stage and its header alone switch nothing:
/// the probe reports no source evidence, so without the engine's evidence
/// the writer checks the stage's source ([`ready_stage_steps`]). A verified
/// cursor level with the active store's, or past it, proves nothing alone,
/// because a view generation's rows can lead its cursor: only the stage's
/// own finished transition, with proof of the active store's published
/// position, promotes it ([`level_stage_steps`], [`later_stage_steps`]). A
/// stage behind the READY active store catches up, and one whose next event
/// the source no longer retains is replaced by a fresh store. A stage whose
/// cursor carries another lineage, or whose event did not commit its tip,
/// is replaced even when its numbers look current. A stage whose fence
/// left the source's branch in a reorg its writer can follow catches up
/// even level with the active store, and one whose fence the source can no
/// longer move back is replaced. A stage whose replay stopped is replaced
/// even when its cursor matches the source and the active store. Beside an active store of a replaced
/// history whose fence left the source's branch, only the source's tip
/// places the stage: at the tip it is promoted once it reports its own
/// finished transition, below it it catches up, and without the tip or
/// that transition its position stays unknown. The unfinished stage beside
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
    for (found, work) in level_stage_steps(staged_header)?
        .into_iter()
        .chain(later_stage_steps(staged_header)?)
    {
        let observed = ready_pair.with_staged_source_evidence(found);
        assert_finished_stage_step(writer, &observed, work, false)?;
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
    write_closed(
        &active_path,
        &[],
        &[
            (STORE_HEADER_KEY, views_header()?.encode()),
            readiness(DerivedStoreReadiness::Ready),
        ],
        &[],
        &[],
    )?;
    let staged_path = temporary.path().join("staged");
    let staged_header = header(StoreIdentity::MaterializedViews, NETWORK, 2, 2)?;
    write_closed(
        &staged_path,
        &[],
        &[
            (STORE_HEADER_KEY, staged_header.encode()),
            readiness(DerivedStoreReadiness::Building),
            (MIGRATION_JOURNAL_KEY, b"not a journal".to_vec()),
        ],
        &[],
        &[],
    )?;
    let active = observe_unchanged(&active_path)?;
    let staged = *observe_unchanged(&staged_path)?.active();
    assert_eq!(staged.journal(), JournalState::Unreadable);
    assert_eq!(staged.rebuild(), RebuildState::Unfinished);
    assert_eq!(
        active.with_staged_generation(staged),
        StoreObservation::new(StoreContents::Header(views_header()?)).with_staged_generation(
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

/// Observed active and staged view containers compose with the replacement model.
///
/// The writer marks a staged view container READY before it switches the active-set
/// pointer, but a READY newer stage and its header alone never switch
/// readers: the staged schema's writer validates the stage against the
/// canonical store and promotes it only on current source evidence, and
/// the rebuild's inputs and space still gate building an unfinished stage.
/// A stage whose readiness cannot be read is refused, never promoted or
/// rebuilt, and a binary the READY active view container admits keeps serving it
/// whatever the stage holds, evidence included.
#[test]
fn observed_view_generations_compose_into_promotion_and_rebuild() -> TestResult {
    let temporary = TempDir::new()?;
    let observe = |name: &str, s: u16, readiness: Option<Vec<u8>>, rebuild| -> TestResult<_> {
        let path = temporary.path().join(name);
        let found = header(StoreIdentity::MaterializedViews, NETWORK, s, s)?;
        let mut records: Vec<(&[u8], Vec<u8>)> = vec![(STORE_HEADER_KEY, found.encode())];
        records.extend(readiness.map(|record| (STORE_READINESS_KEY, record)));
        write_closed(&path, &[], &records, &[], &[])?;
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
    let active_header = views_header()?;
    let staged_header = header(StoreIdentity::MaterializedViews, NETWORK, 2, 2)?;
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

    let serving = AdmissionContext::new(MaterializedViewStore::schema_support(), NETWORK);
    let current = finished_level_evidence()?;
    let at_source_tip = off_branch_evidence(SOURCE_TIP, Some(SOURCE_TIP))?
        .with_transition_progress(TransitionProgress::Finished);
    let partial = partial_level_evidence()?;
    for observed in [staged_ready, staged_building]
        .into_iter()
        .chain(unreadable)
        .flat_map(|staged| {
            [
                beside(staged),
                beside(staged).with_staged_source_evidence(current),
                beside(staged).with_staged_source_evidence(at_source_tip),
                beside(staged).with_staged_source_evidence(partial),
            ]
        })
    {
        let assessment = serving.assess(observed);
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

/// A READY view stage below the READY active container's floor is never
/// promoted, caught up, or checked, but evidence that requires a fresh
/// generation still replaces it.
///
/// Beside an active container at schema 2 and floor 2, a schema-3 stage at
/// floor 1 would re-admit schema-1 binaries the published container refuses
/// once promoted: the schema-3 writer refuses it without evidence and on
/// finished, later, or partial evidence. A stopped replay requires a fresh
/// generation, which takes precedence: the writer, whose own fresh floor is
/// 1, replaces the stage with a schema-3 store that keeps floor 2. The same
/// stage at floor 2 follows its evidence: it is promoted on finished
/// evidence, caught up while it is partway through a transition, and
/// checked when its position is unknown.
#[test]
fn a_view_stage_below_the_published_floor_is_only_replaced() -> TestResult {
    let temporary = TempDir::new()?;
    let observe = |name: &str, s: u16, f: u16| -> TestResult<_> {
        let path = temporary.path().join(name);
        let found = header(StoreIdentity::MaterializedViews, NETWORK, s, f)?;
        write_closed(
            &path,
            &[],
            &[
                (STORE_HEADER_KEY, found.encode()),
                readiness(DerivedStoreReadiness::Ready),
            ],
            &[],
            &[],
        )?;
        Ok((
            found,
            observed_generation(
                &path,
                GenerationObservation::new(StoreContents::Header(found)),
            )?,
        ))
    };
    let (_, active) = observe("active", 2, 2)?;
    let (_, below_floor) = observe("staged-below-floor", 3, 1)?;
    let (kept_header, at_floor) = observe("staged-at-floor", 3, 2)?;
    let beside = |staged| StoreObservation::from(active).with_staged_generation(staged);
    let support = SchemaSupport::new(
        StoreEngine::RocksDb,
        StoreIdentity::MaterializedViews,
        schema(3)?,
        schema(1)?,
        Vec::new(),
    )
    .ok_or("invalid support")?;
    let writer = AdmissionContext::new(support, NETWORK)
        .with_available_inputs([RequiredInput::CanonicalStore]);
    let partial = partial_level_evidence()?;
    let refused = AdmissionDecision::Refused(RefusalReason::StagedGenerationUnusable {
        cause: RebuildCause::StagedFloorBelowActive,
    });
    for observed in [
        beside(below_floor),
        beside(below_floor).with_staged_source_evidence(finished_level_evidence()?),
        beside(below_floor).with_staged_source_evidence(staged_evidence(10, 1)?),
        beside(below_floor).with_staged_source_evidence(partial),
    ] {
        assert_eq!(writer.assess(observed).decision(), &refused, "{observed:?}");
    }
    let stopped = beside(below_floor)
        .with_staged_source_evidence(fence_evidence(SourceBinding::ReplayStopped)?);
    assert_eq!(
        writer.assess(stopped).decision(),
        &AdmissionDecision::Pending {
            actor: Actor::StoreWriter,
            work: SchemaWork::ReplaceDerived(kept_header),
        },
    );

    for (found, work) in [
        (
            finished_level_evidence()?,
            SchemaWork::PromoteDerived(kept_header),
        ),
        (partial, SchemaWork::CatchUpDerived(kept_header)),
        (
            staged_evidence(9, 1)?,
            SchemaWork::CheckStagedSource(kept_header),
        ),
    ] {
        let assessment = writer.assess(beside(at_floor).with_staged_source_evidence(found));
        assert_eq!(
            assessment.disposition(AdmissionRole::Writer),
            Disposition::Perform(work),
            "{found:?}"
        );
    }
    Ok(())
}

#[test]
fn foreign_and_newer_headers_refuse() -> TestResult {
    let temporary = TempDir::new()?;
    let template = template(&temporary)?;
    // A canonical header has no readiness, so even a READY record beside it
    // is unreadable; the decision refuses the lineage first either way.
    for (name, found, expected, rebuild) in [
        (
            "canonical",
            header(StoreIdentity::Canonical, NETWORK, 1, 1)?,
            AdmissionDecision::Refused(RefusalReason::StoreIdentityMismatch {
                found: StoreIdentity::Canonical,
            }),
            RebuildState::Unreadable,
        ),
        (
            "wallet",
            header(StoreIdentity::Wallet, NETWORK, 1, 1)?,
            AdmissionDecision::Refused(RefusalReason::StoreIdentityMismatch {
                found: StoreIdentity::Wallet,
            }),
            RebuildState::Absent,
        ),
        (
            "mainnet",
            header(
                StoreIdentity::MaterializedViews,
                Network::ZcashMainnet,
                1,
                1,
            )?,
            AdmissionDecision::Refused(RefusalReason::ChainEpochNetworkMismatch {
                found: Network::ZcashMainnet,
            }),
            RebuildState::Absent,
        ),
        (
            "newer",
            header(StoreIdentity::MaterializedViews, NETWORK, 3, 2)?,
            AdmissionDecision::Refused(RefusalReason::StoreNewerThanBinary {
                minimum_schema: schema(2)?,
            }),
            RebuildState::Absent,
        ),
    ] {
        let path = temporary.path().join(name);
        copy_store(&template, &path)?;
        write_closed(
            &path,
            &[],
            &[
                (STORE_HEADER_KEY, found.encode()),
                readiness(DerivedStoreReadiness::Ready),
            ],
            &[],
            &[],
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
fn readiness_without_a_header_is_a_missing_header_whatever_the_layout() -> TestResult {
    let temporary = TempDir::new()?;
    let zero_x = template(&temporary)?;
    let minimal = temporary.path().join("minimal");
    minimal_zero_x(&minimal, 1_u16.to_be_bytes().to_vec())?;
    let unrecognized = temporary.path().join("unrecognized");
    write_closed(
        &unrecognized,
        &CONTAINER_FAMILIES,
        &[(b"anything", b"else".to_vec())],
        &[],
        &[],
    )?;
    let bare = temporary.path().join("bare");
    write_closed(&bare, &[], &[], &[], &[])?;
    let bases = [
        (&zero_x, StoreContents::PreBaseline),
        (&minimal, StoreContents::PreBaseline),
        (&unrecognized, StoreContents::Unrecognized),
        (&bare, StoreContents::Unrecognized),
    ];
    let missing_header = StoreContents::InvalidHeader {
        defect: HeaderDefect::MissingHeader,
    };
    let records = [
        DerivedStoreReadiness::Building.encode().to_vec(),
        DerivedStoreReadiness::Ready.encode().to_vec(),
        b"corrupt".to_vec(),
        Vec::new(),
    ];
    let mut case = 0_u8;
    for (base, without_readiness) in bases {
        assert_eq!(
            observe_unchanged(base)?,
            StoreObservation::new(without_readiness),
            "{}",
            base.display()
        );
        for record in &records {
            case += 1;
            let path = temporary.path().join(format!("case-{case}"));
            copy_store(base, &path)?;
            write_closed(
                &path,
                &[],
                &[(STORE_READINESS_KEY, record.clone())],
                &[],
                &[],
            )?;
            let observation = observe_unchanged(&path)?;
            assert_eq!(
                observation,
                StoreObservation::new(missing_header).with_rebuild(RebuildState::Unreadable),
                "{} {record:?}",
                base.display()
            );
            assert_eq!(
                decision(&observation),
                rebuild_required(RebuildCause::InvalidHeader {
                    defect: HeaderDefect::MissingHeader,
                }),
                "{} {record:?}",
                base.display()
            );
        }
    }
    Ok(())
}

#[test]
fn header_defects_outrank_journals_and_readiness() -> TestResult {
    let temporary = TempDir::new()?;
    let template = template(&temporary)?;
    let headless = temporary.path().join("headless");
    copy_store(&template, &headless)?;
    write_closed(
        &headless,
        &[],
        &[(MIGRATION_JOURNAL_KEY, b"not a journal".to_vec())],
        &[],
        &[],
    )?;
    assert_eq!(
        observe_unchanged(&headless)?,
        StoreObservation::new(StoreContents::InvalidHeader {
            defect: HeaderDefect::MissingHeader,
        })
        .with_journal(JournalState::Unreadable)
    );

    // A header defect outranks the journal and the readiness record.
    let oversized = [views_header()?.encode(), vec![0; 300]].concat();
    write_closed(
        &headless,
        &[],
        &[
            (STORE_HEADER_KEY, oversized.clone()),
            readiness(DerivedStoreReadiness::Ready),
        ],
        &[],
        &[],
    )?;
    assert_eq!(
        observe_unchanged(&headless)?,
        StoreObservation::new(StoreContents::InvalidHeader {
            defect: HeaderDefect::Length {
                found: oversized.len(),
            },
        })
        .with_journal(JournalState::Unreadable)
    );

    let journaled = temporary.path().join("journaled");
    copy_store(&template, &journaled)?;
    write_closed(
        &journaled,
        &[],
        &[
            (STORE_HEADER_KEY, views_header()?.encode()),
            readiness(DerivedStoreReadiness::Ready),
            (MIGRATION_JOURNAL_KEY, b"not a journal".to_vec()),
        ],
        &[],
        &[],
    )?;
    assert_eq!(
        decision(&observe_unchanged(&journaled)?),
        rebuild_required(RebuildCause::UnexpectedJournal)
    );
    Ok(())
}

#[test]
fn the_inventory_belongs_to_view_admissions_only() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("views");
    zero_x_container(&path)?;
    let wallet = header(StoreIdentity::Wallet, NETWORK, 1, 1)?;
    let AdmissionDecision::Open(wallet_admission) = AdmissionContext::new(
        SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::Wallet),
        NETWORK,
    )
    .assess(StoreObservation::new(StoreContents::Header(wallet)))
    .decision()
    .clone() else {
        return Err("a wallet header must open for a wallet binary".into());
    };
    assert!(matches!(
        MaterializedViewStore::admitted_view_schemas(&path, wallet_admission),
        Err(MaterializedViewStoreError::SchemaAdmission { .. })
    ));
    Ok(())
}

/// A PostgreSQL admission has no `RocksDB` inventory.
///
/// An admission of the same identity and binary schema from another engine
/// is refused before the container is opened, so a missing path is refused the
/// same way and nothing is created, replayed, or changed.
#[test]
fn the_inventory_refuses_another_engine_before_opening_the_container() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("views");
    zero_x_container(&path)?;
    mark_one_x(&path, 1, 1)?;
    let rocksdb = admitted(&path)?;
    let AdmissionDecision::Open(postgres) = AdmissionContext::new(
        SchemaSupport::baseline(StoreEngine::Postgres, StoreIdentity::MaterializedViews),
        NETWORK,
    )
    .assess(StoreObservation::new(
        StoreContents::Header(views_header()?),
    ))
    .decision()
    .clone() else {
        return Err("a PostgreSQL view-container baseline must open".into());
    };
    assert_eq!(postgres.engine(), StoreEngine::Postgres);
    assert_eq!(postgres.store(), rocksdb.store());
    assert_eq!(postgres.binary_schema(), rocksdb.binary_schema());
    MaterializedViewStore::admitted_view_schemas(&path, rocksdb)?;

    let missing = temporary.path().join("missing");
    for location in [&path, &missing] {
        let before = snapshot(temporary.path())?;
        let Err(MaterializedViewStoreError::SchemaAdmission { reason }) =
            MaterializedViewStore::admitted_view_schemas(location, postgres)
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
fn unreadable_containers_are_errors_and_keep_their_retry_class() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("views");
    zero_x_container(&path)?;
    std::fs::write(path.join("CURRENT"), b"MANIFEST-999999\n")?;
    let before = snapshot(&path)?;
    let outcome = MaterializedViewStore::observe_schema(&path);
    assert_eq!(
        snapshot(&path)?,
        before,
        "the failed probe changed the store"
    );
    let Err(error) = outcome else {
        return Err(format!("expected a read error, found {outcome:?}").into());
    };
    assert!(error.is_transient_read_failure(), "{error}");
    assert!(MaterializedViewStoreError::from(error).may_heal_on_retry());

    std::fs::write(path.join("CURRENT"), b"not a manifest name")?;
    let Err(error) = MaterializedViewStore::observe_schema(&path) else {
        return Err("a corrupt CURRENT must not become an observation".into());
    };
    assert!(!error.is_transient_read_failure(), "{error}");
    assert!(!MaterializedViewStoreError::from(error).may_heal_on_retry());
    Ok(())
}

#[test]
fn zero_x_header_and_headerless_containers_classify_and_the_inventory_admits() -> TestResult {
    let temporary = TempDir::new()?;
    let template = template(&temporary)?;

    let zero_x = temporary.path().join("zero-x");
    copy_store(&template, &zero_x)?;
    assert_eq!(
        MaterializedViewStore::observe_schema(&zero_x)?,
        StoreObservation::new(StoreContents::PreBaseline)
    );

    // A header, and 1.x metadata without one, classify the store.
    let headed = temporary.path().join("headed");
    copy_store(&template, &headed)?;
    mark_one_x(&headed, 1, 1)?;
    assert_eq!(
        MaterializedViewStore::observe_schema(&headed)?,
        StoreObservation::new(StoreContents::Header(views_header()?))
    );
    let missing_header = StoreObservation::new(StoreContents::InvalidHeader {
        defect: HeaderDefect::MissingHeader,
    });
    for (case, record, expected) in [
        (
            "journaled",
            (MIGRATION_JOURNAL_KEY, b"not a journal".to_vec()),
            missing_header.with_journal(JournalState::Unreadable),
        ),
        (
            "readied",
            readiness(DerivedStoreReadiness::Ready),
            missing_header.with_rebuild(RebuildState::Unreadable),
        ),
    ] {
        let path = temporary.path().join(case);
        copy_store(&template, &path)?;
        write_closed(&path, &[], &[record], &[], &[])?;
        assert_eq!(
            MaterializedViewStore::observe_schema(&path)?,
            expected,
            "{case}"
        );
    }

    let admitted = admitted(&headed)?;
    let inventory = MaterializedViewStore::admitted_view_schemas(&headed, admitted)?;
    assert!(inventory.is_current());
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

/// Takes the admitted view schemas of `path` within ten seconds.
///
/// The inventory runs on its own thread, so one that blocks opening a FIFO
/// fails instead of hanging. Requires that nothing under `path`'s parent
/// changed, so no directory was created either.
fn view_schemas_bounded(
    path: &Path,
    admitted: AdmittedSchema,
) -> TestResult<Result<usize, MaterializedViewStoreError>> {
    let watched = path.parent().ok_or("no parent")?;
    let before = snapshot(watched)?;
    let (sender, receiver) = std::sync::mpsc::channel();
    let probe_path = path.to_path_buf();
    std::thread::spawn(move || {
        let outcome = MaterializedViewStore::admitted_view_schemas(&probe_path, admitted)
            .map(|inventory| inventory.views().len());
        // The receiver is gone only when the test already failed.
        let _ignored = sender.send(outcome);
    });
    let outcome = receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .map_err(|_| format!("the view inventory of {} blocked", path.display()))?;
    assert_eq!(
        snapshot(watched)?,
        before,
        "the inventory changed the store"
    );
    Ok(outcome)
}

/// Requires a permanent probe refusal naming `failed`.
fn assert_refused(outcome: &Result<usize, MaterializedViewStoreError>, failed: &Path, case: &str) {
    assert!(
        matches!(
            outcome,
            Err(MaterializedViewStoreError::SchemaProbe {
                transient: false,
                source: RocksDbSchemaProbeError::PathUnavailable { path, source },
            }) if path == failed && source.kind() == std::io::ErrorKind::InvalidData
        ),
        "{case}: {outcome:?}"
    );
}

#[test]
fn the_view_inventory_refuses_special_files_before_the_engine_reads_them() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let template = temporary.path().join("template");
    zero_x_container(&template)?;
    mark_one_x(&template, 1, 1)?;
    let baseline = admitted(&template)?;
    let cases = temporary.path().join("cases");
    std::fs::create_dir(&cases)?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;
    let manifest_name = std::fs::read_to_string(template.join("CURRENT"))?;
    let manifest_name = manifest_name.trim_end().to_owned();

    // `CURRENT`, its manifest, and every log the open would replay must be
    // regular files, directly or through a link.
    for (case, target, linked, replaces) in [
        ("fifo-current", "CURRENT", false, true),
        ("linked-fifo-current", "CURRENT", true, true),
        ("fifo-manifest", manifest_name.as_str(), false, true),
        ("linked-fifo-manifest", manifest_name.as_str(), true, true),
        ("fifo-log", "999999.log", false, false),
        ("linked-fifo-log", "999999.log", true, false),
        ("leading-zeros-log", "000000000000999999.log", false, false),
    ] {
        let path = cases.join(case);
        copy_store(&template, &path)?;
        let special = path.join(target);
        if replaces {
            std::fs::remove_file(&special)?;
        }
        if linked {
            let fifo = elsewhere.join(case);
            make_fifo(&fifo)?;
            symlink(&fifo, &special)?;
        } else {
            make_fifo(&special)?;
        }
        assert_refused(&view_schemas_bounded(&path, baseline)?, &special, case);
    }
    let path = cases.join("directory-manifest");
    copy_store(&template, &path)?;
    let manifest = path.join(&manifest_name);
    std::fs::remove_file(&manifest)?;
    std::fs::create_dir(&manifest)?;
    assert_refused(
        &view_schemas_bounded(&path, baseline)?,
        &manifest,
        "directory manifest",
    );

    // A FIFO under a name the open never replays is not checked, and a
    // regular log moved elsewhere is read through its link.
    let path = cases.join("unrelated");
    copy_store(&template, &path)?;
    make_fifo(&path.join("999999.log.tmp"))?;
    if let Some(log) = std::fs::read_dir(&path)?
        .filter_map(Result::ok)
        .map(|found| found.path())
        .find(|found| {
            found
                .extension()
                .is_some_and(|extension| extension == "log")
        })
    {
        let moved = elsewhere.join("moved.log");
        std::fs::rename(&log, &moved)?;
        symlink(&moved, &log)?;
    }
    assert_eq!(
        view_schemas_bounded(&path, baseline)??,
        BUNDLED_CONSUMERS.len()
    );

    // A missing path is the listing's own error and creates nothing.
    let missing = cases.join("missing");
    let outcome = view_schemas_bounded(&missing, baseline)?;
    assert!(
        matches!(
            &outcome,
            Err(MaterializedViewStoreError::SchemaProbe {
                source: RocksDbSchemaProbeError::RocksDb { .. },
                ..
            })
        ),
        "{outcome:?}"
    );
    assert!(!missing.exists());
    Ok(())
}

/// The lineage this layout's binary admits.
const OWN_IDENTITY: StoreIdentity = StoreIdentity::MaterializedViews;
/// A derived lineage that is not this layout's.
const FOREIGN_IDENTITY: StoreIdentity = StoreIdentity::Wallet;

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
    let template = template(&temporary)?;
    let seed = |path: &Path, records: &[(&[u8], Vec<u8>)]| -> TestResult {
        copy_store(&template, path)?;
        write_closed(path, &[], records, &[], &[])
    };
    // A READY active generation that serves this layout's schema-1 binary.
    let active_path = temporary.path().join("active");
    let active_header = views_header()?;
    seed(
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
            seed(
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
        AdmissionContext::new(MaterializedViewStore::schema_support(), NETWORK).assess(observation);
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

/// What a headerless 0.x container recognition and, once a READY 1.x header
/// admits the same container, its inventory found.
type BoundOutcome = (
    StoreObservation,
    Result<super::MaterializedViewSchemaInventory, MaterializedViewStoreError>,
);

/// Observes a headerless 0.x container, then takes its admitted inventory.
///
/// The container at `path` holds its own families, `families`, a version,
/// and `manifest`. Once observed, it is marked READY 1.x and inventoried
/// under that admission. Neither read changes the store.
fn headerless_then_admitted(
    path: &Path,
    families: &[String],
    manifest: Metadata,
) -> TestResult<BoundOutcome> {
    let families: Vec<&str> = CONTAINER_FAMILIES
        .into_iter()
        .chain(families.iter().map(String::as_str))
        .collect();
    let metadata: Metadata = std::iter::once((STORE_FORMAT_VERSION_KEY.to_vec(), vec![0, 2]))
        .chain(manifest)
        .collect();
    write_closed(path, &families, &[], &metadata, &[])?;
    let observation = observe_unchanged(path)?;
    mark_one_x(path, 1, 1)?;
    let admission = admitted(path)?;
    let before = snapshot(path)?;
    let inventory = MaterializedViewStore::admitted_view_schemas(path, admission);
    assert_eq!(snapshot(path)?, before, "the inventory changed the store");
    Ok((observation, inventory))
}

/// `count` distinct family names, each `tag` and its index padded with `x`
/// to `length` bytes.
fn sized_families(tag: char, count: usize, length: usize) -> Vec<String> {
    (0..count)
        .map(|index| {
            let mut name = format!("{tag}{index:02}");
            name.extend(std::iter::repeat_n('x', length.saturating_sub(name.len())));
            name
        })
        .collect()
}

fn manifest_entry(schema: u16, families: &[String]) -> TestResult<Vec<u8>> {
    let families: Vec<&str> = families.iter().map(String::as_str).collect();
    Ok(encode_manifest_entry(schema, &families)?)
}

/// Requires a recognized container whose inventory admits it.
fn assert_admitted(case: &str, (observation, inventory): &BoundOutcome) {
    assert_eq!(
        *observation,
        StoreObservation::new(StoreContents::PreBaseline),
        "{case}"
    );
    assert!(inventory.is_ok(), "{case}: {inventory:?}");
}

/// Requires an unrecognized container whose inventory refuses its manifest
/// with a reason that contains `expected`.
fn assert_manifest_refused(case: &str, (observation, inventory): &BoundOutcome, expected: &str) {
    assert_eq!(
        *observation,
        StoreObservation::new(StoreContents::Unrecognized),
        "{case}"
    );
    assert!(
        matches!(
            inventory,
            Err(MaterializedViewStoreError::ConsumerManifest { reason, .. }) if reason.contains(expected)
        ),
        "{case}: {inventory:?}"
    );
}

/// The manifest scan's name and entry bounds admit their limits only.
///
/// It admits a 128-byte view name and a 16,452-byte entry, the most a
/// well-formed entry of 64 families of 255-byte names holds, and refuses one
/// byte more of either. An entry of 65 well-formed families fits the byte
/// bounds and is refused for its count.
#[test]
fn the_manifest_bounds_admit_their_limits_and_refuse_one_more() -> TestResult {
    let temporary = TempDir::new()?;
    let widest = sized_families('f', 64, 255);
    let widest_entry = manifest_entry(1, &widest)?;
    assert_eq!(widest_entry.len(), 4 + 64 * (2 + 255));

    let at_limits = headerless_then_admitted(
        &temporary.path().join("at-limits"),
        &widest,
        vec![(
            consumer_schema_manifest_key(&"k".repeat(128)),
            widest_entry.clone(),
        )],
    )?;
    assert_admitted("a 128-byte name with the widest entry", &at_limits);
    let recorded = at_limits.1.as_ref().map_err(ToString::to_string)?.views();
    assert!(
        recorded.iter().any(|view| view.name().len() == 128
            && view.state() == MaterializedViewSchemaState::NotBundled
            && view.recorded_column_families() == widest.as_slice()),
        "{recorded:?}"
    );

    let small = vec!["key_rows".to_owned()];
    let crowded_entry = sized_families('r', 65, 3);
    let cases: [(&str, Vec<String>, Metadata, &str); 3] = [
        (
            "a 129-byte name",
            small.clone(),
            vec![(
                consumer_schema_manifest_key(&"k".repeat(129)),
                manifest_entry(1, &small)?,
            )],
            "exceeds",
        ),
        (
            "a 16,453-byte entry",
            widest,
            vec![(
                consumer_schema_manifest_key("view"),
                [widest_entry, vec![0]].concat(),
            )],
            "exceeds",
        ),
        (
            "65 well-formed families",
            crowded_entry.clone(),
            vec![(
                consumer_schema_manifest_key("view"),
                manifest_entry(1, &crowded_entry)?,
            )],
            "records more families",
        ),
    ];
    for (case, families, manifest, expected) in cases {
        let path = temporary.path().join(case.replace(' ', "-"));
        let outcome = headerless_then_admitted(&path, &families, manifest)?;
        assert_manifest_refused(case, &outcome, expected);
    }
    Ok(())
}

/// The whole manifest may hold exactly 1 MiB of keys and entries.
///
/// No manifest the inventory admits can reach that total: each family it
/// names must exist and belong to one view, and a store lists at most 1,024
/// families, four of them the container's own, so the entries hold at most
/// 1,020 names of 2 + 255 bytes. With 256 views of 4-byte headers and
/// 146-byte keys, that is 300,540 bytes. Recognition lets views share
/// families, so 64 views naming the same 255-byte families reach it exactly,
/// and the inventory then refuses the shared families, not the total.
#[test]
fn the_manifest_total_admits_one_mebibyte_and_refuses_one_byte_more() -> TestResult {
    let temporary = TempDir::new()?;
    let widest = sized_families('f', 64, 255);
    let padding = sized_families('p', 1, 215);
    let families = [widest.as_slice(), padding.as_slice()].concat();
    let full = manifest_entry(1, &widest)?;
    let last = manifest_entry(1, &[&widest[..41], padding.as_slice()].concat())?;
    let manifest = |last_name: &str| -> Metadata {
        (0..63)
            .map(|index| {
                (
                    consumer_schema_manifest_key(&format!("v{index:02}")),
                    full.clone(),
                )
            })
            .chain([(consumer_schema_manifest_key(last_name), last.clone())])
            .collect()
    };
    let total = |manifest: &Metadata| -> usize {
        manifest
            .iter()
            .map(|(key, entry)| key.len() + entry.len())
            .sum()
    };

    let at_limit = manifest("z");
    assert_eq!(total(&at_limit), 1 << 20);
    let (observation, inventory) =
        headerless_then_admitted(&temporary.path().join("at-limit"), &families, at_limit)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::PreBaseline)
    );
    assert!(
        matches!(
            &inventory,
            Err(MaterializedViewStoreError::SchemaAdmission { reason }) if reason.contains("both claim")
        ),
        "{inventory:?}"
    );

    let one_over = manifest("zz");
    assert_eq!(total(&one_over), (1 << 20) + 1);
    let outcome =
        headerless_then_admitted(&temporary.path().join("one-over"), &families, one_over)?;
    assert_manifest_refused("one byte past 1 MiB", &outcome, "exceeds");
    Ok(())
}

/// Requires that the headerless container's recognition and its admitted
/// inventory both stop at the listing's `bound`, the inventory permanently.
fn assert_listing_refused(
    case: &str,
    (observation, inventory): &BoundOutcome,
    bound: &str,
) -> TestResult {
    assert_eq!(
        *observation,
        StoreObservation::new(StoreContents::Unrecognized),
        "{case}"
    );
    match inventory {
        Err(
            error @ MaterializedViewStoreError::SchemaProbe {
                source: RocksDbSchemaProbeError::BoundExceeded { bound: found },
                ..
            },
        ) => {
            assert_eq!(*found, bound, "{case}");
            assert!(!error.may_heal_on_retry(), "{case}");
            Ok(())
        }
        other => Err(format!("{case}: expected {bound}, found {other:?}").into()),
    }
}

/// A 0.x container past the listing's name or family-count bound is not
/// recognized, and its admitted inventory refuses it permanently.
#[test]
fn listing_bounds_leave_a_container_unrecognized_and_its_inventory_refused() -> TestResult {
    let temporary = TempDir::new()?;
    let at_limit = sized_families('n', 1, MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES);
    let view = vec![(
        consumer_schema_manifest_key("view"),
        manifest_entry(1, &at_limit)?,
    )];
    // The same container with only the 255-byte name is a 0.x container.
    let named = temporary.path().join("named");
    assert_admitted(
        "a 255-byte name",
        &headerless_then_admitted(&named, &at_limit, view.clone())?,
    );

    let one_over = [
        at_limit.clone(),
        sized_families('o', 1, MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES + 1),
    ]
    .concat();
    let outcome =
        headerless_then_admitted(&temporary.path().join("long-name"), &one_over, view.clone())?;
    assert_listing_refused("a 256-byte name", &outcome, "column family name length")?;

    // `default`, the container's three families, and the view's make five.
    let crowded = [
        at_limit,
        sized_families('c', MAXIMUM_PROBED_COLUMN_FAMILIES - 4, 5),
    ]
    .concat();
    let outcome = headerless_then_admitted(&temporary.path().join("crowded"), &crowded, view)?;
    assert_listing_refused("1,025 families", &outcome, "column family count")
}
