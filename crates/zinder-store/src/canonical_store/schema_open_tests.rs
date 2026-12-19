//! Schema admission through the real canonical writer, secondary, builder,
//! and checkpoint paths.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

use tempfile::TempDir;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, ConsensusBranchId, Network, NetworkUpgradeActivation,
    NetworkUpgradeActivations,
};

use super::{
    CanonicalReorgPolicy, CanonicalStoreError, CanonicalStoreRequirements, RocksDbCanonicalBuilder,
    RocksDbCanonicalSecondary, RocksDbCanonicalStore,
    live_replacement_tests::{loaded_build, publish_loaded_build},
    rocksdb::{
        CanonicalStoreAdmissionExpectation, StoredDataAdmission,
        canonical_column_family_descriptors,
    },
    schema_open::after_preflight,
};
use crate::{
    RawBlobRetention, RocksDbResourceBudget,
    schema_admission::{
        Disposition, JournalConflict, MigrationJournal, ReasonCode, RebuildCause, RefusalReason,
        SchemaVersion, SchemaWork, StoreHeader, StoreIdentity,
    },
    store_header_file::{Rebuild, STORE_HEADER_FILE_NAME, replace},
};

pub(super) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

pub(super) const NETWORK: Network = Network::ZcashTestnet;
const REORG_WINDOW: u32 = 2;
#[cfg(unix)]
const CRASH_CHILD: &str = "canonical_store::schema_open_tests::build_crash_child_process";

pub(super) fn schema(number: u16) -> TestResult<SchemaVersion> {
    SchemaVersion::new(number).ok_or_else(|| "schema zero".into())
}

pub(super) fn header(network: Network, written: u16, floor: u16) -> TestResult<StoreHeader> {
    StoreHeader::new(
        StoreIdentity::Canonical,
        network,
        schema(written)?,
        schema(floor)?,
    )
    .ok_or_else(|| "floor above schema".into())
}

fn binary_schema() -> u16 {
    RocksDbCanonicalStore::schema_support().schema().get()
}

fn binary_header(network: Network) -> TestResult<StoreHeader> {
    let support = RocksDbCanonicalStore::schema_support();
    StoreHeader::new(
        StoreIdentity::Canonical,
        network,
        support.schema(),
        support.compat_floor(),
    )
    .ok_or_else(|| "floor above schema".into())
}

fn journal() -> TestResult<MigrationJournal> {
    let from = binary_schema();
    MigrationJournal::new(schema(from)?, schema(from + 1)?, schema(from)?, [7; 32])
        .ok_or_else(|| "invalid journal".into())
}

fn activations() -> TestResult<NetworkUpgradeActivations> {
    Ok(super::test_network_upgrade_activations(NETWORK)?)
}

pub(super) fn load(path: &Path) -> TestResult<RocksDbCanonicalBuilder> {
    loaded_build(path, REORG_WINDOW, BlockHeight::new(4))
}

fn publish(builder: RocksDbCanonicalBuilder) -> TestResult<RocksDbCanonicalStore> {
    publish_loaded_build(
        builder,
        BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32])),
    )
}

/// Publishes a READY store at `path` and closes it.
pub(super) fn closed_store(path: &Path) -> TestResult {
    drop(publish(load(path)?)?);
    Ok(())
}

fn open_writer_with(
    path: &Path,
    activations: &NetworkUpgradeActivations,
) -> TestResult<Result<RocksDbCanonicalStore, CanonicalStoreError>> {
    let policy = CanonicalReorgPolicy::new(REORG_WINDOW)?;
    Ok(RocksDbCanonicalStore::open_ready_as_writer(
        path,
        activations,
        policy,
        RocksDbResourceBudget::for_local_tests(),
        &RocksDbCanonicalStore::writer_expectation(activations, RawBlobRetention::All, policy),
    ))
}

pub(super) fn open_writer(
    path: &Path,
) -> TestResult<Result<RocksDbCanonicalStore, CanonicalStoreError>> {
    open_writer_with(path, &activations()?)
}

pub(super) fn open_reader(
    path: &Path,
    secondary: &Path,
) -> TestResult<Result<RocksDbCanonicalSecondary, CanonicalStoreError>> {
    let requirements = CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All);
    Ok(RocksDbCanonicalSecondary::open_ready_with_expectation(
        path,
        secondary,
        &CanonicalStoreAdmissionExpectation::adopting_writer_schedule(
            NETWORK,
            StoredDataAdmission::Minimum(requirements),
            CanonicalReorgPolicy::new(REORG_WINDOW)?,
        ),
        RocksDbResourceBudget::for_local_tests().into(),
        canonical_column_family_descriptors,
    )
    .map(|(secondary, _)| secondary))
}

pub(super) fn disposition<T>(outcome: Result<T, CanonicalStoreError>) -> TestResult<Disposition> {
    match outcome {
        Err(CanonicalStoreError::SchemaNotAdmitted { disposition, .. }) => Ok(*disposition),
        Err(other) => Err(format!("expected a schema disposition, got {other}").into()),
        Ok(_) => Err("expected a refusal".into()),
    }
}

fn assert_refused<T>(outcome: Result<T, CanonicalStoreError>, expected: &str) {
    let error = outcome.err();
    assert!(
        matches!(&error, Some(CanonicalStoreError::AdmissionRefused { reason, .. })
            if reason.contains(expected)),
        "{error:?}"
    );
}

const fn unrecognized() -> Disposition {
    Disposition::Refuse(RefusalReason::RebuildRequired {
        cause: RebuildCause::Unrecognized,
    })
}

/// Every file directly in a store directory with its bytes.
fn files(path: &Path) -> TestResult<BTreeMap<PathBuf, Vec<u8>>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(path)? {
        let path = entry?.path();
        if path.is_file() {
            files.insert(path.clone(), fs::read(path)?);
        }
    }
    Ok(files)
}

fn header_bytes(path: &Path) -> TestResult<Vec<u8>> {
    Ok(fs::read(path.join(STORE_HEADER_FILE_NAME))?)
}

#[test]
fn a_fresh_build_opens_for_both_roles_and_keeps_its_header() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let store = publish(load(&path)?)?;
    let admitted = store.admitted_schema;
    assert_eq!(admitted.store(), binary_header(NETWORK)?);
    drop(store);
    let recorded = header_bytes(&path)?;

    // A schedule revision writes `store_control`, never the header.
    let activations = activations()?;
    let mut entries = activations.activations().to_vec();
    entries.push(NetworkUpgradeActivation {
        branch_id: ConsensusBranchId::new(0x0fff_fff0),
        activation_height: BlockHeight::new(1_000_000),
        name: "FutureUpgrade".to_owned(),
    });
    let revised = NetworkUpgradeActivations::new(activations.network(), entries)?;
    let writer = open_writer_with(&path, &revised)??;
    assert_eq!(writer.admitted_schema, admitted);

    let mut reader = open_reader(&path, &temporary.path().join("secondary"))??;
    assert_eq!(reader.admitted_schema, admitted);
    reader.try_catch_up()?;
    assert_eq!(reader.event_fence(), writer.event_fence());
    assert_eq!(header_bytes(&path)?, recorded);
    Ok(())
}

/// A store without a header is refused by every open.
#[test]
fn a_store_without_a_header_file_is_refused_and_left_unchanged() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    closed_store(&path)?;
    fs::remove_file(path.join(STORE_HEADER_FILE_NAME))?;
    let before = files(&path)?;
    let policy = CanonicalReorgPolicy::new(REORG_WINDOW)?;
    let refusals = [
        disposition(open_writer(&path)?)?,
        disposition(open_reader(&path, &temporary.path().join("secondary"))?)?,
        disposition(RocksDbCanonicalStore::probe_ready_tip(
            &path,
            &activations()?,
            RawBlobRetention::All,
            policy,
            RocksDbResourceBudget::for_local_tests(),
            false,
        ))?,
        disposition(RocksDbCanonicalStore::cold_admit_recovery_checkpoint(
            &path,
            NETWORK,
            RawBlobRetention::All,
            policy,
        ))?,
        disposition(RocksDbCanonicalStore::read_ready_summary(&path))?,
    ];
    for refusal in refusals {
        assert_eq!(refusal, unrecognized());
    }
    assert_eq!(files(&path)?, before);
    Ok(())
}

#[test]
fn opening_an_empty_location_creates_nothing() -> TestResult {
    let temporary = TempDir::new()?;
    let empty = temporary.path().join("empty");
    fs::create_dir(&empty)?;
    let secondary = temporary.path().join("secondary");
    for path in [empty.clone(), temporary.path().join("missing/canonical")] {
        assert_eq!(RocksDbCanonicalStore::read_ready_summary(&path)?, None);
        assert_eq!(
            disposition(open_writer(&path)?)?,
            Disposition::Perform(SchemaWork::Initialize(binary_header(NETWORK)?))
        );
        let waiting = open_reader(&path, &secondary)?;
        assert!(
            waiting
                .as_ref()
                .err()
                .is_some_and(CanonicalStoreError::awaits_schema_admission)
        );
    }
    assert!(files(&empty)?.is_empty());
    assert!(!temporary.path().join("missing").exists());
    assert!(!secondary.exists());
    Ok(())
}

/// The directories below hold a header and no database, so a decision that
/// needed the database would fail differently.
#[test]
fn the_header_file_alone_decides_before_the_database_opens() -> TestResult {
    let temporary = TempDir::new()?;
    let secondary = temporary.path().join("secondary");
    let store = |name: &str, recorded, journal| -> TestResult<PathBuf> {
        let path = temporary.path().join(name);
        fs::create_dir(&path)?;
        replace(&path, recorded, Rebuild::Finished, journal)?;
        Ok(path)
    };

    let unfinished = store("unfinished", binary_header(NETWORK)?, Some(journal()?))?;
    assert_eq!(
        disposition(open_writer(&unfinished)?)?,
        Disposition::Refuse(RefusalReason::MigrationInProgress {
            cause: JournalConflict::UnknownStep,
            journal: Some(journal()?),
        })
    );
    assert_eq!(
        disposition(open_reader(&unfinished, &secondary)?)?,
        Disposition::Wait(ReasonCode::MigrationInProgress)
    );

    let next = binary_schema() + 1;
    let newer = store("newer", header(NETWORK, next, next)?, None)?;
    let foreign = store("foreign", binary_header(Network::ZcashMainnet)?, None)?;
    let damaged = store("damaged", binary_header(NETWORK)?, None)?;
    fs::write(damaged.join(STORE_HEADER_FILE_NAME), b"not a header")?;
    for path in [newer, foreign, damaged] {
        for outcome in [
            disposition(open_writer(&path)?)?,
            disposition(open_reader(&path, &secondary)?)?,
        ] {
            assert!(matches!(outcome, Disposition::Refuse(_)), "{outcome:?}");
        }
    }
    Ok(())
}

#[test]
fn a_newer_header_that_admits_this_binary_is_kept() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    closed_store(&path)?;
    let current = binary_schema();
    let newer = header(NETWORK, current + 1, current)?;
    replace(&path, newer, Rebuild::Finished, None)?;
    let recorded = header_bytes(&path)?;
    let writer = open_writer(&path)??;
    let admitted = writer.admitted_schema;
    assert_eq!(admitted.store(), newer);
    let reader = open_reader(&path, &temporary.path().join("secondary"))??;
    assert_eq!(reader.admitted_schema, admitted);
    assert_eq!(header_bytes(&path)?, recorded);
    Ok(())
}

#[test]
fn a_change_between_the_preflight_and_the_open_is_refused() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    closed_store(&path)?;
    let secondary = temporary.path().join("secondary");
    let recorded = binary_header(NETWORK)?;
    let unfinished = journal()?;
    let begin_step = move |path: &Path| {
        let replaced = replace(path, recorded, Rebuild::Finished, Some(unfinished));
        assert!(replaced.is_ok(), "{replaced:?}");
    };

    after_preflight::set(begin_step);
    assert!(matches!(
        disposition(open_writer(&path)?)?,
        Disposition::Refuse(RefusalReason::MigrationInProgress { .. })
    ));
    replace(&path, recorded, Rebuild::Finished, None)?;
    after_preflight::set(begin_step);
    assert_eq!(
        disposition(open_reader(&path, &secondary)?)?,
        Disposition::Wait(ReasonCode::MigrationInProgress)
    );

    // Another header refuses the open even when it admits this binary.
    let current = binary_schema();
    let newer = header(NETWORK, current + 1, current)?;
    let upgrade = move |path: &Path| {
        let replaced = replace(path, newer, Rebuild::Finished, None);
        assert!(replaced.is_ok(), "{replaced:?}");
    };
    replace(&path, recorded, Rebuild::Finished, None)?;
    after_preflight::set(upgrade);
    assert_refused(open_writer(&path)?, "store header changed");
    replace(&path, recorded, Rebuild::Finished, None)?;
    after_preflight::set(upgrade);
    assert_refused(open_reader(&path, &secondary)?, "store header changed");
    Ok(())
}

#[test]
fn a_serving_reader_reads_the_header_again_at_every_catch_up() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let writer = publish(load(&path)?)?;
    let mut reader = open_reader(&path, &temporary.path().join("secondary"))??;
    let fence = reader.event_fence();
    let admitted = reader.admitted_schema;
    let recorded = binary_header(NETWORK)?;

    // The reader waits while a step is unfinished, then continues.
    replace(&path, recorded, Rebuild::Finished, Some(journal()?))?;
    for _ in 0..2 {
        assert_eq!(
            disposition(reader.try_catch_up())?,
            Disposition::Wait(ReasonCode::MigrationInProgress)
        );
        assert_eq!(reader.event_fence(), fence);
    }
    replace(&path, recorded, Rebuild::Finished, None)?;
    reader.try_catch_up()?;
    reader.reopen_after_missing_live_tail(fence.visible_tip().height)?;
    assert_eq!(reader.admitted_schema, admitted);

    // Another header is another admission, so neither path adopts it.
    let current = binary_schema();
    replace(
        &path,
        header(NETWORK, current + 1, current)?,
        Rebuild::Finished,
        None,
    )?;
    assert_refused(reader.try_catch_up(), "store header changed");
    assert_refused(
        reader.reopen_after_missing_live_tail(fence.visible_tip().height),
        "store identity changed",
    );
    assert_eq!(reader.admitted_schema, admitted);
    assert_eq!(reader.event_fence(), fence);
    drop(writer);
    Ok(())
}

#[test]
fn a_fresh_build_initializes_only_a_path_that_does_not_exist() -> TestResult {
    let temporary = TempDir::new()?;
    let refusal = |path: &Path| -> TestResult<CanonicalStoreError> {
        let before = files(path)?;
        let error = load(path).err().ok_or("the build must be refused")?;
        assert_eq!(files(path)?, before);
        Ok(*error.downcast::<CanonicalStoreError>()?)
    };

    let existing = temporary.path().join("existing");
    closed_store(&existing)?;
    let empty = temporary.path().join("empty");
    fs::create_dir(&empty)?;
    for path in [existing, empty] {
        let error = refusal(&path)?;
        assert!(
            matches!(error, CanonicalStoreError::PathNotFresh { .. }),
            "{error}"
        );
    }

    let stray = temporary.path().join("stray");
    fs::create_dir(&stray)?;
    fs::write(stray.join("notes.txt"), b"not a store")?;
    assert!(matches!(
        disposition::<()>(Err(refusal(&stray)?))?,
        Disposition::Refuse(RefusalReason::RebuildRequired { .. })
    ));
    Ok(())
}

#[test]
fn publication_refuses_a_header_that_changed_during_the_build() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let builder = load(&path)?;
    let current = binary_schema();
    replace(
        &path,
        header(NETWORK, current + 1, current)?,
        Rebuild::Finished,
        None,
    )?;
    let error = publish(builder).err().ok_or("publication must refuse")?;
    assert_refused::<()>(
        Err(*error.downcast::<CanonicalStoreError>()?),
        "store header changed",
    );
    Ok(())
}

#[test]
fn an_owner_checkpoint_carries_the_header() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let mut store = publish(load(&path)?)?;
    let target = temporary.path().join("checkpoint");
    let admission = store.create_owner_checkpoint_physical(&target)?;
    assert_eq!(header_bytes(&target)?, header_bytes(&path)?);
    RocksDbCanonicalStore::cold_admit_owner_checkpoint(
        &target,
        &admission,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(
        open_writer(&target)??.admitted_schema,
        store.admitted_schema
    );

    // A copy that stopped before its header is never opened.
    fs::remove_file(target.join(STORE_HEADER_FILE_NAME))?;
    assert_eq!(disposition(open_writer(&target)?)?, unrecognized());
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_build_is_never_served_before_publication_across_process_abort() -> TestResult {
    for crash_point in [
        "canonical.builder.after_header",
        "canonical.publication.after_flush",
        "canonical.publication.after_builder_drop",
        "canonical.publication.after_construction_manifest",
        "canonical.publication.before_atomic_write",
        "canonical.publication.after_atomic_write",
    ] {
        let temporary = TempDir::new()?;
        let path = temporary.path().join("canonical");
        zinder_testkit::process_crash::run_crash_child(CRASH_CHILD, &path, crash_point)?;
        let recorded = header_bytes(&path)?;
        let writer = open_writer(&path)?;
        let reader = open_reader(&path, &temporary.path().join("secondary"))?;
        if crash_point == "canonical.publication.after_atomic_write" {
            writer?;
            reader?;
        } else {
            for error in [writer.err(), reader.err()] {
                let error = error.ok_or(crash_point)?;
                // The header admits the store, so the database checks refuse it.
                assert!(
                    !matches!(error, CanonicalStoreError::SchemaNotAdmitted { .. }),
                    "{crash_point}: {error}"
                );
            }
        }
        assert_eq!(header_bytes(&path)?, recorded, "{crash_point}");
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn build_crash_child_process() -> TestResult {
    let Some(child) = zinder_testkit::process_crash::crash_child() else {
        return Ok(());
    };
    drop(publish(load(child.store_path())?)?);
    Err("the crash point did not abort".into())
}
