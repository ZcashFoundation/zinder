//! Schema probe behavior on real ephemeral `RocksDB` stores, on Unix targets.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::SystemTime,
};

use rust_rocksdb::{DB, Options};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use zinder_core::Network;

use super::schema_probe::read_current;
use super::{
    CANONICAL_STORE_IDENTITY, CanonicalSchemaInventory, CanonicalStoreError, RocksDbCanonicalStore,
    is_transient_rocksdb_status,
    light_client_proof_tests::published_proof_store,
    rocksdb::STORE_CONTROL_KEY,
    schema_probe::{
        MIGRATION_JOURNAL_KEY, ManifestIdentity, STORE_HEADER_KEY, classify_header, decode_journal,
        encode_journal, observe_rocksdb_store,
    },
    stored_set::CANONICAL_DATA_COLUMN_FAMILIES,
};
use crate::kv::column_family_listings;
use crate::rocksdb_schema_probe::{DerivedStoreReadiness, STORE_READINESS_KEY};
use crate::schema_admission::{
    Actor, AdmissionContext, AdmissionDecision, AdmissionRole, AdmittedSchema, Disposition,
    HeaderDefect, JournalConflict, JournalState, MigrationJournal, MigrationStep, ReasonCode,
    RebuildCause, RebuildState, RefusalReason, STORE_HEADER_MAGIC, SchemaSupport, SchemaVersion,
    SchemaWork, StepProgress, StoreContents, StoreEngine, StoreHeader, StoreIdentity,
    StoreObservation,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const NETWORK: Network = Network::ZcashRegtest;
const STEP_CHECKSUM: [u8; 32] = [7; 32];

fn schema(number: u16) -> TestResult<SchemaVersion> {
    SchemaVersion::new(number).ok_or_else(|| "schema zero".into())
}

fn header(identity: StoreIdentity, network: Network, s: u16, f: u16) -> TestResult<StoreHeader> {
    StoreHeader::new(identity, network, schema(s)?, schema(f)?)
        .ok_or_else(|| "floor above schema".into())
}

fn canonical_header(s: u16, f: u16) -> TestResult<Vec<u8>> {
    Ok(header(StoreIdentity::Canonical, NETWORK, s, f)?.encode())
}

fn journal(from: u16, to: u16, floor: u16) -> TestResult<MigrationJournal> {
    MigrationJournal::new(schema(from)?, schema(to)?, schema(floor)?, STEP_CHECKSUM)
        .ok_or_else(|| "invalid journal".into())
}

/// Opens a primary writer at `path` with `families` and writes `records`
/// into the default family, leaving them only in the write-ahead log.
fn seed_unflushed(path: &Path, families: &[&str], records: &[(&[u8], Vec<u8>)]) -> TestResult<DB> {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let db = DB::open_cf(&options, path, families)?;
    for (key, record) in records {
        db.put(key, record)?;
    }
    Ok(db)
}

/// Like [`seed_unflushed`], then flushes the default family and keeps the
/// writer open.
fn seed(path: &Path, families: &[&str], records: &[(&[u8], Vec<u8>)]) -> TestResult<DB> {
    let db = seed_unflushed(path, families, records)?;
    db.flush()?;
    Ok(db)
}

/// A 0.x control record prefix: the identity and a little-endian schema.
fn zero_x_control(schema: u16) -> Vec<u8> {
    let mut control = CANONICAL_STORE_IDENTITY.as_bytes().to_vec();
    control.extend_from_slice(&schema.to_le_bytes());
    control.extend_from_slice(&[0; 16]);
    control
}

fn baseline_decision(observation: &StoreObservation) -> AdmissionDecision {
    baseline_context().assess(*observation).decision().clone()
}

fn rebuild_required(cause: RebuildCause) -> AdmissionDecision {
    AdmissionDecision::Refused(RefusalReason::RebuildRequired { cause })
}

/// Requires that observing `path` fails with a `RocksDB` error, leaves the
/// files unchanged, and returns the error.
fn observe_failure(path: &Path) -> TestResult<CanonicalStoreError> {
    let before = snapshot(path)?;
    let outcome = RocksDbCanonicalStore::observe_schema(path);
    assert_eq!(
        snapshot(path)?,
        before,
        "the failed probe changed the store"
    );
    match outcome {
        Err(error @ CanonicalStoreError::RocksDbOperation { .. }) => Ok(error),
        other => Err(format!("expected a RocksDB error, found {other:?}").into()),
    }
}

/// Requires that observing `path` fails before the open with a path error of
/// `kind` naming a path that ends in `failed`, leaves the files unchanged, and
/// returns the error.
fn observe_path_failure(
    path: &Path,
    kind: std::io::ErrorKind,
    failed: &str,
) -> TestResult<CanonicalStoreError> {
    let before = snapshot(path)?;
    let outcome = RocksDbCanonicalStore::observe_schema(path);
    assert_eq!(
        snapshot(path)?,
        before,
        "the failed probe changed the store"
    );
    match outcome {
        Err(error @ CanonicalStoreError::PathUnavailable { .. }) => {
            assert!(
                matches!(&error, CanonicalStoreError::PathUnavailable { path, source }
                    if path.ends_with(failed) && source.kind() == kind),
                "expected {kind:?} on {failed}, found {error:?}"
            );
            Ok(error)
        }
        other => Err(format!("expected a path error, found {other:?}").into()),
    }
}

/// Seeds a closed canonical store at `path` whose header is flushed.
fn seeded_store(path: &Path) -> TestResult<PathBuf> {
    seed_closed(
        path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    Ok(path.to_path_buf())
}

/// The manifest the store's `CURRENT` names.
fn current_manifest(path: &Path) -> TestResult<PathBuf> {
    Ok(path.join(std::fs::read_to_string(path.join("CURRENT"))?.trim_end()))
}

fn baseline_header_observation() -> TestResult<StoreObservation> {
    Ok(StoreObservation::new(StoreContents::Header(header(
        StoreIdentity::Canonical,
        NETWORK,
        1,
        1,
    )?)))
}

fn seed_closed(path: &Path, families: &[&str], records: &[(&[u8], Vec<u8>)]) -> TestResult {
    drop(seed(path, families, records)?);
    Ok(())
}

/// A file's length, content digest, and mtime.
type FileState = (u64, [u8; 32], SystemTime);

/// Every file under `path` with its state. A symbolic link is recorded by
/// its target and a special file by its type, so neither is read.
fn snapshot(path: &Path) -> TestResult<BTreeMap<PathBuf, FileState>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![path.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory)? {
            let entry = entry?;
            // `DirEntry::metadata` does not follow a symbolic link.
            let metadata = entry.metadata()?;
            if metadata.is_dir() {
                pending.push(entry.path());
                continue;
            }
            let digest: [u8; 32] = if metadata.is_symlink() {
                Sha256::digest(
                    std::fs::read_link(entry.path())?
                        .as_os_str()
                        .as_encoded_bytes(),
                )
                .into()
            } else if metadata.is_file() {
                Sha256::digest(std::fs::read(entry.path())?).into()
            } else {
                [0; 32]
            };
            files.insert(
                entry.path().strip_prefix(path)?.to_path_buf(),
                (metadata.len(), digest, metadata.modified()?),
            );
        }
    }
    Ok(files)
}

/// Observes `path` and requires that nothing under it changed.
fn observe_unchanged(path: &Path) -> TestResult<StoreObservation> {
    let before = snapshot(path)?;
    let observation = RocksDbCanonicalStore::observe_schema(path)?;
    assert_eq!(snapshot(path)?, before, "the probe changed the store");
    Ok(observation)
}

fn baseline_context() -> AdmissionContext {
    AdmissionContext::new(RocksDbCanonicalStore::schema_support(), NETWORK)
}

/// A test-only binary at schema 2 with one step from the baseline. No
/// production binary declares this step.
fn upgrading_context() -> TestResult<AdmissionContext> {
    let step = MigrationStep::new(schema(1)?, schema(2)?, schema(1)?, STEP_CHECKSUM)
        .ok_or("invalid step")?;
    let support = SchemaSupport::new(
        StoreEngine::RocksDb,
        StoreIdentity::Canonical,
        schema(2)?,
        schema(1)?,
        vec![step],
    )
    .ok_or("invalid support")?;
    Ok(AdmissionContext::new(support, NETWORK))
}

#[test]
fn missing_path_and_empty_directory_are_fresh_without_being_created() -> TestResult {
    let temporary = TempDir::new()?;
    let missing = temporary.path().join("canonical");
    assert_eq!(
        RocksDbCanonicalStore::observe_schema(&missing)?,
        StoreObservation::new(StoreContents::Empty)
    );
    assert!(!missing.exists(), "the probe created the store path");

    std::fs::create_dir(&missing)?;
    assert_eq!(
        observe_unchanged(&missing)?,
        StoreObservation::new(StoreContents::Empty)
    );
    assert_eq!(std::fs::read_dir(&missing)?.count(), 0);

    let assessment = baseline_context().assess(RocksDbCanonicalStore::observe_schema(&missing)?);
    assert_eq!(assessment.code(), Some(ReasonCode::StoreUninitialized));
    assert!(matches!(
        assessment.disposition(AdmissionRole::Writer),
        Disposition::Perform(SchemaWork::Initialize(_))
    ));
    assert_eq!(
        assessment.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::StoreUninitialized)
    );
    Ok(())
}

#[test]
fn an_initialized_rocksdb_store_is_never_fresh() -> TestResult {
    let temporary = TempDir::new()?;
    // A store that holds only an empty `default` family was initialized by
    // something; only a missing path or an empty directory is fresh.
    let initialized = temporary.path().join("initialized");
    seed_closed(&initialized, &[], &[])?;
    assert_eq!(
        observe_unchanged(&initialized)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );

    let foreign_key = temporary.path().join("foreign-key");
    seed_closed(&foreign_key, &[], &[(b"something", vec![1])])?;
    assert_eq!(
        observe_unchanged(&foreign_key)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );

    // An interrupted 0.x build that created its families but no control
    // record is not a fresh destination.
    let incomplete = temporary.path().join("incomplete");
    seed_closed(&incomplete, &CANONICAL_DATA_COLUMN_FAMILIES, &[])?;
    let observation = observe_unchanged(&incomplete)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    assert_eq!(
        baseline_decision(&observation),
        rebuild_required(RebuildCause::Unrecognized)
    );

    Ok(())
}

#[test]
fn a_rocksdb_directory_without_current_is_a_read_error_never_unrecognized() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    seed_closed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    std::fs::remove_file(path.join("CURRENT"))?;
    assert!(
        snapshot(&path)?
            .keys()
            .any(|file| file.to_string_lossy().starts_with("MANIFEST-")),
        "the numbered manifest must survive"
    );
    // The open reads `CURRENT` first, so the error names it and no retry can
    // bring it back.
    let error = observe_failure(&path)?;
    assert!(!error.is_transient_read_failure(), "{error:?}");
    assert!(format!("{error:?}").contains("CURRENT"), "{error:?}");
    assert!(
        !path.join("CURRENT").exists(),
        "the probe recreated CURRENT"
    );

    // Any one numbered file is enough evidence.
    for evidence in [
        "MANIFEST-000007",
        "OPTIONS-000009",
        "000012.sst",
        "000005.ldb",
        "000004.log",
        "000003.blob",
        // A number past u64 still marks a RocksDB directory.
        "123456789012345678901234567890.ldb",
    ] {
        let directory = temporary.path().join(format!("only-{evidence}"));
        std::fs::create_dir(&directory)?;
        std::fs::write(directory.join(evidence), b"")?;
        observe_failure(&directory)?;
    }
    Ok(())
}

#[test]
fn directories_without_numbered_rocksdb_files_stay_unrecognized() -> TestResult {
    let temporary = TempDir::new()?;
    for (name, entry) in [
        ("words", "MANIFEST-current"),
        ("bare-prefix", "MANIFEST-"),
        ("bare-suffix", ".sst"),
        ("named-log", "server.log"),
        ("named-table", "server.ldb"),
        ("bare-table-suffix", ".ldb"),
        ("hex-table", "0x10.ldb"),
        ("mixed-table", "12a.ldb"),
        ("lock-only", "LOCK"),
        ("info-log", "LOG"),
    ] {
        let directory = temporary.path().join(name);
        std::fs::create_dir(&directory)?;
        std::fs::write(directory.join(entry), b"")?;
        assert_eq!(
            observe_unchanged(&directory)?,
            StoreObservation::new(StoreContents::Unrecognized),
            "{name}"
        );
    }
    // A numbered name that is not a regular file is not evidence.
    let directory = temporary.path().join("manifest-directory");
    std::fs::create_dir_all(directory.join("MANIFEST-000001"))?;
    std::fs::create_dir_all(directory.join("000001.ldb"))?;
    assert_eq!(
        observe_unchanged(&directory)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    Ok(())
}

#[test]
fn a_special_current_beside_rocksdb_files_stops_before_the_open() -> TestResult {
    let temporary = TempDir::new()?;
    let directory = temporary.path().join("current-directory");
    std::fs::create_dir_all(directory.join("CURRENT"))?;
    std::fs::write(directory.join("MANIFEST-000001"), b"")?;
    let invalid = |path: &Path| -> TestResult {
        let error = RocksDbCanonicalStore::observe_schema(path)
            .err()
            .ok_or("a special CURRENT must not be observed")?;
        assert!(
            matches!(&error, CanonicalStoreError::PathUnavailable { path: failed, source }
                if failed.ends_with("CURRENT")
                    && source.kind() == std::io::ErrorKind::InvalidData),
            "{error:?}"
        );
        assert!(!error.is_transient_read_failure());
        Ok(())
    };
    invalid(&directory)?;

    // A FIFO would block an open; the probe never opens it.
    let fifo = temporary.path().join("current-fifo");
    std::fs::create_dir(&fifo)?;
    std::fs::write(fifo.join("MANIFEST-000001"), b"")?;
    make_fifo(&fifo.join("CURRENT"))?;
    invalid(&fifo)
}

#[test]
fn non_rocksdb_locations_are_unrecognized() -> TestResult {
    let temporary = TempDir::new()?;
    let file = temporary.path().join("file");
    std::fs::write(&file, b"not a store")?;
    assert_eq!(
        RocksDbCanonicalStore::observe_schema(&file)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );

    let directory = temporary.path().join("directory");
    std::fs::create_dir(&directory)?;
    std::fs::write(directory.join("notes.txt"), b"hello")?;
    assert_eq!(
        observe_unchanged(&directory)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );

    // Only an empty subdirectory, or a `CURRENT` that is not a file, is
    // still a non-empty location.
    let nested = temporary.path().join("nested");
    std::fs::create_dir_all(nested.join("CURRENT"))?;
    assert_eq!(
        observe_unchanged(&nested)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    Ok(())
}

#[test]
fn symbolic_links_are_followed_and_a_dangling_link_is_not_a_missing_path() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let dangling = temporary.path().join("dangling");
    symlink(temporary.path().join("unmounted"), &dangling)?;
    let error = RocksDbCanonicalStore::observe_schema(&dangling)
        .err()
        .ok_or("a dangling link must not be observed")?;
    assert!(matches!(error, CanonicalStoreError::PathUnavailable { .. }));
    assert!(error.is_transient_read_failure());
    assert!(!temporary.path().join("unmounted").exists());

    let empty_target = temporary.path().join("empty-target");
    std::fs::create_dir(&empty_target)?;
    let empty_link = temporary.path().join("empty-link");
    symlink(&empty_target, &empty_link)?;
    assert_eq!(
        observe_unchanged(&empty_link)?,
        StoreObservation::new(StoreContents::Empty)
    );

    let store = temporary.path().join("store");
    seed_closed(
        &store,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    let store_link = temporary.path().join("store-link");
    symlink(&store, &store_link)?;
    assert_eq!(
        observe_unchanged(&store_link)?,
        StoreObservation::new(StoreContents::Header(header(
            StoreIdentity::Canonical,
            NETWORK,
            1,
            1
        )?))
    );
    Ok(())
}

#[test]
fn a_missing_path_is_empty_only_when_no_link_in_it_dangles() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let root = temporary.path();
    let unmounted = root.join("unmounted");
    let dangling = root.join("volume");
    symlink(&unmounted, &dangling)?;
    let mut with_trailing_separator = dangling.clone().into_os_string();
    with_trailing_separator.push("/");
    for path in [
        dangling.join("canonical"),
        dangling.join("nested").join("canonical"),
        PathBuf::from(with_trailing_separator),
        dangling.join("."),
    ] {
        let error = RocksDbCanonicalStore::observe_schema(&path)
            .err()
            .ok_or_else(|| format!("{} must not be a missing path", path.display()))?;
        assert!(
            matches!(&error, CanonicalStoreError::PathUnavailable { source, .. }
                if source.kind() == std::io::ErrorKind::NotFound),
            "{error:?}"
        );
        // The volume may still be mounted, so a bounded retry can help.
        assert!(error.is_transient_read_failure(), "{error:?}");
    }
    assert!(!unmounted.exists(), "the probe created the link target");

    // Genuinely absent paths, however deep, through a real directory or a
    // link to one, are fresh and stay uncreated.
    let target = root.join("target");
    std::fs::create_dir(&target)?;
    let mounted = root.join("mounted");
    symlink(&target, &mounted)?;
    let mut missing_with_separator = root.join("absent").into_os_string();
    missing_with_separator.push("/");
    for path in [
        root.join("missing").join("nested").join("canonical"),
        mounted.join("canonical"),
        mounted.join("nested").join("canonical"),
        PathBuf::from(missing_with_separator),
    ] {
        assert_eq!(
            RocksDbCanonicalStore::observe_schema(&path)?,
            StoreObservation::new(StoreContents::Empty),
            "{}",
            path.display()
        );
    }
    assert!(!root.join("missing").exists());
    assert!(!root.join("absent").exists());
    assert_eq!(std::fs::read_dir(&target)?.count(), 0);

    // A path ending in `..` names no entry, so its absence is an error.
    let error = RocksDbCanonicalStore::observe_schema(dangling.join(".."))
        .err()
        .ok_or("a path through a dangling link must not be missing")?;
    assert!(matches!(error, CanonicalStoreError::PathUnavailable { .. }));

    // A link loop in a parent stops the probe for good.
    let first = root.join("first");
    let second = root.join("second");
    symlink(&second, &first)?;
    symlink(&first, &second)?;
    let error = RocksDbCanonicalStore::observe_schema(first.join("canonical"))
        .err()
        .ok_or("a path through a link loop must not be observed")?;
    assert!(
        matches!(&error, CanonicalStoreError::PathUnavailable { source, .. }
            if source.kind() != std::io::ErrorKind::NotFound),
        "{error:?}"
    );
    assert!(!error.is_transient_read_failure(), "{error:?}");
    Ok(())
}

#[test]
fn unreadable_rocksdb_stores_are_errors_never_observations() -> TestResult {
    let temporary = TempDir::new()?;
    let store = |name: &str| -> TestResult<PathBuf> {
        let path = temporary.path().join(name);
        seed_closed(
            &path,
            &CANONICAL_DATA_COLUMN_FAMILIES,
            &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
        )?;
        Ok(path)
    };

    let torn_current = store("torn-current")?;
    std::fs::write(torn_current.join("CURRENT"), b"MANIFEST-000001")?;
    let error = observe_path_failure(&torn_current, std::io::ErrorKind::InvalidData, "CURRENT")?;
    assert!(!error.is_transient_read_failure(), "{error:?}");

    // A manifest `CURRENT` names but the disk lacks is what a probe sees when
    // a live writer rolls its manifest mid-open, so it is transient. Lost for
    // good, it fails the same way on every attempt, and the caller's bounded
    // retry ends in a permanent failure.
    let lost_manifest = store("lost-manifest")?;
    std::fs::write(lost_manifest.join("CURRENT"), b"MANIFEST-999999\n")?;
    let error = observe_path_failure(
        &lost_manifest,
        std::io::ErrorKind::NotFound,
        "MANIFEST-999999",
    )?;
    assert!(error.is_transient_read_failure(), "{error:?}");

    let corrupt_manifest = store("corrupt-manifest")?;
    let manifest = std::fs::read_to_string(corrupt_manifest.join("CURRENT"))?;
    std::fs::write(corrupt_manifest.join(manifest.trim_end()), [0xA5_u8; 64])?;
    let error = observe_failure(&corrupt_manifest)?;
    assert!(!error.is_transient_read_failure(), "{error:?}");
    Ok(())
}

#[test]
fn only_known_transient_path_failures_are_retried() {
    let failure = |kind| CanonicalStoreError::PathUnavailable {
        path: PathBuf::from("store"),
        source: std::io::Error::from(kind),
    };
    for kind in [
        std::io::ErrorKind::NotFound,
        std::io::ErrorKind::Interrupted,
        std::io::ErrorKind::TimedOut,
        std::io::ErrorKind::WouldBlock,
        std::io::ErrorKind::ResourceBusy,
    ] {
        assert!(failure(kind).is_transient_read_failure(), "{kind:?}");
    }
    for kind in [
        std::io::ErrorKind::Other,
        std::io::ErrorKind::PermissionDenied,
        std::io::ErrorKind::NotADirectory,
        std::io::ErrorKind::IsADirectory,
        std::io::ErrorKind::InvalidInput,
        std::io::ErrorKind::InvalidData,
        std::io::ErrorKind::InvalidFilename,
        std::io::ErrorKind::Unsupported,
        std::io::ErrorKind::UnexpectedEof,
        std::io::ErrorKind::StaleNetworkFileHandle,
    ] {
        assert!(!failure(kind).is_transient_read_failure(), "{kind:?}");
    }
    // EPERM on a store file and ELOOP from a link cycle stay permanent
    // whatever category the platform maps them to.
    #[cfg(target_os = "linux")]
    for errno in [1, 40] {
        let failure = CanonicalStoreError::PathUnavailable {
            path: PathBuf::from("store/CURRENT"),
            source: std::io::Error::from_raw_os_error(errno),
        };
        assert!(!failure.is_transient_read_failure(), "{failure:?}");
    }
    assert!(
        !CanonicalStoreError::StoreNotReady {
            path: PathBuf::from("store")
        }
        .is_transient_read_failure()
    );
    assert!(
        CanonicalStoreError::ChangedDuringOpen {
            path: PathBuf::from("store")
        }
        .is_transient_read_failure()
    );
}

#[test]
fn only_known_transient_rocksdb_statuses_are_retried() {
    use rust_rocksdb::ErrorKind;

    for (kind, message) in [
        (ErrorKind::Busy, "Resource busy: "),
        (ErrorKind::TimedOut, "Operation timed out: "),
        (ErrorKind::TryAgain, "Operation failed. Try again.: "),
        (
            ErrorKind::IOError,
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /canonical/MANIFEST-000123: No such file or directory",
        ),
        (
            ErrorKind::IOError,
            "IO error: No such file or directory: While open a file for random read: \
             /canonical/000199.sst: No such file or directory",
        ),
        (
            ErrorKind::IOError,
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /canonical/000124.log: No such file or directory",
        ),
    ] {
        assert!(is_transient_rocksdb_status(&kind, message), "{message}");
    }
    for (kind, message) in [
        (ErrorKind::Unknown, "unrecognized status"),
        (
            ErrorKind::Corruption,
            "Corruption: CURRENT file does not end with newline",
        ),
        (ErrorKind::NotSupported, "Not implemented: "),
        (ErrorKind::InvalidArgument, "Invalid argument: "),
        (ErrorKind::Incomplete, "Result incomplete: "),
        (ErrorKind::Aborted, "Operation aborted: "),
        (ErrorKind::ShutdownInProgress, "Shutdown in progress: "),
        (ErrorKind::Expired, "Operation expired: "),
        (
            ErrorKind::IOError,
            "IO error: While opening a file for sequentially reading: \
             /canonical/CURRENT: Permission denied",
        ),
        (
            ErrorKind::IOError,
            "IO error: While opening a file for sequentially reading: \
             /canonical/MANIFEST-000123: Operation not permitted",
        ),
        (
            ErrorKind::IOError,
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /canonical/CURRENT: No such file or directory",
        ),
        (
            ErrorKind::IOError,
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /canonical/LOG: No such file or directory",
        ),
        (
            ErrorKind::Corruption,
            "Corruption: checksum mismatch: /canonical/000124.log",
        ),
        (
            ErrorKind::IOError,
            "IO error: Input/output error: While pread offset 0 len 64: /canonical/000199.sst",
        ),
        (
            ErrorKind::IOError,
            "IO error: Too many levels of symbolic links: /canonical/MANIFEST-000123",
        ),
    ] {
        assert!(!is_transient_rocksdb_status(&kind, message), "{message}");
    }
}

#[test]
fn a_missing_leveldb_table_name_is_retried_like_its_sst() {
    use rust_rocksdb::ErrorKind;

    // The engine tries `<n>.ldb` when a table's `<n>.sst` is missing.
    assert!(is_transient_rocksdb_status(
        &ErrorKind::IOError,
        "IO error: No such file or directory: While open a file for random read: \
         /canonical/000199.ldb: No such file or directory"
    ));
    for (kind, message) in [
        (
            ErrorKind::IOError,
            "IO error: Input/output error: While pread offset 0 len 64: /canonical/000199.ldb",
        ),
        (
            ErrorKind::Corruption,
            "Corruption: No such file or directory: /canonical/000199.ldb",
        ),
        (
            ErrorKind::IOError,
            "IO error: No such file or directory: While open a file for random read: \
             /canonical/server.ldb: No such file or directory",
        ),
    ] {
        assert!(!is_transient_rocksdb_status(&kind, message), "{message}");
    }
}

#[test]
fn path_loops_and_wrong_path_types_stop_the_probe() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let first = temporary.path().join("first");
    let second = temporary.path().join("second");
    symlink(&second, &first)?;
    symlink(&first, &second)?;
    let error = RocksDbCanonicalStore::observe_schema(&first)
        .err()
        .ok_or("a link loop must not be observed")?;
    // `ErrorKind::FilesystemLoop` is not stable, so check the platform error.
    assert!(
        matches!(&error, CanonicalStoreError::PathUnavailable { source, .. }
            if source.raw_os_error().is_some()
                && source.kind() != std::io::ErrorKind::NotFound),
        "{error:?}"
    );
    assert!(!error.is_transient_read_failure());

    let file = temporary.path().join("file");
    std::fs::write(&file, b"not a directory")?;
    let error = RocksDbCanonicalStore::observe_schema(file.join("store"))
        .err()
        .ok_or("a path through a file must not be observed")?;
    assert!(
        matches!(&error, CanonicalStoreError::PathUnavailable { source, .. }
            if source.kind() == std::io::ErrorKind::NotADirectory),
        "{error:?}"
    );
    assert!(!error.is_transient_read_failure());
    Ok(())
}

/// Removes every permission from a file and restores its original mode when
/// dropped, so a failed assertion never leaves an undeletable temp store.
struct Unreadable {
    path: PathBuf,
    mode: std::fs::Permissions,
}

impl Unreadable {
    fn new(path: PathBuf) -> TestResult<Self> {
        use std::os::unix::fs::PermissionsExt;

        let mode = std::fs::metadata(&path)?.permissions();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000))?;
        Ok(Self { path, mode })
    }
}

impl Drop for Unreadable {
    fn drop(&mut self) {
        // Nothing reports a failure from `drop`; `TempDir` cleanup reports
        // a file it still cannot remove.
        let _restored = std::fs::set_permissions(&self.path, self.mode.clone());
    }
}

#[test]
fn unreadable_current_and_manifest_are_permanent() -> TestResult {
    let temporary = TempDir::new()?;
    for unreadable in ["CURRENT", "MANIFEST"] {
        let path = temporary.path().join(unreadable);
        seed_closed(
            &path,
            &CANONICAL_DATA_COLUMN_FAMILIES,
            &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
        )?;
        let file = if unreadable == "CURRENT" {
            path.join("CURRENT")
        } else {
            path.join(std::fs::read_to_string(path.join("CURRENT"))?.trim_end())
        };
        let before = snapshot(&path)?;
        let outcome = {
            let _guard = Unreadable::new(file.clone())?;
            if std::fs::File::open(&file).is_ok() {
                // A privileged user reads the file anyway, so this
                // environment cannot exercise the failure.
                continue;
            }
            RocksDbCanonicalStore::observe_schema(&path)
        };
        assert_eq!(
            snapshot(&path)?,
            before,
            "the failed probe changed the store"
        );
        let error = outcome
            .err()
            .ok_or_else(|| format!("an unreadable {unreadable} must not be observed"))?;
        // The probe reads `CURRENT` itself before the open, and only checks
        // the manifest's type, so `RocksDB` reports the unreadable manifest.
        if unreadable == "CURRENT" {
            assert!(
                matches!(&error, CanonicalStoreError::PathUnavailable { source, .. }
                    if source.kind() == std::io::ErrorKind::PermissionDenied),
                "{error:?}"
            );
        } else {
            assert!(
                matches!(error, CanonicalStoreError::RocksDbOperation { .. }),
                "{error:?}"
            );
        }
        assert!(
            !error.is_transient_read_failure(),
            "{unreadable}: {error:?}"
        );
    }
    Ok(())
}

#[test]
fn every_zero_x_control_including_schema_one_is_pre_baseline() -> TestResult {
    let temporary = TempDir::new()?;
    for version in [1_u16, 8, 9, u16::MAX] {
        let path = temporary.path().join(format!("v{version}"));
        seed_closed(
            &path,
            &CANONICAL_DATA_COLUMN_FAMILIES,
            &[(STORE_CONTROL_KEY, zero_x_control(version))],
        )?;
        let observation = observe_unchanged(&path)?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::PreBaseline)
        );
        let assessment = baseline_context().assess(observation);
        assert_eq!(assessment.code(), Some(ReasonCode::RebuildRequired));
        for role in [
            AdmissionRole::Writer,
            AdmissionRole::Reader,
            AdmissionRole::SchemaOwner,
        ] {
            assert_eq!(
                assessment.disposition(role),
                Disposition::Refuse(RefusalReason::RebuildRequired {
                    cause: RebuildCause::PreBaseline
                })
            );
        }
    }
    Ok(())
}

#[test]
fn only_a_canonical_control_with_a_nonzero_schema_is_pre_baseline() -> TestResult {
    let temporary = TempDir::new()?;
    let identity = CANONICAL_STORE_IDENTITY.as_bytes();
    let short = [identity, &[1]].concat();
    let wallet = [b"wallet".as_slice(), &[1, 0]].concat();
    for (name, control) in [
        ("schema-zero", zero_x_control(0)),
        ("short", short),
        ("identity-only", identity.to_vec()),
        ("wallet", wallet),
        ("empty", Vec::new()),
    ] {
        let path = temporary.path().join(name);
        seed_closed(
            &path,
            &CANONICAL_DATA_COLUMN_FAMILIES,
            &[(STORE_CONTROL_KEY, control)],
        )?;
        assert_eq!(
            observe_unchanged(&path)?,
            StoreObservation::new(StoreContents::Unrecognized),
            "{name}"
        );
    }
    Ok(())
}

#[test]
fn a_journal_without_a_header_is_a_missing_header_whatever_the_control() -> TestResult {
    let temporary = TempDir::new()?;
    let recorded = journal(1, 2, 1)?;
    let cases = [
        (encode_journal(recorded), JournalState::Recorded(recorded)),
        (b"ZNDRMJNL".to_vec(), JournalState::Unreadable),
    ];
    let mut case = 0_u8;
    for (record, journal_state) in cases {
        for control in [None, Some(zero_x_control(1)), Some(zero_x_control(0))] {
            case += 1;
            let path = temporary.path().join(format!("case-{case}"));
            let mut records: Vec<(&[u8], Vec<u8>)> = vec![(MIGRATION_JOURNAL_KEY, record.clone())];
            if let Some(control) = &control {
                records.push((STORE_CONTROL_KEY, control.clone()));
            }
            seed_closed(&path, &CANONICAL_DATA_COLUMN_FAMILIES, &records)?;
            let observation = observe_unchanged(&path)?;
            assert_eq!(
                observation,
                StoreObservation::new(StoreContents::InvalidHeader {
                    defect: HeaderDefect::MissingHeader,
                })
                .with_journal(journal_state)
            );
            for context in [baseline_context(), upgrading_context()?] {
                let assessment = context.assess(observation);
                assert_eq!(
                    assessment.decision(),
                    &rebuild_required(RebuildCause::InvalidHeader {
                        defect: HeaderDefect::MissingHeader,
                    })
                );
                for role in [
                    AdmissionRole::Writer,
                    AdmissionRole::Reader,
                    AdmissionRole::SchemaOwner,
                ] {
                    assert!(matches!(
                        assessment.disposition(role),
                        Disposition::Refuse(_)
                    ));
                }
                let status = serde_json::to_value(&assessment)?;
                assert_eq!(
                    status["store"],
                    serde_json::json!({"state": "invalid_header", "defect": {"kind": "missing_header"}})
                );
                assert_eq!(status["journal"], serde_json::to_value(journal_state)?);
                assert_eq!(status["outcome"], "refused");
                assert_eq!(
                    status["refusal"]["cause"],
                    serde_json::json!({"kind": "invalid_header", "defect": {"kind": "missing_header"}})
                );
            }
        }
    }
    Ok(())
}

/// A record beside the readiness key, if any, and what the store is without
/// readiness.
type Control = (Option<(&'static [u8], Vec<u8>)>, StoreContents);

/// Readiness records a canonical store never holds: both stable states, a
/// corrupt record, and an empty one.
fn stray_readiness_records() -> [Vec<u8>; 4] {
    [
        DerivedStoreReadiness::Building.encode().to_vec(),
        DerivedStoreReadiness::Ready.encode().to_vec(),
        b"corrupt".to_vec(),
        Vec::new(),
    ]
}

#[test]
fn readiness_without_a_header_is_a_missing_header_whatever_the_control() -> TestResult {
    let temporary = TempDir::new()?;
    let controls: [Control; 4] = [
        (None, StoreContents::Unrecognized),
        (
            Some((STORE_CONTROL_KEY, zero_x_control(1))),
            StoreContents::PreBaseline,
        ),
        (
            Some((STORE_CONTROL_KEY, zero_x_control(0))),
            StoreContents::Unrecognized,
        ),
        (
            Some((b"anything".as_slice(), b"else".to_vec())),
            StoreContents::Unrecognized,
        ),
    ];
    let mut case = 0_u8;
    for (control, without_readiness) in controls {
        let base = temporary.path().join(format!("base-{case}"));
        seed_closed(&base, &CANONICAL_DATA_COLUMN_FAMILIES, control.as_slice())?;
        assert_eq!(
            observe_unchanged(&base)?,
            StoreObservation::new(without_readiness)
        );
        for record in stray_readiness_records() {
            case += 1;
            let path = temporary.path().join(format!("case-{case}"));
            let mut records: Vec<(&[u8], Vec<u8>)> = vec![(STORE_READINESS_KEY, record.clone())];
            records.extend(control.clone());
            seed_closed(&path, &CANONICAL_DATA_COLUMN_FAMILIES, &records)?;
            let observation = observe_unchanged(&path)?;
            assert_eq!(
                observation,
                StoreObservation::new(StoreContents::InvalidHeader {
                    defect: HeaderDefect::MissingHeader,
                })
                .with_rebuild(RebuildState::Unreadable),
                "{record:?}"
            );
            for context in [baseline_context(), upgrading_context()?] {
                let assessment = context.assess(observation);
                assert_eq!(
                    assessment.decision(),
                    &rebuild_required(RebuildCause::InvalidHeader {
                        defect: HeaderDefect::MissingHeader,
                    })
                );
                let status = serde_json::to_value(&assessment)?;
                assert_eq!(
                    status["rebuild"],
                    serde_json::json!({"state": "unreadable"})
                );
                assert_eq!(status["outcome"], "refused");
            }
        }
    }
    Ok(())
}

#[test]
fn readiness_beside_a_canonical_header_is_unreadable_after_lineage_and_network() -> TestResult {
    let temporary = TempDir::new()?;
    let mut malformed = canonical_header(1, 1)?;
    malformed[0] ^= 0xff;
    for (record_index, record) in stray_readiness_records().into_iter().enumerate() {
        let mut cases: Vec<(Vec<u8>, StoreObservation, AdmissionDecision)> = vec![
            (
                canonical_header(1, 1)?,
                StoreObservation::new(StoreContents::Header(header(
                    StoreIdentity::Canonical,
                    NETWORK,
                    1,
                    1,
                )?))
                .with_rebuild(RebuildState::Unreadable),
                rebuild_required(RebuildCause::UnreadableReadiness),
            ),
            (
                header(StoreIdentity::Canonical, Network::ZcashTestnet, 1, 1)?.encode(),
                StoreObservation::new(StoreContents::Header(header(
                    StoreIdentity::Canonical,
                    Network::ZcashTestnet,
                    1,
                    1,
                )?))
                .with_rebuild(RebuildState::Unreadable),
                AdmissionDecision::Refused(RefusalReason::ChainEpochNetworkMismatch {
                    found: Network::ZcashTestnet,
                }),
            ),
            (
                malformed.clone(),
                StoreObservation::new(StoreContents::InvalidHeader {
                    defect: HeaderDefect::MissingMagic,
                }),
                rebuild_required(RebuildCause::InvalidHeader {
                    defect: HeaderDefect::MissingMagic,
                }),
            ),
        ];
        // Another lineage's readiness is not the canonical layout's to read.
        let wallet = header(StoreIdentity::Wallet, NETWORK, 1, 1)?;
        cases.push((
            wallet.encode(),
            StoreObservation::new(StoreContents::Header(wallet)),
            AdmissionDecision::Refused(RefusalReason::StoreIdentityMismatch {
                found: StoreIdentity::Wallet,
            }),
        ));
        for (index, (encoded, expected, decision)) in cases.into_iter().enumerate() {
            let path = temporary.path().join(format!("{record_index}-{index}"));
            seed_closed(
                &path,
                &CANONICAL_DATA_COLUMN_FAMILIES,
                &[
                    (STORE_HEADER_KEY, encoded),
                    (STORE_READINESS_KEY, record.clone()),
                    (STORE_CONTROL_KEY, zero_x_control(1)),
                ],
            )?;
            let observation = observe_unchanged(&path)?;
            assert_eq!(observation, expected, "{record:?} case {index}");
            for context in [baseline_context(), upgrading_context()?] {
                assert_eq!(
                    context.assess(observation).decision(),
                    &decision,
                    "{record:?} case {index}"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn published_zero_x_store_is_pre_baseline_beside_its_live_writer() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let writer = published_proof_store(&path, 4, 2)?;
    let names =
        |path: &Path| -> TestResult<Vec<PathBuf>> { Ok(snapshot(path)?.into_keys().collect()) };
    let before = names(&path)?;
    assert_eq!(
        RocksDbCanonicalStore::observe_schema(&path)?,
        StoreObservation::new(StoreContents::PreBaseline)
    );
    // The writer may touch its own files; the probe adds none.
    assert_eq!(names(&path)?, before);
    drop(writer);
    assert_eq!(
        observe_unchanged(&path)?,
        StoreObservation::new(StoreContents::PreBaseline)
    );
    Ok(())
}

#[test]
fn a_valid_header_opens_beside_a_live_writer_and_the_inventory_is_strict() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let writer = seed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    let observation = RocksDbCanonicalStore::observe_schema(&path)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(header(
            StoreIdentity::Canonical,
            NETWORK,
            1,
            1
        )?))
    );
    let assessment = baseline_context().assess(observation);
    let Disposition::Open(admitted) = assessment.disposition(AdmissionRole::Reader) else {
        return Err("a baseline store must open".into());
    };
    assert!(!admitted.has_newer_additions());
    let inventory = RocksDbCanonicalStore::admitted_inventory(&path, admitted)?;
    assert_eq!(inventory.preserved(), [] as [String; 0]);
    assert_eq!(
        inventory.column_families().len(),
        CANONICAL_DATA_COLUMN_FAMILIES.len() + 1
    );

    // An unknown family at the binary's own schema is refused.
    writer.create_cf("future_family", &Options::default())?;
    assert!(matches!(
        RocksDbCanonicalStore::admitted_inventory(&path, admitted),
        Err(CanonicalStoreError::AdmissionRefused { .. })
    ));
    // A missing required family is refused.
    writer.drop_cf("future_family")?;
    writer.drop_cf(CANONICAL_DATA_COLUMN_FAMILIES[0])?;
    assert!(matches!(
        RocksDbCanonicalStore::admitted_inventory(&path, admitted),
        Err(CanonicalStoreError::AdmissionRefused { .. })
    ));
    Ok(())
}

#[test]
fn a_live_writer_s_unflushed_header_is_read_from_its_log_without_mutation() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let writer = seed_unflushed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    // The log also holds writes to families the probe never opens.
    for family in CANONICAL_DATA_COLUMN_FAMILIES {
        let handle = writer.cf_handle(family).ok_or("family must open")?;
        writer.put_cf(&handle, b"row", [3_u8; 64])?;
    }
    assert!(
        snapshot(&path)?
            .keys()
            .all(|file| file.extension().is_none_or(|extension| extension != "sst")),
        "the writer must not have flushed"
    );
    let expected = StoreObservation::new(StoreContents::Header(header(
        StoreIdentity::Canonical,
        NETWORK,
        1,
        1,
    )?));
    assert_eq!(observe_unchanged(&path)?, expected);
    // The writer keeps writing after the probe closes.
    writer.put(b"after-probe", [1])?;
    drop(writer);
    assert_eq!(observe_unchanged(&path)?, expected);
    Ok(())
}

#[test]
fn inventory_refuses_admissions_it_does_not_own() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    seed_closed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(2, 1)?)],
    )?;
    let Disposition::Open(newer_binary) = upgrading_context()?
        .assess(observe_unchanged(&path)?)
        .disposition(AdmissionRole::Reader)
    else {
        return Err("schema 2 admits its own binary".into());
    };
    assert!(matches!(
        RocksDbCanonicalStore::admitted_inventory(&path, newer_binary),
        Err(CanonicalStoreError::AdmissionRefused { .. })
    ));

    let wallet_support = SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::Wallet);
    let Disposition::Open(wallet) = AdmissionContext::new(wallet_support, NETWORK)
        .assess(StoreObservation::new(StoreContents::Header(header(
            StoreIdentity::Wallet,
            NETWORK,
            1,
            1,
        )?)))
        .disposition(AdmissionRole::Reader)
    else {
        return Err("a ready wallet baseline opens".into());
    };
    assert!(matches!(
        RocksDbCanonicalStore::admitted_inventory(&path, wallet),
        Err(CanonicalStoreError::AdmissionRefused { .. })
    ));
    Ok(())
}

/// A PostgreSQL admission has no `RocksDB` inventory.
///
/// An admission of the same identity, store schema, and binary schema from
/// another engine is refused before the location is read, so a missing path
/// is refused the same way and nothing is created or changed. Both a
/// matching baseline and a compatible schema-2 store whose unknown family a
/// `RocksDB` inventory lists as a preservation obligation are covered.
#[test]
fn inventory_refuses_another_engine_s_admission_before_reading_the_path() -> TestResult {
    let temporary = TempDir::new()?;
    let postgres_context = AdmissionContext::new(
        SchemaSupport::baseline(StoreEngine::Postgres, StoreIdentity::Canonical),
        NETWORK,
    );
    let missing = temporary.path().join("missing");
    for (name, store_schema, extra_families) in [
        ("baseline", 1, &[][..]),
        ("compatible-newer", 2, &["added_by_schema_two"][..]),
    ] {
        let path = temporary.path().join(name);
        let families: Vec<&str> = CANONICAL_DATA_COLUMN_FAMILIES
            .into_iter()
            .chain(extra_families.iter().copied())
            .collect();
        seed_closed(
            &path,
            &families,
            &[(STORE_HEADER_KEY, canonical_header(store_schema, 1)?)],
        )?;
        let Disposition::Open(rocksdb) = baseline_context()
            .assess(observe_unchanged(&path)?)
            .disposition(AdmissionRole::Reader)
        else {
            return Err(format!("{name}: the RocksDB store must open").into());
        };
        let Disposition::Open(postgres) = postgres_context
            .assess(StoreObservation::new(StoreContents::Header(header(
                StoreIdentity::Canonical,
                NETWORK,
                store_schema,
                1,
            )?)))
            .disposition(AdmissionRole::Reader)
        else {
            return Err(format!("{name}: the PostgreSQL header must open").into());
        };
        assert_eq!(postgres.engine(), StoreEngine::Postgres, "{name}");
        assert_eq!(postgres.store(), rocksdb.store(), "{name}");
        assert_eq!(postgres.binary_schema(), rocksdb.binary_schema(), "{name}");
        assert_eq!(
            postgres.has_newer_additions(),
            rocksdb.has_newer_additions(),
            "{name}"
        );
        let inventory = RocksDbCanonicalStore::admitted_inventory(&path, rocksdb)?;
        assert_eq!(inventory.preserved(), extra_families, "{name}");

        for location in [&path, &missing] {
            let before = snapshot(temporary.path())?;
            let Err(CanonicalStoreError::AdmissionRefused { reason, .. }) =
                RocksDbCanonicalStore::admitted_inventory(location, postgres)
            else {
                return Err(format!(
                    "{name}: {} must refuse the PostgreSQL admission",
                    location.display()
                )
                .into());
            };
            assert!(reason.contains("Postgres"), "{name}: {reason}");
            assert_eq!(
                snapshot(temporary.path())?,
                before,
                "{name}: {}",
                location.display()
            );
        }
    }
    assert!(!missing.exists());
    Ok(())
}

/// The inventory of a compatible newer schema lists the family it added as
/// an obligation to keep. It opens nothing; the canonical opens refuse such a
/// store, which `schema_open_tests` covers.
#[test]
fn inventory_lists_a_compatible_newer_schema_s_families_as_preservation_obligations() -> TestResult
{
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let mut families = CANONICAL_DATA_COLUMN_FAMILIES.to_vec();
    families.push("added_by_schema_two");
    seed_closed(
        &path,
        &families,
        &[(STORE_HEADER_KEY, canonical_header(2, 1)?)],
    )?;
    let assessment = baseline_context().assess(observe_unchanged(&path)?);
    let Disposition::Open(admitted) = assessment.disposition(AdmissionRole::Writer) else {
        return Err("the floor admits the baseline binary".into());
    };
    assert!(admitted.has_newer_additions());
    assert_eq!(admitted.store().schema(), schema(2)?);
    let inventory = RocksDbCanonicalStore::admitted_inventory(&path, admitted)?;
    assert_eq!(inventory.preserved(), ["added_by_schema_two"]);
    assert!(
        inventory
            .column_families()
            .iter()
            .any(|family| family == "added_by_schema_two")
    );
    Ok(())
}

#[test]
fn header_defects_identity_network_and_floor_refuse_before_inventory() -> TestResult {
    let temporary = TempDir::new()?;
    let mut truncated = canonical_header(1, 1)?;
    truncated.pop();
    let cases: [(&str, Vec<u8>, RefusalReason); 5] = [
        (
            "no-magic",
            b"canonical\x01\x00".to_vec(),
            RefusalReason::RebuildRequired {
                cause: RebuildCause::InvalidHeader {
                    defect: HeaderDefect::MissingMagic,
                },
            },
        ),
        (
            "truncated",
            truncated.clone(),
            RefusalReason::RebuildRequired {
                cause: RebuildCause::InvalidHeader {
                    defect: HeaderDefect::Length {
                        found: truncated.len(),
                    },
                },
            },
        ),
        (
            "wallet",
            header(StoreIdentity::Wallet, NETWORK, 1, 1)?.encode(),
            RefusalReason::StoreIdentityMismatch {
                found: StoreIdentity::Wallet,
            },
        ),
        (
            "testnet",
            header(StoreIdentity::Canonical, Network::ZcashTestnet, 1, 1)?.encode(),
            RefusalReason::ChainEpochNetworkMismatch {
                found: Network::ZcashTestnet,
            },
        ),
        (
            "newer-floor",
            canonical_header(3, 2)?,
            RefusalReason::StoreNewerThanBinary {
                minimum_schema: schema(2)?,
            },
        ),
    ];
    for (name, record, refusal) in cases {
        let path = temporary.path().join(name);
        // No canonical families at all: the refusal comes from the header,
        // never from the inventory.
        seed_closed(&path, &[], &[(STORE_HEADER_KEY, record)])?;
        let assessment = baseline_context().assess(observe_unchanged(&path)?);
        assert_eq!(
            assessment.decision(),
            &AdmissionDecision::Refused(refusal),
            "{name}"
        );
        assert_eq!(
            assessment.disposition(AdmissionRole::Inspector),
            Disposition::Report
        );
    }
    Ok(())
}

#[test]
fn a_header_wins_over_a_zero_x_control_record() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let mut control = CANONICAL_STORE_IDENTITY.as_bytes().to_vec();
    control.extend_from_slice(&1_u16.to_le_bytes());
    seed_closed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[
            (STORE_HEADER_KEY, canonical_header(1, 1)?),
            (STORE_CONTROL_KEY, control),
        ],
    )?;
    assert!(matches!(
        baseline_context()
            .assess(observe_unchanged(&path)?)
            .decision(),
        AdmissionDecision::Open(_)
    ));
    Ok(())
}

#[test]
fn an_older_store_needs_a_migration_path() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    seed_closed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    let observation = observe_unchanged(&path)?;

    let assessment = upgrading_context()?.assess(observation);
    assert_eq!(assessment.code(), Some(ReasonCode::MigrationRequired));
    assert!(matches!(
        assessment.decision(),
        AdmissionDecision::Pending {
            actor: Actor::StoreWriter,
            work: SchemaWork::Upgrade(_)
        }
    ));
    assert_eq!(
        assessment.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::MigrationRequired)
    );

    let stepless = SchemaSupport::new(
        StoreEngine::RocksDb,
        StoreIdentity::Canonical,
        schema(2)?,
        schema(2)?,
        Vec::new(),
    )
    .ok_or("invalid support")?;
    assert_eq!(
        AdmissionContext::new(stepless, NETWORK)
            .assess(observation)
            .decision(),
        &AdmissionDecision::Refused(RefusalReason::MigrationRequired {
            from: schema(1)?,
            to: schema(2)?,
        })
    );
    Ok(())
}

#[test]
fn an_interrupted_step_resumes_only_in_a_matching_writer() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let recorded = journal(1, 2, 1)?.with_progress(StepProgress::new(3, 10).ok_or("progress")?);
    seed_closed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[
            (STORE_HEADER_KEY, canonical_header(1, 1)?),
            (MIGRATION_JOURNAL_KEY, encode_journal(recorded)),
        ],
    )?;
    let observation = observe_unchanged(&path)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(header(
            StoreIdentity::Canonical,
            NETWORK,
            1,
            1
        )?))
        .with_journal(JournalState::Recorded(recorded))
    );

    let resuming = upgrading_context()?.assess(observation);
    assert_eq!(resuming.code(), Some(ReasonCode::MigrationInProgress));
    let Disposition::Perform(SchemaWork::Upgrade(plan)) =
        resuming.disposition(AdmissionRole::Writer)
    else {
        return Err("the matching writer resumes the step".into());
    };
    assert_eq!(plan.resumes(), Some(recorded));
    assert_eq!(
        resuming.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::MigrationInProgress)
    );

    // The baseline binary cannot finish the step but the finished store
    // admits it, so its writer refuses and its readers wait.
    let awaiting = baseline_context().assess(observation);
    assert!(matches!(
        awaiting.decision(),
        AdmissionDecision::AwaitingRecordedStep { .. }
    ));
    assert_eq!(
        awaiting.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::MigrationInProgress)
    );
    Ok(())
}

#[test]
fn an_unreadable_or_foreign_journal_refuses() -> TestResult {
    let temporary = TempDir::new()?;
    let foreign = journal(1, 2, 1)?;
    let mut damaged = encode_journal(foreign);
    damaged.push(0);
    for (name, record, cause) in [
        ("damaged", damaged, JournalConflict::Unreadable),
        (
            "foreign",
            encode_journal(
                MigrationJournal::new(schema(1)?, schema(2)?, schema(1)?, [9; 32])
                    .ok_or("journal")?,
            ),
            JournalConflict::StepMismatch,
        ),
    ] {
        let path = temporary.path().join(name);
        seed_closed(
            &path,
            &CANONICAL_DATA_COLUMN_FAMILIES,
            &[
                (STORE_HEADER_KEY, canonical_header(1, 1)?),
                (MIGRATION_JOURNAL_KEY, record),
            ],
        )?;
        let assessment = upgrading_context()?.assess(observe_unchanged(&path)?);
        assert!(
            matches!(
                assessment.decision(),
                AdmissionDecision::Refused(RefusalReason::MigrationInProgress { cause: found, .. })
                    if *found == cause
            ),
            "{name}"
        );
    }
    Ok(())
}

#[test]
fn journal_codec_round_trips_and_rejects_every_malformed_record() -> TestResult {
    let plain = journal(1, 2, 1)?;
    let progressed = plain.with_progress(StepProgress::new(0, 1).ok_or("progress")?);
    for recorded in [plain, progressed] {
        assert_eq!(
            decode_journal(&encode_journal(recorded)),
            JournalState::Recorded(recorded)
        );
    }
    let encoded = encode_journal(progressed);
    let mut wrong_tag = encode_journal(plain);
    if let Some(tag) = wrong_tag.last_mut() {
        *tag = 2;
    }
    let mut backwards = encode_journal(plain);
    backwards[8..12].copy_from_slice(&[0, 2, 0, 1]);
    let mut overdone = encoded.clone();
    let completed = overdone.len() - 16;
    overdone[completed..completed + 8].copy_from_slice(&5_u64.to_be_bytes());
    let mut zero_source = encode_journal(plain);
    zero_source[8..10].copy_from_slice(&[0, 0]);
    let mut trailing = encoded.clone();
    trailing.push(0);
    let absent_with_units = [encode_journal(plain), vec![0; 16]].concat();
    for (name, malformed) in [
        ("empty", Vec::new()),
        ("magic", b"ZNDRMJNX".to_vec()),
        ("magic-only", b"ZNDRMJNL".to_vec()),
        ("truncated", encoded[..encoded.len() - 1].to_vec()),
        ("no-tag", encode_journal(plain)[..46].to_vec()),
        ("wrong-tag", wrong_tag),
        ("backwards", backwards),
        ("overdone", overdone),
        ("zero-source", zero_source),
        ("trailing", trailing),
        ("absent-with-units", absent_with_units),
    ] {
        assert_eq!(
            decode_journal(&malformed),
            JournalState::Unreadable,
            "{name}"
        );
    }
    // Progress at its bounds survives the codec.
    let finished = plain.with_progress(StepProgress::new(u64::MAX, u64::MAX).ok_or("progress")?);
    assert_eq!(
        decode_journal(&encode_journal(finished)),
        JournalState::Recorded(finished)
    );
    Ok(())
}

#[test]
fn a_canonical_store_never_reports_a_rebuild() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    seed_closed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    let observation = observe_unchanged(&path)?;
    assert_eq!(observation, observation.with_rebuild(RebuildState::Absent));
    Ok(())
}

/// A record of `length` bytes that starts with `prefix`.
fn padded(prefix: &[u8], length: usize) -> Vec<u8> {
    let mut record = prefix.to_vec();
    record.resize(length.max(prefix.len()), 0xA5);
    record
}

const OVERSIZED: usize = 4 << 20;

#[test]
fn the_header_bound_keeps_the_decoder_s_defects() -> TestResult {
    let valid = canonical_header(1, 1)?;
    for length in [0, 1, 8, 9, 271, 272, 273, 4_096, OVERSIZED] {
        for prefix in [valid.as_slice(), b"ZNDRSTHD", b"canonical"] {
            let record = padded(prefix, length);
            assert_eq!(
                classify_header(&record),
                StoreContents::from_encoded_header(&record),
                "{length} bytes after {prefix:?}"
            );
        }
    }
    assert_eq!(
        classify_header(&valid),
        StoreContents::Header(header(StoreIdentity::Canonical, NETWORK, 1, 1)?)
    );
    Ok(())
}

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

/// A defective header's name, record, recognized identity and network,
/// and the refusal they earn in a canonical binary on [`NETWORK`].
type DefectiveCase = (
    &'static str,
    Vec<u8>,
    (Option<StoreIdentity>, Option<Network>),
    RefusalReason,
);

fn defective_header_cases() -> [DefectiveCase; 7] {
    let canonical = StoreIdentity::Canonical.as_str();
    let wallet = StoreIdentity::Wallet.as_str();
    let own = NETWORK.id();
    let testnet = Network::ZcashTestnet.id();
    let invalid = |defect| RefusalReason::RebuildRequired {
        cause: RebuildCause::InvalidHeader { defect },
    };
    [
        (
            "foreign-identity-schema-zero",
            framed(wallet, own, 0, 1),
            (Some(StoreIdentity::Wallet), Some(NETWORK)),
            RefusalReason::StoreIdentityMismatch {
                found: StoreIdentity::Wallet,
            },
        ),
        (
            "foreign-identity-unknown-network",
            framed(wallet, u32::MAX, 1, 1),
            (Some(StoreIdentity::Wallet), None),
            RefusalReason::StoreIdentityMismatch {
                found: StoreIdentity::Wallet,
            },
        ),
        (
            "foreign-network-floor-above-schema",
            framed(canonical, testnet, 1, 2),
            (Some(StoreIdentity::Canonical), Some(Network::ZcashTestnet)),
            RefusalReason::ChainEpochNetworkMismatch {
                found: Network::ZcashTestnet,
            },
        ),
        (
            "foreign-network-unknown-identity",
            framed("zinder-v0", testnet, 1, 1),
            (None, Some(Network::ZcashTestnet)),
            RefusalReason::ChainEpochNetworkMismatch {
                found: Network::ZcashTestnet,
            },
        ),
        (
            "own-lineage-schema-zero",
            framed(canonical, own, 0, 1),
            (Some(StoreIdentity::Canonical), Some(NETWORK)),
            invalid(HeaderDefect::InvalidSchema { schema: 0 }),
        ),
        (
            "own-lineage-unknown-network",
            framed(canonical, u32::MAX, 1, 1),
            (Some(StoreIdentity::Canonical), None),
            invalid(HeaderDefect::UnknownNetwork),
        ),
        (
            "own-network-missing-identity",
            framed("", own, 1, 1),
            (None, Some(NETWORK)),
            invalid(HeaderDefect::MissingIdentity),
        ),
    ]
}

#[test]
fn a_defective_header_keeps_its_lineage_and_network_and_a_foreign_one_is_refused_first()
-> TestResult {
    let temporary = TempDir::new()?;
    let recorded = journal(1, 2, 1)?;
    let cases = defective_header_cases();
    for (name, record, (identity, network), refusal) in cases {
        let path = temporary.path().join(name);
        // No canonical families: the refusal comes from the header, never
        // from the inventory.
        seed_closed(
            &path,
            &[],
            &[
                (STORE_HEADER_KEY, record.clone()),
                (MIGRATION_JOURNAL_KEY, encode_journal(recorded)),
            ],
        )?;
        let contents = StoreContents::from_encoded_header(&record);
        let StoreContents::DefectiveHeader(defective) = contents else {
            return Err(format!("{name}: classified {contents:?}").into());
        };
        let observation = observe_unchanged(&path)?;
        assert_eq!(
            observation,
            StoreObservation::new(contents).with_journal(JournalState::Recorded(recorded)),
            "{name}"
        );
        assert_eq!(
            (defective.identity(), defective.network()),
            (identity, network),
            "{name}"
        );
        assert_eq!(
            Some(defective.defect()),
            StoreHeader::decode(&record).err(),
            "{name}"
        );
        for context in [baseline_context(), upgrading_context()?] {
            let assessment = context.assess(observation);
            assert_eq!(
                assessment.decision(),
                &AdmissionDecision::Refused(refusal.clone()),
                "{name}"
            );
            assert_eq!(
                assessment.disposition(AdmissionRole::Inspector),
                Disposition::Report,
                "{name}"
            );
        }
    }
    Ok(())
}

#[test]
fn a_broken_frame_names_nothing_even_around_foreign_fields() -> TestResult {
    let temporary = TempDir::new()?;
    let mut truncated = framed(
        StoreIdentity::Wallet.as_str(),
        Network::ZcashTestnet.id(),
        1,
        1,
    );
    truncated.pop();
    let mut trailing = framed(
        StoreIdentity::Wallet.as_str(),
        Network::ZcashTestnet.id(),
        1,
        1,
    );
    trailing.push(0);
    let mut unmarked = framed(
        StoreIdentity::Wallet.as_str(),
        Network::ZcashTestnet.id(),
        1,
        1,
    );
    unmarked[0] ^= 0xFF;
    let oversized = padded(
        &framed(
            StoreIdentity::Wallet.as_str(),
            Network::ZcashTestnet.id(),
            1,
            1,
        ),
        OVERSIZED,
    );
    let cases = [
        (
            "truncated",
            HeaderDefect::Length {
                found: truncated.len(),
            },
            truncated,
        ),
        (
            "trailing",
            HeaderDefect::Length {
                found: trailing.len(),
            },
            trailing,
        ),
        ("unmarked", HeaderDefect::MissingMagic, unmarked),
        (
            "oversized",
            HeaderDefect::Length { found: OVERSIZED },
            oversized,
        ),
    ];
    for (name, defect, record) in cases {
        let path = temporary.path().join(name);
        seed_closed(&path, &[], &[(STORE_HEADER_KEY, record)])?;
        let observation = observe_unchanged(&path)?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::InvalidHeader { defect }),
            "{name}"
        );
        for context in [baseline_context(), upgrading_context()?] {
            assert_eq!(
                context.assess(observation).decision(),
                &rebuild_required(RebuildCause::InvalidHeader { defect }),
                "{name}"
            );
        }
    }
    Ok(())
}

#[test]
fn an_oversized_header_is_its_defect_and_outranks_the_journal() -> TestResult {
    let temporary = TempDir::new()?;
    let recorded = journal(1, 2, 1)?;
    let header_defect = HeaderDefect::Length { found: OVERSIZED };

    // An oversized header is its length defect, and it still outranks the
    // journal it sits beside.
    let path = temporary.path().join("header");
    seed_closed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[
            (
                STORE_HEADER_KEY,
                padded(&canonical_header(1, 1)?, OVERSIZED),
            ),
            (MIGRATION_JOURNAL_KEY, encode_journal(recorded)),
        ],
    )?;
    let observation = observe_unchanged(&path)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::InvalidHeader {
            defect: header_defect
        })
        .with_journal(JournalState::Recorded(recorded))
    );
    for context in [baseline_context(), upgrading_context()?] {
        assert_eq!(
            context.assess(observation).decision(),
            &rebuild_required(RebuildCause::InvalidHeader {
                defect: header_defect
            })
        );
    }

    let path = temporary.path().join("unmarked-header");
    seed_closed(&path, &[], &[(STORE_HEADER_KEY, vec![0; OVERSIZED])])?;
    assert_eq!(
        observe_unchanged(&path)?,
        StoreObservation::new(StoreContents::InvalidHeader {
            defect: HeaderDefect::MissingMagic
        })
    );

    Ok(())
}

#[test]
fn an_oversized_journal_is_unreadable_beside_a_header_or_none() -> TestResult {
    let temporary = TempDir::new()?;
    let oversized_journal = padded(&encode_journal(journal(1, 2, 1)?), OVERSIZED);
    let path = temporary.path().join("journal");
    seed_closed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[
            (STORE_HEADER_KEY, canonical_header(1, 1)?),
            (MIGRATION_JOURNAL_KEY, oversized_journal.clone()),
        ],
    )?;
    let observation = observe_unchanged(&path)?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(header(
            StoreIdentity::Canonical,
            NETWORK,
            1,
            1
        )?))
        .with_journal(JournalState::Unreadable)
    );
    assert!(matches!(
        upgrading_context()?.assess(observation).decision(),
        AdmissionDecision::Refused(RefusalReason::MigrationInProgress {
            cause: JournalConflict::Unreadable,
            ..
        })
    ));

    let path = temporary.path().join("headerless-journal");
    seed_closed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[
            (MIGRATION_JOURNAL_KEY, oversized_journal),
            (STORE_CONTROL_KEY, zero_x_control(9)),
        ],
    )?;
    assert_eq!(
        observe_unchanged(&path)?,
        StoreObservation::new(StoreContents::InvalidHeader {
            defect: HeaderDefect::MissingHeader,
        })
        .with_journal(JournalState::Unreadable)
    );
    Ok(())
}

#[test]
fn a_control_record_is_judged_by_its_prefix_whatever_its_length() -> TestResult {
    let temporary = TempDir::new()?;
    let wallet = [b"wallet".as_slice(), &[1, 0]].concat();
    for (name, control, expected) in [
        (
            "zero-x",
            padded(&zero_x_control(9), OVERSIZED),
            StoreContents::PreBaseline,
        ),
        (
            "schema-zero",
            padded(&zero_x_control(0), OVERSIZED),
            StoreContents::Unrecognized,
        ),
        (
            "wallet",
            padded(&wallet, OVERSIZED),
            StoreContents::Unrecognized,
        ),
    ] {
        let path = temporary.path().join(name);
        // Neither a header nor a journal: the control record decides.
        seed_closed(
            &path,
            &CANONICAL_DATA_COLUMN_FAMILIES,
            &[(STORE_CONTROL_KEY, control)],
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
fn oversized_records_in_a_live_writer_s_log_are_bounded_without_mutation() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let writer = seed_unflushed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[
            (STORE_HEADER_KEY, padded(b"ZNDRSTHD", OVERSIZED)),
            (
                MIGRATION_JOURNAL_KEY,
                padded(&encode_journal(journal(1, 2, 1)?), OVERSIZED),
            ),
        ],
    )?;
    assert!(
        snapshot(&path)?
            .keys()
            .all(|file| file.extension().is_none_or(|extension| extension != "sst")),
        "the writer must not have flushed"
    );
    let expected = StoreObservation::new(StoreContents::InvalidHeader {
        defect: HeaderDefect::Length { found: OVERSIZED },
    })
    .with_journal(JournalState::Unreadable);
    assert_eq!(observe_unchanged(&path)?, expected);
    writer.put(b"after-probe", [1])?;
    drop(writer);
    assert_eq!(observe_unchanged(&path)?, expected);
    Ok(())
}

/// The write-ahead log under `path` that holds `needle`, with its contents
/// and the offset of `needle` in them. Exactly one log may hold it.
fn log_holding(path: &Path, needle: &[u8]) -> TestResult<(PathBuf, Vec<u8>, usize)> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(path)? {
        let log = entry?.path();
        if log.extension().is_none_or(|extension| extension != "log") {
            continue;
        }
        let contents = std::fs::read(&log)?;
        if let Some(offset) = contents
            .windows(needle.len())
            .position(|window| window == needle)
        {
            found.push((log, contents, offset));
        }
    }
    match <[_; 1]>::try_from(found) {
        Ok([only]) => Ok(only),
        Err(found) => Err(format!("{} logs hold the record", found.len()).into()),
    }
}

/// Seeds a store whose header is flushed to a table file and whose journal
/// is only in the write-ahead log, then closes its writer.
fn seed_flushed_header_and_logged_journal(path: &Path, trailing: bool) -> TestResult {
    let writer = seed(
        path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    writer.put(MIGRATION_JOURNAL_KEY, encode_journal(journal(1, 2, 1)?))?;
    if trailing {
        writer.put(b"after-journal", [5_u8; 32])?;
    }
    // A writer that logs every write does not flush when it closes.
    drop(writer);
    Ok(())
}

#[test]
fn a_damaged_unflushed_journal_fails_closed_beside_a_flushed_header() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    seed_flushed_header_and_logged_journal(&path, true)?;
    assert_eq!(
        observe_unchanged(&path)?,
        baseline_header_observation()?.with_journal(JournalState::Recorded(journal(1, 2, 1)?)),
        "the intact log must yield the journal"
    );

    // Damage the journal record in the middle of the log. Point-in-time
    // recovery would stop there and report the header with no journal.
    let (log, mut contents, offset) = log_holding(&path, b"ZNDRMJNL")?;
    let byte = contents.get_mut(offset).ok_or("journal offset")?;
    *byte ^= 0xFF;
    std::fs::write(&log, &contents)?;
    let error = observe_failure(&path)?;
    assert!(
        matches!(&error, CanonicalStoreError::RocksDbOperation { source, .. }
            if source.kind() == rust_rocksdb::ErrorKind::Corruption),
        "{error:?}"
    );
    assert!(!error.is_transient_read_failure(), "{error:?}");
    Ok(())
}

#[test]
fn a_torn_record_at_the_end_of_a_log_still_ends_the_replay() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    seed_flushed_header_and_logged_journal(&path, false)?;
    // A live writer may be appending the last record while the probe reads
    // it, so a record cut short at the end of the log is not damage. An
    // unflushed journal torn this way is observed as absent, which is why an
    // observation alone cannot authorize destructive work.
    let (log, contents, offset) = log_holding(&path, b"ZNDRMJNL")?;
    let torn = contents.get(..offset + 4).ok_or("journal offset")?;
    std::fs::write(&log, torn)?;
    assert_eq!(observe_unchanged(&path)?, baseline_header_observation()?);
    Ok(())
}

#[test]
fn a_flushed_journal_survives_a_torn_record_after_it() -> TestResult {
    const TRAILING: &[u8] = b"ZNDRTRAILINGRECORD";

    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let writer = seed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[
            (STORE_HEADER_KEY, canonical_header(1, 1)?),
            (MIGRATION_JOURNAL_KEY, encode_journal(journal(1, 2, 1)?)),
        ],
    )?;
    writer.put(b"after-journal", [TRAILING, &[5_u8; 32]].concat())?;
    drop(writer);

    // Only the record after the flushed journal is in the log; tearing it
    // ends the replay there and leaves the journal's table file untouched.
    let (log, contents, offset) = log_holding(&path, TRAILING)?;
    let torn = contents.get(..offset + 4).ok_or("trailing offset")?;
    std::fs::write(&log, torn)?;
    assert_eq!(
        observe_unchanged(&path)?,
        baseline_header_observation()?.with_journal(JournalState::Recorded(journal(1, 2, 1)?))
    );
    Ok(())
}

#[test]
fn current_must_name_a_manifest_before_the_open() -> TestResult {
    let temporary = TempDir::new()?;
    for (name, current) in [
        ("no-newline", b"MANIFEST-000001".to_vec()),
        ("words", b"MANIFEST-current\n".to_vec()),
        ("other-file", b"OPTIONS-000001\n".to_vec()),
        ("bare-prefix", b"MANIFEST-\n".to_vec()),
        ("two-lines", b"MANIFEST-000001\n\n".to_vec()),
        (
            "number-overflow",
            b"MANIFEST-99999999999999999999\n".to_vec(),
        ),
        ("path", b"../MANIFEST-000001\n".to_vec()),
        (
            "oversized",
            [b"MANIFEST-".as_slice(), &[b'0'; 4096], b"\n"].concat(),
        ),
    ] {
        let path = seeded_store(&temporary.path().join(name))?;
        std::fs::write(path.join("CURRENT"), current)?;
        let error = observe_path_failure(&path, std::io::ErrorKind::InvalidData, "CURRENT")?;
        assert!(!error.is_transient_read_failure(), "{name}: {error:?}");
    }
    // The largest file number fits.
    let path = seeded_store(&temporary.path().join("largest"))?;
    std::fs::write(path.join("CURRENT"), b"MANIFEST-18446744073709551615\n")?;
    observe_path_failure(
        &path,
        std::io::ErrorKind::NotFound,
        "MANIFEST-18446744073709551615",
    )?;

    let path = seeded_store(&temporary.path().join("manifest-directory"))?;
    let manifest = current_manifest(&path)?;
    std::fs::remove_file(&manifest)?;
    std::fs::create_dir(&manifest)?;
    let name = manifest.file_name().ok_or("manifest name")?;
    let error = observe_path_failure(
        &path,
        std::io::ErrorKind::InvalidData,
        &name.to_string_lossy(),
    )?;
    assert!(!error.is_transient_read_failure(), "{error:?}");
    Ok(())
}

#[test]
fn linked_current_and_manifest_are_followed_and_special_files_refused() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;

    // Links to regular files are followed.
    let path = seeded_store(&temporary.path().join("linked"))?;
    let manifest = current_manifest(&path)?;
    let name = manifest.file_name().ok_or("manifest name")?.to_owned();
    std::fs::rename(&manifest, elsewhere.join(&name))?;
    symlink(elsewhere.join(&name), &manifest)?;
    std::fs::rename(path.join("CURRENT"), elsewhere.join("CURRENT"))?;
    symlink(elsewhere.join("CURRENT"), path.join("CURRENT"))?;
    assert_eq!(observe_unchanged(&path)?, baseline_header_observation()?);

    // A manifest link whose target is missing is retried, like a manifest a
    // live writer deleted.
    let path = seeded_store(&temporary.path().join("dangling-manifest"))?;
    let manifest = current_manifest(&path)?;
    let name = manifest.file_name().ok_or("manifest name")?.to_owned();
    std::fs::remove_file(&manifest)?;
    symlink(temporary.path().join("missing"), &manifest)?;
    let error = observe_path_failure(&path, std::io::ErrorKind::NotFound, &name.to_string_lossy())?;
    assert!(error.is_transient_read_failure(), "{error:?}");

    // A FIFO manifest, directly or through a link, is refused unopened, so
    // the probe returns instead of blocking.
    for linked in [false, true] {
        let path = seeded_store(&temporary.path().join(format!("fifo-manifest-{linked}")))?;
        let manifest = current_manifest(&path)?;
        let name = manifest.file_name().ok_or("manifest name")?.to_owned();
        std::fs::remove_file(&manifest)?;
        let fifo = if linked {
            symlink(elsewhere.join(format!("fifo-{linked}")), &manifest)?;
            elsewhere.join(format!("fifo-{linked}"))
        } else {
            manifest
        };
        make_fifo(&fifo)?;
        let error = observe_path_failure(
            &path,
            std::io::ErrorKind::InvalidData,
            &name.to_string_lossy(),
        )?;
        assert!(!error.is_transient_read_failure(), "{error:?}");
    }

    // A link from `CURRENT` to a FIFO is refused by the directory scan,
    // which follows the link and finds no regular file, so the probe never
    // opens it. `read_current_refuses_a_fifo_without_blocking` covers the
    // read that guards a FIFO swapped in after the scan.
    let path = seeded_store(&temporary.path().join("fifo-current"))?;
    std::fs::remove_file(path.join("CURRENT"))?;
    make_fifo(&elsewhere.join("current-fifo"))?;
    symlink(elsewhere.join("current-fifo"), path.join("CURRENT"))?;
    let error = observe_path_failure(&path, std::io::ErrorKind::InvalidData, "CURRENT")?;
    assert!(!error.is_transient_read_failure(), "{error:?}");
    Ok(())
}

/// `read_current` refuses a FIFO by its open descriptor without blocking.
///
/// `observe_schema` rejects a FIFO `CURRENT` during its directory scan, so
/// only a direct call reaches the descriptor check that guards a FIFO
/// swapped in after the scan. The read runs on its own thread with a bounded
/// wait, so a regression to a blocking open fails instead of hanging.
#[test]
fn read_current_refuses_a_fifo_without_blocking() -> TestResult {
    let temporary = TempDir::new()?;
    let fifo = temporary.path().join("CURRENT");
    make_fifo(&fifo)?;
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader_path = fifo.clone();
    std::thread::spawn(move || {
        // The receiver is gone only when the test already failed.
        let _ignored = sender.send(read_current(&reader_path));
    });
    let outcome = receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .map_err(|_| "reading a FIFO CURRENT blocked")?;
    match outcome {
        Err(error @ CanonicalStoreError::PathUnavailable { .. }) => {
            assert!(
                matches!(&error, CanonicalStoreError::PathUnavailable { path, source }
                    if path == &fifo && source.kind() == std::io::ErrorKind::InvalidData),
                "{error:?}"
            );
            assert!(!error.is_transient_read_failure(), "{error:?}");
            Ok(())
        }
        other => Err(format!("expected a path error, found {other:?}").into()),
    }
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

/// Observes `path` on its own thread and requires an answer within ten
/// seconds, so a probe that blocks opening a FIFO fails instead of hanging.
/// Requires that nothing under `path` changed.
fn observe_bounded(path: &Path) -> TestResult<Result<StoreObservation, CanonicalStoreError>> {
    let before = snapshot(path)?;
    let (sender, receiver) = std::sync::mpsc::channel();
    let probe_path = path.to_path_buf();
    std::thread::spawn(move || {
        // The receiver is gone only when the test already failed.
        let _ignored = sender.send(RocksDbCanonicalStore::observe_schema(&probe_path));
    });
    let outcome = receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .map_err(|_| format!("the schema probe of {} blocked", path.display()))?;
    assert_eq!(snapshot(path)?, before, "the probe changed the store");
    Ok(outcome)
}

/// Lists the baseline inventory of `path` with a ten-second bound.
///
/// The listing runs on its own thread, so one that blocks opening a FIFO
/// fails instead of hanging. Requires that nothing under `root` changed.
///
/// When the listing blocks, each of `fifos` is opened for writing without
/// blocking and closed again, which ends a blocked read at end of file, and
/// the thread is joined, so a failing run leaves no blocked thread behind.
fn inventory_bounded(
    root: &Path,
    path: &Path,
    fifos: &[&Path],
) -> TestResult<Result<CanonicalSchemaInventory, CanonicalStoreError>> {
    let before = snapshot(root)?;
    let admitted = baseline_admission()?;
    let (sender, receiver) = std::sync::mpsc::channel();
    let listing_path = path.to_path_buf();
    let listing = std::thread::spawn(move || {
        // The receiver is gone only when the test already failed.
        let _ignored = sender.send(RocksDbCanonicalStore::admitted_inventory(
            &listing_path,
            admitted,
        ));
    });
    let outcome = receiver.recv_timeout(std::time::Duration::from_secs(10));
    if outcome.is_err() {
        for fifo in fifos {
            // A FIFO with no blocked reader refuses the open; that is fine.
            let _released = rustix::fs::open(
                *fifo,
                rustix::fs::OFlags::WRONLY | rustix::fs::OFlags::NONBLOCK,
                rustix::fs::Mode::empty(),
            );
        }
        let _joined = listing.join();
        return Err(format!("the inventory of {} blocked", path.display()).into());
    }
    let _joined = listing.join();
    assert_eq!(snapshot(root)?, before, "the inventory changed the store");
    Ok(outcome?)
}

fn baseline_admission() -> TestResult<AdmittedSchema> {
    let Disposition::Open(admitted) = baseline_context()
        .assess(baseline_header_observation()?)
        .disposition(AdmissionRole::Reader)
    else {
        return Err("a baseline header must open".into());
    };
    Ok(admitted)
}

/// Requires a permanent path error of kind `InvalidData` naming `failed`.
fn assert_permanent_invalid(
    case: &str,
    outcome: Result<CanonicalSchemaInventory, CanonicalStoreError>,
    failed: &Path,
) -> TestResult {
    let error = outcome
        .err()
        .ok_or_else(|| format!("{case}: the inventory must be refused"))?;
    assert!(
        matches!(&error, CanonicalStoreError::PathUnavailable { path, source }
            if path == failed && source.kind() == std::io::ErrorKind::InvalidData),
        "{case}: {error:?}"
    );
    assert!(!error.is_transient_read_failure(), "{case}: {error:?}");
    Ok(())
}

/// The inventory checks `CURRENT` and its manifest before `RocksDB` lists the
/// families, because the listing opens both with blocking opens.
///
/// A FIFO `CURRENT`, directly or through a link, is refused even in a
/// directory that holds no other `RocksDB` file, which an observation would
/// report as unrecognized without reading it. A FIFO manifest, directly or
/// through a link, and a `CURRENT` that names no manifest are refused too.
/// Every listing runs with a bounded wait, so a regression blocks no test.
#[test]
fn inventory_refuses_special_current_and_manifest_before_listing() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;

    for (case, beside_store) in [("lone", false), ("in-store", true)] {
        for linked in [false, true] {
            let path = temporary.path().join(format!("current-{case}-{linked}"));
            if beside_store {
                seeded_store(&path)?;
                std::fs::remove_file(path.join("CURRENT"))?;
            } else {
                std::fs::create_dir(&path)?;
            }
            let fifo = if linked {
                let fifo = elsewhere.join(format!("current-{case}-fifo"));
                symlink(&fifo, path.join("CURRENT"))?;
                fifo
            } else {
                path.join("CURRENT")
            };
            make_fifo(&fifo)?;
            let outcome = inventory_bounded(temporary.path(), &path, &[&fifo])?;
            assert_permanent_invalid(
                &format!("CURRENT {case} linked={linked}"),
                outcome,
                &path.join("CURRENT"),
            )?;
        }
    }

    for linked in [false, true] {
        let path = seeded_store(&temporary.path().join(format!("manifest-{linked}")))?;
        let manifest = current_manifest(&path)?;
        std::fs::remove_file(&manifest)?;
        let fifo = if linked {
            let fifo = elsewhere.join(format!("manifest-fifo-{linked}"));
            symlink(&fifo, &manifest)?;
            fifo
        } else {
            manifest.clone()
        };
        make_fifo(&fifo)?;
        let outcome = inventory_bounded(temporary.path(), &path, &[&fifo])?;
        assert_permanent_invalid(&format!("manifest linked={linked}"), outcome, &manifest)?;
    }

    let path = seeded_store(&temporary.path().join("not-a-manifest"))?;
    std::fs::write(path.join("CURRENT"), b"OPTIONS-000001\n")?;
    let outcome = inventory_bounded(temporary.path(), &path, &[])?;
    assert_permanent_invalid("CURRENT names no manifest", outcome, &path.join("CURRENT"))?;

    // The listing still runs once both are regular files.
    let path = seeded_store(&temporary.path().join("intact"))?;
    let inventory = inventory_bounded(temporary.path(), &path, &[])??;
    assert_eq!(inventory.preserved(), [] as [String; 0]);
    Ok(())
}

/// Missing files keep the meaning they have for an observation.
///
/// A location with nothing at `CURRENT`, not even a link, goes to the
/// listing, which fails on it before opening anything with the engine's
/// permanent error, and is never created. A `CURRENT` link whose target is
/// missing, a store or parent link whose target is missing, and a missing
/// manifest are not-found path errors, which a caller retries a bounded
/// number of times, because a volume may not be mounted yet and a live
/// writer replaces its manifest.
#[test]
fn inventory_keeps_the_meaning_of_a_missing_current_or_manifest() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let missing = temporary.path().join("missing");
    let empty = temporary.path().join("empty");
    std::fs::create_dir(&empty)?;
    let without_current = seeded_store(&temporary.path().join("without-current"))?;
    std::fs::remove_file(without_current.join("CURRENT"))?;
    for path in [&missing, &empty, &without_current] {
        let error = inventory_bounded(temporary.path(), path, &[])?
            .err()
            .ok_or_else(|| format!("{} must not be listed", path.display()))?;
        assert!(
            matches!(&error, CanonicalStoreError::RocksDbOperation { source, .. }
                if source.as_ref().contains("CURRENT")),
            "{error:?}"
        );
        assert!(!error.is_transient_read_failure(), "{error:?}");
    }
    assert!(!missing.exists());

    // Numbered files beside a missing `CURRENT`, even dangling links, do
    // not change that: the listing still reports the missing `CURRENT`.
    let gone = temporary.path().join("gone");
    for numbered in ["000001.log", "000001.sst"] {
        let path = seeded_store(&temporary.path().join(format!("without-current-{numbered}")))?;
        std::fs::remove_file(path.join("CURRENT"))?;
        symlink(&gone, path.join(numbered))?;
        let error = inventory_bounded(temporary.path(), &path, &[])?
            .err()
            .ok_or_else(|| format!("{} must not be listed", path.display()))?;
        assert!(
            matches!(&error, CanonicalStoreError::RocksDbOperation { source, .. }
                if source.as_ref().contains("CURRENT")),
            "{numbered}: {error:?}"
        );
        assert!(!error.is_transient_read_failure(), "{numbered}: {error:?}");

        // Nor do they soften the refusal of a FIFO `CURRENT`.
        let path = temporary.path().join(format!("fifo-current-{numbered}"));
        std::fs::create_dir(&path)?;
        make_fifo(&path.join("CURRENT"))?;
        symlink(&gone, path.join(numbered))?;
        let outcome = inventory_bounded(temporary.path(), &path, &[&path.join("CURRENT")])?;
        assert_permanent_invalid(
            &format!("FIFO CURRENT beside {numbered}"),
            outcome,
            &path.join("CURRENT"),
        )?;
    }

    let dangling_current = seeded_store(&temporary.path().join("dangling-current"))?;
    std::fs::remove_file(dangling_current.join("CURRENT"))?;
    symlink(
        temporary.path().join("gone"),
        dangling_current.join("CURRENT"),
    )?;
    let without_manifest = seeded_store(&temporary.path().join("without-manifest"))?;
    let manifest = current_manifest(&without_manifest)?;
    std::fs::remove_file(&manifest)?;
    // A dangling link at the store path or in a parent, such as `volume` of
    // `volume/canonical` or `volume/nested/canonical`, is a volume that may
    // not be mounted yet, not a location without `CURRENT`.
    let dangling_store = temporary.path().join("dangling-store");
    symlink(&gone, &dangling_store)?;
    let volume = temporary.path().join("volume");
    symlink(&gone, &volume)?;
    let volume_canonical = volume.join("canonical");
    let nested_volume_canonical = volume.join("nested").join("canonical");
    for (path, failed) in [
        (&dangling_current, dangling_current.join("CURRENT")),
        (&without_manifest, manifest),
        (&dangling_store, dangling_store.clone()),
        (&volume_canonical, volume_canonical.clone()),
        (&nested_volume_canonical, nested_volume_canonical.clone()),
    ] {
        let error = inventory_bounded(temporary.path(), path, &[])?
            .err()
            .ok_or_else(|| format!("{} must not be listed", path.display()))?;
        assert!(
            matches!(&error, CanonicalStoreError::PathUnavailable { path, source }
                if path == &failed && source.kind() == std::io::ErrorKind::NotFound),
            "{error:?}"
        );
        assert!(error.is_transient_read_failure(), "{error:?}");
    }
    assert!(!gone.exists(), "the inventory created the link target");
    Ok(())
}

/// Seeds a canonical store whose header is flushed and whose journal is
/// only in its write-ahead log, and returns that log.
fn store_with_logged_journal(path: &Path) -> TestResult<PathBuf> {
    seed_flushed_header_and_logged_journal(path, true)?;
    Ok(log_holding(path, b"ZNDRMJNL")?.0)
}

#[test]
fn special_write_ahead_logs_are_refused_before_the_open() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;
    let with_journal =
        baseline_header_observation()?.with_journal(JournalState::Recorded(journal(1, 2, 1)?));

    // A FIFO the engine would replay as a log, directly or through a link,
    // beside a valid store with a logged journal, is refused unopened. The
    // engine also replays a log whose number has extra leading zeros.
    for (case, name, linked) in [
        ("direct", "999999.log", false),
        ("linked", "999999.log", true),
        ("leading-zeros", "0000000000000000000000999999.log", false),
    ] {
        let path = temporary.path().join(case);
        store_with_logged_journal(&path)?;
        let log = path.join(name);
        if linked {
            let fifo = elsewhere.join(format!("{case}-fifo"));
            make_fifo(&fifo)?;
            symlink(&fifo, &log)?;
        } else {
            make_fifo(&log)?;
        }
        let error = observe_bounded(&path)?
            .err()
            .ok_or_else(|| format!("{case}: a FIFO log must not be observed"))?;
        assert!(
            matches!(&error, CanonicalStoreError::PathUnavailable { path: failed, source }
                if failed == &log && source.kind() == std::io::ErrorKind::InvalidData),
            "{case}: {error:?}"
        );
        assert!(!error.is_transient_read_failure(), "{case}: {error:?}");
    }

    // A directory named as a log is not a regular file either.
    let path = temporary.path().join("directory-log");
    store_with_logged_journal(&path)?;
    std::fs::create_dir(path.join("999999.log"))?;
    let error = observe_bounded(&path)?
        .err()
        .ok_or("a directory log must not be observed")?;
    assert!(
        matches!(&error, CanonicalStoreError::PathUnavailable { source, .. }
            if source.kind() == std::io::ErrorKind::InvalidData),
        "{error:?}"
    );
    assert!(!error.is_transient_read_failure(), "{error:?}");

    // FIFOs under names the engine never replays as a live log are not
    // checked: an archived log, a number past u64, and other suffixes.
    let path = temporary.path().join("unrelated");
    store_with_logged_journal(&path)?;
    std::fs::create_dir(path.join("archive"))?;
    for unrelated in [
        "archive/999999.log",
        "99999999999999999999999.log",
        "999999.log.tmp",
        "server.log",
        ".log",
    ] {
        make_fifo(&path.join(unrelated))?;
    }
    assert_eq!(observe_bounded(&path)??, with_journal);
    Ok(())
}

#[test]
fn linked_missing_and_live_write_ahead_logs_keep_their_meaning() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;
    let with_journal =
        baseline_header_observation()?.with_journal(JournalState::Recorded(journal(1, 2, 1)?));

    // A log moved elsewhere and linked back is replayed through the link.
    let path = temporary.path().join("linked");
    let log = store_with_logged_journal(&path)?;
    let moved = elsewhere.join("linked.log");
    std::fs::rename(&log, &moved)?;
    symlink(&moved, &log)?;
    assert_eq!(observe_bounded(&path)??, with_journal);

    // A log link whose target is missing, as when a live writer deleted the
    // log, is left to the open, which reports it as transient.
    let path = temporary.path().join("dangling");
    store_with_logged_journal(&path)?;
    symlink(temporary.path().join("missing"), path.join("999999.log"))?;
    let error = observe_bounded(&path)?
        .err()
        .ok_or("a dangling log must not be observed")?;
    assert!(
        matches!(&error, CanonicalStoreError::RocksDbOperation { .. }),
        "{error:?}"
    );
    assert!(error.is_transient_read_failure(), "{error:?}");

    // A log a flush covered and the writer deleted is simply gone.
    let path = temporary.path().join("rotated");
    let writer = seed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    writer.put(MIGRATION_JOURNAL_KEY, encode_journal(journal(1, 2, 1)?))?;
    writer.flush()?;
    drop(writer);
    assert_eq!(observe_bounded(&path)??, with_journal);

    // A live writer's open log is read beside it, and the writer keeps
    // appending to it after the probe.
    let path = temporary.path().join("live");
    let writer = seed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    writer.put(MIGRATION_JOURNAL_KEY, encode_journal(journal(1, 2, 1)?))?;
    assert_eq!(observe_bounded(&path)??, with_journal);
    writer.put(b"after-probe", [1])?;
    drop(writer);
    assert_eq!(observe_bounded(&path)??, with_journal);
    Ok(())
}

#[test]
fn linked_numbered_files_beside_a_missing_current_are_evidence() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let target = temporary.path().join("target");
    std::fs::write(&target, b"")?;
    for evidence in ["MANIFEST-000007", "000004.log", "000012.sst", "000005.ldb"] {
        let directory = temporary.path().join(format!("linked-{evidence}"));
        std::fs::create_dir(&directory)?;
        symlink(&target, directory.join(evidence))?;
        let error = observe_failure(&directory)?;
        assert!(format!("{error:?}").contains("CURRENT"), "{error:?}");
        assert!(!error.is_transient_read_failure(), "{error:?}");
    }

    // A numbered link whose target is missing is an error naming the link,
    // even beside regular evidence.
    let directory = temporary.path().join("dangling");
    std::fs::create_dir(&directory)?;
    std::fs::write(directory.join("MANIFEST-000001"), b"")?;
    symlink(
        temporary.path().join("missing"),
        directory.join("000004.log"),
    )?;
    let error = observe_path_failure(&directory, std::io::ErrorKind::NotFound, "000004.log")?;
    assert!(error.is_transient_read_failure(), "{error:?}");

    // A dangling `.ldb` table link alone is that error too.
    let directory = temporary.path().join("dangling-table");
    std::fs::create_dir(&directory)?;
    symlink(
        temporary.path().join("missing"),
        directory.join("000006.ldb"),
    )?;
    let error = observe_path_failure(&directory, std::io::ErrorKind::NotFound, "000006.ldb")?;
    assert!(error.is_transient_read_failure(), "{error:?}");

    // Links that are not numbered, or reach no regular file, are not
    // evidence.
    let directory = temporary.path().join("not-evidence");
    std::fs::create_dir(&directory)?;
    symlink(
        temporary.path().join("missing"),
        directory.join("server.log"),
    )?;
    symlink(
        temporary.path().join("missing"),
        directory.join("server.ldb"),
    )?;
    symlink(temporary.path(), directory.join("MANIFEST-000001"))?;
    symlink(temporary.path(), directory.join("000001.ldb"))?;
    assert_eq!(
        observe_unchanged(&directory)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    Ok(())
}

#[test]
fn a_write_ahead_log_missing_mid_open_is_retried() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let path = seeded_store(&temporary.path().join("canonical"))?;
    // `RocksDB` lists this log and then finds no file behind it, which is
    // what a probe sees when a live writer deletes a log a flush covered.
    symlink(temporary.path().join("missing"), path.join("999999.log"))?;
    let error = observe_failure(&path)?;
    assert!(format!("{error:?}").contains("999999.log"), "{error:?}");
    assert!(error.is_transient_read_failure(), "{error:?}");
    Ok(())
}

/// The only table file directly under `path`.
fn only_table(path: &Path) -> TestResult<PathBuf> {
    let tables: Vec<PathBuf> = std::fs::read_dir(path)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<_, _>>()?;
    let tables: Vec<PathBuf> = tables
        .into_iter()
        .filter(|file| file.extension().is_some_and(|extension| extension == "sst"))
        .collect();
    match <[_; 1]>::try_from(tables) {
        Ok([only]) => Ok(only),
        Err(found) => Err(format!("{} table files", found.len()).into()),
    }
}

/// Requires that `outcome` is a permanent path error naming `failed`.
fn assert_refused_unopened(
    case: &str,
    outcome: Result<StoreObservation, CanonicalStoreError>,
    failed: &Path,
) -> TestResult {
    let error = outcome
        .err()
        .ok_or_else(|| format!("{case}: a special file must not be observed"))?;
    assert!(
        matches!(&error, CanonicalStoreError::PathUnavailable { path, source }
            if path == failed && source.kind() == std::io::ErrorKind::InvalidData),
        "{case}: {error:?}"
    );
    assert!(!error.is_transient_read_failure(), "{case}: {error:?}");
    Ok(())
}

#[test]
fn special_table_blob_and_identity_files_are_refused_before_the_open() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;

    // The table that holds the flushed header, replaced by a FIFO directly
    // or through a link, and the `.ldb` name the engine tries when that
    // table's `.sst` is missing.
    for (case, linked, leveldb_name) in [
        ("table", false, false),
        ("linked-table", true, false),
        ("leveldb-table", false, true),
    ] {
        let path = seeded_store(&temporary.path().join(case))?;
        let table = only_table(&path)?;
        std::fs::remove_file(&table)?;
        let special = if leveldb_name {
            table.with_extension("ldb")
        } else {
            table
        };
        if linked {
            let fifo = elsewhere.join(format!("{case}-fifo"));
            make_fifo(&fifo)?;
            symlink(&fifo, &special)?;
        } else {
            make_fifo(&special)?;
        }
        assert_refused_unopened(case, observe_bounded(&path)?, &special)?;
    }

    // A blob file, a directory named as a table, and `IDENTITY`, directly
    // or through a link, beside a valid store.
    for (case, name, kind) in [
        ("blob", "000999.blob", "fifo"),
        ("table-directory", "000999.sst", "directory"),
        ("identity", "IDENTITY", "fifo"),
        ("linked-identity", "IDENTITY", "linked-fifo"),
    ] {
        let path = seeded_store(&temporary.path().join(case))?;
        let special = path.join(name);
        if special.exists() {
            std::fs::remove_file(&special)?;
        }
        match kind {
            "directory" => std::fs::create_dir(&special)?,
            "linked-fifo" => {
                let fifo = elsewhere.join(format!("{case}-fifo"));
                make_fifo(&fifo)?;
                symlink(&fifo, &special)?;
            }
            _ => make_fifo(&special)?,
        }
        assert_refused_unopened(case, observe_bounded(&path)?, &special)?;
    }

    // Names the engine never opens are not checked.
    let path = seeded_store(&temporary.path().join("unrelated"))?;
    for unrelated in [
        "000999.sst.tmp",
        "99999999999999999999999.sst",
        "IDENTITY.bak",
        "x.blob",
    ] {
        make_fifo(&path.join(unrelated))?;
    }
    assert_eq!(observe_bounded(&path)??, baseline_header_observation()?);
    Ok(())
}

#[test]
fn linked_and_missing_tables_and_identity_keep_their_meaning() -> TestResult {
    use std::os::unix::fs::symlink;

    let temporary = TempDir::new()?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;

    // A table and `IDENTITY` moved elsewhere and linked back are read
    // through the links.
    let path = seeded_store(&temporary.path().join("linked"))?;
    for file in [only_table(&path)?, path.join("IDENTITY")] {
        let moved = elsewhere.join(file.file_name().ok_or("no file name")?);
        std::fs::rename(&file, &moved)?;
        symlink(&moved, &file)?;
    }
    assert_eq!(observe_bounded(&path)??, baseline_header_observation()?);

    // The engine does without a missing `IDENTITY` in a read-only open.
    let path = seeded_store(&temporary.path().join("no-identity"))?;
    std::fs::remove_file(path.join("IDENTITY"))?;
    assert_eq!(observe_bounded(&path)??, baseline_header_observation()?);

    // A link to a missing table the manifest names is left to the open.
    // The engine reports a table it cannot find while recovering as a
    // corrupt manifest, and with no manifest change around the open the
    // probe keeps that permanent error.
    let path = seeded_store(&temporary.path().join("dangling-table"))?;
    let table = only_table(&path)?;
    std::fs::remove_file(&table)?;
    symlink(temporary.path().join("missing"), &table)?;
    let error = observe_bounded(&path)?
        .err()
        .ok_or("a dangling table must not be observed")?;
    assert!(
        matches!(&error, CanonicalStoreError::RocksDbOperation { source, .. }
            if source.as_ref().contains(&*table.to_string_lossy())),
        "{error:?}"
    );
    assert!(!error.is_transient_read_failure(), "{error:?}");
    Ok(())
}

/// What a writer does while a read-only open is held between reading the
/// manifest and listing the write-ahead logs.
#[derive(Clone, Copy, Debug)]
enum WriterChange {
    /// Nothing.
    Idle,
    /// Flushes the `default` family, which deletes the log that held the
    /// journal, and closes.
    Flush,
    /// Closes and reopens, which recovers the log into a table, writes a new
    /// manifest, and deletes the log.
    Reopen,
    /// Flushes another family. The manifest grows, but the log that holds
    /// the journal stays.
    FlushOtherFamily,
}

/// Serves `IDENTITY` through a FIFO so a read-only open of the store can be
/// held at the point where the pinned engine reads it.
///
/// The engine reads `IDENTITY` after it has read the manifest and before it
/// lists the write-ahead logs to replay, so a reader held here has fixed its
/// manifest state and not yet chosen its logs. Once the reader holds the
/// FIFO open, a regular `IDENTITY` with the same contents replaces it, so a
/// writer that reopens the store, or a buffered retry of a direct-I/O open,
/// reads that file instead.
struct HeldIdentity {
    path: PathBuf,
    identity: Vec<u8>,
    held: std::sync::mpsc::Receiver<()>,
    release: Option<std::sync::mpsc::Sender<()>>,
    server: Option<std::thread::JoinHandle<std::io::Result<()>>>,
}

impl HeldIdentity {
    /// Replaces the store's `IDENTITY` with a FIFO that serves its contents
    /// to the first reader once released.
    fn install(path: &Path) -> TestResult<Self> {
        use std::io::Write;

        let fifo = path.join("IDENTITY");
        let identity = std::fs::read(&fifo)?;
        std::fs::remove_file(&fifo)?;
        make_fifo(&fifo)?;
        let (held_sender, held) = std::sync::mpsc::channel();
        let (release, release_receiver) = std::sync::mpsc::channel::<()>();
        let contents = identity.clone();
        let server = std::thread::spawn(move || -> std::io::Result<()> {
            // Opening a FIFO to write blocks until a reader opens it.
            let mut writer = std::fs::OpenOptions::new().write(true).open(&fifo)?;
            if held_sender.send(()).is_err() || release_receiver.recv().is_err() {
                return Ok(());
            }
            writer.write_all(&contents)
        });
        Ok(Self {
            path: path.to_path_buf(),
            identity,
            held,
            release: Some(release),
            server: Some(server),
        })
    }

    /// Waits up to ten seconds for a reader to open `IDENTITY`, then puts the
    /// regular file back.
    fn wait_held(&self) -> TestResult {
        self.held
            .recv_timeout(std::time::Duration::from_secs(10))
            .map_err(|_| "the read-only open never reached IDENTITY")?;
        let identity = self.path.join("IDENTITY");
        std::fs::remove_file(&identity)?;
        std::fs::write(&identity, &self.identity)?;
        Ok(())
    }

    /// Lets the held reader read `IDENTITY` and finish its open.
    fn release(&self) -> TestResult {
        self.release
            .as_ref()
            .ok_or("already released")?
            .send(())
            .map_err(|_| "the IDENTITY server stopped".into())
    }

    /// Stops the server, waking it first if no reader ever came.
    fn stop(mut self) -> TestResult {
        use std::os::unix::fs::FileTypeExt;

        use rustix::fs::{Mode, OFlags, open};

        drop(self.release.take());
        let fifo = self.path.join("IDENTITY");
        // A nonblocking reader opens at once and wakes a server still
        // waiting for one.
        let wake = match std::fs::symlink_metadata(&fifo) {
            Ok(metadata) if metadata.file_type().is_fifo() => Some(open(
                &fifo,
                OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            )?),
            _ => None,
        };
        let outcome = self
            .server
            .take()
            .ok_or("server already stopped")?
            .join()
            .map_err(|_| "the IDENTITY server panicked")?;
        drop(wake);
        if !std::fs::symlink_metadata(&fifo)?.is_file() {
            std::fs::remove_file(&fifo)?;
            std::fs::write(&fifo, &self.identity)?;
        }
        Ok(outcome?)
    }
}

/// Applies `change` while a read-only open is held between its manifest
/// read and its log listing.
///
/// The store's header is flushed and its journal is only in a live writer's
/// log when the open starts.
///
/// `open` runs on its own thread with the store path and the manifest
/// identity read before it starts, and its result is awaited for at most ten
/// seconds. Returns that result and whether the log that held the journal
/// still exists when the open resumes.
fn change_during_open<T: Send + 'static>(
    path: &Path,
    change: WriterChange,
    open: impl FnOnce(PathBuf, ManifestIdentity) -> T + Send + 'static,
) -> TestResult<(T, bool)> {
    let writer = seed(
        path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    writer.put(MIGRATION_JOURNAL_KEY, encode_journal(journal(1, 2, 1)?))?;
    let (journal_log, _, _) = log_holding(path, b"ZNDRMJNL")?;
    let held = HeldIdentity::install(path)?;
    let before = ManifestIdentity::read(path)?;
    let (sender, receiver) = std::sync::mpsc::channel();
    let probe_path = path.to_path_buf();
    std::thread::spawn(move || {
        // The receiver is gone only when the test already failed.
        let _ignored = sender.send(open(probe_path, before));
    });
    let applied = held.wait_held().and_then(|()| {
        match change {
            WriterChange::Idle => drop(writer),
            WriterChange::Flush => {
                writer.flush()?;
                // Closing waits for the flush job to delete obsolete logs.
                drop(writer);
            }
            WriterChange::Reopen => {
                drop(writer);
                drop(seed_unflushed(path, &CANONICAL_DATA_COLUMN_FAMILIES, &[])?);
            }
            WriterChange::FlushOtherFamily => {
                let family = CANONICAL_DATA_COLUMN_FAMILIES
                    .first()
                    .ok_or("no data family")?;
                {
                    let handle = writer.cf_handle(family).ok_or("data family missing")?;
                    writer.put_cf(&handle, b"other-family", [1])?;
                    writer.flush_cf(&handle)?;
                }
                drop(writer);
            }
        }
        held.release()
    });
    let outcome = applied.and_then(|()| {
        receiver
            .recv_timeout(std::time::Duration::from_secs(10))
            .map_err(|_| "the held read-only open never finished".into())
    });
    held.stop()?;
    Ok((outcome?, journal_log.exists()))
}

/// Whether the store's header and journal keys are present, read through
/// the probe's bounded read-only open with no manifest check around it.
fn unchecked_header_and_journal(path: &Path) -> Result<(bool, bool), rust_rocksdb::Error> {
    let probe = crate::open_bounded_rocksdb_read_only_probe(
        path,
        &[rust_rocksdb::DEFAULT_COLUMN_FAMILY_NAME],
        crate::RocksDbOpenResources::for_schema_inspection(
            crate::RocksDbResourceBudget::read_only_probe_defaults(),
        ),
    )?;
    Ok((
        probe.db.get_pinned(STORE_HEADER_KEY)?.is_some(),
        probe.db.get_pinned(MIGRATION_JOURNAL_KEY)?.is_some(),
    ))
}

/// The open itself loses the journal when a writer deletes its log between
/// the manifest read and the log listing, so this is the boundary the
/// manifest check has to cover.
#[test]
fn an_unchecked_open_loses_a_journal_whose_log_is_deleted_mid_open() -> TestResult {
    let temporary = TempDir::new()?;
    for (change, journal_kept) in [
        (WriterChange::Idle, true),
        (WriterChange::Flush, false),
        (WriterChange::Reopen, false),
        (WriterChange::FlushOtherFamily, true),
    ] {
        let path = temporary.path().join(format!("{change:?}"));
        let (seen, log_kept) =
            change_during_open(&path, change, |path, _| unchecked_header_and_journal(&path))?;
        assert_eq!(log_kept, journal_kept, "{change:?}: log");
        assert_eq!(
            seen?,
            (true, journal_kept),
            "{change:?}: header and journal"
        );
    }
    Ok(())
}

/// The probe turns every manifest change during its open into a retryable
/// error, never an observation, and observes the journal when nothing
/// changed.
#[test]
fn a_manifest_change_during_the_open_is_retried_never_observed() -> TestResult {
    let temporary = TempDir::new()?;
    let with_journal =
        baseline_header_observation()?.with_journal(JournalState::Recorded(journal(1, 2, 1)?));
    for change in [
        WriterChange::Idle,
        WriterChange::Flush,
        WriterChange::Reopen,
        WriterChange::FlushOtherFamily,
    ] {
        let path = temporary.path().join(format!("{change:?}"));
        let (outcome, _) = change_during_open(&path, change, |path, before| {
            observe_rocksdb_store(&path, Some(before))
        })?;
        if matches!(change, WriterChange::Idle) {
            assert_eq!(outcome?, with_journal, "{change:?}");
            continue;
        }
        let error = outcome
            .err()
            .ok_or_else(|| format!("{change:?}: a changed manifest must not be observed"))?;
        assert!(
            matches!(&error, CanonicalStoreError::ChangedDuringOpen { path: changed }
                if changed == &path),
            "{change:?}: {error:?}"
        );
        assert!(error.is_transient_read_failure(), "{change:?}: {error:?}");
        // A retry once the writer is quiet observes the journal from its
        // table or its log.
        assert_eq!(observe_unchanged(&path)?, with_journal, "{change:?}: retry");
    }
    Ok(())
}

/// A directory that had no `CURRENT` before the open is never observed,
/// even if a writer completes it while the open runs.
#[test]
fn an_open_without_a_manifest_before_it_is_retried() -> TestResult {
    let temporary = TempDir::new()?;
    let path = seeded_store(&temporary.path().join("canonical"))?;
    let error = observe_rocksdb_store(&path, None)
        .err()
        .ok_or("an open with no prior manifest must not be observed")?;
    assert!(
        matches!(error, CanonicalStoreError::ChangedDuringOpen { .. }),
        "{error:?}"
    );
    assert!(error.is_transient_read_failure(), "{error:?}");
    Ok(())
}

/// A failed open whose manifest recheck fails permanently returns the
/// recheck's error, not the engine's retryable one.
///
/// `CURRENT` pads the name of a manifest that does not exist with zeros past
/// the longest manifest name. The engine accepts the padded number and fails
/// to find the file, which is retryable; the recheck refuses the length,
/// which is permanent.
#[test]
fn a_permanent_recheck_after_a_failed_open_is_not_retried() -> TestResult {
    let temporary = TempDir::new()?;
    let path = seeded_store(&temporary.path().join("canonical"))?;
    let before = ManifestIdentity::read(&path)?;
    let current = path.join("CURRENT");
    std::fs::write(&current, format!("MANIFEST-{}999\n", "0".repeat(32)))?;
    let engine_error = unchecked_header_and_journal(&path)
        .err()
        .ok_or("the open must fail without the manifest")?;
    assert!(
        is_transient_rocksdb_status(&engine_error.kind(), engine_error.as_ref()),
        "{engine_error}"
    );
    let error = observe_rocksdb_store(&path, Some(before))
        .err()
        .ok_or("a store whose open failed must not be observed")?;
    assert!(
        matches!(&error, CanonicalStoreError::PathUnavailable { path: failed, source }
            if failed == &current && source.kind() == std::io::ErrorKind::InvalidData),
        "{error:?}"
    );
    assert!(!error.is_transient_read_failure(), "{error:?}");
    Ok(())
}

/// A churning writer never makes the probe report its journal absent.
///
/// The writer keeps rewriting the journal into its log and flushing, and so
/// keeps deleting logs and compacting tables. Each probe observes the
/// journal or fails with a retryable error.
#[test]
fn a_churning_writer_never_hides_a_journal() -> TestResult {
    const PROBES: usize = 64;

    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let writer = seed(
        &path,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_HEADER_KEY, canonical_header(1, 1)?)],
    )?;
    let encoded = encode_journal(journal(1, 2, 1)?);
    writer.put(MIGRATION_JOURNAL_KEY, &encoded)?;
    let with_journal =
        baseline_header_observation()?.with_journal(JournalState::Recorded(journal(1, 2, 1)?));
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer_stop = std::sync::Arc::clone(&stop);
    let churn = std::thread::spawn(move || -> Result<u64, rust_rocksdb::Error> {
        let mut rounds = 0_u64;
        while !writer_stop.load(std::sync::atomic::Ordering::SeqCst) {
            writer.put(MIGRATION_JOURNAL_KEY, &encoded)?;
            writer.put(rounds.to_be_bytes(), [9_u8; 256])?;
            writer.flush()?;
            rounds += 1;
        }
        Ok(rounds)
    });
    let mut observed = 0_usize;
    let mut retried = 0_usize;
    for probe in 0..PROBES {
        match RocksDbCanonicalStore::observe_schema(&path) {
            Ok(observation) => {
                assert_eq!(observation, with_journal, "probe {probe}");
                observed += 1;
            }
            Err(error) => {
                assert!(
                    error.is_transient_read_failure(),
                    "probe {probe}: {error:?}"
                );
                retried += 1;
            }
        }
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let rounds = churn.join().map_err(|_| "the writer panicked")??;
    assert_eq!(observed + retried, PROBES);
    assert!(rounds > 0, "the writer never flushed");
    assert_eq!(observe_unchanged(&path)?, with_journal);
    Ok(())
}

/// How a test writer records its write-ahead logs.
#[derive(Clone, Copy, Debug)]
enum LogTracking {
    /// The `RocksDB` default, which every Zinder writer uses.
    Untracked,
    /// Each new log records its predecessor (`track_and_verify_wals`).
    Predecessor,
    /// The manifest records each synced, closed log
    /// (`track_and_verify_wals_in_manifest`).
    Manifest,
}

/// Opens a canonical writer at `path` that records its logs as `tracking`
/// says.
fn tracking_writer(path: &Path, tracking: LogTracking) -> TestResult<DB> {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    options.set_track_and_verify_wals(matches!(tracking, LogTracking::Predecessor));
    options.set_track_and_verify_wals_in_manifest(matches!(tracking, LogTracking::Manifest));
    Ok(DB::open_cf(&options, path, CANONICAL_DATA_COLUMN_FAMILIES)?)
}

fn synced_write() -> rust_rocksdb::WriteOptions {
    let mut write_options = rust_rocksdb::WriteOptions::default();
    write_options.set_sync(true);
    write_options
}

/// Flushes a record into one data family, which switches the writer to a new
/// write-ahead log while the `default` family's unflushed records keep the
/// previous one.
fn switch_log(writer: &DB) -> TestResult {
    let family = writer
        .cf_handle(CANONICAL_DATA_COLUMN_FAMILIES[0])
        .ok_or("data family")?;
    writer.put_cf(&family, b"switch", [1])?;
    writer.flush_cf(&family)?;
    Ok(())
}

/// The numbered write-ahead logs directly under `path`, oldest first.
fn write_ahead_logs(path: &Path) -> TestResult<Vec<PathBuf>> {
    let mut logs = Vec::new();
    for entry in std::fs::read_dir(path)? {
        let log = entry?.path();
        let numbered = log
            .file_name()
            .and_then(std::ffi::OsStr::to_str)
            .and_then(|name| name.strip_suffix(".log"))
            .is_some_and(|number| number.bytes().all(|byte| byte.is_ascii_digit()));
        if numbered {
            logs.push(log);
        }
    }
    logs.sort();
    Ok(logs)
}

/// Requires that the journal's only copy is in one write-ahead log, never in
/// a table file, and that the intact store is observed with it.
fn assert_journal_only_logged(path: &Path) -> TestResult {
    log_holding(path, b"ZNDRMJNL")?;
    for entry in std::fs::read_dir(path)? {
        let file = entry?.path();
        if file.extension().is_some_and(|extension| extension == "sst") {
            let contents = std::fs::read(&file)?;
            assert!(
                !contents.windows(8).any(|window| window == b"ZNDRMJNL"),
                "{} holds the journal",
                file.display()
            );
        }
    }
    assert_eq!(
        observe_unchanged(path)?,
        baseline_header_observation()?.with_journal(JournalState::Recorded(journal(1, 2, 1)?))
    );
    Ok(())
}

/// Seeds a closed store whose header is flushed and whose journal, written
/// with a synced write, is only in its write-ahead log.
fn seed_synced_logged_journal(path: &Path, tracking: LogTracking) -> TestResult {
    let writer = tracking_writer(path, tracking)?;
    writer.put(STORE_HEADER_KEY, canonical_header(1, 1)?)?;
    writer.flush()?;
    writer.put_opt(
        MIGRATION_JOURNAL_KEY,
        encode_journal(journal(1, 2, 1)?),
        &synced_write(),
    )?;
    drop(writer);
    assert_journal_only_logged(path)
}

/// Requires that observing `path` fails as permanent `RocksDB` corruption
/// whose status contains `reason`.
fn assert_lost_log_refused(case: &str, path: &Path, reason: &str) -> TestResult {
    let error = observe_failure(path)?;
    assert!(
        matches!(&error, CanonicalStoreError::RocksDbOperation { source, .. }
            if source.kind() == rust_rocksdb::ErrorKind::Corruption
                && source.as_ref().contains(reason)),
        "{case}: {error:?}"
    );
    assert!(!error.is_transient_read_failure(), "{case}: {error:?}");
    Ok(())
}

#[test]
fn losing_every_write_ahead_log_fails_closed() -> TestResult {
    let temporary = TempDir::new()?;
    for tracking in [
        LogTracking::Untracked,
        LogTracking::Predecessor,
        LogTracking::Manifest,
    ] {
        let path = temporary.path().join(format!("{tracking:?}"));
        seed_synced_logged_journal(&path, tracking)?;
        for log in write_ahead_logs(&path)? {
            std::fs::remove_file(log)?;
        }
        // Without the check, the open replays nothing and reports the
        // flushed header with no journal, which admission would open.
        assert_lost_log_refused(
            &format!("{tracking:?}"),
            &path,
            "Opening an existing DB with no WAL files",
        )?;
    }
    Ok(())
}

/// Seeds a closed store whose journal is in an older write-ahead log that a
/// newer log succeeds, and returns the journal's log.
fn seed_journal_log_with_successor(path: &Path, tracking: LogTracking) -> TestResult<PathBuf> {
    let writer = tracking_writer(path, tracking)?;
    writer.put(STORE_HEADER_KEY, canonical_header(1, 1)?)?;
    writer.flush()?;
    writer.put_opt(
        MIGRATION_JOURNAL_KEY,
        encode_journal(journal(1, 2, 1)?),
        &synced_write(),
    )?;
    switch_log(&writer)?;
    writer.put_opt(b"after-journal", [5_u8; 32], &synced_write())?;
    drop(writer);
    assert_journal_only_logged(path)?;
    let logs = write_ahead_logs(path)?;
    let (journal_log, ..) = log_holding(path, b"ZNDRMJNL")?;
    assert_eq!(logs.len(), 2, "{logs:?}");
    assert_eq!(logs.first(), Some(&journal_log), "{logs:?}");
    Ok(journal_log)
}

#[test]
fn a_lost_log_a_writer_recorded_fails_closed() -> TestResult {
    let temporary = TempDir::new()?;
    for (tracking, reason) in [
        (LogTracking::Predecessor, "Missing WAL of log number"),
        (LogTracking::Manifest, "Missing WAL with log number"),
    ] {
        let path = temporary.path().join(format!("{tracking:?}"));
        let journal_log = seed_journal_log_with_successor(&path, tracking)?;
        std::fs::remove_file(journal_log)?;
        assert_lost_log_refused(&format!("{tracking:?}"), &path, reason)?;
    }
    Ok(())
}

#[test]
fn a_lost_log_no_writer_recorded_is_not_detected() -> TestResult {
    let temporary = TempDir::new()?;
    let without_journal = baseline_header_observation()?;

    // An untracked writer records nothing a successor log or the manifest
    // could check, so the remaining log reads as a complete store.
    let path = temporary.path().join("untracked-with-successor");
    let journal_log = seed_journal_log_with_successor(&path, LogTracking::Untracked)?;
    std::fs::remove_file(journal_log)?;
    assert_eq!(observe_unchanged(&path)?, without_journal);

    // Nothing records the newest log but the log itself, whatever the
    // writer tracks, so losing it while an older log remains is not seen.
    for tracking in [
        LogTracking::Untracked,
        LogTracking::Predecessor,
        LogTracking::Manifest,
    ] {
        let path = temporary.path().join(format!("newest-{tracking:?}"));
        let writer = tracking_writer(&path, tracking)?;
        writer.put(STORE_HEADER_KEY, canonical_header(1, 1)?)?;
        writer.flush()?;
        writer.put_opt(b"before-journal", [4_u8; 32], &synced_write())?;
        switch_log(&writer)?;
        writer.put_opt(
            MIGRATION_JOURNAL_KEY,
            encode_journal(journal(1, 2, 1)?),
            &synced_write(),
        )?;
        drop(writer);
        assert_journal_only_logged(&path)?;
        let (journal_log, ..) = log_holding(&path, b"ZNDRMJNL")?;
        assert_eq!(write_ahead_logs(&path)?.last(), Some(&journal_log));
        std::fs::remove_file(journal_log)?;
        assert_eq!(observe_unchanged(&path)?, without_journal, "{tracking:?}");
    }
    Ok(())
}

#[test]
fn closed_tracked_and_checkpointed_stores_keep_a_log_and_are_observed() -> TestResult {
    let temporary = TempDir::new()?;
    let with_journal =
        baseline_header_observation()?.with_journal(JournalState::Recorded(journal(1, 2, 1)?));

    // A writer that never wrote, and one reopened and fully flushed, still
    // leave their current log.
    let path = temporary.path().join("unwritten");
    drop(tracking_writer(&path, LogTracking::Untracked)?);
    assert_eq!(
        observe_unchanged(&path)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    let path = seeded_store(&temporary.path().join("reopened"))?;
    for _ in 0..2 {
        let writer = tracking_writer(&path, LogTracking::Untracked)?;
        for family in CANONICAL_DATA_COLUMN_FAMILIES {
            writer.flush_cf(&writer.cf_handle(family).ok_or("family")?)?;
        }
    }
    assert_ne!(write_ahead_logs(&path)?, Vec::<PathBuf>::new());
    assert_eq!(observe_unchanged(&path)?, baseline_header_observation()?);

    // A tracking writer's intact store is observed, including one whose
    // manifest records its logs, which a read-only open without that check
    // cannot recover.
    for tracking in [LogTracking::Predecessor, LogTracking::Manifest] {
        let path = temporary.path().join(format!("intact-{tracking:?}"));
        seed_journal_log_with_successor(&path, tracking)?;
    }

    // A checkpoint of a live writer, flushed or not, keeps a log.
    let source = temporary.path().join("source");
    let writer = tracking_writer(&source, LogTracking::Untracked)?;
    writer.put(STORE_HEADER_KEY, canonical_header(1, 1)?)?;
    writer.flush()?;
    writer.put_opt(
        MIGRATION_JOURNAL_KEY,
        encode_journal(journal(1, 2, 1)?),
        &synced_write(),
    )?;
    let checkpoint = rust_rocksdb::checkpoint::Checkpoint::new(&writer)?;
    let flushed = temporary.path().join("flushed-checkpoint");
    checkpoint.create_checkpoint(&flushed)?;
    let unflushed = temporary.path().join("unflushed-checkpoint");
    checkpoint.create_checkpoint_with_log_size(&unflushed, u64::MAX)?;
    for path in [&flushed, &unflushed] {
        assert_ne!(
            write_ahead_logs(path)?,
            Vec::<PathBuf>::new(),
            "{}",
            path.display()
        );
        assert_eq!(observe_unchanged(path)?, with_journal, "{}", path.display());
    }
    Ok(())
}

/// Observes `path` and returns the observation with how many explicit
/// `RocksDB` column-family listings this thread made, the bounded open's
/// included. The open's own manifest reads are not counted.
fn observe_counting(path: &Path) -> TestResult<(StoreObservation, u64)> {
    let before = column_family_listings();
    let observation = observe_unchanged(path)?;
    Ok((observation, column_family_listings() - before))
}

/// A schema observation opens the store without an explicit family listing,
/// for the store's own identity and a foreign one alike, while the inventory
/// makes exactly one, after its `CURRENT` guard.
///
/// The counter tracks those listings only, not the manifest reads or
/// allocations of the open itself.
#[test]
fn canonical_observation_lists_no_family_and_the_inventory_lists_once() -> TestResult {
    let temporary = TempDir::new()?;
    let headed = seeded_store(&temporary.path().join("headed"))?;
    assert_eq!(
        observe_counting(&headed)?,
        (baseline_header_observation()?, 0)
    );
    let zero_x = temporary.path().join("zero-x");
    seed_closed(
        &zero_x,
        &CANONICAL_DATA_COLUMN_FAMILIES,
        &[(STORE_CONTROL_KEY, zero_x_control(3))],
    )?;
    assert_eq!(
        observe_counting(&zero_x)?,
        (StoreObservation::new(StoreContents::PreBaseline), 0)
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
            (
                STORE_READINESS_KEY,
                DerivedStoreReadiness::Ready.encode().to_vec(),
            ),
            missing_header.with_rebuild(RebuildState::Unreadable),
        ),
    ] {
        let path = temporary.path().join(case);
        seed_closed(&path, &CANONICAL_DATA_COLUMN_FAMILIES, &[record])?;
        assert_eq!(observe_counting(&path)?, (expected, 0), "{case}");
    }
    // A foreign store with many families of its own is observed by its
    // header without an explicit family listing.
    let foreign_families: Vec<String> = (0..64).map(|family| format!("wallet_{family}")).collect();
    let foreign_family_names: Vec<&str> = foreign_families.iter().map(String::as_str).collect();
    let foreign = temporary.path().join("foreign");
    let wallet_header = header(StoreIdentity::Wallet, NETWORK, 1, 1)?;
    seed_closed(
        &foreign,
        &foreign_family_names,
        &[(STORE_HEADER_KEY, wallet_header.encode())],
    )?;
    assert_eq!(
        observe_counting(&foreign)?,
        (
            StoreObservation::new(StoreContents::Header(wallet_header)),
            0
        )
    );
    let unrecognized = temporary.path().join("unrecognized");
    seed_closed(&unrecognized, &foreign_family_names, &[])?;
    assert_eq!(
        observe_counting(&unrecognized)?,
        (StoreObservation::new(StoreContents::Unrecognized), 0)
    );

    let before = column_family_listings();
    let inventory = RocksDbCanonicalStore::admitted_inventory(&headed, baseline_admission()?)?;
    assert_eq!(column_family_listings() - before, 1);
    assert_eq!(inventory.preserved(), Vec::<String>::new());
    // A guard refusal stops before the listing.
    let refused = seeded_store(&temporary.path().join("refused"))?;
    std::fs::remove_file(refused.join("CURRENT"))?;
    std::os::unix::fs::symlink(temporary.path().join("gone"), refused.join("CURRENT"))?;
    let before = column_family_listings();
    let error = RocksDbCanonicalStore::admitted_inventory(&refused, baseline_admission()?)
        .err()
        .ok_or("a dangling CURRENT must not be listed")?;
    assert!(error.is_transient_read_failure(), "{error:?}");
    assert_eq!(column_family_listings() - before, 0);
    Ok(())
}

/// A store moved away after its manifest is read is retried, never
/// observed, and nothing is created where it was.
#[test]
fn a_store_moved_after_its_manifest_is_read_is_retried_and_never_recreated() -> TestResult {
    let temporary = TempDir::new()?;
    let path = seeded_store(&temporary.path().join("canonical"))?;
    let moved = temporary.path().join("moved");
    let before = ManifestIdentity::read(&path)?;
    let files = snapshot(&path)?;
    std::fs::rename(&path, &moved)?;
    let error = observe_rocksdb_store(&path, Some(before))
        .err()
        .ok_or("a moved store must not be observed")?;
    assert!(
        matches!(&error, CanonicalStoreError::ChangedDuringOpen { path: changed } if changed == &path),
        "{error:?}"
    );
    assert!(error.is_transient_read_failure(), "{error:?}");
    assert!(!path.exists(), "the probe recreated the moved store");
    assert_eq!(
        snapshot(&moved)?,
        files,
        "the probe changed the moved store"
    );
    Ok(())
}
