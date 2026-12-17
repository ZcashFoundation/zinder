//! Shared schema probe behavior on targets without Unix file identity.
//!
//! The observation refuses a `RocksDB` directory whose `CURRENT` is a
//! regular file before `RocksDB` reads it, and classifies every other
//! location as it does on Unix. The direct listing and open refuse any
//! `CURRENT` that resolves to an entry, a directory included, before they
//! list anything.

use std::{io, path::Path};

use rust_rocksdb::{DB, Options};
use tempfile::TempDir;

use super::{
    RocksDbSchemaLayout, RocksDbSchemaProbe, RocksDbSchemaProbeError, observe_rocksdb_schema,
    rocksdb_column_families,
};
use crate::{
    kv::column_family_listings,
    schema_admission::{StoreContents, StoreIdentity, StoreObservation},
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// A layout that recognizes nothing; no test here reaches recognition.
const LAYOUT: RocksDbSchemaLayout = RocksDbSchemaLayout {
    identity: StoreIdentity::Wallet,
    pre_baseline_families: &[],
    pre_baseline_reads: &[],
    recognize_pre_baseline: recognize_nothing,
};

#[expect(
    clippy::unnecessary_wraps,
    reason = "a layout's recognizer has the fallible signature"
)]
const fn recognize_nothing(_probe: &RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError> {
    Ok(false)
}

fn seed_closed(path: &Path) -> TestResult {
    let mut options = Options::default();
    options.create_if_missing(true);
    let db = DB::open(&options, path)?;
    db.put(b"key", b"record")?;
    db.flush()?;
    drop(db);
    Ok(())
}

fn file_names(path: &Path) -> TestResult<Vec<String>> {
    let mut names = std::fs::read_dir(path)?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect::<io::Result<Vec<_>>>()?;
    names.sort_unstable();
    Ok(names)
}

/// Requires the permanent refusal naming `CURRENT`.
fn require_unsupported<T: std::fmt::Debug>(
    outcome: Result<T, RocksDbSchemaProbeError>,
) -> TestResult {
    let error = match outcome {
        Err(error) => error,
        Ok(found) => return Err(format!("expected a refusal, found {found:?}").into()),
    };
    assert!(
        matches!(&error, RocksDbSchemaProbeError::PathUnavailable { path, source }
            if path.ends_with("CURRENT") && source.kind() == io::ErrorKind::Unsupported),
        "{error:?}"
    );
    assert!(!error.is_transient_read_failure(), "{error:?}");
    Ok(())
}

#[test]
fn locations_without_a_rocksdb_store_are_observed() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("store");
    assert_eq!(
        observe_rocksdb_schema(&path, &LAYOUT)?,
        StoreObservation::new(StoreContents::Empty)
    );
    std::fs::create_dir(&path)?;
    assert_eq!(
        observe_rocksdb_schema(&path, &LAYOUT)?,
        StoreObservation::new(StoreContents::Empty)
    );
    std::fs::write(path.join("server.ldb"), b"")?;
    assert_eq!(
        observe_rocksdb_schema(&path, &LAYOUT)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    Ok(())
}

/// Runs `entry` and returns its outcome with how many explicit column-family
/// listings it made.
fn counting<T>(entry: impl FnOnce() -> T) -> (T, u64) {
    let before = column_family_listings();
    let outcome = entry();
    (outcome, column_family_listings() - before)
}

/// Requires the direct listing and the direct open of `path` to refuse its
/// `CURRENT` as unsupported without listing anything or changing the
/// directory.
fn require_direct_entries_unsupported(path: &Path) -> TestResult {
    let before = file_names(path)?;
    let (listed, listings) = counting(|| rocksdb_column_families(path));
    require_unsupported(listed)?;
    assert_eq!(listings, 0, "the refused listing listed families");
    let (opened, listings) = counting(|| RocksDbSchemaProbe::open(path, &[]).map(|_| ()));
    require_unsupported(opened)?;
    assert_eq!(listings, 0, "the refused open listed families");
    assert_eq!(
        file_names(path)?,
        before,
        "a refused entry point changed the directory"
    );
    Ok(())
}

#[test]
fn every_entry_point_refuses_a_rocksdb_store_before_the_engine() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("store");
    seed_closed(&path)?;
    let before = file_names(&path)?;
    let (observed, listings) = counting(|| observe_rocksdb_schema(&path, &LAYOUT));
    require_unsupported(observed)?;
    assert_eq!(listings, 0, "the refused observation listed families");
    require_direct_entries_unsupported(&path)?;
    assert_eq!(
        file_names(&path)?,
        before,
        "a refused entry point changed the store"
    );
    Ok(())
}

/// A `CURRENT` directory keeps the observation's classification, as on Unix,
/// while the direct listing and open refuse it as they refuse a regular one.
#[test]
fn a_current_directory_is_classified_by_the_observation_and_refused_by_direct_entries() -> TestResult
{
    let temporary = TempDir::new()?;

    let alone = temporary.path().join("alone");
    std::fs::create_dir_all(alone.join("CURRENT"))?;
    let (observed, listings) = counting(|| observe_rocksdb_schema(&alone, &LAYOUT));
    assert_eq!(
        observed?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    assert_eq!(listings, 0);
    require_direct_entries_unsupported(&alone)?;

    let beside_numbered = temporary.path().join("beside-numbered");
    std::fs::create_dir_all(beside_numbered.join("CURRENT"))?;
    std::fs::write(beside_numbered.join("000005.sst"), b"")?;
    let (observed, listings) = counting(|| observe_rocksdb_schema(&beside_numbered, &LAYOUT));
    match observed {
        Err(RocksDbSchemaProbeError::PathUnavailable { path, source })
            if path.ends_with("CURRENT") && source.kind() == io::ErrorKind::InvalidData => {}
        other => return Err(format!("expected invalid data, found {other:?}").into()),
    }
    assert_eq!(listings, 0);
    require_direct_entries_unsupported(&beside_numbered)?;
    Ok(())
}

/// A store path that is not a directory fails the lookup of its `CURRENT`
/// before the direct listing or open lists anything.
#[test]
fn a_store_path_that_is_a_file_is_refused_before_any_listing() -> TestResult {
    let temporary = TempDir::new()?;
    let file = temporary.path().join("file");
    std::fs::write(&file, b"not a directory")?;
    let (listed, listings) = counting(|| rocksdb_column_families(&file));
    assert!(
        matches!(&listed, Err(RocksDbSchemaProbeError::PathUnavailable { path, .. })
            if path.ends_with("CURRENT")),
        "{listed:?}"
    );
    assert_eq!(listings, 0);
    let (opened, listings) = counting(|| RocksDbSchemaProbe::open(&file, &[]).map(|_| ()));
    assert!(
        matches!(&opened, Err(RocksDbSchemaProbeError::PathUnavailable { path, .. })
            if path.ends_with("CURRENT")),
        "{opened:?}"
    );
    assert_eq!(listings, 0);
    Ok(())
}

#[test]
fn a_numbered_table_without_current_is_a_read_error() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("store");
    std::fs::create_dir(&path)?;
    std::fs::write(path.join("000005.ldb"), b"")?;
    match observe_rocksdb_schema(&path, &LAYOUT) {
        Err(error @ RocksDbSchemaProbeError::RocksDb { .. }) => {
            assert!(format!("{error:?}").contains("CURRENT"), "{error:?}");
            Ok(())
        }
        other => Err(format!("expected a RocksDB error, found {other:?}").into()),
    }
}
