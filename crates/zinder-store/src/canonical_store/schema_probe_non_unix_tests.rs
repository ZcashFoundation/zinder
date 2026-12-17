//! Schema probe behavior on targets without Unix file identity.

use std::{io, path::Path};

use rust_rocksdb::{DB, Options};
use tempfile::TempDir;

use super::{CanonicalStoreError, RocksDbCanonicalStore};
use crate::{
    kv::column_family_listings,
    schema_admission::{
        AdmissionContext, AdmissionRole, AdmittedSchema, Disposition, SchemaVersion, StoreContents,
        StoreHeader, StoreIdentity, StoreObservation,
    },
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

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

#[test]
fn locations_without_a_rocksdb_store_are_observed() -> TestResult {
    let temporary = TempDir::new()?;
    let missing = temporary.path().join("canonical");
    assert_eq!(
        RocksDbCanonicalStore::observe_schema(&missing)?,
        StoreObservation::new(StoreContents::Empty)
    );
    std::fs::create_dir(&missing)?;
    assert_eq!(
        RocksDbCanonicalStore::observe_schema(&missing)?,
        StoreObservation::new(StoreContents::Empty)
    );
    std::fs::write(missing.join("server.ldb"), b"")?;
    assert_eq!(
        RocksDbCanonicalStore::observe_schema(&missing)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    Ok(())
}

#[test]
fn a_rocksdb_store_is_refused_as_unsupported_before_the_open() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    seed_closed(&path)?;
    let before = file_names(&path)?;
    let error = match RocksDbCanonicalStore::observe_schema(&path) {
        Err(error) => error,
        Ok(observation) => return Err(format!("observed {observation:?}").into()),
    };
    assert!(
        matches!(&error, CanonicalStoreError::PathUnavailable { path, source }
            if path.ends_with("CURRENT") && source.kind() == io::ErrorKind::Unsupported),
        "{error:?}"
    );
    assert!(!error.is_transient_read_failure(), "{error:?}");
    assert_eq!(
        file_names(&path)?,
        before,
        "the refused probe changed the store"
    );
    Ok(())
}

#[test]
fn a_numbered_table_without_current_is_a_read_error() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    std::fs::create_dir(&path)?;
    std::fs::write(path.join("000005.ldb"), b"")?;
    match RocksDbCanonicalStore::observe_schema(&path) {
        Err(error @ CanonicalStoreError::RocksDbOperation { .. }) => {
            assert!(format!("{error:?}").contains("CURRENT"), "{error:?}");
            Ok(())
        }
        other => Err(format!("expected a RocksDB error, found {other:?}").into()),
    }
}

fn baseline_admission() -> TestResult<AdmittedSchema> {
    let header = StoreHeader::new(
        StoreIdentity::Canonical,
        zinder_core::Network::ZcashRegtest,
        SchemaVersion::BASELINE,
        SchemaVersion::BASELINE,
    )
    .ok_or("a baseline header")?;
    let Disposition::Open(admitted) = AdmissionContext::new(
        RocksDbCanonicalStore::schema_support(),
        zinder_core::Network::ZcashRegtest,
    )
    .assess(StoreObservation::new(StoreContents::Header(header)))
    .disposition(AdmissionRole::Reader) else {
        return Err("a baseline header must open".into());
    };
    Ok(admitted)
}

/// Asserts the inventory of `path` is refused as unsupported at `CURRENT`
/// without an explicit family listing.
fn assert_inventory_refused_before_listing(path: &Path) -> TestResult {
    let before = column_family_listings();
    let error = match RocksDbCanonicalStore::admitted_inventory(path, baseline_admission()?) {
        Err(error) => error,
        Ok(inventory) => return Err(format!("listed {inventory:?}").into()),
    };
    assert_eq!(
        column_family_listings() - before,
        0,
        "the refused inventory listed the families"
    );
    assert!(
        matches!(&error, CanonicalStoreError::PathUnavailable { path, source }
            if path.ends_with("CURRENT") && source.kind() == io::ErrorKind::Unsupported),
        "{error:?}"
    );
    assert!(!error.is_transient_read_failure(), "{error:?}");
    Ok(())
}

#[test]
fn the_inventory_of_a_rocksdb_store_is_refused_as_unsupported_before_listing() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    seed_closed(&path)?;
    let before = file_names(&path)?;
    assert_inventory_refused_before_listing(&path)?;
    assert_eq!(
        file_names(&path)?,
        before,
        "the refused inventory changed the store"
    );
    Ok(())
}

#[test]
fn the_inventory_with_a_directory_at_current_is_refused_as_unsupported_before_listing() -> TestResult
{
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    std::fs::create_dir_all(path.join("CURRENT"))?;
    assert_inventory_refused_before_listing(&path)?;
    assert_eq!(file_names(&path)?, ["CURRENT"]);
    Ok(())
}
