//! View-container schema probe behavior on targets without Unix file
//! identity.
//!
//! The observation refuses a `RocksDB` directory whose `CURRENT` is a
//! regular file before `RocksDB` reads it, and the admitted view inventory
//! refuses any `CURRENT` that resolves to an entry, a directory included.

use std::{io, path::Path};

use rust_rocksdb::{DB, Options};
use tempfile::TempDir;
use zinder_core::Network;
use zinder_store::{
    rocksdb_schema_probe::RocksDbSchemaProbeError,
    schema_admission::{
        AdmissionContext, AdmissionDecision, AdmittedSchema, SchemaVersion, StoreContents,
        StoreHeader, StoreIdentity, StoreObservation,
    },
};

use super::MaterializedViewStore;
use crate::MaterializedViewStoreError;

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

/// An admission of a READY baseline view container, decided without reading
/// any store.
fn admitted() -> TestResult<AdmittedSchema> {
    let header = StoreHeader::new(
        StoreIdentity::MaterializedViews,
        Network::ZcashRegtest,
        SchemaVersion::BASELINE,
        SchemaVersion::BASELINE,
    )
    .ok_or("invalid header")?;
    let found = AdmissionContext::new(
        MaterializedViewStore::schema_support(),
        Network::ZcashRegtest,
    )
    .assess(StoreObservation::new(StoreContents::Header(header)))
    .decision()
    .clone();
    if let AdmissionDecision::Open(admitted) = found {
        return Ok(admitted);
    }
    Err(format!("expected an open decision, found {found:?}").into())
}

fn is_refusal(error: &RocksDbSchemaProbeError) -> bool {
    matches!(error, RocksDbSchemaProbeError::PathUnavailable { path, source }
        if path.ends_with("CURRENT") && source.kind() == io::ErrorKind::Unsupported)
        && !error.is_transient_read_failure()
}

#[test]
fn a_missing_or_empty_location_is_observed() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("views");
    assert_eq!(
        MaterializedViewStore::observe_schema(&path)?,
        StoreObservation::new(StoreContents::Empty)
    );
    std::fs::create_dir(&path)?;
    assert_eq!(
        MaterializedViewStore::observe_schema(&path)?,
        StoreObservation::new(StoreContents::Empty)
    );
    Ok(())
}

#[test]
fn a_view_container_is_refused_as_unsupported_before_the_engine() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("views");
    seed_closed(&path)?;
    match MaterializedViewStore::observe_schema(&path) {
        Err(error) => assert!(is_refusal(&error), "{error:?}"),
        Ok(observation) => return Err(format!("observed {observation:?}").into()),
    }
    let Err(error) = MaterializedViewStore::admitted_view_schemas(&path, admitted()?) else {
        return Err("the inventory read the store".into());
    };
    assert!(
        matches!(&error, MaterializedViewStoreError::SchemaProbe { source, .. } if is_refusal(source)),
        "{error:?}"
    );
    assert!(!error.may_heal_on_retry(), "{error:?}");
    Ok(())
}

#[test]
fn the_inventory_refuses_a_current_directory_as_unsupported() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("views");
    std::fs::create_dir_all(path.join("CURRENT"))?;
    assert_eq!(
        MaterializedViewStore::observe_schema(&path)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    let Err(error) = MaterializedViewStore::admitted_view_schemas(&path, admitted()?) else {
        return Err("the inventory read the directory".into());
    };
    assert!(
        matches!(&error, MaterializedViewStoreError::SchemaProbe { source, .. } if is_refusal(source)),
        "{error:?}"
    );
    Ok(())
}
