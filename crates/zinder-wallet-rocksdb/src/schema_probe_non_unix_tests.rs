//! Wallet schema probe behavior on targets without Unix file identity.
//!
//! The observation refuses a `RocksDB` directory whose `CURRENT` is a
//! regular file before `RocksDB` reads it, and the admitted inventory refuses
//! any `CURRENT` that resolves to an entry, a directory included.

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

use crate::{RocksDbWalletError, RocksDbWalletStore};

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

/// An admission of a READY baseline wallet store, decided without reading
/// any store.
fn admitted() -> TestResult<AdmittedSchema> {
    let header = StoreHeader::new(
        StoreIdentity::Wallet,
        Network::ZcashRegtest,
        SchemaVersion::BASELINE,
        SchemaVersion::BASELINE,
    )
    .ok_or("invalid header")?;
    let found = AdmissionContext::new(RocksDbWalletStore::schema_support(), Network::ZcashRegtest)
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
    let path = temporary.path().join("wallet");
    assert_eq!(
        RocksDbWalletStore::observe_schema(&path)?,
        StoreObservation::new(StoreContents::Empty)
    );
    std::fs::create_dir(&path)?;
    assert_eq!(
        RocksDbWalletStore::observe_schema(&path)?,
        StoreObservation::new(StoreContents::Empty)
    );
    Ok(())
}

#[test]
fn a_wallet_store_is_refused_as_unsupported_before_the_engine() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("wallet");
    seed_closed(&path)?;
    match RocksDbWalletStore::observe_schema(&path) {
        Err(error) => assert!(is_refusal(&error), "{error:?}"),
        Ok(observation) => return Err(format!("observed {observation:?}").into()),
    }
    match RocksDbWalletStore::admitted_inventory(&path, admitted()?) {
        Err(RocksDbWalletError::SchemaProbe { source }) => {
            assert!(is_refusal(&source), "{source:?}");
        }
        other => return Err(format!("expected a probe refusal, found {other:?}").into()),
    }
    Ok(())
}

#[test]
fn the_inventory_refuses_a_current_directory_as_unsupported() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("wallet");
    std::fs::create_dir_all(path.join("CURRENT"))?;
    assert_eq!(
        RocksDbWalletStore::observe_schema(&path)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    match RocksDbWalletStore::admitted_inventory(&path, admitted()?) {
        Err(RocksDbWalletError::SchemaProbe { source }) => {
            assert!(is_refusal(&source), "{source:?}");
        }
        other => return Err(format!("expected a probe refusal, found {other:?}").into()),
    }
    Ok(())
}
