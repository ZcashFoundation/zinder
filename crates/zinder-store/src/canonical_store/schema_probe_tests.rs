use std::{collections::BTreeMap, error::Error, fs, io, path::Path};

use zinder_core::{BlockHeight, Network};

use super::*;
use crate::{
    canonical_store::live_replacement_tests::published_store,
    schema_admission::{
        AdmissionContext, AdmissionRole, Disposition, JournalState, MigrationJournal, ReasonCode,
        SchemaVersion, StoreContents, StoreHeader,
    },
    store_header_file::{Rebuild, STORE_HEADER_FILE_NAME, replace},
};

const ROLES: [AdmissionRole; 2] = [AdmissionRole::Writer, AdmissionRole::Reader];

fn baseline_header() -> Result<StoreHeader, Box<dyn Error>> {
    StoreHeader::new(
        StoreIdentity::Canonical,
        Network::ZcashRegtest,
        SchemaVersion::BASELINE,
        SchemaVersion::BASELINE,
    )
    .ok_or_else(|| "invalid baseline header".into())
}

fn disposition(path: &Path, role: AdmissionRole) -> Result<Disposition, Box<dyn Error>> {
    Ok(AdmissionContext::new(
        RocksDbCanonicalStore::schema_support(),
        Network::ZcashRegtest,
    )
    .assess(RocksDbCanonicalStore::observe_schema(path)?)
    .disposition(role))
}

fn assert_refused(path: &Path, code: ReasonCode) -> Result<(), Box<dyn Error>> {
    for role in ROLES {
        let found = disposition(path, role)?;
        assert!(
            matches!(&found, Disposition::Refuse(refusal) if refusal.code() == code),
            "{role:?}: {found:?}"
        );
    }
    Ok(())
}

fn directory_bytes(path: &Path) -> io::Result<BTreeMap<String, Vec<u8>>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            files.insert(
                entry.file_name().to_string_lossy().into_owned(),
                fs::read(entry.path())?,
            );
        }
    }
    Ok(files)
}

#[test]
fn a_store_this_release_writes_is_pre_baseline_until_it_has_a_header() -> Result<(), Box<dyn Error>>
{
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("canonical");
    let writer = published_store(&path, 2, BlockHeight::new(4), BlockHeight::new(2))?;
    let before = directory_bytes(&path)?;

    // The writer stays open: an observation neither waits for it nor
    // changes its files.
    assert_eq!(
        RocksDbCanonicalStore::observe_schema(&path)?,
        StoreObservation::new(StoreContents::PreBaseline)
    );
    assert_refused(&path, ReasonCode::RebuildRequired)?;
    assert_eq!(directory_bytes(&path)?, before);

    replace(&path, baseline_header()?, Rebuild::Finished, None)?;
    for role in ROLES {
        assert!(matches!(disposition(&path, role)?, Disposition::Open(_)));
    }
    drop(writer);
    Ok(())
}

#[test]
fn an_unfinished_step_keeps_every_role_out_of_the_store() -> Result<(), Box<dyn Error>> {
    let directory = tempfile::tempdir()?;
    let two = SchemaVersion::new(2).ok_or("schema zero")?;
    let journal =
        MigrationJournal::new(SchemaVersion::BASELINE, two, two, [7; 32]).ok_or("bad journal")?;
    replace(
        directory.path(),
        baseline_header()?,
        Rebuild::Finished,
        Some(journal),
    )?;
    assert_eq!(
        RocksDbCanonicalStore::observe_schema(directory.path())?,
        StoreObservation::new(StoreContents::Header(baseline_header()?))
            .with_journal(JournalState::Recorded(journal))
    );
    for role in ROLES {
        assert!(!matches!(
            disposition(directory.path(), role)?,
            Disposition::Open(_)
        ));
    }
    Ok(())
}

/// An observation must not depend on the database: it reads neither a
/// manifest nor a log, so neither can block it, exhaust it, or race it.
#[test]
fn the_database_files_never_affect_an_observation() -> Result<(), Box<dyn Error>> {
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    replace(path, baseline_header()?, Rebuild::Finished, None)?;
    let expected = StoreObservation::new(StoreContents::Header(baseline_header()?));
    for (name, contents) in [
        ("CURRENT", b"MANIFEST-000009\n".as_slice()),
        ("MANIFEST-000001", b"damaged"),
        ("000002.log", b"damaged"),
        ("000003.sst", b"damaged"),
    ] {
        fs::write(path.join(name), contents)?;
        assert_eq!(RocksDbCanonicalStore::observe_schema(path)?, expected);
    }
    fs::remove_file(path.join(STORE_HEADER_FILE_NAME))?;
    assert_eq!(
        RocksDbCanonicalStore::observe_schema(path)?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    assert_refused(path, ReasonCode::RebuildRequired)
}

#[test]
fn a_damaged_or_foreign_header_is_refused() -> Result<(), Box<dyn Error>> {
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    fs::write(path.join(STORE_HEADER_FILE_NAME), b"ZNDRSTHD")?;
    assert_refused(path, ReasonCode::RebuildRequired)?;

    let wallet = StoreHeader::new(
        StoreIdentity::Wallet,
        Network::ZcashRegtest,
        SchemaVersion::BASELINE,
        SchemaVersion::BASELINE,
    )
    .ok_or("invalid wallet header")?;
    replace(path, wallet, Rebuild::Finished, None)?;
    for role in ROLES {
        assert!(matches!(disposition(path, role)?, Disposition::Refuse(_)));
    }

    // Only derived stores are rebuilt, so this record contradicts itself.
    replace(path, baseline_header()?, Rebuild::Unfinished, None)?;
    assert_refused(path, ReasonCode::RebuildRequired)
}

#[test]
fn only_a_numbered_construction_manifest_names_an_earlier_store() {
    for name in [
        "canonical-construction-manifest.v1.json",
        "canonical-construction-manifest.v12.json",
    ] {
        assert!(is_construction_manifest(name), "{name}");
    }
    for name in [
        "canonical-construction-manifest.v.json",
        "canonical-construction-manifest.vx.json",
        "canonical-construction-manifest.v2.json.tmp",
        "segments-manifest.json",
    ] {
        assert!(!is_construction_manifest(name), "{name}");
    }
}

#[test]
fn only_a_failure_a_retry_can_clear_is_transient() {
    let transient = |kind: io::ErrorKind| {
        CanonicalStoreError::PathUnavailable {
            path: "store".into(),
            source: kind.into(),
        }
        .is_transient_read_failure()
    };
    for kind in [
        io::ErrorKind::NotFound,
        io::ErrorKind::Interrupted,
        io::ErrorKind::TimedOut,
        io::ErrorKind::WouldBlock,
        io::ErrorKind::ResourceBusy,
    ] {
        assert!(transient(kind), "{kind:?}");
    }
    for kind in [
        io::ErrorKind::PermissionDenied,
        io::ErrorKind::InvalidData,
        io::ErrorKind::NotADirectory,
        io::ErrorKind::Other,
    ] {
        assert!(!transient(kind), "{kind:?}");
    }
}
