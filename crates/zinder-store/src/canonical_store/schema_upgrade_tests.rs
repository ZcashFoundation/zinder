//! In-place schema upgrades of a real canonical store.

use std::{cell::Cell, collections::BTreeSet, path::Path};

use rust_rocksdb::{DB, IteratorMode, Options};
use tempfile::TempDir;
use zinder_core::Network;

use super::{
    FamilyBackfill, SchemaUpgrade, is_construction_set_with, steps, support_with, upgrade_with,
};
use crate::{
    RocksDbResourceBudget,
    canonical_store::{
        CanonicalStoreError, RocksDbCanonicalStore,
        rocksdb::{BLOCK_HASH_INDEX_COLUMN_FAMILY, BLOCK_HEADER_COLUMN_FAMILY},
        schema_open_tests::{
            NETWORK, TestResult, closed_store, disposition, header, load, open_reader, open_writer,
            schema,
        },
    },
    schema_admission::{Disposition, RefusalReason},
    store_header_file::observe,
};

const HASHES: &str = "test_header_hash";
const COPIES: &str = "test_hash_copy";
type Rows = Vec<(Box<[u8]>, Box<[u8]>)>;

/// Schema 2 stores each header's hash, and schema 3 copies the hash index.
fn sample_steps() -> TestResult<Vec<FamilyBackfill>> {
    let hashes = FamilyBackfill::new(
        schema(1)?,
        (BLOCK_HEADER_COLUMN_FAMILY, HASHES),
        "block hash",
        |_, encoded| Ok(encoded.iter().take(32).copied().collect()),
    );
    let copies = FamilyBackfill::new(
        schema(2)?,
        (BLOCK_HASH_INDEX_COLUMN_FAMILY, COPIES),
        "same row",
        |_, encoded| Ok(encoded.to_vec()),
    );
    Ok([hashes, copies].into_iter().flatten().collect())
}

fn upgrade(path: &Path, steps: &[FamilyBackfill]) -> Result<SchemaUpgrade, CanonicalStoreError> {
    upgrade_with(
        path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        steps,
        &|| false,
    )
}

/// Every family of the closed store with its rows.
fn families(path: &Path) -> TestResult<Vec<(String, Rows)>> {
    let mut names = DB::list_cf(&Options::default(), path)?;
    names.sort();
    let db = DB::open_cf_for_read_only(&Options::default(), path, &names, false)?;
    let mut families = Vec::new();
    for name in names {
        let family = db.cf_handle(&name).ok_or("family absent")?;
        let rows = db
            .iterator_cf(&family, IteratorMode::Start)
            .collect::<Result<Rows, _>>()?;
        drop(family);
        families.push((name, rows));
    }
    Ok(families)
}

fn rows(families: &[(String, Rows)], name: &str) -> TestResult<Rows> {
    families
        .iter()
        .find(|(family, _)| family == name)
        .map(|(_, rows)| rows.clone())
        .ok_or_else(|| format!("no family {name}").into())
}

/// Checks the result of both steps against the store before them.
fn assert_upgraded(path: &Path, before: &[(String, Rows)]) -> TestResult {
    let after = families(path)?;
    for (name, source_rows) in before {
        assert_eq!(&rows(&after, name)?, source_rows, "{name}");
    }
    let headers = rows(before, BLOCK_HEADER_COLUMN_FAMILY)?;
    assert!(headers.len() > super::BATCH_ROWS, "the step needs batches");
    let hashes: Vec<_> = headers
        .into_iter()
        .map(|(key, encoded)| (key, encoded.iter().take(32).copied().collect()))
        .collect();
    assert_eq!(rows(&after, HASHES)?, hashes);
    assert_eq!(
        rows(&after, COPIES)?,
        rows(before, BLOCK_HASH_INDEX_COLUMN_FAMILY)?
    );
    assert_eq!(after.len(), before.len() + 2);
    Ok(())
}

#[test]
fn the_steps_of_this_binary_form_one_chain() {
    assert_eq!(
        support_with(&steps()),
        Some(RocksDbCanonicalStore::schema_support())
    );
}

#[test]
fn a_manifest_keeps_the_families_of_the_schema_that_built_the_store() -> TestResult {
    let steps = sample_steps()?;
    let current: BTreeSet<&str> = ["base", HASHES, COPIES].into();
    let accepts = |families: &[&'static str]| {
        is_construction_set_with(&families.iter().copied().collect(), current.clone(), &steps)
    };
    assert!(accepts(&["base"]));
    assert!(accepts(&["base", HASHES]));
    assert!(accepts(&["base", HASHES, COPIES]));
    // No schema had the second step's family without the first one's.
    assert!(!accepts(&["base", COPIES]));
    assert!(!accepts(&[HASHES]));
    Ok(())
}

#[test]
fn an_upgrade_runs_every_step_and_keeps_the_source_rows() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let steps = sample_steps()?;
    assert_eq!(upgrade(&path, &steps)?, SchemaUpgrade::NotPending);
    assert!(!path.exists());

    closed_store(&path)?;
    let before = families(&path)?;
    assert_eq!(upgrade(&path, &[])?, SchemaUpgrade::NotPending);
    let upgraded = header(NETWORK, 3, 3)?;
    assert_eq!(upgrade(&path, &steps)?, SchemaUpgrade::Finished(upgraded));
    assert_upgraded(&path, &before)?;
    assert_eq!(upgrade(&path, &steps)?, SchemaUpgrade::NotPending);

    // The floor now refuses this binary, which knows only schema 1.
    assert!(matches!(
        disposition(open_writer(&path)?)?,
        Disposition::Refuse(_)
    ));
    Ok(())
}

#[test]
fn a_stopped_upgrade_fences_the_store_and_continues() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    closed_store(&path)?;
    let before = families(&path)?;
    let steps = sample_steps()?;
    let asked = Cell::new(0);
    let stopped = upgrade_with(
        &path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        &steps,
        &|| asked.replace(asked.get() + 1) == 1,
    )?;
    assert_eq!(stopped, SchemaUpgrade::Stopped);
    assert_eq!(
        rows(&families(&path)?, HASHES)?.len(),
        super::BATCH_ROWS,
        "one batch is durable"
    );
    assert!(matches!(
        disposition(open_writer(&path)?)?,
        Disposition::Refuse(_)
    ));
    // The finished step will not admit this binary's schema, so its reader
    // does not wait for it.
    assert!(matches!(
        disposition(open_reader(&path, &temporary.path().join("secondary"))?)?,
        Disposition::Refuse(RefusalReason::StoreNewerThanBinary { .. })
    ));

    // A binary whose step has the same versions but other rows must not
    // continue this one.
    let other = FamilyBackfill::new(
        schema(1)?,
        (BLOCK_HEADER_COLUMN_FAMILY, HASHES),
        "another row",
        |_, encoded| Ok(encoded.to_vec()),
    )
    .ok_or("invalid step")?;
    let recorded = observe(&path)?;
    assert_eq!(upgrade(&path, &[other])?, SchemaUpgrade::NotPending);
    assert_eq!(observe(&path)?, recorded);

    assert!(matches!(
        upgrade(&path, &steps)?,
        SchemaUpgrade::Finished(_)
    ));
    assert_upgraded(&path, &before)
}

#[test]
fn a_store_that_cannot_be_upgraded_records_no_journal() -> TestResult {
    let temporary = TempDir::new()?;
    let steps = sample_steps()?;

    let building = temporary.path().join("building");
    drop(load(&building)?);
    let recorded = observe(&building)?;
    assert!(matches!(
        upgrade(&building, &steps),
        Err(CanonicalStoreError::StoreNotReady { .. })
    ));
    assert_eq!(observe(&building)?, recorded);

    let path = temporary.path().join("canonical");
    closed_store(&path)?;
    let recorded = observe(&path)?;
    let writer = open_writer(&path)??;
    assert!(matches!(
        upgrade(&path, &steps),
        Err(CanonicalStoreError::RocksDbOperation { .. })
    ));
    drop(writer);
    assert_eq!(
        upgrade_with(
            &path,
            Network::ZcashMainnet,
            RocksDbResourceBudget::for_local_tests(),
            &steps,
            &|| false,
        )?,
        SchemaUpgrade::NotPending
    );

    // A family no finished or recorded step explains.
    let names = DB::list_cf(&Options::default(), &path)?;
    DB::open_cf(&Options::default(), &path, &names)?.create_cf(HASHES, &Options::default())?;
    assert!(matches!(
        upgrade(&path, &steps),
        Err(CanonicalStoreError::AdmissionRefused { .. })
    ));
    assert_eq!(observe(&path)?, recorded);
    Ok(())
}

#[cfg(unix)]
#[test]
fn an_upgrade_killed_after_journal_continues() -> TestResult {
    kill_and_continue("canonical.schema_upgrade.after_journal")
}

#[cfg(unix)]
#[test]
fn an_upgrade_killed_after_family_continues() -> TestResult {
    kill_and_continue("canonical.schema_upgrade.after_family")
}

#[cfg(unix)]
#[test]
fn an_upgrade_killed_after_batch_continues() -> TestResult {
    kill_and_continue("canonical.schema_upgrade.after_batch")
}

#[cfg(unix)]
#[test]
fn an_upgrade_killed_before_header_continues() -> TestResult {
    kill_and_continue("canonical.schema_upgrade.before_header")
}

#[cfg(unix)]
fn kill_and_continue(crash_point: &str) -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    closed_store(&path)?;
    let before = families(&path)?;
    zinder_testkit::process_crash::run_crash_child(
        "canonical_store::schema_upgrade::tests::upgrade_crash_child_process",
        &path,
        crash_point,
    )?;
    assert!(matches!(
        disposition(open_writer(&path)?)?,
        Disposition::Refuse(_)
    ));
    assert!(matches!(
        upgrade(&path, &sample_steps()?)?,
        SchemaUpgrade::Finished(_)
    ));
    assert_upgraded(&path, &before)
}

#[cfg(unix)]
#[test]
fn upgrade_crash_child_process() -> TestResult {
    let Some(child) = zinder_testkit::process_crash::crash_child() else {
        return Ok(());
    };
    upgrade(child.store_path(), &sample_steps()?)?;
    Err("the crash point did not abort".into())
}

#[test]
fn upgrade_schema_refuses_while_canonical_build_lock_is_held() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    closed_store(&path)?;
    let before = families(&path)?;
    let header_before = std::fs::read(path.join(crate::store_header_file::STORE_HEADER_FILE_NAME))?;
    let held = crate::CanonicalBuildLock::acquire(&path)?;
    let expected_lock = std::fs::canonicalize(temporary.path())?.join("canonical.build-lock");

    let error = RocksDbCanonicalStore::upgrade_schema(
        &path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        || false,
    )
    .err()
    .ok_or("upgrade_schema must refuse while the canonical build lock is held")?;
    assert!(matches!(
        &error,
        CanonicalStoreError::BuildInProgress { lock_path, .. } if lock_path == &expected_lock
    ));
    assert!(error.to_string().contains("canonical build lock"));
    assert_eq!(families(&path)?, before);
    assert_eq!(
        std::fs::read(path.join(crate::store_header_file::STORE_HEADER_FILE_NAME))?,
        header_before
    );

    drop(held);
    assert_eq!(
        RocksDbCanonicalStore::upgrade_schema(
            &path,
            NETWORK,
            RocksDbResourceBudget::for_local_tests(),
            || false,
        )?,
        SchemaUpgrade::NotPending
    );
    Ok(())
}

#[test]
fn upgrade_schema_with_lock_rejects_unrelated_canonical_build_lock() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let other_lock = crate::CanonicalBuildLock::acquire(temporary.path().join("other"))?;
    let error = RocksDbCanonicalStore::upgrade_schema_with_lock(
        &path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        &other_lock,
        || false,
    )
    .err()
    .ok_or("upgrade_schema_with_lock must reject an unrelated lock")?;
    assert!(matches!(
        error,
        CanonicalStoreError::BuildLockMismatch { .. }
    ));
    assert!(!path.exists());
    Ok(())
}
