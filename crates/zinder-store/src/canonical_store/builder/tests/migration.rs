use super::*;
use crate::{RocksDbMigration, canonical_store::migration::test_migration};

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[test]
fn migration_crash_child() -> TestResult {
    let Some(child) = process_crash::crash_child() else {
        return Ok(());
    };
    test_migration(child.store_path(), RocksDbMigration::Apply)?;
    Err("expected the migration to abort the process".into())
}

#[cfg(unix)]
#[test]
fn migration_resumes_at_every_durable_boundary() -> TestResult {
    for point in [
        "migration.prepare",
        "migration.transform",
        "migration.first_batch",
        "migration.batch",
        "migration.verify",
        "migration.published",
    ] {
        let temp = TempDir::new()?;
        let root = temp.path().join("canonical");
        let before = published_loaded_store(&root, BlockHeight::new(2))?.ready_evidence();
        process_crash::run_crash_child(
            "canonical_store::builder::tests::migration::migration_crash_child",
            &root,
            point,
        )?;
        if matches!(point, "migration.first_batch" | "migration.batch") {
            let set = crate::generation::ActiveSet::read(&root)?;
            let id = set.migration.ok_or("missing migration")?.target;
            let target = crate::generation::path(&root, id)?;
            let probe = crate::canonical_store::rocksdb::open_canonical_admission_probe(
                &target,
                RocksDbResourceBudget::for_local_tests(),
            )?;
            let cursor = probe
                .db
                .get(crate::MIGRATION_JOURNAL_KEY)?
                .ok_or("missing cursor")?;
            assert_eq!(
                cursor,
                [if point == "migration.first_batch" {
                    1
                } else {
                    2
                }]
            );
        }
        if point != "migration.published" {
            assert!(matches!(
                RocksDbCanonicalStore::read_ready_summary(&root),
                Err(CanonicalStoreError::Header(
                    crate::StoreAdmissionError::MigrationInProgress
                ))
            ));
        }
        let status = test_migration(&root, RocksDbMigration::Apply)?;
        assert_eq!(status.schema_version, Some(2));
        assert_eq!(status.retained_generations, 1);
        assert!(root.join("CURRENT").exists());
        assert_eq!(
            test_migration(&root, RocksDbMigration::Apply)?.retained_generations,
            1
        );
        let reopened = RocksDbCanonicalStore::open_ready(
            &root,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            reopened.ready_evidence().visible_sequence_digest,
            before.visible_sequence_digest
        );
        drop(reopened);
        assert_eq!(
            test_migration(&root, RocksDbMigration::Prune)?.retained_generations,
            0
        );
        assert!(!root.join("CURRENT").exists());
        assert!(RocksDbCanonicalStore::read_ready_summary(&root)?.is_some());
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn migration_abort_preserves_the_original_until_cutover() -> TestResult {
    for point in [
        "migration.prepare",
        "migration.transform",
        "migration.first_batch",
        "migration.batch",
        "migration.verify",
    ] {
        let temp = TempDir::new()?;
        let root = temp.path().join("canonical");
        drop(published_loaded_store(&root, BlockHeight::new(2))?);
        let mut reader = open_migration_reader(&root, &temp.path().join("reader"))?;
        let before = reader.event_fence();
        process_crash::run_crash_child(
            "canonical_store::builder::tests::migration::migration_crash_child",
            &root,
            point,
        )?;
        assert!(matches!(
            reader.try_catch_up(),
            Err(CanonicalStoreError::Header(
                crate::StoreAdmissionError::MigrationInProgress
            ))
        ));
        let status = test_migration(&root, RocksDbMigration::Abort)?;
        assert_eq!(reader.try_catch_up()?.after(), before);
        assert_eq!(status.schema_version, Some(1));
        assert_eq!(RocksDbCanonicalStore::active_path(&root)?, root);
        assert!(RocksDbCanonicalStore::read_ready_summary(&root)?.is_some());
    }
    Ok(())
}

#[test]
fn migration_refuses_missing_replay_below_the_settled_checkpoint() -> TestResult {
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    let store = published_loaded_store(&root, BlockHeight::new(8))?;
    let db = &store.bounded_open.db;
    let family = db
        .cf_handle(LIVE_TAIL_BLOCK_COLUMN_FAMILY)
        .ok_or("missing replay family")?;
    let height = BlockHeight::new(2);
    db.delete_cf(&family, encode_block_position(height))?;
    drop(family);
    drop(store);
    assert!(matches!(
        RocksDbCanonicalStore::migrate(&root, Network::ZcashTestnet, RocksDbMigration::Verify),
        Err(CanonicalStoreError::MissingLiveTailReplay { height: missing }) if missing == height
    ));
    assert!(matches!(
        test_migration(&root, RocksDbMigration::Apply),
        Err(CanonicalStoreError::MissingLiveTailReplay { height: missing }) if missing == height
    ));
    test_migration(&root, RocksDbMigration::Abort)?;
    assert_eq!(RocksDbCanonicalStore::active_path(&root)?, root);
    Ok(())
}

#[test]
fn migration_prune_resumes_without_a_retained_current_file() -> TestResult {
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    test_migration(&root, RocksDbMigration::Apply)?;
    let view = root.join("views");
    std::fs::create_dir(&view)?;
    let independent = view.join("example");
    std::fs::write(&independent, b"preserve")?;
    std::fs::remove_file(root.join("CURRENT"))?;
    let files = std::fs::read_dir(&root)?.collect::<Result<Vec<_>, _>>()?;
    assert!(
        files
            .iter()
            .any(|entry| entry.path().extension().is_some_and(|ext| ext == "sst"))
    );
    assert_eq!(
        test_migration(&root, RocksDbMigration::Prune)?.retained_generations,
        0
    );
    assert_eq!(std::fs::read(&independent)?, b"preserve");
    assert!(std::fs::read_dir(&root)?.all(|entry| entry.is_ok_and(|entry| entry.path() == view)));
    test_migration(&root, RocksDbMigration::Verify)?;
    Ok(())
}

#[test]
fn migration_prune_removes_a_partially_destroyed_sibling_before_forgetting_it() -> TestResult {
    use crate::generation;
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    test_migration(&root, RocksDbMigration::Apply)?;
    let mut selected = generation::ActiveSet::read(&root)?;
    let id = generation::new_id(&root)?;
    let retired = generation::path(&root, id)?;
    std::fs::rename(&root, &retired)?;
    selected.retained = vec![id];
    selected.persist(&root)?;
    std::fs::remove_file(retired.join("CURRENT"))?;
    std::fs::create_dir(retired.join("partial"))?;
    std::fs::write(retired.join("partial/000007.log"), b"unfinished")?;
    let pin = generation::pin(&retired)?;
    assert!(test_migration(&root, RocksDbMigration::Prune).is_err());
    assert!(generation::ActiveSet::read(&root)? == selected);
    drop(pin);
    test_migration(&root, RocksDbMigration::Prune)?;
    assert!(!retired.try_exists()?);
    selected.retained.clear();
    assert!(generation::ActiveSet::read(&root)? == selected);
    assert_eq!(
        test_migration(&root, RocksDbMigration::Prune)?.retained_generations,
        0
    );
    test_migration(&root, RocksDbMigration::Verify)?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn migration_keeps_the_original_when_a_sibling_fails_resumed_verification() -> TestResult {
    use crate::{RocksDbOpenRole, generation, open_bounded_rocksdb};
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    let before = published_loaded_store(&root, BlockHeight::new(3))?.ready_evidence();
    process_crash::run_crash_child(
        "canonical_store::builder::tests::migration::migration_crash_child",
        &root,
        "migration.verify",
    )?;
    let set = generation::ActiveSet::read(&root)?;
    let pending = set.migration.ok_or("no pending generation")?;
    let target = generation::path(&root, pending.target)?;
    let sibling = open_bounded_rocksdb(
        RocksDbOpenRole::ExistingPrimary { path: &target },
        RocksDbResourceBudget::for_local_tests(),
        crate::canonical_store::rocksdb::canonical_column_family_descriptors,
    )?;
    sibling.db.delete(STORE_CONTROL_KEY)?;
    drop(sibling);
    assert!(matches!(
        test_migration(&root, RocksDbMigration::Apply),
        Err(CanonicalStoreError::AdmissionRefused { .. })
    ));
    assert!(generation::ActiveSet::read(&root)? == set);
    test_migration(&root, RocksDbMigration::Abort)?;
    assert!(!target.exists());
    assert_eq!(RocksDbCanonicalStore::active_path(&root)?, root);
    RocksDbCanonicalStore::migrate(&root, Network::ZcashTestnet, RocksDbMigration::Verify)?;
    let original = RocksDbCanonicalStore::open_ready(
        &root,
        &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(100)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(original.ready_evidence(), before);
    Ok(())
}

#[cfg(unix)]
#[test]
fn migration_floor_crash_child() -> TestResult {
    let Some(child) = process_crash::crash_child() else {
        return Ok(());
    };
    crate::canonical_store::migration::test_migration_raising_floor(
        child.store_path(),
        RocksDbMigration::Apply,
    )?;
    Err("expected the migration to abort the process".into())
}

#[cfg(unix)]
#[test]
fn migration_resumes_after_the_batch_that_raises_the_floor_and_clears_the_cursor() -> TestResult {
    use crate::canonical_store::migration::test_migration_raising_floor;
    use crate::generation;
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    let before = published_loaded_store(&root, BlockHeight::new(3))?.ready_evidence();
    process_crash::run_crash_child(
        "canonical_store::builder::tests::migration::migration_floor_crash_child",
        &root,
        "migration.step_complete",
    )?;
    let set = generation::ActiveSet::read(&root)?;
    let target = generation::path(&root, set.migration.ok_or("missing migration")?.target)?;
    let probe = crate::canonical_store::rocksdb::open_canonical_admission_probe(
        &target,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert!(probe.db.get(crate::MIGRATION_JOURNAL_KEY)?.is_none());
    let stored = crate::canonical_store::CANONICAL_HEADER.decode(
        &probe
            .db
            .get(crate::STORE_HEADER_KEY)?
            .ok_or("missing sibling header")?,
    )?;
    assert_eq!((stored.schema_version, stored.compat_floor), (2, 2));
    drop(probe);

    test_migration_raising_floor(&root, RocksDbMigration::Apply)?;
    let verified = test_migration_raising_floor(&root, RocksDbMigration::Verify)?;
    assert_eq!(verified.schema_version, Some(2));
    assert_eq!(verified.retained_generations, 1);
    assert!(matches!(
        RocksDbCanonicalStore::read_ready_summary(&root),
        Err(CanonicalStoreError::Header(
            crate::StoreAdmissionError::StoreNewerThanBinary
        ))
    ));

    let mut selected = generation::ActiveSet::read(&root)?;
    let original = selected.retained.pop().ok_or("no rollback generation")?;
    assert_eq!(original, set.current);
    selected.publish(&root, original)?;
    assert_eq!(RocksDbCanonicalStore::active_path(&root)?, root);
    RocksDbCanonicalStore::migrate(&root, Network::ZcashTestnet, RocksDbMigration::Verify)?;
    let restored = RocksDbCanonicalStore::open_ready(
        &root,
        &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(100)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(restored.ready_evidence(), before);
    Ok(())
}

fn open_migration_reader(
    root: &std::path::Path,
    secondary: &std::path::Path,
) -> Result<crate::RocksDbCanonicalSecondary, Box<dyn std::error::Error>> {
    Ok(
        crate::RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
            root,
            secondary,
            Network::ZcashTestnet,
            crate::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?,
    )
}

#[test]
fn migration_fences_open_secondaries_and_reopens_the_selected_generation() -> TestResult {
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    let mut reader = open_migration_reader(&root, &temp.path().join("reader"))?;
    let before = reader.event_fence();
    test_migration(&root, RocksDbMigration::Apply)?;
    assert!(matches!(
        reader.try_catch_up(),
        Err(CanonicalStoreError::GenerationChanged)
    ));
    let outcome = reader.try_catch_up_following()?;
    assert_eq!(outcome.before(), before);
    assert_eq!(outcome.after(), before);
    assert_eq!(
        test_migration(&root, RocksDbMigration::Prune)?.retained_generations,
        0
    );
    assert!(!root.join("CURRENT").exists());
    assert_eq!(reader.try_catch_up()?.after(), before);
    Ok(())
}

#[test]
fn migration_refuses_to_prune_a_generation_held_by_a_secondary() -> TestResult {
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    let reader = open_migration_reader(&root, &temp.path().join("reader"))?;
    test_migration(&root, RocksDbMigration::Apply)?;
    assert!(test_migration(&root, RocksDbMigration::Prune).is_err());
    assert!(root.join("CURRENT").exists());
    assert_eq!(
        test_migration(&root, RocksDbMigration::Status)?.retained_generations,
        1
    );
    drop(reader);
    assert_eq!(
        test_migration(&root, RocksDbMigration::Prune)?.retained_generations,
        0
    );
    Ok(())
}

#[cfg(unix)]
#[test]
fn migration_retry_never_accepts_the_old_generation_after_a_floor_raise() -> TestResult {
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    let mut reader = open_migration_reader(&root, &temp.path().join("reader"))?;
    crate::canonical_store::migration::test_migration_raising_floor(
        &root,
        RocksDbMigration::Apply,
    )?;
    assert!(matches!(
        reader.try_catch_up_following(),
        Err(CanonicalStoreError::GenerationChanged)
    ));
    for _ in 0..2 {
        assert!(matches!(
            reader.try_catch_up(),
            Err(CanonicalStoreError::Header(
                crate::StoreAdmissionError::StoreNewerThanBinary
            ))
        ));
    }
    Ok(())
}
