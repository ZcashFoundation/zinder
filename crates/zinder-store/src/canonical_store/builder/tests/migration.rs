use super::*;
use crate::{RocksDbMigration, canonical_store::migration::test_migration};

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[test]
fn migration_crash_child() -> TestResult {
    let Some(child) = process_crash::crash_child() else {
        return Ok(());
    };
    let action = if child.crash_point().starts_with("migration.prune_") {
        RocksDbMigration::Prune
    } else {
        RocksDbMigration::Apply
    };
    test_migration(child.store_path(), action)?;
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
        "migration.superseded",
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
        if matches!(point, "migration.superseded" | "migration.published") {
            assert!(root.join(".zinder-superseded").is_file());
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
        let reopened = reopen_migrated_store(&root)?;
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
        "migration.superseded",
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
    use crate::canonical_store::settled_segments::verification_record::SEGMENT_VERIFICATION_RECORD_FILE_NAME;
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    drop(reopen_migrated_store(&root)?);
    assert!(root.join(SEGMENT_VERIFICATION_RECORD_FILE_NAME).is_file());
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
fn migration_prune_does_not_recreate_a_missing_logical_root() -> TestResult {
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    test_migration(&root, RocksDbMigration::Apply)?;
    let selected = crate::generation::ActiveSet::read(&root)?;
    std::fs::rename(&root, temp.path().join("moved"))?;
    assert!(matches!(
        test_migration(&root, RocksDbMigration::Prune),
        Err(CanonicalStoreError::PathUnavailable { .. })
    ));
    assert!(!root.try_exists()?);
    assert!(crate::generation::ActiveSet::read(&root)? == selected);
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
fn migration_prune_keeps_the_retained_id_until_the_preserved_root_is_synced() -> TestResult {
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    test_migration(&root, RocksDbMigration::Apply)?;
    let selected = crate::generation::ActiveSet::read(&root)?;
    assert_eq!(selected.retained, [0]);
    let views = root.join("views");
    std::fs::create_dir(&views)?;
    let marker = views.join("preserve");
    std::fs::write(&marker, b"independent")?;
    process_crash::run_crash_child(
        "canonical_store::builder::tests::migration::migration_crash_child",
        &root,
        "migration.prune_root_synced",
    )?;
    assert!(std::fs::read_dir(&root)?.all(|entry| entry.is_ok_and(|entry| entry.path() == views)));
    assert!(crate::generation::ActiveSet::read(&root)? == selected);
    assert_eq!(
        test_migration(&root, RocksDbMigration::Prune)?.retained_generations,
        0
    );
    assert_eq!(std::fs::read(marker)?, b"independent");
    test_migration(&root, RocksDbMigration::Verify)?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn migration_prune_retry_keeps_the_same_symlink_target_across_crashes() -> TestResult {
    use std::os::unix::fs::{MetadataExt as _, symlink};

    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    let alias = temp.path().join("alias");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    symlink(&root, &alias)?;
    let original = std::fs::File::open(&root)?;
    test_migration(&alias, RocksDbMigration::Apply)?;
    let selected = RocksDbCanonicalStore::active_path(&root)?;
    assert_ne!(selected, root);
    for point in [
        "migration.prune_root_synced",
        "migration.prune_rocksdb_removed",
    ] {
        process_crash::run_crash_child(
            "canonical_store::builder::tests::migration::migration_crash_child",
            &alias,
            point,
        )?;
        assert!(alias.is_dir(), "dangling symlink at {point}");
        assert_eq!(alias.metadata()?.ino(), original.metadata()?.ino());
        if point == "migration.prune_root_synced" {
            assert!(std::fs::read_dir(&root)?.next().is_none());
        }
        let status = test_migration(&alias, RocksDbMigration::Status)?;
        assert_eq!(status.status, "current");
        assert_eq!(status.retained_generations, 1);
        assert_eq!(
            reopen_migrated_store(&alias)?.bounded_open.db.path(),
            selected
        );
    }
    assert_eq!(
        test_migration(&alias, RocksDbMigration::Prune)?.retained_generations,
        0
    );
    assert_eq!(alias.metadata()?.ino(), original.metadata()?.ino());
    assert!(std::fs::read_dir(&root)?.next().is_none());
    assert!(!temp.path().join("alias.active").try_exists()?);
    assert_eq!(
        reopen_migrated_store(&alias)?.bounded_open.db.path(),
        selected
    );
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
    let original = reopen_migrated_store(&root)?;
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

    let selected = generation::ActiveSet::read(&root)?;
    assert_eq!(selected.retained, [set.current]);
    let restored_path = temp.path().join("restored");
    restore_retained_database(&generation::path(&root, set.current)?, &restored_path)?;
    RocksDbCanonicalStore::migrate(
        &restored_path,
        Network::ZcashTestnet,
        RocksDbMigration::Verify,
    )?;
    let restored = reopen_migrated_store(&restored_path)?;
    assert_eq!(restored.ready_evidence(), before);
    Ok(())
}

#[cfg(unix)]
fn restore_retained_database(source: &Path, destination: &Path) -> TestResult {
    std::fs::create_dir(destination)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let target = destination.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            restore_retained_database(&entry.path(), &target)?;
        } else if entry.file_name() != ".zinder-superseded" {
            std::fs::copy(entry.path(), target)?;
        }
    }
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
    assert!(!reader.has_admitted_view());
    let outcome = reader.try_catch_up_following()?;
    assert!(reader.has_admitted_view());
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
fn secondary_creates_a_missing_materializer_parent_only_for_an_existing_primary() -> TestResult {
    let dir = TempDir::new()?;
    let root = dir.path().join("canonical");
    let metadata = dir.path().join("canonical-secondary/materializer");
    assert!(open_migration_reader(&root, &metadata).is_err());
    assert!(!dir.path().join("canonical-secondary").exists());
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    open_migration_reader(&root, &metadata)?.try_catch_up()?;
    assert!(metadata.is_dir());
    Ok(())
}

fn assert_protected(root: &Path, candidate: &Path) -> TestResult {
    let error = open_migration_reader(root, candidate)
        .err()
        .ok_or_else(|| format!("accepted secondary metadata in {}", candidate.display()))?;
    assert!(
        matches!(error.downcast_ref::<CanonicalStoreError>(),
                Some(CanonicalStoreError::AdmissionRefused { reason, .. })
                    if reason.contains("secondary metadata path")),
        "{error}"
    );
    Ok(())
}

#[test]
fn migration_keeps_secondary_metadata_outside_prunable_subtrees() -> TestResult {
    use crate::generation;

    let dir = TempDir::new()?;
    let root = dir.path().join("canonical");
    let id = generation::new_id(&root)?;
    let sibling = generation::path(&root, id)?;
    drop(published_loaded_store(&sibling, BlockHeight::new(3))?);
    std::fs::create_dir(&root)?;
    generation::ActiveSet::default().publish(&root, id)?;
    let metadata = dir.path().join("reader");
    let mut reader = open_migration_reader(&root, &metadata)?;
    assert_protected(&root, &metadata.join("../outside"))?;
    assert!(!dir.path().join("outside").try_exists()?);
    let missing = dir.path().join("missing");
    let traversing = missing
        .join("..")
        .join(sibling.file_name().ok_or("missing sibling name")?)
        .join("reader");
    assert_protected(&root, &traversing)?;
    assert!(!missing.try_exists()?);
    assert!(!sibling.join("reader").try_exists()?);
    let segments = root.join(crate::SEGMENTS_DIR_NAME);
    assert_protected(&root, &segments.join("reader"))?;
    assert!(!segments.try_exists()?);
    std::fs::create_dir(&segments)?;
    assert_protected(&root, &segments.join("reader"))?;
    assert_protected(&root, &root.join("nested/reader"))?;
    assert!(!root.join("nested").exists());
    #[cfg(unix)]
    {
        let alias = dir.path().join("segments-alias");
        std::os::unix::fs::symlink(&segments, &alias)?;
        assert_protected(&root, &alias.join("reader"))?;
        assert!(!segments.join("reader").exists());
    }
    assert_protected(&root, &sibling.join("reader"))?;
    test_migration(&root, RocksDbMigration::Apply)?;
    assert!(matches!(
        reader.try_catch_up(),
        Err(CanonicalStoreError::GenerationChanged)
    ));
    reader.try_catch_up()?;
    assert_protected(&root, &sibling.join("nested/reader"))?;
    assert!(!sibling.join("nested").exists());
    #[cfg(unix)]
    {
        let nested = sibling.join("child");
        std::fs::create_dir(&nested)?;
        let alias = dir.path().join("alias");
        std::os::unix::fs::symlink(&nested, &alias)?;
        assert_protected(&root, &alias.join("reader"))?;
        assert!(!nested.join("reader").exists());
    }
    test_migration(&root, RocksDbMigration::Prune)?;
    assert!(!sibling.exists());
    assert!(!segments.exists());
    assert!(metadata.is_dir());
    reader.try_catch_up()?;
    Ok(())
}

#[test]
fn migration_protects_every_generation_from_secondary_metadata() -> TestResult {
    use crate::generation;

    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    test_migration(&root, RocksDbMigration::Apply)?;
    let mut selected = generation::ActiveSet::read(&root)?;
    let active = generation::path(&root, selected.current)?;
    assert_protected(&root, &root)?;
    assert_protected(&root, &active)?;

    let id = generation::new_id(&root)?;
    let retired = generation::path(&root, id)?;
    std::fs::rename(&root, &retired)?;
    std::fs::create_dir(&root)?;
    selected.retained = vec![id];
    selected.persist(&root)?;
    for path in [&root, &active, &retired] {
        assert_protected(&root, path)?;
        assert_protected(
            &root,
            &root
                .join("..")
                .join(path.file_name().ok_or("missing name")?),
        )?;
        #[cfg(unix)]
        {
            let alias = temp.path().join("alias");
            std::os::unix::fs::symlink(path, &alias)?;
            assert_protected(&root, &alias)?;
            std::fs::remove_file(alias)?;
        }
    }
    assert!(std::fs::read_dir(&root)?.next().is_none());
    std::fs::remove_dir_all(&retired)?;
    assert_protected(&root, &retired)?;
    assert_protected(&root, &retired.join("missing/reader"))?;
    assert!(!retired.try_exists()?);
    open_migration_reader(&root, &temp.path().join("reader"))?.try_catch_up()?;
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
        assert!(!reader.has_admitted_view());
        assert!(matches!(
            reader.try_catch_up(),
            Err(CanonicalStoreError::Header(
                crate::StoreAdmissionError::StoreNewerThanBinary
            ))
        ));
    }
    Ok(())
}

fn reopen_migrated_store(root: &Path) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    Ok(RocksDbCanonicalStore::open_ready(
        root,
        &testnet_activations()?,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(100)?,
        RocksDbResourceBudget::for_local_tests(),
    )?)
}

#[test]
fn migration_prune_preserves_the_logical_directory_for_ingest_after_restart() -> TestResult {
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    let before = published_loaded_store(&root, BlockHeight::new(3))?.ready_evidence();
    test_migration(&root, RocksDbMigration::Apply)?;
    test_migration(&root, RocksDbMigration::Prune)?;
    let writer = reopen_migrated_store(&root)?;
    assert_eq!(
        writer.ready_evidence().visible_sequence_digest,
        before.visible_sequence_digest
    );
    assert!(std::fs::read_dir(&root)?.next().is_none());
    let record = root.join("tree-state-densification-watermark.json");
    let staged = record.with_extension("json.tmp");
    std::fs::write(&staged, b"{}")?;
    std::fs::rename(staged, record)?;
    Ok(())
}

fn run_migration_process(root: &Path, test: &str) -> TestResult {
    let (_, module) = module_path!()
        .split_once("::")
        .ok_or("missing test module")?;
    let output = std::process::Command::new(std::env::current_exe()?)
        .current_dir(root)
        .env("ZINDER_MIGRATION_TEST_CHILD", "1")
        .args(["--exact", &format!("{module}::{test}"), "--nocapture"])
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[test]
fn migration_opens_current_and_parent_directory_paths() -> TestResult {
    if std::env::var_os("ZINDER_MIGRATION_TEST_CHILD").is_some() {
        let root = Path::new(".");
        let before = reopen_migrated_store(root)?.ready_evidence();
        assert_eq!(
            test_migration(root, RocksDbMigration::Status)?.schema_version,
            Some(1)
        );
        test_migration(root, RocksDbMigration::Apply)?;
        std::fs::create_dir("canonical")?;
        for alias in [root, Path::new("canonical/..")] {
            assert_eq!(
                test_migration(alias, RocksDbMigration::Status)?.schema_version,
                Some(2)
            );
            assert_eq!(
                reopen_migrated_store(alias)?
                    .ready_evidence()
                    .visible_sequence_digest,
                before.visible_sequence_digest
            );
        }
        return Ok(());
    }
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    run_migration_process(&root, "migration_opens_current_and_parent_directory_paths")?;
    assert_eq!(
        test_migration(&root, RocksDbMigration::Status)?.schema_version,
        Some(2)
    );
    Ok(())
}

#[cfg(unix)]
#[test]
fn migration_excludes_same_process_writers_without_releasing_their_lock() -> TestResult {
    if std::env::var_os("ZINDER_MIGRATION_TEST_CHILD").is_some() {
        let root = std::env::current_dir()?;
        for action in [RocksDbMigration::Apply, RocksDbMigration::Prune] {
            let err = test_migration(&root, action)
                .err()
                .ok_or("migration ignored the writer")?;
            assert!(
                matches!(&err, CanonicalStoreError::AdmissionRefused { reason, .. }
                if reason.contains("stop the writer")),
                "{err}"
            );
        }
        return Ok(());
    }
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    let writer = published_loaded_store(&root, BlockHeight::new(3))?;
    let before = writer.ready_evidence();
    let sequence = writer.bounded_open.db.latest_sequence_number();
    let alias = temp.path().join("alias");
    std::os::unix::fs::symlink(&root, &alias)?;
    for path in [&root, &alias] {
        for action in [RocksDbMigration::Apply, RocksDbMigration::Prune] {
            assert!(matches!(
                test_migration(path, action),
                Err(CanonicalStoreError::AdmissionRefused { reason, .. }) if reason.contains("stop the writer")
            ));
        }
    }
    // A failed in-process attempt must leave the process's record lock intact.
    run_migration_process(
        &root,
        "migration_excludes_same_process_writers_without_releasing_their_lock",
    )?;
    assert!(!temp.path().join("canonical.active").try_exists()?);
    assert_eq!(writer.bounded_open.db.latest_sequence_number(), sequence);
    drop(writer);
    assert_eq!(reopen_migrated_store(&root)?.ready_evidence(), before);
    test_migration(&root, RocksDbMigration::Apply)?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn migration_cutover_during_writer_and_reader_admission_reselects_the_locked_store() -> TestResult {
    use crate::canonical_store::migration::{DURING_OPEN, test_migration_raising_floor};

    for writer in [true, false] {
        for raise_floor in [false, true] {
            let temp = TempDir::new()?;
            let root = temp.path().join("canonical");
            drop(published_loaded_store(&root, BlockHeight::new(3))?);
            DURING_OPEN.set(Some(if raise_floor {
                |path| test_migration_raising_floor(path, RocksDbMigration::Apply).map(drop)
            } else {
                |path| test_migration(path, RocksDbMigration::Apply).map(drop)
            }));
            let opened = if writer {
                reopen_migrated_store(&root).map(|store| store.bounded_open.db.path().to_owned())
            } else {
                open_migration_reader(&root, &temp.path().join("secondary"))
                    .map(|reader| reader.bounded_open.db.path().to_owned())
            };
            let selected = RocksDbCanonicalStore::active_path(&root)?;
            assert_ne!(selected, root);
            if raise_floor {
                let err = opened.err().ok_or("reopened a superseded generation")?;
                assert!(
                    matches!(
                        err.downcast_ref::<CanonicalStoreError>(),
                        Some(CanonicalStoreError::Header(
                            crate::StoreAdmissionError::StoreNewerThanBinary
                        ))
                    ),
                    "{err}"
                );
            } else {
                assert_eq!(opened?, selected);
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn migration_named_symlink_follows_cutover_through_verification_and_pruning() -> TestResult {
    use crate::generation::{self, ActiveSet, Migration, Phase};

    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    let alias = temp.path().join("alias");
    std::os::unix::fs::symlink(&root, &alias)?;
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    RocksDbCanonicalStore::migrate(&alias, Network::ZcashTestnet, RocksDbMigration::Verify)?;
    test_migration(&alias, RocksDbMigration::Apply)?;
    let selected = RocksDbCanonicalStore::active_path(&root)?;
    assert_ne!(selected, root);
    assert_eq!(RocksDbCanonicalStore::active_path(&alias)?, selected);
    let mut reader = open_migration_reader(&alias, &temp.path().join("secondary"))?;
    assert_eq!(reader.bounded_open.db.path(), selected);
    test_migration(&alias, RocksDbMigration::Prune)?;
    reader.try_catch_up()?;
    assert!(alias.is_symlink());
    assert_eq!(
        reopen_migrated_store(&alias)?.bounded_open.db.path(),
        selected
    );

    let mut set = ActiveSet::read(&root)?;
    set.migration = Some(Migration {
        target: generation::new_id(&root)?,
        version: 3,
        phase: Phase::Prepare,
    });
    set.persist(&root)?;
    assert!(matches!(
        RocksDbCanonicalStore::read_ready_summary(&alias),
        Err(CanonicalStoreError::Header(
            crate::StoreAdmissionError::MigrationInProgress
        ))
    ));
    assert_eq!(
        test_migration(&alias, RocksDbMigration::Status)?.status,
        "in_progress"
    );
    Ok(())
}

#[cfg(unix)]
#[test]
fn migration_reader_follows_the_original_root_after_alias_retargeting() -> TestResult {
    use std::os::unix::fs::symlink;

    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    let other = temp.path().join("other");
    let alias = temp.path().join("alias");
    for path in [&root, &other] {
        drop(published_loaded_store(path, BlockHeight::new(3))?);
    }
    symlink(&root, &alias)?;
    let mut reader = open_migration_reader(&alias, &temp.path().join("secondary"))?;
    std::fs::remove_file(&alias)?;
    symlink(&other, &alias)?;
    test_migration(&root, RocksDbMigration::Apply)?;
    assert!(matches!(
        reader.try_catch_up(),
        Err(CanonicalStoreError::GenerationChanged)
    ));
    reader.try_catch_up()?;
    assert_eq!(
        reader.bounded_open.db.path(),
        RocksDbCanonicalStore::active_path(&root)?
    );
    assert_eq!(RocksDbCanonicalStore::active_path(&alias)?, other);
    Ok(())
}

#[test]
fn migration_missing_pointer_cannot_resurrect_a_superseded_source() -> TestResult {
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    test_migration(&root, RocksDbMigration::Apply)?;
    std::fs::remove_file(temp.path().join("canonical.active"))?;
    for err in [
        reopen_migrated_store(&root).err(),
        open_migration_reader(&root, &temp.path().join("secondary")).err(),
    ] {
        let err = err.ok_or("opened the superseded source")?;
        assert!(
            matches!(
                err.downcast_ref::<CanonicalStoreError>(),
                Some(CanonicalStoreError::Header(
                    crate::StoreAdmissionError::MigrationInProgress
                ))
            ),
            "{err}"
        );
    }
    assert!(test_migration(&root, RocksDbMigration::Apply).is_err());
    Ok(())
}

#[test]
fn migration_pointer_error_invalidates_the_view_until_a_successful_catchup() -> TestResult {
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    let mut reader = open_migration_reader(&root, &temp.path().join("secondary"))?;
    let pointer = temp.path().join("canonical.active");
    std::fs::write(&pointer, b"broken")?;
    assert!(matches!(
        reader.try_catch_up(),
        Err(CanonicalStoreError::PathUnavailable { .. })
    ));
    assert!(!reader.has_admitted_view());
    std::fs::remove_file(pointer)?;
    reader.try_catch_up()?;
    assert!(reader.has_admitted_view());
    Ok(())
}

#[cfg(unix)]
#[test]
fn migration_rejects_a_changed_cursor_key_on_resumed_verification() -> TestResult {
    assert_resumed_verification_refuses("cursor authentication", |target| {
        change_sibling_control(target, |control| control.cursor_auth_key[0] ^= 1)
    })
}

#[cfg(unix)]
#[test]
fn migration_rejects_a_changed_writer_policy_on_resumed_verification() -> TestResult {
    let raised = CanonicalReorgPolicy::new(101)?;
    assert_resumed_verification_refuses("store control", |target| {
        change_sibling_control(target, |control| {
            control.revised_reorg_policy = Some(raised);
        })
    })
}

#[cfg(unix)]
#[test]
fn migration_rejects_a_different_database_with_identical_control_and_history() -> TestResult {
    use crate::canonical_store::rocksdb::open_existing_primary;

    assert_resumed_verification_refuses("database identity", |target| {
        let budget = RocksDbResourceBudget::for_local_tests();
        let checkpoint = target.with_extension("checkpoint");
        std::fs::rename(target, &checkpoint)?;
        drop(published_loaded_store(target, BlockHeight::new(3))?);
        let original = open_existing_primary(&checkpoint, budget)?;
        let replacement = open_existing_primary(target, budget)?;
        assert_ne!(
            original.db.get_db_identity()?,
            replacement.db.get_db_identity()?
        );
        for key in [crate::STORE_HEADER_KEY, STORE_CONTROL_KEY] {
            replacement
                .db
                .put(key, original.db.get(key)?.ok_or("missing identity")?)?;
        }
        Ok(())
    })
}

#[cfg(unix)]
fn change_sibling_control(
    target: &Path,
    change: impl FnOnce(&mut crate::canonical_store::control::DecodedStoreControl),
) -> TestResult {
    let sibling = crate::canonical_store::rocksdb::open_existing_primary(
        target,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let bytes = sibling
        .db
        .get(STORE_CONTROL_KEY)?
        .ok_or("missing sibling control")?;
    let mut control = decode_store_control(target, &bytes)?;
    let CanonicalStoreBuildState::Ready(ready) = control.build_state else {
        return Err("unready migration fixture".into());
    };
    change(&mut control);
    let changed = encode_ready_store_control_with_revisions(
        &control.build_plan,
        control.cursor_auth_key,
        &ready,
        control.revisions(),
    )?;
    sibling.db.put(STORE_CONTROL_KEY, changed)?;
    Ok(())
}

#[cfg(unix)]
fn assert_resumed_verification_refuses(
    expected: &str,
    change: impl FnOnce(&Path) -> TestResult,
) -> TestResult {
    use crate::generation;
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_loaded_store(&root, BlockHeight::new(3))?);
    process_crash::run_crash_child(
        "canonical_store::builder::tests::migration::migration_crash_child",
        &root,
        "migration.verify",
    )?;
    let set = generation::ActiveSet::read(&root)?;
    let target = generation::path(&root, set.migration.ok_or("no pending generation")?.target)?;
    change(&target)?;
    let result = test_migration(&root, RocksDbMigration::Apply);
    assert!(
        matches!(
            &result,
            Err(CanonicalStoreError::AdmissionRefused { reason, .. }) if reason.contains(expected)
        ),
        "{result:?}"
    );
    assert!(generation::ActiveSet::read(&root)? == set);
    test_migration(&root, RocksDbMigration::Abort)?;
    drop(reopen_migrated_store(&root)?);
    Ok(())
}
