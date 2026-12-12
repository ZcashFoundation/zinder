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
        "migration.batch",
        "migration.verify",
    ] {
        let temp = TempDir::new()?;
        let root = temp.path().join("canonical");
        drop(published_loaded_store(&root, BlockHeight::new(2))?);
        process_crash::run_crash_child(
            "canonical_store::builder::tests::migration::migration_crash_child",
            &root,
            point,
        )?;
        let status = test_migration(&root, RocksDbMigration::Abort)?;
        assert_eq!(status.schema_version, Some(1));
        assert_eq!(RocksDbCanonicalStore::active_path(&root)?, root);
        assert!(RocksDbCanonicalStore::read_ready_summary(&root)?.is_some());
    }
    Ok(())
}
