//! Offline canonical migration. Only the sibling is opened for writes.

use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
};

use rust_rocksdb::{DB, Options, WriteBatch, WriteOptions, checkpoint::Checkpoint};
use serde::Serialize;
use zinder_core::Network;

use super::{
    CANONICAL_HEADER, CanonicalStoreBuildState, CanonicalStoreError as Error,
    RocksDbCanonicalStore,
    construction_manifest::{
        CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME, copy_construction_manifest,
    },
    control::{DecodedStoreControl, decode_store_control},
    rocksdb::{
        CheckpointVerification, STORE_CONTROL_KEY, canonical_column_family_descriptors,
        open_canonical_admission_probe,
    },
    settled_segments::{
        snapshot::snapshot_pinned_segments, store_access::read_all_settled_segment_entries,
    },
};
use crate::{
    MIGRATION_JOURNAL_KEY, RocksDbOpenRole, RocksDbResourceBudget, STORE_HEADER_KEY,
    StoreAdmissionError, StoreHeader,
    generation::{self, ActiveSet, Migration, Phase},
    open_bounded_rocksdb,
};

/// An offline operation on the canonical store at its configured logical path.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum RocksDbMigration {
    /// Inspect the installed schema and pending work without changing the store.
    Status,
    /// Apply every adjacent step up to the binary's schema.
    Apply,
    /// Verify READY publication, immutable segments, and the full replay digest from a cold open.
    Verify,
    /// Discard the unpublished generation, leaving the active store intact.
    Abort,
    /// Remove superseded canonical generations after checking the active one.
    Prune,
}

/// Migration state for operator diagnostics.
#[derive(Debug, Serialize)]
pub struct MigrationStatus {
    /// Current physical schema. Absent until the writer creates the store.
    pub schema_version: Option<u16>,
    /// Schema required by this binary.
    pub target_version: u16,
    /// Whether a migration needs to run or resume.
    pub status: &'static str,
    /// Superseded generations still available for rollback.
    pub retained_generations: usize,
    /// Durable phase to resume after interruption.
    phase: Option<Phase>,
}

trait Step: Sync {
    fn from(&self) -> u16;
    fn to(&self) -> u16;
    fn inputs(&self) -> &[&str];
    fn raises_floor(&self) -> bool;

    /// Read one bounded batch from the checkpoint. The next cursor is synced
    /// with the transformed rows. Returning None completes this step.
    fn batch(
        &self,
        db: &DB,
        cursor: &[u8],
        writes: &mut WriteBatch,
    ) -> Result<Option<Vec<u8>>, Error>;
}

const STEPS: &[&dyn Step] = &[];

fn adjacent(steps: &[&'static dyn Step], from: u16) -> Option<&'static dyn Step> {
    steps
        .iter()
        .copied()
        .find(|step| step.from() == from && from.checked_add(1) == Some(step.to()))
}

pub(crate) fn has_path(from: u16, to: u16) -> bool {
    contiguous(STEPS, from, to)
}

fn contiguous(steps: &[&'static dyn Step], from: u16, to: u16) -> bool {
    (from..to).all(|version| adjacent(steps, version).is_some())
}

fn io_at(path: &Path) -> impl Fn(io::Error) -> Error + '_ {
    |source| Error::PathUnavailable {
        path: path.to_owned(),
        source,
    }
}

fn rocks(source: rust_rocksdb::Error) -> Error {
    Error::RocksDbOperation {
        operation: "canonical migration",
        source,
    }
}

fn control(path: &Path, db: &DB, network: Network) -> Result<DecodedStoreControl, Error> {
    let bytes = db
        .get(STORE_CONTROL_KEY)
        .map_err(rocks)?
        .ok_or_else(|| Error::admission(path, "missing canonical control"))?;
    let stored = decode_store_control(path, &bytes)?;
    super::rocksdb::validate_store_network(path, stored.network, network)?;
    Ok(stored)
}

fn header(db: &DB) -> Result<StoreHeader, Error> {
    let bytes = db
        .get(STORE_HEADER_KEY)
        .map_err(rocks)?
        .ok_or(StoreAdmissionError::RebuildRequired)?;
    Ok(CANONICAL_HEADER.decode(&bytes)?)
}

impl RocksDbCanonicalStore {
    /// Resolves the selected physical generation. An unpublished migration fences runtime opens.
    pub fn active_path(root: &Path) -> Result<PathBuf, Error> {
        generation::path(root, Self::active_generation(root)?).map_err(io_at(root))
    }

    pub(super) fn active_generation(root: &Path) -> Result<u64, Error> {
        Ok(Self::admitted_generations(root)?.current)
    }

    pub(super) fn admitted_generations(root: &Path) -> Result<ActiveSet, Error> {
        let set = ActiveSet::read(root).map_err(io_at(root))?;
        if set.migration.is_some() {
            return Err(StoreAdmissionError::MigrationInProgress.into());
        }
        Ok(set)
    }

    /// Runs one offline migration operation. A fresh directory is left for the writer to build.
    pub fn migrate(
        root: &Path,
        network: Network,
        action: RocksDbMigration,
    ) -> Result<MigrationStatus, Error> {
        Runner {
            root,
            network,
            steps: STEPS,
            target: CANONICAL_HEADER.schema_version,
        }
        .run(action)
    }
}

struct Runner<'a> {
    root: &'a Path,
    network: Network,
    steps: &'a [&'static dyn Step],
    target: u16,
}

impl Runner<'_> {
    fn verify(&self, path: &Path, version: u16) -> Result<[u8; 32], Error> {
        let opened = open_canonical_admission_probe(
            path,
            RocksDbResourceBudget::read_only_probe_defaults(),
        )?;
        if super::rocksdb::admit_header_for_schema(&opened.db, self.target)? != version {
            return Err(Error::admission(
                path,
                "unexpected migration verification schema",
            ));
        }
        let stored = control(path, &opened.db, self.network)?;
        drop(opened);
        let evidence = RocksDbCanonicalStore::cold_admit_checkpoint(
            path,
            self.network,
            stored.build_plan.raw_blob_retention(),
            stored.effective_reorg_policy(),
            CheckpointVerification::FullReplay {
                reader_schema: self.target,
            },
        )?;
        Ok(evidence.ready_evidence.visible_sequence_digest)
    }

    fn run(&self, action: RocksDbMigration) -> Result<MigrationStatus, Error> {
        let root = self.root;
        let set = ActiveSet::read(root).map_err(io_at(root))?;
        let source = generation::path(root, set.current).map_err(io_at(root))?;
        let mut report = MigrationStatus {
            schema_version: None,
            target_version: self.target,
            status: "empty",
            retained_generations: set.retained.len(),
            phase: set.migration.map(|job| job.phase),
        };
        if !source.try_exists().map_err(io_at(&source))? {
            if action == RocksDbMigration::Verify {
                return Err(Error::StoreNotReady { path: source });
            }
            return Ok(report);
        }
        let opened = open_canonical_admission_probe(
            &source,
            RocksDbResourceBudget::read_only_probe_defaults(),
        )?;
        let db = &opened.db;
        if db.get(MIGRATION_JOURNAL_KEY).map_err(rocks)?.is_some() {
            return Err(StoreAdmissionError::MigrationInProgress.into());
        }
        let stored = header(db)?;
        if stored.compat_floor > self.target {
            return Err(StoreAdmissionError::StoreNewerThanBinary.into());
        }
        report.schema_version = Some(stored.schema_version);
        report.status = if set.migration.is_some() {
            "in_progress"
        } else if stored.schema_version >= self.target {
            "current"
        } else if contiguous(self.steps, stored.schema_version, self.target) {
            "migration_required"
        } else {
            return Err(StoreAdmissionError::RebuildRequired.into());
        };
        control(&source, db, self.network)?;
        match action {
            RocksDbMigration::Status => return Ok(report),
            RocksDbMigration::Apply
                if stored.schema_version >= self.target && set.migration.is_none() =>
            {
                return Ok(report);
            }
            RocksDbMigration::Abort if set.migration.is_none() => return Ok(report),
            RocksDbMigration::Verify | RocksDbMigration::Prune if set.migration.is_some() => {
                return Err(StoreAdmissionError::MigrationInProgress.into());
            }
            RocksDbMigration::Verify => {
                self.verify(&source, stored.schema_version)?;
                return Ok(report);
            }
            RocksDbMigration::Apply | RocksDbMigration::Abort | RocksDbMigration::Prune => {}
        }
        let sequence = db.latest_sequence_number();
        drop(opened);
        self.change(action, set, &source, sequence)?;
        self.run(RocksDbMigration::Status)
    }

    fn change(
        &self,
        action: RocksDbMigration,
        mut set: ActiveSet,
        source: &Path,
        sequence: u64,
    ) -> Result<(), Error> {
        let root = self.root;
        let _lock = offline_lock(source)?;
        if ActiveSet::read(root).map_err(io_at(root))? != set {
            return Err(Error::admission(root, "active generation changed"));
        }
        let opened = open_canonical_admission_probe(
            source,
            RocksDbResourceBudget::read_only_probe_defaults(),
        )?;
        let db = &opened.db;
        if db.latest_sequence_number() != sequence {
            return Err(Error::admission(
                root,
                "canonical writer advanced during migration planning",
            ));
        }
        let stored = header(db)?;
        match action {
            RocksDbMigration::Abort => {
                control(source, db, self.network)?;
                if let Some(job) = set.migration.take() {
                    remove_tree(&generation::path(root, job.target).map_err(io_at(root))?)?;
                    set.persist(root).map_err(io_at(root))?;
                }
            }
            RocksDbMigration::Apply => self.apply(set, source, db, stored)?,
            RocksDbMigration::Prune => {
                self.verify(source, stored.schema_version)?;
                for &id in &set.retained {
                    prune(&generation::path(root, id).map_err(io_at(root))?, id)?;
                }
                set.finish_prune(root).map_err(io_at(root))?;
            }
            RocksDbMigration::Status | RocksDbMigration::Verify => {}
        }
        Ok(())
    }

    fn apply(
        &self,
        mut set: ActiveSet,
        source: &Path,
        db: &DB,
        stored: StoreHeader,
    ) -> Result<(), Error> {
        let root = self.root;
        let CanonicalStoreBuildState::Ready(ready) = control(source, db, self.network)?.build_state
        else {
            return Err(Error::StoreNotReady {
                path: source.to_owned(),
            });
        };
        let mut job = match set.migration {
            Some(job) if job.version == self.target && self.target > stored.schema_version => job,
            Some(_) => return Err(StoreAdmissionError::MigrationInProgress.into()),
            None => Migration {
                target: generation::new_id(root).map_err(io_at(root))?,
                version: self.target,
                phase: Phase::Prepare,
            },
        };
        let target = generation::path(root, job.target).map_err(io_at(root))?;
        loop {
            set.migration = Some(job);
            set.persist(root).map_err(io_at(root))?;
            super::crash_point(match job.phase {
                Phase::Prepare => "migration.prepare",
                Phase::Transform => "migration.transform",
                Phase::Verify => "migration.verify",
            });
            match job.phase {
                Phase::Prepare => {
                    remove_tree(&target)?;
                    Checkpoint::new(db)
                        .and_then(|checkpoint| {
                            checkpoint.create_checkpoint_with_log_size(&target, u64::MAX)
                        })
                        .map_err(rocks)?;
                    copy_offline_wals(source, &target).map_err(io_at(&target))?;
                    let snapshot = open_canonical_admission_probe(
                        &target,
                        RocksDbResourceBudget::read_only_probe_defaults(),
                    )?;
                    if snapshot.db.latest_sequence_number() != db.latest_sequence_number() {
                        return Err(Error::admission(&target, "incomplete migration checkpoint"));
                    }
                    drop(snapshot);
                    copy_construction_manifest(source, &target)?;
                    snapshot_pinned_segments(
                        source,
                        &target,
                        &read_all_settled_segment_entries(db)?,
                    )?;
                    job.phase = Phase::Transform;
                }
                Phase::Transform => {
                    self.transform(&target)?;
                    job.phase = Phase::Verify;
                }
                Phase::Verify => {
                    if self.verify(&target, job.version)? != ready.visible_sequence_digest {
                        return Err(Error::admission(
                            &target,
                            "migration changed the canonical sequence digest",
                        ));
                    }
                    set.publish(root, job.target).map_err(io_at(root))?;
                    super::crash_point("migration.published");
                    return Ok(());
                }
            }
        }
    }

    fn transform(&self, path: &Path) -> Result<(), Error> {
        let opened = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path },
            RocksDbResourceBudget::canonical_writer_defaults(),
            canonical_column_family_descriptors,
        )
        .map_err(rocks)?;
        let db = &opened.db;
        let mut options = WriteOptions::default();
        options.set_sync(true);
        let mut stored = header(db)?;
        while stored.schema_version < self.target {
            let step = adjacent(self.steps, stored.schema_version)
                .ok_or(StoreAdmissionError::RebuildRequired)?;
            for input in step.inputs() {
                if db.cf_handle(input).is_none() {
                    return Err(Error::admission(
                        path,
                        format!("missing migration input {input}"),
                    ));
                }
            }
            let cursor = db
                .get(MIGRATION_JOURNAL_KEY)
                .map_err(rocks)?
                .unwrap_or_default();
            let mut writes = WriteBatch::default();
            if let Some(next) = step.batch(db, &cursor, &mut writes)? {
                if next == cursor {
                    return Err(Error::admission(path, "migration cursor stalled"));
                }
                writes.put(MIGRATION_JOURNAL_KEY, next);
            } else {
                stored.schema_version = step.to();
                if step.raises_floor() {
                    stored.compat_floor = step.to();
                }
                stored.initialize(&mut writes);
                writes.delete(MIGRATION_JOURNAL_KEY);
            }
            if writes.size_in_bytes() > 16 * 1024 * 1024 {
                return Err(Error::admission(path, "migration batch exceeds 16 MiB"));
            }
            db.write_opt(&writes, &options).map_err(rocks)?;
            super::crash_point(if stored.schema_version == step.to() {
                "migration.step_complete"
            } else if cursor.is_empty() {
                "migration.first_batch"
            } else {
                "migration.batch"
            });
        }
        if stored.schema_version != self.target {
            return Err(Error::admission(path, "unexpected migration target schema"));
        }
        Ok(())
    }
}

// A read-only checkpoint cannot flush recovered memtables and can omit
// their WALs. The offline lock keeps these files stable through the copy.
fn copy_offline_wals(source: &Path, target: &Path) -> io::Result<()> {
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().is_some_and(|ext| ext == "log")
            && path
                .file_stem()
                .and_then(|id| id.to_str())
                .is_some_and(|id| id.parse::<u64>().is_ok())
            && entry.file_type()?.is_file()
        {
            let mut wal = tempfile::NamedTempFile::new_in(target)?;
            io::copy(&mut File::open(path)?, &mut wal)?;
            wal.as_file().sync_all()?;
            wal.persist(target.join(entry.file_name()))?;
        }
    }
    File::open(target)?.sync_all()
}

fn offline_lock(source: &Path) -> Result<File, Error> {
    let file = File::options()
        .write(true)
        .open(source.join("LOCK"))
        .map_err(io_at(source))?;
    file.try_lock()
        .map_err(|error| Error::admission(source, error.to_string()))?;
    #[cfg(unix)]
    rustix::fs::fcntl_lock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive).map_err(
        |error| Error::admission(source, format!("stop the writer before migration: {error}")),
    )?;
    Ok(file)
}

fn remove_tree(path: &Path) -> Result<(), Error> {
    if path.try_exists().map_err(io_at(path))? {
        fs::remove_dir_all(path).map_err(io_at(path))?;
    }
    Ok(())
}

fn prune(path: &Path, id: u64) -> Result<(), Error> {
    if !path.try_exists().map_err(io_at(path))? {
        if id == 0 {
            fs::create_dir(path).map_err(io_at(path))?;
        }
        return Ok(());
    }
    let _directory = generation::lock_retired(path).map_err(io_at(path))?;
    if id != 0 {
        return fs::remove_dir_all(path).map_err(io_at(path));
    }

    // The logical root can also contain independently owned materialized views.
    // A previous destroy may have removed CURRENT before the last table or WAL.
    DB::destroy(&Options::default(), path).map_err(rocks)?;
    remove_tree(&path.join(crate::SEGMENTS_DIR_NAME))?;
    for name in [
        CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME,
        crate::SEGMENTS_MANIFEST_FILE_NAME,
        super::settled_segments::verification_record::SEGMENT_VERIFICATION_RECORD_FILE_NAME,
    ] {
        let file = path.join(name);
        if file.try_exists().map_err(io_at(&file))? {
            fs::remove_file(&file).map_err(io_at(&file))?;
        }
    }
    // DestroyDB can remove an empty directory. Ingest still stages progress
    // records under the logical root after the new generation is selected.
    fs::create_dir_all(path).map_err(io_at(path))?;
    File::open(path)
        .and_then(|root| root.sync_all())
        .map_err(io_at(path))?;
    super::crash_point("migration.prune_root_synced");
    Ok(())
}

#[cfg(test)]
pub(super) fn migrate_snapshot_fixture(root: &Path, network: Network) -> Result<(), Error> {
    let migrate = |action| {
        if CANONICAL_HEADER.schema_version == 1 {
            test_runner(root, network, false).run(action)
        } else {
            RocksDbCanonicalStore::migrate(root, network, action)
        }
    };
    let installed = migrate(RocksDbMigration::Apply)?;
    assert_eq!(installed.schema_version, Some(installed.target_version));
    migrate(RocksDbMigration::Verify)?;
    Ok(())
}

#[cfg(test)]
pub(super) fn test_migration(
    root: &Path,
    action: RocksDbMigration,
) -> Result<MigrationStatus, Error> {
    test_runner(root, Network::ZcashTestnet, false).run(action)
}

#[cfg(all(test, unix))]
pub(super) fn test_migration_raising_floor(
    root: &Path,
    action: RocksDbMigration,
) -> Result<MigrationStatus, Error> {
    test_runner(root, Network::ZcashTestnet, true).run(action)
}

#[cfg(test)]
fn test_runner(root: &Path, network: Network, raise_floor: bool) -> Runner<'_> {
    struct NoOp<const RAISE_FLOOR: bool>;

    impl<const RAISE_FLOOR: bool> Step for NoOp<RAISE_FLOOR> {
        fn from(&self) -> u16 {
            1
        }
        fn to(&self) -> u16 {
            2
        }
        fn inputs(&self) -> &[&str] {
            &["block_header"]
        }
        fn raises_floor(&self) -> bool {
            RAISE_FLOOR
        }
        fn batch(
            &self,
            db: &DB,
            cursor: &[u8],
            _: &mut WriteBatch,
        ) -> Result<Option<Vec<u8>>, Error> {
            let persisted = db.get(MIGRATION_JOURNAL_KEY).map_err(rocks)?;
            assert_eq!(persisted.as_deref().unwrap_or_default(), cursor);
            Ok(match cursor {
                [] => Some(vec![1]),
                [1] => Some(vec![2]),
                last => {
                    assert_eq!(last, [2]);
                    None
                }
            })
        }
    }

    let runner = Runner {
        root,
        network,
        steps: if raise_floor {
            &[&NoOp::<true>]
        } else {
            &[&NoOp::<false>]
        },
        target: 2,
    };
    assert!(contiguous(runner.steps, 1, 2));
    assert!(!contiguous(runner.steps, 1, 3));
    runner
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical_store::{
        construction_manifest::{
            CanonicalConstructionFamilyEvidence, golden_ready_evidence,
            read_construction_manifest_binding, replace_fixture_family_evidence,
        },
        control::encode_ready_store_control_with_revisions,
        rocksdb::SUBTREE_ROOT_COLUMN_FAMILY,
        subtree_load::{decode_subtree_root, encode_subtree_root_value},
    };
    use zinder_testkit::formats;

    #[test]
    fn golden_format_canonical_migrated_equals_rebuilt() -> eyre::Result<()> {
        let version = CANONICAL_HEADER.schema_version;
        assert!(
            has_path(1, version),
            "canonical: register every adjacent migration from v1"
        );
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("canonical");
        let network = Network::ZcashRegtest;
        let mut fixture = formats::regtest_writer()?;
        let fresh = temp.path().join("rebuilt");
        fixture
            .take_canonical_primary()?
            .create_owner_checkpoint_physical(&fresh)?;
        if version == 1 {
            formats::v1_checkpoint("canonical", &fresh, &root)?;
        } else {
            formats::restore_v1_checkpoint("canonical", &root)?;
        }
        let production = Runner {
            root: &root,
            network,
            steps: STEPS,
            target: version,
        };
        migrate_and_compare(&production, &fresh)?;
        formats::vector(
            "canonical",
            version,
            "canonical.json",
            &serde_json::to_vec_pretty(&formats::family_digests(&fresh)?)?,
        )?;
        Ok(())
    }

    fn migrate_and_compare(runner: &Runner<'_>, fresh: &Path) -> eyre::Result<()> {
        let budget = RocksDbResourceBudget::for_local_tests();
        let original = open_canonical_admission_probe(runner.root, budget)?;
        let from = header(&original.db)?.schema_version;
        let key = control(runner.root, &original.db, runner.network)?.cursor_auth_key;
        let historical = read_construction_manifest_binding(runner.root)?;
        drop(original);
        let installed = runner.run(RocksDbMigration::Apply)?;
        assert_eq!(installed.schema_version, Some(runner.target));
        let current = RocksDbCanonicalStore::active_path(runner.root)?;
        // Cold admission authenticates both READY bindings before any normalization.
        assert_eq!(
            runner.verify(&current, runner.target)?,
            runner.verify(fresh, runner.target)?,
            "canonical: migrated sequence differs from rebuild"
        );
        assert_eq!(
            read_construction_manifest_binding(&current)?,
            historical,
            "canonical: migration replaced the source construction manifest"
        );
        let rebuilt = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path: fresh },
            budget,
            canonical_column_family_descriptors,
        )?;
        let stored = control(fresh, &rebuilt.db, runner.network)?;
        let CanonicalStoreBuildState::Ready(mut ready) = stored.build_state else {
            return Err(eyre::eyre!("canonical: rebuilt store is not READY"));
        };
        if from == runner.target {
            ready = golden_ready_evidence(fresh, &current, ready)?;
        } else {
            // A re-encoded family has new construction evidence. Migration retains the old proof.
            ready.construction_manifest_version = historical.version;
            ready.construction_manifest_sha256 = historical.sha256;
        }
        fs::remove_file(fresh.join(CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME))?;
        copy_construction_manifest(&current, fresh)?;
        let encoded = encode_ready_store_control_with_revisions(
            &stored.build_plan,
            key,
            &ready,
            stored.revisions(),
        )?;
        rebuilt.db.put(STORE_CONTROL_KEY, encoded)?;
        drop(rebuilt);
        assert_eq!(
            formats::family_digests(&current)?,
            formats::family_digests(fresh)?,
            "canonical: migrated rows differ from rebuilt rows"
        );
        Ok(())
    }

    struct ReencodeSubtrees;

    impl Step for ReencodeSubtrees {
        fn from(&self) -> u16 {
            1
        }
        fn to(&self) -> u16 {
            2
        }
        fn inputs(&self) -> &[&str] {
            &[SUBTREE_ROOT_COLUMN_FAMILY]
        }
        fn raises_floor(&self) -> bool {
            false
        }

        fn batch(
            &self,
            db: &DB,
            _: &[u8],
            writes: &mut WriteBatch,
        ) -> Result<Option<Vec<u8>>, Error> {
            let family = db
                .cf_handle(SUBTREE_ROOT_COLUMN_FAMILY)
                .ok_or(StoreAdmissionError::RebuildRequired)?;
            for row in db.iterator_cf(&family, rust_rocksdb::IteratorMode::Start) {
                let (key, mut encoded) = row.map_err(rocks)?;
                encoded.reverse();
                let subtree = decode_subtree_root(&key, &encoded)?;
                writes.put_cf(&family, key, encode_subtree_root_value(&subtree));
            }
            Ok(None)
        }
    }

    #[test]
    fn golden_format_reencoded_subtrees_keep_the_source_construction_proof() -> eyre::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("source");
        let expected = temp.path().join("expected");
        formats::restore_v1_checkpoint("canonical", &root)?;
        formats::restore_v1_checkpoint("canonical", &expected)?;
        write_expected_header(&expected, &ReencodeSubtrees)?;
        let runner = Runner {
            root: &root,
            network: Network::ZcashRegtest,
            steps: &[&ReencodeSubtrees],
            target: 2,
        };

        // Model a predecessor whose subtree values used the opposite byte order.
        let source = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path: &root },
            RocksDbResourceBudget::for_local_tests(),
            canonical_column_family_descriptors,
        )?;
        let stored = control(&root, &source.db, runner.network)?;
        let CanonicalStoreBuildState::Ready(mut ready) = stored.build_state else {
            return Err(eyre::eyre!("canonical: source is not READY"));
        };
        let family = source
            .db
            .cf_handle(SUBTREE_ROOT_COLUMN_FAMILY)
            .ok_or_else(|| eyre::eyre!("missing subtree roots"))?;
        let mut writes = WriteBatch::default();
        let mut evidence =
            CanonicalConstructionFamilyEvidence::accumulator(SUBTREE_ROOT_COLUMN_FAMILY);
        for row in source
            .db
            .iterator_cf(&family, rust_rocksdb::IteratorMode::Start)
        {
            let (key, mut encoded) = row?;
            encoded.reverse();
            evidence.observe(&key, &encoded)?;
            writes.put_cf(&family, key, encoded);
        }
        let binding = replace_fixture_family_evidence(&root, evidence.finish())?;
        assert_ne!(binding, read_construction_manifest_binding(&expected)?);
        ready.construction_manifest_sha256 = binding.sha256;
        writes.put(
            STORE_CONTROL_KEY,
            encode_ready_store_control_with_revisions(
                &stored.build_plan,
                stored.cursor_auth_key,
                &ready,
                stored.revisions(),
            )?,
        );
        source.db.write(&writes)?;
        drop(family);
        drop(source);
        migrate_and_compare(&runner, &expected)
    }

    #[test]
    fn golden_format_canonical_noop_migrates_v1() -> eyre::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("source");
        let expected = temp.path().join("expected");
        formats::restore_v1_checkpoint("canonical", &root)?;
        formats::restore_v1_checkpoint("canonical", &expected)?;
        let runner = test_runner(&root, Network::ZcashRegtest, false);
        let step = runner.steps[0];
        let before = runner.run(RocksDbMigration::Status)?;
        assert_eq!(before.schema_version, Some(step.from()));
        write_expected_header(&expected, step)?;

        let status = runner.run(RocksDbMigration::Apply)?;
        assert_eq!(status.schema_version, Some(step.to()));
        let migrated = RocksDbCanonicalStore::active_path(&root)?;
        assert_ne!(migrated, root);
        assert_eq!(
            runner.verify(&migrated, step.to())?,
            runner.verify(&expected, step.to())?,
            "canonical: no-op migration changed the sequence"
        );
        assert_eq!(
            formats::family_digests(&migrated)?,
            formats::family_digests(&expected)?,
            "canonical: no-op migration changed rows beyond the header"
        );
        Ok(())
    }

    fn write_expected_header(path: &Path, step: &dyn Step) -> eyre::Result<()> {
        let expected = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path },
            RocksDbResourceBudget::for_local_tests(),
            canonical_column_family_descriptors,
        )?;
        let mut stored = header(&expected.db)?;
        assert_eq!(stored.schema_version, step.from());
        stored.schema_version = step.to();
        let mut writes = WriteBatch::default();
        stored.initialize(&mut writes);
        expected.db.write(&writes)?;
        Ok(())
    }
}
