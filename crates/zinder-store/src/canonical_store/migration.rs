//! Offline canonical migration under the source primary lock.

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
        CheckpointVerification, STORE_CONTROL_KEY, open_canonical_admission_probe,
        open_existing_primary,
    },
    settled_segments::{
        snapshot::snapshot_pinned_segments, store_access::read_all_settled_segment_entries,
    },
};
use crate::{
    MIGRATION_JOURNAL_KEY, RocksDbResourceBudget, STORE_HEADER_KEY, StoreAdmissionError,
    StoreHeader,
    generation::{self, ActiveSet, Migration, Phase},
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

// This marker lives outside the database so rollback can restore the retained
// rows unchanged. A missing pointer must never silently select the old database.
const SUPERSEDED: &str = ".zinder-superseded";

fn superseded(path: &Path) -> Result<bool, Error> {
    path.join(SUPERSEDED).try_exists().map_err(io_at(path))
}

fn mark_superseded(path: &Path) -> Result<(), Error> {
    File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join(SUPERSEDED))
        .and_then(|marker| marker.sync_all())
        .map_err(io_at(path))?;
    File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(io_at(path))
}

fn clear_superseded(path: &Path) -> Result<(), Error> {
    match fs::remove_file(path.join(SUPERSEDED)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        other => other.map_err(io_at(path))?,
    }
    File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(io_at(path))
}

impl RocksDbCanonicalStore {
    /// Resolves the selected physical generation. An unpublished migration fences runtime opens.
    pub fn active_path(root: &Path) -> Result<PathBuf, Error> {
        let root = generation::logical_root(root).map_err(io_at(root))?;
        generation::path(&root, Self::active_generation(&root)?).map_err(io_at(&root))
    }

    pub(super) fn active_generation(root: &Path) -> Result<u64, Error> {
        Ok(Self::admitted_generations(root)?.current)
    }

    fn admitted_generations(root: &Path) -> Result<ActiveSet, Error> {
        loop {
            let set = ActiveSet::read(root).map_err(io_at(root))?;
            if set.migration.is_some() {
                return Err(StoreAdmissionError::MigrationInProgress.into());
            }
            if !superseded(&generation::path(root, set.current).map_err(io_at(root))?)? {
                return Ok(set);
            }
            if ActiveSet::read(root).map_err(io_at(root))?.current == set.current {
                return Err(StoreAdmissionError::MigrationInProgress.into());
            }
        }
    }

    // A cutover can invalidate even a failed open (for example during prune).
    // Only return a handle or a refusal for the generation still selected after
    // the primary lock or secondary attachment has been acquired.
    pub(super) fn open_selected<T>(
        root: &Path,
        mut attach: impl FnMut(&Path, &ActiveSet, PathBuf, File) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let root = &generation::logical_root(root).map_err(io_at(root))?;
        loop {
            let set = Self::admitted_generations(root)?;
            let path = generation::path(root, set.current).map_err(io_at(root))?;
            let opened = generation::pin(&path)
                .map_err(io_at(&path))
                .and_then(|pin| attach(root, &set, path, pin));
            if Self::active_generation(root)? == set.current {
                return opened;
            }
        }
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
    fn verify(
        &self,
        path: &Path,
        version: u16,
        source: Option<(&DB, &DecodedStoreControl)>,
    ) -> Result<[u8; 32], Error> {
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
        if let Some((db, original)) = source {
            if evidence.database_identity != db.get_db_identity().map_err(rocks)? {
                return Err(Error::admission(
                    path,
                    "migration changed the database identity",
                ));
            }
            if stored.cursor_auth_key != original.cursor_auth_key {
                return Err(Error::admission(
                    path,
                    "migration changed the cursor authentication key",
                ));
            }
            if let CanonicalStoreBuildState::Ready(ready) = original.build_state
                && evidence.ready_evidence.visible_sequence_digest != ready.visible_sequence_digest
            {
                return Err(Error::admission(
                    path,
                    "migration changed the canonical sequence digest",
                ));
            }
            // The physical schema lives in the header. All decoded control fields,
            // including the original construction proof and writer revisions, survive.
            if &stored != original {
                return Err(Error::admission(
                    path,
                    "migration changed canonical store control",
                ));
            }
        }
        Ok(evidence.ready_evidence.visible_sequence_digest)
    }

    fn run(&self, action: RocksDbMigration) -> Result<MigrationStatus, Error> {
        let root = generation::logical_root(self.root).map_err(io_at(self.root))?;
        Runner {
            root: &root,
            ..*self
        }
        .run_selected(action)
    }

    fn run_selected(&self, action: RocksDbMigration) -> Result<MigrationStatus, Error> {
        let root = self.root;
        let set = ActiveSet::read(root).map_err(io_at(root))?;
        let source = generation::path(root, set.current).map_err(io_at(root))?;
        if superseded(&source)? && !set.migration.is_some_and(|job| job.phase == Phase::Verify) {
            return Err(StoreAdmissionError::MigrationInProgress.into());
        }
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
                self.verify(&source, stored.schema_version, None)?;
                return Ok(report);
            }
            RocksDbMigration::Apply | RocksDbMigration::Abort | RocksDbMigration::Prune => {}
        }
        let sequence = db.latest_sequence_number();
        drop(opened);
        self.change(action, set, &source, sequence)?;
        self.run_selected(RocksDbMigration::Status)
    }

    fn change(
        &self,
        action: RocksDbMigration,
        mut set: ActiveSet,
        source: &Path,
        sequence: u64,
    ) -> Result<(), Error> {
        let root = self.root;
        let _pin = generation::pin(source).map_err(io_at(source))?;
        // RocksDB checks its in-process registry before opening LOCK. Closing a
        // second descriptor here would release the process's POSIX record lock.
        let opened =
            open_existing_primary(source, RocksDbResourceBudget::canonical_writer_defaults())
                .map_err(|error| {
                    Error::admission(source, format!("stop the writer before migration: {error}"))
                })?;
        if ActiveSet::read(root).map_err(io_at(root))? != set {
            return Err(Error::admission(root, "active generation changed"));
        }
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
                    clear_superseded(source)?;
                    set.persist(root).map_err(io_at(root))?;
                }
            }
            RocksDbMigration::Apply => self.apply(set, source, db, stored)?,
            RocksDbMigration::Prune => {
                self.verify(source, stored.schema_version, None)?;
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
        let original = control(source, db, self.network)?;
        if !matches!(original.build_state, CanonicalStoreBuildState::Ready(_)) {
            return Err(Error::StoreNotReady {
                path: source.to_owned(),
            });
        }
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
                        .and_then(|checkpoint| checkpoint.create_checkpoint(&target))
                        .map_err(rocks)?;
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
                    self.verify(&target, job.version, Some((db, &original)))?;
                    mark_superseded(source)?;
                    super::crash_point("migration.superseded");
                    set.publish(root, job.target).map_err(io_at(root))?;
                    super::crash_point("migration.published");
                    return Ok(());
                }
            }
        }
    }

    fn transform(&self, path: &Path) -> Result<(), Error> {
        let opened =
            open_existing_primary(path, RocksDbResourceBudget::canonical_writer_defaults())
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
        SUPERSEDED,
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
        let mut writer = fixture.take_canonical_primary()?;
        writer.create_owner_checkpoint_physical(&fresh)?;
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
        let restored = RocksDbCanonicalStore::open_ready(
            &root,
            &zinder_testkit::sample_regtest_upgrade_activations(),
            crate::RawBlobRetention::All,
            crate::CanonicalReorgPolicy::new(2)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let fence = writer.event_fence();
        for height in [
            writer.sequence_checkpoint().through().height,
            fence.visible_tip().height,
        ] {
            let expected = writer
                .compact_block_at(height)?
                .ok_or_else(|| eyre::eyre!("canonical: missing compact block at {height:?}"))?;
            assert!(
                expected.transactions().iter().any(|tx| {
                    !tx.data.sapling_spends.is_empty()
                        && !tx.data.sapling_outputs.is_empty()
                        && !tx.data.orchard_actions.is_empty()
                        && !tx.data.ironwood_actions.is_empty()
                }),
                "canonical: missing shielded compact fields at {height:?}"
            );
            assert_eq!(restored.compact_block_at(height)?, Some(expected));
        }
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
            runner.verify(&current, runner.target, None)?,
            runner.verify(fresh, runner.target, None)?,
            "canonical: migrated sequence differs from rebuild"
        );
        assert_eq!(
            read_construction_manifest_binding(&current)?,
            historical,
            "canonical: migration replaced the source construction manifest"
        );
        let rebuilt = open_existing_primary(fresh, budget)?;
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
        let source = open_existing_primary(&root, RocksDbResourceBudget::for_local_tests())?;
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
            runner.verify(&migrated, step.to(), None)?,
            runner.verify(&expected, step.to(), None)?,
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
        let expected = open_existing_primary(path, RocksDbResourceBudget::for_local_tests())?;
        let mut stored = header(&expected.db)?;
        assert_eq!(stored.schema_version, step.from());
        stored.schema_version = step.to();
        let mut writes = WriteBatch::default();
        stored.initialize(&mut writes);
        expected.db.write(&writes)?;
        Ok(())
    }
}

#[cfg(test)]
type OpenHook = fn(&Path) -> Result<(), Error>;

#[cfg(test)]
thread_local! {
    pub(super) static DURING_OPEN: std::cell::Cell<Option<OpenHook>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(super) fn during_open(root: &Path) -> Result<(), Error> {
    if let Some(hook) = DURING_OPEN.take() {
        hook(root)?;
    }
    Ok(())
}
