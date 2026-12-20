//! In-place schema steps of a `RocksDB` store that add one column family.
//!
//! The canonical store and the wallet store both run their steps through
//! [`upgrade`]. A store's writer calls it when it starts with a newer binary.
//! Each step adds one column family and fills it from an existing one. It
//! never changes or removes a row the source schema wrote, so an interrupted
//! step leaves the source data whole.
//!
//! The store's [header file](crate::store_header_file) orders the work:
//!
//! 1. record the step's journal, before anything changes;
//! 2. create the family, then fill it in synced batches;
//! 3. record the new schema and remove the journal, once every row is there.
//!
//! The journal fences every open in between. The next start finds the same
//! journal and continues after the last row the new family holds.

use std::{
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
};

use rust_rocksdb::{
    BoundColumnFamily, Cache, ColumnFamilyDescriptor, DB, DEFAULT_COLUMN_FAMILY_NAME, Direction,
    IteratorMode, Options, WriteBatch, WriteOptions,
};
use sha2::{Digest as _, Sha256};
use zinder_core::Network;

use crate::{
    RocksDbResourceBudget,
    kv::{BoundedRocksDbOpen, RocksDbOpenRole, open_bounded_rocksdb},
    schema_admission::{
        AdmissionContext, AdmissionRole, Disposition, MigrationJournal, MigrationStep,
        SchemaSupport, SchemaVersion, SchemaWork, StepProgress, StoreEngine, StoreHeader,
        StoreIdentity, UpgradePlan,
    },
    store_header_file::{self, Rebuild, StoreLocationError},
};

/// Derives the new family's row from one source row's key and bytes.
pub type DeriveRow<E> = fn(&[u8], &[u8]) -> Result<Vec<u8>, E>;

/// One step: a column family added to the store and filled from another.
pub struct FamilyBackfill<E> {
    step: MigrationStep,
    source: &'static str,
    target: &'static str,
    derive_row: DeriveRow<E>,
}

impl<E> fmt::Debug for FamilyBackfill<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FamilyBackfill")
            .field("step", &self.step)
            .field("source", &self.source)
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}

impl<E> FamilyBackfill<E> {
    /// Declares the step from `from` to the next schema.
    ///
    /// Admission requires the exact column-family set, so no older binary
    /// opens the result, and the step raises the floor to its target schema.
    /// `row_format` names the rows `derive_row` returns. It is part of the
    /// step's checksum, so changing the rows must change it.
    ///
    /// Returns `None` when no schema follows `from`.
    #[must_use]
    pub fn new(
        from: SchemaVersion,
        (source, target): (&'static str, &'static str),
        row_format: &str,
        derive_row: DeriveRow<E>,
    ) -> Option<Self> {
        let to = SchemaVersion::new(from.get().checked_add(1)?)?;
        let definition = format!("{from}>{to}:{source}>{target}:{row_format}");
        let checksum = Sha256::digest(definition.as_bytes()).into();
        Some(Self {
            step: MigrationStep::new(from, to, to, checksum)?,
            source,
            target,
            derive_row,
        })
    }

    /// The step admission plans for this backfill.
    #[must_use]
    pub const fn step(&self) -> &MigrationStep {
        &self.step
    }

    /// The column family this step adds.
    #[must_use]
    pub const fn target(&self) -> &'static str {
        self.target
    }
}

/// What an in-place upgrade did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum SchemaUpgrade {
    /// The store has no upgrade this binary can run. Opening it reports why
    /// when it is not usable.
    NotPending,
    /// Every pending step finished, and the store records this header.
    Finished(StoreHeader),
    /// The caller stopped it between batches. The next call continues.
    Stopped,
}

/// Where a test can kill an upgrade. Each store maps these to its own named
/// crash points, which only its unit-test build arms.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackfillCrashPoint {
    /// The journal is recorded, and nothing else has changed.
    AfterJournal,
    /// The new family exists and holds no row this run wrote.
    AfterFamily,
    /// One more batch of rows is durable.
    AfterBatch,
    /// Every row is durable, and the header still names the source schema.
    BeforeHeader,
}

/// Why an upgrade stopped, before the store that ran it names the failure in
/// its own error type.
#[derive(Debug, thiserror::Error)]
pub enum FamilyBackfillError {
    /// The store, its header, or this binary's steps do not allow the step.
    #[error("schema step refused for {path:?}: {reason}")]
    Refused {
        /// The store the step would have changed.
        path: PathBuf,
        /// What does not match.
        reason: String,
    },
    /// `RocksDB` failed to read, lock, or write the store.
    #[error("RocksDB {operation} failed: {source}")]
    RocksDb {
        /// The operation that failed.
        operation: &'static str,
        /// The engine's failure.
        #[source]
        source: rust_rocksdb::Error,
    },
    /// The header file could not be read or replaced.
    #[error(transparent)]
    HeaderFile(#[from] StoreLocationError),
}

fn refused(path: &Path, reason: impl Into<String>) -> FamilyBackfillError {
    FamilyBackfillError::Refused {
        path: path.to_path_buf(),
        reason: reason.into(),
    }
}

fn rocksdb(operation: &'static str) -> impl Fn(rust_rocksdb::Error) -> FamilyBackfillError {
    move |source| FamilyBackfillError::RocksDb { operation, source }
}

/// What [`upgrade`] needs to know about the store it changes.
pub trait BackfillStore {
    /// The store's error type.
    type Error: From<FamilyBackfillError>;
    /// The store's column-family options, bound to one block cache.
    type FamilyOptions;

    /// The store's identity in its header.
    const IDENTITY: StoreIdentity;
    /// The store's name in log lines, such as `canonical`.
    const NAME: &'static str;
    /// The log event of a step that starts or continues.
    const STARTED_EVENT: &'static str;
    /// The log event of a step that finished.
    const FINISHED_EVENT: &'static str;
    /// Rows written by one synced batch.
    const BATCH_ROWS: usize;

    /// The data column families of this binary's schema. Families that a
    /// step adds may be listed. [`upgrade`] takes them out for the schemas
    /// before that step.
    fn data_families() -> Vec<&'static str>;

    /// Builds the options every family of the store opens with.
    fn family_options(
        block_cache: &Cache,
        resource_budget: RocksDbResourceBudget,
    ) -> Self::FamilyOptions;

    /// The options of the column family `name`.
    fn options_for(options: &Self::FamilyOptions, name: &str) -> Options;

    /// Requires a finished store of `network` before a step starts.
    ///
    /// # Errors
    ///
    /// Returns the store's own error when its construction never finished or
    /// its control record names another network.
    fn require_ready(
        path: &Path,
        opened: &BoundedRocksDbOpen,
        network: Network,
    ) -> Result<(), Self::Error>;

    /// Lets a test of the store kill the process at `point`.
    fn crash_point(point: BackfillCrashPoint);
}

/// The schema support that `steps` give a binary, or `None` when they do not
/// form one chain.
#[must_use]
pub fn support_with<E>(
    identity: StoreIdentity,
    steps: &[FamilyBackfill<E>],
) -> Option<SchemaSupport> {
    let Some(last) = steps.last() else {
        return Some(SchemaSupport::baseline(StoreEngine::RocksDb, identity));
    };
    SchemaSupport::new(
        StoreEngine::RocksDb,
        identity,
        last.step.to(),
        last.step.compat_floor(),
        steps.iter().map(|backfill| backfill.step.clone()).collect(),
    )
}

/// The column families a store at `schema` holds, besides the default one:
/// `data_families` without the family of every step that ends after `schema`.
#[must_use]
pub fn families_at<E>(
    schema: SchemaVersion,
    data_families: &[&'static str],
    steps: &[FamilyBackfill<E>],
) -> Vec<&'static str> {
    let mut families: Vec<&'static str> = data_families
        .iter()
        .copied()
        .filter(|name| steps.iter().all(|backfill| backfill.target != *name))
        .collect();
    families.extend(
        steps
            .iter()
            .filter(|backfill| backfill.step.to() <= schema)
            .map(|backfill| backfill.target),
    );
    families
}

/// Upgrades the store at `path` to the schema `steps` end at, in place.
///
/// Only the store's writer calls this, before it opens the store. The upgrade
/// holds `RocksDB`'s exclusive lock throughout, and readers wait until it
/// finishes. It resumes a step an earlier call left unfinished. `stop` is
/// asked between batches.
///
/// # Errors
///
/// Returns the error of [`BackfillStore::require_ready`] for a store whose
/// construction never finished, and any failure to read, lock, or write the
/// store. A journal that was already recorded stays, so a later call
/// continues.
pub fn upgrade<S: BackfillStore>(
    path: &Path,
    network: Network,
    resource_budget: RocksDbResourceBudget,
    steps: &[FamilyBackfill<S::Error>],
    stop: &dyn Fn() -> bool,
) -> Result<SchemaUpgrade, S::Error> {
    // Every header replacement below must land beside the database this
    // call opens, so a link in `path` is resolved once, here.
    let resolved = path.canonicalize().ok();
    let path = resolved.as_deref().unwrap_or(path);
    let Some(plan) = pending_plan::<S>(path, network, steps)? else {
        return Ok(SchemaUpgrade::NotPending);
    };
    let families =
        DB::list_cf(&Options::default(), path).map_err(rocksdb("upgrade family discovery"))?;
    validate_source_families::<S>(path, &families, &plan, steps)?;
    let opened = open_bounded_rocksdb(
        RocksDbOpenRole::ExistingPrimary { path },
        resource_budget,
        |cache, budget| {
            let options = S::family_options(cache, budget);
            families
                .iter()
                .filter(|name| *name != DEFAULT_COLUMN_FAMILY_NAME)
                .map(|name| ColumnFamilyDescriptor::new(name, S::options_for(&options, name)))
                .collect()
        },
    )
    .map_err(rocksdb("upgrade open"))?;
    // RocksDB's lock now keeps every other writer out, so the plan holds.
    if pending_plan::<S>(path, network, steps)?.as_ref() != Some(&plan) {
        return Err(refused(
            path,
            "the store header changed while the upgrade opened the store",
        )
        .into());
    }
    S::require_ready(path, &opened, network)?;
    let options = S::family_options(&opened.block_cache, resource_budget);
    let mut upgrade = StoreUpgrade::<S> {
        path,
        db: &opened.db,
        options: &options,
        header: plan.source(),
        stop,
    };
    for step in plan.steps() {
        let backfill = steps
            .iter()
            .find(|backfill| backfill.step == *step)
            .ok_or_else(|| refused(path, "the planned upgrade step has no runner"))?;
        if !upgrade.run(backfill)? {
            return Ok(SchemaUpgrade::Stopped);
        }
    }
    Ok(SchemaUpgrade::Finished(upgrade.header))
}

/// The upgrade the header file asks the writer to run now, if any.
fn pending_plan<S: BackfillStore>(
    path: &Path,
    network: Network,
    steps: &[FamilyBackfill<S::Error>],
) -> Result<Option<UpgradePlan>, FamilyBackfillError> {
    let support = support_with(S::IDENTITY, steps)
        .ok_or_else(|| refused(path, "this binary's upgrade steps do not form one chain"))?;
    let observation = store_header_file::observe(path)?;
    let disposition = AdmissionContext::new(support, network)
        .assess(observation)
        .disposition(AdmissionRole::Writer);
    if let Disposition::Perform(SchemaWork::Upgrade(plan)) = disposition {
        return Ok(Some(plan));
    }
    Ok(None)
}

/// Requires exactly the families of the plan's source schema, and allows the
/// one its unfinished step may already have created.
fn validate_source_families<S: BackfillStore>(
    path: &Path,
    observed: &[String],
    plan: &UpgradePlan,
    steps: &[FamilyBackfill<S::Error>],
) -> Result<(), FamilyBackfillError> {
    let source_schema = plan.source().schema();
    let mut expected = families_at(source_schema, &S::data_families(), steps);
    // The default family goes after the baseline ones and before the ones
    // that steps added, which is the order refusals have always listed.
    let added = steps
        .iter()
        .filter(|backfill| backfill.step.to() <= source_schema)
        .count();
    expected.insert(
        expected.len().saturating_sub(added),
        DEFAULT_COLUMN_FAMILY_NAME,
    );
    let resumed_target = plan.resumes().and_then(|_| {
        steps
            .iter()
            .find(|backfill| backfill.step.from() == source_schema)
            .map(|backfill| backfill.target)
    });
    let complete = expected
        .iter()
        .all(|name| observed.iter().any(|found| found == name));
    let known = observed
        .iter()
        .all(|found| expected.contains(&found.as_str()) || resumed_target == Some(found.as_str()));
    if complete && known {
        return Ok(());
    }
    Err(refused(
        path,
        format!(
            "column families {observed:?} do not match schema {source_schema}, which has {expected:?}"
        ),
    ))
}

struct StoreUpgrade<'store, S: BackfillStore> {
    path: &'store Path,
    db: &'store DB,
    options: &'store S::FamilyOptions,
    /// The header the store records until the running step finishes.
    header: StoreHeader,
    stop: &'store dyn Fn() -> bool,
}

impl<S: BackfillStore> StoreUpgrade<'_, S> {
    /// Runs one step to its end. Returns `false` when `stop` ended it early.
    fn run(&mut self, backfill: &FamilyBackfill<S::Error>) -> Result<bool, S::Error> {
        let step = &backfill.step;
        let upgraded = StoreHeader::new(
            self.header.identity(),
            self.header.network(),
            step.to(),
            step.compat_floor(),
        );
        let (Some(upgraded), Some(journal)) = (
            upgraded,
            MigrationJournal::new(step.from(), step.to(), step.compat_floor(), step.checksum()),
        ) else {
            return Err(refused(self.path, "the upgrade step names an invalid floor").into());
        };
        let journal = journal.with_compatibility(step.compatibility());
        let total_rows = self.count_rows(backfill.source)?;
        self.record(self.header, Some(journal))?;
        S::crash_point(BackfillCrashPoint::AfterJournal);
        if self.db.cf_handle(backfill.target).is_none() {
            #[allow(
                clippy::disallowed_methods,
                reason = "in-place schema backfill adds one new column family to an already-open store"
            )]
            self.db
                .create_cf(
                    backfill.target,
                    &S::options_for(self.options, backfill.target),
                )
                .map_err(rocksdb("upgrade family creation"))?;
        }
        S::crash_point(BackfillCrashPoint::AfterFamily);
        tracing::info!(
            target: "zinder::store",
            event = S::STARTED_EVENT,
            from_schema = step.from().get(),
            to_schema = step.to().get(),
            completed_rows = self.count_rows(backfill.target)?,
            total_rows,
            "upgrading the {} store in place",
            S::NAME
        );
        let Some(completed_rows) = self.fill(backfill, journal, total_rows)? else {
            return Ok(false);
        };
        if completed_rows != total_rows {
            return Err(refused(
                self.path,
                format!(
                    "upgrade to schema {} filled {completed_rows} of {total_rows} rows",
                    step.to()
                ),
            )
            .into());
        }
        S::crash_point(BackfillCrashPoint::BeforeHeader);
        self.record(upgraded, None)?;
        self.header = upgraded;
        tracing::info!(
            target: "zinder::store",
            event = S::FINISHED_EVENT,
            from_schema = step.from().get(),
            to_schema = step.to().get(),
            total_rows,
            "upgraded the {} store",
            S::NAME
        );
        Ok(true)
    }

    /// Copies the rows the target does not hold yet, and returns how many it
    /// holds then, or `None` when `stop` ended it early.
    fn fill(
        &self,
        backfill: &FamilyBackfill<S::Error>,
        journal: MigrationJournal,
        total_rows: u64,
    ) -> Result<Option<u64>, S::Error> {
        let target = self.family(backfill.target)?;
        let mut completed_rows = self.count_rows(backfill.target)?;
        let last_key = self
            .db
            .iterator_cf(&target, IteratorMode::End)
            .next()
            .transpose()
            .map_err(rocksdb("upgrade cursor read"))?
            .map(|(key, _)| key);
        let source = self.family(backfill.source)?;
        let start = last_key.as_deref().map_or(IteratorMode::Start, |key| {
            IteratorMode::From(key, Direction::Forward)
        });
        let mut rows = self
            .db
            .iterator_cf_opt(
                &source,
                crate::canonical_store::uncached_read_options(),
                start,
            )
            .skip_while(|row| matches!(row, Ok((key, _)) if Some(key) == last_key.as_ref()));
        let mut durable = WriteOptions::default();
        durable.set_sync(true);
        loop {
            if (self.stop)() {
                return Ok(None);
            }
            let mut batch = WriteBatch::default();
            for row in rows.by_ref().take(S::BATCH_ROWS) {
                let (key, encoded) = row.map_err(rocksdb("upgrade source read"))?;
                batch.put_cf(&target, &key, (backfill.derive_row)(&key, &encoded)?);
            }
            if batch.is_empty() {
                return Ok(Some(completed_rows));
            }
            let batch_rows = u64::try_from(batch.len()).unwrap_or(u64::MAX);
            self.db
                .write_opt(&batch, &durable)
                .map_err(rocksdb("upgrade batch write"))?;
            S::crash_point(BackfillCrashPoint::AfterBatch);
            completed_rows = completed_rows.saturating_add(batch_rows);
            if let Some(progress) = StepProgress::new(completed_rows, total_rows) {
                self.record(self.header, Some(journal.with_progress(progress)))?;
            }
        }
    }

    fn record(
        &self,
        header: StoreHeader,
        journal: Option<MigrationJournal>,
    ) -> Result<(), FamilyBackfillError> {
        Ok(store_header_file::replace(
            self.path,
            header,
            Rebuild::Finished,
            journal,
        )?)
    }

    fn count_rows(&self, family: &str) -> Result<u64, FamilyBackfillError> {
        let family = self.family(family)?;
        self.db
            .iterator_cf_opt(
                &family,
                crate::canonical_store::uncached_read_options(),
                IteratorMode::Start,
            )
            .try_fold(0_u64, |rows, row| row.map(|_| rows.saturating_add(1)))
            .map_err(rocksdb("upgrade row count"))
    }

    fn family(&self, name: &str) -> Result<Arc<BoundColumnFamily<'_>>, FamilyBackfillError> {
        self.db
            .cf_handle(name)
            .ok_or_else(|| refused(self.path, format!("column family {name} is absent")))
    }
}
