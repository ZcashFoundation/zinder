//! In-place schema upgrades of the canonical `RocksDB` store.
//!
//! The writer runs them when it starts with a newer binary. Each step adds
//! one column family and fills it from an existing one. It never changes or
//! removes a row the source schema wrote, so an interrupted step leaves the
//! source data whole.
//!
//! The store's [header file](crate::store_header_file) orders the work:
//!
//! 1. record the step's journal, before anything changes;
//! 2. create the family, then fill it in synced batches;
//! 3. record the new schema and remove the journal, once every row is there.
//!
//! The journal fences every open in between. The next start finds the same
//! journal and continues after the last row the new family holds.

use std::{collections::BTreeSet, path::Path};

use rust_rocksdb::{
    ColumnFamilyDescriptor, DB, DEFAULT_COLUMN_FAMILY_NAME, IteratorMode, Options, WriteBatch,
    WriteOptions,
};
use sha2::{Digest as _, Sha256};
use zinder_core::Network;

use super::{
    CanonicalStoreBuildState, CanonicalStoreError, RocksDbCanonicalStore,
    control::decode_store_control,
    rocksdb::{CanonicalColumnFamilyOptions, STORE_CONTROL_KEY},
    stored_set::CANONICAL_DATA_COLUMN_FAMILIES,
};
use crate::{
    RocksDbResourceBudget,
    kv::{RocksDbOpenRole, open_bounded_rocksdb},
    schema_admission::{
        AdmissionContext, AdmissionRole, Disposition, MigrationJournal, MigrationStep,
        SchemaSupport, SchemaVersion, SchemaWork, StepProgress, StoreEngine, StoreHeader,
        StoreIdentity, UpgradePlan,
    },
    store_header_file::{self, Rebuild, StoreLocationError},
};

/// Rows written by one synced batch. Unit-test stores hold only a few rows.
const BATCH_ROWS: usize = if cfg!(test) { 2 } else { 256 };

/// Derives the new family's row from one source row's key and bytes.
type DeriveRow = fn(&[u8], &[u8]) -> Result<Vec<u8>, CanonicalStoreError>;

/// One step: a column family added to the store and filled from another.
#[derive(Clone, Debug)]
pub(super) struct FamilyBackfill {
    step: MigrationStep,
    source: &'static str,
    target: &'static str,
    derive_row: DeriveRow,
}

impl FamilyBackfill {
    /// Declares the step from `from` to the next schema.
    ///
    /// Admission requires the exact column-family set, so no older binary
    /// opens the result, and the step raises the floor to its target schema.
    /// `row_format` names the rows `derive_row` returns. It is part of the
    /// step's checksum, so changing the rows must change it.
    #[cfg_attr(
        not(any(test, zinder_migration_rehearsal)),
        expect(dead_code, reason = "no released schema has a step yet")
    )]
    pub(super) fn new(
        from: SchemaVersion,
        (source, target): (&'static str, &'static str),
        row_format: &str,
        derive_row: DeriveRow,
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
}

/// What [`RocksDbCanonicalStore::upgrade_schema`] did.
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

/// The steps this binary can run, oldest first.
fn steps() -> Vec<FamilyBackfill> {
    #[cfg(zinder_migration_rehearsal)]
    return super::rehearsal_step::steps();
    #[cfg(not(zinder_migration_rehearsal))]
    Vec::new()
}

/// The schema support that `steps` give a binary, or `None` when they do not
/// form one chain.
fn support_with(steps: &[FamilyBackfill]) -> Option<SchemaSupport> {
    let Some(last) = steps.last() else {
        return Some(BASELINE);
    };
    SchemaSupport::new(
        StoreEngine::RocksDb,
        StoreIdentity::Canonical,
        last.step.to(),
        last.step.compat_floor(),
        steps.iter().map(|backfill| backfill.step.clone()).collect(),
    )
}

const BASELINE: SchemaSupport =
    SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::Canonical);

impl RocksDbCanonicalStore {
    /// Returns the canonical `RocksDB` schema this binary supports, with the
    /// steps that upgrade an older store to it.
    #[must_use]
    pub fn schema_support() -> SchemaSupport {
        support_with(&steps()).unwrap_or(BASELINE)
    }

    /// Upgrades the store at `path` to this binary's schema, in place.
    ///
    /// Only the canonical writer calls this, before it opens the store. The
    /// upgrade holds `RocksDB`'s exclusive lock throughout, and readers wait
    /// until it finishes. It resumes a step an earlier call left unfinished.
    /// `stop` is asked between batches.
    ///
    /// # Errors
    ///
    /// Returns [`CanonicalStoreError::StoreNotReady`] for a store whose
    /// construction never finished, which is rebuilt rather than upgraded,
    /// and any failure to read, lock, or write the store. A journal that was
    /// already recorded stays, so a later call continues.
    pub fn upgrade_schema(
        path: impl AsRef<Path>,
        network: Network,
        resource_budget: RocksDbResourceBudget,
        stop: impl Fn() -> bool,
    ) -> Result<SchemaUpgrade, CanonicalStoreError> {
        upgrade_with(path.as_ref(), network, resource_budget, &steps(), &stop)
    }
}

fn upgrade_with(
    path: &Path,
    network: Network,
    resource_budget: RocksDbResourceBudget,
    steps: &[FamilyBackfill],
    stop: &dyn Fn() -> bool,
) -> Result<SchemaUpgrade, CanonicalStoreError> {
    let Some(plan) = pending_plan(path, network, steps)? else {
        return Ok(SchemaUpgrade::NotPending);
    };
    let families =
        DB::list_cf(&Options::default(), path).map_err(rocksdb("upgrade family discovery"))?;
    validate_source_families(path, &families, &plan, steps)?;
    let opened = open_bounded_rocksdb(
        RocksDbOpenRole::ExistingPrimary { path },
        resource_budget,
        |cache, budget| {
            let options = CanonicalColumnFamilyOptions::new(cache, budget);
            families
                .iter()
                .filter(|name| *name != DEFAULT_COLUMN_FAMILY_NAME)
                .map(|name| ColumnFamilyDescriptor::new(name, options.for_family(name).clone()))
                .collect()
        },
    )
    .map_err(rocksdb("upgrade open"))?;
    // RocksDB's lock now keeps every other writer out, so the plan holds.
    if pending_plan(path, network, steps)?.as_ref() != Some(&plan) {
        return Err(CanonicalStoreError::admission(
            path,
            "the store header changed while the upgrade opened the store",
        ));
    }
    require_ready(path, &opened.db, network)?;
    let options = CanonicalColumnFamilyOptions::new(&opened.block_cache, resource_budget);
    let mut upgrade = StoreUpgrade {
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
            .ok_or_else(|| {
                CanonicalStoreError::admission(path, "the planned upgrade step has no runner")
            })?;
        if !upgrade.run(backfill)? {
            return Ok(SchemaUpgrade::Stopped);
        }
    }
    Ok(SchemaUpgrade::Finished(upgrade.header))
}

/// Whether `families` are the data families some schema this binary opens was
/// constructed with.
///
/// A construction manifest keeps the families of the schema that built the
/// store. An upgrade adds families and does not rewrite the manifest.
pub(super) fn is_construction_family_set(families: &BTreeSet<&str>) -> bool {
    is_construction_set_with(families, CANONICAL_DATA_COLUMN_FAMILIES.into(), &steps())
}

fn is_construction_set_with(
    families: &BTreeSet<&str>,
    mut of_schema: BTreeSet<&str>,
    steps: &[FamilyBackfill],
) -> bool {
    for backfill in steps.iter().rev() {
        if *families == of_schema {
            return true;
        }
        of_schema.remove(backfill.target);
    }
    *families == of_schema
}

/// The upgrade the header file asks the writer to run now, if any.
fn pending_plan(
    path: &Path,
    network: Network,
    steps: &[FamilyBackfill],
) -> Result<Option<UpgradePlan>, CanonicalStoreError> {
    let support = support_with(steps).ok_or_else(|| {
        CanonicalStoreError::admission(path, "this binary's upgrade steps do not form one chain")
    })?;
    let observation = RocksDbCanonicalStore::observe_schema(path)?;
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
fn validate_source_families(
    path: &Path,
    observed: &[String],
    plan: &UpgradePlan,
    steps: &[FamilyBackfill],
) -> Result<(), CanonicalStoreError> {
    let source_schema = plan.source().schema();
    let mut expected: Vec<&str> = CANONICAL_DATA_COLUMN_FAMILIES
        .into_iter()
        .filter(|name| steps.iter().all(|backfill| backfill.target != *name))
        .collect();
    expected.push(DEFAULT_COLUMN_FAMILY_NAME);
    expected.extend(
        steps
            .iter()
            .filter(|backfill| backfill.step.to() <= source_schema)
            .map(|backfill| backfill.target),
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
    Err(CanonicalStoreError::admission(
        path,
        format!(
            "column families {observed:?} do not match schema {source_schema}, which has {expected:?}"
        ),
    ))
}

/// Requires a finished canonical store of `network` before a step starts.
fn require_ready(path: &Path, db: &DB, network: Network) -> Result<(), CanonicalStoreError> {
    let encoded = db
        .get(STORE_CONTROL_KEY)
        .map_err(rocksdb("upgrade control read"))?
        .ok_or_else(|| CanonicalStoreError::admission(path, "store identity is absent"))?;
    let control = decode_store_control(path, &encoded)?;
    if control.network != network {
        return Err(CanonicalStoreError::admission(
            path,
            "the store control record and its header name different networks",
        ));
    }
    match control.build_state {
        CanonicalStoreBuildState::Ready(_) => Ok(()),
        CanonicalStoreBuildState::Building => Err(CanonicalStoreError::StoreNotReady {
            path: path.to_path_buf(),
        }),
    }
}

struct StoreUpgrade<'store> {
    path: &'store Path,
    db: &'store DB,
    options: &'store CanonicalColumnFamilyOptions,
    /// The header the store records until the running step finishes.
    header: StoreHeader,
    stop: &'store dyn Fn() -> bool,
}

impl StoreUpgrade<'_> {
    /// Runs one step to its end. Returns `false` when `stop` ended it early.
    fn run(&mut self, backfill: &FamilyBackfill) -> Result<bool, CanonicalStoreError> {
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
            return Err(CanonicalStoreError::admission(
                self.path,
                "the upgrade step names an invalid floor",
            ));
        };
        let journal = journal.with_compatibility(step.compatibility());
        let total_rows = self.count_rows(backfill.source)?;
        self.record(self.header, Some(journal))?;
        super::crash_point("canonical.schema_upgrade.after_journal");
        if self.db.cf_handle(backfill.target).is_none() {
            self.db
                .create_cf(backfill.target, self.options.for_family(backfill.target))
                .map_err(rocksdb("upgrade family creation"))?;
        }
        super::crash_point("canonical.schema_upgrade.after_family");
        tracing::info!(
            target: "zinder::store",
            event = "canonical_schema_step_started",
            from_schema = step.from().get(),
            to_schema = step.to().get(),
            completed_rows = self.count_rows(backfill.target)?,
            total_rows,
            "upgrading the canonical store in place"
        );
        let Some(completed_rows) = self.fill(backfill, journal, total_rows)? else {
            return Ok(false);
        };
        if completed_rows != total_rows {
            return Err(CanonicalStoreError::admission(
                self.path,
                format!(
                    "upgrade to schema {} filled {completed_rows} of {total_rows} rows",
                    step.to()
                ),
            ));
        }
        super::crash_point("canonical.schema_upgrade.before_header");
        self.record(upgraded, None)?;
        self.header = upgraded;
        tracing::info!(
            target: "zinder::store",
            event = "canonical_schema_step_finished",
            from_schema = step.from().get(),
            to_schema = step.to().get(),
            total_rows,
            "upgraded the canonical store"
        );
        Ok(true)
    }

    /// Copies the rows the target does not hold yet, and returns how many it
    /// holds then, or `None` when `stop` ended it early.
    fn fill(
        &self,
        backfill: &FamilyBackfill,
        journal: MigrationJournal,
        total_rows: u64,
    ) -> Result<Option<u64>, CanonicalStoreError> {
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
            IteratorMode::From(key, rust_rocksdb::Direction::Forward)
        });
        let mut rows = self
            .db
            .iterator_cf(&source, start)
            .skip_while(|row| matches!(row, Ok((key, _)) if Some(key) == last_key.as_ref()));
        let mut durable = WriteOptions::default();
        durable.set_sync(true);
        loop {
            if (self.stop)() {
                return Ok(None);
            }
            let mut batch = WriteBatch::default();
            for row in rows.by_ref().take(BATCH_ROWS) {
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
            super::crash_point("canonical.schema_upgrade.after_batch");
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
    ) -> Result<(), CanonicalStoreError> {
        store_header_file::replace(self.path, header, Rebuild::Finished, journal).map_err(
            |StoreLocationError { path, source }| CanonicalStoreError::PathUnavailable {
                path,
                source,
            },
        )
    }

    fn count_rows(&self, family: &str) -> Result<u64, CanonicalStoreError> {
        let family = self.family(family)?;
        self.db
            .iterator_cf(&family, IteratorMode::Start)
            .try_fold(0_u64, |rows, row| row.map(|_| rows.saturating_add(1)))
            .map_err(rocksdb("upgrade row count"))
    }

    fn family(
        &self,
        name: &str,
    ) -> Result<std::sync::Arc<rust_rocksdb::BoundColumnFamily<'_>>, CanonicalStoreError> {
        self.db.cf_handle(name).ok_or_else(|| {
            CanonicalStoreError::admission(self.path, format!("column family {name} is absent"))
        })
    }
}

fn rocksdb(operation: &'static str) -> impl Fn(rust_rocksdb::Error) -> CanonicalStoreError {
    move |source| CanonicalStoreError::RocksDbOperation { operation, source }
}

#[cfg(test)]
#[path = "schema_upgrade_tests.rs"]
mod tests;
