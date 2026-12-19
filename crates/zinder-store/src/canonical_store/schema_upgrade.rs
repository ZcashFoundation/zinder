//! In-place schema upgrades of the canonical `RocksDB` store.
//!
//! The writer runs them when it starts with a newer binary, through the
//! [runner](crate::family_backfill) it shares with the wallet store. This
//! module names the canonical store's steps, families, and readiness check.

use std::{collections::BTreeSet, path::Path};

use rust_rocksdb::{Cache, Options};
use zinder_core::Network;

use super::{
    CanonicalBuildLock, CanonicalStoreBuildState, CanonicalStoreError, RocksDbCanonicalStore,
    control::decode_store_control,
    rocksdb::{CanonicalColumnFamilyOptions, STORE_CONTROL_KEY},
    stored_set::CANONICAL_DATA_COLUMN_FAMILIES,
};
use crate::{
    RocksDbResourceBudget,
    family_backfill::{self, BackfillCrashPoint, BackfillStore, FamilyBackfillError},
    kv::BoundedRocksDbOpen,
    schema_admission::{SchemaSupport, StoreEngine, StoreIdentity},
    store_header_file::StoreLocationError,
};

pub use crate::family_backfill::SchemaUpgrade;

/// Rows written by one synced batch. Unit-test stores hold only a few rows.
const BATCH_ROWS: usize = if cfg!(test) { 2 } else { 256 };

/// One step: a column family added to the store and filled from another.
pub(super) type FamilyBackfill = family_backfill::FamilyBackfill<CanonicalStoreError>;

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
    family_backfill::support_with(StoreIdentity::Canonical, steps)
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
    /// upgrade acquires the path's [`CanonicalBuildLock`] before reading the
    /// header or opening the database, and holds `RocksDB`'s exclusive lock
    /// throughout so readers wait until it finishes. It resumes a step an
    /// earlier call left unfinished. `stop` is asked between batches.
    ///
    /// # Errors
    ///
    /// Returns [`CanonicalStoreError::BuildInProgress`] when another process
    /// holds the build lock, [`CanonicalStoreError::StoreNotReady`] for a store
    /// whose construction never finished, which is rebuilt rather than upgraded,
    /// and any failure to read, lock, or write the store. A journal that was
    /// already recorded stays, so a later call continues.
    pub fn upgrade_schema(
        path: impl AsRef<Path>,
        network: Network,
        resource_budget: RocksDbResourceBudget,
        stop: impl Fn() -> bool,
    ) -> Result<SchemaUpgrade, CanonicalStoreError> {
        let path = path.as_ref();
        let build_lock = CanonicalBuildLock::acquire(path)?;
        Self::upgrade_schema_with_lock(path, network, resource_budget, &build_lock, stop)
    }

    /// Upgrades the store at `path` while the caller holds the canonical
    /// store's [`CanonicalBuildLock`].
    pub fn upgrade_schema_with_lock(
        path: impl AsRef<Path>,
        network: Network,
        resource_budget: RocksDbResourceBudget,
        build_lock: &CanonicalBuildLock,
        stop: impl Fn() -> bool,
    ) -> Result<SchemaUpgrade, CanonicalStoreError> {
        let path = path.as_ref();
        build_lock.verify_protects(path)?;
        upgrade_with(path, network, resource_budget, &steps(), &stop)
    }
}

pub(super) fn upgrade_with(
    path: &Path,
    network: Network,
    resource_budget: RocksDbResourceBudget,
    steps: &[FamilyBackfill],
    stop: &dyn Fn() -> bool,
) -> Result<SchemaUpgrade, CanonicalStoreError> {
    family_backfill::upgrade::<CanonicalSteps>(path, network, resource_budget, steps, stop)
}

/// The canonical store, as the shared runner sees it.
struct CanonicalSteps;

impl BackfillStore for CanonicalSteps {
    type Error = CanonicalStoreError;
    type FamilyOptions = CanonicalColumnFamilyOptions;

    const IDENTITY: StoreIdentity = StoreIdentity::Canonical;
    const NAME: &'static str = "canonical";
    const STARTED_EVENT: &'static str = "canonical_schema_step_started";
    const FINISHED_EVENT: &'static str = "canonical_schema_step_finished";
    const BATCH_ROWS: usize = BATCH_ROWS;

    fn data_families() -> Vec<&'static str> {
        CANONICAL_DATA_COLUMN_FAMILIES.to_vec()
    }

    fn family_options(
        block_cache: &Cache,
        resource_budget: RocksDbResourceBudget,
    ) -> Self::FamilyOptions {
        CanonicalColumnFamilyOptions::new(block_cache, resource_budget)
    }

    fn options_for(options: &Self::FamilyOptions, name: &str) -> Options {
        options.for_family(name).clone()
    }

    /// Requires a finished canonical store of `network` before a step starts.
    fn require_ready(
        path: &Path,
        opened: &BoundedRocksDbOpen,
        network: Network,
    ) -> Result<(), CanonicalStoreError> {
        let encoded = opened
            .db
            .get(STORE_CONTROL_KEY)
            .map_err(|source| CanonicalStoreError::RocksDbOperation {
                operation: "upgrade control read",
                source,
            })?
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

    fn crash_point(point: BackfillCrashPoint) {
        super::crash_point(match point {
            BackfillCrashPoint::AfterJournal => "canonical.schema_upgrade.after_journal",
            BackfillCrashPoint::AfterFamily => "canonical.schema_upgrade.after_family",
            BackfillCrashPoint::AfterBatch => "canonical.schema_upgrade.after_batch",
            BackfillCrashPoint::BeforeHeader => "canonical.schema_upgrade.before_header",
        });
    }
}

impl From<FamilyBackfillError> for CanonicalStoreError {
    fn from(error: FamilyBackfillError) -> Self {
        match error {
            FamilyBackfillError::Refused { path, reason } => Self::admission(&path, reason),
            FamilyBackfillError::RocksDb { operation, source } => {
                Self::RocksDbOperation { operation, source }
            }
            FamilyBackfillError::HeaderFile(StoreLocationError { path, source }) => {
                Self::PathUnavailable { path, source }
            }
        }
    }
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
        of_schema.remove(backfill.target());
    }
    *families == of_schema
}

#[cfg(test)]
#[path = "schema_upgrade_tests.rs"]
mod tests;
