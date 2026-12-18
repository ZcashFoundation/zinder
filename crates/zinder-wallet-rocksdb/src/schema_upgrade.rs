//! In-place schema steps of the wallet `RocksDB` store.
//!
//! The projector runs them when it starts with a newer binary, through the
//! [runner](zinder_store::family_backfill) the wallet store shares with the
//! canonical store. This module names the wallet store's steps, families, and
//! readiness check.
//!
//! A wallet that a step can upgrade is never rebuilt: admission reports it
//! as [`RocksDbWalletError::SchemaStepPending`], which no rebuild path
//! accepts.

use std::path::Path;

use rust_rocksdb::{Cache, Options};
use zinder_core::Network;
use zinder_store::{
    BoundedRocksDbOpen, RocksDbResourceBudget, SchemaUpgrade,
    family_backfill::{self, BackfillCrashPoint, BackfillStore, FamilyBackfillError},
    header_admission::HeaderAdmissionError,
    schema_admission::{SchemaSupport, SchemaVersion, StoreEngine, StoreIdentity},
};
use zinder_wallet_projection::WalletProjectionBuildState;

use crate::{
    RocksDbWalletError, RocksDbWalletStore,
    store::{WALLET_DATA_COLUMN_FAMILIES, WalletColumnFamilyOptions, decode_only_control},
};

#[cfg(test)]
use zinder_testkit::process_crash::crash_point;

#[cfg(not(test))]
const fn crash_point(_name: &str) {}

/// Rows written by one synced batch. Unit-test stores hold only a few rows.
pub(crate) const BATCH_ROWS: usize = if cfg!(test) { 2 } else { 256 };

/// One step: a column family added to the wallet and filled from another.
pub(crate) type FamilyBackfill = family_backfill::FamilyBackfill<RocksDbWalletError>;

/// The steps this binary can run, oldest first.
pub(crate) fn steps() -> Vec<FamilyBackfill> {
    #[cfg(any(test, zinder_migration_rehearsal))]
    if crate::rehearsal_step::is_declared() {
        return crate::rehearsal_step::steps();
    }
    Vec::new()
}

/// The schema support that `steps` give a binary, or `None` when they do not
/// form one chain.
pub(crate) fn support_with(steps: &[FamilyBackfill]) -> Option<SchemaSupport> {
    family_backfill::support_with(StoreIdentity::Wallet, steps)
}

const BASELINE: SchemaSupport =
    SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::Wallet);

/// The column families that this binary's steps add, oldest first.
pub(crate) fn step_families() -> Vec<&'static str> {
    steps().iter().map(FamilyBackfill::target).collect()
}

/// The data column families a wallet store at `schema` holds: the baseline
/// families, and the family of every step that ends at or before `schema`.
pub(crate) fn data_families_at(schema: SchemaVersion) -> Vec<&'static str> {
    families_at_with(schema, &steps())
}

pub(crate) fn families_at_with(
    schema: SchemaVersion,
    steps: &[FamilyBackfill],
) -> Vec<&'static str> {
    family_backfill::families_at(schema, &WalletSteps::data_families(), steps)
}

impl RocksDbWalletStore {
    /// Returns the wallet `RocksDB` schema this binary supports, with the
    /// steps that upgrade an older wallet to it.
    #[must_use]
    pub fn schema_support() -> SchemaSupport {
        support_with(&steps()).unwrap_or(BASELINE)
    }

    /// Upgrades the wallet at `path` to this binary's schema, in place.
    ///
    /// Only the projector calls this, before it opens the wallet. The upgrade
    /// holds `RocksDB`'s exclusive lock throughout, and readers wait until it
    /// finishes. It resumes a step an earlier call left unfinished. `stop` is
    /// asked between batches.
    ///
    /// A wallet whose build never finished has no step to run, and the
    /// result is [`SchemaUpgrade::NotPending`]. This function never removes
    /// or rebuilds a wallet.
    ///
    /// # Errors
    ///
    /// Returns any failure to read, lock, or write the wallet. A journal
    /// that was already recorded stays, so a later call continues.
    pub fn upgrade_schema(
        path: impl AsRef<Path>,
        network: Network,
        resource_budget: RocksDbResourceBudget,
        stop: impl Fn() -> bool,
    ) -> Result<SchemaUpgrade, RocksDbWalletError> {
        upgrade_with(path.as_ref(), network, resource_budget, &steps(), &stop)
    }
}

pub(crate) fn upgrade_with(
    path: &Path,
    network: Network,
    resource_budget: RocksDbResourceBudget,
    steps: &[FamilyBackfill],
    stop: &dyn Fn() -> bool,
) -> Result<SchemaUpgrade, RocksDbWalletError> {
    family_backfill::upgrade::<WalletSteps>(path, network, resource_budget, steps, stop)
}

/// The wallet store, as the shared runner sees it.
struct WalletSteps;

impl BackfillStore for WalletSteps {
    type Error = RocksDbWalletError;
    type FamilyOptions = WalletColumnFamilyOptions;

    const IDENTITY: StoreIdentity = StoreIdentity::Wallet;
    const NAME: &'static str = "wallet";
    const STARTED_EVENT: &'static str = "wallet_schema_step_started";
    const FINISHED_EVENT: &'static str = "wallet_schema_step_finished";
    const BATCH_ROWS: usize = BATCH_ROWS;

    fn data_families() -> Vec<&'static str> {
        WALLET_DATA_COLUMN_FAMILIES
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    }

    fn family_options(
        block_cache: &Cache,
        resource_budget: RocksDbResourceBudget,
    ) -> Self::FamilyOptions {
        WalletColumnFamilyOptions::new(block_cache, resource_budget)
    }

    fn options_for(options: &Self::FamilyOptions, name: &str) -> Options {
        options.for_family_name(name).clone()
    }

    /// Requires a READY wallet of `network` before a step starts.
    ///
    /// The header file already says the build finished, so a control record
    /// that disagrees is refused. It is never reported as an unfinished
    /// build, which a caller would rebuild.
    fn require_ready(
        path: &Path,
        opened: &BoundedRocksDbOpen,
        network: Network,
    ) -> Result<(), RocksDbWalletError> {
        let control = decode_only_control(opened)?;
        if control.network != network {
            return Err(RocksDbWalletError::NetworkMismatch {
                expected: network,
                observed: control.network,
            });
        }
        match control.build_state {
            WalletProjectionBuildState::Ready(_) => Ok(()),
            WalletProjectionBuildState::Building(_) | _ => Err(refused(
                path,
                "the wallet header records a finished build, and its control record does not",
            )),
        }
    }

    fn crash_point(point: BackfillCrashPoint) {
        crash_point(match point {
            BackfillCrashPoint::AfterJournal => "wallet.schema_upgrade.after_journal",
            BackfillCrashPoint::AfterFamily => "wallet.schema_upgrade.after_family",
            BackfillCrashPoint::AfterBatch => "wallet.schema_upgrade.after_batch",
            BackfillCrashPoint::BeforeHeader => "wallet.schema_upgrade.before_header",
        });
    }
}

fn refused(path: &Path, reason: impl Into<String>) -> RocksDbWalletError {
    RocksDbWalletError::SchemaStepRefused {
        path: path.to_path_buf(),
        reason: reason.into(),
    }
}

impl From<FamilyBackfillError> for RocksDbWalletError {
    fn from(error: FamilyBackfillError) -> Self {
        match error {
            FamilyBackfillError::Refused { path, reason } => {
                Self::SchemaStepRefused { path, reason }
            }
            FamilyBackfillError::RocksDb { operation, source } => {
                Self::RocksDbOperation { operation, source }
            }
            FamilyBackfillError::HeaderFile(location) => {
                Self::SchemaAdmission(HeaderAdmissionError::from(location))
            }
        }
    }
}
