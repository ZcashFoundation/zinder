//! Process-lifetime exclusion for canonical store construction, recovery,
//! staging cleanup, publication, and schema upgrades.

use std::path::Path;

use zinder_rocksdb_bulk_load::{BuildLock, BuildLockError};

use super::CanonicalStoreError;

/// Advisory lock held for one canonical store path across construction,
/// recovery, staging cleanup, publication, and schema upgrades.
///
/// The operating system releases the lock when its process exits or the handle
/// is dropped. The lock file stays in place beside the canonical store path so
/// every process targeting the same store shares one file.
#[derive(Debug)]
pub struct CanonicalBuildLock(BuildLock);

impl CanonicalBuildLock {
    /// Acquires the canonical build lock for `store_path` without blocking.
    pub fn acquire(store_path: impl AsRef<Path>) -> Result<Self, CanonicalStoreError> {
        BuildLock::acquire(store_path.as_ref())
            .map(Self)
            .map_err(|error| match error {
                BuildLockError::InProgress { path, lock_path } => {
                    CanonicalStoreError::BuildInProgress { path, lock_path }
                }
                BuildLockError::PathUnavailable { path, source } => {
                    CanonicalStoreError::PathUnavailable { path, source }
                }
            })
    }

    /// Returns the resolved path of the held lock file.
    #[must_use]
    pub fn lock_path(&self) -> &Path {
        self.0.lock_path()
    }
}
