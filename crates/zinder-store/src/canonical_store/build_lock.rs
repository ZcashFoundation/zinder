//! Process-lifetime exclusion for canonical store construction, recovery,
//! staging cleanup, publication, and schema upgrades.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use zinder_rocksdb_bulk_load::{BuildLock, BuildLockError};

use super::CanonicalStoreError;

/// Advisory lock held for one canonical store path across construction,
/// recovery, staging cleanup, publication, and schema upgrades.
///
/// A `<store>.building` staging sibling maps to the same `<store>.build-lock`
/// file as `<store>` so staging cleanup and construction always contend with
/// the final canonical store's lock.
///
/// Clones share ownership of the same underlying lock handle, so the lock
/// stays held until the last clone is dropped. The operating system releases
/// the lock when its process exits or the last handle is dropped. The lock file
/// stays in place beside the canonical store path so every process targeting
/// the same store shares one file.
#[derive(Clone, Debug)]
pub struct CanonicalBuildLock(Arc<BuildLock>);

impl CanonicalBuildLock {
    /// Acquires the canonical build lock for `store_path` without blocking.
    pub fn acquire(store_path: impl AsRef<Path>) -> Result<Self, CanonicalStoreError> {
        let store_path = store_path.as_ref();
        let parent = match store_path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        // The lock is the first thing a build creates, so missing parents are
        // created durably here before delegating to the shared lock primitive.
        crate::store_directory::create_directory_all_durably(parent).map_err(|error| {
            CanonicalStoreError::PathUnavailable {
                path: error.path,
                source: error.source,
            }
        })?;
        let target = canonical_lock_target(store_path)?;
        BuildLock::acquire(&target)
            .map(|lock| Self(Arc::new(lock)))
            .map_err(map_build_lock_error)
    }

    /// Verifies that this lock protects `path` directly or protects the final
    /// canonical path corresponding to a `<store>.building` staging sibling.
    pub(super) fn verify_protects(&self, path: &Path) -> Result<(), CanonicalStoreError> {
        let target = canonical_lock_target(path)?;
        let expected = BuildLock::resolve_lock_path(&target).map_err(map_build_lock_error)?;
        if expected == self.lock_path() {
            return Ok(());
        }
        Err(CanonicalStoreError::BuildLockMismatch {
            path: path.to_path_buf(),
            held_lock_path: self.lock_path().to_path_buf(),
            expected_lock_path: expected,
        })
    }

    /// Returns the resolved path of the held lock file.
    #[must_use]
    pub fn lock_path(&self) -> &Path {
        self.0.lock_path()
    }
}

/// Maps a resolved `<store>.building` staging path to its `<store>` target so
/// staging cleanup and construction always share the final store's lock file.
fn canonical_lock_target(path: &Path) -> Result<PathBuf, CanonicalStoreError> {
    let resolved = BuildLock::resolve_lock_path(path).map_err(map_build_lock_error)?;
    // Inspect the resolved lock path (not the raw input path) so a staging
    // symlink pointing to an unrelated store cannot remap onto another lock.
    if let Some(lock_name) = resolved.file_name().and_then(|name| name.to_str())
        && let Some(stem) = lock_name.strip_suffix(".building.build-lock")
        && !stem.is_empty()
    {
        return Ok(resolved.with_file_name(stem));
    }
    Ok(path.to_path_buf())
}

fn map_build_lock_error(error: BuildLockError) -> CanonicalStoreError {
    match error {
        BuildLockError::InProgress { path, lock_path } => {
            CanonicalStoreError::BuildInProgress { path, lock_path }
        }
        BuildLockError::PathUnavailable { path, source } => {
            CanonicalStoreError::PathUnavailable { path, source }
        }
    }
}
