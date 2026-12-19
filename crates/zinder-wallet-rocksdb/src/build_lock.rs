//! Process-lifetime exclusion for constructing or discarding one wallet path.

use std::path::Path;

use zinder_rocksdb_bulk_load::{BuildLock, BuildLockError};

use crate::RocksDbWalletError;

/// Advisory lock on a wallet path, held while one process builds or discards it.
///
/// The operating system releases the lock when its process exits, allowing a
/// restarted projector to discard an interrupted build. Keep the lock file in
/// place so all processes locking the same wallet path share one file.
pub(crate) struct WalletBuildLock {
    _lock: BuildLock,
}

impl WalletBuildLock {
    /// Acquires the lock for `wallet_path` without blocking.
    pub(crate) fn acquire(wallet_path: &Path) -> Result<Self, RocksDbWalletError> {
        let parent = match wallet_path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        // The lock is the first thing a build creates, so the wallet's parents are
        // created durably here rather than left to the store's own creation.
        zinder_store::store_directory::create_directory_all_durably(parent).map_err(|error| {
            RocksDbWalletError::PathUnavailable {
                path: error.path,
                source: error.source,
            }
        })?;
        BuildLock::acquire(wallet_path)
            .map(|lock| Self { _lock: lock })
            .map_err(|error| match error {
                BuildLockError::InProgress { path, .. } => {
                    RocksDbWalletError::WalletBuildInProgress { path }
                }
                BuildLockError::PathUnavailable { path, source } => {
                    RocksDbWalletError::PathUnavailable { path, source }
                }
            })
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn a_held_lock_refuses_a_second_holder_until_it_is_dropped()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let wallet_path = temporary.path().join("wallet");
        let held = WalletBuildLock::acquire(&wallet_path)?;

        assert!(matches!(
            WalletBuildLock::acquire(&temporary.path().join("wallet/")),
            Err(RocksDbWalletError::WalletBuildInProgress { .. })
        ));
        drop(held);
        drop(WalletBuildLock::acquire(&wallet_path)?);
        assert!(temporary.path().join("wallet.build-lock").is_file());
        Ok(())
    }

    #[test]
    fn acquiring_under_a_missing_nested_parent_creates_it() -> Result<(), Box<dyn std::error::Error>>
    {
        let temporary = TempDir::new()?;
        let parent = temporary.path().join("data").join("wallets");
        let lock = WalletBuildLock::acquire(&parent.join("wallet"))?;

        assert!(parent.is_dir());
        assert!(parent.join("wallet.build-lock").is_file());
        drop(lock);
        Ok(())
    }
}
