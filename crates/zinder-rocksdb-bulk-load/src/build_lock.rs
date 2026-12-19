//! Process-lifetime exclusion for constructing, recovering, upgrading,
//! publishing, or discarding one `RocksDB` store path.

use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions, TryLockError},
    io,
    path::{Path, PathBuf},
};

use thiserror::Error;

/// Failure to acquire a store path's advisory build lock.
#[derive(Debug, Error)]
pub enum BuildLockError {
    /// Another running process already holds the build lock for this path.
    #[error("build lock for {path} (lock file {lock_path}) is held by another running process")]
    InProgress {
        /// Store path whose build lock another process holds.
        path: PathBuf,
        /// Resolved path of the contended lock file.
        lock_path: PathBuf,
    },
    /// The lock file or its parent directory could not be created, resolved, or locked.
    #[error("build lock path {path} is unavailable: {source}")]
    PathUnavailable {
        /// Lock file or parent path that failed.
        path: PathBuf,
        /// Underlying filesystem failure.
        #[source]
        source: io::Error,
    },
}

/// Advisory lock on a store path, held while one process builds, recovers,
/// upgrades, publishes, or discards it.
///
/// The operating system releases the lock when its process exits or the handle
/// is dropped, allowing a restarted process to recover or discard an
/// interrupted build. Keep the lock file in place so all processes locking the
/// same store path share one file.
#[derive(Debug)]
pub struct BuildLock {
    lock_path: PathBuf,
    _file: File,
}

impl BuildLock {
    /// Acquires the lock for `store_path` without blocking.
    pub fn acquire(store_path: &Path) -> Result<Self, BuildLockError> {
        let lock_path = build_lock_path(store_path)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|source| BuildLockError::PathUnavailable {
                path: lock_path.clone(),
                source,
            })?;
        match file.try_lock() {
            Ok(()) => Ok(Self {
                lock_path,
                _file: file,
            }),
            Err(TryLockError::WouldBlock) => Err(BuildLockError::InProgress {
                path: store_path.to_path_buf(),
                lock_path,
            }),
            Err(TryLockError::Error(source)) => Err(BuildLockError::PathUnavailable {
                path: lock_path,
                source,
            }),
        }
    }

    /// Resolves the lock file path for `store_path` without creating missing
    /// parent directories or opening the lock file.
    pub fn resolve_lock_path(store_path: &Path) -> Result<PathBuf, BuildLockError> {
        resolve_lock_path_inner(store_path, false)
    }

    /// Returns the resolved path of the held lock file.
    #[must_use]
    pub fn lock_path(&self) -> &Path {
        &self.lock_path
    }
}

/// Resolves the lock file beside `store_path`, canonicalizing the target path
/// when it already exists and its parent otherwise, so every spelling or
/// symlink alias of one store path locks the same file.
fn build_lock_path(store_path: &Path) -> Result<PathBuf, BuildLockError> {
    resolve_lock_path_inner(store_path, true)
}

fn resolve_lock_path_inner(
    store_path: &Path,
    create_missing_parent: bool,
) -> Result<PathBuf, BuildLockError> {
    match fs::canonicalize(store_path) {
        Ok(canonical) => return Ok(sibling_lock_path(&canonical)),
        Err(source) if source.kind() == io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(BuildLockError::PathUnavailable {
                path: store_path.to_path_buf(),
                source,
            });
        }
    }
    let parent = match store_path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    if create_missing_parent && !parent.is_dir() {
        fs::create_dir_all(parent).map_err(|source| BuildLockError::PathUnavailable {
            path: parent.to_path_buf(),
            source,
        })?;
    }
    let parent = fs::canonicalize(parent).map_err(|source| BuildLockError::PathUnavailable {
        path: parent.to_path_buf(),
        source,
    })?;
    let mut file_name = OsString::from(store_path.file_name().unwrap_or(store_path.as_os_str()));
    file_name.push(".build-lock");
    Ok(parent.join(file_name))
}

fn sibling_lock_path(path: &Path) -> PathBuf {
    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let mut file_name = OsString::from(path.file_name().unwrap_or(path.as_os_str()));
    file_name.push(".build-lock");
    parent.join(file_name)
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn a_held_lock_refuses_equivalent_path_spellings_until_dropped()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let nested = temporary.path().join("nested");
        let store_path = temporary.path().join("canonical");
        let held = BuildLock::acquire(&store_path)?;
        let expected_lock = fs::canonicalize(temporary.path())?.join("canonical.build-lock");
        assert_eq!(held.lock_path(), expected_lock);

        fs::create_dir(&nested)?;
        for equivalent in [
            temporary.path().join("canonical/"),
            nested.join("..").join("canonical"),
            temporary.path().join(".").join("canonical"),
        ] {
            let error = BuildLock::acquire(&equivalent)
                .err()
                .ok_or("equivalent spelling must contend on the held lock")?;
            assert!(
                matches!(
                    &error,
                    BuildLockError::InProgress { lock_path, .. } if lock_path == &expected_lock
                ),
                "unexpected error for {}: {error}",
                equivalent.display()
            );
            let message = error.to_string();
            assert!(message.contains("build lock"), "{message}");
            assert!(message.contains("canonical.build-lock"), "{message}");
        }

        drop(held);
        let reacquired = BuildLock::acquire(&store_path)?;
        assert_eq!(reacquired.lock_path(), expected_lock);
        assert!(expected_lock.is_file());
        Ok(())
    }

    #[test]
    fn an_unlocked_stale_lock_file_remains_reusable() -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let lock_path = temporary.path().join("canonical.build-lock");
        fs::write(&lock_path, b"left behind by an exited process")?;

        let held = BuildLock::acquire(&temporary.path().join("canonical"))?;
        assert!(held.lock_path().is_file());
        drop(held);
        assert!(lock_path.is_file());
        Ok(())
    }

    #[test]
    fn acquiring_creates_missing_parent_directories() -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary
            .path()
            .join("missing")
            .join("parent")
            .join("store");

        let held = BuildLock::acquire(&store_path)?;
        assert!(held.lock_path().is_file());
        assert_eq!(
            held.lock_path().file_name(),
            Some(std::ffi::OsStr::new("store.build-lock"))
        );
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn a_held_lock_refuses_symlink_aliases_until_dropped() -> Result<(), Box<dyn std::error::Error>>
    {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        fs::create_dir(&store_path)?;
        let alias = temporary.path().join("alias");
        let other_dir = temporary.path().join("other");
        fs::create_dir(&other_dir)?;
        let nested_alias = other_dir.join("alias");
        std::os::unix::fs::symlink(&store_path, &alias)?;
        std::os::unix::fs::symlink(&store_path, &nested_alias)?;
        let expected_lock = fs::canonicalize(temporary.path())?.join("canonical.build-lock");

        let held = BuildLock::acquire(&store_path)?;
        assert_eq!(held.lock_path(), expected_lock);
        for equivalent in [alias.clone(), alias.join("."), nested_alias.clone()] {
            let error = BuildLock::acquire(&equivalent)
                .err()
                .ok_or("symlink alias must contend on the held lock")?;
            assert!(
                matches!(
                    &error,
                    BuildLockError::InProgress { lock_path, .. } if lock_path == &expected_lock
                ),
                "unexpected error for {}: {error}",
                equivalent.display()
            );
        }

        drop(held);
        let held_via_alias = BuildLock::acquire(&nested_alias)?;
        assert_eq!(held_via_alias.lock_path(), expected_lock);
        let error = BuildLock::acquire(&store_path)
            .err()
            .ok_or("canonical path must contend on lock held via symlink alias")?;
        assert!(matches!(
            &error,
            BuildLockError::InProgress { lock_path, .. } if lock_path == &expected_lock
        ));
        Ok(())
    }
}
