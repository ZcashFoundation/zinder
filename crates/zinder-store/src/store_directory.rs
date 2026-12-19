//! Durable directory changes shared by every store that installs a build.
//!
//! `fsync(2)` on a file does not persist the directory entry that names it,
//! and a rename only changes directory entries. After a power loss the
//! filesystem can therefore revert a rename that a process already acted on.
//! [`install_staged_directory`] renames a staged store into place and syncs
//! the directories whose entries changed before it returns, so a caller that
//! goes on to open the store or clean up never runs ahead of a rename the disk
//! does not hold yet. [`create_directory_all_durably`] does the same for the
//! directories a build creates above its store.

use std::{
    fs::File,
    io,
    path::{Path, PathBuf},
};

use crate::store_header_file::StoreLocationError;

/// Syncs `directory`, which persists the entries created, renamed, or removed
/// in it.
pub fn sync_directory(directory: &Path) -> Result<(), StoreLocationError> {
    sync_directory_entries(directory).map_err(|source| StoreLocationError {
        path: directory.to_path_buf(),
        source,
    })
}

/// Syncs the directory that holds `path`'s entry.
///
/// A store reopened after a stop between its install rename and the sync that
/// follows it is visible but may not be durable. Calling this before the store
/// is admitted completes that install.
pub fn sync_containing_directory(path: &Path) -> Result<(), StoreLocationError> {
    sync_directory(&containing_directory(path))
}

/// Creates `path` and every missing ancestor, syncing the parent of each
/// directory it creates so the new entries survive a power loss.
///
/// Directories are created from the top down, and each one's parent is synced
/// before the next is created. An earlier call that failed or was interrupted
/// can therefore have left at most one unsynced entry: the last directory it
/// created, which is now the deepest existing component of `path`. Every call
/// first syncs the parent of that component, so a retry completes the sync the
/// failed call missed, and a call on an existing tree is idempotent at the
/// cost of one sync. If the parent of that already-existing component denies
/// open (`PermissionDenied`, for example a search-only `0111` or root-owned
/// `0711` directory above a pre-provisioned data directory), that outer sync is
/// skipped; every directory created by this call still fails closed on any
/// parent sync error. Ancestors above that component are not synced. A
/// directory that another process creates first is accepted, and its parent is
/// still synced, because this call cannot know whether that process synced it.
pub fn create_directory_all_durably(path: &Path) -> Result<(), StoreLocationError> {
    create_all_with(path, sync_directory_entries)
}

fn create_all_with(
    path: &Path,
    mut sync: impl FnMut(&Path) -> io::Result<()>,
) -> Result<(), StoreLocationError> {
    let location_error = |path: &Path, source| StoreLocationError {
        path: path.to_path_buf(),
        source,
    };
    let mut missing = Vec::new();
    let mut deepest_existing = None;
    let mut current = path;
    while !current.as_os_str().is_empty() {
        match std::fs::metadata(current) {
            Ok(metadata) if metadata.is_dir() => {
                deepest_existing = Some(current);
                break;
            }
            Ok(_) => {
                return Err(location_error(
                    current,
                    io::Error::from(io::ErrorKind::NotADirectory),
                ));
            }
            Err(source) if source.kind() == io::ErrorKind::NotFound => {
                missing.push(current);
                match current.parent() {
                    Some(parent) => current = parent,
                    None => break,
                }
            }
            Err(source) => return Err(location_error(current, source)),
        }
    }
    // A filesystem root, `.`, or `..` names no entry this function could have
    // created, so it has no outstanding parent sync.
    if let Some(existing) = deepest_existing
        && existing.file_name().is_some()
    {
        let parent = containing_directory(existing);
        match sync(&parent) {
            Ok(()) => {}
            // A pre-provisioned base directory can sit under a search-only
            // ancestor that allows traversal but denies opening for fsync.
            // Directories created below still fail closed on any sync error.
            Err(source) if source.kind() == io::ErrorKind::PermissionDenied => {}
            Err(source) => return Err(location_error(&parent, source)),
        }
    }
    for directory in missing.into_iter().rev() {
        match std::fs::create_dir(directory) {
            Ok(()) => {}
            Err(source) if source.kind() == io::ErrorKind::AlreadyExists && directory.is_dir() => {}
            Err(source) => return Err(location_error(directory, source)),
        }
        let parent = containing_directory(directory);
        sync(&parent).map_err(|source| location_error(&parent, source))?;
    }
    Ok(())
}

/// Renames the staged store directory `staged` to `target`, then syncs the
/// parent directory of each, so the rename survives a power loss once this
/// returns.
///
/// A failed rename reports `target`. A failed sync reports the directory it
/// could not sync; the rename may already be visible, so the caller must stop
/// rather than treat the install as durable.
pub fn install_staged_directory(staged: &Path, target: &Path) -> Result<(), StoreLocationError> {
    install_with(staged, target, sync_directory_entries)
}

fn install_with(
    staged: &Path,
    target: &Path,
    mut sync: impl FnMut(&Path) -> io::Result<()>,
) -> Result<(), StoreLocationError> {
    std::fs::rename(staged, target).map_err(|source| StoreLocationError {
        path: target.to_path_buf(),
        source,
    })?;
    let target_directory = containing_directory(target);
    let staged_directory = containing_directory(staged);
    let mut sync_entries = |directory: &Path| {
        sync(directory).map_err(|source| StoreLocationError {
            path: directory.to_path_buf(),
            source,
        })
    };
    sync_entries(&target_directory)?;
    if staged_directory != target_directory {
        sync_entries(&staged_directory)?;
    }
    Ok(())
}

fn sync_directory_entries(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

/// Returns the directory that holds `path`'s entry. A bare relative name lives
/// in the working directory.
fn containing_directory(path: &Path) -> PathBuf {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        _ => PathBuf::from("."),
    }
}

#[cfg(test)]
#[path = "store_directory_tests.rs"]
mod tests;
