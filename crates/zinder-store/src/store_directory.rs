//! Durable directory changes shared by every store that installs a build.
//!
//! `fsync(2)` on a file does not persist the directory entry that names it,
//! and a rename only changes directory entries. After a power loss the
//! filesystem can therefore revert a rename that a process already acted on.
//! [`install_staged_directory`] renames a staged store into place and syncs
//! the directories whose entries changed before it returns, so a caller that
//! goes on to open the store or clean up never runs ahead of a rename the disk
//! does not hold yet.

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
