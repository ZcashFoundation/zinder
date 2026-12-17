//! A state-bundle root resolved once and, on Unix, held open while it is read.

use std::path::{Path, PathBuf};

use super::{STATE_BUNDLE_MANIFEST_FILE_NAME, StateBundleError, resolve_existing_directory};

const MANIFEST_PURPOSE: &str = "state-bundle manifest";
#[cfg(unix)]
const DIRECTORY_REFUSAL: &str = "path must be a real directory, not a symlink or another file type";
#[cfg(unix)]
const FILE_REFUSAL: &str = "path must be a regular file, not a symlink or another file type";

/// A bundle root resolved once and, on Unix, held open by a directory handle.
///
/// On Unix, the manifest read, the checkpoint directory checks, and the
/// listing of top-level entries all go through the one retained handle, so
/// renaming or replacing the root's path after it was opened cannot redirect
/// them or mix two directories into one admission or report. `path` only
/// names entries in errors there. Outside Unix every check resolves `path`
/// again.
#[derive(Debug)]
pub(crate) struct BundleRoot {
    path: PathBuf,
    #[cfg(unix)]
    directory: rustix::fd::OwnedFd,
}

impl BundleRoot {
    /// Resolves `path` to an existing real directory and, on Unix, opens the
    /// resolved directory without following a final symlink.
    pub(crate) fn open(path: &Path, purpose: &'static str) -> Result<Self, StateBundleError> {
        let resolved = resolve_existing_directory(path, purpose)?;
        #[cfg(unix)]
        {
            use rustix::fs::{CWD, OFlags};

            let directory =
                open_at_nofollow(CWD, &resolved, &resolved, purpose, OFlags::DIRECTORY)?;
            Ok(Self::from_opened(resolved, directory))
        }
        #[cfg(not(unix))]
        Ok(Self::from_resolved(resolved))
    }

    /// Wraps a root another boundary already resolved to `path` and opened as
    /// `directory`.
    #[cfg(unix)]
    pub(crate) const fn from_opened(path: PathBuf, directory: rustix::fd::OwnedFd) -> Self {
        Self { path, directory }
    }

    /// Wraps a root another boundary already resolved to `path`.
    #[cfg(not(unix))]
    pub(crate) const fn from_resolved(path: PathBuf) -> Self {
        Self { path }
    }

    /// Resolved root path, used to name entries in errors.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Retained root directory handle.
    #[cfg(unix)]
    pub(crate) fn directory(&self) -> rustix::fd::BorrowedFd<'_> {
        use rustix::fd::AsFd;

        self.directory.as_fd()
    }

    /// Reads the bundle manifest within its fixed byte limit.
    ///
    /// The entry's own metadata, read without following a symlink, must name
    /// a regular file within the limit. On Unix the entry is then opened
    /// relative to the retained root with `O_NOFOLLOW` and `O_NONBLOCK`, so a
    /// symlink or FIFO swapped in after that check is refused or opened
    /// without waiting for a writer. The opened descriptor is checked again
    /// before any byte is allocated or read. Link counts are not checked.
    pub(crate) fn read_manifest(&self) -> Result<(PathBuf, Vec<u8>), StateBundleError> {
        let manifest_path = self.path.join(STATE_BUNDLE_MANIFEST_FILE_NAME);
        let file = self.open_manifest(&manifest_path)?;
        let encoded = super::read_opened_manifest(&manifest_path, file)?;
        Ok((manifest_path, encoded))
    }

    #[cfg(unix)]
    fn open_manifest(&self, manifest_path: &Path) -> Result<std::fs::File, StateBundleError> {
        use rustix::fs::{AtFlags, FileType, OFlags, statat};

        let entry = statat(
            self.directory(),
            STATE_BUNDLE_MANIFEST_FILE_NAME,
            AtFlags::SYMLINK_NOFOLLOW,
        )
        .map_err(|errno| StateBundleError::io(manifest_path, errno.into()))?;
        if FileType::from_raw_mode(entry.st_mode) != FileType::RegularFile {
            return Err(unsafe_path(manifest_path, MANIFEST_PURPOSE, FILE_REFUSAL));
        }
        super::require_manifest_value(
            u64::try_from(entry.st_size)
                .is_ok_and(|length| length <= super::STATE_BUNDLE_MANIFEST_MAX_BYTES),
            "state-bundle manifest exceeds the fixed byte limit",
        )?;
        open_at_nofollow(
            self.directory(),
            STATE_BUNDLE_MANIFEST_FILE_NAME,
            manifest_path,
            MANIFEST_PURPOSE,
            OFlags::NONBLOCK,
        )
        .map(std::fs::File::from)
    }

    #[cfg(not(unix))]
    fn open_manifest(&self, manifest_path: &Path) -> Result<std::fs::File, StateBundleError> {
        super::require_regular_file(manifest_path, MANIFEST_PURPOSE)?;
        let metadata = std::fs::symlink_metadata(manifest_path)
            .map_err(|source| StateBundleError::io(manifest_path, source))?;
        super::require_manifest_value(
            metadata.len() <= super::STATE_BUNDLE_MANIFEST_MAX_BYTES,
            "state-bundle manifest exceeds the fixed byte limit",
        )?;
        super::open_read_nofollow_nonblocking(manifest_path)
            .map_err(|source| StateBundleError::io(manifest_path, source))
    }

    /// Requires the entry `name` to be a real directory, not a symlink.
    #[cfg(unix)]
    pub(crate) fn require_child_directory(
        &self,
        name: &str,
        purpose: &'static str,
    ) -> Result<(), StateBundleError> {
        use rustix::fs::{AtFlags, FileType, statat};

        let path = self.path.join(name);
        let entry = statat(self.directory(), name, AtFlags::SYMLINK_NOFOLLOW)
            .map_err(|errno| StateBundleError::io(&path, errno.into()))?;
        if FileType::from_raw_mode(entry.st_mode) == FileType::Directory {
            Ok(())
        } else {
            Err(unsafe_path(&path, purpose, DIRECTORY_REFUSAL))
        }
    }

    /// Requires the entry `name` to be a real directory, not a symlink.
    #[cfg(not(unix))]
    pub(crate) fn require_child_directory(
        &self,
        name: &str,
        purpose: &'static str,
    ) -> Result<(), StateBundleError> {
        super::require_directory(&self.path.join(name), purpose)
    }

    /// Refuses the first top-level entry whose name is not in `allowed`.
    #[cfg(unix)]
    pub(crate) fn require_only_entries(&self, allowed: &[&str]) -> Result<(), StateBundleError> {
        use std::os::unix::ffi::OsStrExt;

        let listing_error =
            |errno: rustix::io::Errno| StateBundleError::io(&self.path, errno.into());
        for entry in rustix::fs::Dir::read_from(self.directory()).map_err(listing_error)? {
            let name = entry.map_err(listing_error)?;
            let name = name.file_name().to_bytes();
            if name == b"." || name == b".." {
                continue;
            }
            if !allowed.iter().any(|allowed| allowed.as_bytes() == name) {
                return Err(StateBundleError::UnexpectedEntry {
                    path: self.path.clone(),
                    entry: std::ffi::OsStr::from_bytes(name).to_os_string(),
                });
            }
        }
        Ok(())
    }

    /// Refuses the first top-level entry whose name is not in `allowed`.
    #[cfg(not(unix))]
    pub(crate) fn require_only_entries(&self, allowed: &[&str]) -> Result<(), StateBundleError> {
        super::validate_root_entries(&self.path, allowed)
    }
}

/// Opens `name` relative to `parent` with `O_NOFOLLOW` and `extra` flags,
/// naming `path` in any error.
#[cfg(unix)]
fn open_at_nofollow<Fd: rustix::fd::AsFd>(
    parent: Fd,
    name: impl rustix::path::Arg,
    path: &Path,
    purpose: &'static str,
    extra: rustix::fs::OFlags,
) -> Result<rustix::fd::OwnedFd, StateBundleError> {
    use rustix::fs::{Mode, OFlags, openat};

    let is_directory = extra.contains(OFlags::DIRECTORY);
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | extra;
    openat(parent, name, flags, Mode::empty()).map_err(|errno| {
        let refused_type = errno == rustix::io::Errno::LOOP
            || (is_directory && errno == rustix::io::Errno::NOTDIR);
        if refused_type {
            unsafe_path(
                path,
                purpose,
                if is_directory {
                    DIRECTORY_REFUSAL
                } else {
                    FILE_REFUSAL
                },
            )
        } else {
            StateBundleError::io(path, errno.into())
        }
    })
}

#[cfg(unix)]
fn unsafe_path(path: &Path, purpose: &'static str, reason: &'static str) -> StateBundleError {
    StateBundleError::UnsafePath {
        path: path.to_path_buf(),
        purpose,
        reason,
    }
}
