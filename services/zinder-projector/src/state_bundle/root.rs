//! A state-bundle root resolved once and, on Unix, held open while it is read.

use std::path::{Path, PathBuf};

use super::{STATE_BUNDLE_MANIFEST_FILE_NAME, StateBundleError};

const MANIFEST_PURPOSE: &str = "state-bundle manifest";
#[cfg(unix)]
pub(crate) const DIRECTORY_REFUSAL: &str =
    "path must be a real directory, not a symlink or another file type";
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
///
/// The root's ancestors are trusted and may be symlinks, such as a symlinked
/// temporary directory; the root itself must be a real directory. Opening a
/// root needs only search permission on its parent, so a bundle beneath
/// another user's `0711` directory can be read; the root itself must be
/// readable. On Unix, `open_directory_leaf_nofollow` in this module sets
/// where that boundary lies.
#[derive(Debug)]
pub(crate) struct BundleRoot {
    path: PathBuf,
    #[cfg(unix)]
    directory: rustix::fd::OwnedFd,
}

impl BundleRoot {
    /// Checks that `path` names an existing real directory and, on Unix,
    /// opens its final component relative to its parent without following it.
    pub(crate) fn open(path: &Path, purpose: &'static str) -> Result<Self, StateBundleError> {
        #[cfg(unix)]
        {
            Self::open_observed(path, purpose, || ())
        }
        #[cfg(not(unix))]
        Ok(Self::from_resolved(super::resolve_existing_directory(
            path, purpose,
        )?))
    }

    /// [`BundleRoot::open`], calling `after_parent_open` once the parent is
    /// resolved and before the final component is opened, so tests can
    /// replace it there.
    #[cfg(unix)]
    pub(crate) fn open_observed(
        path: &Path,
        purpose: &'static str,
        after_parent_open: impl FnOnce(),
    ) -> Result<Self, StateBundleError> {
        // Only the lexical checks run first: any metadata read of `path`
        // itself would follow a symlinked root named with a trailing `/` or
        // `/.`. The open below decides what the root is.
        super::validate_absolute_lexical_path(path, purpose)?;
        let (opened, directory) = open_directory_leaf_nofollow(path, after_parent_open)
            .map_err(|error| error.into_state_bundle(purpose))?;
        Ok(Self::from_opened(opened, directory))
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

/// Why [`open_directory_leaf_nofollow`] did not open a directory.
#[cfg(unix)]
#[derive(Debug)]
pub(crate) enum DirectoryLeafError {
    /// The final component is a symlink or not a directory.
    NotRealDirectory {
        /// Resolved parent joined with the final component.
        path: PathBuf,
    },
    /// Resolving or opening a component failed for another reason.
    Io {
        /// Path whose resolution or open failed.
        path: PathBuf,
        /// Underlying error.
        source: std::io::Error,
    },
}

#[cfg(unix)]
impl DirectoryLeafError {
    fn into_state_bundle(self, purpose: &'static str) -> StateBundleError {
        match self {
            Self::NotRealDirectory { path } => unsafe_path(&path, purpose, DIRECTORY_REFUSAL),
            Self::Io { path, source } => StateBundleError::io(&path, source),
        }
    }
}

/// Opens the directory `path` names without following its final component,
/// returning the resolved path and the open handle.
///
/// The final component is the last normal component of `path`, so trailing
/// separators and trailing `.` components never ask for it to be followed.
/// Its parent is resolved with [`std::fs::canonicalize`], following any
/// symlink among the ancestors. Only search permission on the parent is
/// needed: the parent is never listed or read, and only the opened directory
/// itself must be readable.
///
/// On Linux, Android, and FreeBSD the resolved parent is held by an
/// `O_PATH` handle and the final component is opened relative to it. Other
/// Unix platforms have no path-only open that every release supports, so
/// the final component is opened through the resolved parent's path. Either
/// way, `after_parent_open` runs once the parent is resolved (and, where it
/// is held, opened) and before the final component is opened. That open uses
/// `O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC`, so a symlink or non-directory
/// there is refused as [`DirectoryLeafError::NotRealDirectory`] whenever it
/// was swapped in. A refused open is classified by the entry's own metadata,
/// read relative to the same parent without following it, so the refusal
/// does not depend on which `errno` a platform reports; a missing final
/// component stays [`DirectoryLeafError::Io`]. The ancestors are trusted:
/// replacing one after its resolution can move which parent is used. A path
/// with no final component, the filesystem root, is resolved and opened
/// directly. A trailing `..` names no final component and is refused.
#[cfg(unix)]
pub(crate) fn open_directory_leaf_nofollow(
    path: &Path,
    after_parent_open: impl FnOnce(),
) -> Result<(PathBuf, rustix::fd::OwnedFd), DirectoryLeafError> {
    use rustix::fs::{AtFlags, CWD, FileType, Mode, OFlags, openat, statat};

    let io = |path: &Path, source: std::io::Error| DirectoryLeafError::Io {
        path: path.to_path_buf(),
        source,
    };
    let canonicalize = |path: &Path| std::fs::canonicalize(path).map_err(|source| io(path, source));
    let directory_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    let open_resolved = |resolved: &Path| {
        openat(CWD, resolved, directory_flags, Mode::empty())
            .map_err(|errno| io(resolved, errno.into()))
    };
    let Some(leaf) = path.file_name() else {
        return if path.parent().is_none() {
            let resolved = canonicalize(path)?;
            let directory = open_resolved(&resolved)?;
            Ok((resolved, directory))
        } else {
            Err(DirectoryLeafError::NotRealDirectory {
                path: path.to_path_buf(),
            })
        };
    };
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let parent = canonicalize(parent)?;
    let opened = parent.join(leaf);
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    let parent_directory = openat(
        CWD,
        &parent,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|errno| io(&parent, errno.into()))?;
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    let (base, name) = (rustix::fd::AsFd::as_fd(&parent_directory), Path::new(leaf));
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "freebsd")))]
    let (base, name) = (CWD, opened.as_path());
    after_parent_open();
    let directory = openat(
        base,
        name,
        directory_flags | OFlags::NOFOLLOW,
        Mode::empty(),
    )
    .map_err(|errno| {
        let not_a_directory = errno == rustix::io::Errno::LOOP
            || errno == rustix::io::Errno::NOTDIR
            || statat(base, name, AtFlags::SYMLINK_NOFOLLOW)
                .is_ok_and(|entry| FileType::from_raw_mode(entry.st_mode) != FileType::Directory);
        if not_a_directory {
            DirectoryLeafError::NotRealDirectory {
                path: opened.clone(),
            }
        } else {
            io(&opened, errno.into())
        }
    })?;
    Ok((opened, directory))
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
