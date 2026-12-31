//! Refusal of a wallet path that is itself a mount point.
//!
//! A build creates its lock, `<wallet>.initializing`, and
//! `<wallet>.projection-load-staging` beside the wallet path, then renames the
//! initialized store onto it. With a volume mounted at the wallet path itself,
//! those siblings land on whatever holds the mount, such as a read-only
//! parent or a container layer that a restart discards, and the rename can
//! never replace the mount. A build therefore refuses such a path before it
//! creates anything, and the operator mounts the parent directory instead.

use std::{
    fs, io,
    path::{Path, PathBuf},
};

use crate::RocksDbWalletError;

/// The Linux mount table of the running process.
#[cfg(target_os = "linux")]
const MOUNTINFO_PATH: &str = "/proc/self/mountinfo";

/// Mount facts about a path, read from the running system or a test fixture.
pub(crate) trait MountTable {
    /// Returns the device number of the filesystem that holds `path`.
    fn device(&self, path: &Path) -> io::Result<u64>;

    /// Returns whether the mount table names `path` as a mount point.
    ///
    /// This also finds a bind mount of a directory from the parent's own
    /// filesystem, which has the parent's device number.
    fn names_mount_point(&self, path: &Path) -> Result<bool, MountTableError>;
}

/// A mount table that could not be read.
#[derive(Debug)]
pub(crate) struct MountTableError {
    /// The mount table file, such as `/proc/self/mountinfo`.
    pub(crate) table: PathBuf,
    /// Filesystem failure.
    pub(crate) source: io::Error,
}

/// The mounts of the running process.
///
/// Linux reads `/proc/self/mountinfo` and refuses the wallet path when it
/// cannot. Other Unix systems compare device numbers only, so a
/// same-filesystem bind mount there goes unnoticed. Non-Unix systems have no
/// stable device number in `std`, so no wallet path is refused there.
pub(crate) struct SystemMounts;

#[cfg(unix)]
impl MountTable for SystemMounts {
    fn device(&self, path: &Path) -> io::Result<u64> {
        use std::os::unix::fs::MetadataExt as _;

        Ok(fs::metadata(path)?.dev())
    }

    #[cfg(target_os = "linux")]
    fn names_mount_point(&self, path: &Path) -> Result<bool, MountTableError> {
        // Without the mount table a bind mount looks like a plain directory,
        // and resuming would delete an unfinished build at the mount point.
        // An unreadable table is therefore a refusal, never a pass.
        read_mount_table(Path::new(MOUNTINFO_PATH), path)
    }

    #[cfg(not(target_os = "linux"))]
    fn names_mount_point(&self, _path: &Path) -> Result<bool, MountTableError> {
        Ok(false)
    }
}

#[cfg(not(unix))]
impl MountTable for SystemMounts {
    fn device(&self, path: &Path) -> io::Result<u64> {
        // `std` exposes no stable volume identifier here. Every existing path
        // reports the same device, so the comparison never refuses.
        fs::metadata(path).map(|_| 0)
    }

    fn names_mount_point(&self, _path: &Path) -> Result<bool, MountTableError> {
        Ok(false)
    }
}

/// Refuses `wallet_path` when it is a mount point.
///
/// A path that does not exist yet is not a mount point.
pub(crate) fn refuse_mount_root(
    wallet_path: &Path,
    mounts: &dyn MountTable,
) -> Result<(), RocksDbWalletError> {
    let resolved = match fs::canonicalize(wallet_path) {
        Ok(resolved) => resolved,
        Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(RocksDbWalletError::PathUnavailable {
                path: wallet_path.to_path_buf(),
                source,
            });
        }
    };
    if is_mount_point(&resolved, mounts).map_err(|error| match error {
        MountProbeError::Path { path, source } => {
            RocksDbWalletError::PathUnavailable { path, source }
        }
        MountProbeError::Table(MountTableError { table, source }) => {
            RocksDbWalletError::MountTableUnavailable {
                path: wallet_path.to_path_buf(),
                table,
                source,
            }
        }
    })? {
        return Err(RocksDbWalletError::WalletPathIsMountPoint {
            path: wallet_path.to_path_buf(),
        });
    }
    Ok(())
}

/// Why [`is_mount_point`] could not decide.
#[derive(Debug)]
enum MountProbeError {
    /// The device of this path could not be read.
    Path { path: PathBuf, source: io::Error },
    /// The mount table could not be read.
    Table(MountTableError),
}

impl std::fmt::Display for MountProbeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Path { path, source } => write!(formatter, "{}: {source}", path.display()),
            Self::Table(MountTableError { table, source }) => {
                write!(formatter, "{}: {source}", table.display())
            }
        }
    }
}

impl std::error::Error for MountProbeError {}

/// Returns whether the resolved path `resolved` is a mount point.
fn is_mount_point(resolved: &Path, mounts: &dyn MountTable) -> Result<bool, MountProbeError> {
    let Some(parent) = resolved.parent() else {
        // The filesystem root is always a mount point.
        return Ok(true);
    };
    let device = |path: &Path| {
        mounts.device(path).map_err(|source| MountProbeError::Path {
            path: path.to_path_buf(),
            source,
        })
    };
    Ok(device(resolved)? != device(parent)?
        || mounts
            .names_mount_point(resolved)
            .map_err(MountProbeError::Table)?)
}

/// Reads the mount table at `table` and returns whether it lists `path`.
#[cfg(any(target_os = "linux", all(test, unix)))]
fn read_mount_table(table: &Path, path: &Path) -> Result<bool, MountTableError> {
    fs::read(table)
        .map(|mountinfo| mountinfo_names_mount_point(&mountinfo, path))
        .map_err(|source| MountTableError {
            table: table.to_path_buf(),
            source,
        })
}

/// Returns whether a `/proc/self/mountinfo` table lists `path` as a mount
/// point.
///
/// The fifth space-separated field of each line is the mount point, with
/// space, tab, newline, and backslash written as three-digit octal escapes.
#[cfg(any(target_os = "linux", all(test, unix)))]
fn mountinfo_names_mount_point(mountinfo: &[u8], path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt as _;

    let path = path.as_os_str().as_bytes();
    mountinfo
        .split(|&byte| byte == b'\n')
        .filter_map(|line| line.split(|&byte| byte == b' ').nth(4))
        .any(|mount_point| unescape_mount_point(mount_point) == path)
}

#[cfg(any(target_os = "linux", all(test, unix)))]
fn unescape_mount_point(field: &[u8]) -> Vec<u8> {
    let mut unescaped = Vec::with_capacity(field.len());
    let mut rest = field;
    while let Some((&first, after)) = rest.split_first() {
        if first == b'\\'
            && let Some((digits, after_escape)) = after.split_first_chunk::<3>()
            && let Some(byte) = octal_byte(*digits)
        {
            unescaped.push(byte);
            rest = after_escape;
        } else {
            unescaped.push(first);
            rest = after;
        }
    }
    unescaped
}

#[cfg(any(target_os = "linux", all(test, unix)))]
fn octal_byte(digits: [u8; 3]) -> Option<u8> {
    digits.iter().try_fold(0_u8, |byte, &digit| {
        if (b'0'..=b'7').contains(&digit) {
            byte.checked_mul(8)?.checked_add(digit - b'0')
        } else {
            None
        }
    })
}

/// A mount at one directory, for tests that need no real mount.
#[cfg(test)]
pub(crate) enum SimulatedMount {
    /// A separate filesystem mounted at the directory.
    Separate(std::path::PathBuf),
    /// A bind mount of a directory from its parent's filesystem.
    Bind(std::path::PathBuf),
}

#[cfg(test)]
impl SimulatedMount {
    fn mount_point(&self) -> &Path {
        match self {
            Self::Separate(mount_point) | Self::Bind(mount_point) => mount_point,
        }
    }
}

#[cfg(test)]
impl MountTable for SimulatedMount {
    fn device(&self, path: &Path) -> io::Result<u64> {
        let on_separate_device =
            matches!(self, Self::Separate(_)) && path.starts_with(self.mount_point());
        Ok(u64::from(on_separate_device))
    }

    fn names_mount_point(&self, path: &Path) -> Result<bool, MountTableError> {
        Ok(path == self.mount_point())
    }
}

/// Returns the names in `directory`, for tests that check a refusal created
/// nothing.
#[cfg(test)]
pub(crate) fn entry_names(
    directory: &Path,
) -> io::Result<std::collections::BTreeSet<std::ffi::OsString>> {
    fs::read_dir(directory)?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use tempfile::TempDir;

    use super::*;

    /// Device numbers set per path, for checking the device comparison.
    struct Devices {
        wallet: u64,
        parent: u64,
    }

    impl MountTable for Devices {
        fn device(&self, path: &Path) -> io::Result<u64> {
            Ok(if path.ends_with("wallet") {
                self.wallet
            } else {
                self.parent
            })
        }

        fn names_mount_point(&self, _path: &Path) -> Result<bool, MountTableError> {
            Ok(false)
        }
    }

    fn wallet_directory() -> Result<(TempDir, PathBuf), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let wallet = fs::canonicalize(temporary.path())?.join("wallet");
        fs::create_dir(&wallet)?;
        Ok((temporary, wallet))
    }

    #[test]
    fn a_device_change_at_the_wallet_path_marks_it_a_mount_point()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_temporary, wallet) = wallet_directory()?;

        assert!(is_mount_point(
            &wallet,
            &Devices {
                wallet: 7,
                parent: 3
            }
        )?);
        assert!(!is_mount_point(
            &wallet,
            &Devices {
                wallet: 3,
                parent: 3
            }
        )?);
        assert!(is_mount_point(Path::new("/"), &SystemMounts)?);
        assert!(!is_mount_point(&wallet, &SystemMounts)?);
        Ok(())
    }

    #[test]
    fn refusal_covers_separate_and_bind_mounts_but_not_a_mounted_parent()
    -> Result<(), Box<dyn std::error::Error>> {
        let (temporary, wallet) = wallet_directory()?;
        let parent = fs::canonicalize(temporary.path())?;

        for mount in [
            SimulatedMount::Separate(wallet.clone()),
            SimulatedMount::Bind(wallet.clone()),
        ] {
            assert!(matches!(
                refuse_mount_root(&wallet, &mount),
                Err(RocksDbWalletError::WalletPathIsMountPoint { path }) if path == wallet
            ));
        }
        refuse_mount_root(&wallet, &SimulatedMount::Separate(parent.clone()))?;
        refuse_mount_root(&wallet, &SimulatedMount::Bind(parent))?;
        refuse_mount_root(
            &wallet.with_file_name("absent"),
            &SimulatedMount::Bind(wallet),
        )?;
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn refusal_follows_a_symlink_to_the_mount_point() -> Result<(), Box<dyn std::error::Error>> {
        let (temporary, wallet) = wallet_directory()?;
        let link = temporary.path().join("wallet-link");
        std::os::unix::fs::symlink(&wallet, &link)?;

        assert!(matches!(
            refuse_mount_root(&link, &SimulatedMount::Bind(wallet)),
            Err(RocksDbWalletError::WalletPathIsMountPoint { path }) if path == link
        ));
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn an_unreadable_mount_table_refuses_and_names_the_table()
    -> Result<(), Box<dyn std::error::Error>> {
        struct MissingTable;

        impl MountTable for MissingTable {
            fn device(&self, _path: &Path) -> io::Result<u64> {
                Ok(0)
            }

            fn names_mount_point(&self, path: &Path) -> Result<bool, MountTableError> {
                read_mount_table(Path::new("/nonexistent/proc/self/mountinfo"), path)
            }
        }

        let (_temporary, wallet) = wallet_directory()?;
        let refusal = refuse_mount_root(&wallet, &MissingTable);

        assert!(
            matches!(
                &refusal,
                Err(RocksDbWalletError::MountTableUnavailable { path, table, source })
                    if *path == wallet
                        && table == Path::new("/nonexistent/proc/self/mountinfo")
                        && source.kind() == io::ErrorKind::NotFound
            ),
            "{refusal:?}"
        );
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn mountinfo_lists_escaped_and_bind_mount_points() {
        let mountinfo = b"\
22 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw
36 22 8:1 /srv/zinder/wallet /var/lib/zinder/wallet rw,relatime shared:1 - ext4 /dev/sda1 rw
37 22 0:42 / /mnt/zinder\\040data/wallet\\134x rw shared:2 - tmpfs tmpfs rw
malformed line
";

        assert!(mountinfo_names_mount_point(
            mountinfo,
            Path::new("/var/lib/zinder/wallet")
        ));
        assert!(mountinfo_names_mount_point(
            mountinfo,
            Path::new("/mnt/zinder data/wallet\\x")
        ));
        assert!(mountinfo_names_mount_point(mountinfo, Path::new("/")));
        assert!(!mountinfo_names_mount_point(
            mountinfo,
            Path::new("/var/lib/zinder")
        ));
        assert!(!mountinfo_names_mount_point(
            mountinfo,
            Path::new("/srv/zinder/wallet")
        ));
        assert!(!mountinfo_names_mount_point(
            mountinfo,
            Path::new("/mnt/zinder\\040data/wallet\\134x")
        ));
    }

    #[cfg(unix)]
    #[test]
    fn an_invalid_escape_is_kept_as_written() {
        assert_eq!(unescape_mount_point(b"/a\\040b"), b"/a b");
        assert_eq!(unescape_mount_point(b"/a\\9z"), b"/a\\9z");
        assert_eq!(unescape_mount_point(b"/a\\777"), b"/a\\777");
        assert_eq!(unescape_mount_point(b"/a\\04"), b"/a\\04");
    }
}
