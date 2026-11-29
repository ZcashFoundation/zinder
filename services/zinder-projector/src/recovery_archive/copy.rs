//! Parallel file transfer into a private, unpublished workspace.

use std::{
    fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    str::FromStr,
    sync::atomic::{AtomicBool, Ordering},
    thread,
};

use rayon::prelude::*;
use sha2::{Digest, Sha256};

use super::{
    CANONICAL_CHECKPOINT_DIRECTORY_NAME, DirectoryEntryAction, MAX_RECOVERY_ARCHIVE_FILE_BYTES,
    PayloadBudget, RECOVERY_ARCHIVE_FILE_BUFFER_BYTES, RecoveryArchiveError, RecoveryArchiveFile,
    RecoveryValidationBudget, STATE_BUNDLE_MANIFEST_FILE_NAME, WALLET_CHECKPOINT_DIRECTORY_NAME,
    create_private_directory, create_private_file, normalized_relative_path,
    open_regular_file_nofollow, require_contract, require_not_hard_link_metadata, sync_directory,
    validate_archive_root_entries, visit_payload_directory,
};

/// Bounded number of files copied concurrently. Accepts counts from 1 to 32.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryCopyWorkers(u8);

impl RecoveryCopyWorkers {
    pub(super) const DEFAULT_MAX: Self = Self(8);

    /// Sets the copy worker count, if it is within the supported range.
    #[must_use]
    pub fn new(count: u8) -> Option<Self> {
        (1..=32).contains(&count).then_some(Self(count))
    }
}

impl Default for RecoveryCopyWorkers {
    fn default() -> Self {
        let available = thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        Self(
            u8::try_from(available)
                .unwrap_or(u8::MAX)
                .min(Self::DEFAULT_MAX.0),
        )
    }
}

impl FromStr for RecoveryCopyWorkers {
    type Err = &'static str;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        text.parse()
            .ok()
            .and_then(Self::new)
            .ok_or("copy workers must be between 1 and 32")
    }
}

impl std::fmt::Display for RecoveryCopyWorkers {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

/// File-copy concurrency and wallet validation limits for backup creation and restore.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RecoveryCopyOptions {
    /// Maximum files copied concurrently.
    pub workers: RecoveryCopyWorkers,
    /// Wallet checkpoint validation limits.
    pub validation: RecoveryValidationBudget,
}

impl From<RecoveryValidationBudget> for RecoveryCopyOptions {
    fn from(validation: RecoveryValidationBudget) -> Self {
        Self {
            validation,
            ..Self::default()
        }
    }
}

#[derive(Default)]
struct CopyPlan {
    files: Vec<(String, u64)>,
    directories: Vec<PathBuf>,
    budget: PayloadBudget,
}

impl CopyPlan {
    fn scan_directory(
        &mut self,
        source: &Path,
        relative: &Path,
    ) -> Result<(), RecoveryArchiveError> {
        visit_payload_directory(
            source,
            relative,
            "state-bundle payload directory",
            |source_path, nested, action, metadata| match action {
                DirectoryEntryAction::RegularFile => self.add_file(nested, metadata.len()),
                DirectoryEntryAction::Subdirectory => self.scan_directory(source_path, nested),
            },
        )?;
        self.directories.push(relative.to_path_buf());
        Ok(())
    }

    fn add_file(&mut self, relative: &Path, bytes: u64) -> Result<(), RecoveryArchiveError> {
        self.budget.reserve_file(bytes)?;
        self.files
            .push((normalized_relative_path(relative)?, bytes));
        Ok(())
    }
}

pub(super) fn copy_archive_payload(
    source: &Path,
    target: &Path,
    expected: Option<&[RecoveryArchiveFile]>,
    workers: RecoveryCopyWorkers,
) -> Result<Vec<RecoveryArchiveFile>, RecoveryArchiveError> {
    validate_archive_root_entries(source, expected.is_some())?;
    let inner = Path::new(STATE_BUNDLE_MANIFEST_FILE_NAME);
    let inner_source = source.join(inner);
    let metadata = fs::symlink_metadata(&inner_source)
        .map_err(|error| RecoveryArchiveError::io(&inner_source, error))?;
    require_contract(
        metadata.is_file(),
        "state-bundle manifest must be a regular file",
    )?;
    let mut plan = CopyPlan::default();
    plan.add_file(inner, metadata.len())?;
    for directory in [
        CANONICAL_CHECKPOINT_DIRECTORY_NAME,
        WALLET_CHECKPOINT_DIRECTORY_NAME,
    ] {
        plan.scan_directory(&source.join(directory), Path::new(directory))?;
    }
    plan.files
        .sort_unstable_by(|left, right| left.0.cmp(&right.0));
    if let Some(pinned) = expected {
        validate_copy_inventory(&plan.files, pinned)?;
    }
    for directory in plan.directories.iter().rev() {
        create_private_directory(&target.join(directory))?;
    }
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(usize::from(workers.0).min(plan.files.len()))
        .build()
        .map_err(|error| RecoveryArchiveError::io(target, io::Error::other(error)))?;
    let abort = AtomicBool::new(false);
    let mut copied = pool.install(|| {
        plan.files
            .into_par_iter()
            .enumerate()
            .filter_map(|(index, (relative, bytes))| {
                if abort.load(Ordering::Relaxed) {
                    return None;
                }
                let pinned = expected.map(|files| &files[index]);
                let copied = copy_regular_file(source, target, (relative, bytes), pinned, &abort);
                if copied.is_err() {
                    abort.store(true, Ordering::Relaxed);
                }
                // Cancelled workers return no file so the original copy error reaches the caller.
                copied.transpose()
            })
            .collect::<Result<Vec<_>, RecoveryArchiveError>>()
    })?;
    // The walk records parents after their children. Sync them in that order after all workers join.
    for directory in &plan.directories {
        sync_directory(&target.join(directory))?;
    }
    sync_directory(target)?;
    copied.sort_unstable_by(|left, right| left.path.cmp(&right.path));
    Ok(copied)
}

fn validate_copy_inventory(
    observed: &[(String, u64)],
    pinned: &[RecoveryArchiveFile],
) -> Result<(), RecoveryArchiveError> {
    for index in 0..observed.len().max(pinned.len()) {
        match (observed.get(index), pinned.get(index)) {
            (Some((path, bytes)), Some(file))
                if *path == file.path && *bytes == file.byte_length => {}
            (observed, pinned) => {
                let observed = observed.map_or_else(
                    || "no file".to_owned(),
                    |(path, bytes)| format!("{path} ({bytes} bytes)"),
                );
                let expected = pinned.map_or_else(
                    || "no file".to_owned(),
                    |file| format!("{} ({} bytes)", file.path, file.byte_length),
                );
                return Err(RecoveryArchiveError::contract(format!(
                    "backup inventory mismatch: expected {expected}, found {observed}"
                )));
            }
        }
    }
    Ok(())
}

fn copy_regular_file(
    source: &Path,
    target: &Path,
    (relative, bytes): (String, u64),
    pinned: Option<&RecoveryArchiveFile>,
    abort: &AtomicBool,
) -> Result<Option<RecoveryArchiveFile>, RecoveryArchiveError> {
    let source = source.join(&relative);
    let mut input = open_regular_file_nofollow(&source, "state-bundle payload file")?;
    let metadata = input
        .metadata()
        .map_err(|error| RecoveryArchiveError::io(&source, error))?;
    if !metadata.is_file() || metadata.len() != bytes {
        return Err(RecoveryArchiveError::contract(format!(
            "state-bundle payload file changed while opening {relative}: expected a regular file of {bytes} bytes, found {} bytes",
            metadata.len()
        )));
    }
    if pinned.is_some() {
        require_not_hard_link_metadata(&source, &metadata, "sealed recovery payload file")?;
    }
    let Some((byte_length, sha256)) =
        stream_file_copy(&source, &mut input, &target.join(&relative), bytes, abort)?
    else {
        return Ok(None);
    };
    let file = RecoveryArchiveFile {
        path: relative,
        byte_length,
        sha256,
    };
    file.validate()?;
    if pinned.is_some_and(|expected| *expected != file) {
        return Err(RecoveryArchiveError::contract(format!(
            "backup file digest differs from pinned inventory: {}",
            file.path
        )));
    }
    Ok(Some(file))
}

fn stream_file_copy(
    source: &Path,
    input: &mut impl Read,
    target: &Path,
    expected_len: u64,
    abort: &AtomicBool,
) -> Result<Option<(u64, String)>, RecoveryArchiveError> {
    let mut output = create_private_file(target)?;
    let mut digest = Sha256::new();
    let mut byte_length = 0_u64;
    let mut buffer = vec![0_u8; RECOVERY_ARCHIVE_FILE_BUFFER_BYTES];
    loop {
        if abort.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let read = input
            .read(&mut buffer)
            .map_err(|source_error| RecoveryArchiveError::io(source, source_error))?;
        if read == 0 {
            break;
        }
        let next_length =
            byte_length
                .checked_add(u64::try_from(read).map_err(|_| {
                    RecoveryArchiveError::contract("read length does not fit in u64")
                })?)
                .ok_or_else(|| {
                    RecoveryArchiveError::contract("recovery payload byte length overflows u64")
                })?;
        require_contract(
            next_length <= expected_len && next_length <= MAX_RECOVERY_ARCHIVE_FILE_BYTES,
            "state-bundle payload file changed or exceeds the fixed byte limit while copying",
        )?;
        output
            .write_all(&buffer[..read])
            .map_err(|source_error| RecoveryArchiveError::io(target, source_error))?;
        digest.update(&buffer[..read]);
        byte_length = next_length;
    }
    if abort.load(Ordering::Relaxed) {
        return Ok(None);
    }
    require_contract(
        byte_length == expected_len,
        "state-bundle payload file changed while recovery packaging copied it",
    )?;
    output
        .sync_all()
        .map_err(|source_error| RecoveryArchiveError::io(target, source_error))?;
    Ok(Some((byte_length, hex::encode(digest.finalize()))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_copy_stops_at_the_next_buffer_after_a_peer_fails() -> eyre::Result<()> {
        struct AbortAfterRead<'a>(&'a AtomicBool);

        impl Read for AbortAfterRead<'_> {
            fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
                assert!(!self.0.swap(true, Ordering::Relaxed));
                buffer.fill(b'x');
                Ok(buffer.len())
            }
        }

        let root = tempfile::tempdir()?;
        let target = root.path().join("partial");
        let abort = AtomicBool::new(false);
        let expected_len = u64::try_from(RECOVERY_ARCHIVE_FILE_BUFFER_BYTES * 2)?;
        assert!(
            stream_file_copy(
                Path::new("fixture"),
                &mut AbortAfterRead(&abort),
                &target,
                expected_len,
                &abort,
            )?
            .is_none()
        );
        assert_eq!(fs::metadata(target)?.len(), expected_len / 2);
        Ok(())
    }
}
