//! The file that holds a `RocksDB` store's frozen header and journal.
//!
//! Admission decides whether a process may open a store, so it must not open
//! the database to find out. A 1.x `RocksDB` store therefore keeps its
//! [`StoreHeader`], and the journal of
//! an unfinished upgrade step, in [`STORE_HEADER_FILE_NAME`] beside the
//! database files. Reading it costs one bounded read of a regular file,
//! whatever the database holds and whether or not a writer is running.
//!
//! The file is the encoded header, then the encoded journal when a step is
//! unfinished, then a SHA-256 checksum of both. [`replace`] swaps the whole
//! file by rename, so a reader sees either the old record or the new one, and
//! the header and journal never disagree.
//!
//! The file does not say whether a derived store has finished its rebuild.
//! That readiness stays in the derived store's own database, so only code
//! that has read it may assess a derived store.

use std::{
    fs::{File, Metadata},
    io::{self, Read as _, Write as _},
    path::{Path, PathBuf},
};

use sha2::{Digest as _, Sha256};

use crate::schema_admission::{
    HeaderDefect, JournalState, MigrationJournal, STORE_HEADER_MAGIC, SchemaVersion,
    StepCompatibility, StepProgress, StoreContents, StoreHeader,
};

/// Name of the header file in a store directory.
pub(crate) const STORE_HEADER_FILE_NAME: &str = "store-header.bin";
const CHECKSUM_DOMAIN: &[u8] = b"zinder.store-header.file.v1\0";
const CHECKSUM_LENGTH: usize = 32;
const JOURNAL_MAGIC: [u8; 8] = *b"ZNDRMJNL";
/// Name of the file a replacement writes before its rename.
const TEMPORARY_FILE_NAME: &str = "store-header.bin.tmp";
const STEP_BLOCKING: u8 = 0;
const STEP_ONLINE: u8 = 1;
const PROGRESS_ABSENT: u8 = 0;
const PROGRESS_PRESENT: u8 = 1;
/// Header bytes that follow the identity: network, schema, and floor.
const HEADER_TAIL_LENGTH: usize = 4 + 2 + 2;
const HEADER_MAXIMUM_LENGTH: usize =
    STORE_HEADER_MAGIC.len() + 1 + u8::MAX as usize + HEADER_TAIL_LENGTH;
/// Magic, three schemas, step checksum, compatibility class, progress tag, and
/// both unit counts.
const JOURNAL_MAXIMUM_LENGTH: usize = JOURNAL_MAGIC.len() + 6 + 32 + 1 + 1 + 16;
const FILE_MAXIMUM_LENGTH: usize = HEADER_MAXIMUM_LENGTH + JOURNAL_MAXIMUM_LENGTH + CHECKSUM_LENGTH;
/// One byte past the limit tells a longer file from one that fits exactly.
const FILE_READ_LIMIT: u64 = FILE_MAXIMUM_LENGTH as u64 + 1;

/// A filesystem failure while reading or replacing a header file.
#[derive(Debug, thiserror::Error)]
#[error("store location {path:?} is unavailable: {source}")]
pub(crate) struct StoreLocationError {
    /// Path the failed call used.
    pub(crate) path: PathBuf,
    /// Underlying filesystem failure.
    #[source]
    pub(crate) source: io::Error,
}

/// What a store location holds, judged by its header file alone.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StoreLocation {
    /// Nothing exists there, or a directory does that is empty or holds only
    /// what an interrupted first [`replace`] left.
    Empty,
    /// Something exists there without a header file.
    Headerless {
        /// Whether an entry name matched the caller's earlier layout.
        earlier_layout: bool,
    },
    /// A header file exists, valid or not.
    Recorded {
        /// What the header record decodes to.
        contents: StoreContents,
        /// The journal recorded beside it.
        journal: JournalState,
    },
}

/// Reads what the location at `path` holds without changing it.
///
/// `is_earlier_layout` recognizes the name of a file that only a 0.x store of
/// the caller's lineage has. It runs only when there is no header file.
///
/// # Errors
///
/// Returns [`StoreLocationError`] when the location cannot be read, including
/// a symbolic link whose target is missing. That is never an empty location.
pub(crate) fn observe(
    path: &Path,
    is_earlier_layout: impl Fn(&str) -> bool,
) -> Result<StoreLocation, StoreLocationError> {
    let Some(metadata) = existing_metadata(path).map_err(unavailable(path))? else {
        return Ok(StoreLocation::Empty);
    };
    if !metadata.is_dir() {
        return Ok(StoreLocation::Headerless {
            earlier_layout: false,
        });
    }
    if let Some(recorded) = read_header_file(path)? {
        return Ok(recorded);
    }
    let mut is_empty = true;
    let mut earlier_layout = false;
    for entry in std::fs::read_dir(path).map_err(unavailable(path))? {
        let entry = entry.map_err(unavailable(path))?;
        // The header precedes every other file, so a lone temporary file means
        // a crash stopped the first one before any store existed.
        if entry.file_name() == TEMPORARY_FILE_NAME {
            continue;
        }
        is_empty = false;
        if entry.file_name().to_str().is_some_and(&is_earlier_layout) {
            earlier_layout = true;
            break;
        }
    }
    if is_empty {
        return Ok(StoreLocation::Empty);
    }
    // A finished store can be renamed into place after the first read. A
    // store that the scan saw has had its header since before it appeared.
    Ok(read_header_file(path)?.unwrap_or(StoreLocation::Headerless { earlier_layout }))
}

/// Durably replaces the header file in the store directory `directory`.
///
/// The caller must be the only process that can write this store, because
/// replacements share one temporary name. For an existing store, `RocksDB`'s
/// own lock provides that. `RocksDB` has no lock yet when a fresh store records
/// its first header, so its builder needs a lock outside the directory, and
/// observes the location again once it holds that lock. The builder also syncs
/// the parent of a directory it created.
///
/// A writer records the header before `RocksDB` creates its first file,
/// records a journal before the step it describes changes anything, and
/// removes the journal only after that step's writes are durable. A crash
/// therefore never leaves changed data beside a record that does not mention
/// the change. After an error the new record may already be in place, so the
/// caller repeats the call or stops.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "0.x writers record no header; the 1.x writer and upgrade runner will"
    )
)]
pub(crate) fn replace(
    directory: &Path,
    header: StoreHeader,
    journal: Option<MigrationJournal>,
) -> Result<(), StoreLocationError> {
    let target = directory.join(STORE_HEADER_FILE_NAME);
    let temporary = directory.join(TEMPORARY_FILE_NAME);
    let mut file = File::create(&temporary).map_err(unavailable(&temporary))?;
    file.write_all(&encode(header, journal))
        .and_then(|()| file.sync_all())
        .map_err(unavailable(&temporary))?;
    std::fs::rename(&temporary, &target).map_err(unavailable(&target))?;
    File::open(directory)
        .and_then(|opened| opened.sync_all())
        .map_err(unavailable(directory))
}

fn read_header_file(directory: &Path) -> Result<Option<StoreLocation>, StoreLocationError> {
    let path = directory.join(STORE_HEADER_FILE_NAME);
    let Some(metadata) = existing_metadata(&path).map_err(unavailable(&path))? else {
        return Ok(None);
    };
    let not_regular = || {
        unavailable(&path)(io::Error::new(
            io::ErrorKind::InvalidData,
            "the store header is not a regular file",
        ))
    };
    if !metadata.is_file() {
        return Err(not_regular());
    }
    let file = open_without_blocking(&path).map_err(unavailable(&path))?;
    // The entry can change between the two calls, so the open handle decides.
    if !file.metadata().map_err(unavailable(&path))?.is_file() {
        return Err(not_regular());
    }
    let mut encoded = Vec::with_capacity(FILE_MAXIMUM_LENGTH + 1);
    file.take(FILE_READ_LIMIT)
        .read_to_end(&mut encoded)
        .map_err(unavailable(&path))?;
    let (contents, journal) = decode(&encoded);
    Ok(Some(StoreLocation::Recorded { contents, journal }))
}

/// Opens `path` so that a FIFO swapped in at that name cannot block.
#[cfg(unix)]
fn open_without_blocking(path: &Path) -> io::Result<File> {
    use rustix::fs::{Mode, OFlags, open};

    open(
        path,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(io::Error::from)
}

#[cfg(not(unix))]
fn open_without_blocking(path: &Path) -> io::Result<File> {
    File::open(path)
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "called only by `replace`, which has no 0.x caller"
    )
)]
fn encode(header: StoreHeader, journal: Option<MigrationJournal>) -> Vec<u8> {
    let mut encoded = header.encode();
    if let Some(journal) = journal {
        encoded.extend_from_slice(&JOURNAL_MAGIC);
        for schema in [journal.from(), journal.to(), journal.compat_floor()] {
            encoded.extend_from_slice(&schema.get().to_be_bytes());
        }
        encoded.extend_from_slice(&journal.checksum());
        encoded.push(match journal.compatibility() {
            StepCompatibility::Blocking => STEP_BLOCKING,
            StepCompatibility::Online => STEP_ONLINE,
        });
        match journal.progress() {
            None => encoded.push(PROGRESS_ABSENT),
            Some(progress) => {
                encoded.push(PROGRESS_PRESENT);
                encoded.extend_from_slice(&progress.completed_units().to_be_bytes());
                encoded.extend_from_slice(&progress.total_units().to_be_bytes());
            }
        }
    }
    let checksum = checksum(&encoded);
    encoded.extend_from_slice(&checksum);
    encoded
}

/// Decodes a header file.
///
/// A record that fails its magic, length, or checksum names nothing. Behind a valid checksum, a journal that does not decode is
/// [`JournalState::Unreadable`], so the store is never opened as finished.
fn decode(encoded: &[u8]) -> (StoreContents, JournalState) {
    let broken = |defect| {
        (
            StoreContents::InvalidHeader { defect },
            JournalState::Absent,
        )
    };
    let Some(rest) = encoded.strip_prefix(&STORE_HEADER_MAGIC) else {
        return broken(HeaderDefect::MissingMagic);
    };
    let length = HeaderDefect::Length {
        found: encoded.len(),
    };
    let Some(&identity_length) = rest.first() else {
        return broken(length);
    };
    let header_length =
        STORE_HEADER_MAGIC.len() + 1 + usize::from(identity_length) + HEADER_TAIL_LENGTH;
    let Some((recorded, found_checksum)) = encoded.split_last_chunk::<CHECKSUM_LENGTH>() else {
        return broken(length);
    };
    if encoded.len() > FILE_MAXIMUM_LENGTH || recorded.len() < header_length {
        return broken(length);
    }
    if checksum(recorded) != *found_checksum {
        return broken(HeaderDefect::ChecksumMismatch);
    }
    let (header, journal) = recorded.split_at(header_length);
    let journal = if journal.is_empty() {
        JournalState::Absent
    } else {
        decode_journal(journal).map_or(JournalState::Unreadable, JournalState::Recorded)
    };
    (StoreContents::from_encoded_header(header), journal)
}

fn decode_journal(encoded: &[u8]) -> Option<MigrationJournal> {
    let rest = encoded.strip_prefix(&JOURNAL_MAGIC)?;
    let (schemas, rest) = rest.split_first_chunk::<6>()?;
    let (step_checksum, rest) = rest.split_first_chunk::<32>()?;
    let (&class, rest) = rest.split_first()?;
    let compatibility = match class {
        STEP_BLOCKING => StepCompatibility::Blocking,
        STEP_ONLINE => StepCompatibility::Online,
        _ => return None,
    };
    let [from_high, from_low, to_high, to_low, floor_high, floor_low] = *schemas;
    let schema = |high, low| SchemaVersion::new(u16::from_be_bytes([high, low]));
    let journal = MigrationJournal::new(
        schema(from_high, from_low)?,
        schema(to_high, to_low)?,
        schema(floor_high, floor_low)?,
        *step_checksum,
    )?
    .with_compatibility(compatibility);
    match rest.split_first()? {
        (&PROGRESS_ABSENT, []) => Some(journal),
        (&PROGRESS_PRESENT, units) => {
            let (completed, total) = units.split_first_chunk::<8>()?;
            let total: [u8; 8] = total.try_into().ok()?;
            let progress =
                StepProgress::new(u64::from_be_bytes(*completed), u64::from_be_bytes(total))?;
            Some(journal.with_progress(progress))
        }
        _ => None,
    }
}

fn checksum(recorded: &[u8]) -> [u8; CHECKSUM_LENGTH] {
    let mut digest = Sha256::new();
    digest.update(CHECKSUM_DOMAIN);
    digest.update(recorded);
    digest.finalize().into()
}

fn unavailable(path: &Path) -> impl FnOnce(io::Error) -> StoreLocationError {
    let path = path.to_path_buf();
    move |source| StoreLocationError { path, source }
}

/// Returns the metadata `path` resolves to, or `None` when nothing exists
/// there.
///
/// A symbolic link whose target is missing, anywhere in the path, is an
/// error. The OS reports `NotFound` for it too, but the store may only be
/// unmounted, and treating it as absent would let a writer start a new one.
fn existing_metadata(path: &Path) -> io::Result<Option<Metadata>> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == io::ErrorKind::NotFound && is_absent(path)? => Ok(None),
        Err(error) => Err(error),
    }
}

/// Whether the last component of `path` is missing from a real directory, or
/// from a parent that is itself absent this way.
fn is_absent(path: &Path) -> io::Result<bool> {
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Ok(false);
    };
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    // Rejoining drops a trailing separator, which would follow a link in the
    // last component.
    match std::fs::symlink_metadata(parent.join(name)) {
        Ok(_) => Ok(false),
        Err(error) if error.kind() == io::ErrorKind::NotFound => match std::fs::metadata(parent) {
            Ok(parent) => Ok(parent.is_dir()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => is_absent(parent),
            Err(error) => Err(error),
        },
        Err(error) => Err(error),
    }
}

#[cfg(test)]
#[path = "store_header_file_tests.rs"]
mod tests;
