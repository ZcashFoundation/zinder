//! The file that holds a `RocksDB` store's frozen header and journal.
//!
//! Admission decides whether a process may open a store, so it must not open
//! the database to find out. A 1.x `RocksDB` store therefore keeps its
//! [`StoreHeader`], its rebuild state, and the journal of
//! an unfinished upgrade step, in [`STORE_HEADER_FILE_NAME`] beside the
//! database files. Reading it costs one bounded read of a regular file,
//! whatever the database holds and whether or not a writer is running.
//!
//! The file is the encoded header, one byte that says whether a rebuild is
//! unfinished, the encoded journal when a step is unfinished, then a SHA-256
//! checksum of them all. [`replace`] swaps the whole file by rename, so a
//! reader sees either the old record or the new one, and its parts never
//! disagree.
//!
//! The canonical, wallet, and materialized-view stores all use this file. Their
//! crates wrap [`observe`] for their own layout.

use std::{
    fs::{File, Metadata},
    io::{self, Read as _, Write as _},
    path::{Path, PathBuf},
};

use sha2::{Digest as _, Sha256};

use crate::schema_admission::{
    HeaderDefect, JournalState, MigrationJournal, RebuildState, STORE_HEADER_MAGIC, SchemaVersion,
    StepCompatibility, StepProgress, StoreContents, StoreHeader, StoreObservation,
};

/// Name of the header file in a store directory.
///
/// The name identifies a 1.x store: its `v1` is the version of the frozen
/// file format, which every 1.x release reads. A directory without a file of
/// this name holds no 1.x store, whatever else it holds, so a store written
/// before the 1.x baseline is [`StoreContents::Unrecognized`].
pub const STORE_HEADER_FILE_NAME: &str = "store-header.v1.bin";
const CHECKSUM_DOMAIN: &[u8] = b"zinder.store-header.file.v1\0";
const CHECKSUM_LENGTH: usize = 32;
const JOURNAL_MAGIC: [u8; 8] = *b"ZNDRMJNL";
/// Name of the file a replacement writes before its rename.
const TEMPORARY_FILE_NAME: &str = "store-header.v1.bin.tmp";
const REBUILD_FINISHED: u8 = 0;
const REBUILD_UNFINISHED: u8 = 1;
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
const FILE_MAXIMUM_LENGTH: usize =
    HEADER_MAXIMUM_LENGTH + 1 + JOURNAL_MAXIMUM_LENGTH + CHECKSUM_LENGTH;
/// One byte past the limit tells a longer file from one that fits exactly.
const FILE_READ_LIMIT: u64 = FILE_MAXIMUM_LENGTH as u64 + 1;

/// A filesystem failure while reading or replacing a header file.
#[derive(Debug, thiserror::Error)]
#[error("store location {path:?} is unavailable: {source}")]
pub struct StoreLocationError {
    /// Path the failed call used.
    pub path: PathBuf,
    /// Underlying filesystem failure.
    #[source]
    pub source: io::Error,
}

impl StoreLocationError {
    /// Reports whether a bounded retry can clear this failure.
    ///
    /// These are an interrupted, timed-out, would-block, or busy filesystem
    /// call, and a path that is not found. A location that does not exist is
    /// an empty store, not an error, so not found means a symbolic link whose
    /// target is missing, such as an unmounted volume, or a store moved while
    /// it was read. Every other failure is permanent.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        is_transient(&self.source)
    }
}

pub(crate) fn is_transient(source: &io::Error) -> bool {
    matches!(
        source.kind(),
        io::ErrorKind::NotFound
            | io::ErrorKind::Interrupted
            | io::ErrorKind::TimedOut
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::ResourceBusy
    )
}

/// Observes the store at `path` without changing it or opening its database.
///
/// Without a header file, a missing path is [`StoreContents::Empty`], and so
/// is a directory that is empty or holds only what an interrupted first
/// [`replace`] left. Anything else is [`StoreContents::Unrecognized`].
///
/// # Errors
///
/// Returns [`StoreLocationError`] when the location cannot be read, including
/// a symbolic link whose target is missing. That is never an empty location.
pub fn observe(path: &Path) -> Result<StoreObservation, StoreLocationError> {
    observe_with(path, || {})
}

/// [`observe`], running `after_scan` between its scan of the directory and
/// its second read of the header file.
fn observe_with(
    path: &Path,
    after_scan: impl FnOnce(),
) -> Result<StoreObservation, StoreLocationError> {
    let Some(metadata) = existing_metadata(path).map_err(unavailable(path))? else {
        return Ok(StoreObservation::new(StoreContents::Empty));
    };
    if !metadata.is_dir() {
        return Ok(StoreObservation::new(StoreContents::Unrecognized));
    }
    if let Some(recorded) = read_header_file(path)? {
        return Ok(recorded);
    }
    let mut is_empty = true;
    for entry in std::fs::read_dir(path).map_err(unavailable(path))? {
        let entry = entry.map_err(unavailable(path))?;
        // The header precedes every other file, so a lone temporary file means
        // a crash stopped the first one before any store existed.
        if entry.file_name() == TEMPORARY_FILE_NAME
            && entry.file_type().map_err(unavailable(path))?.is_file()
        {
            continue;
        }
        is_empty = false;
        break;
    }
    if is_empty {
        return Ok(StoreObservation::new(StoreContents::Empty));
    }
    after_scan();
    // A finished store can be renamed into place after the first read. A
    // store that the scan saw has had its header since before it appeared.
    Ok(read_header_file(path)?
        .unwrap_or_else(|| StoreObservation::new(StoreContents::Unrecognized)))
}

/// Reports whether `directory` holds nothing but a header record.
///
/// A build records its header before `RocksDB` creates any file, so a crash in
/// between leaves such a directory, or one with only the replacement's
/// temporary file. It holds no data, and the writer that owns it may remove it.
///
/// # Errors
///
/// Returns [`StoreLocationError`] when the directory cannot be read.
pub fn holds_no_database(directory: &Path) -> Result<bool, StoreLocationError> {
    for entry in std::fs::read_dir(directory).map_err(unavailable(directory))? {
        let entry = entry.map_err(unavailable(directory))?;
        let name = entry.file_name();
        if (name != STORE_HEADER_FILE_NAME && name != TEMPORARY_FILE_NAME)
            || !entry.file_type().map_err(unavailable(directory))?.is_file()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether the store's data is complete, as its writer records it.
///
/// A wallet or view store is built under its final header, so its first record
/// is [`Self::Unfinished`], and its writer records [`Self::Finished`] only
/// after the built data is durable. A view store is finished once its empty
/// container exists, because each view records its own coverage. A canonical store is never rebuilt and
/// always records [`Self::Finished`], whether or not it has reached READY.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Rebuild {
    /// No rebuild is unfinished.
    Finished,
    /// The store's data is still being built.
    Unfinished,
}

/// Durably replaces the header file in the store directory `directory`.
///
/// The caller must be the only process that can write this store, because
/// replacements share one temporary name. For an existing store, `RocksDB`'s
/// own lock provides that. `RocksDB` has no lock yet when a fresh store records
/// its first header. A builder that creates the directory, and fails if it
/// exists, is the only writer. Any other builder needs a lock outside the
/// directory or on the directory itself, and observes the location again once it holds that lock. The
/// builder also syncs the parent of a directory it created.
///
/// A writer records the header before `RocksDB` creates its first file,
/// records a journal before the step it describes changes anything, and
/// removes the journal only after that step's writes are durable. A crash
/// therefore never leaves changed data beside a record that does not mention
/// the change. After an error the new record may already be in place, so the
/// caller repeats the call or stops.
pub fn replace(
    directory: &Path,
    header: StoreHeader,
    rebuild: Rebuild,
    journal: Option<MigrationJournal>,
) -> Result<(), StoreLocationError> {
    let target = directory.join(STORE_HEADER_FILE_NAME);
    let temporary = directory.join(TEMPORARY_FILE_NAME);
    // A leftover entry can be a link to the published record or another file,
    // so it is removed rather than truncated.
    match std::fs::remove_file(&temporary) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            return Err(unavailable(&temporary)(error));
        }
        _ => {}
    }
    let mut file = File::create_new(&temporary).map_err(unavailable(&temporary))?;
    file.write_all(&encode(header, rebuild, journal))
        .and_then(|()| file.sync_all())
        .map_err(unavailable(&temporary))?;
    std::fs::rename(&temporary, &target).map_err(unavailable(&target))?;
    File::open(directory)
        .and_then(|opened| opened.sync_all())
        .map_err(unavailable(directory))
}

fn read_header_file(directory: &Path) -> Result<Option<StoreObservation>, StoreLocationError> {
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
    Ok(Some(decode(&encoded)))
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

fn encode(header: StoreHeader, rebuild: Rebuild, journal: Option<MigrationJournal>) -> Vec<u8> {
    let mut encoded = header.encode();
    encoded.push(match rebuild {
        Rebuild::Finished => REBUILD_FINISHED,
        Rebuild::Unfinished => REBUILD_UNFINISHED,
    });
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
/// A record that fails its magic, length, or checksum names nothing, so its
/// journal and rebuild state are unreadable, never absent. Behind a
/// valid checksum, a rebuild byte or journal that does not decode is reported
/// as unreadable, so the store is never opened as finished.
fn decode(encoded: &[u8]) -> StoreObservation {
    let broken = |defect| {
        StoreObservation::new(StoreContents::InvalidHeader { defect })
            .with_journal(JournalState::Unreadable)
            .with_rebuild(RebuildState::Unreadable)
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
    if encoded.len() > FILE_MAXIMUM_LENGTH {
        return broken(length);
    }
    let Some((header, [rebuild, journal @ ..])) = recorded.split_at_checked(header_length) else {
        return broken(length);
    };
    if checksum(recorded) != *found_checksum {
        return broken(HeaderDefect::ChecksumMismatch);
    }
    let journal = if journal.is_empty() {
        JournalState::Absent
    } else {
        decode_journal(journal).map_or(JournalState::Unreadable, JournalState::Recorded)
    };
    StoreObservation::new(StoreContents::from_encoded_header(header))
        .with_journal(journal)
        .with_rebuild(match *rebuild {
            REBUILD_FINISHED => RebuildState::Absent,
            REBUILD_UNFINISHED => RebuildState::Unfinished,
            _ => RebuildState::Unreadable,
        })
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
