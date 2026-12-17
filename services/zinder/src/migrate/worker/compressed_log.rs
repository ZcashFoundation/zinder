//! Refuses a store whose write-ahead log the pinned `RocksDB` would replay
//! compressed.
//!
//! `RocksDB` 11.12 decompresses each compressed log record while it replays
//! the log. When decompression fails, as it does when zstd cannot allocate
//! its window under the worker's address-space ceiling, the log reader drops
//! the record without reporting corruption, in every recovery mode. A
//! migration journal written last can then vanish, and the store reads as
//! having none. No Zinder writer compresses its log, so the worker refuses
//! such a log instead of replaying it.
//!
//! The engine's writer marks a compressed log with one `SetCompressionType`
//! record at offset 0 and writes it nowhere else. The reader in
//! `db/log_reader.cc` honours that record until it has returned a complete
//! logical record, and reports it as corruption after one, which already
//! fails the open. The check therefore reads only the first 32 KiB block of
//! each log and walks the records the reader passes before data:
//! timestamp-size, predecessor-log, and other safe-to-ignore records, and an
//! empty preallocated record. A complete record of the full type ends the
//! walk as uncompressed.
//!
//! A logical record larger than the rest of the block starts with a first
//! fragment, which the engine's writer extends to the end of the block when
//! the log is uncompressed. The walk accepts such a fragment as
//! uncompressed without reading its later blocks, so a marker placed inside
//! a fragmented record, which no engine writer produces, is outside what the
//! bound can see. A first fragment that leaves room for another header in
//! the block is not the writer's layout and is refused. So is a log that
//! starts with a middle or last fragment, which the reader reports as
//! corruption.
//!
//! The reader needs a whole header before it reads a record: 7 bytes, or 11
//! for the recyclable types that recycled logs use. It drops a shorter
//! remainder of a block as the block's trailer and goes on to the next one.
//! A first block that ends, or reaches such a remainder, before any data
//! record cannot be classified within the bound when the log continues past
//! it, and is refused. When the log ends there, nothing more is replayed.
//!
//! The walk does not verify checksums or log numbers. Under the
//! inspection's recovery mode, the reader treats a record that fails its
//! checksum as corruption that fails the open, or, in a recycled log, as
//! the end of that log, and a record from an older log as the end of the
//! log. Neither lets a later marker through.

use std::{
    fs::{self, File},
    io::{self, Read as _},
    path::Path,
};

use rustix::{
    fs::{FileType, Mode, OFlags, fstat, open},
    io::Errno,
};
use thiserror::Error;

/// Size of a log block; no physical record crosses one.
const BLOCK_BYTES: usize = 32 * 1024;
/// Checksum, length, and type.
const HEADER_BYTES: usize = 4 + 2 + 1;
/// A recyclable header adds the log number.
const RECYCLABLE_HEADER_BYTES: usize = HEADER_BYTES + 4;

const ZERO_TYPE: u8 = 0;
const FULL_TYPE: u8 = 1;
const FIRST_TYPE: u8 = 2;
const MIDDLE_TYPE: u8 = 3;
const LAST_TYPE: u8 = 4;
const RECYCLABLE_FULL_TYPE: u8 = 5;
const RECYCLABLE_FIRST_TYPE: u8 = 6;
const RECYCLABLE_MIDDLE_TYPE: u8 = 7;
const RECYCLABLE_LAST_TYPE: u8 = 8;
const SET_COMPRESSION_TYPE: u8 = 9;
const TIMESTAMP_SIZE_TYPE: u8 = 10;
const RECYCLABLE_TIMESTAMP_SIZE_TYPE: u8 = 11;
const PREDECESSOR_WAL_INFO_TYPE: u8 = 130;
const RECYCLABLE_PREDECESSOR_WAL_INFO_TYPE: u8 = 131;
/// Record types with this bit set are skipped by readers that do not know
/// them.
const SAFE_IGNORE_MASK: u8 = 1 << 7;

/// The worker does not replay the store's logs.
#[derive(Debug, Error)]
pub(super) enum LogRefusal {
    #[error(
        "write-ahead log {0} is compressed; the inspection replays only uncompressed logs, \
         because a compressed record that exceeds its memory limit is dropped without an error"
    )]
    Compressed(String),
    #[error(
        "write-ahead log {0} has no data record in its first block, so the inspection \
         cannot tell whether it is compressed"
    )]
    Unclassified(String),
    #[error("write-ahead log {0} is not a regular file")]
    NotRegular(String),
    #[error("cannot read write-ahead log {0}: {1}")]
    Unreadable(String, io::Error),
    #[error("cannot list the store's write-ahead logs: {0}")]
    Listing(io::Error),
}

/// How the first block of a log starts.
#[derive(Debug, PartialEq, Eq)]
enum Lead {
    /// A complete data record, a first fragment that fills the block, or
    /// the end of the log comes before any compression marker.
    Plain,
    Compressed,
    Unclassified,
}

/// Refuses the store at `store` when any of its write-ahead logs is
/// compressed or cannot be classified.
///
/// A missing store or log is not refused: what `RocksDB` cannot list or open
/// it does not replay, and the probe reports a missing store itself.
pub(super) fn refuse_compressed_logs(store: &Path) -> Result<(), LogRefusal> {
    let entries = match fs::read_dir(store) {
        Ok(entries) => entries,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(());
        }
        Err(error) => return Err(LogRefusal::Listing(error)),
    };
    for entry in entries {
        let entry = entry.map_err(LogRefusal::Listing)?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str().filter(|name| is_log_name(name)) else {
            continue;
        };
        match classify(&entry.path()) {
            Ok(Some(Lead::Plain) | None) => {}
            Ok(Some(Lead::Compressed)) => return Err(LogRefusal::Compressed(name.to_owned())),
            Ok(Some(Lead::Unclassified)) => {
                return Err(LogRefusal::Unclassified(name.to_owned()));
            }
            Err(Refusal::NotRegular) => return Err(LogRefusal::NotRegular(name.to_owned())),
            Err(Refusal::Io(error)) => return Err(LogRefusal::Unreadable(name.to_owned(), error)),
        }
    }
    Ok(())
}

/// `RocksDB` names a live log as a decimal number followed by `.log`.
fn is_log_name(name: &str) -> bool {
    name.strip_suffix(".log").is_some_and(|number| {
        !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
    })
}

enum Refusal {
    NotRegular,
    Io(io::Error),
}

/// Classifies one log, or returns `None` when it no longer exists.
///
/// The log is opened as `RocksDB` opens it, through any symbolic link, but
/// without blocking, so a FIFO cannot stall the worker before it is
/// refused.
fn classify(path: &Path) -> Result<Option<Lead>, Refusal> {
    let descriptor = match open(
        path,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOCTTY | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(descriptor) => descriptor,
        Err(Errno::NOENT) => return Ok(None),
        Err(error) => return Err(Refusal::Io(error.into())),
    };
    let status = fstat(&descriptor).map_err(|error| Refusal::Io(error.into()))?;
    if FileType::from_raw_mode(status.st_mode) != FileType::RegularFile {
        return Err(Refusal::NotRegular);
    }
    let mut start = Vec::with_capacity(BLOCK_BYTES + 1);
    File::from(descriptor)
        .take(u64::try_from(BLOCK_BYTES + 1).unwrap_or(u64::MAX))
        .read_to_end(&mut start)
        .map_err(Refusal::Io)?;
    let continues = start.len() > BLOCK_BYTES;
    start.truncate(BLOCK_BYTES);
    Ok(Some(lead(&start, continues)))
}

/// Walks the records the reader passes before data in the first block.
///
/// `continues` says whether the log extends past `block`.
fn lead(block: &[u8], continues: bool) -> Lead {
    // Running out of the first block without a data record is harmless only
    // when the log ends there too.
    let exhausted = if continues {
        Lead::Unclassified
    } else {
        Lead::Plain
    };
    let mut offset = 0;
    loop {
        let Some(header) = block.get(offset..offset + HEADER_BYTES) else {
            return exhausted;
        };
        let kind = header[6];
        let length = usize::from(u16::from_le_bytes([header[4], header[5]]));
        let header_bytes = if is_recyclable(kind) {
            RECYCLABLE_HEADER_BYTES
        } else {
            HEADER_BYTES
        };
        // The reader drops a header it cannot read whole as the trailer of
        // the block.
        if offset + header_bytes > block.len() {
            return exhausted;
        }
        if kind == SET_COMPRESSION_TYPE {
            return Lead::Compressed;
        }
        // The reader drops the rest of a block that holds a preallocated
        // empty record.
        if kind == ZERO_TYPE && length == 0 {
            return exhausted;
        }
        let end = offset + header_bytes + length;
        // A record cut short by the end of the log is a torn tail, and one
        // that crosses the block is corrupt.
        if end > block.len() {
            return exhausted;
        }
        match kind {
            FULL_TYPE | RECYCLABLE_FULL_TYPE => return Lead::Plain,
            // The record continues in the next block, and the uncompressed
            // writer leaves no room for another header in this one.
            FIRST_TYPE | RECYCLABLE_FIRST_TYPE => {
                return if BLOCK_BYTES - end < HEADER_BYTES {
                    Lead::Plain
                } else {
                    Lead::Unclassified
                };
            }
            TIMESTAMP_SIZE_TYPE
            | RECYCLABLE_TIMESTAMP_SIZE_TYPE
            | PREDECESSOR_WAL_INFO_TYPE
            | RECYCLABLE_PREDECESSOR_WAL_INFO_TYPE => {}
            // A middle or last fragment cannot start a log.
            MIDDLE_TYPE | LAST_TYPE | RECYCLABLE_MIDDLE_TYPE | RECYCLABLE_LAST_TYPE => {
                return Lead::Unclassified;
            }
            kind if kind & SAFE_IGNORE_MASK != 0 => {}
            // The reader reports any other type as corruption.
            _ => return Lead::Unclassified,
        }
        offset = end;
    }
}

/// The types whose header carries the log number, as the reader decides.
fn is_recyclable(kind: u8) -> bool {
    matches!(
        kind,
        RECYCLABLE_FULL_TYPE
            ..=RECYCLABLE_LAST_TYPE
                | RECYCLABLE_TIMESTAMP_SIZE_TYPE
                | RECYCLABLE_PREDECESSOR_WAL_INFO_TYPE
    )
}

#[cfg(test)]
mod tests;
