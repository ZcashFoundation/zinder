//! Record of the settled segment files a canonical primary has verified in
//! full, so that reopening the primary does not stream every unchanged file
//! again.
//!
//! Opening the primary always authenticates every pinned segment's header,
//! index, `index_sha256`, block hashes, boundary blocks, and stride and
//! module linkage. Without kernel `fs-verity` it also streams every payload
//! byte through SHA-256, and with raw blocks it decodes every supplement
//! chunk to cross-check it against them. That second part depends only on
//! the bytes of files whose pins `RocksDB` holds, and it dominates admission
//! of a large store.
//!
//! After an admission that succeeds, the primary records, for each stride,
//! the digest of its pinned index entry and the inode, length, and
//! modification time of each of its files. A later admission skips the
//! payload stream for a stride only when its pinned entry and every one of
//! its files still match that record. Any rewrite, replacement, truncation,
//! or change of pins therefore streams the stride again, and a mismatch still
//! refuses the store. Each admission also streams the strides verified the
//! most admissions ago, a [`ROLLING_REVERIFICATION_DIVISOR`]th of the
//! recorded corpus, so that every unchanged file is streamed again within
//! that many admissions.
//!
//! The stamp leaves out the device ID. A store restored from a block-level
//! volume snapshot, or a volume attached under another device number, keeps
//! every inode, length, modification time, and byte, so it is the same
//! verified corpus under a new device ID. A copy made file by file gets new
//! inodes and streams again. The inode change time is left out too, because
//! a recursive ownership or mode change on mount moves it on every file
//! without changing any byte.
//!
//! The record is only an optimization: a record that is missing, unreadable,
//! of another version, written for another database, or whose admission
//! counters are inconsistent streams everything, as before. Admission removes
//! the record, durably, before it lets the record skip any stride, and
//! streams everything when it cannot. Only the admission that succeeds writes
//! the next record, so a record that a failed replacement would leave behind
//! cannot make later admissions repeat the same rolling share. Reads never
//! rely on it. Without kernel `fs-verity` every served
//! segment read verifies the payload it returns against the authenticated
//! index, and with it the kernel verifies every page it reads.

use std::{
    collections::{HashMap, HashSet},
    fs::File,
    path::Path,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::{
    SettledSegmentsError, VerifiedDir, cache::SettledSegmentReaderCache,
    layout::SettledSegmentIndexEntry, snapshot::verify_pinned_segments_into_cache_with_plan,
};

/// How one primary admission verified its settled segments.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct PrimarySegmentAdmission {
    /// Strides admitted.
    pub(crate) strides: usize,
    /// Strides whose payloads admission streamed.
    pub(crate) streamed: usize,
    /// Streamed strides that matched the record and were streamed because
    /// they were streamed the most admissions ago.
    pub(crate) rolling: usize,
}

/// Verifies and caches every pinned segment of the canonical primary at
/// `store_root`, streaming the payloads of only the strides its verification
/// record does not vouch for, then records the admission.
///
/// Admission fails exactly as [`super::snapshot::verify_pinned_segments_into_cache`]
/// does on any stride it streams or checks. Failing to write the record is
/// logged and does not fail admission; the next admission streams more.
pub(crate) fn verify_primary_segments_into_cache(
    store_root: &Path,
    database_identity: &[u8],
    entries: &[SettledSegmentIndexEntry],
    cache: &SettledSegmentReaderCache,
) -> Result<PrimarySegmentAdmission, SettledSegmentsError> {
    verify_primary_segments_with_record_io(
        store_root,
        database_identity,
        entries,
        cache,
        RecordIo::FILESYSTEM,
    )
}

/// How admission removes and writes the record. Tests inject failures here.
#[derive(Clone, Copy)]
pub(super) struct RecordIo {
    pub(super) remove: fn(&VerifiedDir) -> Result<(), SettledSegmentsError>,
    pub(super) write:
        fn(&SegmentVerificationRecord, &VerifiedDir) -> Result<(), SettledSegmentsError>,
}

impl RecordIo {
    pub(super) const FILESYSTEM: Self = Self {
        remove: SegmentVerificationRecord::remove,
        write: SegmentVerificationRecord::write,
    };
}

pub(super) fn verify_primary_segments_with_record_io(
    store_root: &Path,
    database_identity: &[u8],
    entries: &[SettledSegmentIndexEntry],
    cache: &SettledSegmentReaderCache,
    record_io: RecordIo,
) -> Result<PrimarySegmentAdmission, SettledSegmentsError> {
    let root_dir = VerifiedDir::open_existing(store_root, &[])?;
    let plan = SegmentScanPlan::from_record(
        take_record(&root_dir, database_identity, record_io.remove),
        entries,
    );
    let outcomes =
        verify_pinned_segments_into_cache_with_plan(store_root, entries, false, cache, &plan)?;
    let record =
        SegmentVerificationRecord::after_admission(database_identity, entries, &outcomes, &plan);
    if let Err(error) = (record_io.write)(&record, &root_dir) {
        tracing::warn!(
            target: "zinder::store",
            event = "segment_verification_record_not_written",
            %error,
            "could not record the settled segment verification, so the next admission streams every segment"
        );
    }
    let admission = PrimarySegmentAdmission {
        strides: entries.len(),
        streamed: outcomes
            .iter()
            .filter(|outcome| outcome.payloads_scanned)
            .count(),
        rolling: plan.rolling_len(),
    };
    tracing::info!(
        target: "zinder::store",
        event = "settled_segment_admission_verified",
        strides = admission.strides,
        streamed = admission.streamed,
        rolling = admission.rolling,
        skipped = admission.strides - admission.streamed,
        "verified settled segments; strides unchanged since a recorded full verification skipped their payload stream"
    );
    Ok(admission)
}

/// Reads the record and removes it from the store root before admission
/// relies on it.
///
/// Only the admission that succeeds writes the next record. A record left
/// on disk while admission skips strides would, if that admission could not
/// replace it, make the next admission pick the same rolling share again.
/// So a record that cannot be removed vouches for nothing, and admission
/// streams every segment.
fn take_record(
    root_dir: &VerifiedDir,
    database_identity: &[u8],
    remove: fn(&VerifiedDir) -> Result<(), SettledSegmentsError>,
) -> Option<SegmentVerificationRecord> {
    let record = SegmentVerificationRecord::read(root_dir, database_identity)?;
    match remove(root_dir) {
        Ok(()) => Some(record),
        Err(error) => {
            tracing::warn!(
                target: "zinder::store",
                event = "segment_verification_record_not_removed",
                %error,
                "could not remove the settled segment verification record before relying on it, so admission streams every segment"
            );
            None
        }
    }
}

/// File name of the record in the canonical store root.
pub(crate) const SEGMENT_VERIFICATION_RECORD_FILE_NAME: &str = "segments-verification-record.json";

/// Each admission streams the payloads of at least this fraction of the
/// recorded strides again, those streamed the most admissions ago first.
pub(crate) const ROLLING_REVERIFICATION_DIVISOR: usize = 32;

const RECORD_FORMAT_VERSION: u32 = 1;
const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;

/// Identity of one opened segment file as the filesystem reports it.
///
/// It holds only what a block-level copy of the volume preserves, so a
/// restored snapshot keeps its record. See the module documentation for why
/// the device ID and the inode change time are left out.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct FileStamp {
    len: u64,
    ino: u64,
    mtime_secs: i64,
    mtime_nanos: i64,
}

impl FileStamp {
    /// Reads the stamp of an open file, or `None` where the platform does not
    /// report one.
    #[cfg(unix)]
    pub(crate) fn of(file: &File) -> Option<Self> {
        use std::os::unix::fs::MetadataExt as _;

        let metadata = file.metadata().ok()?;
        Some(Self {
            len: metadata.len(),
            ino: metadata.ino(),
            mtime_secs: metadata.mtime(),
            mtime_nanos: metadata.mtime_nsec(),
        })
    }

    /// Reads the stamp of an open file, or `None` where the platform does not
    /// report one.
    #[cfg(not(unix))]
    pub(crate) fn of(_file: &File) -> Option<Self> {
        None
    }
}

/// Stamps of every file of one stride, in module order, or `None` when one of
/// them has no stamp.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct StrideFileStamps(Option<Vec<FileStamp>>);

impl StrideFileStamps {
    pub(crate) fn of<'a>(files: impl IntoIterator<Item = &'a File>) -> Self {
        Self(files.into_iter().map(FileStamp::of).collect())
    }
}

/// How admission verified one stride.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StrideVerification {
    pub(crate) stamps: StrideFileStamps,
    /// Whether admission streamed the stride's payloads in this admission.
    pub(crate) payloads_scanned: bool,
}

/// Which strides one admission streams in full.
#[derive(Debug, Default)]
pub(crate) struct SegmentScanPlan {
    recorded: HashMap<u32, RecordedStride>,
    rolling: HashSet<u32>,
    /// Number of admissions the record counted before this one.
    recorded_admissions: u64,
}

impl SegmentScanPlan {
    /// A plan that streams every stride.
    pub(crate) fn scan_all() -> Self {
        Self::default()
    }

    /// Plans an admission of `entries` from the record left by earlier ones.
    pub(crate) fn from_record(
        record: Option<SegmentVerificationRecord>,
        entries: &[SettledSegmentIndexEntry],
    ) -> Self {
        let Some(record) = record else {
            return Self::scan_all();
        };
        let recorded_admissions = record.admissions;
        let recorded: HashMap<u32, RecordedStride> = record
            .strides
            .into_iter()
            .map(|stride| (stride.start_height, stride))
            .collect();
        let mut candidates: Vec<(u64, u32)> = entries
            .iter()
            .filter_map(|entry| {
                let start = entry.start_height.value();
                let stride = recorded.get(&start)?;
                (Some(stride.entry_sha256) == entry_digest(entry))
                    .then_some((stride.verified_in_admission, start))
            })
            .collect();
        candidates.sort_unstable();
        let rolling_count = candidates.len().div_ceil(ROLLING_REVERIFICATION_DIVISOR);
        let rolling = candidates
            .into_iter()
            .take(rolling_count)
            .map(|(_, start)| start)
            .collect();
        Self {
            recorded,
            rolling,
            recorded_admissions,
        }
    }

    /// Returns whether admission must stream the payloads of `entry`, whose
    /// files it opened with `stamps`.
    pub(crate) fn scans_payloads(
        &self,
        entry: &SettledSegmentIndexEntry,
        stamps: &StrideFileStamps,
    ) -> bool {
        let start = entry.start_height.value();
        if self.rolling.contains(&start) {
            return true;
        }
        let (Some(recorded), Some(stamps)) = (self.recorded.get(&start), stamps.0.as_ref()) else {
            return true;
        };
        Some(recorded.entry_sha256) != entry_digest(entry) || recorded.files != *stamps
    }

    /// Number of strides this plan streams because they were verified longest
    /// ago, whether or not they changed.
    pub(crate) fn rolling_len(&self) -> usize {
        self.rolling.len()
    }

    fn verified_in_admission(&self, entry: &SettledSegmentIndexEntry) -> Option<u64> {
        self.recorded
            .get(&entry.start_height.value())
            .map(|stride| stride.verified_in_admission)
    }
}

/// The persisted record of an admission that succeeded.
#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct SegmentVerificationRecord {
    version: u32,
    /// SHA-256 of the `RocksDB` database identity the record was written for.
    database_identity_sha256: [u8; 32],
    /// Number of admissions this record counts, the last one included.
    admissions: u64,
    strides: Vec<RecordedStride>,
}

#[derive(Debug, Deserialize, Serialize)]
struct RecordedStride {
    start_height: u32,
    /// SHA-256 of the stride's pinned `V1` index entry.
    entry_sha256: [u8; 32],
    files: Vec<FileStamp>,
    /// Number of the admission that last streamed the stride's payloads.
    verified_in_admission: u64,
}

impl SegmentVerificationRecord {
    /// Builds the record of an admission of `entries` that succeeded with
    /// `outcomes`, keeping the admission that last streamed each stride
    /// `plan` let it skip.
    pub(crate) fn after_admission(
        database_identity: &[u8],
        entries: &[SettledSegmentIndexEntry],
        outcomes: &[StrideVerification],
        plan: &SegmentScanPlan,
    ) -> Self {
        let admission = plan.recorded_admissions.saturating_add(1);
        let strides = entries
            .iter()
            .zip(outcomes)
            .filter_map(|(entry, outcome)| {
                let files = outcome.stamps.0.clone()?;
                let entry_sha256 = entry_digest(entry)?;
                let verified_in_admission = if outcome.payloads_scanned {
                    admission
                } else {
                    plan.verified_in_admission(entry)?
                };
                Some(RecordedStride {
                    start_height: entry.start_height.value(),
                    entry_sha256,
                    files,
                    verified_in_admission,
                })
            })
            .collect();
        Self {
            version: RECORD_FORMAT_VERSION,
            database_identity_sha256: Sha256::digest(database_identity).into(),
            admissions: admission,
            strides,
        }
    }

    /// Reads the record in `store_root` written for `database_identity`.
    ///
    /// Returns `None` when there is no such record. A record that exists but
    /// cannot be used is reported in the log and ignored.
    fn read(store_root: &VerifiedDir, database_identity: &[u8]) -> Option<Self> {
        let raw = match store_root.read_bounded_regular_file_nofollow(
            SEGMENT_VERIFICATION_RECORD_FILE_NAME,
            MAX_RECORD_BYTES,
        ) {
            Ok(raw) => raw,
            Err(SettledSegmentsError::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound =>
            {
                return None;
            }
            Err(error) => {
                log_unusable_record(&error.to_string());
                return None;
            }
        };
        let record: Self = match serde_json::from_slice(&raw) {
            Ok(record) => record,
            Err(error) => {
                log_unusable_record(&error.to_string());
                return None;
            }
        };
        if record.version != RECORD_FORMAT_VERSION {
            log_unusable_record("unsupported record version");
            return None;
        }
        if record.database_identity_sha256 != <[u8; 32]>::from(Sha256::digest(database_identity)) {
            log_unusable_record("record belongs to another database");
            return None;
        }
        if !record.has_consistent_admission_counters() {
            log_unusable_record("record counts admissions inconsistently");
            return None;
        }
        Some(record)
    }

    /// Returns whether every stride was last streamed in an admission the
    /// record counts, and the count can still advance.
    ///
    /// A stride that claims a later admission than the record counts would
    /// sort after every other candidate and could escape the rolling
    /// re-verification for far more than [`ROLLING_REVERIFICATION_DIVISOR`]
    /// admissions.
    fn has_consistent_admission_counters(&self) -> bool {
        self.admissions < u64::MAX
            && self
                .strides
                .iter()
                .all(|stride| stride.verified_in_admission <= self.admissions)
    }

    /// Removes the record from `store_root`, if there is one, and syncs the
    /// directory so that the removal survives a crash.
    fn remove(store_root: &VerifiedDir) -> Result<(), SettledSegmentsError> {
        match store_root.unlink_file(SEGMENT_VERIFICATION_RECORD_FILE_NAME) {
            Err(SettledSegmentsError::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(())
            }
            Err(error) => Err(error),
            Ok(()) => store_root.sync(),
        }
    }

    /// Replaces the record in `store_root` atomically.
    fn write(&self, store_root: &VerifiedDir) -> Result<(), SettledSegmentsError> {
        let bytes = serde_json::to_vec(self)?;
        store_root.write_file_atomic(SEGMENT_VERIFICATION_RECORD_FILE_NAME, &bytes)
    }
}

fn entry_digest(entry: &SettledSegmentIndexEntry) -> Option<[u8; 32]> {
    entry
        .encode_v1()
        .ok()
        .map(|encoded| Sha256::digest(encoded).into())
}

fn log_unusable_record(reason: &str) {
    tracing::warn!(
        target: "zinder::store",
        event = "segment_verification_record_ignored",
        reason,
        "settled segment verification record is unusable, so admission streams every segment"
    );
}
