//! Record of the settled segment files a canonical primary has verified in
//! full, so that reopening the primary does not stream every unchanged file
//! again.
//!
//! Every admission authenticates the pinned indexes, boundary blocks, and
//! links between strides and modules. For an unrecorded stride it also
//! cross-checks the raw blocks against their supplement when both exist.
//!
//! Only the canonical writer can defer the full shielded payload scan, and
//! only when kernel `fs-verity` verifies every file of the stride. Until
//! [`super::deferred_payload_scan`] verifies the file, the first read of each
//! row checks its payload digest. Snapshot export and bootstrap need those
//! checks before they return. Cold checkpoints and certification ignore the
//! record entirely.
//!
//! The record binds each verified stride to its pinned entry and the stamps
//! of all its files. The oldest 1/[`ROLLING_REVERIFICATION_DIVISOR`] of the
//! recorded strides are scanned again at each admission. A deferred stride
//! joins this rotation only after a successful scan.
//!
//! The stamp leaves out the device ID. A store restored from a block-level
//! volume snapshot, or a volume attached under another device number, keeps
//! every inode, length, modification time, and byte, so it is the same
//! verified corpus under a new device ID. A copy made file by file gets new
//! inodes and streams again. The inode change time is left out too, because
//! a recursive ownership or mode change on mount moves it on every file
//! without changing any byte.
//!
//! A record that is missing, unreadable, of another version, written for
//! another database, or whose admission counters are inconsistent vouches
//! for nothing, so admission streams or defers everything. When an admission
//! cannot replace the record, it removes the old one, so the next admission
//! streams or defers every stride instead of repeating the same rolling
//! share. If removal or directory synchronization fails, admission fails.
//!
//! The empty [`PAYLOAD_SCAN_FAILED_FILE_NAME`] marker can persist a failure
//! even when the record is too large to rewrite. While it exists, the next
//! admission must verify unrecorded strides synchronously. An unsuccessful
//! attempt to create the marker leaves first-read checks in force.
//!
//! Secondaries load [`PayloadVouchers`] at open and refresh them on catch-up
//! when the record changes or the corpus grows. A reader opened without a
//! matching voucher keeps its first-read digest checks.

use std::{
    collections::{HashMap, HashSet},
    fs::File,
    path::Path,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::{
    SettledSegmentsError, VerifiedDir,
    cache::SettledSegmentReaderCache,
    deferred_payload_scan::{DeferredPayloadScan, DeferredStride},
    layout::SettledSegmentIndexEntry,
    snapshot::verify_pinned_segments_into_cache_with_plan,
};

/// How one primary admission verified its settled segments.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct PrimarySegmentAdmission {
    /// Strides admitted.
    pub(crate) strides: usize,
    /// Strides whose payloads admission streamed.
    pub(crate) streamed: usize,
    /// Recorded strides selected for rolling re-verification.
    pub(crate) rolling: usize,
    /// Kernel-verified strides no record vouched for, admitted without
    /// streaming their payloads, which the background pass streams.
    pub(crate) deferred: usize,
}

/// What a primary admission does with the payloads of a stride its record
/// does not vouch for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum UnvouchedPayloads {
    /// Stream them before admitting the store.
    Stream,
    /// Leave those of strides kernel `fs-verity` verifies to the background
    /// scan, which only the canonical writer starts.
    DeferKernelVerified,
}

/// Verifies and caches every pinned segment of the canonical primary at
/// `store_root`, streaming the payloads of only the strides its verification
/// record does not vouch for, then records the admission.
///
/// With [`UnvouchedPayloads::DeferKernelVerified`], kernel-verified strides
/// the record does not vouch for are admitted without their payload stream
/// and returned as the background scan that streams them.
///
/// If the primary cannot replace the record, it must durably remove it
/// before admitting the store so the rolling scan cannot repeat forever.
pub(crate) fn verify_primary_segments_into_cache(
    store_root: &Path,
    database_identity: &[u8],
    entries: &[SettledSegmentIndexEntry],
    cache: &SettledSegmentReaderCache,
    unvouched: UnvouchedPayloads,
) -> Result<(PrimarySegmentAdmission, Option<DeferredPayloadScan>), SettledSegmentsError> {
    verify_primary_segments_with_record_io(
        store_root,
        database_identity,
        entries,
        cache,
        (unvouched, RecordIo::FILESYSTEM),
    )
}

/// How admission and the background scan remove and write the record and
/// mark a failed scan. Tests inject failures here.
#[derive(Clone, Copy, Debug)]
pub(super) struct RecordIo {
    pub(super) remove: fn(&VerifiedDir) -> Result<(), SettledSegmentsError>,
    pub(super) write:
        fn(&SegmentVerificationRecord, &VerifiedDir) -> Result<(), SettledSegmentsError>,
    pub(super) mark_scan_failed: fn(&VerifiedDir) -> Result<(), SettledSegmentsError>,
}

impl RecordIo {
    pub(super) const FILESYSTEM: Self = Self {
        remove: SegmentVerificationRecord::remove,
        write: SegmentVerificationRecord::write,
        mark_scan_failed,
    };
}

pub(super) fn verify_primary_segments_with_record_io(
    store_root: &Path,
    database_identity: &[u8],
    entries: &[SettledSegmentIndexEntry],
    cache: &SettledSegmentReaderCache,
    (unvouched, record_io): (UnvouchedPayloads, RecordIo),
) -> Result<(PrimarySegmentAdmission, Option<DeferredPayloadScan>), SettledSegmentsError> {
    let root_dir = VerifiedDir::open_existing(store_root, &[])?;
    let scan_failed = payload_scan_failed(&root_dir);
    if scan_failed {
        tracing::warn!(
            target: "zinder::store",
            event = "settled_segment_payload_verification_failure_found",
            "a background scan failed a settled segment, so admission streams every segment the record does not vouch for before the store is ready"
        );
    }
    let plan = SegmentScanPlan::from_record(
        SegmentVerificationRecord::read(&root_dir, database_identity),
        entries,
        if scan_failed {
            UnvouchedPayloads::Stream
        } else {
            unvouched
        },
    );
    let outcomes =
        verify_pinned_segments_into_cache_with_plan(store_root, entries, false, cache, &plan)?;
    let record =
        SegmentVerificationRecord::after_admission(database_identity, entries, &outcomes, &plan);
    persist_admission(&root_dir, &record, record_io, scan_failed)?;
    let deferred: Vec<DeferredStride> = entries
        .iter()
        .zip(&outcomes)
        .enumerate()
        .filter(|(_, (_, outcome))| outcome.payloads == StridePayloads::Deferred)
        .map(|(index, (entry, outcome))| DeferredStride {
            entry: entry.clone(),
            expected_prev_hash: index
                .checked_sub(1)
                .and_then(|previous| entries.get(previous))
                .map(|previous| previous.end_block.hash),
            stamps: outcome.stamps.clone(),
        })
        .collect();
    let count = |payloads: StridePayloads| {
        outcomes
            .iter()
            .filter(|outcome| outcome.payloads == payloads)
            .count()
    };
    let admission = PrimarySegmentAdmission {
        strides: entries.len(),
        streamed: count(StridePayloads::Streamed),
        rolling: plan.rolling_len(),
        deferred: deferred.len(),
    };
    tracing::info!(
        target: "zinder::store",
        event = "settled_segment_admission_verified",
        strides = admission.strides,
        streamed = admission.streamed,
        rolling = admission.rolling,
        deferred = admission.deferred,
        skipped = count(StridePayloads::Recorded),
        "verified settled segments; recorded strides skipped their payload stream and kernel-verified unrecorded strides wait for the background scan"
    );
    let scan = (!deferred.is_empty())
        .then(|| DeferredPayloadScan::new(store_root.to_path_buf(), record, deferred, record_io));
    Ok((admission, scan))
}

/// Writes the record of a successful admission, or removes the old one, and
/// clears a failed scan marker the admission resolved by streaming.
fn persist_admission(
    root_dir: &VerifiedDir,
    record: &SegmentVerificationRecord,
    record_io: RecordIo,
    scan_failed: bool,
) -> Result<(), SettledSegmentsError> {
    if let Err(error) = (record_io.write)(record, root_dir) {
        (record_io.remove)(root_dir).map_err(|remove| {
            SettledSegmentsError::StaleVerificationRecord {
                write: error.to_string(),
                remove: remove.to_string(),
            }
        })?;
        tracing::warn!(
            target: "zinder::store",
            event = "segment_verification_record_not_written",
            %error,
            "could not record the settled segment verification, so the next admission streams or defers every segment"
        );
    }
    if scan_failed && let Err(error) = clear_payload_scan_failure(root_dir) {
        tracing::warn!(
            target: "zinder::store",
            event = "settled_segment_payload_verification_failure_not_cleared",
            %error,
            "could not clear the failed background scan marker, so the next admission streams every unvouched segment again"
        );
    }
    Ok(())
}

/// File name of the record in the canonical store root.
pub(crate) const SEGMENT_VERIFICATION_RECORD_FILE_NAME: &str = "segments-verification-record.json";

/// File name, in the canonical store root, of the empty file whose presence
/// records that a background scan failed a stride.
pub(crate) const PAYLOAD_SCAN_FAILED_FILE_NAME: &str = "segments-verification-failed";

/// Returns whether a background scan failed a stride that no admission has
/// streamed since. A root that cannot be inspected counts as a failure.
fn payload_scan_failed(store_root: &VerifiedDir) -> bool {
    !matches!(
        store_root.stat_entry_nofollow(PAYLOAD_SCAN_FAILED_FILE_NAME),
        Ok(None)
    )
}

/// Durably records that a background scan failed a stride.
fn mark_scan_failed(store_root: &VerifiedDir) -> Result<(), SettledSegmentsError> {
    match store_root.create_named_exclusive_rw(PAYLOAD_SCAN_FAILED_FILE_NAME) {
        Ok(_) => {}
        Err(SettledSegmentsError::Io(error))
            if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    store_root.sync()
}

/// Removes the failed scan marker after an admission streamed every stride
/// the record does not vouch for.
fn clear_payload_scan_failure(store_root: &VerifiedDir) -> Result<(), SettledSegmentsError> {
    match store_root.unlink_file(PAYLOAD_SCAN_FAILED_FILE_NAME) {
        Err(SettledSegmentsError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            Ok(())
        }
        Err(error) => Err(error),
        Ok(()) => store_root.sync(),
    }
}

/// Each admission streams the payloads of at least this fraction of the
/// recorded strides again, those streamed the most admissions ago first.
pub(crate) const ROLLING_REVERIFICATION_DIVISOR: usize = 32;

/// Changes whenever a stride's scan starts checking more, so a record from
/// an older scan cannot vouch for a stride the current scan would check.
const RECORD_FORMAT_VERSION: u32 = 2;
const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;

/// The stamp of the verification record file in `store_root`, or `None`
/// when there is none, so a reader can tell when the primary rewrote it.
#[cfg(unix)]
pub(crate) fn record_file_stamp(store_root: &Path) -> Option<FileStamp> {
    std::fs::symlink_metadata(store_root.join(SEGMENT_VERIFICATION_RECORD_FILE_NAME))
        .ok()
        .filter(std::fs::Metadata::is_file)
        .map(|metadata| FileStamp::of_metadata(&metadata))
}

/// The stamp of the verification record file, or `None` where the platform
/// does not report one.
#[cfg(not(unix))]
pub(crate) const fn record_file_stamp(_store_root: &Path) -> Option<FileStamp> {
    None
}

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
        Some(Self::of_metadata(&file.metadata().ok()?))
    }

    /// Reads the stamp of an open file, or `None` where the platform does not
    /// report one.
    #[cfg(not(unix))]
    pub(crate) fn of(_file: &File) -> Option<Self> {
        None
    }

    #[cfg(unix)]
    fn of_metadata(metadata: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt as _;

        Self {
            len: metadata.len(),
            ino: metadata.ino(),
            mtime_secs: metadata.mtime(),
            mtime_nanos: metadata.mtime_nsec(),
        }
    }
}

/// Stamps of every file of one stride in module order, the shielded file
/// first, or `None` when one of them has no stamp.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct StrideFileStamps(Option<Vec<FileStamp>>);

impl StrideFileStamps {
    pub(crate) fn of<'a>(files: impl IntoIterator<Item = &'a File>) -> Self {
        Self(files.into_iter().map(FileStamp::of).collect())
    }

    /// The stamp of the stride's shielded file, which comes first.
    pub(crate) fn shielded(&self) -> Option<FileStamp> {
        self.0.as_deref().and_then(<[FileStamp]>::first).copied()
    }

    /// Whether both stamp the same files. Missing stamps match nothing.
    pub(crate) fn same_files(&self, other: &Self) -> bool {
        self.0.is_some() && self == other
    }
}

/// Shielded files whose payloads an admission checked against their row
/// index, by stride.
///
/// A kernel-verified reader skips the first-read payload digest only for a
/// file vouched for here under the pinned entry and the stamp it was opened
/// with. The primary vouches for every stride its own admission verified.
/// A secondary has no admission of its own, so it vouches only for what the
/// primary's verification record lists.
#[derive(Debug, Default)]
pub(crate) struct PayloadVouchers {
    files: HashMap<u32, VouchedShieldedFile>,
    /// Stamp of the record file these vouchers were read from.
    record_stamp: Option<FileStamp>,
}

#[derive(Clone, Copy, Debug)]
struct VouchedShieldedFile {
    entry_sha256: [u8; 32],
    stamp: FileStamp,
}

impl PayloadVouchers {
    /// Vouches for the shielded file of `entry` that admission opened with
    /// `stamp` and whose payloads it checked or found recorded.
    pub(crate) fn insert(&mut self, entry: &SettledSegmentIndexEntry, stamp: FileStamp) {
        if let Some(entry_sha256) = entry_digest(entry) {
            self.files.insert(
                entry.start_height.value(),
                VouchedShieldedFile {
                    entry_sha256,
                    stamp,
                },
            );
        }
    }

    /// Returns whether the shielded file of `entry`, opened with `stamp`, is
    /// the file an admission vouched for.
    pub(crate) fn vouches(
        &self,
        entry: &SettledSegmentIndexEntry,
        stamp: Option<FileStamp>,
    ) -> bool {
        let (Some(vouched), Some(stamp)) = (self.files.get(&entry.start_height.value()), stamp)
        else {
            return false;
        };
        vouched.stamp == stamp && Some(vouched.entry_sha256) == entry_digest(entry)
    }

    /// The vouchers of the verification record in `store_root` written for
    /// `database_identity`, or none when there is no usable record.
    ///
    /// `database_identity` is `None` when it could not be read. That vouches
    /// for nothing and leaves the record stamp unset, so the next catch-up
    /// tries again.
    pub(crate) fn recorded(store_root: &Path, database_identity: Option<&[u8]>) -> Self {
        let Some(database_identity) = database_identity else {
            return Self::default();
        };
        let record_stamp = record_file_stamp(store_root);
        let record = VerifiedDir::open_existing(store_root, &[])
            .map_err(|error| log_unusable_record(&error.to_string()))
            .ok()
            .and_then(|root_dir| SegmentVerificationRecord::read(&root_dir, database_identity));
        let files = record.map_or_else(HashMap::new, |record| {
            record
                .strides
                .into_iter()
                .filter_map(|stride| {
                    let stamp = *stride.files.first()?;
                    Some((
                        stride.start_height,
                        VouchedShieldedFile {
                            entry_sha256: stride.entry_sha256,
                            stamp,
                        },
                    ))
                })
                .collect()
        });
        Self {
            files,
            record_stamp,
        }
    }

    /// Stamp of the record file these vouchers were read from.
    pub(crate) const fn record_stamp(&self) -> Option<FileStamp> {
        self.record_stamp
    }
}

/// How admission verified one stride.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StrideVerification {
    pub(crate) stamps: StrideFileStamps,
    pub(crate) payloads: StridePayloads,
}

/// What admission did with one stride's payloads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StridePayloads {
    /// Streamed through their digests in this admission.
    Streamed,
    /// Skipped, because the record vouches for the stride.
    Recorded,
    /// Left to the background scan; reads check each payload digest on
    /// first read until it vouches for the stride.
    Deferred,
}

/// What one admission must do with a stride's payloads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PayloadScan {
    /// Skip the stream: the record vouches for the stride.
    Recorded,
    /// Stream them now.
    Required,
    /// Stream them now unless kernel `fs-verity` verifies every file of the
    /// stride, in which case the background scan streams them.
    Deferrable,
}

/// Which strides one admission streams in full.
#[derive(Debug, Default)]
pub(crate) struct SegmentScanPlan {
    recorded: HashMap<u32, RecordedStride>,
    rolling: HashSet<u32>,
    /// Number of admissions the record counted before this one.
    recorded_admissions: u64,
    /// Whether kernel-verified strides the record does not vouch for may
    /// wait for the background scan.
    defers_kernel_verified: bool,
}

impl SegmentScanPlan {
    /// A plan that streams every stride before admitting it.
    pub(crate) fn scan_all() -> Self {
        Self::default()
    }

    /// Plans a primary admission of `entries` from the record left by
    /// earlier ones.
    pub(crate) fn from_record(
        record: Option<SegmentVerificationRecord>,
        entries: &[SettledSegmentIndexEntry],
        unvouched: UnvouchedPayloads,
    ) -> Self {
        let defers_kernel_verified = unvouched == UnvouchedPayloads::DeferKernelVerified;
        let Some(record) = record else {
            return Self {
                defers_kernel_verified,
                ..Self::default()
            };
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
            defers_kernel_verified,
        }
    }

    /// Returns what admission must do with the payloads of `entry`, whose
    /// files it opened with `stamps`.
    pub(crate) fn payload_scan(
        &self,
        entry: &SettledSegmentIndexEntry,
        stamps: &StrideFileStamps,
    ) -> PayloadScan {
        let start = entry.start_height.value();
        if self.rolling.contains(&start) {
            return PayloadScan::Required;
        }
        let vouched = match (self.recorded.get(&start), stamps.0.as_ref()) {
            (Some(recorded), Some(stamps)) => {
                Some(recorded.entry_sha256) == entry_digest(entry) && recorded.files == *stamps
            }
            _ => false,
        };
        if vouched {
            PayloadScan::Recorded
        } else if self.defers_kernel_verified {
            PayloadScan::Deferrable
        } else {
            PayloadScan::Required
        }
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
    /// `plan` let it skip. Deferred strides stay out of it until the
    /// background scan records them.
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
                let verified_in_admission = match outcome.payloads {
                    StridePayloads::Streamed => admission,
                    StridePayloads::Recorded => plan.verified_in_admission(entry)?,
                    StridePayloads::Deferred => return None,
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

    /// Records that the background scan streamed every payload of `entry`
    /// in this record's admission, from the files `stamps` describes.
    pub(crate) fn record_streamed(
        &mut self,
        entry: &SettledSegmentIndexEntry,
        stamps: &StrideFileStamps,
    ) {
        let start_height = entry.start_height.value();
        self.strides
            .retain(|stride| stride.start_height != start_height);
        if let (Some(files), Some(entry_sha256)) = (stamps.0.clone(), entry_digest(entry)) {
            self.strides.push(RecordedStride {
                start_height,
                entry_sha256,
                files,
                verified_in_admission: self.admissions,
            });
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
    pub(super) fn write(&self, store_root: &VerifiedDir) -> Result<(), SettledSegmentsError> {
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
        "settled segment verification record is unusable, so it vouches for no segment"
    );
}
