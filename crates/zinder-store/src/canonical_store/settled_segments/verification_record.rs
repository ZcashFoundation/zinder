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
//! Secondaries load [`PayloadVouchers`] at open and refresh them on catch-up.
//! A pinned secondary can also pick up a changed record without advancing
//! its fence. A reader opened without a matching voucher keeps its first-read
//! digest checks.

use std::{
    collections::{HashMap, HashSet},
    fs::File,
    path::Path,
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::settled_raw_block_segment::RawBlockSegmentIdentity;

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

fn verify_segment_admission(
    database_identity: &[u8],
    entries: &[SettledSegmentIndexEntry],
    raw_block_entries: &[RawBlockSegmentIdentity],
    cache: &SettledSegmentReaderCache,
    unvouched: UnvouchedPayloads,
) -> Result<(SegmentScanPlan, Vec<StrideVerification>), SettledSegmentsError> {
    let (record, _) = SegmentVerificationRecord::read(cache.root_dir(), database_identity);
    let plan = SegmentScanPlan::from_record(record, entries, unvouched);
    let outcomes = verify_pinned_segments_into_cache_with_plan(
        entries,
        raw_block_entries,
        false,
        cache,
        &plan,
    )?;
    Ok((plan, outcomes))
}

/// A read-only probe cannot advance the rolling scan or start a background pass.
pub(in crate::canonical_store) fn verify_probe_segments_into_cache(
    database_identity: &[u8],
    entries: &[SettledSegmentIndexEntry],
    raw_block_entries: &[RawBlockSegmentIdentity],
    cache: &SettledSegmentReaderCache,
) -> Result<(), SettledSegmentsError> {
    verify_segment_admission(
        database_identity,
        entries,
        raw_block_entries,
        cache,
        UnvouchedPayloads::Stream,
    )
    .map(drop)
}

/// Records freshly constructed settled strides after baseline publication so
/// the first reopen joins the rolling verification rotation instead of
/// re-streaming or deferring the corpus just built.
///
/// A failure to stamp or persist only logs a warning; the next admission falls
/// back to verifying or deferring those strides.
pub(crate) fn record_constructed_segments(
    database_identity: &[u8],
    entries: &[SettledSegmentIndexEntry],
    cache: &SettledSegmentReaderCache,
) {
    if entries.is_empty() {
        return;
    }
    let all_stamps = match super::snapshot::stamp_constructed_entries(cache.root_dir(), entries) {
        Ok(stamps) => stamps,
        Err(error) => {
            tracing::warn!(
                target: "zinder::store",
                event = "segment_verification_record_not_written",
                %error,
                "could not stamp freshly constructed settled segments, so the next admission verifies or defers them"
            );
            return;
        }
    };
    let mut record = SegmentVerificationRecord {
        version: RECORD_FORMAT_VERSION,
        database_identity_sha256: Sha256::digest(database_identity).into(),
        admissions: 1,
        strides: Vec::with_capacity(entries.len()),
    };
    for (entry, stamps) in entries.iter().zip(all_stamps) {
        if let Some(shielded) = stamps.shielded() {
            cache.vouch_for_payloads(entry, shielded);
        }
        record.record_streamed(entry, stamps);
    }
    if let Err(error) = record.write(cache.root_dir()) {
        tracing::warn!(
            target: "zinder::store",
            event = "segment_verification_record_not_written",
            %error,
            "could not record constructed settled segment verification, so the next admission verifies or defers them"
        );
    }
}

/// Verifies the pinned segments under the cache's store root and records the
/// admission, including the rolling checks of previously recorded strides.
///
/// With [`UnvouchedPayloads::DeferKernelVerified`], kernel-verified strides
/// the record does not vouch for are admitted without their payload stream
/// and returned as the background scan that streams them.
///
/// If the primary cannot replace the record, it must durably remove it
/// before admitting the store so the rolling scan cannot repeat forever.
pub(crate) fn verify_primary_segments_into_cache(
    database_identity: &[u8],
    entries: &[SettledSegmentIndexEntry],
    raw_block_entries: &[RawBlockSegmentIdentity],
    cache: &Arc<SettledSegmentReaderCache>,
    unvouched: UnvouchedPayloads,
) -> Result<(PrimarySegmentAdmission, Option<DeferredPayloadScan>), SettledSegmentsError> {
    verify_primary_segments_with_record_io(
        database_identity,
        (entries, raw_block_entries),
        cache,
        unvouched,
        RecordIo::FILESYSTEM,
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
    database_identity: &[u8],
    corpus: (&[SettledSegmentIndexEntry], &[RawBlockSegmentIdentity]),
    cache: &Arc<SettledSegmentReaderCache>,
    unvouched: UnvouchedPayloads,
    record_io: RecordIo,
) -> Result<(PrimarySegmentAdmission, Option<DeferredPayloadScan>), SettledSegmentsError> {
    let (entries, raw_block_entries) = corpus;
    let root_dir = cache.root_dir();
    let scan_failed = payload_scan_failed(root_dir);
    if scan_failed {
        tracing::warn!(
            target: "zinder::store",
            event = "settled_segment_payload_verification_failure_found",
            "a background scan failed a settled segment, so admission streams every segment the record does not vouch for before the store is ready"
        );
    }
    let (plan, outcomes) = verify_segment_admission(
        database_identity,
        entries,
        raw_block_entries,
        cache,
        if scan_failed {
            UnvouchedPayloads::Stream
        } else {
            unvouched
        },
    )?;
    let streamed = outcomes
        .iter()
        .filter(|outcome| outcome.payloads == StridePayloads::Streamed)
        .count();
    let (record, deferred) =
        SegmentVerificationRecord::after_admission(database_identity, entries, outcomes, &plan);
    persist_admission(root_dir, &record, record_io, scan_failed)?;
    let admission = PrimarySegmentAdmission {
        strides: entries.len(),
        streamed,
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
        skipped = admission.strides - admission.streamed - admission.deferred,
        "verified settled segments; recorded strides skipped their payload stream and kernel-verified unrecorded strides wait for the background scan"
    );
    let scan = (!deferred.is_empty())
        .then(|| DeferredPayloadScan::new(Arc::clone(cache), record, deferred, record_io));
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
const RECORD_FORMAT_VERSION: u32 = 1;
pub(super) const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;

/// The stamp of the verification record file in `store_root`, or `None`
/// when there is none, so a reader can tell when the primary rewrote it.
pub(crate) fn record_file_stamp(store_root: &Path) -> Option<FileStamp> {
    regular_file_stamp(&store_root.join(SEGMENT_VERIFICATION_RECORD_FILE_NAME))
}

/// The stamp of the regular file at `path`, or `None` when there is none.
#[cfg(unix)]
pub(crate) fn regular_file_stamp(path: &Path) -> Option<FileStamp> {
    std::fs::symlink_metadata(path)
        .ok()
        .filter(std::fs::Metadata::is_file)
        .map(|metadata| FileStamp::of_metadata(&metadata))
}

/// The stamp of a regular file, or `None` where the platform does not report
/// one.
#[cfg(not(unix))]
pub(crate) const fn regular_file_stamp(_path: &Path) -> Option<FileStamp> {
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
    pub(in crate::canonical_store) fn recorded(
        store_root: &VerifiedDir,
        database_identity: &[u8],
    ) -> Self {
        let (record, record_stamp) = SegmentVerificationRecord::read(store_root, database_identity);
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
    /// Reused the verification from the given admission.
    Recorded(u64),
    /// Left to the background scan; reads check each payload digest on
    /// first read until it vouches for the stride.
    Deferred,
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
        kernel_verified: bool,
    ) -> StridePayloads {
        let start = entry.start_height.value();
        if self.rolling.contains(&start) {
            return StridePayloads::Streamed;
        }
        if let (Some(recorded), Some(stamps)) = (self.recorded.get(&start), &stamps.0)
            && recorded.files == *stamps
            && Some(recorded.entry_sha256) == entry_digest(entry)
        {
            return StridePayloads::Recorded(recorded.verified_in_admission);
        }
        if self.defers_kernel_verified && kernel_verified {
            StridePayloads::Deferred
        } else {
            StridePayloads::Streamed
        }
    }

    /// Number of strides this plan streams because they were verified longest
    /// ago, whether or not they changed.
    pub(crate) fn rolling_len(&self) -> usize {
        self.rolling.len()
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
    /// Each contiguous entry either contributes its last successful verification
    /// or goes to the worker. Only the worker can add a deferred stride later.
    pub(super) fn after_admission(
        database_identity: &[u8],
        entries: &[SettledSegmentIndexEntry],
        outcomes: Vec<StrideVerification>,
        plan: &SegmentScanPlan,
    ) -> (Self, Vec<DeferredStride>) {
        let mut record = Self {
            version: RECORD_FORMAT_VERSION,
            database_identity_sha256: Sha256::digest(database_identity).into(),
            admissions: plan.recorded_admissions.saturating_add(1),
            strides: Vec::with_capacity(entries.len()),
        };
        let mut deferred = Vec::new();
        let mut expected_prev_hash = None;
        for (entry, outcome) in entries.iter().zip(outcomes) {
            match outcome.payloads {
                StridePayloads::Recorded(admission) => {
                    record.push(entry, outcome.stamps, admission);
                }
                StridePayloads::Streamed => record.record_streamed(entry, outcome.stamps),
                StridePayloads::Deferred => deferred.push(DeferredStride {
                    entry: entry.clone(),
                    expected_prev_hash,
                }),
            }
            expected_prev_hash = Some(entry.end_block.hash);
        }
        (record, deferred)
    }

    pub(super) fn verified_strides(&self) -> usize {
        self.strides.len()
    }

    pub(super) fn record_streamed(
        &mut self,
        entry: &SettledSegmentIndexEntry,
        stamps: StrideFileStamps,
    ) {
        self.push(entry, stamps, self.admissions);
    }

    fn push(
        &mut self,
        entry: &SettledSegmentIndexEntry,
        stamps: StrideFileStamps,
        verified_in_admission: u64,
    ) {
        if let (Some(files), Some(entry_sha256)) = (stamps.0, entry_digest(entry)) {
            self.strides.push(RecordedStride {
                start_height: entry.start_height.value(),
                entry_sha256,
                files,
                verified_in_admission,
            });
        }
    }

    /// Stamp the descriptor that supplied the bytes. A failed read leaves
    /// the stamp unset so secondary catch-up can retry the same file.
    fn read(
        store_root: &VerifiedDir,
        database_identity: &[u8],
    ) -> (Option<Self>, Option<FileStamp>) {
        let file = match store_root.read_bounded_regular_file_nofollow(
            SEGMENT_VERIFICATION_RECORD_FILE_NAME,
            MAX_RECORD_BYTES,
        ) {
            Ok(file) => file,
            Err(SettledSegmentsError::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound =>
            {
                return (None, None);
            }
            Err(error) => {
                log_unusable_record(&error.to_string());
                return (None, None);
            }
        };
        #[cfg(unix)]
        let stamp = Some(FileStamp::of_metadata(&file.1));
        #[cfg(not(unix))]
        let stamp = None;
        (Self::decode(&file.0, database_identity), stamp)
    }

    fn decode(raw: &[u8], database_identity: &[u8]) -> Option<Self> {
        let record: Self = match serde_json::from_slice(raw) {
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
