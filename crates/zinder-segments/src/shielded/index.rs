//! Sans-I/O range planner, verifier, and decoder for `ZSHRNG01` segments.

use std::{ops::Range, sync::Arc, time::Duration};

use bytes::Bytes;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};
use sha2::{Digest, Sha256};
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, wire::decode_internal_block_hash,
};
use zinder_proto::compat::lightwalletd::{
    BoundedChunkRetention, EncodedBlock, EncodedBlockBatcher,
};

use crate::{ByteRange, HeightOrder, IndexPageIntegrity};

use super::{
    PoolPresenceMask, SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES, SettledShieldedSegmentError,
    ShieldedProjectionSelection, ShieldedSegmentHeader, ShieldedSegmentIdentity,
    format::{
        CompactShieldedRow, DecodedRowIndexEntry, FRAME_PREFIX_LEN, FRAME_PREFIX_U32, HEADER_LEN,
        INDEX_PAGE_ROWS, LARGE_ROW_ISOLATION_MIN_BYTES, REPACKED_SHORT_BATCH_BYTES,
        ROW_INDEX_ENTRY_LEN, SLAB_TARGET_BYTES, TRAILER_LEN, VALIDATION_INVALID, VALIDATION_VALID,
        decode_frame_prefix, frame_span,
    },
    wire_projection::{
        ExpectedShieldedBlock, project_shielded_block_wire_with_scratch,
        synthesize_empty_nullifier_block, synthesize_empty_nullifier_payload,
        validate_shielded_block_wire,
    },
};

/// Reusable scratch buffers for sans-I/O and buffered `ZSHRNG01` projection.
#[derive(Debug, Default)]
pub struct ShieldedReadScratch {
    projected_frame: Vec<u8>,
    tx_scratch: Vec<u8>,
}

/// On-disk slice of raw `80`-byte `ZSHRNG01` row index entries paired with its
/// byte offset inside the segment.
#[derive(Clone, Copy, Debug)]
pub struct ShieldedIndexSlice<'a> {
    /// Segment byte offset at which `bytes[0]` starts.
    pub base_offset: u64,
    /// Raw on-disk row index bytes covering at least the requested rows.
    pub bytes: &'a [u8],
}

impl<'a> ShieldedIndexSlice<'a> {
    /// Creates a positioned slice over raw on-disk row index entries.
    #[must_use]
    pub const fn new(base_offset: u64, bytes: &'a [u8]) -> Self {
        Self { base_offset, bytes }
    }
}

/// Authenticated view over raw on-disk `ZSHRNG01` row index entries.
///
/// Under [`IndexPageIntegrity::PortablePageDigests`], constructing this value
/// verifies every covered `64`-row page once against the segment's in-memory
/// `index_page_digests`.
#[derive(Clone, Copy, Debug)]
pub struct VerifiedShieldedIndexSlice<'a> {
    segment_sha256: [u8; 32],
    base_row: usize,
    bytes: &'a [u8],
}

impl VerifiedShieldedIndexSlice<'_> {
    /// Decodes the authenticated `80`-byte row entry at `row_idx`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] if `row_idx` falls
    /// outside this slice or the entry fails structural checks.
    pub fn entry(
        &self,
        row_idx: usize,
    ) -> Result<DecodedRowIndexEntry, SettledShieldedSegmentError> {
        let local_idx = row_idx.checked_sub(self.base_row).ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat(
                "shielded index slice precedes requested row".to_owned(),
            )
        })?;
        let byte_start = local_idx.checked_mul(ROW_INDEX_ENTRY_LEN).ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat("shielded index offset overflow".to_owned())
        })?;
        let byte_end = byte_start.checked_add(ROW_INDEX_ENTRY_LEN).ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat("shielded index offset overflow".to_owned())
        })?;
        let raw_slice = self.bytes.get(byte_start..byte_end).ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat(
                "shielded index slice does not cover requested row".to_owned(),
            )
        })?;
        let fixed: &[u8; ROW_INDEX_ENTRY_LEN] = raw_slice.try_into().map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat("short shielded index entry".to_owned())
        })?;
        DecodedRowIndexEntry::decode(fixed)
    }

    /// Returns the wire-order block hash stored at `row_idx`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] if `row_idx` is
    /// outside this slice or the entry is malformed.
    pub fn block_hash_wire(&self, row_idx: usize) -> Result<[u8; 32], SettledShieldedSegmentError> {
        Ok(self.entry(row_idx)?.block_hash_wire)
    }
}

/// Fetched byte slices supplying one [`ShieldedReadStep`] to sans-I/O decoding.
#[derive(Clone, Debug, Default)]
pub struct ShieldedFetchedSlab<'a, B = Vec<u8>> {
    /// Raw `Slab 0` bytes for `step.slab_byte_range()`, if any.
    pub slab_bytes: Option<B>,
    /// Authenticated on-disk index view from [`SettledShieldedSegmentIndex::authenticate_index_slice`], if needed.
    pub verified_index: Option<VerifiedShieldedIndexSlice<'a>>,
}

impl<'a> ShieldedFetchedSlab<'a> {
    /// Bundles an optional fetched slab buffer and optional authenticated index view.
    #[must_use]
    pub const fn new(
        slab_bytes: Option<Vec<u8>>,
        verified_index: Option<VerifiedShieldedIndexSlice<'a>>,
    ) -> Self {
        Self {
            slab_bytes,
            verified_index,
        }
    }
}

impl<'a> ShieldedFetchedSlab<'a, Bytes> {
    /// Bundles a shared slab byte slice and optional authenticated index view.
    #[must_use]
    pub const fn from_shared(
        slab_bytes: Option<Bytes>,
        verified_index: Option<VerifiedShieldedIndexSlice<'a>>,
    ) -> Self {
        Self {
            slab_bytes,
            verified_index,
        }
    }
}

/// Sans-I/O request for verifying and streaming one [`ShieldedReadStep`] into
/// an [`EncodedBlockBatcher`].
pub struct ShieldedSlabDecodeRequest<'a, B = Vec<u8>> {
    /// Planned step to decode.
    pub step: &'a ShieldedReadStep,
    /// Fetched slab and index bytes matching `step`.
    pub fetched: ShieldedFetchedSlab<'a, B>,
    /// Shielded pool and redaction projection to emit.
    pub selection: ShieldedProjectionSelection,
    /// Output emission order across the rows in `step`.
    pub order: HeightOrder,
}

/// Multi-step [`EncodedBlock`] repacker preserving `32 KiB` batch boundaries
/// across consecutive [`ShieldedReadStep`] invocations.
#[derive(Debug, Default)]
pub struct ShieldedBlocksAccumulator {
    packed_out: Vec<u8>,
    out: Vec<EncodedBlock>,
}

impl ShieldedBlocksAccumulator {
    /// Creates an empty block accumulator pre-sized for `capacity` frames.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            packed_out: Vec::new(),
            out: Vec::with_capacity(capacity),
        }
    }

    /// Flushes any trailing packed short frames and returns the accumulated blocks.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] on invalid packed gRPC framing.
    pub fn finish(mut self) -> Result<Vec<EncodedBlock>, SettledShieldedSegmentError> {
        flush_packed_blocks(&mut self.packed_out, &mut self.out)?;
        Ok(self.out)
    }
}

/// Byte budget and oversized-first-block policy for bounded `ZSHRNG01` plans.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShieldedRangeByteBudget {
    /// Maximum cumulative `native_bytes` across selected blocks.
    pub max_bytes: usize,
    /// Permit the first block even if its `native_bytes` exceeds `max_bytes`.
    pub allow_oversized_first: bool,
    /// Reject rows whose omitted wide transaction fee exceeds wire `u32`.
    pub enforce_wire_fee_limit: bool,
}

/// Request parameters for streaming a `ZSHRNG01` height range into [`EncodedBlockBatcher`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShieldedBatchReadRequest {
    /// Inclusive height range inside the segment.
    pub range: BlockHeightRange,
    /// Iteration order across `range`.
    pub order: HeightOrder,
    /// Shielded pool and redaction projection.
    pub selection: ShieldedProjectionSelection,
    /// Reject rows whose omitted wide transaction fee exceeds wire `u32`.
    pub enforce_wire_fee_limit: bool,
}

/// Request parameters for bounded `ZSHRNG01` streaming into [`EncodedBlockBatcher`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShieldedBoundedBatchReadRequest {
    /// Inclusive candidate height range inside the segment.
    pub range: BlockHeightRange,
    /// Iteration order across `range`.
    pub order: HeightOrder,
    /// Native byte budget and fee policy.
    pub budget: ShieldedRangeByteBudget,
    /// Shielded pool and redaction projection.
    pub selection: ShieldedProjectionSelection,
}

/// Bounded range summary paired with its sans-I/O [`ShieldedRangePlan`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BoundedShieldedRangePlan {
    /// Lowest block height selected within the byte budget.
    pub lowest_height: BlockHeight,
    /// Highest block height selected within the byte budget.
    pub highest_height: BlockHeight,
    /// Number of selected blocks.
    pub kept_blocks: usize,
    /// Cumulative `native_bytes` of the selected blocks.
    pub kept_native_bytes: usize,
    /// Sans-I/O fetch plan covering `[lowest_height, highest_height]`.
    pub plan: ShieldedRangePlan,
}

/// Execution options for running an already-planned [`BoundedShieldedRangePlan`].
#[derive(Clone, Copy, Debug)]
pub struct ShieldedPlanExecution<'a> {
    /// Iteration order across the planned range.
    pub order: HeightOrder,
    /// Shielded pool and redaction projection.
    pub selection: ShieldedProjectionSelection,
    /// Optional cooperative cancellation flag polled between read steps.
    pub cancel: Option<&'a std::sync::atomic::AtomicBool>,
}

/// One sans-I/O fetch and decode unit produced by [`SettledShieldedSegmentIndex::plan_block_range`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShieldedReadStep {
    segment_sha256: [u8; 32],
    row_range: Range<usize>,
    slab_byte_range: Option<ByteRange>,
    index_byte_range: Option<ByteRange>,
    isolated_large_row: bool,
}

impl ShieldedReadStep {
    /// Segment-relative zero-based row indices covered by this step.
    #[must_use]
    pub const fn row_range(&self) -> Range<usize> {
        self.row_range.start..self.row_range.end
    }

    /// Positional byte range in `Slab 0`, or `None` when empty/unmatched rows skip slab I/O.
    #[must_use]
    pub const fn slab_byte_range(&self) -> Option<ByteRange> {
        self.slab_byte_range
    }

    /// Positional byte range in the `80`-byte row index needed for verification or synthesis.
    #[must_use]
    pub const fn index_byte_range(&self) -> Option<ByteRange> {
        self.index_byte_range
    }

    /// Returns whether this step reads a single row of at least `32 KiB` (`EncodedBlock::LARGE_MESSAGE_MIN_BYTES`).
    #[must_use]
    pub const fn is_isolated_large_row(&self) -> bool {
        self.isolated_large_row
    }

    /// Returns whether this step synthesizes empty nullifier blocks without reading `Slab 0`.
    #[must_use]
    pub const fn is_synthesized_empty(&self) -> bool {
        self.slab_byte_range.is_none()
    }
}

/// Ordered sequence of sans-I/O read steps for one `ZSHRNG01` range query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShieldedRangePlan {
    steps: Vec<ShieldedReadStep>,
    needed_index_byte_range: Option<ByteRange>,
    block_count: usize,
}

impl ShieldedRangePlan {
    /// Ordered ascending-height steps covering the requested block range.
    #[must_use]
    pub fn steps(&self) -> &[ShieldedReadStep] {
        &self.steps
    }

    /// Single coalesced byte range covering every step's `index_byte_range()`, if any.
    #[must_use]
    pub const fn needed_index_byte_range(&self) -> Option<ByteRange> {
        self.needed_index_byte_range
    }

    /// Total number of blocks spanned by this plan.
    #[must_use]
    pub const fn block_count(&self) -> usize {
        self.block_count
    }
}

/// A check that [`SettledShieldedSegmentIndex`] runs on a slab frame before
/// it serves the frame's block.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShieldedFrameCheck {
    /// The SHA-256 of the payload, compared with the digest in the row's
    /// index entry.
    PayloadDigest,
    /// The payload's wire fields, compared with the row's height, hashes,
    /// block time, and pool presence.
    Wire,
}

/// Times the frame checks a [`SettledShieldedSegmentIndex`] runs.
///
/// The index has no clock of its own, so the timer supplies it. The index
/// always runs every check it requires; the timer only observes them.
pub trait ShieldedFrameCheckTimer: Send + Sync {
    /// Returns the time elapsed since an origin the timer chooses.
    fn now(&self) -> Duration;

    /// Records that one frame spent `elapsed` in `check`.
    fn record(&self, check: ShieldedFrameCheck, elapsed: Duration);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PayloadVerificationState {
    VerifiedAtAdmission,
    AdmittedKernelVerified,
    Deferred,
}

/// Compact in-memory `ZSHRNG01` index (`12 B/block` externally authenticated,
/// `12.5 B/block` portable) supporting sans-I/O range planning and verification.
pub struct SettledShieldedSegmentIndex {
    identity: ShieldedSegmentIdentity,
    integrity: IndexPageIntegrity,
    reverify_payloads: bool,
    payload_verification: PayloadVerificationState,
    latch_failed_rows: bool,
    slab_offset: u64,
    slab_len: u32,
    index_offset: u64,
    // Segment endpoint hashes (128 B/segment, ~112 KiB across 877 Mainnet segments).
    first_prev_hash_wire: [u8; 32],
    first_block_hash_wire: [u8; 32],
    last_prev_hash_wire: [u8; 32],
    last_block_hash_wire: [u8; 32],
    rows: Box<[CompactShieldedRow]>,
    index_page_digests: Option<Box<[[u8; 32]]>>,
    frame_check_timer: Option<Arc<dyn ShieldedFrameCheckTimer>>,
}

impl SettledShieldedSegmentIndex {
    /// Authenticates the resident index and checks payload digests on every read.
    ///
    /// Supply subsequent index slices from the same immutable bytes admitted here.
    ///
    /// # Errors
    ///
    /// Returns an error if the header, index, or trailer fails admission.
    pub fn decode_index_with_resident_pages(
        header_bytes: &[u8; HEADER_LEN],
        index_and_trailer: &[u8],
        expected: &ShieldedSegmentIdentity,
        total_len: u64,
    ) -> Result<Self, SettledShieldedSegmentError> {
        let mut index = Self::decode_index_with_integrity(
            header_bytes,
            index_and_trailer,
            expected,
            total_len,
            IndexPageIntegrity::ExternallyAuthenticated,
        )?;
        index.reverify_payloads = true;
        Ok(index)
    }

    /// Authenticates and decodes a `ZSHRNG01` header, raw `80`-byte row index, and
    /// trailing `32`-byte SHA-256 trailer in `O(index)` without reading `Slab 0`,
    /// pinning every `64`-row page with portable SHA-256 digests.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on malformed fields, `sha256` or
    /// `index_sha256` pin mismatch, or invalid row bounds/tiling.
    pub fn decode_index(
        header_bytes: &[u8; HEADER_LEN],
        index_and_trailer: &[u8],
        expected: &ShieldedSegmentIdentity,
        total_len: u64,
    ) -> Result<Self, SettledShieldedSegmentError> {
        Self::decode_index_with_integrity(
            header_bytes,
            index_and_trailer,
            expected,
            total_len,
            IndexPageIntegrity::PortablePageDigests,
        )
    }

    /// Authenticates and decodes a `ZSHRNG01` header, raw `80`-byte row index, and
    /// trailing `32`-byte SHA-256 trailer with an explicit [`IndexPageIntegrity`] policy.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on malformed fields, `sha256` or
    /// `index_sha256` pin mismatch, or invalid row bounds/tiling.
    pub fn decode_index_with_integrity(
        header_bytes: &[u8; HEADER_LEN],
        index_and_trailer: &[u8],
        expected: &ShieldedSegmentIdentity,
        total_len: u64,
        integrity: IndexPageIntegrity,
    ) -> Result<Self, SettledShieldedSegmentError> {
        let header = ShieldedSegmentHeader::decode(header_bytes, expected, total_len)?;
        let expected_range = header.index_and_trailer_range()?;
        if index_and_trailer.len() != expected_range.len {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "shielded index and trailer slice length disagrees with header".to_owned(),
            ));
        }
        let raw_index_len = expected_range.len - TRAILER_LEN;
        let (raw_index, trailer) = index_and_trailer.split_at(raw_index_len);
        if trailer != expected.sha256 {
            return Err(SettledShieldedSegmentError::PayloadIntegrity(
                "shielded segment trailer SHA-256 disagrees with pinned identity".to_owned(),
            ));
        }
        verify_index_digest(header_bytes, raw_index, trailer, &expected.index_sha256)?;
        let slab_len = header.slab_len()?;
        let decoded = decode_and_validate_rows(raw_index, slab_len, &header)?;
        let index_page_digests = matches!(integrity, IndexPageIntegrity::PortablePageDigests)
            .then(|| compute_index_page_digests(raw_index));
        Ok(Self {
            identity: *expected,
            integrity,
            reverify_payloads: matches!(integrity, IndexPageIntegrity::PortablePageDigests),
            payload_verification: PayloadVerificationState::VerifiedAtAdmission,
            latch_failed_rows: true,
            slab_offset: header.slab_offset,
            slab_len,
            index_offset: header.index_offset,
            first_prev_hash_wire: header.first_prev_hash_wire,
            first_block_hash_wire: decoded.first_block_hash_wire,
            last_prev_hash_wire: decoded.last_prev_hash_wire,
            last_block_hash_wire: header.last_block_hash_wire,
            rows: decoded.rows,
            index_page_digests,
            frame_check_timer: None,
        })
    }

    pub(super) fn for_http_downloads(mut self) -> Self {
        self.latch_failed_rows = false;
        self
    }

    /// Skips the payload digest on each row's first read, which then checks
    /// only the row's wire fields.
    ///
    /// The caller must already have checked every payload of this exact file
    /// against this index, and the storage must authenticate that file on
    /// every read, as kernel `fs-verity` does. Otherwise a payload that
    /// disagrees with its row's digest is served. An index that checks the
    /// payload digest on every read keeps doing so.
    // Hidden because only the canonical store holds that evidence.
    #[doc(hidden)]
    pub const fn admit_payloads(&mut self) {
        self.payload_verification = PayloadVerificationState::AdmittedKernelVerified;
    }

    /// Marks this index as backed by a deferred payload scan whose interior
    /// rows' `pool_presence` masks have not yet been verified against payloads.
    #[doc(hidden)]
    pub const fn defer_payload_verification(&mut self) {
        self.payload_verification = PayloadVerificationState::Deferred;
    }

    /// Times every payload-digest and wire check this index runs with
    /// `timer`.
    pub fn set_frame_check_timer(&mut self, timer: Arc<dyn ShieldedFrameCheckTimer>) {
        self.frame_check_timer = Some(timer);
    }

    fn timed_frame_check<Output>(
        &self,
        check: ShieldedFrameCheck,
        run: impl FnOnce() -> Output,
    ) -> Output {
        let Some(timer) = &self.frame_check_timer else {
            return run();
        };
        let started = timer.now();
        let output = run();
        timer.record(check, timer.now().saturating_sub(started));
        output
    }

    /// Returns the lazy index-page integrity mode configured for this index.
    #[must_use]
    pub const fn integrity(&self) -> IndexPageIntegrity {
        self.integrity
    }

    /// Returns `true` when lazy index slices rely on external immutable storage verification.
    /// Returns `true` when index pages are authenticated externally (such as
    /// through Linux `fs-verity`) rather than via per-page SHA-256 digests.
    #[must_use]
    pub const fn externally_authenticated(&self) -> bool {
        matches!(self.integrity, IndexPageIntegrity::ExternallyAuthenticated)
    }

    /// Returns the authenticated segment identity.
    #[must_use]
    pub const fn identity(&self) -> ShieldedSegmentIdentity {
        self.identity
    }

    /// Returns the number of contiguous blocks covered by this segment.
    #[must_use]
    pub const fn block_count(&self) -> usize {
        self.rows.len()
    }

    /// Returns the byte offset of `Slab 0`.
    #[must_use]
    pub const fn slab_offset(&self) -> u64 {
        self.slab_offset
    }

    /// Returns the byte length of `Slab 0`.
    #[must_use]
    pub const fn slab_len(&self) -> u32 {
        self.slab_len
    }

    /// Returns the byte offset where the on-disk row index begins.
    #[must_use]
    pub const fn index_offset(&self) -> u64 {
        self.index_offset
    }

    /// Returns the previous block hash in wire order declared before the first block.
    #[must_use]
    pub const fn first_prev_hash_wire(&self) -> &[u8; 32] {
        &self.first_prev_hash_wire
    }

    /// Returns the authenticated previous block hash declared before the segment's first block.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::PayloadIntegrity`] if the stored
    /// header hash is not a valid internal block hash.
    pub fn first_previous_block_hash(&self) -> Result<BlockHash, SettledShieldedSegmentError> {
        decode_wire_hash(&self.first_prev_hash_wire, "first_prev_hash")
    }

    /// Returns the cached `(BlockId, previous_block_hash)` pair when `height`
    /// is the first or last block of this segment, avoiding on-disk index reads.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] if `height` is out of range,
    /// its row previously failed validation, or a stored hash is non-canonical.
    pub fn cached_endpoint_link(
        &self,
        height: BlockHeight,
    ) -> Result<Option<(BlockId, BlockHash)>, SettledShieldedSegmentError> {
        let range = self.resolve_index_range(BlockHeightRange::inclusive(height, height))?;
        let row_idx = range.start;
        if self.rows[row_idx].validation_state() == VALIDATION_INVALID {
            return Err(SettledShieldedSegmentError::PayloadIntegrity(
                "shielded segment frame previously failed validation".to_owned(),
            ));
        }
        if row_idx == 0 {
            let block_hash = decode_wire_hash(&self.first_block_hash_wire, "first_block_hash")?;
            let prev_hash = decode_wire_hash(&self.first_prev_hash_wire, "first_prev_hash")?;
            return Ok(Some((BlockId::new(height, block_hash), prev_hash)));
        }
        if row_idx + 1 == self.rows.len() {
            let block_hash = decode_wire_hash(&self.last_block_hash_wire, "last_block_hash")?;
            let prev_hash = decode_wire_hash(&self.last_prev_hash_wire, "last_prev_hash")?;
            return Ok(Some((BlockId::new(height, block_hash), prev_hash)));
        }
        Ok(None)
    }

    /// Extracts `(BlockId, previous_block_hash)` for `row_idx` directly from
    /// an already-fetched and verified `Slab 0` buffer for `step`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] if `row_idx` is outside `step`,
    /// its row is invalid, or the wire frame lacks canonical hash fields.
    pub fn extract_block_link_from_slab_step(
        &self,
        step: &ShieldedReadStep,
        row_idx: usize,
        slab_bytes: &[u8],
    ) -> Result<(BlockId, BlockHash), SettledShieldedSegmentError> {
        if step.segment_sha256 != self.identity.sha256 || !step.row_range.contains(&row_idx) {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "row index is outside shielded read step".to_owned(),
            ));
        }
        if self.rows[row_idx].validation_state() == VALIDATION_INVALID {
            return Err(SettledShieldedSegmentError::PayloadIntegrity(
                "shielded segment frame previously failed validation".to_owned(),
            ));
        }
        let first_rel = self.rows[step.row_range.start].slab_rel_offset;
        let (rel, frame_len) = frame_span(&self.rows, self.slab_len, row_idx)?;
        let (local_start, local_end) = frame_bounds(rel, first_rel, frame_len)?;
        let payload = slab_bytes
            .get(local_start + FRAME_PREFIX_LEN..local_end)
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat(
                    "slab frame bounds exceed slice".to_owned(),
                )
            })?;
        extract_block_link_from_wire(self.height_at(row_idx)?, payload)
    }

    /// Extracts `(BlockId, previous_block_hash)` for `row_idx` from a
    /// previously authenticated index slice (for synthesized empty steps).
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] if `verified_index` belongs to
    /// another segment, `row_idx` is out of range or invalid, or a hash fails
    /// canonical decoding.
    pub fn extract_block_link_from_verified_index(
        &self,
        row_idx: usize,
        verified_index: VerifiedShieldedIndexSlice<'_>,
    ) -> Result<(BlockId, BlockHash), SettledShieldedSegmentError> {
        if verified_index.segment_sha256 != self.identity.sha256 {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "verified shielded index slice belongs to a different segment".to_owned(),
            ));
        }
        let Some(row) = self.rows.get(row_idx) else {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "row index out of bounds".to_owned(),
            ));
        };
        if row.validation_state() == VALIDATION_INVALID {
            return Err(SettledShieldedSegmentError::PayloadIntegrity(
                "shielded segment frame previously failed validation".to_owned(),
            ));
        }
        let block_hash = decode_wire_hash(&verified_index.block_hash_wire(row_idx)?, "block_hash")?;
        let prev_hash_wire = if row_idx == 0 {
            self.first_prev_hash_wire
        } else {
            verified_index.block_hash_wire(row_idx - 1)?
        };
        let prev_hash = decode_wire_hash(&prev_hash_wire, "prev_hash")?;
        Ok((
            BlockId::new(self.height_at(row_idx)?, block_hash),
            prev_hash,
        ))
    }

    /// Returns the heap bytes retained by compact in-memory row tables alone.
    #[must_use]
    pub fn compact_rows_heap_bytes(&self) -> usize {
        std::mem::size_of_val(self.rows.as_ref())
    }

    /// Returns the heap bytes retained by optional portable index page digests.
    #[must_use]
    pub fn page_digests_heap_bytes(&self) -> usize {
        self.index_page_digests
            .as_deref()
            .map_or(0, std::mem::size_of_val)
    }

    /// Returns the heap bytes pinned by compact in-memory row tables and optional
    /// portable page digests (`~12 B/block` external, `~12.5 B/block` portable).
    #[must_use]
    pub fn heap_metadata_bytes(&self) -> usize {
        self.compact_rows_heap_bytes() + self.page_digests_heap_bytes()
    }

    /// Returns the uncompressed canonical byte budget recorded in memory for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::HeightOutOfRange`] if `height` is
    /// outside this segment.
    pub fn native_bytes_at(&self, height: BlockHeight) -> Result<u32, SettledShieldedSegmentError> {
        let range = self.resolve_index_range(BlockHeightRange::inclusive(height, height))?;
        Ok(self.rows[range.start].native_bytes)
    }

    /// Returns the `(slab_rel_offset, frame_len)` span for `row_idx`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] if bounds or tiling fail.
    pub fn row_frame_span(
        &self,
        row_idx: usize,
    ) -> Result<(u32, u32), SettledShieldedSegmentError> {
        frame_span(&self.rows, self.slab_len, row_idx)
    }

    /// Returns the pool-presence mask recorded for `row_idx`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] if `row_idx` is out of bounds.
    pub fn row_pool_presence(
        &self,
        row_idx: usize,
    ) -> Result<PoolPresenceMask, SettledShieldedSegmentError> {
        self.rows
            .get(row_idx)
            .map(|row| row.pool_presence)
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat("row index out of bounds".to_owned())
            })
    }

    /// Ensures no admitted row has previously failed payload or index validation.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::PayloadIntegrity`] if any row is sticky invalid.
    pub fn ensure_all_rows_valid(&self) -> Result<(), SettledShieldedSegmentError> {
        for row in &self.rows {
            if row.validation_state() == VALIDATION_INVALID {
                return Err(SettledShieldedSegmentError::PayloadIntegrity(
                    "shielded segment frame previously failed validation".to_owned(),
                ));
            }
        }
        Ok(())
    }

    /// Marks `row_idx` as validated.
    pub fn mark_row_valid(&self, row_idx: usize) {
        if let Some(row) = self.rows.get(row_idx) {
            row.mark_valid();
        }
    }

    /// Latches `row_idx` into sticky invalid state.
    pub fn mark_row_invalid(&self, row_idx: usize) {
        if let Some(row) = self.rows.get(row_idx) {
            row.mark_invalid();
        }
    }

    /// Latches every row covered by `step` into sticky invalid state.
    pub fn mark_step_invalid(&self, step: &ShieldedReadStep) {
        if step.segment_sha256 != self.identity.sha256 {
            return;
        }
        for row_idx in step.row_range() {
            self.mark_row_invalid(row_idx);
        }
    }

    /// Latches every row covered by `plan` into sticky invalid state.
    pub fn mark_plan_invalid(&self, plan: &ShieldedRangePlan) {
        for step in plan.steps() {
            self.mark_step_invalid(step);
        }
    }

    /// Latches every row in the segment into sticky invalid state.
    pub fn mark_all_rows_invalid(&self) {
        for row in &self.rows {
            row.mark_invalid();
        }
    }

    /// Returns the positional [`ByteRange`] needed to read `height`'s block hash
    /// (verified `64`-row page when portable, or `32` bytes when externally authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] if `height` is out of range or
    /// its row has previously entered sticky invalid state.
    pub fn block_hash_byte_range(
        &self,
        height: BlockHeight,
    ) -> Result<ByteRange, SettledShieldedSegmentError> {
        let range = self.resolve_index_range(BlockHeightRange::inclusive(height, height))?;
        let row_idx = range.start;
        if self.rows[row_idx].validation_state() == VALIDATION_INVALID {
            return Err(SettledShieldedSegmentError::PayloadIntegrity(
                "shielded segment frame previously failed validation".to_owned(),
            ));
        }
        if !self.externally_authenticated() {
            let (_base, byte_range) = self.aligned_page_range_for_rows(row_idx, row_idx + 1)?;
            return Ok(byte_range);
        }
        let byte_offset = self
            .index_offset
            .checked_add((row_idx as u64) * ROW_INDEX_ENTRY_LEN as u64)
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat("index offset overflow".to_owned())
            })?;
        Ok(ByteRange::new(byte_offset, 32))
    }

    /// Decodes `height`'s authenticated [`BlockHash`] from a fetched index slice.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] if `height` is invalid, `slice`
    /// fails bounds or page-digest verification, or the stored hash is non-canonical.
    pub fn decode_block_hash_from_slice(
        &self,
        height: BlockHeight,
        slice: ShieldedIndexSlice<'_>,
    ) -> Result<BlockHash, SettledShieldedSegmentError> {
        let range = self.resolve_index_range(BlockHeightRange::inclusive(height, height))?;
        let row_idx = range.start;
        if self.rows[row_idx].validation_state() == VALIDATION_INVALID {
            return Err(SettledShieldedSegmentError::PayloadIntegrity(
                "shielded segment frame previously failed validation".to_owned(),
            ));
        }
        if !self.externally_authenticated() {
            let verified = self.authenticate_index_slice(slice)?;
            return decode_wire_hash(&verified.block_hash_wire(row_idx)?, "row.block_hash");
        }
        let expected_offset = self
            .index_offset
            .checked_add((row_idx as u64) * ROW_INDEX_ENTRY_LEN as u64)
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat("index offset overflow".to_owned())
            })?;
        let local_start = expected_offset
            .checked_sub(slice.base_offset)
            .and_then(|delta| usize::try_from(delta).ok())
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat(
                    "index slice does not cover block hash".to_owned(),
                )
            })?;
        let hash_bytes = slice
            .bytes
            .get(local_start..local_start + 32)
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat("short block hash slice".to_owned())
            })?;
        let wire: &[u8; 32] = hash_bytes.try_into().map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat("short block hash bytes".to_owned())
        })?;
        decode_wire_hash(wire, "row.block_hash")
    }

    /// Decodes `height`'s authenticated [`BlockHash`] from a previously verified
    /// index slice covering `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] if `verified` belongs to a
    /// different segment, `height` is out of range, its row failed validation,
    /// `verified` does not cover `height`, or the stored hash is non-canonical.
    pub fn decode_block_hash_from_verified_slice(
        &self,
        height: BlockHeight,
        verified: VerifiedShieldedIndexSlice<'_>,
    ) -> Result<BlockHash, SettledShieldedSegmentError> {
        if verified.segment_sha256 != self.identity.sha256 {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "verified shielded index slice belongs to a different segment".to_owned(),
            ));
        }
        let range = self.resolve_index_range(BlockHeightRange::inclusive(height, height))?;
        let row_idx = range.start;
        if self.rows[row_idx].validation_state() == VALIDATION_INVALID {
            return Err(SettledShieldedSegmentError::PayloadIntegrity(
                "shielded segment frame previously failed validation".to_owned(),
            ));
        }
        decode_wire_hash(&verified.block_hash_wire(row_idx)?, "row.block_hash")
    }

    /// Authenticates raw index bytes covering full `64`-row pages (when
    /// portable) or arbitrary row entries (when externally authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] on misaligned bounds
    /// or [`SettledShieldedSegmentError::PayloadIntegrity`] if any portable
    /// index page digest disagrees, latching `VALIDATION_INVALID` on that page's rows.
    pub fn authenticate_index_slice<'a>(
        &self,
        slice: ShieldedIndexSlice<'a>,
    ) -> Result<VerifiedShieldedIndexSlice<'a>, SettledShieldedSegmentError> {
        let rel = slice
            .base_offset
            .checked_sub(self.index_offset)
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat(
                    "shielded index slice begins before index_offset".to_owned(),
                )
            })?;
        if !rel.is_multiple_of(ROW_INDEX_ENTRY_LEN as u64)
            || !slice.bytes.len().is_multiple_of(ROW_INDEX_ENTRY_LEN)
        {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "shielded index slice is not aligned to 80-byte entries".to_owned(),
            ));
        }
        let start_row = usize::try_from(rel / ROW_INDEX_ENTRY_LEN as u64).map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat("index row offset exceeds usize".to_owned())
        })?;
        let row_count = slice.bytes.len() / ROW_INDEX_ENTRY_LEN;
        let end_row = start_row.checked_add(row_count).ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat("index row end exceeds usize".to_owned())
        })?;
        if end_row > self.rows.len() {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "shielded index slice extends past segment block_count".to_owned(),
            ));
        }
        if let Some(digests) = &self.index_page_digests {
            self.verify_portable_index_pages(start_row, end_row, slice.bytes, digests)?;
        }
        Ok(VerifiedShieldedIndexSlice {
            segment_sha256: self.identity.sha256,
            base_row: start_row,
            bytes: slice.bytes,
        })
    }

    fn verify_portable_index_pages(
        &self,
        start_row: usize,
        end_row: usize,
        raw_slice: &[u8],
        digests: &[[u8; 32]],
    ) -> Result<(), SettledShieldedSegmentError> {
        if start_row == end_row {
            return Ok(());
        }
        if !start_row.is_multiple_of(INDEX_PAGE_ROWS)
            || (end_row != self.rows.len() && !end_row.is_multiple_of(INDEX_PAGE_ROWS))
        {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "portable shielded index slice must cover full 64-row pages".to_owned(),
            ));
        }
        let first_page = start_row / INDEX_PAGE_ROWS;
        for (page_offset, page_bytes) in raw_slice
            .chunks(INDEX_PAGE_ROWS * ROW_INDEX_ENTRY_LEN)
            .enumerate()
        {
            let page_idx = first_page + page_offset;
            let computed: [u8; 32] = Sha256::digest(page_bytes).into();
            if computed != digests[page_idx] {
                let bad_start = page_idx * INDEX_PAGE_ROWS;
                let bad_end = (bad_start + INDEX_PAGE_ROWS).min(self.rows.len());
                for idx in bad_start..bad_end {
                    self.rows[idx].mark_invalid();
                }
                return Err(SettledShieldedSegmentError::PayloadIntegrity(format!(
                    "portable shielded index page {page_idx} SHA-256 mismatch"
                )));
            }
        }
        Ok(())
    }

    /// Plans sans-I/O positional fetches (`512 KiB` short-row slabs, `>= 32 KiB`
    /// isolated large rows, and skipped `Slab 0` spans for unmatched nullifier rows)
    /// across `range`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] if `range` is out of bounds,
    /// contains a row with an unrepresentable wide fee, or hits a sticky-invalid row.
    pub fn plan_block_range(
        &self,
        range: BlockHeightRange,
        selection: ShieldedProjectionSelection,
    ) -> Result<ShieldedRangePlan, SettledShieldedSegmentError> {
        self.plan_block_range_with_wire_fee_check(range, selection, true)
    }

    /// Plans sans-I/O fetches across `range`, optionally permitting omitted wide-fee
    /// rows for `ZSTSUP01` canonical reconstruction.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on out-of-range heights, sticky
    /// invalid rows, or disallowed wide-fee rows.
    pub fn plan_block_range_with_wire_fee_check(
        &self,
        range: BlockHeightRange,
        selection: ShieldedProjectionSelection,
        enforce_wire_fee_limit: bool,
    ) -> Result<ShieldedRangePlan, SettledShieldedSegmentError> {
        let index_range = self.resolve_index_range(range)?;
        self.check_range_preconditions(index_range.clone(), enforce_wire_fee_limit)?;
        self.build_range_plan(index_range, selection)
    }

    /// Plans a bounded prefix (when `Ascending`) or suffix (when `Descending`) of
    /// `range` within `budget.max_bytes` using in-memory `native_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on out-of-bounds heights, sticky
    /// invalid rows, or disallowed wide-fee rows.
    pub fn plan_bounded_block_range(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        budget: ShieldedRangeByteBudget,
        selection: ShieldedProjectionSelection,
    ) -> Result<Option<BoundedShieldedRangePlan>, SettledShieldedSegmentError> {
        let index_range = self.resolve_index_range(range)?;
        let Some((selected, kept_native_bytes)) = select_bounded_rows(
            &self.rows,
            index_range,
            order,
            budget.max_bytes,
            budget.allow_oversized_first,
        )?
        else {
            return Ok(None);
        };
        self.check_range_preconditions(selected.clone(), budget.enforce_wire_fee_limit)?;
        let lowest_height = self.height_at(selected.start)?;
        let highest_height = self.height_at(selected.end - 1)?;
        let plan = self.build_range_plan(selected.clone(), selection)?;
        Ok(Some(BoundedShieldedRangePlan {
            lowest_height,
            highest_height,
            kept_blocks: selected.len(),
            kept_native_bytes,
            plan,
        }))
    }

    fn check_range_preconditions(
        &self,
        index_range: Range<usize>,
        enforce_wire_fee_limit: bool,
    ) -> Result<(), SettledShieldedSegmentError> {
        for idx in index_range {
            let row = &self.rows[idx];
            if row.validation_state() == VALIDATION_INVALID {
                return Err(SettledShieldedSegmentError::PayloadIntegrity(
                    "shielded segment frame previously failed validation".to_owned(),
                ));
            }
            if enforce_wire_fee_limit && row.has_unrepresentable_wire_fee() {
                return Err(SettledShieldedSegmentError::PayloadIntegrity(
                    "shielded block contains transaction fee exceeding u32 wire limit".to_owned(),
                ));
            }
        }
        Ok(())
    }

    fn build_range_plan(
        &self,
        index_range: Range<usize>,
        selection: ShieldedProjectionSelection,
    ) -> Result<ShieldedRangePlan, SettledShieldedSegmentError> {
        let block_count = index_range.len();
        let mut steps = Vec::new();
        let mut idx = index_range.start;
        let payloads_deferred = self.payload_verification == PayloadVerificationState::Deferred;
        while idx < index_range.end {
            if can_skip_slab(&self.rows[idx], selection, payloads_deferred) {
                let run_end = find_skip_run_end(
                    &self.rows,
                    idx,
                    index_range.end,
                    selection,
                    payloads_deferred,
                );
                let index_byte_range = Some(self.step_index_byte_range(idx..run_end)?);
                steps.push(ShieldedReadStep {
                    segment_sha256: self.identity.sha256,
                    row_range: idx..run_end,
                    slab_byte_range: None,
                    index_byte_range,
                    isolated_large_row: false,
                });
                idx = run_end;
                continue;
            }
            let span_end = find_slab_span_end(
                &self.rows,
                idx,
                index_range.end,
                selection,
                payloads_deferred,
            );
            self.append_slab_steps(idx..span_end, &mut steps)?;
            idx = span_end;
        }
        let needed_index_byte_range = self.span_needed_index_range(&steps)?;
        Ok(ShieldedRangePlan {
            steps,
            needed_index_byte_range,
            block_count,
        })
    }

    fn append_slab_steps(
        &self,
        span: Range<usize>,
        steps: &mut Vec<ShieldedReadStep>,
    ) -> Result<(), SettledShieldedSegmentError> {
        let mut batch_start = span.start;
        let mut batch_bytes = 0_usize;
        for idx in span.clone() {
            let (_, frame_len_u32) = frame_span(&self.rows, self.slab_len, idx)?;
            let frame_len = usize::try_from(frame_len_u32).map_err(|_| {
                SettledShieldedSegmentError::InvalidFormat("frame length exceeds usize".to_owned())
            })?;
            if frame_len >= LARGE_ROW_ISOLATION_MIN_BYTES {
                if batch_bytes != 0 {
                    steps.push(self.make_slab_step(batch_start..idx, false)?);
                    batch_bytes = 0;
                }
                steps.push(self.make_slab_step(idx..idx + 1, true)?);
                batch_start = idx + 1;
                continue;
            }
            if batch_bytes != 0 && batch_bytes + frame_len > SLAB_TARGET_BYTES {
                steps.push(self.make_slab_step(batch_start..idx, false)?);
                batch_start = idx;
                batch_bytes = 0;
            }
            batch_bytes += frame_len;
        }
        if batch_bytes != 0 {
            steps.push(self.make_slab_step(batch_start..span.end, false)?);
        }
        Ok(())
    }

    fn make_slab_step(
        &self,
        row_range: Range<usize>,
        isolated_large_row: bool,
    ) -> Result<ShieldedReadStep, SettledShieldedSegmentError> {
        let first_rel = self.rows[row_range.start].slab_rel_offset;
        let (last_rel, last_len) = frame_span(&self.rows, self.slab_len, row_range.end - 1)?;
        let total_len = usize::try_from((last_rel + last_len) - first_rel).map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat("slab chunk length exceeds usize".to_owned())
        })?;
        let offset = self
            .slab_offset
            .checked_add(u64::from(first_rel))
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat("slab byte offset overflow".to_owned())
            })?;
        let any_unvalidated = self.rows[row_range.clone()]
            .iter()
            .any(|row| row.validation_state() != VALIDATION_VALID);
        let index_byte_range = if self.reverify_payloads || any_unvalidated {
            Some(self.step_index_byte_range(row_range.clone())?)
        } else {
            None
        };
        Ok(ShieldedReadStep {
            segment_sha256: self.identity.sha256,
            row_range,
            slab_byte_range: Some(ByteRange::new(offset, total_len)),
            index_byte_range,
            isolated_large_row,
        })
    }

    fn step_index_byte_range(
        &self,
        row_range: Range<usize>,
    ) -> Result<ByteRange, SettledShieldedSegmentError> {
        let needed_start = row_range.start.saturating_sub(1);
        let needed_end = row_range.end;
        if !self.externally_authenticated() {
            let (_aligned_start, range) =
                self.aligned_page_range_for_rows(needed_start, needed_end)?;
            return Ok(range);
        }
        self.exact_index_byte_range(needed_start, needed_end)
    }

    fn span_needed_index_range(
        &self,
        steps: &[ShieldedReadStep],
    ) -> Result<Option<ByteRange>, SettledShieldedSegmentError> {
        let mut min_row: Option<usize> = None;
        let mut max_row_end: usize = 0;
        for step in steps {
            if step.index_byte_range.is_none() {
                continue;
            }
            let needed_start = step.row_range.start.saturating_sub(1);
            min_row = Some(min_row.map_or(needed_start, |prev| prev.min(needed_start)));
            max_row_end = max_row_end.max(step.row_range.end);
        }
        let Some(first_needed) = min_row else {
            return Ok(None);
        };
        if !self.externally_authenticated() {
            let (_aligned, range) = self.aligned_page_range_for_rows(first_needed, max_row_end)?;
            return Ok(Some(range));
        }
        Ok(Some(
            self.exact_index_byte_range(first_needed, max_row_end)?,
        ))
    }

    fn aligned_page_range_for_rows(
        &self,
        start_row: usize,
        end_row_excl: usize,
    ) -> Result<(usize, ByteRange), SettledShieldedSegmentError> {
        let aligned_start = (start_row / INDEX_PAGE_ROWS) * INDEX_PAGE_ROWS;
        let aligned_end = end_row_excl
            .div_ceil(INDEX_PAGE_ROWS)
            .saturating_mul(INDEX_PAGE_ROWS)
            .min(self.rows.len());
        let range = self.exact_index_byte_range(aligned_start, aligned_end)?;
        Ok((aligned_start, range))
    }

    fn exact_index_byte_range(
        &self,
        start_row: usize,
        end_row_excl: usize,
    ) -> Result<ByteRange, SettledShieldedSegmentError> {
        let byte_start = self
            .index_offset
            .checked_add((start_row as u64) * ROW_INDEX_ENTRY_LEN as u64)
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat("index range offset overflow".to_owned())
            })?;
        let byte_len = end_row_excl
            .checked_sub(start_row)
            .and_then(|rows| rows.checked_mul(ROW_INDEX_ENTRY_LEN))
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat(
                    "index range byte length overflow".to_owned(),
                )
            })?;
        Ok(ByteRange::new(byte_start, byte_len))
    }

    /// Verifies and decodes one sans-I/O [`ShieldedReadStep`] into individual
    /// `EncodedBlock` messages, repacking short (`< 32 KiB`) blocks so none
    /// pin a `512 KiB` slab allocation.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on slice mismatch, integrity error,
    /// or malformed protobuf framing, latching sticky `VALIDATION_INVALID`.
    pub fn verify_and_decode_slab(
        &self,
        step: &ShieldedReadStep,
        fetched: ShieldedFetchedSlab<'_>,
        selection: ShieldedProjectionSelection,
        order: HeightOrder,
    ) -> Result<Vec<EncodedBlock>, SettledShieldedSegmentError> {
        let mut scratch = ShieldedReadScratch::default();
        let mut acc = ShieldedBlocksAccumulator::with_capacity(step.row_range.len());
        self.verify_and_decode_slab_into_blocks(
            ShieldedSlabDecodeRequest {
                step,
                fetched,
                selection,
                order,
            },
            &mut scratch,
            &mut acc,
        )?;
        acc.finish()
    }

    /// Verifies and appends one sans-I/O [`ShieldedReadStep`] into `accumulator`,
    /// preserving `32 KiB` short-frame repacking across multi-step plans.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on slice mismatch, integrity error,
    /// or malformed protobuf framing, latching sticky `VALIDATION_INVALID`.
    pub fn verify_and_decode_slab_into_blocks(
        &self,
        request: ShieldedSlabDecodeRequest<'_>,
        scratch: &mut ShieldedReadScratch,
        accumulator: &mut ShieldedBlocksAccumulator,
    ) -> Result<(), SettledShieldedSegmentError> {
        let backing_bytes = request.fetched.slab_bytes.as_ref().map_or(0, Vec::capacity);
        self.verify_and_decode_shared_slab_into_blocks(
            ShieldedSlabDecodeRequest {
                step: request.step,
                fetched: ShieldedFetchedSlab::from_shared(
                    request.fetched.slab_bytes.map(Bytes::from),
                    request.fetched.verified_index,
                ),
                selection: request.selection,
                order: request.order,
            },
            backing_bytes,
            scratch,
            accumulator,
        )
    }

    /// Verifies and appends a slab backed by shared bytes, without copying it.
    /// Pass the full backing allocation size for output memory accounting.
    ///
    /// # Errors
    ///
    /// Returns an error on range, integrity, or framing failures.
    pub fn verify_and_decode_shared_slab_into_blocks(
        &self,
        request: ShieldedSlabDecodeRequest<'_, Bytes>,
        backing_bytes: usize,
        scratch: &mut ShieldedReadScratch,
        accumulator: &mut ShieldedBlocksAccumulator,
    ) -> Result<(), SettledShieldedSegmentError> {
        let mut sink = StepOutputSink::Blocks {
            packed_out: &mut accumulator.packed_out,
            out: &mut accumulator.out,
        };
        let params = StepEmitParams {
            step: request.step,
            slab: request
                .fetched
                .slab_bytes
                .map(|bytes| (bytes, backing_bytes)),
            verified_index: request.fetched.verified_index,
            selection: request.selection,
            order: request.order,
        };
        self.verify_and_emit_step(params, scratch, &mut sink)
    }

    /// Verifies and streams one sans-I/O [`ShieldedReadStep`] into `batcher`
    /// (`16 KiB` opening / `32 KiB` subsequent batches, zero-copy for ascending
    /// passthrough slabs and isolated large passthrough blocks).
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on slice mismatch, integrity error,
    /// or malformed protobuf framing, latching sticky `VALIDATION_INVALID`.
    pub fn verify_and_decode_slab_into_batcher(
        &self,
        request: ShieldedSlabDecodeRequest<'_>,
        scratch: &mut ShieldedReadScratch,
        batcher: &mut EncodedBlockBatcher,
    ) -> Result<(), SettledShieldedSegmentError> {
        let backing_bytes = request.fetched.slab_bytes.as_ref().map_or(0, Vec::capacity);
        self.verify_and_decode_shared_slab_into_batcher(
            ShieldedSlabDecodeRequest {
                step: request.step,
                fetched: ShieldedFetchedSlab::from_shared(
                    request.fetched.slab_bytes.map(Bytes::from),
                    request.fetched.verified_index,
                ),
                selection: request.selection,
                order: request.order,
            },
            backing_bytes,
            scratch,
            batcher,
        )
    }

    /// Verifies and streams a slab backed by shared [`Bytes`] into `batcher`
    /// without copying it. Pass the full backing allocation size in
    /// `backing_bytes` for [`BoundedChunkRetention`] accounting.
    ///
    /// [`BoundedChunkRetention`]: zinder_proto::compat::lightwalletd::BoundedChunkRetention
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on slice mismatch, integrity
    /// error, or malformed protobuf framing, latching sticky `VALIDATION_INVALID`.
    pub fn verify_and_decode_shared_slab_into_batcher(
        &self,
        request: ShieldedSlabDecodeRequest<'_, Bytes>,
        backing_bytes: usize,
        scratch: &mut ShieldedReadScratch,
        batcher: &mut EncodedBlockBatcher,
    ) -> Result<(), SettledShieldedSegmentError> {
        let mut sink = StepOutputSink::Batcher(batcher);
        let params = StepEmitParams {
            step: request.step,
            slab: request
                .fetched
                .slab_bytes
                .map(|bytes| (bytes, backing_bytes)),
            verified_index: request.fetched.verified_index,
            selection: request.selection,
            order: request.order,
        };
        self.verify_and_emit_step(params, scratch, &mut sink)
    }

    fn verify_and_emit_step(
        &self,
        params: StepEmitParams<'_>,
        scratch: &mut ShieldedReadScratch,
        sink: &mut StepOutputSink<'_>,
    ) -> Result<(), SettledShieldedSegmentError> {
        if params.step.segment_sha256 != self.identity.sha256 {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "shielded read step belongs to a different segment".to_owned(),
            ));
        }
        if let Some(verified_index) = params.verified_index
            && verified_index.segment_sha256 != self.identity.sha256
        {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "verified shielded index slice belongs to a different segment".to_owned(),
            ));
        }
        if params.step.row_range.end > self.rows.len() {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "shielded read step row range exceeds segment rows".to_owned(),
            ));
        }
        for idx in params.step.row_range.clone() {
            if self.rows[idx].validation_state() == VALIDATION_INVALID {
                return Err(SettledShieldedSegmentError::PayloadIntegrity(
                    "shielded segment frame previously failed validation".to_owned(),
                ));
            }
        }
        let Some(expected_slab_range) = params.step.slab_byte_range else {
            if params.slab.is_some() {
                return Err(SettledShieldedSegmentError::InvalidFormat(
                    "unexpected slab buffer passed to synthesized step".to_owned(),
                ));
            }
            return self.emit_synthesized_step(&params, scratch, sink);
        };
        let (slab_bytes, alloc_len) = params.slab.ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat(
                "missing slab bytes for slab-backed read step".to_owned(),
            )
        })?;
        if slab_bytes.len() != expected_slab_range.len {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "slab buffer length disagrees with planned byte range".to_owned(),
            ));
        }
        self.verify_slab_rows(params.step, &slab_bytes, params.verified_index)?;
        emit_verified_slab_rows(
            self,
            params.step,
            (slab_bytes, alloc_len),
            &mut EmitBuffers {
                order: params.order,
                selection: params.selection,
                scratch,
                sink,
            },
        )
    }

    fn verify_slab_rows(
        &self,
        step: &ShieldedReadStep,
        slab_bytes: &[u8],
        verified_index: Option<VerifiedShieldedIndexSlice<'_>>,
    ) -> Result<(), SettledShieldedSegmentError> {
        let first_rel = self.rows[step.row_range.start].slab_rel_offset;
        self.precheck_slab_step_coverage(step, slab_bytes, first_rel, verified_index)?;
        for idx in step.row_range.clone() {
            let (rel, frame_len) = frame_span(&self.rows, self.slab_len, idx)?;
            let (local_start, local_end) = frame_bounds(rel, first_rel, frame_len)?;
            let frame = slab_bytes.get(local_start..local_end).ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat(
                    "slab frame bounds exceed slice".to_owned(),
                )
            })?;
            let verdict = self.verify_frame(idx, frame, verified_index);
            if verdict.is_err() && self.latch_failed_rows {
                self.rows[idx].mark_invalid();
            }
            verdict?;
        }
        Ok(())
    }

    fn precheck_slab_step_coverage(
        &self,
        step: &ShieldedReadStep,
        slab_bytes: &[u8],
        first_rel: u32,
        verified_index: Option<VerifiedShieldedIndexSlice<'_>>,
    ) -> Result<(), SettledShieldedSegmentError> {
        for idx in step.row_range.clone() {
            let (rel, frame_len) = frame_span(&self.rows, self.slab_len, idx)?;
            let (local_start, local_end) = frame_bounds(rel, first_rel, frame_len)?;
            if slab_bytes.get(local_start..local_end).is_none() {
                return Err(SettledShieldedSegmentError::InvalidFormat(
                    "slab frame bounds exceed slice".to_owned(),
                ));
            }
            let state = self.rows[idx].validation_state();
            if self.reverify_payloads || state != VALIDATION_VALID {
                let index_view = verified_index.ok_or_else(|| {
                    SettledShieldedSegmentError::InvalidFormat(
                        "missing index slice for shielded frame verification".to_owned(),
                    )
                })?;
                let _ = index_view.entry(idx)?;
                if state != VALIDATION_VALID && idx > 0 {
                    let _ = index_view.block_hash_wire(idx - 1)?;
                }
            }
        }
        Ok(())
    }

    fn verify_frame(
        &self,
        row_idx: usize,
        frame: &[u8],
        verified_index: Option<VerifiedShieldedIndexSlice<'_>>,
    ) -> Result<(), SettledShieldedSegmentError> {
        let row = &self.rows[row_idx];
        let state = row.validation_state();
        if state == VALIDATION_INVALID {
            return Err(SettledShieldedSegmentError::PayloadIntegrity(
                "shielded segment frame previously failed validation".to_owned(),
            ));
        }
        let payload_len = decode_frame_prefix(frame)?;
        if FRAME_PREFIX_LEN + payload_len != frame.len() {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "shielded frame prefix length disagrees with index".to_owned(),
            ));
        }
        let payload = &frame[FRAME_PREFIX_LEN..];
        let first_read = state != VALIDATION_VALID;
        let payloads_admitted =
            self.payload_verification == PayloadVerificationState::AdmittedKernelVerified;
        let check_digest = self.reverify_payloads || (first_read && !payloads_admitted);
        if !check_digest && !first_read {
            return Ok(());
        }
        let index_view = verified_index.ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat(
                "missing index slice for shielded frame verification".to_owned(),
            )
        })?;
        let entry = index_view.entry(row_idx)?;
        if check_digest {
            let payload_digest = self.timed_frame_check(ShieldedFrameCheck::PayloadDigest, || {
                <[u8; 32]>::from(Sha256::digest(payload))
            });
            if payload_digest != entry.payload_sha256 {
                return Err(SettledShieldedSegmentError::PayloadIntegrity(
                    "shielded segment payload SHA-256 mismatch on read".to_owned(),
                ));
            }
        }
        if first_read {
            let height = self.height_at(row_idx)?;
            let prev_hash_wire = if row_idx == 0 {
                self.first_prev_hash_wire
            } else {
                index_view.block_hash_wire(row_idx - 1)?
            };
            self.timed_frame_check(ShieldedFrameCheck::Wire, || {
                validate_shielded_block_wire(
                    payload,
                    ExpectedShieldedBlock {
                        height,
                        block_hash_wire: &entry.block_hash_wire,
                        prev_hash_wire: &prev_hash_wire,
                        block_time: entry.block_time,
                        pool_presence: row.pool_presence,
                    },
                )
            })?;
            row.mark_valid();
        }
        Ok(())
    }

    fn emit_synthesized_step(
        &self,
        params: &StepEmitParams<'_>,
        scratch: &mut ShieldedReadScratch,
        sink: &mut StepOutputSink<'_>,
    ) -> Result<(), SettledShieldedSegmentError> {
        let index_view = params.verified_index.ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat(
                "missing index slice for empty-nullifier block synthesis".to_owned(),
            )
        })?;
        let mut emit_row = |row_idx: usize| -> Result<(), SettledShieldedSegmentError> {
            let entry = index_view.entry(row_idx)?;
            let prev_hash_wire = if row_idx == 0 {
                self.first_prev_hash_wire
            } else {
                index_view.block_hash_wire(row_idx - 1)?
            };
            let height = self.height_at(row_idx)?;
            match sink {
                StepOutputSink::Batcher(batcher) => {
                    scratch.projected_frame.clear();
                    synthesize_empty_nullifier_payload(
                        height,
                        &entry.block_hash_wire,
                        &prev_hash_wire,
                        entry.block_time,
                        &mut scratch.projected_frame,
                    );
                    batcher
                        .push_payload(&scratch.projected_frame)
                        .map_err(|_| {
                            SettledShieldedSegmentError::InvalidFormat(
                                "synthesized empty nullifier frame invalid".to_owned(),
                            )
                        })?;
                }
                StepOutputSink::Blocks { packed_out, out } => {
                    scratch.projected_frame.clear();
                    synthesize_empty_nullifier_block(
                        height,
                        &entry.block_hash_wire,
                        &prev_hash_wire,
                        entry.block_time,
                        &mut scratch.projected_frame,
                    )?;
                    push_packed_frame(&scratch.projected_frame, packed_out, out)?;
                }
            }
            Ok(())
        };
        match params.order {
            HeightOrder::Ascending => {
                for row_idx in params.step.row_range.clone() {
                    emit_row(row_idx)?;
                }
            }
            HeightOrder::Descending => {
                for row_idx in params.step.row_range.clone().rev() {
                    emit_row(row_idx)?;
                }
            }
        }
        Ok(())
    }

    fn resolve_index_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Range<usize>, SettledShieldedSegmentError> {
        let seg_start = self.identity.start_height;
        let seg_end = self.identity.end_block.height;
        if range.start > range.end || range.start < seg_start {
            return Err(SettledShieldedSegmentError::HeightOutOfRange {
                height: range.start,
                start: seg_start,
                end: seg_end,
            });
        }
        if range.end > seg_end {
            return Err(SettledShieldedSegmentError::HeightOutOfRange {
                height: range.end,
                start: seg_start,
                end: seg_end,
            });
        }
        let first = usize::try_from(range.start.value() - seg_start.value()).map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat("height index overflow".to_owned())
        })?;
        let last = usize::try_from(range.end.value() - seg_start.value()).map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat("height index overflow".to_owned())
        })?;
        Ok(first..last + 1)
    }

    /// Returns the consensus [`BlockHeight`] at segment-relative `row_idx`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] on arithmetic overflow.
    pub fn height_at(&self, row_idx: usize) -> Result<BlockHeight, SettledShieldedSegmentError> {
        let delta = u32::try_from(row_idx).map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat("row index exceeds u32".to_owned())
        })?;
        let raw = self
            .identity
            .start_height
            .value()
            .checked_add(delta)
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat("block height overflow".to_owned())
            })?;
        Ok(BlockHeight::new(raw))
    }
}

/// Verifies `index_sha256 = SHA-256(header_bytes || raw_index || trailer)` against `expected_index_sha256`.
///
/// # Errors
///
/// Returns [`SettledShieldedSegmentError::PayloadIntegrity`] when the computed digest differs.
pub fn verify_index_digest(
    header_bytes: &[u8; HEADER_LEN],
    raw_index: &[u8],
    trailer: &[u8],
    expected_index_sha256: &[u8; 32],
) -> Result<(), SettledShieldedSegmentError> {
    let mut index_digest = Sha256::new();
    index_digest.update(header_bytes);
    index_digest.update(raw_index);
    index_digest.update(trailer);
    let computed: [u8; 32] = index_digest.finalize().into();
    if &computed != expected_index_sha256 {
        return Err(SettledShieldedSegmentError::PayloadIntegrity(
            "shielded segment index SHA-256 disagrees with pinned identity".to_owned(),
        ));
    }
    Ok(())
}

/// Validates structural row bounds and builds compact rows from decoded index entries.
///
/// # Errors
///
/// Returns [`SettledShieldedSegmentError::InvalidFormat`] or
/// [`SettledShieldedSegmentError::ChainLinkage`] on empty/misaligned spans or hash mismatches.
pub fn validate_entries(
    entries: &[DecodedRowIndexEntry],
    slab_len: u32,
    header: &ShieldedSegmentHeader,
) -> Result<Vec<CompactShieldedRow>, SettledShieldedSegmentError> {
    if entries.is_empty() || entries[0].slab_rel_offset != 0 {
        return Err(SettledShieldedSegmentError::InvalidFormat(
            "row index must be non-empty and start at slab offset 0".to_owned(),
        ));
    }
    let Some(last) = entries.last() else {
        return Err(SettledShieldedSegmentError::InvalidFormat(
            "row index is empty".to_owned(),
        ));
    };
    if last.block_hash_wire != header.last_block_hash_wire {
        return Err(SettledShieldedSegmentError::ChainLinkage(
            "last row hash disagrees with header last_block_hash".to_owned(),
        ));
    }
    let max_payload = u32::try_from(SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES).map_err(|_| {
        SettledShieldedSegmentError::InvalidFormat(
            "maximum shielded payload limit exceeds u32".to_owned(),
        )
    })?;
    let max_frame = FRAME_PREFIX_U32.checked_add(max_payload).ok_or_else(|| {
        SettledShieldedSegmentError::InvalidFormat(
            "maximum shielded frame limit exceeds u32".to_owned(),
        )
    })?;
    let min_frame = FRAME_PREFIX_U32 + 1;
    let mut rows = Vec::with_capacity(entries.len());
    for (idx, entry) in entries.iter().enumerate() {
        let next_rel = entries
            .get(idx + 1)
            .map_or(slab_len, |next| next.slab_rel_offset);
        let frame_len = next_rel.checked_sub(entry.slab_rel_offset).ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat("non-ascending row slab offsets".to_owned())
        })?;
        if frame_len < min_frame {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "row index frame span is smaller than minimum frame".to_owned(),
            ));
        }
        if frame_len > max_frame {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "row index frame span exceeds maximum frame".to_owned(),
            ));
        }
        rows.push(CompactShieldedRow::from_entry(entry));
    }
    Ok(rows)
}

fn compute_index_page_digests(raw_index: &[u8]) -> Box<[[u8; 32]]> {
    raw_index
        .chunks(INDEX_PAGE_ROWS * ROW_INDEX_ENTRY_LEN)
        .map(|page| Sha256::digest(page).into())
        .collect::<Vec<[u8; 32]>>()
        .into_boxed_slice()
}

struct DecodedSegmentRows {
    rows: Box<[CompactShieldedRow]>,
    first_block_hash_wire: [u8; 32],
    last_prev_hash_wire: [u8; 32],
}

fn decode_and_validate_rows(
    raw_index: &[u8],
    slab_len: u32,
    header: &ShieldedSegmentHeader,
) -> Result<DecodedSegmentRows, SettledShieldedSegmentError> {
    let (raw_entries, rem) = raw_index.as_chunks::<ROW_INDEX_ENTRY_LEN>();
    if !rem.is_empty() || raw_entries.is_empty() {
        return Err(SettledShieldedSegmentError::InvalidFormat(
            "shielded row index alignment or empty count error".to_owned(),
        ));
    }
    let mut entries = Vec::with_capacity(raw_entries.len());
    for fixed in raw_entries {
        entries.push(DecodedRowIndexEntry::decode(fixed)?);
    }
    let first_block_hash_wire = entries[0].block_hash_wire;
    let last_prev_hash_wire = if entries.len() == 1 {
        header.first_prev_hash_wire
    } else {
        entries[entries.len() - 2].block_hash_wire
    };
    let compact = validate_entries(&entries, slab_len, header)?;
    Ok(DecodedSegmentRows {
        rows: compact.into_boxed_slice(),
        first_block_hash_wire,
        last_prev_hash_wire,
    })
}

struct EmitBuffers<'s, 'b> {
    order: HeightOrder,
    selection: ShieldedProjectionSelection,
    scratch: &'s mut ShieldedReadScratch,
    sink: &'s mut StepOutputSink<'b>,
}

struct StepEmitParams<'a> {
    step: &'a ShieldedReadStep,
    slab: Option<(Bytes, usize)>,
    verified_index: Option<VerifiedShieldedIndexSlice<'a>>,
    selection: ShieldedProjectionSelection,
    order: HeightOrder,
}

enum StepOutputSink<'a> {
    Batcher(&'a mut EncodedBlockBatcher),
    Blocks {
        packed_out: &'a mut Vec<u8>,
        out: &'a mut Vec<EncodedBlock>,
    },
}

fn select_bounded_rows(
    rows: &[CompactShieldedRow],
    range: Range<usize>,
    order: HeightOrder,
    max_bytes: usize,
    allow_oversized_first: bool,
) -> Result<Option<(Range<usize>, usize)>, SettledShieldedSegmentError> {
    let mut remaining = max_bytes;
    let mut kept_native_bytes = 0_usize;
    let mut count = 0_usize;
    let mut iter = rows[range.clone()].iter();
    while let Some(row) = match order {
        HeightOrder::Ascending => iter.next(),
        HeightOrder::Descending => iter.next_back(),
    } {
        let row_bytes = usize::try_from(row.native_bytes).map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat("native row bytes exceed usize".to_owned())
        })?;
        if (count != 0 || !allow_oversized_first) && row_bytes > remaining {
            break;
        }
        count += 1;
        kept_native_bytes = kept_native_bytes.saturating_add(row_bytes);
        remaining = remaining.saturating_sub(row_bytes);
    }
    if count == 0 {
        return Ok(None);
    }
    let selected = match order {
        HeightOrder::Ascending => range.start..range.start + count,
        HeightOrder::Descending => range.end - count..range.end,
    };
    Ok(Some((selected, kept_native_bytes)))
}

#[derive(Clone, Copy)]
struct ShortOrProjectedRow<'a> {
    passthrough: bool,
    framed_row: &'a [u8],
    raw_payload: &'a [u8],
    selection: ShieldedProjectionSelection,
}

fn emit_verified_slab_rows(
    index: &SettledShieldedSegmentIndex,
    step: &ShieldedReadStep,
    (slab_bytes, alloc_len): (Bytes, usize),
    buffers: &mut EmitBuffers<'_, '_>,
) -> Result<(), SettledShieldedSegmentError> {
    let selection = buffers.selection;
    if step.isolated_large_row && step.row_range.len() == 1 {
        let row_idx = step.row_range.start;
        if can_pass_through_zero_copy(index.rows[row_idx].pool_presence, selection) {
            return emit_zero_copy_isolated_row(slab_bytes, alloc_len, buffers.sink);
        }
    }
    if buffers.order == HeightOrder::Ascending
        && let StepOutputSink::Batcher(batcher) = buffers.sink
        && emit_ascending_passthrough_slab_into_batcher(
            index,
            step,
            (&slab_bytes, alloc_len),
            selection,
            batcher,
        )?
    {
        return Ok(());
    }
    let first_rel = index.rows[step.row_range.start].slab_rel_offset;
    let mut emit_row = |row_idx: usize| -> Result<(), SettledShieldedSegmentError> {
        let (rel, frame_len) = frame_span(&index.rows, index.slab_len, row_idx)?;
        let (local_start, local_end) = frame_bounds(rel, first_rel, frame_len)?;
        let passthrough = can_pass_through_zero_copy(index.rows[row_idx].pool_presence, selection);
        if passthrough && let StepOutputSink::Batcher(batcher) = buffers.sink {
            return emit_passthrough_row_to_batcher(
                &slab_bytes,
                alloc_len,
                local_start..local_end,
                batcher,
            );
        }
        let raw_payload = &slab_bytes[local_start + FRAME_PREFIX_LEN..local_end];
        emit_short_or_projected_row(
            ShortOrProjectedRow {
                passthrough,
                framed_row: &slab_bytes[local_start..local_end],
                raw_payload,
                selection,
            },
            buffers.scratch,
            buffers.sink,
        )
    };
    match buffers.order {
        HeightOrder::Ascending => {
            for row_idx in step.row_range.clone() {
                emit_row(row_idx)?;
            }
        }
        HeightOrder::Descending => {
            for row_idx in step.row_range.clone().rev() {
                emit_row(row_idx)?;
            }
        }
    }
    Ok(())
}

fn max_payload_len_in_rows(
    index: &SettledShieldedSegmentIndex,
    rows: Range<usize>,
) -> Result<usize, SettledShieldedSegmentError> {
    let mut max_payload_len = 0_usize;
    for row_idx in rows {
        let (_, frame_len) = frame_span(&index.rows, index.slab_len, row_idx)?;
        let payload_len = usize::try_from(frame_len - FRAME_PREFIX_U32).map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat(
                "frame payload length exceeds usize".to_owned(),
            )
        })?;
        max_payload_len = max_payload_len.max(payload_len);
    }
    Ok(max_payload_len)
}

const fn fits_chunk_retention(byte_len: usize, alloc_len: usize) -> bool {
    alloc_len <= BoundedChunkRetention::MAX_ALLOCATION_BYTES
        && alloc_len <= byte_len.saturating_mul(2)
}

fn emit_passthrough_row_to_batcher(
    slab_bytes: &Bytes,
    alloc_len: usize,
    local_range: Range<usize>,
    batcher: &mut EncodedBlockBatcher,
) -> Result<(), SettledShieldedSegmentError> {
    let frame_len = local_range.end - local_range.start;
    if frame_len >= EncodedBlockBatcher::FIRST_BATCH_BYTES
        && fits_chunk_retention(frame_len, alloc_len)
    {
        let block = EncodedBlock::from_length_prefixed_in(slab_bytes.slice(local_range), alloc_len)
            .map_err(|_| {
                SettledShieldedSegmentError::InvalidFormat(
                    "shielded frame is not valid gRPC message".to_owned(),
                )
            })?;
        batcher.push_block(block);
        return Ok(());
    }
    batcher
        .push_payload(&slab_bytes[local_range.start + FRAME_PREFIX_LEN..local_range.end])
        .map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat(
                "shielded frame is not valid gRPC message".to_owned(),
            )
        })
}

fn push_preframed_slab_slice(
    batcher: &mut EncodedBlockBatcher,
    bytes: Bytes,
    alloc_len: usize,
    max_payload_len: usize,
) -> Result<(), SettledShieldedSegmentError> {
    batcher
        .push_preframed_batch(bytes, alloc_len, max_payload_len)
        .map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat(
                "shielded slab slice is not a valid preframed gRPC batch".to_owned(),
            )
        })
}

fn emit_ascending_passthrough_slab_into_batcher(
    index: &SettledShieldedSegmentIndex,
    step: &ShieldedReadStep,
    (slab_bytes, alloc_len): (&Bytes, usize),
    selection: ShieldedProjectionSelection,
    batcher: &mut EncodedBlockBatcher,
) -> Result<bool, SettledShieldedSegmentError> {
    if !step
        .row_range
        .clone()
        .all(|row_idx| can_pass_through_zero_copy(index.rows[row_idx].pool_presence, selection))
    {
        return Ok(false);
    }
    if !batcher.is_opening_frame() {
        let max_payload_len = max_payload_len_in_rows(index, step.row_range.clone())?;
        push_preframed_slab_slice(batcher, slab_bytes.clone(), alloc_len, max_payload_len)?;
        return Ok(true);
    }
    emit_opening_passthrough_slab(index, step, (slab_bytes, alloc_len), batcher)
}

fn emit_opening_passthrough_slab(
    index: &SettledShieldedSegmentIndex,
    step: &ShieldedReadStep,
    (slab_bytes, alloc_len): (&Bytes, usize),
    batcher: &mut EncodedBlockBatcher,
) -> Result<bool, SettledShieldedSegmentError> {
    let first_rel = index.rows[step.row_range.start].slab_rel_offset;
    if !batcher.has_staged_bytes() {
        if slab_bytes.len() < EncodedBlockBatcher::FIRST_BATCH_BYTES {
            return Ok(false);
        }
        if slab_bytes.len() < EncodedBlockBatcher::BATCH_BYTES {
            let max_payload_len = max_payload_len_in_rows(index, step.row_range.clone())?;
            push_preframed_slab_slice(batcher, slab_bytes.clone(), alloc_len, max_payload_len)?;
            return Ok(true);
        }
        let mut opening_max = 0_usize;
        let mut split_offset = slab_bytes.len();
        let mut split_next_row = step.row_range.end;
        for row_idx in step.row_range.clone() {
            let (rel, frame_len) = frame_span(&index.rows, index.slab_len, row_idx)?;
            let (_, local_end) = frame_bounds(rel, first_rel, frame_len)?;
            let payload_len = usize::try_from(frame_len - FRAME_PREFIX_U32).map_err(|_| {
                SettledShieldedSegmentError::InvalidFormat(
                    "frame payload length exceeds usize".to_owned(),
                )
            })?;
            opening_max = opening_max.max(payload_len);
            if local_end >= EncodedBlockBatcher::FIRST_BATCH_BYTES {
                split_offset = local_end;
                split_next_row = row_idx + 1;
                break;
            }
        }
        push_preframed_slab_slice(
            batcher,
            slab_bytes.slice(0..split_offset),
            alloc_len,
            opening_max,
        )?;
        if split_offset < slab_bytes.len() {
            let rest_max = max_payload_len_in_rows(index, split_next_row..step.row_range.end)?;
            push_preframed_slab_slice(
                batcher,
                slab_bytes.slice(split_offset..),
                alloc_len,
                rest_max,
            )?;
        }
        return Ok(true);
    }

    let mut next_row = step.row_range.start;
    let mut rest_offset = 0_usize;
    for row_idx in step.row_range.clone() {
        let (rel, frame_len) = frame_span(&index.rows, index.slab_len, row_idx)?;
        let (local_start, local_end) = frame_bounds(rel, first_rel, frame_len)?;
        emit_passthrough_row_to_batcher(slab_bytes, alloc_len, local_start..local_end, batcher)?;
        next_row = row_idx + 1;
        rest_offset = local_end;
        if !batcher.is_opening_frame() {
            break;
        }
    }
    if rest_offset < slab_bytes.len() {
        let rest_max = max_payload_len_in_rows(index, next_row..step.row_range.end)?;
        push_preframed_slab_slice(
            batcher,
            slab_bytes.slice(rest_offset..),
            alloc_len,
            rest_max,
        )?;
    }
    Ok(true)
}

fn extract_block_link_from_wire(
    height: BlockHeight,
    raw_payload: &[u8],
) -> Result<(BlockId, BlockHash), SettledShieldedSegmentError> {
    const COMPACT_BLOCK_TAG_HASH: u32 = 3;
    const COMPACT_BLOCK_TAG_PREV_HASH: u32 = 4;

    let mut cursor = raw_payload;
    let mut block_hash: Option<[u8; 32]> = None;
    let mut prev_hash: Option<[u8; 32]> = None;
    while !cursor.is_empty() && (block_hash.is_none() || prev_hash.is_none()) {
        let (tag, wire_type) = decode_key(&mut cursor).map_err(|err| {
            SettledShieldedSegmentError::PayloadIntegrity(format!(
                "invalid CompactBlock wire key: {err}"
            ))
        })?;
        match tag {
            COMPACT_BLOCK_TAG_HASH | COMPACT_BLOCK_TAG_PREV_HASH => {
                if wire_type != WireType::LengthDelimited {
                    return Err(SettledShieldedSegmentError::PayloadIntegrity(
                        "unexpected CompactBlock hash wire type".to_owned(),
                    ));
                }
                let len = decode_varint(&mut cursor).map_err(|err| {
                    SettledShieldedSegmentError::PayloadIntegrity(format!(
                        "invalid CompactBlock hash length: {err}"
                    ))
                })?;
                let len = usize::try_from(len).map_err(|_| {
                    SettledShieldedSegmentError::PayloadIntegrity(
                        "CompactBlock hash length exceeds usize".to_owned(),
                    )
                })?;
                let (bytes, rest) = cursor.split_at_checked(len).ok_or_else(|| {
                    SettledShieldedSegmentError::PayloadIntegrity(
                        "truncated CompactBlock hash field".to_owned(),
                    )
                })?;
                cursor = rest;
                let fixed: [u8; 32] = bytes.try_into().map_err(|_| {
                    SettledShieldedSegmentError::PayloadIntegrity(
                        "CompactBlock hash field is not 32 bytes".to_owned(),
                    )
                })?;
                if tag == COMPACT_BLOCK_TAG_HASH {
                    block_hash = Some(fixed);
                } else {
                    prev_hash = Some(fixed);
                }
            }
            _ => {
                skip_field(wire_type, tag, &mut cursor, DecodeContext::default()).map_err(
                    |err| {
                        SettledShieldedSegmentError::PayloadIntegrity(format!(
                            "invalid CompactBlock wire field: {err}"
                        ))
                    },
                )?;
            }
        }
    }
    let block_hash_wire = block_hash.ok_or_else(|| {
        SettledShieldedSegmentError::PayloadIntegrity(
            "CompactBlock wire payload missing hash field".to_owned(),
        )
    })?;
    let prev_hash_wire = prev_hash.ok_or_else(|| {
        SettledShieldedSegmentError::PayloadIntegrity(
            "CompactBlock wire payload missing prev_hash field".to_owned(),
        )
    })?;
    let hash = decode_wire_hash(&block_hash_wire, "wire.block_hash")?;
    let prev = decode_wire_hash(&prev_hash_wire, "wire.prev_hash")?;
    Ok((BlockId::new(height, hash), prev))
}

fn emit_zero_copy_isolated_row(
    slab_bytes: Bytes,
    alloc_len: usize,
    sink: &mut StepOutputSink<'_>,
) -> Result<(), SettledShieldedSegmentError> {
    let block = EncodedBlock::from_length_prefixed_in(slab_bytes, alloc_len).map_err(|_| {
        SettledShieldedSegmentError::InvalidFormat(
            "shielded frame is not valid gRPC message".to_owned(),
        )
    })?;
    match sink {
        StepOutputSink::Batcher(batcher) => {
            batcher.push_block(block);
        }
        StepOutputSink::Blocks { packed_out, out } => {
            flush_packed_blocks(packed_out, out)?;
            out.push(block);
        }
    }
    Ok(())
}

fn emit_short_or_projected_row(
    row: ShortOrProjectedRow<'_>,
    scratch: &mut ShieldedReadScratch,
    sink: &mut StepOutputSink<'_>,
) -> Result<(), SettledShieldedSegmentError> {
    if row.passthrough {
        return match sink {
            StepOutputSink::Batcher(batcher) => {
                batcher.push_payload(row.raw_payload).map_err(|_| {
                    SettledShieldedSegmentError::InvalidFormat(
                        "shielded frame is not valid gRPC message".to_owned(),
                    )
                })
            }
            StepOutputSink::Blocks { packed_out, out } => {
                push_packed_frame(row.framed_row, packed_out, out)
            }
        };
    }
    project_shielded_block_wire_with_scratch(
        row.raw_payload,
        row.selection,
        &mut scratch.projected_frame,
        &mut scratch.tx_scratch,
    )?;
    match sink {
        StepOutputSink::Batcher(batcher) => batcher
            .push_payload(&scratch.projected_frame[FRAME_PREFIX_LEN..])
            .map_err(|_| {
                SettledShieldedSegmentError::InvalidFormat(
                    "projected frame is not valid gRPC message".to_owned(),
                )
            }),
        StepOutputSink::Blocks { packed_out, out } => {
            push_packed_frame(&scratch.projected_frame, packed_out, out)
        }
    }
}

fn push_packed_frame(
    frame: &[u8],
    packed_out: &mut Vec<u8>,
    out: &mut Vec<EncodedBlock>,
) -> Result<(), SettledShieldedSegmentError> {
    if !packed_out.is_empty() && packed_out.len() + frame.len() > REPACKED_SHORT_BATCH_BYTES {
        flush_packed_blocks(packed_out, out)?;
    }
    packed_out.extend_from_slice(frame);
    if packed_out.len() >= REPACKED_SHORT_BATCH_BYTES {
        flush_packed_blocks(packed_out, out)?;
    }
    Ok(())
}

fn decode_wire_hash(
    bytes: &[u8; 32],
    label: &str,
) -> Result<BlockHash, SettledShieldedSegmentError> {
    decode_internal_block_hash(bytes).map_err(|err| {
        SettledShieldedSegmentError::PayloadIntegrity(format!("invalid {label}: {err}"))
    })
}

fn can_skip_slab(
    row: &CompactShieldedRow,
    selection: ShieldedProjectionSelection,
    payloads_deferred: bool,
) -> bool {
    let row_state = row.validation_state();
    let pool_presence_trusted = if payloads_deferred {
        row_state == VALIDATION_VALID
    } else {
        row_state != VALIDATION_INVALID
    };
    selection.nullifiers_only
        && pool_presence_trusted
        && !row
            .pool_presence
            .intersects(selection.requested_pool_mask())
}

const fn can_pass_through_zero_copy(
    presence: PoolPresenceMask,
    selection: ShieldedProjectionSelection,
) -> bool {
    let excluded = selection.requested_pool_mask().complement_known();
    !selection.nullifiers_only && !presence.intersects(excluded)
}

fn find_skip_run_end(
    rows: &[CompactShieldedRow],
    start: usize,
    limit: usize,
    selection: ShieldedProjectionSelection,
    payloads_deferred: bool,
) -> usize {
    let mut end = start;
    while end < limit && can_skip_slab(&rows[end], selection, payloads_deferred) {
        end += 1;
    }
    end
}

fn find_slab_span_end(
    rows: &[CompactShieldedRow],
    start: usize,
    limit: usize,
    selection: ShieldedProjectionSelection,
    payloads_deferred: bool,
) -> usize {
    let mut end = start;
    while end < limit && !can_skip_slab(&rows[end], selection, payloads_deferred) {
        end += 1;
    }
    end
}

fn frame_bounds(
    rel: u32,
    first_rel: u32,
    frame_len: u32,
) -> Result<(usize, usize), SettledShieldedSegmentError> {
    let rel_delta = rel.checked_sub(first_rel).ok_or_else(|| {
        SettledShieldedSegmentError::InvalidFormat("non-ascending chunk frame offset".to_owned())
    })?;
    let local_start = usize::try_from(rel_delta).map_err(|_| {
        SettledShieldedSegmentError::InvalidFormat("frame offset exceeds usize".to_owned())
    })?;
    let frame_usize = usize::try_from(frame_len).map_err(|_| {
        SettledShieldedSegmentError::InvalidFormat("frame length exceeds usize".to_owned())
    })?;
    let local_end = local_start.checked_add(frame_usize).ok_or_else(|| {
        SettledShieldedSegmentError::InvalidFormat("frame end exceeds usize".to_owned())
    })?;
    Ok((local_start, local_end))
}

fn flush_packed_blocks(
    packed_out: &mut Vec<u8>,
    out: &mut Vec<EncodedBlock>,
) -> Result<(), SettledShieldedSegmentError> {
    if packed_out.is_empty() {
        return Ok(());
    }
    let mut taken = std::mem::take(packed_out);
    if taken.capacity() > REPACKED_SHORT_BATCH_BYTES && taken.len() <= REPACKED_SHORT_BATCH_BYTES {
        taken.shrink_to_fit();
    }
    let alloc_len = taken.capacity();
    let frozen = Bytes::from(taken);
    let mut offset = 0_usize;
    while offset < frozen.len() {
        let payload_len = decode_frame_prefix(&frozen[offset..])?;
        let end = offset + FRAME_PREFIX_LEN + payload_len;
        let block = EncodedBlock::from_length_prefixed_in(frozen.slice(offset..end), alloc_len)
            .map_err(|_| {
                SettledShieldedSegmentError::InvalidFormat(
                    "packed projected block has invalid gRPC prefix".to_owned(),
                )
            })?;
        out.push(block);
        offset = end;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU8;

    use super::*;
    use crate::shielded::format::VALIDATION_UNVALIDATED;

    fn empty_row() -> CompactShieldedRow {
        CompactShieldedRow {
            slab_rel_offset: 0,
            native_bytes: 0,
            pool_presence: PoolPresenceMask::EMPTY,
            row_flags: 0,
            validation_state: AtomicU8::new(VALIDATION_UNVALIDATED),
        }
    }

    #[test]
    fn deferred_unvalidated_rows_do_not_skip_slab_reads() {
        let selection = ShieldedProjectionSelection::new(true, true, true, true);
        let row = empty_row();

        assert!(
            !can_skip_slab(&row, selection, true),
            "deferred unvalidated rows must read the slab before trusting pool_presence"
        );
        assert!(
            can_skip_slab(&row, selection, false),
            "non-deferred rows may skip empty slabs on nullifiers-only requests"
        );

        row.mark_valid();
        assert!(
            can_skip_slab(&row, selection, true),
            "validated rows may skip empty slabs even while the stride scan is deferred"
        );

        row.mark_invalid();
        assert!(
            !can_skip_slab(&row, selection, false),
            "invalid rows must never skip slab reads"
        );
    }

    fn framed_payload(len: usize, tag: u8) -> Vec<u8> {
        let mut frame = Vec::with_capacity(FRAME_PREFIX_LEN + len);
        frame.push(0);
        let len_u32 = u32::try_from(len).unwrap_or(0);
        frame.extend_from_slice(&len_u32.to_be_bytes());
        frame.resize(FRAME_PREFIX_LEN + len, tag);
        frame
    }

    fn valid_row(slab_rel_offset: u32, native_bytes: u32) -> CompactShieldedRow {
        CompactShieldedRow {
            slab_rel_offset,
            native_bytes,
            pool_presence: PoolPresenceMask::EMPTY,
            row_flags: 0,
            validation_state: AtomicU8::new(VALIDATION_VALID),
        }
    }

    fn test_segment_index(frames: &[Vec<u8>]) -> (SettledShieldedSegmentIndex, Bytes, usize) {
        let mut rows = Vec::with_capacity(frames.len());
        let mut slab = Vec::new();
        for frame in frames {
            let offset = u32::try_from(slab.len()).unwrap_or(0);
            let len = u32::try_from(frame.len()).unwrap_or(0);
            rows.push(valid_row(offset, len));
            slab.extend_from_slice(frame);
        }
        let slab_len = u32::try_from(slab.len()).unwrap_or(0);
        let alloc_len = slab.capacity();
        let last_height = BlockHeight::new(u32::try_from(frames.len()).unwrap_or(1));
        let index = SettledShieldedSegmentIndex {
            identity: ShieldedSegmentIdentity {
                network: zinder_core::Network::ZcashMainnet,
                artifact_schema_version: 1,
                start_height: BlockHeight::new(1),
                end_block: BlockId::new(last_height, BlockHash::from_bytes([1_u8; 32])),
                sha256: [7_u8; 32],
                index_sha256: [8_u8; 32],
            },
            integrity: IndexPageIntegrity::ExternallyAuthenticated,
            reverify_payloads: false,
            payload_verification: PayloadVerificationState::AdmittedKernelVerified,
            latch_failed_rows: false,
            slab_offset: 0,
            slab_len,
            index_offset: 0,
            first_prev_hash_wire: [0_u8; 32],
            first_block_hash_wire: [1_u8; 32],
            last_prev_hash_wire: [0_u8; 32],
            last_block_hash_wire: [1_u8; 32],
            rows: rows.into_boxed_slice(),
            index_page_digests: None,
            frame_check_timer: None,
        };
        (index, Bytes::from(slab), alloc_len)
    }

    #[test]
    fn descending_passthrough_slab_slices_retention_fitting_rows_zero_copy()
    -> Result<(), SettledShieldedSegmentError> {
        let row0 = framed_payload(260_000, 0xA1);
        let row1 = framed_payload(100_000, 0xB2);
        let (index, slab_bytes, alloc_len) = test_segment_index(&[row0.clone(), row1.clone()]);
        let row0_ptr = slab_bytes.as_ptr();
        let row1_ptr = slab_bytes[row0.len()..].as_ptr();

        let step = ShieldedReadStep {
            segment_sha256: index.identity.sha256,
            row_range: 0..2,
            slab_byte_range: Some(ByteRange {
                offset: 0,
                len: slab_bytes.len(),
            }),
            index_byte_range: None,
            isolated_large_row: false,
        };
        let mut scratch = ShieldedReadScratch::default();
        let mut batcher = EncodedBlockBatcher::new(true);
        index.verify_and_decode_shared_slab_into_batcher(
            ShieldedSlabDecodeRequest {
                step: &step,
                fetched: ShieldedFetchedSlab {
                    slab_bytes: Some(slab_bytes),
                    verified_index: None,
                },
                selection: ShieldedProjectionSelection::new(true, true, true, false),
                order: HeightOrder::Descending,
            },
            alloc_len,
            &mut scratch,
            &mut batcher,
        )?;
        let frames = batcher.finish();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].as_bytes().as_ref(), row1.as_slice());
        assert_ne!(
            frames[0].as_bytes().as_ptr(),
            row1_ptr,
            "row 1 is under half the slab allocation and must copy"
        );
        assert_eq!(frames[1].as_bytes().as_ref(), row0.as_slice());
        assert_eq!(
            frames[1].as_bytes().as_ptr(),
            row0_ptr,
            "row 0 satisfies BoundedChunkRetention and must slice zero-copy"
        );
        Ok(())
    }

    #[test]
    fn descending_and_opening_passthrough_rows_preserve_framing_and_zero_copy()
    -> Result<(), SettledShieldedSegmentError> {
        let single = framed_payload(18_000, 0xC3);
        let (single_index, single_slab, single_alloc) =
            test_segment_index(std::slice::from_ref(&single));
        let single_ptr = single_slab.as_ptr();
        let single_step = ShieldedReadStep {
            segment_sha256: single_index.identity.sha256,
            row_range: 0..1,
            slab_byte_range: Some(ByteRange {
                offset: 0,
                len: single_slab.len(),
            }),
            index_byte_range: None,
            isolated_large_row: false,
        };
        let selection = ShieldedProjectionSelection::new(true, true, true, false);
        let mut scratch = ShieldedReadScratch::default();

        // Opening descending 18 KiB row passes through zero-copy.
        let mut opening = EncodedBlockBatcher::new(true);
        single_index.verify_and_decode_shared_slab_into_batcher(
            ShieldedSlabDecodeRequest {
                step: &single_step,
                fetched: ShieldedFetchedSlab {
                    slab_bytes: Some(single_slab.clone()),
                    verified_index: None,
                },
                selection,
                order: HeightOrder::Descending,
            },
            single_alloc,
            &mut scratch,
            &mut opening,
        )?;
        let opening_frames = opening.finish();
        assert_eq!(opening_frames.len(), 1);
        assert_eq!(opening_frames[0].as_bytes().as_ptr(), single_ptr);

        // Steady-state descending 18 KiB row stays staged until 32 KiB rather
        // than flushing early.
        let mut steady = EncodedBlockBatcher::new(false);
        single_index.verify_and_decode_shared_slab_into_batcher(
            ShieldedSlabDecodeRequest {
                step: &single_step,
                fetched: ShieldedFetchedSlab {
                    slab_bytes: Some(single_slab),
                    verified_index: None,
                },
                selection,
                order: HeightOrder::Descending,
            },
            single_alloc,
            &mut scratch,
            &mut steady,
        )?;
        assert!(steady.has_staged_bytes());
        let steady_frames = steady.finish();
        assert_eq!(steady_frames.len(), 1);
        assert_eq!(steady_frames[0].as_bytes().as_ref(), single.as_slice());
        Ok(())
    }

    #[test]
    fn ascending_opening_slab_with_staged_bytes_slices_large_first_row_zero_copy()
    -> Result<(), SettledShieldedSegmentError> {
        let selection = ShieldedProjectionSelection::new(true, true, true, false);
        let mut scratch = ShieldedReadScratch::default();
        let row0 = framed_payload(260_000, 0xD4);
        let row1 = framed_payload(100_000, 0xE5);
        let (asc_index, asc_slab, asc_alloc) = test_segment_index(&[row0.clone(), row1.clone()]);
        let asc_row0_ptr = asc_slab.as_ptr();
        let asc_row1_ptr = asc_slab[row0.len()..].as_ptr();
        let asc_step = ShieldedReadStep {
            segment_sha256: asc_index.identity.sha256,
            row_range: 0..2,
            slab_byte_range: Some(ByteRange {
                offset: 0,
                len: asc_slab.len(),
            }),
            index_byte_range: None,
            isolated_large_row: false,
        };
        let mut staged_opening = EncodedBlockBatcher::new(true);
        let prefix_payload = vec![0x55_u8; 2_000];
        let _ = staged_opening.push_payload(&prefix_payload);
        asc_index.verify_and_decode_shared_slab_into_batcher(
            ShieldedSlabDecodeRequest {
                step: &asc_step,
                fetched: ShieldedFetchedSlab {
                    slab_bytes: Some(asc_slab),
                    verified_index: None,
                },
                selection,
                order: HeightOrder::Ascending,
            },
            asc_alloc,
            &mut scratch,
            &mut staged_opening,
        )?;
        let asc_frames = staged_opening.finish();
        assert_eq!(asc_frames.len(), 3);
        assert_eq!(asc_frames[0].as_bytes().len(), FRAME_PREFIX_LEN + 2_000);
        assert_eq!(asc_frames[1].as_bytes().as_ref(), row0.as_slice());
        assert_eq!(asc_frames[1].as_bytes().as_ptr(), asc_row0_ptr);
        assert_eq!(asc_frames[2].as_bytes().as_ref(), row1.as_slice());
        assert_ne!(asc_frames[2].as_bytes().as_ptr(), asc_row1_ptr);
        Ok(())
    }
}
