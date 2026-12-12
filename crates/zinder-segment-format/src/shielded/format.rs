//! Binary framing, header, and compact row-index definitions for `ZSHRNG02`.

use std::sync::atomic::{AtomicU8, Ordering};

use zinder_core::{BlockHeight, BlockId, wire::encode_internal_block_hash};
use zinder_proto::compat::lightwalletd::{BoundedChunkRetention, EncodedBlock};

use crate::ByteRange;

use super::{
    PoolPresenceMask, SETTLED_SHIELDED_SEGMENT_MAGIC, SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES,
    SettledShieldedSegmentError, ShieldedSegmentIdentity,
};

/// Fixed byte length of the `ZSHRNG02` segment header (`128` bytes).
pub const HEADER_LEN: usize = 128;
/// Fixed gRPC frame prefix byte length preceding each `Slab 0` `CompactBlock` (`5` bytes).
pub const FRAME_PREFIX_LEN: usize = EncodedBlock::PREFIX_LEN;
/// Fixed gRPC frame prefix byte length (`u32` form of [`FRAME_PREFIX_LEN`]).
pub const FRAME_PREFIX_U32: u32 = 5;
/// Fixed byte length of one on-disk `ZSHRNG02` row index record (`80` bytes).
pub const ROW_INDEX_ENTRY_LEN: usize = 80;
/// Fixed byte length of the trailing whole-segment SHA-256 digest (`32` bytes).
pub const TRAILER_LEN: usize = 32;
/// Hard `u32::MAX` upper bound on `Slab 0` bytes inside one segment.
pub const MAX_SLAB_BYTES: u64 = u32::MAX as u64;
/// Default sealed shielded segment `Slab 0` byte cap (`256 MiB`) matching `PostgreSQL` `BYTEA` bounds.
pub const DEFAULT_MAX_SLAB_BYTES: u64 = 256 * 1024 * 1024;
/// Target byte budget per short-row slab read step (`512 KiB`).
pub const SLAB_TARGET_BYTES: usize = BoundedChunkRetention::MAX_ALLOCATION_BYTES;
/// Byte threshold at which individual rows are isolated into dedicated read steps.
pub const LARGE_ROW_ISOLATION_MIN_BYTES: usize = EncodedBlock::LARGE_MESSAGE_MIN_BYTES;
/// Target byte cap for repacked short-row response batches.
pub const REPACKED_SHORT_BATCH_BYTES: usize = EncodedBlock::LARGE_MESSAGE_MIN_BYTES;
/// Staging/verification buffer stride (`256 KiB`).
pub const STAGING_CHUNK: usize = 256 * 1024;
/// Number of `80`-byte row index entries covered per portable SHA-256 page digest.
pub const INDEX_PAGE_ROWS: usize = 64;

const _: () = assert!(FRAME_PREFIX_LEN == FRAME_PREFIX_U32 as usize);
const _: () = assert!(std::mem::size_of::<CompactShieldedRow>() == 12);

/// Sticky row validation state: unvalidated on read (`0`).
pub const VALIDATION_UNVALIDATED: u8 = 0;
/// Sticky row validation state: verified on read (`1`).
pub const VALIDATION_VALID: u8 = 1;
/// Sticky row validation state: integrity failure latched (`2`).
pub const VALIDATION_INVALID: u8 = 2;

/// Row flag indicating omitted wide transaction fee (`> u32::MAX`) on `Slab 0`.
pub const ROW_FLAG_UNREPRESENTABLE_WIRE_FEE: u8 = 0x01;
pub(crate) const ROW_KNOWN_FLAGS: u8 = ROW_FLAG_UNREPRESENTABLE_WIRE_FEE;

/// Fixed 128-byte header of one `ZSHRNG02` settled shielded segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShieldedSegmentHeader {
    pub(crate) network_tag: u32,
    pub(crate) artifact_schema_version: u16,
    pub(crate) segment_flags: u16,
    pub(crate) start_height: u32,
    pub(crate) block_count: u32,
    pub(crate) first_prev_hash_wire: [u8; 32],
    pub(crate) last_block_hash_wire: [u8; 32],
    pub(crate) slab_offset: u64,
    pub(crate) index_offset: u64,
}

/// Parameters for constructing a [`ShieldedSegmentHeader`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShieldedSegmentHeaderFields {
    /// Numeric network identifier (`Network::id()`).
    pub network_tag: u32,
    /// Schema revision of encoded `CompactBlock` artifacts.
    pub artifact_schema_version: u16,
    /// Header segment flags (must be `0` in version 2).
    pub segment_flags: u16,
    /// First block height covered by the segment.
    pub start_height: u32,
    /// Contiguous block count covered by the segment.
    pub block_count: u32,
    /// Wire-order hash of the parent before `start_height`.
    pub first_prev_hash_wire: [u8; 32],
    /// Wire-order hash of the final block in the segment.
    pub last_block_hash_wire: [u8; 32],
    /// Starting byte offset of `Slab 0` (`128`).
    pub slab_offset: u64,
    /// Starting byte offset of the `80`-byte row index.
    pub index_offset: u64,
}

impl ShieldedSegmentHeader {
    /// Builds and validates a [`ShieldedSegmentHeader`] from explicit field values.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] if flags, counts,
    /// or offsets violate `ZSHRNG02` invariants.
    pub fn new(fields: ShieldedSegmentHeaderFields) -> Result<Self, SettledShieldedSegmentError> {
        let header = Self {
            network_tag: fields.network_tag,
            artifact_schema_version: fields.artifact_schema_version,
            segment_flags: fields.segment_flags,
            start_height: fields.start_height,
            block_count: fields.block_count,
            first_prev_hash_wire: fields.first_prev_hash_wire,
            last_block_hash_wire: fields.last_block_hash_wire,
            slab_offset: fields.slab_offset,
            index_offset: fields.index_offset,
        };
        validate_header_fields(&header)?;
        Ok(header)
    }

    /// Decodes a `128`-byte `ZSHRNG02` header and verifies its structural fields,
    /// segment `expected` identity, and total byte length.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] or
    /// [`SettledShieldedSegmentError::ChainLinkage`] if magic, flags, offsets,
    /// identity pins, or total length disagree.
    pub fn decode(
        bytes: &[u8; HEADER_LEN],
        expected: &ShieldedSegmentIdentity,
        total_len: u64,
    ) -> Result<Self, SettledShieldedSegmentError> {
        let header = Self::decode_unchecked(bytes)?;
        header.matches_identity(expected, total_len)?;
        Ok(header)
    }

    /// Encodes this header into its canonical big-endian `128`-byte layout.
    #[must_use]
    pub fn encode(self) -> [u8; HEADER_LEN] {
        let mut header = [0_u8; HEADER_LEN];
        header[..8].copy_from_slice(SETTLED_SHIELDED_SEGMENT_MAGIC);
        header[8..12].copy_from_slice(&self.network_tag.to_be_bytes());
        header[12..14].copy_from_slice(&self.artifact_schema_version.to_be_bytes());
        header[14..16].copy_from_slice(&self.segment_flags.to_be_bytes());
        header[16..20].copy_from_slice(&self.start_height.to_be_bytes());
        header[20..24].copy_from_slice(&self.block_count.to_be_bytes());
        header[24..56].copy_from_slice(&self.first_prev_hash_wire);
        header[56..88].copy_from_slice(&self.last_block_hash_wire);
        header[88..96].copy_from_slice(&self.slab_offset.to_be_bytes());
        header[96..104].copy_from_slice(&self.index_offset.to_be_bytes());
        header
    }

    /// Decodes a `128`-byte `ZSHRNG02` header and checks structural invariants
    /// without checking an external [`ShieldedSegmentIdentity`].
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] on bad magic,
    /// non-zero reserved bytes, zero block count, or invalid offsets.
    pub fn decode_unchecked(bytes: &[u8; HEADER_LEN]) -> Result<Self, SettledShieldedSegmentError> {
        if &bytes[..8] != SETTLED_SHIELDED_SEGMENT_MAGIC {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "shielded segment magic mismatch".to_owned(),
            ));
        }
        if bytes[104..HEADER_LEN].iter().any(|byte| *byte != 0) {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "shielded segment header reserved bytes are non-zero".to_owned(),
            ));
        }
        let header = Self {
            network_tag: read_u32_be(&bytes[8..12])?,
            artifact_schema_version: read_u16_be(&bytes[12..14])?,
            segment_flags: read_u16_be(&bytes[14..16])?,
            start_height: read_u32_be(&bytes[16..20])?,
            block_count: read_u32_be(&bytes[20..24])?,
            first_prev_hash_wire: read_hash32(&bytes[24..56])?,
            last_block_hash_wire: read_hash32(&bytes[56..88])?,
            slab_offset: read_u64_be(&bytes[88..96])?,
            index_offset: read_u64_be(&bytes[96..104])?,
        };
        validate_header_fields(&header)?;
        Ok(header)
    }

    /// Returns the numeric network tag encoded in the header.
    #[must_use]
    pub const fn network_tag(self) -> u32 {
        self.network_tag
    }

    /// Returns the compact artifact schema revision encoded in the header.
    #[must_use]
    pub const fn artifact_schema_version(self) -> u16 {
        self.artifact_schema_version
    }

    /// Returns the raw segment flag bits encoded in the header.
    #[must_use]
    pub const fn segment_flags(self) -> u16 {
        self.segment_flags
    }

    /// Returns the first covered height encoded in the header.
    #[must_use]
    pub const fn start_height(self) -> BlockHeight {
        BlockHeight::new(self.start_height)
    }

    /// Returns the number of blocks covered by this segment.
    #[must_use]
    pub const fn block_count(self) -> u32 {
        self.block_count
    }

    /// Returns the wire-order parent block hash before the first covered block.
    #[must_use]
    pub const fn first_prev_hash_wire(self) -> [u8; 32] {
        self.first_prev_hash_wire
    }

    /// Returns the wire-order block hash of the final block in this segment.
    #[must_use]
    pub const fn last_block_hash_wire(self) -> [u8; 32] {
        self.last_block_hash_wire
    }

    /// Returns the byte offset of `Slab 0`.
    #[must_use]
    pub const fn slab_offset(self) -> u64 {
        self.slab_offset
    }

    /// Returns the byte offset where the `80`-byte row index begins.
    #[must_use]
    pub const fn index_offset(self) -> u64 {
        self.index_offset
    }

    /// Returns the total segment byte length implied by `index_offset` and `block_count`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] on size overflow.
    pub fn total_len(self) -> Result<u64, SettledShieldedSegmentError> {
        expected_total_file_len(self.index_offset, self.block_count)
    }

    /// Returns the byte length of `Slab 0`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] if the index
    /// offset precedes `Slab 0` or the span exceeds `u32::MAX`.
    pub fn slab_len(self) -> Result<u32, SettledShieldedSegmentError> {
        let len = self
            .index_offset
            .checked_sub(self.slab_offset)
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat(
                    "shielded segment index precedes slab".to_owned(),
                )
            })?;
        u32::try_from(len).map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat(
                "shielded segment slab exceeds u32 offset space".to_owned(),
            )
        })
    }

    /// Returns the exact [`ByteRange`] spanning the on-disk row index (`[index_offset .. trailer_offset)`).
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] if the range size overflows `usize`.
    pub fn row_index_range(self) -> Result<ByteRange, SettledShieldedSegmentError> {
        let index_bytes = usize::try_from(self.block_count)
            .ok()
            .and_then(|count| count.checked_mul(ROW_INDEX_ENTRY_LEN))
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat("segment index size overflow".to_owned())
            })?;
        Ok(ByteRange::new(self.index_offset, index_bytes))
    }

    /// Returns the exact [`ByteRange`] spanning the on-disk row index and trailing
    /// `32`-byte SHA-256 trailer (`[index_offset .. total_len)`).
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] if the range size
    /// overflows `usize`.
    pub fn index_and_trailer_range(self) -> Result<ByteRange, SettledShieldedSegmentError> {
        let index_bytes = usize::try_from(self.block_count)
            .ok()
            .and_then(|count| count.checked_mul(ROW_INDEX_ENTRY_LEN))
            .and_then(|bytes| bytes.checked_add(TRAILER_LEN))
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat("segment index size overflow".to_owned())
            })?;
        Ok(ByteRange::new(self.index_offset, index_bytes))
    }

    /// Returns the exact [`ByteRange`] spanning the trailing `32`-byte SHA-256 digest.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] on size overflow.
    pub fn trailer_range(self) -> Result<ByteRange, SettledShieldedSegmentError> {
        let total = self.total_len()?;
        let offset = total.checked_sub(TRAILER_LEN as u64).ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat(
                "shielded segment total length precedes trailer".to_owned(),
            )
        })?;
        Ok(ByteRange::new(offset, TRAILER_LEN))
    }

    pub(crate) fn matches_identity(
        self,
        expected: &ShieldedSegmentIdentity,
        file_len: u64,
    ) -> Result<(), SettledShieldedSegmentError> {
        let expected_count = expected.block_count()?;
        if self.network_tag != expected.network.id()
            || self.artifact_schema_version != expected.artifact_schema_version
            || self.start_height != expected.start_height.value()
            || self.block_count != expected_count
            || self.last_block_hash_wire != encode_internal_block_hash(expected.end_block.hash)
        {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "shielded segment header does not match expected identity".to_owned(),
            ));
        }
        let expected_file_len = expected_total_file_len(self.index_offset, expected_count)?;
        if file_len != expected_file_len {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "shielded segment file length does not match header and block count".to_owned(),
            ));
        }
        Ok(())
    }
}

fn validate_header_fields(
    header: &ShieldedSegmentHeader,
) -> Result<(), SettledShieldedSegmentError> {
    if header.segment_flags != 0 {
        return Err(SettledShieldedSegmentError::InvalidFormat(format!(
            "unsupported shielded segment flags {:#06x}",
            header.segment_flags
        )));
    }
    if header.block_count == 0 {
        return Err(SettledShieldedSegmentError::InvalidFormat(
            "shielded segment block count must be positive".to_owned(),
        ));
    }
    if header.slab_offset != HEADER_LEN as u64 {
        return Err(SettledShieldedSegmentError::InvalidFormat(
            "shielded segment slab must start immediately after header".to_owned(),
        ));
    }
    header.slab_len()?;
    expected_total_file_len(header.index_offset, header.block_count)?;
    Ok(())
}

pub(crate) fn expected_total_file_len(
    index_offset: u64,
    block_count: u32,
) -> Result<u64, SettledShieldedSegmentError> {
    let index_bytes = u64::from(block_count)
        .checked_mul(ROW_INDEX_ENTRY_LEN as u64)
        .ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat("segment index size overflow".to_owned())
        })?;
    index_offset
        .checked_add(index_bytes)
        .and_then(|trailer_offset| trailer_offset.checked_add(TRAILER_LEN as u64))
        .ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat("segment total length overflow".to_owned())
        })
}

/// Decoded `80`-byte on-disk index record for one block.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodedRowIndexEntry {
    /// Wire-order block hash.
    pub block_hash_wire: [u8; 32],
    /// SHA-256 of the block's unframed `Slab 0` `CompactBlock` protobuf payload.
    pub payload_sha256: [u8; 32],
    /// Consensus block header timestamp (seconds).
    pub block_time: u32,
    /// Relative starting byte offset inside `Slab 0`.
    pub slab_rel_offset: u32,
    /// Native uncompressed compact block artifact byte budget.
    pub native_bytes: u32,
    /// Shielded pool components present inside the block.
    pub pool_presence: PoolPresenceMask,
    /// Per-row flag bits (`SHIELDED_ROW_FLAG_*`).
    pub row_flags: u8,
}

impl DecodedRowIndexEntry {
    /// Encodes this record into its fixed big-endian `80`-byte representation.
    #[must_use]
    pub fn encode(self) -> [u8; ROW_INDEX_ENTRY_LEN] {
        let mut encoded = [0_u8; ROW_INDEX_ENTRY_LEN];
        encoded[..32].copy_from_slice(&self.block_hash_wire);
        encoded[32..64].copy_from_slice(&self.payload_sha256);
        encoded[64..68].copy_from_slice(&self.block_time.to_be_bytes());
        encoded[68..72].copy_from_slice(&self.slab_rel_offset.to_be_bytes());
        encoded[72..76].copy_from_slice(&self.native_bytes.to_be_bytes());
        encoded[76] = self.pool_presence.bits();
        encoded[77] = self.row_flags;
        encoded
    }

    /// Decodes and validates one `80`-byte on-disk row index entry.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::InvalidFormat`] on reserved non-zero
    /// bytes, unsupported row flags, or unknown pool presence bits.
    pub fn decode(raw: &[u8; ROW_INDEX_ENTRY_LEN]) -> Result<Self, SettledShieldedSegmentError> {
        if raw[78..80] != [0_u8; 2] {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "row index entry reserved bytes are non-zero".to_owned(),
            ));
        }
        let row_flags = raw[77];
        if (row_flags & !ROW_KNOWN_FLAGS) != 0 {
            return Err(SettledShieldedSegmentError::InvalidFormat(format!(
                "row index entry has unsupported flags {row_flags:#04x}"
            )));
        }
        let pool_presence = PoolPresenceMask::from_bits(raw[76]).ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat(format!(
                "row index entry has reserved pool presence bits {:#04x}",
                raw[76]
            ))
        })?;
        Ok(Self {
            block_hash_wire: read_hash32(&raw[..32])?,
            payload_sha256: read_hash32(&raw[32..64])?,
            block_time: read_u32_be(&raw[64..68])?,
            slab_rel_offset: read_u32_be(&raw[68..72])?,
            native_bytes: read_u32_be(&raw[72..76])?,
            pool_presence,
            row_flags,
        })
    }
}

/// Compact `12`-byte in-memory per-block row descriptor retained by
/// [`super::SettledShieldedSegmentIndex`].
#[derive(Debug)]
pub struct CompactShieldedRow {
    pub(crate) slab_rel_offset: u32,
    pub(crate) native_bytes: u32,
    pub(crate) pool_presence: PoolPresenceMask,
    pub(crate) row_flags: u8,
    pub(crate) validation_state: AtomicU8,
}

impl CompactShieldedRow {
    /// Constructs an unvalidated [`CompactShieldedRow`] from a decoded row index entry.
    #[must_use]
    pub const fn from_entry(entry: &DecodedRowIndexEntry) -> Self {
        Self {
            slab_rel_offset: entry.slab_rel_offset,
            native_bytes: entry.native_bytes,
            pool_presence: entry.pool_presence,
            row_flags: entry.row_flags,
            validation_state: AtomicU8::new(VALIDATION_UNVALIDATED),
        }
    }

    /// Returns whether this block omitted a wide transaction fee (`> u32::MAX`) on wire.
    #[must_use]
    pub const fn has_unrepresentable_wire_fee(&self) -> bool {
        (self.row_flags & ROW_FLAG_UNREPRESENTABLE_WIRE_FEE) != 0
    }

    /// Reads the current sticky validation state (`VALIDATION_*`).
    #[must_use]
    pub fn validation_state(&self) -> u8 {
        self.validation_state.load(Ordering::Acquire)
    }

    /// Transitions validation state from `UNVALIDATED` to `VALID` (preserving `INVALID`).
    pub fn mark_valid(&self) {
        let _ = self.validation_state.compare_exchange(
            VALIDATION_UNVALIDATED,
            VALIDATION_VALID,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Latches `VALIDATION_INVALID` onto this row permanently.
    pub fn mark_invalid(&self) {
        self.validation_state
            .store(VALIDATION_INVALID, Ordering::Release);
    }
}

/// Encodes a 5-byte uncompressed gRPC frame prefix for `payload_len`.
///
/// # Errors
///
/// Returns [`SettledShieldedSegmentError::InvalidFormat`] when `payload_len`
/// is zero or exceeds [`SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES`].
pub fn encode_frame_prefix(
    payload_len: usize,
) -> Result<[u8; FRAME_PREFIX_LEN], SettledShieldedSegmentError> {
    if payload_len == 0 || payload_len > SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES {
        return Err(SettledShieldedSegmentError::InvalidFormat(format!(
            "shielded frame payload length {payload_len} out of bounds"
        )));
    }
    let len_u32 = u32::try_from(payload_len).map_err(|_| {
        SettledShieldedSegmentError::InvalidFormat("shielded frame length overflow".to_owned())
    })?;
    let mut prefix = [0_u8; FRAME_PREFIX_LEN];
    prefix[0] = 0;
    prefix[1..FRAME_PREFIX_LEN].copy_from_slice(&len_u32.to_be_bytes());
    Ok(prefix)
}

/// Decodes and validates a 5-byte uncompressed gRPC frame prefix, returning payload length.
///
/// # Errors
///
/// Returns [`SettledShieldedSegmentError::InvalidFormat`] on short slices, non-zero
/// compression flag, zero length, or oversized frames.
pub fn decode_frame_prefix(raw: &[u8]) -> Result<usize, SettledShieldedSegmentError> {
    if raw.len() < FRAME_PREFIX_LEN {
        return Err(SettledShieldedSegmentError::InvalidFormat(
            "short shielded segment frame prefix".to_owned(),
        ));
    }
    if raw[0] != 0 {
        return Err(SettledShieldedSegmentError::InvalidFormat(format!(
            "unexpected gRPC compression flag {:#04x} in segment frame",
            raw[0]
        )));
    }
    let len_bytes: [u8; 4] = raw[1..FRAME_PREFIX_LEN].try_into().map_err(|_| {
        SettledShieldedSegmentError::InvalidFormat("short shielded segment frame length".to_owned())
    })?;
    let payload_len = usize::try_from(u32::from_be_bytes(len_bytes)).map_err(|_| {
        SettledShieldedSegmentError::InvalidFormat(
            "shielded frame length exceeds address space".to_owned(),
        )
    })?;
    if payload_len == 0 || payload_len > SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES {
        return Err(SettledShieldedSegmentError::InvalidFormat(format!(
            "shielded frame payload length {payload_len} out of bounds"
        )));
    }
    Ok(payload_len)
}

/// Checks that `block` extends `prior` contiguously inside `expected`.
///
/// # Errors
///
/// Returns [`SettledShieldedSegmentError::ChainLinkage`] on non-contiguous
/// heights or mismatched `end_block`.
pub fn check_contiguous_block(
    expected: &ShieldedSegmentIdentity,
    block: BlockId,
    prior: Option<BlockId>,
) -> Result<(), SettledShieldedSegmentError> {
    let expected_height = prior.map_or(Some(expected.start_height), |prev| prev.height.next());
    if expected_height != Some(block.height)
        || block.height > expected.end_block.height
        || (block.height == expected.end_block.height && block != expected.end_block)
    {
        return Err(SettledShieldedSegmentError::ChainLinkage(format!(
            "block {} ({:?}) does not extend segment [{}, {}]",
            block.height.value(),
            block.hash,
            expected.start_height.value(),
            expected.end_block.height.value()
        )));
    }
    Ok(())
}

pub(crate) fn frame_span(
    rows: &[CompactShieldedRow],
    slab_len: u32,
    row_idx: usize,
) -> Result<(u32, u32), SettledShieldedSegmentError> {
    let start = rows
        .get(row_idx)
        .map(|row| row.slab_rel_offset)
        .ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat("row index out of bounds".to_owned())
        })?;
    let end = rows
        .get(row_idx + 1)
        .map_or(slab_len, |next| next.slab_rel_offset);
    let len = end.checked_sub(start).ok_or_else(|| {
        SettledShieldedSegmentError::InvalidFormat("non-ascending slab offsets".to_owned())
    })?;
    if len <= FRAME_PREFIX_U32 {
        return Err(SettledShieldedSegmentError::InvalidFormat(
            "shielded segment frame is shorter than prefix".to_owned(),
        ));
    }
    Ok((start, len))
}

/// Validates that a single block's protobuf payload fits inside [`SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES`].
///
/// # Errors
///
/// Returns [`SettledShieldedSegmentError::PayloadLimitExceeded`] if `payload_len` exceeds the limit.
pub fn validate_payload_limit(
    height: BlockHeight,
    payload_len: usize,
) -> Result<(), SettledShieldedSegmentError> {
    if payload_len > SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES {
        return Err(SettledShieldedSegmentError::PayloadLimitExceeded {
            block_height: height,
            payload_bytes: payload_len,
            max_bytes: SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES,
        });
    }
    Ok(())
}

pub(crate) fn read_u16_be(slice: &[u8]) -> Result<u16, SettledShieldedSegmentError> {
    let bytes: [u8; 2] = slice.try_into().map_err(|_| {
        SettledShieldedSegmentError::InvalidFormat("truncated u16 field".to_owned())
    })?;
    Ok(u16::from_be_bytes(bytes))
}

/// Decodes a big-endian `u32` from `slice`.
///
/// # Errors
///
/// Returns [`SettledShieldedSegmentError::InvalidFormat`] if `slice.len() != 4`.
pub fn read_u32_be(slice: &[u8]) -> Result<u32, SettledShieldedSegmentError> {
    let bytes: [u8; 4] = slice.try_into().map_err(|_| {
        SettledShieldedSegmentError::InvalidFormat("truncated u32 field".to_owned())
    })?;
    Ok(u32::from_be_bytes(bytes))
}

pub(crate) fn read_u64_be(slice: &[u8]) -> Result<u64, SettledShieldedSegmentError> {
    let bytes: [u8; 8] = slice.try_into().map_err(|_| {
        SettledShieldedSegmentError::InvalidFormat("truncated u64 field".to_owned())
    })?;
    Ok(u64::from_be_bytes(bytes))
}

/// Copies a 32-byte slice into an array.
///
/// # Errors
///
/// Returns [`SettledShieldedSegmentError::InvalidFormat`] if `slice.len() != 32`.
pub fn read_hash32(slice: &[u8]) -> Result<[u8; 32], SettledShieldedSegmentError> {
    slice.try_into().map_err(|_| {
        SettledShieldedSegmentError::InvalidFormat("truncated 32-byte hash field".to_owned())
    })
}
