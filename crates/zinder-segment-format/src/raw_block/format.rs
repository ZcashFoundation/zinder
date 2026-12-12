//! Binary framing, header, transaction slice table, and compact row-index definitions for `ZSBLKB01`.

use std::sync::atomic::{AtomicU8, Ordering};

use zinder_core::{BlockHeight, BlockId, Network, wire::encode_internal_block_hash};

use crate::ByteRange;

use super::{
    RawBlockCodec, RawBlockSegmentIdentity, SETTLED_RAW_BLOCK_SEGMENT_MAGIC,
    SETTLED_RAW_BLOCK_SEGMENT_MAX_BLOCK_BYTES, SettledRawBlockSegmentError,
};

/// Fixed byte length of the `ZSBLKB01` segment header (`128` bytes).
pub const HEADER_LEN: usize = 128;
/// Fixed byte length of each `Slab 0` length prefix (`4` bytes).
pub const FRAME_PREFIX_LEN: usize = 4;
/// `u32` form of [`FRAME_PREFIX_LEN`].
pub const FRAME_PREFIX_U32: u32 = 4;
/// Fixed byte length of one transaction slice record (`40` bytes).
pub const TX_SLICE_ENTRY_LEN: usize = 40;
/// Fixed byte length of one on-disk block row index record (`128` bytes).
pub const ROW_INDEX_ENTRY_LEN: usize = 128;
/// Fixed byte length of the trailing whole-segment SHA-256 digest (`32` bytes).
pub const TRAILER_LEN: usize = 32;
/// Maximum `Slab 0` span supported by `u32` slab offsets (`u32::MAX`).
pub const MAX_SLAB_BYTES: u64 = u32::MAX as u64;
/// Default sealed raw-block segment `Slab 0` byte cap (`256 MiB`) matching `PostgreSQL` `BYTEA` bounds.
pub const DEFAULT_MAX_SLAB_BYTES: u64 = 256 * 1024 * 1024;
/// Maximum contiguous blocks stored in one `ZSBLKB01` segment.
pub const MAX_SEGMENT_BLOCKS: u32 = 1_048_576;
/// Minimum possible `Slab 0` frame length (prefix + 1 payload byte).
pub const MIN_FRAME_BYTES: u64 = FRAME_PREFIX_LEN as u64 + 1;
/// Hard per-block transaction slice entry bound.
pub const MAX_TX_ENTRIES_PER_BLOCK: u64 = 262_144;
/// Hard per-segment transaction slice entry bound.
pub const MAX_SEGMENT_TX_ENTRIES: usize = 8_388_608;
/// Number of `128`-byte row index entries covered per portable SHA-256 page digest.
pub const ROW_INDEX_PAGE_ROWS: usize = 64;
/// Number of `40`-byte tx-table entries covered per portable SHA-256 page digest.
pub const TX_TABLE_PAGE_ENTRIES: usize = 256;
/// Staging/verification read batch size (`256 KiB`).
pub const STAGING_CHUNK: usize = 256 * 1024;
/// Default `Zstd` compression level applied to `ZSBLKB01` block frames.
pub const ZSTD_COMPRESSION_LEVEL: i32 = 3;
/// Worst-case `Zstd` compressed frame payload upper bound for one `16 MiB` block.
pub const MAX_COMPRESSED_PAYLOAD_BYTES: usize =
    SETTLED_RAW_BLOCK_SEGMENT_MAX_BLOCK_BYTES + 128 * 1024;

const _: () = assert!(FRAME_PREFIX_LEN == FRAME_PREFIX_U32 as usize);
const _: () = assert!(TX_SLICE_ENTRY_LEN == 40);
const _: () = assert!(ROW_INDEX_ENTRY_LEN == 128);
const _: () = assert!(std::mem::size_of::<CompactRawBlockRow>() == 20);

/// Sticky row validation state: unvalidated on read (`0`).
pub const VALIDATION_UNVALIDATED: u8 = 0;
/// Sticky row validation state: verified on read (`1`).
pub const VALIDATION_VALID: u8 = 1;
/// Sticky row validation state: integrity failure latched (`2`).
pub const VALIDATION_INVALID: u8 = 2;

/// Parameters for constructing a [`RawBlockSegmentHeader`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RawBlockSegmentHeaderFields {
    /// Numeric network identifier (`Network::id()`).
    pub network_tag: u32,
    /// Header segment flags (must be `0`).
    pub segment_flags: u16,
    /// Numeric compression codec identifier (`RawBlockCodec::id()`).
    pub codec_id: u16,
    /// First block height covered by the segment.
    pub start_height: u32,
    /// Contiguous block count covered by the segment.
    pub block_count: u32,
    /// Wire-order parent block hash before `start_height`.
    pub first_prev_hash_wire: [u8; 32],
    /// Wire-order hash of the last covered block.
    pub last_block_hash_wire: [u8; 32],
    /// Starting byte offset of `Slab 0` (`128`).
    pub slab_offset: u64,
    /// Starting byte offset of the flat `40`-byte transaction slice table.
    pub tx_table_offset: u64,
    /// Starting byte offset of the `128`-byte per-block row index table.
    pub row_index_offset: u64,
}

impl RawBlockSegmentHeaderFields {
    /// Encodes raw header fields into the `128`-byte `ZSBLKB01` layout without
    /// enforcing semantic invariants (useful for building forged-header test fixtures).
    #[must_use]
    pub fn encode(self) -> [u8; HEADER_LEN] {
        let mut header = [0_u8; HEADER_LEN];
        header[..8].copy_from_slice(SETTLED_RAW_BLOCK_SEGMENT_MAGIC);
        header[8..12].copy_from_slice(&self.network_tag.to_be_bytes());
        header[12..14].copy_from_slice(&self.segment_flags.to_be_bytes());
        header[14..16].copy_from_slice(&self.codec_id.to_be_bytes());
        header[16..20].copy_from_slice(&self.start_height.to_be_bytes());
        header[20..24].copy_from_slice(&self.block_count.to_be_bytes());
        header[24..56].copy_from_slice(&self.first_prev_hash_wire);
        header[56..88].copy_from_slice(&self.last_block_hash_wire);
        header[88..96].copy_from_slice(&self.slab_offset.to_be_bytes());
        header[96..104].copy_from_slice(&self.tx_table_offset.to_be_bytes());
        header[104..112].copy_from_slice(&self.row_index_offset.to_be_bytes());
        header
    }
}

/// Fixed 128-byte header of one `ZSBLKB01` segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RawBlockSegmentHeader {
    pub(crate) network_tag: u32,
    pub(crate) segment_flags: u16,
    pub(crate) codec_id: u16,
    pub(crate) start_height: u32,
    pub(crate) block_count: u32,
    pub(crate) first_prev_hash_wire: [u8; 32],
    pub(crate) last_block_hash_wire: [u8; 32],
    pub(crate) slab_offset: u64,
    pub(crate) tx_table_offset: u64,
    pub(crate) row_index_offset: u64,
}

impl RawBlockSegmentHeader {
    /// Builds and validates a [`RawBlockSegmentHeader`] from explicit fields.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] on unknown network,
    /// flags, codec, or inconsistent bounds/offsets.
    pub fn new(fields: RawBlockSegmentHeaderFields) -> Result<Self, SettledRawBlockSegmentError> {
        let header = Self {
            network_tag: fields.network_tag,
            segment_flags: fields.segment_flags,
            codec_id: fields.codec_id,
            start_height: fields.start_height,
            block_count: fields.block_count,
            first_prev_hash_wire: fields.first_prev_hash_wire,
            last_block_hash_wire: fields.last_block_hash_wire,
            slab_offset: fields.slab_offset,
            tx_table_offset: fields.tx_table_offset,
            row_index_offset: fields.row_index_offset,
        };
        validate_header_fields(&header)?;
        Ok(header)
    }

    /// Decodes a `128`-byte `ZSBLKB01` header and validates it against
    /// `expected` and `total_len`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] if magic, flags, reserved bytes,
    /// codec, bounds, identity pins, or total length disagree.
    pub fn decode(
        bytes: &[u8; HEADER_LEN],
        expected: &RawBlockSegmentIdentity,
        total_len: u64,
    ) -> Result<Self, SettledRawBlockSegmentError> {
        let header = Self::decode_unchecked(bytes)?;
        header.matches_identity(expected, total_len)?;
        Ok(header)
    }

    /// Encodes this header into its canonical big-endian `128`-byte layout.
    #[must_use]
    pub fn encode(self) -> [u8; HEADER_LEN] {
        RawBlockSegmentHeaderFields {
            network_tag: self.network_tag,
            segment_flags: self.segment_flags,
            codec_id: self.codec_id,
            start_height: self.start_height,
            block_count: self.block_count,
            first_prev_hash_wire: self.first_prev_hash_wire,
            last_block_hash_wire: self.last_block_hash_wire,
            slab_offset: self.slab_offset,
            tx_table_offset: self.tx_table_offset,
            row_index_offset: self.row_index_offset,
        }
        .encode()
    }

    /// Decodes a `128`-byte `ZSBLKB01` header and validates structural invariants
    /// without checking against an external identity pin.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] on magic, flags,
    /// reserved bytes, codec, bounds, or layout violations.
    pub fn decode_unchecked(bytes: &[u8; HEADER_LEN]) -> Result<Self, SettledRawBlockSegmentError> {
        if &bytes[..8] != SETTLED_RAW_BLOCK_SEGMENT_MAGIC {
            return Err(SettledRawBlockSegmentError::InvalidFormat(
                "raw block segment magic mismatch".to_owned(),
            ));
        }
        if bytes[112..HEADER_LEN].iter().any(|byte| *byte != 0) {
            return Err(SettledRawBlockSegmentError::InvalidFormat(
                "raw block segment header reserved bytes are non-zero".to_owned(),
            ));
        }
        let header = Self {
            network_tag: read_u32_be(&bytes[8..12])?,
            segment_flags: read_u16_be(&bytes[12..14])?,
            codec_id: read_u16_be(&bytes[14..16])?,
            start_height: read_u32_be(&bytes[16..20])?,
            block_count: read_u32_be(&bytes[20..24])?,
            first_prev_hash_wire: read_hash32(&bytes[24..56])?,
            last_block_hash_wire: read_hash32(&bytes[56..88])?,
            slab_offset: read_u64_be(&bytes[88..96])?,
            tx_table_offset: read_u64_be(&bytes[96..104])?,
            row_index_offset: read_u64_be(&bytes[104..112])?,
        };
        validate_header_fields(&header)?;
        Ok(header)
    }

    /// Returns the compression codec declared in this segment header.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] if `codec_id` is unsupported.
    pub fn codec(self) -> Result<RawBlockCodec, SettledRawBlockSegmentError> {
        RawBlockCodec::from_id(self.codec_id).ok_or_else(|| {
            SettledRawBlockSegmentError::InvalidFormat(format!(
                "unsupported raw block segment codec_id {}",
                self.codec_id
            ))
        })
    }

    /// Returns the numeric network tag recorded in this header.
    #[must_use]
    pub const fn network_tag(self) -> u32 {
        self.network_tag
    }

    /// Returns the raw segment flag bits recorded in this header.
    #[must_use]
    pub const fn segment_flags(self) -> u16 {
        self.segment_flags
    }

    /// Returns the first block height covered by this segment.
    #[must_use]
    pub const fn start_height(self) -> BlockHeight {
        BlockHeight::new(self.start_height)
    }

    /// Returns the number of contiguous blocks stored in this segment.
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

    /// Returns the starting byte offset of `Slab 0`.
    #[must_use]
    pub const fn slab_offset(self) -> u64 {
        self.slab_offset
    }

    /// Returns the starting byte offset of the flat `40`-byte transaction slice table.
    #[must_use]
    pub const fn tx_table_offset(self) -> u64 {
        self.tx_table_offset
    }

    /// Returns the starting byte offset of the `128`-byte per-block row index.
    #[must_use]
    pub const fn row_index_offset(self) -> u64 {
        self.row_index_offset
    }

    /// Returns the total segment byte length implied by `row_index_offset` and `block_count`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] on arithmetic overflow.
    pub fn total_len(self) -> Result<u64, SettledRawBlockSegmentError> {
        expected_total_file_len(self.row_index_offset, self.block_count)
    }

    /// Returns the byte length of `Slab 0`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] if offsets precede
    /// or exceed the 32-bit slab offset space.
    pub fn slab_len(self) -> Result<u32, SettledRawBlockSegmentError> {
        let len = self
            .tx_table_offset
            .checked_sub(self.slab_offset)
            .ok_or_else(|| {
                SettledRawBlockSegmentError::InvalidFormat(
                    "raw block segment tx table precedes slab".to_owned(),
                )
            })?;
        u32::try_from(len).map_err(|_| {
            SettledRawBlockSegmentError::InvalidFormat(
                "raw block segment slab exceeds u32 offset space".to_owned(),
            )
        })
    }

    /// Returns the total transaction slice count recorded in the tx table.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] on misaligned or
    /// oversized transaction slice tables.
    pub fn tx_entry_count(self) -> Result<usize, SettledRawBlockSegmentError> {
        let byte_len = self
            .row_index_offset
            .checked_sub(self.tx_table_offset)
            .ok_or_else(|| {
                SettledRawBlockSegmentError::InvalidFormat(
                    "raw block segment row index precedes tx table".to_owned(),
                )
            })?;
        let stride = TX_SLICE_ENTRY_LEN as u64;
        if !byte_len.is_multiple_of(stride) {
            return Err(SettledRawBlockSegmentError::InvalidFormat(
                "raw block segment tx table length is not a multiple of entry size".to_owned(),
            ));
        }
        let count_u64 = byte_len / stride;
        let max_entries = max_tx_entries_for_blocks(self.block_count);
        if count_u64 > max_entries as u64 {
            return Err(SettledRawBlockSegmentError::InvalidFormat(format!(
                "raw block segment tx table count {count_u64} exceeds maximum {max_entries}"
            )));
        }
        let _ = u32::try_from(count_u64).map_err(|_| {
            SettledRawBlockSegmentError::InvalidFormat(
                "raw block segment tx table exceeds u32 entry count".to_owned(),
            )
        })?;
        usize::try_from(count_u64).map_err(|_| {
            SettledRawBlockSegmentError::InvalidFormat(
                "raw block segment tx table exceeds usize".to_owned(),
            )
        })
    }

    /// Returns the single contiguous [`ByteRange`] spanning the tx slice table,
    /// row index, and trailing SHA-256 digest for `O(index)` cold admission.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] if index or
    /// trailer byte spans overflow.
    pub fn index_and_trailer_range(self) -> Result<ByteRange, SettledRawBlockSegmentError> {
        let total_len = expected_total_file_len(self.row_index_offset, self.block_count)?;
        let span = total_len.checked_sub(self.tx_table_offset).ok_or_else(|| {
            SettledRawBlockSegmentError::InvalidFormat(
                "raw block segment total length precedes tx_table_offset".to_owned(),
            )
        })?;
        let span_usize = usize::try_from(span).map_err(|_| {
            SettledRawBlockSegmentError::InvalidFormat(
                "raw block segment index and trailer range exceeds usize".to_owned(),
            )
        })?;
        Ok(ByteRange::new(self.tx_table_offset, span_usize))
    }

    /// Returns the trailing `32`-byte SHA-256 trailer [`ByteRange`].
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] on size overflow.
    pub fn trailer_range(self) -> Result<ByteRange, SettledRawBlockSegmentError> {
        let total_len = expected_total_file_len(self.row_index_offset, self.block_count)?;
        let trailer_offset = total_len.checked_sub(TRAILER_LEN as u64).ok_or_else(|| {
            SettledRawBlockSegmentError::InvalidFormat(
                "raw block segment total length precedes trailer".to_owned(),
            )
        })?;
        Ok(ByteRange::new(trailer_offset, TRAILER_LEN))
    }

    pub(crate) fn matches_identity(
        self,
        expected: &RawBlockSegmentIdentity,
        file_len: u64,
    ) -> Result<(), SettledRawBlockSegmentError> {
        let expected_count = expected.block_count()?;
        if self.network_tag != expected.network.id()
            || self.codec_id != expected.codec.id()
            || self.start_height != expected.start_height.value()
            || self.block_count != expected_count
            || self.last_block_hash_wire != encode_internal_block_hash(expected.end_block.hash)
        {
            return Err(SettledRawBlockSegmentError::InvalidFormat(
                "raw block segment header does not match expected identity".to_owned(),
            ));
        }
        let expected_file_len = expected_total_file_len(self.row_index_offset, expected_count)?;
        if file_len != expected_file_len {
            return Err(SettledRawBlockSegmentError::InvalidFormat(
                "raw block segment file length does not match header and block count".to_owned(),
            ));
        }
        Ok(())
    }
}

fn validate_header_fields(
    header: &RawBlockSegmentHeader,
) -> Result<(), SettledRawBlockSegmentError> {
    if Network::from_id(header.network_tag).is_none() {
        return Err(SettledRawBlockSegmentError::InvalidFormat(format!(
            "unknown network tag {}",
            header.network_tag
        )));
    }
    if header.segment_flags != 0 {
        return Err(SettledRawBlockSegmentError::InvalidFormat(format!(
            "unsupported raw block segment flags {:#06x}",
            header.segment_flags
        )));
    }
    header.codec()?;
    if header.block_count == 0 || header.block_count > MAX_SEGMENT_BLOCKS {
        return Err(SettledRawBlockSegmentError::InvalidFormat(format!(
            "raw block segment block count {} is out of bounds (1..={MAX_SEGMENT_BLOCKS})",
            header.block_count
        )));
    }
    if header.slab_offset != HEADER_LEN as u64 {
        return Err(SettledRawBlockSegmentError::InvalidFormat(
            "raw block segment slab must start immediately after header".to_owned(),
        ));
    }
    let slab_len = header.slab_len()?;
    let block_count_u64 = u64::from(header.block_count);
    let min_slab_len = block_count_u64.saturating_mul(MIN_FRAME_BYTES);
    if u64::from(slab_len) < min_slab_len {
        return Err(SettledRawBlockSegmentError::InvalidFormat(format!(
            "raw block segment slab length {slab_len} is smaller than minimum {min_slab_len}"
        )));
    }
    header.tx_entry_count()?;
    expected_total_file_len(header.row_index_offset, header.block_count)?;
    Ok(())
}

pub(crate) fn expected_total_file_len(
    row_index_offset: u64,
    block_count: u32,
) -> Result<u64, SettledRawBlockSegmentError> {
    let index_bytes = u64::from(block_count)
        .checked_mul(ROW_INDEX_ENTRY_LEN as u64)
        .ok_or_else(|| {
            SettledRawBlockSegmentError::InvalidFormat("segment index size overflow".to_owned())
        })?;
    row_index_offset
        .checked_add(index_bytes)
        .and_then(|trailer_offset| trailer_offset.checked_add(TRAILER_LEN as u64))
        .ok_or_else(|| {
            SettledRawBlockSegmentError::InvalidFormat("segment total length overflow".to_owned())
        })
}

/// Computes the capped per-segment transaction slice table entry limit for `block_count`.
#[must_use]
pub fn max_tx_entries_for_blocks(block_count: u32) -> usize {
    let block_count_u64 = u64::from(block_count);
    let scaled = block_count_u64.saturating_mul(MAX_TX_ENTRIES_PER_BLOCK);
    let bounded = scaled.min(MAX_SEGMENT_TX_ENTRIES as u64);
    usize::try_from(bounded).unwrap_or(MAX_SEGMENT_TX_ENTRIES)
}

/// Decoded 40-byte transaction slice record in the flat transaction table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TxSliceEntry {
    /// Zero-based byte offset inside the uncompressed block.
    pub offset: u32,
    /// Serialized transaction byte length.
    pub len: u32,
    /// SHA-256 digest of the serialized transaction bytes.
    pub sha256: [u8; 32],
}

impl TxSliceEntry {
    /// Encodes this record into its canonical `40`-byte big-endian layout.
    #[must_use]
    pub fn encode(self) -> [u8; TX_SLICE_ENTRY_LEN] {
        let mut encoded = [0_u8; TX_SLICE_ENTRY_LEN];
        encoded[..4].copy_from_slice(&self.offset.to_be_bytes());
        encoded[4..8].copy_from_slice(&self.len.to_be_bytes());
        encoded[8..40].copy_from_slice(&self.sha256);
        encoded
    }

    /// Decodes a `40`-byte big-endian transaction slice entry.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] on truncated input.
    pub fn decode(raw: &[u8; TX_SLICE_ENTRY_LEN]) -> Result<Self, SettledRawBlockSegmentError> {
        Ok(Self {
            offset: read_u32_be(&raw[..4])?,
            len: read_u32_be(&raw[4..8])?,
            sha256: read_hash32(&raw[8..40])?,
        })
    }
}

/// Decoded 128-byte on-disk row index record for one block.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodedRowIndexEntry {
    /// Wire-order block hash.
    pub block_hash_wire: [u8; 32],
    /// SHA-256 digest of the stored `Slab 0` payload (excluding 4-byte length prefix).
    pub payload_sha256: [u8; 32],
    /// SHA-256 digest of the uncompressed consensus block bytes.
    pub uncompressed_sha256: [u8; 32],
    /// Byte offset of the block's `Slab 0` frame relative to `slab_offset`.
    pub slab_rel_offset: u32,
    /// Uncompressed consensus block byte length.
    pub uncompressed_len: u32,
    /// Starting index inside the flat transaction slice table.
    pub tx_start_index: u32,
    /// Number of transactions inside this block.
    pub tx_count: u32,
}

impl DecodedRowIndexEntry {
    /// Encodes this record into its canonical `128`-byte big-endian layout.
    #[must_use]
    pub fn encode(self) -> [u8; ROW_INDEX_ENTRY_LEN] {
        let mut encoded = [0_u8; ROW_INDEX_ENTRY_LEN];
        encoded[..32].copy_from_slice(&self.block_hash_wire);
        encoded[32..64].copy_from_slice(&self.payload_sha256);
        encoded[64..96].copy_from_slice(&self.uncompressed_sha256);
        encoded[96..100].copy_from_slice(&self.slab_rel_offset.to_be_bytes());
        encoded[100..104].copy_from_slice(&self.uncompressed_len.to_be_bytes());
        encoded[104..108].copy_from_slice(&self.tx_start_index.to_be_bytes());
        encoded[108..112].copy_from_slice(&self.tx_count.to_be_bytes());
        encoded
    }

    /// Decodes a `128`-byte big-endian row index entry and checks reserved zero padding.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] on non-zero reserved bytes.
    pub fn decode(raw: &[u8; ROW_INDEX_ENTRY_LEN]) -> Result<Self, SettledRawBlockSegmentError> {
        if raw[112..ROW_INDEX_ENTRY_LEN] != [0_u8; 16] {
            return Err(SettledRawBlockSegmentError::InvalidFormat(
                "row index entry reserved bytes are non-zero".to_owned(),
            ));
        }
        Ok(Self {
            block_hash_wire: read_hash32(&raw[..32])?,
            payload_sha256: read_hash32(&raw[32..64])?,
            uncompressed_sha256: read_hash32(&raw[64..96])?,
            slab_rel_offset: read_u32_be(&raw[96..100])?,
            uncompressed_len: read_u32_be(&raw[100..104])?,
            tx_start_index: read_u32_be(&raw[104..108])?,
            tx_count: read_u32_be(&raw[108..112])?,
        })
    }
}

/// Compact `20`-byte in-memory per-block descriptor retained by
/// [`super::SettledRawBlockSegmentIndex`].
#[derive(Debug)]
pub struct CompactRawBlockRow {
    /// Byte offset of the block's `Slab 0` frame relative to `slab_offset`.
    pub slab_rel_offset: u32,
    /// Uncompressed consensus block byte length.
    pub uncompressed_len: u32,
    /// Starting index inside the flat transaction slice table.
    pub tx_start_index: u32,
    /// Number of transactions inside this block.
    pub tx_count: u32,
    /// Sticky atomic validation state (`VALIDATION_*`).
    pub validation_state: AtomicU8,
}

impl CompactRawBlockRow {
    /// Constructs an unvalidated [`CompactRawBlockRow`] from a decoded row index entry.
    #[must_use]
    pub const fn from_entry(entry: &DecodedRowIndexEntry) -> Self {
        Self {
            slab_rel_offset: entry.slab_rel_offset,
            uncompressed_len: entry.uncompressed_len,
            tx_start_index: entry.tx_start_index,
            tx_count: entry.tx_count,
            validation_state: AtomicU8::new(VALIDATION_UNVALIDATED),
        }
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

/// Returns the maximum stored `Slab 0` payload length permitted for `codec`.
#[must_use]
pub const fn max_stored_payload_bytes(codec: RawBlockCodec) -> usize {
    match codec {
        RawBlockCodec::None => SETTLED_RAW_BLOCK_SEGMENT_MAX_BLOCK_BYTES,
        RawBlockCodec::Zstd => MAX_COMPRESSED_PAYLOAD_BYTES,
    }
}

/// Encodes a `4`-byte big-endian `Slab 0` frame length prefix for `codec`.
///
/// # Errors
///
/// Returns [`SettledRawBlockSegmentError::InvalidFormat`] if `payload_len` is `0`
/// or exceeds [`max_stored_payload_bytes`].
pub fn encode_frame_prefix(
    payload_len: usize,
    codec: RawBlockCodec,
) -> Result<[u8; FRAME_PREFIX_LEN], SettledRawBlockSegmentError> {
    let max_bytes = max_stored_payload_bytes(codec);
    if payload_len == 0 || payload_len > max_bytes {
        return Err(SettledRawBlockSegmentError::InvalidFormat(format!(
            "raw block frame payload length {payload_len} out of bounds"
        )));
    }
    let len_u32 = u32::try_from(payload_len).map_err(|_| {
        SettledRawBlockSegmentError::InvalidFormat("raw block frame length overflow".to_owned())
    })?;
    Ok(len_u32.to_be_bytes())
}

/// Decodes and validates a `4`-byte big-endian `Slab 0` frame length prefix for `codec`.
///
/// # Errors
///
/// Returns [`SettledRawBlockSegmentError::InvalidFormat`] on truncated prefix or
/// out-of-bounds payload length.
pub fn decode_frame_prefix(
    raw: &[u8],
    codec: RawBlockCodec,
) -> Result<usize, SettledRawBlockSegmentError> {
    let prefix: [u8; FRAME_PREFIX_LEN] = raw
        .get(..FRAME_PREFIX_LEN)
        .and_then(|slice| slice.try_into().ok())
        .ok_or_else(|| {
            SettledRawBlockSegmentError::InvalidFormat(
                "short raw block segment frame prefix".to_owned(),
            )
        })?;
    let payload_len = usize::try_from(u32::from_be_bytes(prefix)).map_err(|_| {
        SettledRawBlockSegmentError::InvalidFormat(
            "raw block frame length exceeds address space".to_owned(),
        )
    })?;
    let max_bytes = max_stored_payload_bytes(codec);
    if payload_len == 0 || payload_len > max_bytes {
        return Err(SettledRawBlockSegmentError::InvalidFormat(format!(
            "raw block frame payload length {payload_len} out of bounds"
        )));
    }
    Ok(payload_len)
}

/// Validates that `block` contiguously extends `prior` inside `expected`.
///
/// # Errors
///
/// Returns [`SettledRawBlockSegmentError::ChainLinkage`] on non-contiguous heights
/// or mismatched terminal block hash.
pub fn check_contiguous_block(
    expected: &RawBlockSegmentIdentity,
    block: BlockId,
    prior: Option<BlockId>,
) -> Result<(), SettledRawBlockSegmentError> {
    let expected_height = prior.map_or(Some(expected.start_height), |prev| prev.height.next());
    if expected_height != Some(block.height)
        || block.height > expected.end_block.height
        || (block.height == expected.end_block.height && block != expected.end_block)
    {
        return Err(SettledRawBlockSegmentError::ChainLinkage(format!(
            "block {} ({:?}) does not extend segment [{}, {}]",
            block.height.value(),
            block.hash,
            expected.start_height.value(),
            expected.end_block.height.value()
        )));
    }
    Ok(())
}

/// Returns `(slab_rel_offset, frame_len)` for segment-local `row_idx`.
///
/// # Errors
///
/// Returns [`SettledRawBlockSegmentError::InvalidFormat`] on out-of-bounds
/// `row_idx`, non-ascending slab offsets, or a frame shorter than the 4-byte prefix.
pub fn compact_frame_span(
    rows: &[CompactRawBlockRow],
    slab_len: u32,
    row_idx: usize,
) -> Result<(u32, u32), SettledRawBlockSegmentError> {
    let start = rows
        .get(row_idx)
        .map(|row| row.slab_rel_offset)
        .ok_or_else(|| {
            SettledRawBlockSegmentError::InvalidFormat("row index out of bounds".to_owned())
        })?;
    let end = rows
        .get(row_idx + 1)
        .map_or(slab_len, |next| next.slab_rel_offset);
    let len = end.checked_sub(start).ok_or_else(|| {
        SettledRawBlockSegmentError::InvalidFormat("non-ascending slab offsets".to_owned())
    })?;
    if len <= FRAME_PREFIX_U32 {
        return Err(SettledRawBlockSegmentError::InvalidFormat(
            "raw block segment frame is shorter than prefix".to_owned(),
        ));
    }
    Ok((start, len))
}

pub(crate) fn read_u16_be(slice: &[u8]) -> Result<u16, SettledRawBlockSegmentError> {
    let bytes: [u8; 2] = slice.try_into().map_err(|_| {
        SettledRawBlockSegmentError::InvalidFormat("truncated u16 field".to_owned())
    })?;
    Ok(u16::from_be_bytes(bytes))
}

pub(crate) fn read_u32_be(slice: &[u8]) -> Result<u32, SettledRawBlockSegmentError> {
    let bytes: [u8; 4] = slice.try_into().map_err(|_| {
        SettledRawBlockSegmentError::InvalidFormat("truncated u32 field".to_owned())
    })?;
    Ok(u32::from_be_bytes(bytes))
}

pub(crate) fn read_u64_be(slice: &[u8]) -> Result<u64, SettledRawBlockSegmentError> {
    let bytes: [u8; 8] = slice.try_into().map_err(|_| {
        SettledRawBlockSegmentError::InvalidFormat("truncated u64 field".to_owned())
    })?;
    Ok(u64::from_be_bytes(bytes))
}

pub(crate) fn read_hash32(slice: &[u8]) -> Result<[u8; 32], SettledRawBlockSegmentError> {
    slice.try_into().map_err(|_| {
        SettledRawBlockSegmentError::InvalidFormat("truncated 32-byte hash field".to_owned())
    })
}
