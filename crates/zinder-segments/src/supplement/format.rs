//! Binary framing, header, chunk index, and compact row-index definitions for `ZSTSUP01`.

use std::sync::atomic::{AtomicU8, Ordering};

use zinder_core::{BlockHeight, BlockId, Network, wire::encode_internal_block_hash};

use crate::ByteRange;

use super::{
    SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS, SETTLED_SUPPLEMENT_SEGMENT_MAGIC,
    SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES, SettledSupplementSegmentError,
    SupplementCompressionCodec, SupplementSegmentIdentity,
};

/// Fixed byte length of the `ZSTSUP01` segment header (`128` bytes).
pub const HEADER_LEN: usize = 128;
/// Fixed byte length of one on-disk chunk index record (`48` bytes).
pub const CHUNK_INDEX_ENTRY_LEN: usize = 48;
/// Fixed byte length of one on-disk row index record (`80` bytes).
pub const ROW_INDEX_ENTRY_LEN: usize = 80;
/// Fixed byte length of the trailing whole-segment SHA-256 digest (`32` bytes).
pub const TRAILER_LEN: usize = 32;
/// Staging/verification chunk read size (`256 KiB`).
pub const STAGING_CHUNK: usize = 256 * 1024;
/// Default `Zstd` compression level applied to `ZSTSUP01` chunk payloads.
pub const ZSTD_COMPRESSION_LEVEL: i32 = 3;
/// Number of `80`-byte row index entries covered by each portable SHA-256 page digest.
pub const INDEX_PAGE_ROWS: usize = 64;

/// Default sealed supplement segment byte cap (`256 MiB`) matching `PostgreSQL` `BYTEA` bounds.
pub const DEFAULT_MAX_BYTES: u64 = 256 * 1024 * 1024;

pub(crate) const ROW_FLAG_HAS_TRANSPARENT: u8 = 0x01;
pub(crate) const ROW_FLAG_HAS_CANONICAL_METADATA: u8 = 0x02;
pub(crate) const ROW_FLAG_HAS_WIDE_FEE: u8 = 0x04;
pub(crate) const ROW_FLAG_HAS_PQ_TRANSPARENT: u8 = 0x08;
pub(crate) const ROW_KNOWN_FLAGS: u8 = ROW_FLAG_HAS_TRANSPARENT
    | ROW_FLAG_HAS_CANONICAL_METADATA
    | ROW_FLAG_HAS_WIDE_FEE
    | ROW_FLAG_HAS_PQ_TRANSPARENT;

/// Sticky chunk/row validation state: unvalidated on read (`0`).
pub const VALIDATION_UNVALIDATED: u8 = 0;
/// Sticky chunk/row validation state: verified on read (`1`).
pub const VALIDATION_VALID: u8 = 1;
/// Sticky chunk/row validation state: integrity failure latched (`2`).
pub const VALIDATION_INVALID: u8 = 2;

const VALIDATION_SHIFT: u8 = 6;
const VALIDATION_MASK: u8 = 0b11 << VALIDATION_SHIFT;

const MAX_BLOCK_BYTES_U32: u32 = 16 * 1024 * 1024;
const _: () = assert!(
    (SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS as u64) * (MAX_BLOCK_BYTES_U32 as u64) <= u32::MAX as u64
);
const _: () = assert!(
    (SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS as u64) * (MAX_BLOCK_BYTES_U32 as u64)
        + (((SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS as u64) * (MAX_BLOCK_BYTES_U32 as u64)) >> 8)
        <= u32::MAX as u64
);
const _: () = assert!(MAX_BLOCK_BYTES_U32 as usize == SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES);
const _: () = assert!(std::mem::size_of::<CompactSupplementRow>() == 1);
const _: () = assert!(std::mem::size_of::<IndexedChunk>() <= 56);
const _: () = assert!((ROW_KNOWN_FLAGS & VALIDATION_MASK) == 0);

/// Parameters for constructing a [`SupplementSegmentHeader`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SupplementSegmentHeaderFields {
    /// Numeric network identifier (`Network::id()`).
    pub network_tag: u32,
    /// Schema revision of paired `CompactBlock` artifacts.
    pub artifact_schema_version: u16,
    /// Header segment flags (must be `0`).
    pub segment_flags: u16,
    /// Numeric compression codec identifier.
    pub codec_id: u16,
    /// Number of contiguous blocks per chunk (`1..=255`).
    pub chunk_blocks: u16,
    /// First block height covered by the segment.
    pub start_height: u32,
    /// Contiguous block count covered by the segment.
    pub block_count: u32,
    /// Wire-order parent hash before `start_height`.
    pub first_prev_hash_wire: [u8; 32],
    /// Wire-order hash of the last covered block.
    pub last_block_hash_wire: [u8; 32],
    /// Starting byte offset of the compressed chunk payload region (`128`).
    pub data_offset: u64,
    /// Starting byte offset of the `48`-byte chunk index table.
    pub chunk_index_offset: u64,
    /// Starting byte offset of the `80`-byte per-block row index table.
    pub row_index_offset: u64,
}

impl SupplementSegmentHeaderFields {
    /// Encodes raw header fields into the `128`-byte `ZSTSUP01` layout without
    /// enforcing semantic invariants.
    #[must_use]
    pub fn encode(self) -> [u8; HEADER_LEN] {
        let mut header = [0_u8; HEADER_LEN];
        header[..8].copy_from_slice(SETTLED_SUPPLEMENT_SEGMENT_MAGIC);
        header[8..12].copy_from_slice(&self.network_tag.to_be_bytes());
        header[12..14].copy_from_slice(&self.artifact_schema_version.to_be_bytes());
        header[14..16].copy_from_slice(&self.segment_flags.to_be_bytes());
        header[16..18].copy_from_slice(&self.codec_id.to_be_bytes());
        header[18..20].copy_from_slice(&self.chunk_blocks.to_be_bytes());
        header[20..24].copy_from_slice(&self.start_height.to_be_bytes());
        header[24..28].copy_from_slice(&self.block_count.to_be_bytes());
        header[28..60].copy_from_slice(&self.first_prev_hash_wire);
        header[60..92].copy_from_slice(&self.last_block_hash_wire);
        header[92..100].copy_from_slice(&self.data_offset.to_be_bytes());
        header[100..108].copy_from_slice(&self.chunk_index_offset.to_be_bytes());
        header[108..116].copy_from_slice(&self.row_index_offset.to_be_bytes());
        header
    }
}

/// Fixed `128`-byte header of one `ZSTSUP01` segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SupplementSegmentHeader {
    pub(crate) network_tag: u32,
    pub(crate) artifact_schema_version: u16,
    pub(crate) segment_flags: u16,
    pub(crate) codec_id: u16,
    pub(crate) chunk_blocks: u16,
    pub(crate) start_height: u32,
    pub(crate) block_count: u32,
    pub(crate) first_prev_hash_wire: [u8; 32],
    pub(crate) last_block_hash_wire: [u8; 32],
    pub(crate) data_offset: u64,
    pub(crate) chunk_index_offset: u64,
    pub(crate) row_index_offset: u64,
}

impl SupplementSegmentHeader {
    /// Builds and validates a [`SupplementSegmentHeader`] from explicit fields.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if network, flags, codec, chunk
    /// bounds, or offsets fail structural validation.
    pub fn new(
        fields: SupplementSegmentHeaderFields,
    ) -> Result<Self, SettledSupplementSegmentError> {
        let header = Self {
            network_tag: fields.network_tag,
            artifact_schema_version: fields.artifact_schema_version,
            segment_flags: fields.segment_flags,
            codec_id: fields.codec_id,
            chunk_blocks: fields.chunk_blocks,
            start_height: fields.start_height,
            block_count: fields.block_count,
            first_prev_hash_wire: fields.first_prev_hash_wire,
            last_block_hash_wire: fields.last_block_hash_wire,
            data_offset: fields.data_offset,
            chunk_index_offset: fields.chunk_index_offset,
            row_index_offset: fields.row_index_offset,
        };
        validate_header_fields(&header)?;
        Ok(header)
    }

    /// Decodes a `128`-byte `ZSTSUP01` header and verifies it against `expected`
    /// and `total_len`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if magic, reserved bytes,
    /// codec, bounds, identity pins, or total byte length fail validation.
    pub fn decode(
        bytes: &[u8; HEADER_LEN],
        expected: &SupplementSegmentIdentity,
        total_len: u64,
    ) -> Result<Self, SettledSupplementSegmentError> {
        let header = Self::decode_unchecked(bytes)?;
        header.matches_identity(expected, total_len)?;
        Ok(header)
    }

    /// Encodes this header into its canonical big-endian `128`-byte layout.
    #[must_use]
    pub fn encode(self) -> [u8; HEADER_LEN] {
        SupplementSegmentHeaderFields {
            network_tag: self.network_tag,
            artifact_schema_version: self.artifact_schema_version,
            segment_flags: self.segment_flags,
            codec_id: self.codec_id,
            chunk_blocks: self.chunk_blocks,
            start_height: self.start_height,
            block_count: self.block_count,
            first_prev_hash_wire: self.first_prev_hash_wire,
            last_block_hash_wire: self.last_block_hash_wire,
            data_offset: self.data_offset,
            chunk_index_offset: self.chunk_index_offset,
            row_index_offset: self.row_index_offset,
        }
        .encode()
    }

    /// Decodes a `128`-byte `ZSTSUP01` header and validates structural invariants
    /// without comparing against an external identity pin.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if magic, reserved bytes,
    /// codec, bounds, or offsets are invalid.
    pub fn decode_unchecked(
        bytes: &[u8; HEADER_LEN],
    ) -> Result<Self, SettledSupplementSegmentError> {
        if &bytes[..8] != SETTLED_SUPPLEMENT_SEGMENT_MAGIC {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement segment magic mismatch".to_owned(),
            ));
        }
        if bytes[116..HEADER_LEN].iter().any(|byte| *byte != 0) {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement segment header reserved bytes are non-zero".to_owned(),
            ));
        }
        let header = Self {
            network_tag: read_u32_be(&bytes[8..12])?,
            artifact_schema_version: read_u16_be(&bytes[12..14])?,
            segment_flags: read_u16_be(&bytes[14..16])?,
            codec_id: read_u16_be(&bytes[16..18])?,
            chunk_blocks: read_u16_be(&bytes[18..20])?,
            start_height: read_u32_be(&bytes[20..24])?,
            block_count: read_u32_be(&bytes[24..28])?,
            first_prev_hash_wire: read_hash32(&bytes[28..60])?,
            last_block_hash_wire: read_hash32(&bytes[60..92])?,
            data_offset: read_u64_be(&bytes[92..100])?,
            chunk_index_offset: read_u64_be(&bytes[100..108])?,
            row_index_offset: read_u64_be(&bytes[108..116])?,
        };
        validate_header_fields(&header)?;
        Ok(header)
    }

    /// Returns the compression codec configured in the header.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidCodecId`] if unknown.
    pub fn codec(self) -> Result<SupplementCompressionCodec, SettledSupplementSegmentError> {
        SupplementCompressionCodec::from_id(self.codec_id)
    }

    /// Returns the number of compressed chunks expected by the header.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] if `chunk_blocks == 0`.
    pub fn chunk_count(self) -> Result<u32, SettledSupplementSegmentError> {
        if self.chunk_blocks == 0 {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement segment chunk_blocks must be positive".to_owned(),
            ));
        }
        Ok(self.block_count.div_ceil(u32::from(self.chunk_blocks)))
    }

    /// Returns the numeric network tag recorded in this header.
    #[must_use]
    pub const fn network_tag(self) -> u32 {
        self.network_tag
    }

    /// Returns the compact artifact schema revision recorded in this header.
    #[must_use]
    pub const fn artifact_schema_version(self) -> u16 {
        self.artifact_schema_version
    }

    /// Returns the raw segment flag bits recorded in this header.
    #[must_use]
    pub const fn segment_flags(self) -> u16 {
        self.segment_flags
    }

    /// Returns the first block height covered by the segment.
    #[must_use]
    pub const fn start_height(self) -> BlockHeight {
        BlockHeight::new(self.start_height)
    }

    /// Returns the number of blocks covered by the segment.
    #[must_use]
    pub const fn block_count(self) -> u32 {
        self.block_count
    }

    /// Returns the number of blocks grouped into each compressed chunk.
    #[must_use]
    pub const fn chunk_blocks(self) -> u16 {
        self.chunk_blocks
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

    /// Returns the starting byte offset of the compressed chunk payload region.
    #[must_use]
    pub const fn data_offset(self) -> u64 {
        self.data_offset
    }

    /// Returns the starting byte offset of the `48`-byte chunk index table.
    #[must_use]
    pub const fn chunk_index_offset(self) -> u64 {
        self.chunk_index_offset
    }

    /// Returns the starting byte offset of the `80`-byte per-block row index table.
    #[must_use]
    pub const fn row_index_offset(self) -> u64 {
        self.row_index_offset
    }

    /// Returns the total segment byte length implied by `row_index_offset` and `block_count`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] on arithmetic overflow.
    pub fn total_len(self) -> Result<u64, SettledSupplementSegmentError> {
        expected_total_file_len(self.row_index_offset, self.block_count)
    }

    /// Returns the byte length of the compressed chunk payload region.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] if the chunk
    /// index precedes the data region.
    pub fn data_len(self) -> Result<u64, SettledSupplementSegmentError> {
        self.chunk_index_offset
            .checked_sub(self.data_offset)
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat(
                    "supplement segment chunk index precedes data region".to_owned(),
                )
            })
    }

    /// Returns the exact single [`ByteRange`] spanning the chunk index, row
    /// index, and trailing `32`-byte SHA-256 trailer (`[chunk_index_offset .. total_len)`).
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] on arithmetic overflow.
    pub fn indexes_and_trailer_range(self) -> Result<ByteRange, SettledSupplementSegmentError> {
        let chunk_count = usize::try_from(self.chunk_count()?).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("chunk count exceeds usize".to_owned())
        })?;
        let row_count = usize::try_from(self.block_count).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("block count exceeds usize".to_owned())
        })?;
        let total_bytes = chunk_count
            .checked_mul(CHUNK_INDEX_ENTRY_LEN)
            .and_then(|chunks_len| {
                row_count
                    .checked_mul(ROW_INDEX_ENTRY_LEN)
                    .and_then(|rows_len| chunks_len.checked_add(rows_len))
            })
            .and_then(|idx_len| idx_len.checked_add(TRAILER_LEN))
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat(
                    "supplement indexes byte count overflow".to_owned(),
                )
            })?;
        Ok(ByteRange::new(self.chunk_index_offset, total_bytes))
    }

    /// Returns the exact [`ByteRange`] covering the trailing `32`-byte SHA-256 digest.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] on arithmetic overflow.
    pub fn trailer_range(self) -> Result<ByteRange, SettledSupplementSegmentError> {
        let total = self.total_len()?;
        let offset = total.checked_sub(TRAILER_LEN as u64).ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat(
                "supplement segment total length precedes trailer".to_owned(),
            )
        })?;
        Ok(ByteRange::new(offset, TRAILER_LEN))
    }

    pub(crate) fn matches_identity(
        self,
        expected: &SupplementSegmentIdentity,
        file_len: u64,
    ) -> Result<(), SettledSupplementSegmentError> {
        let expected_count = expected.block_count()?;
        if self.network_tag != expected.network.id()
            || self.artifact_schema_version != expected.artifact_schema_version
            || self.start_height != expected.start_height.value()
            || self.block_count != expected_count
            || self.last_block_hash_wire != encode_internal_block_hash(expected.end_block.hash)
        {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement segment header does not match expected identity".to_owned(),
            ));
        }
        let expected_file_len = expected_total_file_len(self.row_index_offset, expected_count)?;
        if file_len != expected_file_len {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement segment file length does not match header and block count".to_owned(),
            ));
        }
        Ok(())
    }
}

fn validate_header_fields(
    header: &SupplementSegmentHeader,
) -> Result<(), SettledSupplementSegmentError> {
    if Network::from_id(header.network_tag).is_none() {
        return Err(SettledSupplementSegmentError::InvalidFormat(format!(
            "unknown network tag {}",
            header.network_tag
        )));
    }
    if header.segment_flags != 0 {
        return Err(SettledSupplementSegmentError::InvalidFormat(format!(
            "unsupported supplement segment flags {:#06x}",
            header.segment_flags
        )));
    }
    header.codec()?;
    if header.chunk_blocks == 0 || header.chunk_blocks > SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS {
        return Err(SettledSupplementSegmentError::InvalidFormat(format!(
            "unsupported supplement chunk_blocks {}",
            header.chunk_blocks
        )));
    }
    if header.block_count == 0 {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "supplement segment block count must be positive".to_owned(),
        ));
    }
    if header.data_offset != HEADER_LEN as u64 {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "supplement segment data must start immediately after header".to_owned(),
        ));
    }
    header.data_len()?;
    let chunk_count = header.chunk_count()?;
    let chunk_index_bytes = u64::from(chunk_count)
        .checked_mul(CHUNK_INDEX_ENTRY_LEN as u64)
        .ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat("chunk index size overflow".to_owned())
        })?;
    let expected_row_offset = header
        .chunk_index_offset
        .checked_add(chunk_index_bytes)
        .ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat("row index offset overflow".to_owned())
        })?;
    if header.row_index_offset != expected_row_offset {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "supplement segment row index offset disagrees with chunk index size".to_owned(),
        ));
    }
    expected_total_file_len(header.row_index_offset, header.block_count)?;
    Ok(())
}

pub(crate) fn expected_total_file_len(
    row_index_offset: u64,
    block_count: u32,
) -> Result<u64, SettledSupplementSegmentError> {
    let row_index_bytes = u64::from(block_count)
        .checked_mul(ROW_INDEX_ENTRY_LEN as u64)
        .ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat("row index size overflow".to_owned())
        })?;
    row_index_offset
        .checked_add(row_index_bytes)
        .and_then(|trailer_offset| trailer_offset.checked_add(TRAILER_LEN as u64))
        .ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat(
                "supplement segment total length overflow".to_owned(),
            )
        })
}

/// Returns the hard uncompressed byte ceiling for one `ZSTSUP01` chunk of `chunk_blocks` blocks.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError::InvalidFormat`] if `chunk_blocks` is invalid.
pub fn max_chunk_bytes(chunk_blocks: u16) -> Result<u32, SettledSupplementSegmentError> {
    if chunk_blocks == 0 || chunk_blocks > SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS {
        return Err(SettledSupplementSegmentError::InvalidFormat(format!(
            "unsupported supplement chunk_blocks {chunk_blocks}"
        )));
    }
    u32::from(chunk_blocks)
        .checked_mul(MAX_BLOCK_BYTES_U32)
        .ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat("chunk byte limit overflow".to_owned())
        })
}

/// Returns the hard compressed byte ceiling for one `ZSTSUP01` chunk under `codec`.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError::InvalidFormat`] on invalid bounds or overflow.
pub fn max_compressed_chunk_bytes(
    chunk_blocks: u16,
    codec: SupplementCompressionCodec,
) -> Result<u32, SettledSupplementSegmentError> {
    let uncompressed_limit = max_chunk_bytes(chunk_blocks)?;
    match codec {
        SupplementCompressionCodec::None => Ok(uncompressed_limit),
        // Matches libzstd `ZSTD_COMPRESSBOUND(src_size)` for all `src_size >= 128 KiB`.
        SupplementCompressionCodec::Zstd => uncompressed_limit
            .checked_add(uncompressed_limit >> 8)
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat(
                    "compressed chunk byte limit overflow".to_owned(),
                )
            }),
    }
}

/// Decoded `48`-byte on-disk chunk index record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodedChunkIndexEntry {
    /// Starting byte offset relative to `data_offset`.
    pub data_rel_offset: u64,
    /// Stored chunk payload byte length.
    pub compressed_len: u32,
    /// Uncompressed chunk byte length.
    pub uncompressed_len: u32,
    /// SHA-256 digest of the stored chunk payload.
    pub chunk_sha256: [u8; 32],
}

impl DecodedChunkIndexEntry {
    /// Encodes this record into its canonical `48`-byte big-endian layout.
    #[must_use]
    pub fn encode(self) -> [u8; CHUNK_INDEX_ENTRY_LEN] {
        let mut encoded = [0_u8; CHUNK_INDEX_ENTRY_LEN];
        encoded[..8].copy_from_slice(&self.data_rel_offset.to_be_bytes());
        encoded[8..12].copy_from_slice(&self.compressed_len.to_be_bytes());
        encoded[12..16].copy_from_slice(&self.uncompressed_len.to_be_bytes());
        encoded[16..48].copy_from_slice(&self.chunk_sha256);
        encoded
    }

    /// Decodes a `48`-byte big-endian chunk index record.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] on truncated input.
    pub fn decode(
        raw: &[u8; CHUNK_INDEX_ENTRY_LEN],
    ) -> Result<Self, SettledSupplementSegmentError> {
        Ok(Self {
            data_rel_offset: read_u64_be(&raw[..8])?,
            compressed_len: read_u32_be(&raw[8..12])?,
            uncompressed_len: read_u32_be(&raw[12..16])?,
            chunk_sha256: read_hash32(&raw[16..48])?,
        })
    }
}

/// Decoded `80`-byte on-disk per-block row index record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodedRowIndexEntry {
    /// Wire-order block hash.
    pub block_hash_wire: [u8; 32],
    /// SHA-256 digest of the uncompressed tagged block record.
    pub payload_sha256: [u8; 32],
    /// Byte offset of this block record inside its decompressed chunk.
    pub chunk_rel_offset: u32,
    /// Exact uncompressed tagged block record byte length.
    pub uncompressed_len: u32,
    /// Consensus block header timestamp (seconds).
    pub block_time: u32,
    /// Row feature/wide-fee flags (`ROW_FLAG_*`).
    pub row_flags: u8,
}

impl DecodedRowIndexEntry {
    /// Encodes this record into its canonical `80`-byte big-endian layout.
    #[must_use]
    pub fn encode(self) -> [u8; ROW_INDEX_ENTRY_LEN] {
        let mut encoded = [0_u8; ROW_INDEX_ENTRY_LEN];
        encoded[..32].copy_from_slice(&self.block_hash_wire);
        encoded[32..64].copy_from_slice(&self.payload_sha256);
        encoded[64..68].copy_from_slice(&self.chunk_rel_offset.to_be_bytes());
        encoded[68..72].copy_from_slice(&self.uncompressed_len.to_be_bytes());
        encoded[72..76].copy_from_slice(&self.block_time.to_be_bytes());
        encoded[76] = self.row_flags;
        encoded
    }

    /// Decodes and validates an `80`-byte big-endian row index record.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] on reserved non-zero
    /// bytes or unsupported flag bits.
    pub fn decode(raw: &[u8; ROW_INDEX_ENTRY_LEN]) -> Result<Self, SettledSupplementSegmentError> {
        if raw[77..80] != [0_u8; 3] {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement row index entry reserved bytes are non-zero".to_owned(),
            ));
        }
        let row_flags = raw[76];
        if (row_flags & !ROW_KNOWN_FLAGS) != 0 {
            return Err(SettledSupplementSegmentError::InvalidFormat(format!(
                "supplement row index entry has reserved flag bits {row_flags:#04x}"
            )));
        }
        Ok(Self {
            block_hash_wire: read_hash32(&raw[..32])?,
            payload_sha256: read_hash32(&raw[32..64])?,
            chunk_rel_offset: read_u32_be(&raw[64..68])?,
            uncompressed_len: read_u32_be(&raw[68..72])?,
            block_time: read_u32_be(&raw[72..76])?,
            row_flags,
        })
    }
}

/// Compact chunk metadata (`56 B/chunk` = `3.5 B/block` at `chunk_blocks = 16`).
pub struct IndexedChunk {
    /// Starting byte offset relative to `data_offset`.
    pub data_rel_offset: u64,
    /// Stored chunk payload byte length.
    pub compressed_len: u32,
    /// Uncompressed chunk byte length.
    pub uncompressed_len: u32,
    /// SHA-256 digest of the stored chunk payload.
    pub chunk_sha256: [u8; 32],
    /// Sticky atomic validation state (`VALIDATION_*`).
    pub validation_state: AtomicU8,
}

impl IndexedChunk {
    /// Constructs an unvalidated [`IndexedChunk`] from a decoded chunk index entry.
    #[must_use]
    pub fn from_entry(entry: &DecodedChunkIndexEntry) -> Self {
        Self {
            data_rel_offset: entry.data_rel_offset,
            compressed_len: entry.compressed_len,
            uncompressed_len: entry.uncompressed_len,
            chunk_sha256: entry.chunk_sha256,
            validation_state: AtomicU8::new(VALIDATION_UNVALIDATED),
        }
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

    /// Latches `VALIDATION_INVALID` onto this chunk permanently.
    pub fn mark_invalid(&self) {
        self.validation_state
            .store(VALIDATION_INVALID, Ordering::Release);
    }

    /// Reads the current atomic validation state (`VALIDATION_*`).
    #[must_use]
    pub fn validation_state(&self) -> u8 {
        self.validation_state.load(Ordering::Acquire)
    }
}

/// Compact `1`-byte in-memory per-block row descriptor (`row_flags` + sticky
/// atomic validation bits).
pub struct CompactSupplementRow(AtomicU8);

impl CompactSupplementRow {
    /// Constructs an unvalidated [`CompactSupplementRow`] from a decoded row index entry.
    #[must_use]
    pub const fn from_entry(entry: &DecodedRowIndexEntry) -> Self {
        Self(AtomicU8::new(entry.row_flags & ROW_KNOWN_FLAGS))
    }

    /// Returns the `ROW_FLAG_*` bits stored for this block.
    #[must_use]
    pub fn row_flags(&self) -> u8 {
        self.0.load(Ordering::Acquire) & ROW_KNOWN_FLAGS
    }

    /// Reads the current sticky validation state (`VALIDATION_*`).
    #[must_use]
    pub fn validation_state(&self) -> u8 {
        (self.0.load(Ordering::Acquire) & VALIDATION_MASK) >> VALIDATION_SHIFT
    }

    /// Returns `true` when Tag 1 recorded transparent script data or fee metadata for this block.
    #[must_use]
    pub fn has_transparent(&self) -> bool {
        (self.row_flags() & ROW_FLAG_HAS_TRANSPARENT) != 0
    }

    /// Returns `true` when Tag 1 recorded post-quantum transparent inputs or outputs for this block.
    #[must_use]
    pub fn has_pq_transparent(&self) -> bool {
        (self.row_flags() & ROW_FLAG_HAS_PQ_TRANSPARENT) != 0
    }

    /// Returns `true` when any transaction fee in this block exceeded `u32::MAX`.
    #[must_use]
    pub fn has_wide_fee(&self) -> bool {
        (self.row_flags() & ROW_FLAG_HAS_WIDE_FEE) != 0
    }

    /// Transitions validation state from `UNVALIDATED` to `VALID` (preserving `INVALID`).
    pub fn mark_valid(&self) {
        let mut current = self.0.load(Ordering::Acquire);
        loop {
            if ((current & VALIDATION_MASK) >> VALIDATION_SHIFT) != VALIDATION_UNVALIDATED {
                break;
            }
            let next = (current & !VALIDATION_MASK) | (VALIDATION_VALID << VALIDATION_SHIFT);
            match self
                .0
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }

    /// Latches `VALIDATION_INVALID` onto this row permanently.
    pub fn mark_invalid(&self) {
        let mut current = self.0.load(Ordering::Acquire);
        loop {
            let next = (current & !VALIDATION_MASK) | (VALIDATION_INVALID << VALIDATION_SHIFT);
            if current == next {
                break;
            }
            match self
                .0
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }
}

/// Validates that `block` contiguously extends `prior` inside `expected`.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError::ChainLinkage`] on non-contiguous
/// heights or mismatched terminal block hash.
pub fn check_contiguous_block(
    expected: &SupplementSegmentIdentity,
    block: BlockId,
    prior: Option<BlockId>,
) -> Result<(), SettledSupplementSegmentError> {
    let expected_height = prior.map_or(Some(expected.start_height), |prev| prev.height.next());
    if expected_height != Some(block.height)
        || block.height > expected.end_block.height
        || (block.height == expected.end_block.height && block != expected.end_block)
    {
        return Err(SettledSupplementSegmentError::ChainLinkage(format!(
            "block {} ({:?}) does not extend segment [{}, {}]",
            block.height.value(),
            block.hash,
            expected.start_height.value(),
            expected.end_block.height.value()
        )));
    }
    Ok(())
}

/// Validates that one uncompressed block supplement record fits inside
/// [`SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES`].
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError::PayloadLimitExceeded`] if `payload_len` exceeds the bound.
pub fn validate_block_payload_limit(
    height: BlockHeight,
    payload_len: usize,
) -> Result<(), SettledSupplementSegmentError> {
    if payload_len > SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES {
        return Err(SettledSupplementSegmentError::PayloadLimitExceeded {
            block_height: height,
            payload_bytes: payload_len,
            max_bytes: SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES,
        });
    }
    Ok(())
}

pub(crate) fn read_u16_be(slice: &[u8]) -> Result<u16, SettledSupplementSegmentError> {
    let bytes: [u8; 2] = slice.try_into().map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("truncated u16 field".to_owned())
    })?;
    Ok(u16::from_be_bytes(bytes))
}

pub(crate) fn read_u32_be(slice: &[u8]) -> Result<u32, SettledSupplementSegmentError> {
    let bytes: [u8; 4] = slice.try_into().map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("truncated u32 field".to_owned())
    })?;
    Ok(u32::from_be_bytes(bytes))
}

pub(crate) fn read_u64_be(slice: &[u8]) -> Result<u64, SettledSupplementSegmentError> {
    let bytes: [u8; 8] = slice.try_into().map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("truncated u64 field".to_owned())
    })?;
    Ok(u64::from_be_bytes(bytes))
}

pub(crate) fn read_hash32(slice: &[u8]) -> Result<[u8; 32], SettledSupplementSegmentError> {
    slice.try_into().map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("truncated 32-byte hash field".to_owned())
    })
}
