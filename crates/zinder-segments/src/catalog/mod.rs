//! Portable canonical segment descriptor, layout helpers, deterministic codecs,
//! and authenticated [`SegmentCatalog`] manifest for Zinder settled segments.

mod codec;

use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use thiserror::Error;
use zinder_canonical_facts::{
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
};
use zinder_core::{BlockHash, BlockHeight, BlockId, Network};

use crate::{
    ByteRange,
    raw_block::{
        RawBlockCodec, RawBlockSegmentHeader, RawBlockSegmentIdentity, SettledRawBlockSegmentError,
        format as raw_format,
    },
    shielded::{
        SettledShieldedSegmentError, ShieldedSegmentHeader, ShieldedSegmentIdentity,
        format as shielded_format,
    },
    supplement::{
        SettledSupplementSegmentError, SupplementCompressionCodec, SupplementSegmentHeader,
        SupplementSegmentIdentity, format as supplement_format,
    },
};

type HmacSha256 = Hmac<Sha256>;

/// Top-level directory name under a store root holding settled segment files.
pub const SEGMENTS_DIR_NAME: &str = "segments";
/// Filename of the canonical JSON manifest enumerating settled segments.
pub const SEGMENTS_MANIFEST_FILE_NAME: &str = "segments-manifest.json";
/// Subdirectory storing `ZSHRNG01` settled shielded segments.
pub const SHIELDED_SEGMENT_DIR: &str = "shielded";
/// Subdirectory storing `ZSTSUP01` settled supplement segments.
pub const SUPPLEMENT_SEGMENT_DIR: &str = "supplement";
/// Subdirectory storing `ZSBLKB01` settled raw-block segments.
pub const RAW_BLOCK_SEGMENT_DIR: &str = "raw_block";

/// Canonical lowercase filename extension for `ZSHRNG01` segments.
pub const SHIELDED_SEGMENT_EXT: &str = "zshrng01";
/// Canonical lowercase filename extension for `ZSTSUP01` segments.
pub const SUPPLEMENT_SEGMENT_EXT: &str = "zstsup01";
/// Canonical lowercase filename extension for `ZSBLKB01` segments.
pub const RAW_BLOCK_SEGMENT_EXT: &str = "zsblkb01";

/// Schema revision emitted in portable [`SegmentCatalog`] manifests.
pub const SEGMENT_CATALOG_SCHEMA_VERSION: u32 = 1;
/// Binary encoding format tag for [`SegmentCatalog::to_binary_vec`].
pub const SEGMENT_CATALOG_BINARY_FORMAT_VERSION: u16 = 2;
/// Format identifier emitted in JSON [`SegmentCatalog`] manifests.
pub const SEGMENT_CATALOG_JSON_FORMAT: &str = "zinder.segment-catalog.v1";

const SEGMENT_HEIGHT_DIGITS: usize = 10;
const CATALOG_HASH_DOMAIN: &[u8] = b"zinder.segment-catalog.hash.v1";
const CATALOG_HMAC_DOMAIN: &[u8] = b"zinder.segment-catalog.hmac.v1";
const MAX_CATALOG_ENTRIES: usize = 4_194_304;

/// Errors returned while constructing, validating, encoding, decoding, or
/// authenticating [`SegmentCatalog`] descriptors.
#[derive(Debug, Error)]
pub enum SegmentCatalogError {
    /// Invalid binary or JSON structure, unsupported tag, or range overflow.
    #[error("invalid segment catalog format: {0}")]
    InvalidFormat(String),
    /// Binary catalog format version is not supported by this build.
    #[error("unsupported binary catalog format version {found} (expected {expected})")]
    UnsupportedBinaryVersion {
        /// Binary format version decoded from the payload header.
        found: u16,
        /// Binary format version required by this build.
        expected: u16,
    },
    /// Non-contiguous heights, mismatched network/parent hashes, or invalid checkpoint.
    #[error("segment catalog linkage error: {0}")]
    ChainLinkage(String),
    /// Segment filename or alignment constraint violated.
    #[error("invalid segment layout: {0}")]
    InvalidLayout(String),
    /// Empty HMAC key or cryptographic MAC verification failure.
    #[error("segment catalog authentication failed: {0}")]
    Authentication(String),
    /// Underlying `ZSHRNG01` format or validation error.
    #[error("shielded segment descriptor error: {0}")]
    Shielded(#[from] SettledShieldedSegmentError),
    /// Underlying `ZSTSUP01` format or validation error.
    #[error("supplement segment descriptor error: {0}")]
    Supplement(#[from] SettledSupplementSegmentError),
    /// Underlying `ZSBLKB01` format or validation error.
    #[error("raw block segment descriptor error: {0}")]
    RawBlock(#[from] SettledRawBlockSegmentError),
}

/// Kind of settled segment artifact governed by [`SegmentCatalog`].
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum SegmentKind {
    /// Always-present `ZSHRNG01` settled shielded segment.
    #[default]
    Shielded,
    /// Optional `ZSTSUP01` transparent and canonical-metadata supplement segment.
    Supplement,
    /// Optional `ZSBLKB01` consensus raw-block segment.
    RawBlock,
}

impl SegmentKind {
    /// Returns the subdirectory name under `segments/`.
    #[must_use]
    pub const fn subdir_name(self) -> &'static str {
        match self {
            Self::Shielded => SHIELDED_SEGMENT_DIR,
            Self::Supplement => SUPPLEMENT_SEGMENT_DIR,
            Self::RawBlock => RAW_BLOCK_SEGMENT_DIR,
        }
    }

    /// Returns the canonical lowercase filename extension for this segment kind.
    #[must_use]
    pub const fn extension(self) -> &'static str {
        match self {
            Self::Shielded => SHIELDED_SEGMENT_EXT,
            Self::Supplement => SUPPLEMENT_SEGMENT_EXT,
            Self::RawBlock => RAW_BLOCK_SEGMENT_EXT,
        }
    }

    /// Returns the 8-byte binary magic prefix identifying this segment kind.
    #[must_use]
    pub const fn magic(self) -> &'static [u8; 8] {
        match self {
            Self::Shielded => crate::shielded::SETTLED_SHIELDED_SEGMENT_MAGIC,
            Self::Supplement => crate::supplement::SETTLED_SUPPLEMENT_SEGMENT_MAGIC,
            Self::RawBlock => crate::raw_block::SETTLED_RAW_BLOCK_SEGMENT_MAGIC,
        }
    }

    pub(crate) const fn wire_tag(self) -> u8 {
        match self {
            Self::Shielded => 1,
            Self::Supplement => 2,
            Self::RawBlock => 3,
        }
    }

    pub(crate) fn from_wire_tag(tag: u8) -> Result<Self, SegmentCatalogError> {
        match tag {
            1 => Ok(Self::Shielded),
            2 => Ok(Self::Supplement),
            3 => Ok(Self::RawBlock),
            _ => Err(SegmentCatalogError::InvalidFormat(format!(
                "unknown segment kind wire tag {tag}"
            ))),
        }
    }
}

/// Portable payload/chunk compression codec stored in a segment descriptor.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum SegmentCodec {
    /// Uncompressed payloads/chunks.
    #[default]
    None,
    /// Zstandard-compressed payloads/chunks.
    Zstd,
}

impl SegmentCodec {
    /// Decodes a numeric codec identifier stored in binary headers and catalogs.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError::InvalidFormat`] for unrecognized IDs.
    pub fn from_id(codec_id: u16) -> Result<Self, SegmentCatalogError> {
        match codec_id {
            0 => Ok(Self::None),
            1 => Ok(Self::Zstd),
            _ => Err(SegmentCatalogError::InvalidFormat(format!(
                "unsupported segment codec id {codec_id}"
            ))),
        }
    }

    /// Returns the stable numeric identifier (`0` = none, `1` = zstd).
    #[must_use]
    pub const fn id(self) -> u16 {
        match self {
            Self::None => 0,
            Self::Zstd => 1,
        }
    }

    /// Converts this codec into [`RawBlockCodec`].
    #[must_use]
    pub const fn to_raw_block_codec(self) -> RawBlockCodec {
        match self {
            Self::None => RawBlockCodec::None,
            Self::Zstd => RawBlockCodec::Zstd,
        }
    }

    /// Converts this codec into [`SupplementCompressionCodec`].
    #[must_use]
    pub const fn to_supplement_codec(self) -> SupplementCompressionCodec {
        match self {
            Self::None => SupplementCompressionCodec::None,
            Self::Zstd => SupplementCompressionCodec::Zstd,
        }
    }
}

impl From<RawBlockCodec> for SegmentCodec {
    fn from(codec: RawBlockCodec) -> Self {
        match codec {
            RawBlockCodec::None => Self::None,
            RawBlockCodec::Zstd => Self::Zstd,
        }
    }
}

impl From<SupplementCompressionCodec> for SegmentCodec {
    fn from(codec: SupplementCompressionCodec) -> Self {
        match codec {
            SupplementCompressionCodec::None => Self::None,
            SupplementCompressionCodec::Zstd => Self::Zstd,
        }
    }
}

/// Platform-independent 64-bit byte interval `[offset, offset + len)` within a segment.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SegmentByteSpan {
    /// Starting byte offset relative to the beginning of the segment.
    pub offset: u64,
    /// Number of contiguous bytes covered by the span.
    pub len: u64,
}

impl SegmentByteSpan {
    /// Creates a byte span starting at `offset` spanning `len` bytes.
    #[must_use]
    pub const fn new(offset: u64, len: u64) -> Self {
        Self { offset, len }
    }

    /// Returns the exclusive end offset, or `None` on `u64` overflow.
    #[must_use]
    pub const fn end(self) -> Option<u64> {
        self.offset.checked_add(self.len)
    }

    /// Converts this 64-bit span into a host [`ByteRange`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError::InvalidFormat`] if `len` exceeds `usize::MAX`.
    pub fn to_byte_range(self) -> Result<ByteRange, SegmentCatalogError> {
        let len_usize = usize::try_from(self.len).map_err(|_| {
            SegmentCatalogError::InvalidFormat(format!(
                "segment byte span length {} exceeds platform usize",
                self.len
            ))
        })?;
        Ok(ByteRange::new(self.offset, len_usize))
    }
}

/// Exact byte-range layout of header, payload, optional secondary table,
/// row index, and trailing SHA-256 digest within one settled segment artifact.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SegmentOffsets {
    /// Fixed `128`-byte header span `[0 .. 128)`.
    pub header_range: SegmentByteSpan,
    /// Primary payload/slab/compressed-chunk span starting at byte `128`.
    pub payload_range: SegmentByteSpan,
    /// Optional secondary index (`chunk_index` for `ZSTSUP01`, `tx_table` for `ZSBLKB01`).
    pub secondary_table_range: Option<SegmentByteSpan>,
    /// Per-block row index span immediately preceding `trailer_range`.
    pub index_range: SegmentByteSpan,
    /// Fixed `32`-byte trailing whole-segment SHA-256 span `[total_bytes - 32 .. total_bytes)`.
    pub trailer_range: SegmentByteSpan,
    /// Exact total byte length of the segment file.
    pub total_bytes: u64,
}

impl SegmentOffsets {
    /// Extracts verified [`SegmentOffsets`] from a decoded [`ShieldedSegmentHeader`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on arithmetic overflow or malformed spans.
    pub fn from_shielded_header(
        header: ShieldedSegmentHeader,
    ) -> Result<Self, SegmentCatalogError> {
        let slab_len = u64::from(header.slab_len()?);
        let row_index = header.row_index_range()?;
        let trailer = header.trailer_range()?;
        let total_bytes = header.total_len()?;
        let offsets = Self {
            header_range: SegmentByteSpan::new(0, shielded_format::HEADER_LEN as u64),
            payload_range: SegmentByteSpan::new(header.slab_offset(), slab_len),
            secondary_table_range: None,
            index_range: SegmentByteSpan::new(row_index.offset, row_index.len as u64),
            trailer_range: SegmentByteSpan::new(trailer.offset, trailer.len as u64),
            total_bytes,
        };
        offsets.validate(SegmentKind::Shielded)?;
        Ok(offsets)
    }

    /// Extracts verified [`SegmentOffsets`] from a decoded [`SupplementSegmentHeader`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on arithmetic overflow or malformed spans.
    pub fn from_supplement_header(
        header: SupplementSegmentHeader,
    ) -> Result<Self, SegmentCatalogError> {
        let data_len = header.data_len()?;
        let chunk_count = u64::from(header.chunk_count()?);
        let chunk_index_bytes = chunk_count
            .checked_mul(supplement_format::CHUNK_INDEX_ENTRY_LEN as u64)
            .ok_or_else(|| {
                SegmentCatalogError::InvalidFormat("supplement chunk index size overflow".into())
            })?;
        let row_index_bytes = u64::from(header.block_count())
            .checked_mul(supplement_format::ROW_INDEX_ENTRY_LEN as u64)
            .ok_or_else(|| {
                SegmentCatalogError::InvalidFormat("supplement row index size overflow".into())
            })?;
        let trailer = header.trailer_range()?;
        let total_bytes = header.total_len()?;
        let offsets = Self {
            header_range: SegmentByteSpan::new(0, supplement_format::HEADER_LEN as u64),
            payload_range: SegmentByteSpan::new(header.data_offset(), data_len),
            secondary_table_range: Some(SegmentByteSpan::new(
                header.chunk_index_offset(),
                chunk_index_bytes,
            )),
            index_range: SegmentByteSpan::new(header.row_index_offset(), row_index_bytes),
            trailer_range: SegmentByteSpan::new(trailer.offset, trailer.len as u64),
            total_bytes,
        };
        offsets.validate(SegmentKind::Supplement)?;
        Ok(offsets)
    }

    /// Extracts verified [`SegmentOffsets`] from a decoded [`RawBlockSegmentHeader`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on arithmetic overflow or malformed spans.
    pub fn from_raw_block_header(
        header: RawBlockSegmentHeader,
    ) -> Result<Self, SegmentCatalogError> {
        let slab_len = u64::from(header.slab_len()?);
        let tx_table_bytes = header
            .row_index_offset()
            .checked_sub(header.tx_table_offset())
            .ok_or_else(|| {
                SegmentCatalogError::InvalidFormat(
                    "raw block row index precedes tx table".to_owned(),
                )
            })?;
        let row_index_bytes = u64::from(header.block_count())
            .checked_mul(raw_format::ROW_INDEX_ENTRY_LEN as u64)
            .ok_or_else(|| {
                SegmentCatalogError::InvalidFormat("raw block row index size overflow".into())
            })?;
        let trailer = header.trailer_range()?;
        let total_bytes = header.total_len()?;
        let offsets = Self {
            header_range: SegmentByteSpan::new(0, raw_format::HEADER_LEN as u64),
            payload_range: SegmentByteSpan::new(header.slab_offset(), slab_len),
            secondary_table_range: Some(SegmentByteSpan::new(
                header.tx_table_offset(),
                tx_table_bytes,
            )),
            index_range: SegmentByteSpan::new(header.row_index_offset(), row_index_bytes),
            trailer_range: SegmentByteSpan::new(trailer.offset, trailer.len as u64),
            total_bytes,
        };
        offsets.validate(SegmentKind::RawBlock)?;
        Ok(offsets)
    }

    /// Validates that section ranges contiguously partition `[0 .. total_bytes)` for `kind`.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError::InvalidFormat`] on gaps, overlaps, or mismatched secondary tables.
    pub fn validate(&self, kind: SegmentKind) -> Result<(), SegmentCatalogError> {
        if self.header_range.offset != 0 || self.header_range.len != 128 {
            return Err(SegmentCatalogError::InvalidFormat(
                "segment header range must be [0..128)".to_owned(),
            ));
        }
        let header_end = self.header_range.end().ok_or_else(|| {
            SegmentCatalogError::InvalidFormat("header range overflow".to_owned())
        })?;
        if self.payload_range.offset != header_end {
            return Err(SegmentCatalogError::InvalidFormat(
                "segment payload must begin immediately after header".to_owned(),
            ));
        }
        let payload_end = self.payload_range.end().ok_or_else(|| {
            SegmentCatalogError::InvalidFormat("payload range overflow".to_owned())
        })?;
        let index_expected_start = match (kind, self.secondary_table_range) {
            (SegmentKind::Shielded, None) => payload_end,
            (SegmentKind::Supplement | SegmentKind::RawBlock, Some(table_span)) => {
                if table_span.offset != payload_end {
                    return Err(SegmentCatalogError::InvalidFormat(
                        "secondary index table must follow payload contiguously".to_owned(),
                    ));
                }
                table_span.end().ok_or_else(|| {
                    SegmentCatalogError::InvalidFormat("secondary table range overflow".to_owned())
                })?
            }
            (SegmentKind::Shielded, Some(_)) => {
                return Err(SegmentCatalogError::InvalidFormat(
                    "shielded segment must not carry a secondary index table".to_owned(),
                ));
            }
            (SegmentKind::Supplement | SegmentKind::RawBlock, None) => {
                return Err(SegmentCatalogError::InvalidFormat(
                    "supplement/raw block segment requires a secondary index table".to_owned(),
                ));
            }
        };
        if self.index_range.offset != index_expected_start || self.index_range.len == 0 {
            return Err(SegmentCatalogError::InvalidFormat(
                "row index range misaligned or empty".to_owned(),
            ));
        }
        let index_end = self
            .index_range
            .end()
            .ok_or_else(|| SegmentCatalogError::InvalidFormat("index range overflow".to_owned()))?;
        if self.trailer_range.offset != index_end || self.trailer_range.len != 32 {
            return Err(SegmentCatalogError::InvalidFormat(
                "trailer range must be 32 bytes immediately after row index".to_owned(),
            ));
        }
        let trailer_end = self.trailer_range.end().ok_or_else(|| {
            SegmentCatalogError::InvalidFormat("trailer range overflow".to_owned())
        })?;
        if trailer_end != self.total_bytes {
            return Err(SegmentCatalogError::InvalidFormat(
                "trailer end does not match segment total_bytes".to_owned(),
            ));
        }
        Ok(())
    }

    /// Returns the single contiguous [`ByteRange`] spanning all index metadata and
    /// the trailing `32`-byte SHA-256 digest needed for `O(index)` cold admission.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError::InvalidFormat`] if offsets overflow `usize` or
    /// are malformed.
    pub fn cold_admission_range(&self) -> Result<ByteRange, SegmentCatalogError> {
        let start = self
            .secondary_table_range
            .map_or(self.index_range.offset, |table| table.offset);
        let len_u64 = self.total_bytes.checked_sub(start).ok_or_else(|| {
            SegmentCatalogError::InvalidFormat(
                "segment total_bytes precedes cold admission start".to_owned(),
            )
        })?;
        SegmentByteSpan::new(start, len_u64).to_byte_range()
    }
}

/// Decoded format and layout summary extracted from a segment's `128`-byte header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SegmentFormatMetadata {
    /// Segment artifact format kind.
    pub kind: SegmentKind,
    /// Network identifier stored in the header.
    pub network: Network,
    /// Compact artifact schema revision (`0` for `ZSBLKB01`).
    pub artifact_schema_version: u16,
    /// Raw segment flag bits from the header.
    pub segment_flags: u16,
    /// Compression codec (`None` for `ZSHRNG01`, `Some(...)` otherwise).
    pub codec: Option<SegmentCodec>,
    /// Blocks per compressed chunk (`Some(...)` for `ZSTSUP01`).
    pub chunk_blocks: Option<u16>,
    /// First block height covered by the segment.
    pub start_height: BlockHeight,
    /// Number of contiguous blocks covered by the segment.
    pub block_count: u32,
    /// Internal-order parent hash preceding `start_height`.
    pub first_prev_hash: BlockHash,
    /// Internal-order hash of the last covered block.
    pub last_block_hash: BlockHash,
    /// Exact section byte spans within the segment.
    pub offsets: SegmentOffsets,
}

impl SegmentFormatMetadata {
    /// Extracts [`SegmentFormatMetadata`] from a validated [`ShieldedSegmentHeader`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on unknown network ID or malformed offsets.
    pub fn from_shielded_header(
        header: ShieldedSegmentHeader,
    ) -> Result<Self, SegmentCatalogError> {
        let network = resolve_network(header.network_tag())?;
        Ok(Self {
            kind: SegmentKind::Shielded,
            network,
            artifact_schema_version: header.artifact_schema_version(),
            segment_flags: header.segment_flags(),
            codec: None,
            chunk_blocks: None,
            start_height: header.start_height(),
            block_count: header.block_count(),
            first_prev_hash: BlockHash::from_bytes(header.first_prev_hash_wire()),
            last_block_hash: BlockHash::from_bytes(header.last_block_hash_wire()),
            offsets: SegmentOffsets::from_shielded_header(header)?,
        })
    }

    /// Extracts [`SegmentFormatMetadata`] from a validated [`SupplementSegmentHeader`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on unknown network ID, codec, or malformed offsets.
    pub fn from_supplement_header(
        header: SupplementSegmentHeader,
    ) -> Result<Self, SegmentCatalogError> {
        let network = resolve_network(header.network_tag())?;
        let codec = SegmentCodec::from(header.codec()?);
        Ok(Self {
            kind: SegmentKind::Supplement,
            network,
            artifact_schema_version: header.artifact_schema_version(),
            segment_flags: header.segment_flags(),
            codec: Some(codec),
            chunk_blocks: Some(header.chunk_blocks()),
            start_height: header.start_height(),
            block_count: header.block_count(),
            first_prev_hash: BlockHash::from_bytes(header.first_prev_hash_wire()),
            last_block_hash: BlockHash::from_bytes(header.last_block_hash_wire()),
            offsets: SegmentOffsets::from_supplement_header(header)?,
        })
    }

    /// Extracts [`SegmentFormatMetadata`] from a validated [`RawBlockSegmentHeader`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on unknown network ID, codec, or malformed offsets.
    pub fn from_raw_block_header(
        header: RawBlockSegmentHeader,
    ) -> Result<Self, SegmentCatalogError> {
        let network = resolve_network(header.network_tag())?;
        let codec = SegmentCodec::from(header.codec()?);
        Ok(Self {
            kind: SegmentKind::RawBlock,
            network,
            artifact_schema_version: 0,
            segment_flags: header.segment_flags(),
            codec: Some(codec),
            chunk_blocks: None,
            start_height: header.start_height(),
            block_count: header.block_count(),
            first_prev_hash: BlockHash::from_bytes(header.first_prev_hash_wire()),
            last_block_hash: BlockHash::from_bytes(header.last_block_hash_wire()),
            offsets: SegmentOffsets::from_raw_block_header(header)?,
        })
    }
}

/// Complete portable descriptor for one settled segment artifact.
///
/// Captures identity, cryptographic digests (`content_sha256` and `index_sha256`),
/// byte length, and exact section [`SegmentOffsets`] without any OS- or
/// kernel-specific flags.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct SegmentFileDescriptor {
    /// Segment artifact format kind.
    pub kind: SegmentKind,
    /// Network identifier.
    pub network: Network,
    /// Compact artifact schema revision (`0` for `ZSBLKB01`).
    pub artifact_schema_version: u16,
    /// Compression codec (`None` for `ZSHRNG01`, `Some(...)` for `ZSTSUP01`/`ZSBLKB01`).
    pub codec: Option<SegmentCodec>,
    /// Blocks per compressed chunk (`Some(...)` for `ZSTSUP01`, `None` otherwise).
    pub chunk_blocks: Option<u16>,
    /// First inclusive block height covered by the segment.
    pub start_height: BlockHeight,
    /// Last inclusive block ID covered by the segment.
    pub end_block: BlockId,
    /// Optional internal-order parent block hash preceding `start_height`.
    pub first_prev_hash: Option<BlockHash>,
    /// Total segment byte length (`== offsets.total_bytes`).
    pub byte_len: u64,
    /// Whole-segment SHA-256 digest matching the 32-byte trailer.
    pub content_sha256: [u8; 32],
    /// SHA-256 digest over the segment's index table(s) and trailer.
    pub index_sha256: [u8; 32],
    /// Exact section byte offsets and lengths within the segment.
    pub offsets: SegmentOffsets,
}

impl SegmentFileDescriptor {
    /// Constructs a descriptor from a validated [`ShieldedSegmentHeader`] and SHA-256 digests.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on unknown network or height arithmetic overflow.
    pub fn from_shielded_header(
        header: ShieldedSegmentHeader,
        content_sha256: [u8; 32],
        index_sha256: [u8; 32],
    ) -> Result<Self, SegmentCatalogError> {
        let meta = SegmentFormatMetadata::from_shielded_header(header)?;
        Self::from_metadata(meta, content_sha256, index_sha256)
    }

    /// Constructs a descriptor from a validated [`SupplementSegmentHeader`] and SHA-256 digests.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on unknown network, codec, or height overflow.
    pub fn from_supplement_header(
        header: SupplementSegmentHeader,
        content_sha256: [u8; 32],
        index_sha256: [u8; 32],
    ) -> Result<Self, SegmentCatalogError> {
        let meta = SegmentFormatMetadata::from_supplement_header(header)?;
        Self::from_metadata(meta, content_sha256, index_sha256)
    }

    /// Constructs a descriptor from a validated [`RawBlockSegmentHeader`] and SHA-256 digests.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on unknown network, codec, or height overflow.
    pub fn from_raw_block_header(
        header: RawBlockSegmentHeader,
        content_sha256: [u8; 32],
        index_sha256: [u8; 32],
    ) -> Result<Self, SegmentCatalogError> {
        let meta = SegmentFormatMetadata::from_raw_block_header(header)?;
        Self::from_metadata(meta, content_sha256, index_sha256)
    }

    fn from_metadata(
        meta: SegmentFormatMetadata,
        content_sha256: [u8; 32],
        index_sha256: [u8; 32],
    ) -> Result<Self, SegmentCatalogError> {
        let end_height = inclusive_end_height(meta.start_height, meta.block_count)?;
        let descriptor = Self {
            kind: meta.kind,
            network: meta.network,
            artifact_schema_version: meta.artifact_schema_version,
            codec: meta.codec,
            chunk_blocks: meta.chunk_blocks,
            start_height: meta.start_height,
            end_block: BlockId::new(end_height, meta.last_block_hash),
            first_prev_hash: Some(meta.first_prev_hash),
            byte_len: meta.offsets.total_bytes,
            content_sha256,
            index_sha256,
            offsets: meta.offsets,
        };
        descriptor.validate()?;
        Ok(descriptor)
    }

    /// Validates descriptor invariants across kind, spans, codecs, and offsets.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on any mismatch or range overflow.
    pub fn validate(&self) -> Result<(), SegmentCatalogError> {
        let span_blocks = inclusive_block_count(self.start_height, self.end_block.height)?;
        if self.byte_len != self.offsets.total_bytes {
            return Err(SegmentCatalogError::InvalidFormat(format!(
                "descriptor byte_len {} disagrees with offsets.total_bytes {}",
                self.byte_len, self.offsets.total_bytes
            )));
        }
        self.offsets.validate(self.kind)?;
        match self.kind {
            SegmentKind::Shielded => {
                if self.codec.is_some() || self.chunk_blocks.is_some() {
                    return Err(SegmentCatalogError::InvalidFormat(
                        "shielded descriptor must not specify codec or chunk_blocks".to_owned(),
                    ));
                }
                self.validate_row_index_len(
                    span_blocks,
                    shielded_format::ROW_INDEX_ENTRY_LEN,
                    "shielded",
                )
            }
            SegmentKind::Supplement => self.validate_supplement_layout(span_blocks),
            SegmentKind::RawBlock => self.validate_raw_block_layout(span_blocks),
        }
    }

    fn validate_row_index_len(
        &self,
        span_blocks: u32,
        entry_len: usize,
        kind_label: &str,
    ) -> Result<(), SegmentCatalogError> {
        let expected_index_len = u64::from(span_blocks).checked_mul(entry_len as u64);
        if Some(self.offsets.index_range.len) != expected_index_len {
            return Err(SegmentCatalogError::InvalidFormat(format!(
                "{kind_label} descriptor row index length disagrees with block span"
            )));
        }
        Ok(())
    }

    fn validate_supplement_layout(&self, span_blocks: u32) -> Result<(), SegmentCatalogError> {
        let Some(chunk_blocks) = self.chunk_blocks else {
            return Err(SegmentCatalogError::InvalidFormat(
                "supplement descriptor requires codec and positive chunk_blocks".to_owned(),
            ));
        };
        if self.codec.is_none()
            || chunk_blocks == 0
            || chunk_blocks > crate::supplement::SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS
        {
            return Err(SegmentCatalogError::InvalidFormat(
                "supplement descriptor requires codec and chunk_blocks in 1..=255".to_owned(),
            ));
        }
        let expected_chunks = u64::from(span_blocks).div_ceil(u64::from(chunk_blocks));
        let expected_chunk_table_len =
            expected_chunks.checked_mul(supplement_format::CHUNK_INDEX_ENTRY_LEN as u64);
        if self.offsets.secondary_table_range.map(|span| span.len) != expected_chunk_table_len {
            return Err(SegmentCatalogError::InvalidFormat(
                "supplement descriptor chunk index length disagrees with block span and chunk_blocks"
                    .to_owned(),
            ));
        }
        self.validate_row_index_len(
            span_blocks,
            supplement_format::ROW_INDEX_ENTRY_LEN,
            "supplement",
        )
    }

    fn validate_raw_block_layout(&self, span_blocks: u32) -> Result<(), SegmentCatalogError> {
        if self.codec.is_none() || self.chunk_blocks.is_some() {
            return Err(SegmentCatalogError::InvalidFormat(
                "raw block descriptor requires codec and omits chunk_blocks".to_owned(),
            ));
        }
        let Some(tx_table_span) = self.offsets.secondary_table_range else {
            return Err(SegmentCatalogError::InvalidFormat(
                "raw block descriptor requires secondary_table_range".to_owned(),
            ));
        };
        let entry_len = raw_format::TX_SLICE_ENTRY_LEN as u64;
        if !tx_table_span.len.is_multiple_of(entry_len)
            || (tx_table_span.len / entry_len) > raw_format::MAX_SEGMENT_TX_ENTRIES as u64
        {
            return Err(SegmentCatalogError::InvalidFormat(
                "raw block descriptor tx table length is misaligned or exceeds maximum entries"
                    .to_owned(),
            ));
        }
        self.validate_row_index_len(span_blocks, raw_format::ROW_INDEX_ENTRY_LEN, "raw block")
    }

    /// Converts this descriptor into a [`ShieldedSegmentIdentity`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] if `kind != SegmentKind::Shielded`.
    pub fn to_shielded_identity(&self) -> Result<ShieldedSegmentIdentity, SegmentCatalogError> {
        if self.kind != SegmentKind::Shielded {
            return Err(SegmentCatalogError::InvalidFormat(
                "cannot convert non-shielded descriptor into ShieldedSegmentIdentity".to_owned(),
            ));
        }
        Ok(ShieldedSegmentIdentity {
            network: self.network,
            artifact_schema_version: self.artifact_schema_version,
            start_height: self.start_height,
            end_block: self.end_block,
            sha256: self.content_sha256,
            index_sha256: self.index_sha256,
        })
    }

    /// Converts this descriptor into a [`SupplementSegmentIdentity`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] if `kind != SegmentKind::Supplement`.
    pub fn to_supplement_identity(&self) -> Result<SupplementSegmentIdentity, SegmentCatalogError> {
        if self.kind != SegmentKind::Supplement {
            return Err(SegmentCatalogError::InvalidFormat(
                "cannot convert non-supplement descriptor into SupplementSegmentIdentity"
                    .to_owned(),
            ));
        }
        Ok(SupplementSegmentIdentity {
            network: self.network,
            artifact_schema_version: self.artifact_schema_version,
            start_height: self.start_height,
            end_block: self.end_block,
            sha256: self.content_sha256,
            index_sha256: self.index_sha256,
        })
    }

    /// Converts this descriptor into a [`RawBlockSegmentIdentity`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] if `kind != SegmentKind::RawBlock` or codec is missing.
    pub fn to_raw_block_identity(&self) -> Result<RawBlockSegmentIdentity, SegmentCatalogError> {
        if self.kind != SegmentKind::RawBlock {
            return Err(SegmentCatalogError::InvalidFormat(
                "cannot convert non-raw-block descriptor into RawBlockSegmentIdentity".to_owned(),
            ));
        }
        let codec = self.codec.ok_or_else(|| {
            SegmentCatalogError::InvalidFormat("raw block descriptor missing codec".to_owned())
        })?;
        Ok(RawBlockSegmentIdentity {
            network: self.network,
            codec: codec.to_raw_block_codec(),
            start_height: self.start_height,
            end_block: self.end_block,
            sha256: self.content_sha256,
            index_sha256: self.index_sha256,
        })
    }

    /// Returns the canonical zero-padded segment filename `<start:010>-<end:010>.<ext>`.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError::InvalidLayout`] if `start_height > end_block.height`.
    pub fn canonical_filename(&self) -> Result<String, SegmentCatalogError> {
        format_segment_filename(self.kind, self.start_height, self.end_block.height)
    }
}

/// Cumulative canonical block-fact sequence checkpoint committed at a segment's end block.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct CatalogSequenceCheckpoint {
    /// Final block covered by the checkpoint.
    pub through: BlockId,
    /// Total retained canonical blocks through `through`.
    pub retained_block_count: u64,
    /// Resumable cumulative SHA-256 sequence digest through `through`.
    pub sequence_digest: CanonicalBlockFactsSequenceDigest,
    /// Cumulative logical canonical-fact replay byte budget through `through`.
    pub logical_replay_bytes: u64,
}

impl CatalogSequenceCheckpoint {
    /// Validates internal checkpoint consistency against `expected_end` and `min_retained`.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError::ChainLinkage`] or [`SegmentCatalogError::InvalidFormat`].
    pub fn validate(
        &self,
        expected_end: BlockId,
        min_retained: u64,
    ) -> Result<(), SegmentCatalogError> {
        if self.through != expected_end {
            return Err(SegmentCatalogError::ChainLinkage(
                "catalog sequence checkpoint block id does not match segment end_block".to_owned(),
            ));
        }
        if self.retained_block_count < min_retained {
            return Err(SegmentCatalogError::ChainLinkage(
                "catalog sequence checkpoint retained_block_count is smaller than segment span"
                    .to_owned(),
            ));
        }
        if self.sequence_digest.version() != CanonicalBlockFactsSequenceDigestVersion::V1 {
            return Err(SegmentCatalogError::InvalidFormat(
                "unsupported catalog sequence digest version".to_owned(),
            ));
        }
        if self.sequence_digest.block_count() != self.retained_block_count {
            return Err(SegmentCatalogError::ChainLinkage(
                "catalog sequence digest block_count disagrees with retained_block_count"
                    .to_owned(),
            ));
        }
        if self.logical_replay_bytes == 0 {
            return Err(SegmentCatalogError::ChainLinkage(
                "catalog sequence checkpoint logical_replay_bytes must be positive".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Unified catalog entry binding aligned `ZSHRNG01` and optional `ZSTSUP01`
/// descriptors together with their cumulative checkpoint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SegmentCatalogEntry {
    /// Inclusive first block height covered by all modules in this entry.
    pub start_height: BlockHeight,
    /// Inclusive final block ID covered by all modules in this entry.
    pub end_block: BlockId,
    /// Mandatory settled shielded segment descriptor.
    pub shielded: SegmentFileDescriptor,
    /// Optional settled transparent and metadata supplement descriptor.
    pub supplement: Option<SegmentFileDescriptor>,
    /// Cumulative canonical-fact checkpoint verified at `end_block`.
    pub end_sequence_checkpoint: CatalogSequenceCheckpoint,
}

impl SegmentCatalogEntry {
    /// Validates span consistency across all attached descriptors and the checkpoint.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on descriptor, span, network, or checkpoint mismatch.
    pub fn validate(&self) -> Result<(), SegmentCatalogError> {
        let span_blocks = inclusive_block_count(self.start_height, self.end_block.height)?;
        validate_entry_member(
            &self.shielded,
            SegmentKind::Shielded,
            self.start_height,
            self.end_block,
        )?;
        if let Some(supplement) = &self.supplement {
            validate_entry_member(
                supplement,
                SegmentKind::Supplement,
                self.start_height,
                self.end_block,
            )?;
            if supplement.network != self.shielded.network
                || supplement.artifact_schema_version != self.shielded.artifact_schema_version
            {
                return Err(SegmentCatalogError::ChainLinkage(
                    "supplement descriptor disagrees with shielded network or schema version"
                        .to_owned(),
                ));
            }
        }
        let _ = entry_effective_first_prev_hash(self)?;
        self.end_sequence_checkpoint
            .validate(self.end_block, u64::from(span_blocks))?;
        Ok(())
    }
}

/// Decoupled catalog entry describing one settled `ZSBLKB01` raw-block segment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RawBlockSegmentCatalogEntry {
    /// Inclusive first block height covered by this raw-block segment.
    pub start_height: BlockHeight,
    /// Inclusive final block ID covered by this raw-block segment.
    pub end_block: BlockId,
    /// Settled raw-block segment descriptor (`SegmentKind::RawBlock`).
    pub raw_block: SegmentFileDescriptor,
}

impl RawBlockSegmentCatalogEntry {
    /// Validates span consistency and `ZSBLKB01` descriptor invariants.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on descriptor, kind, or span mismatch.
    pub fn validate(&self) -> Result<(), SegmentCatalogError> {
        let _ = inclusive_block_count(self.start_height, self.end_block.height)?;
        validate_entry_member(
            &self.raw_block,
            SegmentKind::RawBlock,
            self.start_height,
            self.end_block,
        )
    }
}

/// Canonical, portable settled segment catalog shared across host and `wasm32`
/// environments.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SegmentCatalog {
    /// Schema revision ([`SEGMENT_CATALOG_SCHEMA_VERSION`]).
    pub schema_version: u32,
    /// Network shared by all entries in this catalog.
    pub network: Network,
    /// Highest sealed block ID covered by `entries`, or `None` when empty.
    pub sealed_tip: Option<BlockId>,
    /// Strictly contiguous settled core (`ZSHRNG01` + optional `ZSTSUP01`)
    /// segment entries ordered by ascending height.
    pub entries: Vec<SegmentCatalogEntry>,
    /// Optional strictly contiguous settled `ZSBLKB01` raw-block segment
    /// entries ordered by ascending height. When non-empty, covers the exact
    /// same `[first_height ..= sealed_tip]` span as `entries`.
    pub raw_block_entries: Vec<RawBlockSegmentCatalogEntry>,
}

impl SegmentCatalog {
    /// Constructs and validates a [`SegmentCatalog`] from ordered contiguous `entries`
    /// with no raw-block segments.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] if any entry is invalid, non-contiguous, or
    /// belongs to a different network.
    pub fn from_entries(
        network: Network,
        entries: Vec<SegmentCatalogEntry>,
    ) -> Result<Self, SegmentCatalogError> {
        Self::from_entries_with_raw_blocks(network, entries, Vec::new())
    }

    /// Constructs and validates a [`SegmentCatalog`] from ordered contiguous core
    /// `entries` and decoupled `raw_block_entries`.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] if any entry is invalid, non-contiguous,
    /// belongs to a different network, or `raw_block_entries` fails to cover the
    /// exact same `[first_height ..= sealed_tip]` range as `entries`.
    pub fn from_entries_with_raw_blocks(
        network: Network,
        entries: Vec<SegmentCatalogEntry>,
        raw_block_entries: Vec<RawBlockSegmentCatalogEntry>,
    ) -> Result<Self, SegmentCatalogError> {
        let sealed_tip = entries.last().map(|entry| entry.end_block);
        let catalog = Self {
            schema_version: SEGMENT_CATALOG_SCHEMA_VERSION,
            network,
            sealed_tip,
            entries,
            raw_block_entries,
        };
        catalog.validate()?;
        Ok(catalog)
    }

    /// Validates schema version, entry invariants, height contiguity, parent-hash
    /// linkage (when present), monotonic checkpoints, decoupled raw-block coverage,
    /// and `sealed_tip`.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on any structural or linkage failure.
    pub fn validate(&self) -> Result<(), SegmentCatalogError> {
        if self.schema_version != SEGMENT_CATALOG_SCHEMA_VERSION {
            return Err(SegmentCatalogError::InvalidFormat(format!(
                "unsupported segment catalog schema_version {}",
                self.schema_version
            )));
        }
        if self.entries.len() > MAX_CATALOG_ENTRIES
            || self.raw_block_entries.len() > MAX_CATALOG_ENTRIES
        {
            return Err(SegmentCatalogError::InvalidFormat(
                "segment catalog exceeds maximum entry limit".to_owned(),
            ));
        }
        if self.sealed_tip != self.entries.last().map(|entry| entry.end_block) {
            return Err(SegmentCatalogError::ChainLinkage(
                "catalog sealed_tip disagrees with trailing entry end_block".to_owned(),
            ));
        }
        for (idx, entry) in self.entries.iter().enumerate() {
            entry.validate()?;
            if entry.shielded.network != self.network {
                return Err(SegmentCatalogError::ChainLinkage(
                    "catalog entry network disagrees with catalog network".to_owned(),
                ));
            }
            if idx > 0 {
                validate_adjacent_entries(&self.entries[idx - 1], entry)?;
            }
        }
        validate_raw_block_catalog_entries(
            self.network,
            self.entries.first().map(|entry| entry.start_height),
            self.sealed_tip,
            &self.raw_block_entries,
        )?;
        Ok(())
    }

    /// Returns the core catalog entry whose inclusive span contains `height`, if any.
    #[must_use]
    pub fn entry_for_height(&self, height: BlockHeight) -> Option<&SegmentCatalogEntry> {
        let pos = self
            .entries
            .partition_point(|entry| entry.end_block.height < height);
        self.entries
            .get(pos)
            .filter(|entry| entry.start_height <= height && height <= entry.end_block.height)
    }

    /// Returns the decoupled raw-block catalog entry whose inclusive span contains
    /// `height`, if any.
    #[must_use]
    pub fn raw_block_entry_for_height(
        &self,
        height: BlockHeight,
    ) -> Option<&RawBlockSegmentCatalogEntry> {
        let pos = self
            .raw_block_entries
            .partition_point(|entry| entry.end_block.height < height);
        self.raw_block_entries
            .get(pos)
            .filter(|entry| entry.start_height <= height && height <= entry.end_block.height)
    }

    /// Encodes this validated catalog into a deterministic big-endian binary payload.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] if validation fails or capacities overflow.
    pub fn to_binary_vec(&self) -> Result<Vec<u8>, SegmentCatalogError> {
        self.validate()?;
        codec::encode_catalog_binary(self)
    }

    /// Decodes and validates a deterministic binary catalog payload.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on truncated, trailing, or invalid bytes.
    pub fn from_binary_slice(bytes: &[u8]) -> Result<Self, SegmentCatalogError> {
        let catalog = codec::decode_catalog_binary(bytes)?;
        catalog.validate()?;
        Ok(catalog)
    }

    /// Serializes this validated catalog as deterministic pretty-printed JSON.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on validation or serialization failure.
    pub fn to_json_vec(&self) -> Result<Vec<u8>, SegmentCatalogError> {
        self.validate()?;
        codec::encode_catalog_json(self)
    }

    /// Parses and validates a catalog from JSON bytes (`deny_unknown_fields`).
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] on parse, format, or linkage errors.
    pub fn from_json_slice(bytes: &[u8]) -> Result<Self, SegmentCatalogError> {
        let catalog = codec::decode_catalog_json(bytes)?;
        catalog.validate()?;
        Ok(catalog)
    }

    /// Computes the domain-separated SHA-256 commitment over [`Self::to_binary_vec`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError`] if the catalog fails validation.
    pub fn catalog_sha256(&self) -> Result<[u8; 32], SegmentCatalogError> {
        let encoded = self.to_binary_vec()?;
        let mut hasher = Sha256::new();
        hasher.update(CATALOG_HASH_DOMAIN);
        hasher.update(encoded);
        Ok(hasher.finalize().into())
    }

    /// Computes a domain-separated `HMAC-SHA256` authentication tag over [`Self::to_binary_vec`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError::Authentication`] if `key` is empty, or
    /// validation fails.
    pub fn sign_hmac_sha256(&self, key: &[u8]) -> Result<[u8; 32], SegmentCatalogError> {
        if key.is_empty() {
            return Err(SegmentCatalogError::Authentication(
                "segment catalog HMAC key must not be empty".to_owned(),
            ));
        }
        let encoded = self.to_binary_vec()?;
        let mut mac = <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| {
            SegmentCatalogError::Authentication("invalid segment catalog HMAC key".to_owned())
        })?;
        mac.update(CATALOG_HMAC_DOMAIN);
        mac.update(&encoded);
        Ok(mac.finalize().into_bytes().into())
    }

    /// Verifies `expected_mac` in constant time against [`Self::sign_hmac_sha256`].
    ///
    /// # Errors
    ///
    /// Returns [`SegmentCatalogError::Authentication`] if `key` is empty or the tag
    /// does not match.
    pub fn verify_hmac_sha256(
        &self,
        key: &[u8],
        expected_mac: &[u8; 32],
    ) -> Result<(), SegmentCatalogError> {
        let computed = self.sign_hmac_sha256(key)?;
        if computed.ct_eq(expected_mac).unwrap_u8() != 1 {
            return Err(SegmentCatalogError::Authentication(
                "segment catalog HMAC-SHA256 verification failed".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Returns the aligned inclusive end height for a stride beginning at `start_height`.
///
/// # Errors
///
/// Returns [`SegmentCatalogError::InvalidLayout`] if `segment_blocks == 0` or on `u32` overflow.
pub fn aligned_segment_end_height(
    start_height: BlockHeight,
    segment_blocks: u32,
) -> Result<BlockHeight, SegmentCatalogError> {
    if segment_blocks == 0 {
        return Err(SegmentCatalogError::InvalidLayout(
            "segment_blocks stride must be positive".to_owned(),
        ));
    }
    let start_val = start_height.value();
    if start_val == 0 {
        return Ok(BlockHeight::new(0));
    }
    let offset_in_stride = (start_val - 1) % segment_blocks;
    let remaining = segment_blocks - 1 - offset_in_stride;
    let end_val = start_val.checked_add(remaining).ok_or_else(|| {
        SegmentCatalogError::InvalidLayout("aligned segment end height exceeds u32".to_owned())
    })?;
    Ok(BlockHeight::new(end_val))
}

/// Returns `true` when `height` is a non-zero-stride aligned settled segment boundary.
#[must_use]
pub const fn is_aligned_segment_end_height(height: BlockHeight, segment_blocks: u32) -> bool {
    segment_blocks > 0 && height.value().is_multiple_of(segment_blocks)
}

/// Formats `<start:010>-<end:010>.<ext>` after checking height ordering.
///
/// # Errors
///
/// Returns [`SegmentCatalogError::InvalidLayout`] when `start_height > end_height`.
pub fn format_segment_filename(
    kind: SegmentKind,
    start_height: BlockHeight,
    end_height: BlockHeight,
) -> Result<String, SegmentCatalogError> {
    if start_height > end_height {
        return Err(SegmentCatalogError::InvalidLayout(format!(
            "reversed segment range {}..={}",
            start_height.value(),
            end_height.value()
        )));
    }
    Ok(format!(
        "{:0width$}-{:0width$}.{}",
        start_height.value(),
        end_height.value(),
        kind.extension(),
        width = SEGMENT_HEIGHT_DIGITS,
    ))
}

/// Parses `<start:010>-<end:010>.<ext>` strictly for `kind`.
///
/// # Errors
///
/// Returns [`SegmentCatalogError::InvalidLayout`] if path separators, non-ASCII,
/// wrong extension, wrong digit padding, or reversed heights are present.
pub fn parse_segment_filename(
    kind: SegmentKind,
    file_name: &str,
) -> Result<(BlockHeight, BlockHeight), SegmentCatalogError> {
    if file_name.is_empty()
        || file_name == "."
        || file_name == ".."
        || file_name.contains('/')
        || file_name.contains('\\')
        || !file_name.is_ascii()
    {
        return Err(SegmentCatalogError::InvalidLayout(format!(
            "invalid segment filename {file_name:?}"
        )));
    }
    let ext = kind.extension();
    let expected_len = SEGMENT_HEIGHT_DIGITS + 1 + SEGMENT_HEIGHT_DIGITS + 1 + ext.len();
    if file_name.len() != expected_len {
        return Err(SegmentCatalogError::InvalidLayout(format!(
            "invalid segment filename length {file_name:?}"
        )));
    }
    let bytes = file_name.as_bytes();
    let start_str = &file_name[..SEGMENT_HEIGHT_DIGITS];
    let sep = bytes[SEGMENT_HEIGHT_DIGITS];
    let end_offset = SEGMENT_HEIGHT_DIGITS + 1;
    let end_str = &file_name[end_offset..end_offset + SEGMENT_HEIGHT_DIGITS];
    let dot = bytes[end_offset + SEGMENT_HEIGHT_DIGITS];
    let found_ext = &file_name[end_offset + SEGMENT_HEIGHT_DIGITS + 1..];
    if sep != b'-'
        || dot != b'.'
        || found_ext != ext
        || !start_str.bytes().all(|byte| byte.is_ascii_digit())
        || !end_str.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(SegmentCatalogError::InvalidLayout(format!(
            "invalid segment filename syntax {file_name:?}"
        )));
    }
    let start_val = start_str.parse::<u32>().map_err(|_| {
        SegmentCatalogError::InvalidLayout(format!(
            "invalid start height in filename {file_name:?}"
        ))
    })?;
    let end_val = end_str.parse::<u32>().map_err(|_| {
        SegmentCatalogError::InvalidLayout(format!("invalid end height in filename {file_name:?}"))
    })?;
    if start_val > end_val {
        return Err(SegmentCatalogError::InvalidLayout(format!(
            "reversed segment heights in filename {file_name:?}"
        )));
    }
    Ok((BlockHeight::new(start_val), BlockHeight::new(end_val)))
}

/// Returns `true` when `file_name` is a canonical settled segment filename for `subdir`.
#[must_use]
pub fn validate_settled_segment_filename(subdir: &str, file_name: &str) -> bool {
    let kind = if subdir == SegmentKind::Shielded.subdir_name() {
        SegmentKind::Shielded
    } else if subdir == SegmentKind::Supplement.subdir_name() {
        SegmentKind::Supplement
    } else if subdir == SegmentKind::RawBlock.subdir_name() {
        SegmentKind::RawBlock
    } else {
        return false;
    };
    parse_segment_filename(kind, file_name).is_ok()
}

fn resolve_network(network_tag: u32) -> Result<Network, SegmentCatalogError> {
    Network::from_id(network_tag).ok_or_else(|| {
        SegmentCatalogError::InvalidFormat(format!("unknown network tag {network_tag}"))
    })
}

pub(crate) fn inclusive_end_height(
    start_height: BlockHeight,
    block_count: u32,
) -> Result<BlockHeight, SegmentCatalogError> {
    if block_count == 0 {
        return Err(SegmentCatalogError::InvalidFormat(
            "segment block_count must be positive".to_owned(),
        ));
    }
    let end_val = start_height
        .value()
        .checked_add(block_count - 1)
        .ok_or_else(|| {
            SegmentCatalogError::InvalidFormat("segment end height overflows u32".to_owned())
        })?;
    Ok(BlockHeight::new(end_val))
}

pub(crate) fn inclusive_block_count(
    start_height: BlockHeight,
    end_height: BlockHeight,
) -> Result<u32, SegmentCatalogError> {
    if start_height > end_height {
        return Err(SegmentCatalogError::ChainLinkage(format!(
            "segment reversed span {}..={}",
            start_height.value(),
            end_height.value()
        )));
    }
    end_height
        .value()
        .checked_sub(start_height.value())
        .and_then(|diff| diff.checked_add(1))
        .ok_or_else(|| {
            SegmentCatalogError::InvalidFormat("segment block_count overflows u32".to_owned())
        })
}

fn validate_entry_member(
    descriptor: &SegmentFileDescriptor,
    expected_kind: SegmentKind,
    start_height: BlockHeight,
    end_block: BlockId,
) -> Result<(), SegmentCatalogError> {
    if descriptor.kind != expected_kind {
        return Err(SegmentCatalogError::InvalidFormat(
            "segment descriptor kind disagrees with catalog entry slot".to_owned(),
        ));
    }
    descriptor.validate()?;
    if descriptor.start_height != start_height || descriptor.end_block != end_block {
        return Err(SegmentCatalogError::ChainLinkage(
            "segment descriptor span does not match catalog entry".to_owned(),
        ));
    }
    Ok(())
}

fn entry_effective_first_prev_hash(
    entry: &SegmentCatalogEntry,
) -> Result<Option<BlockHash>, SegmentCatalogError> {
    let mut agreed: Option<BlockHash> = None;
    for candidate in [Some(&entry.shielded), entry.supplement.as_ref()]
        .into_iter()
        .flatten()
        .filter_map(|descriptor| descriptor.first_prev_hash)
    {
        if let Some(expected) = agreed
            && candidate != expected
        {
            return Err(SegmentCatalogError::ChainLinkage(
                "segment descriptors disagree on first_prev_hash".to_owned(),
            ));
        }
        agreed = Some(candidate);
    }
    Ok(agreed)
}

fn validate_raw_block_catalog_entries(
    network: Network,
    first_height: Option<BlockHeight>,
    sealed_tip: Option<BlockId>,
    raw_block_entries: &[RawBlockSegmentCatalogEntry],
) -> Result<(), SegmentCatalogError> {
    if raw_block_entries.is_empty() {
        return Ok(());
    }
    let (Some(expected_first), Some(expected_tip)) = (first_height, sealed_tip) else {
        return Err(SegmentCatalogError::ChainLinkage(
            "raw_block_entries present on an empty segment catalog".to_owned(),
        ));
    };
    if raw_block_entries[0].start_height != expected_first {
        return Err(SegmentCatalogError::ChainLinkage(format!(
            "raw_block_entries first height {} disagrees with core first height {}",
            raw_block_entries[0].start_height.value(),
            expected_first.value()
        )));
    }
    if let Some(last) = raw_block_entries.last()
        && last.end_block != expected_tip
    {
        return Err(SegmentCatalogError::ChainLinkage(
            "raw_block_entries trailing end_block disagrees with catalog sealed_tip".to_owned(),
        ));
    }
    for (idx, entry) in raw_block_entries.iter().enumerate() {
        entry.validate()?;
        if entry.raw_block.network != network {
            return Err(SegmentCatalogError::ChainLinkage(
                "raw block catalog entry network disagrees with catalog network".to_owned(),
            ));
        }
        if idx > 0 {
            let prev = &raw_block_entries[idx - 1];
            let expected_next_start =
                prev.end_block
                    .height
                    .value()
                    .checked_add(1)
                    .ok_or_else(|| {
                        SegmentCatalogError::ChainLinkage(
                            "previous raw block segment ends at u32::MAX".to_owned(),
                        )
                    })?;
            if entry.start_height.value() != expected_next_start {
                return Err(SegmentCatalogError::ChainLinkage(format!(
                    "non-contiguous raw block catalog entries: prev ends at {}, next starts at {}",
                    prev.end_block.height.value(),
                    entry.start_height.value()
                )));
            }
            if let Some(next_prev_hash) = entry.raw_block.first_prev_hash
                && next_prev_hash != prev.end_block.hash
            {
                return Err(SegmentCatalogError::ChainLinkage(
                    "next raw block catalog entry first_prev_hash disagrees with prior end_block hash"
                        .to_owned(),
                ));
            }
        }
    }
    Ok(())
}

fn validate_adjacent_entries(
    prev: &SegmentCatalogEntry,
    next: &SegmentCatalogEntry,
) -> Result<(), SegmentCatalogError> {
    let expected_next_start = prev
        .end_block
        .height
        .value()
        .checked_add(1)
        .ok_or_else(|| {
            SegmentCatalogError::ChainLinkage("previous segment ends at u32::MAX".to_owned())
        })?;
    if next.start_height.value() != expected_next_start {
        return Err(SegmentCatalogError::ChainLinkage(format!(
            "non-contiguous segment catalog entries: prev ends at {}, next starts at {}",
            prev.end_block.height.value(),
            next.start_height.value()
        )));
    }
    if next.shielded.artifact_schema_version != prev.shielded.artifact_schema_version {
        return Err(SegmentCatalogError::ChainLinkage(
            "adjacent catalog entries disagree on artifact_schema_version".to_owned(),
        ));
    }
    if let Some(next_prev_hash) = entry_effective_first_prev_hash(next)?
        && next_prev_hash != prev.end_block.hash
    {
        return Err(SegmentCatalogError::ChainLinkage(
            "next catalog entry first_prev_hash disagrees with prior end_block hash".to_owned(),
        ));
    }
    let next_span = u64::from(inclusive_block_count(
        next.start_height,
        next.end_block.height,
    )?);
    let expected_retained = prev
        .end_sequence_checkpoint
        .retained_block_count
        .checked_add(next_span)
        .ok_or_else(|| {
            SegmentCatalogError::ChainLinkage("retained_block_count overflows u64".to_owned())
        })?;
    if next.end_sequence_checkpoint.retained_block_count != expected_retained {
        return Err(SegmentCatalogError::ChainLinkage(
            "non-monotonic or gapped checkpoint retained_block_count".to_owned(),
        ));
    }
    if next.end_sequence_checkpoint.logical_replay_bytes
        <= prev.end_sequence_checkpoint.logical_replay_bytes
    {
        return Err(SegmentCatalogError::ChainLinkage(
            "checkpoint logical_replay_bytes must strictly increase across entries".to_owned(),
        ));
    }
    Ok(())
}
