//! Sans-I/O codec, wire splice, and range planner for settled supplement
//! segments (`ZSTSUP01`).
//!
//! Each immutable segment covers one contiguous settled height interval with
//! `16`-block `Zstd` level-3 (or uncompressed) chunks of per-block tagged
//! sections:
//! - Tag `1`: compact transparent supplement per block (`tx.index`, `txid`,
//!   `fee_zat`, `vin`, `vout`).
//! - Tag `2`: extensible canonical block and transaction supplement metadata.
//!
//! Cold admission validates `index_sha256 = SHA-256(header || raw_chunk_index ||
//! raw_row_index || trailer)` in `O(index)` without reading compressed chunks,
//! retaining compact `4.5 B/block` in-memory tables (plus optional `64`-row
//! portable page digests).
//!
//! When built with `--no-default-features` (disabling the `zstd` feature),
//! headers, indexes, range/splice plans, `None`-compressed chunks, and
//! `CompactBlock` wire splicing all compile cleanly on `wasm32-unknown-unknown`.

pub mod format;
pub mod index;
pub mod section;
pub mod wire_splice;

use thiserror::Error;
use zinder_core::{BlockHeight, BlockId, Network};

pub use format::{
    CHUNK_INDEX_ENTRY_LEN as SUPPLEMENT_CHUNK_INDEX_ENTRY_LEN,
    DEFAULT_MAX_BYTES as DEFAULT_SETTLED_SUPPLEMENT_SEGMENT_MAX_BYTES,
    DecodedChunkIndexEntry as SupplementChunkIndexEntry,
    DecodedRowIndexEntry as SupplementRowIndexEntry, HEADER_LEN as SUPPLEMENT_HEADER_LEN,
    ROW_INDEX_ENTRY_LEN as SUPPLEMENT_ROW_INDEX_ENTRY_LEN,
    STAGING_CHUNK as SUPPLEMENT_STAGING_CHUNK, SupplementSegmentHeader,
    SupplementSegmentHeaderFields, TRAILER_LEN as SUPPLEMENT_TRAILER_LEN,
    VALIDATION_UNVALIDATED as SUPPLEMENT_VALIDATION_UNVALIDATED,
    ZSTD_COMPRESSION_LEVEL as SUPPLEMENT_ZSTD_COMPRESSION_LEVEL, check_contiguous_block,
    max_chunk_bytes, max_compressed_chunk_bytes, validate_block_payload_limit,
};
pub use index::{
    SettledSupplementSegmentIndex, SupplementChunkDescriptor, SupplementChunkReadStep,
    SupplementRangePlan, SupplementRowIndexSlice, SupplementSpliceChunkStep, SupplementSplicePlan,
    VerifiedSupplementRowIndexSlice, expected_envelope_from_slice, validate_indices,
    verify_index_digest,
};
pub use section::{
    BlockEnvelopeIdentity, BlockSupplementRecord, CanonicalBlockSupplement,
    CanonicalTransactionSupplement, CompactTransparentSupplementTx, ExplicitTransparentFacts,
    ExplicitTransparentFactsLimits, SupplementShieldedAnchors, SupplementTxFeeAndBurn,
    Version7FactsViolation, Version7TransactionFacts, block_hash_wire_to_domain,
    decode_block_record, decode_tag1_only_record, encode_block_record,
    reconstruct_canonical_block_facts, transparent_supplement_from_compact,
};
pub use wire_splice::{
    CompactBlockSpliceSelection, ShieldedWireBlock, SpliceChunkRowsParams,
    SpliceChunkTag1RowsParams, SpliceScratch, SpliceTarget, finish_encoded_frame,
    reconstruct_compact_block_artifact, reconstruct_compact_block_from_proto,
    splice_chunk_rows_ordered, splice_chunk_tag1_rows_ordered, splice_compact_block_wire,
    splice_compact_block_wire_into, validate_and_inspect_shielded_block_wire,
    validate_shielded_block_wire,
};

/// Magic header identifying the `ZSTSUP01` settled supplement segment format.
pub const SETTLED_SUPPLEMENT_SEGMENT_MAGIC: &[u8; 8] = b"ZSTSUP01";

/// Maximum uncompressed payload length accepted for a single block (`16 MiB`).
pub const SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES: usize = 16 * 1024 * 1024;

/// Default number of contiguous blocks grouped into one compressed chunk.
pub const SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS: u16 = 16;

/// Maximum supported number of blocks per chunk (`255 * 16 MiB <= u32::MAX`).
pub const SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS: u16 = 255;

/// Compression codec identifier stored in the `ZSTSUP01` header.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum SupplementCompressionCodec {
    /// Uncompressed chunk payloads (`codec_id = 0`).
    None,
    /// Zstd level-3 compressed chunk payloads (`codec_id = 1`).
    #[default]
    Zstd,
}

impl SupplementCompressionCodec {
    /// Decodes a `ZSTSUP01` header `codec_id`, failing closed on unknown IDs.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidCodecId`] if `codec_id`
    /// is unknown.
    pub const fn from_id(codec_id: u16) -> Result<Self, SettledSupplementSegmentError> {
        match codec_id {
            0 => Ok(Self::None),
            1 => Ok(Self::Zstd),
            _ => Err(SettledSupplementSegmentError::InvalidCodecId(codec_id)),
        }
    }

    /// Returns the numeric `codec_id` written to the `ZSTSUP01` header.
    #[must_use]
    pub const fn id(self) -> u16 {
        match self {
            Self::None => 0,
            Self::Zstd => 1,
        }
    }
}

/// Errors returned while writing, admitting, splicing, or reading a `ZSTSUP01` segment.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SettledSupplementSegmentError {
    /// Segment framing, header, chunk index, or row index format violation.
    #[error("invalid settled supplement segment format: {0}")]
    InvalidFormat(String),
    /// Unsupported compression codec identifier in the segment header.
    #[error("unsupported settled supplement segment codec id {0}")]
    InvalidCodecId(u16),
    /// Block heights or parent-hash chain linkage failed verification.
    #[error("settled supplement segment chain linkage error: {0}")]
    ChainLinkage(String),
    /// Trailer, index digest, chunk digest, payload digest, or section check failed.
    #[error("settled supplement segment payload integrity error: {0}")]
    PayloadIntegrity(String),
    /// Single block or chunk payload exceeded the configured byte bound.
    #[error(
        "block {} supplement payload ({payload_bytes} bytes) exceeds limit ({max_bytes} bytes)",
        block_height.value()
    )]
    PayloadLimitExceeded {
        /// Height of the oversized block.
        block_height: BlockHeight,
        /// Payload length in bytes.
        payload_bytes: usize,
        /// Configured maximum in bytes.
        max_bytes: usize,
    },
    /// Requested height range falls outside the segment's admitted coverage or order.
    #[error(
        "requested height {} is outside segment coverage [{}, {}]",
        height.value(),
        start.value(),
        end.value()
    )]
    HeightOutOfRange {
        /// Out-of-bounds height in the request.
        height: BlockHeight,
        /// Segment first covered height.
        start: BlockHeight,
        /// Segment last covered height.
        end: BlockHeight,
    },
}

/// Portable interval and integrity pins for one settled `ZSTSUP01` segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SupplementSegmentIdentity {
    /// Network the segment belongs to.
    pub network: Network,
    /// Schema revision of the `CompactBlock` artifact paired with this segment.
    pub artifact_schema_version: u16,
    /// First block height covered by the segment (inclusive).
    pub start_height: BlockHeight,
    /// Last block covered by the segment (inclusive).
    pub end_block: BlockId,
    /// Trailing SHA-256 digest over all preceding segment bytes.
    pub sha256: [u8; 32],
    /// SHA-256 digest over header, raw chunk index, raw row index, and trailer (`O(index)` cold admission pin).
    pub index_sha256: [u8; 32],
}

impl SupplementSegmentIdentity {
    /// Creates an uncommitted interval span before writing a new segment.
    #[must_use]
    pub const fn span(
        network: Network,
        artifact_schema_version: u16,
        start_height: BlockHeight,
        end_block: BlockId,
    ) -> Self {
        Self {
            network,
            artifact_schema_version,
            start_height,
            end_block,
            sha256: [0; 32],
            index_sha256: [0; 32],
        }
    }

    /// Computes the number of contiguous blocks covered by this segment interval.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::ChainLinkage`] if the interval
    /// is reversed or exceeds `u32::MAX` blocks.
    pub fn block_count(&self) -> Result<u32, SettledSupplementSegmentError> {
        let span = self
            .end_block
            .height
            .value()
            .checked_sub(self.start_height.value())
            .ok_or_else(|| {
                SettledSupplementSegmentError::ChainLinkage(
                    "reversed supplement segment interval".to_owned(),
                )
            })?;
        span.checked_add(1).ok_or_else(|| {
            SettledSupplementSegmentError::ChainLinkage(
                "supplement segment interval exceeds u32 height span".to_owned(),
            )
        })
    }
}
