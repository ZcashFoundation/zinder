//! Sans-I/O codec, range planner, and verification index for settled raw block
//! body segments (`ZSBLKB01`).
//!
//! Each immutable segment covers one contiguous settled height interval with:
//! - `[0..128)`: Fixed big-endian [`RawBlockSegmentHeader`] (`ZSBLKB01`).
//! - `[slab_offset..tx_table_offset)`: `Slab 0` storing each consensus raw
//!   block once (`None` uncompressed or `Zstd`-3 compressed).
//! - `[tx_table_offset..row_index_offset)`: Flat `40`-byte per-transaction
//!   slice table `(tx_offset, tx_len, tx_sha256)`.
//! - `[row_index_offset..trailer_offset)`: `128`-byte per-block row index entries.
//! - `[trailer_offset..trailer_offset + 32)`: Whole-body SHA-256 trailer.
//!
//! Cold admission validates `index_sha256 = SHA-256(header || raw_tx_table ||
//! raw_row_index || trailer)` in `O(index)` without reading `Slab 0`, retaining
//! `20 B/block` compact rows (plus optional `64`-row / `256`-tx portable digests).
//!
//! When built with `--no-default-features` (disabling `zstd`), headers,
//! indexes, read plans, and uncompressed (`RawBlockCodec::None`) frames all
//! compile and run cleanly on `wasm32-unknown-unknown`.

pub mod format;
pub mod index;

use thiserror::Error;
use zinder_core::{BlockHeight, BlockId, Network};

pub use format::{
    DEFAULT_MAX_SLAB_BYTES as DEFAULT_SETTLED_RAW_BLOCK_SEGMENT_MAX_SLAB_BYTES,
    FRAME_PREFIX_LEN as RAW_FRAME_PREFIX_LEN, HEADER_LEN as RAW_HEADER_LEN,
    MAX_COMPRESSED_PAYLOAD_BYTES as MAX_RAW_COMPRESSED_PAYLOAD_BYTES,
    MAX_SEGMENT_TX_ENTRIES as MAX_RAW_SEGMENT_TX_ENTRIES, MAX_SLAB_BYTES as MAX_RAW_SLAB_BYTES,
    ROW_INDEX_ENTRY_LEN as RAW_ROW_INDEX_ENTRY_LEN, RawBlockSegmentHeader,
    RawBlockSegmentHeaderFields, TRAILER_LEN as RAW_TRAILER_LEN,
    TX_SLICE_ENTRY_LEN as RAW_TX_SLICE_ENTRY_LEN,
};
pub use index::{
    RawBlockReadPlan, RawBlockRowIndexSlice, RawBlockTxDigestsPlan, RawBlockTxTableSlice,
    RawTransactionReadPlan, SettledRawBlockSegmentIndex, VerifiedRawBlockRowIndexSlice,
    VerifiedRawBlockTxTableSlice, verify_index_digest,
};

/// Magic header identifying the `ZSBLKB01` settled raw block segment format.
pub const SETTLED_RAW_BLOCK_SEGMENT_MAGIC: &[u8; 8] = b"ZSBLKB01";

/// Maximum uncompressed consensus raw block length accepted for one block (`16 MiB`).
pub const SETTLED_RAW_BLOCK_SEGMENT_MAX_BLOCK_BYTES: usize = 16 * 1024 * 1024;

/// Errors returned while writing, admitting, or reading a `ZSBLKB01` segment.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SettledRawBlockSegmentError {
    /// Segment framing, header, transaction slice table, or row index violation.
    #[error("invalid settled raw block segment format: {0}")]
    InvalidFormat(String),
    /// Block heights or parent-hash chain linkage failed verification.
    #[error("settled raw block segment chain linkage error: {0}")]
    ChainLinkage(String),
    /// Trailer, index digest, payload digest, uncompressed digest, transaction
    /// digest, or codec decode check failed.
    #[error("settled raw block segment payload integrity error: {0}")]
    PayloadIntegrity(String),
    /// Single block raw payload exceeded [`SETTLED_RAW_BLOCK_SEGMENT_MAX_BLOCK_BYTES`].
    #[error(
        "block {} raw payload ({payload_bytes} bytes) exceeds limit ({max_bytes} bytes)",
        block_height.value()
    )]
    PayloadLimitExceeded {
        /// Height of the oversized block.
        block_height: BlockHeight,
        /// Uncompressed consensus block length in bytes.
        payload_bytes: usize,
        /// Configured single-block maximum in bytes.
        max_bytes: usize,
    },
    /// Requested height falls outside the segment's admitted coverage.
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
    /// Requested block-local transaction index is out of range for the block.
    #[error(
        "requested transaction index {tx_index} at height {} exceeds transaction count {tx_count}",
        height.value()
    )]
    TransactionIndexOutOfRange {
        /// Block height in the request.
        height: BlockHeight,
        /// Out-of-bounds transaction index.
        tx_index: u32,
        /// Total transactions recorded for the block.
        tx_count: u32,
    },
}

/// Payload compression codec applied to each block stored in `Slab 0`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum RawBlockCodec {
    /// Store consensus raw block bytes uncompressed (`codec_id = 0`).
    None,
    /// Compress each consensus raw block independently with `Zstd` level 3 (`codec_id = 1`).
    #[default]
    Zstd,
}

impl RawBlockCodec {
    /// Returns the numeric codec identifier written to the segment header.
    #[must_use]
    pub const fn id(self) -> u16 {
        match self {
            Self::None => 0,
            Self::Zstd => 1,
        }
    }

    /// Decodes a header codec identifier, returning `None` if unsupported.
    #[must_use]
    pub const fn from_id(codec_id: u16) -> Option<Self> {
        match codec_id {
            0 => Some(Self::None),
            1 => Some(Self::Zstd),
            _ => None,
        }
    }

    /// Returns the canonical lowercase codec label (`"none"` or `"zstd"`).
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Zstd => "zstd",
        }
    }
}

/// Portable interval and integrity pins for one settled `ZSBLKB01` segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RawBlockSegmentIdentity {
    /// Network the segment belongs to.
    pub network: Network,
    /// Payload compression codec recorded in the segment header.
    pub codec: RawBlockCodec,
    /// First block height covered by the segment (inclusive).
    pub start_height: BlockHeight,
    /// Last block covered by the segment (inclusive).
    pub end_block: BlockId,
    /// Trailing SHA-256 digest over all preceding segment bytes.
    pub sha256: [u8; 32],
    /// SHA-256 digest over header, raw tx slice table, raw row index, and
    /// trailer (`O(index)` cold admission pin).
    pub index_sha256: [u8; 32],
}

impl RawBlockSegmentIdentity {
    /// Creates an uncommitted interval span before writing a new segment.
    #[must_use]
    pub const fn span(
        network: Network,
        codec: RawBlockCodec,
        start_height: BlockHeight,
        end_block: BlockId,
    ) -> Self {
        Self {
            network,
            codec,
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
    /// Returns [`SettledRawBlockSegmentError::ChainLinkage`] on reversed intervals
    /// or [`SettledRawBlockSegmentError::InvalidFormat`] when exceeding the maximum
    /// segment block bound.
    pub fn block_count(&self) -> Result<u32, SettledRawBlockSegmentError> {
        let span = self
            .end_block
            .height
            .value()
            .checked_sub(self.start_height.value())
            .ok_or_else(|| {
                SettledRawBlockSegmentError::ChainLinkage(
                    "reversed raw block segment interval".to_owned(),
                )
            })?;
        let count = span.checked_add(1).ok_or_else(|| {
            SettledRawBlockSegmentError::ChainLinkage(
                "raw block segment interval exceeds u32 height span".to_owned(),
            )
        })?;
        if count > format::MAX_SEGMENT_BLOCKS {
            return Err(SettledRawBlockSegmentError::InvalidFormat(format!(
                "raw block segment block count {count} exceeds maximum {}",
                format::MAX_SEGMENT_BLOCKS
            )));
        }
        Ok(count)
    }
}

/// Byte slice bounds of one consensus transaction within its uncompressed block.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RawBlockTransactionSlice {
    /// Zero-based byte offset of the serialized transaction inside the block.
    pub offset: u32,
    /// Serialized transaction byte length.
    pub len: u32,
}

impl RawBlockTransactionSlice {
    /// Creates a transaction slice descriptor from block-relative offset and length.
    #[must_use]
    pub const fn new(offset: u32, len: u32) -> Self {
        Self { offset, len }
    }
}
