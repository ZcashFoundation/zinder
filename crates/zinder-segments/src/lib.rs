//! Portable, sans-I/O settled segment codecs, byte-interval planners,
//! SHA-256 authenticators, and unified catalog definitions for Zinder.
//!
//! `zinder-segments` contains zero filesystem handles, `RocksDB` state, Linux
//! `fs-verity` ioctls, or network/gRPC transport dependencies, and compiles
//! cleanly for `wasm32-unknown-unknown` with `--no-default-features`.
//!
//! Supported formats:
//! - `ZSHRNG01` ([`shielded`]): settled shielded `CompactBlock` segments.
//! - `ZSTSUP01` ([`supplement`]): settled transparent and canonical metadata
//!   supplement segments and byte-level `CompactBlock` wire splicing.
//! - `ZSBLKB01` ([`raw_block`]): settled consensus raw block and transaction
//!   slice segments.
//! - [`catalog`]: unified portable [`SegmentCatalog`] descriptors, canonical
//!   offsets, deterministic binary/JSON codecs, and HMAC-SHA256 verification.

use serde::{Deserialize, Serialize};

pub mod catalog;
pub mod pool_availability;
pub mod pool_catalog;
pub mod raw_block;
pub mod shielded;
pub mod splitter;
pub mod supplement;
#[cfg(feature = "zstd")]
pub mod zstd_codec;

pub use catalog::{
    CatalogSequenceCheckpoint, RAW_BLOCK_SEGMENT_DIR, RAW_BLOCK_SEGMENT_EXT,
    RawBlockSegmentCatalogEntry, SEGMENT_CATALOG_BINARY_FORMAT_VERSION,
    SEGMENT_CATALOG_JSON_FORMAT, SEGMENT_CATALOG_SCHEMA_VERSION, SHIELDED_SEGMENT_DIR,
    SHIELDED_SEGMENT_EXT, SUPPLEMENT_SEGMENT_DIR, SUPPLEMENT_SEGMENT_EXT, SegmentByteSpan,
    SegmentCatalog, SegmentCatalogEntry, SegmentCatalogError, SegmentCodec, SegmentFileDescriptor,
    SegmentFormatMetadata, SegmentKind, SegmentOffsets, aligned_segment_end_height,
    format_segment_filename, is_aligned_segment_end_height, parse_segment_filename,
    validate_settled_segment_filename,
};
pub use pool_availability::{
    AvailabilityArtifactRef, AvailabilityEnvelopeV1, AvailabilityRecordV1, AvailabilitySignatureV1,
    AvailabilityStatus, DEFAULT_AVAILABILITY_TTL_SECONDS, MAX_AVAILABILITY_CLOCK_SKEW_SECONDS,
    MAX_AVAILABILITY_ENVELOPE_BYTES, MAX_AVAILABILITY_LIFETIME_SECONDS,
    POOL_AVAILABILITY_ENVELOPE_FORMAT, POOL_AVAILABILITY_RECORD_FORMAT,
    POOL_AVAILABILITY_SIGNATURE_DOMAIN, PoolAvailabilityError, VerifiedAvailability,
    availability_signing_message,
};
pub use pool_catalog::{
    MAX_POOL_CATALOG_BYTES, POOL_AVAILABILITY_FILE_NAME, POOL_CATALOG_FORMAT,
    POOL_CATALOG_SCHEMA_VERSION, POOL_CATALOGS_PREFIX, POOL_CHECKPOINTS_PREFIX,
    POOL_OBJECTS_PREFIX, POOL_TRACKS_PREFIX, PoolCatalogError, PoolCatalogV1, PoolCoreSegmentEntry,
    PoolRawBlockSegmentEntry, PoolSegmentPin, pool_catalog_relative_path,
    pool_checkpoint_file_relative_path, pool_object_relative_path,
    pool_track_availability_relative_path, validate_safe_relative_path, validate_track_id,
};
pub use raw_block::{
    DEFAULT_SETTLED_RAW_BLOCK_SEGMENT_MAX_SLAB_BYTES, RawBlockCodec, RawBlockReadPlan,
    RawBlockRowIndexSlice, RawBlockSegmentHeader, RawBlockSegmentIdentity,
    RawBlockTransactionSlice, RawBlockTxDigestsPlan, RawBlockTxTableSlice, RawTransactionReadPlan,
    SETTLED_RAW_BLOCK_SEGMENT_MAGIC, SETTLED_RAW_BLOCK_SEGMENT_MAX_BLOCK_BYTES,
    SettledRawBlockSegmentError, SettledRawBlockSegmentIndex, VerifiedRawBlockRowIndexSlice,
    VerifiedRawBlockTxTableSlice,
};
pub use shielded::{
    BoundedShieldedRangePlan, DEFAULT_SETTLED_SHIELDED_SEGMENT_MAX_SLAB_BYTES, PoolPresenceMask,
    SEGMENT_FLAG_RESERVED_SHIFTED_EPK, SETTLED_SHIELDED_SEGMENT_MAGIC,
    SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES, SettledShieldedSegmentError,
    SettledShieldedSegmentIndex, ShieldedBatchReadRequest, ShieldedBoundedBatchReadRequest,
    ShieldedFetchedSlab, ShieldedFrameCheck, ShieldedFrameCheckTimer, ShieldedIndexSlice,
    ShieldedPlanExecution, ShieldedProjectionSelection, ShieldedRangeByteBudget, ShieldedRangePlan,
    ShieldedReadScratch, ShieldedReadStep, ShieldedSegmentHeader, ShieldedSegmentIdentity,
    ShieldedSlabDecodeRequest, VerifiedShieldedIndexSlice, is_passthrough_shielded_block_wire,
    project_shielded_block_wire, project_shielded_block_wire_with_scratch,
};
pub use splitter::{
    CoreBlockSplitMetrics, CoreSplitPolicy, CoreStrideSplitter, DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
    DEFAULT_SEGMENT_STRIDE_BLOCKS, HARD_MAX_SETTLED_SEGMENT_BYTES, RawBlockSplitMetrics,
    RawSplitPolicy, RawStrideSplitter, SegmentSplitError, SplitSpan, SplitStep,
    predicted_raw_segment_bytes, predicted_shielded_segment_bytes,
    predicted_supplement_segment_bytes, shielded_frame_bytes,
};
pub use supplement::{
    BlockSupplementRecord, CanonicalBlockSupplement, CanonicalTransactionSupplement,
    CompactBlockSpliceSelection, CompactTransparentSupplementTx,
    DEFAULT_SETTLED_SUPPLEMENT_SEGMENT_MAX_BYTES, ExplicitTransparentFacts,
    ExplicitTransparentFactsLimits, SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS,
    SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS, SETTLED_SUPPLEMENT_SEGMENT_MAGIC,
    SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES, SettledSupplementSegmentError,
    SettledSupplementSegmentIndex, SupplementChunkReadStep, SupplementCompressionCodec,
    SupplementRangePlan, SupplementRowIndexSlice, SupplementSegmentHeader,
    SupplementSegmentIdentity, SupplementShieldedAnchors, SupplementSpliceChunkStep,
    SupplementSplicePlan, SupplementTxFeeAndBurn, VerifiedSupplementRowIndexSlice,
    Version7TransactionFacts, reconstruct_canonical_block_facts,
    reconstruct_compact_block_artifact, splice_compact_block_wire,
};

/// Half-open byte interval `[offset, offset + len)` within a segment artifact.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ByteRange {
    /// Starting byte offset relative to the beginning of the segment.
    pub offset: u64,
    /// Number of contiguous bytes covered by the range.
    pub len: usize,
}

impl ByteRange {
    /// Creates a byte range starting at `offset` spanning `len` bytes.
    #[must_use]
    pub const fn new(offset: u64, len: usize) -> Self {
        Self { offset, len }
    }

    /// Returns the exclusive end offset, or `None` on `u64` overflow.
    #[must_use]
    pub fn end(&self) -> Option<u64> {
        u64::try_from(self.len)
            .ok()
            .and_then(|span| self.offset.checked_add(span))
    }

    /// Returns whether this range covers zero bytes.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// Ordering along the canonical block-height axis.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HeightOrder {
    /// From lowest block height to highest block height.
    Ascending,
    /// From highest block height to lowest block height.
    Descending,
}

/// Integrity policy governing lazily fetched index slices.
///
/// Portable environments (`wasm32`, object storage, `PostgreSQL` slices) pin
/// every index page with SHA-256 digests computed at header admission time.
/// Host adapters backed by an immutable kernel digest (such as Linux `fs-verity`)
/// may select [`Self::ExternallyAuthenticated`] to read exact sub-page byte
/// slices without redundant page hashing.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum IndexPageIntegrity {
    /// Compute and enforce per-page SHA-256 digests across index pages.
    #[default]
    PortablePageDigests,
    /// Backing storage enforces immutability and authenticity out-of-band.
    ExternallyAuthenticated,
}
