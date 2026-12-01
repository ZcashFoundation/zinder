//! Store-owned settled supplement history segment adapter (`ZSTSUP01`).
//!
//! Portable codecs, chunk/row index verification, wire splicing, and
//! [`CompactBlockArtifact`](zinder_core::CompactBlockArtifact) reconstruction
//! live in [`zinder_segments::supplement`]; this module binds local regular
//! files, Linux `fs-verity` measurements, scan drop-behind advice, thread-local
//! Zstd decompression/chunk caching, and [`PositionalByteSource`] streaming I/O.

mod reader;
#[cfg(test)]
mod tests;
mod writer;

use std::{io, ops::Deref, path::Path};

use thiserror::Error;
use zinder_core::{BlockHeight, BlockId, Network};

pub(crate) use zinder_segments::supplement::{
    BlockEnvelopeIdentity, encode_block_record, exact_zip317_logical_actions_from_outputs,
    format::{
        CHUNK_INDEX_ENTRY_LEN as SUPPLEMENT_CHUNK_INDEX_ENTRY_LEN,
        HEADER_LEN as SUPPLEMENT_HEADER_LEN, ROW_INDEX_ENTRY_LEN as SUPPLEMENT_ROW_INDEX_ENTRY_LEN,
        TRAILER_LEN as SUPPLEMENT_TRAILER_LEN,
    },
    reconstruct_compact_block_from_proto, transparent_supplement_from_compact,
    validate_and_inspect_shielded_block_wire, validate_shielded_block_wire,
};
pub use zinder_segments::supplement::{
    BlockSupplementRecord, CanonicalBlockSupplement, CanonicalTransactionSupplement,
    CompactBlockSpliceSelection, CompactTransparentSupplementTx,
    DEFAULT_SETTLED_SUPPLEMENT_SEGMENT_MAX_BYTES, ExplicitTransparentFacts,
    SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS, SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS,
    SETTLED_SUPPLEMENT_SEGMENT_MAGIC, SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES,
    SupplementChunkReadStep, SupplementCompressionCodec, SupplementRangePlan,
    SupplementRowIndexSlice, SupplementShieldedAnchors, SupplementSpliceChunkStep,
    SupplementSplicePlan, SupplementTxFeeAndBurn, VerifiedSupplementRowIndexSlice,
};

/// Reconstructs [`zinder_core::CanonicalBlockFacts`] from a block header artifact and a
/// decoded Tag-2 supplement record.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError`] when Tag-2 metadata is missing or malformed.
pub fn reconstruct_canonical_block_facts(
    block_header: zinder_core::BlockHeaderArtifact,
    record: &BlockSupplementRecord,
) -> Result<zinder_core::CanonicalBlockFacts, SettledSupplementSegmentError> {
    zinder_segments::supplement::reconstruct_canonical_block_facts(block_header, record)
        .map_err(Into::into)
}

/// Reconstructs a full [`zinder_core::CompactBlockArtifact`] by combining shielded segment wire
/// bytes with a decoded block supplement record.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError`] if wire validation or decoding fails.
pub fn reconstruct_compact_block_artifact(
    shielded_payload: &[u8],
    supplement: &BlockSupplementRecord,
) -> Result<zinder_core::CompactBlockArtifact, SettledSupplementSegmentError> {
    zinder_segments::supplement::reconstruct_compact_block_artifact(shielded_payload, supplement)
        .map_err(Into::into)
}

/// Splices optional transparent inputs/outputs or wide transaction fees onto a settled shielded
/// `CompactBlock` payload and returns a length-prefixed gRPC frame.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError`] when transparent supplement invariants or wire
/// framing fail.
pub fn splice_compact_block_wire(
    shielded_payload: &[u8],
    transparent_supplement: &[CompactTransparentSupplementTx],
    selection: CompactBlockSpliceSelection,
) -> Result<zinder_proto::compat::lightwalletd::EncodedBlock, SettledSupplementSegmentError> {
    zinder_segments::supplement::splice_compact_block_wire(
        shielded_payload,
        transparent_supplement,
        selection,
    )
    .map_err(Into::into)
}
#[cfg(test)]
pub(crate) use zinder_segments::supplement::{
    format::{self, SupplementSegmentHeaderFields},
    section, wire_splice,
};

pub(crate) use reader::SupplementSpliceRequest;
pub use reader::{
    SettledSupplementSegmentIndex, SettledSupplementSegmentOpenOptions,
    SettledSupplementSegmentReader,
};
pub use writer::{SettledSupplementSegmentWriteOptions, SettledSupplementSegmentWriter};

#[cfg(test)]
pub(crate) fn validate_indices(
    header: &SupplementSegmentHeader,
    codec: SupplementCompressionCodec,
    chunks: &[format::IndexedChunk],
    rows: &[format::DecodedRowIndexEntry],
    streamed: Option<&[[u8; 32]]>,
) -> Result<(), SettledSupplementSegmentError> {
    zinder_segments::supplement::validate_indices(header, codec, chunks, rows, streamed)
        .map_err(Into::into)
}

/// Fixed `128`-byte header of one `ZSTSUP01` settled supplement segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct SupplementSegmentHeader(pub(crate) zinder_segments::SupplementSegmentHeader);

impl SupplementSegmentHeader {
    /// Builds and validates a [`SupplementSegmentHeader`] from explicit field values.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if network, flags, codec, chunk
    /// bounds, or offsets violate `ZSTSUP01` invariants.
    pub fn new(
        fields: zinder_segments::supplement::format::SupplementSegmentHeaderFields,
    ) -> Result<Self, SettledSupplementSegmentError> {
        zinder_segments::SupplementSegmentHeader::new(fields)
            .map(Self)
            .map_err(Into::into)
    }

    /// Decodes a `128`-byte `ZSTSUP01` header and verifies it against `expected`
    /// and `total_len`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if magic, reserved bytes,
    /// codec, bounds, identity pins, or total byte length fail validation.
    pub fn decode(
        bytes: &[u8; SUPPLEMENT_HEADER_LEN],
        expected: &SupplementSegmentIdentity,
        total_len: u64,
    ) -> Result<Self, SettledSupplementSegmentError> {
        zinder_segments::SupplementSegmentHeader::decode(bytes, &expected.as_portable(), total_len)
            .map(Self)
            .map_err(Into::into)
    }

    /// Decodes a `128`-byte `ZSTSUP01` header without checking an external identity.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if magic, reserved bytes,
    /// codec, bounds, or offsets fail structural validation.
    pub fn decode_unchecked(
        bytes: &[u8; SUPPLEMENT_HEADER_LEN],
    ) -> Result<Self, SettledSupplementSegmentError> {
        zinder_segments::SupplementSegmentHeader::decode_unchecked(bytes)
            .map(Self)
            .map_err(Into::into)
    }
}

impl Deref for SupplementSegmentHeader {
    type Target = zinder_segments::SupplementSegmentHeader;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Errors returned while writing, admitting, splicing, or reading a `ZSTSUP01` segment.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SettledSupplementSegmentError {
    /// Underlying filesystem or positional I/O error.
    #[error("settled supplement segment I/O failure: {0}")]
    Io(#[from] io::Error),
    /// Segment framing, header, chunk index, or row index format violation.
    #[error("invalid settled supplement segment format: {0}")]
    InvalidFormat(String),
    /// Unsupported compression codec identifier in the segment header.
    #[error("unsupported settled supplement segment codec id {0}")]
    InvalidCodecId(u16),
    /// Block heights or parent-hash chain linkage failed verification.
    #[error("settled supplement segment chain linkage error: {0}")]
    ChainLinkage(String),
    /// Trailer, index digest, chunk digest, payload digest, `fs-verity`, or section check failed.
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
    /// Opening required kernel `fs-verity` protection on an unprotected segment.
    #[error("settled supplement segment requires Linux fs-verity protection")]
    FsVerityRequired,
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

impl From<zinder_segments::SettledSupplementSegmentError> for SettledSupplementSegmentError {
    #[allow(
        clippy::wildcard_enum_match_arm,
        reason = "Portable SettledSupplementSegmentError in zinder-segments is #[non_exhaustive]."
    )]
    fn from(error: zinder_segments::SettledSupplementSegmentError) -> Self {
        match error {
            zinder_segments::SettledSupplementSegmentError::InvalidFormat(reason) => {
                Self::InvalidFormat(reason)
            }
            zinder_segments::SettledSupplementSegmentError::InvalidCodecId(codec_id) => {
                Self::InvalidCodecId(codec_id)
            }
            zinder_segments::SettledSupplementSegmentError::ChainLinkage(reason) => {
                Self::ChainLinkage(reason)
            }
            zinder_segments::SettledSupplementSegmentError::PayloadIntegrity(reason) => {
                Self::PayloadIntegrity(reason)
            }
            zinder_segments::SettledSupplementSegmentError::PayloadLimitExceeded {
                block_height,
                payload_bytes,
                max_bytes,
            } => Self::PayloadLimitExceeded {
                block_height,
                payload_bytes,
                max_bytes,
            },
            zinder_segments::SettledSupplementSegmentError::HeightOutOfRange {
                height,
                start,
                end,
            } => Self::HeightOutOfRange { height, start, end },
            other => Self::InvalidFormat(other.to_string()),
        }
    }
}

impl From<crate::segment_verity::SegmentVerityError> for SettledSupplementSegmentError {
    fn from(error: crate::segment_verity::SegmentVerityError) -> Self {
        match error {
            crate::segment_verity::SegmentVerityError::Io(source) => Self::Io(source),
            crate::segment_verity::SegmentVerityError::DigestMismatch(reason) => {
                Self::PayloadIntegrity(reason)
            }
        }
    }
}

/// Authenticated interval and integrity pins for one settled `ZSTSUP01` segment.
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
    /// Expected Linux `fs-verity` SHA-256 measurement, when known.
    pub fs_verity_sha256: Option<[u8; 32]>,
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
            fs_verity_sha256: None,
        }
    }

    /// Returns the portable [`zinder_segments::SupplementSegmentIdentity`] projection.
    #[must_use]
    pub const fn as_portable(self) -> zinder_segments::SupplementSegmentIdentity {
        zinder_segments::SupplementSegmentIdentity {
            network: self.network,
            artifact_schema_version: self.artifact_schema_version,
            start_height: self.start_height,
            end_block: self.end_block,
            sha256: self.sha256,
            index_sha256: self.index_sha256,
        }
    }

    /// Reattaches host `fs_verity_sha256` metadata to a portable identity.
    #[must_use]
    pub const fn from_portable(
        portable: zinder_segments::SupplementSegmentIdentity,
        fs_verity_sha256: Option<[u8; 32]>,
    ) -> Self {
        Self {
            network: portable.network,
            artifact_schema_version: portable.artifact_schema_version,
            start_height: portable.start_height,
            end_block: portable.end_block,
            sha256: portable.sha256,
            index_sha256: portable.index_sha256,
            fs_verity_sha256,
        }
    }

    /// Computes the number of contiguous blocks covered by this segment interval.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::ChainLinkage`] if the interval
    /// is reversed or exceeds `u32::MAX` blocks.
    pub fn block_count(&self) -> Result<u32, SettledSupplementSegmentError> {
        self.as_portable().block_count().map_err(Into::into)
    }
}

pub(super) fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}
