//! Store-owned settled supplement history segment adapter (`ZSTSUP01`).
//!
//! Portable codecs, chunk/row index verification, wire splicing, and
//! [`CompactBlockArtifact`](zinder_core::CompactBlockArtifact) reconstruction
//! live in [`zinder_segment_format::supplement`]; this module binds local regular
//! files, Linux `fs-verity` measurements, scan drop-behind advice, thread-local
//! Zstd decompression/chunk caching, and [`PositionalByteSource`] streaming I/O.

mod reader;
#[cfg(test)]
mod tests;
mod writer;

use std::{io, ops::Deref, path::Path};

use thiserror::Error;
use zinder_core::{BlockHeight, BlockId, Network};

use crate::{
    canonical_store::settled_segments::{
        file_container::{SegmentContainerError, SegmentContainerIdentity, SegmentContainerSpec},
        layout::SettledSegmentKind,
    },
    positional_source::ByteRange,
};

pub use zinder_segment_format::supplement::CompactBlockSpliceSelection;
#[cfg(test)]
pub(crate) use zinder_segment_format::supplement::SETTLED_SUPPLEMENT_SEGMENT_MAGIC;
pub(crate) use zinder_segment_format::supplement::{
    BlockEnvelopeIdentity, BlockSupplementRecord, CanonicalBlockSupplement,
    CanonicalTransactionSupplement, CompactTransparentSupplementTx,
    DEFAULT_SETTLED_SUPPLEMENT_SEGMENT_MAX_BYTES, ExplicitTransparentFacts,
    SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS, SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS,
    SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES, SupplementChunkReadStep,
    SupplementCompressionCodec, SupplementRangePlan, SupplementRowIndexSlice,
    SupplementShieldedAnchors, SupplementSpliceChunkStep, SupplementSplicePlan,
    SupplementTxFeeAndBurn, VerifiedSupplementRowIndexSlice, Version7TransactionFacts,
    encode_block_record,
    format::{
        CHUNK_INDEX_ENTRY_LEN as SUPPLEMENT_CHUNK_INDEX_ENTRY_LEN,
        HEADER_LEN as SUPPLEMENT_HEADER_LEN, ROW_INDEX_ENTRY_LEN as SUPPLEMENT_ROW_INDEX_ENTRY_LEN,
        TRAILER_LEN as SUPPLEMENT_TRAILER_LEN,
    },
    reconstruct_compact_block_from_proto, transparent_supplement_from_compact,
    validate_and_inspect_shielded_block_wire, validate_shielded_block_wire,
};

pub(crate) fn reconstruct_canonical_block_facts(
    block_header: zinder_core::BlockHeaderArtifact,
    record: &BlockSupplementRecord,
) -> Result<zinder_core::CanonicalBlockFacts, SettledSupplementSegmentError> {
    zinder_segment_format::supplement::reconstruct_canonical_block_facts(block_header, record)
        .map_err(Into::into)
}

pub(crate) fn reconstruct_compact_block_artifact(
    shielded_payload: &[u8],
    supplement: &BlockSupplementRecord,
) -> Result<zinder_core::CompactBlockArtifact, SettledSupplementSegmentError> {
    zinder_segment_format::supplement::reconstruct_compact_block_artifact(
        shielded_payload,
        supplement,
    )
    .map_err(Into::into)
}

pub(crate) fn splice_compact_block_wire(
    shielded_payload: &[u8],
    transparent_supplement: &[CompactTransparentSupplementTx],
    selection: CompactBlockSpliceSelection,
) -> Result<zinder_proto::compat::lightwalletd::EncodedBlock, SettledSupplementSegmentError> {
    zinder_segment_format::supplement::splice_compact_block_wire(
        shielded_payload,
        transparent_supplement,
        selection,
    )
    .map_err(Into::into)
}
#[cfg(test)]
pub(crate) use zinder_segment_format::supplement::{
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
    zinder_segment_format::supplement::validate_indices(header, codec, chunks, rows, streamed)
        .map_err(Into::into)
}

/// Fixed `128`-byte header of one `ZSTSUP01` settled supplement segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub(crate) struct SupplementSegmentHeader(
    pub(crate) zinder_segment_format::SupplementSegmentHeader,
);

impl SupplementSegmentHeader {
    pub(crate) fn new(
        fields: zinder_segment_format::supplement::format::SupplementSegmentHeaderFields,
    ) -> Result<Self, SettledSupplementSegmentError> {
        zinder_segment_format::SupplementSegmentHeader::new(fields)
            .map(Self)
            .map_err(Into::into)
    }

    pub(crate) fn decode(
        bytes: &[u8; SUPPLEMENT_HEADER_LEN],
        expected: &SupplementSegmentIdentity,
        total_len: u64,
    ) -> Result<Self, SettledSupplementSegmentError> {
        zinder_segment_format::SupplementSegmentHeader::decode(
            bytes,
            &expected.as_portable(),
            total_len,
        )
        .map(Self)
        .map_err(Into::into)
    }

    #[cfg(test)]
    pub(crate) fn decode_unchecked(
        bytes: &[u8; SUPPLEMENT_HEADER_LEN],
    ) -> Result<Self, SettledSupplementSegmentError> {
        zinder_segment_format::SupplementSegmentHeader::decode_unchecked(bytes)
            .map(Self)
            .map_err(Into::into)
    }
}

impl Deref for SupplementSegmentHeader {
    type Target = zinder_segment_format::SupplementSegmentHeader;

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

impl From<zinder_segment_format::SettledSupplementSegmentError> for SettledSupplementSegmentError {
    #[allow(
        clippy::wildcard_enum_match_arm,
        reason = "Portable SettledSupplementSegmentError in zinder-segment-format is #[non_exhaustive]."
    )]
    fn from(error: zinder_segment_format::SettledSupplementSegmentError) -> Self {
        match error {
            zinder_segment_format::SettledSupplementSegmentError::InvalidFormat(reason) => {
                Self::InvalidFormat(reason)
            }
            zinder_segment_format::SettledSupplementSegmentError::InvalidCodecId(codec_id) => {
                Self::InvalidCodecId(codec_id)
            }
            zinder_segment_format::SettledSupplementSegmentError::ChainLinkage(reason) => {
                Self::ChainLinkage(reason)
            }
            zinder_segment_format::SettledSupplementSegmentError::PayloadIntegrity(reason) => {
                Self::PayloadIntegrity(reason)
            }
            zinder_segment_format::SettledSupplementSegmentError::PayloadLimitExceeded {
                block_height,
                payload_bytes,
                max_bytes,
            } => Self::PayloadLimitExceeded {
                block_height,
                payload_bytes,
                max_bytes,
            },
            zinder_segment_format::SettledSupplementSegmentError::HeightOutOfRange {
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

    /// Returns the portable [`zinder_segment_format::SupplementSegmentIdentity`] projection.
    #[must_use]
    pub const fn as_portable(self) -> zinder_segment_format::SupplementSegmentIdentity {
        zinder_segment_format::SupplementSegmentIdentity {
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
        portable: zinder_segment_format::SupplementSegmentIdentity,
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

impl SegmentContainerError for SettledSupplementSegmentError {
    fn invalid_format(reason: String) -> Self {
        Self::InvalidFormat(reason)
    }

    fn payload_integrity(reason: String) -> Self {
        Self::PayloadIntegrity(reason)
    }

    fn fs_verity_required() -> Self {
        Self::FsVerityRequired
    }
}

impl SegmentContainerIdentity for SupplementSegmentIdentity {
    fn sha256(&self) -> [u8; 32] {
        self.sha256
    }

    fn fs_verity_sha256(&self) -> Option<[u8; 32]> {
        self.fs_verity_sha256
    }

    fn sealed(self, sha256: [u8; 32], index_sha256: [u8; 32], fs_verity_sha256: [u8; 32]) -> Self {
        Self {
            sha256,
            index_sha256,
            fs_verity_sha256: Some(fs_verity_sha256),
            ..self
        }
    }
}

/// Host file container binding for `ZSTSUP01` segments.
pub(crate) struct SupplementSegmentContainer;

impl SegmentContainerSpec for SupplementSegmentContainer {
    const KIND: SettledSegmentKind = SettledSegmentKind::Supplement;
    const PRECHECK_TRAILER_ON_ADMIT: bool = false;

    type Identity = SupplementSegmentIdentity;
    type Error = SettledSupplementSegmentError;
    type Header = SupplementSegmentHeader;

    fn check_total_len(total_len: u64) -> Result<(), SettledSupplementSegmentError> {
        let min_len =
            u64::try_from(SUPPLEMENT_HEADER_LEN + SUPPLEMENT_TRAILER_LEN).map_err(|_| {
                SettledSupplementSegmentError::InvalidFormat("header size overflow".to_owned())
            })?;
        if total_len < min_len {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement segment file truncated before header/trailer".to_owned(),
            ));
        }
        Ok(())
    }

    fn decode_header(
        bytes: &[u8; SUPPLEMENT_HEADER_LEN],
        expected: &SupplementSegmentIdentity,
        total_len: u64,
    ) -> Result<SupplementSegmentHeader, SettledSupplementSegmentError> {
        SupplementSegmentHeader::decode(bytes, expected, total_len)
    }

    fn index_and_trailer_range(
        header: &SupplementSegmentHeader,
    ) -> Result<ByteRange, SettledSupplementSegmentError> {
        header.indexes_and_trailer_range().map_err(Into::into)
    }

    fn trailer_range(
        header: &SupplementSegmentHeader,
    ) -> Result<ByteRange, SettledSupplementSegmentError> {
        header.trailer_range().map_err(Into::into)
    }

    fn admit_existing(
        target: &Path,
        identity: &SupplementSegmentIdentity,
    ) -> Result<(), SettledSupplementSegmentError> {
        SettledSupplementSegmentReader::open(
            target,
            identity,
            SettledSupplementSegmentOpenOptions::default(),
        )
        .map(drop)
    }
}
