//! Store-owned settled raw block body segment adapter (`ZSBLKB01`).
//!
//! Portable codecs, transaction slice verification, and sans-I/O read planning
//! live in [`zinder_segment_format::raw_block`]; this module binds local regular
//! files, Linux `fs-verity` measurements, scan drop-behind advice, and
//! [`PositionalByteSource`] streaming I/O.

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

#[cfg(test)]
pub(crate) use zinder_segment_format::raw_block::format::{self, RawBlockSegmentHeaderFields};
pub(crate) use zinder_segment_format::raw_block::{
    DEFAULT_SETTLED_RAW_BLOCK_SEGMENT_MAX_SLAB_BYTES, MAX_RAW_COMPRESSED_PAYLOAD_BYTES,
    MAX_RAW_SEGMENT_TX_ENTRIES, MAX_RAW_SLAB_BYTES, RAW_FRAME_PREFIX_LEN, RAW_HEADER_LEN,
    RAW_ROW_INDEX_ENTRY_LEN, RAW_TRAILER_LEN, RAW_TX_SLICE_ENTRY_LEN, RawBlockCodec,
    RawBlockReadPlan, RawBlockRowIndexSlice, RawBlockTransactionSlice, RawBlockTxDigestsPlan,
    RawBlockTxTableSlice, RawTransactionReadPlan, SETTLED_RAW_BLOCK_SEGMENT_MAX_BLOCK_BYTES,
    VerifiedRawBlockRowIndexSlice, VerifiedRawBlockTxTableSlice,
};

pub use reader::{
    SettledRawBlockSegmentIndex, SettledRawBlockSegmentOpenOptions, SettledRawBlockSegmentReader,
};
pub use writer::SettledRawBlockSegmentWriter;

/// Fixed `128`-byte header of one `ZSBLKB01` settled raw block segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub(crate) struct RawBlockSegmentHeader(pub(crate) zinder_segment_format::RawBlockSegmentHeader);

impl RawBlockSegmentHeader {
    pub(crate) fn new(
        fields: zinder_segment_format::raw_block::format::RawBlockSegmentHeaderFields,
    ) -> Result<Self, SettledRawBlockSegmentError> {
        zinder_segment_format::RawBlockSegmentHeader::new(fields)
            .map(Self)
            .map_err(Into::into)
    }

    pub(crate) fn decode(
        bytes: &[u8; RAW_HEADER_LEN],
        expected: &RawBlockSegmentIdentity,
        total_len: u64,
    ) -> Result<Self, SettledRawBlockSegmentError> {
        zinder_segment_format::RawBlockSegmentHeader::decode(
            bytes,
            &expected.as_portable(),
            total_len,
        )
        .map(Self)
        .map_err(Into::into)
    }
}

impl Deref for RawBlockSegmentHeader {
    type Target = zinder_segment_format::RawBlockSegmentHeader;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Errors returned while writing, admitting, or reading a `ZSBLKB01` segment.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SettledRawBlockSegmentError {
    /// Underlying filesystem or positional I/O error.
    #[error("settled raw block segment I/O failure: {0}")]
    Io(#[from] io::Error),
    /// Segment framing, header, transaction slice table, or row index violation.
    #[error("invalid settled raw block segment format: {0}")]
    InvalidFormat(String),
    /// Block heights or parent-hash chain linkage failed verification.
    #[error("settled raw block segment chain linkage error: {0}")]
    ChainLinkage(String),
    /// Trailer, index digest, payload digest, uncompressed digest, transaction
    /// digest, codec decode, or `fs-verity` measurement failed.
    #[error("settled raw block segment payload integrity error: {0}")]
    PayloadIntegrity(String),
    /// Single block raw payload exceeded `SETTLED_RAW_BLOCK_SEGMENT_MAX_BLOCK_BYTES`.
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
    /// Opening required kernel `fs-verity` protection on an unprotected segment.
    #[error("settled raw block segment requires Linux fs-verity protection")]
    FsVerityRequired,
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

impl From<zinder_segment_format::SettledRawBlockSegmentError> for SettledRawBlockSegmentError {
    #[allow(
        clippy::wildcard_enum_match_arm,
        reason = "Portable SettledRawBlockSegmentError in zinder-segment-format is #[non_exhaustive]."
    )]
    fn from(error: zinder_segment_format::SettledRawBlockSegmentError) -> Self {
        match error {
            zinder_segment_format::SettledRawBlockSegmentError::InvalidFormat(reason) => {
                Self::InvalidFormat(reason)
            }
            zinder_segment_format::SettledRawBlockSegmentError::ChainLinkage(reason) => {
                Self::ChainLinkage(reason)
            }
            zinder_segment_format::SettledRawBlockSegmentError::PayloadIntegrity(reason) => {
                Self::PayloadIntegrity(reason)
            }
            zinder_segment_format::SettledRawBlockSegmentError::PayloadLimitExceeded {
                block_height,
                payload_bytes,
                max_bytes,
            } => Self::PayloadLimitExceeded {
                block_height,
                payload_bytes,
                max_bytes,
            },
            zinder_segment_format::SettledRawBlockSegmentError::HeightOutOfRange {
                height,
                start,
                end,
            } => Self::HeightOutOfRange { height, start, end },
            zinder_segment_format::SettledRawBlockSegmentError::TransactionIndexOutOfRange {
                height,
                tx_index,
                tx_count,
            } => Self::TransactionIndexOutOfRange {
                height,
                tx_index,
                tx_count,
            },
            other => Self::InvalidFormat(other.to_string()),
        }
    }
}

impl From<crate::segment_verity::SegmentVerityError> for SettledRawBlockSegmentError {
    fn from(error: crate::segment_verity::SegmentVerityError) -> Self {
        match error {
            crate::segment_verity::SegmentVerityError::Io(source) => Self::Io(source),
            crate::segment_verity::SegmentVerityError::DigestMismatch(reason) => {
                Self::PayloadIntegrity(reason)
            }
        }
    }
}

/// Authenticated interval and integrity pins for one settled `ZSBLKB01` segment.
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
    /// Expected Linux `fs-verity` SHA-256 measurement, when known.
    pub fs_verity_sha256: Option<[u8; 32]>,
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
            fs_verity_sha256: None,
        }
    }

    /// Returns the portable [`zinder_segment_format::RawBlockSegmentIdentity`] projection.
    #[must_use]
    pub const fn as_portable(self) -> zinder_segment_format::RawBlockSegmentIdentity {
        zinder_segment_format::RawBlockSegmentIdentity {
            network: self.network,
            codec: self.codec,
            start_height: self.start_height,
            end_block: self.end_block,
            sha256: self.sha256,
            index_sha256: self.index_sha256,
        }
    }

    /// Reattaches host `fs_verity_sha256` metadata to a portable identity.
    #[must_use]
    pub const fn from_portable(
        portable: zinder_segment_format::RawBlockSegmentIdentity,
        fs_verity_sha256: Option<[u8; 32]>,
    ) -> Self {
        Self {
            network: portable.network,
            codec: portable.codec,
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
    /// Returns [`SettledRawBlockSegmentError::ChainLinkage`] on reversed intervals
    /// or [`SettledRawBlockSegmentError::InvalidFormat`] when exceeding the maximum
    /// segment block bound.
    pub fn block_count(&self) -> Result<u32, SettledRawBlockSegmentError> {
        self.as_portable().block_count().map_err(Into::into)
    }
}

impl SegmentContainerError for SettledRawBlockSegmentError {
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

impl SegmentContainerIdentity for RawBlockSegmentIdentity {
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

/// Host file container binding for `ZSBLKB01` segments.
pub(crate) struct RawBlockSegmentContainer;

impl SegmentContainerSpec for RawBlockSegmentContainer {
    const KIND: SettledSegmentKind = SettledSegmentKind::RawBlock;
    const PRECHECK_TRAILER_ON_ADMIT: bool = true;

    type Identity = RawBlockSegmentIdentity;
    type Error = SettledRawBlockSegmentError;
    type Header = RawBlockSegmentHeader;

    fn decode_header(
        bytes: &[u8; RAW_HEADER_LEN],
        expected: &RawBlockSegmentIdentity,
        total_len: u64,
    ) -> Result<RawBlockSegmentHeader, SettledRawBlockSegmentError> {
        RawBlockSegmentHeader::decode(bytes, expected, total_len)
    }

    fn index_and_trailer_range(
        header: &RawBlockSegmentHeader,
    ) -> Result<ByteRange, SettledRawBlockSegmentError> {
        header.index_and_trailer_range().map_err(Into::into)
    }

    fn trailer_range(
        header: &RawBlockSegmentHeader,
    ) -> Result<ByteRange, SettledRawBlockSegmentError> {
        header.trailer_range().map_err(Into::into)
    }

    fn admit_existing(
        target: &Path,
        identity: &RawBlockSegmentIdentity,
    ) -> Result<(), SettledRawBlockSegmentError> {
        SettledRawBlockSegmentReader::open(
            target,
            identity,
            SettledRawBlockSegmentOpenOptions::default(),
        )
        .map(drop)
    }
}
