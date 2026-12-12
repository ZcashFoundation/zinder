//! Store-owned settled shielded history segment adapter (`ZSHRNG02`).
//!
//! Portable codecs, byte-interval planning, and wire projections live in
//! [`zinder_segment_format::shielded`]; this module binds local regular files, Linux
//! `fs-verity` measurements, scan drop-behind advice, and [`PositionalByteSource`]
//! streaming I/O.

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
pub(crate) use zinder_segment_format::shielded::{
    format::{self, ShieldedSegmentHeaderFields},
    wire_projection,
};
#[cfg(test)]
pub(crate) fn validate_entries(
    entries: &[format::DecodedRowIndexEntry],
    slab_len: u32,
    header: &ShieldedSegmentHeader,
) -> Result<Vec<format::CompactShieldedRow>, SettledShieldedSegmentError> {
    zinder_segment_format::shielded::index::validate_entries(entries, slab_len, header)
        .map_err(Into::into)
}
pub use zinder_segment_format::shielded::ShieldedProjectionSelection;
pub(crate) use zinder_segment_format::shielded::{
    BoundedShieldedRangePlan, DEFAULT_SETTLED_SHIELDED_SEGMENT_MAX_SLAB_BYTES,
    MAX_SHIELDED_SLAB_BYTES, PoolPresenceMask, SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES,
    SHIELDED_FRAME_PREFIX_LEN, SHIELDED_HEADER_LEN, SHIELDED_ROW_INDEX_ENTRY_LEN,
    SHIELDED_TRAILER_LEN, ShieldedBatchReadRequest, ShieldedBoundedBatchReadRequest,
    ShieldedFetchedSlab, ShieldedIndexSlice, ShieldedPlanExecution, ShieldedRangeByteBudget,
    ShieldedRangePlan, ShieldedReadScratch, ShieldedReadStep, ShieldedSlabDecodeRequest,
    VerifiedShieldedIndexSlice, format::HEADER_LEN,
    wire_projection::synthesize_empty_nullifier_payload,
};
#[cfg(test)]
pub(crate) use zinder_segment_format::shielded::{
    SEGMENT_FLAG_RESERVED_SHIFTED_EPK, is_passthrough_shielded_block_wire,
};

#[cfg(test)]
pub(crate) fn project_shielded_block_wire(
    raw_payload: &[u8],
    selection: ShieldedProjectionSelection,
    out: &mut Vec<u8>,
) -> Result<(), SettledShieldedSegmentError> {
    zinder_segment_format::shielded::project_shielded_block_wire(raw_payload, selection, out)
        .map_err(Into::into)
}

pub(crate) fn project_shielded_block_wire_with_scratch(
    raw_payload: &[u8],
    selection: ShieldedProjectionSelection,
    out: &mut Vec<u8>,
    tx_scratch: &mut Vec<u8>,
) -> Result<(), SettledShieldedSegmentError> {
    zinder_segment_format::shielded::project_shielded_block_wire_with_scratch(
        raw_payload,
        selection,
        out,
        tx_scratch,
    )
    .map_err(Into::into)
}

pub use reader::{
    SettledShieldedSegmentIndex, SettledShieldedSegmentOpenOptions, SettledShieldedSegmentReader,
};
pub use writer::SettledShieldedSegmentWriter;

/// Fixed 128-byte header of one `ZSHRNG02` settled shielded segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub(crate) struct ShieldedSegmentHeader(pub(crate) zinder_segment_format::ShieldedSegmentHeader);

impl ShieldedSegmentHeader {
    pub(crate) fn new(
        fields: zinder_segment_format::shielded::format::ShieldedSegmentHeaderFields,
    ) -> Result<Self, SettledShieldedSegmentError> {
        zinder_segment_format::ShieldedSegmentHeader::new(fields)
            .map(Self)
            .map_err(Into::into)
    }

    pub(crate) fn decode(
        bytes: &[u8; HEADER_LEN],
        expected: &ShieldedSegmentIdentity,
        total_len: u64,
    ) -> Result<Self, SettledShieldedSegmentError> {
        zinder_segment_format::ShieldedSegmentHeader::decode(
            bytes,
            &expected.as_portable(),
            total_len,
        )
        .map(Self)
        .map_err(Into::into)
    }

    #[cfg(test)]
    pub(crate) fn decode_unchecked(
        bytes: &[u8; HEADER_LEN],
    ) -> Result<Self, SettledShieldedSegmentError> {
        zinder_segment_format::ShieldedSegmentHeader::decode_unchecked(bytes)
            .map(Self)
            .map_err(Into::into)
    }
}

impl Deref for ShieldedSegmentHeader {
    type Target = zinder_segment_format::ShieldedSegmentHeader;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Errors returned while writing, admitting, or reading a `ZSHRNG02` segment.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SettledShieldedSegmentError {
    /// Underlying filesystem or positional I/O error.
    #[error("settled shielded segment I/O failure: {0}")]
    Io(#[from] io::Error),
    /// Segment framing, header, index, or offset-table format violation.
    #[error("invalid settled shielded segment format: {0}")]
    InvalidFormat(String),
    /// Block heights or parent-hash chain linkage failed verification.
    #[error("settled shielded segment chain linkage error: {0}")]
    ChainLinkage(String),
    /// Trailer, index digest, payload digest, `fs-verity`, or wire payload check failed.
    #[error("settled shielded segment payload integrity error: {0}")]
    PayloadIntegrity(String),
    /// Single block payload exceeded `SETTLED_SHIELDED_SEGMENT_MAX_PAYLOAD_BYTES`.
    #[error(
        "block {} shielded payload ({payload_bytes} bytes) exceeds limit ({max_bytes} bytes)",
        block_height.value()
    )]
    PayloadLimitExceeded {
        /// Height of the oversized block.
        block_height: BlockHeight,
        /// Encoded protobuf payload length in bytes.
        payload_bytes: usize,
        /// Configured single-block maximum in bytes.
        max_bytes: usize,
    },
    /// Opening required kernel `fs-verity` protection on an unprotected segment.
    #[error("settled shielded segment requires Linux fs-verity protection")]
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
    /// Cooperative cancellation aborted the read before completion.
    #[error("settled shielded segment read cancelled")]
    Cancelled,
}

impl From<zinder_segment_format::SettledShieldedSegmentError> for SettledShieldedSegmentError {
    #[allow(
        clippy::wildcard_enum_match_arm,
        reason = "Portable SettledShieldedSegmentError in zinder-segment-format is #[non_exhaustive]."
    )]
    fn from(error: zinder_segment_format::SettledShieldedSegmentError) -> Self {
        match error {
            zinder_segment_format::SettledShieldedSegmentError::InvalidFormat(reason) => {
                Self::InvalidFormat(reason)
            }
            zinder_segment_format::SettledShieldedSegmentError::ChainLinkage(reason) => {
                Self::ChainLinkage(reason)
            }
            zinder_segment_format::SettledShieldedSegmentError::PayloadIntegrity(reason) => {
                Self::PayloadIntegrity(reason)
            }
            zinder_segment_format::SettledShieldedSegmentError::PayloadLimitExceeded {
                block_height,
                payload_bytes,
                max_bytes,
            } => Self::PayloadLimitExceeded {
                block_height,
                payload_bytes,
                max_bytes,
            },
            zinder_segment_format::SettledShieldedSegmentError::HeightOutOfRange {
                height,
                start,
                end,
            } => Self::HeightOutOfRange { height, start, end },
            other => Self::InvalidFormat(other.to_string()),
        }
    }
}

impl From<crate::segment_verity::SegmentVerityError> for SettledShieldedSegmentError {
    fn from(error: crate::segment_verity::SegmentVerityError) -> Self {
        match error {
            crate::segment_verity::SegmentVerityError::Io(source) => Self::Io(source),
            crate::segment_verity::SegmentVerityError::DigestMismatch(reason) => {
                Self::PayloadIntegrity(reason)
            }
        }
    }
}

/// Authenticated interval and integrity pins for one settled `ZSHRNG02` segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShieldedSegmentIdentity {
    /// Network the segment belongs to.
    pub network: Network,
    /// Schema revision of the `CompactBlock` artifact encoded in `Slab 0`.
    pub artifact_schema_version: u16,
    /// First block height covered by the segment (inclusive).
    pub start_height: BlockHeight,
    /// Last block covered by the segment (inclusive).
    pub end_block: BlockId,
    /// Trailing SHA-256 digest over all preceding segment bytes.
    pub sha256: [u8; 32],
    /// SHA-256 digest over header bytes, raw row index bytes, and trailer digest (`O(index)` cold admission pin).
    pub index_sha256: [u8; 32],
    /// Expected Linux `fs-verity` SHA-256 measurement, when known.
    pub fs_verity_sha256: Option<[u8; 32]>,
}

impl ShieldedSegmentIdentity {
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

    /// Returns the portable [`zinder_segment_format::ShieldedSegmentIdentity`] projection.
    #[must_use]
    pub const fn as_portable(self) -> zinder_segment_format::ShieldedSegmentIdentity {
        zinder_segment_format::ShieldedSegmentIdentity {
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
        portable: zinder_segment_format::ShieldedSegmentIdentity,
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
    /// Returns [`SettledShieldedSegmentError::ChainLinkage`] if the interval is
    /// reversed or spans more than `u32::MAX` blocks.
    pub fn block_count(&self) -> Result<u32, SettledShieldedSegmentError> {
        self.as_portable().block_count().map_err(Into::into)
    }
}

impl SegmentContainerError for SettledShieldedSegmentError {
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

impl SegmentContainerIdentity for ShieldedSegmentIdentity {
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

/// Host file container binding for `ZSHRNG02` segments.
pub(crate) struct ShieldedSegmentContainer;

impl SegmentContainerSpec for ShieldedSegmentContainer {
    const KIND: SettledSegmentKind = SettledSegmentKind::Shielded;
    const PRECHECK_TRAILER_ON_ADMIT: bool = false;

    type Identity = ShieldedSegmentIdentity;
    type Error = SettledShieldedSegmentError;
    type Header = ShieldedSegmentHeader;

    fn decode_header(
        bytes: &[u8; HEADER_LEN],
        expected: &ShieldedSegmentIdentity,
        total_len: u64,
    ) -> Result<ShieldedSegmentHeader, SettledShieldedSegmentError> {
        ShieldedSegmentHeader::decode(bytes, expected, total_len)
    }

    fn index_and_trailer_range(
        header: &ShieldedSegmentHeader,
    ) -> Result<ByteRange, SettledShieldedSegmentError> {
        header.index_and_trailer_range().map_err(Into::into)
    }

    fn trailer_range(
        header: &ShieldedSegmentHeader,
    ) -> Result<ByteRange, SettledShieldedSegmentError> {
        header.trailer_range().map_err(Into::into)
    }

    fn admit_existing(
        target: &Path,
        identity: &ShieldedSegmentIdentity,
    ) -> Result<(), SettledShieldedSegmentError> {
        SettledShieldedSegmentReader::open(
            target,
            identity,
            SettledShieldedSegmentOpenOptions::default(),
        )
        .map(drop)
    }
}
