//! Plan background HTTPS transfers for pinned, settled shielded history.
//!
//! Use [`plan_http_range`] to locate each object and its two index requests.
//! Submit the responses to [`ShieldedHttpSegment::verify_index`], then schedule
//! the slab requests and verify their bodies with [`ShieldedHttpPayload::verify_slab`].
//! The caller owns downloads, trusted pins, and durable progress. Persist the
//! original inputs, index bodies, and next slab number with the accepted blocks
//! to resume after a restart. The index can be reauthenticated from local bytes.
//!
//! Use single-range GET requests with identity encoding. Require HTTP 206 and
//! the planned `Content-Range` (including object length) before passing each
//! response body to this module. The default shielded projection matches
//! ascending, settled `GetBlockRange` without transparent fields.

use std::{fmt, fmt::Write as _, net::Ipv6Addr};

use thiserror::Error;
use zinder_core::{BlockHash, BlockHeight, BlockHeightRange};
use zinder_proto::compat::lightwalletd::EncodedBlock;

use crate::{ByteRange, HeightOrder};

use super::{
    SettledShieldedSegmentError, SettledShieldedSegmentIndex, ShieldedFetchedSlab,
    ShieldedIndexSlice, ShieldedProjectionSelection, ShieldedReadStep, ShieldedSegmentIdentity,
    VerifiedShieldedIndexSlice,
    format::{FRAME_PREFIX_LEN, HEADER_LEN, MAX_SLAB_BYTES, ROW_INDEX_ENTRY_LEN, TRAILER_LEN},
};

/// Trusted identity and object location pins for a settled shielded segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PinnedShieldedSegment {
    /// Digest used in the published object's key. The PostgreSQL segment pool
    /// uses SHA-256 of the entire object, including its trailer.
    pub content_sha256: [u8; 32],
    /// Length of the complete object in bytes.
    pub byte_len: u64,
    /// Network, schema, height interval, end block, trailer SHA-256, and index SHA-256.
    pub identity: ShieldedSegmentIdentity,
}

/// Planning or verification failure for a shielded HTTPS transfer.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ShieldedHttpRangeError {
    /// The base URL or object prefix is invalid.
    #[error("invalid HTTPS segment base URL or object prefix")]
    InvalidLocation,
    /// The target is not covered exactly once by the pinned descriptors.
    #[error("pinned segments have a gap or overlap at height {0:?}")]
    Coverage(BlockHeight),
    /// The authenticated index or payload failed validation.
    #[error(transparent)]
    Segment(#[from] SettledShieldedSegmentError),
    /// The supplied slab ordinal is outside the plan.
    #[error("slab ordinal {0} is outside the shielded HTTP plan")]
    SlabOrdinal(usize),
}

/// A nonempty HTTP byte range in a segment object.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShieldedHttpByteRange(ByteRange);

impl ShieldedHttpByteRange {
    /// Returns the half-open interval for this request.
    #[must_use]
    pub const fn bytes(self) -> ByteRange {
        self.0
    }

    /// Formats the RFC 9110 single-range header value (`bytes=start-end`).
    #[must_use]
    pub fn range_header(self) -> String {
        self.to_string()
    }
}

impl fmt::Display for ShieldedHttpByteRange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let start = self.0.offset;
        let end = self
            .0
            .end()
            .and_then(|end| end.checked_sub(1))
            .ok_or(fmt::Error)?;
        write!(formatter, "bytes={start}-{end}")
    }
}

/// Index requests for one segment. SHA-256 authenticates both bodies concatenated
/// in header-then-tail order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShieldedHttpIndexRequest {
    /// Request for the fixed segment header.
    pub header: ShieldedHttpByteRange,
    /// Request for all row index entries and the trailer.
    pub index_and_trailer: ShieldedHttpByteRange,
    /// Digest over header, row index entries, and trailer.
    pub index_sha256: [u8; 32],
}

/// Authenticated per-entry SHA-256 proof for a planned slab.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShieldedHttpPayloadProof {
    /// Block height covered by this entry.
    pub height: BlockHeight,
    /// Absolute object bytes hashed by this proof, excluding the gRPC prefix.
    pub payload: ByteRange,
    /// Expected SHA-256 of the compact block payload.
    pub sha256: [u8; 32],
}

/// Single request for consecutive, complete frames from the payload slab.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShieldedHttpSlab {
    /// Range to download from the segment URL.
    pub range: ShieldedHttpByteRange,
    /// Authenticated payload digest for each entry, in ascending height order.
    pub proofs: Vec<ShieldedHttpPayloadProof>,
}

/// Download plan for one pinned object and the requested heights it covers.
#[derive(Clone, Debug)]
pub struct ShieldedHttpSegment {
    url: String,
    pins: PinnedShieldedSegment,
    heights: BlockHeightRange,
    previous_segment_end: Option<BlockHash>,
    request: ShieldedHttpIndexRequest,
}

impl ShieldedHttpSegment {
    /// Content-addressed HTTPS URL for every request in this segment.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Pinned segment identity and complete response object length.
    #[must_use]
    pub const fn pins(&self) -> PinnedShieldedSegment {
        self.pins
    }

    /// Requested inclusive heights within this segment.
    #[must_use]
    pub const fn heights(&self) -> BlockHeightRange {
        self.heights
    }

    /// Byte ranges and digest needed to fetch and verify the index.
    #[must_use]
    pub const fn index_request(&self) -> ShieldedHttpIndexRequest {
        self.request
    }

    /// Authenticates both range responses and derives the slab requests.
    /// The returned plan retains the index bytes for independent slab verification.
    ///
    /// # Errors
    ///
    /// Returns an error when the index disagrees with its pins, the preceding
    /// selected segment, the byte layout, or the default shielded projection.
    pub fn verify_index(
        &self,
        header: &[u8],
        index_and_trailer: Vec<u8>,
    ) -> Result<ShieldedHttpPayload, ShieldedHttpRangeError> {
        let header = header
            .try_into()
            .map_err(|_| invalid_format("incorrect downloaded shielded header length"))?;
        let index = SettledShieldedSegmentIndex::decode_index(
            header,
            &index_and_trailer,
            &self.pins.identity,
            self.pins.byte_len,
        )?
        .for_http_downloads();
        if let Some(previous_end) = self.previous_segment_end
            && index.first_previous_block_hash()? != previous_end
        {
            return Err(SettledShieldedSegmentError::ChainLinkage(
                "shielded index does not link to the preceding pinned segment".to_owned(),
            )
            .into());
        }
        let offset = self.request.index_and_trailer.bytes().offset;
        let raw_index = &index_and_trailer[..index_and_trailer.len() - TRAILER_LEN];
        let verified =
            index.authenticate_index_slice(ShieldedIndexSlice::new(offset, raw_index))?;
        let range =
            index.plan_block_range(self.heights, ShieldedProjectionSelection::DEFAULT_SHIELDED)?;
        let slabs = range
            .steps()
            .iter()
            .map(|step| describe_slab(&index, step, verified))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ShieldedHttpPayload {
            index,
            raw_index: index_and_trailer,
            index_offset: offset,
            range,
            slabs,
        })
    }
}

/// Authenticated index and ordered slab requests for one segment.
pub struct ShieldedHttpPayload {
    index: SettledShieldedSegmentIndex,
    raw_index: Vec<u8>,
    index_offset: u64,
    range: super::ShieldedRangePlan,
    slabs: Vec<ShieldedHttpSlab>,
}

impl ShieldedHttpPayload {
    /// Requests starting at the caller's next unverified slab ordinal.
    ///
    /// # Errors
    ///
    /// Returns an error if `next_slab` exceeds the number of planned slabs.
    pub fn slabs_from(
        &self,
        next_slab: usize,
    ) -> Result<&[ShieldedHttpSlab], ShieldedHttpRangeError> {
        self.slabs
            .get(next_slab..)
            .ok_or(ShieldedHttpRangeError::SlabOrdinal(next_slab))
    }

    /// Verifies and decodes one complete slab into ascending, pre-encoded blocks.
    /// Each attempt authenticates the supplied bytes, so a failed transfer can be retried.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid ordinal, truncated or mismatched bytes, or
    /// an invalid frame. No blocks are returned when any frame fails verification.
    pub fn verify_slab(
        &self,
        ordinal: usize,
        bytes: Vec<u8>,
    ) -> Result<Vec<EncodedBlock>, ShieldedHttpRangeError> {
        let step = self
            .range
            .steps()
            .get(ordinal)
            .ok_or(ShieldedHttpRangeError::SlabOrdinal(ordinal))?;
        let index_range = step
            .index_byte_range()
            .ok_or_else(|| invalid_format("missing shielded slab index range"))?;
        let start = usize::try_from(index_range.offset - self.index_offset)
            .map_err(|_| invalid_format("shielded slab index offset exceeds address space"))?;
        let index_bytes = &self.raw_index[start..start + index_range.len];
        let verified = self
            .index
            .authenticate_index_slice(ShieldedIndexSlice::new(index_range.offset, index_bytes))?;
        Ok(self.index.verify_and_decode_slab(
            step,
            ShieldedFetchedSlab::new(Some(bytes), Some(verified)),
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
            HeightOrder::Ascending,
        )?)
    }
}

/// Plans the index requests covering `target` in ascending height order.
///
/// Uses `<base_url>/<prefix>/<digest[..2]>/<digest>.zseg` with lowercase hex.
/// Supply a canonical HTTPS base URL with an optional unreserved path and
/// an optional raw slash-delimited object prefix.
///
/// # Errors
///
/// Rejects invalid locations, invalid overlapping descriptors, and targets with
/// missing or overlapping segment coverage.
pub fn plan_http_range(
    base_url: &str,
    prefix: &str,
    pins: &[PinnedShieldedSegment],
    target: BlockHeightRange,
) -> Result<Vec<ShieldedHttpSegment>, ShieldedHttpRangeError> {
    let root = object_root(base_url, prefix)?;
    if target.start > target.end {
        return Ok(Vec::new());
    }
    let mut selected: Vec<_> = pins
        .iter()
        .copied()
        .filter(|pin| {
            pin.identity.start_height <= target.end && pin.identity.end_block.height >= target.start
        })
        .collect();
    selected.sort_unstable_by_key(|pin| pin.identity.start_height);
    let mut next = u64::from(target.start.value());
    let mut previous: Option<ShieldedSegmentIdentity> = None;
    let mut segments = Vec::with_capacity(selected.len());
    for pin in selected {
        let identity = pin.identity;
        let start = target.start.max(identity.start_height);
        let end = target.end.min(identity.end_block.height);
        if u64::from(start.value()) != next {
            return Err(ShieldedHttpRangeError::Coverage(start));
        }
        if let Some(last) = previous
            && (last.network != identity.network
                || last.artifact_schema_version != identity.artifact_schema_version)
        {
            return Err(invalid_format("mixed shielded segment network or schema").into());
        }
        let digest = hex::encode(pin.content_sha256);
        segments.push(ShieldedHttpSegment {
            url: format!("{root}/{}/{digest}.zseg", &digest[..2]),
            pins: pin,
            heights: BlockHeightRange::inclusive(start, end),
            previous_segment_end: previous.map(|last| last.end_block.hash),
            request: index_request(pin)?,
        });
        next = u64::from(end.value()) + 1;
        previous = Some(identity);
    }
    if next <= u64::from(target.end.value()) {
        let missing = u32::try_from(next)
            .map_err(|_| invalid_format("shielded segment height exceeds u32"))?;
        return Err(ShieldedHttpRangeError::Coverage(BlockHeight::new(missing)));
    }
    Ok(segments)
}

fn index_request(
    pin: PinnedShieldedSegment,
) -> Result<ShieldedHttpIndexRequest, SettledShieldedSegmentError> {
    let count = u64::from(pin.identity.block_count()?);
    let tail_len = count * ROW_INDEX_ENTRY_LEN as u64 + TRAILER_LEN as u64;
    let tail_start = pin
        .byte_len
        .checked_sub(tail_len)
        .filter(|&start| {
            (HEADER_LEN as u64 + count * FRAME_PREFIX_LEN as u64
                ..=HEADER_LEN as u64 + MAX_SLAB_BYTES)
                .contains(&start)
        })
        .ok_or_else(|| {
            invalid_format("shielded index bounds disagree with pinned object length")
        })?;
    let tail_len = usize::try_from(tail_len)
        .map_err(|_| invalid_format("shielded index length exceeds address space"))?;
    Ok(ShieldedHttpIndexRequest {
        header: ShieldedHttpByteRange(ByteRange::new(0, HEADER_LEN)),
        index_and_trailer: ShieldedHttpByteRange(ByteRange::new(tail_start, tail_len)),
        index_sha256: pin.identity.index_sha256,
    })
}

fn describe_slab(
    index: &SettledShieldedSegmentIndex,
    step: &ShieldedReadStep,
    verified: VerifiedShieldedIndexSlice<'_>,
) -> Result<ShieldedHttpSlab, SettledShieldedSegmentError> {
    let range = step
        .slab_byte_range()
        .ok_or_else(|| invalid_format("missing default shielded slab range"))?;
    let proofs = step
        .row_range()
        .map(|row| {
            let (offset, frame_len) = index.row_frame_span(row)?;
            Ok(ShieldedHttpPayloadProof {
                height: index.height_at(row)?,
                payload: ByteRange::new(
                    HEADER_LEN as u64 + u64::from(offset) + FRAME_PREFIX_LEN as u64,
                    frame_len as usize - FRAME_PREFIX_LEN,
                ),
                sha256: verified.entry(row)?.payload_sha256,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ShieldedHttpSlab {
        range: ShieldedHttpByteRange(range),
        proofs,
    })
}

fn invalid_format(reason: &str) -> SettledShieldedSegmentError {
    SettledShieldedSegmentError::InvalidFormat(reason.to_owned())
}

fn object_root(base_url: &str, prefix: &str) -> Result<String, ShieldedHttpRangeError> {
    let base = base_url
        .strip_prefix("https://")
        .ok_or(ShieldedHttpRangeError::InvalidLocation)?;
    let (authority, path) = base.split_once('/').unwrap_or((base, ""));
    if !valid_authority(authority) {
        return Err(ShieldedHttpRangeError::InvalidLocation);
    }
    let path = path.trim_end_matches('/');
    let mut root = format!("https://{}", authority.to_ascii_lowercase());
    if !path.is_empty() {
        for segment in path.split('/') {
            if !valid_segment(segment) || !segment.bytes().all(unreserved) {
                return Err(ShieldedHttpRangeError::InvalidLocation);
            }
            root.push('/');
            root.push_str(segment);
        }
    }
    if !prefix.is_empty() {
        for segment in prefix.split('/') {
            if !valid_segment(segment) || segment.chars().any(char::is_control) {
                return Err(ShieldedHttpRangeError::InvalidLocation);
            }
            root.push('/');
            for byte in segment.bytes() {
                if unreserved(byte) {
                    root.push(char::from(byte));
                } else {
                    write!(&mut root, "%{byte:02X}")
                        .map_err(|_| ShieldedHttpRangeError::InvalidLocation)?;
                }
            }
        }
    }
    Ok(root)
}

fn valid_authority(authority: &str) -> bool {
    let port = if let Some(literal) = authority.strip_prefix('[') {
        let Some((host, port)) = literal.split_once(']') else {
            return false;
        };
        if host.parse::<Ipv6Addr>().is_err() {
            return false;
        }
        port
    } else {
        let colon = authority.find(':').unwrap_or(authority.len());
        let (host, port) = authority.split_at(colon);
        if host.len() > 253
            || !host.trim_end_matches('.').split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            })
        {
            return false;
        }
        port
    };
    port.is_empty()
        || port.strip_prefix(':').is_some_and(|port| {
            port.bytes().all(|byte| byte.is_ascii_digit())
                && port.parse::<u16>().is_ok_and(|port| port != 0)
        })
}

fn valid_segment(segment: &str) -> bool {
    !matches!(segment, "" | "." | "..")
}

const fn unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}
