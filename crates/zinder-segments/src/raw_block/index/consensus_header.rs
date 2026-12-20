//! Header-only reads that decode a bounded prefix of one `Slab 0` frame.

use zinder_core::{
    BlockHeaderArtifact,
    history::{HistoryError, consensus_header_from_block},
    wire::encode_internal_block_hash,
};

use crate::ByteRange;

use super::{
    super::{
        RawBlockCodec, SettledRawBlockSegmentError,
        format::{
            CompactRawBlockRow, DecodedRowIndexEntry, FRAME_PREFIX_LEN, VALIDATION_INVALID,
            decode_frame_prefix,
        },
    },
    RawBlockReadPlan, SettledRawBlockSegmentIndex, VerifiedRawBlockRowIndexSlice,
};

/// Longest consensus header: 140 fixed bytes, a 3-byte size, and a 1344-byte
/// Equihash solution.
const MAX_CONSENSUS_HEADER_LEN: usize = 1487;

/// Frame bytes holding the length prefix, the largest zstd frame header
/// (18 bytes), and one complete maximum-size zstd block (`3 + 128 KiB`).
const ZSTD_CONSENSUS_HEADER_FRAME_BYTES: usize = 131_104;

/// Largest zstd window a stored block can need, since blocks never exceed
/// [`crate::raw_block::SETTLED_RAW_BLOCK_SEGMENT_MAX_BLOCK_BYTES`].
#[cfg(feature = "zstd")]
const ZSTD_MAX_WINDOW_LOG: u32 = 24;

#[cfg(feature = "zstd")]
const _: () = assert!(
    1_usize << ZSTD_MAX_WINDOW_LOG == crate::raw_block::SETTLED_RAW_BLOCK_SEGMENT_MAX_BLOCK_BYTES
);

impl SettledRawBlockSegmentIndex {
    /// Returns the bounded `Slab 0` prefix of the planned frame to fetch for
    /// [`Self::verify_consensus_header_prefix`].
    ///
    /// The range starts at the frame and never extends past it.
    #[must_use]
    pub fn consensus_header_range(&self, plan: &RawBlockReadPlan) -> ByteRange {
        let limit = match self.identity.codec {
            RawBlockCodec::None => FRAME_PREFIX_LEN + MAX_CONSENSUS_HEADER_LEN,
            RawBlockCodec::Zstd => ZSTD_CONSENSUS_HEADER_FRAME_BYTES,
        };
        ByteRange::new(
            plan.slab_byte_range.offset,
            plan.slab_byte_range.len.min(limit),
        )
    }

    /// Authenticates the consensus header of the planned block from the bytes
    /// fetched at [`Self::consensus_header_range`].
    ///
    /// `header` must name the planned block. The returned bytes hash to
    /// `header.block_hash`, which must equal the authenticated row hash, and
    /// match every typed field of `header`. A header read never marks the
    /// block body as verified.
    ///
    /// Returns `Ok(None)` when the bounded prefix does not hold the whole
    /// header. Read and verify the complete frame instead.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] when the plan,
    /// rows, or prefix length do not belong to this segment and range, or the
    /// segment is compressed and the `zstd` feature is disabled.
    /// Returns [`SettledRawBlockSegmentError::ChainLinkage`] when `header`
    /// disagrees with the row or its authenticated header fields. Returns
    /// [`SettledRawBlockSegmentError::PayloadIntegrity`] when the row already
    /// failed validation, or when malformed framing, a decode failure, or a
    /// header hash mismatch latches `VALIDATION_INVALID` on it.
    pub fn verify_consensus_header_prefix(
        &self,
        plan: &RawBlockReadPlan,
        verified_rows: VerifiedRawBlockRowIndexSlice<'_>,
        prefix: &[u8],
        header: &BlockHeaderArtifact,
    ) -> Result<Option<Vec<u8>>, SettledRawBlockSegmentError> {
        let (row, entry) = self.consensus_header_row(plan, verified_rows, header)?;
        if prefix.len() != self.consensus_header_range(plan).len {
            return Err(SettledRawBlockSegmentError::InvalidFormat(
                "fetched raw block header prefix length disagrees with plan".to_owned(),
            ));
        }
        let decoded = self
            .decode_header_prefix(row, &entry, prefix, plan.slab_byte_range.len)
            .inspect_err(|_| row.mark_invalid())?;
        decoded
            .map(|bytes| checked_header(row, header, &bytes))
            .transpose()
    }

    /// Verifies the complete frame when [`Self::verify_consensus_header_prefix`]
    /// could not decode a whole header.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Self::verify_and_decode_block`] and
    /// [`Self::verify_consensus_header_prefix`]. A mismatch in independently
    /// stored header fields leaves the verified block readable.
    pub fn verify_consensus_header_frame(
        &self,
        plan: &RawBlockReadPlan,
        verified_rows: VerifiedRawBlockRowIndexSlice<'_>,
        frame: &[u8],
        header: &BlockHeaderArtifact,
    ) -> Result<Vec<u8>, SettledRawBlockSegmentError> {
        let (row, _) = self.consensus_header_row(plan, verified_rows, header)?;
        let block = self.verify_and_decode_block(plan, verified_rows, frame)?;
        checked_header(row, header, &block)
    }

    fn consensus_header_row(
        &self,
        plan: &RawBlockReadPlan,
        verified_rows: VerifiedRawBlockRowIndexSlice<'_>,
        header: &BlockHeaderArtifact,
    ) -> Result<(&CompactRawBlockRow, DecodedRowIndexEntry), SettledRawBlockSegmentError> {
        if plan.segment_sha256 != self.identity.sha256 {
            return Err(SettledRawBlockSegmentError::InvalidFormat(
                "raw block read plan belongs to a different segment".to_owned(),
            ));
        }
        if verified_rows.segment_sha256 != self.identity.sha256 {
            return Err(SettledRawBlockSegmentError::InvalidFormat(
                "verified raw block row index slice belongs to a different segment".to_owned(),
            ));
        }
        if self.identity.codec == RawBlockCodec::Zstd && !cfg!(feature = "zstd") {
            return Err(SettledRawBlockSegmentError::InvalidFormat(
                "raw block zstd decompression requires the zstd feature".to_owned(),
            ));
        }
        let row = self.rows.get(plan.row_idx).ok_or_else(|| {
            SettledRawBlockSegmentError::InvalidFormat(
                "raw block read plan row index out of bounds".to_owned(),
            )
        })?;
        if row.validation_state() == VALIDATION_INVALID {
            return Err(SettledRawBlockSegmentError::PayloadIntegrity(
                "raw block segment row previously failed validation".to_owned(),
            ));
        }
        let entry = verified_rows.entry(plan.row_idx)?;
        if header.height != plan.height
            || entry.block_hash_wire != encode_internal_block_hash(header.block_hash)
        {
            return Err(SettledRawBlockSegmentError::ChainLinkage(
                "consensus header request names a different block than the segment row".to_owned(),
            ));
        }
        Ok((row, entry))
    }

    fn decode_header_prefix(
        &self,
        row: &CompactRawBlockRow,
        row_entry: &DecodedRowIndexEntry,
        prefix: &[u8],
        frame_len: usize,
    ) -> Result<Option<Vec<u8>>, SettledRawBlockSegmentError> {
        if row_entry.slab_rel_offset != row.slab_rel_offset
            || row_entry.uncompressed_len != row.uncompressed_len
            || row_entry.tx_start_index != row.tx_start_index
            || row_entry.tx_count != row.tx_count
        {
            return Err(SettledRawBlockSegmentError::PayloadIntegrity(
                "fetched raw block row descriptor disagrees with admitted index".to_owned(),
            ));
        }
        let stored_len = decode_frame_prefix(prefix, self.identity.codec)?;
        let uncompressed_len = usize::try_from(row_entry.uncompressed_len).map_err(|_| {
            SettledRawBlockSegmentError::InvalidFormat(
                "uncompressed length exceeds usize".to_owned(),
            )
        })?;
        if FRAME_PREFIX_LEN.checked_add(stored_len) != Some(frame_len) {
            return Err(SettledRawBlockSegmentError::PayloadIntegrity(
                "raw block frame prefix length disagrees with index".to_owned(),
            ));
        }
        let header_len = uncompressed_len.min(MAX_CONSENSUS_HEADER_LEN);
        let payload = &prefix[FRAME_PREFIX_LEN..];
        match self.identity.codec {
            RawBlockCodec::None => {
                if stored_len != uncompressed_len {
                    return Err(SettledRawBlockSegmentError::PayloadIntegrity(format!(
                        "uncompressed block length {stored_len} differs from expected \
                         {uncompressed_len}"
                    )));
                }
                payload
                    .get(..header_len)
                    .map(|bytes| Some(bytes.to_vec()))
                    .ok_or_else(|| {
                        SettledRawBlockSegmentError::InvalidFormat(
                            "raw block header prefix is shorter than the header".to_owned(),
                        )
                    })
            }
            RawBlockCodec::Zstd => {
                decompress_zstd_header(payload, header_len, prefix.len() == frame_len)
            }
        }
    }
}

/// Decodes the first `header_len` bytes of a zstd payload prefix, or `None`
/// when a truncated prefix ends before them.
#[cfg(feature = "zstd")]
fn decompress_zstd_header(
    payload: &[u8],
    header_len: usize,
    complete_frame: bool,
) -> Result<Option<Vec<u8>>, SettledRawBlockSegmentError> {
    use std::io::{ErrorKind, Read as _};

    use zstd::zstd_safe::{FrameHeaderStatus, FrameType, get_frame_header};

    // Legacy frames can bypass the streaming decoder's window limit.
    if !matches!(
        get_frame_header(payload),
        Ok(FrameHeaderStatus::Complete(frame))
            if frame.frameType == FrameType::ZSTD_frame
                && frame.windowSize <= 1_u64 << ZSTD_MAX_WINDOW_LOG
    ) {
        return Err(SettledRawBlockSegmentError::PayloadIntegrity(
            "invalid raw block zstd frame header or oversized window".to_owned(),
        ));
    }
    let decode_failure = |err: std::io::Error| {
        SettledRawBlockSegmentError::PayloadIntegrity(format!(
            "raw block zstd header decompression failed: {err}"
        ))
    };
    #[allow(
        clippy::disallowed_methods,
        reason = "Prefix-bounded streaming decompression reads only header_len bytes from an incomplete frame."
    )]
    let mut decoder = zstd::stream::read::Decoder::with_buffer(payload)
        .map_err(decode_failure)?
        .single_frame();
    decoder
        .window_log_max(ZSTD_MAX_WINDOW_LOG)
        .map_err(decode_failure)?;
    let mut header = vec![0_u8; header_len];
    match decoder.read_exact(&mut header) {
        Ok(()) => Ok(Some(header)),
        Err(err) if err.kind() == ErrorKind::UnexpectedEof && !complete_frame => Ok(None),
        Err(err) => Err(decode_failure(err)),
    }
}

#[cfg(not(feature = "zstd"))]
fn decompress_zstd_header(
    _payload: &[u8],
    _header_len: usize,
    _complete_frame: bool,
) -> Result<Option<Vec<u8>>, SettledRawBlockSegmentError> {
    Err(SettledRawBlockSegmentError::InvalidFormat(
        "raw block zstd decompression requires the zstd feature".to_owned(),
    ))
}

fn checked_header(
    row: &CompactRawBlockRow,
    header: &BlockHeaderArtifact,
    block: &[u8],
) -> Result<Vec<u8>, SettledRawBlockSegmentError> {
    consensus_header_from_block(header, block).map_err(|error| {
        if error == HistoryError::HeaderFieldsMismatch {
            return SettledRawBlockSegmentError::ChainLinkage(error.to_string());
        }
        row.mark_invalid();
        SettledRawBlockSegmentError::PayloadIntegrity(format!(
            "raw block consensus header does not match its block: {error}"
        ))
    })
}
