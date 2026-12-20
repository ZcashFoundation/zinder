//! Positional sans-I/O range planner and verification index for `ZSTSUP01` segments.

use std::ops::Range;

use sha2::{Digest as _, Sha256};
use zinder_core::{BlockHash, BlockHeaderArtifact, BlockHeight, CompactBlock};

use crate::{ByteRange, IndexPageIntegrity};

use super::{
    SettledSupplementSegmentError, SupplementCompressionCodec, SupplementSegmentHeader,
    SupplementSegmentIdentity,
    format::{
        CHUNK_INDEX_ENTRY_LEN, CompactSupplementRow, DecodedChunkIndexEntry, DecodedRowIndexEntry,
        HEADER_LEN, INDEX_PAGE_ROWS, IndexedChunk, ROW_INDEX_ENTRY_LEN, VALIDATION_INVALID,
        VALIDATION_VALID, max_chunk_bytes, max_compressed_chunk_bytes,
        validate_block_payload_limit,
    },
    section::{
        BlockEnvelopeIdentity, BlockSupplementRecord, CompactTransparentSupplementTx,
        block_hash_wire_to_domain, decode_block_record, decode_tag1_only_record,
    },
    wire_splice::CompactBlockSpliceSelection,
};

/// On-disk slice of raw `80`-byte `ZSTSUP01` row index entries paired with its
/// byte offset inside the segment.
#[derive(Clone, Copy, Debug)]
pub struct SupplementRowIndexSlice<'a> {
    /// Segment byte offset at which `bytes[0]` begins.
    pub base_offset: u64,
    /// Raw on-disk row index bytes covering at least the requested rows.
    pub bytes: &'a [u8],
}

impl<'a> SupplementRowIndexSlice<'a> {
    /// Creates a positioned slice over raw `80`-byte `ZSTSUP01` row index entries.
    #[must_use]
    pub const fn new(base_offset: u64, bytes: &'a [u8]) -> Self {
        Self { base_offset, bytes }
    }
}

/// Authenticated view over raw on-disk `ZSTSUP01` row index entries.
#[derive(Clone, Copy, Debug)]
pub struct VerifiedSupplementRowIndexSlice<'a> {
    segment_sha256: [u8; 32],
    header: SupplementSegmentHeader,
    base_row: usize,
    bytes: &'a [u8],
}

impl VerifiedSupplementRowIndexSlice<'_> {
    /// Decodes the `80`-byte row index entry at segment-local `row_idx`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] when `row_idx`
    /// lies outside this slice or the entry contains invalid flags/reserved bytes.
    pub fn entry(
        &self,
        row_idx: usize,
    ) -> Result<DecodedRowIndexEntry, SettledSupplementSegmentError> {
        let local_idx = row_idx.checked_sub(self.base_row).ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat(
                "supplement row index slice precedes requested row".to_owned(),
            )
        })?;
        let byte_start = local_idx.checked_mul(ROW_INDEX_ENTRY_LEN).ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat(
                "supplement row index offset overflow".to_owned(),
            )
        })?;
        let byte_end = byte_start.checked_add(ROW_INDEX_ENTRY_LEN).ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat(
                "supplement row index offset overflow".to_owned(),
            )
        })?;
        let slice = self.bytes.get(byte_start..byte_end).ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat(
                "supplement row index slice does not cover requested row".to_owned(),
            )
        })?;
        let fixed: &[u8; ROW_INDEX_ENTRY_LEN] = slice.try_into().map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat(
                "short supplement row index entry".to_owned(),
            )
        })?;
        DecodedRowIndexEntry::decode(fixed)
    }

    /// Returns the wire-order `32`-byte block hash stored for segment-local `row_idx`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] if `row_idx` is
    /// outside this slice or malformed.
    pub fn block_hash_wire(
        &self,
        row_idx: usize,
    ) -> Result<[u8; 32], SettledSupplementSegmentError> {
        Ok(self.entry(row_idx)?.block_hash_wire)
    }
}

/// Public read-only snapshot of one `ZSTSUP01` chunk index record and its validation state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SupplementChunkDescriptor {
    /// Starting byte offset relative to `header.data_offset()`.
    pub data_rel_offset: u64,
    /// Stored chunk payload byte length.
    pub compressed_len: u32,
    /// Uncompressed chunk byte length.
    pub uncompressed_len: u32,
    /// SHA-256 digest of the stored chunk payload.
    pub chunk_sha256: [u8; 32],
    /// Current sticky atomic validation state (`VALIDATION_*`).
    pub validation_state: u8,
}

/// One compressed chunk fetch and decode step emitted by
/// [`SettledSupplementSegmentIndex::plan_block_range`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SupplementChunkReadStep {
    segment_sha256: [u8; 32],
    chunk_idx: usize,
    row_range: Range<usize>,
    compressed_range: ByteRange,
    uncompressed_len: usize,
}

impl SupplementChunkReadStep {
    /// Zero-based index of the touched compressed chunk.
    #[must_use]
    pub const fn chunk_idx(&self) -> usize {
        self.chunk_idx
    }

    /// Segment-relative block row indices within this chunk requested by the caller.
    #[must_use]
    pub const fn row_range(&self) -> Range<usize> {
        self.row_range.start..self.row_range.end
    }

    /// Positional byte range of the compressed chunk payload in the segment.
    #[must_use]
    pub const fn compressed_range(&self) -> ByteRange {
        self.compressed_range
    }

    /// Exact expected decompressed byte length of this chunk.
    #[must_use]
    pub const fn uncompressed_len(&self) -> usize {
        self.uncompressed_len
    }
}

/// Sans-I/O range plan returned by [`SettledSupplementSegmentIndex::plan_block_range`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SupplementRangePlan {
    row_index_range: ByteRange,
    first_row: usize,
    last_row: usize,
    chunks: Vec<SupplementChunkReadStep>,
}

impl SupplementRangePlan {
    /// Positional [`ByteRange`] of raw `80`-byte row index entries to fetch once
    /// for all chunks in this plan (page-aligned under [`IndexPageIntegrity::PortablePageDigests`]).
    #[must_use]
    pub const fn row_index_range(&self) -> ByteRange {
        self.row_index_range
    }

    /// First segment-relative block row covered by the plan.
    #[must_use]
    pub const fn first_row(&self) -> usize {
        self.first_row
    }

    /// Last inclusive segment-relative block row covered by the plan.
    #[must_use]
    pub const fn last_row(&self) -> usize {
        self.last_row
    }

    /// Ordered compressed chunk read steps covering `[first_row..=last_row]`.
    #[must_use]
    pub fn chunks(&self) -> &[SupplementChunkReadStep] {
        &self.chunks
    }
}

/// One chunk step in [`SupplementSplicePlan`] where `compressed_range` is `None`
/// if Tag-1 data is not needed for any block in `step.row_range()`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SupplementSpliceChunkStep {
    decode_step: SupplementChunkReadStep,
    needs_chunk: bool,
}

impl SupplementSpliceChunkStep {
    /// Underlying decode step for chunk index and row bounds.
    #[must_use]
    pub const fn decode_step(&self) -> &SupplementChunkReadStep {
        &self.decode_step
    }

    /// Segment byte range for the compressed chunk if Tag-1 splicing needs it.
    #[must_use]
    pub const fn compressed_range(&self) -> Option<ByteRange> {
        if self.needs_chunk {
            Some(self.decode_step.compressed_range)
        } else {
            None
        }
    }
}

/// Sans-I/O splice plan returned by [`SettledSupplementSegmentIndex::plan_splice_range`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SupplementSplicePlan {
    row_index_range: ByteRange,
    first_row: usize,
    last_row: usize,
    chunks: Vec<SupplementSpliceChunkStep>,
}

impl SupplementSplicePlan {
    /// Positional [`ByteRange`] of raw `80`-byte row index entries needed for
    /// envelope checks and row decoding.
    #[must_use]
    pub const fn row_index_range(&self) -> ByteRange {
        self.row_index_range
    }

    /// First inclusive segment-relative row covered by this splice plan.
    #[must_use]
    pub const fn first_row(&self) -> usize {
        self.first_row
    }

    /// Last inclusive segment-relative row covered by this splice plan.
    #[must_use]
    pub const fn last_row(&self) -> usize {
        self.last_row
    }

    /// Ordered splice steps across chunks.
    #[must_use]
    pub fn chunks(&self) -> &[SupplementSpliceChunkStep] {
        &self.chunks
    }

    /// Returns `true` when at least one chunk in this plan carries Tag-1 entries
    /// required by the splice selection.
    #[must_use]
    pub fn needs_any_chunk(&self) -> bool {
        self.chunks.iter().any(|step| step.needs_chunk)
    }
}

/// Compact `ZSTSUP01` in-memory index (`4.5 B/block` externally authenticated,
/// `5.0 B/block` portable) with sans-I/O range planning and verification.
pub struct SettledSupplementSegmentIndex {
    identity: SupplementSegmentIdentity,
    header: SupplementSegmentHeader,
    codec: SupplementCompressionCodec,
    chunks: Box<[IndexedChunk]>,
    rows: Box<[CompactSupplementRow]>,
    row_index_page_digests: Option<Box<[[u8; 32]]>>,
    integrity: IndexPageIntegrity,
}

impl SettledSupplementSegmentIndex {
    /// Returns the heap bytes retained by the decoded tables, excluding page digests.
    #[must_use]
    pub fn decoded_tables_heap_bytes(&self) -> usize {
        size_of_val(self.rows.as_ref()) + size_of_val(self.chunks.as_ref())
    }

    /// Authenticates and decodes a `ZSTSUP01` index using portable `64`-row
    /// SHA-256 page digests.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on malformed fields, `sha256`
    /// or `index_sha256` pin mismatch, or invalid chunk/row bounds.
    pub fn decode_index(
        header_bytes: &[u8; HEADER_LEN],
        indexes_and_trailer: &[u8],
        expected: &SupplementSegmentIdentity,
        total_len: u64,
    ) -> Result<Self, SettledSupplementSegmentError> {
        Self::decode_index_with_integrity(
            header_bytes,
            indexes_and_trailer,
            expected,
            total_len,
            IndexPageIntegrity::PortablePageDigests,
        )
    }

    /// Authenticates and decodes a `ZSTSUP01` header, raw chunk index, raw row
    /// index, and trailing `32`-byte SHA-256 trailer in `O(index)` with the
    /// chosen [`IndexPageIntegrity`] policy.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on malformed fields, `sha256`
    /// or `index_sha256` pin mismatch, or invalid chunk/row bounds.
    pub fn decode_index_with_integrity(
        header_bytes: &[u8; HEADER_LEN],
        indexes_and_trailer: &[u8],
        expected: &SupplementSegmentIdentity,
        total_len: u64,
        integrity: IndexPageIntegrity,
    ) -> Result<Self, SettledSupplementSegmentError> {
        let header = SupplementSegmentHeader::decode(header_bytes, expected, total_len)?;
        let codec = header.codec()?;
        let expected_range = header.indexes_and_trailer_range()?;
        if indexes_and_trailer.len() != expected_range.len {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement indexes and trailer length disagrees with header".to_owned(),
            ));
        }
        let chunk_count = usize::try_from(header.chunk_count()?).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("chunk count exceeds usize".to_owned())
        })?;
        let row_count = usize::try_from(header.block_count).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("block count exceeds usize".to_owned())
        })?;
        let (raw_chunks, rest) = indexes_and_trailer.split_at(chunk_count * CHUNK_INDEX_ENTRY_LEN);
        let (raw_rows, trailer) = rest.split_at(row_count * ROW_INDEX_ENTRY_LEN);
        if trailer != expected.sha256 {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "supplement segment SHA-256 trailer disagrees with pinned identity".to_owned(),
            ));
        }
        verify_index_digest(
            header_bytes,
            raw_chunks,
            raw_rows,
            trailer,
            &expected.index_sha256,
        )?;
        let (chunks, rows) = decode_and_validate_tables(&header, codec, raw_chunks, raw_rows)?;
        let row_index_page_digests = matches!(integrity, IndexPageIntegrity::PortablePageDigests)
            .then(|| compute_row_page_digests(raw_rows));
        Ok(Self {
            identity: *expected,
            header,
            codec,
            chunks,
            rows,
            row_index_page_digests,
            integrity,
        })
    }

    /// Returns the authenticated identity metadata for this segment.
    #[must_use]
    pub const fn identity(&self) -> &SupplementSegmentIdentity {
        &self.identity
    }

    /// Returns the decoded `128`-byte header.
    #[must_use]
    pub const fn header(&self) -> SupplementSegmentHeader {
        self.header
    }

    /// Returns the compression codec declared in the admitted segment header.
    #[must_use]
    pub const fn codec(&self) -> SupplementCompressionCodec {
        self.codec
    }

    /// Returns the number of contiguous blocks grouped per chunk frame.
    #[must_use]
    pub const fn chunk_blocks(&self) -> u16 {
        self.header.chunk_blocks
    }

    /// Returns the number of contiguous blocks covered by this segment.
    #[must_use]
    pub const fn block_count(&self) -> usize {
        self.rows.len()
    }

    /// Returns the number of compressed chunks indexed by this segment.
    #[must_use]
    pub const fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    /// Returns a snapshot of chunk `chunk_idx`, or `None` if out of bounds.
    #[must_use]
    pub fn chunk(&self, chunk_idx: usize) -> Option<SupplementChunkDescriptor> {
        self.chunks
            .get(chunk_idx)
            .map(|chunk| SupplementChunkDescriptor {
                data_rel_offset: chunk.data_rel_offset,
                compressed_len: chunk.compressed_len,
                uncompressed_len: chunk.uncompressed_len,
                chunk_sha256: chunk.chunk_sha256,
                validation_state: chunk.validation_state(),
            })
    }

    /// Returns the sticky validation state (`VALIDATION_*`) of row `row_idx`, if in bounds.
    #[must_use]
    pub fn row_validation_state(&self, row_idx: usize) -> Option<u8> {
        self.rows
            .get(row_idx)
            .map(CompactSupplementRow::validation_state)
    }

    /// Returns `true` when Tag 1 recorded transparent script data or fee metadata at `row_idx`.
    #[must_use]
    pub fn has_transparent_at(&self, row_idx: usize) -> bool {
        self.rows
            .get(row_idx)
            .is_some_and(CompactSupplementRow::has_transparent)
    }

    /// Returns `true` when Tag 1 recorded post-quantum transparent data at `row_idx`.
    #[must_use]
    pub fn has_pq_transparent_at(&self, row_idx: usize) -> bool {
        self.rows
            .get(row_idx)
            .is_some_and(CompactSupplementRow::has_pq_transparent)
    }

    /// Returns `true` when `row_idx` carries at least one transaction fee exceeding `u32::MAX`.
    #[must_use]
    pub fn has_wide_fee_at(&self, row_idx: usize) -> bool {
        self.rows
            .get(row_idx)
            .is_some_and(CompactSupplementRow::has_wide_fee)
    }

    /// Returns `true` when `selection` requires reading chunk Tag 1 for `row_idx`.
    #[must_use]
    pub fn splice_needs_tag1(
        &self,
        selection: CompactBlockSpliceSelection,
        row_idx: usize,
    ) -> bool {
        self.rows
            .get(row_idx)
            .is_some_and(|row| splice_needs_tag1(selection, row))
    }

    /// Returns the [`IndexPageIntegrity`] policy configured when admitting this index.
    #[must_use]
    pub const fn integrity(&self) -> IndexPageIntegrity {
        self.integrity
    }

    /// Returns the heap bytes retained by compact chunk metadata (`56 B/chunk`),
    /// compact `1`-byte row states, and optional portable page digests.
    #[must_use]
    pub fn heap_metadata_bytes(&self) -> usize {
        let chunk_bytes = self.chunks.len() * std::mem::size_of::<IndexedChunk>();
        let row_bytes = self.rows.len() * std::mem::size_of::<CompactSupplementRow>();
        let page_bytes = self
            .row_index_page_digests
            .as_ref()
            .map_or(0, |pages| pages.len() * 32);
        chunk_bytes + row_bytes + page_bytes
    }

    /// Decodes the parent hash preceding the first block in this segment.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::PayloadIntegrity`] if the header's
    /// wire parent hash is invalid.
    pub fn first_previous_block_hash(&self) -> Result<BlockHash, SettledSupplementSegmentError> {
        block_hash_wire_to_domain(&self.header.first_prev_hash_wire)
    }

    /// Maps `height` to its zero-based segment-local row index.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::HeightOutOfRange`] when `height`
    /// lies outside `[start_height, end_block.height]`.
    pub fn row_index_for(
        &self,
        height: BlockHeight,
    ) -> Result<usize, SettledSupplementSegmentError> {
        if height < self.identity.start_height || height > self.identity.end_block.height {
            return Err(SettledSupplementSegmentError::HeightOutOfRange {
                height,
                start: self.identity.start_height,
                end: self.identity.end_block.height,
            });
        }
        usize::try_from(height.value() - self.identity.start_height.value()).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("row index exceeds usize".to_owned())
        })
    }

    /// Maps inclusive `[start_height, end_height]` to segment-local `(first_row, last_row)`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::HeightOutOfRange`] if reversed or out of bounds.
    pub fn row_range_for(
        &self,
        start_height: BlockHeight,
        end_height: BlockHeight,
    ) -> Result<(usize, usize), SettledSupplementSegmentError> {
        if end_height < start_height {
            return Err(SettledSupplementSegmentError::HeightOutOfRange {
                height: end_height,
                start: start_height,
                end: self.identity.end_block.height,
            });
        }
        Ok((
            self.row_index_for(start_height)?,
            self.row_index_for(end_height)?,
        ))
    }

    /// Reconstructs the authenticated [`BlockEnvelopeIdentity`] for segment-local
    /// `row_idx` after confirming `verified_rows` belongs to this segment.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if `verified_rows` belongs to a
    /// different segment, `row_idx` arithmetic overflows, or `verified_rows`
    /// fails to cover `row_idx` and any required predecessor hash.
    pub fn expected_envelope_from_slice(
        &self,
        row_idx: usize,
        verified_rows: VerifiedSupplementRowIndexSlice<'_>,
    ) -> Result<BlockEnvelopeIdentity, SettledSupplementSegmentError> {
        if verified_rows.segment_sha256 != self.identity.sha256 {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "verified supplement row index slice belongs to a different segment".to_owned(),
            ));
        }
        expected_envelope_from_slice(&self.header, row_idx, verified_rows)
    }

    /// Maps segment-local `row_idx` to its enclosing chunk index.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] if out of bounds.
    pub fn chunk_index_for_row(
        &self,
        row_idx: usize,
    ) -> Result<usize, SettledSupplementSegmentError> {
        if row_idx >= self.rows.len() {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "row index exceeds block_count".to_owned(),
            ));
        }
        let chunk_idx = row_idx / usize::from(self.header.chunk_blocks);
        if chunk_idx >= self.chunks.len() {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "row maps past chunk index end".to_owned(),
            ));
        }
        Ok(chunk_idx)
    }

    /// Checks that neither `row_idx` nor its enclosing chunk has latched `VALIDATION_INVALID`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::PayloadIntegrity`] if invalid.
    pub fn ensure_row_not_invalid(
        &self,
        row_idx: usize,
    ) -> Result<(), SettledSupplementSegmentError> {
        let chunk_idx = self.chunk_index_for_row(row_idx)?;
        if self.chunks[chunk_idx].validation_state() == VALIDATION_INVALID
            || self.rows[row_idx].validation_state() == VALIDATION_INVALID
        {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "supplement block chunk or row failed prior verification".to_owned(),
            ));
        }
        Ok(())
    }

    /// Checks that no chunk or row anywhere in the segment has latched `VALIDATION_INVALID`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::PayloadIntegrity`] if any chunk
    /// or row failed verification.
    pub fn ensure_all_valid(&self) -> Result<(), SettledSupplementSegmentError> {
        if self
            .chunks
            .iter()
            .any(|chunk| chunk.validation_state() == VALIDATION_INVALID)
            || self
                .rows
                .iter()
                .any(|row| row.validation_state() == VALIDATION_INVALID)
        {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "supplement segment chunk or row failed prior verification".to_owned(),
            ));
        }
        Ok(())
    }

    /// Marks `chunk_idx` as `VALIDATION_VALID` when currently unvalidated.
    pub fn mark_chunk_valid(&self, chunk_idx: usize) {
        if let Some(chunk) = self.chunks.get(chunk_idx) {
            chunk.mark_valid();
        }
    }

    /// Permanently latches `VALIDATION_INVALID` onto `chunk_idx`.
    pub fn mark_chunk_invalid(&self, chunk_idx: usize) {
        if let Some(chunk) = self.chunks.get(chunk_idx) {
            chunk.mark_invalid();
        }
    }

    /// Permanently latches `VALIDATION_INVALID` onto every row in `row_range`.
    pub fn mark_row_range_invalid(&self, row_range: Range<usize>) {
        let end = row_range.end.min(self.rows.len());
        for row_idx in row_range.start..end {
            self.rows[row_idx].mark_invalid();
        }
    }

    /// Verifies `streamed` chunk digests against the admitted chunk index and
    /// marks chunks `VALIDATION_VALID`, or latches `VALIDATION_INVALID` on mismatch.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::PayloadIntegrity`] on count or
    /// SHA-256 mismatch.
    pub fn validate_streamed_chunks(
        &self,
        streamed: &[[u8; 32]],
    ) -> Result<(), SettledSupplementSegmentError> {
        if streamed.len() != self.chunks.len() {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "streamed chunk digest count disagrees with chunk index".to_owned(),
            ));
        }
        for (idx, (chunk, computed)) in self.chunks.iter().zip(streamed.iter()).enumerate() {
            if *computed != chunk.chunk_sha256 {
                chunk.mark_invalid();
                return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "supplement chunk {idx} SHA-256 digest mismatch during admission"
                )));
            }
            chunk.mark_valid();
        }
        Ok(())
    }

    /// Returns the positional [`ByteRange`] needed to read `height`'s block hash.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if `height` is outside the segment
    /// or its chunk/row failed prior verification.
    pub fn block_hash_byte_range(
        &self,
        height: BlockHeight,
    ) -> Result<ByteRange, SettledSupplementSegmentError> {
        let row_idx = self.row_index_for(height)?;
        self.ensure_row_not_invalid(row_idx)?;
        if matches!(self.integrity, IndexPageIntegrity::PortablePageDigests) {
            let (_start_row, range) = self.aligned_page_range_for_rows(row_idx, row_idx + 1)?;
            return Ok(range);
        }
        let offset = self
            .header
            .row_index_offset
            .checked_add((row_idx as u64) * ROW_INDEX_ENTRY_LEN as u64)
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat("row index offset overflow".to_owned())
            })?;
        Ok(ByteRange::new(offset, 32))
    }

    /// Decodes `height`'s authenticated [`BlockHash`] from a fetched row-index slice.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if `height` is invalid, `slice`
    /// fails bounds or page-digest verification, or the hash is non-canonical.
    pub fn decode_block_hash_from_slice(
        &self,
        height: BlockHeight,
        slice: SupplementRowIndexSlice<'_>,
    ) -> Result<BlockHash, SettledSupplementSegmentError> {
        let row_idx = self.row_index_for(height)?;
        self.ensure_row_not_invalid(row_idx)?;
        if matches!(self.integrity, IndexPageIntegrity::PortablePageDigests) {
            let verified = self.authenticate_row_index_slice(slice)?;
            return block_hash_wire_to_domain(&verified.block_hash_wire(row_idx)?);
        }
        let expected_offset = self
            .header
            .row_index_offset
            .checked_add((row_idx as u64) * ROW_INDEX_ENTRY_LEN as u64)
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat("row index offset overflow".to_owned())
            })?;
        let local_start = expected_offset
            .checked_sub(slice.base_offset)
            .and_then(|delta| usize::try_from(delta).ok())
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat(
                    "supplement row slice does not cover block hash".to_owned(),
                )
            })?;
        let bytes = slice
            .bytes
            .get(local_start..local_start + 32)
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat(
                    "short supplement block hash slice".to_owned(),
                )
            })?;
        let wire: &[u8; 32] = bytes.try_into().map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("short supplement hash bytes".to_owned())
        })?;
        block_hash_wire_to_domain(wire)
    }

    /// Authenticates raw `80`-byte row index bytes against full `64`-row page
    /// digests when [`IndexPageIntegrity::PortablePageDigests`] is active.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] on misaligned
    /// slices or [`SettledSupplementSegmentError::PayloadIntegrity`] on page
    /// digest mismatch, latching sticky invalid state on that page's rows.
    pub fn authenticate_row_index_slice<'a>(
        &self,
        slice: SupplementRowIndexSlice<'a>,
    ) -> Result<VerifiedSupplementRowIndexSlice<'a>, SettledSupplementSegmentError> {
        let rel = slice
            .base_offset
            .checked_sub(self.header.row_index_offset)
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat(
                    "supplement row index slice begins before row_index_offset".to_owned(),
                )
            })?;
        if !rel.is_multiple_of(ROW_INDEX_ENTRY_LEN as u64)
            || !slice.bytes.len().is_multiple_of(ROW_INDEX_ENTRY_LEN)
        {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement row index slice is not aligned to 80-byte entries".to_owned(),
            ));
        }
        let start_row = usize::try_from(rel / ROW_INDEX_ENTRY_LEN as u64).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("row offset exceeds usize".to_owned())
        })?;
        let row_count = slice.bytes.len() / ROW_INDEX_ENTRY_LEN;
        let end_row = start_row.checked_add(row_count).ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat("row end index exceeds usize".to_owned())
        })?;
        if end_row > self.rows.len() {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement row index slice extends past block_count".to_owned(),
            ));
        }
        if let Some(digests) = &self.row_index_page_digests {
            self.verify_portable_row_pages(start_row, end_row, slice.bytes, digests)?;
        }
        Ok(VerifiedSupplementRowIndexSlice {
            segment_sha256: self.identity.sha256,
            header: self.header,
            base_row: start_row,
            bytes: slice.bytes,
        })
    }

    fn verify_portable_row_pages(
        &self,
        start_row: usize,
        end_row: usize,
        raw_slice: &[u8],
        digests: &[[u8; 32]],
    ) -> Result<(), SettledSupplementSegmentError> {
        if start_row == end_row {
            return Ok(());
        }
        if !start_row.is_multiple_of(INDEX_PAGE_ROWS)
            || (end_row != self.rows.len() && !end_row.is_multiple_of(INDEX_PAGE_ROWS))
        {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "portable supplement row index slice must cover full 64-row pages".to_owned(),
            ));
        }
        let first_page = start_row / INDEX_PAGE_ROWS;
        for (page_offset, page_bytes) in raw_slice
            .chunks(INDEX_PAGE_ROWS * ROW_INDEX_ENTRY_LEN)
            .enumerate()
        {
            let page_idx = first_page + page_offset;
            let computed: [u8; 32] = Sha256::digest(page_bytes).into();
            if computed != digests[page_idx] {
                let bad_start = page_idx * INDEX_PAGE_ROWS;
                let bad_end = (bad_start + INDEX_PAGE_ROWS).min(self.rows.len());
                self.mark_row_range_invalid(bad_start..bad_end);
                return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "portable supplement row index page {page_idx} SHA-256 mismatch"
                )));
            }
        }
        Ok(())
    }

    /// Plans sans-I/O fetches (one coalesced `row_index_range` plus touched
    /// `16`-block compressed chunks) across `[start_height, end_height]`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on invalid height bounds or
    /// previously latched invalid chunks/rows.
    pub fn plan_block_range(
        &self,
        start_height: BlockHeight,
        end_height: BlockHeight,
    ) -> Result<SupplementRangePlan, SettledSupplementSegmentError> {
        let (first_row, last_row) = self.row_range_for(start_height, end_height)?;
        let chunks = self.build_chunk_steps(first_row, last_row)?;
        let row_index_range = self.row_index_range_for(first_row, last_row)?;
        Ok(SupplementRangePlan {
            row_index_range,
            first_row,
            last_row,
            chunks,
        })
    }

    /// Plans sans-I/O fetches for wire splicing across `[start_height, end_height]`,
    /// omitting chunk fetches where no block carries needed Tag-1 entries.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on out-of-range heights, sticky
    /// invalid state, or wide fees unrepresentable on `CompactTx` wire frames.
    pub fn plan_splice_range(
        &self,
        start_height: BlockHeight,
        end_height: BlockHeight,
        selection: CompactBlockSpliceSelection,
    ) -> Result<SupplementSplicePlan, SettledSupplementSegmentError> {
        let (first_row, last_row) = self.row_range_for(start_height, end_height)?;
        for row_idx in first_row..=last_row {
            self.ensure_row_not_invalid(row_idx)?;
            if self.rows[row_idx].has_wide_fee() {
                return Err(SettledSupplementSegmentError::PayloadIntegrity(
                    "supplement compact transaction fee exceeds u32".to_owned(),
                ));
            }
        }
        let raw_steps = self.build_chunk_steps(first_row, last_row)?;
        let chunks = raw_steps
            .into_iter()
            .map(|decode_step| {
                let needs_chunk = decode_step
                    .row_range
                    .clone()
                    .any(|idx| splice_needs_tag1(selection, &self.rows[idx]));
                SupplementSpliceChunkStep {
                    decode_step,
                    needs_chunk,
                }
            })
            .collect();
        let row_index_range = self.row_index_range_for(first_row, last_row)?;
        Ok(SupplementSplicePlan {
            row_index_range,
            first_row,
            last_row,
            chunks,
        })
    }

    /// Verifies exact byte length and SHA-256 of a fetched compressed chunk,
    /// returning its expected decompressed byte length.
    ///
    /// Latches sticky `VALIDATION_INVALID` on length or SHA-256 mismatch.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on out-of-bounds `chunk_idx`,
    /// prior invalid state, length mismatch, or SHA-256 mismatch.
    pub fn verify_compressed_chunk(
        &self,
        chunk_idx: usize,
        compressed_chunk_bytes: &[u8],
    ) -> Result<usize, SettledSupplementSegmentError> {
        let chunk = self.chunks.get(chunk_idx).ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat("chunk index out of bounds".to_owned())
        })?;
        if chunk.validation_state() == VALIDATION_INVALID {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "supplement chunk failed prior verification".to_owned(),
            ));
        }
        let expected_len = usize::try_from(chunk.compressed_len).map_err(|_| {
            chunk.mark_invalid();
            SettledSupplementSegmentError::InvalidFormat(
                "compressed chunk exceeds usize".to_owned(),
            )
        })?;
        if compressed_chunk_bytes.len() != expected_len {
            chunk.mark_invalid();
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "fetched compressed chunk length disagrees with index".to_owned(),
            ));
        }
        if !matches!(self.integrity, IndexPageIntegrity::ExternallyAuthenticated) {
            let actual_sha: [u8; 32] = Sha256::digest(compressed_chunk_bytes).into();
            if actual_sha != chunk.chunk_sha256 {
                chunk.mark_invalid();
                return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "supplement chunk {chunk_idx} SHA-256 digest mismatch"
                )));
            }
        }
        usize::try_from(chunk.uncompressed_len).map_err(|_| {
            chunk.mark_invalid();
            SettledSupplementSegmentError::InvalidFormat(
                "uncompressed chunk exceeds usize".to_owned(),
            )
        })
    }

    /// Verifies and decodes one sans-I/O [`SupplementChunkReadStep`] from a
    /// fetched compressed chunk buffer and authenticated `verified_rows` slice.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on buffer size mismatch,
    /// index/chunk/payload SHA-256 mismatch, Zstd decompression error (or disabled
    /// `zstd` crate feature), or malformed tagged sections.
    pub fn verify_and_decode_chunk(
        &self,
        step: &SupplementChunkReadStep,
        compressed_chunk_bytes: &[u8],
        verified_rows: VerifiedSupplementRowIndexSlice<'_>,
    ) -> Result<Vec<BlockSupplementRecord>, SettledSupplementSegmentError> {
        if step.segment_sha256 != self.identity.sha256 {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement chunk read step belongs to a different segment".to_owned(),
            ));
        }
        if verified_rows.segment_sha256 != self.identity.sha256 {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "verified supplement row index slice belongs to a different segment".to_owned(),
            ));
        }
        let uncompressed_len =
            self.verify_compressed_chunk(step.chunk_idx, compressed_chunk_bytes)?;
        let chunk = &self.chunks[step.chunk_idx];
        let chunk_bytes = match self.codec {
            SupplementCompressionCodec::None => compressed_chunk_bytes.to_vec(),
            SupplementCompressionCodec::Zstd => decompress_zstd_chunk(
                step.chunk_idx,
                chunk,
                compressed_chunk_bytes,
                uncompressed_len,
            )?,
        };
        chunk.mark_valid();
        self.decode_chunk_rows(step, &chunk_bytes, verified_rows)
    }

    /// Verifies per-row payload SHA-256 digests and decodes all blocks in
    /// `step.row_range()` from an already-decompressed `chunk_bytes` buffer.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on prior invalid state, offset/SHA-256
    /// mismatch, or malformed tagged block sections, latching `VALIDATION_INVALID`.
    pub fn decode_chunk_rows(
        &self,
        step: &SupplementChunkReadStep,
        chunk_bytes: &[u8],
        verified_rows: VerifiedSupplementRowIndexSlice<'_>,
    ) -> Result<Vec<BlockSupplementRecord>, SettledSupplementSegmentError> {
        self.validate_chunk_decode_inputs(step, verified_rows)?;
        let mut out = Vec::with_capacity(step.row_range.len());
        for row_idx in step.row_range() {
            out.push(self.decode_verified_row_from_chunk(row_idx, chunk_bytes, verified_rows)?);
        }
        Ok(out)
    }

    /// Decodes only Tag-1 transparent supplements for `step.row_range()` from
    /// an already-decompressed `chunk_bytes` buffer.
    ///
    /// Skips per-row SHA-256 when kernel `fs-verity` authenticates the file
    /// ([`IndexPageIntegrity::ExternallyAuthenticated`]) or when `chunk_bytes`
    /// came from the verified in-memory chunk cache and that row already
    /// passed validation.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on prior invalid state,
    /// offset/SHA-256 mismatch, or malformed Tag-1/Tag-2 framing, latching
    /// `VALIDATION_INVALID`.
    pub fn decode_chunk_tag1_rows(
        &self,
        step: &SupplementChunkReadStep,
        chunk_bytes: &[u8],
        verified_rows: VerifiedSupplementRowIndexSlice<'_>,
        chunk_from_verified_cache: bool,
    ) -> Result<Vec<Vec<CompactTransparentSupplementTx>>, SettledSupplementSegmentError> {
        self.validate_chunk_decode_inputs(step, verified_rows)?;
        let mut out = Vec::with_capacity(step.row_range.len());
        for row_idx in step.row_range() {
            out.push(self.decode_tag1_row_from_chunk(
                row_idx,
                chunk_bytes,
                verified_rows,
                chunk_from_verified_cache,
            )?);
        }
        Ok(out)
    }

    fn validate_chunk_decode_inputs(
        &self,
        step: &SupplementChunkReadStep,
        verified_rows: VerifiedSupplementRowIndexSlice<'_>,
    ) -> Result<(), SettledSupplementSegmentError> {
        if step.segment_sha256 != self.identity.sha256 {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement chunk read step belongs to a different segment".to_owned(),
            ));
        }
        if verified_rows.segment_sha256 != self.identity.sha256 {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "verified supplement row index slice belongs to a different segment".to_owned(),
            ));
        }
        if !step.row_range.is_empty() && step.row_range.start > 0 {
            let _ = verified_rows.block_hash_wire(step.row_range.start - 1)?;
        }
        for row_idx in step.row_range() {
            self.ensure_row_not_invalid(row_idx)?;
            let _ = verified_rows.entry(row_idx)?;
        }
        Ok(())
    }

    fn slice_and_verify_row<'a>(
        &self,
        row_idx: usize,
        chunk_bytes: &'a [u8],
        verified_rows: VerifiedSupplementRowIndexSlice<'_>,
        skip_sha256: bool,
    ) -> Result<(&'a [u8], BlockEnvelopeIdentity, u8), SettledSupplementSegmentError> {
        let row = &self.rows[row_idx];
        let entry = verified_rows
            .entry(row_idx)
            .inspect_err(|_| row.mark_invalid())?;
        let start = usize::try_from(entry.chunk_rel_offset).map_err(|_| {
            row.mark_invalid();
            SettledSupplementSegmentError::InvalidFormat("row offset exceeds usize".to_owned())
        })?;
        let len = usize::try_from(entry.uncompressed_len).map_err(|_| {
            row.mark_invalid();
            SettledSupplementSegmentError::InvalidFormat("row length exceeds usize".to_owned())
        })?;
        let end = start.checked_add(len).ok_or_else(|| {
            row.mark_invalid();
            SettledSupplementSegmentError::InvalidFormat("row span overflow".to_owned())
        })?;
        let raw_row = chunk_bytes.get(start..end).ok_or_else(|| {
            row.mark_invalid();
            SettledSupplementSegmentError::PayloadIntegrity(
                "row span extends past decompressed chunk bounds".to_owned(),
            )
        })?;
        if !skip_sha256 {
            let actual_sha: [u8; 32] = Sha256::digest(raw_row).into();
            if actual_sha != entry.payload_sha256 {
                row.mark_invalid();
                return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "supplement block row {row_idx} payload SHA-256 mismatch"
                )));
            }
        }
        let envelope = self
            .expected_envelope_from_slice(row_idx, verified_rows)
            .inspect_err(|_| row.mark_invalid())?;
        Ok((raw_row, envelope, row.row_flags()))
    }

    fn decode_tag1_row_from_chunk(
        &self,
        row_idx: usize,
        chunk_bytes: &[u8],
        verified_rows: VerifiedSupplementRowIndexSlice<'_>,
        chunk_from_verified_cache: bool,
    ) -> Result<Vec<CompactTransparentSupplementTx>, SettledSupplementSegmentError> {
        let row = &self.rows[row_idx];
        let skip_sha256 = matches!(self.integrity, IndexPageIntegrity::ExternallyAuthenticated)
            || (chunk_from_verified_cache && row.validation_state() == VALIDATION_VALID);
        let (raw_row, envelope, row_flags) =
            self.slice_and_verify_row(row_idx, chunk_bytes, verified_rows, skip_sha256)?;
        match decode_tag1_only_record(raw_row, envelope, row_flags) {
            Ok(transparent) => {
                row.mark_valid();
                Ok(transparent)
            }
            Err(err) => {
                row.mark_invalid();
                Err(err)
            }
        }
    }

    fn decode_verified_row_from_chunk(
        &self,
        row_idx: usize,
        chunk_bytes: &[u8],
        verified_rows: VerifiedSupplementRowIndexSlice<'_>,
    ) -> Result<BlockSupplementRecord, SettledSupplementSegmentError> {
        let row = &self.rows[row_idx];
        let (raw_row, envelope, row_flags) =
            self.slice_and_verify_row(row_idx, chunk_bytes, verified_rows, false)?;
        match decode_block_record(raw_row, envelope, row_flags) {
            Ok(record) => {
                row.mark_valid();
                Ok(record)
            }
            Err(err) => {
                row.mark_invalid();
                Err(err)
            }
        }
    }

    fn build_chunk_steps(
        &self,
        first_row: usize,
        last_row: usize,
    ) -> Result<Vec<SupplementChunkReadStep>, SettledSupplementSegmentError> {
        let chunk_span = usize::from(self.header.chunk_blocks);
        let first_chunk = first_row / chunk_span;
        let last_chunk = last_row / chunk_span;
        let mut steps = Vec::with_capacity(last_chunk - first_chunk + 1);
        for chunk_idx in first_chunk..=last_chunk {
            let chunk_row_start = (chunk_idx * chunk_span).max(first_row);
            let chunk_row_end = ((chunk_idx + 1) * chunk_span - 1).min(last_row);
            for row_idx in chunk_row_start..=chunk_row_end {
                self.ensure_row_not_invalid(row_idx)?;
            }
            let chunk = &self.chunks[chunk_idx];
            let abs_offset = self
                .header
                .data_offset
                .checked_add(chunk.data_rel_offset)
                .ok_or_else(|| {
                    SettledSupplementSegmentError::InvalidFormat(
                        "chunk file offset overflow".to_owned(),
                    )
                })?;
            let compressed_len = usize::try_from(chunk.compressed_len).map_err(|_| {
                SettledSupplementSegmentError::InvalidFormat(
                    "compressed chunk exceeds usize".to_owned(),
                )
            })?;
            let uncompressed_len = usize::try_from(chunk.uncompressed_len).map_err(|_| {
                SettledSupplementSegmentError::InvalidFormat(
                    "uncompressed chunk exceeds usize".to_owned(),
                )
            })?;
            steps.push(SupplementChunkReadStep {
                segment_sha256: self.identity.sha256,
                chunk_idx,
                row_range: chunk_row_start..chunk_row_end + 1,
                compressed_range: ByteRange::new(abs_offset, compressed_len),
                uncompressed_len,
            });
        }
        Ok(steps)
    }

    /// Returns the coalesced row-index [`ByteRange`] required for `[first_row..=last_row]`,
    /// including `first_row - 1` (previous hash) and page alignment when portable.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::InvalidFormat`] on arithmetic overflow.
    pub fn row_index_range_for(
        &self,
        first_row: usize,
        last_row: usize,
    ) -> Result<ByteRange, SettledSupplementSegmentError> {
        let needed_start = first_row.saturating_sub(1);
        let needed_end = last_row + 1;
        if matches!(self.integrity, IndexPageIntegrity::PortablePageDigests) {
            let (_start, range) = self.aligned_page_range_for_rows(needed_start, needed_end)?;
            return Ok(range);
        }
        self.exact_row_index_range(needed_start, needed_end)
    }

    fn aligned_page_range_for_rows(
        &self,
        start_row: usize,
        end_row_excl: usize,
    ) -> Result<(usize, ByteRange), SettledSupplementSegmentError> {
        let aligned_start = (start_row / INDEX_PAGE_ROWS) * INDEX_PAGE_ROWS;
        let aligned_end = end_row_excl
            .div_ceil(INDEX_PAGE_ROWS)
            .saturating_mul(INDEX_PAGE_ROWS)
            .min(self.rows.len());
        let range = self.exact_row_index_range(aligned_start, aligned_end)?;
        Ok((aligned_start, range))
    }

    fn exact_row_index_range(
        &self,
        start_row: usize,
        end_row_excl: usize,
    ) -> Result<ByteRange, SettledSupplementSegmentError> {
        let offset = self
            .header
            .row_index_offset
            .checked_add((start_row as u64) * ROW_INDEX_ENTRY_LEN as u64)
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat("row index offset overflow".to_owned())
            })?;
        let byte_len = end_row_excl
            .checked_sub(start_row)
            .and_then(|rows| rows.checked_mul(ROW_INDEX_ENTRY_LEN))
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat(
                    "row index slice length overflow".to_owned(),
                )
            })?;
        Ok(ByteRange::new(offset, byte_len))
    }
}

#[cfg(feature = "zstd")]
fn decompress_zstd_chunk(
    chunk_idx: usize,
    chunk: &IndexedChunk,
    compressed: &[u8],
    uncompressed_len: usize,
) -> Result<Vec<u8>, SettledSupplementSegmentError> {
    let mut decompressed = vec![0_u8; uncompressed_len];
    let mut decompressor = zstd::bulk::Decompressor::new().map_err(|err| {
        SettledSupplementSegmentError::InvalidFormat(format!(
            "failed to create zstd decompressor: {err}"
        ))
    })?;
    let written = decompressor
        .decompress_to_buffer(compressed, &mut decompressed)
        .map_err(|err| {
            chunk.mark_invalid();
            SettledSupplementSegmentError::PayloadIntegrity(format!(
                "supplement chunk {chunk_idx} zstd decompression failed: {err}"
            ))
        })?;
    if written != uncompressed_len {
        chunk.mark_invalid();
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "supplement chunk {chunk_idx} decompressed to {written} bytes instead of {uncompressed_len}"
        )));
    }
    Ok(decompressed)
}

#[cfg(not(feature = "zstd"))]
fn decompress_zstd_chunk(
    _chunk_idx: usize,
    _chunk: &IndexedChunk,
    _compressed: &[u8],
    _uncompressed_len: usize,
) -> Result<Vec<u8>, SettledSupplementSegmentError> {
    Err(SettledSupplementSegmentError::InvalidFormat(
        "supplement chunk zstd decompression requires the zstd feature".to_owned(),
    ))
}

/// Verifies `index_sha256 = SHA-256(header || raw_chunks || raw_rows || trailer)`.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError::PayloadIntegrity`] on digest mismatch.
pub fn verify_index_digest(
    header_bytes: &[u8; HEADER_LEN],
    raw_chunks: &[u8],
    raw_rows: &[u8],
    trailer: &[u8],
    expected_index_sha256: &[u8; 32],
) -> Result<(), SettledSupplementSegmentError> {
    let mut digest = Sha256::new();
    digest.update(header_bytes);
    digest.update(raw_chunks);
    digest.update(raw_rows);
    digest.update(trailer);
    let computed: [u8; 32] = digest.finalize().into();
    if &computed != expected_index_sha256 {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "supplement segment index SHA-256 disagrees with pinned identity".to_owned(),
        ));
    }
    Ok(())
}

fn compute_row_page_digests(raw_rows: &[u8]) -> Box<[[u8; 32]]> {
    raw_rows
        .chunks(INDEX_PAGE_ROWS * ROW_INDEX_ENTRY_LEN)
        .map(|page| Sha256::digest(page).into())
        .collect::<Vec<[u8; 32]>>()
        .into_boxed_slice()
}

type DecodedTables = (Box<[IndexedChunk]>, Box<[CompactSupplementRow]>);

fn decode_and_validate_tables(
    header: &SupplementSegmentHeader,
    codec: SupplementCompressionCodec,
    raw_chunks: &[u8],
    raw_rows: &[u8],
) -> Result<DecodedTables, SettledSupplementSegmentError> {
    let (chunk_entries, chunk_rem) = raw_chunks.as_chunks::<CHUNK_INDEX_ENTRY_LEN>();
    let (row_entries, row_rem) = raw_rows.as_chunks::<ROW_INDEX_ENTRY_LEN>();
    if !chunk_rem.is_empty() || !row_rem.is_empty() {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "supplement index alignment error".to_owned(),
        ));
    }
    let mut chunks = Vec::with_capacity(chunk_entries.len());
    for fixed in chunk_entries {
        chunks.push(IndexedChunk::from_entry(&DecodedChunkIndexEntry::decode(
            fixed,
        )?));
    }
    let mut decoded_rows = Vec::with_capacity(row_entries.len());
    let mut compact_rows = Vec::with_capacity(row_entries.len());
    for fixed in row_entries {
        let entry = DecodedRowIndexEntry::decode(fixed)?;
        compact_rows.push(CompactSupplementRow::from_entry(&entry));
        decoded_rows.push(entry);
    }
    validate_indices(header, codec, &chunks, &decoded_rows, None)?;
    Ok((chunks.into_boxed_slice(), compact_rows.into_boxed_slice()))
}

/// Reconstructs the authenticated [`BlockEnvelopeIdentity`] for segment-local `row_idx`.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError`] if `row_idx` arithmetic overflows or
/// `verified_rows` fails to cover `row_idx` or the previous row's hash.
pub fn expected_envelope_from_slice(
    header: &SupplementSegmentHeader,
    row_idx: usize,
    verified_rows: VerifiedSupplementRowIndexSlice<'_>,
) -> Result<BlockEnvelopeIdentity, SettledSupplementSegmentError> {
    if verified_rows.header != *header {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "verified supplement row index slice header disagrees with segment header".to_owned(),
        ));
    }
    let entry = verified_rows.entry(row_idx)?;
    let offset_u32 = u32::try_from(row_idx).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("row index exceeds u32".to_owned())
    })?;
    let height_u32 = header.start_height.checked_add(offset_u32).ok_or_else(|| {
        SettledSupplementSegmentError::InvalidFormat("row height overflow".to_owned())
    })?;
    let prev_hash_wire = if row_idx == 0 {
        header.first_prev_hash_wire
    } else {
        verified_rows.block_hash_wire(row_idx - 1)?
    };
    Ok(BlockEnvelopeIdentity {
        height: BlockHeight::new(height_u32),
        block_hash_wire: entry.block_hash_wire,
        prev_hash_wire,
        block_time: entry.block_time,
    })
}

/// Verifies a [`BlockHeaderArtifact`] against its `ZSTSUP01` envelope identity.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError::PayloadIntegrity`] on height, hash,
/// parent-hash, or timestamp mismatch.
pub fn verify_header_identity(
    envelope: BlockEnvelopeIdentity,
    header: &BlockHeaderArtifact,
) -> Result<(), SettledSupplementSegmentError> {
    if header.height != envelope.height
        || header.block_hash != block_hash_wire_to_domain(&envelope.block_hash_wire)?
        || header.parent_hash != block_hash_wire_to_domain(&envelope.prev_hash_wire)?
        || header.block_time != i64::from(envelope.block_time)
    {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "block_header at height {} disagrees with ZSTSUP01 envelope",
            header.height.value()
        )));
    }
    Ok(())
}

/// Verifies a reconstructed [`CompactBlock`] against its `ZSTSUP01` envelope identity.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError::PayloadIntegrity`] on height, hash,
/// parent-hash, or timestamp mismatch.
pub fn verify_reconstructed_identity(
    expected: BlockEnvelopeIdentity,
    expected_height: BlockHeight,
    reconstructed: &CompactBlock,
) -> Result<(), SettledSupplementSegmentError> {
    let expected_hash = block_hash_wire_to_domain(&expected.block_hash_wire)?;
    let expected_prev_hash = block_hash_wire_to_domain(&expected.prev_hash_wire)?;
    if expected.height != expected_height
        || reconstructed.height() != expected.height
        || reconstructed.block_hash() != expected_hash
        || reconstructed.previous_block_hash() != expected_prev_hash
        || reconstructed.time() != expected.block_time
    {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "shielded CompactBlock identity at height {} disagrees with ZSTSUP01 row index",
            expected_height.value()
        )));
    }
    Ok(())
}

fn splice_needs_tag1(selection: CompactBlockSpliceSelection, row: &CompactSupplementRow) -> bool {
    (row.has_transparent() && (selection.include_transparent || selection.retain_all_transactions))
        || (row.has_pq_transparent()
            && (selection.include_pq_transparent || selection.retain_all_transactions))
}

/// Validates chunk tiling, row bounds, and optional streamed chunk SHA-256 digests.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError`] on cardinality, bound, tiling, or
/// digest mismatches.
pub fn validate_indices(
    header: &SupplementSegmentHeader,
    codec: SupplementCompressionCodec,
    chunks: &[IndexedChunk],
    rows: &[DecodedRowIndexEntry],
    streamed: Option<&[[u8; 32]]>,
) -> Result<(), SettledSupplementSegmentError> {
    let chunk_count = usize::try_from(header.chunk_count()?).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("chunk count exceeds usize".to_owned())
    })?;
    let row_count = usize::try_from(header.block_count).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("block count exceeds usize".to_owned())
    })?;
    if chunks.len() != chunk_count || rows.len() != row_count {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "supplement segment index cardinality disagrees with header".to_owned(),
        ));
    }
    validate_chunk_entries(header, codec, chunks)?;
    validate_row_entries(header, chunks, rows)?;
    if let Some(digests) = streamed {
        if digests.len() != chunks.len() {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "streamed chunk digest count disagrees with chunk index".to_owned(),
            ));
        }
        for (idx, (chunk, computed)) in chunks.iter().zip(digests.iter()).enumerate() {
            if *computed != chunk.chunk_sha256 {
                chunk.mark_invalid();
                return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "supplement chunk {idx} SHA-256 digest mismatch during admission"
                )));
            }
            chunk.mark_valid();
        }
    }
    Ok(())
}

fn validate_chunk_entries(
    header: &SupplementSegmentHeader,
    codec: SupplementCompressionCodec,
    chunks: &[IndexedChunk],
) -> Result<(), SettledSupplementSegmentError> {
    let uncompressed_limit = max_chunk_bytes(header.chunk_blocks)?;
    let compressed_limit = max_compressed_chunk_bytes(header.chunk_blocks, codec)?;
    let total_data_len = header.data_len()?;
    let mut expected_rel = 0_u64;
    for (idx, chunk) in chunks.iter().enumerate() {
        if chunk.compressed_len == 0 || chunk.compressed_len > compressed_limit {
            return Err(SettledSupplementSegmentError::InvalidFormat(format!(
                "supplement chunk {idx} compressed length {} violates bounds [1, {compressed_limit}]",
                chunk.compressed_len
            )));
        }
        if chunk.uncompressed_len == 0 || chunk.uncompressed_len > uncompressed_limit {
            return Err(SettledSupplementSegmentError::InvalidFormat(format!(
                "supplement chunk {idx} uncompressed length {} violates bounds [1, {uncompressed_limit}]",
                chunk.uncompressed_len
            )));
        }
        if codec == SupplementCompressionCodec::None
            && chunk.compressed_len != chunk.uncompressed_len
        {
            return Err(SettledSupplementSegmentError::InvalidFormat(format!(
                "uncompressed supplement chunk {idx} has mismatched lengths ({} vs {})",
                chunk.compressed_len, chunk.uncompressed_len
            )));
        }
        if chunk.data_rel_offset != expected_rel {
            return Err(SettledSupplementSegmentError::InvalidFormat(format!(
                "supplement chunk {idx} offset {} does not tile expected {expected_rel}",
                chunk.data_rel_offset
            )));
        }
        expected_rel = expected_rel
            .checked_add(u64::from(chunk.compressed_len))
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat("chunk tiling overflow".to_owned())
            })?;
    }
    if expected_rel != total_data_len {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "supplement chunk index does not cover entire data region".to_owned(),
        ));
    }
    Ok(())
}

fn validate_row_entries(
    header: &SupplementSegmentHeader,
    chunks: &[IndexedChunk],
    rows: &[DecodedRowIndexEntry],
) -> Result<(), SettledSupplementSegmentError> {
    let chunk_span = usize::from(header.chunk_blocks);
    for (chunk_idx, chunk) in chunks.iter().enumerate() {
        let start = chunk_idx * chunk_span;
        let end = (start + chunk_span).min(rows.len());
        if start >= end {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement chunk index covers zero blocks".to_owned(),
            ));
        }
        let expected_chunk_rel = validate_chunk_row_slice(header, start, &rows[start..end])?;
        if expected_chunk_rel != chunk.uncompressed_len {
            return Err(SettledSupplementSegmentError::InvalidFormat(format!(
                "supplement chunk {chunk_idx} rows sum to {expected_chunk_rel} instead of {}",
                chunk.uncompressed_len
            )));
        }
    }
    if rows.last().map(|row| row.block_hash_wire) != Some(header.last_block_hash_wire) {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "last row block hash disagrees with header".to_owned(),
        ));
    }
    Ok(())
}

fn validate_chunk_row_slice(
    header: &SupplementSegmentHeader,
    start_row: usize,
    chunk_rows: &[DecodedRowIndexEntry],
) -> Result<u32, SettledSupplementSegmentError> {
    let mut expected_chunk_rel = 0_u32;
    for (offset, row) in chunk_rows.iter().enumerate() {
        let offset_u32 = u32::try_from(start_row + offset).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("row index exceeds u32".to_owned())
        })?;
        let height_u32 = header.start_height.checked_add(offset_u32).ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat("row height overflow".to_owned())
        })?;
        let row_height = BlockHeight::new(height_u32);
        let row_len = usize::try_from(row.uncompressed_len).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("row length exceeds usize".to_owned())
        })?;
        validate_block_payload_limit(row_height, row_len)?;
        if row.uncompressed_len == 0 {
            return Err(SettledSupplementSegmentError::InvalidFormat(format!(
                "supplement row at height {} is empty",
                row_height.value()
            )));
        }
        if row.chunk_rel_offset != expected_chunk_rel {
            return Err(SettledSupplementSegmentError::InvalidFormat(format!(
                "supplement row at height {} offset {} disagrees with {expected_chunk_rel}",
                row_height.value(),
                row.chunk_rel_offset
            )));
        }
        expected_chunk_rel = expected_chunk_rel
            .checked_add(row.uncompressed_len)
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat("chunk row tiling overflow".to_owned())
            })?;
    }
    Ok(expected_chunk_rel)
}
