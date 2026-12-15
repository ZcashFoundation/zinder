//! Admission, host `fs-verity` wrapping, and fail-closed block/transaction reader for `ZSBLKB01`.

use std::{fs::File, ops::Deref, path::Path};

use sha2::{Digest, Sha256};
use zinder_core::{
    BlockHash, BlockHeaderArtifact, BlockHeight, SerializedBytesDigest,
    history::consensus_header_from_block,
};
use zinder_segments::raw_block::{
    format::{DecodedRowIndexEntry, STAGING_CHUNK},
    index::{decode_wire_hash, slice_and_verify_tx, verify_index_digest},
};

use crate::{
    canonical_store::settled_segments::file_container::{
        AdmittedSegmentContainer, SegmentContainerOpenFlags, index_page_integrity,
        open_and_admit_file, open_and_admit_path, open_and_admit_source, read_range_or_latch,
        verify_opened_full_payload, verify_whole_segment_sha256,
    },
    positional_source::{ByteRange, PositionalByteSource, ScanDropBehind, SegmentSource},
};

use super::{
    RAW_HEADER_LEN, RAW_ROW_INDEX_ENTRY_LEN, RAW_TRAILER_LEN, RAW_TX_SLICE_ENTRY_LEN,
    RawBlockReadPlan, RawBlockRowIndexSlice, RawBlockSegmentContainer, RawBlockSegmentIdentity,
    RawBlockTxDigestsPlan, RawBlockTxTableSlice, RawTransactionReadPlan,
    SettledRawBlockSegmentError, VerifiedRawBlockRowIndexSlice, VerifiedRawBlockTxTableSlice,
};

/// Admission options when opening a [`SettledRawBlockSegmentReader`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SettledRawBlockSegmentOpenOptions {
    /// Fail admission if Linux `fs-verity` is not active and verified on the file.
    pub require_fs_verity: bool,
    /// Verify every `Slab 0` frame digest and the whole-body SHA-256 eagerly
    /// during open instead of deferring `Slab 0` verification to read time.
    pub verify_full_payload: bool,
}

/// Host-bound settled raw block segment index retaining `fs-verity` metadata
/// around the portable [`zinder_segments::SettledRawBlockSegmentIndex`].
pub struct SettledRawBlockSegmentIndex {
    inner: zinder_segments::SettledRawBlockSegmentIndex,
    fs_verity_sha256: Option<[u8; 32]>,
    kernel_verified: bool,
}

impl Deref for SettledRawBlockSegmentIndex {
    type Target = zinder_segments::SettledRawBlockSegmentIndex;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl SettledRawBlockSegmentIndex {
    /// Authenticates and decodes a `ZSBLKB01` header, raw transaction slice
    /// table, raw `128`-byte row index, and trailing `32`-byte SHA-256 trailer
    /// in `O(index)` without reading `Slab 0`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on malformed fields, `sha256` or
    /// `index_sha256` pin mismatch, invalid row bounds/tiling, or invalid tx slices.
    pub fn decode_index(
        header_bytes: &[u8; RAW_HEADER_LEN],
        index_and_trailer: &[u8],
        expected: &RawBlockSegmentIdentity,
        total_len: u64,
        kernel_verified: bool,
    ) -> Result<Self, SettledRawBlockSegmentError> {
        let inner = zinder_segments::SettledRawBlockSegmentIndex::decode_index_with_integrity(
            header_bytes,
            index_and_trailer,
            &expected.as_portable(),
            total_len,
            index_page_integrity(kernel_verified),
        )?;
        Ok(Self {
            inner,
            fs_verity_sha256: expected.fs_verity_sha256,
            kernel_verified,
        })
    }

    /// Returns the underlying portable [`zinder_segments::SettledRawBlockSegmentIndex`].
    #[must_use]
    pub const fn as_portable(&self) -> &zinder_segments::SettledRawBlockSegmentIndex {
        &self.inner
    }

    /// Returns whether admission proved kernel `fs-verity` protection.
    #[must_use]
    pub const fn kernel_verified(&self) -> bool {
        self.kernel_verified
    }

    /// Returns the authenticated segment identity including any `fs-verity` pin.
    #[must_use]
    pub const fn identity(&self) -> RawBlockSegmentIdentity {
        RawBlockSegmentIdentity::from_portable(self.inner.identity(), self.fs_verity_sha256)
    }

    /// Returns the authenticated previous block hash declared before the segment's first block.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::PayloadIntegrity`] if invalid.
    pub fn first_previous_block_hash(&self) -> Result<BlockHash, SettledRawBlockSegmentError> {
        self.inner.first_previous_block_hash().map_err(Into::into)
    }

    /// Plans sans-I/O positional fetches (`row_index` + `Slab 0` frame) for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] if `height` is out of range or invalid.
    pub fn plan_block_read(
        &self,
        height: BlockHeight,
    ) -> Result<RawBlockReadPlan, SettledRawBlockSegmentError> {
        self.inner.plan_block_read(height).map_err(Into::into)
    }

    /// Plans sans-I/O positional fetches to read and verify one consensus transaction.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on height/tx index bounds or invalid state.
    pub fn plan_tx_read(
        &self,
        height: BlockHeight,
        tx_index: u32,
    ) -> Result<RawTransactionReadPlan, SettledRawBlockSegmentError> {
        self.inner
            .plan_tx_read(height, tx_index)
            .map_err(Into::into)
    }

    /// Plans a sans-I/O positioned read over all `tx_table` slice digests for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] if `height` is out of bounds or invalid.
    pub fn plan_tx_digests_read(
        &self,
        height: BlockHeight,
    ) -> Result<RawBlockTxDigestsPlan, SettledRawBlockSegmentError> {
        self.inner.plan_tx_digests_read(height).map_err(Into::into)
    }

    /// Returns the coalesced [`ByteRange`] covering row index entries across
    /// `[start_height, end_height]`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on invalid bounds or sticky invalid rows.
    pub fn plan_row_index_range(
        &self,
        start_height: BlockHeight,
        end_height: BlockHeight,
    ) -> Result<ByteRange, SettledRawBlockSegmentError> {
        self.inner
            .plan_row_index_range(start_height, end_height)
            .map_err(Into::into)
    }

    /// Returns the coalesced [`ByteRange`] covering `[start_tx..start_tx + tx_count)`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::InvalidFormat`] when the range
    /// exceeds `tx_entry_count`.
    pub fn plan_tx_table_range(
        &self,
        start_tx: usize,
        tx_count: u32,
    ) -> Result<Option<ByteRange>, SettledRawBlockSegmentError> {
        self.inner
            .plan_tx_table_range(start_tx, tx_count)
            .map_err(Into::into)
    }

    /// Authenticates raw `128`-byte row index bytes against `64`-row page digests.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on misaligned bounds or page digest mismatch.
    pub fn authenticate_row_index_slice<'a>(
        &self,
        slice: RawBlockRowIndexSlice<'a>,
    ) -> Result<VerifiedRawBlockRowIndexSlice<'a>, SettledRawBlockSegmentError> {
        self.inner
            .authenticate_row_index_slice(slice)
            .map_err(Into::into)
    }

    /// Authenticates raw `40`-byte transaction slice entries against `256`-entry page digests.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on misaligned bounds or page digest mismatch.
    pub fn authenticate_tx_table_slice<'a>(
        &self,
        slice: RawBlockTxTableSlice<'a>,
    ) -> Result<VerifiedRawBlockTxTableSlice<'a>, SettledRawBlockSegmentError> {
        self.inner
            .authenticate_tx_table_slice(slice)
            .map_err(Into::into)
    }

    /// Verifies and decodes one fetched `Slab 0` block frame using `verified_rows`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] if framing, length, codec, or
    /// SHA-256 digests disagree, latching `VALIDATION_INVALID` on failure.
    pub fn verify_and_decode_block(
        &self,
        plan: &RawBlockReadPlan,
        verified_rows: VerifiedRawBlockRowIndexSlice<'_>,
        frame: &[u8],
    ) -> Result<Vec<u8>, SettledRawBlockSegmentError> {
        self.inner
            .verify_and_decode_block(plan, verified_rows, frame)
            .map_err(Into::into)
    }

    /// Verifies, decodes, slices, and SHA-256 checks one consensus transaction.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on framing, decompression, slice
    /// bounds, or SHA-256 mismatch, latching `VALIDATION_INVALID` on failure.
    pub fn verify_and_decode_tx(
        &self,
        plan: &RawTransactionReadPlan,
        verified_rows: VerifiedRawBlockRowIndexSlice<'_>,
        verified_txs: VerifiedRawBlockTxTableSlice<'_>,
        frame: &[u8],
    ) -> Result<Vec<u8>, SettledRawBlockSegmentError> {
        self.inner
            .verify_and_decode_tx(plan, verified_rows, verified_txs, frame)
            .map_err(Into::into)
    }

    /// Slices and SHA-256 checks one consensus transaction from already-verified
    /// `decoded_block` bytes and `verified_txs`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on bounds or SHA-256 mismatch.
    pub fn verify_and_decode_tx_from_block(
        &self,
        plan: &RawTransactionReadPlan,
        decoded_block: &[u8],
        verified_txs: VerifiedRawBlockTxTableSlice<'_>,
    ) -> Result<Vec<u8>, SettledRawBlockSegmentError> {
        self.inner
            .verify_and_decode_tx_from_block(plan, decoded_block, verified_txs)
            .map_err(Into::into)
    }
}

/// Authenticated reader over one settled `ZSBLKB01` raw block segment backed
/// by a [`PositionalByteSource`] (default [`File`]).
pub struct SettledRawBlockSegmentReader<S = File> {
    source: SegmentSource<S>,
    index: SettledRawBlockSegmentIndex,
}

impl SettledRawBlockSegmentReader<File> {
    /// Opens and authenticates a `ZSBLKB01` segment against `expected`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on open I/O failure, `fs-verity`
    /// check failure, or header/`index_sha256` verification failure.
    pub fn open(
        path: &Path,
        expected: &RawBlockSegmentIdentity,
        options: SettledRawBlockSegmentOpenOptions,
    ) -> Result<Self, SettledRawBlockSegmentError> {
        let admitted = open_and_admit_path::<RawBlockSegmentContainer>(
            path,
            expected,
            container_open_flags(options),
        )?;
        Self::from_admitted(admitted, expected, options)
    }

    /// Authenticates an already-opened regular `ZSBLKB01` segment file against `expected`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on non-regular files, `fs-verity`
    /// mismatch/absence when required, or header/`index_sha256` verification failure.
    pub fn open_file(
        file: File,
        expected: &RawBlockSegmentIdentity,
        options: SettledRawBlockSegmentOpenOptions,
    ) -> Result<Self, SettledRawBlockSegmentError> {
        Self::open_file_with_scan_policy(file, expected, options, false)
    }

    pub(crate) fn open_file_with_scan_policy(
        file: File,
        expected: &RawBlockSegmentIdentity,
        options: SettledRawBlockSegmentOpenOptions,
        constrained: bool,
    ) -> Result<Self, SettledRawBlockSegmentError> {
        let admitted = open_and_admit_file::<RawBlockSegmentContainer>(
            file,
            expected,
            container_open_flags(options),
            constrained,
        )?;
        Self::from_admitted(admitted, expected, options)
    }
}

impl<S: PositionalByteSource> SettledRawBlockSegmentReader<S> {
    /// Opens and authenticates any [`PositionalByteSource`] against `expected`
    /// in `O(index)` (or full-payload mode when `options.verify_full_payload` is set).
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::FsVerityRequired`] if
    /// `require_fs_verity` is requested on a generic source, or any
    /// header/`index_sha256`/payload failure.
    pub fn open_source(
        source: S,
        expected: &RawBlockSegmentIdentity,
        options: SettledRawBlockSegmentOpenOptions,
    ) -> Result<Self, SettledRawBlockSegmentError> {
        let admitted = open_and_admit_source::<RawBlockSegmentContainer, S>(
            source,
            expected,
            container_open_flags(options),
        )?;
        Self::from_admitted(admitted, expected, options)
    }

    pub(crate) fn index_heap_bytes(&self) -> usize {
        self.index.heap_metadata_bytes()
    }

    fn from_admitted(
        admitted: AdmittedSegmentContainer<S>,
        expected: &RawBlockSegmentIdentity,
        options: SettledRawBlockSegmentOpenOptions,
    ) -> Result<Self, SettledRawBlockSegmentError> {
        let AdmittedSegmentContainer {
            source,
            header_bytes,
            index_and_trailer,
            total_len,
            kernel_verified,
        } = admitted;
        let index = SettledRawBlockSegmentIndex::decode_index(
            &header_bytes,
            &index_and_trailer,
            expected,
            total_len,
            kernel_verified,
        )?;
        let reader = Self { source, index };
        if options.verify_full_payload {
            reader.verify_full_payload_with_raw(&header_bytes, &index_and_trailer)?;
        }
        Ok(reader)
    }

    /// Streams header, every `Slab 0` frame, tx slice table, and row index from
    /// the source and verifies whole-body SHA-256 and per-frame digests.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on I/O failure or any frame/index
    /// digest mismatch, latching sticky `VALIDATION_INVALID` on affected rows.
    pub fn verify_full_payload(&self) -> Result<(), SettledRawBlockSegmentError> {
        let (header_bytes, index_and_trailer) = verify_opened_full_payload::<
            RawBlockSegmentContainer,
            S,
        >(&self.source, &self.index.identity())?;
        self.verify_full_payload_with_raw(&header_bytes, &index_and_trailer)
    }

    fn one_pass_drop_behind(&self) -> Option<ScanDropBehind<'_, S>> {
        self.source.one_pass_drop_behind()
    }

    fn verify_full_payload_with_raw(
        &self,
        header_bytes: &[u8; RAW_HEADER_LEN],
        index_and_trailer: &[u8],
    ) -> Result<(), SettledRawBlockSegmentError> {
        let tx_table_len = self.index.tx_entry_count() * RAW_TX_SLICE_ENTRY_LEN;
        let row_index_len = self.index.block_count() * RAW_ROW_INDEX_ENTRY_LEN;
        if index_and_trailer.len() != tx_table_len + row_index_len + RAW_TRAILER_LEN {
            return Err(SettledRawBlockSegmentError::InvalidFormat(
                "raw block index and trailer slice length disagrees with header".to_owned(),
            ));
        }
        let expected_id = self.index.identity();
        let (raw_tx_table, rest) = index_and_trailer.split_at(tx_table_len);
        let (raw_row_index, trailer) = rest.split_at(row_index_len);
        if trailer != expected_id.sha256 {
            return Err(SettledRawBlockSegmentError::PayloadIntegrity(
                "raw block segment trailer SHA-256 mismatch".to_owned(),
            ));
        }
        verify_index_digest(
            header_bytes,
            raw_tx_table,
            raw_row_index,
            trailer,
            &expected_id.index_sha256,
        )?;
        let mut whole_digest = Sha256::new();
        whole_digest.update(header_bytes);
        verify_all_slab_frames(
            &self.source,
            self.index.as_portable(),
            raw_row_index,
            &mut whole_digest,
            self.one_pass_drop_behind(),
        )?;
        whole_digest.update(raw_tx_table);
        whole_digest.update(raw_row_index);
        verify_whole_segment_sha256(
            whole_digest,
            trailer,
            &expected_id.sha256,
            "portable raw block segment length or SHA-256 mismatch",
        )
    }

    /// Returns a reference to the compact in-memory index and sans-I/O planner.
    #[must_use]
    pub const fn index(&self) -> &SettledRawBlockSegmentIndex {
        &self.index
    }

    /// Returns whether admission proved kernel `fs-verity` protection.
    #[must_use]
    pub const fn kernel_verified(&self) -> bool {
        self.index.kernel_verified()
    }

    /// Returns the authenticated segment identity.
    #[must_use]
    pub const fn identity(&self) -> RawBlockSegmentIdentity {
        self.index.identity()
    }

    /// Returns the number of blocks stored in this segment.
    #[must_use]
    pub const fn block_count(&self) -> usize {
        self.index.inner.block_count()
    }

    /// Returns the total transaction slice entries indexed in this segment.
    #[must_use]
    pub const fn tx_entry_count(&self) -> usize {
        self.index.inner.tx_entry_count()
    }

    /// Returns the heap bytes retained by compact in-memory index metadata.
    #[must_use]
    pub fn heap_metadata_bytes(&self) -> usize {
        self.index.heap_metadata_bytes()
    }

    /// Returns the authenticated previous block hash declared before the segment's first block.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError::PayloadIntegrity`] if the stored
    /// header hash is not a valid internal block hash.
    pub fn first_previous_block_hash(&self) -> Result<BlockHash, SettledRawBlockSegmentError> {
        self.index.first_previous_block_hash()
    }

    /// Returns the authenticated block hash recorded in the row index for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] if `height` is outside the
    /// segment or the row failed validation.
    pub fn block_hash_at(
        &self,
        height: BlockHeight,
    ) -> Result<BlockHash, SettledRawBlockSegmentError> {
        let entry = self.read_verified_row_entry(height)?;
        decode_wire_hash(&entry.block_hash_wire, "row.block_hash").map_err(Into::into)
    }

    /// Returns the authenticated uncompressed consensus raw block digest recorded for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] if `height` is outside the
    /// segment or the row failed validation.
    pub fn uncompressed_digest_at(
        &self,
        height: BlockHeight,
    ) -> Result<SerializedBytesDigest, SettledRawBlockSegmentError> {
        let entry = self.read_verified_row_entry(height)?;
        Ok(SerializedBytesDigest::from_bytes(entry.uncompressed_sha256))
    }

    /// Reads, decompresses if needed, verifies, and returns the exact consensus
    /// serialized raw block bytes at `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on height, I/O, decompression,
    /// or integrity errors.
    pub fn read_raw_block(
        &self,
        height: BlockHeight,
    ) -> Result<Vec<u8>, SettledRawBlockSegmentError> {
        let plan = self.index.plan_block_read(height)?;
        let raw_rows = read_range_or_latch(&self.source, plan.row_index_byte_range(), || {
            self.index.mark_row_invalid(plan.row_idx());
        })?;
        let verified_rows = self
            .index
            .authenticate_row_index_slice(RawBlockRowIndexSlice::new(
                plan.row_index_byte_range().offset,
                &raw_rows,
            ))
            .inspect_err(|_| self.index.mark_row_invalid(plan.row_idx()))?;
        let frame = read_range_or_latch(&self.source, plan.slab_byte_range(), || {
            self.index.mark_row_invalid(plan.row_idx());
        })?;
        self.index
            .verify_and_decode_block(&plan, verified_rows, &frame)
    }

    /// Reads and authenticates the consensus header of `header.height`.
    ///
    /// Reads a bounded prefix of the block frame first and falls back to the
    /// complete, verified frame only when that prefix cannot hold the header.
    /// The returned bytes hash to `header.block_hash`, which must equal the
    /// authenticated row hash, and match every typed field of `header`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on height, I/O, decompression,
    /// or integrity errors, or when `header` names a different block.
    pub fn read_consensus_header(
        &self,
        header: &BlockHeaderArtifact,
    ) -> Result<Vec<u8>, SettledRawBlockSegmentError> {
        let plan = self.index.plan_block_read(header.height)?;
        let latch = || self.index.mark_row_invalid(plan.row_idx());
        let raw_rows = read_range_or_latch(&self.source, plan.row_index_byte_range(), latch)?;
        let verified_rows = self
            .index
            .authenticate_row_index_slice(RawBlockRowIndexSlice::new(
                plan.row_index_byte_range().offset,
                &raw_rows,
            ))
            .inspect_err(|_| latch())?;
        let prefix = read_range_or_latch(
            &self.source,
            self.index.consensus_header_range(&plan),
            latch,
        )?;
        if let Some(consensus_header) =
            self.index
                .verify_consensus_header_prefix(&plan, verified_rows, &prefix, header)?
        {
            return Ok(consensus_header);
        }
        let frame = read_range_or_latch(&self.source, plan.slab_byte_range(), latch)?;
        let raw_block = self
            .index
            .verify_and_decode_block(&plan, verified_rows, &frame)?;
        consensus_header_from_block(header, &raw_block).map_err(|err| {
            latch();
            SettledRawBlockSegmentError::PayloadIntegrity(format!(
                "raw block consensus header does not match its block: {err}"
            ))
        })
    }

    /// Reads and verifies the containing block once, reads the transaction slice
    /// entry via positioned I/O, slices `[tx_offset..tx_offset + tx_len]`,
    /// verifies `tx_sha256`, and returns the exact consensus transaction bytes.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on height/transaction index bounds,
    /// I/O, decompression, or SHA-256 verification errors.
    pub fn read_raw_transaction(
        &self,
        height: BlockHeight,
        tx_index: u32,
    ) -> Result<Vec<u8>, SettledRawBlockSegmentError> {
        let plan = self.index.plan_tx_read(height, tx_index)?;
        let row_idx = plan.block_plan().row_idx();
        let raw_txs = read_range_or_latch(&self.source, plan.tx_table_byte_range(), || {
            self.index.mark_row_invalid(row_idx);
        })?;
        let verified_txs = self
            .index
            .authenticate_tx_table_slice(RawBlockTxTableSlice::new(
                plan.tx_table_byte_range().offset,
                &raw_txs,
            ))
            .inspect_err(|_| self.index.mark_row_invalid(row_idx))?;
        let block_bytes = self.read_raw_block(height)?;
        self.index
            .verify_and_decode_tx_from_block(&plan, &block_bytes, verified_txs)
    }

    /// Reads and decompresses `height` once and extracts multiple transactions in
    /// one coalesced positioned `tx_table` read, returning them in caller order.
    ///
    /// # Errors
    ///
    /// Returns [`SettledRawBlockSegmentError`] on height/transaction index bounds,
    /// I/O, decompression, or SHA-256 verification errors.
    pub fn read_raw_transactions_in_block(
        &self,
        height: BlockHeight,
        tx_indices: &[u32],
    ) -> Result<Vec<Vec<u8>>, SettledRawBlockSegmentError> {
        let digests_plan = self.index.plan_tx_digests_read(height)?;
        let row_idx = digests_plan.row_idx();
        for &tx_index in tx_indices {
            if tx_index >= digests_plan.tx_count() {
                return Err(SettledRawBlockSegmentError::TransactionIndexOutOfRange {
                    height,
                    tx_index,
                    tx_count: digests_plan.tx_count(),
                });
            }
        }
        if tx_indices.is_empty() {
            return Ok(Vec::new());
        }
        let Some(tx_range) = digests_plan.tx_table_byte_range() else {
            return Ok(Vec::new());
        };
        let raw_txs = read_range_or_latch(&self.source, tx_range, || {
            self.index.mark_row_invalid(row_idx);
        })?;
        let verified_txs = self
            .index
            .authenticate_tx_table_slice(RawBlockTxTableSlice::new(tx_range.offset, &raw_txs))
            .inspect_err(|_| self.index.mark_row_invalid(row_idx))?;
        let block_bytes = self.read_raw_block(height)?;
        let mut txs = Vec::with_capacity(tx_indices.len());
        for &tx_index in tx_indices {
            let tx_offset = usize::try_from(tx_index).map_err(|_| {
                SettledRawBlockSegmentError::InvalidFormat("tx index exceeds usize".to_owned())
            })?;
            let global_tx_idx = digests_plan
                .tx_start_index()
                .checked_add(tx_offset)
                .ok_or_else(|| {
                    SettledRawBlockSegmentError::InvalidFormat(
                        "global tx index overflow".to_owned(),
                    )
                })?;
            let tx_entry = verified_txs
                .entry(global_tx_idx)
                .inspect_err(|_| self.index.mark_row_invalid(row_idx))?;
            let tx_bytes = slice_and_verify_tx(&block_bytes, &tx_entry)
                .inspect_err(|_| self.index.mark_row_invalid(row_idx))?;
            txs.push(tx_bytes);
        }
        Ok(txs)
    }

    pub(crate) fn visit_indexed_transaction_digests<E, F>(
        &self,
        height: BlockHeight,
        mut visit: F,
    ) -> Result<u32, E>
    where
        E: From<SettledRawBlockSegmentError>,
        F: FnMut(u32, SerializedBytesDigest) -> Result<(), E>,
    {
        let plan = self.index.plan_tx_digests_read(height)?;
        let Some(tx_range) = plan.tx_table_byte_range() else {
            return Ok(0);
        };
        let row_idx = plan.row_idx();
        let raw_txs = read_range_or_latch(&self.source, tx_range, || {
            self.index.mark_row_invalid(row_idx);
        })
        .map_err(SettledRawBlockSegmentError::Io)?;
        let verified_txs = self
            .index
            .authenticate_tx_table_slice(RawBlockTxTableSlice::new(tx_range.offset, &raw_txs))
            .inspect_err(|_| self.index.mark_row_invalid(row_idx))?;
        for tx_idx in 0..plan.tx_count() {
            let offset_usize = usize::try_from(tx_idx).map_err(|_| {
                SettledRawBlockSegmentError::InvalidFormat(
                    "transaction index exceeds usize".to_owned(),
                )
            })?;
            let global_tx_idx =
                plan.tx_start_index()
                    .checked_add(offset_usize)
                    .ok_or_else(|| {
                        SettledRawBlockSegmentError::InvalidFormat(
                            "global transaction index overflow".to_owned(),
                        )
                    })?;
            let tx_entry = verified_txs
                .entry(global_tx_idx)
                .inspect_err(|_| self.index.mark_row_invalid(row_idx))
                .map_err(SettledRawBlockSegmentError::from)?;
            visit(tx_idx, SerializedBytesDigest::from_bytes(tx_entry.sha256))?;
        }
        Ok(plan.tx_count())
    }

    pub(crate) fn read_all_row_hashes_and_digests(
        &self,
    ) -> Result<Vec<(BlockHash, SerializedBytesDigest)>, SettledRawBlockSegmentError> {
        let start = self.index.identity().start_height;
        let end = self.index.identity().end_block.height;
        let row_count = self.index.block_count();
        let byte_range = self.index.plan_row_index_range(start, end)?;
        let raw_rows = read_range_or_latch(&self.source, byte_range, || {
            self.index.mark_row_range_invalid(0..row_count);
        })?;
        let verified_rows = self
            .index
            .authenticate_row_index_slice(RawBlockRowIndexSlice::new(
                byte_range.offset,
                &raw_rows,
            ))?;
        let mut rows_meta = Vec::with_capacity(row_count);
        for row_idx in 0..row_count {
            let entry = verified_rows
                .entry(row_idx)
                .inspect_err(|_| self.index.mark_row_invalid(row_idx))?;
            let block_hash = decode_wire_hash(&entry.block_hash_wire, "row.block_hash")
                .inspect_err(|_| self.index.mark_row_invalid(row_idx))?;
            let digest = SerializedBytesDigest::from_bytes(entry.uncompressed_sha256);
            rows_meta.push((block_hash, digest));
        }
        Ok(rows_meta)
    }

    fn read_verified_row_entry(
        &self,
        height: BlockHeight,
    ) -> Result<DecodedRowIndexEntry, SettledRawBlockSegmentError> {
        let plan = self.index.plan_block_read(height)?;
        let row_idx = plan.row_idx();
        let byte_range = plan.row_index_byte_range();
        let raw_rows = read_range_or_latch(&self.source, byte_range, || {
            self.index.mark_row_invalid(row_idx);
        })?;
        let verified_rows = self
            .index
            .authenticate_row_index_slice(RawBlockRowIndexSlice::new(byte_range.offset, &raw_rows))
            .inspect_err(|_| self.index.mark_row_invalid(row_idx))?;
        verified_rows
            .entry(row_idx)
            .inspect_err(|_| self.index.mark_row_invalid(row_idx))
            .map_err(Into::into)
    }
}

fn verify_all_slab_frames<S: PositionalByteSource>(
    source: &SegmentSource<S>,
    index: &zinder_segments::SettledRawBlockSegmentIndex,
    raw_row_index: &[u8],
    whole_digest: &mut Sha256,
    mut drop_behind: Option<ScanDropBehind<'_, S>>,
) -> Result<(), SettledRawBlockSegmentError> {
    let total_slab = u64::from(index.slab_len());
    let row_count = index.block_count();
    let mut cursor = 0_u64;
    let mut idx = 0_usize;
    while idx < row_count {
        let batch_end = index.advance_slab_verify_batch(idx, STAGING_CHUNK);
        let batch_start_rel = u64::from(index.row_slab_rel_offset(idx).ok_or_else(|| {
            SettledRawBlockSegmentError::InvalidFormat("missing slab batch start row".to_owned())
        })?);
        let batch_end_rel = if batch_end < row_count {
            u64::from(index.row_slab_rel_offset(batch_end).ok_or_else(|| {
                SettledRawBlockSegmentError::InvalidFormat("missing slab batch end row".to_owned())
            })?)
        } else {
            total_slab
        };
        let batch_len = usize::try_from(batch_end_rel - batch_start_rel).map_err(|_| {
            SettledRawBlockSegmentError::InvalidFormat("slab batch exceeds usize".to_owned())
        })?;
        let batch_offset = index.slab_offset() + batch_start_rel;
        let batch_bytes =
            read_range_or_latch(source, ByteRange::new(batch_offset, batch_len), || {
                index.mark_row_range_invalid(idx..batch_end);
            })?;
        whole_digest.update(&batch_bytes);
        index.verify_slab_batch_frames(raw_row_index, idx..batch_end, &batch_bytes)?;
        if let Some(scan) = &mut drop_behind {
            scan.consumed(ByteRange::new(batch_offset, batch_len));
        }
        cursor += u64::try_from(batch_bytes.len()).unwrap_or(0);
        idx = batch_end;
    }
    if cursor != total_slab {
        return Err(SettledRawBlockSegmentError::InvalidFormat(
            "streamed slab bytes do not fill header slab length".to_owned(),
        ));
    }
    Ok(())
}

const fn container_open_flags(
    options: SettledRawBlockSegmentOpenOptions,
) -> SegmentContainerOpenFlags {
    SegmentContainerOpenFlags {
        require_fs_verity: options.require_fs_verity,
    }
}
