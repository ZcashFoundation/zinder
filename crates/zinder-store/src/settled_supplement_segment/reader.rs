//! Host `fs-verity` admission, chunk caching, and streaming reader for `ZSTSUP01`.

use std::{
    collections::HashMap,
    fs::File,
    ops::Deref,
    path::Path,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicBool, Ordering},
    },
};

use lru::LruCache;
use parking_lot::{Condvar, Mutex};
use sha2::{Digest as _, Sha256};
use zinder_core::{BlockHash, BlockHeaderArtifact, BlockHeight, CompactBlock};
use zinder_proto::compat::lightwalletd::EncodedBlock;
#[cfg(test)]
use zinder_segments::supplement::SUPPLEMENT_VALIDATION_UNVALIDATED;
use zinder_segments::supplement::{
    SUPPLEMENT_CHUNK_INDEX_ENTRY_LEN, SUPPLEMENT_HEADER_LEN, SUPPLEMENT_ROW_INDEX_ENTRY_LEN,
    SUPPLEMENT_STAGING_CHUNK, SUPPLEMENT_TRAILER_LEN, SpliceChunkTag1RowsParams, SpliceScratch,
    block_hash_wire_to_domain, index::verify_header_identity, index::verify_reconstructed_identity,
    reconstruct_compact_block_artifact, splice_chunk_tag1_rows_ordered, verify_index_digest,
};

use crate::{
    HeightOrder,
    canonical_store::settled_segments::file_container::{
        AdmittedSegmentContainer, SegmentContainerOpenFlags, hash_source_span_into,
        index_page_integrity, open_and_admit_file, open_and_admit_path, open_and_admit_source,
        read_range_or_latch, verify_opened_full_payload, verify_whole_segment_sha256,
    },
    positional_source::{ByteRange, PositionalByteSource, ScanDropBehind, SegmentSource},
};

use super::{
    BlockSupplementRecord, CanonicalBlockSupplement, CompactBlockSpliceSelection,
    CompactTransparentSupplementTx, SettledSupplementSegmentError, SupplementChunkReadStep,
    SupplementCompressionCodec, SupplementRangePlan, SupplementRowIndexSlice,
    SupplementSegmentContainer, SupplementSegmentHeader, SupplementSegmentIdentity,
    SupplementSpliceChunkStep, SupplementSplicePlan, VerifiedSupplementRowIndexSlice,
};

/// Options governing admission when opening a `ZSTSUP01` segment.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SettledSupplementSegmentOpenOptions {
    /// Reject segments that lack kernel `fs-verity` protection or expected pin.
    pub require_fs_verity: bool,
    /// Verify every chunk digest and whole-body SHA-256 eagerly during open.
    pub verify_full_payload: bool,
}

/// Host-bound settled supplement segment index retaining `fs-verity` metadata
/// around the portable [`zinder_segments::SettledSupplementSegmentIndex`].
pub struct SettledSupplementSegmentIndex {
    inner: zinder_segments::SettledSupplementSegmentIndex,
    identity: SupplementSegmentIdentity,
    kernel_verified: bool,
}

impl Deref for SettledSupplementSegmentIndex {
    type Target = zinder_segments::SettledSupplementSegmentIndex;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl SettledSupplementSegmentIndex {
    /// Authenticates and decodes a `ZSTSUP01` header, raw chunk index, raw row
    /// index, and trailing `32`-byte SHA-256 trailer in `O(index)` without
    /// reading compressed chunks.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on malformed fields, `sha256`
    /// or `index_sha256` pin mismatch, or invalid chunk/row bounds.
    pub fn decode_index(
        header_bytes: &[u8; SUPPLEMENT_HEADER_LEN],
        indexes_and_trailer: &[u8],
        expected: &SupplementSegmentIdentity,
        total_len: u64,
        kernel_verified: bool,
    ) -> Result<Self, SettledSupplementSegmentError> {
        let inner = zinder_segments::SettledSupplementSegmentIndex::decode_index_with_integrity(
            header_bytes,
            indexes_and_trailer,
            &expected.as_portable(),
            total_len,
            index_page_integrity(kernel_verified),
        )?;
        Ok(Self {
            inner,
            identity: *expected,
            kernel_verified,
        })
    }

    /// Returns the underlying portable [`zinder_segments::SettledSupplementSegmentIndex`].
    #[must_use]
    pub const fn as_portable(&self) -> &zinder_segments::SettledSupplementSegmentIndex {
        &self.inner
    }

    /// Returns the authenticated identity metadata for this segment.
    #[must_use]
    pub const fn identity(&self) -> &SupplementSegmentIdentity {
        &self.identity
    }

    /// Returns the decoded `128`-byte header.
    #[must_use]
    pub(crate) const fn header(&self) -> SupplementSegmentHeader {
        SupplementSegmentHeader(self.inner.header())
    }

    /// Returns `true` when admission verified a pinned Linux `fs-verity` measurement.
    #[must_use]
    pub const fn kernel_verified(&self) -> bool {
        self.kernel_verified
    }

    /// Returns the positional [`ByteRange`] needed to read `height`'s block hash.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if out of range or invalid.
    pub fn block_hash_byte_range(
        &self,
        height: BlockHeight,
    ) -> Result<ByteRange, SettledSupplementSegmentError> {
        self.inner.block_hash_byte_range(height).map_err(Into::into)
    }

    /// Decodes `height`'s authenticated [`BlockHash`] from a row-index slice.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on slice bounds or digest errors.
    pub fn decode_block_hash_from_slice(
        &self,
        height: BlockHeight,
        slice: SupplementRowIndexSlice<'_>,
    ) -> Result<BlockHash, SettledSupplementSegmentError> {
        self.inner
            .decode_block_hash_from_slice(height, slice)
            .map_err(Into::into)
    }

    /// Authenticates raw `80`-byte row index bytes against `64`-row page digests.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on alignment or digest failure.
    pub fn authenticate_row_index_slice<'a>(
        &self,
        slice: SupplementRowIndexSlice<'a>,
    ) -> Result<VerifiedSupplementRowIndexSlice<'a>, SettledSupplementSegmentError> {
        self.inner
            .authenticate_row_index_slice(slice)
            .map_err(Into::into)
    }

    /// Plans sans-I/O chunk and row reads across `[start_height, end_height]`.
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
        self.inner
            .plan_block_range(start_height, end_height)
            .map_err(Into::into)
    }

    /// Plans sans-I/O fetches for wire splicing across `[start_height, end_height]`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on height bounds, invalid
    /// state, or wide fees.
    pub fn plan_splice_range(
        &self,
        start_height: BlockHeight,
        end_height: BlockHeight,
        selection: CompactBlockSpliceSelection,
    ) -> Result<SupplementSplicePlan, SettledSupplementSegmentError> {
        self.inner
            .plan_splice_range(start_height, end_height, selection)
            .map_err(Into::into)
    }

    /// Verifies and decodes one [`SupplementChunkReadStep`] from compressed bytes.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on digest, compression, or
    /// decoding failure.
    pub fn verify_and_decode_chunk(
        &self,
        step: &SupplementChunkReadStep,
        compressed_chunk_bytes: &[u8],
        verified_rows: VerifiedSupplementRowIndexSlice<'_>,
    ) -> Result<Vec<BlockSupplementRecord>, SettledSupplementSegmentError> {
        self.inner
            .verify_and_decode_chunk(step, compressed_chunk_bytes, verified_rows)
            .map_err(Into::into)
    }
}

/// Maximum memory retained by the shared decoded `ZSTSUP01` supplement chunk
/// LRU cache (`16 MiB`).
///
/// Under ADR-0005, this bounded process-wide budget keeps warm unary `GetBlock`
/// transparent and post-quantum supplement splices off disk and out of zstd
/// decompression without unbounded heap growth.
const CHUNK_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;
const CHUNK_CACHE_MAX_ENTRIES: usize = 1_024;

static CHUNK_CACHE: LazyLock<Mutex<ChunkCache>> =
    LazyLock::new(|| Mutex::new(ChunkCache::default()));

#[cfg(test)]
pub(crate) fn clear_chunk_cache() {
    let mut cache = CHUNK_CACHE.lock();
    cache.entries.clear();
    cache.bytes = 0;
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct ChunkCacheKey {
    segment_sha256: [u8; 32],
    index_sha256: [u8; 32],
    chunk_idx: usize,
}

enum InFlightOutcome {
    Pending,
    Ready(Arc<[u8]>),
    Failed,
}

struct InFlightSlot {
    state: Mutex<InFlightOutcome>,
    ready: Condvar,
    #[cfg(test)]
    waiters: std::sync::atomic::AtomicUsize,
}

impl InFlightSlot {
    fn new() -> Self {
        Self {
            state: Mutex::new(InFlightOutcome::Pending),
            ready: Condvar::new(),
            #[cfg(test)]
            waiters: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

enum ChunkLookup {
    Hit(Arc<[u8]>),
    Wait(Arc<InFlightSlot>),
    Leader(Arc<InFlightSlot>),
}

struct InFlightLeaderGuard {
    key: ChunkCacheKey,
    slot: Arc<InFlightSlot>,
    finished: bool,
}

impl InFlightLeaderGuard {
    const fn new(key: ChunkCacheKey, slot: Arc<InFlightSlot>) -> Self {
        Self {
            key,
            slot,
            finished: false,
        }
    }

    fn complete(mut self, bytes: Arc<[u8]>) {
        self.finish(InFlightOutcome::Ready(bytes));
    }

    fn finish(&mut self, outcome: InFlightOutcome) {
        if self.finished {
            return;
        }
        self.finished = true;
        CHUNK_CACHE.lock().finish_in_flight(self.key, &self.slot);
        let mut state = self.slot.state.lock();
        *state = outcome;
        drop(state);
        self.slot.ready.notify_all();
    }
}

impl Drop for InFlightLeaderGuard {
    fn drop(&mut self) {
        self.finish(InFlightOutcome::Failed);
    }
}

struct ChunkCache {
    entries: LruCache<ChunkCacheKey, Arc<[u8]>>,
    in_flight: HashMap<ChunkCacheKey, Arc<InFlightSlot>>,
    bytes: usize,
}

impl Default for ChunkCache {
    fn default() -> Self {
        #[allow(
            clippy::disallowed_methods,
            reason = "ChunkCache enforces an explicit byte ceiling via manual LRU eviction."
        )]
        Self {
            entries: LruCache::unbounded(),
            in_flight: HashMap::new(),
            bytes: 0,
        }
    }
}

impl ChunkCache {
    #[cfg(test)]
    fn get(&mut self, key: ChunkCacheKey) -> Option<Arc<[u8]>> {
        self.entries.get(&key).cloned()
    }

    fn contains(&self, key: ChunkCacheKey) -> bool {
        self.entries.contains(&key)
    }

    fn begin_lookup(&mut self, key: ChunkCacheKey) -> ChunkLookup {
        if let Some(bytes) = self.entries.get(&key) {
            return ChunkLookup::Hit(Arc::clone(bytes));
        }
        if let Some(slot) = self.in_flight.get(&key) {
            return ChunkLookup::Wait(Arc::clone(slot));
        }
        let slot = Arc::new(InFlightSlot::new());
        self.in_flight.insert(key, Arc::clone(&slot));
        ChunkLookup::Leader(slot)
    }

    fn finish_in_flight(&mut self, key: ChunkCacheKey, slot: &Arc<InFlightSlot>) {
        if self
            .in_flight
            .get(&key)
            .is_some_and(|active| Arc::ptr_eq(active, slot))
        {
            self.in_flight.remove(&key);
        }
    }

    fn insert(&mut self, key: ChunkCacheKey, bytes: Arc<[u8]>) {
        if self.entries.get(&key).is_some() {
            return;
        }
        let size = bytes.len();
        if size > CHUNK_CACHE_MAX_BYTES {
            return;
        }
        while self.bytes + size > CHUNK_CACHE_MAX_BYTES
            || self.entries.len() >= CHUNK_CACHE_MAX_ENTRIES
        {
            let Some((_, evicted)) = self.entries.pop_lru() else {
                break;
            };
            self.bytes -= evicted.len();
        }
        self.bytes += size;
        let _ = self.entries.put(key, bytes);
    }
}

/// Authenticated positional reader for one settled `ZSTSUP01` supplement segment.
pub struct SettledSupplementSegmentReader<S = File> {
    source: SegmentSource<S>,
    index: SettledSupplementSegmentIndex,
    #[cfg(test)]
    chunk_decodes: std::sync::atomic::AtomicUsize,
}

impl SettledSupplementSegmentReader<File> {
    /// Opens, admits, and binds one regular `ZSTSUP01` segment file against `expected`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on open I/O failure, `fs-verity`
    /// mismatch/absence when required, or header/`index_sha256` verification failure.
    pub fn open(
        path: impl AsRef<Path>,
        expected: &SupplementSegmentIdentity,
        options: SettledSupplementSegmentOpenOptions,
    ) -> Result<Self, SettledSupplementSegmentError> {
        let admitted = open_and_admit_path::<SupplementSegmentContainer>(
            path.as_ref(),
            expected,
            container_open_flags(options),
        )?;
        Self::from_admitted(admitted, expected, options)
    }

    /// Admits and binds one already-opened regular `ZSTSUP01` segment file against `expected`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on non-regular files, `fs-verity`
    /// mismatch/absence when required, or header/`index_sha256` verification failure.
    pub fn open_file(
        file: File,
        expected: &SupplementSegmentIdentity,
        options: SettledSupplementSegmentOpenOptions,
    ) -> Result<Self, SettledSupplementSegmentError> {
        Self::open_file_with_scan_policy(file, expected, options, false)
    }

    pub(crate) fn open_file_with_scan_policy(
        file: File,
        expected: &SupplementSegmentIdentity,
        options: SettledSupplementSegmentOpenOptions,
        constrained: bool,
    ) -> Result<Self, SettledSupplementSegmentError> {
        let admitted = open_and_admit_file::<SupplementSegmentContainer>(
            file,
            expected,
            container_open_flags(options),
            constrained,
        )?;
        Self::from_admitted(admitted, expected, options)
    }
}

impl<S: PositionalByteSource> SettledSupplementSegmentReader<S> {
    /// Opens and authenticates any [`PositionalByteSource`] against `expected`
    /// in `O(index)` (or full-payload mode when `options.verify_full_payload` is set).
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::FsVerityRequired`] if `require_fs_verity`
    /// is requested on a generic source, or any header/`index_sha256`/payload failure.
    pub fn open_source(
        source: S,
        expected: &SupplementSegmentIdentity,
        options: SettledSupplementSegmentOpenOptions,
    ) -> Result<Self, SettledSupplementSegmentError> {
        let admitted = open_and_admit_source::<SupplementSegmentContainer, S>(
            source,
            expected,
            container_open_flags(options),
        )?;
        Self::from_admitted(admitted, expected, options)
    }

    pub(crate) fn index_heap_bytes(&self) -> usize {
        self.index.heap_metadata_bytes()
    }

    /// Returns how many chunks this reader has read from its source, which
    /// excludes chunks served from the decoded chunk cache.
    #[cfg(test)]
    pub(crate) fn chunk_decodes(&self) -> usize {
        self.chunk_decodes.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn in_flight_waiter_count(&self, chunk_idx: usize) -> usize {
        let key = self.chunk_cache_key(chunk_idx);
        CHUNK_CACHE
            .lock()
            .in_flight
            .get(&key)
            .map_or(0, |slot| slot.waiters.load(Ordering::Acquire))
    }

    fn from_admitted(
        admitted: AdmittedSegmentContainer<S>,
        expected: &SupplementSegmentIdentity,
        options: SettledSupplementSegmentOpenOptions,
    ) -> Result<Self, SettledSupplementSegmentError> {
        let AdmittedSegmentContainer {
            source,
            header_bytes,
            index_and_trailer: indexes_and_trailer,
            total_len,
            kernel_verified,
        } = admitted;
        let index = SettledSupplementSegmentIndex::decode_index(
            &header_bytes,
            &indexes_and_trailer,
            expected,
            total_len,
            kernel_verified,
        )?;
        let reader = Self {
            source,
            index,
            #[cfg(test)]
            chunk_decodes: std::sync::atomic::AtomicUsize::new(0),
        };
        if options.verify_full_payload {
            reader.verify_full_payload_with_raw(&header_bytes, &indexes_and_trailer)?;
        }
        Ok(reader)
    }

    /// Streams header, compressed chunk payloads, chunk index, and row index
    /// from the source and verifies every chunk SHA-256 and the whole-body
    /// trailer digest.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on I/O failure or any body/index
    /// digest mismatch, latching sticky `VALIDATION_INVALID` on affected chunks.
    pub fn verify_full_payload(&self) -> Result<(), SettledSupplementSegmentError> {
        let (header_bytes, indexes_and_trailer) = verify_opened_full_payload::<
            SupplementSegmentContainer,
            S,
        >(&self.source, self.index.identity())?;
        self.verify_full_payload_with_raw(&header_bytes, &indexes_and_trailer)
    }

    fn one_pass_drop_behind(&self) -> Option<ScanDropBehind<'_, S>> {
        self.source.one_pass_drop_behind()
    }

    fn verify_full_payload_with_raw(
        &self,
        header_bytes: &[u8; SUPPLEMENT_HEADER_LEN],
        indexes_and_trailer: &[u8],
    ) -> Result<(), SettledSupplementSegmentError> {
        let chunk_bytes_len = self.index.chunk_count() * SUPPLEMENT_CHUNK_INDEX_ENTRY_LEN;
        let row_bytes_len = self.index.block_count() * SUPPLEMENT_ROW_INDEX_ENTRY_LEN;
        if indexes_and_trailer.len() != chunk_bytes_len + row_bytes_len + SUPPLEMENT_TRAILER_LEN {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "supplement indexes and trailer length disagrees with header".to_owned(),
            ));
        }
        let (raw_chunks, rest) = indexes_and_trailer.split_at(chunk_bytes_len);
        let (raw_rows, trailer) = rest.split_at(row_bytes_len);
        let expected_id = self.index.identity();
        if trailer != expected_id.sha256 {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "supplement segment SHA-256 trailer disagrees with pinned identity".to_owned(),
            ));
        }
        verify_index_digest(
            header_bytes,
            raw_chunks,
            raw_rows,
            trailer,
            &expected_id.index_sha256,
        )?;

        let mut body_hasher = Sha256::new();
        body_hasher.update(*header_bytes);
        verify_all_compressed_chunks(
            &self.source,
            self.index.as_portable(),
            &mut body_hasher,
            self.one_pass_drop_behind(),
        )?;
        body_hasher.update(raw_chunks);
        body_hasher.update(raw_rows);
        verify_whole_segment_sha256(
            body_hasher,
            trailer,
            &expected_id.sha256,
            "supplement segment SHA-256 trailer or pinned digest mismatch",
        )
    }

    /// Returns a reference to the compact in-memory index and sans-I/O planner.
    #[must_use]
    pub const fn index(&self) -> &SettledSupplementSegmentIndex {
        &self.index
    }

    /// Returns the authenticated identity metadata for this opened segment.
    #[must_use]
    pub const fn identity(&self) -> &SupplementSegmentIdentity {
        self.index.identity()
    }

    /// Returns the compression codec declared in the admitted segment header.
    #[must_use]
    pub const fn codec(&self) -> SupplementCompressionCodec {
        self.index.inner.codec()
    }

    /// Returns the number of contiguous blocks grouped per chunk frame.
    #[must_use]
    pub const fn chunk_blocks(&self) -> u16 {
        self.index.inner.chunk_blocks()
    }

    /// Returns the number of contiguous blocks covered by this segment.
    #[must_use]
    pub const fn block_count(&self) -> usize {
        self.index.inner.block_count()
    }

    /// Returns `true` when kernel `fs-verity` verified a pinned measurement on open.
    #[must_use]
    pub const fn kernel_verified(&self) -> bool {
        self.index.kernel_verified()
    }

    /// Returns the heap bytes retained by the in-memory chunk and row tables.
    #[must_use]
    pub fn heap_metadata_bytes(&self) -> usize {
        self.index.heap_metadata_bytes()
    }

    /// Returns the authenticated previous block hash declared before the segment's first block.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::PayloadIntegrity`] if the header
    /// hash is not a valid internal block hash.
    pub fn first_previous_block_hash(&self) -> Result<BlockHash, SettledSupplementSegmentError> {
        self.index.first_previous_block_hash().map_err(Into::into)
    }

    /// Returns the authenticated block hash recorded in the row index for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if `height` is outside the
    /// segment or that row/chunk failed prior verification.
    pub fn block_hash_at(
        &self,
        height: BlockHeight,
    ) -> Result<BlockHash, SettledSupplementSegmentError> {
        let row_idx = self.index.row_index_for(height)?;
        let byte_range = self.index.block_hash_byte_range(height)?;
        let bytes = read_range_or_latch(&self.source, byte_range, || {
            self.index.mark_row_range_invalid(row_idx..row_idx + 1);
        })?;
        self.index.decode_block_hash_from_slice(
            height,
            SupplementRowIndexSlice::new(byte_range.offset, &bytes),
        )
    }

    /// Reads and authenticates every row's block hash in a single coalesced
    /// row-index read in ascending block height order.
    pub(crate) fn read_all_block_hashes(
        &self,
    ) -> Result<Vec<BlockHash>, SettledSupplementSegmentError> {
        let row_count = self.index.block_count();
        for row_idx in 0..row_count {
            self.index.ensure_row_not_invalid(row_idx)?;
        }
        let byte_len = row_count
            .checked_mul(SUPPLEMENT_ROW_INDEX_ENTRY_LEN)
            .ok_or_else(|| {
                SettledSupplementSegmentError::InvalidFormat(
                    "supplement row index size overflow".to_owned(),
                )
            })?;
        let raw_rows = read_range_or_latch(
            &self.source,
            ByteRange::new(self.index.header().row_index_offset(), byte_len),
            || self.index.mark_row_range_invalid(0..row_count),
        )?;
        let verified = self
            .index
            .authenticate_row_index_slice(SupplementRowIndexSlice::new(
                self.index.header().row_index_offset(),
                &raw_rows,
            ))?;
        let mut hashes = Vec::with_capacity(row_count);
        for row_idx in 0..row_count {
            let wire = verified.block_hash_wire(row_idx).inspect_err(|_| {
                self.index.mark_row_range_invalid(row_idx..row_idx + 1);
            })?;
            let hash = block_hash_wire_to_domain(&wire).inspect_err(|_| {
                self.index.mark_row_range_invalid(row_idx..row_idx + 1);
            })?;
            hashes.push(hash);
        }
        Ok(hashes)
    }

    #[cfg(test)]
    pub(crate) fn chunk_is_unvalidated_at(
        &self,
        height: BlockHeight,
    ) -> Result<bool, SettledSupplementSegmentError> {
        let row_idx = self.index.row_index_for(height)?;
        let chunk_idx = self.index.chunk_index_for_row(row_idx)?;
        let state = self
            .index
            .chunk(chunk_idx)
            .map(|descriptor| descriptor.validation_state);
        Ok(state == Some(SUPPLEMENT_VALIDATION_UNVALIDATED))
    }

    #[cfg(test)]
    pub(crate) fn chunk_validation_state(&self, chunk_idx: usize) -> u8 {
        self.index
            .chunk(chunk_idx)
            .map_or(u8::MAX, |descriptor| descriptor.validation_state)
    }

    /// Returns `true` if `height` carries Tag-1 transparent supplement transactions.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if `height` is out of bounds or
    /// that row/chunk previously entered sticky invalid state.
    pub fn has_transparent_at(
        &self,
        height: BlockHeight,
    ) -> Result<bool, SettledSupplementSegmentError> {
        let row_idx = self.index.row_index_for(height)?;
        self.index.ensure_row_not_invalid(row_idx)?;
        Ok(self.index.as_portable().has_transparent_at(row_idx))
    }

    /// Returns `true` if `height` carries Tag-1 post-quantum transparent supplement data.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if `height` is out of bounds or
    /// that row/chunk previously entered sticky invalid state.
    pub fn has_pq_transparent_at(
        &self,
        height: BlockHeight,
    ) -> Result<bool, SettledSupplementSegmentError> {
        let row_idx = self.index.row_index_for(height)?;
        self.index.ensure_row_not_invalid(row_idx)?;
        Ok(self.index.as_portable().has_pq_transparent_at(row_idx))
    }

    /// Returns `true` if `height` records any transaction fee exceeding `u32::MAX`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] if `height` is out of bounds or
    /// that row/chunk previously entered sticky invalid state.
    pub fn has_wide_fee_at(
        &self,
        height: BlockHeight,
    ) -> Result<bool, SettledSupplementSegmentError> {
        let row_idx = self.index.row_index_for(height)?;
        self.index.ensure_row_not_invalid(row_idx)?;
        Ok(self.index.as_portable().has_wide_fee_at(row_idx))
    }

    /// Returns `(has_wide_fee, splice_needs_tag1)` for `height` with a single
    /// row-index lookup and invalid-state check.
    pub(crate) fn unary_splice_flags_at(
        &self,
        height: BlockHeight,
        selection: CompactBlockSpliceSelection,
    ) -> Result<(bool, bool), SettledSupplementSegmentError> {
        let row_idx = self.index.row_index_for(height)?;
        self.index.ensure_row_not_invalid(row_idx)?;
        let portable = self.index.as_portable();
        Ok((
            portable.has_wide_fee_at(row_idx),
            portable.splice_needs_tag1(selection, row_idx),
        ))
    }

    /// Reads and verifies the full decoded supplement record for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on height, I/O, compression,
    /// or payload/envelope verification errors.
    pub fn read_block(
        &self,
        height: BlockHeight,
    ) -> Result<BlockSupplementRecord, SettledSupplementSegmentError> {
        let mut records = self.read_range(height, height)?;
        records.pop().ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat(
                "missing decoded supplement block".to_owned(),
            )
        })
    }

    /// Reads and verifies decoded supplement records across `[start_height, end_height]`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on height, I/O, compression,
    /// or payload/envelope verification errors.
    pub fn read_range(
        &self,
        start_height: BlockHeight,
        end_height: BlockHeight,
    ) -> Result<Vec<BlockSupplementRecord>, SettledSupplementSegmentError> {
        self.read_range_checked(start_height, end_height, None, None)
    }

    pub(crate) fn read_range_for_headers(
        &self,
        headers: &[BlockHeaderArtifact],
    ) -> Result<Vec<BlockSupplementRecord>, SettledSupplementSegmentError> {
        let Some(first) = headers.first() else {
            return Ok(Vec::new());
        };
        let end_height = self.end_height_for_count(first.height, headers.len())?;
        let drop_behind = (headers.len() > 1)
            .then(|| self.one_pass_drop_behind())
            .flatten();
        self.read_range_checked(first.height, end_height, Some(headers), drop_behind)
    }

    fn read_range_checked(
        &self,
        start_height: BlockHeight,
        end_height: BlockHeight,
        headers: Option<&[BlockHeaderArtifact]>,
        mut drop_behind: Option<ScanDropBehind<'_, S>>,
    ) -> Result<Vec<BlockSupplementRecord>, SettledSupplementSegmentError> {
        let plan = self.index.plan_block_range(start_height, end_height)?;
        let row_range = plan.row_index_range();
        let raw_row_index = read_range_or_latch(&self.source, row_range, || {
            mark_row_and_chunk_range_invalid(&self.index, plan.first_row(), plan.last_row());
        })?;
        let verified_rows =
            self.index
                .authenticate_row_index_slice(SupplementRowIndexSlice::new(
                    row_range.offset,
                    &raw_row_index,
                ))?;
        if let Some(headers) = headers {
            for (offset, header) in headers.iter().enumerate() {
                let row_idx = plan.first_row() + offset;
                let envelope = self
                    .index
                    .expected_envelope_from_slice(row_idx, verified_rows)?;
                verify_header_identity(envelope, header)?;
            }
        }
        let mut records = Vec::with_capacity(plan.last_row() - plan.first_row() + 1);
        for step in plan.chunks() {
            records.extend(self.read_chunk_rows(step, verified_rows, drop_behind.as_mut())?);
        }
        Ok(records)
    }

    const fn chunk_cache_key(&self, chunk_idx: usize) -> ChunkCacheKey {
        let identity = self.index.identity();
        ChunkCacheKey {
            segment_sha256: identity.sha256,
            index_sha256: identity.index_sha256,
            chunk_idx,
        }
    }

    /// Starts fetching `step`'s compressed chunk unless the shared chunk
    /// cache already holds it decoded.
    fn prefetch_chunk(&self, step: &SupplementChunkReadStep) {
        if !CHUNK_CACHE
            .lock()
            .contains(self.chunk_cache_key(step.chunk_idx()))
        {
            self.source.prefetch(step.compressed_range());
        }
    }

    /// Starts fetching the row index slice and compressed chunk that splicing
    /// `height` for `selection` needs, without waiting for either.
    ///
    /// A block that needs no chunk is not spliced, so nothing is fetched for
    /// it. A height the splice would refuse is ignored here; the splice
    /// reports it.
    pub(crate) fn prefetch_splice(
        &self,
        height: BlockHeight,
        selection: CompactBlockSpliceSelection,
    ) {
        let Ok((has_wide_fee, needs_tag1)) = self.unary_splice_flags_at(height, selection) else {
            return;
        };
        if has_wide_fee || !needs_tag1 {
            return;
        }
        let Ok(plan) = self.index.plan_splice_range(height, height, selection) else {
            return;
        };
        let mut needed = plan
            .chunks()
            .iter()
            .filter(|step| step.compressed_range().is_some())
            .peekable();
        if needed.peek().is_none() {
            return;
        }
        self.source.prefetch(plan.row_index_range());
        for step in needed {
            self.prefetch_chunk(step.decode_step());
        }
    }

    fn read_chunk_bytes(
        &self,
        step: &SupplementChunkReadStep,
        drop_behind: Option<&mut ScanDropBehind<'_, S>>,
    ) -> Result<(Arc<[u8]>, bool), SettledSupplementSegmentError> {
        let chunk_idx = step.chunk_idx();
        let key = self.chunk_cache_key(chunk_idx);
        loop {
            let lookup = CHUNK_CACHE.lock().begin_lookup(key);
            match lookup {
                ChunkLookup::Hit(bytes) => return Ok((bytes, true)),
                ChunkLookup::Wait(slot) => {
                    let mut state = slot.state.lock();
                    #[cfg(test)]
                    slot.waiters.fetch_add(1, Ordering::AcqRel);
                    while matches!(*state, InFlightOutcome::Pending) {
                        slot.ready.wait(&mut state);
                    }
                    let outcome = match &*state {
                        InFlightOutcome::Ready(bytes) => Some(Arc::clone(bytes)),
                        InFlightOutcome::Failed | InFlightOutcome::Pending => None,
                    };
                    drop(state);
                    if let Some(bytes) = outcome {
                        self.index.mark_chunk_valid(chunk_idx);
                        return Ok((bytes, false));
                    }
                }
                ChunkLookup::Leader(slot) => {
                    let guard = InFlightLeaderGuard::new(key, slot);
                    let range = step.compressed_range();
                    #[cfg(test)]
                    self.chunk_decodes.fetch_add(1, Ordering::AcqRel);
                    let compressed = read_range_or_latch(&self.source, range, || {
                        self.index.mark_chunk_invalid(chunk_idx);
                    })?;
                    let uncompressed_len =
                        self.index.verify_compressed_chunk(chunk_idx, &compressed)?;
                    #[allow(
                        clippy::wildcard_enum_match_arm,
                        reason = "SupplementCompressionCodec is #[non_exhaustive] across crate boundaries."
                    )]
                    let bytes = match self.index.codec() {
                        SupplementCompressionCodec::None => compressed,
                        SupplementCompressionCodec::Zstd => decompress_exact_chunk_with_tl(
                            chunk_idx,
                            self.index.as_portable(),
                            &compressed,
                            uncompressed_len,
                        )?,
                        other => {
                            return Err(SettledSupplementSegmentError::InvalidCodecId(other.id()));
                        }
                    };
                    self.index.mark_chunk_valid(chunk_idx);
                    let shared: Arc<[u8]> = Arc::from(bytes);
                    guard.complete(Arc::clone(&shared));
                    if let Some(scan) = drop_behind {
                        scan.consumed(range);
                    }
                    return Ok((shared, false));
                }
            }
        }
    }

    fn read_chunk_rows(
        &self,
        step: &SupplementChunkReadStep,
        verified_rows: VerifiedSupplementRowIndexSlice<'_>,
        drop_behind: Option<&mut ScanDropBehind<'_, S>>,
    ) -> Result<Vec<BlockSupplementRecord>, SettledSupplementSegmentError> {
        let (bytes, from_cache) = self.read_chunk_bytes(step, drop_behind)?;
        let records = self.index.decode_chunk_rows(step, &bytes, verified_rows)?;
        if !from_cache {
            CHUNK_CACHE
                .lock()
                .insert(self.chunk_cache_key(step.chunk_idx()), bytes);
        }
        Ok(records)
    }

    fn read_chunk_tag1_rows(
        &self,
        step: &SupplementChunkReadStep,
        verified_rows: VerifiedSupplementRowIndexSlice<'_>,
        drop_behind: Option<&mut ScanDropBehind<'_, S>>,
    ) -> Result<Vec<Vec<CompactTransparentSupplementTx>>, SettledSupplementSegmentError> {
        let (bytes, from_cache) = self.read_chunk_bytes(step, drop_behind)?;
        let records = self
            .index
            .decode_chunk_tag1_rows(step, &bytes, verified_rows, from_cache)?;
        if !from_cache {
            CHUNK_CACHE
                .lock()
                .insert(self.chunk_cache_key(step.chunk_idx()), bytes);
        }
        Ok(records)
    }

    /// Reads and verifies only the Tag-1 transparent supplement vector for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on height, I/O, compression,
    /// or integrity failures.
    pub fn read_transparent_block(
        &self,
        height: BlockHeight,
    ) -> Result<Vec<CompactTransparentSupplementTx>, SettledSupplementSegmentError> {
        Ok(self.read_block(height)?.transparent_transactions)
    }

    /// Reads and verifies optional Tag-2 extensible canonical metadata for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on height, I/O, compression,
    /// or integrity failures.
    pub fn read_canonical_metadata(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CanonicalBlockSupplement>, SettledSupplementSegmentError> {
        Ok(self.read_block(height)?.canonical_metadata)
    }

    /// Streams optional Tag-2 canonical metadata across `[start_height, end_height]`
    /// one chunk at a time.
    ///
    /// # Errors
    ///
    /// Returns caller error `E` from segment read errors or `visit` callback failures.
    pub fn visit_canonical_metadata_range<E, F>(
        &self,
        start_height: BlockHeight,
        end_height: BlockHeight,
        mut visit: F,
    ) -> Result<(), E>
    where
        E: From<SettledSupplementSegmentError>,
        F: FnMut(BlockHeight, Option<&CanonicalBlockSupplement>) -> Result<(), E>,
    {
        let plan = self.index.plan_block_range(start_height, end_height)?;
        let row_range = plan.row_index_range();
        let raw_row_index = read_range_or_latch(&self.source, row_range, || {
            mark_row_and_chunk_range_invalid(&self.index, plan.first_row(), plan.last_row());
        })
        .map_err(SettledSupplementSegmentError::Io)?;
        let verified_rows =
            self.index
                .authenticate_row_index_slice(SupplementRowIndexSlice::new(
                    row_range.offset,
                    &raw_row_index,
                ))?;
        let mut drop_behind = self.one_pass_drop_behind();
        for step in plan.chunks() {
            let records = self.read_chunk_rows(step, verified_rows, drop_behind.as_mut())?;
            for (row_idx, record) in step.row_range().zip(records.iter()) {
                let offset = u32::try_from(row_idx - plan.first_row()).map_err(|_| {
                    SettledSupplementSegmentError::InvalidFormat(
                        "row offset exceeds u32".to_owned(),
                    )
                })?;
                let height = BlockHeight::new(
                    start_height.value().checked_add(offset).ok_or_else(|| {
                        SettledSupplementSegmentError::InvalidFormat("height overflow".to_owned())
                    })?,
                );
                visit(height, record.canonical_metadata.as_ref())?;
            }
        }
        Ok(())
    }

    /// Splices one `ZSHRNG01` `Slab 0` `CompactBlock` payload at `height` with this
    /// segment's Tag-1 transparent supplement into one gRPC-framed [`EncodedBlock`].
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on height, wide-fee, I/O, or
    /// integrity errors.
    pub fn splice_block_wire(
        &self,
        height: BlockHeight,
        shielded_payload: &[u8],
        selection: CompactBlockSpliceSelection,
    ) -> Result<EncodedBlock, SettledSupplementSegmentError> {
        let mut spliced = self.splice_range_wire(height, &[shielded_payload], selection)?;
        spliced.pop().ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat("missing spliced block".to_owned())
        })
    }

    /// Splices a contiguous `ZSHRNG01` `Slab 0` payload slice starting at `start_height`
    /// into gRPC-framed [`EncodedBlock`] entries, decoding each touched chunk once.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on height, wide-fee, I/O, or
    /// integrity errors.
    pub fn splice_range_wire<P: AsRef<[u8]>>(
        &self,
        start_height: BlockHeight,
        shielded_payloads: &[P],
        selection: CompactBlockSpliceSelection,
    ) -> Result<Vec<EncodedBlock>, SettledSupplementSegmentError> {
        if shielded_payloads.is_empty() {
            return Ok(Vec::new());
        }
        let mut encoded_blocks = Vec::with_capacity(shielded_payloads.len());
        let completed = self.splice_payloads_into(
            SupplementSpliceRequest {
                start_height,
                selection,
                order: HeightOrder::Ascending,
                cancel: None,
            },
            shielded_payloads,
            &mut |block| {
                encoded_blocks.push(block);
                Ok(())
            },
        )?;
        if !completed {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "uncancellable splice aborted unexpectedly".to_owned(),
            ));
        }
        Ok(encoded_blocks)
    }

    /// Convenience wrapper around [`Self::splice_range_wire`] accepting gRPC-framed
    /// `ZSHRNG01` [`EncodedBlock`] slices directly.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on height, wide-fee, I/O, or
    /// integrity errors.
    pub fn splice_encoded_range_wire(
        &self,
        start_height: BlockHeight,
        shielded_blocks: &[EncodedBlock],
        selection: CompactBlockSpliceSelection,
    ) -> Result<Vec<EncodedBlock>, SettledSupplementSegmentError> {
        let mut encoded_blocks = Vec::with_capacity(shielded_blocks.len());
        let completed = self.splice_encoded_range_into(
            SupplementSpliceRequest {
                start_height,
                selection,
                order: HeightOrder::Ascending,
                cancel: None,
            },
            shielded_blocks,
            |block| {
                encoded_blocks.push(block);
                Ok(())
            },
        )?;
        if !completed {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "uncancellable splice aborted unexpectedly".to_owned(),
            ));
        }
        Ok(encoded_blocks)
    }

    pub(crate) fn splice_encoded_range_into(
        &self,
        request: SupplementSpliceRequest<'_>,
        shielded_blocks: &[EncodedBlock],
        mut emit: impl FnMut(EncodedBlock) -> Result<(), SettledSupplementSegmentError>,
    ) -> Result<bool, SettledSupplementSegmentError> {
        if request
            .cancel
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
        {
            return Ok(false);
        }
        if shielded_blocks.is_empty() {
            return Ok(true);
        }
        let payloads: Vec<bytes::Bytes> =
            shielded_blocks.iter().map(EncodedBlock::payload).collect();
        self.splice_payloads_into(request, &payloads, &mut emit)
    }

    pub(crate) fn splice_encoded_range_with_plan_into(
        &self,
        plan: &SupplementSplicePlan,
        request: SupplementSpliceRequest<'_>,
        shielded_blocks: &[EncodedBlock],
        mut emit: impl FnMut(EncodedBlock) -> Result<(), SettledSupplementSegmentError>,
    ) -> Result<bool, SettledSupplementSegmentError> {
        if request
            .cancel
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
        {
            return Ok(false);
        }
        if shielded_blocks.is_empty() {
            return Ok(true);
        }
        let payloads: Vec<bytes::Bytes> =
            shielded_blocks.iter().map(EncodedBlock::payload).collect();
        self.splice_payloads_with_plan_into(plan, request, &payloads, &mut emit)
    }

    fn splice_payloads_into<P: AsRef<[u8]>>(
        &self,
        request: SupplementSpliceRequest<'_>,
        shielded_payloads: &[P],
        emit: &mut impl FnMut(EncodedBlock) -> Result<(), SettledSupplementSegmentError>,
    ) -> Result<bool, SettledSupplementSegmentError> {
        let end_height =
            self.end_height_for_count(request.start_height, shielded_payloads.len())?;
        let plan =
            self.index
                .plan_splice_range(request.start_height, end_height, request.selection)?;
        self.splice_payloads_with_plan_into(&plan, request, shielded_payloads, emit)
    }

    fn splice_payloads_with_plan_into<P: AsRef<[u8]>>(
        &self,
        plan: &SupplementSplicePlan,
        request: SupplementSpliceRequest<'_>,
        shielded_payloads: &[P],
        emit: &mut impl FnMut(EncodedBlock) -> Result<(), SettledSupplementSegmentError>,
    ) -> Result<bool, SettledSupplementSegmentError> {
        for row_idx in plan.first_row()..=plan.last_row() {
            self.index.ensure_row_not_invalid(row_idx)?;
        }
        let row_range = plan.row_index_range();
        let raw_row_index = read_range_or_latch(&self.source, row_range, || {
            mark_row_and_chunk_range_invalid(&self.index, plan.first_row(), plan.last_row());
        })?;
        let verified_rows =
            self.index
                .authenticate_row_index_slice(SupplementRowIndexSlice::new(
                    row_range.offset,
                    &raw_row_index,
                ))?;
        let mut scratch = SpliceScratch::default();
        let mut ctx = OrderedSpliceContext {
            verified_rows,
            plan,
            shielded_payloads,
            selection: request.selection,
            order: request.order,
            cancel: request.cancel,
            scratch: &mut scratch,
            emit,
        };
        match request.order {
            HeightOrder::Ascending => {
                for splice_step in plan.chunks() {
                    if !self.process_splice_step(splice_step, &mut ctx)? {
                        return Ok(false);
                    }
                }
            }
            HeightOrder::Descending => {
                for splice_step in plan.chunks().iter().rev() {
                    if !self.process_splice_step(splice_step, &mut ctx)? {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }

    fn process_splice_step<P: AsRef<[u8]>>(
        &self,
        splice_step: &SupplementSpliceChunkStep,
        ctx: &mut OrderedSpliceContext<'_, P>,
    ) -> Result<bool, SettledSupplementSegmentError> {
        if ctx.cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Ok(false);
        }
        let decode_step = splice_step.decode_step();
        let decoded_chunk = if splice_step.compressed_range().is_some() {
            Some(self.read_chunk_tag1_rows(decode_step, ctx.verified_rows, None)?)
        } else {
            None
        };
        let header = self.index.as_portable().header();
        let mut emit_failure: Option<SettledSupplementSegmentError> = None;
        let mut mapped_emit = |block: EncodedBlock| {
            if let Err(err) = (ctx.emit)(block) {
                emit_failure = Some(err);
                return Err(
                    zinder_segments::SettledSupplementSegmentError::InvalidFormat(
                        "supplement wire splice emission failed".to_owned(),
                    ),
                );
            }
            Ok(())
        };
        let splice_outcome = splice_chunk_tag1_rows_ordered(
            SpliceChunkTag1RowsParams {
                header: &header,
                verified_rows: ctx.verified_rows,
                row_range: decode_step.row_range(),
                first_row: ctx.plan.first_row(),
                shielded_payloads: ctx.shielded_payloads,
                decoded_tag1_chunk: decoded_chunk.as_deref(),
                selection: ctx.selection,
                order: ctx.order,
            },
            ctx.scratch,
            &mut mapped_emit,
        );
        if let Some(err) = emit_failure {
            return Err(err);
        }
        splice_outcome?;
        Ok(true)
    }

    /// Losslessly reconstructs one [`CompactBlock`] at `height` by combining
    /// its `ZSHRNG01` `Slab 0` payload with this block's decoded supplement record.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on height, I/O, or envelope
    /// identity mismatch.
    pub fn reconstruct_block(
        &self,
        height: BlockHeight,
        shielded_payload: &[u8],
    ) -> Result<CompactBlock, SettledSupplementSegmentError> {
        let mut reconstructed = self.reconstruct_range(height, &[shielded_payload])?;
        reconstructed.pop().ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat(
                "missing reconstructed compact block".to_owned(),
            )
        })
    }

    /// Losslessly reconstructs a contiguous slice of [`CompactBlock`] records
    /// starting at `start_height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError`] on height, I/O, or envelope
    /// identity mismatch.
    pub fn reconstruct_range<P: AsRef<[u8]>>(
        &self,
        start_height: BlockHeight,
        shielded_payloads: &[P],
    ) -> Result<Vec<CompactBlock>, SettledSupplementSegmentError> {
        if shielded_payloads.is_empty() {
            return Ok(Vec::new());
        }
        let end_height = self.end_height_for_count(start_height, shielded_payloads.len())?;
        let plan = self.index.plan_block_range(start_height, end_height)?;
        let row_range = plan.row_index_range();
        let raw_row_index = read_range_or_latch(&self.source, row_range, || {
            mark_row_and_chunk_range_invalid(&self.index, plan.first_row(), plan.last_row());
        })?;
        let verified_rows =
            self.index
                .authenticate_row_index_slice(SupplementRowIndexSlice::new(
                    row_range.offset,
                    &raw_row_index,
                ))?;
        let mut records = Vec::with_capacity(shielded_payloads.len());
        for step in plan.chunks() {
            records.extend(self.read_chunk_rows(step, verified_rows, None)?);
        }
        let mut artifacts = Vec::with_capacity(shielded_payloads.len());
        let base_row = plan.first_row();
        for (offset, (payload, record)) in shielded_payloads.iter().zip(records.iter()).enumerate()
        {
            let offset_u32 = u32::try_from(offset).map_err(|_| {
                SettledSupplementSegmentError::InvalidFormat("range offset exceeds u32".to_owned())
            })?;
            let height =
                BlockHeight::new(start_height.value().checked_add(offset_u32).ok_or_else(
                    || SettledSupplementSegmentError::InvalidFormat("height overflow".to_owned()),
                )?);
            let row_idx = base_row + offset;
            let expected_envelope = self
                .index
                .expected_envelope_from_slice(row_idx, verified_rows)?;
            let reconstructed = reconstruct_compact_block_artifact(payload.as_ref(), record)?;
            verify_reconstructed_identity(expected_envelope, height, &reconstructed)?;
            artifacts.push(reconstructed);
        }
        Ok(artifacts)
    }

    fn end_height_for_count(
        &self,
        start_height: BlockHeight,
        count: usize,
    ) -> Result<BlockHeight, SettledSupplementSegmentError> {
        let end_offset = u32::try_from(count - 1).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("block range exceeds u32".to_owned())
        })?;
        start_height
            .value()
            .checked_add(end_offset)
            .map(BlockHeight::new)
            .ok_or_else(|| SettledSupplementSegmentError::HeightOutOfRange {
                height: BlockHeight::new(u32::MAX),
                start: self.index.identity().start_height,
                end: self.index.identity().end_block.height,
            })
    }
}

/// Ordering and cancellation controls for [`SettledSupplementSegmentReader::splice_encoded_range_into`].
#[derive(Clone, Copy)]
pub(crate) struct SupplementSpliceRequest<'a> {
    pub(crate) start_height: BlockHeight,
    pub(crate) selection: CompactBlockSpliceSelection,
    pub(crate) order: HeightOrder,
    pub(crate) cancel: Option<&'a AtomicBool>,
}

struct OrderedSpliceContext<'a, P> {
    verified_rows: VerifiedSupplementRowIndexSlice<'a>,
    plan: &'a SupplementSplicePlan,
    shielded_payloads: &'a [P],
    selection: CompactBlockSpliceSelection,
    order: HeightOrder,
    cancel: Option<&'a AtomicBool>,
    scratch: &'a mut SpliceScratch,
    emit: &'a mut dyn FnMut(EncodedBlock) -> Result<(), SettledSupplementSegmentError>,
}

fn mark_row_and_chunk_range_invalid(
    index: &SettledSupplementSegmentIndex,
    first_row: usize,
    last_row: usize,
) {
    let chunk_span = usize::from(index.chunk_blocks());
    index.mark_row_range_invalid(first_row..last_row + 1);
    for row_idx in first_row..=last_row {
        index.mark_chunk_invalid(row_idx / chunk_span);
    }
}

fn decompress_exact_chunk_with_tl(
    chunk_idx: usize,
    index: &zinder_segments::SettledSupplementSegmentIndex,
    compressed: &[u8],
    uncompressed_len: usize,
) -> Result<Vec<u8>, SettledSupplementSegmentError> {
    let mut decompressed = vec![0_u8; uncompressed_len];
    let written = zinder_segments::zstd_codec::decompress_to_buffer(compressed, &mut decompressed)
        .map_err(|err| {
            index.mark_chunk_invalid(chunk_idx);
            SettledSupplementSegmentError::PayloadIntegrity(format!(
                "supplement chunk {chunk_idx} zstd decompression failed: {err}"
            ))
        })?;
    if written != uncompressed_len {
        index.mark_chunk_invalid(chunk_idx);
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "supplement chunk {chunk_idx} decompressed to {written} bytes instead of {uncompressed_len}"
        )));
    }
    Ok(decompressed)
}

fn verify_all_compressed_chunks<S: PositionalByteSource>(
    source: &SegmentSource<S>,
    index: &zinder_segments::SettledSupplementSegmentIndex,
    body_hasher: &mut Sha256,
    mut drop_behind: Option<ScanDropBehind<'_, S>>,
) -> Result<(), SettledSupplementSegmentError> {
    let mut scratch = vec![0_u8; SUPPLEMENT_STAGING_CHUNK];
    let data_offset = index.header().data_offset();
    for idx in 0..index.chunk_count() {
        let Some(chunk) = index.chunk(idx) else {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "missing supplement chunk descriptor".to_owned(),
            ));
        };
        let abs_offset = data_offset
            .checked_add(chunk.data_rel_offset)
            .ok_or_else(|| {
                index.mark_chunk_invalid(idx);
                SettledSupplementSegmentError::InvalidFormat(
                    "chunk data offset overflow".to_owned(),
                )
            })?;
        let mut chunk_hasher = Sha256::new();
        hash_source_span_into::<_, SettledSupplementSegmentError>(
            source,
            abs_offset,
            u64::from(chunk.compressed_len),
            &mut scratch,
            &mut [body_hasher, &mut chunk_hasher],
        )
        .inspect_err(|_| index.mark_chunk_invalid(idx))?;
        let computed: [u8; 32] = chunk_hasher.finalize().into();
        if computed != chunk.chunk_sha256 {
            index.mark_chunk_invalid(idx);
            return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                "supplement chunk {idx} SHA-256 digest mismatch during admission"
            )));
        }
        index.mark_chunk_valid(idx);
        if let Some(scan) = &mut drop_behind {
            scan.consumed(ByteRange::new(abs_offset, chunk.compressed_len as usize));
        }
    }
    Ok(())
}

const fn container_open_flags(
    options: SettledSupplementSegmentOpenOptions,
) -> SegmentContainerOpenFlags {
    SegmentContainerOpenFlags {
        require_fs_verity: options.require_fs_verity,
    }
}

#[cfg(test)]
mod cache_tests {
    use super::*;

    const fn key(tag: u8, chunk_idx: usize) -> ChunkCacheKey {
        ChunkCacheKey {
            segment_sha256: [tag; 32],
            index_sha256: [tag.wrapping_add(1); 32],
            chunk_idx,
        }
    }

    #[test]
    fn cache_evicts_least_recently_used_by_bytes_and_skips_oversized_chunks() {
        let mut cache = ChunkCache::default();
        let half = CHUNK_CACHE_MAX_BYTES / 2;
        cache.insert(key(42, 0), Arc::from(vec![0; half]));
        cache.insert(key(42, 1), Arc::from(vec![0; half]));
        assert_eq!(cache.bytes, CHUNK_CACHE_MAX_BYTES);
        assert!(cache.get(key(42, 0)).is_some());
        cache.insert(key(42, 2), Arc::from(vec![0; half / 2]));
        assert!(cache.get(key(42, 1)).is_none());
        assert!(cache.get(key(42, 0)).is_some());
        assert!(cache.get(key(42, 2)).is_some());
        assert_eq!(cache.bytes, half + half / 2);
        cache.insert(key(42, 3), Arc::from(vec![0; CHUNK_CACHE_MAX_BYTES + 1]));
        assert!(cache.get(key(42, 3)).is_none());
        assert_eq!(cache.bytes, half + half / 2);
    }

    #[test]
    fn cache_enforces_entry_cap_in_lru_order() {
        let mut cache = ChunkCache::default();
        for idx in 0..CHUNK_CACHE_MAX_ENTRIES {
            cache.insert(key(7, idx), Arc::from(vec![1; 16]));
        }
        assert_eq!(cache.entries.len(), CHUNK_CACHE_MAX_ENTRIES);
        assert!(cache.get(key(7, 0)).is_some());
        cache.insert(key(7, CHUNK_CACHE_MAX_ENTRIES), Arc::from(vec![1; 16]));
        assert_eq!(cache.entries.len(), CHUNK_CACHE_MAX_ENTRIES);
        assert!(cache.get(key(7, 1)).is_none());
        assert!(cache.get(key(7, 0)).is_some());
        assert!(cache.get(key(7, CHUNK_CACHE_MAX_ENTRIES)).is_some());
    }
}
