//! Admission, host `fs-verity` wrapping, and streaming reader for `ZSHRNG01`.

use std::{
    fs::File,
    ops::{ControlFlow, Deref},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use bytes::Bytes;
use sha2::{Digest, Sha256};
use zinder_core::{BlockHash, BlockHeight, BlockHeightRange, BlockId};
use zinder_proto::compat::lightwalletd::{EncodedBlock, EncodedBlockBatcher};
use zinder_segments::shielded::{
    ExpectedShieldedBlock,
    format::{
        FRAME_PREFIX_LEN, HEADER_LEN, ROW_INDEX_ENTRY_LEN, TRAILER_LEN, decode_frame_prefix,
        read_hash32, read_u32_be,
    },
    index::{ShieldedBlocksAccumulator, verify_index_digest},
    validate_shielded_block_wire,
};

use crate::{
    HeightOrder,
    canonical_store::settled_segments::file_container::{
        AdmittedSegmentContainer, BufferedSourceSpan, SegmentContainerOpenFlags,
        index_page_integrity, open_and_admit_file, open_and_admit_path, open_and_admit_source,
        read_range_or_latch, verify_opened_full_payload, verify_whole_segment_sha256,
    },
    positional_source::{
        ByteRange, MAX_RESIDENT_REVERIFY_PAYLOAD_BYTES, PositionalByteSource, ScanDropBehind,
        SegmentReadMode, SegmentSource,
    },
    settled_segment_metrics::{SettledSegmentIntegrity, SettledShieldedFrameCheckMetrics},
};

use super::{
    BoundedShieldedRangePlan, SettledShieldedSegmentError, ShieldedBatchReadRequest,
    ShieldedBoundedBatchReadRequest, ShieldedFetchedSlab, ShieldedIndexSlice,
    ShieldedPlanExecution, ShieldedProjectionSelection, ShieldedRangeByteBudget, ShieldedRangePlan,
    ShieldedReadScratch, ShieldedReadStep, ShieldedSegmentContainer, ShieldedSegmentIdentity,
    ShieldedSlabDecodeRequest, VerifiedShieldedIndexSlice,
};

/// Authenticated `(BlockId, previous_block_hash)` boundary pair from a shielded segment index.
pub(crate) type ShieldedBlockLink = (BlockId, BlockHash);

type BoundedBlocksWithLinks = (Vec<EncodedBlock>, (ShieldedBlockLink, ShieldedBlockLink));

#[derive(Clone, Copy)]
struct PlanWalkParams<'a> {
    order: HeightOrder,
    cancel: Option<&'a AtomicBool>,
    mode: SegmentReadMode,
}

/// Sums every step's planned slab payload length, returning `None` on overflow.
pub(crate) fn planned_payload_bytes(plan: &ShieldedRangePlan) -> Option<usize> {
    plan.steps()
        .iter()
        .filter_map(ShieldedReadStep::slab_byte_range)
        .try_fold(0_usize, |total, range| total.checked_add(range.len))
}

struct FetchedSlabBytes {
    bytes: Bytes,
    backing_bytes: usize,
}

fn read_bytes_with_mode<S: PositionalByteSource>(
    source: &SegmentSource<S>,
    offset: u64,
    len: usize,
    mode: SegmentReadMode,
) -> std::io::Result<Option<Bytes>> {
    match mode {
        SegmentReadMode::Waiting => source
            .read_vec_at(offset, len)
            .map(|vec| Some(Bytes::from(vec))),
        SegmentReadMode::ResidentOnly => Ok(source.try_read_resident_at(offset, len)),
    }
}

fn read_slab_with_mode<S: PositionalByteSource>(
    source: &SegmentSource<S>,
    range: ByteRange,
    mode: SegmentReadMode,
    latch: impl FnOnce(),
) -> std::io::Result<Option<FetchedSlabBytes>> {
    match mode {
        SegmentReadMode::Waiting => read_range_or_latch(source, range, latch).map(|vec| {
            let backing_bytes = vec.capacity();
            Some(FetchedSlabBytes {
                bytes: Bytes::from(vec),
                backing_bytes,
            })
        }),
        SegmentReadMode::ResidentOnly => Ok(source
            .try_read_resident_at(range.offset, range.len)
            .map(|bytes| {
                let backing_bytes = bytes.len();
                FetchedSlabBytes {
                    bytes,
                    backing_bytes,
                }
            })),
    }
}

fn read_index_with_mode<S: PositionalByteSource>(
    source: &SegmentSource<S>,
    range: ByteRange,
    mode: SegmentReadMode,
    latch: impl FnOnce(),
) -> std::io::Result<Option<Bytes>> {
    match mode {
        SegmentReadMode::Waiting => {
            read_range_or_latch(source, range, latch).map(|vec| Some(Bytes::from(vec)))
        }
        SegmentReadMode::ResidentOnly => Ok(source.try_read_resident_at(range.offset, range.len)),
    }
}

/// Admission options when opening a [`SettledShieldedSegmentReader`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SettledShieldedSegmentOpenOptions {
    /// Fail admission if Linux `fs-verity` is not active and verified on the file.
    pub require_fs_verity: bool,
    /// Verify every block payload digest, wire envelope, and whole-body SHA-256
    /// eagerly during open instead of deferring slab verification to read time.
    pub verify_full_payload: bool,
}

/// Host-bound settled shielded segment index retaining `fs-verity` metadata
/// around the portable [`zinder_segments::SettledShieldedSegmentIndex`].
pub struct SettledShieldedSegmentIndex {
    inner: zinder_segments::SettledShieldedSegmentIndex,
    fs_verity_sha256: Option<[u8; 32]>,
    kernel_verified: bool,
}

impl Deref for SettledShieldedSegmentIndex {
    type Target = zinder_segments::SettledShieldedSegmentIndex;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl SettledShieldedSegmentIndex {
    /// Authenticates and decodes a `ZSHRNG01` header, raw `80`-byte row index, and
    /// trailing `32`-byte SHA-256 trailer in `O(index)` without reading `Slab 0`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on malformed fields, `sha256` or
    /// `index_sha256` pin mismatch, or invalid row bounds/tiling.
    pub fn decode_index(
        header_bytes: &[u8; HEADER_LEN],
        index_and_trailer: &[u8],
        expected: &ShieldedSegmentIdentity,
        total_len: u64,
        kernel_verified: bool,
    ) -> Result<Self, SettledShieldedSegmentError> {
        let inner = zinder_segments::SettledShieldedSegmentIndex::decode_index_with_integrity(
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

    /// Returns the underlying portable [`zinder_segments::SettledShieldedSegmentIndex`].
    #[must_use]
    pub const fn as_portable(&self) -> &zinder_segments::SettledShieldedSegmentIndex {
        &self.inner
    }

    /// Returns whether admission relied on verified kernel `fs-verity` protection.
    #[must_use]
    pub const fn kernel_verified(&self) -> bool {
        self.kernel_verified
    }

    /// Sums every step's planned slab payload length, returning `None` on overflow.
    pub(crate) fn planned_payload_bytes(plan: &ShieldedRangePlan) -> Option<usize> {
        planned_payload_bytes(plan)
    }

    /// Returns the authenticated segment identity including any `fs-verity` pin.
    #[must_use]
    pub const fn identity(&self) -> ShieldedSegmentIdentity {
        ShieldedSegmentIdentity::from_portable(self.inner.identity(), self.fs_verity_sha256)
    }

    /// Returns the authenticated previous block hash declared before the segment's first block.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::PayloadIntegrity`] if invalid.
    pub fn first_previous_block_hash(&self) -> Result<BlockHash, SettledShieldedSegmentError> {
        self.inner.first_previous_block_hash().map_err(Into::into)
    }

    /// Returns the cached `(BlockId, previous_block_hash)` pair when `height`
    /// is the segment's first or last block, avoiding on-disk index reads.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] if `height` is out of bounds or
    /// previously failed validation.
    pub fn cached_endpoint_link(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ShieldedBlockLink>, SettledShieldedSegmentError> {
        self.inner.cached_endpoint_link(height).map_err(Into::into)
    }

    /// Returns the uncompressed canonical byte budget recorded in memory for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::HeightOutOfRange`] if out of range.
    pub fn native_bytes_at(&self, height: BlockHeight) -> Result<u32, SettledShieldedSegmentError> {
        self.inner.native_bytes_at(height).map_err(Into::into)
    }

    /// Returns the positional [`ByteRange`] needed to read `height`'s block hash.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] if out of bounds or invalid.
    pub fn block_hash_byte_range(
        &self,
        height: BlockHeight,
    ) -> Result<ByteRange, SettledShieldedSegmentError> {
        self.inner.block_hash_byte_range(height).map_err(Into::into)
    }

    /// Decodes `height`'s authenticated [`BlockHash`] from a positioned index slice.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on slice bounds or digest errors.
    pub fn decode_block_hash_from_slice(
        &self,
        height: BlockHeight,
        slice: ShieldedIndexSlice<'_>,
    ) -> Result<BlockHash, SettledShieldedSegmentError> {
        self.inner
            .decode_block_hash_from_slice(height, slice)
            .map_err(Into::into)
    }

    /// Authenticates raw `80`-byte row index bytes against `64`-row page digests.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on alignment or digest failure.
    pub fn authenticate_index_slice<'a>(
        &self,
        slice: ShieldedIndexSlice<'a>,
    ) -> Result<VerifiedShieldedIndexSlice<'a>, SettledShieldedSegmentError> {
        self.inner
            .authenticate_index_slice(slice)
            .map_err(Into::into)
    }

    /// Plans minimal contiguous `512 KiB` slab reads and isolated large-row reads
    /// across `range` for `selection`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on out-of-bounds heights, sticky
    /// invalid rows, or wide fees.
    pub fn plan_block_range(
        &self,
        range: BlockHeightRange,
        selection: ShieldedProjectionSelection,
    ) -> Result<ShieldedRangePlan, SettledShieldedSegmentError> {
        self.inner
            .plan_block_range(range, selection)
            .map_err(Into::into)
    }

    /// Plans a bounded prefix/suffix within `budget` across `range`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on bounds, sticky invalid rows,
    /// or wide fees.
    pub fn plan_bounded_block_range(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        budget: ShieldedRangeByteBudget,
        selection: ShieldedProjectionSelection,
    ) -> Result<Option<BoundedShieldedRangePlan>, SettledShieldedSegmentError> {
        self.inner
            .plan_bounded_block_range(range, order, budget, selection)
            .map_err(Into::into)
    }

    /// Verifies and decodes one [`ShieldedReadStep`] into [`EncodedBlock`] entries.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on integrity or framing mismatch.
    pub fn verify_and_decode_slab(
        &self,
        step: &ShieldedReadStep,
        fetched: ShieldedFetchedSlab<'_>,
        selection: ShieldedProjectionSelection,
        order: HeightOrder,
    ) -> Result<Vec<EncodedBlock>, SettledShieldedSegmentError> {
        self.inner
            .verify_and_decode_slab(step, fetched, selection, order)
            .map_err(Into::into)
    }

    /// Verifies and streams one [`ShieldedReadStep`] into `batcher`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on integrity or framing mismatch.
    pub fn verify_and_decode_slab_into_batcher(
        &self,
        request: ShieldedSlabDecodeRequest<'_>,
        scratch: &mut ShieldedReadScratch,
        batcher: &mut EncodedBlockBatcher,
    ) -> Result<(), SettledShieldedSegmentError> {
        self.inner
            .verify_and_decode_slab_into_batcher(request, scratch, batcher)
            .map_err(Into::into)
    }
}

/// Authenticated streaming reader for one settled `ZSHRNG01` segment backed by
/// a [`PositionalByteSource`] (default [`File`]).
pub struct SettledShieldedSegmentReader<S = File> {
    source: SegmentSource<S>,
    index: SettledShieldedSegmentIndex,
}

impl SettledShieldedSegmentReader<File> {
    /// Opens and authenticates a regular `ZSHRNG01` segment file against `expected`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on open I/O failure, `fs-verity`
    /// mismatch/absence when required, or header/`index_sha256` verification failure.
    pub fn open(
        path: &Path,
        expected: &ShieldedSegmentIdentity,
        options: SettledShieldedSegmentOpenOptions,
    ) -> Result<Self, SettledShieldedSegmentError> {
        let admitted = open_and_admit_path::<ShieldedSegmentContainer>(
            path,
            expected,
            container_open_flags(options),
        )?;
        Self::from_admitted(admitted, expected, options)
    }

    /// Authenticates an already-opened regular `ZSHRNG01` segment file against `expected`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on non-regular files, `fs-verity`
    /// mismatch/absence when required, or header/`index_sha256` verification failure.
    pub fn open_file(
        file: File,
        expected: &ShieldedSegmentIdentity,
        options: SettledShieldedSegmentOpenOptions,
    ) -> Result<Self, SettledShieldedSegmentError> {
        Self::open_file_with_scan_policy(file, expected, options, false)
    }

    pub(crate) fn open_file_with_scan_policy(
        file: File,
        expected: &ShieldedSegmentIdentity,
        options: SettledShieldedSegmentOpenOptions,
        constrained: bool,
    ) -> Result<Self, SettledShieldedSegmentError> {
        let admitted = open_and_admit_file::<ShieldedSegmentContainer>(
            file,
            expected,
            container_open_flags(options),
            constrained,
        )?;
        Self::from_admitted(admitted, expected, options)
    }
}

impl<S: PositionalByteSource> SettledShieldedSegmentReader<S> {
    /// Opens and authenticates any [`PositionalByteSource`] against `expected`
    /// in `O(index)` (or full-payload mode when `options.verify_full_payload` is set).
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::FsVerityRequired`] if `require_fs_verity`
    /// is requested on a generic source, or any header/`index_sha256`/payload failure.
    pub fn open_source(
        source: S,
        expected: &ShieldedSegmentIdentity,
        options: SettledShieldedSegmentOpenOptions,
    ) -> Result<Self, SettledShieldedSegmentError> {
        let admitted = open_and_admit_source::<ShieldedSegmentContainer, S>(
            source,
            expected,
            container_open_flags(options),
        )?;
        Self::from_admitted(admitted, expected, options)
    }

    #[cfg(test)]
    pub(super) fn open_externally_authenticated_source_for_test(
        source: S,
        expected: &ShieldedSegmentIdentity,
    ) -> Result<Self, SettledShieldedSegmentError> {
        let mut admitted = open_and_admit_source::<ShieldedSegmentContainer, S>(
            source,
            expected,
            SegmentContainerOpenFlags::default(),
        )?;
        admitted.kernel_verified = true;
        Self::from_admitted(
            admitted,
            expected,
            SettledShieldedSegmentOpenOptions::default(),
        )
    }

    pub(crate) fn index_heap_bytes(&self) -> usize {
        self.index.heap_metadata_bytes()
    }

    /// Skips the payload digest on each row's first read when the kernel
    /// verifies this file with `fs-verity`.
    ///
    /// Call this only for the exact file, by pinned entry and file stamp,
    /// whose payloads an admission checked against this index: in this
    /// process, or as the primary's verification record lists it.
    pub(crate) fn admit_payloads(&mut self) {
        if self.kernel_verified() {
            self.index.inner.admit_payloads();
        }
    }

    /// Marks this reader as backed by a deferred payload scan so unvalidated
    /// rows do not skip slab reads on nullifiers-only requests.
    pub(crate) fn defer_payload_verification(&mut self) {
        self.index.inner.defer_payload_verification();
    }

    /// Times this reader's payload-digest and wire checks in
    /// `zinder_store_settled_segment_frame_check_duration_seconds`.
    pub(crate) fn time_frame_checks(&mut self) {
        let integrity = SettledSegmentIntegrity::from_kernel_verified(self.kernel_verified());
        self.index
            .inner
            .set_frame_check_timer(Arc::new(SettledShieldedFrameCheckMetrics::new(integrity)));
    }

    fn from_admitted(
        admitted: AdmittedSegmentContainer<S>,
        expected: &ShieldedSegmentIdentity,
        options: SettledShieldedSegmentOpenOptions,
    ) -> Result<Self, SettledShieldedSegmentError> {
        let AdmittedSegmentContainer {
            source,
            header_bytes,
            index_and_trailer,
            total_len,
            kernel_verified,
        } = admitted;
        let index = SettledShieldedSegmentIndex::decode_index(
            &header_bytes,
            &index_and_trailer,
            expected,
            total_len,
            kernel_verified,
        )?;
        let reader = Self { source, index };
        if options.verify_full_payload {
            reader.verify_full_payload_with_raw(&header_bytes, &index_and_trailer, &mut |_| {
                ControlFlow::Continue(())
            })?;
        }
        Ok(reader)
    }

    /// Streams the complete segment (`header || Slab 0 || index`) and verifies
    /// whole-body `SHA-256`, every block's `payload_sha256`, and wire envelope
    /// consistency, marking verified rows valid and latching invalid state on mismatch.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on I/O failure or any body/wire mismatch.
    pub fn verify_full_payload(&self) -> Result<(), SettledShieldedSegmentError> {
        self.verify_full_payload_paced(&mut |_| ControlFlow::Continue(()))
    }

    /// Like [`Self::verify_full_payload`], calling `pace` with the length of
    /// each verified frame. Breaking cancels the scan before it can admit the file.
    pub(crate) fn verify_full_payload_paced(
        &self,
        pace: &mut dyn FnMut(u64) -> ControlFlow<()>,
    ) -> Result<(), SettledShieldedSegmentError> {
        let (header_bytes, index_and_trailer) = verify_opened_full_payload::<
            ShieldedSegmentContainer,
            S,
        >(&self.source, &self.index.identity())?;
        self.verify_full_payload_with_raw(&header_bytes, &index_and_trailer, pace)
    }

    fn one_pass_drop_behind(&self) -> Option<ScanDropBehind<'_, S>> {
        self.source.one_pass_drop_behind()
    }

    fn verify_full_payload_with_raw(
        &self,
        header_bytes: &[u8; HEADER_LEN],
        index_and_trailer: &[u8],
        pace: &mut dyn FnMut(u64) -> ControlFlow<()>,
    ) -> Result<(), SettledShieldedSegmentError> {
        let raw_index_len = self.index.block_count() * ROW_INDEX_ENTRY_LEN;
        if index_and_trailer.len() != raw_index_len + TRAILER_LEN {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "shielded index and trailer slice length disagrees with header".to_owned(),
            ));
        }
        let expected_id = self.index.identity();
        let (raw_index, trailer) = index_and_trailer.split_at(raw_index_len);
        if trailer != expected_id.sha256 {
            return Err(SettledShieldedSegmentError::PayloadIntegrity(
                "shielded segment trailer SHA-256 mismatch".to_owned(),
            ));
        }
        verify_index_digest(header_bytes, raw_index, trailer, &expected_id.index_sha256)?;

        let mut whole_digest = Sha256::new();
        whole_digest.update(*header_bytes);
        let mut drop_behind = self.one_pass_drop_behind();
        verify_all_slab_frames(
            &self.source,
            &self.index,
            raw_index,
            &mut whole_digest,
            |frame| {
                if let Some(scan) = &mut drop_behind {
                    scan.consumed(frame);
                }
                pace(frame.len as u64)
            },
        )?;
        whole_digest.update(raw_index);
        verify_whole_segment_sha256(
            whole_digest,
            trailer,
            &expected_id.sha256,
            "portable shielded segment length or SHA-256 mismatch",
        )
    }

    /// Returns a reference to the compact in-memory index and sans-I/O planner.
    #[must_use]
    pub const fn index(&self) -> &SettledShieldedSegmentIndex {
        &self.index
    }

    /// Returns whether admission proved kernel `fs-verity` protection.
    #[must_use]
    pub const fn kernel_verified(&self) -> bool {
        self.index.kernel_verified()
    }

    /// Returns the authenticated segment identity.
    #[must_use]
    pub const fn identity(&self) -> ShieldedSegmentIdentity {
        self.index.identity()
    }

    /// Returns the number of blocks stored in this segment.
    #[must_use]
    pub const fn block_count(&self) -> usize {
        self.index.inner.block_count()
    }

    /// Returns the heap bytes retained by the in-memory index metadata.
    #[must_use]
    pub fn heap_metadata_bytes(&self) -> usize {
        self.index.heap_metadata_bytes()
    }

    /// Returns the authenticated previous block hash declared before the segment's first block.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::PayloadIntegrity`] if the stored
    /// header hash is not a valid internal block hash.
    pub fn first_previous_block_hash(&self) -> Result<BlockHash, SettledShieldedSegmentError> {
        self.index.first_previous_block_hash()
    }

    /// Returns the authenticated block hash recorded in the row index for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] if `height` is outside the segment
    /// or the row failed validation.
    pub fn block_hash_at(
        &self,
        height: BlockHeight,
    ) -> Result<BlockHash, SettledShieldedSegmentError> {
        let byte_range = self.index.block_hash_byte_range(height)?;
        let bytes = self.source.read_vec_at(byte_range.offset, byte_range.len)?;
        self.index.decode_block_hash_from_slice(
            height,
            ShieldedIndexSlice::new(byte_range.offset, &bytes),
        )
    }

    /// Returns the authenticated `(BlockId, previous_block_hash)` pair at `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] if `height` is outside the segment
    /// or a required index entry failed validation.
    pub fn block_link_at(
        &self,
        height: BlockHeight,
    ) -> Result<(BlockId, BlockHash), SettledShieldedSegmentError> {
        self.block_link_at_with_mode(height, SegmentReadMode::Waiting)?
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat(
                    "waiting block link read unexpectedly returned None".to_owned(),
                )
            })
    }

    pub(crate) fn block_link_at_with_mode(
        &self,
        height: BlockHeight,
        mode: SegmentReadMode,
    ) -> Result<Option<ShieldedBlockLink>, SettledShieldedSegmentError> {
        if let Some(link) = self.index.cached_endpoint_link(height)? {
            return Ok(Some(link));
        }
        let prev_height = BlockHeight::new(height.value().saturating_sub(1));
        let Some(hashes) = self.block_hashes_coalesced_with_mode(&[prev_height, height], mode)?
        else {
            return Ok(None);
        };
        let mut iter = hashes.into_iter();
        let previous_block_hash = iter.next().ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat("missing previous block hash".to_owned())
        })?;
        let block_hash = iter.next().ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat("missing block hash".to_owned())
        })?;
        Ok(Some((
            BlockId::new(height, block_hash),
            previous_block_hash,
        )))
    }

    /// Returns the authenticated `(BlockId, previous_block_hash)` pairs for both
    /// `low` and `high` (`low <= high`), serving segment endpoints from memory,
    /// deduplicating shared index pages in portable mode, and coalescing
    /// adjacent index entries in externally authenticated mode without
    /// spanning gaps between distant endpoints.
    #[cfg(test)]
    pub(crate) fn block_link_pair(
        &self,
        low: BlockHeight,
        high: BlockHeight,
    ) -> Result<(ShieldedBlockLink, ShieldedBlockLink), SettledShieldedSegmentError> {
        if low > high {
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "boundary link pair requires low <= high".to_owned(),
            ));
        }
        if low == high {
            let link = self.block_link_at(low)?;
            return Ok((link, link));
        }
        match (
            self.index.cached_endpoint_link(low)?,
            self.index.cached_endpoint_link(high)?,
        ) {
            (Some(low_link), Some(high_link)) => return Ok((low_link, high_link)),
            (Some(low_link), None) => return Ok((low_link, self.block_link_at(high)?)),
            (None, Some(high_link)) => return Ok((self.block_link_at(low)?, high_link)),
            (None, None) => {}
        }
        let start_height = self.index.identity().start_height;
        let need_low_prev = low > start_height;
        let high_prev = BlockHeight::new(high.value() - 1);
        let mut heights = Vec::with_capacity(4);
        if need_low_prev {
            heights.push(BlockHeight::new(low.value() - 1));
        }
        heights.push(low);
        if high_prev > low {
            heights.push(high_prev);
        }
        heights.push(high);

        let mut hashes = self
            .block_hashes_coalesced_with_mode(&heights, SegmentReadMode::Waiting)?
            .ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat(
                    "waiting block hash read unexpectedly returned None".to_owned(),
                )
            })?
            .into_iter();
        let mut next_hash = || {
            hashes.next().ok_or_else(|| {
                SettledShieldedSegmentError::InvalidFormat(
                    "missing coalesced boundary block hash".to_owned(),
                )
            })
        };
        let low_prev = if need_low_prev {
            next_hash()?
        } else {
            self.first_previous_block_hash()?
        };
        let low_hash = next_hash()?;
        let high_prev_hash = if high_prev > low {
            next_hash()?
        } else {
            low_hash
        };
        let high_hash = next_hash()?;
        Ok((
            (BlockId::new(low, low_hash), low_prev),
            (BlockId::new(high, high_hash), high_prev_hash),
        ))
    }

    fn block_hashes_coalesced_with_mode(
        &self,
        heights: &[BlockHeight],
        mode: SegmentReadMode,
    ) -> Result<Option<Vec<BlockHash>>, SettledShieldedSegmentError> {
        let mut resolved = Vec::with_capacity(heights.len());
        for &height in heights {
            resolved.push((height, self.index.block_hash_byte_range(height)?));
        }
        if self.index.as_portable().externally_authenticated() {
            self.read_external_block_hashes_coalesced_with_mode(&resolved, mode)
        } else {
            self.read_portable_block_hashes_coalesced_with_mode(&resolved, mode)
        }
    }

    fn read_portable_block_hashes_coalesced_with_mode(
        &self,
        resolved: &[(BlockHeight, ByteRange)],
        mode: SegmentReadMode,
    ) -> Result<Option<Vec<BlockHash>>, SettledShieldedSegmentError> {
        let mut out = Vec::with_capacity(resolved.len());
        let mut idx = 0;
        while idx < resolved.len() {
            let page_range = resolved[idx].1;
            let mut end = idx + 1;
            while end < resolved.len() && resolved[end].1 == page_range {
                end += 1;
            }
            let Some(bytes) =
                read_bytes_with_mode(&self.source, page_range.offset, page_range.len, mode)?
            else {
                return Ok(None);
            };
            let verified = self
                .index
                .authenticate_index_slice(ShieldedIndexSlice::new(page_range.offset, &bytes))?;
            for &(height, _) in &resolved[idx..end] {
                out.push(
                    self.index
                        .as_portable()
                        .decode_block_hash_from_verified_slice(height, verified)?,
                );
            }
            idx = end;
        }
        Ok(Some(out))
    }

    fn read_external_block_hashes_coalesced_with_mode(
        &self,
        resolved: &[(BlockHeight, ByteRange)],
        mode: SegmentReadMode,
    ) -> Result<Option<Vec<BlockHash>>, SettledShieldedSegmentError> {
        let mut out = Vec::with_capacity(resolved.len());
        let mut idx = 0;
        while idx < resolved.len() {
            let start_offset = resolved[idx].1.offset;
            let mut end = idx + 1;
            while end < resolved.len()
                && resolved[end].0.value() == resolved[end - 1].0.value().saturating_add(1)
            {
                end += 1;
            }
            let last_range = resolved[end - 1].1;
            let span_end = last_range
                .offset
                .checked_add(last_range.len as u64)
                .ok_or_else(|| {
                    SettledShieldedSegmentError::InvalidFormat("index span overflow".to_owned())
                })?;
            let span_len = usize::try_from(span_end - start_offset).map_err(|_| {
                SettledShieldedSegmentError::InvalidFormat(
                    "index span length exceeds usize".to_owned(),
                )
            })?;
            let Some(bytes) = read_bytes_with_mode(&self.source, start_offset, span_len, mode)?
            else {
                return Ok(None);
            };
            let slice = ShieldedIndexSlice::new(start_offset, &bytes);
            for &(height, _) in &resolved[idx..end] {
                out.push(self.index.decode_block_hash_from_slice(height, slice)?);
            }
            idx = end;
        }
        Ok(Some(out))
    }

    pub(crate) fn read_all_block_hashes(
        &self,
    ) -> Result<Vec<BlockHash>, SettledShieldedSegmentError> {
        self.index.ensure_all_rows_valid()?;
        let row_count = self.index.block_count();
        let byte_len = row_count.checked_mul(ROW_INDEX_ENTRY_LEN).ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat("shielded index size overflow".to_owned())
        })?;
        let raw_index = read_range_or_latch(
            &self.source,
            ByteRange::new(self.index.index_offset(), byte_len),
            || self.index.mark_all_rows_invalid(),
        )?;
        let verified = self
            .index
            .authenticate_index_slice(ShieldedIndexSlice::new(
                self.index.index_offset(),
                &raw_index,
            ))?;
        let mut hashes = Vec::with_capacity(row_count);
        for row_idx in 0..row_count {
            let wire = verified
                .block_hash_wire(row_idx)
                .inspect_err(|_| self.index.mark_row_invalid(row_idx))?;
            let hash = zinder_core::wire::decode_internal_block_hash(&wire)
                .map_err(|err| {
                    SettledShieldedSegmentError::PayloadIntegrity(format!(
                        "invalid row.block_hash: {err}"
                    ))
                })
                .inspect_err(|_| self.index.mark_row_invalid(row_idx))?;
            hashes.push(hash);
        }
        Ok(hashes)
    }

    /// Returns the uncompressed canonical byte budget recorded for `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError::HeightOutOfRange`] if `height` is
    /// outside this segment.
    pub fn native_bytes_at(&self, height: BlockHeight) -> Result<u32, SettledShieldedSegmentError> {
        self.index.native_bytes_at(height)
    }

    /// Starts fetching the index slice and slab that a `projection` read of
    /// `height` needs, without waiting for either.
    ///
    /// A height the read would refuse is ignored here; the read reports it.
    pub(crate) fn prefetch_block(
        &self,
        height: BlockHeight,
        projection: ShieldedProjectionSelection,
    ) {
        let Ok(plan) = self
            .index
            .plan_block_range(BlockHeightRange::inclusive(height, height), projection)
        else {
            return;
        };
        if let Some(index_range) = plan.needed_index_byte_range() {
            self.source.prefetch(index_range);
        }
        for slab_range in plan
            .steps()
            .iter()
            .filter_map(ShieldedReadStep::slab_byte_range)
        {
            self.source.prefetch(slab_range);
        }
    }

    /// Reads the default shielded `CompactBlock` frames across `range`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on height, I/O, wire-fee, or
    /// integrity errors.
    pub fn read_default_range(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
    ) -> Result<Vec<EncodedBlock>, SettledShieldedSegmentError> {
        self.read_projected_range(range, order, ShieldedProjectionSelection::DEFAULT_SHIELDED)
    }

    /// Reads the default shielded `CompactBlock` frames across `range` for canonical
    /// artifact reconstruction alongside `ZSTSUP01`, allowing rows marked with
    /// wide fees above `u32::MAX` (whose `Slab 0` fee is zeroed).
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on height, I/O, or integrity errors.
    pub fn read_default_range_for_reconstruction(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
    ) -> Result<Vec<EncodedBlock>, SettledShieldedSegmentError> {
        self.read_projected_range_inner(
            range,
            order,
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
            false,
        )
    }

    /// Reads and projects `CompactBlock` frames across `range` for `selection`.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on height, I/O, wire-fee, or
    /// integrity errors.
    pub fn read_projected_range(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        selection: ShieldedProjectionSelection,
    ) -> Result<Vec<EncodedBlock>, SettledShieldedSegmentError> {
        self.read_projected_range_inner(range, order, selection, true)
    }

    fn read_projected_range_inner(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        selection: ShieldedProjectionSelection,
        enforce_wire_fee_limit: bool,
    ) -> Result<Vec<EncodedBlock>, SettledShieldedSegmentError> {
        let plan = self.index.plan_block_range_with_wire_fee_check(
            range,
            selection,
            enforce_wire_fee_limit,
        )?;
        let mut scratch = ShieldedReadScratch::default();
        self.collect_blocks_for_plan(
            &plan,
            plan.block_count(),
            ShieldedPlanExecution {
                order,
                selection,
                cancel: None,
            },
            &mut scratch,
        )
    }

    /// Streams projected `CompactBlock` wire payloads across `request.range` directly
    /// into `batcher`, coalescing short messages into `8 KiB` opening and `32 KiB`
    /// subsequent [`EncodedBlockFrame`] batches and emitting isolated `>= 32 KiB`
    /// passthrough blocks zero-copy.
    ///
    /// [`EncodedBlockFrame`]: zinder_proto::compat::lightwalletd::EncodedBlockFrame
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on height, I/O, wire-fee, or
    /// integrity errors.
    pub fn append_projected_frames(
        &self,
        request: ShieldedBatchReadRequest,
        scratch: &mut ShieldedReadScratch,
        batcher: &mut EncodedBlockBatcher,
    ) -> Result<(), SettledShieldedSegmentError> {
        let plan = self.index.plan_block_range_with_wire_fee_check(
            request.range,
            request.selection,
            request.enforce_wire_fee_limit,
        )?;
        self.stream_plan_into_batcher(
            &plan,
            ShieldedPlanExecution {
                order: request.order,
                selection: request.selection,
                cancel: None,
            },
            scratch,
            batcher,
        )
    }

    /// Streams a bounded prefix (or suffix) within `request.budget` directly into
    /// `batcher`, returning `None` if no complete block fits the budget.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on height, I/O, wire-fee, or
    /// integrity errors.
    pub fn append_bounded_projected_frames(
        &self,
        request: ShieldedBoundedBatchReadRequest,
        scratch: &mut ShieldedReadScratch,
        batcher: &mut EncodedBlockBatcher,
    ) -> Result<Option<BoundedShieldedRangePlan>, SettledShieldedSegmentError> {
        let Some(bounded) = self.index.plan_bounded_block_range(
            request.range,
            request.order,
            request.budget,
            request.selection,
        )?
        else {
            return Ok(None);
        };
        self.stream_plan_into_batcher(
            &bounded.plan,
            ShieldedPlanExecution {
                order: request.order,
                selection: request.selection,
                cancel: None,
            },
            scratch,
            batcher,
        )?;
        Ok(Some(bounded))
    }

    /// Reads encoded wire blocks for a precomputed `plan` with scratch reuse and
    /// cooperative cancellation polling between read steps.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on I/O, integrity, or cancellation.
    pub fn read_bounded_projected_blocks_for_plan(
        &self,
        plan: &BoundedShieldedRangePlan,
        execution: ShieldedPlanExecution<'_>,
        scratch: &mut ShieldedReadScratch,
    ) -> Result<Vec<EncodedBlock>, SettledShieldedSegmentError> {
        self.collect_blocks_for_plan(&plan.plan, plan.kept_blocks, execution, scratch)
    }

    /// Reads encoded wire blocks for a precomputed `plan` and extracts the
    /// authenticated `(low_link, high_link)` boundary pairs from cached segment
    /// endpoints or the already-fetched slab bytes without extra index `pread`s.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on I/O, integrity, or cancellation.
    pub(crate) fn read_bounded_projected_blocks_for_plan_with_links(
        &self,
        plan: &BoundedShieldedRangePlan,
        execution: ShieldedPlanExecution<'_>,
        scratch: &mut ShieldedReadScratch,
    ) -> Result<
        (Vec<EncodedBlock>, (ShieldedBlockLink, ShieldedBlockLink)),
        SettledShieldedSegmentError,
    > {
        self.read_bounded_projected_blocks_for_plan_with_links_mode(
            plan,
            (execution, SegmentReadMode::Waiting),
            scratch,
        )?
        .ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat(
                "waiting bounded block read unexpectedly returned None".to_owned(),
            )
        })
    }

    pub(crate) fn read_bounded_projected_blocks_for_plan_with_links_mode(
        &self,
        plan: &BoundedShieldedRangePlan,
        (execution, mode): (ShieldedPlanExecution<'_>, SegmentReadMode),
        scratch: &mut ShieldedReadScratch,
    ) -> Result<Option<BoundedBlocksWithLinks>, SettledShieldedSegmentError> {
        let mut tracker = BoundaryLinkTracker::new(&self.index, plan)?;
        let mut accumulator = ShieldedBlocksAccumulator::with_capacity(plan.kept_blocks);
        let completed = self.walk_plan_steps(
            &plan.plan,
            PlanWalkParams {
                order: execution.order,
                cancel: execution.cancel,
                mode,
            },
            |step, verified_index, slab| {
                let (shared_slab, backing_bytes) = slab.map_or((None, 0), |fetched| {
                    (Some(fetched.bytes), fetched.backing_bytes)
                });
                self.index
                    .as_portable()
                    .verify_and_decode_shared_slab_into_blocks(
                        ShieldedSlabDecodeRequest {
                            step,
                            fetched: ShieldedFetchedSlab::from_shared(
                                shared_slab.clone(),
                                verified_index,
                            ),
                            selection: execution.selection,
                            order: execution.order,
                        },
                        backing_bytes,
                        scratch,
                        &mut accumulator,
                    )?;
                tracker.observe_verified_step(
                    &self.index,
                    step,
                    shared_slab.as_deref(),
                    verified_index,
                )?;
                Ok(())
            },
        )?;
        if !completed {
            return Ok(None);
        }
        let blocks = accumulator.finish()?;
        let links = tracker.finish()?;
        Ok(Some((blocks, links)))
    }

    /// Appends projected wire frames for a precomputed `plan` directly into
    /// `batcher`, polling cooperative cancellation between read steps.
    ///
    /// # Errors
    ///
    /// Returns [`SettledShieldedSegmentError`] on I/O, integrity, or cancellation.
    pub fn append_bounded_projected_frames_for_plan(
        &self,
        plan: &BoundedShieldedRangePlan,
        execution: ShieldedPlanExecution<'_>,
        scratch: &mut ShieldedReadScratch,
        batcher: &mut EncodedBlockBatcher,
    ) -> Result<(), SettledShieldedSegmentError> {
        self.stream_plan_into_batcher(&plan.plan, execution, scratch, batcher)
    }

    pub(crate) fn append_bounded_projected_frames_for_plan_with_links_mode(
        &self,
        plan: &BoundedShieldedRangePlan,
        (execution, mode): (ShieldedPlanExecution<'_>, SegmentReadMode),
        scratch: &mut ShieldedReadScratch,
        batcher: &mut EncodedBlockBatcher,
    ) -> Result<Option<(ShieldedBlockLink, ShieldedBlockLink)>, SettledShieldedSegmentError> {
        let mut tracker = BoundaryLinkTracker::new(&self.index, plan)?;
        let completed = self.walk_plan_steps(
            &plan.plan,
            PlanWalkParams {
                order: execution.order,
                cancel: execution.cancel,
                mode,
            },
            |step, verified_index, slab| {
                let (shared_slab, backing_bytes) = slab.map_or((None, 0), |fetched| {
                    (Some(fetched.bytes), fetched.backing_bytes)
                });
                self.index
                    .as_portable()
                    .verify_and_decode_shared_slab_into_batcher(
                        ShieldedSlabDecodeRequest {
                            step,
                            fetched: ShieldedFetchedSlab::from_shared(
                                shared_slab.clone(),
                                verified_index,
                            ),
                            selection: execution.selection,
                            order: execution.order,
                        },
                        backing_bytes,
                        scratch,
                        batcher,
                    )?;
                tracker.observe_verified_step(
                    &self.index,
                    step,
                    shared_slab.as_deref(),
                    verified_index,
                )?;
                Ok(())
            },
        )?;
        if !completed {
            return Ok(None);
        }
        tracker.finish().map(Some)
    }

    fn collect_blocks_for_plan(
        &self,
        plan: &ShieldedRangePlan,
        capacity: usize,
        execution: ShieldedPlanExecution<'_>,
        scratch: &mut ShieldedReadScratch,
    ) -> Result<Vec<EncodedBlock>, SettledShieldedSegmentError> {
        let mut accumulator = ShieldedBlocksAccumulator::with_capacity(capacity);
        let _ = self.walk_plan_steps(
            plan,
            PlanWalkParams {
                order: execution.order,
                cancel: execution.cancel,
                mode: SegmentReadMode::Waiting,
            },
            |step, verified_index, slab| {
                let (shared_slab, backing_bytes) = slab.map_or((None, 0), |fetched| {
                    (Some(fetched.bytes), fetched.backing_bytes)
                });
                self.index
                    .as_portable()
                    .verify_and_decode_shared_slab_into_blocks(
                        ShieldedSlabDecodeRequest {
                            step,
                            fetched: ShieldedFetchedSlab::from_shared(shared_slab, verified_index),
                            selection: execution.selection,
                            order: execution.order,
                        },
                        backing_bytes,
                        scratch,
                        &mut accumulator,
                    )?;
                Ok(())
            },
        )?;
        accumulator.finish().map_err(Into::into)
    }

    fn stream_plan_into_batcher(
        &self,
        plan: &ShieldedRangePlan,
        execution: ShieldedPlanExecution<'_>,
        scratch: &mut ShieldedReadScratch,
        batcher: &mut EncodedBlockBatcher,
    ) -> Result<(), SettledShieldedSegmentError> {
        let _ = self.walk_plan_steps(
            plan,
            PlanWalkParams {
                order: execution.order,
                cancel: execution.cancel,
                mode: SegmentReadMode::Waiting,
            },
            |step, verified_index, slab| {
                let (shared_slab, backing_bytes) = slab.map_or((None, 0), |fetched| {
                    (Some(fetched.bytes), fetched.backing_bytes)
                });
                self.index
                    .as_portable()
                    .verify_and_decode_shared_slab_into_batcher(
                        ShieldedSlabDecodeRequest {
                            step,
                            fetched: ShieldedFetchedSlab::from_shared(shared_slab, verified_index),
                            selection: execution.selection,
                            order: execution.order,
                        },
                        backing_bytes,
                        scratch,
                        batcher,
                    )?;
                Ok(())
            },
        )?;
        Ok(())
    }

    fn walk_plan_steps(
        &self,
        plan: &ShieldedRangePlan,
        params: PlanWalkParams<'_>,
        mut on_step: impl FnMut(
            &ShieldedReadStep,
            Option<VerifiedShieldedIndexSlice<'_>>,
            Option<FetchedSlabBytes>,
        ) -> Result<(), SettledShieldedSegmentError>,
    ) -> Result<bool, SettledShieldedSegmentError> {
        if params
            .cancel
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
        {
            return Err(SettledShieldedSegmentError::Cancelled);
        }
        if params.mode == SegmentReadMode::ResidentOnly
            && !self.kernel_verified()
            && planned_payload_bytes(plan)
                .is_none_or(|bytes| bytes > MAX_RESIDENT_REVERIFY_PAYLOAD_BYTES)
        {
            return Ok(false);
        }
        let needed_range = plan.needed_index_byte_range();
        let fetched_index = match needed_range {
            Some(byte_range) => {
                let Some(bytes) =
                    read_index_with_mode(&self.source, byte_range, params.mode, || {
                        self.index.mark_plan_invalid(plan);
                    })?
                else {
                    return Ok(false);
                };
                Some(bytes)
            }
            None => None,
        };
        let verified_index = match (needed_range, fetched_index.as_deref()) {
            (Some(byte_range), Some(bytes)) => Some(
                self.index
                    .authenticate_index_slice(ShieldedIndexSlice::new(byte_range.offset, bytes))?,
            ),
            _ => None,
        };
        let mut steps = plan.steps().iter();
        while let Some(step) = match params.order {
            HeightOrder::Ascending => steps.next(),
            HeightOrder::Descending => steps.next_back(),
        } {
            if params
                .cancel
                .is_some_and(|flag| flag.load(Ordering::Relaxed))
            {
                return Err(SettledShieldedSegmentError::Cancelled);
            }
            let slab_bytes = match step.slab_byte_range() {
                Some(byte_range) => {
                    let Some(bytes) =
                        read_slab_with_mode(&self.source, byte_range, params.mode, || {
                            self.index.mark_step_invalid(step);
                        })?
                    else {
                        return Ok(false);
                    };
                    Some(bytes)
                }
                None => None,
            };
            on_step(step, verified_index, slab_bytes)?;
        }
        Ok(true)
    }
}

fn verify_all_slab_frames<S: PositionalByteSource>(
    source: &SegmentSource<S>,
    index: &SettledShieldedSegmentIndex,
    raw_index: &[u8],
    whole_digest: &mut Sha256,
    mut consumed: impl FnMut(ByteRange) -> ControlFlow<()>,
) -> Result<(), SettledShieldedSegmentError> {
    let mut reader =
        BufferedSourceSpan::new(source, index.slab_offset(), u64::from(index.slab_len()));
    let mut payload_buf = Vec::new();
    let mut prev_hash_wire = *index.first_prev_hash_wire();
    for idx in 0..index.block_count() {
        let entry_start = idx * ROW_INDEX_ENTRY_LEN;
        let entry_raw = &raw_index[entry_start..entry_start + ROW_INDEX_ENTRY_LEN];
        let mut prefix = [0_u8; FRAME_PREFIX_LEN];
        reader.read_exact::<SettledShieldedSegmentError>(&mut prefix)?;
        whole_digest.update(prefix);
        let payload_len = decode_frame_prefix(&prefix)?;
        let (rel_offset, expected_frame_len) = index.row_frame_span(idx)?;
        let frame_len = FRAME_PREFIX_LEN + payload_len;
        if u32::try_from(frame_len).ok() != Some(expected_frame_len) {
            index.mark_row_invalid(idx);
            return Err(SettledShieldedSegmentError::InvalidFormat(
                "streamed slab frame length disagrees with row index".to_owned(),
            ));
        }
        payload_buf.resize(payload_len, 0);
        reader.read_exact::<SettledShieldedSegmentError>(&mut payload_buf)?;
        whole_digest.update(&payload_buf);
        let payload_sha: [u8; 32] = Sha256::digest(&payload_buf).into();
        let expected_sha = read_hash32(&entry_raw[32..64])?;
        if payload_sha != expected_sha {
            index.mark_row_invalid(idx);
            return Err(SettledShieldedSegmentError::PayloadIntegrity(
                "streamed slab frame disagrees with row index".to_owned(),
            ));
        }
        let block_hash_wire = read_hash32(&entry_raw[..32])?;
        let block_time = read_u32_be(&entry_raw[64..68])?;
        let height = index.height_at(idx)?;
        let pool_presence = index.row_pool_presence(idx)?;
        if let Err(err) = validate_shielded_block_wire(
            &payload_buf,
            ExpectedShieldedBlock {
                height,
                block_hash_wire: &block_hash_wire,
                prev_hash_wire: &prev_hash_wire,
                block_time,
                pool_presence,
            },
        ) {
            index.mark_row_invalid(idx);
            return Err(err.into());
        }
        index.mark_row_valid(idx);
        let frame = ByteRange::new(index.slab_offset() + u64::from(rel_offset), frame_len);
        if consumed(frame).is_break() {
            return Err(SettledShieldedSegmentError::Cancelled);
        }
        prev_hash_wire = block_hash_wire;
    }
    if reader.unfetched_len() != 0 {
        return Err(SettledShieldedSegmentError::InvalidFormat(
            "streamed slab bytes do not fill header slab length".to_owned(),
        ));
    }
    Ok(())
}

const fn container_open_flags(
    options: SettledShieldedSegmentOpenOptions,
) -> SegmentContainerOpenFlags {
    SegmentContainerOpenFlags {
        require_fs_verity: options.require_fs_verity,
    }
}

struct BoundaryLinkTracker {
    low_row: usize,
    high_row: usize,
    low_link: Option<ShieldedBlockLink>,
    high_link: Option<ShieldedBlockLink>,
}

impl BoundaryLinkTracker {
    fn new(
        index: &SettledShieldedSegmentIndex,
        plan: &BoundedShieldedRangePlan,
    ) -> Result<Self, SettledShieldedSegmentError> {
        let start = index.identity().start_height.value();
        let low_row = usize::try_from(plan.lowest_height.value().checked_sub(start).ok_or_else(
            || {
                SettledShieldedSegmentError::InvalidFormat(
                    "bounded plan lowest height precedes segment start".to_owned(),
                )
            },
        )?)
        .map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat("boundary row index overflow".to_owned())
        })?;
        let high_row = usize::try_from(plan.highest_height.value().checked_sub(start).ok_or_else(
            || {
                SettledShieldedSegmentError::InvalidFormat(
                    "bounded plan highest height precedes segment start".to_owned(),
                )
            },
        )?)
        .map_err(|_| {
            SettledShieldedSegmentError::InvalidFormat("boundary row index overflow".to_owned())
        })?;
        let low_link = index.cached_endpoint_link(plan.lowest_height)?;
        let high_link = if plan.highest_height == plan.lowest_height {
            low_link
        } else {
            index.cached_endpoint_link(plan.highest_height)?
        };
        Ok(Self {
            low_row,
            high_row,
            low_link,
            high_link,
        })
    }

    fn observe_verified_step(
        &mut self,
        index: &SettledShieldedSegmentIndex,
        step: &ShieldedReadStep,
        slab_bytes: Option<&[u8]>,
        verified_index: Option<VerifiedShieldedIndexSlice<'_>>,
    ) -> Result<(), SettledShieldedSegmentError> {
        if self.low_link.is_none() && step.row_range().contains(&self.low_row) {
            self.low_link = Some(extract_step_row_link(
                index,
                step,
                self.low_row,
                slab_bytes,
                verified_index,
            )?);
            if self.high_row == self.low_row {
                self.high_link = self.low_link;
            }
        }
        if self.high_link.is_none() && step.row_range().contains(&self.high_row) {
            self.high_link = Some(extract_step_row_link(
                index,
                step,
                self.high_row,
                slab_bytes,
                verified_index,
            )?);
        }
        Ok(())
    }

    fn finish(self) -> Result<(ShieldedBlockLink, ShieldedBlockLink), SettledShieldedSegmentError> {
        let low = self.low_link.ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat(
                "missing low boundary link after executing shielded range plan".to_owned(),
            )
        })?;
        let high = self.high_link.ok_or_else(|| {
            SettledShieldedSegmentError::InvalidFormat(
                "missing high boundary link after executing shielded range plan".to_owned(),
            )
        })?;
        Ok((low, high))
    }
}

fn extract_step_row_link(
    index: &SettledShieldedSegmentIndex,
    step: &ShieldedReadStep,
    row_idx: usize,
    slab_bytes: Option<&[u8]>,
    verified_index: Option<VerifiedShieldedIndexSlice<'_>>,
) -> Result<ShieldedBlockLink, SettledShieldedSegmentError> {
    if let Some(bytes) = slab_bytes {
        return index
            .as_portable()
            .extract_block_link_from_slab_step(step, row_idx, bytes)
            .map_err(Into::into);
    }
    let verified = verified_index.ok_or_else(|| {
        SettledShieldedSegmentError::InvalidFormat(
            "missing verified index for synthesized boundary link".to_owned(),
        )
    })?;
    index
        .as_portable()
        .extract_block_link_from_verified_index(row_idx, verified)
        .map_err(Into::into)
}

#[cfg(test)]
mod resident_read_tests {
    use std::{
        fs, io,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    use bytes::Bytes;
    use tempfile::{NamedTempFile, TempDir};
    use zinder_core::{
        BlockHash, BlockHeight, BlockHeightRange, BlockId, CompactBlock, CompactChainMetadata,
        CompactShieldedAction, CompactTransaction, CompactTransactionData, Network, TransactionId,
    };

    use super::{
        MAX_RESIDENT_REVERIFY_PAYLOAD_BYTES, SegmentReadMode, SettledShieldedSegmentOpenOptions,
        SettledShieldedSegmentReader, ShieldedPlanExecution, ShieldedProjectionSelection,
        ShieldedRangeByteBudget, ShieldedReadScratch,
    };
    use crate::{
        HeightOrder,
        positional_source::PositionalByteSource,
        settled_shielded_segment::{SettledShieldedSegmentWriter, ShieldedSegmentIdentity},
    };

    type TestOutcome<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    struct ControlledResidentSource {
        data: Bytes,
        allow_resident: AtomicBool,
        resident_calls: AtomicUsize,
        waiting_calls: AtomicUsize,
    }

    impl ControlledResidentSource {
        fn new(data: Vec<u8>, allow_resident: bool) -> Arc<Self> {
            Arc::new(Self {
                data: Bytes::from(data),
                allow_resident: AtomicBool::new(allow_resident),
                resident_calls: AtomicUsize::new(0),
                waiting_calls: AtomicUsize::new(0),
            })
        }
    }

    impl PositionalByteSource for ControlledResidentSource {
        fn total_len(&self) -> io::Result<u64> {
            self.data.total_len()
        }

        fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
            self.waiting_calls.fetch_add(1, Ordering::Relaxed);
            self.data.read_exact_at(offset, buf)
        }

        fn read_vec_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
            self.waiting_calls.fetch_add(1, Ordering::Relaxed);
            self.data.read_vec_at(offset, len)
        }

        fn try_read_resident_at(&self, offset: u64, len: usize) -> Option<Bytes> {
            self.resident_calls.fetch_add(1, Ordering::Relaxed);
            if !self.allow_resident.load(Ordering::Relaxed) {
                return None;
            }
            self.data.try_read_resident_at(offset, len)
        }
    }

    fn test_hash(seed: u32) -> BlockHash {
        let mut raw = [0_u8; 32];
        raw[..4].copy_from_slice(&seed.to_le_bytes());
        raw[31] = 0x5a;
        BlockHash::from_bytes(raw)
    }

    fn build_segment_bytes(
        block_count: u32,
        actions_per_block: usize,
    ) -> TestOutcome<(Vec<u8>, ShieldedSegmentIdentity)> {
        let dir = TempDir::new()?;
        let path = dir.path().join("segment.zshrng");
        let staged = NamedTempFile::new_in(dir.path())?;
        let span = ShieldedSegmentIdentity {
            network: Network::ZcashRegtest,
            artifact_schema_version: 1,
            start_height: BlockHeight::new(1),
            end_block: BlockId::new(BlockHeight::new(block_count), test_hash(block_count)),
            sha256: [0_u8; 32],
            index_sha256: [0_u8; 32],
            fs_verity_sha256: None,
        };
        let mut writer = SettledShieldedSegmentWriter::create(&path, staged, span)?;
        let actions: Vec<_> = (0..actions_per_block)
            .map(|idx| {
                let byte = u8::try_from(idx % 251).unwrap_or(1);
                CompactShieldedAction {
                    nullifier: [byte; 32],
                    commitment: [byte.wrapping_add(1); 32],
                    ephemeral_key: [byte.wrapping_add(2); 32],
                    ciphertext: [byte.wrapping_add(3); 52],
                }
            })
            .collect();
        let meta = CompactChainMetadata {
            sapling_commitment_tree_size: 10,
            orchard_commitment_tree_size: 20,
            ironwood_commitment_tree_size: 0,
        };
        let mut prev = test_hash(0);
        for height in 1..=block_count {
            let tx = CompactTransaction {
                index: 1,
                transaction_id: TransactionId::from_bytes(
                    [u8::try_from(height % 251).unwrap_or(1); 32],
                ),
                data: CompactTransactionData {
                    fee_zat: Some(1_000),
                    orchard_actions: actions.clone(),
                    ..CompactTransactionData::default()
                },
            };
            let compact = CompactBlock::new(
                BlockId::new(BlockHeight::new(height), test_hash(height)),
                prev,
                1_730_000_000 + height,
                vec![tx],
                meta,
            )?;
            prev = compact.block_hash();
            writer.push(&compact, 256)?;
        }
        let identity = writer.finish()?;
        Ok((fs::read(&path)?, identity))
    }

    #[test]
    fn resident_miss_returns_none_without_latching_rows_invalid() -> TestOutcome {
        let (bytes, identity) = build_segment_bytes(4, 2)?;
        let source = ControlledResidentSource::new(bytes, false);
        let reader = SettledShieldedSegmentReader::open_source(
            Arc::clone(&source),
            &identity,
            SettledShieldedSegmentOpenOptions::default(),
        )?;
        let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(4));
        let bounded = reader
            .index()
            .plan_bounded_block_range(
                range,
                HeightOrder::Ascending,
                ShieldedRangeByteBudget {
                    max_bytes: usize::MAX,
                    allow_oversized_first: true,
                    enforce_wire_fee_limit: true,
                },
                ShieldedProjectionSelection::DEFAULT_SHIELDED,
            )?
            .ok_or("expected bounded plan")?;
        let mut scratch = ShieldedReadScratch::default();
        let execution = ShieldedPlanExecution {
            order: HeightOrder::Ascending,
            selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
            cancel: None,
        };

        // Cold/short/unsupported/IO-error resident reads all report None via
        // try_read_resident_at and must neither error nor latch rows invalid.
        let waiting_before = source.waiting_calls.load(Ordering::Relaxed);
        assert!(
            reader
                .read_bounded_projected_blocks_for_plan_with_links_mode(
                    &bounded,
                    (execution, SegmentReadMode::ResidentOnly),
                    &mut scratch,
                )?
                .is_none()
        );
        assert!(
            reader
                .block_link_at_with_mode(BlockHeight::new(2), SegmentReadMode::ResidentOnly)?
                .is_none()
        );
        assert_eq!(source.waiting_calls.load(Ordering::Relaxed), waiting_before);
        reader.index().ensure_all_rows_valid()?;

        // A follow-up waiting read still succeeds because no row was latched.
        let (waiting_blocks, _) = reader.read_bounded_projected_blocks_for_plan_with_links(
            &bounded,
            execution,
            &mut scratch,
        )?;
        assert_eq!(waiting_blocks.len(), 4);

        // Once resident, ResidentOnly returns identical bytes without waiting.
        source.allow_resident.store(true, Ordering::Relaxed);
        let waiting_after = source.waiting_calls.load(Ordering::Relaxed);
        let (resident_blocks, _) = reader
            .read_bounded_projected_blocks_for_plan_with_links_mode(
                &bounded,
                (execution, SegmentReadMode::ResidentOnly),
                &mut scratch,
            )?
            .ok_or("expected resident blocks")?;
        assert_eq!(source.waiting_calls.load(Ordering::Relaxed), waiting_after);
        assert_eq!(resident_blocks.len(), waiting_blocks.len());
        for (res, wait) in resident_blocks.iter().zip(&waiting_blocks) {
            assert_eq!(res.payload(), wait.payload());
        }
        Ok(())
    }

    #[test]
    fn reverify_payload_cap_refuses_over_256kib_before_reading_payloads() -> TestOutcome {
        // Each action is ~154 bytes, so 160 actions/block * 12 blocks is > 280 KiB.
        let (bytes, identity) = build_segment_bytes(12, 160)?;
        let source = ControlledResidentSource::new(bytes, true);
        let portable_reader = SettledShieldedSegmentReader::open_source(
            Arc::clone(&source),
            &identity,
            SettledShieldedSegmentOpenOptions::default(),
        )?;
        assert!(!portable_reader.kernel_verified());

        let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(12));
        let bounded = portable_reader
            .index()
            .plan_bounded_block_range(
                range,
                HeightOrder::Ascending,
                ShieldedRangeByteBudget {
                    max_bytes: usize::MAX,
                    allow_oversized_first: true,
                    enforce_wire_fee_limit: true,
                },
                ShieldedProjectionSelection::DEFAULT_SHIELDED,
            )?
            .ok_or("expected bounded plan")?;
        let planned = super::planned_payload_bytes(&bounded.plan).ok_or("overflow")?;
        assert!(
            planned > MAX_RESIDENT_REVERIFY_PAYLOAD_BYTES,
            "fixture must exceed 256 KiB cap (got {planned})"
        );

        let resident_before = source.resident_calls.load(Ordering::Relaxed);
        let mut scratch = ShieldedReadScratch::default();
        let execution = ShieldedPlanExecution {
            order: HeightOrder::Ascending,
            selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
            cancel: None,
        };
        assert!(
            portable_reader
                .read_bounded_projected_blocks_for_plan_with_links_mode(
                    &bounded,
                    (execution, SegmentReadMode::ResidentOnly),
                    &mut scratch,
                )?
                .is_none()
        );
        assert_eq!(
            source.resident_calls.load(Ordering::Relaxed),
            resident_before,
            "must refuse over-256-KiB portable verification before calling try_read_resident_at"
        );

        // Externally authenticated (kernel-verified) readers skip the reverify cap.
        let kernel_reader =
            SettledShieldedSegmentReader::open_externally_authenticated_source_for_test(
                Arc::clone(&source),
                &identity,
            )?;
        assert!(kernel_reader.kernel_verified());
        let (blocks, _) = kernel_reader
            .read_bounded_projected_blocks_for_plan_with_links_mode(
                &bounded,
                (execution, SegmentReadMode::ResidentOnly),
                &mut scratch,
            )?
            .ok_or("kernel-verified reader should succeed past 256 KiB")?;
        assert_eq!(blocks.len(), 12);
        Ok(())
    }
}
