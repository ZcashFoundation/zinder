//! Bounded segment index cache and coalesced object-store readers (`ZSHRNG01`, `ZSTSUP01`, `ZSBLKB01`).

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use lru::LruCache;
use parking_lot::Mutex;
use prost::Message as _;
use zinder_canonical_facts::CanonicalBlockFacts;
use zinder_core::wire::decode_internal_block_hash;
use zinder_core::{
    BlockBlobArtifact, BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId,
    ChainTipMetadata, CompactBlock, Network, TransactionBlobArtifact, TransactionLocation,
};
use zinder_proto::compat::lightwalletd::{CompactBlock as LwdCompactBlock, EncodedBlock};
use zinder_segment_store::{SegmentBlobKey, SegmentBlobStore};
use zinder_segments::raw_block::RAW_HEADER_LEN;
use zinder_segments::shielded::SHIELDED_HEADER_LEN;
use zinder_segments::shielded::wire_projection::is_passthrough_shielded_block_wire;
use zinder_segments::supplement::{
    SUPPLEMENT_HEADER_LEN, SpliceChunkRowsParams, SpliceScratch, finish_encoded_frame,
    splice_chunk_rows_ordered, transparent_supplement_from_compact,
};
use zinder_segments::{
    ByteRange, IndexPageIntegrity, RawBlockReadPlan, RawBlockRowIndexSlice, RawBlockSegmentHeader,
    RawBlockSegmentIdentity, RawBlockTxTableSlice, SettledRawBlockSegmentIndex,
    SettledShieldedSegmentIndex, SettledSupplementSegmentIndex, ShieldedFetchedSlab,
    ShieldedIndexSlice, ShieldedProjectionSelection, ShieldedRangeByteBudget, ShieldedReadScratch,
    ShieldedSegmentHeader, ShieldedSegmentIdentity, ShieldedSlabDecodeRequest,
    SupplementRowIndexSlice, SupplementSegmentHeader, SupplementSegmentIdentity,
    VerifiedRawBlockRowIndexSlice, project_shielded_block_wire, reconstruct_canonical_block_facts,
    reconstruct_compact_block_artifact,
};
use zinder_store::{
    ArtifactFamily, CompactBlockSpliceSelection, EncodedCompactBlockLink,
    EncodedCompactBlockOutput, EncodedCompactBlockPayload, EncodedCompactBlockRange,
    EncodedCompactBlockRangeRequest, HeightOrder, SettledSegmentIntegrity,
    SettledShieldedFrameCheckMetrics,
};

use crate::PostgresStoreError;
use crate::encoding::{MODULE_RAW_BLOCK, MODULE_SUPPLEMENT, slice_to_array32};
use crate::range_continuity::{RangeContinuity, compact_block_link, leading_height};

const HEADER_SCHEMA_V1: u16 = 1;
/// Fixed page size (`1 MiB`) used by the settled segment page cache.
const SLAB_PAGE_BYTES: usize = 1024 * 1024;
const SLAB_PAGE_BYTES_U64: u64 = SLAB_PAGE_BYTES as u64;
/// Speculative tail read size (`256 KiB`) issued in parallel with the segment header
/// so cold index loads complete in one round trip when the index fits in the tail.
const SPECULATIVE_INDEX_TAIL_BYTES: usize = 256 * 1024;
/// Default byte budget (`256 MiB`) for the settled segment aligned page cache.
pub const DEFAULT_SETTLED_RANGE_CACHE_BYTES: usize = 256 * 1024 * 1024;

/// Catalog descriptor for one settled segment span from `settled_segment_catalog`.
#[derive(Clone, Debug)]
pub(crate) struct SettledSegmentDescriptor {
    pub(crate) start_height: BlockHeight,
    pub(crate) end_height: BlockHeight,
    pub(crate) end_hash: BlockHash,
    pub(crate) modules_mask: i32,
    pub(crate) shielded_content_key: SegmentBlobKey,
    pub(crate) shielded_file_sha256: [u8; 32],
    pub(crate) shielded_index_sha256: [u8; 32],
    pub(crate) shielded_byte_len: u64,
    pub(crate) supplement_content_key: Option<SegmentBlobKey>,
    pub(crate) supplement_file_sha256: Option<[u8; 32]>,
    pub(crate) supplement_index_sha256: Option<[u8; 32]>,
    pub(crate) supplement_byte_len: Option<u64>,
    pub(crate) raw_block_content_key: Option<SegmentBlobKey>,
    pub(crate) raw_block_file_sha256: Option<[u8; 32]>,
    pub(crate) raw_block_index_sha256: Option<[u8; 32]>,
    pub(crate) raw_block_byte_len: Option<u64>,
}

impl SettledSegmentDescriptor {
    pub(crate) fn end_block(&self) -> BlockId {
        BlockId::new(self.end_height, self.end_hash)
    }

    pub(crate) fn shielded_identity(&self, network: Network) -> ShieldedSegmentIdentity {
        ShieldedSegmentIdentity {
            network,
            artifact_schema_version: HEADER_SCHEMA_V1,
            start_height: self.start_height,
            end_block: self.end_block(),
            sha256: self.shielded_file_sha256,
            index_sha256: self.shielded_index_sha256,
        }
    }

    pub(crate) fn supplement_pin(
        &self,
        network: Network,
    ) -> Option<(SegmentBlobKey, u64, SupplementSegmentIdentity)> {
        if (self.modules_mask & MODULE_SUPPLEMENT) == 0 {
            return None;
        }
        let key = self.supplement_content_key?;
        let sha256 = self.supplement_file_sha256?;
        let index_sha256 = self.supplement_index_sha256?;
        let byte_len = self.supplement_byte_len?;
        let identity = SupplementSegmentIdentity {
            network,
            artifact_schema_version: HEADER_SCHEMA_V1,
            start_height: self.start_height,
            end_block: self.end_block(),
            sha256,
            index_sha256,
        };
        Some((key, byte_len, identity))
    }

    pub(crate) fn raw_block_pin(&self) -> Option<RawBlockSegmentPin> {
        if (self.modules_mask & MODULE_RAW_BLOCK) == 0 {
            return None;
        }
        let key = self.raw_block_content_key?;
        let sha256 = self.raw_block_file_sha256?;
        let index_sha256 = self.raw_block_index_sha256?;
        let byte_len = self.raw_block_byte_len?;
        Some(RawBlockSegmentPin {
            key,
            byte_len,
            sha256,
            index_sha256,
            start_height: self.start_height,
            end_block: self.end_block(),
        })
    }
}

pub(crate) struct RawBlockSegmentPin {
    pub(crate) key: SegmentBlobKey,
    pub(crate) byte_len: u64,
    pub(crate) sha256: [u8; 32],
    pub(crate) index_sha256: [u8; 32],
    pub(crate) start_height: BlockHeight,
    pub(crate) end_block: BlockId,
}

#[derive(Clone, Copy)]
pub(crate) struct SegmentReadTarget<'a> {
    pub(crate) cache: &'a SegmentIndexCache,
    pub(crate) blob_store: &'a dyn SegmentBlobStore,
    pub(crate) network: Network,
    pub(crate) desc: &'a SettledSegmentDescriptor,
}

const MIB: usize = 1024 * 1024;

pub(crate) struct ResidentIndex<V> {
    decoded: V,
    raw: Bytes,
    offset: u64,
    decoded_bytes: usize,
}

impl<V> std::ops::Deref for ResidentIndex<V> {
    type Target = V;

    fn deref(&self) -> &V {
        &self.decoded
    }
}

impl<V> ResidentIndex<V> {
    fn slice(&self, range: ByteRange, family: ArtifactFamily) -> Result<&[u8], PostgresStoreError> {
        range
            .offset
            .checked_sub(self.offset)
            .and_then(|offset| usize::try_from(offset).ok())
            .and_then(|start| self.raw.get(start..start.saturating_add(range.len)))
            .ok_or_else(|| PostgresStoreError::corrupt(family, "range outside authenticated index"))
    }

    fn resident_bytes(&self) -> usize {
        self.raw.len() + self.decoded_bytes + size_of::<Self>()
    }
}

impl ResidentIndex<SettledShieldedSegmentIndex> {
    fn verified_for_plan(
        &self,
        plan: &zinder_segments::ShieldedRangePlan,
    ) -> Result<Option<zinder_segments::VerifiedShieldedIndexSlice<'_>>, PostgresStoreError> {
        plan.needed_index_byte_range()
            .map(|range| {
                let bytes = self.slice(range, ArtifactFamily::CompactBlock)?;
                self.authenticate_index_slice(ShieldedIndexSlice::new(range.offset, bytes))
                    .map_err(|err| {
                        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
                    })
            })
            .transpose()
    }
}

struct BoundedIndexLru<V> {
    max_entries: usize,
    budget: usize,
    bytes: usize,
    entries: LruCache<SegmentBlobKey, Arc<ResidentIndex<V>>>,
}

impl<V> BoundedIndexLru<V> {
    fn new(max_entries: usize, budget: usize) -> Self {
        #[allow(
            clippy::disallowed_methods,
            reason = "BoundedIndexLru enforces explicit max_entries and byte budgets via manual LRU eviction."
        )]
        Self {
            max_entries,
            budget,
            bytes: 0,
            entries: LruCache::unbounded(),
        }
    }

    fn get(&mut self, key: &SegmentBlobKey) -> Option<Arc<ResidentIndex<V>>> {
        self.entries.get(key).map(Arc::clone)
    }

    fn insert(
        &mut self,
        key: SegmentBlobKey,
        entry: Arc<ResidentIndex<V>>,
    ) -> Arc<ResidentIndex<V>> {
        if let Some(existing) = self.get(&key) {
            return existing;
        }
        let bytes = entry.resident_bytes();
        if bytes <= self.budget {
            while self.bytes > self.budget - bytes || self.entries.len() >= self.max_entries {
                let Some((_, evicted)) = self.entries.pop_lru() else {
                    break;
                };
                self.bytes -= evicted.resident_bytes();
            }
            self.bytes += bytes;
            let _ = self.entries.put(key, Arc::clone(&entry));
        } else {
            tracing::debug!(target: "zinder::postgres", bytes, budget = self.budget,
                "settled index exceeds its cache budget");
        }
        entry
    }
}

type FlightCell<V> = tokio::sync::OnceCell<V>;
type Flights<K, V> = Arc<Mutex<HashMap<K, Arc<FlightCell<V>>>>>;

struct Flight<K: Copy + Eq + std::hash::Hash, V> {
    flights: Flights<K, V>,
    key: K,
}

impl<K: Copy + Eq + std::hash::Hash, V> Drop for Flight<K, V> {
    fn drop(&mut self) {
        let mut flights = self.flights.lock();
        if flights
            .get(&self.key)
            .is_some_and(|cell| Arc::strong_count(cell) == 1)
        {
            let _ = flights.remove(&self.key);
        }
    }
}

struct IndexCache<V> {
    ready: Mutex<BoundedIndexLru<V>>,
    flights: Flights<SegmentBlobKey, Arc<ResidentIndex<V>>>,
}

impl<V: Send + Sync> IndexCache<V> {
    fn new(cap: usize, budget: usize) -> Self {
        Self {
            ready: Mutex::new(BoundedIndexLru::new(cap.max(1), budget)),
            flights: Arc::default(),
        }
    }

    async fn get_or_load(
        &self,
        key: SegmentBlobKey,
        load: impl Future<Output = Result<ResidentIndex<V>, PostgresStoreError>> + Send,
    ) -> Result<Arc<ResidentIndex<V>>, PostgresStoreError> {
        let cached = self.ready.lock().get(&key);
        if let Some(hit) = cached {
            return Ok(hit);
        }
        // The local cell reference drops before flight cleanup checks for waiters.
        let _flight = Flight {
            flights: Arc::clone(&self.flights),
            key,
        };
        let cell = Arc::clone(self.flights.lock().entry(key).or_default());
        let shared = cell
            .get_or_try_init(|| async {
                let cached = self.ready.lock().get(&key);
                if let Some(hit) = cached {
                    return Ok::<_, PostgresStoreError>(hit);
                }
                let decoded = Arc::new(load.await?);
                Ok(self.ready.lock().insert(key, decoded))
            })
            .await?;
        Ok(Arc::clone(shared))
    }
}

struct HeaderCache {
    entries: Mutex<LruCache<(SegmentBlobKey, BlockId), Vec<u8>>>,
    decoders: Arc<tokio::sync::Semaphore>,
}

impl HeaderCache {
    fn new() -> Self {
        let capacity =
            NonZeroUsize::new(zinder_proto::MAX_HISTORY_PROOF_HEADERS).unwrap_or(NonZeroUsize::MIN);
        Self {
            entries: Mutex::new(LruCache::new(capacity)),
            decoders: Arc::new(tokio::sync::Semaphore::new(4)),
        }
    }

    async fn decode<T: Send + 'static>(
        &self,
        decode: impl FnOnce() -> Result<T, PostgresStoreError> + Send + 'static,
    ) -> Result<T, PostgresStoreError> {
        // Cancelling a proof drops its async reads, but a started zstd
        // worker must count against the decode limit until it exits.
        let permit = Arc::clone(&self.decoders)
            .acquire_owned()
            .await
            .map_err(|err| PostgresStoreError::SegmentCodec {
                reason: format!("raw header decode admission failed: {err}"),
            })?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            decode()
        })
        .await
        .map_err(|err| PostgresStoreError::SegmentCodec {
            reason: format!("raw header decode worker failed: {err}"),
        })?
    }
}

/// Bounded in-memory cache of cold-admitted settled segment indexes.
pub(crate) struct SegmentIndexCache {
    shielded: IndexCache<SettledShieldedSegmentIndex>,
    supplement: IndexCache<SettledSupplementSegmentIndex>,
    raw_block: IndexCache<SettledRawBlockSegmentIndex>,
    headers: OnceLock<HeaderCache>,
    pages: Arc<AlignedSlabPageCache>,
}

impl SegmentIndexCache {
    pub(crate) fn new(max_entries_per_kind: usize, range_cache_bytes: usize) -> Self {
        Self {
            shielded: IndexCache::new(max_entries_per_kind, 64 * MIB),
            supplement: IndexCache::new(max_entries_per_kind, 24 * MIB),
            raw_block: IndexCache::new(max_entries_per_kind, 12 * MIB),
            headers: OnceLock::new(),
            pages: Arc::new(AlignedSlabPageCache::new(range_cache_bytes)),
        }
    }

    pub(crate) async fn shielded_index(
        &self,
        blob_store: &dyn SegmentBlobStore,
        network: Network,
        desc: &SettledSegmentDescriptor,
    ) -> Result<Arc<ResidentIndex<SettledShieldedSegmentIndex>>, PostgresStoreError> {
        self.shielded
            .get_or_load(desc.shielded_content_key, async {
                let total_len = desc.shielded_byte_len;
                let (header_bytes, tail) = read_header_and_speculative_tail::<SHIELDED_HEADER_LEN>(
                    blob_store,
                    desc.shielded_content_key,
                    total_len,
                )
                .await?;
                let identity = desc.shielded_identity(network);
                let idx_range = ShieldedSegmentHeader::decode(&header_bytes, &identity, total_len)
                    .and_then(ShieldedSegmentHeader::index_and_trailer_range)
                    .map_err(|err| {
                        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
                    })?;
                let idx_bytes = resolve_speculative_index_bytes(
                    blob_store,
                    desc.shielded_content_key,
                    total_len,
                    idx_range,
                    &tail,
                )
                .await?;
                tokio::task::spawn_blocking(move || {
                    let mut decoded =
                        SettledShieldedSegmentIndex::decode_index_with_resident_pages(
                            &header_bytes,
                            &idx_bytes,
                            &identity,
                            total_len,
                        )?;
                    decoded.set_frame_check_timer(Arc::new(SettledShieldedFrameCheckMetrics::new(
                        SettledSegmentIntegrity::ResidentPages,
                    )));
                    Ok::<_, zinder_segments::SettledShieldedSegmentError>(ResidentIndex {
                        decoded_bytes: decoded.compact_rows_heap_bytes(),
                        decoded,
                        raw: idx_bytes,
                        offset: idx_range.offset,
                    })
                })
                .await
                .map_err(|err| PostgresStoreError::SegmentCodec {
                    reason: format!("shielded index decode worker failed: {err}"),
                })?
                .map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
                })
            })
            .await
    }

    pub(crate) async fn supplement_index(
        &self,
        blob_store: &dyn SegmentBlobStore,
        network: Network,
        desc: &SettledSegmentDescriptor,
    ) -> Result<Arc<ResidentIndex<SettledSupplementSegmentIndex>>, PostgresStoreError> {
        let Some((key, total_len, identity)) = desc.supplement_pin(network) else {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::CompactBlock,
                format!(
                    "settled segment {}-{} has no supplement pin",
                    desc.start_height.value(),
                    desc.end_height.value()
                ),
            ));
        };
        self.supplement
            .get_or_load(key, async {
                let (header_bytes, tail) =
                    read_header_and_speculative_tail::<SUPPLEMENT_HEADER_LEN>(
                        blob_store, key, total_len,
                    )
                    .await?;
                let idx_range =
                    SupplementSegmentHeader::decode(&header_bytes, &identity, total_len)
                        .and_then(SupplementSegmentHeader::indexes_and_trailer_range)
                        .map_err(|err| {
                            PostgresStoreError::corrupt(
                                ArtifactFamily::CompactBlock,
                                err.to_string(),
                            )
                        })?;
                let idx_bytes =
                    resolve_speculative_index_bytes(blob_store, key, total_len, idx_range, &tail)
                        .await?;
                tokio::task::spawn_blocking(move || {
                    let decoded = SettledSupplementSegmentIndex::decode_index_with_integrity(
                        &header_bytes,
                        &idx_bytes,
                        &identity,
                        total_len,
                        IndexPageIntegrity::ExternallyAuthenticated,
                    )?;
                    Ok::<_, zinder_segments::SettledSupplementSegmentError>(ResidentIndex {
                        decoded_bytes: decoded.decoded_tables_heap_bytes(),
                        decoded,
                        raw: idx_bytes,
                        offset: idx_range.offset,
                    })
                })
                .await
                .map_err(|err| PostgresStoreError::SegmentCodec {
                    reason: format!("supplement index decode worker failed: {err}"),
                })?
                .map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
                })
            })
            .await
    }

    pub(crate) async fn raw_block_index(
        &self,
        blob_store: &dyn SegmentBlobStore,
        network: Network,
        desc: &SettledSegmentDescriptor,
    ) -> Result<Arc<ResidentIndex<SettledRawBlockSegmentIndex>>, PostgresStoreError> {
        let Some(pin) = desc.raw_block_pin() else {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::BlockBlob,
                format!(
                    "settled segment {}-{} has no raw-block pin",
                    desc.start_height.value(),
                    desc.end_height.value()
                ),
            ));
        };
        self.raw_block
            .get_or_load(pin.key, async {
                let (header_bytes, tail) = read_header_and_speculative_tail::<RAW_HEADER_LEN>(
                    blob_store,
                    pin.key,
                    pin.byte_len,
                )
                .await?;
                let header_unchecked = RawBlockSegmentHeader::decode_unchecked(&header_bytes)
                    .map_err(|err| {
                        PostgresStoreError::corrupt(ArtifactFamily::BlockBlob, err.to_string())
                    })?;
                let codec = header_unchecked.codec().map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::BlockBlob, err.to_string())
                })?;
                let identity = RawBlockSegmentIdentity {
                    network,
                    codec,
                    start_height: pin.start_height,
                    end_block: pin.end_block,
                    sha256: pin.sha256,
                    index_sha256: pin.index_sha256,
                };
                let idx_range =
                    RawBlockSegmentHeader::decode(&header_bytes, &identity, pin.byte_len)
                        .and_then(RawBlockSegmentHeader::index_and_trailer_range)
                        .map_err(|err| {
                            PostgresStoreError::corrupt(ArtifactFamily::BlockBlob, err.to_string())
                        })?;
                let idx_bytes = resolve_speculative_index_bytes(
                    blob_store,
                    pin.key,
                    pin.byte_len,
                    idx_range,
                    &tail,
                )
                .await?;
                tokio::task::spawn_blocking(move || {
                    let decoded = SettledRawBlockSegmentIndex::decode_index_with_resident_pages(
                        &header_bytes,
                        &idx_bytes,
                        &identity,
                        pin.byte_len,
                    )?;
                    Ok::<_, zinder_segments::SettledRawBlockSegmentError>(ResidentIndex {
                        decoded_bytes: decoded.decoded_tables_heap_bytes(),
                        decoded,
                        raw: idx_bytes,
                        offset: idx_range.offset,
                    })
                })
                .await
                .map_err(|err| PostgresStoreError::SegmentCodec {
                    reason: format!("raw-block index decode worker failed: {err}"),
                })?
                .map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::BlockBlob, err.to_string())
                })
            })
            .await
    }
}

struct SpeculativeTail {
    offset: u64,
    bytes: Bytes,
}

async fn read_header_and_speculative_tail<const N: usize>(
    blob_store: &dyn SegmentBlobStore,
    key: SegmentBlobKey,
    total_len: u64,
) -> Result<([u8; N], SpeculativeTail), PostgresStoreError> {
    if total_len <= SPECULATIVE_INDEX_TAIL_BYTES as u64 {
        let len = usize::try_from(total_len).unwrap_or(0);
        let whole = read_blob_range(blob_store, key, total_len, ByteRange::new(0, len)).await?;
        let header = extract_fixed_header::<N>(&whole)?;
        return Ok((
            header,
            SpeculativeTail {
                offset: 0,
                bytes: whole,
            },
        ));
    }
    let tail_len = SPECULATIVE_INDEX_TAIL_BYTES;
    let tail_offset = total_len - tail_len as u64;
    let (header, tail_bytes) = tokio::try_join!(
        read_fixed_header::<N>(blob_store, key, total_len),
        read_blob_range(
            blob_store,
            key,
            total_len,
            ByteRange::new(tail_offset, tail_len),
        ),
    )?;
    Ok((
        header,
        SpeculativeTail {
            offset: tail_offset,
            bytes: tail_bytes,
        },
    ))
}

async fn resolve_speculative_index_bytes(
    blob_store: &dyn SegmentBlobStore,
    key: SegmentBlobKey,
    total_len: u64,
    idx_range: ByteRange,
    tail: &SpeculativeTail,
) -> Result<Bytes, PostgresStoreError> {
    let tail_end = tail.offset.saturating_add(tail.bytes.len() as u64);
    if idx_range.offset >= tail.offset
        && idx_range.end().is_some_and(|end| end <= tail_end)
        && let Ok(rel) = usize::try_from(idx_range.offset - tail.offset)
        && let Some(slice) = tail.bytes.get(rel..rel.saturating_add(idx_range.len))
    {
        return Ok(Bytes::copy_from_slice(slice));
    }
    read_blob_range(blob_store, key, total_len, idx_range).await
}

fn extract_fixed_header<const N: usize>(bytes: &[u8]) -> Result<[u8; N], PostgresStoreError> {
    let prefix = bytes.get(..N).ok_or_else(|| {
        PostgresStoreError::corrupt(
            ArtifactFamily::CompactBlock,
            format!(
                "short segment header read: expected {N}, got {}",
                bytes.len()
            ),
        )
    })?;
    prefix.try_into().map_err(|_| {
        PostgresStoreError::corrupt(
            ArtifactFamily::CompactBlock,
            format!(
                "short segment header read: expected {N}, got {}",
                bytes.len()
            ),
        )
    })
}

async fn read_fixed_header<const N: usize>(
    blob_store: &dyn SegmentBlobStore,
    key: SegmentBlobKey,
    total_len: u64,
) -> Result<[u8; N], PostgresStoreError> {
    let bytes = read_blob_range(blob_store, key, total_len, ByteRange::new(0, N)).await?;
    extract_fixed_header::<N>(&bytes)
}

async fn read_blob_range(
    blob_store: &dyn SegmentBlobStore,
    key: SegmentBlobKey,
    total_len: u64,
    range: ByteRange,
) -> Result<Bytes, PostgresStoreError> {
    if range.len == 0 {
        return Ok(Bytes::new());
    }
    tracing::trace!(target: "zinder::postgres", bytes = range.len, "settled segment range fetch");
    let bytes = blob_store
        .read_range(key, total_len, range.offset, range.len)
        .await
        .map_err(|source| PostgresStoreError::SegmentStore {
            operation: "reading settled segment byte range",
            source,
        })?;
    if bytes.len() != range.len {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::CompactBlock,
            "settled segment range response length mismatch",
        ));
    }
    // A blob-store view can retain a larger allocation than its published range.
    Ok(Bytes::copy_from_slice(&bytes))
}

type PageKey = (SegmentBlobKey, u32);
const PAGE_CACHE_ENTRY_OVERHEAD_BYTES: usize = 128;

fn page_entry_charge(bytes: &Bytes) -> usize {
    bytes.len().saturating_add(PAGE_CACHE_ENTRY_OVERHEAD_BYTES)
}

struct VerifiedPages {
    entries: LruCache<PageKey, Bytes>,
    bytes: usize,
}

impl Default for VerifiedPages {
    fn default() -> Self {
        #[allow(
            clippy::disallowed_methods,
            reason = "RangeCache enforces an explicit byte budget via manual LRU eviction."
        )]
        Self {
            entries: LruCache::unbounded(),
            bytes: 0,
        }
    }
}

struct AlignedSlabPageCache {
    budget: usize,
    ready: Mutex<VerifiedPages>,
    flights: Flights<PageKey, Bytes>,
}

impl AlignedSlabPageCache {
    fn new(budget: usize) -> Self {
        Self {
            budget,
            ready: Mutex::default(),
            flights: Arc::default(),
        }
    }

    fn get(&self, key: PageKey) -> Option<Bytes> {
        self.ready.lock().entries.get(&key).cloned()
    }

    fn admit(&self, key: PageKey, page: Bytes) {
        let charge = page_entry_charge(&page);
        if charge > self.budget {
            return;
        }
        let mut ready = self.ready.lock();
        if ready.entries.contains(&key) {
            return;
        }
        while ready.bytes > self.budget - charge {
            let Some((_, removed)) = ready.entries.pop_lru() else {
                return;
            };
            ready.bytes -= page_entry_charge(&removed);
        }
        ready.bytes += charge;
        let _ = ready.entries.put(key, page);
    }

    async fn fetch(
        &self,
        key: PageKey,
        load: impl Future<Output = Result<Bytes, PostgresStoreError>>,
    ) -> Result<PageFill, PostgresStoreError> {
        let flight = Flight {
            flights: Arc::clone(&self.flights),
            key,
        };
        let cell = Arc::clone(self.flights.lock().entry(key).or_default());
        let bytes = cell
            .get_or_try_init(|| async {
                if let Some(hit) = self.get(key) {
                    return Ok(hit);
                }
                load.await
            })
            .await?
            .clone();
        Ok(PageFill {
            bytes,
            _cell: cell,
            _flight: flight,
        })
    }
}

struct PageFill {
    bytes: Bytes,
    // Keep an unverified fill shareable until its consumers finish validation.
    // The cell reference drops before the flight removes the map entry.
    _cell: Arc<FlightCell<Bytes>>,
    _flight: Flight<PageKey, Bytes>,
}

fn page_span_for_range(
    range: ByteRange,
    family: ArtifactFamily,
) -> Result<(u32, u32), PostgresStoreError> {
    let end = range
        .end()
        .ok_or_else(|| PostgresStoreError::corrupt(family, "segment range end overflows u64"))?;
    let start_page = u32::try_from(range.offset / SLAB_PAGE_BYTES_U64)
        .map_err(|_| PostgresStoreError::corrupt(family, "segment page index overflows u32"))?;
    let end_page = u32::try_from(end.saturating_sub(1) / SLAB_PAGE_BYTES_U64)
        .map_err(|_| PostgresStoreError::corrupt(family, "segment page index overflows u32"))?;
    Ok((start_page, end_page))
}

fn page_byte_range(
    page_idx: u32,
    total_len: u64,
    family: ArtifactFamily,
) -> Result<ByteRange, PostgresStoreError> {
    let offset = u64::from(page_idx).saturating_mul(SLAB_PAGE_BYTES_U64);
    let remaining = total_len.checked_sub(offset).ok_or_else(|| {
        PostgresStoreError::corrupt(family, "settled page offset exceeds blob length")
    })?;
    let len = usize::try_from(remaining.min(SLAB_PAGE_BYTES_U64))
        .map_err(|_| PostgresStoreError::corrupt(family, "settled page length overflows usize"))?;
    Ok(ByteRange::new(offset, len))
}

struct CoalescedRuns {
    key: SegmentBlobKey,
    pages: HashMap<u32, Bytes>,
    stitched: HashMap<(u64, usize), Bytes>,
    cache: Arc<AlignedSlabPageCache>,
    missing_pages: Vec<u32>,
    _fills: Vec<PageFill>,
}

impl CoalescedRuns {
    // Admit only fetched pages after the codec verifies every requested slice.
    fn admit_verified(&self) -> Result<(), PostgresStoreError> {
        for &page_idx in &self.missing_pages {
            let page = self.pages.get(&page_idx).ok_or_else(|| {
                PostgresStoreError::corrupt(
                    ArtifactFamily::CompactBlock,
                    "missing fetched page during verified cache admission",
                )
            })?;
            self.cache.admit((self.key, page_idx), page.clone());
        }
        Ok(())
    }

    fn slice(&self, range: ByteRange, family: ArtifactFamily) -> Result<&[u8], PostgresStoreError> {
        if range.len == 0 {
            return Ok(&[]);
        }
        self.locate(range, family).map(|(_, bytes)| bytes)
    }

    fn shared_slab(
        &self,
        range: Option<ByteRange>,
    ) -> Result<(Option<Bytes>, usize), PostgresStoreError> {
        let Some(range) = range else {
            return Ok((None, 0));
        };
        let (backing, bytes) = self.locate(range, ArtifactFamily::CompactBlock)?;
        Ok((Some(backing.slice_ref(bytes)), backing.len()))
    }

    fn locate(
        &self,
        range: ByteRange,
        family: ArtifactFamily,
    ) -> Result<(&Bytes, &[u8]), PostgresStoreError> {
        let (start_page, end_page) = page_span_for_range(range, family)?;
        if start_page == end_page {
            let page = self.pages.get(&start_page).ok_or_else(|| {
                PostgresStoreError::corrupt(
                    family,
                    format!("settled page {start_page} missing from fetched set"),
                )
            })?;
            let page_start = u64::from(start_page) * SLAB_PAGE_BYTES_U64;
            let rel = usize::try_from(range.offset - page_start).map_err(|_| {
                PostgresStoreError::corrupt(family, "relative segment offset overflows usize")
            })?;
            let end = rel.checked_add(range.len).ok_or_else(|| {
                PostgresStoreError::corrupt(family, "relative segment slice overflows usize")
            })?;
            let slice = page.get(rel..end).ok_or_else(|| {
                PostgresStoreError::corrupt(family, "segment slice out of aligned page bounds")
            })?;
            return Ok((page, slice));
        }
        let stitched = self
            .stitched
            .get(&(range.offset, range.len))
            .ok_or_else(|| {
                PostgresStoreError::corrupt(
                    family,
                    format!(
                        "cross-page range {}+{} missing from stitched fetch",
                        range.offset, range.len
                    ),
                )
            })?;
        Ok((stitched, stitched))
    }
}

fn stitch_cross_page_ranges(
    ranges: &[ByteRange],
    pages: &HashMap<u32, Bytes>,
    family: ArtifactFamily,
) -> Result<HashMap<(u64, usize), Bytes>, PostgresStoreError> {
    let mut stitched = HashMap::new();
    for &range in ranges {
        let (start_page, end_page) = page_span_for_range(range, family)?;
        if start_page == end_page || stitched.contains_key(&(range.offset, range.len)) {
            continue;
        }
        let mut combined = bytes::BytesMut::with_capacity(range.len);
        let target_end = range.end().ok_or_else(|| {
            PostgresStoreError::corrupt(family, "segment range end overflows u64")
        })?;
        for page_idx in start_page..=end_page {
            let page = pages.get(&page_idx).ok_or_else(|| {
                PostgresStoreError::corrupt(family, "settled page missing while stitching range")
            })?;
            let page_start = u64::from(page_idx) * SLAB_PAGE_BYTES_U64;
            let page_end = page_start.saturating_add(page.len() as u64);
            let slice_start =
                usize::try_from(range.offset.max(page_start) - page_start).map_err(|_| {
                    PostgresStoreError::corrupt(family, "stitch start offset overflows usize")
                })?;
            let slice_end =
                usize::try_from(target_end.min(page_end) - page_start).map_err(|_| {
                    PostgresStoreError::corrupt(family, "stitch end offset overflows usize")
                })?;
            let part = page.get(slice_start..slice_end).ok_or_else(|| {
                PostgresStoreError::corrupt(family, "stitch slice out of page bounds")
            })?;
            combined.extend_from_slice(part);
        }
        if combined.len() != range.len {
            return Err(PostgresStoreError::corrupt(
                family,
                "stitched cross-page range length mismatch",
            ));
        }
        let _ = stitched.insert((range.offset, range.len), combined.freeze());
    }
    Ok(stitched)
}

async fn fetch_coalesced_ranges(
    store: (&SegmentIndexCache, &dyn SegmentBlobStore),
    key: SegmentBlobKey,
    total_len: u64,
    ranges: &[ByteRange],
    family: ArtifactFamily,
) -> Result<CoalescedRuns, PostgresStoreError> {
    let (cache, blob_store) = store;
    let cache = &cache.pages;
    let mut pages = HashMap::new();
    let mut missing_pages = Vec::new();
    let mut non_empty = Vec::new();
    for &range in ranges.iter().filter(|range| range.len > 0) {
        if range.end().is_none_or(|end| end > total_len) {
            return Err(PostgresStoreError::corrupt(
                family,
                "settled byte range out of bounds",
            ));
        }
        non_empty.push(range);
        let (start_page, end_page) = page_span_for_range(range, family)?;
        for page_idx in start_page..=end_page {
            if pages.contains_key(&page_idx) {
                continue;
            }
            if let Some(hit) = cache.get((key, page_idx)) {
                tracing::trace!(target: "zinder::postgres", page_idx, "settled page cache hit");
                let _ = pages.insert(page_idx, hit);
            } else {
                tracing::trace!(target: "zinder::postgres", page_idx, "settled page cache miss");
                missing_pages.push(page_idx);
            }
        }
    }
    missing_pages.sort_unstable();
    missing_pages.dedup();
    let mut fills = Vec::with_capacity(missing_pages.len());
    let fetch = |page_idx: Option<&u32>| {
        let page_idx = page_idx.copied();
        async move {
            let Some(page_idx) = page_idx else {
                return Ok(None);
            };
            let page_range = page_byte_range(page_idx, total_len, family)?;
            let fill = cache
                .fetch(
                    (key, page_idx),
                    read_blob_range(blob_store, key, total_len, page_range),
                )
                .await?;
            Ok::<_, PostgresStoreError>(Some((page_idx, fill)))
        }
    };
    for chunk in missing_pages.chunks(4) {
        let batch: [_; 4] = tokio::try_join!(
            fetch(chunk.first()),
            fetch(chunk.get(1)),
            fetch(chunk.get(2)),
            fetch(chunk.get(3)),
        )?
        .into();
        for (page_idx, fill) in batch.into_iter().flatten() {
            let _ = pages.insert(page_idx, fill.bytes.clone());
            fills.push(fill);
        }
    }
    let stitched = stitch_cross_page_ranges(&non_empty, &pages, family)?;
    Ok(CoalescedRuns {
        key,
        pages,
        stitched,
        cache: Arc::clone(cache),
        missing_pages,
        _fills: fills,
    })
}

pub(crate) struct ReplayBlockCommitments {
    pub(crate) block: BlockId,
    pub(crate) previous_hash: BlockHash,
    pub(crate) tree_sizes: ChainTipMetadata,
    pub(crate) sapling: Vec<[u8; 32]>,
    pub(crate) orchard: Vec<[u8; 32]>,
    pub(crate) ironwood: Vec<[u8; 32]>,
}

impl ReplayBlockCommitments {
    pub(crate) fn from_shielded_payload(payload: &[u8]) -> Result<Self, PostgresStoreError> {
        let corrupt = |reason| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, reason);
        let block = LwdCompactBlock::decode(payload).map_err(|err| corrupt(err.to_string()))?;
        let height = u32::try_from(block.height).map_err(|err| corrupt(err.to_string()))?;
        let hash =
            decode_internal_block_hash(&block.hash).map_err(|err| corrupt(err.to_string()))?;
        let previous_hash =
            decode_internal_block_hash(&block.prev_hash).map_err(|err| corrupt(err.to_string()))?;
        let metadata = block
            .chain_metadata
            .ok_or_else(|| corrupt("missing chain metadata".to_owned()))?;
        if !block
            .vtx
            .is_sorted_by(|left, right| left.index < right.index)
        {
            return Err(corrupt(
                "compact transaction indexes are not strictly ascending".to_owned(),
            ));
        }
        let mut commitments = Self {
            block: BlockId::new(BlockHeight::new(height), hash),
            previous_hash,
            tree_sizes: ChainTipMetadata::new(
                metadata.sapling_commitment_tree_size,
                metadata.orchard_commitment_tree_size,
                metadata.ironwood_commitment_tree_size,
            ),
            sapling: Vec::new(),
            orchard: Vec::new(),
            ironwood: Vec::new(),
        };
        let commitment =
            |bytes: &[u8]| slice_to_array32(bytes, ArtifactFamily::CompactBlock, "note commitment");
        for tx in block.vtx {
            for output in tx.outputs {
                commitments.sapling.push(commitment(&output.cmu)?);
            }
            for action in tx.actions {
                commitments.orchard.push(commitment(&action.cmx)?);
            }
            for action in tx.ironwood_actions {
                commitments.ironwood.push(commitment(&action.cmx)?);
            }
        }
        Ok(commitments)
    }
}

pub(crate) async fn read_settled_commitments(
    target: SegmentReadTarget<'_>,
    section: BlockHeightRange,
) -> Result<Vec<ReplayBlockCommitments>, PostgresStoreError> {
    let index = target
        .cache
        .shielded_index(target.blob_store, target.network, target.desc)
        .await?;
    let plan = index
        .plan_block_range_with_wire_fee_check(
            section,
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
            false,
        )
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    let ranges: Vec<_> = plan
        .steps()
        .iter()
        .filter_map(zinder_segments::ShieldedReadStep::slab_byte_range)
        .collect();
    let runs = fetch_coalesced_ranges(
        (target.cache, target.blob_store),
        target.desc.shielded_content_key,
        target.desc.shielded_byte_len,
        &ranges,
        ArtifactFamily::CompactBlock,
    )
    .await?;
    tokio::task::spawn_blocking(move || {
        let blocks = decode_shielded_payloads(&index, &plan, &runs)?
            .iter()
            .map(|payload| ReplayBlockCommitments::from_shielded_payload(payload))
            .collect::<Result<_, _>>()?;
        runs.admit_verified()?;
        Ok(blocks)
    })
    .await
    .map_err(|err| PostgresStoreError::SegmentCodec {
        reason: format!("note commitment decode worker failed: {err}"),
    })?
}

fn decode_shielded_payloads(
    index: &ResidentIndex<SettledShieldedSegmentIndex>,
    plan: &zinder_segments::ShieldedRangePlan,
    runs: &CoalescedRuns,
) -> Result<Vec<Bytes>, PostgresStoreError> {
    let sh_verified = index.verified_for_plan(plan)?;

    let mut acc = zinder_segments::shielded::index::ShieldedBlocksAccumulator::with_capacity(
        plan.block_count(),
    );
    let mut scratch = ShieldedReadScratch::default();
    for step in plan.steps() {
        let (slab, backing_bytes) = runs.shared_slab(step.slab_byte_range())?;
        index
            .verify_and_decode_shared_slab_into_blocks(
                ShieldedSlabDecodeRequest {
                    step,
                    fetched: ShieldedFetchedSlab::from_shared(slab, sh_verified),
                    selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
                    order: HeightOrder::Ascending,
                },
                backing_bytes,
                &mut scratch,
                &mut acc,
            )
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
            })?;
    }
    let payloads: Vec<_> = acc
        .finish()
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()))?
        .into_iter()
        .map(|block| block.payload())
        .collect();

    Ok(payloads)
}

/// Decodes `CompactBlock` entries for `section` within one settled segment span.
pub(crate) async fn read_settled_compact_blocks_section(
    target: SegmentReadTarget<'_>,
    section: BlockHeightRange,
) -> Result<Vec<CompactBlock>, PostgresStoreError> {
    let (sh_idx, sup_idx) = load_compact_block_indexes(target).await?;
    let sh_plan = sh_idx
        .plan_block_range_with_wire_fee_check(
            section,
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
            false,
        )
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    read_planned_compact_blocks(target, (sh_idx, sup_idx), sh_plan, section).await
}

/// The blocks of one settled section that fit a byte-bounded page.
pub(crate) struct BoundedSettledCompactBlocks {
    /// The kept blocks in ascending height order.
    pub(crate) blocks: Vec<CompactBlock>,
    /// The encoded `CompactBlock` bytes the kept blocks take.
    pub(crate) encoded_bytes: usize,
    /// The contiguous heights selected by the segment index.
    pub(crate) range: BlockHeightRange,
}

/// Decodes the blocks of `section` that fit `budget`, from the end `order`
/// names.
///
/// The segment index records each block's encoded size, so the read fetches
/// and decodes only the kept blocks. Returns `None` when no block fits.
pub(crate) async fn read_settled_compact_blocks_bounded(
    target: SegmentReadTarget<'_>,
    section: BlockHeightRange,
    order: HeightOrder,
    budget: ShieldedRangeByteBudget,
) -> Result<Option<BoundedSettledCompactBlocks>, PostgresStoreError> {
    let sh_idx = target
        .cache
        .shielded_index(target.blob_store, target.network, target.desc)
        .await?;
    let Some(bounded) = sh_idx
        .plan_bounded_block_range(
            section,
            order,
            budget,
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
        )
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?
    else {
        return Ok(None);
    };
    // The supplement index loads only once the plan keeps a block, so a
    // segment whose first block does not fit costs one index read.
    let sup_idx = target
        .cache
        .supplement_index(target.blob_store, target.network, target.desc)
        .await?;
    let kept = BlockHeightRange::inclusive(bounded.lowest_height, bounded.highest_height);
    let blocks = read_planned_compact_blocks(target, (sh_idx, sup_idx), bounded.plan, kept).await?;
    Ok(Some(BoundedSettledCompactBlocks {
        blocks,
        encoded_bytes: bounded.kept_native_bytes,
        range: kept,
    }))
}

type CompactBlockIndexes = (
    Arc<ResidentIndex<SettledShieldedSegmentIndex>>,
    Arc<ResidentIndex<SettledSupplementSegmentIndex>>,
);

async fn load_compact_block_indexes(
    target: SegmentReadTarget<'_>,
) -> Result<CompactBlockIndexes, PostgresStoreError> {
    tokio::try_join!(
        target
            .cache
            .shielded_index(target.blob_store, target.network, target.desc),
        target
            .cache
            .supplement_index(target.blob_store, target.network, target.desc),
    )
}

/// Fetches and decodes the blocks `sh_plan` covers, which span `range`.
async fn read_planned_compact_blocks(
    target: SegmentReadTarget<'_>,
    (sh_idx, sup_idx): CompactBlockIndexes,
    sh_plan: zinder_segments::ShieldedRangePlan,
    range: BlockHeightRange,
) -> Result<Vec<CompactBlock>, PostgresStoreError> {
    let sup_plan = sup_idx
        .plan_block_range(range.start, range.end)
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;

    let (sup_key, sup_len, _) = target.desc.supplement_pin(target.network).ok_or_else(|| {
        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, "missing supplement pin")
    })?;

    let sh_ranges: Vec<_> = sh_plan
        .steps()
        .iter()
        .filter_map(zinder_segments::ShieldedReadStep::slab_byte_range)
        .collect();
    let sup_ranges: Vec<_> = sup_plan
        .chunks()
        .iter()
        .map(zinder_segments::SupplementChunkReadStep::compressed_range)
        .collect();
    let (sh_runs, sup_runs) = tokio::try_join!(
        fetch_coalesced_ranges(
            (target.cache, target.blob_store),
            target.desc.shielded_content_key,
            target.desc.shielded_byte_len,
            &sh_ranges,
            ArtifactFamily::CompactBlock,
        ),
        fetch_coalesced_ranges(
            (target.cache, target.blob_store),
            sup_key,
            sup_len,
            &sup_ranges,
            ArtifactFamily::CompactBlock,
        ),
    )?;

    let inputs = CompactBlockDecodeInputs {
        sh_idx,
        sh_plan,
        sh_runs,
        sup_idx,
        sup_plan,
        sup_runs,
    };
    tokio::task::spawn_blocking(move || {
        let blocks = decode_compact_blocks_sync(&inputs)?;
        inputs.sh_runs.admit_verified()?;
        inputs.sup_runs.admit_verified()?;
        Ok(blocks)
    })
    .await
    .map_err(|err| PostgresStoreError::SegmentCodec {
        reason: format!("compact block decode worker failed: {err}"),
    })?
}

struct CompactBlockDecodeInputs {
    sh_idx: Arc<ResidentIndex<SettledShieldedSegmentIndex>>,
    sh_plan: zinder_segments::ShieldedRangePlan,
    sh_runs: CoalescedRuns,
    sup_idx: Arc<ResidentIndex<SettledSupplementSegmentIndex>>,
    sup_plan: zinder_segments::SupplementRangePlan,
    sup_runs: CoalescedRuns,
}

fn decode_compact_blocks_sync(
    inputs: &CompactBlockDecodeInputs,
) -> Result<Vec<CompactBlock>, PostgresStoreError> {
    let payloads = decode_shielded_payloads(&inputs.sh_idx, &inputs.sh_plan, &inputs.sh_runs)?;

    let sup_rows_bytes = inputs.sup_idx.slice(
        inputs.sup_plan.row_index_range(),
        ArtifactFamily::CompactBlock,
    )?;
    let sup_verified = inputs
        .sup_idx
        .authenticate_row_index_slice(SupplementRowIndexSlice::new(
            inputs.sup_plan.row_index_range().offset,
            sup_rows_bytes,
        ))
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    let mut records = Vec::with_capacity(payloads.len());
    for step in inputs.sup_plan.chunks() {
        let chunk_bytes = inputs
            .sup_runs
            .slice(step.compressed_range(), ArtifactFamily::CompactBlock)?;
        let decoded = inputs
            .sup_idx
            .verify_and_decode_chunk(step, chunk_bytes, sup_verified)
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
            })?;
        records.extend(decoded);
    }
    if payloads.len() != records.len() {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::CompactBlock,
            "shielded and supplement record counts differ for segment slice",
        ));
    }
    payloads
        .iter()
        .zip(&records)
        .map(|(payload, record)| {
            reconstruct_compact_block_artifact(payload, record).map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
            })
        })
        .collect()
}

/// Reads and projects one unary wire `EncodedBlock` from a settled segment.
pub(crate) async fn read_settled_encoded_compact_block(
    target: SegmentReadTarget<'_>,
    height: BlockHeight,
    selection: CompactBlockSpliceSelection,
) -> Result<EncodedBlock, PostgresStoreError> {
    let range = BlockHeightRange::inclusive(height, height);
    let mut acc = EncodedRangeAccumulator::new(
        EncodedCompactBlockRangeRequest {
            range,
            order: HeightOrder::Ascending,
            selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
            include_transparent: selection.include_transparent,
            include_pq_transparent: selection.include_pq_transparent,
            output: EncodedCompactBlockOutput::Blocks,
            max_bytes: usize::MAX,
            enforce_wire_fee_limit: true,
        },
        range.end,
    );
    let _complete =
        read_settled_encoded_section_with_splice(target, range, selection, &mut acc).await?;
    let finished = acc.finish().ok_or_else(|| {
        PostgresStoreError::corrupt(
            ArtifactFamily::CompactBlock,
            format!(
                "empty encoded compact block section for height {}",
                height.value()
            ),
        )
    })?;
    match finished.payload {
        EncodedCompactBlockPayload::Blocks(mut blocks) if blocks.len() == 1 => Ok(blocks.remove(0)),
        EncodedCompactBlockPayload::Blocks(_) | EncodedCompactBlockPayload::BatchedFrames(_) => {
            Err(PostgresStoreError::corrupt(
                ArtifactFamily::CompactBlock,
                format!(
                    "unexpected block count decoding single height {}",
                    height.value()
                ),
            ))
        }
    }
}

/// The admitted index and exact byte-budget plan for one encoded section.
pub(crate) struct PlannedEncodedSection<'a> {
    target: SegmentReadTarget<'a>,
    sub_range: BlockHeightRange,
    request: EncodedCompactBlockRangeRequest,
    splice_selection: CompactBlockSpliceSelection,
    sh_idx: Arc<ResidentIndex<SettledShieldedSegmentIndex>>,
    bounded: zinder_segments::BoundedShieldedRangePlan,
}

impl<'a> PlannedEncodedSection<'a> {
    pub(crate) async fn load(
        target: SegmentReadTarget<'a>,
        sub_range: BlockHeightRange,
        request: EncodedCompactBlockRangeRequest,
        budget: ShieldedRangeByteBudget,
        splice_selection: CompactBlockSpliceSelection,
    ) -> Result<Option<Self>, PostgresStoreError> {
        let sh_idx = target
            .cache
            .shielded_index(target.blob_store, target.network, target.desc)
            .await?;
        let bounded = sh_idx
            .plan_bounded_block_range(sub_range, request.order, budget, request.selection)
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
            })?;
        Ok(bounded.map(|bounded| Self {
            target,
            sub_range,
            request,
            splice_selection,
            sh_idx,
            bounded,
        }))
    }

    pub(crate) const fn kept_blocks(&self) -> usize {
        self.bounded.kept_blocks
    }

    pub(crate) fn following_budget(
        &self,
        remaining: usize,
        next: BlockHeightRange,
    ) -> Option<ShieldedRangeByteBudget> {
        let remaining = remaining.checked_sub(self.bounded.kept_native_bytes)?;
        // Do not start a speculative blob read across a catalog gap. The
        // accumulator reports the gap once it has accepted this section.
        let adjacent = match self.request.order {
            HeightOrder::Ascending => self.bounded.highest_height.next() == Some(next.start),
            HeightOrder::Descending => next.end.next() == Some(self.bounded.lowest_height),
        };
        (adjacent && remaining > 0).then_some(ShieldedRangeByteBudget {
            max_bytes: remaining,
            allow_oversized_first: false,
            enforce_wire_fee_limit: self.request.enforce_wire_fee_limit,
        })
    }

    fn complete(&self) -> bool {
        match self.request.order {
            HeightOrder::Ascending => self.bounded.highest_height == self.sub_range.end,
            HeightOrder::Descending => self.bounded.lowest_height == self.sub_range.start,
        }
    }

    pub(crate) async fn fetch(&self) -> Result<FetchedEncodedSection, PostgresStoreError> {
        let want_supplement = ((self.request.include_transparent
            || self.request.include_pq_transparent)
            && !self.request.selection.nullifiers_only)
            || self.splice_selection.retain_all_transactions;
        let (splice_context, sh_runs) = tokio::try_join!(
            prepare_splice_context(
                self.target,
                &self.bounded,
                want_supplement,
                self.splice_selection,
                self.request.enforce_wire_fee_limit,
            ),
            fetch_shielded_bounded_runs(self.target, &self.bounded),
        )?;
        let (low_link, high_link) =
            resolve_bounded_edge_links(self.target, &self.sh_idx, &self.bounded)?;
        Ok(FetchedEncodedSection {
            splice_context,
            sh_runs,
            low_link,
            high_link,
        })
    }

    pub(crate) async fn append(
        self,
        fetched: FetchedEncodedSection,
        acc: &mut EncodedRangeAccumulator,
    ) -> Result<bool, PostgresStoreError> {
        let complete = self.complete();
        let selection = if fetched.splice_context.is_none() && self.splice_selection.nullifiers_only
        {
            ShieldedProjectionSelection {
                nullifiers_only: true,
                ..self.request.selection
            }
        } else {
            self.request.selection
        };
        let order = self.request.order;
        let kept_native_bytes = self.bounded.kept_native_bytes;
        let decode_inputs = BoundedBlocksDecodeInputs {
            sh_idx: self.sh_idx,
            bounded: self.bounded,
            sh_runs: fetched.sh_runs,
            selection,
            order,
            splice_context: fetched.splice_context,
        };
        let decoded_blocks =
            tokio::task::spawn_blocking(move || decode_bounded_blocks_sync(&decode_inputs))
                .await
                .map_err(|err| PostgresStoreError::SegmentCodec {
                    reason: format!("shielded range decode worker failed: {err}"),
                })??;
        let (first_link, last_link) = match order {
            HeightOrder::Ascending => (fetched.low_link, fetched.high_link),
            HeightOrder::Descending => (fetched.high_link, fetched.low_link),
        };
        acc.push_settled_blocks(decoded_blocks, first_link, last_link, kept_native_bytes)?;
        Ok(complete)
    }
}

pub(crate) struct FetchedEncodedSection {
    splice_context: Option<SpliceContext>,
    sh_runs: CoalescedRuns,
    low_link: EncodedCompactBlockLink,
    high_link: EncodedCompactBlockLink,
}

#[cfg(test)]
async fn read_settled_encoded_section(
    target: SegmentReadTarget<'_>,
    sub_range: BlockHeightRange,
    acc: &mut EncodedRangeAccumulator,
) -> Result<bool, PostgresStoreError> {
    read_settled_encoded_section_with_splice(
        target,
        sub_range,
        CompactBlockSpliceSelection::RANGE_WITH_TRANSPARENT,
        acc,
    )
    .await
}

async fn read_settled_encoded_section_with_splice(
    target: SegmentReadTarget<'_>,
    sub_range: BlockHeightRange,
    splice_selection: CompactBlockSpliceSelection,
    acc: &mut EncodedRangeAccumulator,
) -> Result<bool, PostgresStoreError> {
    let Some(planned) = PlannedEncodedSection::load(
        target,
        sub_range,
        acc.request,
        acc.segment_budget(),
        splice_selection,
    )
    .await?
    else {
        return Ok(false);
    };
    let fetched = planned.fetch().await?;
    planned.append(fetched, acc).await
}

async fn prepare_splice_context(
    target: SegmentReadTarget<'_>,
    bounded: &zinder_segments::BoundedShieldedRangePlan,
    want_supplement: bool,
    splice_selection: CompactBlockSpliceSelection,
    enforce_wire_fee_limit: bool,
) -> Result<Option<SpliceContext>, PostgresStoreError> {
    if !want_supplement {
        return Ok(None);
    }
    let sup_idx = target
        .cache
        .supplement_index(target.blob_store, target.network, target.desc)
        .await?;
    if enforce_wire_fee_limit {
        let (first_row, last_row) = sup_idx
            .row_range_for(bounded.lowest_height, bounded.highest_height)
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
            })?;
        for row_idx in first_row..=last_row {
            if sup_idx.has_wide_fee_at(row_idx) {
                return Err(PostgresStoreError::corrupt(
                    ArtifactFamily::CompactBlock,
                    "supplement compact transaction fee exceeds u32",
                ));
            }
        }
    }
    let splice_plan = sup_idx
        .plan_splice_range(
            bounded.lowest_height,
            bounded.highest_height,
            splice_selection,
        )
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    if !splice_plan.needs_any_chunk() {
        return Ok(None);
    }
    let (sup_key, sup_len, _) = target.desc.supplement_pin(target.network).ok_or_else(|| {
        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, "missing supplement pin")
    })?;
    let sup_ranges: Vec<_> = splice_plan
        .chunks()
        .iter()
        .filter_map(zinder_segments::SupplementSpliceChunkStep::compressed_range)
        .collect();
    let sup_runs = fetch_coalesced_ranges(
        (target.cache, target.blob_store),
        sup_key,
        sup_len,
        &sup_ranges,
        ArtifactFamily::CompactBlock,
    )
    .await?;
    Ok(Some((sup_idx, splice_plan, sup_runs, splice_selection)))
}

async fn fetch_shielded_bounded_runs(
    target: SegmentReadTarget<'_>,
    bounded: &zinder_segments::BoundedShieldedRangePlan,
) -> Result<CoalescedRuns, PostgresStoreError> {
    let sh_ranges: Vec<_> = bounded
        .plan
        .steps()
        .iter()
        .filter_map(zinder_segments::ShieldedReadStep::slab_byte_range)
        .collect();
    fetch_coalesced_ranges(
        (target.cache, target.blob_store),
        target.desc.shielded_content_key,
        target.desc.shielded_byte_len,
        &sh_ranges,
        ArtifactFamily::CompactBlock,
    )
    .await
}

fn resolve_bounded_edge_links(
    target: SegmentReadTarget<'_>,
    sh_idx: &ResidentIndex<SettledShieldedSegmentIndex>,
    bounded: &zinder_segments::BoundedShieldedRangePlan,
) -> Result<(EncodedCompactBlockLink, EncodedCompactBlockLink), PostgresStoreError> {
    let low_hash = resolve_hash_in_segment(target, sh_idx, bounded.lowest_height)?;
    let high_hash = resolve_hash_in_segment(target, sh_idx, bounded.highest_height)?;
    let first_prev = if bounded.lowest_height == target.desc.start_height {
        sh_idx.first_previous_block_hash().map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?
    } else {
        let prev_h = BlockHeight::new(bounded.lowest_height.value().saturating_sub(1));
        resolve_hash_in_segment(target, sh_idx, prev_h)?
    };
    let prev_of_high = if bounded.highest_height == bounded.lowest_height {
        first_prev
    } else {
        let prev_h = BlockHeight::new(bounded.highest_height.value().saturating_sub(1));
        resolve_hash_in_segment(target, sh_idx, prev_h)?
    };
    Ok((
        EncodedCompactBlockLink {
            height: bounded.lowest_height,
            block_hash: low_hash,
            previous_block_hash: first_prev,
        },
        EncodedCompactBlockLink {
            height: bounded.highest_height,
            block_hash: high_hash,
            previous_block_hash: prev_of_high,
        },
    ))
}

fn resolve_hash_in_segment(
    target: SegmentReadTarget<'_>,
    sh_idx: &ResidentIndex<SettledShieldedSegmentIndex>,
    height: BlockHeight,
) -> Result<BlockHash, PostgresStoreError> {
    if height == target.desc.end_height {
        return Ok(target.desc.end_hash);
    }
    let byte_range = sh_idx.block_hash_byte_range(height).map_err(|err| {
        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
    })?;
    let bytes = sh_idx.slice(byte_range, ArtifactFamily::CompactBlock)?;
    sh_idx
        .decode_block_hash_from_slice(height, ShieldedIndexSlice::new(byte_range.offset, bytes))
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()))
}

type SpliceContext = (
    Arc<ResidentIndex<SettledSupplementSegmentIndex>>,
    zinder_segments::SupplementSplicePlan,
    CoalescedRuns,
    CompactBlockSpliceSelection,
);

struct BoundedBlocksDecodeInputs {
    sh_idx: Arc<ResidentIndex<SettledShieldedSegmentIndex>>,
    bounded: zinder_segments::BoundedShieldedRangePlan,
    sh_runs: CoalescedRuns,
    selection: ShieldedProjectionSelection,
    order: HeightOrder,
    splice_context: Option<SpliceContext>,
}

fn decode_bounded_blocks_sync(
    inputs: &BoundedBlocksDecodeInputs,
) -> Result<Vec<EncodedBlock>, PostgresStoreError> {
    let shielded_blocks = decode_shielded_bounded_blocks(inputs)?;
    let blocks = if let Some(splice_context) = inputs.splice_context.as_ref() {
        let spliced = splice_transparent_bounded_blocks(
            &shielded_blocks,
            inputs.order,
            inputs.bounded.kept_blocks,
            splice_context,
        )?;
        splice_context.2.admit_verified()?;
        spliced
    } else {
        shielded_blocks
    };
    inputs.sh_runs.admit_verified()?;
    Ok(blocks)
}

fn decode_shielded_bounded_blocks(
    inputs: &BoundedBlocksDecodeInputs,
) -> Result<Vec<EncodedBlock>, PostgresStoreError> {
    let sh_verified = inputs.sh_idx.verified_for_plan(&inputs.bounded.plan)?;

    let effective_order = if inputs.splice_context.is_some() {
        HeightOrder::Ascending
    } else {
        inputs.order
    };
    let mut scratch = ShieldedReadScratch::default();
    let mut acc = zinder_segments::shielded::index::ShieldedBlocksAccumulator::with_capacity(
        inputs.bounded.kept_blocks,
    );
    let steps: Box<dyn Iterator<Item = &zinder_segments::ShieldedReadStep>> = match effective_order
    {
        HeightOrder::Ascending => Box::new(inputs.bounded.plan.steps().iter()),
        HeightOrder::Descending => Box::new(inputs.bounded.plan.steps().iter().rev()),
    };
    for step in steps {
        let (slab, backing_bytes) = inputs.sh_runs.shared_slab(step.slab_byte_range())?;
        inputs
            .sh_idx
            .verify_and_decode_shared_slab_into_blocks(
                ShieldedSlabDecodeRequest {
                    step,
                    fetched: ShieldedFetchedSlab::from_shared(slab, sh_verified),
                    selection: inputs.selection,
                    order: effective_order,
                },
                backing_bytes,
                &mut scratch,
                &mut acc,
            )
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
            })?;
    }
    acc.finish()
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()))
}

fn splice_transparent_bounded_blocks(
    shielded_blocks: &[EncodedBlock],
    order: HeightOrder,
    kept_blocks: usize,
    splice_context: &SpliceContext,
) -> Result<Vec<EncodedBlock>, PostgresStoreError> {
    let (sup_idx, splice_plan, sup_runs, splice_selection) = splice_context;
    let payloads: Vec<Bytes> = shielded_blocks.iter().map(EncodedBlock::payload).collect();
    let row_range = splice_plan.row_index_range();
    let raw_rows = sup_idx.slice(row_range, ArtifactFamily::CompactBlock)?;
    let verified_rows = sup_idx
        .authenticate_row_index_slice(SupplementRowIndexSlice::new(row_range.offset, raw_rows))
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    let header = sup_idx.header();
    let mut out = Vec::with_capacity(kept_blocks);
    let mut splice_scratch = SpliceScratch::default();
    let chunk_steps: Box<dyn Iterator<Item = &zinder_segments::SupplementSpliceChunkStep>> =
        match order {
            HeightOrder::Ascending => Box::new(splice_plan.chunks().iter()),
            HeightOrder::Descending => Box::new(splice_plan.chunks().iter().rev()),
        };
    for splice_step in chunk_steps {
        let decode_step = splice_step.decode_step();
        let decoded_chunk = splice_step
            .compressed_range()
            .map(|r| {
                let bytes = sup_runs.slice(r, ArtifactFamily::CompactBlock)?;
                sup_idx
                    .verify_and_decode_chunk(decode_step, bytes, verified_rows)
                    .map_err(|err| {
                        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
                    })
            })
            .transpose()?;
        let mut emit =
            |block: EncodedBlock| -> Result<(), zinder_segments::SettledSupplementSegmentError> {
                out.push(block);
                Ok(())
            };
        splice_chunk_rows_ordered(
            SpliceChunkRowsParams {
                header: &header,
                verified_rows,
                row_range: decode_step.row_range(),
                first_row: splice_plan.first_row(),
                shielded_payloads: &payloads,
                decoded_chunk: decoded_chunk.as_deref(),
                selection: *splice_selection,
                order,
            },
            &mut splice_scratch,
            &mut emit,
        )
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    }
    Ok(out)
}

/// Decodes replay facts (`CanonicalBlockFacts`) from a settled supplement section paired with headers.
pub(crate) async fn read_settled_replay_facts_section(
    target: SegmentReadTarget<'_>,
    section: BlockHeightRange,
    headers: Vec<BlockHeaderArtifact>,
) -> Result<Vec<CanonicalBlockFacts>, PostgresStoreError> {
    let sup_idx = target
        .cache
        .supplement_index(target.blob_store, target.network, target.desc)
        .await?;
    let sup_plan = sup_idx
        .plan_block_range(section.start, section.end)
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    let (sup_key, sup_len, _) = target.desc.supplement_pin(target.network).ok_or_else(|| {
        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, "missing supplement pin")
    })?;
    let sup_ranges: Vec<_> = sup_plan
        .chunks()
        .iter()
        .map(zinder_segments::SupplementChunkReadStep::compressed_range)
        .collect();
    let sup_runs = fetch_coalesced_ranges(
        (target.cache, target.blob_store),
        sup_key,
        sup_len,
        &sup_ranges,
        ArtifactFamily::CompactBlock,
    )
    .await?;

    tokio::task::spawn_blocking(move || {
        let rows_bytes = sup_idx.slice(sup_plan.row_index_range(), ArtifactFamily::CompactBlock)?;
        let verified_rows = sup_idx
            .authenticate_row_index_slice(SupplementRowIndexSlice::new(
                sup_plan.row_index_range().offset,
                rows_bytes,
            ))
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
            })?;
        let mut records = Vec::with_capacity(headers.len());
        for step in sup_plan.chunks() {
            let bytes = sup_runs.slice(step.compressed_range(), ArtifactFamily::CompactBlock)?;
            let decoded = sup_idx
                .verify_and_decode_chunk(step, bytes, verified_rows)
                .map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
                })?;
            records.extend(decoded);
        }
        if headers.len() != records.len() {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::CompactBlock,
                "block headers count disagrees with supplement replay records",
            ));
        }
        let facts = headers
            .into_iter()
            .zip(records)
            .map(|(header, record)| {
                reconstruct_canonical_block_facts(header, &record).map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
                })
            })
            .collect::<Result<_, _>>()?;
        sup_runs.admit_verified()?;
        Ok(facts)
    })
    .await
    .map_err(|err| PostgresStoreError::SegmentCodec {
        reason: format!("replay facts decode worker failed: {err}"),
    })?
}

struct RawBlockFrame {
    index: Arc<ResidentIndex<SettledRawBlockSegmentIndex>>,
    plan: RawBlockReadPlan,
    pin: RawBlockSegmentPin,
}

impl RawBlockFrame {
    async fn plan(
        target: SegmentReadTarget<'_>,
        height: BlockHeight,
    ) -> Result<Self, PostgresStoreError> {
        let index = target
            .cache
            .raw_block_index(target.blob_store, target.network, target.desc)
            .await?;
        let plan = index
            .plan_block_read(height)
            .map_err(|error| raw_block_corrupt(&error))?;
        let pin = target.desc.raw_block_pin().ok_or_else(|| {
            PostgresStoreError::corrupt(ArtifactFamily::BlockBlob, "missing raw-block segment pin")
        })?;
        Ok(Self { index, plan, pin })
    }

    async fn fetch(
        &self,
        target: SegmentReadTarget<'_>,
        range: ByteRange,
    ) -> Result<CoalescedRuns, PostgresStoreError> {
        fetch_coalesced_ranges(
            (target.cache, target.blob_store),
            self.pin.key,
            self.pin.byte_len,
            &[range],
            ArtifactFamily::BlockBlob,
        )
        .await
    }

    fn checked_block(&self, runs: &CoalescedRuns) -> Result<Vec<u8>, PostgresStoreError> {
        let frame_bytes = runs.slice(self.plan.slab_byte_range(), ArtifactFamily::BlockBlob)?;
        let block = self
            .index
            .verify_and_decode_block(&self.plan, self.verified_rows()?, frame_bytes)
            .map_err(|error| raw_block_corrupt(&error))?;
        runs.admit_verified()?;
        Ok(block)
    }

    fn verified_rows(&self) -> Result<VerifiedRawBlockRowIndexSlice<'_>, PostgresStoreError> {
        let range = self.plan.row_index_byte_range();
        let rows = self.index.slice(range, ArtifactFamily::BlockBlob)?;
        self.index
            .authenticate_row_index_slice(RawBlockRowIndexSlice::new(range.offset, rows))
            .map_err(|error| raw_block_corrupt(&error))
    }
}

fn raw_block_corrupt(error: &zinder_segments::SettledRawBlockSegmentError) -> PostgresStoreError {
    let family = if matches!(
        error,
        zinder_segments::SettledRawBlockSegmentError::ChainLinkage(_)
    ) {
        ArtifactFamily::BlockHeader
    } else {
        ArtifactFamily::BlockBlob
    };
    PostgresStoreError::corrupt(family, error.to_string())
}

/// A header hash authenticates only the header. Never admit a fetched prefix
/// as a verified block range, even if it happened to cover the entire frame.
pub(crate) async fn read_settled_consensus_header(
    target: SegmentReadTarget<'_>,
    header: &BlockHeaderArtifact,
) -> Result<Vec<u8>, PostgresStoreError> {
    let frame = RawBlockFrame::plan(target, header.height).await?;
    // Cross-upgrade proofs reuse activation headers. Plan first so that a
    // previously rejected row cannot be served from the header cache.
    let cache = target.cache.headers.get_or_init(HeaderCache::new);
    let key = (
        frame.pin.key,
        BlockId::new(header.height, header.block_hash),
    );
    let cached = cache.entries.lock().get(&key).cloned();
    if let Some(bytes) = cached {
        return Ok(bytes);
    }
    let range = frame.index.consensus_header_range(&frame.plan);
    let runs = frame.fetch(target, range).await?;
    let expected = header.clone();
    let (frame, prefix) = cache
        .decode(move || {
            let bytes = runs.slice(range, ArtifactFamily::BlockBlob)?;
            let prefix = frame
                .index
                .verify_consensus_header_prefix(
                    &frame.plan,
                    frame.verified_rows()?,
                    bytes,
                    &expected,
                )
                .map_err(|error| raw_block_corrupt(&error))?;
            Ok((frame, prefix))
        })
        .await?;
    let bytes = if let Some(bytes) = prefix {
        bytes
    } else {
        let runs = frame.fetch(target, frame.plan.slab_byte_range()).await?;
        let expected = header.clone();
        cache
            .decode(move || {
                let bytes = runs.slice(frame.plan.slab_byte_range(), ArtifactFamily::BlockBlob)?;
                let header = frame
                    .index
                    .verify_consensus_header_frame(
                        &frame.plan,
                        frame.verified_rows()?,
                        bytes,
                        &expected,
                    )
                    .map_err(|error| raw_block_corrupt(&error))?;
                runs.admit_verified()?;
                Ok(header)
            })
            .await?
    };
    let _ = cache.entries.lock().put(key, bytes.clone());
    Ok(bytes)
}

/// Decodes one consensus raw block blob from a `ZSBLKB01` settled segment.
pub(crate) async fn read_settled_block_blob(
    target: SegmentReadTarget<'_>,
    header: &BlockHeaderArtifact,
) -> Result<BlockBlobArtifact, PostgresStoreError> {
    let frame = RawBlockFrame::plan(target, header.height).await?;
    let range = frame.plan.slab_byte_range();
    let runs = frame.fetch(target, range).await?;
    let expected_height = header.height;
    let expected_hash = header.block_hash;
    let expected_parent = header.parent_hash;
    tokio::task::spawn_blocking(move || {
        let raw_block_bytes = frame.checked_block(&runs)?;
        Ok(BlockBlobArtifact {
            height: expected_height,
            block_hash: expected_hash,
            parent_hash: expected_parent,
            raw_block_bytes,
        })
    })
    .await
    .map_err(|err| PostgresStoreError::SegmentCodec {
        reason: format!("raw block decode worker failed: {err}"),
    })?
}

/// Decodes consensus transaction blobs from one `ZSBLKB01` settled segment.
///
/// Requests are grouped by `block_height` so each block slab is fetched,
/// decompressed, and verified once regardless of how many transactions are
/// requested from it.
pub(crate) async fn read_settled_tx_blobs_for_segment(
    target: SegmentReadTarget<'_>,
    by_block: BTreeMap<BlockHeight, Vec<(usize, TransactionLocation)>>,
) -> Result<Vec<(usize, TransactionBlobArtifact)>, PostgresStoreError> {
    if by_block.is_empty() {
        return Ok(Vec::new());
    }
    let raw_idx = target
        .cache
        .raw_block_index(target.blob_store, target.network, target.desc)
        .await?;
    let Some(pin) = target.desc.raw_block_pin() else {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::TransactionBlob,
            "missing raw-block segment pin",
        ));
    };

    let mut block_plans = Vec::with_capacity(by_block.len());
    let mut ranges = Vec::with_capacity(by_block.len());
    let mut total_txs = 0_usize;
    for (height, requests) in by_block {
        let block_plan = raw_idx.plan_block_read(height).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::TransactionBlob, err.to_string())
        })?;
        ranges.push(block_plan.slab_byte_range());
        let mut tx_plans = Vec::with_capacity(requests.len());
        for (slot_idx, loc) in requests {
            let tx_plan = raw_idx
                .plan_tx_read(loc.block_height, loc.tx_index_in_block)
                .map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::TransactionBlob, err.to_string())
                })?;
            tx_plans.push((slot_idx, loc, tx_plan));
        }
        total_txs += tx_plans.len();
        block_plans.push(PlannedBlockTxReads {
            block_plan,
            tx_plans,
        });
    }

    let runs = fetch_coalesced_ranges(
        (target.cache, target.blob_store),
        pin.key,
        pin.byte_len,
        &ranges,
        ArtifactFamily::TransactionBlob,
    )
    .await?;

    tokio::task::spawn_blocking(move || {
        decode_settled_tx_blobs_for_segment(&raw_idx, &runs, &block_plans, total_txs)
    })
    .await
    .map_err(|err| PostgresStoreError::SegmentCodec {
        reason: format!("raw tx decode worker failed: {err}"),
    })?
}

struct PlannedBlockTxReads {
    block_plan: RawBlockReadPlan,
    tx_plans: Vec<(
        usize,
        TransactionLocation,
        zinder_segments::RawTransactionReadPlan,
    )>,
}

fn decode_settled_tx_blobs_for_segment(
    raw_idx: &ResidentIndex<SettledRawBlockSegmentIndex>,
    runs: &CoalescedRuns,
    block_plans: &[PlannedBlockTxReads],
    total_txs: usize,
) -> Result<Vec<(usize, TransactionBlobArtifact)>, PostgresStoreError> {
    let mut decoded = Vec::with_capacity(total_txs);
    for PlannedBlockTxReads {
        block_plan,
        tx_plans,
    } in block_plans
    {
        let row_bytes = raw_idx.slice(
            block_plan.row_index_byte_range(),
            ArtifactFamily::TransactionBlob,
        )?;
        let frame_bytes = runs.slice(
            block_plan.slab_byte_range(),
            ArtifactFamily::TransactionBlob,
        )?;
        let verified_rows = raw_idx
            .authenticate_row_index_slice(RawBlockRowIndexSlice::new(
                block_plan.row_index_byte_range().offset,
                row_bytes,
            ))
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::TransactionBlob, err.to_string())
            })?;
        let decoded_block = raw_idx
            .verify_and_decode_block(block_plan, verified_rows, frame_bytes)
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::TransactionBlob, err.to_string())
            })?;
        for (slot_idx, loc, tx_plan) in tx_plans {
            let tx_bytes = raw_idx.slice(
                tx_plan.tx_table_byte_range(),
                ArtifactFamily::TransactionBlob,
            )?;
            let verified_txs = raw_idx
                .authenticate_tx_table_slice(RawBlockTxTableSlice::new(
                    tx_plan.tx_table_byte_range().offset,
                    tx_bytes,
                ))
                .map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::TransactionBlob, err.to_string())
                })?;
            let raw_transaction_bytes = raw_idx
                .verify_and_decode_tx_from_block(tx_plan, &decoded_block, verified_txs)
                .map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::TransactionBlob, err.to_string())
                })?;
            decoded.push((
                *slot_idx,
                TransactionBlobArtifact::new(*loc, raw_transaction_bytes),
            ));
        }
    }
    runs.admit_verified()?;
    Ok(decoded)
}

/// The storage tier a compact block range read loads blocks from.
#[derive(Clone, Copy)]
pub(crate) enum RangeTier {
    /// Live-tail rows whose payloads the read fetched from `PostgreSQL`.
    Live,
    /// Blocks the read loaded from settled segments.
    Settled,
}

/// Counts payloads loaded by a range read. A size probe alone has no payload.
pub(crate) fn count_range_blocks_loaded(tier: RangeTier, blocks: usize) {
    let tier = match tier {
        RangeTier::Live => "live",
        RangeTier::Settled => "settled",
    };
    metrics::counter!(
        "zinder_postgres_compact_range_blocks_loaded_total", "tier" => tier
    )
    .increment(u64::try_from(blocks).unwrap_or(u64::MAX));
}

/// Bounded accumulator building `EncodedCompactBlockRange` across settled segments and live tail.
pub(crate) struct EncodedRangeAccumulator {
    pub(crate) request: EncodedCompactBlockRangeRequest,
    first_link: Option<EncodedCompactBlockLink>,
    continuity: RangeContinuity,
    block_count: usize,
    kept_bytes: usize,
    blocks_out: Vec<EncodedBlock>,
    batcher: Option<zinder_proto::compat::lightwalletd::EncodedBlockBatcher>,
}

impl EncodedRangeAccumulator {
    pub(crate) fn new(
        request: EncodedCompactBlockRangeRequest,
        settled_read_end: BlockHeight,
    ) -> Self {
        let batcher = match request.output {
            EncodedCompactBlockOutput::Blocks => None,
            EncodedCompactBlockOutput::BatchedFrames { opening_frame } => {
                Some(zinder_proto::compat::lightwalletd::EncodedBlockBatcher::new(opening_frame))
            }
        };
        Self {
            request,
            first_link: None,
            continuity: RangeContinuity::new(request.range, request.order, settled_read_end),
            block_count: 0,
            kept_bytes: 0,
            blocks_out: Vec::new(),
            batcher,
        }
    }

    pub(crate) fn begin_plan(&mut self, settled_read_end: BlockHeight) {
        self.continuity.settled_read_end = settled_read_end;
    }

    pub(crate) fn segment_budget(&self) -> ShieldedRangeByteBudget {
        ShieldedRangeByteBudget {
            max_bytes: self.remaining_bytes(),
            allow_oversized_first: self.block_count == 0,
            enforce_wire_fee_limit: self.request.enforce_wire_fee_limit,
        }
    }

    pub(crate) const fn remaining_bytes(&self) -> usize {
        self.request.max_bytes.saturating_sub(self.kept_bytes)
    }

    pub(crate) const fn is_budget_spent(&self) -> bool {
        self.block_count > 0 && self.kept_bytes >= self.request.max_bytes
    }

    pub(crate) fn would_exceed_budget(&self, incoming_bytes: usize) -> bool {
        self.block_count > 0
            && (self.kept_bytes >= self.request.max_bytes
                || self.kept_bytes.saturating_add(incoming_bytes) > self.request.max_bytes)
    }

    /// Returns whether the read goes on to the stored blocks at `range`.
    ///
    /// It stops once the budget is spent. Otherwise `range` must start at the
    /// next height in request order, so a later start names that height as
    /// absent.
    pub(crate) fn reaches(&self, range: BlockHeightRange) -> Result<bool, PostgresStoreError> {
        if self.is_budget_spent() {
            return Ok(false);
        }
        self.continuity
            .require_next(leading_height(self.request.order, range))?;
        Ok(true)
    }

    /// Fails when the stored blocks ran out before the far end of the range
    /// while budget remained, naming the first height missing from the store.
    pub(crate) fn require_reached_end(&self) -> Result<(), PostgresStoreError> {
        if self.is_budget_spent() {
            return Ok(());
        }
        self.continuity.require_complete()
    }

    pub(crate) fn push_settled_blocks(
        &mut self,
        blocks: Vec<EncodedBlock>,
        first_link: EncodedCompactBlockLink,
        last_link: EncodedCompactBlockLink,
        kept_native_bytes: usize,
    ) -> Result<(), PostgresStoreError> {
        let span = match self.request.order {
            HeightOrder::Ascending => {
                BlockHeightRange::inclusive(first_link.height, last_link.height)
            }
            HeightOrder::Descending => {
                BlockHeightRange::inclusive(last_link.height, first_link.height)
            }
        };
        if blocks.is_empty() || blocks.len() != span.into_iter().len() {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::CompactBlock,
                "settled compact block count differs from the encoded span",
            ));
        }
        self.continuity.push(first_link, last_link)?;
        if self.first_link.is_none() {
            self.first_link = Some(first_link);
        }
        self.block_count = self.block_count.saturating_add(blocks.len());
        self.kept_bytes = self.kept_bytes.saturating_add(kept_native_bytes);
        match &mut self.batcher {
            Some(batcher) => {
                for block in blocks {
                    batcher.push_block(block);
                }
            }
            None => self.blocks_out.extend(blocks),
        }
        Ok(())
    }

    /// Appends the live-tail row stored at `height` unless the budget stops
    /// the read first. Once the budget is spent, the read does not look at
    /// the row, so a missing height past that point fails the next read.
    #[cfg(test)]
    pub(crate) fn push_live_tail_row(
        &mut self,
        height: BlockHeight,
        compact_block_bytes: Option<&[u8]>,
        compact_block_proto: &[u8],
    ) -> Result<bool, PostgresStoreError> {
        if !self.reaches(BlockHeightRange::inclusive(height, height))? {
            return Ok(false);
        }
        let Some(compact_block_bytes) = compact_block_bytes else {
            return Ok(false);
        };
        let approx_bytes = compact_block_bytes.len();
        if self.would_exceed_budget(approx_bytes) {
            return Ok(false);
        }
        let (link, encoded) = decode_and_encode_live_tail_row(
            compact_block_bytes,
            compact_block_proto,
            self.live_tail_encode_options(),
        )?;
        self.record_live_tail_block(link, encoded, approx_bytes)
    }

    /// Async counterpart to [`Self::push_live_tail_row`] that offloads decoding
    /// and wire splicing onto `spawn_blocking` once the combined input exceeds
    /// `64 KiB`, matching `RocksDB`'s Tokio worker-fairness discipline.
    pub(crate) async fn push_live_tail_row_async(
        &mut self,
        height: BlockHeight,
        compact_block_bytes: Option<&[u8]>,
        compact_block_proto: &[u8],
    ) -> Result<bool, PostgresStoreError> {
        const LIVE_TAIL_DECODE_OFFLOAD_THRESHOLD_BYTES: usize = 64 * 1024;
        if !self.reaches(BlockHeightRange::inclusive(height, height))? {
            return Ok(false);
        }
        let Some(compact_block_bytes) = compact_block_bytes else {
            return Ok(false);
        };
        let approx_bytes = compact_block_bytes.len();
        if self.would_exceed_budget(approx_bytes) {
            return Ok(false);
        }
        let options = self.live_tail_encode_options();
        let total_input_bytes = compact_block_bytes
            .len()
            .saturating_add(compact_block_proto.len());
        let (link, encoded) = if total_input_bytes > LIVE_TAIL_DECODE_OFFLOAD_THRESHOLD_BYTES {
            let cb_owned = compact_block_bytes.to_vec();
            let proto_owned = compact_block_proto.to_vec();
            tokio::task::spawn_blocking(move || {
                decode_and_encode_live_tail_row(&cb_owned, &proto_owned, options)
            })
            .await
            .map_err(|err| PostgresStoreError::Config {
                reason: format!("live-tail compact block decode task failed: {err}"),
            })??
        } else {
            decode_and_encode_live_tail_row(compact_block_bytes, compact_block_proto, options)?
        };
        self.record_live_tail_block(link, encoded, approx_bytes)
    }

    fn live_tail_encode_options(&self) -> LiveTailEncodeOptions {
        LiveTailEncodeOptions {
            selection: self.request.selection,
            splice_selection: CompactBlockSpliceSelection::range(
                self.request.include_transparent,
                self.request.include_pq_transparent,
            ),
            enforce_wire_fee_limit: self.request.enforce_wire_fee_limit,
        }
    }

    fn record_live_tail_block(
        &mut self,
        link: EncodedCompactBlockLink,
        encoded: EncodedBlock,
        approx_bytes: usize,
    ) -> Result<bool, PostgresStoreError> {
        self.continuity.push(link, link)?;
        if self.first_link.is_none() {
            self.first_link = Some(link);
        }
        self.block_count = self.block_count.saturating_add(1);
        self.kept_bytes = self.kept_bytes.saturating_add(approx_bytes);
        match &mut self.batcher {
            Some(batcher) => batcher.push_block(encoded),
            None => self.blocks_out.push(encoded),
        }
        Ok(!self.is_budget_spent())
    }

    pub(crate) fn finish(self) -> Option<EncodedCompactBlockRange> {
        let first_link = self.first_link?;
        let last_link = self.continuity.last()?;
        let low = first_link.height.min(last_link.height);
        let high = first_link.height.max(last_link.height);
        let covered = BlockHeightRange::inclusive(low, high);
        let payload = match self.batcher {
            Some(batcher) => EncodedCompactBlockPayload::BatchedFrames(batcher.finish()),
            None => EncodedCompactBlockPayload::Blocks(self.blocks_out),
        };
        Some(EncodedCompactBlockRange {
            payload,
            covered,
            first_link,
            last_link,
            block_count: self.block_count,
        })
    }
}

#[derive(Clone, Copy)]
struct LiveTailEncodeOptions {
    selection: ShieldedProjectionSelection,
    splice_selection: CompactBlockSpliceSelection,
    enforce_wire_fee_limit: bool,
}

fn decode_and_encode_live_tail_row(
    compact_block_bytes: &[u8],
    compact_block_proto: &[u8],
    options: LiveTailEncodeOptions,
) -> Result<(EncodedCompactBlockLink, EncodedBlock), PostgresStoreError> {
    let cb = zinder_store::decode_compact_block_artifact(compact_block_bytes).map_err(|err| {
        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
    })?;
    let link = compact_block_link(&cb);
    let encoded = encode_live_compact_block(
        &cb,
        compact_block_proto,
        options.selection,
        options.splice_selection,
        options.enforce_wire_fee_limit,
    )?;
    Ok((link, encoded))
}

/// Produces one gRPC-framed `EncodedBlock` from stored live-tail bytes matching projection/splice options.
pub(crate) fn encode_live_compact_block(
    cb: &CompactBlock,
    compact_block_proto: &[u8],
    selection: ShieldedProjectionSelection,
    splice_selection: CompactBlockSpliceSelection,
    enforce_wire_fee_limit: bool,
) -> Result<EncodedBlock, PostgresStoreError> {
    if enforce_wire_fee_limit {
        for tx in cb.transactions() {
            if let Some(fee) = tx.data.fee_zat
                && u32::try_from(fee).is_err()
            {
                return Err(PostgresStoreError::corrupt(
                    ArtifactFamily::CompactBlock,
                    "compact transaction fee exceeds u32",
                ));
            }
        }
    }
    let effective_splice = if selection.nullifiers_only {
        CompactBlockSpliceSelection::DEFAULT_NULLIFIERS
    } else {
        CompactBlockSpliceSelection::range(
            splice_selection.include_transparent,
            splice_selection.include_pq_transparent,
        )
    };
    let passthrough =
        is_passthrough_shielded_block_wire(compact_block_proto, selection).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    if selection == ShieldedProjectionSelection::DEFAULT_SHIELDED || passthrough {
        return frame_or_splice_unframed_proto(cb, compact_block_proto, effective_splice);
    }
    let mut framed_projected = Vec::new();
    project_shielded_block_wire(compact_block_proto, selection, &mut framed_projected).map_err(
        |err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()),
    )?;
    if effective_splice.include_transparent || effective_splice.include_pq_transparent {
        let transparent = transparent_supplement_from_compact(cb);
        if !transparent.is_empty() {
            let unframed = framed_projected
                .get(EncodedBlock::PREFIX_LEN..)
                .ok_or_else(|| {
                    PostgresStoreError::corrupt(
                        ArtifactFamily::CompactBlock,
                        "projected compact block frame missing length prefix",
                    )
                })?;
            return zinder_segments::splice_compact_block_wire(
                unframed,
                &transparent,
                effective_splice,
            )
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
            });
        }
    }
    finish_encoded_frame(framed_projected)
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()))
}

fn frame_or_splice_unframed_proto(
    cb: &CompactBlock,
    unframed_proto: &[u8],
    splice_selection: CompactBlockSpliceSelection,
) -> Result<EncodedBlock, PostgresStoreError> {
    if splice_selection.include_transparent || splice_selection.include_pq_transparent {
        let transparent = transparent_supplement_from_compact(cb);
        if !transparent.is_empty() {
            return zinder_segments::splice_compact_block_wire(
                unframed_proto,
                &transparent,
                splice_selection,
            )
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
            });
        }
    }
    let mut framed = Vec::with_capacity(EncodedBlock::PREFIX_LEN + unframed_proto.len());
    let len_u32 = u32::try_from(unframed_proto.len()).map_err(|_| {
        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, "compact block exceeds u32")
    })?;
    framed.push(0);
    framed.extend_from_slice(&len_u32.to_be_bytes());
    framed.extend_from_slice(unframed_proto);
    finish_encoded_frame(framed)
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()))
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;
    use zinder_canonical_facts::{
        CanonicalBlockFacts, CanonicalBlockFactsDigestVersion,
        CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
        CanonicalTransactionFacts, SerializedBytesDigest,
    };
    use zinder_core::{
        BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId, CompactBlock,
        CompactChainMetadata, CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction,
        CompactTransaction, CompactTransactionData, CompactTransparentOutput, LockTime, Network,
        PrivacyShape, TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
        TransactionPublicFacts, TransactionVersion, UnsupportedSection,
    };
    use zinder_proto::compat::lightwalletd::EncodedBlock;
    use zinder_proto::wire::decode_projected_block_nullifiers;
    use zinder_segment_store::FsSegmentBlobStore;
    use zinder_segments::shielded::encode_default_shielded_block_with_options;
    use zinder_segments::supplement::transparent_supplement_from_compact;
    use zinder_segments::{ShieldedProjectionSelection, splice_compact_block_wire};
    use zinder_store::{
        CompactBlockSpliceSelection, EncodedCompactBlockLink, EncodedCompactBlockOutput,
        EncodedCompactBlockPayload, EncodedCompactBlockRange, EncodedCompactBlockRangeRequest,
        HeightOrder, RawBlobRetention,
    };

    use super::{
        EncodedRangeAccumulator, RangeContinuity, SegmentIndexCache, SegmentReadTarget,
        SettledSegmentDescriptor, encode_live_compact_block, read_settled_encoded_compact_block,
        read_settled_encoded_section,
    };
    use crate::PostgresStoreError;
    use crate::segment_sealer::{
        SealBatchParams, SettledSegmentBlock, seal_settled_segments, upload_sealed_bundles,
    };

    type TestOutcome<T = ()> = Result<T, Box<dyn std::error::Error>>;

    #[tokio::test]
    async fn cancelled_proof_holds_its_running_header_decoder() -> TestOutcome {
        let cache = std::sync::Arc::new(super::HeaderCache::new());
        let before = cache.decoders.available_permits();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, finish) = tokio::sync::oneshot::channel();
        let worker = std::sync::Arc::clone(&cache);
        let query = tokio::spawn(async move {
            worker
                .decode(move || {
                    let _ = entered.send(());
                    let _ = finish.blocking_recv();
                    Ok(())
                })
                .await
        });
        started.await?;
        query.abort();
        assert!(query.await.is_err());
        assert_eq!(cache.decoders.available_permits(), before - 1);
        let _ = release.send(());
        let _all = cache.decoders.acquire_many(u32::try_from(before)?).await?;
        Ok(())
    }

    /// Encodes a shielded payload whose transactions carry `indexes`, each
    /// with one Sapling output whose commitment is filled with its index.
    fn replay_payload_with_indexes(indexes: &[u64]) -> Vec<u8> {
        use prost::Message as _;
        use zinder_proto::compat::lightwalletd::{
            ChainMetadata, CompactBlock, CompactSaplingOutput, CompactTx,
        };
        CompactBlock {
            height: 7,
            hash: vec![1; 32],
            prev_hash: vec![2; 32],
            vtx: indexes
                .iter()
                .map(|&index| CompactTx {
                    index,
                    outputs: vec![CompactSaplingOutput {
                        cmu: vec![u8::try_from(index).unwrap_or(u8::MAX); 32],
                        ..CompactSaplingOutput::default()
                    }],
                    ..CompactTx::default()
                })
                .collect(),
            chain_metadata: Some(ChainMetadata::default()),
            ..CompactBlock::default()
        }
        .encode_to_vec()
    }

    #[test]
    fn replay_decoder_rejects_reversed_and_duplicate_transaction_indexes() {
        for indexes in [&[3, 1][..], &[2, 2][..]] {
            let decoded = super::ReplayBlockCommitments::from_shielded_payload(
                &replay_payload_with_indexes(indexes),
            );
            assert!(
                matches!(&decoded, Err(err) if err.to_string().contains("not strictly ascending")),
                "indexes {indexes:?} must be refused",
            );
        }
    }

    #[test]
    fn replay_decoder_keeps_noncontiguous_transactions_in_block_order() -> TestOutcome {
        let decoded =
            super::ReplayBlockCommitments::from_shielded_payload(&replay_payload_with_indexes(&[
                0, 3, 7,
            ]))?;
        assert_eq!(decoded.sapling, vec![[0; 32], [3; 32], [7; 32]]);
        assert!(decoded.orchard.is_empty() && decoded.ironwood.is_empty());
        Ok(())
    }

    #[test]
    fn verified_page_cache_evicts_by_bytes_with_true_lru_and_skips_oversized_entries() {
        let overhead = super::PAGE_CACHE_ENTRY_OVERHEAD_BYTES;
        let cache = super::AlignedSlabPageCache::new(2 * overhead + 5);
        let object = zinder_segment_store::SegmentBlobKey::of_content(b"123456789");
        let first = (object, 0);
        let second = (object, 1);
        let third = (object, 2);
        cache.admit(first, bytes::Bytes::from_static(b"123"));
        cache.admit(second, bytes::Bytes::from_static(b"45"));
        // Touching `first` promotes it to MRU, so admitting `third` evicts `second`.
        assert!(cache.get(first).is_some());
        cache.admit(third, bytes::Bytes::from_static(b"67"));
        cache.admit(
            (object, 3),
            bytes::Bytes::from(vec![b'x'; 2 * overhead + 9]),
        );
        assert_eq!(cache.get(first).as_deref(), Some(b"123".as_slice()));
        assert!(cache.get(second).is_none());
        assert_eq!(cache.get(third).as_deref(), Some(b"67".as_slice()));
        assert_eq!(cache.ready.lock().bytes, 2 * overhead + 5);
    }

    #[tokio::test]
    async fn concurrent_identical_page_fills_share_bytes_until_validation() -> TestOutcome {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let cache = super::AlignedSlabPageCache::new(super::PAGE_CACHE_ENTRY_OVERHEAD_BYTES + 8);
        let key = (zinder_segment_store::SegmentBlobKey::of_content(b"abcd"), 0);
        let fetches = AtomicUsize::new(0);
        let fetch = || async {
            fetches.fetch_add(1, Ordering::Relaxed);
            tokio::task::yield_now().await;
            Ok(bytes::Bytes::from_static(b"abcd"))
        };
        let (first, second) =
            tokio::try_join!(cache.fetch(key, fetch()), cache.fetch(key, fetch()))?;
        assert_eq!(first.bytes, second.bytes);
        assert!(cache.get(key).is_none());
        let third = cache.fetch(key, fetch()).await?;
        assert_eq!(third.bytes, first.bytes);
        assert_eq!(fetches.load(Ordering::Relaxed), 1);

        // A failed validation leaves the next read free to retry the object store.
        drop((first, second, third));
        assert!(cache.flights.lock().is_empty());
        let retry = cache.fetch(key, fetch()).await?;
        assert_eq!(fetches.load(Ordering::Relaxed), 2);
        cache.admit(key, retry.bytes.clone());
        assert_eq!(cache.get(key), Some(retry.bytes));
        Ok(())
    }

    fn hash_with_tag(height_num: u32) -> zinder_core::BlockHash {
        let mut bytes = [0xA0; 32];
        bytes[..4].copy_from_slice(&height_num.to_le_bytes());
        zinder_core::BlockHash::from_bytes(bytes)
    }

    fn shielded_block_fixture(
        height_num: u32,
        include_transparent: bool,
    ) -> TestOutcome<(CompactBlock, CanonicalBlockFacts)> {
        let height = BlockHeight::new(height_num);
        let block_hash = hash_with_tag(height_num);
        let parent_hash = if height_num == 1 {
            Network::ZcashTestnet.genesis_hash()
        } else {
            hash_with_tag(height_num - 1)
        };
        let seed = u8::try_from(height_num % 200)
            .unwrap_or(1)
            .saturating_add(7);
        let mut txs = Vec::new();
        if include_transparent {
            txs.push(CompactTransaction {
                index: 0,
                transaction_id: TransactionId::from_bytes([seed; 32]),
                data: CompactTransactionData {
                    fee_zat: Some(0),
                    transparent_outputs: vec![CompactTransparentOutput {
                        value_zat: 42_000,
                        script_pub_key: vec![0x76, 0xa9],
                    }],
                    ..CompactTransactionData::default()
                },
            });
        }
        txs.push(CompactTransaction {
            index: u64::try_from(txs.len())?,
            transaction_id: TransactionId::from_bytes([seed.wrapping_add(1); 32]),
            data: CompactTransactionData {
                fee_zat: Some(500),
                sapling_spends: vec![CompactSaplingSpend {
                    nullifier: [seed.wrapping_add(2); 32],
                }],
                sapling_outputs: vec![CompactSaplingOutput {
                    commitment: [seed.wrapping_add(3); 32],
                    ephemeral_key: [seed.wrapping_add(4); 32],
                    ciphertext: [seed.wrapping_add(5); 52],
                }],
                ..CompactTransactionData::default()
            },
        });
        txs.push(CompactTransaction {
            index: u64::try_from(txs.len())?,
            transaction_id: TransactionId::from_bytes([seed.wrapping_add(6); 32]),
            data: CompactTransactionData {
                fee_zat: Some(700),
                orchard_actions: vec![CompactShieldedAction {
                    nullifier: [seed.wrapping_add(7); 32],
                    commitment: [seed.wrapping_add(8); 32],
                    ephemeral_key: [seed.wrapping_add(9); 32],
                    ciphertext: [seed.wrapping_add(10); 52],
                }],
                ..CompactTransactionData::default()
            },
        });

        let compact = CompactBlock::new(
            BlockId::new(height, block_hash),
            parent_hash,
            1_700_000_000 + height_num,
            txs,
            CompactChainMetadata {
                sapling_commitment_tree_size: height_num * 2,
                orchard_commitment_tree_size: height_num * 3,
                ironwood_commitment_tree_size: 0,
            },
        )?;
        let facts = build_facts_for_compact(&compact);
        Ok((compact, facts))
    }

    fn build_facts_for_compact(compact: &CompactBlock) -> CanonicalBlockFacts {
        let tx_facts = compact
            .transactions()
            .iter()
            .map(|tx| CanonicalTransactionFacts {
                public_facts: TransactionPublicFacts {
                    transaction_id: tx.transaction_id,
                    auth_digest: None,
                    wtxid: None,
                    version: TransactionVersion::Unsupported {
                        effective_version: 0,
                        version_group_id: None,
                    },
                    consensus_branch_id: None,
                    lock_time: LockTime::Unlocked,
                    expiry_height: None,
                    size_bytes: 1,
                    counts: TransactionComponentCounts::EMPTY,
                    orchard_value_balance_zat: None,
                    orchard_anchor: None,
                    ironwood_value_balance_zat: None,
                    privacy_shape: PrivacyShape::Unclassified,
                    is_coinbase: false,
                    unsupported_sections: vec![UnsupportedSection::FutureVersionHeader],
                    explicit_fee_zat: None,
                    zip233_amount_zat: None,
                },
                serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[1, 2]),
                intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
                transparent_inputs: Vec::new(),
                transparent_outputs: Vec::new(),
                post_quantum_inputs: Vec::new(),
                lockbox_deposits: Vec::new(),
            })
            .collect();
        let header = BlockHeaderArtifact::new(
            compact.height(),
            compact.block_hash(),
            compact.previous_block_hash(),
            [0x11; 32],
            [0x22; 32],
            i64::from(compact.time()),
            0x1f07_ffff,
            [0x33; 32],
            4,
            128,
        );
        CanonicalBlockFacts {
            block_header: header,
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[9, 8]),
            transactions: tx_facts,
        }
    }

    fn assert_single_grpc_frame(block: &EncodedBlock) -> TestOutcome {
        let raw = block.as_length_prefixed();
        let payload = block.payload();
        assert_eq!(raw.len(), EncodedBlock::PREFIX_LEN + payload.len());
        assert_eq!(raw[0], 0);
        let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]);
        assert_eq!(usize::try_from(len)?, payload.len());
        Ok(())
    }

    #[test]
    fn encode_live_compact_block_nullifiers_produces_single_valid_frame() -> TestOutcome {
        let (cb1, _) = shielded_block_fixture(1, true)?;
        let proto1 = encode_default_shielded_block_with_options(&cb1, true)?.payload;
        let transparent1 = transparent_supplement_from_compact(&cb1);

        let range_nf = encode_live_compact_block(
            &cb1,
            &proto1,
            ShieldedProjectionSelection::DEFAULT_NULLIFIERS,
            CompactBlockSpliceSelection::DEFAULT_NULLIFIERS,
            true,
        )?;
        let range_nf_ignore_transparent = encode_live_compact_block(
            &cb1,
            &proto1,
            ShieldedProjectionSelection::DEFAULT_NULLIFIERS,
            CompactBlockSpliceSelection::range(true, false),
            true,
        )?;
        assert_single_grpc_frame(&range_nf)?;
        assert_eq!(
            range_nf.as_length_prefixed(),
            range_nf_ignore_transparent.as_length_prefixed()
        );

        let decoded = decode_projected_block_nullifiers(&range_nf.payload())?;
        assert_eq!(decoded.transactions.len(), 2);
        assert_eq!(decoded.transactions[0].index, 1);
        assert_eq!(decoded.transactions[0].sapling_nullifiers.len(), 1);
        assert_eq!(decoded.transactions[1].index, 2);
        assert_eq!(decoded.transactions[1].orchard_nullifiers.len(), 1);

        let unary_nf = splice_compact_block_wire(
            &proto1,
            &transparent1,
            CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
        )?;
        assert_single_grpc_frame(&unary_nf)?;
        assert!(unary_nf.payload().len() > range_nf.payload().len());
        let decoded_unary = decode_projected_block_nullifiers(&unary_nf.payload())?;
        assert_eq!(decoded_unary.transactions.len(), 2);
        Ok(())
    }

    async fn seal_fixture_segment(
        blob_store: &std::sync::Arc<dyn zinder_segment_store::SegmentBlobStore>,
        fixtures: Vec<(CompactBlock, CanonicalBlockFacts)>,
    ) -> TestOutcome<SettledSegmentDescriptor> {
        let initial_seq = CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::V1,
        )
        .finish();
        let blocks: Vec<SettledSegmentBlock> = fixtures
            .into_iter()
            .map(|(compact_block, facts)| SettledSegmentBlock {
                block_digest: facts.digest(CanonicalBlockFactsDigestVersion::CURRENT),
                facts,
                compact_block,
                raw_block_bytes: None,
                raw_tx_slices: None,
            })
            .collect();
        let (bundles, _) = seal_settled_segments(
            SealBatchParams {
                network: Network::ZcashTestnet,
                raw_blob_retention: RawBlobRetention::None,
                segment_blocks: 10,
                max_segment_bytes: 16 * 1024 * 1024,
                preceding_sequence_digest: initial_seq,
            },
            blocks,
        )
        .await?;
        assert_eq!(bundles.len(), 1);
        upload_sealed_bundles(blob_store, &bundles).await?;
        let bundle = &bundles[0];
        Ok(SettledSegmentDescriptor {
            start_height: bundle.start_height,
            end_height: bundle.end_block.height,
            end_hash: bundle.end_block.hash,
            modules_mask: bundle.modules_mask,
            shielded_content_key: bundle.shielded.key,
            shielded_file_sha256: bundle.shielded.file_sha256,
            shielded_index_sha256: bundle.shielded.index_sha256,
            shielded_byte_len: bundle.shielded.byte_len,
            supplement_content_key: Some(bundle.supplement.key),
            supplement_file_sha256: Some(bundle.supplement.file_sha256),
            supplement_index_sha256: Some(bundle.supplement.index_sha256),
            supplement_byte_len: Some(bundle.supplement.byte_len),
            raw_block_content_key: None,
            raw_block_file_sha256: None,
            raw_block_index_sha256: None,
            raw_block_byte_len: None,
        })
    }

    #[tokio::test]
    async fn settled_commitment_projection_matches_lossless_blocks_without_supplements()
    -> TestOutcome {
        let (cb1, facts1) = shielded_block_fixture(1, true)?;
        let (cb2, facts2) = shielded_block_fixture(2, false)?;
        let dir = TempDir::new()?;
        let blob_store: std::sync::Arc<dyn zinder_segment_store::SegmentBlobStore> =
            std::sync::Arc::new(FsSegmentBlobStore::open(dir.path())?);
        let desc = seal_fixture_segment(&blob_store, vec![(cb1, facts1), (cb2, facts2)]).await?;
        let cache = SegmentIndexCache::new(4, super::DEFAULT_SETTLED_RANGE_CACHE_BYTES);
        let section = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(2));
        let mut target = SegmentReadTarget {
            desc: &desc,
            cache: &cache,
            blob_store: &*blob_store,
            network: Network::ZcashTestnet,
        };
        let lossless = super::read_settled_compact_blocks_section(target, section).await?;
        let mut shielded_only = desc.clone();
        shielded_only.supplement_content_key = None;
        target.desc = &shielded_only;
        let projected = super::read_settled_commitments(target, section).await?;
        assert_eq!(projected.len(), lossless.len());
        for (notes, block) in projected.iter().zip(lossless) {
            assert_eq!(
                notes.block,
                BlockId::new(block.height(), block.block_hash())
            );
            assert_eq!(notes.previous_hash, block.previous_block_hash());
            assert!(
                notes
                    .sapling
                    .iter()
                    .copied()
                    .eq(block.transactions().iter().flat_map(|tx| tx
                        .data
                        .sapling_outputs
                        .iter()
                        .map(|output| output.commitment)))
            );
            assert!(
                notes
                    .orchard
                    .iter()
                    .copied()
                    .eq(block.transactions().iter().flat_map(|tx| tx
                        .data
                        .orchard_actions
                        .iter()
                        .map(|action| action.commitment)))
            );
            assert!(
                notes
                    .ironwood
                    .iter()
                    .copied()
                    .eq(block.transactions().iter().flat_map(|tx| tx
                        .data
                        .ironwood_actions
                        .iter()
                        .map(|action| action.commitment)))
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn settled_unary_and_range_nullifier_projection_matches_wire_splice() -> TestOutcome {
        let (cb1, facts1) = shielded_block_fixture(1, true)?;
        let (cb2, facts2) = shielded_block_fixture(2, false)?;
        let proto1 = encode_default_shielded_block_with_options(&cb1, true)?.payload;
        let proto2 = encode_default_shielded_block_with_options(&cb2, true)?.payload;
        let transparent1 = transparent_supplement_from_compact(&cb1);

        let dir = TempDir::new()?;
        let blob_store: std::sync::Arc<dyn zinder_segment_store::SegmentBlobStore> =
            std::sync::Arc::new(FsSegmentBlobStore::open(dir.path())?);
        let desc = seal_fixture_segment(&blob_store, vec![(cb1, facts1), (cb2, facts2)]).await?;
        let cache = SegmentIndexCache::new(4, super::DEFAULT_SETTLED_RANGE_CACHE_BYTES);
        let target = SegmentReadTarget {
            cache: &cache,
            blob_store: &*blob_store,
            network: Network::ZcashTestnet,
            desc: &desc,
        };

        for (h, sel, expected) in [
            (
                1,
                CompactBlockSpliceSelection::FULL_BLOCK,
                splice_compact_block_wire(
                    &proto1,
                    &transparent1,
                    CompactBlockSpliceSelection::FULL_BLOCK,
                )?,
            ),
            (
                1,
                CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
                splice_compact_block_wire(
                    &proto1,
                    &transparent1,
                    CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
                )?,
            ),
            (
                2,
                CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
                splice_compact_block_wire(
                    &proto2,
                    &[],
                    CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
                )?,
            ),
        ] {
            let actual =
                read_settled_encoded_compact_block(target, BlockHeight::new(h), sel).await?;
            assert_single_grpc_frame(&actual)?;
            assert_eq!(actual.as_length_prefixed(), expected.as_length_prefixed());
        }

        let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(2));
        let mut acc = EncodedRangeAccumulator::new(
            EncodedCompactBlockRangeRequest {
                range,
                order: HeightOrder::Ascending,
                selection: ShieldedProjectionSelection::DEFAULT_NULLIFIERS,
                include_transparent: false,
                include_pq_transparent: false,
                output: EncodedCompactBlockOutput::Blocks,
                max_bytes: usize::MAX,
                enforce_wire_fee_limit: true,
            },
            range.end,
        );
        assert!(read_settled_encoded_section(target, range, &mut acc).await?);
        let finished = acc.finish().ok_or("missing finished range")?;
        let EncodedCompactBlockPayload::Blocks(blocks) = finished.payload else {
            return Err("expected individual blocks".into());
        };
        assert_eq!(blocks.len(), 2);
        for (idx, expected_indices) in [(0usize, vec![1u64, 2]), (1usize, vec![0u64, 1])] {
            assert_single_grpc_frame(&blocks[idx])?;
            let decoded = decode_projected_block_nullifiers(&blocks[idx].payload())?;
            let actual_indices: Vec<u64> = decoded.transactions.iter().map(|t| t.index).collect();
            assert_eq!(actual_indices, expected_indices);
        }
        Ok(())
    }

    /// Stored live-tail columns of one fixture block: its height, compact
    /// artifact bytes, and shielded wire payload.
    type LiveRow = (BlockHeight, Vec<u8>, Vec<u8>);

    const BOTH_ORDERS: [HeightOrder; 2] = [HeightOrder::Ascending, HeightOrder::Descending];

    fn live_rows(heights: &[u32]) -> TestOutcome<Vec<LiveRow>> {
        heights
            .iter()
            .map(|&height| -> TestOutcome<LiveRow> {
                let (block, _) = shielded_block_fixture(height, true)?;
                let proto = encode_default_shielded_block_with_options(&block, true)?.payload;
                Ok((
                    BlockHeight::new(height),
                    zinder_store::encode_compact_block_artifact(&block),
                    proto,
                ))
            })
            .collect()
    }

    /// Requests heights 2 through 4 as wire blocks with every shielded field.
    fn live_request(order: HeightOrder, max_bytes: usize) -> EncodedCompactBlockRangeRequest {
        EncodedCompactBlockRangeRequest {
            range: BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(4)),
            order,
            selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
            include_transparent: true,
            include_pq_transparent: true,
            output: EncodedCompactBlockOutput::Blocks,
            max_bytes,
            enforce_wire_fee_limit: true,
        }
    }

    /// Appends `rows` in request order, as a read served by the live tail
    /// alone does.
    fn read_live_rows(
        rows: &[LiveRow],
        request: EncodedCompactBlockRangeRequest,
    ) -> Result<Option<EncodedCompactBlockRange>, PostgresStoreError> {
        let mut acc = EncodedRangeAccumulator::new(request, BlockHeight::new(0));
        let mut ordered: Vec<&LiveRow> = rows.iter().collect();
        if request.order == HeightOrder::Descending {
            ordered.reverse();
        }
        for (height, compact, proto) in ordered {
            if !acc.push_live_tail_row(*height, Some(compact), proto)? {
                return Ok(acc.finish());
            }
        }
        acc.require_reached_end()?;
        Ok(acc.finish())
    }

    #[tokio::test]
    async fn push_live_tail_row_async_handles_inline_and_offloaded_rows() -> TestOutcome {
        let small = live_rows(&[2])?;
        let (height, compact, proto) = &small[0];
        let mut acc = EncodedRangeAccumulator::new(
            live_request(HeightOrder::Ascending, usize::MAX),
            BlockHeight::new(0),
        );
        assert!(
            acc.push_live_tail_row_async(*height, Some(compact), proto)
                .await?
        );
        let finished = acc
            .finish()
            .ok_or("small live row should produce a range")?;
        assert_eq!(finished.block_count, 1);

        // Append an unknown length-delimited field so total_input_bytes exceeds
        // the 64 KiB offload threshold while remaining valid protobuf.
        let mut large_proto = proto.clone();
        let padding_len = 65 * 1024;
        prost::encoding::encode_key(
            99,
            prost::encoding::WireType::LengthDelimited,
            &mut large_proto,
        );
        prost::encoding::encode_varint(padding_len as u64, &mut large_proto);
        large_proto.resize(large_proto.len() + padding_len, 0u8);

        let mut large_acc = EncodedRangeAccumulator::new(
            live_request(HeightOrder::Ascending, usize::MAX),
            BlockHeight::new(0),
        );
        assert!(
            large_acc
                .push_live_tail_row_async(*height, Some(compact), &large_proto)
                .await?
        );
        let large_finished = large_acc
            .finish()
            .ok_or("offloaded >64 KiB live row should produce a range")?;
        assert_eq!(large_finished.block_count, 1);
        Ok(())
    }

    #[test]
    fn live_tail_range_names_the_first_missing_height() -> TestOutcome {
        let healthy = live_rows(&[2, 3, 4])?;
        for order in BOTH_ORDERS {
            let nullifier_frames = EncodedCompactBlockRangeRequest {
                selection: ShieldedProjectionSelection::DEFAULT_NULLIFIERS,
                output: EncodedCompactBlockOutput::BatchedFrames {
                    opening_frame: true,
                },
                ..live_request(order, usize::MAX)
            };
            for request in [live_request(order, usize::MAX), nullifier_frames] {
                let read = read_live_rows(&healthy, request)?.ok_or("a complete range")?;
                assert_eq!(read.block_count, 3);
                assert_eq!(read.covered, request.range);
                for (stored, missing) in [(&[3, 4], 2), (&[2, 4], 3), (&[2, 3], 4)] {
                    let outcome = read_live_rows(&live_rows(stored)?, request);
                    assert!(
                        matches!(
                            &outcome,
                            Err(PostgresStoreError::PublicationRefused { reason })
                                if *reason == format!("compact block at height {missing} is absent")
                        ),
                        "{order:?} read of {stored:?} returned {outcome:?}"
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn live_tail_gap_past_the_spent_budget_leaves_the_earlier_page_intact() -> TestOutcome {
        let rows = live_rows(&[2, 4])?;
        for (order, kept) in [(HeightOrder::Ascending, 2), (HeightOrder::Descending, 4)] {
            let read = read_live_rows(&rows, live_request(order, 1))?.ok_or("the first block")?;
            assert_eq!(read.block_count, 1);
            assert_eq!(read.first_link.height, BlockHeight::new(kept));
        }
        Ok(())
    }

    #[test]
    fn live_tail_row_holding_another_block_is_corrupt() -> TestOutcome {
        // The row stored at height 3 holds block 4.
        let mut rows = live_rows(&[2, 4, 4])?;
        rows[1].0 = BlockHeight::new(3);
        for order in BOTH_ORDERS {
            assert!(matches!(
                read_live_rows(&rows, live_request(order, usize::MAX)),
                Err(PostgresStoreError::ArtifactCorrupt { .. })
            ));
        }
        Ok(())
    }

    #[test]
    fn settled_runs_link_across_segment_boundaries() -> TestOutcome {
        let link = |height: u32| EncodedCompactBlockLink {
            height: BlockHeight::new(height),
            block_hash: hash_with_tag(height),
            previous_block_hash: hash_with_tag(height - 1),
        };
        let range = BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(9));
        let mut ascending = RangeContinuity::new(range, HeightOrder::Ascending, range.end);
        ascending.push(link(2), link(5))?;
        assert!(matches!(
            ascending.require_next(BlockHeight::new(7)),
            Err(PostgresStoreError::ArtifactCorrupt { .. })
        ));
        ascending.require_next(BlockHeight::new(6))?;
        ascending.push(link(6), link(9))?;
        ascending.require_complete()?;

        let mut descending = RangeContinuity::new(range, HeightOrder::Descending, range.end);
        descending.push(link(9), link(6))?;
        assert!(matches!(
            descending.push(link(4), link(2)),
            Err(PostgresStoreError::ArtifactCorrupt { .. })
        ));
        assert!(matches!(
            descending.require_complete(),
            Err(PostgresStoreError::ArtifactCorrupt { .. })
        ));
        Ok(())
    }

    #[derive(Debug)]
    struct CountingBlobStore {
        inner: std::sync::Arc<dyn zinder_segment_store::SegmentBlobStore>,
        range_reads: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl zinder_segment_store::SegmentBlobStore for CountingBlobStore {
        async fn put(
            &self,
            key: zinder_segment_store::SegmentBlobKey,
            content: bytes::Bytes,
        ) -> Result<(), zinder_segment_store::SegmentBlobError> {
            self.inner.put(key, content).await
        }

        async fn head(
            &self,
            key: zinder_segment_store::SegmentBlobKey,
        ) -> Result<Option<u64>, zinder_segment_store::SegmentBlobError> {
            self.inner.head(key).await
        }

        async fn read_range(
            &self,
            key: zinder_segment_store::SegmentBlobKey,
            expected_len: u64,
            offset: u64,
            len: usize,
        ) -> Result<bytes::Bytes, zinder_segment_store::SegmentBlobError> {
            self.range_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.inner.read_range(key, expected_len, offset, len).await
        }

        async fn verify(
            &self,
            key: zinder_segment_store::SegmentBlobKey,
            expected_len: u64,
        ) -> Result<(), zinder_segment_store::SegmentBlobError> {
            self.inner.verify(key, expected_len).await
        }

        async fn usage(
            &self,
        ) -> Result<
            Option<zinder_segment_store::SegmentBlobStoreUsage>,
            zinder_segment_store::SegmentBlobError,
        > {
            self.inner.usage().await
        }
    }

    async fn seal_two_block_raw_segment(
        backing: &std::sync::Arc<dyn zinder_segment_store::SegmentBlobStore>,
        b1_txs: [&[u8]; 3],
        b2_txs: [&[u8]; 3],
    ) -> TestOutcome<SettledSegmentDescriptor> {
        let initial_seq = CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::V1,
        )
        .finish();
        let build_raw = |txs: [&[u8]; 3]| {
            let mut raw = Vec::new();
            let mut slices = Vec::new();
            for tx in txs {
                let offset = u32::try_from(raw.len()).unwrap_or(0);
                let len = u32::try_from(tx.len()).unwrap_or(0);
                raw.extend_from_slice(tx);
                slices.push(zinder_segments::RawBlockTransactionSlice::new(offset, len));
            }
            (raw, slices)
        };
        let (b1_raw, b1_slices) = build_raw(b1_txs);
        let (b2_raw, b2_slices) = build_raw(b2_txs);
        let (b1_compact, b1_facts) = shielded_block_fixture(1, true)?;
        let (b2_compact, b2_facts) = shielded_block_fixture(2, true)?;
        let blocks = vec![
            SettledSegmentBlock {
                block_digest: b1_facts.digest(CanonicalBlockFactsDigestVersion::CURRENT),
                facts: b1_facts,
                compact_block: b1_compact,
                raw_block_bytes: Some(b1_raw),
                raw_tx_slices: Some(b1_slices),
            },
            SettledSegmentBlock {
                block_digest: b2_facts.digest(CanonicalBlockFactsDigestVersion::CURRENT),
                facts: b2_facts,
                compact_block: b2_compact,
                raw_block_bytes: Some(b2_raw),
                raw_tx_slices: Some(b2_slices),
            },
        ];
        let (bundles, _) = seal_settled_segments(
            SealBatchParams {
                network: Network::ZcashTestnet,
                raw_blob_retention: RawBlobRetention::All,
                segment_blocks: 10,
                max_segment_bytes: 16 * 1024 * 1024,
                preceding_sequence_digest: initial_seq,
            },
            blocks,
        )
        .await?;
        upload_sealed_bundles(backing, &bundles).await?;
        let bundle = &bundles[0];
        let raw_bundle = bundle
            .raw_block
            .as_ref()
            .ok_or("All retention must seal ZSBLKB01")?;
        Ok(SettledSegmentDescriptor {
            start_height: bundle.start_height,
            end_height: bundle.end_block.height,
            end_hash: bundle.end_block.hash,
            modules_mask: bundle.modules_mask,
            shielded_content_key: bundle.shielded.key,
            shielded_file_sha256: bundle.shielded.file_sha256,
            shielded_index_sha256: bundle.shielded.index_sha256,
            shielded_byte_len: bundle.shielded.byte_len,
            supplement_content_key: Some(bundle.supplement.key),
            supplement_file_sha256: Some(bundle.supplement.file_sha256),
            supplement_index_sha256: Some(bundle.supplement.index_sha256),
            supplement_byte_len: Some(bundle.supplement.byte_len),
            raw_block_content_key: Some(raw_bundle.key),
            raw_block_file_sha256: Some(raw_bundle.file_sha256),
            raw_block_index_sha256: Some(raw_bundle.index_sha256),
            raw_block_byte_len: Some(raw_bundle.byte_len),
        })
    }

    #[tokio::test]
    async fn grouped_settled_tx_blobs_coalesce_and_decode_each_block_once() -> TestOutcome {
        use std::collections::BTreeMap;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use zinder_core::TransactionLocation;

        let dir = tempfile::tempdir()?;
        let backing: std::sync::Arc<dyn zinder_segment_store::SegmentBlobStore> =
            std::sync::Arc::new(FsSegmentBlobStore::open(dir.path())?);
        let b1_txs: [&[u8]; 3] = [b"b1-tx0-coinbase", b"b1-tx1-payload!", b"b1-tx2-spend!!!"];
        let b2_txs: [&[u8]; 3] = [b"b2-tx0-coinbase", b"b2-tx1-shielded", b"b2-tx2-orchard!"];
        let desc = seal_two_block_raw_segment(&backing, b1_txs, b2_txs).await?;

        let cache = super::SegmentIndexCache::new(4, super::DEFAULT_SETTLED_RANGE_CACHE_BYTES);
        let counting = CountingBlobStore {
            inner: backing,
            range_reads: AtomicUsize::new(0),
        };
        // Warm the raw-block index so the counter measures only slab range fetches.
        let _ = cache
            .raw_block_index(&counting, Network::ZcashTestnet, &desc)
            .await?;
        counting.range_reads.store(0, Ordering::Relaxed);

        // Request 5 transactions across 2 blocks (3 in block 1 including a duplicate,
        // 2 in block 2) with scrambled slot indices.
        let tx_loc = |height: u32, idx: u32, tag: u8| TransactionLocation {
            transaction_id: zinder_core::TransactionId::from_bytes([tag; 32]),
            block_height: BlockHeight::new(height),
            block_hash: hash_with_tag(height),
            tx_index_in_block: idx,
            serialized_bytes_sha256: Some([tag; 32]),
        };
        let mut by_block: BTreeMap<BlockHeight, Vec<(usize, TransactionLocation)>> =
            BTreeMap::new();
        by_block.insert(
            BlockHeight::new(1),
            vec![
                (4, tx_loc(1, 2, 0x12)),
                (0, tx_loc(1, 0, 0x10)),
                (2, tx_loc(1, 2, 0x12)),
            ],
        );
        by_block.insert(
            BlockHeight::new(2),
            vec![(3, tx_loc(2, 1, 0x21)), (1, tx_loc(2, 0, 0x20))],
        );

        let decoded = super::read_settled_tx_blobs_for_segment(
            super::SegmentReadTarget {
                cache: &cache,
                blob_store: &counting,
                network: Network::ZcashTestnet,
                desc: &desc,
            },
            by_block,
        )
        .await?;

        // All 5 transactions were fetched via one coalesced range read (instead of 5).
        assert_eq!(counting.range_reads.load(Ordering::Relaxed), 1);
        assert_eq!(decoded.len(), 5);

        let mut by_slot = vec![None; 5];
        for (slot, artifact) in decoded {
            by_slot[slot] = Some(artifact.raw_transaction_bytes);
        }
        assert_eq!(by_slot[0].as_deref(), Some(b1_txs[0]));
        assert_eq!(by_slot[1].as_deref(), Some(b2_txs[0]));
        assert_eq!(by_slot[2].as_deref(), Some(b1_txs[2]));
        assert_eq!(by_slot[3].as_deref(), Some(b2_txs[1]));
        assert_eq!(by_slot[4].as_deref(), Some(b1_txs[2]));
        Ok(())
    }
}

#[cfg(test)]
mod index_cache_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    fn sample_index() -> ResidentIndex<i32> {
        ResidentIndex {
            decoded: 42,
            decoded_bytes: 0,
            raw: Bytes::new(),
            offset: 0,
        }
    }

    #[test]
    fn resident_index_cache_promotes_hits_and_rejects_oversized_entries() {
        let new_index = |len| {
            Arc::new(ResidentIndex {
                decoded_bytes: 0,
                decoded: (),
                raw: Bytes::from(vec![0; len]),
                offset: 0,
            })
        };
        let keys = [1, 2, 3, 4].map(|tag| SegmentBlobKey::from_sha256([tag; 32]));
        let index = new_index(32);
        let mut cache = BoundedIndexLru::new(usize::MAX, index.resident_bytes() * 2);
        for key in &keys[..2] {
            let _ = cache.insert(*key, Arc::clone(&index));
        }
        assert!(cache.get(&keys[0]).is_some());
        let _ = cache.insert(keys[2], Arc::clone(&index));
        assert!(cache.get(&keys[1]).is_none());
        let _ = cache.insert(keys[3], new_index(1024));
        assert!(cache.get(&keys[3]).is_none());
        assert!(cache.get(&keys[0]).is_some());
        assert!(cache.get(&keys[2]).is_some());
    }

    #[tokio::test]
    async fn concurrent_cold_index_reads_share_one_load() -> eyre::Result<()> {
        let cache = IndexCache::new(1, MIB);
        let key = SegmentBlobKey::from_sha256([1; 32]);
        let loads = AtomicUsize::new(0);
        let load = || async {
            loads.fetch_add(1, Ordering::Relaxed);
            tokio::task::yield_now().await;
            Ok(sample_index())
        };
        let (first, second, third) = tokio::try_join!(
            cache.get_or_load(key, load()),
            cache.get_or_load(key, load()),
            cache.get_or_load(key, load()),
        )?;
        assert_eq!(first.decoded, 42);
        assert!(Arc::ptr_eq(&first, &second));
        assert!(Arc::ptr_eq(&first, &third));
        assert_eq!(loads.load(Ordering::Relaxed), 1);
        assert!(cache.flights.lock().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn failed_index_load_can_be_retried() -> eyre::Result<()> {
        let cache = IndexCache::new(1, MIB);
        let key = SegmentBlobKey::from_sha256([2; 32]);
        let failure = cache
            .get_or_load(key, async { Err(PostgresStoreError::Cancelled) })
            .await;
        assert!(matches!(failure, Err(PostgresStoreError::Cancelled)));
        assert!(cache.flights.lock().is_empty());
        let index = cache.get_or_load(key, async { Ok(sample_index()) }).await?;
        assert_eq!(index.decoded, 42);
        Ok(())
    }

    #[test]
    fn page_cache_get_promotes_lru_and_charges_per_entry_overhead() {
        let payload_len = 256;
        let entry_charge = payload_len + PAGE_CACHE_ENTRY_OVERHEAD_BYTES;
        // Budget fits exactly 2 entries (including per-entry overhead).
        let cache = AlignedSlabPageCache::new(entry_charge * 2);
        let key_a = (SegmentBlobKey::from_sha256([1; 32]), 0);
        let key_b = (SegmentBlobKey::from_sha256([2; 32]), 0);
        let key_c = (SegmentBlobKey::from_sha256([3; 32]), 0);

        cache.admit(key_a, Bytes::from(vec![0xaa; payload_len]));
        cache.admit(key_b, Bytes::from(vec![0xbb; payload_len]));
        assert_eq!(cache.ready.lock().bytes, entry_charge * 2);

        // Hitting A must promote it to MRU so inserting C evicts B, not A.
        assert!(cache.get(key_a).is_some());
        cache.admit(key_c, Bytes::from(vec![0xcc; payload_len]));

        assert!(cache.get(key_a).is_some(), "promoted key A must remain");
        assert!(
            cache.get(key_b).is_none(),
            "least-recently-used key B must be evicted"
        );
        assert!(
            cache.get(key_c).is_some(),
            "newly admitted key C must remain"
        );
        assert_eq!(cache.ready.lock().bytes, entry_charge * 2);

        // Verify per-entry overhead rejects an entry whose payload alone fits
        // the budget but payload + overhead exceeds it.
        let tight_cache = AlignedSlabPageCache::new(PAGE_CACHE_ENTRY_OVERHEAD_BYTES);
        tight_cache.admit(key_a, Bytes::from_static(b"x"));
        assert!(tight_cache.get(key_a).is_none());
    }
}

#[cfg(test)]
mod aligned_page_cache_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::sync::Notify;

    use super::*;

    #[derive(Debug)]
    struct RecordingBlobStore {
        blobs: HashMap<SegmentBlobKey, Bytes>,
        reads: Mutex<Vec<(u64, usize)>>,
        gate: Option<(Arc<Notify>, Arc<Notify>, AtomicUsize)>,
    }

    impl RecordingBlobStore {
        fn new(key: SegmentBlobKey, payload: Bytes) -> Self {
            let mut blobs = HashMap::new();
            let _ = blobs.insert(key, payload);
            Self {
                blobs,
                reads: Mutex::new(Vec::new()),
                gate: None,
            }
        }

        fn with_barrier(key: SegmentBlobKey, payload: Bytes) -> (Self, Arc<Notify>, Arc<Notify>) {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let mut store = Self::new(key, payload);
            store.gate = Some((
                Arc::clone(&entered),
                Arc::clone(&release),
                AtomicUsize::new(0),
            ));
            (store, entered, release)
        }

        fn recorded_reads(&self) -> Vec<(u64, usize)> {
            self.reads.lock().clone()
        }

        fn clear_reads(&self) {
            self.reads.lock().clear();
        }
    }

    #[async_trait::async_trait]
    impl SegmentBlobStore for RecordingBlobStore {
        async fn put(
            &self,
            _key: SegmentBlobKey,
            _content: Bytes,
        ) -> Result<(), zinder_segment_store::SegmentBlobError> {
            Ok(())
        }

        async fn head(
            &self,
            key: SegmentBlobKey,
        ) -> Result<Option<u64>, zinder_segment_store::SegmentBlobError> {
            Ok(self.blobs.get(&key).map(|blob| blob.len() as u64))
        }

        async fn read_range(
            &self,
            key: SegmentBlobKey,
            _expected_len: u64,
            offset: u64,
            len: usize,
        ) -> Result<Bytes, zinder_segment_store::SegmentBlobError> {
            self.reads.lock().push((offset, len));
            if let Some((entered, release, calls)) = &self.gate
                && calls.fetch_add(1, Ordering::Relaxed) == 0
            {
                entered.notify_one();
                release.notified().await;
            }
            let blob = self.blobs.get(&key).ok_or_else(|| {
                zinder_segment_store::SegmentBlobError::Missing {
                    key,
                    location: "recording-blob-store".to_owned(),
                }
            })?;
            let start = usize::try_from(offset).unwrap_or(usize::MAX);
            let slice = blob.get(start..start.saturating_add(len)).ok_or(
                zinder_segment_store::SegmentBlobError::InvalidRange {
                    key,
                    expected_len: blob.len() as u64,
                    offset,
                    len,
                },
            )?;
            Ok(Bytes::copy_from_slice(slice))
        }

        async fn verify(
            &self,
            _key: SegmentBlobKey,
            _expected_len: u64,
        ) -> Result<(), zinder_segment_store::SegmentBlobError> {
            Ok(())
        }

        async fn usage(
            &self,
        ) -> Result<
            Option<zinder_segment_store::SegmentBlobStoreUsage>,
            zinder_segment_store::SegmentBlobError,
        > {
            Ok(None)
        }
    }

    fn synthetic_blob(len: usize) -> Bytes {
        let raw: Vec<u8> = (0..len)
            .map(|idx| u8::try_from((idx.wrapping_mul(31).wrapping_add(7)) & 0xff).unwrap_or(0))
            .collect();
        Bytes::from(raw)
    }

    #[test]
    fn aligned_page_cache_promotes_hits_with_true_lru_recency() {
        let key = SegmentBlobKey::from_sha256([0xaa; 32]);
        let cache =
            AlignedSlabPageCache::new(2 * (SLAB_PAGE_BYTES + PAGE_CACHE_ENTRY_OVERHEAD_BYTES));
        let page = |tag: u8| Bytes::from(vec![tag; SLAB_PAGE_BYTES]);

        cache.admit((key, 0), page(1));
        cache.admit((key, 1), page(2));
        // Access page 0 via get() so page 1 becomes the LRU victim.
        assert!(cache.get((key, 0)).is_some());
        cache.admit((key, 2), page(3));

        assert!(cache.get((key, 0)).is_some());
        assert!(cache.get((key, 1)).is_none());
        assert!(cache.get((key, 2)).is_some());
    }

    #[tokio::test]
    async fn aligned_page_cache_handles_1mib_alignment_cross_page_and_verified_admission()
    -> eyre::Result<()> {
        let total_len = 2 * SLAB_PAGE_BYTES + (SLAB_PAGE_BYTES / 2);
        let blob = synthetic_blob(total_len);
        let key = SegmentBlobKey::from_sha256([0xbb; 32]);
        let store = RecordingBlobStore::new(key, blob.clone());
        let index_cache = SegmentIndexCache::new(4, 4 * SLAB_PAGE_BYTES);

        let intra = ByteRange::new(128, 512);
        let cross = ByteRange::new(SLAB_PAGE_BYTES_U64 - 128, 384);
        let tail = ByteRange::new(2 * SLAB_PAGE_BYTES_U64 + 64, 256);

        let runs = fetch_coalesced_ranges(
            (&index_cache, &store),
            key,
            total_len as u64,
            &[intra, cross, tail],
            ArtifactFamily::CompactBlock,
        )
        .await?;

        assert_eq!(
            store.recorded_reads(),
            vec![
                (0, SLAB_PAGE_BYTES),
                (SLAB_PAGE_BYTES_U64, SLAB_PAGE_BYTES),
                (2 * SLAB_PAGE_BYTES_U64, SLAB_PAGE_BYTES / 2),
            ]
        );
        assert_eq!(
            runs.slice(intra, ArtifactFamily::CompactBlock)?,
            &blob[128..640]
        );
        assert_eq!(
            runs.slice(cross, ArtifactFamily::CompactBlock)?,
            &blob[SLAB_PAGE_BYTES - 128..SLAB_PAGE_BYTES + 256]
        );
        assert_eq!(
            runs.slice(tail, ArtifactFamily::CompactBlock)?,
            &blob[2 * SLAB_PAGE_BYTES + 64..2 * SLAB_PAGE_BYTES + 320]
        );
        // Unverified pages must not enter the cache before admit_verified().
        assert!(index_cache.pages.get((key, 0)).is_none());

        runs.admit_verified()?;
        store.clear_reads();

        // Reading different offsets inside already-cached 1 MiB pages issues 0 blob reads.
        let other_offset = ByteRange::new(4096, 1024);
        let other_cross = ByteRange::new(SLAB_PAGE_BYTES_U64 - 32, 96);
        let cached_runs = fetch_coalesced_ranges(
            (&index_cache, &store),
            key,
            total_len as u64,
            &[other_offset, other_cross],
            ArtifactFamily::CompactBlock,
        )
        .await?;
        assert_eq!(store.recorded_reads(), Vec::<(u64, usize)>::new());
        assert_eq!(
            cached_runs.slice(other_offset, ArtifactFamily::CompactBlock)?,
            &blob[4096..5120]
        );
        assert_eq!(
            cached_runs.slice(other_cross, ArtifactFamily::CompactBlock)?,
            &blob[SLAB_PAGE_BYTES - 32..SLAB_PAGE_BYTES + 64]
        );
        Ok(())
    }

    #[tokio::test]
    async fn aligned_page_cache_coalesces_concurrent_singleflight_per_page() -> eyre::Result<()> {
        let total_len = SLAB_PAGE_BYTES + 4096;
        let blob = synthetic_blob(total_len);
        let key = SegmentBlobKey::from_sha256([0xcc; 32]);
        let (store, entered, release) = RecordingBlobStore::with_barrier(key, blob.clone());
        let index_cache = SegmentIndexCache::new(4, 4 * SLAB_PAGE_BYTES);

        let range_a = [ByteRange::new(64, 256)];
        let range_b = [ByteRange::new(8192, 512)];
        let read_a = fetch_coalesced_ranges(
            (&index_cache, &store),
            key,
            total_len as u64,
            &range_a,
            ArtifactFamily::CompactBlock,
        );
        let read_b = async {
            entered.notified().await;
            let second = fetch_coalesced_ranges(
                (&index_cache, &store),
                key,
                total_len as u64,
                &range_b,
                ArtifactFamily::CompactBlock,
            );
            tokio::pin!(second);
            let _ = tokio::time::timeout(std::time::Duration::from_millis(5), &mut second).await;
            release.notify_one();
            second.await
        };
        let (runs_a, runs_b) = tokio::try_join!(read_a, read_b)?;

        assert_eq!(store.recorded_reads(), vec![(0, SLAB_PAGE_BYTES)]);
        assert_eq!(
            runs_a.slice(range_a[0], ArtifactFamily::CompactBlock)?,
            &blob[64..320]
        );
        assert_eq!(
            runs_b.slice(range_b[0], ArtifactFamily::CompactBlock)?,
            &blob[8192..8704]
        );
        Ok(())
    }

    #[tokio::test]
    async fn speculative_tail_index_loads_small_medium_and_oversized_indexes() -> eyre::Result<()> {
        const HDR: usize = 32;
        let key = SegmentBlobKey::from_sha256([0xdd; 32]);

        // 1. Blob smaller than 256 KiB: single range read covers both header and index.
        let small_len = 64 * 1024;
        let small_blob = synthetic_blob(small_len);
        let small_store = RecordingBlobStore::new(key, small_blob.clone());
        let (small_hdr, small_tail) =
            read_header_and_speculative_tail::<HDR>(&small_store, key, small_len as u64).await?;
        let small_idx = resolve_speculative_index_bytes(
            &small_store,
            key,
            small_len as u64,
            ByteRange::new((small_len - 4096) as u64, 4096),
            &small_tail,
        )
        .await?;
        assert_eq!(small_hdr, &small_blob[..HDR]);
        assert_eq!(small_idx.as_ref(), &small_blob[small_len - 4096..]);
        assert_eq!(small_store.recorded_reads(), vec![(0, small_len)]);

        // 2. Blob larger than 256 KiB with index fitting inside the 256 KiB tail: 0 fallback reads.
        let medium_len = 512 * 1024;
        let medium_blob = synthetic_blob(medium_len);
        let medium_store = RecordingBlobStore::new(key, medium_blob.clone());
        let (medium_hdr, medium_tail) =
            read_header_and_speculative_tail::<HDR>(&medium_store, key, medium_len as u64).await?;
        let medium_idx = resolve_speculative_index_bytes(
            &medium_store,
            key,
            medium_len as u64,
            ByteRange::new((medium_len - 128 * 1024) as u64, 128 * 1024),
            &medium_tail,
        )
        .await?;
        assert_eq!(medium_hdr, &medium_blob[..HDR]);
        assert_eq!(medium_idx.as_ref(), &medium_blob[medium_len - 128 * 1024..]);
        assert_eq!(medium_store.recorded_reads().len(), 2);

        // 3. Blob larger than 256 KiB with index exceeding 256 KiB: clean fallback fetch.
        let large_idx_len = 300 * 1024;
        let large_store = RecordingBlobStore::new(key, medium_blob.clone());
        let (_, large_tail) =
            read_header_and_speculative_tail::<HDR>(&large_store, key, medium_len as u64).await?;
        let large_idx = resolve_speculative_index_bytes(
            &large_store,
            key,
            medium_len as u64,
            ByteRange::new((medium_len - large_idx_len) as u64, large_idx_len),
            &large_tail,
        )
        .await?;
        assert_eq!(
            large_idx.as_ref(),
            &medium_blob[medium_len - large_idx_len..]
        );
        assert_eq!(large_store.recorded_reads().len(), 3);
        Ok(())
    }
}
