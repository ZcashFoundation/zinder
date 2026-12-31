//! The block methods of `CompactTxStreamer` that both serving modes answer:
//! `GetLightdInfo`, `GetLatestBlock`, `GetBlock`, `GetBlockRange`, and their
//! nullifier variants.
//!
//! Each mode supplies only its canonical reads, through
//! [`CompactBlockReads`]: wallet serving reads through `WalletQueryApi` at its
//! serving pair, and light-wallet serving through the
//! `RocksDbCanonicalReader` of its published generation. A request captures
//! one chain view and makes every read at it, so one response never mixes two
//! chain epochs. A block-range stream reads its first chunk at that view and
//! each later chunk at the view current when it is read, while the chunk
//! before it is sent, as the `block_range` module describes.
//!
//! A chunk's lightwalletd messages are built on the blocking pool, and a
//! chunk whose blocks cannot all be converted sends none of them. Tonic
//! encodes the messages to protobuf on the async runtime as it sends them.

use std::{
    mem::size_of,
    num::{NonZeroU32, NonZeroUsize},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use arc_swap::ArcSwapOption;
use lru::LruCache;
use prost::Message as _;
use tokio::sync::Notify;
use tokio_stream::Stream;
use tonic::{Code, Status};
use tracing::Instrument as _;
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, CanonicalHistoryBounds, ChainEpoch,
    ChainEpochId, CompactBlock, Network, NetworkUpgradeActivations,
    wire::{
        WireDecodeError, decode_internal_block_hash, encode_bip70_chain_name, encode_branch_id_hex,
        encode_internal_block_hash,
    },
};
use zinder_proto::compat::lightwalletd::{self, EncodedBlock, LIGHTWALLETD_PROTOCOL_VERSION};
use zinder_query::ServedNetworkUpgrades;
use zinder_runtime::{Readiness, WalletRpcMetricsLayer};
use zinder_store::{
    CompactBlockSpliceSelection, EncodedCompactBlockRange, EncodedCompactBlockRangeRequest,
    HeightOrder,
};

use crate::block_range::{
    BLOCK_RANGE_CHUNK_MAX_BYTES, BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES, BlockRangeChunks,
    BlockRangeContinuity, BlockRangeResponse, BlockRangeSink, BlockRangeStage,
    BlockRangeStreamLimit, BlockRangeStreamSlot, CHUNK_YIELD_EVERY,
    DEFAULT_MAX_CONCURRENT_BLOCK_RANGE_STREAMS, EncodedRangeReadPermit, FirstChunkHold,
    LOCAL_BLOCK_RANGE_CHUNK_MAX_BYTES, LOCAL_BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES,
    LOCAL_RESIDENT_OPENING_CHUNK_MAX_BYTES, LOCAL_RESIDENT_READ_CHUNK_MAX_BYTES,
    LOCAL_RESIDENT_YIELD_QUANTUM_BYTES, LocalReadLane, MAX_CONSECUTIVE_RESIDENT_WHEN_COLD_WAITING,
    RangeBlock, RangeReadBackend, StreamItemEndsStream, classify_local_read_lane,
};
use crate::compact_block_messages::{CompactBlockShape, ironwood_active_at_or_below};
use crate::encoded_range::{EncodedFrameRangeRead, EncodedRangeRead};
use crate::network_tip_estimate::estimated_network_height;
use crate::node_tip_witness::NodeTipWitness;
use crate::stale_tip::{StaleTipLimit, TipBlockTime, TipBlockTimeCache, unix_now_seconds};
use crate::tip_wait::TipWait;

/// The chain view a chunk read answers at.
pub(crate) enum ChunkView<View> {
    /// The view the request captured, which a stream's first chunk reads so
    /// it answers the bounds the request was checked against.
    Captured(View),
    /// The view current when the read runs, which each later chunk reads:
    /// the hash link, not a pin, proves that it continues the stream.
    Current,
}

/// One chunk read of a block-range stream.
pub(crate) struct ChunkRead<View> {
    /// Heights the read may cover.
    pub(crate) chunk: BlockHeightRange,
    /// The end of `chunk` the read starts from.
    pub(crate) order: HeightOrder,
    /// Stored compact-block bytes the read keeps, except that it always
    /// keeps its first block. Every height of `chunk` is checked against
    /// retained history, however few blocks this keeps.
    pub(crate) max_bytes: usize,
    /// The view the read answers at.
    pub(crate) view: ChunkView<View>,
    /// Cooperative cancellation signal triggered when the caller drops the response.
    pub(crate) cancel: Arc<AtomicBool>,
}

struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Returns the height a block-range stream sends first, which a request must
/// not name above the visible tip.
///
/// An ascending stream sends the lowest height first and stops at the tip
/// when the range reaches above it. A descending stream sends the highest
/// height first, so the range must not start above the tip.
pub(crate) const fn first_height_to_send(
    range: BlockHeightRange,
    is_descending: bool,
) -> BlockHeight {
    if is_descending {
        range.end
    } else {
        range.start
    }
}

/// What a chunk read hands back to the stream's task, which records it.
pub(crate) struct ChunkReadOutcome<Output> {
    /// How long the chunk's storage read took, or `None` when none ran.
    pub(crate) read_duration: Option<Duration>,
    /// What the conversion returned, or why no conversion ran.
    pub(crate) converted: Result<Output, ChunkReadFailure>,
}

/// Outcome of a canonical encoded-range chunk read.
pub(crate) enum EncodedChunkReadOutcome<View> {
    /// The canonical reader returned an encoded slice at `read_at` in `read_duration`.
    Direct {
        read_at: ChainEpoch,
        range: EncodedCompactBlockRange,
        read_duration: Duration,
    },
    /// The canonical reader deferred to [`CompactBlockReads::read_compact_block_chunk`].
    Fallback(ChunkView<View>),
    /// The read failed or stopped before reading a slice.
    Failed {
        read_duration: Option<Duration>,
        failure: ChunkReadFailure,
    },
}

impl<Output> ChunkReadOutcome<Output> {
    /// A read that ended before its storage read ran.
    pub(crate) const fn unread(failure: ChunkReadFailure) -> Self {
        Self {
            read_duration: None,
            converted: Err(failure),
        }
    }
}

/// Why a chunk read converted no block.
pub(crate) enum ChunkReadFailure {
    /// The view the read would answer at serves none of an ascending chunk
    /// or no longer serves every height of a descending one, so nothing was
    /// read. Whether that ends the stream as a reorg or because the range
    /// reached the tip is decided from what the stream already sent.
    TipBelowChunk(ChainEpoch),
    /// The read, or the task that ran it, failed with this status.
    Failed(Status),
}

/// The block a lightwalletd `BlockId` names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RequestedBlock {
    /// The best-chain block at this height.
    Height(BlockHeight),
    /// The best-chain block with this hash.
    Hash(BlockHash),
}

/// The canonical reads the block methods make, as one serving mode answers
/// them.
///
/// Each read fails with the status its request fails with. Reads that wait on
/// storage keep that work off the async runtime; non-waiting resident
/// compact-block range reads may run inline and fall back on a miss.
pub(crate) trait CompactBlockReads: Clone + Send + Sync + 'static {
    /// One captured chain view, which every read of one request answers at.
    type View: Send + Sync + 'static;

    /// Captures the chain view current now, without a storage read.
    fn capture_view(&self) -> impl Future<Output = Result<Self::View, Status>> + Send;

    /// Returns whether this reader serves block ranges from remote PostgreSQL
    /// SQL queries rather than local `RocksDB` and settled-segment storage.
    fn is_postgres(&self) -> bool {
        false
    }

    /// Captures the chain view current now for a probe that exposes no epoch
    /// and reads nothing again by it, such as a tip check or a staleness
    /// check.
    ///
    /// A mode that serves epoch-bound pairs captures it without keeping the
    /// pair readable for pins, so a probe never retains a replaced
    /// generation. A caller must not read by the returned view. The default
    /// captures the current view.
    fn capture_ephemeral_view(&self) -> impl Future<Output = Result<Self::View, Status>> + Send {
        self.capture_view()
    }

    /// Subscribes to publications of newer views, so a request can wait for
    /// the visible tip to advance without polling.
    ///
    /// The receiver reports a change for every view published after this
    /// call, so a caller subscribes before it captures the view it compares.
    /// `None` means the mode publishes no newer views, and no request waits.
    fn subscribe_publications(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        None
    }

    /// Reads the visible tip height current now, for a caller that compares
    /// heights and reads nothing else.
    ///
    /// A mode that serves epoch-bound pairs reads it without keeping the pair
    /// readable for pins. The default captures a view and drops it at once.
    fn peek_visible_tip_height(&self) -> impl Future<Output = Result<BlockHeight, Status>> + Send {
        async {
            let view = self.capture_view().await?;
            Ok(Self::view_chain_epoch(&view).visible_tip_height)
        }
    }

    /// Captures the chain view for one single-shot tip call, such as
    /// `GetLatestBlock` or `GetLightdInfo`, which expose no epoch and read
    /// nothing again by it.
    ///
    /// A mode that serves epoch-bound pairs captures it without keeping the
    /// pair readable for pins, and reads the tip's block time with it. The
    /// default captures the current view and leaves the time to
    /// [`Self::tip_block_time`].
    fn capture_tip(&self) -> impl Future<Output = Result<TipCapture<Self::View>, Status>> + Send {
        async {
            Ok(TipCapture {
                view: self.capture_view().await?,
                block_time_unix_seconds: None,
            })
        }
    }

    /// Returns the chain epoch `view` reads.
    fn view_chain_epoch(view: &Self::View) -> ChainEpoch;

    /// Returns the retained history bounds of `view` when known, enabling the
    /// settled unary block cache for heights at or below `settled_tip_height`.
    fn view_history_bounds(&self, _view: &Self::View) -> Option<CanonicalHistoryBounds> {
        None
    }

    /// Returns the network-upgrade activations the canonical writer admitted
    /// with `view` or with a newer view.
    fn view_activations(
        &self,
        view: &Self::View,
    ) -> impl Future<Output = Result<NetworkUpgradeActivations, Status>> + Send;

    /// Reads the block time in the header of `view`'s visible tip.
    fn tip_block_time(&self, view: &Self::View)
    -> impl Future<Output = Result<i64, Status>> + Send;

    /// Reads the compact block `block` names in `view`'s best chain, at or
    /// below its visible tip.
    fn read_compact_block(
        &self,
        view: &Self::View,
        block: RequestedBlock,
    ) -> impl Future<Output = Result<CompactBlock, Status>> + Send;

    /// Reads one pre-encoded unary compact block directly from canonical
    /// `ZSHRNG01` + `ZSTSUP01` or `live_tail_block` when supported, or returns
    /// `Ok(None)` so [`compact_block`] falls back to [`Self::read_compact_block`].
    fn read_encoded_compact_block(
        &self,
        _view: &Self::View,
        _block: RequestedBlock,
        _selection: CompactBlockSpliceSelection,
    ) -> impl Future<Output = Result<Option<EncodedBlock>, Status>> + Send {
        std::future::ready(Ok(None))
    }

    /// Synchronously serves `request` without waiting on storage I/O from
    /// already-open resident segment pages and the in-memory live-tail frame
    /// cache when available, returning `None` on any miss, non-resident page,
    /// or when blocking I/O is required.
    fn try_read_cached_encoded_compact_block_chunk(
        &self,
        _view: Option<&Self::View>,
        _request: EncodedCompactBlockRangeRequest,
    ) -> Option<EncodedChunkReadOutcome<Self::View>> {
        None
    }

    /// Returns whether this reader moves a [`FirstChunkHold`] directly into
    /// `spawn_blocking` for `view` so an opening read stays accounted for
    /// across cancellation without an extra `tokio::spawn`.
    fn retains_first_chunk_hold_on_blocking_read(&self, _view: &Self::View) -> bool {
        false
    }

    /// Streams encoded compact-block wire payloads directly from `ZSHRNG01`
    /// settled segments and `live_tail_block`, or defers to
    /// [`Self::read_compact_block_chunk`] when falling back.
    fn read_encoded_compact_block_chunk(
        &self,
        view: ChunkView<Self::View>,
        request: EncodedCompactBlockRangeRequest,
        cancel: Arc<AtomicBool>,
    ) -> impl Future<Output = EncodedChunkReadOutcome<Self::View>> + Send {
        let _ = (request, cancel);
        std::future::ready(EncodedChunkReadOutcome::Fallback(view))
    }

    /// Variant of [`Self::read_encoded_compact_block_chunk`] that carries
    /// `hold` across a blocking read and returns it for reuse on fallback.
    fn read_encoded_compact_block_chunk_holding(
        &self,
        view: ChunkView<Self::View>,
        request: EncodedCompactBlockRangeRequest,
        cancel: Arc<AtomicBool>,
        hold: Option<FirstChunkHold>,
    ) -> impl Future<Output = (EncodedChunkReadOutcome<Self::View>, Option<FirstChunkHold>)> + Send
    {
        async move {
            let outcome = self
                .read_encoded_compact_block_chunk(view, request, cancel)
                .await;
            (outcome, hold)
        }
    }

    /// Reads the blocks of `read.chunk` that fit `read.max_bytes`, from the
    /// end `read.order` visits first, and runs `convert` on the blocking pool
    /// with the chain epoch they were read at and the blocks in ascending
    /// height order.
    ///
    /// The read first checks [`crate::block_range::chunk_through_tip`] at the
    /// view it answers at.
    /// An ascending read is cut off at that view's visible tip and reads
    /// nothing when the chunk starts above it, and a descending read reads
    /// nothing when that view's tip is below the chunk.
    /// It drops the view it captured before `convert` runs.
    fn read_compact_block_chunk<Output, Convert>(
        &self,
        read: ChunkRead<Self::View>,
        convert: Convert,
    ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
    where
        Output: Send + 'static,
        Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static;

    /// Variant of [`Self::read_compact_block_chunk`] that carries `hold`
    /// across a blocking read so the slot and read permit stay occupied until
    /// the read finishes and drops its output.
    fn read_compact_block_chunk_holding<Output, Convert>(
        &self,
        read: ChunkRead<Self::View>,
        convert: Convert,
        hold: Option<FirstChunkHold>,
    ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
    where
        Output: Send + 'static,
        Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
    {
        async move {
            let outcome = self.read_compact_block_chunk(read, convert).await;
            drop(hold);
            outcome
        }
    }
}

/// The Unix time in seconds that tip calls judge a tip's age at.
type UnixClock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// What the block methods of one adapter and its clones share.
const SETTLED_UNARY_BLOCK_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;
const SETTLED_UNARY_BLOCK_CACHE_MAX_ENTRY_BYTES: usize = 2 * 1024 * 1024;
const SETTLED_UNARY_BLOCK_CACHE_MAX_ENTRIES: NonZeroUsize =
    NonZeroUsize::MIN.saturating_add(16_383);
const SETTLED_UNARY_BLOCK_CACHE_ENTRY_OVERHEAD: usize =
    size_of::<(BlockHeight, u8)>() + size_of::<(usize, EncodedBlock)>() + 64;

/// Monotonic lineage watermark shared by settled lightwalletd caches.
///
/// Advances forward with `(epoch.id, settled_tip)`. A concurrent reader holding
/// an older `ChainEpochId` on the same chain never wipes or regresses the
/// cache; it either reads below `min(reader_settled_tip, cached_settled_tip)`
/// or bypasses the cache. Only a network or history-bounds change, or a
/// settled-tip regression or hash mismatch at `epoch.id >= last_epoch_id`,
/// invalidates cached entries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SettledCacheLineage {
    network: Network,
    history_bounds: CanonicalHistoryBounds,
    last_epoch_id: ChainEpochId,
    settled_tip: BlockId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LineageDisposition {
    /// Epoch matches or monotonically advances the lineage; reads and writes
    /// are allowed up to `epoch.settled_tip_height`.
    Current,
    /// Concurrent reader holds an older epoch on the same chain; do not wipe
    /// or regress the cache. Reads are allowed up to `readable_through` and
    /// writes are skipped.
    StaleReadOnly { readable_through: BlockHeight },
    /// Concurrent reader holds an older epoch whose settled tip cannot be
    /// reconciled with the newer lineage; bypass reads and writes without
    /// wiping the newer cache.
    Bypass,
}

impl SettledCacheLineage {
    pub(crate) fn reconcile(
        slot: &mut Option<Self>,
        epoch: &ChainEpoch,
        history_bounds: CanonicalHistoryBounds,
        clear: impl FnOnce(),
    ) -> LineageDisposition {
        let settled_tip = BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash);
        let next = Self {
            network: epoch.network,
            history_bounds,
            last_epoch_id: epoch.id,
            settled_tip,
        };
        match *slot {
            None => {
                *slot = Some(next);
                LineageDisposition::Current
            }
            Some(lineage)
                if lineage.network != epoch.network || lineage.history_bounds != history_bounds =>
            {
                clear();
                *slot = Some(next);
                LineageDisposition::Current
            }
            Some(lineage) if epoch.id < lineage.last_epoch_id => {
                if settled_tip.height < lineage.settled_tip.height
                    || (settled_tip.height == lineage.settled_tip.height
                        && settled_tip.hash == lineage.settled_tip.hash)
                {
                    LineageDisposition::StaleReadOnly {
                        readable_through: settled_tip.height.min(lineage.settled_tip.height),
                    }
                } else {
                    LineageDisposition::Bypass
                }
            }
            Some(lineage)
                if settled_tip.height > lineage.settled_tip.height
                    || (settled_tip.height == lineage.settled_tip.height
                        && settled_tip.hash == lineage.settled_tip.hash) =>
            {
                *slot = Some(next);
                LineageDisposition::Current
            }
            Some(_) => {
                clear();
                *slot = Some(next);
                LineageDisposition::Current
            }
        }
    }
}

struct SettledUnaryBlockCacheState {
    lineage: Option<SettledCacheLineage>,
    entries: LruCache<(BlockHeight, u8), (usize, EncodedBlock)>,
    max_entries: NonZeroUsize,
    max_bytes: usize,
    bytes: usize,
}

impl Default for SettledUnaryBlockCacheState {
    fn default() -> Self {
        Self::new(
            SETTLED_UNARY_BLOCK_CACHE_MAX_ENTRIES,
            SETTLED_UNARY_BLOCK_CACHE_MAX_BYTES,
        )
    }
}

impl SettledUnaryBlockCacheState {
    fn new(max_entries: NonZeroUsize, max_bytes: usize) -> Self {
        Self {
            lineage: None,
            entries: LruCache::new(max_entries),
            max_entries,
            max_bytes,
            bytes: 0,
        }
    }

    fn reconcile_lineage(
        &mut self,
        epoch: &ChainEpoch,
        history_bounds: CanonicalHistoryBounds,
    ) -> LineageDisposition {
        let entries = &mut self.entries;
        let bytes = &mut self.bytes;
        SettledCacheLineage::reconcile(&mut self.lineage, epoch, history_bounds, || {
            entries.clear();
            *bytes = 0;
        })
    }
}

/// Entry- and byte-bounded LRU cache for settled unary `GetBlock` /
/// `GetBlockNullifiers` encoded frames (`16 MiB` total, `2 MiB` max entry).
#[derive(Clone, Default)]
struct SettledUnaryBlockCache {
    state: Arc<parking_lot::Mutex<SettledUnaryBlockCacheState>>,
}

impl SettledUnaryBlockCache {
    #[cfg(test)]
    fn with_limits(max_entries: NonZeroUsize, max_bytes: usize) -> Self {
        Self {
            state: Arc::new(parking_lot::Mutex::new(SettledUnaryBlockCacheState::new(
                max_entries,
                max_bytes,
            ))),
        }
    }

    const fn selection_key(selection: CompactBlockSpliceSelection) -> u8 {
        (selection.include_transparent as u8)
            | ((selection.include_pq_transparent as u8) << 1)
            | ((selection.nullifiers_only as u8) << 2)
            | ((selection.retain_all_transactions as u8) << 3)
    }

    fn get(
        &self,
        height: BlockHeight,
        selection: CompactBlockSpliceSelection,
        epoch: &ChainEpoch,
        history_bounds: CanonicalHistoryBounds,
    ) -> Option<EncodedBlock> {
        let key = (height, Self::selection_key(selection));
        let mut state = self.state.lock();
        let readable_through = match state.reconcile_lineage(epoch, history_bounds) {
            LineageDisposition::Current => epoch.settled_tip_height,
            LineageDisposition::StaleReadOnly { readable_through } => readable_through,
            LineageDisposition::Bypass => return None,
        };
        if height > readable_through || history_bounds.intentionally_excludes(height) {
            return None;
        }
        state.entries.get(&key).map(|(_, encoded)| encoded.clone())
    }

    fn insert(
        &self,
        key: (BlockHeight, CompactBlockSpliceSelection),
        encoded: &EncodedBlock,
        epoch: &ChainEpoch,
        history_bounds: CanonicalHistoryBounds,
    ) {
        let (height, selection) = key;
        let payload_bytes = encoded.as_length_prefixed().len();
        let entry_bytes = payload_bytes.saturating_add(SETTLED_UNARY_BLOCK_CACHE_ENTRY_OVERHEAD);
        if payload_bytes > SETTLED_UNARY_BLOCK_CACHE_MAX_ENTRY_BYTES
            || height > epoch.settled_tip_height
            || history_bounds.intentionally_excludes(height)
        {
            return;
        }
        let key = (height, Self::selection_key(selection));
        let mut state = self.state.lock();
        if entry_bytes > state.max_bytes
            || state.reconcile_lineage(epoch, history_bounds) != LineageDisposition::Current
        {
            return;
        }
        if let Some((old_bytes, _)) = state.entries.pop(&key) {
            state.bytes = state.bytes.saturating_sub(old_bytes);
        }
        let max_entries = state.max_entries.get();
        let max_bytes = state.max_bytes;
        while state.entries.len() >= max_entries
            || state.bytes.saturating_add(entry_bytes) > max_bytes
        {
            let Some((_, (evicted_bytes, _))) = state.entries.pop_lru() else {
                break;
            };
            state.bytes = state.bytes.saturating_sub(evicted_bytes);
        }
        state.bytes = state.bytes.saturating_add(entry_bytes);
        let _ = state.entries.put(key, (entry_bytes, encoded.clone()));
    }
}

#[derive(Clone)]
struct LightdInfoTemplate {
    activations: NetworkUpgradeActivations,
    transparent_address_support: bool,
    serves_post_quantum_addresses: bool,
    base_info: lightwalletd::LightdInfo,
}

impl LightdInfoTemplate {
    fn matches(
        &self,
        activations: &NetworkUpgradeActivations,
        transparent_address_support: bool,
        serves_post_quantum_addresses: bool,
    ) -> bool {
        self.transparent_address_support == transparent_address_support
            && self.serves_post_quantum_addresses == serves_post_quantum_addresses
            && self.activations == *activations
    }
}

/// Pre-materialized immutable metadata for one published chain epoch, reused
/// across `GetLatestBlock` and `GetLightdInfo` calls until the epoch changes.
#[derive(Clone)]
struct TipSnapshot {
    id: ChainEpochId,
    network: Network,
    visible_tip_height: BlockHeight,
    visible_tip_hash: BlockHash,
    latest_block_id: lightwalletd::BlockId,
    times: TipBlockTime,
    lightd_info_template: Option<LightdInfoTemplate>,
}

impl TipSnapshot {
    fn new(chain_epoch: &ChainEpoch, times: TipBlockTime) -> Self {
        Self {
            id: chain_epoch.id,
            network: chain_epoch.network,
            visible_tip_height: chain_epoch.visible_tip_height,
            visible_tip_hash: chain_epoch.visible_tip_hash,
            latest_block_id: lightwalletd::BlockId {
                height: u64::from(chain_epoch.visible_tip_height.value()),
                hash: encode_internal_block_hash(chain_epoch.visible_tip_hash).to_vec(),
            },
            times,
            lightd_info_template: None,
        }
    }

    fn matches(&self, chain_epoch: &ChainEpoch) -> bool {
        self.id == chain_epoch.id
            && self.network == chain_epoch.network
            && self.visible_tip_height == chain_epoch.visible_tip_height
            && self.visible_tip_hash == chain_epoch.visible_tip_hash
    }
}

#[derive(Clone, Default)]
struct TipSnapshotCache {
    current: Arc<ArcSwapOption<TipSnapshot>>,
}

impl TipSnapshotCache {
    fn matching(&self, chain_epoch: &ChainEpoch) -> Option<Arc<TipSnapshot>> {
        let guard = self.current.load();
        guard
            .as_ref()
            .filter(|snapshot| snapshot.matches(chain_epoch))
            .cloned()
    }

    fn store_tip(&self, snapshot: &Arc<TipSnapshot>) {
        self.current.rcu(|existing| {
            if let Some(current) = existing.as_ref()
                && (current.id > snapshot.id
                    || (current.id == snapshot.id
                        && current.visible_tip_height == snapshot.visible_tip_height
                        && current.visible_tip_hash == snapshot.visible_tip_hash
                        && current.network == snapshot.network))
            {
                return Some(Arc::clone(current));
            }
            Some(Arc::clone(snapshot))
        });
    }

    fn store_lightd_info_template(&self, chain_epoch: &ChainEpoch, template: &LightdInfoTemplate) {
        self.current.rcu(|existing| {
            let current = existing.as_ref()?;
            if !current.matches(chain_epoch) {
                return Some(Arc::clone(current));
            }
            let mut updated = (**current).clone();
            updated.lightd_info_template = Some(template.clone());
            Some(Arc::new(updated))
        });
    }
}

#[derive(Clone)]
pub(crate) struct BlockMethods {
    block_range_streams: BlockRangeStreamLimit,
    /// How old the served tip may be before the tip calls refuse it.
    pub(crate) stale_tip_limit: StaleTipLimit,
    tip_block_times: TipBlockTimeCache,
    tip_snapshots: TipSnapshotCache,
    settled_unary_blocks: SettledUnaryBlockCache,
    node_tip_witness: NodeTipWitness,
    unix_clock: UnixClock,
    tip_wait: TipWait,
    /// The readiness the adapter's listener admits traffic by, whose cause
    /// reports a canonical writer held at an undecodable upgrade.
    serving_readiness: Option<Readiness>,
}

impl std::fmt::Debug for BlockMethods {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BlockMethods")
            .field(
                "max_concurrent_block_range_streams",
                &self.block_range_streams.max_streams(),
            )
            .field("stale_tip_limit", &self.stale_tip_limit.limit())
            .field("tip_block_times", &self.tip_block_times)
            .field("node_tip_witness", &self.node_tip_witness)
            .field("tip_wait", &self.tip_wait)
            .finish_non_exhaustive()
    }
}

impl Default for BlockMethods {
    fn default() -> Self {
        Self {
            block_range_streams: BlockRangeStreamLimit::new(
                DEFAULT_MAX_CONCURRENT_BLOCK_RANGE_STREAMS,
            ),
            stale_tip_limit: StaleTipLimit::DISABLED,
            tip_block_times: TipBlockTimeCache::default(),
            tip_snapshots: TipSnapshotCache::default(),
            settled_unary_blocks: SettledUnaryBlockCache::default(),
            node_tip_witness: NodeTipWitness::default(),
            unix_clock: Arc::new(unix_now_seconds),
            tip_wait: TipWait::disabled(),
            serving_readiness: None,
        }
    }
}

/// The served tip a tip call answers with, the view it was read at, the times
/// of its block, and when it was read.
/// A view captured for one single-shot tip call.
pub(crate) struct TipCapture<View> {
    /// The captured view.
    pub(crate) view: View,
    /// The Unix time in the tip's header when the capture already read it.
    pub(crate) block_time_unix_seconds: Option<i64>,
}

struct ServedTip<View> {
    view: View,
    chain_epoch: ChainEpoch,
    times: TipBlockTime,
    now_unix_seconds: i64,
    snapshot: Arc<TipSnapshot>,
}

impl BlockMethods {
    /// Returns the stream and published-read limit these methods admit with.
    #[cfg(test)]
    pub(crate) const fn block_range_streams(&self) -> &BlockRangeStreamLimit {
        &self.block_range_streams
    }

    /// Limits how many block-range streams these methods serve at once,
    /// keeping the admission wait and local permit-pool limits.
    pub(crate) fn with_max_concurrent_block_range_streams(
        mut self,
        max_streams: NonZeroU32,
    ) -> Self {
        self.block_range_streams = BlockRangeStreamLimit::new(max_streams)
            .with_max_wait(self.block_range_streams.max_wait())
            .with_local_range_limits_from(&self.block_range_streams);
        self
    }

    /// Overrides the detected container memory budget used to size local
    /// encoded block-range reader permits.
    pub(crate) fn with_local_range_memory_budget(mut self, budget_bytes: Option<u64>) -> Self {
        self.block_range_streams = self
            .block_range_streams
            .with_local_range_memory_budget(budget_bytes);
        self
    }

    /// Sets how long a block-range request past the limit waits for a slot.
    pub(crate) fn with_block_range_admission_wait(mut self, max_wait: Duration) -> Self {
        self.block_range_streams = self.block_range_streams.with_max_wait(max_wait);
        self
    }

    /// Sets the witness whose report of the writer's node decides whether an
    /// old served tip is the chain tip or a stale one.
    pub(crate) fn with_node_tip_witness(mut self, node_tip_witness: NodeTipWitness) -> Self {
        self.node_tip_witness = node_tip_witness;
        self
    }

    /// Sets the readiness whose cause tells `GetLightdInfo` and the requests
    /// that depend on the chain tip that the canonical writer holds at a block
    /// this build cannot decode.
    pub(crate) fn with_serving_readiness(mut self, serving_readiness: Readiness) -> Self {
        self.serving_readiness = Some(serving_readiness);
        self
    }

    /// Refuses a `method` request whose answer depends on the chain tip
    /// while the canonical writer holds below a block it cannot decode.
    pub(crate) fn admit_chain_tip_answer(&self, method: &'static str) -> Result<(), Status> {
        self.serving_readiness.as_ref().map_or(Ok(()), |readiness| {
            readiness.admit_chain_tip_answer(WalletRpcMetricsLayer::Lightwalletd, method)
        })
    }

    pub(crate) fn watch_writer_park(
        &self,
        method: &'static str,
    ) -> zinder_runtime::WriterParkWatch {
        zinder_runtime::WriterParkWatch::new(
            self.serving_readiness.as_ref(),
            WalletRpcMetricsLayer::Lightwalletd,
            method,
        )
    }

    /// Sets how long and how far past the visible tip a height-selected read
    /// waits for its height.
    pub(crate) fn with_tip_wait(mut self, tip_wait: TipWait) -> Self {
        self.tip_wait = tip_wait;
        self
    }

    /// Returns the configured bounded tip wait.
    pub(crate) const fn tip_wait(&self) -> &TipWait {
        &self.tip_wait
    }

    /// Waits, within the configured tip wait, for the visible tip to reach
    /// `requested` before the method `method` reads it.
    ///
    /// Call it after the request is parsed, before any slot, permit, or view is
    /// taken, and outside [`TipWait::recapture_once`], so a call waits for its
    /// height at most once. It fails only with the status a tip capture failed with.
    pub(crate) async fn await_tip<Reads: CompactBlockReads>(
        &self,
        reads: &Reads,
        method: &'static str,
        requested: BlockHeight,
    ) -> Result<(), Status> {
        self.tip_wait.await_height(reads, method, requested).await
    }

    /// Runs [`Self::await_tip`] for a `GetBlock` or `GetBlockNullifiers`
    /// request that selects its block by height, with or without a hash.
    ///
    /// A hash-only or malformed selector never waits, so the method answers
    /// it at once with its own status.
    pub(crate) async fn await_block_tip<Reads: CompactBlockReads>(
        &self,
        reads: &Reads,
        method: &'static str,
        block_id: &lightwalletd::BlockId,
    ) -> Result<(), Status> {
        match requested_block(block_id, decode_internal_block_hash) {
            Ok(RequestedBlock::Height(height)) => self.await_tip(reads, method, height).await,
            Ok(RequestedBlock::Hash(_)) | Err(_) => Ok(()),
        }
    }

    pub(crate) async fn unary_block<Reads: CompactBlockReads>(
        &self,
        reads: &Reads,
        block_id: &lightwalletd::BlockId,
        shape: CompactBlockShape,
    ) -> Result<UnaryCompactBlock, Status> {
        compact_block(reads, block_id, shape, &self.settled_unary_blocks).await
    }

    /// Runs [`Self::await_tip`] for a block-range request at the highest
    /// height it names, in either order.
    ///
    /// A malformed range never waits, so the method answers it at once with
    /// its own status. The wait runs before the method takes a range-stream
    /// slot, so waiting requests never hold one.
    pub(crate) async fn await_range_tip<Reads: CompactBlockReads>(
        &self,
        reads: &Reads,
        method: &'static str,
        request: &lightwalletd::BlockRange,
    ) -> Result<(), Status> {
        match block_range_from_request(request) {
            Ok((range, _is_descending)) => self.await_tip(reads, method, range.end).await,
            Err(_) => Ok(()),
        }
    }

    /// Judges tip ages at the Unix time `unix_clock` reports.
    #[cfg(test)]
    pub(crate) fn with_unix_clock(
        mut self,
        unix_clock: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Self {
        self.unix_clock = Arc::new(unix_clock);
        self
    }

    /// Answers `GetLightdInfo` from the served tip.
    ///
    /// While the canonical writer holds at a block this build cannot decode,
    /// the served tip is the last block below it and only grows older, so the
    /// stale-tip limit does not refuse it: `estimatedHeight` reaches at least
    /// the undecodable block instead, which reports the served tip as behind
    /// the chain rather than as its tip.
    ///
    /// `served_upgrades` reads the schedule and post-quantum address support
    /// from one served state, so the reply's flags never describe two. It
    /// runs after the tip read: a later state can only carry the same or a
    /// newer admitted schedule, and revisions never change activations at or
    /// below the tip they were admitted at.
    pub(crate) async fn lightd_info<Reads, Served>(
        &self,
        reads: &Reads,
        transparent_address_support: bool,
        served_upgrades: impl FnOnce(Reads::View) -> Served + Send,
    ) -> Result<lightwalletd::LightdInfo, Status>
    where
        Reads: CompactBlockReads,
        Served: Future<Output = Result<ServedNetworkUpgrades, Status>> + Send,
    {
        let upgrade_park = self
            .serving_readiness
            .as_ref()
            .and_then(Readiness::upgrade_not_decodable);
        let served_tip = match upgrade_park {
            Some(_) => self.capture_served_tip(reads).await?,
            None => self.served_tip(reads, "get_lightd_info").await?,
        };
        let ServedNetworkUpgrades {
            activations,
            serves_post_quantum_addresses,
        } = served_upgrades(served_tip.view).await?;
        if served_tip.chain_epoch.network != activations.network() {
            return Err(Status::failed_precondition(
                "network upgrade activations do not match the chain epoch network",
            ));
        }
        let tip_height = served_tip.chain_epoch.visible_tip_height;
        let estimated_height = estimated_network_height(
            &activations,
            tip_height,
            served_tip.times.block_time_unix_seconds,
            served_tip.now_unix_seconds,
        );
        let estimated_height = upgrade_park.map_or(estimated_height, |park| {
            estimated_height.max(BlockHeight::new(park.height))
        });
        let estimated_height_u64 = u64::from(estimated_height.max(tip_height).value());
        if let Some(template) = served_tip.snapshot.lightd_info_template.as_ref()
            && template.matches(
                &activations,
                transparent_address_support,
                serves_post_quantum_addresses,
            )
        {
            let mut lightd_reply = template.base_info.clone();
            lightd_reply.estimated_height = estimated_height_u64;
            return Ok(lightd_reply);
        }
        let lightd_reply = lightd_info(
            &activations,
            tip_height,
            estimated_height,
            transparent_address_support,
            serves_post_quantum_addresses,
        );
        self.tip_snapshots.store_lightd_info_template(
            &served_tip.chain_epoch,
            &LightdInfoTemplate {
                activations,
                transparent_address_support,
                serves_post_quantum_addresses,
                base_info: lightd_reply.clone(),
            },
        );
        Ok(lightd_reply)
    }

    /// Answers `GetLatestBlock` with the served tip, its hash in internal
    /// byte order.
    pub(crate) async fn latest_block<Reads: CompactBlockReads>(
        &self,
        reads: &Reads,
    ) -> Result<lightwalletd::BlockId, Status> {
        let served_tip = self.served_tip(reads, "get_latest_block").await?;
        Ok(served_tip.snapshot.latest_block_id.clone())
    }

    /// Streams the compact blocks `request` names, shaped by `shape`.
    ///
    /// lightwalletd puts no width bound on `BlockRange`, so
    /// [`BlockRangeChunks`] splits the range into chunks read in wire order,
    /// and at most two bounded chunks are materialized at a time: the one
    /// the response sends and the one read next. The first chunk is read at
    /// the view the request's bounds were checked against, before the
    /// response, so a range whose first 1,000 heights are not all retained,
    /// or whose first chunk cannot be read, fails the call rather than a
    /// stream the client has already opened. Later chunks follow
    /// [`BlockRangeContinuity`].
    ///
    /// The stream holds a slot of the block-range limit from admission until
    /// the stream ends, fails, or the response is dropped, and no chunk read
    /// of the stream runs, even when the client cancels the call.
    pub(crate) async fn block_range<Reads: CompactBlockReads>(
        &self,
        reads: &Reads,
        request: &lightwalletd::BlockRange,
        select: fn(&[i32]) -> Result<CompactBlockShape, Status>,
    ) -> Result<BlockRangeResponse<Result<lightwalletd::CompactBlock, Status>>, Status> {
        let (range, is_descending) = block_range_from_request(request)?;
        let slot = self.block_range_streams.open().await?;
        let shape = select(&request.pool_types)?;
        let conversion = ChunkConversion {
            shape,
            is_descending,
        };
        stream_range(reads, range, is_descending, slot, conversion).await
    }

    pub(crate) async fn encoded_block_range<Reads: CompactBlockReads>(
        &self,
        reads: &Reads,
        request: &lightwalletd::BlockRange,
        select: fn(&[i32]) -> Result<CompactBlockShape, Status>,
    ) -> Result<lightwalletd::EncodedBlockRangeStream, Status> {
        let (range, is_descending) = block_range_from_request(request)?;
        let shape = select(&request.pool_types)?;
        let slot = self.block_range_streams.open().await?;
        let shape = resolve_shielded_shape(reads, shape, range.end).await;
        let source = EncodedRangeRead::new(shape, is_descending, self.block_range_streams.clone());
        stream_range(reads, range, is_descending, slot, source).await
    }

    pub(crate) async fn encoded_block_range_frames<Reads: CompactBlockReads>(
        &self,
        reads: &Reads,
        request: &lightwalletd::BlockRange,
        select: fn(&[i32]) -> Result<CompactBlockShape, Status>,
    ) -> Result<lightwalletd::EncodedBlockFrameStream, Status> {
        let (range, is_descending) = block_range_from_request(request)?;
        let shape = select(&request.pool_types)?;
        let slot = self.block_range_streams.open().await?;
        let shape = resolve_shielded_shape(reads, shape, range.end).await;
        let source =
            EncodedFrameRangeRead::new(shape, is_descending, self.block_range_streams.clone());
        stream_range(reads, range, is_descending, slot, source).await
    }

    /// Captures the current view, reads the times of its tip for the tip call
    /// `method`, and refuses the tip when it is older than the stale-tip
    /// limit and the writer's node does not vouch for it.
    async fn served_tip<Reads: CompactBlockReads>(
        &self,
        reads: &Reads,
        method: &'static str,
    ) -> Result<ServedTip<Reads::View>, Status> {
        let served_tip = self.capture_served_tip(reads).await?;
        self.stale_tip_limit.check(
            method,
            served_tip.times.aged_from_unix_seconds,
            served_tip.now_unix_seconds,
            self.node_tip_witness
                .vouches_for(served_tip.chain_epoch.visible_tip_height),
        )?;
        Ok(served_tip)
    }

    /// Captures the current view and returns its pre-materialized tip snapshot.
    async fn capture_served_tip<Reads: CompactBlockReads>(
        &self,
        reads: &Reads,
    ) -> Result<ServedTip<Reads::View>, Status> {
        let TipCapture {
            view,
            block_time_unix_seconds,
        } = reads.capture_tip().await?;
        let chain_epoch = Reads::view_chain_epoch(&view);
        if let Some(snapshot) = self.tip_snapshots.matching(&chain_epoch) {
            let now_unix_seconds = (self.unix_clock)();
            return Ok(ServedTip {
                view,
                chain_epoch,
                times: snapshot.times,
                now_unix_seconds,
                snapshot,
            });
        }
        let tip_height = chain_epoch.visible_tip_height;
        let times = self
            .tip_block_times
            .block_time(chain_epoch.id, tip_height, || async {
                match block_time_unix_seconds {
                    Some(block_time) => Ok(block_time),
                    None => reads.tip_block_time(&view).await,
                }
            })
            .await?;
        let snapshot = Arc::new(TipSnapshot::new(&chain_epoch, times));
        self.tip_snapshots.store_tip(&snapshot);
        // Sampled after the header read, which can wait for a blocking
        // thread, so the tip's age is the one it has when the call answers.
        let now_unix_seconds = (self.unix_clock)();
        Ok(ServedTip {
            view,
            chain_epoch,
            times,
            now_unix_seconds,
            snapshot,
        })
    }
}

fn range_read_backend<Reads: CompactBlockReads>(reads: &Reads) -> RangeReadBackend {
    if reads.is_postgres() {
        RangeReadBackend::Postgres
    } else {
        RangeReadBackend::Local
    }
}

fn chunk_budget(
    backend: RangeReadBackend,
    limit: Option<&BlockRangeStreamLimit>,
    max_bytes: usize,
) -> usize {
    limit.map_or(max_bytes, |limit| {
        limit.encoded_range_chunk_budget_for(backend, max_bytes)
    })
}

fn first_chunk_budget(backend: RangeReadBackend, limit: Option<&BlockRangeStreamLimit>) -> usize {
    let offered = match (backend, limit.is_some()) {
        (RangeReadBackend::Local, true) => LOCAL_BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES,
        _ => BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES,
    };
    chunk_budget(backend, limit, offered)
}

fn later_chunk_budget(backend: RangeReadBackend, limit: Option<&BlockRangeStreamLimit>) -> usize {
    let offered = match (backend, limit.is_some()) {
        (RangeReadBackend::Local, true) => LOCAL_BLOCK_RANGE_CHUNK_MAX_BYTES,
        _ => BLOCK_RANGE_CHUNK_MAX_BYTES,
    };
    chunk_budget(backend, limit, offered)
}

async fn encoded_range_read_permit(
    limit: Option<&BlockRangeStreamLimit>,
    backend: RangeReadBackend,
    lane: LocalReadLane,
) -> Result<Option<EncodedRangeReadPermit>, Status> {
    match limit {
        Some(limit) => limit
            .encoded_range_read_permit_for(backend, lane)
            .await
            .map(Some),
        None => Ok(None),
    }
}

/// Upgrades a pool selection that omits only Ironwood to its default all-pool
/// zero-copy shape when the current chain schedule proves Ironwood has not
/// activated at or below `end`.
///
/// The caller holds its ordinary stream slot first, so a saturated listener
/// refuses a request before this reads anything.
///
/// Every chunk's highest height is at or below the request's highest height,
/// so one captured view settles the whole request, but only when that view
/// reaches the request's highest height: an admitted activation schedule
/// revision never changes activations at or below the tip it was admitted at,
/// while a view below the end can still lack an activation the writer admits
/// before a later chunk's view sees the end. When Ironwood is active at or
/// below `end`, or when the view or schedule cannot prove equivalence, the
/// explicit selection stays in place so canonical `ZSHRNG01` streaming
/// wire-projects the selected pools instead of slicing default frames.
async fn resolve_shielded_shape<Reads: CompactBlockReads>(
    reads: &Reads,
    shape: CompactBlockShape,
    end: BlockHeight,
) -> CompactBlockShape {
    if shape.is_default_shielded_shape() {
        return shape;
    }
    let Some(equivalent) = shape.default_shielded_equivalent() else {
        return shape;
    };
    let Ok(view) = reads.capture_ephemeral_view().await else {
        return shape;
    };
    if Reads::view_chain_epoch(&view).visible_tip_height < end {
        return shape;
    }
    let Ok(activations) = reads.view_activations(&view).await else {
        return shape;
    };
    if ironwood_active_at_or_below(&activations, end) {
        return shape;
    }
    equivalent
}

async fn first_chunk_view<Reads: CompactBlockReads>(
    reads: &Reads,
    first_height: BlockHeight,
    encoded_limit: Option<&BlockRangeStreamLimit>,
    tip_checked: bool,
) -> Result<(Reads::View, Option<EncodedRangeReadPermit>), Status> {
    let Some(limit) = encoded_limit else {
        return Ok((checked_first_view(reads, first_height).await?, None));
    };
    // A request that waits for a permit holds no view, so an unadmitted
    // request never keeps a generation readable for pins. Its tip check is
    // ephemeral, and the observed capture happens once the permit is held.
    if !tip_checked {
        let tip_view = reads.capture_ephemeral_view().await?;
        reject_future_block_height(
            first_height,
            Reads::view_chain_epoch(&tip_view).visible_tip_height,
        )?;
        drop(tip_view);
    }
    let backend = range_read_backend(reads);
    let permit =
        match limit.try_encoded_range_read_permit_for(backend, LocalReadLane::SparseOrOpening) {
            Some(permit) => permit,
            None => {
                limit
                    .encoded_range_read_permit_for(backend, LocalReadLane::SparseOrOpening)
                    .await?
            }
        };
    Ok((checked_first_view(reads, first_height).await?, Some(permit)))
}

async fn checked_first_view<Reads: CompactBlockReads>(
    reads: &Reads,
    first_height: BlockHeight,
) -> Result<Reads::View, Status> {
    let view = reads.capture_view().await?;
    reject_future_block_height(
        first_height,
        Reads::view_chain_epoch(&view).visible_tip_height,
    )?;
    Ok(view)
}

async fn read_uncached_first_chunk<Reads: CompactBlockReads, Source: RangeSource<Reads>>(
    reads: &Reads,
    block_range: BlockHeightRange,
    chunks: BlockRangeChunks,
    (encoded_limit, first_max_bytes, tip_checked): (Option<&BlockRangeStreamLimit>, usize, bool),
    (stream_slot, conversion): (&crate::block_range::BlockRangeStreamSlot, Source),
) -> Result<(ChunkMessages<Source::Message>, LaterChunks), Status> {
    let _cold_guard = encoded_limit
        .filter(|_| range_read_backend(reads) == RangeReadBackend::Local)
        .map(BlockRangeStreamLimit::enter_cold_read);
    let first_height = first_height_to_send(
        block_range,
        matches!(chunks.order(), HeightOrder::Descending),
    );
    let (view, read_permit) =
        first_chunk_view(reads, first_height, encoded_limit, tip_checked).await?;
    let first_cancel = Arc::new(AtomicBool::new(false));
    let _cancel_on_drop = CancelOnDrop(Arc::clone(&first_cancel));
    if reads.retains_first_chunk_hold_on_blocking_read(&view) {
        let hold = FirstChunkHold::new(stream_slot.clone(), read_permit);
        return read_first_chunk(
            reads.clone(),
            view,
            chunks,
            (conversion, first_max_bytes, first_cancel),
            Some(hold),
        )
        .await;
    }
    let first_read = read_first_chunk(
        reads.clone(),
        view,
        chunks,
        (conversion, first_max_bytes, first_cancel),
        None,
    );
    let (outcome, _read_permit) = stream_slot
        .hold_during(async move { Ok((first_read.await, read_permit)) })
        .await?;
    outcome
}

async fn stream_range<Reads: CompactBlockReads, Source: RangeSource<Reads>>(
    reads: &Reads,
    block_range: BlockHeightRange,
    is_descending: bool,
    stream_slot: crate::block_range::BlockRangeStreamSlot,
    conversion: Source,
) -> Result<BlockRangeResponse<Result<Source::Message, Status>>, Status> {
    let backend = range_read_backend(reads);
    let mut chunks = BlockRangeChunks::new(block_range, is_descending);
    let encoded_limit = chunks
        .next_chunk()
        .and_then(|chunk| conversion.encoded_range_read_limit(chunk, None))
        .cloned();
    let first_max_bytes = first_chunk_budget(backend, encoded_limit.as_ref());
    let use_pull_stream = backend == RangeReadBackend::Local && encoded_limit.is_some();
    let mut tip_checked = false;
    let cached = if use_pull_stream && let Some(first_chunk) = chunks.next_chunk() {
        let tip_view = reads.capture_ephemeral_view().await?;
        reject_future_block_height(
            first_height_to_send(block_range, is_descending),
            Reads::view_chain_epoch(&tip_view).visible_tip_height,
        )?;
        tip_checked = true;
        let hit = conversion.try_read_cached(
            reads,
            Some(&tip_view),
            (
                first_chunk,
                chunks.order(),
                LOCAL_RESIDENT_OPENING_CHUNK_MAX_BYTES,
            ),
        );
        drop(tip_view);
        hit
    } else {
        None
    };
    let opened_resident = cached.is_some();
    let (first_messages, later_chunks) = if let Some((read_at, blocks, read_duration)) = cached {
        let mut timings = ChunkTimings {
            read: Some(read_duration),
            convert: None,
        };
        let outcome = finalize_first_chunk(
            &conversion,
            &mut chunks,
            LOCAL_RESIDENT_OPENING_CHUNK_MAX_BYTES,
            (read_at, blocks),
            &mut timings,
        );
        timings.record();
        outcome?
    } else {
        read_uncached_first_chunk(
            reads,
            block_range,
            chunks,
            (encoded_limit.as_ref(), first_max_bytes, tip_checked),
            (&stream_slot, conversion.clone()),
        )
        .await?
    };
    let Some((later_chunks, continuity, lane)) = later_chunks else {
        return Ok(stream_slot.hold_for(first_messages));
    };
    let reads = reads.clone();
    if let Some(limit) = encoded_limit
        && use_pull_stream
    {
        let pull_stream = PullRangeStream::new(
            reads,
            conversion,
            (later_chunks, continuity, lane),
            first_messages,
            (limit, stream_slot.clone(), opened_resident),
        );
        return Ok(stream_slot.hold_for_stream(Box::pin(pull_stream)));
    }
    Ok(stream_slot.hold_with_reader(first_messages, |sink| {
        stream_later_chunks(reads, (later_chunks, continuity, lane), conversion, sink)
    }))
}

pub(crate) enum UnaryCompactBlock {
    Encoded(EncodedBlock),
    Message(lightwalletd::CompactBlock),
}

impl UnaryCompactBlock {
    pub(crate) fn into_message(self) -> Result<lightwalletd::CompactBlock, Status> {
        match self {
            Self::Encoded(encoded) => lightwalletd::CompactBlock::decode(encoded.payload())
                .map_err(|error| compact_block_decode_status(&error)),
            Self::Message(message) => Ok(message),
        }
    }

    pub(crate) fn into_encoded(self) -> Result<EncodedBlock, Status> {
        match self {
            Self::Encoded(encoded) => Ok(encoded),
            Self::Message(message) => {
                EncodedBlock::encode(&message).map_err(|error| Status::internal(error.to_string()))
            }
        }
    }

    fn check_hash(&self, requested_hash: &[u8]) -> Result<(), Status> {
        if requested_hash.is_empty() {
            return Ok(());
        }
        let matches = match self {
            Self::Encoded(encoded) => {
                CompactBlockHash::decode(encoded.payload())
                    .map_err(|error| compact_block_decode_status(&error))?
                    .hash
                    == requested_hash
            }
            Self::Message(message) => message.hash == requested_hash,
        };
        if !matches {
            return Err(Status::not_found(
                "requested block hash does not match indexed block",
            ));
        }
        Ok(())
    }
}

#[derive(prost::Message)]
struct CompactBlockHash {
    #[prost(bytes = "bytes", tag = "3")]
    hash: prost::bytes::Bytes,
}

fn compact_block_decode_status(error: &prost::DecodeError) -> Status {
    Status::data_loss(format!(
        "failed to decode encoded compact block protobuf: {error}"
    ))
}

/// Reads one block at a captured view and keeps its existing representation.
async fn compact_block<Reads: CompactBlockReads>(
    reads: &Reads,
    block_id: &lightwalletd::BlockId,
    shape: CompactBlockShape,
    settled_cache: &SettledUnaryBlockCache,
) -> Result<UnaryCompactBlock, Status> {
    let block = requested_block(block_id, decode_internal_block_hash)?;
    let view = reads.capture_view().await?;
    let epoch = Reads::view_chain_epoch(&view);
    if let RequestedBlock::Height(height) = block {
        reject_future_block_height(height, epoch.visible_tip_height)?;
    }
    let selection = shape.unary_splice_selection();
    let cache_bounds = reads.view_history_bounds(&view);
    let compact_block = if let (RequestedBlock::Height(height), Some(selection), Some(bounds)) =
        (block, selection, cache_bounds)
        && let Some(encoded) = settled_cache.get(height, selection, &epoch, bounds)
    {
        UnaryCompactBlock::Encoded(encoded)
    } else if let Some(selection) = selection
        && let Some(encoded) = reads
            .read_encoded_compact_block(&view, block, selection)
            .await?
    {
        if let (RequestedBlock::Height(height), Some(bounds)) = (block, cache_bounds) {
            settled_cache.insert((height, selection), &encoded, &epoch, bounds);
        }
        UnaryCompactBlock::Encoded(encoded)
    } else {
        let compact_block = reads.read_compact_block(&view, block).await?;
        UnaryCompactBlock::Message(shape.message(compact_block)?)
    };
    compact_block.check_hash(&block_id.hash)?;
    Ok(compact_block)
}

/// Returns the block a lightwalletd `BlockId` names.
///
/// `BlockId { height, hash }` takes three shapes: height-only (`hash` empty),
/// hash-only (`height = 0` with a 32-byte `hash`), and height-with-hash, whose
/// hash the caller checks after its read when its contract requires that.
/// Height 0 with an empty hash is an unspecified identifier and returns
/// `INVALID_ARGUMENT`, as reference lightwalletd does for unary block lookups.
///
/// Callers pass the hash decoder matching their wire dialect:
/// [`decode_internal_block_hash`] for `GetBlock` / `GetBlockNullifiers` and
/// [`zinder_core::wire::decode_rpc_block_hash_bytes`] for `GetTreeState`.
pub(crate) fn requested_block(
    block_id: &lightwalletd::BlockId,
    decode_hash: fn(&[u8]) -> Result<BlockHash, WireDecodeError>,
) -> Result<RequestedBlock, Status> {
    if block_id.height != 0 {
        return block_range_height_from_id(block_id).map(RequestedBlock::Height);
    }
    if block_id.hash.is_empty() {
        return Err(Status::invalid_argument("block identifier is unspecified"));
    }
    decode_hash(&block_id.hash)
        .map(RequestedBlock::Hash)
        .map_err(|_| Status::invalid_argument("block hash must be 32 bytes"))
}

/// Refuses a height above the visible tip with lightwalletd's
/// `OUT_OF_RANGE`.
pub(crate) fn reject_future_block_height(
    requested_height: BlockHeight,
    visible_tip_height: BlockHeight,
) -> Result<(), Status> {
    if requested_height > visible_tip_height {
        return Err(newer_than_latest_block(
            requested_height,
            visible_tip_height,
        ));
    }
    Ok(())
}

fn newer_than_latest_block(
    requested_height: BlockHeight,
    visible_tip_height: BlockHeight,
) -> Status {
    Status::out_of_range(format!(
        "block {} is newer than latest block {}",
        requested_height.value(),
        visible_tip_height.value(),
    ))
}

fn block_range_from_request(
    request: &lightwalletd::BlockRange,
) -> Result<(BlockHeightRange, bool), Status> {
    let start = request
        .start
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("range.start is required"))
        .and_then(block_range_height_from_id)?;
    let end = request
        .end
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("range.end is required"))
        .and_then(block_range_height_from_id)?;
    let is_descending = start > end;
    let block_range = if is_descending {
        BlockHeightRange::inclusive(end, start)
    } else {
        BlockHeightRange::inclusive(start, end)
    };

    Ok((block_range, is_descending))
}

fn block_range_height_from_id(block_id: &lightwalletd::BlockId) -> Result<BlockHeight, Status> {
    let height = u32::try_from(block_id.height)
        .map_err(|_| Status::invalid_argument("block height exceeds u32"))?;
    Ok(BlockHeight::new(height))
}

pub(crate) fn schedules_post_quantum_transparent(activations: &NetworkUpgradeActivations) -> bool {
    zinder_source::decode::post_quantum_activation_height(activations).is_some()
}

/// Builds `LightdInfo` for a served tip at `tip_height` while the network is
/// estimated to be at `estimated_height`.
fn lightd_info(
    activations: &NetworkUpgradeActivations,
    tip_height: BlockHeight,
    estimated_height: BlockHeight,
    transparent_address_support: bool,
    post_quantum_address_support: bool,
) -> lightwalletd::LightdInfo {
    let consensus_branch_id = activations.active_at(tip_height).map_or_else(
        || "00000000".to_owned(),
        |activation| encode_branch_id_hex(activation.branch_id),
    );
    // The protocol defines `upgradeName` and `upgradeHeight` as the next
    // pending upgrade, not the active one.
    let next_pending = activations
        .activations()
        .iter()
        .find(|activation| activation.activation_height > tip_height);
    let upgrade_name = next_pending.map_or_default(|activation| activation.name.clone());
    let upgrade_height = next_pending.map_or(0, |activation| {
        u64::from(activation.activation_height.value())
    });
    let sapling_activation_height = activations
        .activation_height_by_name("Sapling")
        .map_or(0, |height| u64::from(height.value()));

    lightwalletd::LightdInfo {
        version: env!("CARGO_PKG_VERSION").to_owned(),
        vendor: "Zinder".to_owned(),
        taddr_support: transparent_address_support,
        pq_transparent_support: post_quantum_address_support,
        // Every store this build admits holds the post-quantum compact data
        // of each block it serves. A chain without NU8 has none, so its
        // empty answer is complete.
        pq_compact_support: true,
        chain_name: encode_bip70_chain_name(activations.network()).to_owned(),
        sapling_activation_height,
        consensus_branch_id,
        block_height: u64::from(tip_height.value()),
        git_commit: zinder_runtime::BUILD_GIT_COMMIT.to_owned(),
        branch: String::new(),
        build_date: String::new(),
        build_user: String::new(),
        estimated_height: u64::from(estimated_height.max(tip_height).value()),
        upgrade_name,
        upgrade_height,
        lightwallet_protocol_version: LIGHTWALLETD_PROTOCOL_VERSION.to_owned(),
        ..Default::default()
    }
}

/// How a block-range stream shapes and orders the blocks it sends.
#[derive(Clone, Copy)]
struct ChunkConversion {
    shape: CompactBlockShape,
    is_descending: bool,
}

/// The messages of one chunk, as the response stream yields them. Each is
/// `Ok`, because a chunk that cannot be converted fails whole.
pub(crate) type ChunkMessages<Message> = Vec<Result<Message, Status>>;

pub(crate) trait RangeChunk: Send + 'static {
    type Block: RangeBlock;

    fn kept_blocks(&self) -> usize;
    fn endpoints(&self) -> &[Self::Block];
}

impl<Block: RangeBlock + Send + 'static> RangeChunk for Vec<Block> {
    type Block = Block;

    fn kept_blocks(&self) -> usize {
        self.len()
    }

    fn endpoints(&self) -> &[Block] {
        self.as_slice()
    }
}

pub(crate) trait RangeSource<Reads: CompactBlockReads>:
    Clone + Send + Sync + 'static
{
    type Chunk: RangeChunk;
    type Message: Send + 'static;

    /// Returns the encoded-range read limit if the offered chunk or its possible
    /// retry uses canonical `ZSHRNG01` / `live_tail_block` streaming.
    fn encoded_range_read_limit(
        &self,
        _chunk: BlockHeightRange,
        _retry: Option<BlockHeightRange>,
    ) -> Option<&BlockRangeStreamLimit> {
        None
    }

    fn message_byte_len(_message: &Self::Message) -> usize {
        0
    }

    fn messages(&self, blocks: Self::Chunk) -> Result<ChunkMessages<Self::Message>, Status>;

    fn try_read_cached(
        &self,
        _reads: &Reads,
        _view: Option<&Reads::View>,
        _params: (BlockHeightRange, HeightOrder, usize),
    ) -> Option<(ChainEpoch, Self::Chunk, Duration)> {
        None
    }

    fn read<Output, Convert>(
        &self,
        reads: &Reads,
        read: ChunkRead<Reads::View>,
        convert: Convert,
        hold: Option<FirstChunkHold>,
    ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
    where
        Output: Send + 'static,
        Convert: FnOnce(ChainEpoch, Self::Chunk) -> Output + Send + 'static;
}

/// The chunks after the first, the continuity the next must follow, and the
/// local read lane classified from the first chunk.
type LaterChunks = Option<(BlockRangeChunks, BlockRangeContinuity, LocalReadLane)>;

impl<Reads: CompactBlockReads> RangeSource<Reads> for ChunkConversion {
    type Chunk = Vec<CompactBlock>;
    type Message = lightwalletd::CompactBlock;

    fn read<Output, Convert>(
        &self,
        reads: &Reads,
        read: ChunkRead<Reads::View>,
        convert: Convert,
        hold: Option<FirstChunkHold>,
    ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
    where
        Output: Send + 'static,
        Convert: FnOnce(ChainEpoch, Self::Chunk) -> Output + Send + 'static,
    {
        reads.read_compact_block_chunk_holding(read, convert, hold)
    }

    /// Converts a chunk's blocks, in ascending height order, to the messages
    /// the stream sends, in its order.
    ///
    /// # Errors
    ///
    /// Returns the status of the first block that cannot be converted, and
    /// no message, so a stream never sends part of a chunk.
    fn messages(
        &self,
        mut blocks: Vec<CompactBlock>,
    ) -> Result<ChunkMessages<Self::Message>, Status> {
        if self.is_descending {
            blocks.reverse();
        }
        blocks
            .into_iter()
            .map(|block| self.shape.message(block).map(Ok))
            .collect()
    }
}

/// How long one chunk spent reading and converting, for the stages that
/// ran.
///
/// The read and the conversion measure their stages where they run, and the
/// stream's task records them, so the samples reach the recorder of the task
/// that serves the stream.
#[derive(Clone, Copy, Debug, Default)]
struct ChunkTimings {
    read: Option<Duration>,
    convert: Option<Duration>,
}

impl ChunkTimings {
    /// Runs `convert` and keeps how long it took as the convert stage.
    fn time_convert<Output>(&mut self, convert: impl FnOnce() -> Output) -> Output {
        let started_at = Instant::now();
        let output = convert();
        self.convert = Some(started_at.elapsed());
        output
    }

    fn record(self) {
        if let Some(read) = self.read {
            BlockRangeStage::Read.record(read);
        }
        if let Some(convert) = self.convert {
            BlockRangeStage::Convert.record(convert);
        }
    }
}

/// Reads and converts the first chunk of a range at `view`, the view the
/// request's bounds were checked against.
///
/// The read keeps at most [`BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES`], so the
/// response opens after a small read, and checks every height it is offered,
/// up to 1,000, against retained history.
///
/// When heights remain after the blocks the read kept, also returns the plan
/// and the continuity that later chunks must follow. Local blocking reads
/// carry `hold` directly into `spawn_blocking`, while async reads run under
/// [`crate::block_range::BlockRangeStreamSlot::hold_during`], so a cancelled
/// caller keeps the slot and permit occupied until the read finishes.
fn offered_height_count(chunk: BlockHeightRange) -> usize {
    usize::try_from(
        chunk
            .end
            .value()
            .saturating_sub(chunk.start.value())
            .saturating_add(1),
    )
    .unwrap_or(usize::MAX)
}

/// Returns how many heights the read of the next chunk of `chunks` could
/// check at `read_at`, which is every height an ascending chunk holds up to
/// the visible tip.
fn offered_chunk_count(chunks: &BlockRangeChunks, read_at: &ChainEpoch) -> usize {
    chunks
        .next_chunk_at(read_at.visible_tip_height)
        .map_or(0, offered_height_count)
}

fn finalize_first_chunk<Reads: CompactBlockReads, Source: RangeSource<Reads>>(
    conversion: &Source,
    chunks: &mut BlockRangeChunks,
    max_bytes: usize,
    (read_at, blocks): (ChainEpoch, Source::Chunk),
    timings: &mut ChunkTimings,
) -> Result<(ChunkMessages<Source::Message>, LaterChunks), Status> {
    let kept = blocks.kept_blocks();
    let offered = offered_chunk_count(chunks, &read_at);
    let lane = classify_local_read_lane(offered, kept, max_bytes);
    chunks.advance(kept, read_at.visible_tip_height);
    let later_chunks = chunks
        .has_remaining()
        .then(|| {
            BlockRangeContinuity::after_first_chunk(
                blocks.endpoints(),
                read_at.id,
                read_at.visible_tip_height,
                matches!(chunks.order(), HeightOrder::Descending),
            )
            .map(|continuity| (*chunks, continuity, lane))
        })
        .transpose()?;
    let messages = timings.time_convert(|| conversion.messages(blocks))?;
    Ok((messages, later_chunks))
}

async fn read_first_chunk<Reads: CompactBlockReads, Source: RangeSource<Reads>>(
    reads: Reads,
    view: Reads::View,
    mut chunks: BlockRangeChunks,
    (conversion, max_bytes, cancel): (Source, usize, Arc<AtomicBool>),
    hold: Option<FirstChunkHold>,
) -> Result<(ChunkMessages<Source::Message>, LaterChunks), Status> {
    let Some(chunk) = chunks.next_chunk() else {
        return Ok((Vec::new(), None));
    };
    let order = chunks.order();
    let read = ChunkRead {
        chunk,
        order,
        max_bytes,
        view: ChunkView::Captured(view),
        cancel,
    };
    read_chunk(
        &reads,
        conversion.clone(),
        read,
        hold,
        move |read_at, blocks, timings| {
            finalize_first_chunk(
                &conversion,
                &mut chunks,
                max_bytes,
                (read_at, blocks),
                timings,
            )
        },
    )
    .await
    .map_err(|failure| match failure {
        ChunkReadFailure::TipBelowChunk(read_at) => newer_than_latest_block(
            first_height_to_send(chunk, matches!(order, HeightOrder::Descending)),
            read_at.visible_tip_height,
        ),
        ChunkReadFailure::Failed(status) => status,
    })
}

/// Reads every chunk after the first, each at the view current when it is
/// read, and hands each to the response.
///
/// Before each read the task waits for room in the response, which it has
/// once the client has taken every block of the chunk two before, so the
/// task reads the next chunk while the client takes the one before it and
/// the stream holds at most those two. The task holds no view while it
/// waits, so a slow client cannot keep a serving pair or a generation from
/// being replaced. A read failure, a reorg ending, or a chunk that cannot be
/// converted ends the stream with that status after the blocks before it.
/// A read that finds a height outside retained history, which fails with
/// `NOT_FOUND`, or that sees the tip lowered under it, which fails with
/// `OUT_OF_RANGE`, is followed by a read of the heights an earlier read checked
/// and the stream has not sent, when there are any and the client still
/// holds the response, so the stream sends them before it ends. Once the
/// client has dropped the response, the task
/// finishes the read in flight and starts no other, so it holds the stream's
/// slot only while that read runs.
type LaterChunkStep<Message> = (
    BlockRangeChunks,
    BlockRangeContinuity,
    LocalReadLane,
    ChunkMessages<Message>,
);

fn try_cached_later_chunk<Reads: CompactBlockReads, Source: RangeSource<Reads>>(
    reads: &Reads,
    conversion: &Source,
    (chunk, mut chunks, mut continuity): (BlockHeightRange, BlockRangeChunks, BlockRangeContinuity),
    max_bytes: usize,
) -> Option<Result<LaterChunkStep<Source::Message>, Status>> {
    let (read_at, blocks, read_duration) =
        conversion.try_read_cached(reads, None, (chunk, chunks.order(), max_bytes))?;
    let offered = offered_chunk_count(&chunks, &read_at);
    let mut timings = ChunkTimings {
        read: Some(read_duration),
        convert: None,
    };
    let link = continuity.link(chunk, &read_at, blocks.endpoints());
    let kept_blocks = blocks.kept_blocks();
    let converted = if link.continues() {
        timings.time_convert(|| conversion.messages(blocks))
    } else {
        Ok(Vec::new())
    };
    timings.record();
    Some(converted.and_then(|messages| {
        continuity.accept(link)?;
        chunks.advance(kept_blocks, read_at.visible_tip_height);
        let next_lane = classify_local_read_lane(offered, kept_blocks, max_bytes);
        Ok((chunks, continuity, next_lane, messages))
    }))
}

async fn read_uncached_later_chunk_with_retry<
    Reads: CompactBlockReads,
    Source: RangeSource<Reads>,
>(
    reads: &Reads,
    (chunk, chunks, continuity): (BlockHeightRange, BlockRangeChunks, BlockRangeContinuity),
    checked: Option<(BlockHeightRange, BlockRangeChunks)>,
    (conversion, max_bytes): (Source, usize),
    sink: &BlockRangeSink<Result<Source::Message, Status>>,
) -> Result<LaterChunkStep<Source::Message>, Status> {
    let cancel = sink.cancellation();
    let mut outcome = read_later_chunk(
        reads,
        chunk,
        chunks,
        continuity,
        (
            conversion.clone(),
            max_bytes,
            Arc::clone(&cancel),
            checked.is_none() || sink.is_closed(),
        ),
    )
    .await;
    if let Err(status) = &outcome
        && matches!(status.code(), Code::NotFound | Code::OutOfRange)
        && !sink.is_closed()
        && let Some((checked_range, only_checked)) = checked
    {
        outcome = read_later_chunk(
            reads,
            checked_range,
            only_checked,
            continuity,
            (conversion, max_bytes, cancel, true),
        )
        .await;
    }
    outcome
}

type StreamPollResult<Message> = Poll<Option<Result<Message, Status>>>;

type ColdReadFuture<Message> =
    Pin<Box<dyn Future<Output = Result<LaterChunkStep<Message>, Status>> + Send>>;

/// Pull-driven stateful stream for local canonical encoded block ranges.
///
/// Serves resident `RWF_NOWAIT` chunks inline up to `256 KiB` without spawning
/// a producer task or allocating an `mpsc` channel, while yielding every
/// `512 KiB` emitted for reactor fairness without bouncing every `32 KiB`
/// frame to the back of the run queue. Falls back lazily to at most one
/// spawned cold blocking read sized for sequential disk I/O (`512 KiB` to
/// `1 MiB`). Caps consecutive inline resident chunks when cold blocking reads
/// are waiting so warm bursts cannot starve cold streams.
struct PullRangeStream<Reads: CompactBlockReads, Source: RangeSource<Reads>>
where
    Result<Source::Message, Status>: StreamItemEndsStream,
{
    reads: Reads,
    conversion: Source,
    chunks: BlockRangeChunks,
    continuity: BlockRangeContinuity,
    lane: LocalReadLane,
    current: std::vec::IntoIter<Result<Source::Message, Status>>,
    cold_read: Option<ColdReadFuture<Source::Message>>,
    cancel: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
    limit: BlockRangeStreamLimit,
    slot: Option<BlockRangeStreamSlot>,
    consecutive_resident_chunks: usize,
    polled_since_yield: usize,
    emitted_bytes_since_yield: usize,
    done: bool,
}

impl<Reads: CompactBlockReads, Source: RangeSource<Reads>> PullRangeStream<Reads, Source>
where
    Result<Source::Message, Status>: StreamItemEndsStream,
{
    fn new(
        reads: Reads,
        conversion: Source,
        (chunks, continuity, lane): (BlockRangeChunks, BlockRangeContinuity, LocalReadLane),
        first_messages: ChunkMessages<Source::Message>,
        (limit, slot, opened_resident): (BlockRangeStreamLimit, BlockRangeStreamSlot, bool),
    ) -> Self {
        Self {
            reads,
            conversion,
            chunks,
            continuity,
            lane,
            current: first_messages.into_iter(),
            cold_read: None,
            cancel: Arc::new(AtomicBool::new(false)),
            cancel_notify: Arc::new(Notify::new()),
            limit,
            slot: Some(slot),
            consecutive_resident_chunks: usize::from(opened_resident),
            polled_since_yield: 0,
            emitted_bytes_since_yield: 0,
            done: false,
        }
    }

    fn poll_budget_exhausted(&self) -> bool {
        self.polled_since_yield > 0
            && (self.emitted_bytes_since_yield >= LOCAL_RESIDENT_YIELD_QUANTUM_BYTES
                || self.polled_since_yield >= CHUNK_YIELD_EVERY)
    }

    fn yield_turn(
        &mut self,
        context: &Context<'_>,
    ) -> Poll<Option<Result<Source::Message, Status>>> {
        self.polled_since_yield = 0;
        self.emitted_bytes_since_yield = 0;
        context.waker().wake_by_ref();
        Poll::Pending
    }

    fn finish_with_error(&mut self, status: Status) -> StreamPollResult<Source::Message> {
        self.done = true;
        drop(self.slot.take());
        Poll::Ready(Some(Err(status)))
    }

    fn finish_eof(&mut self) -> StreamPollResult<Source::Message> {
        self.done = true;
        drop(self.slot.take());
        Poll::Ready(None)
    }

    fn spawn_cold_read(
        &mut self,
        chunk: BlockHeightRange,
        checked: Option<(BlockHeightRange, BlockRangeChunks)>,
        has_limit: bool,
        cold_max_bytes: usize,
    ) {
        self.consecutive_resident_chunks = 0;
        let reads = self.reads.clone();
        let conversion = self.conversion.clone();
        let chunks = self.chunks;
        let continuity = self.continuity;
        let lane = self.lane;
        let limit = self.limit.clone();
        let cancel = Arc::clone(&self.cancel);
        let cancel_notify = Arc::clone(&self.cancel_notify);
        let slot = self.slot.clone();
        let span = tracing::Span::current();
        let join = tokio::spawn(
            async move {
                // Keep `slot` alive until the cold blocking read finishes and
                // drops its chunk, even if the caller drops the response.
                let _slot = slot;
                let _cold_guard = limit.enter_cold_read();
                let read_permit = if has_limit {
                    let notified = cancel_notify.notified();
                    tokio::pin!(notified);
                    // Register the wakeup before reading `cancel` so a Drop
                    // racing with startup cannot lose its notification.
                    notified.as_mut().enable();
                    if cancel.load(Ordering::Acquire) {
                        return Err(Status::cancelled("block-range stream cancelled"));
                    }
                    tokio::select! {
                        biased;
                        () = &mut notified => {
                            return Err(Status::cancelled("block-range stream cancelled"));
                        }
                        admission = limit.encoded_range_read_permit_for(RangeReadBackend::Local, lane) => {
                            Some(admission?)
                        }
                    }
                } else {
                    None
                };
                if cancel.load(Ordering::Acquire) {
                    drop(read_permit);
                    return Err(Status::cancelled("block-range stream cancelled"));
                }
                let mut outcome = read_later_chunk(
                    &reads,
                    chunk,
                    chunks,
                    continuity,
                    (
                        conversion.clone(),
                        cold_max_bytes,
                        Arc::clone(&cancel),
                        checked.is_none() || cancel.load(Ordering::Acquire),
                    ),
                )
                .await;
                if let Err(status) = &outcome
                    && matches!(status.code(), Code::NotFound | Code::OutOfRange)
                    && !cancel.load(Ordering::Acquire)
                    && let Some((checked_range, only_checked)) = checked
                {
                    outcome = read_later_chunk(
                        &reads,
                        checked_range,
                        only_checked,
                        continuity,
                        (conversion, cold_max_bytes, cancel, true),
                    )
                    .await;
                }
                drop(read_permit);
                outcome
            }
            .instrument(span),
        );
        self.cold_read = Some(Box::pin(async move {
            join.await
                .map_err(|error| Status::unavailable(format!("block-range read failed: {error}")))?
        }));
    }
    fn poll_current_message(
        &mut self,
        context: &Context<'_>,
    ) -> Option<StreamPollResult<Source::Message>> {
        if self.current.len() == 0 {
            return None;
        }
        if self.poll_budget_exhausted() {
            return Some(self.yield_turn(context));
        }
        let message_result = self.current.next()?;
        if let Ok(ref message) = message_result {
            self.polled_since_yield += 1;
            self.emitted_bytes_since_yield = self
                .emitted_bytes_since_yield
                .saturating_add(Source::message_byte_len(message));
        } else {
            return Some(self.finish_with_error(match message_result {
                Err(status) => status,
                Ok(_) => Status::internal("expected terminal stream error"),
            }));
        }
        Some(Poll::Ready(Some(message_result)))
    }

    fn apply_chunk_step(
        &mut self,
        (next_chunks, next_continuity, next_lane, messages): LaterChunkStep<Source::Message>,
    ) {
        self.chunks = next_chunks;
        self.continuity = next_continuity;
        self.lane = next_lane;
        self.current = messages.into_iter();
    }
}

impl<Reads: CompactBlockReads, Source: RangeSource<Reads>> Drop for PullRangeStream<Reads, Source>
where
    Result<Source::Message, Status>: StreamItemEndsStream,
{
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Release);
        self.cancel_notify.notify_waiters();
    }
}

impl<Reads: CompactBlockReads, Source: RangeSource<Reads>> Unpin for PullRangeStream<Reads, Source> where
    Result<Source::Message, Status>: StreamItemEndsStream
{
}

impl<Reads: CompactBlockReads, Source: RangeSource<Reads>> Stream for PullRangeStream<Reads, Source>
where
    Result<Source::Message, Status>: StreamItemEndsStream,
{
    type Item = Result<Source::Message, Status>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.done {
            return Poll::Ready(None);
        }
        loop {
            if let Some(ready) = this.poll_current_message(context) {
                return ready;
            }
            if let Some(cold_read) = this.cold_read.as_mut() {
                let outcome = match cold_read.as_mut().poll(context) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(outcome) => outcome,
                };
                this.cold_read = None;
                this.consecutive_resident_chunks = 0;
                this.polled_since_yield = 0;
                this.emitted_bytes_since_yield = 0;
                match outcome {
                    Ok(step) => {
                        this.apply_chunk_step(step);
                        continue;
                    }
                    Err(status) => return this.finish_with_error(status),
                }
            }
            let Some(chunk) = this.chunks.next_chunk() else {
                return this.finish_eof();
            };
            if this.poll_budget_exhausted() {
                this.consecutive_resident_chunks = 0;
                return this.yield_turn(context);
            }
            if this.limit.cold_readers_waiting() > 0
                && this.consecutive_resident_chunks >= MAX_CONSECUTIVE_RESIDENT_WHEN_COLD_WAITING
            {
                this.consecutive_resident_chunks = 0;
                return this.yield_turn(context);
            }
            let checked = this.chunks.checked_heights();
            let (has_limit, cold_max_bytes) = {
                let read_limit = this
                    .conversion
                    .encoded_range_read_limit(chunk, checked.map(|(range, _)| range));
                (
                    read_limit.is_some(),
                    later_chunk_budget(RangeReadBackend::Local, read_limit),
                )
            };
            if has_limit
                && let Some(hit) = try_cached_later_chunk(
                    &this.reads,
                    &this.conversion,
                    (chunk, this.chunks, this.continuity),
                    LOCAL_RESIDENT_READ_CHUNK_MAX_BYTES,
                )
            {
                match hit {
                    Ok(step) => {
                        this.apply_chunk_step(step);
                        this.consecutive_resident_chunks += 1;
                        continue;
                    }
                    Err(status) => return this.finish_with_error(status),
                }
            }
            this.spawn_cold_read(chunk, checked, has_limit, cold_max_bytes);
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.done {
            (0, Some(0))
        } else {
            (self.current.len(), None)
        }
    }
}

async fn stream_later_chunks<Reads: CompactBlockReads, Source: RangeSource<Reads>>(
    reads: Reads,
    (mut chunks, mut continuity, mut lane): (BlockRangeChunks, BlockRangeContinuity, LocalReadLane),
    conversion: Source,
    sink: BlockRangeSink<Result<Source::Message, Status>>,
) {
    let backend = range_read_backend(&reads);
    while let Some(chunk) = chunks.next_chunk() {
        let Some(room) = BlockRangeStage::Send
            .time_async(sink.room_for_chunk())
            .await
        else {
            return;
        };
        let checked = chunks.checked_heights();
        let limit = conversion.encoded_range_read_limit(chunk, checked.map(|(range, _)| range));
        let max_bytes = later_chunk_budget(backend, limit);
        if sink.is_closed() {
            return;
        }
        let outcome = if backend == RangeReadBackend::Local
            && limit.is_some()
            && let Some(hit) =
                try_cached_later_chunk(&reads, &conversion, (chunk, chunks, continuity), max_bytes)
        {
            hit
        } else {
            let read_permit = tokio::select! {
                biased;
                () = sink.closed() => return,
                admission = encoded_range_read_permit(limit, backend, lane) => match admission {
                    Ok(permit) => permit,
                    Err(status) => { room.fill(vec![Err(status)]); return; }
                }
            };
            if sink.is_closed() {
                drop(read_permit);
                return;
            }
            let outcome = read_uncached_later_chunk_with_retry(
                &reads,
                (chunk, chunks, continuity),
                checked,
                (conversion.clone(), max_bytes),
                &sink,
            )
            .await;
            drop(read_permit);
            outcome
        };
        match outcome {
            Ok((next_chunks, next_continuity, next_lane, messages)) => {
                chunks = next_chunks;
                continuity = next_continuity;
                lane = next_lane;
                room.fill(messages);
            }
            Err(status) => {
                room.fill(vec![Err(status)]);
                return;
            }
        }
    }
}

/// Reads `chunk`, the next chunk of `chunks`, at the view current when the
/// read runs.
///
/// The chunk is accepted only when it continues the chain the stream has
/// sent, and is converted only then. The tip check and the hash link run
/// where the chunk is read, and their outcome is recorded here, on the
/// stream's task. Returns the plan and the continuity moved past the chunk,
/// with its messages.
async fn read_later_chunk<Reads: CompactBlockReads, Source: RangeSource<Reads>>(
    reads: &Reads,
    chunk: BlockHeightRange,
    mut chunks: BlockRangeChunks,
    mut continuity: BlockRangeContinuity,
    (conversion, max_bytes, cancel, record_ending): (Source, usize, Arc<AtomicBool>, bool),
) -> Result<
    (
        BlockRangeChunks,
        BlockRangeContinuity,
        LocalReadLane,
        ChunkMessages<Source::Message>,
    ),
    Status,
> {
    let read = ChunkRead {
        chunk,
        order: chunks.order(),
        max_bytes,
        view: ChunkView::Current,
        cancel,
    };
    let sent = continuity;
    let (link, kept_blocks, read_at, messages) = read_chunk(
        reads,
        conversion.clone(),
        read,
        None,
        move |read_at, blocks, timings| {
            let link = sent.link(chunk, &read_at, blocks.endpoints());
            let kept_blocks = blocks.kept_blocks();
            let messages = if link.continues() {
                timings.time_convert(|| conversion.messages(blocks))?
            } else {
                Vec::new()
            };
            Ok((link, kept_blocks, read_at, messages))
        },
    )
    .await
    .map_err(|failure| match failure {
        ChunkReadFailure::TipBelowChunk(read_at) => {
            if continuity.tip_replaced_at_last_sent(&read_at) {
                // `ABORTED` is never retried, so the ending is always recorded.
                continuity.end_chain_replaced(chunk, &read_at)
            } else if continuity.has_sent_through_tip(&read_at)
                && chunk.start > read_at.visible_tip_height
            {
                newer_than_latest_block(chunk.start, read_at.visible_tip_height)
            } else if record_ending {
                continuity.end_below_tip(chunk, &read_at)
            } else {
                BlockRangeContinuity::below_tip(chunk, &read_at)
            }
        }
        ChunkReadFailure::Failed(status) => status,
    })?;
    continuity.accept(link)?;
    let offered = offered_chunk_count(&chunks, &read_at);
    chunks.advance(kept_blocks, read_at.visible_tip_height);
    let next_lane = classify_local_read_lane(offered, kept_blocks, max_bytes);
    Ok((chunks, continuity, next_lane, messages))
}

/// Reads one chunk and hands its blocks to `convert` on the blocking pool,
/// then records how long each stage that ran took.
///
/// The read stage is the storage read the serving mode reports, and is
/// recorded for a read that fails too.
async fn read_chunk<Reads, Source, Output>(
    reads: &Reads,
    source: Source,
    read: ChunkRead<Reads::View>,
    hold: Option<FirstChunkHold>,
    convert: impl FnOnce(ChainEpoch, Source::Chunk, &mut ChunkTimings) -> Result<Output, Status>
    + Send
    + 'static,
) -> Result<Output, ChunkReadFailure>
where
    Reads: CompactBlockReads,
    Source: RangeSource<Reads>,
    Output: Send + 'static,
{
    let outcome = source
        .read(
            reads,
            read,
            move |read_at, blocks| {
                let mut timings = ChunkTimings::default();
                let output = convert(read_at, blocks, &mut timings);
                (output, timings.convert)
            },
            hold,
        )
        .await;
    let mut timings = ChunkTimings {
        read: outcome.read_duration,
        convert: None,
    };
    let converted = outcome.converted.map(|(output, convert)| {
        timings.convert = convert;
        output
    });
    timings.record();
    converted?.map_err(ChunkReadFailure::Failed)
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        num::NonZeroU32,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
        },
        task::Poll,
        time::Duration,
    };

    use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
    use tonic::{Code, Status};
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, BlockHeight, BlockHeightRange, BlockId, ChainEpoch,
        ChainEpochId, ChainTipMetadata, CompactBlock, Network, NetworkUpgradeActivations,
        UnixTimestampMillis, wire::encode_branch_id_hex,
    };
    use zinder_query::ServedNetworkUpgrades;
    use zinder_store::HeightOrder;

    use super::{ChunkMessages, RangeSource};
    use crate::block_range::{BlockRangeStreamLimit, FirstChunkHold};
    use zinder_proto::compat::lightwalletd;

    use super::{
        BlockMethods, ChunkRead, ChunkReadFailure, ChunkReadOutcome, CompactBlockReads,
        RequestedBlock, lightd_info, resolve_shielded_shape,
    };
    use crate::{compact_block_messages::CompactBlockShape, stale_tip::StaleTipLimit};

    /// The block time in the header of the served tip in the slow-header
    /// test.
    const TIP_BLOCK_TIME: i64 = 1_700_000_000;

    /// Reads whose tip header read lasts while `clock` advances from one
    /// minute after [`TIP_BLOCK_TIME`] to 30 minutes after it.
    #[derive(Clone)]
    struct SlowTipHeaderReads {
        clock: Arc<AtomicI64>,
    }

    impl SlowTipHeaderReads {
        fn new() -> Self {
            Self {
                clock: Arc::new(AtomicI64::new(TIP_BLOCK_TIME + 60)),
            }
        }

        /// Block methods that refuse a tip older than 25 minutes, judged at
        /// this reads' clock.
        fn methods(&self) -> BlockMethods {
            let clock = Arc::clone(&self.clock);
            BlockMethods {
                stale_tip_limit: StaleTipLimit::after(Duration::from_mins(25)),
                ..BlockMethods::default()
            }
            .with_unix_clock(move || clock.load(Ordering::SeqCst))
        }
    }

    impl CompactBlockReads for SlowTipHeaderReads {
        type View = ChainEpoch;

        fn capture_view(&self) -> impl Future<Output = Result<ChainEpoch, Status>> + Send {
            std::future::ready(Ok(ChainEpoch {
                id: ChainEpochId::new(1),
                network: Network::ZcashRegtest,
                visible_tip_height: BlockHeight::new(1),
                visible_tip_hash: BlockHash::from_bytes([1; 32]),
                settled_tip_height: BlockHeight::new(1),
                settled_tip_hash: BlockHash::from_bytes([1; 32]),
                artifact_schema_version: ArtifactSchemaVersion::new(1),
                tip_metadata: ChainTipMetadata::new(0, 0, 0),
                created_at: UnixTimestampMillis::new(0),
            }))
        }

        fn view_chain_epoch(view: &ChainEpoch) -> ChainEpoch {
            *view
        }

        fn view_activations(
            &self,
            _view: &ChainEpoch,
        ) -> impl Future<Output = Result<NetworkUpgradeActivations, Status>> + Send {
            std::future::ready(Ok(zinder_testkit::sample_regtest_upgrade_activations()))
        }

        fn tip_block_time(
            &self,
            _view: &ChainEpoch,
        ) -> impl Future<Output = Result<i64, Status>> + Send {
            let clock = Arc::clone(&self.clock);
            async move {
                clock.store(TIP_BLOCK_TIME + 30 * 60, Ordering::SeqCst);
                Ok(TIP_BLOCK_TIME)
            }
        }

        fn read_compact_block(
            &self,
            _view: &ChainEpoch,
            _block: RequestedBlock,
        ) -> impl Future<Output = Result<CompactBlock, Status>> + Send {
            std::future::ready(Err(Status::unimplemented("the test serves no block")))
        }

        fn read_compact_block_chunk<Output, Convert>(
            &self,
            _read: ChunkRead<ChainEpoch>,
            _convert: Convert,
        ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
        where
            Output: Send + 'static,
            Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
        {
            std::future::ready(ChunkReadOutcome::unread(ChunkReadFailure::Failed(
                Status::unimplemented("the test serves no block range"),
            )))
        }
    }

    /// A tip call judges the tip's age when its header read ends, not when
    /// the call starts.
    ///
    /// The clock shows the tip one minute old when each call starts and
    /// advances past the 25-minute stale-tip limit while the call reads the
    /// tip's header.
    #[tokio::test]
    async fn a_tip_call_judges_the_tip_age_after_its_header_read() {
        let latest_block_reads = SlowTipHeaderReads::new();
        let latest_block = latest_block_reads
            .methods()
            .latest_block(&latest_block_reads)
            .await;
        assert_eq!(
            latest_block.err().map(|status| status.code()),
            Some(Code::Unavailable),
            "GetLatestBlock must see the tip 30 minutes old when its header read ends"
        );

        let lightd_info_reads = SlowTipHeaderReads::new();
        let lightd_info_response = lightd_info_reads
            .methods()
            .lightd_info(&lightd_info_reads, true, |_view| {
                std::future::ready(Ok(zinder_query::ServedNetworkUpgrades {
                    activations: zinder_testkit::sample_regtest_upgrade_activations(),
                    serves_post_quantum_addresses: false,
                }))
            })
            .await;
        assert_eq!(
            lightd_info_response.err().map(|status| status.code()),
            Some(Code::Unavailable),
            "GetLightdInfo must see the tip 30 minutes old when its header read ends"
        );
    }

    /// One scripted chain view: its epoch and the activation schedule the
    /// writer had admitted with it.
    struct ScriptedView {
        epoch: ChainEpoch,
        activations: NetworkUpgradeActivations,
    }

    /// Reads that hand out `views` in order, repeating the last one, and
    /// count the views captured.
    #[derive(Clone)]
    struct ScriptedViews {
        views: Arc<parking_lot::Mutex<std::collections::VecDeque<Arc<ScriptedView>>>>,
        captures: Arc<AtomicUsize>,
        ephemeral_captures: Arc<AtomicUsize>,
    }

    impl ScriptedViews {
        fn new(views: impl IntoIterator<Item = (u32, NetworkUpgradeActivations)>) -> Self {
            let views = views
                .into_iter()
                .map(|(tip, activations)| {
                    Arc::new(ScriptedView {
                        epoch: ChainEpoch {
                            id: ChainEpochId::new(u64::from(tip)),
                            network: Network::ZcashRegtest,
                            visible_tip_height: BlockHeight::new(tip),
                            visible_tip_hash: BlockHash::from_bytes([1; 32]),
                            settled_tip_height: BlockHeight::new(tip),
                            settled_tip_hash: BlockHash::from_bytes([1; 32]),
                            artifact_schema_version: ArtifactSchemaVersion::new(1),
                            tip_metadata: ChainTipMetadata::new(0, 0, 0),
                            created_at: UnixTimestampMillis::new(0),
                        },
                        activations,
                    })
                })
                .collect();
            Self {
                views: Arc::new(parking_lot::Mutex::new(views)),
                captures: Arc::new(AtomicUsize::new(0)),
                ephemeral_captures: Arc::new(AtomicUsize::new(0)),
            }
        }

        /// The views captured as observed, which a serving pair retains.
        fn captures(&self) -> usize {
            self.captures.load(Ordering::SeqCst)
        }

        /// The views captured by probes, which retain nothing.
        fn ephemeral_captures(&self) -> usize {
            self.ephemeral_captures.load(Ordering::SeqCst)
        }

        fn next_view(&self) -> Result<Arc<ScriptedView>, Status> {
            let mut views = self.views.lock();
            let view = if views.len() > 1 {
                views.pop_front()
            } else {
                views.front().cloned()
            };
            view.ok_or_else(|| Status::unavailable("no scripted view"))
        }
    }

    impl CompactBlockReads for ScriptedViews {
        type View = Arc<ScriptedView>;

        fn capture_view(&self) -> impl Future<Output = Result<Self::View, Status>> + Send {
            self.captures.fetch_add(1, Ordering::SeqCst);
            std::future::ready(self.next_view())
        }

        fn capture_ephemeral_view(
            &self,
        ) -> impl Future<Output = Result<Self::View, Status>> + Send {
            self.ephemeral_captures.fetch_add(1, Ordering::SeqCst);
            std::future::ready(self.next_view())
        }

        fn view_chain_epoch(view: &Self::View) -> ChainEpoch {
            view.epoch
        }

        fn view_activations(
            &self,
            view: &Self::View,
        ) -> impl Future<Output = Result<NetworkUpgradeActivations, Status>> + Send {
            std::future::ready(Ok(view.activations.clone()))
        }

        fn tip_block_time(
            &self,
            _view: &Self::View,
        ) -> impl Future<Output = Result<i64, Status>> + Send {
            std::future::ready(Err(Status::unimplemented("the test serves no tip time")))
        }

        fn read_compact_block(
            &self,
            _view: &Self::View,
            _block: RequestedBlock,
        ) -> impl Future<Output = Result<CompactBlock, Status>> + Send {
            std::future::ready(Err(Status::unimplemented("the test serves no block")))
        }

        fn read_compact_block_chunk<Output, Convert>(
            &self,
            _read: ChunkRead<Self::View>,
            _convert: Convert,
        ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
        where
            Output: Send + 'static,
            Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
        {
            std::future::ready(ChunkReadOutcome::unread(ChunkReadFailure::Failed(
                Status::unimplemented("the test serves no block range"),
            )))
        }
    }

    fn sapling_orchard() -> Result<CompactBlockShape, Status> {
        CompactBlockShape::for_range(&[
            lightwalletd::PoolType::Sapling as i32,
            lightwalletd::PoolType::Orchard as i32,
        ])
    }

    /// Equivalence needs a view that reaches the request's end and an
    /// Ironwood activation above it.
    #[tokio::test]
    async fn two_pool_equivalence_needs_a_view_that_reaches_the_request_end() -> Result<(), Status>
    {
        let explicit = sapling_orchard()?;
        let default_shape = explicit
            .default_shielded_equivalent()
            .ok_or_else(|| Status::internal("the selection omits only Ironwood"))?;
        let scheduled = zinder_testkit::sample_regtest_upgrade_activations();
        let unscheduled = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        let end = BlockHeight::new(700);

        // A view that reaches the end and carries no activation at or below
        // it proves equivalence.
        let covering = ScriptedViews::new([(700, unscheduled.clone())]);
        assert_eq!(
            resolve_shielded_shape(&covering, explicit, end).await,
            default_shape
        );
        // An activation at or below the end disproves it.
        let activated = ScriptedViews::new([(700, scheduled.clone())]);
        assert_eq!(
            resolve_shielded_shape(&activated, explicit, end).await,
            explicit
        );
        let below_activation = ScriptedViews::new([(700, scheduled.clone())]);
        assert_eq!(
            resolve_shielded_shape(&below_activation, explicit, BlockHeight::new(602)).await,
            default_shape
        );

        // The first view stops short of the end and has no activation yet; the
        // writer admits one before the next view, which sees the end. The
        // short view proves nothing, so the explicit pools stay.
        let successive = ScriptedViews::new([(100, unscheduled), (700, scheduled)]);
        assert_eq!(
            resolve_shielded_shape(&successive, explicit, end).await,
            explicit
        );
        assert_eq!(successive.ephemeral_captures(), 1);
        assert_eq!(successive.captures(), 0, "the probe observed a view");
        Ok(())
    }

    /// A request that waits for an encoded-range permit holds no observed
    /// view while it waits, and captures one only once it is admitted.
    #[tokio::test]
    async fn a_queued_first_chunk_captures_an_observed_view_only_once_admitted()
    -> Result<(), Status> {
        let one_stream = NonZeroU32::new(1).ok_or_else(|| Status::internal("zero streams"))?;
        let limit = crate::block_range::BlockRangeStreamLimit::new(one_stream);
        let mut held = limit.hold_free_encoded_range_read_permits();
        let reads =
            ScriptedViews::new([(700, NetworkUpgradeActivations::empty(Network::ZcashRegtest))]);
        let waiting = tokio::spawn({
            let (reads, limit) = (reads.clone(), limit.clone());
            async move {
                super::first_chunk_view(&reads, BlockHeight::new(10), Some(&limit), false).await
            }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "the request did not queue");
        assert_eq!(reads.ephemeral_captures(), 1);
        assert_eq!(reads.captures(), 0, "a queued request observed a view");

        drop(held.pop());
        let (_view, permit) = waiting
            .await
            .map_err(|error| Status::internal(error.to_string()))??;
        assert!(permit.is_some());
        assert_eq!(reads.captures(), 1);
        drop(held);
        Ok(())
    }

    fn reader_wait_stage(handle: &PrometheusHandle, suffix: &str) -> Option<f64> {
        let series = format!(
            "zinder_lightwalletd_block_range_stage_duration_seconds_{suffix}{{stage=\"reader_wait\"}} "
        );
        handle.render().lines().find_map(|line| {
            line.strip_prefix(series.as_str())?
                .trim()
                .parse::<f64>()
                .ok()
        })
    }

    /// A first chunk that queues behind the 16 encoded range readers records
    /// its wait as the `reader_wait` stage, in the histogram its limit bound
    /// when it was created rather than one looked up per wait.
    #[tokio::test]
    async fn a_queued_first_chunk_records_its_reader_wait_in_the_bound_histogram()
    -> Result<(), Box<dyn std::error::Error>> {
        const HOLD: Duration = Duration::from_millis(50);
        let bound = PrometheusBuilder::new().build_recorder();
        let one_stream = NonZeroU32::new(1).ok_or("zero streams")?;
        let limit = metrics::with_local_recorder(&bound, || {
            crate::block_range::BlockRangeStreamLimit::new(one_stream)
        });
        let later = PrometheusBuilder::new().build_recorder();
        let _later_guard = metrics::set_default_local_recorder(&later);
        let mut held = limit.hold_free_encoded_range_read_permits();
        let reads =
            ScriptedViews::new([(700, NetworkUpgradeActivations::empty(Network::ZcashRegtest))]);
        let waiting = tokio::spawn({
            let (reads, limit) = (reads.clone(), limit.clone());
            async move {
                super::first_chunk_view(&reads, BlockHeight::new(10), Some(&limit), false).await
            }
        });
        // On this current-thread runtime, the tip probe's capture shows the
        // task has started timing its wait, so the hold below lies inside it.
        while reads.ephemeral_captures() == 0 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(HOLD).await;
        assert_eq!(
            reader_wait_stage(&bound.handle(), "count"),
            Some(0.0),
            "the queued chunk has not taken a permit"
        );
        drop(held.pop());
        let (_view, permit) = waiting.await??;
        drop(permit);
        assert_eq!(reader_wait_stage(&bound.handle(), "count"), Some(1.0));
        assert!(
            reader_wait_stage(&bound.handle(), "sum")
                .is_some_and(|waited| waited >= HOLD.as_secs_f64()),
            "the queued chunk must record at least the time the permits were held"
        );
        assert_eq!(
            reader_wait_stage(&later.handle(), "count"),
            None,
            "the wait must use the histogram bound with the limit"
        );
        drop(held);
        Ok(())
    }

    /// A first chunk that finds an encoded range reader permit free takes it
    /// without yielding, even when its task's cooperative budget is spent,
    /// and records a zero `reader_wait`.
    #[tokio::test]
    async fn a_first_chunk_with_a_free_permit_takes_it_without_yielding()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = PrometheusBuilder::new().build_recorder();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        let one_stream = NonZeroU32::new(1).ok_or("zero streams")?;
        let limit = crate::block_range::BlockRangeStreamLimit::new(one_stream);
        let reads =
            ScriptedViews::new([(700, NetworkUpgradeActivations::empty(Network::ZcashRegtest))]);
        let mut first = std::pin::pin!(super::first_chunk_view(
            &reads,
            BlockHeight::new(10),
            Some(&limit),
            false,
        ));
        let polled = std::future::poll_fn(|context| {
            while let std::task::Poll::Ready(progress) = tokio::task::coop::poll_proceed(context) {
                progress.made_progress();
            }
            std::task::Poll::Ready(first.as_mut().poll(context))
        })
        .await;
        let std::task::Poll::Ready(admitted) = polled else {
            return Err("a first chunk with a free permit must not yield".into());
        };
        let (_view, permit) = admitted?;
        assert!(permit.is_some());
        assert_eq!(reader_wait_stage(&recorder.handle(), "count"), Some(1.0));
        assert_eq!(reader_wait_stage(&recorder.handle(), "sum"), Some(0.0));
        Ok(())
    }

    /// A listener at its stream limit refuses a two-pool request before it
    /// captures a view or reads an activation schedule.
    #[tokio::test]
    async fn a_saturated_listener_refuses_a_two_pool_request_before_any_view_read()
    -> Result<(), Status> {
        let one_stream = NonZeroU32::new(1).ok_or_else(|| Status::internal("zero streams"))?;
        let methods = BlockMethods::default()
            .with_max_concurrent_block_range_streams(one_stream)
            .with_block_range_admission_wait(Duration::ZERO);
        let reads =
            ScriptedViews::new([(700, NetworkUpgradeActivations::empty(Network::ZcashRegtest))]);
        let _held = methods.block_range_streams().open().await?;
        let request = lightwalletd::BlockRange {
            start: Some(lightwalletd::BlockId {
                height: 1,
                hash: Vec::new(),
            }),
            end: Some(lightwalletd::BlockId {
                height: 700,
                hash: Vec::new(),
            }),
            pool_types: vec![
                lightwalletd::PoolType::Sapling as i32,
                lightwalletd::PoolType::Orchard as i32,
            ],
        };
        let refused = methods
            .encoded_block_range(&reads, &request, CompactBlockShape::for_range)
            .await;
        assert_eq!(
            refused.err().map(|status| status.code()),
            Some(Code::Unavailable)
        );
        assert_eq!(reads.captures(), 0);
        Ok(())
    }

    #[test]
    fn lightd_info_reports_the_active_branch_and_the_next_pending_upgrade() {
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let branch_hex = |name: &str| {
            activations
                .activations()
                .iter()
                .find(|activation| activation.name == name)
                .map(|activation| encode_branch_id_hex(activation.branch_id))
        };

        let before_nu5 = lightd_info(
            &activations,
            BlockHeight::new(1),
            BlockHeight::new(1),
            true,
            false,
        );
        assert_eq!(Some(before_nu5.consensus_branch_id), branch_hex("Canopy"));
        assert_eq!(before_nu5.upgrade_name, "NU5");
        assert_eq!(before_nu5.upgrade_height, 2);

        let before_nu6_3 = lightd_info(
            &activations,
            BlockHeight::new(602),
            BlockHeight::new(602),
            true,
            false,
        );
        assert_eq!(Some(before_nu6_3.consensus_branch_id), branch_hex("NU6.2"));
        assert_eq!(before_nu6_3.upgrade_name, "NU6.3");
        assert_eq!(before_nu6_3.upgrade_height, 603);

        let before_nu7 = lightd_info(
            &activations,
            BlockHeight::new(603),
            BlockHeight::new(603),
            true,
            false,
        );
        assert_eq!(Some(before_nu7.consensus_branch_id), branch_hex("NU6.3"));
        assert_eq!(before_nu7.upgrade_name, "NU7");
        assert_eq!(before_nu7.upgrade_height, 703);

        let none_pending = lightd_info(
            &activations,
            BlockHeight::new(703),
            BlockHeight::new(703),
            true,
            false,
        );
        assert_eq!(Some(none_pending.consensus_branch_id), branch_hex("NU7"));
        assert_eq!(none_pending.upgrade_name, "");
        assert_eq!(none_pending.upgrade_height, 0);
    }

    #[test]
    fn lightd_info_reports_the_shared_build_identity() {
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let lightd_info_response = lightd_info(
            &activations,
            BlockHeight::new(1),
            BlockHeight::new(1),
            true,
            false,
        );

        assert_eq!(lightd_info_response.version, env!("CARGO_PKG_VERSION"));
        assert_eq!(
            lightd_info_response.git_commit,
            zinder_runtime::BUILD_GIT_COMMIT
        );
    }

    #[test]
    fn requested_block_decodes_each_hash_dialect_and_validates_selectors() {
        use super::{lightwalletd, requested_block};
        use zinder_core::wire::{decode_internal_block_hash, decode_rpc_block_hash_bytes};

        // Testnet block 4031230 (non-palindromic): internal vs RPC byte order.
        let internal_bytes: [u8; 32] = [
            0xee, 0xce, 0xfc, 0x22, 0xf4, 0xa0, 0x9f, 0xe4, 0x30, 0x6f, 0x40, 0xaf, 0xa3, 0xa6,
            0xf3, 0xdb, 0x17, 0x3f, 0x1a, 0x5e, 0x3a, 0x0c, 0xcc, 0x3d, 0x8f, 0xeb, 0x22, 0xc6,
            0xba, 0xf1, 0x33, 0x00,
        ];
        let mut rpc_bytes = internal_bytes;
        rpc_bytes.reverse();
        let expected_hash = BlockHash::from_bytes(internal_bytes);

        let by_hash = |hash| lightwalletd::BlockId { height: 0, hash };
        assert_eq!(
            requested_block(
                &by_hash(internal_bytes.to_vec()),
                decode_internal_block_hash
            )
            .ok(),
            Some(RequestedBlock::Hash(expected_hash))
        );
        assert_eq!(
            requested_block(&by_hash(rpc_bytes.to_vec()), decode_rpc_block_hash_bytes).ok(),
            Some(RequestedBlock::Hash(expected_hash))
        );

        // Positive height takes precedence over hash length in requested_block.
        let height_with_short_hash = requested_block(
            &lightwalletd::BlockId {
                height: 42,
                hash: vec![0xaa],
            },
            decode_rpc_block_hash_bytes,
        );
        assert_eq!(
            height_with_short_hash.ok(),
            Some(RequestedBlock::Height(BlockHeight::new(42)))
        );

        for length in [0, 31, 33] {
            let outcome =
                requested_block(&by_hash(vec![0xaa; length]), decode_rpc_block_hash_bytes);
            assert_eq!(
                outcome.err().map(|status| status.code()),
                Some(Code::InvalidArgument)
            );
        }
    }

    fn test_settled_epoch(id: u64, settled: u32, hash_byte: u8) -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(id),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(settled + 5),
            visible_tip_hash: BlockHash::from_bytes([hash_byte.wrapping_add(1); 32]),
            settled_tip_height: BlockHeight::new(settled),
            settled_tip_hash: BlockHash::from_bytes([hash_byte; 32]),
            artifact_schema_version: zinder_core::ArtifactSchemaVersion::new(1),
            tip_metadata: zinder_core::ChainTipMetadata::empty(),
            created_at: zinder_core::UnixTimestampMillis::new(0),
        }
    }

    #[test]
    fn settled_unary_block_cache_advances_monotonically_and_evicts_lru_with_overhead()
    -> Result<(), Box<dyn std::error::Error>> {
        use super::{SETTLED_UNARY_BLOCK_CACHE_ENTRY_OVERHEAD, SettledUnaryBlockCache};
        use std::num::NonZeroUsize;
        use zinder_core::CanonicalHistoryBounds;
        use zinder_proto::compat::lightwalletd::EncodedBlock;
        use zinder_store::CompactBlockSpliceSelection;

        let bounds = CanonicalHistoryBounds::complete();
        let sel = CompactBlockSpliceSelection {
            include_transparent: false,
            include_pq_transparent: false,
            nullifiers_only: false,
            retain_all_transactions: false,
        };
        let block = |byte: u8| -> Result<EncodedBlock, Box<dyn std::error::Error>> {
            Ok(EncodedBlock::encode(&lightwalletd::CompactBlock {
                height: u64::from(byte),
                hash: vec![byte; 32],
                ..Default::default()
            })?)
        };
        let (b1, b2, b3, b5) = (block(1)?, block(2)?, block(3)?, block(5)?);
        let entry_cost = b1
            .as_length_prefixed()
            .len()
            .saturating_add(SETTLED_UNARY_BLOCK_CACHE_ENTRY_OVERHEAD);
        let cache = SettledUnaryBlockCache::with_limits(
            NonZeroUsize::MIN.saturating_add(1),
            entry_cost * 2,
        );

        let (epoch_old, epoch_new, epoch_next, epoch_reorg) = (
            test_settled_epoch(1, 10, 0x10),
            test_settled_epoch(2, 20, 0x20),
            test_settled_epoch(3, 25, 0x25),
            test_settled_epoch(4, 25, 0x99),
        );

        cache.insert((BlockHeight::new(10), sel), &b1, &epoch_new, bounds);
        cache.insert((BlockHeight::new(20), sel), &b2, &epoch_new, bounds);

        // Concurrent reader with an older epoch reads <= min(settled_tip) without
        // wiping the cache or regressing last_epoch_id; stale inserts are skipped.
        assert_eq!(
            cache.get(BlockHeight::new(10), sel, &epoch_old, bounds),
            Some(b1)
        );
        assert_eq!(
            cache.get(BlockHeight::new(20), sel, &epoch_old, bounds),
            None
        );
        cache.insert((BlockHeight::new(5), sel), &b5, &epoch_old, bounds);
        assert_eq!(
            cache.get(BlockHeight::new(5), sel, &epoch_new, bounds),
            None
        );
        assert_eq!(
            cache.get(BlockHeight::new(20), sel, &epoch_new, bounds),
            Some(b2.clone())
        );

        // Forward advance preserves entries; LRU evicts height 10 (height 20 promoted).
        cache.insert((BlockHeight::new(25), sel), &b3, &epoch_next, bounds);
        assert_eq!(
            cache.get(BlockHeight::new(10), sel, &epoch_next, bounds),
            None
        );
        assert_eq!(
            cache.get(BlockHeight::new(20), sel, &epoch_next, bounds),
            Some(b2)
        );
        assert_eq!(
            cache.get(BlockHeight::new(25), sel, &epoch_next, bounds),
            Some(b3)
        );

        // Genuine reorg at epoch.id >= last_epoch_id clears cached entries.
        assert_eq!(
            cache.get(BlockHeight::new(20), sel, &epoch_reorg, bounds),
            None
        );
        Ok(())
    }

    #[derive(Clone, Copy)]
    enum EncodedStubMode {
        Fallback,
    }

    #[derive(Clone)]
    struct GatedFirstChunkReads {
        epoch: ChainEpoch,
        retain_hold_on_blocking_read: bool,
        encoded_mode: Option<EncodedStubMode>,
        encoded_entered_tx:
            Arc<parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<Arc<AtomicBool>>>>>,
        encoded_release_rx: Arc<parking_lot::Mutex<Option<std::sync::mpsc::Receiver<()>>>>,
        chunk_entered_tx:
            Arc<parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<Arc<AtomicBool>>>>>,
        chunk_release_rx: Arc<parking_lot::Mutex<Option<std::sync::mpsc::Receiver<()>>>>,
        async_release_rx: Arc<parking_lot::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
        read_thread_is_not_caller: Arc<AtomicBool>,
    }

    struct BlockingReadControls {
        reads: GatedFirstChunkReads,
        encoded_entered: tokio::sync::oneshot::Receiver<Arc<AtomicBool>>,
        encoded_release: std::sync::mpsc::Sender<()>,
        chunk_entered: tokio::sync::oneshot::Receiver<Arc<AtomicBool>>,
        chunk_release: std::sync::mpsc::Sender<()>,
    }

    impl GatedFirstChunkReads {
        fn blocking(encoded_mode: Option<EncodedStubMode>) -> BlockingReadControls {
            let (enc_entered_tx, enc_entered_rx) = tokio::sync::oneshot::channel();
            let (enc_release_tx, enc_release_rx) = std::sync::mpsc::channel();
            let (chunk_entered_tx, chunk_entered_rx) = tokio::sync::oneshot::channel();
            let (chunk_release_tx, chunk_release_rx) = std::sync::mpsc::channel();
            let reads = Self {
                epoch: test_settled_epoch(1, 20, 0x20),
                retain_hold_on_blocking_read: true,
                encoded_mode,
                encoded_entered_tx: Arc::new(parking_lot::Mutex::new(Some(enc_entered_tx))),
                encoded_release_rx: Arc::new(parking_lot::Mutex::new(Some(enc_release_rx))),
                chunk_entered_tx: Arc::new(parking_lot::Mutex::new(Some(chunk_entered_tx))),
                chunk_release_rx: Arc::new(parking_lot::Mutex::new(Some(chunk_release_rx))),
                async_release_rx: Arc::new(parking_lot::Mutex::new(None)),
                read_thread_is_not_caller: Arc::new(AtomicBool::new(false)),
            };
            BlockingReadControls {
                reads,
                encoded_entered: enc_entered_rx,
                encoded_release: enc_release_tx,
                chunk_entered: chunk_entered_rx,
                chunk_release: chunk_release_tx,
            }
        }

        fn async_fallback() -> (
            Self,
            tokio::sync::oneshot::Receiver<Arc<AtomicBool>>,
            tokio::sync::oneshot::Sender<()>,
        ) {
            let (chunk_entered_tx, chunk_entered_rx) = tokio::sync::oneshot::channel();
            let (async_release_tx, async_release_rx) = tokio::sync::oneshot::channel();
            let reads = Self {
                epoch: test_settled_epoch(1, 20, 0x20),
                retain_hold_on_blocking_read: false,
                encoded_mode: None,
                encoded_entered_tx: Arc::new(parking_lot::Mutex::new(None)),
                encoded_release_rx: Arc::new(parking_lot::Mutex::new(None)),
                chunk_entered_tx: Arc::new(parking_lot::Mutex::new(Some(chunk_entered_tx))),
                chunk_release_rx: Arc::new(parking_lot::Mutex::new(None)),
                async_release_rx: Arc::new(parking_lot::Mutex::new(Some(async_release_rx))),
                read_thread_is_not_caller: Arc::new(AtomicBool::new(false)),
            };
            (reads, chunk_entered_rx, async_release_tx)
        }
    }

    impl CompactBlockReads for GatedFirstChunkReads {
        type View = ChainEpoch;

        fn capture_view(&self) -> impl Future<Output = Result<Self::View, Status>> + Send {
            std::future::ready(Ok(self.epoch))
        }

        fn view_chain_epoch(view: &Self::View) -> ChainEpoch {
            *view
        }

        fn view_activations(
            &self,
            _view: &Self::View,
        ) -> impl Future<Output = Result<NetworkUpgradeActivations, Status>> + Send {
            std::future::ready(Ok(zinder_testkit::sample_regtest_upgrade_activations()))
        }

        fn tip_block_time(
            &self,
            _view: &Self::View,
        ) -> impl Future<Output = Result<i64, Status>> + Send {
            std::future::ready(Ok(0))
        }

        fn read_compact_block(
            &self,
            _view: &Self::View,
            _block: RequestedBlock,
        ) -> impl Future<Output = Result<CompactBlock, Status>> + Send {
            std::future::ready(Err(Status::unimplemented("unused")))
        }

        fn retains_first_chunk_hold_on_blocking_read(&self, _view: &Self::View) -> bool {
            self.retain_hold_on_blocking_read
        }

        async fn read_encoded_compact_block_chunk_holding(
            &self,
            view: super::ChunkView<Self::View>,
            _request: zinder_store::EncodedCompactBlockRangeRequest,
            cancel: Arc<AtomicBool>,
            hold: Option<super::FirstChunkHold>,
        ) -> (
            super::EncodedChunkReadOutcome<Self::View>,
            Option<super::FirstChunkHold>,
        ) {
            let Some(EncodedStubMode::Fallback) = self.encoded_mode else {
                return (super::EncodedChunkReadOutcome::Fallback(view), hold);
            };
            let caller_thread = std::thread::current().id();
            let entered_tx = self.encoded_entered_tx.lock().take();
            let release_rx = self.encoded_release_rx.lock().take();
            let thread_flag = Arc::clone(&self.read_thread_is_not_caller);
            tokio::task::spawn_blocking(move || {
                thread_flag.store(
                    std::thread::current().id() != caller_thread,
                    Ordering::Release,
                );
                if let Some(tx) = entered_tx {
                    let _ = tx.send(cancel);
                }
                if let Some(rx) = release_rx {
                    let _ = rx.recv();
                }
                (super::EncodedChunkReadOutcome::Fallback(view), hold)
            })
            .await
            .unwrap_or_else(|error| {
                (
                    super::EncodedChunkReadOutcome::Failed {
                        read_duration: None,
                        failure: ChunkReadFailure::Failed(Status::internal(error.to_string())),
                    },
                    None,
                )
            })
        }

        fn read_compact_block_chunk<Output, Convert>(
            &self,
            read: ChunkRead<Self::View>,
            convert: Convert,
        ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
        where
            Output: Send + 'static,
            Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
        {
            let epoch = self.epoch;
            let entered_tx = self.chunk_entered_tx.lock().take();
            let async_rx = self.async_release_rx.lock().take();
            async move {
                if let Some(tx) = entered_tx {
                    let _ = tx.send(read.cancel);
                }
                if let Some(rx) = async_rx {
                    let _ = rx.await;
                }
                ChunkReadOutcome {
                    read_duration: Some(Duration::ZERO),
                    converted: Ok(convert(epoch, vec![test_compact_block(1)])),
                }
            }
        }

        async fn read_compact_block_chunk_holding<Output, Convert>(
            &self,
            read: ChunkRead<Self::View>,
            convert: Convert,
            hold: Option<super::FirstChunkHold>,
        ) -> ChunkReadOutcome<Output>
        where
            Output: Send + 'static,
            Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
        {
            if !self.retain_hold_on_blocking_read {
                let outcome = self.read_compact_block_chunk(read, convert).await;
                drop(hold);
                return outcome;
            }
            let epoch = self.epoch;
            let caller_thread = std::thread::current().id();
            let entered_tx = self.chunk_entered_tx.lock().take();
            let release_rx = self.chunk_release_rx.lock().take();
            let thread_flag = Arc::clone(&self.read_thread_is_not_caller);
            let (outcome, hold) = tokio::task::spawn_blocking(move || {
                thread_flag.store(
                    std::thread::current().id() != caller_thread,
                    Ordering::Release,
                );
                if let Some(tx) = entered_tx {
                    let _ = tx.send(read.cancel);
                }
                if let Some(rx) = release_rx {
                    let _ = rx.recv();
                }
                let outcome = ChunkReadOutcome {
                    read_duration: Some(Duration::ZERO),
                    converted: Ok(convert(epoch, vec![test_compact_block(1)])),
                };
                (outcome, hold)
            })
            .await
            .unwrap_or_else(|error| {
                (
                    ChunkReadOutcome::unread(ChunkReadFailure::Failed(Status::internal(
                        error.to_string(),
                    ))),
                    None,
                )
            });
            drop(hold);
            outcome
        }
    }

    fn test_compact_block(height: u32) -> CompactBlock {
        CompactBlock::empty(
            zinder_core::BlockId::new(BlockHeight::new(height), BlockHash::from_bytes([1; 32])),
            BlockHash::from_bytes([0; 32]),
            0,
            zinder_core::CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        )
    }

    struct DropOrderSentinel {
        limit: crate::block_range::BlockRangeStreamLimit,
        slot_held_on_drop: Arc<AtomicBool>,
        permit_held_on_drop: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
    }

    impl Drop for DropOrderSentinel {
        fn drop(&mut self) {
            self.slot_held_on_drop
                .store(self.limit.has_no_free_slots(), Ordering::Release);
            self.permit_held_on_drop.store(
                self.limit
                    .try_encoded_range_read_permit_for(
                        crate::block_range::RangeReadBackend::Local,
                        crate::block_range::LocalReadLane::SparseOrOpening,
                    )
                    .is_none(),
                Ordering::Release,
            );
            self.dropped.store(true, Ordering::Release);
        }
    }

    #[derive(Clone)]
    struct DropTrackedSource {
        limit: crate::block_range::BlockRangeStreamLimit,
        slot_held_on_drop: Arc<AtomicBool>,
        permit_held_on_drop: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
        use_encoded_path: bool,
    }

    impl super::RangeSource<GatedFirstChunkReads> for DropTrackedSource {
        type Chunk = Vec<CompactBlock>;
        type Message = DropOrderSentinel;

        fn encoded_range_read_limit(
            &self,
            _chunk: zinder_core::BlockHeightRange,
            _retry: Option<zinder_core::BlockHeightRange>,
        ) -> Option<&crate::block_range::BlockRangeStreamLimit> {
            Some(&self.limit)
        }

        fn messages(
            &self,
            _blocks: Self::Chunk,
        ) -> Result<super::ChunkMessages<Self::Message>, Status> {
            Ok(vec![Ok(DropOrderSentinel {
                limit: self.limit.clone(),
                slot_held_on_drop: Arc::clone(&self.slot_held_on_drop),
                permit_held_on_drop: Arc::clone(&self.permit_held_on_drop),
                dropped: Arc::clone(&self.dropped),
            })])
        }

        fn read<Output, Convert>(
            &self,
            reads: &GatedFirstChunkReads,
            read: ChunkRead<ChainEpoch>,
            convert: Convert,
            hold: Option<super::FirstChunkHold>,
        ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
        where
            Output: Send + 'static,
            Convert: FnOnce(ChainEpoch, Self::Chunk) -> Output + Send + 'static,
        {
            let use_encoded = self.use_encoded_path;
            async move {
                if !use_encoded {
                    return reads
                        .read_compact_block_chunk_holding(read, convert, hold)
                        .await;
                }
                let request = zinder_store::EncodedCompactBlockRangeRequest {
                    range: read.chunk,
                    order: read.order,
                    selection: zinder_store::ShieldedProjectionSelection::DEFAULT_SHIELDED,
                    include_transparent: false,
                    include_pq_transparent: false,
                    output: zinder_store::EncodedCompactBlockOutput::Blocks,
                    max_bytes: read.max_bytes,
                    enforce_wire_fee_limit: true,
                };
                let (outcome, hold) = reads
                    .read_encoded_compact_block_chunk_holding(
                        read.view,
                        request,
                        Arc::clone(&read.cancel),
                        hold,
                    )
                    .await;
                match outcome {
                    super::EncodedChunkReadOutcome::Fallback(fallback_view) => {
                        let fallback_read = ChunkRead {
                            chunk: read.chunk,
                            order: read.order,
                            max_bytes: read.max_bytes,
                            view: fallback_view,
                            cancel: read.cancel,
                        };
                        reads
                            .read_compact_block_chunk_holding(fallback_read, convert, hold)
                            .await
                    }
                    super::EncodedChunkReadOutcome::Failed {
                        read_duration,
                        failure,
                    } => {
                        drop(hold);
                        ChunkReadOutcome {
                            read_duration,
                            converted: Err(failure),
                        }
                    }
                    super::EncodedChunkReadOutcome::Direct { read_duration, .. } => {
                        drop(hold);
                        ChunkReadOutcome {
                            read_duration: Some(read_duration),
                            converted: Err(ChunkReadFailure::Failed(Status::internal(
                                "unexpected direct outcome",
                            ))),
                        }
                    }
                }
            }
        }
    }

    async fn wait_for_release(
        limit: &crate::block_range::BlockRangeStreamLimit,
    ) -> Result<(), Status> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if !limit.has_no_free_slots()
                    && limit
                        .try_encoded_range_read_permit_for(
                            crate::block_range::RangeReadBackend::Local,
                            crate::block_range::LocalReadLane::SparseOrOpening,
                        )
                        .is_some()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .map_err(|_| Status::deadline_exceeded("slot or permit was not released promptly"))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocking_first_chunk_cancel_keeps_slot_and_permit_until_output_drops()
    -> Result<(), Box<dyn std::error::Error>> {
        let one_stream = NonZeroU32::new(1).ok_or("zero streams")?;
        let limit = crate::block_range::BlockRangeStreamLimit::new(one_stream)
            .with_max_wait(Duration::ZERO);
        let mut held_permits = limit.hold_free_encoded_range_read_permits();
        drop(held_permits.pop());
        let stream_slot = limit.open().await?;

        let BlockingReadControls {
            reads,
            chunk_entered,
            chunk_release,
            ..
        } = GatedFirstChunkReads::blocking(None);
        let slot_held_on_drop = Arc::new(AtomicBool::new(false));
        let permit_held_on_drop = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let source = DropTrackedSource {
            limit: limit.clone(),
            slot_held_on_drop: Arc::clone(&slot_held_on_drop),
            permit_held_on_drop: Arc::clone(&permit_held_on_drop),
            dropped: Arc::clone(&dropped),
            use_encoded_path: false,
        };
        let range =
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(5));
        let chunks = crate::block_range::BlockRangeChunks::new(range, false);
        let mut opening = Box::pin(super::read_uncached_first_chunk(
            &reads,
            range,
            chunks,
            (Some(&limit), 1024, false),
            (&stream_slot, source),
        ));

        let cancel_flag = tokio::select! {
            res = chunk_entered => res?,
            _ = &mut opening => return Err("opening read returned before blocking".into()),
        };
        assert!(
            reads.read_thread_is_not_caller.load(Ordering::Acquire),
            "local blocking read must run on spawn_blocking"
        );
        assert!(!cancel_flag.load(Ordering::Acquire));

        // Cancel the opening future and drop the caller's stream slot while
        // the blocking read is still blocked.
        drop(opening);
        drop(stream_slot);
        assert!(cancel_flag.load(Ordering::Acquire));
        assert!(limit.has_no_free_slots());
        assert!(
            limit
                .try_encoded_range_read_permit_for(
                    crate::block_range::RangeReadBackend::Local,
                    crate::block_range::LocalReadLane::SparseOrOpening,
                )
                .is_none()
        );

        // Unblock the read and verify output dropped strictly before releasing
        // the slot and lane permit, and both release promptly afterward.
        chunk_release.send(())?;
        wait_for_release(&limit).await?;
        assert!(dropped.load(Ordering::Acquire));
        assert!(
            slot_held_on_drop.load(Ordering::Acquire),
            "slot must remain occupied until the cancelled blocking output is dropped"
        );
        assert!(
            permit_held_on_drop.load(Ordering::Acquire),
            "lane permit must remain occupied until the cancelled blocking output is dropped"
        );
        drop(held_permits);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocking_encoded_first_chunk_cancel_keeps_slot_and_permit()
    -> Result<(), Box<dyn std::error::Error>> {
        let one_stream = NonZeroU32::new(1).ok_or("zero streams")?;
        let limit = crate::block_range::BlockRangeStreamLimit::new(one_stream)
            .with_max_wait(Duration::ZERO);
        let mut held_permits = limit.hold_free_encoded_range_read_permits();
        drop(held_permits.pop());
        let stream_slot = limit.open().await?;

        let BlockingReadControls {
            reads,
            encoded_entered,
            encoded_release,
            ..
        } = GatedFirstChunkReads::blocking(Some(EncodedStubMode::Fallback));
        let source = DropTrackedSource {
            limit: limit.clone(),
            slot_held_on_drop: Arc::new(AtomicBool::new(false)),
            permit_held_on_drop: Arc::new(AtomicBool::new(false)),
            dropped: Arc::new(AtomicBool::new(false)),
            use_encoded_path: true,
        };
        let range =
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(5));
        let chunks = crate::block_range::BlockRangeChunks::new(range, false);
        let mut opening = Box::pin(super::read_uncached_first_chunk(
            &reads,
            range,
            chunks,
            (Some(&limit), 1024, false),
            (&stream_slot, source),
        ));
        let cancel_flag = tokio::select! {
            res = encoded_entered => res?,
            _ = &mut opening => return Err("encoded opening read returned before blocking".into()),
        };
        drop(opening);
        drop(stream_slot);
        assert!(cancel_flag.load(Ordering::Acquire));
        assert!(limit.has_no_free_slots());
        assert!(
            limit
                .try_encoded_range_read_permit_for(
                    crate::block_range::RangeReadBackend::Local,
                    crate::block_range::LocalReadLane::SparseOrOpening,
                )
                .is_none()
        );
        encoded_release.send(())?;
        wait_for_release(&limit).await?;
        drop(held_permits);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocking_encoded_first_chunk_fallback_cancel_keeps_slot_and_permit()
    -> Result<(), Box<dyn std::error::Error>> {
        let one_stream = NonZeroU32::new(1).ok_or("zero streams")?;
        let limit = crate::block_range::BlockRangeStreamLimit::new(one_stream)
            .with_max_wait(Duration::ZERO);
        let mut held_permits = limit.hold_free_encoded_range_read_permits();
        drop(held_permits.pop());
        let stream_slot = limit.open().await?;
        let BlockingReadControls {
            reads,
            encoded_entered,
            encoded_release,
            chunk_entered,
            chunk_release,
        } = GatedFirstChunkReads::blocking(Some(EncodedStubMode::Fallback));
        let slot_held_on_drop = Arc::new(AtomicBool::new(false));
        let permit_held_on_drop = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let source = DropTrackedSource {
            limit: limit.clone(),
            slot_held_on_drop: Arc::clone(&slot_held_on_drop),
            permit_held_on_drop: Arc::clone(&permit_held_on_drop),
            dropped: Arc::clone(&dropped),
            use_encoded_path: true,
        };
        let range =
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(5));
        let chunks = crate::block_range::BlockRangeChunks::new(range, false);
        let mut opening = Box::pin(super::read_uncached_first_chunk(
            &reads,
            range,
            chunks,
            (Some(&limit), 1024, false),
            (&stream_slot, source),
        ));
        let _enc_cancel = tokio::select! {
            res = encoded_entered => res?,
            _ = &mut opening => return Err("encoded read returned before blocking".into()),
        };
        encoded_release.send(())?;
        let fallback_cancel = tokio::select! {
            res = chunk_entered => res?,
            _ = &mut opening => return Err("fallback read returned before blocking".into()),
        };
        drop(opening);
        drop(stream_slot);
        assert!(fallback_cancel.load(Ordering::Acquire));
        assert!(limit.has_no_free_slots());
        assert!(
            limit
                .try_encoded_range_read_permit_for(
                    crate::block_range::RangeReadBackend::Local,
                    crate::block_range::LocalReadLane::SparseOrOpening,
                )
                .is_none()
        );
        chunk_release.send(())?;
        wait_for_release(&limit).await?;
        assert!(dropped.load(Ordering::Acquire));
        assert!(slot_held_on_drop.load(Ordering::Acquire));
        assert!(permit_held_on_drop.load(Ordering::Acquire));
        drop(held_permits);
        Ok(())
    }

    #[tokio::test]
    async fn async_first_chunk_cancel_keeps_slot_and_permit_via_hold_during()
    -> Result<(), Box<dyn std::error::Error>> {
        let one_stream = NonZeroU32::new(1).ok_or("zero streams")?;
        let limit = crate::block_range::BlockRangeStreamLimit::new(one_stream)
            .with_max_wait(Duration::ZERO);
        let mut held_permits = limit.hold_free_encoded_range_read_permits();
        drop(held_permits.pop());
        let stream_slot = limit.open().await?;

        let (reads, chunk_entered, async_release) = GatedFirstChunkReads::async_fallback();
        let slot_held_on_drop = Arc::new(AtomicBool::new(false));
        let permit_held_on_drop = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let source = DropTrackedSource {
            limit: limit.clone(),
            slot_held_on_drop: Arc::clone(&slot_held_on_drop),
            permit_held_on_drop: Arc::clone(&permit_held_on_drop),
            dropped: Arc::clone(&dropped),
            use_encoded_path: false,
        };
        let range =
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(5));
        let chunks = crate::block_range::BlockRangeChunks::new(range, false);
        let mut opening = Box::pin(super::read_uncached_first_chunk(
            &reads,
            range,
            chunks,
            (Some(&limit), 1024, false),
            (&stream_slot, source),
        ));
        let cancel_flag = tokio::select! {
            res = chunk_entered => res?,
            _ = &mut opening => return Err("async opening read returned before blocking".into()),
        };

        drop(opening);
        drop(stream_slot);
        assert!(cancel_flag.load(Ordering::Acquire));
        assert!(limit.has_no_free_slots());
        assert!(
            limit
                .try_encoded_range_read_permit_for(
                    crate::block_range::RangeReadBackend::Local,
                    crate::block_range::LocalReadLane::SparseOrOpening,
                )
                .is_none()
        );

        let _ = async_release.send(());
        wait_for_release(&limit).await?;
        assert!(dropped.load(Ordering::Acquire));
        assert!(slot_held_on_drop.load(Ordering::Acquire));
        assert!(permit_held_on_drop.load(Ordering::Acquire));
        drop(held_permits);
        Ok(())
    }

    #[derive(Clone, Copy)]
    struct BackendFlagReads(bool);

    impl CompactBlockReads for BackendFlagReads {
        type View = ChainEpoch;

        fn is_postgres(&self) -> bool {
            self.0
        }

        fn capture_view(&self) -> impl Future<Output = Result<Self::View, Status>> + Send {
            std::future::ready(Err(Status::unimplemented("unused")))
        }

        fn view_chain_epoch(view: &Self::View) -> ChainEpoch {
            *view
        }

        fn view_activations(
            &self,
            _view: &Self::View,
        ) -> impl Future<Output = Result<NetworkUpgradeActivations, Status>> + Send {
            std::future::ready(Err(Status::unimplemented("unused")))
        }

        fn tip_block_time(
            &self,
            _view: &Self::View,
        ) -> impl Future<Output = Result<i64, Status>> + Send {
            std::future::ready(Err(Status::unimplemented("unused")))
        }

        fn read_compact_block(
            &self,
            _view: &Self::View,
            _block: RequestedBlock,
        ) -> impl Future<Output = Result<CompactBlock, Status>> + Send {
            std::future::ready(Err(Status::unimplemented("unused")))
        }

        fn read_compact_block_chunk<Output, Convert>(
            &self,
            _read: ChunkRead<Self::View>,
            _convert: Convert,
        ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
        where
            Output: Send + 'static,
            Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
        {
            std::future::ready(ChunkReadOutcome::unread(ChunkReadFailure::Failed(
                Status::unimplemented("unused"),
            )))
        }
    }

    #[test]
    fn range_read_backend_follows_compact_block_reads_is_postgres() {
        assert_eq!(
            super::range_read_backend(&BackendFlagReads(true)),
            crate::block_range::RangeReadBackend::Postgres
        );
        assert_eq!(
            super::range_read_backend(&BackendFlagReads(false)),
            crate::block_range::RangeReadBackend::Local
        );
    }

    #[derive(Clone)]
    struct TipSnapshotTestReads {
        epoch: Arc<parking_lot::Mutex<ChainEpoch>>,
        activations: Arc<parking_lot::Mutex<NetworkUpgradeActivations>>,
        block_time: i64,
        tip_block_time_calls: Arc<AtomicUsize>,
    }

    impl TipSnapshotTestReads {
        fn new(epoch: ChainEpoch, activations: NetworkUpgradeActivations, block_time: i64) -> Self {
            Self {
                epoch: Arc::new(parking_lot::Mutex::new(epoch)),
                activations: Arc::new(parking_lot::Mutex::new(activations)),
                block_time,
                tip_block_time_calls: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    impl CompactBlockReads for TipSnapshotTestReads {
        type View = (ChainEpoch, NetworkUpgradeActivations);

        fn capture_view(&self) -> impl Future<Output = Result<Self::View, Status>> + Send {
            let epoch = *self.epoch.lock();
            let activations = self.activations.lock().clone();
            std::future::ready(Ok((epoch, activations)))
        }

        fn view_chain_epoch(view: &Self::View) -> ChainEpoch {
            view.0
        }

        fn view_activations(
            &self,
            view: &Self::View,
        ) -> impl Future<Output = Result<NetworkUpgradeActivations, Status>> + Send {
            std::future::ready(Ok(view.1.clone()))
        }

        fn tip_block_time(
            &self,
            _view: &Self::View,
        ) -> impl Future<Output = Result<i64, Status>> + Send {
            let calls = Arc::clone(&self.tip_block_time_calls);
            let block_time = self.block_time;
            async move {
                calls.fetch_add(1, Ordering::AcqRel);
                tokio::task::spawn_blocking(move || block_time)
                    .await
                    .map_err(|_| Status::internal("blocking task failed"))
            }
        }

        fn read_compact_block(
            &self,
            _view: &Self::View,
            _block: RequestedBlock,
        ) -> impl Future<Output = Result<CompactBlock, Status>> + Send {
            std::future::ready(Err(Status::unimplemented("unused")))
        }

        fn read_compact_block_chunk<Output, Convert>(
            &self,
            _read: ChunkRead<Self::View>,
            _convert: Convert,
        ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
        where
            Output: Send + 'static,
            Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
        {
            std::future::ready(ChunkReadOutcome::unread(ChunkReadFailure::Failed(
                Status::unimplemented("unused"),
            )))
        }
    }

    fn test_tip_epoch() -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(10),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(2_500_000),
            visible_tip_hash: BlockHash::from_bytes([0xab; 32]),
            settled_tip_height: BlockHeight::new(2_499_900),
            settled_tip_hash: BlockHash::from_bytes([0xcd; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(0),
        }
    }

    async fn call_lightd_info(
        methods: &BlockMethods,
        reads: &TipSnapshotTestReads,
        taddr_support: bool,
        pq_support: bool,
    ) -> Result<lightwalletd::LightdInfo, Status> {
        methods
            .lightd_info(reads, taddr_support, |view| async move {
                Ok(ServedNetworkUpgrades {
                    activations: view.1,
                    serves_post_quantum_addresses: pq_support,
                })
            })
            .await
    }

    #[test]
    fn tip_snapshot_warm_hits_avoid_blocking_pool_and_recompute_time_fields() -> Result<(), Status>
    {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .map_err(|error| Status::internal(error.to_string()))?;

        runtime.block_on(async {
            let tip_time = 1_700_000_000_i64;
            let clock = Arc::new(AtomicI64::new(tip_time));
            let epoch = test_tip_epoch();
            let reads = TipSnapshotTestReads::new(
                epoch,
                zinder_testkit::sample_regtest_upgrade_activations(),
                tip_time,
            );
            let clock_clone = Arc::clone(&clock);
            let methods = BlockMethods {
                stale_tip_limit: StaleTipLimit::after(Duration::from_mins(25)),
                ..BlockMethods::default()
            }
            .with_unix_clock(move || clock_clone.load(Ordering::Acquire));

            let first_info = call_lightd_info(&methods, &reads, true, false).await?;
            let first_latest = methods.latest_block(&reads).await?;
            assert_eq!(reads.tip_block_time_calls.load(Ordering::Acquire), 1);
            assert_eq!(first_latest.height, 2_500_000);
            assert_eq!(
                first_latest.hash,
                super::encode_internal_block_hash(epoch.visible_tip_hash).to_vec()
            );
            assert!(first_info.taddr_support && !first_info.pq_transparent_support);

            // Park the sole blocking thread so any blocking-pool hop hangs.
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = entered_tx.send(());
                let _ = release_rx.blocking_recv();
            });
            entered_rx
                .await
                .map_err(|_| Status::internal("blocker failed to start"))?;

            clock.store(tip_time + 150, Ordering::Release);
            let warm_info = tokio::time::timeout(
                Duration::from_secs(1),
                call_lightd_info(&methods, &reads, true, false),
            )
            .await
            .map_err(|_| Status::deadline_exceeded("warm GetLightdInfo hit blocking pool"))??;
            let warm_latest =
                tokio::time::timeout(Duration::from_secs(1), methods.latest_block(&reads))
                    .await
                    .map_err(|_| {
                        Status::deadline_exceeded("warm GetLatestBlock hit blocking pool")
                    })??;
            assert_eq!(reads.tip_block_time_calls.load(Ordering::Acquire), 1);
            assert_eq!(warm_latest, first_latest);
            assert!(warm_info.estimated_height > first_info.estimated_height);
            assert_eq!(
                warm_info.consensus_branch_id,
                first_info.consensus_branch_id
            );

            let refreshed = tokio::time::timeout(
                Duration::from_secs(1),
                call_lightd_info(&methods, &reads, false, true),
            )
            .await
            .map_err(|_| Status::deadline_exceeded("flag refresh hit blocking pool"))??;
            assert!(!refreshed.taddr_support && refreshed.pq_transparent_support);

            clock.store(tip_time + 25 * 60 + 1, Ordering::Release);
            let stale = tokio::time::timeout(Duration::from_secs(1), methods.latest_block(&reads))
                .await
                .map_err(|_| Status::deadline_exceeded("stale check hit blocking pool"))?;
            assert_eq!(
                stale.err().map(|status| status.code()),
                Some(Code::Unavailable)
            );

            let _ = release_tx.send(());
            let _ = blocker.await;
            Ok(())
        })
    }

    #[derive(Clone)]
    struct PullStreamTestReads {
        epoch: ChainEpoch,
        resident_remaining: Arc<AtomicUsize>,
        resident_calls: Arc<AtomicUsize>,
        resident_budgets: Arc<parking_lot::Mutex<Vec<usize>>>,
        cold_calls: Arc<AtomicUsize>,
        cold_budgets: Arc<parking_lot::Mutex<Vec<usize>>>,
        cold_gate: Arc<parking_lot::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
        cold_started: Arc<tokio::sync::Notify>,
        cold_finished: Arc<tokio::sync::Notify>,
        cancel_seen: Arc<AtomicBool>,
        block_payload_bytes: usize,
    }

    impl CompactBlockReads for PullStreamTestReads {
        type View = ChainEpoch;

        fn capture_view(&self) -> impl Future<Output = Result<Self::View, Status>> + Send {
            std::future::ready(Ok(self.epoch))
        }

        fn view_chain_epoch(view: &Self::View) -> ChainEpoch {
            *view
        }

        fn view_activations(
            &self,
            _view: &Self::View,
        ) -> impl Future<Output = Result<NetworkUpgradeActivations, Status>> + Send {
            std::future::ready(Ok(zinder_testkit::sample_regtest_upgrade_activations()))
        }

        fn tip_block_time(
            &self,
            _view: &Self::View,
        ) -> impl Future<Output = Result<i64, Status>> + Send {
            std::future::ready(Ok(1_700_000_000))
        }

        fn read_compact_block(
            &self,
            _view: &Self::View,
            _block: RequestedBlock,
        ) -> impl Future<Output = Result<CompactBlock, Status>> + Send {
            std::future::ready(Err(Status::unimplemented("unused")))
        }

        fn read_compact_block_chunk<Output, Convert>(
            &self,
            _read: ChunkRead<Self::View>,
            _convert: Convert,
        ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
        where
            Output: Send + 'static,
            Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
        {
            std::future::ready(ChunkReadOutcome::unread(ChunkReadFailure::Failed(
                Status::unimplemented("unused"),
            )))
        }
    }

    #[derive(Clone)]
    struct PullStreamTestSource {
        limit: BlockRangeStreamLimit,
    }

    impl RangeSource<PullStreamTestReads> for PullStreamTestSource {
        type Chunk = Vec<CompactBlock>;
        type Message = (u32, usize);

        fn encoded_range_read_limit(
            &self,
            _chunk: BlockHeightRange,
            _retry: Option<BlockHeightRange>,
        ) -> Option<&BlockRangeStreamLimit> {
            Some(&self.limit)
        }

        fn message_byte_len(message: &Self::Message) -> usize {
            message.1
        }

        fn messages(&self, blocks: Self::Chunk) -> Result<ChunkMessages<Self::Message>, Status> {
            Ok(blocks
                .into_iter()
                .map(|block| Ok((block.height().value(), 16 * 1024)))
                .collect())
        }

        fn try_read_cached(
            &self,
            reads: &PullStreamTestReads,
            _view: Option<&ChainEpoch>,
            (chunk, _order, max_bytes): (BlockHeightRange, HeightOrder, usize),
        ) -> Option<(ChainEpoch, Self::Chunk, Duration)> {
            let remaining = reads.resident_remaining.load(Ordering::Acquire);
            if remaining == 0 {
                return None;
            }
            reads.resident_remaining.fetch_sub(1, Ordering::AcqRel);
            reads.resident_calls.fetch_add(1, Ordering::AcqRel);
            reads.resident_budgets.lock().push(max_bytes);
            let count =
                u32::try_from((max_bytes / reads.block_payload_bytes).max(1)).unwrap_or(u32::MAX);
            let end = chunk
                .start
                .value()
                .saturating_add(count - 1)
                .min(chunk.end.value());
            let blocks = (chunk.start.value()..=end)
                .map(|height| {
                    let parent = height.saturating_sub(1);
                    CompactBlock::empty(
                        BlockId::new(
                            BlockHeight::new(height),
                            BlockHash::from_bytes({
                                let mut b = [0_u8; 32];
                                b[..4].copy_from_slice(&height.to_le_bytes());
                                b
                            }),
                        ),
                        BlockHash::from_bytes({
                            let mut b = [0_u8; 32];
                            b[..4].copy_from_slice(&parent.to_le_bytes());
                            b
                        }),
                        0,
                        zinder_core::CompactChainMetadata {
                            sapling_commitment_tree_size: 0,
                            orchard_commitment_tree_size: 0,
                            ironwood_commitment_tree_size: 0,
                        },
                    )
                })
                .collect();
            Some((reads.epoch, blocks, Duration::ZERO))
        }

        async fn read<Output, Convert>(
            &self,
            reads: &PullStreamTestReads,
            read: ChunkRead<ChainEpoch>,
            convert: Convert,
            _hold: Option<FirstChunkHold>,
        ) -> ChunkReadOutcome<Output>
        where
            Output: Send + 'static,
            Convert: FnOnce(ChainEpoch, Self::Chunk) -> Output + Send + 'static,
        {
            reads.cold_calls.fetch_add(1, Ordering::AcqRel);
            reads.cold_budgets.lock().push(read.max_bytes);
            reads.cold_started.notify_waiters();
            let gate = reads.cold_gate.lock().take();
            if let Some(rx) = gate {
                let _ = rx.await;
            }
            if read.cancel.load(Ordering::Acquire) {
                reads.cancel_seen.store(true, Ordering::Release);
            }
            reads.cold_finished.notify_waiters();
            let count = u32::try_from((read.max_bytes / reads.block_payload_bytes).max(1))
                .unwrap_or(u32::MAX);
            let end = read
                .chunk
                .start
                .value()
                .saturating_add(count - 1)
                .min(read.chunk.end.value());
            let blocks = (read.chunk.start.value()..=end)
                .map(|height| {
                    let parent = height.saturating_sub(1);
                    CompactBlock::empty(
                        BlockId::new(
                            BlockHeight::new(height),
                            BlockHash::from_bytes({
                                let mut b = [0_u8; 32];
                                b[..4].copy_from_slice(&height.to_le_bytes());
                                b
                            }),
                        ),
                        BlockHash::from_bytes({
                            let mut b = [0_u8; 32];
                            b[..4].copy_from_slice(&parent.to_le_bytes());
                            b
                        }),
                        0,
                        zinder_core::CompactChainMetadata {
                            sapling_commitment_tree_size: 0,
                            orchard_commitment_tree_size: 0,
                            ironwood_commitment_tree_size: 0,
                        },
                    )
                })
                .collect();
            ChunkReadOutcome {
                read_duration: Some(Duration::ZERO),
                converted: Ok(convert(reads.epoch, blocks)),
            }
        }
    }

    fn test_pull_reads(resident_chunks: usize) -> PullStreamTestReads {
        PullStreamTestReads {
            epoch: ChainEpoch {
                id: ChainEpochId::new(1),
                network: Network::ZcashRegtest,
                visible_tip_height: BlockHeight::new(500),
                visible_tip_hash: BlockHash::from_bytes([1; 32]),
                settled_tip_height: BlockHeight::new(500),
                settled_tip_hash: BlockHash::from_bytes([1; 32]),
                artifact_schema_version: ArtifactSchemaVersion::new(1),
                tip_metadata: ChainTipMetadata::empty(),
                created_at: UnixTimestampMillis::new(0),
            },
            resident_remaining: Arc::new(AtomicUsize::new(resident_chunks)),
            resident_calls: Arc::new(AtomicUsize::new(0)),
            resident_budgets: Arc::new(parking_lot::Mutex::new(Vec::new())),
            cold_calls: Arc::new(AtomicUsize::new(0)),
            cold_budgets: Arc::new(parking_lot::Mutex::new(Vec::new())),
            cold_gate: Arc::new(parking_lot::Mutex::new(None)),
            cold_started: Arc::new(tokio::sync::Notify::new()),
            cold_finished: Arc::new(tokio::sync::Notify::new()),
            cancel_seen: Arc::new(AtomicBool::new(false)),
            block_payload_bytes: 16 * 1024,
        }
    }

    #[test]
    fn pull_stream_serves_resident_512k_quanta_without_blocking_pool() -> Result<(), Status> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .map_err(|error| Status::internal(error.to_string()))?;
        runtime.block_on(async {
            let limit = BlockRangeStreamLimit::new(NonZeroU32::MIN).with_max_wait(Duration::ZERO);
            let reads = test_pull_reads(10);
            let source = PullStreamTestSource {
                limit: limit.clone(),
            };
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = entered_tx.send(());
                let _ = release_rx.blocking_recv();
            });
            entered_rx
                .await
                .map_err(|_| Status::internal("blocker failed"))?;

            let mut stream = super::stream_range(
                &reads,
                BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(64)),
                false,
                limit.open().await?,
                source,
            )
            .await?;

            let mut heights = Vec::new();
            let mut yields = 0_usize;
            let mut yield_after_heights = Vec::new();
            loop {
                let poll =
                    std::future::poll_fn(|cx| Poll::Ready(stream.as_mut().poll_next(cx))).await;
                match poll {
                    Poll::Ready(Some(Ok((height, _)))) => heights.push(height),
                    Poll::Ready(Some(Err(status))) => return Err(status),
                    Poll::Ready(None) => break,
                    Poll::Pending => {
                        yields += 1;
                        yield_after_heights.push(heights.last().copied().unwrap_or(0));
                        tokio::task::yield_now().await;
                    }
                }
            }
            assert_eq!(heights, (1..=64).collect::<Vec<_>>());
            assert_eq!(reads.cold_calls.load(Ordering::Acquire), 0);
            assert_eq!(
                yield_after_heights,
                vec![32],
                "opening 256 KiB chunk must drain without 32 KiB yields and yield once at 512 KiB, got {yields} yields"
            );
            assert_eq!(reads.resident_calls.load(Ordering::Acquire), 4);
            assert!(
                reads
                    .resident_budgets
                    .lock()
                    .iter()
                    .all(|&budget| budget == super::LOCAL_RESIDENT_READ_CHUNK_MAX_BYTES)
            );
            assert!(!limit.has_no_free_slots());

            let _ = release_tx.send(());
            let _ = blocker.await;
            Ok(())
        })
    }

    #[tokio::test]
    async fn pull_stream_decouples_cold_io_size_and_holds_slot_until_cancelled_read_ends()
    -> Result<(), Status> {
        let limit = BlockRangeStreamLimit::new(NonZeroU32::MIN).with_max_wait(Duration::ZERO);
        let reads = test_pull_reads(1);
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        *reads.cold_gate.lock() = Some(release_rx);
        let source = PullStreamTestSource {
            limit: limit.clone(),
        };

        let mut stream = super::stream_range(
            &reads,
            BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(60)),
            false,
            limit.open().await?,
            source,
        )
        .await?;

        // Opening resident chunk (`256 KiB`) serves heights 1 through 16;
        // height 17 misses into one cold read with the decoupled 512 KiB-1 MiB
        // physical budget.
        let started = reads.cold_started.notified();
        tokio::pin!(started);
        started.as_mut().enable();
        let mut opening = Vec::new();
        for _ in 0..40 {
            match std::future::poll_fn(|cx| Poll::Ready(stream.as_mut().poll_next(cx))).await {
                Poll::Ready(Some(Ok((h, _)))) => opening.push(h),
                Poll::Ready(Some(Err(status))) => return Err(status),
                Poll::Pending => {
                    if reads.cold_calls.load(Ordering::Acquire) == 1 {
                        break;
                    }
                }
                Poll::Ready(None) => break,
            }
        }
        assert_eq!(opening, (1..=16).collect::<Vec<_>>());
        tokio::time::timeout(Duration::from_secs(1), started)
            .await
            .map_err(|_| Status::deadline_exceeded("cold read did not start"))?;
        assert_eq!(reads.cold_calls.load(Ordering::Acquire), 1);
        assert!(
            reads
                .cold_budgets
                .lock()
                .iter()
                .all(|&budget| budget >= 512 * 1024),
            "cold physical I/O budget must stay decoupled from resident yield quantum"
        );
        assert_eq!(limit.cold_readers_waiting(), 1);

        // Dropping the stream mid-cold-read signals cancellation and keeps the
        // stream slot occupied until the in-flight cold read finishes.
        let finished = reads.cold_finished.notified();
        tokio::pin!(finished);
        finished.as_mut().enable();
        drop(stream);
        assert!(limit.has_no_free_slots());
        let _ = release_tx.send(());
        tokio::time::timeout(Duration::from_secs(1), finished)
            .await
            .map_err(|_| Status::deadline_exceeded("cold read did not finish"))?;
        assert!(reads.cancel_seen.load(Ordering::Acquire));
        while limit.has_no_free_slots() {
            tokio::task::yield_now().await;
        }
        assert_eq!(limit.cold_readers_waiting(), 0);
        Ok(())
    }

    async fn drain_pull_stream_counting_yields(
        limit: &BlockRangeStreamLimit,
        reads: &PullStreamTestReads,
        end_height: u32,
    ) -> Result<(usize, bool), Status> {
        let source = PullStreamTestSource {
            limit: limit.clone(),
        };
        let mut stream = super::stream_range(
            reads,
            BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(end_height)),
            false,
            limit.open().await?,
            source,
        )
        .await?;

        // Drain without calling yield_now between Pending polls to count how
        // many explicit fairness yields PullRangeStream triggers.
        let mut yields = 0_usize;
        let mut count = 0_usize;
        let mut prev_pending = false;
        let mut double_pending = false;
        while count < usize::try_from(end_height).unwrap_or(usize::MAX) {
            match std::future::poll_fn(|cx| Poll::Ready(stream.as_mut().poll_next(cx))).await {
                Poll::Ready(Some(Ok(_))) => {
                    count += 1;
                    prev_pending = false;
                }
                Poll::Ready(Some(Err(status))) => return Err(status),
                Poll::Pending => {
                    double_pending |= prev_pending;
                    prev_pending = true;
                    yields += 1;
                }
                Poll::Ready(None) => break,
            }
        }
        assert_eq!(count, usize::try_from(end_height).unwrap_or(usize::MAX));
        Ok((yields, double_pending))
    }

    #[tokio::test]
    async fn pull_stream_caps_consecutive_resident_chunks_when_cold_reader_waits()
    -> Result<(), Status> {
        let limit = BlockRangeStreamLimit::new(NonZeroU32::MIN).with_max_wait(Duration::ZERO);

        // One 16 KiB block per resident chunk finishes each chunk below the
        // 512 KiB per-poll budget, so cold contention must add fairness yields.
        let mut small_uncontended_reads = test_pull_reads(12);
        small_uncontended_reads.block_payload_bytes = 256 * 1024;
        let (small_uncontended_yields, small_uncontended_double) =
            drain_pull_stream_counting_yields(&limit, &small_uncontended_reads, 6).await?;
        assert!(!small_uncontended_double);
        assert_eq!(small_uncontended_yields, 0);

        let cold_guard = limit.enter_cold_read();
        let mut small_contended_reads = test_pull_reads(12);
        small_contended_reads.block_payload_bytes = 256 * 1024;
        let (small_contended_yields, small_contended_double) =
            drain_pull_stream_counting_yields(&limit, &small_contended_reads, 6).await?;
        assert!(
            !small_contended_double,
            "cold contention must not emit consecutive Pending polls"
        );
        assert_eq!(
            small_contended_yields, 5,
            "expected one yield per resident chunk while a cold reader waits (contended {small_contended_yields}, uncontended {small_uncontended_yields})"
        );
        drop(cold_guard);

        // When a chunk boundary coincides with the 512 KiB per-poll yield
        // budget (32 blocks x 16 KiB across two 256 KiB chunks), that boundary
        // yield must also clear the consecutive resident counter so cold
        // contention does not emit a second consecutive Pending poll.
        let uncontended_reads = test_pull_reads(12);
        let (uncontended_yields, uncontended_double) =
            drain_pull_stream_counting_yields(&limit, &uncontended_reads, 48).await?;
        assert!(!uncontended_double);
        assert_eq!(uncontended_yields, 1);

        let _cold_guard = limit.enter_cold_read();
        let contended_reads = test_pull_reads(12);
        let (contended_yields, contended_double) =
            drain_pull_stream_counting_yields(&limit, &contended_reads, 48).await?;
        assert!(
            !contended_double,
            "boundary poll-budget yield must not be followed by a second Pending poll under cold contention"
        );
        assert_eq!(contended_yields, 2);
        Ok(())
    }

    #[derive(Clone)]
    struct TipSequenceReads {
        tips: Arc<parking_lot::Mutex<std::collections::VecDeque<(u32, u8)>>>,
        last_tip: Arc<std::sync::atomic::AtomicU32>,
        last_branch: Arc<std::sync::atomic::AtomicU8>,
        epoch_id: Arc<std::sync::atomic::AtomicU64>,
        block_payload_bytes: usize,
    }

    impl TipSequenceReads {
        fn new(initial_tip: u32, later_tips: impl IntoIterator<Item = u32>) -> Self {
            Self {
                tips: Arc::new(parking_lot::Mutex::new(
                    later_tips.into_iter().map(|tip| (tip, 0)).collect(),
                )),
                last_tip: Arc::new(std::sync::atomic::AtomicU32::new(initial_tip)),
                last_branch: Arc::new(std::sync::atomic::AtomicU8::new(0)),
                epoch_id: Arc::new(std::sync::atomic::AtomicU64::new(1)),
                block_payload_bytes: 1,
            }
        }

        /// Serves `later_tip` on `branch` after the opening tip, so the same
        /// height can name a different block.
        fn replacing_tip(initial_tip: u32, later_tip: (u32, u8)) -> Self {
            let reads = Self::new(initial_tip, []);
            reads.tips.lock().push_back(later_tip);
            reads
        }

        /// The hash the test blocks give the block at `height` on `branch`.
        fn block_hash(height: u32, branch: u8) -> BlockHash {
            let mut bytes = [0_u8; 32];
            bytes[..4].copy_from_slice(&height.to_le_bytes());
            bytes[4] = branch;
            BlockHash::from_bytes(bytes)
        }

        fn epoch(visible_tip: u32, branch: u8, id: u64) -> ChainEpoch {
            ChainEpoch {
                id: ChainEpochId::new(id),
                network: Network::ZcashRegtest,
                visible_tip_height: BlockHeight::new(visible_tip),
                visible_tip_hash: Self::block_hash(visible_tip, branch),
                settled_tip_height: BlockHeight::new(visible_tip),
                settled_tip_hash: BlockHash::from_bytes([1; 32]),
                artifact_schema_version: ArtifactSchemaVersion::new(1),
                tip_metadata: ChainTipMetadata::empty(),
                created_at: UnixTimestampMillis::new(0),
            }
        }

        fn next_tip(&self) -> ChainEpoch {
            let queued = self.tips.lock().pop_front();
            if let Some((next, branch)) = queued {
                self.last_tip.store(next, Ordering::Release);
                self.last_branch.store(branch, Ordering::Release);
                let id = self.epoch_id.fetch_add(1, Ordering::AcqRel) + 1;
                return Self::epoch(next, branch, id);
            }
            let tip = self.last_tip.load(Ordering::Acquire);
            let branch = self.last_branch.load(Ordering::Acquire);
            Self::epoch(tip, branch, self.epoch_id.load(Ordering::Acquire))
        }
    }

    impl CompactBlockReads for TipSequenceReads {
        type View = ChainEpoch;

        fn capture_view(&self) -> impl Future<Output = Result<Self::View, Status>> + Send {
            let tip = self.last_tip.load(Ordering::Acquire);
            let branch = self.last_branch.load(Ordering::Acquire);
            let id = self.epoch_id.load(Ordering::Acquire);
            std::future::ready(Ok(Self::epoch(tip, branch, id)))
        }

        fn view_chain_epoch(view: &Self::View) -> ChainEpoch {
            *view
        }

        fn view_activations(
            &self,
            _view: &Self::View,
        ) -> impl Future<Output = Result<NetworkUpgradeActivations, Status>> + Send {
            std::future::ready(Ok(zinder_testkit::sample_regtest_upgrade_activations()))
        }

        fn tip_block_time(
            &self,
            _view: &Self::View,
        ) -> impl Future<Output = Result<i64, Status>> + Send {
            std::future::ready(Ok(1_700_000_000))
        }

        fn read_compact_block(
            &self,
            _view: &Self::View,
            _block: RequestedBlock,
        ) -> impl Future<Output = Result<CompactBlock, Status>> + Send {
            std::future::ready(Err(Status::unimplemented("unused")))
        }

        fn read_compact_block_chunk<Output, Convert>(
            &self,
            read: ChunkRead<Self::View>,
            convert: Convert,
        ) -> impl Future<Output = ChunkReadOutcome<Output>> + Send
        where
            Output: Send + 'static,
            Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
        {
            let read_at = match read.view {
                super::ChunkView::Captured(epoch) => epoch,
                super::ChunkView::Current => self.next_tip(),
            };
            let Some(clamped) = crate::block_range::chunk_through_tip(
                read_at.visible_tip_height,
                read.chunk,
                read.order,
            ) else {
                return std::future::ready(ChunkReadOutcome::unread(
                    ChunkReadFailure::TipBelowChunk(read_at),
                ));
            };
            let max_blocks = (read.max_bytes / self.block_payload_bytes.max(1)).max(1);
            let mut heights: Vec<u32> = (clamped.start.value()..=clamped.end.value()).collect();
            if read.order == HeightOrder::Descending {
                let keep_from = heights.len().saturating_sub(max_blocks);
                heights.drain(..keep_from);
            } else {
                heights.truncate(max_blocks);
            }
            let blocks = heights
                .into_iter()
                .map(|height| {
                    let parent = height.saturating_sub(1);
                    CompactBlock::empty(
                        BlockId::new(
                            BlockHeight::new(height),
                            BlockHash::from_bytes({
                                let mut b = [0_u8; 32];
                                b[..4].copy_from_slice(&height.to_le_bytes());
                                b
                            }),
                        ),
                        BlockHash::from_bytes({
                            let mut b = [0_u8; 32];
                            b[..4].copy_from_slice(&parent.to_le_bytes());
                            b
                        }),
                        0,
                        zinder_core::CompactChainMetadata {
                            sapling_commitment_tree_size: 0,
                            orchard_commitment_tree_size: 0,
                            ironwood_commitment_tree_size: 0,
                        },
                    )
                })
                .collect();
            std::future::ready(ChunkReadOutcome {
                read_duration: Some(Duration::ZERO),
                converted: Ok(convert(read_at, blocks)),
            })
        }
    }

    async fn drain_heights(
        mut stream: crate::block_range::BlockRangeResponse<
            Result<lightwalletd::CompactBlock, Status>,
        >,
    ) -> (Vec<u64>, Option<Status>) {
        let mut heights = Vec::new();
        while let Some(next) = std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
            match next {
                Ok(block) => heights.push(block.height),
                Err(status) => return (heights, Some(status)),
            }
        }
        (heights, None)
    }

    fn tip_lowered_counter(handle: &PrometheusHandle) -> u64 {
        reorg_ending_counter(handle, "tip_lowered")
    }

    fn reorg_ending_counter(handle: &PrometheusHandle, cause: &str) -> u64 {
        handle
            .render()
            .lines()
            .find(|line| {
                line.starts_with("zinder_lightwalletd_block_range_reorg_endings_total{")
                    && line.contains(&format!("cause=\"{cause}\""))
            })
            .and_then(|line| line.split_whitespace().last())
            .and_then(|count| count.parse::<u64>().ok())
            .unwrap_or(0)
    }

    async fn assert_ascending_across_tip(
        limit: &BlockRangeStreamLimit,
        reads: &TipSequenceReads,
        (start, end): (u32, u32),
        expected_tip: u32,
    ) -> Result<(), Status> {
        let conversion = super::ChunkConversion {
            shape: CompactBlockShape::for_range(&[])?,
            is_descending: false,
        };
        let stream = super::stream_range(
            reads,
            BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end)),
            false,
            limit.open().await?,
            conversion,
        )
        .await?;
        let (heights, ending) = drain_heights(stream).await;
        assert_eq!(
            heights,
            (u64::from(start)..=u64::from(expected_tip)).collect::<Vec<_>>()
        );
        assert_eq!(ending.as_ref().map(Status::code), Some(Code::OutOfRange));
        assert_eq!(
            ending.as_ref().map(Status::message),
            Some(
                format!(
                    "block {} is newer than latest block {expected_tip}",
                    expected_tip + 1
                )
                .as_str()
            )
        );
        assert!(!limit.has_no_free_slots());
        Ok(())
    }

    #[tokio::test]
    async fn ascending_range_across_tip_streams_available_blocks_without_reorg_metric()
    -> Result<(), Status> {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = metrics::set_default_local_recorder(&recorder);
        let limit = BlockRangeStreamLimit::new(NonZeroU32::MIN).with_max_wait(Duration::ZERO);
        let conversion = super::ChunkConversion {
            shape: CompactBlockShape::for_range(&[])?,
            is_descending: false,
        };

        assert_ascending_across_tip(&limit, &TipSequenceReads::new(500, []), (495, 800), 500)
            .await?;
        assert_ascending_across_tip(&limit, &TipSequenceReads::new(1_500, []), (1, 2_500), 1_500)
            .await?;
        let mut byte_capped = TipSequenceReads::new(500, []);
        byte_capped.block_payload_bytes = super::BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES / 3;
        assert_ascending_across_tip(&limit, &byte_capped, (495, 800), 500).await?;
        assert_ascending_across_tip(
            &limit,
            &TipSequenceReads::new(1_000, [1_005]),
            (1, 1_200),
            1_005,
        )
        .await?;
        assert_eq!(tip_lowered_counter(&handle), 0);

        let lowered = TipSequenceReads::new(1_500, [900]);
        let stream = super::stream_range(
            &lowered,
            BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(2_500)),
            false,
            limit.open().await?,
            conversion,
        )
        .await?;
        let (heights, ending) = drain_heights(stream).await;
        assert_eq!(heights, (1..=1_000).collect::<Vec<_>>());
        assert_eq!(ending.as_ref().map(Status::code), Some(Code::OutOfRange));
        assert!(
            ending
                .as_ref()
                .is_some_and(|status| status.message().contains("after a reorg")),
            "expected reorg message, got {ending:?}"
        );
        assert_eq!(tip_lowered_counter(&handle), 1);
        assert_descending_tip_bounds(&limit).await
    }

    /// A same-height reorg that replaces the tip block the stream was about
    /// to end at is a replaced chain, not a clean end past the tip.
    #[tokio::test]
    async fn ascending_across_tip_stream_aborts_when_a_reorg_replaces_the_tip_block()
    -> Result<(), Status> {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = metrics::set_default_local_recorder(&recorder);
        let limit = BlockRangeStreamLimit::new(NonZeroU32::MIN).with_max_wait(Duration::ZERO);
        let conversion = super::ChunkConversion {
            shape: CompactBlockShape::for_range(&[])?,
            is_descending: false,
        };
        let reads = TipSequenceReads::replacing_tip(500, (500, 1));
        let stream = super::stream_range(
            &reads,
            BlockHeightRange::inclusive(BlockHeight::new(495), BlockHeight::new(800)),
            false,
            limit.open().await?,
            conversion,
        )
        .await?;
        let (heights, ending) = drain_heights(stream).await;
        assert_eq!(heights, (495..=500).collect::<Vec<_>>());
        assert_eq!(ending.as_ref().map(Status::code), Some(Code::Aborted));
        assert_eq!(reorg_ending_counter(&handle, "chain_replaced"), 1);
        assert_eq!(tip_lowered_counter(&handle), 0);
        Ok(())
    }

    /// A replaced tip block aborts a stream while checked heights are unsent.
    ///
    /// A byte-capped first chunk leaves checked heights unsent, and a reorg
    /// then replaces the tip block at the last height sent. The stream still
    /// ends `ABORTED` and records the replaced chain, because it never retries
    /// that ending.
    #[tokio::test]
    async fn a_replaced_tip_block_aborts_even_while_checked_heights_remain_unsent()
    -> Result<(), Status> {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = metrics::set_default_local_recorder(&recorder);
        let limit = BlockRangeStreamLimit::new(NonZeroU32::MIN).with_max_wait(Duration::ZERO);
        let conversion = super::ChunkConversion {
            shape: CompactBlockShape::for_range(&[])?,
            is_descending: false,
        };
        let mut reads = TipSequenceReads::replacing_tip(500, (497, 1));
        reads.block_payload_bytes = super::BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES / 3;
        let stream = super::stream_range(
            &reads,
            BlockHeightRange::inclusive(BlockHeight::new(495), BlockHeight::new(800)),
            false,
            limit.open().await?,
            conversion,
        )
        .await?;
        let (heights, ending) = drain_heights(stream).await;
        assert_eq!(heights, (495..=497).collect::<Vec<_>>());
        assert_eq!(ending.as_ref().map(Status::code), Some(Code::Aborted));
        assert_eq!(reorg_ending_counter(&handle, "chain_replaced"), 1);
        assert_eq!(tip_lowered_counter(&handle), 0);
        Ok(())
    }

    async fn assert_descending_tip_bounds(limit: &BlockRangeStreamLimit) -> Result<(), Status> {
        let desc_reads = TipSequenceReads::new(500, []);
        let desc_conversion = super::ChunkConversion {
            shape: CompactBlockShape::for_range(&[])?,
            is_descending: true,
        };
        let err = super::stream_range(
            &desc_reads,
            BlockHeightRange::inclusive(BlockHeight::new(495), BlockHeight::new(501)),
            true,
            limit.open().await?,
            desc_conversion,
        )
        .await;
        assert_eq!(
            err.err().map(|status| status.code()),
            Some(Code::OutOfRange)
        );

        let ok_desc = super::stream_range(
            &desc_reads,
            BlockHeightRange::inclusive(BlockHeight::new(495), BlockHeight::new(500)),
            true,
            limit.open().await?,
            desc_conversion,
        )
        .await?;
        let (heights, ending) = drain_heights(ok_desc).await;
        assert_eq!(heights, (495..=500).rev().collect::<Vec<_>>());
        assert!(ending.is_none());
        Ok(())
    }
}
