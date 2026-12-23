//! Thread-safe bounded-LRU lazy cache of authenticated settled segment readers
//! keyed by `(start_height, SettledSegmentKind)` with miss singleflight deduplication.

use std::{
    collections::HashMap,
    fmt, io,
    num::NonZeroU64,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use arc_swap::ArcSwap;
use lru::LruCache;
use parking_lot::{Condvar, Mutex, RwLock};
use zinder_core::BlockHeight;

use crate::{
    StoreRole, container_memory_budget_bytes,
    settled_raw_block_segment::{
        RawBlockSegmentIdentity, SettledRawBlockSegmentError, SettledRawBlockSegmentOpenOptions,
        SettledRawBlockSegmentReader,
    },
    settled_segment_metrics::{
        SettledSegmentIntegrity, UnaryReadPhaseMetrics, reader_open_histogram,
    },
    settled_shielded_segment::{
        SettledShieldedSegmentError, SettledShieldedSegmentOpenOptions,
        SettledShieldedSegmentReader,
    },
    settled_supplement_segment::{
        SettledSupplementSegmentError, SettledSupplementSegmentOpenOptions,
        SettledSupplementSegmentReader,
    },
};

use super::{
    SettledSegmentsError, VerifiedDir,
    layout::{
        SEGMENTS_DIR_NAME, SettledSegmentIndexEntry, SettledSegmentKind, format_segment_filename,
    },
    page_cache::SettledSegmentPageCache,
    verification_record::{FileStamp, PayloadVouchers},
};

/// Default shared bounded-LRU segment reader capacity (`1,024` segments).
pub(crate) const DEFAULT_SETTLED_SEGMENT_READER_CACHE_CAPACITY: usize = 1_024;

/// The settled segment reader cache that the canonical secondaries opened
/// with one [`crate::SharedSecondaryResources`] read through.
///
/// A serving process opens a secondary generation for each new pair, and
/// generations of one store admit the same immutable settled strides, so one
/// cache lets a new generation read through the readers its predecessors
/// opened instead of opening and authenticating them again. A generation that
/// admits another store, memory budget, or settled prefix starts a new
/// cache. Older generations keep their cache until they close.
#[derive(Clone, Default)]
pub(crate) struct SharedSettledSegmentReaders {
    current: Arc<Mutex<Option<SharedReaderCache>>>,
}

struct SharedReaderCache {
    store_key: [u8; 32],
    cache: Arc<SettledSegmentReaderCache>,
}

impl SharedSettledSegmentReaders {
    /// Commits a private candidate only after all admission checks succeed.
    pub(in crate::canonical_store) fn commit(
        &self,
        store_key: &[u8; 32],
        candidate: &mut Arc<SettledSegmentReaderCache>,
        role: StoreRole,
        warn_if_constrained: bool,
    ) {
        let mut current = self.current.lock();
        if let Some(shared) = current.as_ref() {
            let measured = candidate.inner.lock().page_cache.clone();
            let mut inner = shared.cache.inner.lock();
            let same_store = shared.store_key == *store_key
                && shared.cache.root_dir.still_opens(&candidate.root_dir);
            if same_store && inner.page_cache.measured_through() > measured.measured_through() {
                // A slower generation keeps its own cache and cannot roll back
                // the shared slot or its gauges. Another store always takes
                // the slot, so a retired store's readers are not kept alive.
                return;
            }
            if same_store
                && measured.extends(&inner.page_cache)
                && inner
                    .slots
                    .iter()
                    .all(|(_, slot)| measured.contains(&slot.pin))
                && inner
                    .inflight
                    .values()
                    .all(|load| measured.contains(&load.pin))
                && inner
                    .raw_slots
                    .iter()
                    .all(|(_, slot)| measured.contains_raw(&slot.pin))
                && inner
                    .raw_inflight
                    .values()
                    .all(|load| measured.contains_raw(&load.pin))
            {
                SettledSegmentReaderCache::adopt_corpus_locked(
                    &mut inner,
                    &shared.cache.metrics,
                    &shared.cache.resident_shielded,
                    measured,
                );
                shared.cache.replace_payload_vouchers(std::mem::take(
                    &mut *candidate.payload_vouchers.write(),
                ));
                inner.page_cache.record_admission(role, warn_if_constrained);
                drop(inner);
                *candidate = Arc::clone(&shared.cache);
                return;
            }
        }
        candidate.record_corpus_admission_transition(role, warn_if_constrained);
        *current = Some(SharedReaderCache {
            store_key: *store_key,
            cache: Arc::clone(candidate),
        });
    }

    #[cfg(test)]
    pub(super) fn admit(
        &self,
        store_root: &Path,
        store_key: &[u8; 32],
        entries: &[SettledSegmentIndexEntry],
        raw_block_entries: &[RawBlockSegmentIdentity],
    ) -> Result<Arc<SettledSegmentReaderCache>, SettledSegmentsError> {
        let mut candidate = SettledSegmentReaderCache::with_admitted_corpus(
            store_root,
            entries,
            raw_block_entries,
        )?;
        self.commit(
            store_key,
            &mut candidate,
            StoreRole::CanonicalSecondary,
            true,
        );
        Ok(candidate)
    }
}

/// Bundle of shared authenticated core readers for one settled segment stride.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct CachedSettledSegmentReaders {
    /// Authenticated `ZSHRNG01` shielded segment reader.
    pub(crate) shielded: Arc<SettledShieldedSegmentReader>,
    /// Authenticated `ZSTSUP01` supplement reader when enabled for this segment.
    pub(crate) supplement: Option<Arc<SettledSupplementSegmentReader>>,
}

#[cfg(test)]
impl fmt::Debug for CachedSettledSegmentReaders {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CachedSettledSegmentReaders")
            .field("shielded_identity", &self.shielded.identity())
            .field("has_supplement", &self.supplement.is_some())
            .finish()
    }
}

type CacheIdentityPin = SettledSegmentIndexEntry;

struct ResidentShieldedEntry {
    start_height: BlockHeight,
    pin: CacheIdentityPin,
    reader: Arc<SettledShieldedSegmentReader>,
    last_hit_tick: Arc<AtomicU64>,
}

type ResidentShieldedDirectory = Vec<ResidentShieldedEntry>;

fn rebuild_resident_shielded(
    slots: &LruCache<BlockHeight, CachedSlot>,
) -> ResidentShieldedDirectory {
    let mut entries = Vec::with_capacity(slots.len());
    for (&start_height, slot) in slots {
        if let Some(reader) = &slot.shielded {
            entries.push(ResidentShieldedEntry {
                start_height,
                pin: slot.pin.clone(),
                reader: Arc::clone(reader),
                last_hit_tick: Arc::clone(&slot.last_hit_tick),
            });
        }
    }
    entries.sort_unstable_by_key(|entry| entry.start_height);
    entries
}

fn publish_resident_shielded(
    target: &ArcSwap<ResidentShieldedDirectory>,
    slots: &LruCache<BlockHeight, CachedSlot>,
) {
    target.store(Arc::new(rebuild_resident_shielded(slots)));
}

/// Applies lock-free `get_resident_shielded` hits to the LRU order in
/// ascending tick order so `pop_lru()` honors hot resident hits.
fn sync_resident_shielded_promotions(slots: &mut LruCache<BlockHeight, CachedSlot>) {
    let mut pending: Vec<(u64, BlockHeight)> = Vec::new();
    for (&start_height, slot) in slots.iter() {
        let tick = slot.last_hit_tick.load(Ordering::Relaxed);
        if tick > slot.promoted_hit_tick {
            pending.push((tick, start_height));
        }
    }
    if pending.is_empty() {
        return;
    }
    pending.sort_unstable_by_key(|&(tick, _)| tick);
    for (tick, start_height) in pending {
        if let Some(slot) = slots.get_mut(&start_height) {
            slot.promoted_hit_tick = tick;
        }
    }
}

#[derive(Clone)]
enum LoadedModuleReader {
    Shielded(Arc<SettledShieldedSegmentReader>),
    Supplement(Arc<SettledSupplementSegmentReader>),
}

impl LoadedModuleReader {
    const fn kind(&self) -> SettledSegmentKind {
        match self {
            Self::Shielded(_) => SettledSegmentKind::Shielded,
            Self::Supplement(_) => SettledSegmentKind::Supplement,
        }
    }

    fn kernel_verified(&self) -> bool {
        match self {
            Self::Shielded(reader) => reader.kernel_verified(),
            Self::Supplement(reader) => reader.kernel_verified(),
        }
    }

    #[allow(
        clippy::cast_precision_loss,
        reason = "Prometheus gauges use f64 and segment indexes fit within its exact integer range"
    )]
    fn index_heap_bytes(&self) -> f64 {
        (match self {
            Self::Shielded(reader) => reader.index_heap_bytes(),
            Self::Supplement(reader) => reader.index_heap_bytes(),
        }) as f64
    }
}

const SEGMENT_KINDS: [SettledSegmentKind; 3] = [
    SettledSegmentKind::Shielded,
    SettledSegmentKind::Supplement,
    SettledSegmentKind::RawBlock,
];

struct CacheKindMetrics {
    open_readers: metrics::Gauge,
    index_heap_bytes: metrics::Gauge,
    hits: metrics::Counter,
    misses: metrics::Counter,
    evictions: metrics::Counter,
    kernel_verified_opens: metrics::Histogram,
    portable_opens: metrics::Histogram,
}

impl CacheKindMetrics {
    fn new(kind: SettledSegmentKind) -> Self {
        let kind = kind.metric_label();
        Self {
            open_readers: metrics::gauge!("zinder_store_settled_segment_cache_open_readers", "kind" => kind),
            index_heap_bytes: metrics::gauge!("zinder_store_settled_segment_cache_index_heap_bytes", "kind" => kind),
            hits: metrics::counter!("zinder_store_settled_segment_cache_hits_total", "kind" => kind),
            misses: metrics::counter!("zinder_store_settled_segment_cache_misses_total", "kind" => kind),
            evictions: metrics::counter!("zinder_store_settled_segment_cache_evictions_total", "kind" => kind),
            kernel_verified_opens: reader_open_histogram(
                kind,
                SettledSegmentIntegrity::KernelVerified,
            ),
            portable_opens: reader_open_histogram(
                kind,
                SettledSegmentIntegrity::PortablePageDigests,
            ),
        }
    }
}

struct CacheMetrics([CacheKindMetrics; 3]);

impl CacheKindMetrics {
    /// Records that opening and admitting one reader took `elapsed`.
    fn record_open(&self, kernel_verified: bool, elapsed: std::time::Duration) {
        if kernel_verified {
            self.kernel_verified_opens.record(elapsed);
        } else {
            self.portable_opens.record(elapsed);
        }
    }
}

impl CacheMetrics {
    fn for_kind(&self, kind: SettledSegmentKind) -> &CacheKindMetrics {
        &self.0[match kind {
            SettledSegmentKind::Shielded => 0,
            SettledSegmentKind::Supplement => 1,
            SettledSegmentKind::RawBlock => 2,
        }]
    }

    fn remove_slot(&self, slot: &CachedSlot, evicted: bool) {
        for kind in [SettledSegmentKind::Shielded, SettledSegmentKind::Supplement] {
            if let Some(reader) = slot.module(kind) {
                let metrics = self.for_kind(kind);
                metrics.open_readers.decrement(1.0);
                metrics
                    .index_heap_bytes
                    .decrement(reader.index_heap_bytes());
                if evicted {
                    metrics.evictions.increment(1);
                }
            }
        }
    }

    #[allow(
        clippy::cast_precision_loss,
        reason = "Prometheus gauges use f64 and segment indexes fit within its exact integer range"
    )]
    fn remove_raw_slot(&self, slot: &CachedRawSlot, evicted: bool) {
        let metrics = self.for_kind(SettledSegmentKind::RawBlock);
        metrics.open_readers.decrement(1.0);
        metrics
            .index_heap_bytes
            .decrement(slot.reader.index_heap_bytes() as f64);
        if evicted {
            metrics.evictions.increment(1);
        }
    }
}

#[derive(Clone)]
enum CachedOpenFailure {
    Io {
        kind: io::ErrorKind,
        message: String,
    },
    ShieldedFsVerityRequired,
    SupplementFsVerityRequired,
    RawBlockFsVerityRequired,
    InvalidLayout(String),
    InvalidFormat(String),
    Integrity(String),
    ChainLinkage(String),
}

impl CachedOpenFailure {
    fn from_error(err: &SettledSegmentsError) -> Self {
        match err {
            SettledSegmentsError::StaleVerificationRecord { .. } => Self::Io {
                kind: io::ErrorKind::Other,
                message: err.to_string(),
            },
            SettledSegmentsError::Io(source) => Self::Io {
                kind: source.kind(),
                message: source.to_string(),
            },
            SettledSegmentsError::Shielded(other) => match other {
                SettledShieldedSegmentError::Io(source) => Self::Io {
                    kind: source.kind(),
                    message: source.to_string(),
                },
                SettledShieldedSegmentError::FsVerityRequired => Self::ShieldedFsVerityRequired,
                SettledShieldedSegmentError::InvalidFormat(reason) => {
                    Self::InvalidFormat(reason.clone())
                }
                SettledShieldedSegmentError::ChainLinkage(reason) => {
                    Self::ChainLinkage(reason.clone())
                }
                SettledShieldedSegmentError::PayloadIntegrity(_)
                | SettledShieldedSegmentError::PayloadLimitExceeded { .. }
                | SettledShieldedSegmentError::HeightOutOfRange { .. }
                | SettledShieldedSegmentError::Cancelled => Self::Integrity(other.to_string()),
            },
            SettledSegmentsError::Supplement(other) => match other {
                SettledSupplementSegmentError::Io(source) => Self::Io {
                    kind: source.kind(),
                    message: source.to_string(),
                },
                SettledSupplementSegmentError::FsVerityRequired => Self::SupplementFsVerityRequired,
                SettledSupplementSegmentError::InvalidFormat(reason) => {
                    Self::InvalidFormat(reason.clone())
                }
                SettledSupplementSegmentError::ChainLinkage(reason) => {
                    Self::ChainLinkage(reason.clone())
                }
                SettledSupplementSegmentError::InvalidCodecId(_)
                | SettledSupplementSegmentError::PayloadIntegrity(_)
                | SettledSupplementSegmentError::PayloadLimitExceeded { .. }
                | SettledSupplementSegmentError::HeightOutOfRange { .. } => {
                    Self::Integrity(other.to_string())
                }
            },
            SettledSegmentsError::RawBlock(other) => match other {
                SettledRawBlockSegmentError::Io(source) => Self::Io {
                    kind: source.kind(),
                    message: source.to_string(),
                },
                SettledRawBlockSegmentError::FsVerityRequired => Self::RawBlockFsVerityRequired,
                SettledRawBlockSegmentError::InvalidFormat(reason) => {
                    Self::InvalidFormat(reason.clone())
                }
                SettledRawBlockSegmentError::ChainLinkage(reason) => {
                    Self::ChainLinkage(reason.clone())
                }
                SettledRawBlockSegmentError::PayloadIntegrity(_)
                | SettledRawBlockSegmentError::PayloadLimitExceeded { .. }
                | SettledRawBlockSegmentError::HeightOutOfRange { .. }
                | SettledRawBlockSegmentError::TransactionIndexOutOfRange { .. } => {
                    Self::Integrity(other.to_string())
                }
            },
            SettledSegmentsError::Json(source) => Self::InvalidFormat(source.to_string()),
            SettledSegmentsError::InvalidLayout(reason) => Self::InvalidLayout(reason.clone()),
            SettledSegmentsError::InvalidFormat(reason) => Self::InvalidFormat(reason.clone()),
            SettledSegmentsError::Integrity(reason) => Self::Integrity(reason.clone()),
            SettledSegmentsError::ChainLinkage(reason) => Self::ChainLinkage(reason.clone()),
        }
    }

    fn to_error(&self) -> SettledSegmentsError {
        match self {
            Self::Io { kind, message } => {
                SettledSegmentsError::Io(io::Error::new(*kind, message.clone()))
            }
            Self::ShieldedFsVerityRequired => {
                SettledSegmentsError::Shielded(SettledShieldedSegmentError::FsVerityRequired)
            }
            Self::SupplementFsVerityRequired => {
                SettledSegmentsError::Supplement(SettledSupplementSegmentError::FsVerityRequired)
            }
            Self::RawBlockFsVerityRequired => {
                SettledSegmentsError::RawBlock(SettledRawBlockSegmentError::FsVerityRequired)
            }
            Self::InvalidLayout(reason) => SettledSegmentsError::InvalidLayout(reason.clone()),
            Self::InvalidFormat(reason) => SettledSegmentsError::InvalidFormat(reason.clone()),
            Self::Integrity(reason) => SettledSegmentsError::Integrity(reason.clone()),
            Self::ChainLinkage(reason) => SettledSegmentsError::ChainLinkage(reason.clone()),
        }
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct InflightKey {
    start_height: BlockHeight,
    kind: SettledSegmentKind,
}

struct InflightLoad {
    pin: CacheIdentityPin,
    generation: u64,
    state: Mutex<Option<Result<LoadedModuleReader, CachedOpenFailure>>>,
    ready: Condvar,
}

impl InflightLoad {
    const fn new(pin: CacheIdentityPin, generation: u64) -> Self {
        Self {
            pin,
            generation,
            state: Mutex::new(None),
            ready: Condvar::new(),
        }
    }
}

struct CachedSlot {
    pin: CacheIdentityPin,
    shielded: Option<Arc<SettledShieldedSegmentReader>>,
    supplement: Option<Arc<SettledSupplementSegmentReader>>,
    last_hit_tick: Arc<AtomicU64>,
    promoted_hit_tick: u64,
}

impl CachedSlot {
    fn check_pin(&self, expected: &CacheIdentityPin) -> Result<(), SettledSegmentsError> {
        if self.pin != *expected {
            return Err(SettledSegmentsError::ChainLinkage(format!(
                "cached segment at start_height {} does not match requested identity",
                expected.start_height.value()
            )));
        }
        Ok(())
    }

    fn empty_at(pin: CacheIdentityPin, tick: u64) -> Self {
        Self {
            pin,
            shielded: None,
            supplement: None,
            last_hit_tick: Arc::new(AtomicU64::new(tick)),
            promoted_hit_tick: tick,
        }
    }

    fn record_promoted_tick(&mut self, tick: u64) {
        self.promoted_hit_tick = tick;
        self.last_hit_tick.fetch_max(tick, Ordering::Relaxed);
    }

    fn module(&self, kind: SettledSegmentKind) -> Option<LoadedModuleReader> {
        match kind {
            SettledSegmentKind::Shielded => self.shielded.clone().map(LoadedModuleReader::Shielded),
            SettledSegmentKind::Supplement => {
                self.supplement.clone().map(LoadedModuleReader::Supplement)
            }
            SettledSegmentKind::RawBlock => None,
        }
    }

    fn set_module(&mut self, reader: LoadedModuleReader, metrics: &CacheMetrics) {
        let kind = reader.kind();
        let metrics = metrics.for_kind(kind);
        let prior = self.module(kind);
        let prior_bytes = prior
            .as_ref()
            .map_or(0.0, LoadedModuleReader::index_heap_bytes);
        metrics
            .index_heap_bytes
            .increment(reader.index_heap_bytes() - prior_bytes);
        if prior.is_none() {
            metrics.open_readers.increment(1.0);
        }
        match reader {
            LoadedModuleReader::Shielded(inner) => self.shielded = Some(inner),
            LoadedModuleReader::Supplement(inner) => self.supplement = Some(inner),
        }
    }
}

struct CachedRawSlot {
    pin: RawBlockSegmentIdentity,
    reader: Arc<SettledRawBlockSegmentReader>,
}

impl CachedRawSlot {
    fn check_pin(&self, expected: &RawBlockSegmentIdentity) -> Result<(), SettledSegmentsError> {
        if self.pin != *expected {
            return Err(SettledSegmentsError::ChainLinkage(format!(
                "cached raw block segment at start_height {} does not match requested identity",
                expected.start_height.value()
            )));
        }
        Ok(())
    }
}

struct RawInflightLoad {
    pin: RawBlockSegmentIdentity,
    generation: u64,
    state: Mutex<Option<Result<Arc<SettledRawBlockSegmentReader>, CachedOpenFailure>>>,
    ready: Condvar,
}

impl RawInflightLoad {
    const fn new(pin: RawBlockSegmentIdentity, generation: u64) -> Self {
        Self {
            pin,
            generation,
            state: Mutex::new(None),
            ready: Condvar::new(),
        }
    }
}

struct LruReaderState {
    slots: LruCache<BlockHeight, CachedSlot>,
    inflight: HashMap<InflightKey, Arc<InflightLoad>>,
    raw_slots: LruCache<BlockHeight, CachedRawSlot>,
    raw_inflight: HashMap<BlockHeight, Arc<RawInflightLoad>>,
    generation: u64,
    page_cache: SettledSegmentPageCache,
}

impl LruReaderState {
    fn new(_capacity: usize) -> Self {
        #[allow(
            clippy::disallowed_methods,
            reason = "LruReaderState enforces an explicit slot and byte budget via manual LRU eviction."
        )]
        Self {
            slots: LruCache::unbounded(),
            inflight: HashMap::new(),
            raw_slots: LruCache::unbounded(),
            raw_inflight: HashMap::new(),
            generation: 0,
            page_cache: SettledSegmentPageCache::default(),
        }
    }

    fn clear_resident_readers(
        &mut self,
        metrics: &CacheMetrics,
        resident_shielded: &ArcSwap<ResidentShieldedDirectory>,
    ) {
        while let Some((_, slot)) = self.slots.pop_lru() {
            metrics.remove_slot(&slot, false);
        }
        while let Some((_, slot)) = self.raw_slots.pop_lru() {
            metrics.remove_raw_slot(&slot, false);
        }
        resident_shielded.store(Arc::new(Vec::new()));
    }
}

#[cfg(test)]
type OpenHook = Arc<dyn Fn(SettledSegmentKind) + Send + Sync>;

#[cfg(test)]
#[derive(Default)]
struct CacheTestHooks {
    shielded_opens: std::sync::atomic::AtomicUsize,
    supplement_opens: std::sync::atomic::AtomicUsize,
    raw_block_opens: std::sync::atomic::AtomicUsize,
    open_helper_threads: std::sync::atomic::AtomicUsize,
    on_disk_open: Mutex<Option<OpenHook>>,
}

/// Bounded-LRU lazy reader cache over canonical settled segments with per-module
/// singleflight deduplication on cold cache misses.
pub(crate) struct SettledSegmentReaderCache {
    root_dir: VerifiedDir,
    max_open_segments: usize,
    require_fs_verity: bool,
    inner: Mutex<LruReaderState>,
    /// Sorted read-only snapshot of resident `ZSHRNG01` readers so warm
    /// lookups in [`Self::get_resident_shielded`] avoid locking `inner`.
    /// Updated only while holding `inner`.
    resident_shielded: ArcSwap<ResidentShieldedDirectory>,
    /// Monotonic clock shared between wait-free hits and locked LRU promotions.
    resident_hit_clock: AtomicU64,
    payload_vouchers: RwLock<PayloadVouchers>,
    metrics: CacheMetrics,
    unary_read_phases: UnaryReadPhaseMetrics,
    #[cfg(test)]
    test_hooks: CacheTestHooks,
}

impl Drop for SettledSegmentReaderCache {
    fn drop(&mut self) {
        let state = self.inner.get_mut();
        for (_, slot) in &state.slots {
            self.metrics.remove_slot(slot, false);
        }
        for (_, slot) in &state.raw_slots {
            self.metrics.remove_raw_slot(slot, false);
        }
    }
}

impl fmt::Debug for SettledSegmentReaderCache {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let open_count = self.inner.lock().slots.len();
        formatter
            .debug_struct("SettledSegmentReaderCache")
            .field("store_root", &self.root_dir.display_path())
            .field("max_open_segments", &self.max_open_segments)
            .field("require_fs_verity", &self.require_fs_verity)
            .field("open_segments", &open_count)
            .finish_non_exhaustive()
    }
}

enum MissAcquisition {
    Hit(LoadedModuleReader),
    Wait(Arc<InflightLoad>),
    Lead(Arc<InflightLoad>),
}

/// The claimed open of one stride's supplement reader.
///
/// Dropping a claim without opening fails the callers waiting on it.
pub(crate) struct SupplementOpenClaim<'a> {
    leader: InflightLeaderGuard<'a>,
    entry: &'a SettledSegmentIndexEntry,
}

impl SupplementOpenClaim<'_> {
    /// Opens the claimed reader, caches it, and hands it to every caller
    /// waiting on the claim.
    pub(crate) fn open(self) -> Result<Arc<SettledSupplementSegmentReader>, SettledSegmentsError> {
        let Self { mut leader, entry } = self;
        let cache = leader.cache;
        let inflight = Arc::clone(&leader.inflight);
        // The open below publishes the outcome to the waiters itself.
        leader.active = false;
        drop(leader);
        match cache.execute_leader_open(entry, SettledSegmentKind::Supplement, &inflight)? {
            LoadedModuleReader::Supplement(reader) => Ok(reader),
            LoadedModuleReader::Shielded(_) => Err(SettledSegmentsError::ChainLinkage(
                "unexpected reader kind returned for supplement module".to_owned(),
            )),
        }
    }
}

struct InflightLeaderGuard<'a> {
    cache: &'a SettledSegmentReaderCache,
    key: InflightKey,
    inflight: Arc<InflightLoad>,
    active: bool,
}

impl Drop for InflightLeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut guard = self.cache.inner.lock();
        if guard
            .inflight
            .get(&self.key)
            .is_some_and(|existing| Arc::ptr_eq(existing, &self.inflight))
        {
            guard.inflight.remove(&self.key);
        }
        drop(guard);

        let mut state_guard = self.inflight.state.lock();
        if state_guard.is_none() {
            *state_guard = Some(Err(CachedOpenFailure::ChainLinkage(
                "concurrent segment open cancelled before completion".to_owned(),
            )));
            drop(state_guard);
            self.inflight.ready.notify_all();
        } else {
            drop(state_guard);
        }
    }
}

impl SettledSegmentReaderCache {
    /// Creates a bounded reader cache opening segments under `store_root`.
    pub(crate) fn new(
        store_root: impl AsRef<Path>,
        max_open_segments: usize,
        require_fs_verity: bool,
    ) -> Result<Self, SettledSegmentsError> {
        if max_open_segments == 0 {
            return Err(SettledSegmentsError::InvalidLayout(
                "SettledSegmentReaderCache max_open_segments must be positive".to_owned(),
            ));
        }
        let root_dir = VerifiedDir::open_existing(store_root.as_ref(), &[])?;
        Ok(Self {
            root_dir,
            max_open_segments,
            require_fs_verity,
            inner: Mutex::new(LruReaderState::new(max_open_segments)),
            resident_shielded: ArcSwap::from_pointee(Vec::new()),
            resident_hit_clock: AtomicU64::new(0),
            payload_vouchers: RwLock::new(PayloadVouchers::default()),
            metrics: CacheMetrics(SEGMENT_KINDS.map(CacheKindMetrics::new)),
            unary_read_phases: UnaryReadPhaseMetrics::new(),
            #[cfg(test)]
            test_hooks: CacheTestHooks::default(),
        })
    }

    /// Keep scans and record writes on the admitted directory if the store path changes.
    pub(in crate::canonical_store) const fn root_dir(&self) -> &VerifiedDir {
        &self.root_dir
    }

    /// The single-block read phase histograms this cache's reads record.
    pub(crate) const fn unary_read_phases(&self) -> &UnaryReadPhaseMetrics {
        &self.unary_read_phases
    }

    /// Creates a shared reader cache with [`DEFAULT_SETTLED_SEGMENT_READER_CACHE_CAPACITY`] (`1,024`).
    #[cfg(test)]
    pub(crate) fn with_default_capacity(
        store_root: impl AsRef<Path>,
        require_fs_verity: bool,
    ) -> Result<Arc<Self>, SettledSegmentsError> {
        Ok(Arc::new(Self::new(
            store_root,
            DEFAULT_SETTLED_SEGMENT_READER_CACHE_CAPACITY,
            require_fs_verity,
        )?))
    }

    pub(in crate::canonical_store) fn with_admitted_corpus(
        store_root: &Path,
        entries: &[SettledSegmentIndexEntry],
        raw_block_entries: &[RawBlockSegmentIdentity],
    ) -> Result<Arc<Self>, SettledSegmentsError> {
        Self::with_corpus_budget(
            store_root,
            entries,
            raw_block_entries,
            container_memory_budget_bytes().and_then(NonZeroU64::new),
        )
    }

    pub(in crate::canonical_store) fn with_corpus_budget(
        store_root: &Path,
        entries: &[SettledSegmentIndexEntry],
        raw_block_entries: &[RawBlockSegmentIdentity],
        memory_budget: Option<NonZeroU64>,
    ) -> Result<Arc<Self>, SettledSegmentsError> {
        let mut cache = Self::new(
            store_root,
            DEFAULT_SETTLED_SEGMENT_READER_CACHE_CAPACITY,
            false,
        )?;
        cache.inner.get_mut().page_cache = SettledSegmentPageCache::measure(
            &cache.root_dir,
            entries,
            raw_block_entries,
            memory_budget,
        )?;
        Ok(Arc::new(cache))
    }

    pub(in crate::canonical_store) fn record_corpus_admission(&self, role: StoreRole) {
        self.record_corpus_admission_transition(role, true);
    }

    pub(in crate::canonical_store) fn record_corpus_admission_transition(
        &self,
        role: StoreRole,
        warn_if_constrained: bool,
    ) {
        // Recorded under the lock, so a concurrent corpus growth cannot
        // publish its newer measurement before this one.
        let inner = self.inner.lock();
        inner.page_cache.record_admission(role, warn_if_constrained);
    }

    pub(in crate::canonical_store) fn prepare_corpus_growth(
        &self,
        entries: &[SettledSegmentIndexEntry],
        raw_block_entries: &[RawBlockSegmentIdentity],
    ) -> Result<SettledSegmentPageCache, SettledSegmentsError> {
        let page_cache = self.inner.lock().page_cache.clone();
        page_cache.with_new_entries(&self.root_dir, entries, raw_block_entries)
    }

    pub(in crate::canonical_store) fn admit_corpus_growth(
        &self,
        page_cache: SettledSegmentPageCache,
        role: StoreRole,
    ) {
        let mut inner = self.inner.lock();
        let changed = Self::adopt_corpus_locked(
            &mut inner,
            &self.metrics,
            &self.resident_shielded,
            page_cache,
        );
        // Records the measurement the cache keeps, not `page_cache`, which an
        // older growth may have lost to a newer one. Recorded under the lock,
        // so the gauges never step back to an older measurement.
        inner.page_cache.record_admission(role, changed);
    }

    /// Adopts `page_cache` unless this cache already counts a longer corpus,
    /// returning whether the scan policy changed.
    fn adopt_corpus_locked(
        inner: &mut LruReaderState,
        metrics: &CacheMetrics,
        resident_shielded: &ArcSwap<ResidentShieldedDirectory>,
        page_cache: SettledSegmentPageCache,
    ) -> bool {
        if page_cache.measured_through() < inner.page_cache.measured_through() {
            return false;
        }
        let changed = inner.page_cache.constrained() != page_cache.constrained();
        inner.page_cache = page_cache;
        if changed {
            inner.generation = inner.generation.wrapping_add(1);
            inner.clear_resident_readers(metrics, resident_shielded);
            inner.inflight.clear();
            inner.raw_inflight.clear();
        }
        changed
    }

    #[cfg(all(test, unix))]
    pub(in crate::canonical_store) fn measured_through(&self) -> Option<BlockHeight> {
        self.inner.lock().page_cache.measured_through()
    }

    pub(in crate::canonical_store) fn constrained(&self) -> bool {
        self.inner.lock().page_cache.constrained()
    }

    /// Vouches for the shielded payloads of `entry`, whose file admission
    /// opened with `stamp` and whose payloads it checked or found recorded.
    pub(in crate::canonical_store) fn vouch_for_payloads(
        &self,
        entry: &SettledSegmentIndexEntry,
        stamp: FileStamp,
    ) {
        self.payload_vouchers.write().insert(entry, stamp);
    }

    /// Replaces every voucher with `vouchers`, read from the primary's
    /// verification record.
    pub(in crate::canonical_store) fn replace_payload_vouchers(&self, vouchers: PayloadVouchers) {
        *self.payload_vouchers.write() = vouchers;
    }

    /// Stamp of the verification record file the vouchers were last read
    /// from.
    pub(in crate::canonical_store) fn payload_vouchers_record_stamp(&self) -> Option<FileStamp> {
        self.payload_vouchers.read().record_stamp()
    }

    /// Returns the configured maximum number of open segments held in the cache.
    #[cfg(test)]
    #[must_use]
    pub(crate) const fn capacity(&self) -> usize {
        self.max_open_segments
    }

    /// Returns the number of segments currently cached open.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.inner.lock().slots.len()
    }

    /// Returns `true` when zero segments are cached open.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.inner.lock().slots.is_empty()
    }

    /// Returns `true` if any module at `start_height` is currently cached.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn contains_start_height(&self, start_height: BlockHeight) -> bool {
        self.inner.lock().slots.contains(&start_height)
    }

    /// Returns `true` when `kind` for `start_height` is currently cached open.
    #[must_use]
    pub(crate) fn contains_module(
        &self,
        start_height: BlockHeight,
        kind: SettledSegmentKind,
    ) -> bool {
        let guard = self.inner.lock();
        match kind {
            SettledSegmentKind::Shielded | SettledSegmentKind::Supplement => guard
                .slots
                .peek(&start_height)
                .is_some_and(|slot| slot.module(kind).is_some()),
            SettledSegmentKind::RawBlock => guard.raw_slots.peek(&start_height).is_some(),
        }
    }

    /// Claims the open of `entry`'s supplement reader when it is neither
    /// cached nor being opened by another caller.
    ///
    /// Concurrent callers therefore get at most one claim between them; the
    /// others wait on the claimed open through [`Self::get_or_open_supplement`].
    pub(crate) fn claim_supplement_open<'a>(
        &'a self,
        entry: &'a SettledSegmentIndexEntry,
    ) -> Result<Option<SupplementOpenClaim<'a>>, SettledSegmentsError> {
        entry.validate()?;
        if !entry.has_supplement {
            return Ok(None);
        }
        let kind = SettledSegmentKind::Supplement;
        match self.lookup_or_claim_miss(entry.start_height, kind, entry)? {
            MissAcquisition::Lead(inflight) => {
                self.metrics.for_kind(kind).misses.increment(1);
                Ok(Some(SupplementOpenClaim {
                    leader: InflightLeaderGuard {
                        cache: self,
                        key: InflightKey {
                            start_height: entry.start_height,
                            kind,
                        },
                        inflight,
                        active: true,
                    },
                    entry,
                }))
            }
            MissAcquisition::Hit(_) | MissAcquisition::Wait(_) => Ok(None),
        }
    }

    /// Counts a thread a read started to open a reader alongside another.
    #[cfg(test)]
    pub(crate) fn record_open_helper_thread(&self) {
        self.test_hooks
            .open_helper_threads
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    /// Returns how many threads reads started to open a reader alongside
    /// another.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn open_helper_threads(&self) -> usize {
        self.test_hooks
            .open_helper_threads
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Returns the cumulative number of disk opens completed or started for `kind`.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn open_count(&self, kind: SettledSegmentKind) -> usize {
        use std::sync::atomic::Ordering;
        match kind {
            SettledSegmentKind::Shielded => self.test_hooks.shielded_opens.load(Ordering::Acquire),
            SettledSegmentKind::Supplement => {
                self.test_hooks.supplement_opens.load(Ordering::Acquire)
            }
            SettledSegmentKind::RawBlock => self.test_hooks.raw_block_opens.load(Ordering::Acquire),
        }
    }

    /// Installs a deterministic callback invoked when a singleflight leader opens a module from disk.
    #[cfg(test)]
    pub(crate) fn set_on_disk_open_hook(&self, hook: Option<OpenHook>) {
        *self.test_hooks.on_disk_open.lock() = hook;
    }

    /// Evicts any cached readers for `start_height`, returning `true` if present.
    #[cfg(test)]
    pub(crate) fn evict(&self, start_height: BlockHeight) -> bool {
        let mut guard = self.inner.lock();
        guard.generation = guard.generation.wrapping_add(1);
        let removed_core = guard.slots.pop(&start_height);
        if let Some(slot) = &removed_core {
            self.metrics.remove_slot(slot, false);
            if slot.shielded.is_some() {
                publish_resident_shielded(&self.resident_shielded, &guard.slots);
            }
        }
        let removed_raw = guard.raw_slots.pop(&start_height);
        if let Some(slot) = &removed_raw {
            self.metrics.remove_raw_slot(slot, false);
        }
        drop(guard);
        removed_core.is_some() || removed_raw.is_some()
    }

    /// Drops all cached open readers.
    #[cfg(test)]
    pub(crate) fn clear(&self) {
        let mut guard = self.inner.lock();
        guard.generation = guard.generation.wrapping_add(1);
        guard.clear_resident_readers(&self.metrics, &self.resident_shielded);
    }

    fn next_resident_hit_tick(&self) -> u64 {
        self.resident_hit_clock
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1)
    }

    /// Returns the already-open `ZSHRNG01` shielded segment reader without
    /// locking the LRU mutex, opening files, or waiting on an in-flight load.
    #[must_use]
    pub(crate) fn get_resident_shielded(
        &self,
        entry: &SettledSegmentIndexEntry,
    ) -> Option<Arc<SettledShieldedSegmentReader>> {
        let directory = self.resident_shielded.load();
        let index = directory
            .binary_search_by_key(&entry.start_height, |resident| resident.start_height)
            .ok()?;
        let resident = &directory[index];
        if resident.pin != *entry {
            return None;
        }
        let tick = self.next_resident_hit_tick();
        resident.last_hit_tick.fetch_max(tick, Ordering::Relaxed);
        self.metrics
            .for_kind(SettledSegmentKind::Shielded)
            .hits
            .increment(1);
        Some(Arc::clone(&resident.reader))
    }

    /// Lazily opens (or returns cached) ONLY the `ZSHRNG01` shielded segment reader.
    ///
    /// Never opens or hashes `ZSTSUP01` supplement or `ZSBLKB01` raw-block files.
    pub(crate) fn get_or_open_shielded(
        &self,
        entry: &SettledSegmentIndexEntry,
    ) -> Result<Arc<SettledShieldedSegmentReader>, SettledSegmentsError> {
        match self.acquire_module(entry, SettledSegmentKind::Shielded)? {
            LoadedModuleReader::Shielded(reader) => Ok(reader),
            LoadedModuleReader::Supplement(_) => Err(SettledSegmentsError::ChainLinkage(
                "unexpected reader kind returned for shielded module".to_owned(),
            )),
        }
    }

    /// Lazily opens (or returns cached) ONLY the `ZSTSUP01` supplement reader
    /// when `entry.has_supplement` is set, returning `Ok(None)` otherwise.
    pub(crate) fn get_or_open_supplement(
        &self,
        entry: &SettledSegmentIndexEntry,
    ) -> Result<Option<Arc<SettledSupplementSegmentReader>>, SettledSegmentsError> {
        entry.validate()?;
        if !entry.has_supplement {
            self.verify_existing_slot_pin(entry)?;
            return Ok(None);
        }
        match self.acquire_module(entry, SettledSegmentKind::Supplement)? {
            LoadedModuleReader::Supplement(reader) => Ok(Some(reader)),
            LoadedModuleReader::Shielded(_) => Err(SettledSegmentsError::ChainLinkage(
                "unexpected reader kind returned for supplement module".to_owned(),
            )),
        }
    }

    /// Lazily opens (or returns cached) a decoupled `ZSBLKB01` raw-block reader
    /// pinned by `raw_id`.
    pub(crate) fn get_or_open_raw_block(
        &self,
        raw_id: &RawBlockSegmentIdentity,
    ) -> Result<Arc<SettledRawBlockSegmentReader>, SettledSegmentsError> {
        let _ = raw_id.block_count()?;
        let acquisition = self.lookup_or_claim_raw_miss(raw_id)?;
        let kind_metrics = self.metrics.for_kind(SettledSegmentKind::RawBlock);
        match acquisition {
            RawMissAcquisition::Hit(reader) => {
                kind_metrics.hits.increment(1);
                Ok(reader)
            }
            RawMissAcquisition::Wait(inflight) => {
                kind_metrics.misses.increment(1);
                let mut state_guard = inflight.state.lock();
                while state_guard.is_none() {
                    inflight.ready.wait(&mut state_guard);
                }
                let outcome = match state_guard.as_ref() {
                    Some(Ok(reader)) => Ok(Arc::clone(reader)),
                    Some(Err(failure)) => Err(failure.to_error()),
                    None => Err(SettledSegmentsError::ChainLinkage(
                        "concurrent raw block segment load exited without status".to_owned(),
                    )),
                };
                drop(state_guard);
                outcome
            }
            RawMissAcquisition::Lead(inflight) => {
                kind_metrics.misses.increment(1);
                self.execute_raw_leader_open(raw_id, &inflight)
            }
        }
    }

    /// Opens or returns all enabled authenticated core module readers for `entry`
    /// using the lazy singleflight path per enabled module.
    #[cfg(test)]
    pub(crate) fn get_or_open(
        &self,
        entry: &SettledSegmentIndexEntry,
    ) -> Result<CachedSettledSegmentReaders, SettledSegmentsError> {
        let shielded = self.get_or_open_shielded(entry)?;
        let supplement = self.get_or_open_supplement(entry)?;
        Ok(CachedSettledSegmentReaders {
            shielded,
            supplement,
        })
    }

    /// Inserts already-verified core readers opened during cold admission so
    /// subsequent replay validation reuses them without reopening segment files.
    pub(crate) fn insert_verified_readers(
        &self,
        entry: &SettledSegmentIndexEntry,
        shielded: Arc<SettledShieldedSegmentReader>,
        supplement: Option<Arc<SettledSupplementSegmentReader>>,
    ) -> Result<(), SettledSegmentsError> {
        entry.validate()?;
        let mut guard = self.inner.lock();
        self.insert_module_into_slot(
            &mut guard,
            entry.start_height,
            entry,
            LoadedModuleReader::Shielded(shielded),
        )
        .map_err(|failure| failure.to_error())?;
        if let Some(sup_reader) = supplement {
            self.insert_module_into_slot(
                &mut guard,
                entry.start_height,
                entry,
                LoadedModuleReader::Supplement(sup_reader),
            )
            .map_err(|failure| failure.to_error())?;
        }
        Ok(())
    }

    /// Inserts an already-verified decoupled raw-block reader opened during cold admission.
    pub(crate) fn insert_verified_raw_block_reader(
        &self,
        raw_id: &RawBlockSegmentIdentity,
        raw_reader: Arc<SettledRawBlockSegmentReader>,
    ) -> Result<(), SettledSegmentsError> {
        let _ = raw_id.block_count()?;
        let mut guard = self.inner.lock();
        self.insert_raw_reader_into_slot(&mut guard, raw_id, raw_reader)
            .map_err(|failure| failure.to_error())
    }

    /// A sequential background scan must not evict readers or promote a
    /// stride over one a request used more recently.
    pub(super) fn refresh_resident_shielded(
        &self,
        entry: &SettledSegmentIndexEntry,
        reader: SettledShieldedSegmentReader,
    ) -> Result<(), SettledSegmentsError> {
        let mut guard = self.inner.lock();
        if let Some(slot) = guard.slots.peek_mut(&entry.start_height) {
            slot.check_pin(entry)?;
            if slot.shielded.is_some() {
                slot.set_module(
                    LoadedModuleReader::Shielded(Arc::new(reader)),
                    &self.metrics,
                );
                publish_resident_shielded(&self.resident_shielded, &guard.slots);
            }
        }
        drop(guard);
        Ok(())
    }

    fn verify_existing_slot_pin(
        &self,
        entry: &SettledSegmentIndexEntry,
    ) -> Result<(), SettledSegmentsError> {
        if let Some(slot) = self.inner.lock().slots.peek(&entry.start_height) {
            slot.check_pin(entry)?;
        }
        Ok(())
    }

    fn acquire_module(
        &self,
        entry: &SettledSegmentIndexEntry,
        kind: SettledSegmentKind,
    ) -> Result<LoadedModuleReader, SettledSegmentsError> {
        entry.validate()?;
        let acquisition = self.lookup_or_claim_miss(entry.start_height, kind, entry)?;
        let metrics = self.metrics.for_kind(kind);
        if matches!(acquisition, MissAcquisition::Hit(_)) {
            metrics.hits.increment(1);
        } else {
            metrics.misses.increment(1);
        }
        match acquisition {
            MissAcquisition::Hit(reader) => Ok(reader),
            MissAcquisition::Wait(inflight) => {
                let mut state_guard = inflight.state.lock();
                while state_guard.is_none() {
                    inflight.ready.wait(&mut state_guard);
                }
                let outcome = match state_guard.as_ref() {
                    Some(Ok(reader)) => Ok(reader.clone()),
                    Some(Err(failure)) => Err(failure.to_error()),
                    None => Err(SettledSegmentsError::ChainLinkage(
                        "concurrent segment load exited without status".to_owned(),
                    )),
                };
                drop(state_guard);
                outcome
            }
            MissAcquisition::Lead(inflight) => self.execute_leader_open(entry, kind, &inflight),
        }
    }

    fn lookup_or_claim_miss(
        &self,
        start_height: BlockHeight,
        kind: SettledSegmentKind,
        expected_pin: &CacheIdentityPin,
    ) -> Result<MissAcquisition, SettledSegmentsError> {
        let key = InflightKey { start_height, kind };
        let mut guard = self.inner.lock();
        let state = &mut *guard;
        if let Some(slot) = state.slots.peek(&start_height) {
            slot.check_pin(expected_pin)?;
            if let Some(reader) = slot.module(kind) {
                sync_resident_shielded_promotions(&mut state.slots);
                if let Some(promoted) = state.slots.get_mut(&start_height) {
                    promoted.record_promoted_tick(self.next_resident_hit_tick());
                }
                return Ok(MissAcquisition::Hit(reader));
            }
        }
        if let Some(existing) = guard.inflight.get(&key) {
            if existing.pin != *expected_pin {
                drop(guard);
                return Err(SettledSegmentsError::ChainLinkage(format!(
                    "inflight segment at start_height {} does not match requested identity",
                    start_height.value()
                )));
            }
            return Ok(MissAcquisition::Wait(Arc::clone(existing)));
        }
        let inflight = Arc::new(InflightLoad::new(expected_pin.clone(), guard.generation));
        guard.inflight.insert(key, Arc::clone(&inflight));
        drop(guard);
        Ok(MissAcquisition::Lead(inflight))
    }

    fn execute_leader_open(
        &self,
        entry: &SettledSegmentIndexEntry,
        kind: SettledSegmentKind,
        inflight: &Arc<InflightLoad>,
    ) -> Result<LoadedModuleReader, SettledSegmentsError> {
        let key = InflightKey {
            start_height: entry.start_height,
            kind,
        };
        let mut leader_guard = InflightLeaderGuard {
            cache: self,
            key,
            inflight: Arc::clone(inflight),
            active: true,
        };
        #[cfg(test)]
        {
            self.record_test_open(kind);
            let open_hook = self.test_hooks.on_disk_open.lock().clone();
            if let Some(hook) = open_hook {
                hook(kind);
            }
        }
        let open_started = std::time::Instant::now();
        let loaded = open_single_module(self, entry, kind)
            .map_err(|err| CachedOpenFailure::from_error(&err));
        let final_result = self.commit_leader_outcome(key, entry, inflight, loaded);
        if let Ok(reader) = &final_result {
            let elapsed = open_started.elapsed();
            self.metrics
                .for_kind(kind)
                .record_open(reader.kernel_verified(), elapsed);
        }

        let mut state_guard = inflight.state.lock();
        *state_guard = Some(final_result.clone());
        drop(state_guard);
        inflight.ready.notify_all();
        leader_guard.active = false;

        final_result.map_err(|failure| failure.to_error())
    }

    fn commit_leader_outcome(
        &self,
        key: InflightKey,
        expected_pin: &CacheIdentityPin,
        inflight: &Arc<InflightLoad>,
        loaded: Result<LoadedModuleReader, CachedOpenFailure>,
    ) -> Result<LoadedModuleReader, CachedOpenFailure> {
        let mut guard = self.inner.lock();
        if guard
            .inflight
            .get(&key)
            .is_some_and(|existing| Arc::ptr_eq(existing, inflight))
        {
            guard.inflight.remove(&key);
        }
        let reader = loaded?;
        if guard.generation == inflight.generation {
            self.insert_module_into_slot(
                &mut guard,
                key.start_height,
                expected_pin,
                reader.clone(),
            )?;
        }
        drop(guard);
        Ok(reader)
    }

    fn lookup_or_claim_raw_miss(
        &self,
        raw_id: &RawBlockSegmentIdentity,
    ) -> Result<RawMissAcquisition, SettledSegmentsError> {
        let start_height = raw_id.start_height;
        let mut guard = self.inner.lock();
        if let Some(slot) = guard.raw_slots.peek(&start_height) {
            slot.check_pin(raw_id)?;
            let reader = Arc::clone(&slot.reader);
            guard.raw_slots.promote(&start_height);
            return Ok(RawMissAcquisition::Hit(reader));
        }
        if let Some(existing) = guard.raw_inflight.get(&start_height) {
            if existing.pin != *raw_id {
                drop(guard);
                return Err(SettledSegmentsError::ChainLinkage(format!(
                    "inflight raw block segment at start_height {} does not match requested identity",
                    start_height.value()
                )));
            }
            return Ok(RawMissAcquisition::Wait(Arc::clone(existing)));
        }
        let inflight = Arc::new(RawInflightLoad::new(*raw_id, guard.generation));
        guard
            .raw_inflight
            .insert(start_height, Arc::clone(&inflight));
        drop(guard);
        Ok(RawMissAcquisition::Lead(inflight))
    }

    fn execute_raw_leader_open(
        &self,
        raw_id: &RawBlockSegmentIdentity,
        inflight: &Arc<RawInflightLoad>,
    ) -> Result<Arc<SettledRawBlockSegmentReader>, SettledSegmentsError> {
        let mut leader_guard = RawInflightLeaderGuard {
            cache: self,
            start_height: raw_id.start_height,
            inflight: Arc::clone(inflight),
            active: true,
        };
        #[cfg(test)]
        {
            self.record_test_open(SettledSegmentKind::RawBlock);
            let open_hook = self.test_hooks.on_disk_open.lock().clone();
            if let Some(hook) = open_hook {
                hook(SettledSegmentKind::RawBlock);
            }
        }
        let open_started = std::time::Instant::now();
        let loaded =
            open_raw_block_module(self, raw_id).map_err(|err| CachedOpenFailure::from_error(&err));
        let final_result = self.commit_raw_leader_outcome(raw_id, inflight, loaded);
        if let Ok(reader) = &final_result {
            self.metrics
                .for_kind(SettledSegmentKind::RawBlock)
                .record_open(reader.kernel_verified(), open_started.elapsed());
        }
        let mut state_guard = inflight.state.lock();
        *state_guard = Some(final_result.clone());
        drop(state_guard);
        inflight.ready.notify_all();
        leader_guard.active = false;
        final_result.map_err(|failure| failure.to_error())
    }

    fn commit_raw_leader_outcome(
        &self,
        raw_id: &RawBlockSegmentIdentity,
        inflight: &Arc<RawInflightLoad>,
        loaded: Result<Arc<SettledRawBlockSegmentReader>, CachedOpenFailure>,
    ) -> Result<Arc<SettledRawBlockSegmentReader>, CachedOpenFailure> {
        let mut guard = self.inner.lock();
        if guard
            .raw_inflight
            .get(&raw_id.start_height)
            .is_some_and(|existing| Arc::ptr_eq(existing, inflight))
        {
            guard.raw_inflight.remove(&raw_id.start_height);
        }
        let reader = loaded?;
        if guard.generation == inflight.generation {
            self.insert_raw_reader_into_slot(&mut guard, raw_id, Arc::clone(&reader))?;
        }
        drop(guard);
        Ok(reader)
    }

    #[allow(
        clippy::cast_precision_loss,
        reason = "Prometheus gauges use f64 and segment indexes fit within its exact integer range"
    )]
    fn insert_raw_reader_into_slot(
        &self,
        guard: &mut LruReaderState,
        raw_id: &RawBlockSegmentIdentity,
        reader: Arc<SettledRawBlockSegmentReader>,
    ) -> Result<(), CachedOpenFailure> {
        let metrics = self.metrics.for_kind(SettledSegmentKind::RawBlock);
        if let Some(existing) = guard.raw_slots.get_mut(&raw_id.start_height) {
            if existing.pin != *raw_id {
                return Err(CachedOpenFailure::ChainLinkage(format!(
                    "cached raw block segment at start_height {} changed identity concurrently",
                    raw_id.start_height.value()
                )));
            }
            let prior_bytes = existing.reader.index_heap_bytes() as f64;
            let next_bytes = reader.index_heap_bytes() as f64;
            metrics.index_heap_bytes.increment(next_bytes - prior_bytes);
            existing.reader = reader;
            return Ok(());
        }
        while guard.raw_slots.len() >= self.max_open_segments {
            let Some((_, slot)) = guard.raw_slots.pop_lru() else {
                break;
            };
            self.metrics.remove_raw_slot(&slot, true);
        }
        metrics.open_readers.increment(1.0);
        metrics
            .index_heap_bytes
            .increment(reader.index_heap_bytes() as f64);
        let _ = guard.raw_slots.put(
            raw_id.start_height,
            CachedRawSlot {
                pin: *raw_id,
                reader,
            },
        );
        Ok(())
    }

    fn insert_module_into_slot(
        &self,
        guard: &mut LruReaderState,
        start_height: BlockHeight,
        expected_pin: &CacheIdentityPin,
        reader: LoadedModuleReader,
    ) -> Result<(), CachedOpenFailure> {
        sync_resident_shielded_promotions(&mut guard.slots);
        let mut directory_dirty = matches!(reader, LoadedModuleReader::Shielded(_));
        if let Some(existing) = guard.slots.get_mut(&start_height) {
            if existing.pin != *expected_pin {
                return Err(CachedOpenFailure::ChainLinkage(format!(
                    "cached segment at start_height {} changed identity concurrently",
                    start_height.value()
                )));
            }
            existing.record_promoted_tick(self.next_resident_hit_tick());
            existing.set_module(reader, &self.metrics);
            if directory_dirty {
                publish_resident_shielded(&self.resident_shielded, &guard.slots);
            }
            return Ok(());
        }
        while guard.slots.len() >= self.max_open_segments {
            let Some((_, slot)) = guard.slots.pop_lru() else {
                break;
            };
            if slot.shielded.is_some() {
                directory_dirty = true;
            }
            self.metrics.remove_slot(&slot, true);
        }
        let mut new_slot =
            CachedSlot::empty_at(expected_pin.clone(), self.next_resident_hit_tick());
        new_slot.set_module(reader, &self.metrics);
        let _ = guard.slots.put(start_height, new_slot);
        if directory_dirty {
            publish_resident_shielded(&self.resident_shielded, &guard.slots);
        }
        Ok(())
    }

    #[cfg(test)]
    fn record_test_open(&self, kind: SettledSegmentKind) {
        use std::sync::atomic::Ordering;
        match kind {
            SettledSegmentKind::Shielded => {
                self.test_hooks
                    .shielded_opens
                    .fetch_add(1, Ordering::AcqRel);
            }
            SettledSegmentKind::Supplement => {
                self.test_hooks
                    .supplement_opens
                    .fetch_add(1, Ordering::AcqRel);
            }
            SettledSegmentKind::RawBlock => {
                self.test_hooks
                    .raw_block_opens
                    .fetch_add(1, Ordering::AcqRel);
            }
        }
    }
}

fn open_single_module(
    cache: &SettledSegmentReaderCache,
    entry: &SettledSegmentIndexEntry,
    kind: SettledSegmentKind,
) -> Result<LoadedModuleReader, SettledSegmentsError> {
    let segments_dir = cache.root_dir.open_child_dir_existing(SEGMENTS_DIR_NAME)?;
    let require_fs_verity = cache.require_fs_verity;
    let start = entry.start_height;
    let end = entry.end_block.height;
    let file = segments_dir
        .open_child_dir_existing(kind.subdir_name())?
        .open_regular_file_nofollow(&format_segment_filename(kind, start, end)?)?;
    let constrained = cache.constrained();

    match kind {
        SettledSegmentKind::Shielded => {
            let stamp = FileStamp::of(&file);
            let mut reader = SettledShieldedSegmentReader::open_file_with_scan_policy(
                file,
                &entry.shielded_identity,
                SettledShieldedSegmentOpenOptions {
                    require_fs_verity,
                    verify_full_payload: false,
                },
                constrained,
            )?;
            reader.time_frame_checks();
            if cache.payload_vouchers.read().vouches(entry, stamp) {
                reader.admit_payloads();
            } else {
                reader.defer_payload_verification();
            }
            Ok(LoadedModuleReader::Shielded(Arc::new(reader)))
        }
        SettledSegmentKind::Supplement => {
            let sup_id = entry.supplement_identity.as_ref().ok_or_else(|| {
                SettledSegmentsError::InvalidFormat(
                    "supplement_identity missing for active supplement module".to_owned(),
                )
            })?;
            Ok(LoadedModuleReader::Supplement(Arc::new(
                SettledSupplementSegmentReader::open_file_with_scan_policy(
                    file,
                    sup_id,
                    SettledSupplementSegmentOpenOptions {
                        require_fs_verity,
                        verify_full_payload: false,
                    },
                    constrained,
                )?,
            )))
        }
        SettledSegmentKind::RawBlock => Err(SettledSegmentsError::ChainLinkage(
            "raw_block segments must be opened via get_or_open_raw_block".to_owned(),
        )),
    }
}

enum RawMissAcquisition {
    Hit(Arc<SettledRawBlockSegmentReader>),
    Wait(Arc<RawInflightLoad>),
    Lead(Arc<RawInflightLoad>),
}

struct RawInflightLeaderGuard<'a> {
    cache: &'a SettledSegmentReaderCache,
    start_height: BlockHeight,
    inflight: Arc<RawInflightLoad>,
    active: bool,
}

impl Drop for RawInflightLeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut guard = self.cache.inner.lock();
        if guard
            .raw_inflight
            .get(&self.start_height)
            .is_some_and(|existing| Arc::ptr_eq(existing, &self.inflight))
        {
            guard.raw_inflight.remove(&self.start_height);
        }
        drop(guard);

        let mut state_guard = self.inflight.state.lock();
        if state_guard.is_none() {
            *state_guard = Some(Err(CachedOpenFailure::ChainLinkage(
                "concurrent raw block segment open cancelled before completion".to_owned(),
            )));
            drop(state_guard);
            self.inflight.ready.notify_all();
        } else {
            drop(state_guard);
        }
    }
}

fn open_raw_block_module(
    cache: &SettledSegmentReaderCache,
    raw_id: &RawBlockSegmentIdentity,
) -> Result<Arc<SettledRawBlockSegmentReader>, SettledSegmentsError> {
    let segments_dir = cache.root_dir.open_child_dir_existing(SEGMENTS_DIR_NAME)?;
    let filename = format_segment_filename(
        SettledSegmentKind::RawBlock,
        raw_id.start_height,
        raw_id.end_block.height,
    )?;
    let file = segments_dir
        .open_child_dir_existing(SettledSegmentKind::RawBlock.subdir_name())?
        .open_regular_file_nofollow(&filename)?;
    let reader = SettledRawBlockSegmentReader::open_file_with_scan_policy(
        file,
        raw_id,
        SettledRawBlockSegmentOpenOptions {
            require_fs_verity: cache.require_fs_verity,
            verify_full_payload: false,
        },
        cache.constrained(),
    )?;
    Ok(Arc::new(reader))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use tempfile::{NamedTempFile, TempDir};
    use zinder_canonical_facts::{
        CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
    };
    use zinder_core::{BlockHash, BlockId, CompactBlock, CompactChainMetadata, Network};

    use super::*;
    use crate::{
        CanonicalSequenceCheckpoint,
        settled_shielded_segment::{SettledShieldedSegmentWriter, ShieldedSegmentIdentity},
    };

    type TestOutcome = Result<(), Box<dyn std::error::Error + Send + Sync>>;

    fn block_hash(height: u32) -> BlockHash {
        let mut bytes = [0_u8; 32];
        bytes[0..4].copy_from_slice(&height.to_be_bytes());
        bytes[31] = 0x5a;
        BlockHash::from_bytes(bytes)
    }

    fn build_shielded_entry(
        dir: &Path,
        start: u32,
    ) -> Result<
        (SettledSegmentIndexEntry, Arc<SettledShieldedSegmentReader>),
        Box<dyn std::error::Error + Send + Sync>,
    > {
        let start_height = BlockHeight::new(start);
        let end_block = BlockId::new(start_height, block_hash(start));
        let path = dir.join(format!("seg-{start}.zshrng"));
        let staged = NamedTempFile::new_in(dir)?;
        let span = ShieldedSegmentIdentity {
            network: Network::ZcashRegtest,
            artifact_schema_version: 1,
            start_height,
            end_block,
            sha256: [0_u8; 32],
            index_sha256: [0_u8; 32],
            fs_verity_sha256: None,
        };
        let mut writer = SettledShieldedSegmentWriter::create(&path, staged, span)?;
        let meta = CompactChainMetadata {
            sapling_commitment_tree_size: 1,
            orchard_commitment_tree_size: 1,
            ironwood_commitment_tree_size: 0,
        };
        let prev = if start == 0 {
            BlockHash::from_bytes([0_u8; 32])
        } else {
            block_hash(start - 1)
        };
        let compact = CompactBlock::empty(end_block, prev, 1_700_000_000 + start, meta);
        writer.push(&compact, 64)?;
        let identity = writer.finish()?;
        let reader = Arc::new(SettledShieldedSegmentReader::open_file(
            std::fs::File::open(&path)?,
            &identity,
            SettledShieldedSegmentOpenOptions {
                require_fs_verity: false,
                verify_full_payload: false,
            },
        )?);
        let digest = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::V1,
            u64::from(start),
            [u8::try_from(start % 251).unwrap_or(1); 32],
        );
        let checkpoint = CanonicalSequenceCheckpoint::from_admitted_parts(
            end_block,
            u64::from(start),
            digest,
            64,
        );
        let entry = SettledSegmentIndexEntry {
            start_height,
            end_block,
            end_sequence_checkpoint: checkpoint,
            shielded_identity: identity,
            supplement_identity: None,
            has_supplement: false,
        };
        Ok((entry, reader))
    }

    #[test]
    fn resident_shielded_lookup_is_lock_free_and_tracks_bounds_eviction_and_clear() -> TestOutcome {
        let dir = TempDir::new()?;
        let cache = SettledSegmentReaderCache::new(dir.path(), 2, false)?;
        let (entry_1, reader_1) = build_shielded_entry(dir.path(), 1)?;
        let (entry_2, reader_2) = build_shielded_entry(dir.path(), 2)?;
        let (entry_3, reader_3) = build_shielded_entry(dir.path(), 3)?;

        cache.insert_verified_readers(&entry_1, Arc::clone(&reader_1), None)?;
        cache.insert_verified_readers(&entry_2, Arc::clone(&reader_2), None)?;

        // Hold the LRU mutex on this same thread: a mutex acquisition inside
        // get_resident_shielded would deadlock immediately.
        let inner_guard = cache.inner.lock();
        let hit_1 = cache.get_resident_shielded(&entry_1);
        let hit_2 = cache.get_resident_shielded(&entry_2);
        assert!(hit_1.is_some_and(|found| Arc::ptr_eq(&found, &reader_1)));
        assert!(hit_2.is_some_and(|found| Arc::ptr_eq(&found, &reader_2)));

        let mut wrong_pin = entry_1.clone();
        wrong_pin.has_supplement = true;
        assert!(cache.get_resident_shielded(&wrong_pin).is_none());
        drop(inner_guard);

        // Inserting a third entry evicts the oldest slot (entry_1) from both
        // the LRU map and the lock-free snapshot.
        cache.insert_verified_readers(&entry_3, Arc::clone(&reader_3), None)?;
        assert_eq!(cache.len(), 2);
        assert!(cache.get_resident_shielded(&entry_1).is_none());
        assert!(cache.get_resident_shielded(&entry_2).is_some());
        assert!(cache.get_resident_shielded(&entry_3).is_some());

        // Explicit evict and clear remove entries from the snapshot immediately.
        assert!(cache.evict(entry_2.start_height));
        assert!(cache.get_resident_shielded(&entry_2).is_none());
        assert!(cache.get_resident_shielded(&entry_3).is_some());

        cache.clear();
        assert!(cache.is_empty());
        assert!(cache.get_resident_shielded(&entry_3).is_none());
        Ok(())
    }

    #[test]
    fn resident_shielded_hit_preserves_mru_recency_on_eviction() -> TestOutcome {
        let dir = TempDir::new()?;
        let cache = SettledSegmentReaderCache::new(dir.path(), 2, false)?;
        let (entry_a, reader_a) = build_shielded_entry(dir.path(), 1)?;
        let (entry_b, reader_b) = build_shielded_entry(dir.path(), 2)?;
        let (entry_c, reader_c) = build_shielded_entry(dir.path(), 3)?;

        cache.insert_verified_readers(&entry_a, Arc::clone(&reader_a), None)?;
        cache.insert_verified_readers(&entry_b, Arc::clone(&reader_b), None)?;

        let hit_a = cache.get_resident_shielded(&entry_a);
        assert!(hit_a.is_some_and(|found| Arc::ptr_eq(&found, &reader_a)));

        cache.insert_verified_readers(&entry_c, Arc::clone(&reader_c), None)?;
        assert_eq!(cache.len(), 2);
        assert!(cache.get_resident_shielded(&entry_b).is_none());
        assert!(cache.get_resident_shielded(&entry_a).is_some());
        assert!(cache.get_resident_shielded(&entry_c).is_some());
        Ok(())
    }

    #[test]
    fn resident_shielded_lookup_is_safe_under_concurrent_insert_evict_and_clear() -> TestOutcome {
        let dir = TempDir::new()?;
        let cache = Arc::new(SettledSegmentReaderCache::new(dir.path(), 2, false)?);
        let mut fixtures = Vec::new();
        for height in 1..=4_u32 {
            fixtures.push(build_shielded_entry(dir.path(), height)?);
        }
        let fixtures = Arc::new(fixtures);
        let stop = Arc::new(AtomicBool::new(false));

        let mut readers = Vec::new();
        for _ in 0..4 {
            let cache = Arc::clone(&cache);
            let fixtures = Arc::clone(&fixtures);
            let stop = Arc::clone(&stop);
            readers.push(std::thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    for (entry, expected_reader) in fixtures.iter() {
                        if let Some(found) = cache.get_resident_shielded(entry) {
                            assert!(Arc::ptr_eq(&found, expected_reader));
                        }
                    }
                }
            }));
        }

        for round in 0..64_usize {
            let (entry, reader) = &fixtures[round % fixtures.len()];
            cache.insert_verified_readers(entry, Arc::clone(reader), None)?;
            assert!(cache.len() <= 2);
            if round % 5 == 0 {
                let _ = cache.evict(entry.start_height);
            }
            if round % 13 == 0 {
                cache.clear();
            }
        }
        stop.store(true, Ordering::Release);
        for handle in readers {
            if let Err(payload) = handle.join() {
                std::panic::resume_unwind(payload);
            }
        }
        assert!(cache.len() <= 2);
        Ok(())
    }
}
