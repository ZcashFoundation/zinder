//! Shared single-process primary publication and bounded snapshot reads for
//! `RocksDbCanonicalStore`.
//!
//! When single-process `zinder serve` runs ingest and readers inside one OS
//! process, the canonical writer owns the single `RocksDbCanonicalStore` and
//! publishes immutable [`CanonicalPublishedEpoch`] values through an
//! [`ArcSwap`] and [`watch::Sender`] without opening any `RocksDB` secondaries.
//! Readers execute each storage call against a short-lived
//! [`BoundedReadSnapshot`] verified by a lock-free epoch generation seqlock.

use std::{
    collections::VecDeque,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use arc_swap::ArcSwap;
use parking_lot::RwLock;
use rust_rocksdb::Snapshot;
use tokio::sync::watch;
use zinder_canonical_facts::{
    BlockSpentOutputValues, BlockSpentOutputsWithinBudget, CanonicalBlockFacts,
};
use zinder_core::{
    BlockBlobArtifact, BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight,
    BlockHeightRange, BlockId, CanonicalHistoryBounds, ChainEpoch, ChainEpochId, CompactBlock,
    DisplacedBlock, DisplacedBlockArchiveCoverage, FinalNoteCommitmentRoot, Network,
    NetworkUpgradeActivations, ShieldedProtocol, SubtreeRootArtifact, SubtreeRootRange,
    TransactionBlobArtifact, TransactionId, TransactionLocation,
};
use zinder_proto::compat::lightwalletd::EncodedBlock;

use crate::{
    BlockHashLookup, BoundedReadSnapshot, BoundedRocksDbOpen, ChainEventEnvelope,
    ChainEventHistoryRequest, ChainEventStreamFamily, ChainEventStreamResume,
    ChainEventsResumePoint, CompactBlockSpliceSelection, EventStreamStartPosition,
    RawBlobRetention, ReadSnapshotTracker, settled_raw_block_segment::RawBlockSegmentIdentity,
};

use super::{
    CanonicalActivationSchedule, CanonicalEventFence, CanonicalEventHistoryRequest,
    CanonicalReorgPolicy, CanonicalRetainedEvent, CanonicalSequenceCheckpoint,
    CanonicalStoreBuildPlan, CanonicalStoreError, CanonicalStoreReadyEvidence, CanonicalStoredSet,
    DensifiedTreeStateStride, DisplacedBlockCursor, DisplacedBlockSummaryPage,
    DisplacedFinalRootPage, DisplacedRootCursor, EncodedCompactBlockRange,
    EncodedCompactBlockRangeRequest, HeightOrder, LocatedTransactionBlob, RocksDbCanonicalStore,
    ServedTreeState, SpentOutputResolver, SpentOutputRun, TreeStateCheckpointRowVerification,
    TreeStateCheckpointSelection, TreeStateCheckpointVerification, TreeStateLookup,
    TreeStateReplay, TreeStateReplayOutcome, TreeStateStride, TreeStateStrideScan,
    TreeStateVerificationError,
    event_lifecycle::canonical_event_retention_floor_from_db,
    live_commit::event_fence_from_ready,
    live_tail_cache::{LiveTailCacheBounds, LiveTailShieldedCache},
    reader::CanonicalServingRead,
    settled_segments::{
        cache::SettledSegmentReaderCache,
        layout::SettledSegmentIndexEntry,
        store_access::{SegmentStoreContext, find_sealed_segment_in_slice},
    },
};

/// Immutable metadata snapshot of one writer-published canonical epoch.
#[derive(Clone, Debug)]
pub struct CanonicalPublishedEpoch {
    /// Visible chain epoch decoded at publication time.
    pub chain_epoch: ChainEpoch,
    /// Exact event fence matching `chain_epoch`.
    pub event_fence: CanonicalEventFence,
    /// Persisted READY evidence matching `event_fence`.
    pub ready_evidence: CanonicalStoreReadyEvidence,
    /// Contiguous sealed settled segments visible at this epoch.
    pub(crate) sealed_segments: Arc<[SettledSegmentIndexEntry]>,
    /// Contiguous sealed raw-block segments visible at this epoch.
    pub(crate) sealed_raw_block_segments: Arc<[RawBlockSegmentIdentity]>,
    /// Last block of each sealed settled segment in ascending height order.
    pub sealed_segment_ends: Arc<[BlockId]>,
    /// Writer-admitted network-upgrade schedule revision.
    pub activation_schedule: Option<CanonicalActivationSchedule>,
    /// Effective canonical replacement depth.
    pub reorg_policy: CanonicalReorgPolicy,
    /// Oldest retained canonical event sequence at publication time.
    pub oldest_retained_event_sequence: u64,
    /// Even seqlock generation matching this committed epoch.
    pub epoch_gen: u64,
    /// Reorg generation matching this committed epoch; advances only on
    /// suffix replacement or pruning invalidation, never on ordinary appends.
    pub reorg_gen: u64,
    /// Monotonic timestamp when this epoch was published in-process.
    pub published_at: Instant,
}

impl CanonicalPublishedEpoch {
    /// Returns the last sealed block at or below `height`.
    #[must_use]
    pub fn sealed_tip_at_or_below(&self, height: BlockHeight) -> Option<BlockId> {
        let index = self
            .sealed_segment_ends
            .partition_point(|end| end.height <= height);
        index
            .checked_sub(1)
            .and_then(|pos| self.sealed_segment_ends.get(pos).copied())
    }
}

/// Default retention window for older canonical epoch handles across ordinary
/// tip appends. Matches the minimum `epoch_pin_retention_seconds` policy.
pub(crate) const DEFAULT_CANONICAL_EPOCH_PIN_RETENTION: Duration = Duration::from_secs(60);

/// Default upper bound on retained older canonical epoch metadata entries.
pub(crate) const DEFAULT_MAX_RETAINED_CANONICAL_EPOCHS: usize = 64;

/// Maximum bounded retries when an ordinary append races with snapshot acquisition.
const MAX_SNAPSHOT_ACQUIRE_ATTEMPTS: usize = 8;

/// Retained superseded canonical epoch paired with the instant it was replaced.
struct RetainedCanonicalEpoch {
    epoch: Arc<CanonicalPublishedEpoch>,
    superseded_at: Instant,
}

/// Active published epoch paired with the single generation-scoped
/// [`LiveTailShieldedCache`] (strictly one `24 MiB` cap under ADR-0005).
pub(super) struct PublishedPrimaryState {
    epoch: Arc<CanonicalPublishedEpoch>,
    live_tail: Arc<LiveTailShieldedCache>,
}

/// Shared publication state updated by the single canonical writer.
#[derive(Clone)]
pub struct CanonicalPrimaryPublication {
    current: Arc<ArcSwap<PublishedPrimaryState>>,
    retained: Arc<RwLock<VecDeque<RetainedCanonicalEpoch>>>,
    notify: Arc<watch::Sender<u64>>,
    epoch_gen: Arc<AtomicU64>,
    reorg_gen: Arc<AtomicU64>,
    oldest_retained_event_sequence: Arc<AtomicU64>,
    poisoned: Arc<AtomicBool>,
    snapshots: Arc<ReadSnapshotTracker>,
    epoch_retention: Duration,
    max_retained_epochs: usize,
}

impl CanonicalPrimaryPublication {
    pub(super) fn with_retention(
        initial: CanonicalPublishedEpoch,
        snapshots: Arc<ReadSnapshotTracker>,
        epoch_retention: Duration,
        max_retained_epochs: usize,
    ) -> Self {
        let initial_gen = initial.epoch_gen;
        let initial_reorg_gen = initial.reorg_gen;
        let initial_event_floor = initial.oldest_retained_event_sequence;
        let live_tail = Arc::new(LiveTailShieldedCache::new(LiveTailCacheBounds::from_ready(
            &initial.ready_evidence,
            &initial.sealed_segments,
        )));
        let (notify, _) = watch::channel(initial_gen);
        Self {
            current: Arc::new(ArcSwap::from_pointee(PublishedPrimaryState {
                epoch: Arc::new(initial),
                live_tail,
            })),
            retained: Arc::new(RwLock::new(VecDeque::new())),
            notify: Arc::new(notify),
            epoch_gen: Arc::new(AtomicU64::new(initial_gen)),
            reorg_gen: Arc::new(AtomicU64::new(initial_reorg_gen)),
            oldest_retained_event_sequence: Arc::new(AtomicU64::new(initial_event_floor)),
            poisoned: Arc::new(AtomicBool::new(false)),
            snapshots,
            epoch_retention,
            max_retained_epochs,
        }
    }

    /// Monotonically advances the observed event retention floor after physical
    /// pruning writes a new `RETENTION_FLOOR_KEY`.
    pub(super) fn advance_oldest_retained_event_sequence(&self, floor: u64) {
        self.oldest_retained_event_sequence
            .fetch_max(floor, Ordering::AcqRel);
    }

    /// Returns whether an unfinished write poisoned this publication.
    #[must_use]
    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    /// Marks the start of an atomic primary write so concurrent snapshot
    /// acquisitions detect the transition without holding a lock across I/O.
    pub(super) fn begin_epoch_write(&self) -> Result<EpochWriteGuard, CanonicalStoreError> {
        if self.is_poisoned() {
            return Err(CanonicalStoreError::ReaderInvalidated {
                reason: "canonical primary publication is poisoned after an incomplete write"
                    .to_owned(),
            });
        }
        let prev = self.epoch_gen.load(Ordering::Acquire);
        if (prev & 1) == 1 {
            self.poisoned.store(true, Ordering::Release);
            return Err(CanonicalStoreError::ReaderInvalidated {
                reason: "canonical primary write seqlock is already odd".to_owned(),
            });
        }
        let odd = prev.wrapping_add(1);
        self.epoch_gen
            .compare_exchange(prev, odd, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| CanonicalStoreError::ReaderInvalidated {
                reason: "canonical primary write seqlock contention or incomplete write".to_owned(),
            })?;
        Ok(EpochWriteGuard {
            epoch_gen: Arc::clone(&self.epoch_gen),
            poisoned: Arc::clone(&self.poisoned),
            finished: false,
        })
    }

    /// Publishes an ordinary append `next`, retaining only the superseded
    /// epoch metadata in the bounded ring while carrying settled live-tail
    /// frames into the single active [`LiveTailShieldedCache`].
    pub(super) fn finish_epoch_append(
        &self,
        mut guard: EpochWriteGuard,
        mut next: CanonicalPublishedEpoch,
    ) {
        let now = Instant::now();
        let previous = self.current.load_full();
        let current_reorg_gen = self.reorg_gen.load(Ordering::Acquire);
        let next_gen = self.epoch_gen.load(Ordering::Acquire).wrapping_add(1);
        debug_assert_eq!(
            next_gen & 1,
            0,
            "canonical epoch commit seqlock must be even"
        );
        next.epoch_gen = next_gen;
        next.reorg_gen = current_reorg_gen;
        next.published_at = now;
        let next_bounds =
            LiveTailCacheBounds::from_ready(&next.ready_evidence, &next.sealed_segments);
        // Unlike secondary catch-up, the in-process primary writer routes every
        // suffix replacement through `finish_epoch_reorg`, so an ordinary append
        // never replaces any block at or below `previous.visible_tip`. `follow_shared`
        // still drops heights newly covered by `next_bounds.sealed`.
        let keep_through = previous.epoch.ready_evidence.visible_tip.height;
        let next_live_tail = Arc::new(previous.live_tail.follow_shared(next_bounds, keep_through));
        self.advance_oldest_retained_event_sequence(next.oldest_retained_event_sequence);
        if self.max_retained_epochs > 0 && !self.epoch_retention.is_zero() {
            let mut ring = self.retained.write();
            prune_retained_canonical_epochs(
                &mut ring,
                current_reorg_gen,
                now,
                self.epoch_retention,
            );
            ring.push_back(RetainedCanonicalEpoch {
                epoch: Arc::clone(&previous.epoch),
                superseded_at: now,
            });
            while ring.len() > self.max_retained_epochs {
                ring.pop_front();
            }
            drop(ring);
        }
        self.current.store(Arc::new(PublishedPrimaryState {
            epoch: Arc::new(next),
            live_tail: next_live_tail,
        }));
        self.epoch_gen.store(next_gen, Ordering::Release);
        guard.finished = true;
        self.notify.send_replace(next_gen);
    }

    /// Publishes a reorg replacement `next`, advancing `reorg_gen`, clearing
    /// all pre-reorg retained epochs, and replacing the live-tail cache with
    /// an empty cache so displaced pinned reads fail closed.
    pub(super) fn finish_epoch_reorg(
        &self,
        mut guard: EpochWriteGuard,
        mut next: CanonicalPublishedEpoch,
    ) {
        let next_reorg_gen = self
            .reorg_gen
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1);
        self.retained.write().clear();
        let next_gen = self.epoch_gen.load(Ordering::Acquire).wrapping_add(1);
        debug_assert_eq!(
            next_gen & 1,
            0,
            "canonical epoch commit seqlock must be even"
        );
        next.epoch_gen = next_gen;
        next.reorg_gen = next_reorg_gen;
        next.published_at = Instant::now();
        let next_live_tail = Arc::new(LiveTailShieldedCache::new(LiveTailCacheBounds::from_ready(
            &next.ready_evidence,
            &next.sealed_segments,
        )));
        self.advance_oldest_retained_event_sequence(next.oldest_retained_event_sequence);
        self.current.store(Arc::new(PublishedPrimaryState {
            epoch: Arc::new(next),
            live_tail: next_live_tail,
        }));
        self.epoch_gen.store(next_gen, Ordering::Release);
        guard.finished = true;
        self.notify.send_replace(next_gen);
    }

    /// Returns the number of currently retained older epochs.
    #[must_use]
    pub fn retained_epoch_count(&self) -> usize {
        self.retained.read().len()
    }

    /// Unified retention and identity check used by `snapshot_at`,
    /// `with_bounded_snapshot`, and resident range reads.
    ///
    /// Current epochs never expire. Superseded epochs must still reside in the
    /// retained ring (so ring eviction invalidates existing handles) and have
    /// been superseded within `epoch_retention`.
    fn validate_epoch_for_read(
        &self,
        epoch: &Arc<CanonicalPublishedEpoch>,
    ) -> Result<(), CanonicalStoreError> {
        if self.is_poisoned() {
            return Err(CanonicalStoreError::ReaderInvalidated {
                reason: "canonical primary publication is poisoned after an incomplete write"
                    .to_owned(),
            });
        }
        let current_reorg = self.reorg_gen.load(Ordering::Acquire);
        if epoch.reorg_gen != current_reorg {
            return Err(CanonicalStoreError::ReaderInvalidated {
                reason: "canonical primary epoch displaced by reorg".to_owned(),
            });
        }
        let current = self.current.load_full();
        if Arc::ptr_eq(&current.epoch, epoch) {
            return Ok(());
        }
        let now = Instant::now();
        let retained = {
            let mut ring = self.retained.write();
            prune_retained_canonical_epochs(&mut ring, current_reorg, now, self.epoch_retention);
            ring.iter().rev().any(|entry| {
                Arc::ptr_eq(&entry.epoch, epoch)
                    && entry.epoch.reorg_gen == current_reorg
                    && now.saturating_duration_since(entry.superseded_at) <= self.epoch_retention
            })
        };
        if retained {
            Ok(())
        } else {
            Err(CanonicalStoreError::ReaderInvalidated {
                reason:
                    "canonical primary epoch exceeded retention window, was evicted, or belongs to another store"
                        .to_owned(),
            })
        }
    }

    /// Resolves `epoch_id` from the current epoch or the bounded retained ring
    /// if it has not been displaced by a reorg or expired past `epoch_retention`.
    #[must_use]
    pub fn epoch_by_id(&self, epoch_id: ChainEpochId) -> Option<Arc<CanonicalPublishedEpoch>> {
        if self.is_poisoned() {
            return None;
        }
        let now = Instant::now();
        let current_reorg = self.reorg_gen.load(Ordering::Acquire);
        let current = self.current.load_full();
        if current.epoch.chain_epoch.id == epoch_id {
            return Some(Arc::clone(&current.epoch));
        }
        let mut ring = self.retained.write();
        prune_retained_canonical_epochs(&mut ring, current_reorg, now, self.epoch_retention);
        ring.iter()
            .rev()
            .find(|entry| {
                entry.epoch.chain_epoch.id == epoch_id
                    && entry.epoch.reorg_gen == current_reorg
                    && now.saturating_duration_since(entry.superseded_at) <= self.epoch_retention
            })
            .map(|entry| Arc::clone(&entry.epoch))
    }

    /// Returns the currently published epoch without waiting or locking.
    #[must_use]
    pub fn current(&self) -> Arc<CanonicalPublishedEpoch> {
        Arc::clone(&self.current.load_full().epoch)
    }

    /// Returns the currently published epoch paired with its active live-tail
    /// cache without waiting or locking.
    #[must_use]
    pub(super) fn current_state(&self) -> Arc<PublishedPrimaryState> {
        self.current.load_full()
    }

    /// Subscribes to monotonic epoch publication notifications.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.notify.subscribe()
    }

    /// Returns the shared bounded read-snapshot tracker.
    #[must_use]
    pub const fn snapshot_tracker(&self) -> &Arc<ReadSnapshotTracker> {
        &self.snapshots
    }
}

fn prune_retained_canonical_epochs(
    ring: &mut VecDeque<RetainedCanonicalEpoch>,
    current_reorg: u64,
    now: Instant,
    epoch_retention: Duration,
) {
    while ring.front().is_some_and(|entry| {
        entry.epoch.reorg_gen != current_reorg
            || now.saturating_duration_since(entry.superseded_at) > epoch_retention
    }) {
        ring.pop_front();
    }
}

/// Guard ensuring the seqlock stays odd and the publication becomes poisoned
/// if a commit fails or panics before publishing the replacement epoch.
pub(super) struct EpochWriteGuard {
    epoch_gen: Arc<AtomicU64>,
    poisoned: Arc<AtomicBool>,
    finished: bool,
}

impl Drop for EpochWriteGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.poisoned.store(true, Ordering::Release);
            let _ = self.epoch_gen.load(Ordering::Acquire);
        }
    }
}

/// Cloneable handle granting direct in-process read access to the single
/// primary `RocksDbCanonicalStore` with zero secondary instances.
#[derive(Clone)]
pub struct CanonicalPrimaryShare {
    bounded_open: Arc<BoundedRocksDbOpen>,
    segment_cache: Arc<SettledSegmentReaderCache>,
    build_plan: CanonicalStoreBuildPlan,
    stored_set: CanonicalStoredSet,
    cursor_auth_key: [u8; 32],
    history_predecessor_digest: [u8; 32],
    publication: CanonicalPrimaryPublication,
}

impl CanonicalPrimaryShare {
    pub(super) fn from_store(
        store: &RocksDbCanonicalStore,
        publication: CanonicalPrimaryPublication,
    ) -> Self {
        Self {
            bounded_open: Arc::clone(&store.bounded_open),
            segment_cache: Arc::clone(&store.segment_cache),
            build_plan: store.build_plan.clone(),
            stored_set: store.stored_set,
            cursor_auth_key: store.cursor_auth_key,
            history_predecessor_digest: store.history_predecessor_digest_value(),
            publication,
        }
    }

    /// Returns the currently published epoch snapshot handle.
    #[must_use]
    pub fn current_snapshot(&self) -> RocksDbCanonicalPrimarySnapshot {
        let epoch = self.publication.current();
        RocksDbCanonicalPrimarySnapshot {
            share: self.clone(),
            epoch,
        }
    }

    /// Returns a snapshot handle bound to `epoch_id` if current or retained
    /// within the retention window.
    #[must_use]
    pub fn snapshot_for_epoch_id(
        &self,
        epoch_id: ChainEpochId,
    ) -> Option<RocksDbCanonicalPrimarySnapshot> {
        let epoch = self.publication.epoch_by_id(epoch_id)?;
        self.snapshot_at(epoch)
    }

    /// Returns a snapshot handle bound to the exact `epoch` metadata if it
    /// belongs to this publication and remains current or retained.
    #[must_use]
    pub fn snapshot_at(
        &self,
        epoch: Arc<CanonicalPublishedEpoch>,
    ) -> Option<RocksDbCanonicalPrimarySnapshot> {
        self.publication.validate_epoch_for_read(&epoch).ok()?;
        Some(RocksDbCanonicalPrimarySnapshot {
            share: self.clone(),
            epoch,
        })
    }

    /// Returns the shared publication channel.
    #[must_use]
    pub const fn publication(&self) -> &CanonicalPrimaryPublication {
        &self.publication
    }

    /// Subscribes to monotonic epoch publication notifications.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.publication.subscribe()
    }

    /// Returns the currently published epoch metadata.
    #[must_use]
    pub fn current_epoch(&self) -> Arc<CanonicalPublishedEpoch> {
        self.publication.current()
    }

    /// Returns the shared bounded read-snapshot tracker.
    #[must_use]
    pub const fn snapshot_tracker(&self) -> &Arc<ReadSnapshotTracker> {
        self.publication.snapshot_tracker()
    }

    /// Returns a handle to the shared block cache backing this primary canonical store.
    #[must_use]
    pub fn block_cache(&self) -> crate::SharedBlockCache {
        crate::SharedBlockCache::from_cache(self.bounded_open.block_cache.clone())
    }

    /// Returns the admitted network.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.build_plan.network()
    }

    /// Returns the admitted raw-blob retention policy.
    #[must_use]
    pub const fn raw_blob_retention(&self) -> RawBlobRetention {
        self.build_plan.raw_blob_retention()
    }

    /// Returns the durable retained history bounds.
    #[must_use]
    pub const fn history_bounds(&self) -> CanonicalHistoryBounds {
        self.build_plan.history_bounds()
    }

    /// Returns the history predecessor digest.
    #[must_use]
    pub const fn history_predecessor_digest(&self) -> [u8; 32] {
        self.history_predecessor_digest
    }

    /// Returns the cursor authentication key.
    #[must_use]
    pub(crate) const fn cursor_auth_key(&self) -> [u8; 32] {
        self.cursor_auth_key
    }

    /// Returns the shared bounded `RocksDB` open handle.
    #[must_use]
    pub(crate) const fn bounded_open(&self) -> &Arc<BoundedRocksDbOpen> {
        &self.bounded_open
    }

    /// Returns the admitted stored set.
    #[must_use]
    pub const fn stored_set(&self) -> CanonicalStoredSet {
        self.stored_set
    }

    /// Returns whether this store retains ZIP 221 light-client proofs.
    #[must_use]
    pub fn light_client_proofs(&self) -> bool {
        self.stored_set.light_client_proofs()
    }
}

/// Immutable epoch-bound reader handle backed directly by the single canonical
/// primary `RocksDB` instance and bounded short-lived snapshots.
#[derive(Clone)]
pub struct RocksDbCanonicalPrimarySnapshot {
    share: CanonicalPrimaryShare,
    epoch: Arc<CanonicalPublishedEpoch>,
}

/// Borrowed view binding a [`CanonicalPrimaryShare`], its captured logical
/// epoch, and the physical storage state matching the acquired `RocksDB`
/// snapshot to one active [`BoundedReadSnapshot`].
pub(super) struct SnapshotBoundCanonicalRead<'a> {
    share: &'a CanonicalPrimaryShare,
    logical_epoch: &'a CanonicalPublishedEpoch,
    storage_state: Arc<PublishedPrimaryState>,
    snapshot: &'a BoundedReadSnapshot<'a, 'a>,
}

impl SnapshotBoundCanonicalRead<'_> {
    pub(super) const fn reorg_policy_blocks(&self) -> u32 {
        self.logical_epoch.reorg_policy.reorg_window_blocks()
    }

    pub(super) fn archive_db_ref(&self) -> &rust_rocksdb::DB {
        &self.share.bounded_open.db
    }
}

impl CanonicalServingRead for SnapshotBoundCanonicalRead<'_> {
    fn serving_open(&self) -> &BoundedRocksDbOpen {
        &self.share.bounded_open
    }

    fn serving_context(&self) -> SegmentStoreContext<'_> {
        SegmentStoreContext {
            db: &self.share.bounded_open.db,
            segment_cache: Some(&self.share.segment_cache),
            sealed_segments: Some(&self.storage_state.epoch.sealed_segments),
            sealed_raw_block_segments: Some(&self.storage_state.epoch.sealed_raw_block_segments),
            snapshot: Some(self.snapshot),
        }
    }

    fn serving_live_tail_cache(&self) -> Option<&LiveTailShieldedCache> {
        Some(self.storage_state.live_tail.as_ref())
    }

    fn serving_stored_set(&self) -> CanonicalStoredSet {
        self.share.stored_set
    }

    fn serving_network(&self) -> Network {
        self.share.build_plan.network()
    }

    fn serving_build_plan(&self) -> &CanonicalStoreBuildPlan {
        &self.share.build_plan
    }

    fn serving_ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        self.logical_epoch.ready_evidence
    }

    fn serving_first_subtree_root_index(&self, protocol: ShieldedProtocol) -> u32 {
        self.share.stored_set.first_subtree_root_index(protocol)
    }

    fn serving_admits_activations_through(
        &self,
        activations: &NetworkUpgradeActivations,
        height: BlockHeight,
    ) -> bool {
        super::activation_schedule::admits_activation_table_through(
            &self.share.build_plan,
            self.logical_epoch.activation_schedule.as_ref(),
            activations,
            height,
        )
    }

    fn serving_snapshot(&self) -> Option<&Snapshot<'_>> {
        Some(self.snapshot.snapshot())
    }

    fn serving_visible_tip_limit(&self) -> Option<BlockHeight> {
        Some(self.logical_epoch.ready_evidence.visible_tip.height)
    }

    fn serving_visible_event_sequence_limit(&self) -> Option<u64> {
        Some(self.logical_epoch.ready_evidence.visible_event_sequence)
    }
}

/// Snapshot-free view for resident inline compact-block range reads and
/// immutable sealed-segment unary compact-block reads.
///
/// Must only be used for read paths satisfied entirely from immutable
/// `sealed_segments` files and the active [`LiveTailShieldedCache`] without
/// touching `RocksDB` column families.
struct ResidentPrimaryCanonicalRead<'a> {
    share: &'a CanonicalPrimaryShare,
    logical_epoch: &'a CanonicalPublishedEpoch,
    storage_state: &'a PublishedPrimaryState,
}

impl CanonicalServingRead for ResidentPrimaryCanonicalRead<'_> {
    fn serving_open(&self) -> &BoundedRocksDbOpen {
        &self.share.bounded_open
    }

    fn serving_context(&self) -> SegmentStoreContext<'_> {
        SegmentStoreContext {
            db: &self.share.bounded_open.db,
            segment_cache: Some(&self.share.segment_cache),
            sealed_segments: Some(&self.storage_state.epoch.sealed_segments),
            sealed_raw_block_segments: Some(&self.storage_state.epoch.sealed_raw_block_segments),
            snapshot: None,
        }
    }

    fn serving_live_tail_cache(&self) -> Option<&LiveTailShieldedCache> {
        Some(self.storage_state.live_tail.as_ref())
    }

    fn serving_stored_set(&self) -> CanonicalStoredSet {
        self.share.stored_set
    }

    fn serving_network(&self) -> Network {
        self.share.build_plan.network()
    }

    fn serving_build_plan(&self) -> &CanonicalStoreBuildPlan {
        &self.share.build_plan
    }

    fn serving_ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        self.logical_epoch.ready_evidence
    }

    fn serving_first_subtree_root_index(&self, protocol: ShieldedProtocol) -> u32 {
        self.share.stored_set.first_subtree_root_index(protocol)
    }

    fn serving_admits_activations_through(
        &self,
        activations: &NetworkUpgradeActivations,
        height: BlockHeight,
    ) -> bool {
        super::activation_schedule::admits_activation_table_through(
            &self.share.build_plan,
            self.logical_epoch.activation_schedule.as_ref(),
            activations,
            height,
        )
    }

    fn serving_visible_tip_limit(&self) -> Option<BlockHeight> {
        Some(self.logical_epoch.ready_evidence.visible_tip.height)
    }

    fn serving_visible_event_sequence_limit(&self) -> Option<u64> {
        Some(self.logical_epoch.ready_evidence.visible_event_sequence)
    }
}

impl RocksDbCanonicalPrimarySnapshot {
    /// Returns the captured published epoch metadata.
    #[must_use]
    pub const fn epoch(&self) -> &Arc<CanonicalPublishedEpoch> {
        &self.epoch
    }

    /// Returns the shared primary handle.
    #[must_use]
    pub const fn share(&self) -> &CanonicalPrimaryShare {
        &self.share
    }

    /// Returns the admitted network.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.share.network()
    }

    /// Returns the admitted raw-blob retention policy.
    #[must_use]
    pub const fn raw_blob_retention(&self) -> RawBlobRetention {
        self.share.raw_blob_retention()
    }

    /// Returns the effective canonical replacement depth at this epoch.
    #[must_use]
    pub fn reorg_policy(&self) -> CanonicalReorgPolicy {
        self.epoch.reorg_policy
    }

    /// Returns the durable retained history bounds.
    #[must_use]
    pub const fn history_bounds(&self) -> CanonicalHistoryBounds {
        self.share.history_bounds()
    }

    /// Returns the history predecessor digest.
    #[must_use]
    pub const fn history_predecessor_digest(&self) -> [u8; 32] {
        self.share.history_predecessor_digest()
    }

    /// Returns the writer-admitted activation schedule at this epoch.
    #[must_use]
    pub fn network_upgrade_schedule(&self) -> Option<&CanonicalActivationSchedule> {
        self.epoch.activation_schedule.as_ref()
    }

    /// Returns the event fence captured by this epoch.
    #[must_use]
    pub fn event_fence(&self) -> CanonicalEventFence {
        self.epoch.event_fence
    }

    /// Returns the chain epoch captured by this epoch.
    #[must_use]
    pub fn chain_epoch(&self) -> ChainEpoch {
        self.epoch.chain_epoch
    }

    /// Returns the last sealed segment end at or below `height`.
    #[must_use]
    pub fn sealed_tip_at_or_below(&self, height: BlockHeight) -> Option<BlockId> {
        self.epoch.sealed_tip_at_or_below(height)
    }

    /// Returns the oldest retained event sequence visible to this snapshot,
    /// accounting for any subsequent physical event pruning.
    #[must_use]
    pub fn oldest_retained_event_sequence(&self) -> u64 {
        self.epoch.oldest_retained_event_sequence.max(
            self.share
                .publication
                .oldest_retained_event_sequence
                .load(Ordering::Acquire),
        )
    }

    /// Returns the stream token authenticator.
    #[must_use]
    pub fn stream_token_authenticator(&self) -> crate::StreamTokenAuthenticator {
        crate::StreamTokenAuthenticator::new(self.share.cursor_auth_key())
    }

    /// Returns whether this store retains ZIP 221 light-client proofs.
    #[must_use]
    pub fn light_client_proofs(&self) -> bool {
        self.share.light_client_proofs()
    }

    /// Returns the admitted READY evidence captured by this epoch.
    #[must_use]
    pub fn ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        self.epoch.ready_evidence
    }

    /// Acquires a bounded `RocksDB` snapshot paired with the exact published
    /// `storage_state` matching that snapshot's physical layout, retrying a
    /// bounded number of times when an ordinary append races with acquisition.
    fn acquire_snapshot_and_storage_state(
        &self,
    ) -> Result<(BoundedReadSnapshot<'_, '_>, Arc<PublishedPrimaryState>), CanonicalStoreError>
    {
        for _ in 0..MAX_SNAPSHOT_ACQUIRE_ATTEMPTS {
            self.share
                .publication
                .validate_epoch_for_read(&self.epoch)?;
            let gen_before = self.share.publication.epoch_gen.load(Ordering::Acquire);
            let reorg_before = self.share.publication.reorg_gen.load(Ordering::Acquire);
            if self.share.publication.is_poisoned() {
                return Err(CanonicalStoreError::ReaderInvalidated {
                    reason: "canonical primary publication is poisoned after an incomplete write"
                        .to_owned(),
                });
            }
            if reorg_before != self.epoch.reorg_gen {
                return Err(CanonicalStoreError::ReaderInvalidated {
                    reason: "canonical primary epoch displaced by reorg".to_owned(),
                });
            }
            if (gen_before & 1) == 1 {
                std::thread::yield_now();
                continue;
            }
            let snapshot = self
                .share
                .publication
                .snapshots
                .acquire(&self.share.bounded_open().db);
            let storage_state = self.share.publication.current_state();
            let gen_after = self.share.publication.epoch_gen.load(Ordering::Acquire);
            let reorg_after = self.share.publication.reorg_gen.load(Ordering::Acquire);
            if self.share.publication.is_poisoned() {
                drop(snapshot);
                return Err(CanonicalStoreError::ReaderInvalidated {
                    reason: "canonical primary publication is poisoned after an incomplete write"
                        .to_owned(),
                });
            }
            if reorg_after != self.epoch.reorg_gen {
                drop(snapshot);
                return Err(CanonicalStoreError::ReaderInvalidated {
                    reason: "canonical primary reorg raced with snapshot acquisition".to_owned(),
                });
            }
            if gen_before == gen_after && storage_state.epoch.epoch_gen == gen_after {
                return Ok((snapshot, storage_state));
            }
            drop(snapshot);
            std::thread::yield_now();
        }
        Err(CanonicalStoreError::ReaderInvalidated {
            reason: "canonical primary write repeatedly raced with snapshot acquisition".to_owned(),
        })
    }

    /// Executes `operation` against a short-lived `RocksDB` snapshot verified
    /// to remain valid for this handle's epoch across ordinary appends while
    /// failing closed on reorgs, unfinished writes, or retention expiry.
    pub(super) fn with_bounded_snapshot<Output>(
        &self,
        operation: impl FnOnce(&SnapshotBoundCanonicalRead<'_>) -> Result<Output, CanonicalStoreError>,
    ) -> Result<Output, CanonicalStoreError> {
        let (snapshot, storage_state) = self.acquire_snapshot_and_storage_state()?;
        let view = SnapshotBoundCanonicalRead {
            share: &self.share,
            logical_epoch: &self.epoch,
            storage_state,
            snapshot: &snapshot,
        };
        let outcome = operation(&view);
        if let Err(elapsed) = snapshot.check_alive() {
            return Err(CanonicalStoreError::SnapshotExpired {
                max_lifetime: self.share.publication.snapshots.max_lifetime(),
                elapsed,
            });
        }
        outcome
    }

    /// Reads an immutable canonical epoch retained by this store.
    pub fn chain_epoch_at(
        &self,
        epoch_id: ChainEpochId,
    ) -> Result<ChainEpoch, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.chain_epoch_at(epoch_id))
    }

    /// Reads one canonical block header by height.
    pub fn block_header_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockHeaderArtifact>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.block_header_at(height))
    }

    /// Reads canonical block headers for `heights` in request order.
    pub fn block_headers_at(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockHeaderArtifact>>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.block_headers_at(heights))
    }

    /// Reads a typed header and its consensus bytes.
    pub fn consensus_header_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<(BlockHeaderArtifact, Vec<u8>)>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.consensus_header_at(height))
    }

    /// Assembles a ZIP 221 history proof for `plan`.
    pub fn history_proof(
        &self,
        plan: &crate::light_client_proofs::HistoryProofPlan,
    ) -> Result<Option<zinder_core::history::HistoryProof>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.history_proof(plan))
    }

    /// Reads ordered history leaves for one witness page.
    pub fn history_leaves(
        &self,
        range: BlockHeightRange,
    ) -> Result<Option<Vec<Vec<u8>>>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.history_leaves(range))
    }

    /// Resolves a block hash through the canonical best-chain index.
    pub fn block_hash_lookup(
        &self,
        block_hash: BlockHash,
    ) -> Result<BlockHashLookup, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.block_hash_lookup(block_hash))
    }

    /// Reads one block's compact artifact by height.
    pub fn compact_block_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CompactBlock>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.compact_block_at(height))
    }

    /// Reads one block's compact artifact by hash.
    pub fn compact_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<CompactBlock>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            let BlockHashLookup::Resolved(block_id) = view.block_hash_lookup(block_hash)? else {
                return Ok(None);
            };
            view.compact_block_at(block_id.height)
        })
    }

    /// Reads one pre-encoded compact block by height.
    ///
    /// Serves heights covered by immutable sealed segments without acquiring a
    /// `RocksDB` snapshot, falling back to a bounded snapshot for live-tail
    /// heights or while a writer commit is in progress.
    pub fn encoded_compact_block_at(
        &self,
        height: BlockHeight,
        selection: CompactBlockSpliceSelection,
    ) -> Result<Option<EncodedBlock>, CanonicalStoreError> {
        self.share
            .publication
            .validate_epoch_for_read(&self.epoch)?;
        if height > self.epoch.ready_evidence.visible_tip.height {
            return Ok(None);
        }
        let gen_before = self.share.publication.epoch_gen.load(Ordering::Acquire);
        let reorg_before = self.share.publication.reorg_gen.load(Ordering::Acquire);
        if reorg_before != self.epoch.reorg_gen {
            return Err(CanonicalStoreError::ReaderInvalidated {
                reason: "canonical primary epoch displaced by reorg".to_owned(),
            });
        }
        if (gen_before & 1) == 0 {
            let storage_state = self.share.publication.current_state();
            if storage_state.epoch.reorg_gen != self.epoch.reorg_gen {
                return Err(CanonicalStoreError::ReaderInvalidated {
                    reason: "canonical primary epoch displaced by reorg".to_owned(),
                });
            }
            if (self.share.publication.epoch_gen.load(Ordering::Acquire) & 1) == 0
                && find_sealed_segment_in_slice(&storage_state.epoch.sealed_segments, height)
                    .is_some()
            {
                let view = ResidentPrimaryCanonicalRead {
                    share: &self.share,
                    logical_epoch: &self.epoch,
                    storage_state: &storage_state,
                };
                let outcome = super::encoded_compact_range::encoded_compact_block_at(
                    &view, height, selection,
                );
                if self.share.publication.is_poisoned()
                    || self.share.publication.reorg_gen.load(Ordering::Acquire)
                        != self.epoch.reorg_gen
                {
                    return Err(CanonicalStoreError::ReaderInvalidated {
                        reason: "canonical primary reorg or poison raced with settled block read"
                            .to_owned(),
                    });
                }
                return outcome;
            }
        }
        self.with_bounded_snapshot(|view| view.encoded_compact_block_at(height, selection))
    }

    /// Reads one pre-encoded compact block by hash.
    pub fn encoded_compact_block_by_hash(
        &self,
        block_hash: BlockHash,
        selection: CompactBlockSpliceSelection,
    ) -> Result<Option<EncodedBlock>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            let BlockHashLookup::Resolved(block_id) = view.block_hash_lookup(block_hash)? else {
                return Ok(None);
            };
            view.encoded_compact_block_at(block_id.height, selection)
        })
    }

    /// Reads a bounded pre-encoded compact block range.
    pub fn encoded_compact_block_range_up_to(
        &self,
        request: EncodedCompactBlockRangeRequest,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<EncodedCompactBlockRange>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.encoded_compact_block_range_up_to(request, cancel))
    }

    /// Attempts a non-blocking resident read of an encoded compact block range
    /// directly from immutable sealed-segment readers and the active
    /// live-tail shielded cache without acquiring a `RocksDB` snapshot.
    #[must_use]
    pub fn try_read_encoded_compact_block_range_without_waiting(
        &self,
        request: EncodedCompactBlockRangeRequest,
    ) -> Option<Result<EncodedCompactBlockRange, CanonicalStoreError>> {
        if let Err(error) = self.share.publication.validate_epoch_for_read(&self.epoch) {
            return Some(Err(error));
        }
        let gen_before = self.share.publication.epoch_gen.load(Ordering::Acquire);
        let reorg_before = self.share.publication.reorg_gen.load(Ordering::Acquire);
        if reorg_before != self.epoch.reorg_gen {
            return Some(Err(CanonicalStoreError::ReaderInvalidated {
                reason: "canonical primary epoch displaced by reorg".to_owned(),
            }));
        }
        if (gen_before & 1) == 1 {
            return None;
        }
        let storage_state = self.share.publication.current_state();
        if storage_state.epoch.reorg_gen != self.epoch.reorg_gen {
            return Some(Err(CanonicalStoreError::ReaderInvalidated {
                reason: "canonical primary epoch displaced by reorg".to_owned(),
            }));
        }
        if (self.share.publication.epoch_gen.load(Ordering::Acquire) & 1) == 1 {
            return None;
        }
        let view = ResidentPrimaryCanonicalRead {
            share: &self.share,
            logical_epoch: &self.epoch,
            storage_state: &storage_state,
        };
        let outcome =
            super::encoded_compact_range::try_read_encoded_compact_block_range_without_waiting(
                &view, request,
            )?;
        if self.share.publication.is_poisoned()
            || self.share.publication.reorg_gen.load(Ordering::Acquire) != self.epoch.reorg_gen
        {
            return Some(Err(CanonicalStoreError::ReaderInvalidated {
                reason: "canonical primary reorg or poison raced with resident range read"
                    .to_owned(),
            }));
        }
        Some(outcome)
    }

    /// Reads compact blocks in one height range.
    pub fn compact_blocks_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<CompactBlock>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.compact_blocks_in_range(range))
    }

    /// Reads compact blocks in one height range up to a byte budget.
    pub fn compact_blocks_in_range_up_to(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlock>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            view.compact_blocks_in_range_up_to(range, order, max_bytes)
        })
    }

    /// Reads one raw block artifact by height.
    pub fn block_blob_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockBlobArtifact>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.block_blob_at(height))
    }

    /// Reads raw blocks in one height range.
    pub fn block_blobs_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<Option<BlockBlobArtifact>>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.block_blobs_in_range(range))
    }

    /// Reads a transaction location by id.
    pub fn transaction_location(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<TransactionLocation>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.transaction_location(transaction_id))
    }

    /// Reads a transaction location or proves absence within retained history.
    pub fn transaction_location_or_proven_absence(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<TransactionLocation>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            view.transaction_location_or_proven_absence(transaction_id)
        })
    }

    /// Reads transaction locations for `transaction_ids`.
    pub fn transaction_locations(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.transaction_locations(transaction_ids))
    }

    /// Reads a transaction blob by location.
    pub fn transaction_blob(
        &self,
        location: TransactionLocation,
    ) -> Result<Option<TransactionBlobArtifact>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.transaction_blob(location))
    }

    /// Reads a transaction location and optional raw blob.
    pub fn transaction_location_and_blob(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<LocatedTransactionBlob>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.transaction_location_and_blob(transaction_id))
    }

    /// Reads transaction locations and optional raw blobs for `transaction_ids`.
    pub fn transaction_locations_and_blobs(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<LocatedTransactionBlob>>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.transaction_locations_and_blobs(transaction_ids))
    }

    /// Reads a transaction location and blob or proves absence.
    pub fn transaction_location_and_blob_or_proven_absence(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<LocatedTransactionBlob>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            view.transaction_location_and_blob_or_proven_absence(transaction_id)
        })
    }

    /// Reads a stored tree-state checkpoint or lookup outcome.
    pub fn tree_state_lookup(
        &self,
        height: BlockHeight,
        activations: &NetworkUpgradeActivations,
    ) -> Result<Option<TreeStateLookup>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.tree_state_lookup(height, activations))
    }

    /// Reads a stored tree-state checkpoint or lookup outcome until cancelled.
    pub fn tree_state_lookup_until_cancelled(
        &self,
        height: BlockHeight,
        activations: &NetworkUpgradeActivations,
        cancelled: impl Fn() -> bool,
    ) -> Result<Option<TreeStateLookup>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            view.tree_state_lookup_until_cancelled(height, activations, &cancelled)
        })
    }

    /// Reads a served tree state at `height`.
    pub fn stored_tree_state_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.stored_tree_state_at(height))
    }

    /// Reads the newest tree-state checkpoint stored at or below `height`.
    pub fn tree_state_checkpoint_at_or_before(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.tree_state_checkpoint_at_or_before(height))
    }

    /// Reads stored final note commitment roots for `range`.
    pub fn stored_final_note_commitment_roots_in_range(
        &self,
        range: BlockHeightRange,
        activations: &NetworkUpgradeActivations,
    ) -> Result<Vec<Option<BlockFinalNoteCommitmentRoots>>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            view.stored_final_note_commitment_roots_in_range(range, activations)
        })
    }

    /// Replays tree state forward from a checkpoint.
    pub fn replay_tree_state(
        &self,
        replay: &TreeStateReplay,
        activations: &NetworkUpgradeActivations,
    ) -> Result<Option<TreeStateReplayOutcome>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.replay_tree_state(replay, activations))
    }

    /// Replays tree state until cancelled.
    pub fn replay_tree_state_until_cancelled(
        &self,
        replay: &TreeStateReplay,
        activations: &NetworkUpgradeActivations,
        cancelled: impl Fn() -> bool,
    ) -> Result<Option<TreeStateReplayOutcome>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            view.replay_tree_state_until_cancelled(replay, activations, &cancelled)
        })
    }

    /// Reads one subtree-root range.
    pub fn subtree_roots(
        &self,
        range: SubtreeRootRange,
    ) -> Result<Vec<SubtreeRootArtifact>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.subtree_roots(range))
    }

    /// Reads canonical event history for a bounded request.
    pub fn canonical_event_history(
        &self,
        request: CanonicalEventHistoryRequest<'_>,
    ) -> Result<Vec<CanonicalRetainedEvent>, CanonicalStoreError> {
        let current_event_sequence = self.epoch.ready_evidence.visible_event_sequence;
        self.with_bounded_snapshot(|view| {
            let read_options = view
                .serving_read_options(super::settled_segments::store_access::cached_read_options());
            let _floor =
                super::event_lifecycle::canonical_event_retention_floor_for_logical_epoch_opt(
                    &self.share.bounded_open.db,
                    &read_options,
                    current_event_sequence,
                )?;
            super::event_lifecycle::canonical_event_history_from_db_opt_with_snapshot(
                &self.share.bounded_open.db,
                &read_options,
                view.serving_context().snapshot,
                current_event_sequence,
                request,
            )
        })
    }

    /// Reads one retained canonical event by sequence.
    pub fn retained_event(
        &self,
        sequence: u64,
    ) -> Result<CanonicalRetainedEvent, CanonicalStoreError> {
        if sequence > self.epoch.ready_evidence.visible_event_sequence {
            return Err(CanonicalStoreError::CanonicalEventRecordMalformed {
                event_sequence: sequence,
                reason: "event sequence is ahead of this snapshot's visible epoch",
            });
        }
        self.with_bounded_snapshot(|view| {
            let read_options = view.serving_read_options(
                super::settled_segments::store_access::cached_read_options(),
            );
            let floor =
                super::event_lifecycle::canonical_event_retention_floor_for_logical_epoch_opt(
                    &self.share.bounded_open.db,
                    &read_options,
                    self.epoch.ready_evidence.visible_event_sequence,
                )?;
            if sequence < floor {
                return Err(CanonicalStoreError::ReaderInvalidated {
                    reason: format!(
                        "canonical event pruning advanced floor to {floor} past requested event {sequence}"
                    ),
                });
            }
            super::event_lifecycle::read_retained_event_from_db_opt(
                &self.share.bounded_open.db,
                &read_options,
                sequence,
            )
        })
    }

    /// Projects retained canonical transitions into authenticated wallet events
    /// bound to this snapshot's logical epoch.
    pub fn wallet_chain_event_history(
        &self,
        request: ChainEventHistoryRequest<'_>,
    ) -> Result<Vec<ChainEventEnvelope>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            super::wallet_events::wallet_chain_event_history(
                view,
                self.share.cursor_auth_key,
                request,
            )
        })
    }

    /// Reads this snapshot's admitted epoch together with the cursor that
    /// resumes `family`'s stream immediately after it.
    pub fn wallet_chain_event_resume_point(
        &self,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventsResumePoint, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            super::wallet_events::wallet_chain_event_resume_point(
                view,
                self.share.cursor_auth_key,
                family,
            )
        })
    }

    /// Resolves and authenticates one wallet subscription start position
    /// against this snapshot's logical epoch.
    pub fn resolve_wallet_chain_event_stream_start(
        &self,
        start: &EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            super::wallet_events::resolve_wallet_chain_event_stream_start(
                view,
                self.share.cursor_auth_key,
                start,
                requested_family,
            )
        })
    }

    /// Reads the canonical event retention floor.
    pub fn canonical_event_retention_floor(&self) -> Result<u64, CanonicalStoreError> {
        let current_event_sequence = self.epoch.ready_evidence.visible_event_sequence;
        self.with_bounded_snapshot(|view| {
            let read_options = view
                .serving_read_options(super::settled_segments::store_access::cached_read_options());
            super::event_lifecycle::canonical_event_retention_floor_for_logical_epoch_opt(
                &self.share.bounded_open.db,
                &read_options,
                current_event_sequence,
            )
        })
    }

    /// Reads displaced block archive coverage.
    pub fn displaced_block_archive_coverage(
        &self,
    ) -> Result<Option<DisplacedBlockArchiveCoverage>, CanonicalStoreError> {
        #[expect(
            clippy::redundant_closure_for_method_calls,
            reason = "closure preserves higher-ranked lifetime inference across the snapshot borrow"
        )]
        self.with_bounded_snapshot(|view| view.displaced_block_archive_coverage())
    }

    /// Returns the persisted number of archived displaced blocks.
    pub fn displaced_block_count(&self) -> Result<u64, CanonicalStoreError> {
        #[expect(
            clippy::redundant_closure_for_method_calls,
            reason = "closure preserves higher-ranked lifetime inference across the snapshot borrow"
        )]
        self.with_bounded_snapshot(|view| view.displaced_block_count())
    }

    /// Reads one displaced block summary page.
    pub fn displaced_block_summary_page(
        &self,
        after: Option<&DisplacedBlockCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedBlockSummaryPage, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.displaced_block_summary_page(after, limit))
    }

    /// Reads one displaced final-root page.
    pub fn search_displaced_final_note_commitment_roots_page(
        &self,
        root: FinalNoteCommitmentRoot,
        after: Option<&DisplacedRootCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedFinalRootPage, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            view.search_displaced_final_note_commitment_roots_page(root, after, limit)
        })
    }

    /// Reads one displaced block by hash.
    pub fn displaced_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<DisplacedBlock>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.displaced_block_by_hash(block_hash))
    }

    /// Reads recorded spent-output values for `heights`.
    pub fn block_spent_output_values_at_heights(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockSpentOutputValues>>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.block_spent_output_values_at_heights(heights))
    }

    /// Reads recorded spent-output values within a byte budget.
    pub fn block_spent_outputs_within_budget(
        &self,
        height: BlockHeight,
        max_bytes: u64,
    ) -> Result<Option<BlockSpentOutputsWithinBudget>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| view.block_spent_outputs_within_budget(height, max_bytes))
    }

    /// Reads one replay facts block directly from the primary store snapshot.
    pub fn block_replay_facts_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CanonicalBlockFacts>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            super::block_replay::read_replay_facts_at_with_cache(
                view.serving_context(),
                &self.epoch.ready_evidence,
                height,
            )
        })
    }

    /// Reads and validates canonical replay rows for `range` inside one bounded
    /// snapshot so an in-process wallet projector can apply or reconcile
    /// transitions without opening a canonical secondary.
    pub fn collect_canonical_replay_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<zinder_canonical_facts::ValidatedCanonicalBlockReplay>, CanonicalStoreError>
    {
        self.with_bounded_snapshot(|view| {
            let scan = super::block_replay::CanonicalReplayRangeScan::new_with_snapshot(
                view.serving_context(),
                &self.epoch.ready_evidence,
                range,
                view.serving_snapshot(),
            )?;
            scan.collect()
        })
    }

    /// Returns the authenticated sequence checkpoint through settled `height`
    /// inside one bounded snapshot.
    pub fn settled_prefix_checkpoint(
        &self,
        height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            super::settled_prefix::settled_prefix_checkpoint(
                view.serving_context(),
                &self.epoch.sealed_segments,
                &self.epoch.ready_evidence,
                height,
            )
        })
    }

    /// Returns whether the settled stride ending at `end` holds the
    /// checkpoints `selection` asks for, using cache-bypassing snapshot reads.
    pub fn tree_state_stride_satisfied(
        &self,
        end: BlockHeight,
        selection: TreeStateCheckpointSelection,
    ) -> Result<bool, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            super::tree_state_densification::stride_ending_at_satisfied(view, end, selection)
        })
    }

    /// Scans settled strides from `from` until `read_budget` checkpoint-row or
    /// compact-block reads are spent or the first unsettled stride is reached,
    /// using cache-bypassing snapshot reads.
    pub fn scan_tree_state_strides(
        &self,
        from: BlockHeight,
        selection: TreeStateCheckpointSelection,
        read_budget: NonZeroU32,
    ) -> Result<TreeStateStrideScan, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            super::tree_state_densification::scan_tree_state_strides(
                view,
                from,
                selection,
                read_budget,
            )
        })
    }

    /// Returns the lowest settled stride at or above `from` whose stored
    /// checkpoints do not yet satisfy `selection`, using cache-bypassing
    /// snapshot reads.
    pub fn next_tree_state_stride(
        &self,
        from: BlockHeight,
        selection: TreeStateCheckpointSelection,
    ) -> Result<Option<TreeStateStride>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            super::tree_state_densification::next_tree_state_stride(view, from, selection)
        })
    }

    /// Replays `stride` against a bounded snapshot and returns the checkpoint
    /// rows `selection` adds.
    ///
    /// Checkpoint scans use `set_fill_cache(false)`, while replay blocks use
    /// the shared primary serving read options.
    pub fn densify_tree_state_stride(
        &self,
        stride: TreeStateStride,
        selection: TreeStateCheckpointSelection,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<DensifiedTreeStateStride, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            super::tree_state_densification::densify_tree_state_stride(
                view,
                stride,
                selection,
                network_upgrade_activations,
            )
        })
    }

    /// Returns the highest spent-output height recorded in this snapshot,
    /// clamped to the snapshot's visible tip.
    pub fn spent_output_recorded_through(
        &self,
    ) -> Result<Option<BlockHeight>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| super::spent_outputs::read_recorded_through(view))
    }

    /// Returns the next unrecorded spent-output run range within this
    /// snapshot's visible chain, or `None` when every visible block is recorded.
    pub fn next_spent_output_unrecorded_range(
        &self,
    ) -> Result<Option<BlockHeightRange>, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| super::spent_outputs::next_unrecorded_range(view))
    }

    /// Resolves spent outputs for `range` inside one bounded snapshot using
    /// the primary store's serving read options (not a separate uncached
    /// secondary).
    pub fn resolve_spent_output_run(
        &self,
        resolver: &mut SpentOutputResolver,
        range: BlockHeightRange,
    ) -> Result<SpentOutputRun, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            resolver.resolve_run(&super::spent_outputs::ServingSource(view), range)
        })
    }

    /// Verifies up to `max_rows` stored tree-state checkpoints from `from`
    /// through this snapshot's settled tip (clamped to its visible tip) with
    /// `set_verify_checksums(true)` and `set_fill_cache(false)`.
    ///
    /// Unlike a dedicated `RocksDbTreeStateVerifier` secondary that bypasses
    /// the block cache, blocks already resident in the shared primary block
    /// cache are checked semantically while uncached SST blocks recheck
    /// checksums from disk.
    pub fn verify_tree_state_checkpoints(
        &self,
        from: BlockHeight,
        max_rows: NonZeroU32,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<TreeStateCheckpointVerification, TreeStateVerificationError> {
        let interrupted = |source| TreeStateVerificationError {
            verified_rows: 0,
            next_from: from,
            source,
        };
        let (snapshot, storage_state) = self
            .acquire_snapshot_and_storage_state()
            .map_err(interrupted)?;
        let view = SnapshotBoundCanonicalRead {
            share: &self.share,
            logical_epoch: &self.epoch,
            storage_state,
            snapshot: &snapshot,
        };
        let outcome = super::tree_state_verification::verify_tree_state_checkpoints(
            &view,
            from,
            max_rows,
            network_upgrade_activations,
        );
        if let Err(elapsed) = snapshot.check_alive() {
            return Err(interrupted(CanonicalStoreError::SnapshotExpired {
                max_lifetime: self.share.publication.snapshots.max_lifetime(),
                elapsed,
            }));
        }
        outcome
    }

    /// Verifies the stored tree-state checkpoint at `height` (returning
    /// `Absent` above this snapshot's visible tip) with
    /// `set_verify_checksums(true)` and `set_fill_cache(false)`.
    ///
    /// Unlike a dedicated `RocksDbTreeStateVerifier` secondary that bypasses
    /// the block cache, blocks already resident in the shared primary block
    /// cache are checked semantically while uncached SST blocks recheck
    /// checksums from disk.
    pub fn verify_tree_state_checkpoint_at(
        &self,
        height: BlockHeight,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<TreeStateCheckpointRowVerification, CanonicalStoreError> {
        self.with_bounded_snapshot(|view| {
            super::tree_state_verification::verify_tree_state_checkpoint_at(
                view,
                height,
                network_upgrade_activations,
            )
        })
    }
}

impl RocksDbCanonicalStore {
    pub(super) fn history_predecessor_digest_value(&self) -> [u8; 32] {
        self.build_plan.history_predecessor_digest()
    }

    pub(super) fn build_published_epoch(
        &self,
        epoch_gen: u64,
    ) -> Result<CanonicalPublishedEpoch, CanonicalStoreError> {
        let chain_epoch = self.chain_epoch()?;
        let event_fence = event_fence_from_ready(&self.ready_evidence);
        let oldest_retained_event_sequence = canonical_event_retention_floor_from_db(
            &self.bounded_open.db,
            self.ready_evidence.visible_event_sequence,
        )?;
        let sealed_segment_ends: Arc<[BlockId]> = self
            .sealed_segments
            .iter()
            .map(|entry| entry.end_block)
            .collect();
        Ok(CanonicalPublishedEpoch {
            chain_epoch,
            event_fence,
            ready_evidence: self.ready_evidence,
            sealed_segments: Arc::from(self.sealed_segments.as_slice()),
            sealed_raw_block_segments: Arc::from(self.sealed_raw_block_segments.as_slice()),
            sealed_segment_ends,
            activation_schedule: self.activation_schedule.clone(),
            reorg_policy: self.reorg_policy(),
            oldest_retained_event_sequence,
            epoch_gen,
            reorg_gen: 0,
            published_at: Instant::now(),
        })
    }

    /// Enables lock-free in-process primary publication with an explicit
    /// shared snapshot tracker and retained-epoch policy.
    pub fn enable_primary_publication_with_tracker_and_retention(
        &mut self,
        tracker: Arc<ReadSnapshotTracker>,
        epoch_retention: Duration,
        max_retained_epochs: usize,
    ) -> Result<CanonicalPrimaryShare, CanonicalStoreError> {
        if let Some(existing) = self.primary_publication.clone() {
            if !Arc::ptr_eq(&existing.snapshots, &tracker)
                || existing.epoch_retention != epoch_retention
                || existing.max_retained_epochs != max_retained_epochs
            {
                return Err(CanonicalStoreError::publication(
                    "canonical primary publication already enabled with different tracker or retention policy",
                ));
            }
            return Ok(CanonicalPrimaryShare::from_store(self, existing));
        }
        let initial = self.build_published_epoch(0)?;
        let publication = CanonicalPrimaryPublication::with_retention(
            initial,
            tracker,
            epoch_retention,
            max_retained_epochs,
        );
        self.primary_publication = Some(publication.clone());
        Ok(CanonicalPrimaryShare::from_store(self, publication))
    }

    /// Enables lock-free in-process primary publication with explicit
    /// retained-epoch policy and returns the cloneable reader share backed
    /// directly by this primary `RocksDB` handle.
    pub fn enable_primary_publication_with_retention(
        &mut self,
        max_snapshot_lifetime: Duration,
        epoch_retention: Duration,
        max_retained_epochs: usize,
    ) -> Result<CanonicalPrimaryShare, CanonicalStoreError> {
        if let Some(existing) = self.primary_publication.clone() {
            if existing.snapshots.max_lifetime() != max_snapshot_lifetime
                || existing.epoch_retention != epoch_retention
                || existing.max_retained_epochs != max_retained_epochs
            {
                return Err(CanonicalStoreError::publication(
                    "canonical primary publication already enabled with different retention policy",
                ));
            }
            return Ok(CanonicalPrimaryShare::from_store(self, existing));
        }
        self.enable_primary_publication_with_tracker_and_retention(
            Arc::new(ReadSnapshotTracker::new(max_snapshot_lifetime)),
            epoch_retention,
            max_retained_epochs,
        )
    }

    /// Enables lock-free in-process primary publication and returns the
    /// cloneable reader share backed directly by this primary `RocksDB` handle.
    ///
    /// Calling this a second time with the same policy returns a clone of the
    /// existing share; calling it with a different policy fails closed.
    pub fn enable_primary_publication(
        &mut self,
        max_snapshot_lifetime: Duration,
    ) -> Result<CanonicalPrimaryShare, CanonicalStoreError> {
        self.enable_primary_publication_with_retention(
            max_snapshot_lifetime,
            DEFAULT_CANONICAL_EPOCH_PIN_RETENTION,
            DEFAULT_MAX_RETAINED_CANONICAL_EPOCHS,
        )
    }

    /// Returns the attached in-process publication handle, if enabled.
    #[must_use]
    pub const fn primary_publication(&self) -> Option<&CanonicalPrimaryPublication> {
        self.primary_publication.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use zinder_core::{
        BlockHash, BlockHeight, BlockHeightRange, BlockId, Network, TransactionId,
        UnixTimestampMillis,
    };

    use super::SnapshotBoundCanonicalRead;
    use crate::{
        BlockHashLookup, CanonicalEventHistoryRequest, CanonicalLiveAppend,
        CanonicalLiveReplacement, CanonicalReplacementBlock, CanonicalStoreError,
        EncodedCompactBlockOutput, EncodedCompactBlockRangeRequest, HeightOrder, RawBlobRetention,
        canonical_store::live_replacement_tests::{
            published_store, published_store_with_retention, replacement_block,
            replacement_block_with_retention,
        },
        canonical_store::test_network_upgrade_activations,
        settled_shielded_segment::ShieldedProjectionSelection,
        settled_supplement_segment::CompactBlockSpliceSelection,
    };

    #[test]
    fn dropped_epoch_write_guard_keeps_seqlock_odd_and_fails_readers_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let mut store = published_store(
            &dir.path().join("store"),
            100,
            BlockHeight::new(4),
            BlockHeight::new(2),
        )?;
        assert_eq!(
            store.history_predecessor_digest_value(),
            store.build_plan.history_predecessor_digest()
        );
        let share = store.enable_primary_publication(Duration::from_secs(30))?;
        let snap = share.current_snapshot();

        let floor = snap.canonical_event_retention_floor()?;
        assert_eq!(floor, 1);
        let events = snap.canonical_event_history(CanonicalEventHistoryRequest {
            from_cursor: None,
            max_events: std::num::NonZeroU32::new(8).ok_or("nonzero")?,
        })?;
        assert_ne!(events.len(), 0);
        let _ = snap.retained_event(floor)?;
        assert!(snap.block_replay_facts_at(BlockHeight::new(1))?.is_some());
        let replayed = snap.collect_canonical_replay_range(BlockHeightRange::inclusive(
            BlockHeight::new(1),
            BlockHeight::new(2),
        ))?;
        assert_eq!(replayed.len(), 2);

        let publication = store
            .primary_publication()
            .ok_or("primary publication enabled")?
            .clone();
        let guard = publication.begin_epoch_write()?;
        drop(guard);
        assert!(publication.is_poisoned());
        assert_eq!(
            publication
                .epoch_gen
                .load(std::sync::atomic::Ordering::Acquire)
                & 1,
            1,
            "unfinished write must leave seqlock odd so readers fail closed"
        );
        assert!(matches!(
            publication.begin_epoch_write(),
            Err(CanonicalStoreError::ReaderInvalidated { .. })
        ));
        let Err(err) = share
            .current_snapshot()
            .block_header_at(BlockHeight::new(1))
        else {
            return Err("odd seqlock must reject readers".into());
        };
        assert!(matches!(err, CanonicalStoreError::ReaderInvalidated { .. }));
        Ok(())
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end snapshot consistency test covers headers, compact, encoded, raw block, tx location/blob, and spent values in one scenario"
    )]
    fn snapshot_bound_primary_reads_stay_consistent_across_live_replacement()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let mut store = published_store_with_retention(
            &dir.path().join("store"),
            2,
            BlockHeight::new(4),
            BlockHeight::new(2),
            RawBlobRetention::All,
        )?;
        let activations = test_network_upgrade_activations(Network::ZcashTestnet)?;
        let old_fence = store.event_fence();
        let share = store.enable_primary_publication(Duration::from_secs(30))?;
        let epoch_before = share.current_epoch();
        let publication = store
            .primary_publication()
            .ok_or("primary publication enabled")?
            .clone();
        store
            .record_spent_outputs_through_visible_tip(&mut crate::SpentOutputResolver::default())?;
        let held_snapshot = publication.snapshots.acquire(&share.bounded_open.db);
        let state_before = std::sync::Arc::new(super::PublishedPrimaryState {
            epoch: epoch_before.clone(),
            live_tail: std::sync::Arc::new(super::LiveTailShieldedCache::new(
                super::LiveTailCacheBounds::from_ready(
                    &epoch_before.ready_evidence,
                    &epoch_before.sealed_segments,
                ),
            )),
        });
        let spent_before = SnapshotBoundCanonicalRead {
            share: &share,
            logical_epoch: &epoch_before,
            storage_state: std::sync::Arc::clone(&state_before),
            snapshot: &held_snapshot,
        }
        .block_spent_output_values_at_heights(&[BlockHeight::new(3)])?;
        assert!(spent_before[0].is_some());

        let old_hash_3 = BlockHash::from_bytes([3; 32]);
        let new_hash_3 = BlockHash::from_bytes([33; 32]);
        let old_tx_3 = TransactionId::from_bytes([103; 32]);
        let old_loc_3 = share
            .current_snapshot()
            .transaction_location(old_tx_3)?
            .ok_or("pre-replacement transaction location 3")?;
        let pre_encoded_3 = share
            .current_snapshot()
            .encoded_compact_block_at(BlockHeight::new(3), CompactBlockSpliceSelection::FULL_BLOCK)?
            .ok_or("pre-replacement encoded compact block 3")?;
        let replacement_three = replacement_block_with_retention(
            BlockHeight::new(3),
            [33; 32],
            [2; 32],
            203,
            RawBlobRetention::All,
        )?;
        let (next_store, _outcome) = store.commit_live_replacement(
            CanonicalLiveReplacement::new(
                old_fence,
                vec![CanonicalReplacementBlock::new(
                    replacement_three,
                    Vec::new(),
                )],
                UnixTimestampMillis::new(1_750_000_000_002),
            ),
            &activations,
        )?;
        store = next_store;

        let view = SnapshotBoundCanonicalRead {
            share: &share,
            logical_epoch: &epoch_before,
            storage_state: state_before,
            snapshot: &held_snapshot,
        };
        assert_eq!(
            view.block_header_at(BlockHeight::new(3))?
                .map(|header| header.block_hash),
            Some(old_hash_3)
        );
        assert_eq!(
            view.block_hash_lookup(old_hash_3)?,
            BlockHashLookup::Resolved(BlockId::new(BlockHeight::new(3), old_hash_3))
        );
        assert_eq!(
            view.block_hash_lookup(new_hash_3)?,
            BlockHashLookup::NotIndexed
        );
        assert_eq!(
            view.compact_block_at(BlockHeight::new(3))?
                .map(|block| block.block_hash()),
            Some(old_hash_3)
        );
        let encoded_3 = view
            .encoded_compact_block_at(BlockHeight::new(3), CompactBlockSpliceSelection::FULL_BLOCK)?
            .ok_or("pre-replacement encoded compact block 3")?;
        assert_eq!(encoded_3, pre_encoded_3);
        assert!(
            view.block_blob_at(BlockHeight::new(3))?
                .is_some_and(|blob| blob.block_hash == old_hash_3)
        );
        assert_eq!(view.transaction_location(old_tx_3)?, Some(old_loc_3));
        assert_eq!(
            view.transaction_blob(old_loc_3)?
                .map(|blob| blob.raw_transaction_bytes),
            Some(vec![103])
        );
        let spent_values = view.block_spent_output_values_at_heights(&[BlockHeight::new(3)])?;
        assert_eq!(spent_values.len(), 1);
        assert_eq!(spent_values, spent_before);
        drop(held_snapshot);

        // Once the snapshot ends, the displaced pre-reorg epoch fails closed.
        assert!(share.snapshot_at(epoch_before).is_none());

        // The current epoch observes the replacement block.
        assert_eq!(
            share
                .current_snapshot()
                .block_header_at(BlockHeight::new(3))?
                .map(|header| header.block_hash),
            Some(new_hash_3)
        );
        drop(store);
        Ok(())
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end retained-epoch test covers append survival, reorg invalidation, and TTL expiry"
    )]
    fn retained_canonical_epoch_survives_append_and_rejects_reorg_or_expiry()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let mut store = published_store(
            &dir.path().join("store"),
            100,
            BlockHeight::new(4),
            BlockHeight::new(2),
        )?;
        let activations = test_network_upgrade_activations(Network::ZcashTestnet)?;
        let share = store.enable_primary_publication_with_retention(
            Duration::from_secs(30),
            Duration::from_secs(60),
            64,
        )?;
        let epoch_1 = share.current_epoch();
        let fence_1 = store.event_fence();
        let block_5 = replacement_block(BlockHeight::new(5), [5; 32], [4; 32], 105)?;
        let (store, fence_2) = store.commit_live_append(
            CanonicalLiveAppend::new(
                fence_1,
                block_5,
                Vec::new(),
                BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32])),
                UnixTimestampMillis::new(1_750_000_000_005),
            ),
            &activations,
        )?;
        let snap_1 = share
            .snapshot_at(epoch_1.clone())
            .ok_or("retained epoch 1 must resolve")?;
        assert_eq!(
            snap_1
                .block_header_at(BlockHeight::new(4))?
                .map(|header| header.block_hash),
            Some(BlockHash::from_bytes([4; 32]))
        );
        assert!(
            share
                .snapshot_for_epoch_id(epoch_1.chain_epoch.id)
                .is_some()
        );

        let block_5_reorg = replacement_block(BlockHeight::new(5), [55; 32], [4; 32], 205)?;
        let (_store, _outcome) = store.commit_live_replacement(
            CanonicalLiveReplacement::new(
                fence_2,
                vec![CanonicalReplacementBlock::new(block_5_reorg, Vec::new())],
                UnixTimestampMillis::new(1_750_000_000_006),
            ),
            &activations,
        )?;
        assert!(
            share
                .snapshot_for_epoch_id(epoch_1.chain_epoch.id)
                .is_none()
        );
        assert!(share.snapshot_at(epoch_1).is_none());
        let Err(reorg_err) = snap_1.block_header_at(BlockHeight::new(4)) else {
            return Err("reorg must invalidate retained canonical epoch".into());
        };
        assert!(matches!(
            reorg_err,
            CanonicalStoreError::ReaderInvalidated { .. }
        ));

        // Retention window expiry rejects older canonical epoch handles.
        let expiry_dir = tempfile::TempDir::new()?;
        let mut expiry_store = published_store(
            &expiry_dir.path().join("store"),
            100,
            BlockHeight::new(4),
            BlockHeight::new(2),
        )?;
        let expiry_share = expiry_store.enable_primary_publication_with_retention(
            Duration::from_secs(30),
            Duration::from_millis(20),
            64,
        )?;
        let old_epoch = expiry_share.current_epoch();
        let old_snap = expiry_share
            .snapshot_at(old_epoch.clone())
            .ok_or("old epoch must resolve before expiry")?;
        let fence = expiry_store.event_fence();
        let block_5_exp = replacement_block(BlockHeight::new(5), [5; 32], [4; 32], 105)?;
        let (_expiry_store, _) = expiry_store.commit_live_append(
            CanonicalLiveAppend::new(
                fence,
                block_5_exp,
                Vec::new(),
                BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32])),
                UnixTimestampMillis::new(1_750_000_000_005),
            ),
            &activations,
        )?;
        std::thread::sleep(Duration::from_millis(45));
        assert!(expiry_share.snapshot_at(old_epoch).is_none());
        let Err(expiry_err) = old_snap.block_header_at(BlockHeight::new(4)) else {
            return Err("expired retained canonical epoch must fail closed".into());
        };
        assert!(matches!(
            expiry_err,
            CanonicalStoreError::ReaderInvalidated { .. }
        ));
        Ok(())
    }

    #[test]
    fn canonical_primary_scan_returns_snapshot_expired_mid_scan()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let mut store = published_store(
            &dir.path().join("store"),
            100,
            BlockHeight::new(4),
            BlockHeight::new(2),
        )?;
        let share = store.enable_primary_publication(Duration::from_nanos(1))?;
        let snap = share.current_snapshot();

        let Err(encoded_err) = snap.encoded_compact_block_range_up_to(
            EncodedCompactBlockRangeRequest {
                range: BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(4)),
                order: HeightOrder::Ascending,
                selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
                include_transparent: false,
                include_pq_transparent: false,
                output: EncodedCompactBlockOutput::Blocks,
                max_bytes: 1024 * 1024,
                enforce_wire_fee_limit: true,
            },
            None,
        ) else {
            return Err("zero-lifetime snapshot must expire".into());
        };
        assert!(matches!(
            encoded_err,
            CanonicalStoreError::SnapshotExpired { .. }
        ));

        let Err(replay_err) = snap.collect_canonical_replay_range(BlockHeightRange::inclusive(
            BlockHeight::new(1),
            BlockHeight::new(4),
        )) else {
            return Err("zero-lifetime replay scan must expire".into());
        };
        assert!(matches!(
            replay_err,
            CanonicalStoreError::SnapshotExpired { .. }
        ));
        Ok(())
    }

    #[test]
    fn mid_scan_expiry_aborts_before_finishing_batches() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let mut store = published_store(
            &dir.path().join("store"),
            100,
            BlockHeight::new(40),
            BlockHeight::new(2),
        )?;
        let share = store.enable_primary_publication(Duration::from_millis(20))?;
        let publication = store
            .primary_publication()
            .ok_or("primary publication enabled")?
            .clone();
        let epoch = share.current_epoch();
        let state = publication.current_state();
        let snapshot = publication.snapshots.acquire(&share.bounded_open().db);
        let view = SnapshotBoundCanonicalRead {
            share: &share,
            logical_epoch: &epoch,
            storage_state: state,
            snapshot: &snapshot,
        };
        let mut visited = 0_usize;
        let result = crate::canonical_store::reader::visit_compact_block_batches_for_test(
            &view,
            BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(40)),
            1,
            |_block| {
                visited += 1;
                if visited == 2 {
                    std::thread::sleep(Duration::from_millis(35));
                }
                Ok(())
            },
        );
        assert!(matches!(
            result,
            Err(CanonicalStoreError::SnapshotExpired { .. })
        ));
        assert!(
            visited < 40,
            "in-loop check must abort before visiting all 40 blocks (visited {visited})"
        );
        Ok(())
    }

    #[test]
    fn history_predecessor_digest_matches_persisted_checkpoint()
    -> Result<(), Box<dyn std::error::Error>> {
        use sha2::{Digest as _, Sha256};

        let dir = tempfile::TempDir::new()?;
        let mut store = published_store(
            &dir.path().join("store"),
            100,
            BlockHeight::new(4),
            BlockHeight::new(2),
        )?;
        let share = store.enable_primary_publication(Duration::from_secs(30))?;
        let predecessor = store.build_plan.history_predecessor();
        let persisted_row = store
            .bounded_open
            .db
            .get_cf(
                &crate::canonical_store::publication::column_family(
                    &store.bounded_open.db,
                    crate::canonical_store::rocksdb::TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
                )?,
                crate::canonical_store::block_load::encode_block_position(
                    predecessor.block_id.height,
                ),
            )?
            .ok_or("persisted history predecessor checkpoint row must exist")?;
        let (block_time_seconds, frontiers) =
            crate::canonical_store::block_load::decode_tree_state_checkpoint(&persisted_row)?;
        let mut hasher = Sha256::new();
        hasher.update(b"zinder.canonical.history-predecessor.v1");
        hasher.update(predecessor.block_id.height.value().to_le_bytes());
        hasher.update(predecessor.block_id.hash.as_bytes());
        hasher.update(block_time_seconds.to_le_bytes());
        for (tag, protocol) in [
            (1_u8, zinder_core::ShieldedProtocol::Sapling),
            (2_u8, zinder_core::ShieldedProtocol::Orchard),
            (3_u8, zinder_core::ShieldedProtocol::Ironwood),
        ] {
            hasher.update([tag]);
            if let Some(frontier) = frontiers.get(protocol) {
                hasher.update([1]);
                hasher.update(frontier.tree_size().to_le_bytes());
                hasher.update(frontier.final_root().as_bytes());
                hasher.update(
                    u64::try_from(frontier.final_state_bytes().len())
                        .unwrap_or(u64::MAX)
                        .to_le_bytes(),
                );
                hasher.update(frontier.final_state_bytes());
            } else {
                hasher.update([0]);
            }
        }
        let independent_digest: [u8; 32] = hasher.finalize().into();
        assert_eq!(share.history_predecessor_digest(), independent_digest);
        assert_eq!(
            share.current_snapshot().history_predecessor_digest(),
            independent_digest
        );
        Ok(())
    }
}
