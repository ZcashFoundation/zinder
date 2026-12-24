//! Validated shielded wire frames retained by one canonical secondary generation.

use std::{
    collections::BTreeMap,
    ops::{ControlFlow, RangeInclusive},
};

use parking_lot::RwLock;
use zinder_core::{BlockHash, BlockHeight, BlockId};
use zinder_proto::compat::lightwalletd::EncodedBlock;

use crate::{HeightOrder, settled_shielded_segment::PoolPresenceMask};

use super::{
    CanonicalStoreError, CanonicalStoreReadyEvidence,
    encoded_compact_range::encoded_block_from_payload, live_tail::LiveTailShieldedWire,
    settled_segments::layout::SettledSegmentIndexEntry,
};

/// Maximum memory retained by one secondary generation's live-tail shielded
/// frame cache (`24 MiB`).
///
/// Under ADR-0005, this bounded per-generation budget covers `1,000+`
/// post-NU7 Mainnet `8-10 KiB` live-tail blocks, including `BTreeMap` node
/// overhead and `Bytes` bookkeeping, preventing `RocksDB` `MultiGet` fallbacks
/// during warm wallet tail scans.
const MAX_CACHE_BYTES: usize = 24 * 1024 * 1024;
// Allow for the shared allocation bookkeeping used by Bytes.
const FRAME_OVERHEAD: usize = 64;

// std's `BTreeMap` uses B = 6: a node holds at most 2 * B - 1 = 11 entries,
// and after every insertion or removal each node except the root holds at
// least B - 1 = 5.
const NODE_CAPACITY: usize = 11;
const MIN_NODE_LEN: usize = 5;
const NODE_ALIGN: usize = max_align(
    align_of::<usize>(),
    max_align(align_of::<BlockHeight>(), align_of::<CachedLiveTailBlock>()),
);
// A leaf holds a parent pointer, its index in the parent and its length (two
// `u16`s), and arrays of `NODE_CAPACITY` keys and values. Padding each field
// to the largest alignment bounds the leaf under any field order.
const LEAF_NODE_BYTES: usize = padded(size_of::<usize>())
    + padded(2 * size_of::<u16>())
    + padded(NODE_CAPACITY * size_of::<BlockHeight>())
    + padded(NODE_CAPACITY * size_of::<CachedLiveTailBlock>());
// An internal node is a leaf followed by one child pointer per edge.
const INTERNAL_EDGE_BYTES: usize = (NODE_CAPACITY + 1) * size_of::<usize>();

const fn max_align(left: usize, right: usize) -> usize {
    if left > right { left } else { right }
}

const fn padded(bytes: usize) -> usize {
    bytes.next_multiple_of(NODE_ALIGN)
}

/// Upper bound on the node memory of a map that holds `len` entries.
///
/// Each entry lives in exactly one node. The root holds at least one and
/// every other node at least `MIN_NODE_LEN`, so the map has at most
/// `(len - 1) / MIN_NODE_LEN + 1` nodes. Every node but the root is the child
/// of one internal node, an internal root has at least two children, and any
/// other internal node at least `MIN_NODE_LEN + 1`, so
/// `nodes - 1 >= 2 + (MIN_NODE_LEN + 1) * (internal - 1)`. The root stays
/// allocated after its last entry is removed, so an empty map is charged one
/// leaf. Insertion only allocates and removal only frees, so the bound for
/// the larger length covers every intermediate state.
const fn node_bytes(len: usize) -> usize {
    let nodes = len.saturating_sub(1) / MIN_NODE_LEN + 1;
    let internal = (nodes + MIN_NODE_LEN - 2) / (MIN_NODE_LEN + 1);
    nodes * LEAF_NODE_BYTES + internal * INTERNAL_EDGE_BYTES
}

// Whether `len` cached frames of `frame_bytes` leave room for one more frame
// of `charge` bytes.
const fn fits_new_frame(frame_bytes: usize, len: usize, charge: usize) -> bool {
    frame_bytes
        .saturating_add(charge)
        .saturating_add(node_bytes(len + 1))
        <= MAX_CACHE_BYTES
}

const fn frame_charge(payload_len: usize) -> usize {
    payload_len + EncodedBlock::PREFIX_LEN + FRAME_OVERHEAD
}

/// Heights one READY generation reads from the live tail, and which of them
/// no later chain event can replace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct LiveTailCacheBounds {
    /// Tip of the admitted sealed segments, whose heights never read the live tail.
    pub(super) sealed: Option<BlockHeight>,
    /// Settled tip: cached frames at or below it are immutable.
    pub(super) settled: BlockHeight,
    /// Visible tip.
    pub(super) visible: BlockHeight,
}

impl LiveTailCacheBounds {
    pub(super) fn from_ready(
        evidence: &CanonicalStoreReadyEvidence,
        sealed_segments: &[SettledSegmentIndexEntry],
    ) -> Self {
        Self {
            sealed: sealed_segments.last().map(|entry| entry.end_block.height),
            settled: evidence.sequence_checkpoint.through().height,
            visible: evidence.visible_tip.height,
        }
    }

    fn admits(&self, height: BlockHeight) -> bool {
        self.sealed.is_none_or(|sealed| height > sealed) && height <= self.visible
    }
}

pub(super) struct LiveTailShieldedCache {
    bounds: LiveTailCacheBounds,
    entries: RwLock<CacheEntries>,
}

#[derive(Default)]
struct CacheEntries {
    blocks: BTreeMap<BlockHeight, CachedLiveTailBlock>,
    frame_bytes: usize,
}

impl CacheEntries {
    fn total_bytes(&self) -> usize {
        self.frame_bytes + node_bytes(self.blocks.len())
    }

    /// Makes room for a frame at `height` by displacing the lowest frames
    /// below it, as long as they are settled. A frame above the settled tip
    /// is never displaced, so the unsettled window keeps the whole cap, as it
    /// had before settled frames were cached. Returns whether the frame now
    /// fits; when it cannot, the cache is left unchanged.
    fn displace_settled_below(
        &mut self,
        height: BlockHeight,
        charge: usize,
        settled_height: BlockHeight,
    ) -> bool {
        let mut kept_len = self.blocks.len();
        let mut kept_frame_bytes = self.frame_bytes;
        let mut displaced_count = 0;
        for (&cached, entry) in &self.blocks {
            if fits_new_frame(kept_frame_bytes, kept_len, charge) {
                break;
            }
            if cached >= height || cached > settled_height {
                return false;
            }
            kept_len -= 1;
            kept_frame_bytes -= entry.charge();
            displaced_count += 1;
        }
        if !fits_new_frame(kept_frame_bytes, kept_len, charge) {
            return false;
        }
        for _ in 0..displaced_count {
            if let Some((_, displaced)) = self.blocks.pop_first() {
                self.frame_bytes -= displaced.charge();
            }
        }
        debug_assert_eq!(self.frame_bytes, kept_frame_bytes);
        true
    }

    fn remove_through(&mut self, height: BlockHeight) {
        while let Some(lowest) = self.blocks.first_entry()
            && *lowest.key() <= height
        {
            self.frame_bytes -= lowest.remove().charge();
        }
    }

    fn remove_above(&mut self, height: BlockHeight) {
        while let Some(highest) = self.blocks.last_entry()
            && *highest.key() > height
        {
            self.frame_bytes -= highest.remove().charge();
        }
    }
}

#[derive(Clone)]
pub(super) struct CachedLiveTailBlock {
    block_id: BlockId,
    previous_block_hash: BlockHash,
    time: u32,
    pool_presence: PoolPresenceMask,
    has_unrepresentable_wire_fee: bool,
    pub(super) frame: EncodedBlock,
    pub(super) stored_row_bytes: usize,
}

impl CachedLiveTailBlock {
    fn charge(&self) -> usize {
        self.frame.as_length_prefixed().len() + FRAME_OVERHEAD
    }

    pub(super) fn wire(&self) -> LiveTailShieldedWire<'_> {
        LiveTailShieldedWire {
            block_id: self.block_id,
            previous_block_hash: self.previous_block_hash,
            time: self.time,
            shielded_payload: &self.frame.as_length_prefixed()[EncodedBlock::PREFIX_LEN..],
            pool_presence: self.pool_presence,
            has_unrepresentable_wire_fee: self.has_unrepresentable_wire_fee,
        }
    }
}

impl LiveTailShieldedCache {
    pub(super) fn new(bounds: LiveTailCacheBounds) -> Self {
        Self {
            bounds,
            entries: RwLock::default(),
        }
    }

    /// Carries frames at or below `keep_through` into a generation with
    /// `bounds`, dropping heights the new generation reads from sealed
    /// segments. The caller must know that no chain event since these frames
    /// were admitted replaced a block at or below `keep_through`.
    pub(super) fn follow(self, bounds: LiveTailCacheBounds, keep_through: BlockHeight) -> Self {
        let mut entries = self.entries.into_inner();
        if let Some(sealed) = bounds.sealed {
            entries.remove_through(sealed);
        }
        entries.remove_above(keep_through.min(bounds.visible));
        debug_assert!(entries.total_bytes() <= MAX_CACHE_BYTES);
        Self {
            bounds,
            entries: RwLock::new(entries),
        }
    }

    /// Clones admitted entries at or below `keep_through` into a fresh cache
    /// for the next published epoch without disturbing concurrent readers of
    /// `self`. `EncodedBlock` shares ref-counted `Bytes` buffers.
    pub(super) fn follow_shared(
        &self,
        bounds: LiveTailCacheBounds,
        keep_through: BlockHeight,
    ) -> Self {
        let upper = keep_through.min(bounds.visible);
        let read = self.entries.read();
        let mut blocks = BTreeMap::new();
        let mut frame_bytes = 0usize;
        for (&height, block) in &read.blocks {
            if height > upper {
                break;
            }
            if !bounds.admits(height) {
                continue;
            }
            frame_bytes += block.charge();
            blocks.insert(height, block.clone());
        }
        drop(read);
        let entries = CacheEntries {
            blocks,
            frame_bytes,
        };
        debug_assert!(entries.total_bytes() <= MAX_CACHE_BYTES);
        Self {
            bounds,
            entries: RwLock::new(entries),
        }
    }

    /// The cached heights, lowest first.
    #[cfg(test)]
    pub(super) fn cached_heights(&self) -> Vec<BlockHeight> {
        self.entries.read().blocks.keys().copied().collect()
    }

    /// Checks the frame accounting against the entries and the cap.
    #[cfg(test)]
    pub(super) fn holds_exact_accounting_within_cap(&self) -> bool {
        let entries = self.entries.read();
        let charges = entries
            .blocks
            .values()
            .map(CachedLiveTailBlock::charge)
            .sum::<usize>();
        entries.frame_bytes == charges && entries.total_bytes() <= MAX_CACHE_BYTES
    }

    pub(super) fn lookup(&self, heights: &[BlockHeight]) -> Vec<Option<CachedLiveTailBlock>> {
        let entries = self.entries.read();
        heights
            .iter()
            .map(|height| entries.blocks.get(height).cloned())
            .collect()
    }

    /// Visits a contiguous prefix of cached blocks from `unread` in `order`
    /// without allocating per-lookup vectors or cloning cache entries.
    ///
    /// Stops at the first cache miss, after `max_steps` hits, or when `visit`
    /// returns `ControlFlow::Break(())`. Returns `true` when `visit` requested
    /// stopping early.
    pub(super) fn visit_cached_prefix<E>(
        &self,
        unread: &mut RangeInclusive<u32>,
        order: HeightOrder,
        max_steps: usize,
        mut visit: impl FnMut(&CachedLiveTailBlock) -> Result<ControlFlow<()>, E>,
    ) -> Result<bool, E> {
        let entries = self.entries.read();
        let mut stopped = false;
        for _ in 0..max_steps {
            if unread.is_empty() {
                break;
            }
            let next = match order {
                HeightOrder::Ascending => *unread.start(),
                HeightOrder::Descending => *unread.end(),
            };
            let Some(entry) = entries.blocks.get(&BlockHeight::new(next)) else {
                break;
            };
            match visit(entry)? {
                ControlFlow::Continue(()) => {
                    let _ = match order {
                        HeightOrder::Ascending => unread.next(),
                        HeightOrder::Descending => unread.next_back(),
                    };
                }
                ControlFlow::Break(()) => {
                    stopped = true;
                    break;
                }
            }
        }
        drop(entries);
        Ok(stopped)
    }

    pub(super) fn admit(
        &self,
        wire: &LiveTailShieldedWire<'_>,
        stored_row_bytes: usize,
    ) -> Result<Option<CachedLiveTailBlock>, CanonicalStoreError> {
        let height = wire.block_id.height;
        if !self.bounds.admits(height) {
            return Ok(None);
        }
        let mut entries = self.entries.write();
        if let Some(entry) = entries.blocks.get(&height) {
            return Ok(Some(entry.clone()));
        }
        let charge = frame_charge(wire.shielded_payload.len());
        if !fits_new_frame(entries.frame_bytes, entries.blocks.len(), charge)
            && !entries.displace_settled_below(height, charge, self.bounds.settled)
        {
            return Ok(None);
        }
        let entry = CachedLiveTailBlock {
            block_id: wire.block_id,
            previous_block_hash: wire.previous_block_hash,
            time: wire.time,
            pool_presence: wire.pool_presence,
            has_unrepresentable_wire_fee: wire.has_unrepresentable_wire_fee,
            frame: encoded_block_from_payload(wire.shielded_payload)?,
            stored_row_bytes,
        };
        entries.blocks.insert(height, entry.clone());
        entries.frame_bytes += charge;
        debug_assert!(entries.total_bytes() <= MAX_CACHE_BYTES);
        drop(entries);
        Ok(Some(entry))
    }
}

#[cfg(test)]
mod tests {
    use std::{mem::MaybeUninit, ptr::NonNull};

    use super::*;

    fn wire(height: u32, payload: &[u8]) -> LiveTailShieldedWire<'_> {
        let hash = BlockHash::from_bytes([1; 32]);
        LiveTailShieldedWire {
            block_id: BlockId::new(BlockHeight::new(height), hash),
            previous_block_hash: hash,
            time: 1,
            shielded_payload: payload,
            pool_presence: PoolPresenceMask::EMPTY,
            has_unrepresentable_wire_fee: false,
        }
    }

    fn bounds(sealed: u32, settled: u32, visible: u32) -> LiveTailCacheBounds {
        LiveTailCacheBounds {
            sealed: Some(BlockHeight::new(sealed)),
            settled: BlockHeight::new(settled),
            visible: BlockHeight::new(visible),
        }
    }

    fn cached_heights(cache: &LiveTailShieldedCache) -> Vec<u32> {
        cache
            .entries
            .read()
            .blocks
            .keys()
            .map(|height| height.value())
            .collect()
    }

    fn assert_exact_accounting(cache: &LiveTailShieldedCache) {
        let (frame_bytes, charges, total_bytes) = {
            let entries = cache.entries.read();
            let charges = entries
                .blocks
                .values()
                .map(CachedLiveTailBlock::charge)
                .sum::<usize>();
            (entries.frame_bytes, charges, entries.total_bytes())
        };
        assert_eq!(frame_bytes, charges);
        assert!(total_bytes <= MAX_CACHE_BYTES);
    }

    fn test_failure(reason: &str) -> CanonicalStoreError {
        CanonicalStoreError::ArtifactCorrupt {
            family: crate::ArtifactFamily::CompactBlock,
            reason: reason.to_owned(),
        }
    }

    // The fields of std's `LeafNode` and `InternalNode`, laid out as the
    // compiler lays out the originals.
    #[allow(dead_code, reason = "the mirror only measures std's leaf layout")]
    struct LeafNodeMirror {
        parent: Option<NonNull<InternalNodeMirror>>,
        parent_idx: MaybeUninit<u16>,
        len: u16,
        keys: [MaybeUninit<BlockHeight>; NODE_CAPACITY],
        vals: [MaybeUninit<CachedLiveTailBlock>; NODE_CAPACITY],
    }

    #[repr(C)]
    #[allow(
        dead_code,
        reason = "the mirror only measures std's internal node layout"
    )]
    struct InternalNodeMirror {
        leaf: LeafNodeMirror,
        edges: [MaybeUninit<NonNull<LeafNodeMirror>>; NODE_CAPACITY + 1],
    }

    #[test]
    fn node_bound_covers_std_node_layouts() {
        let leaf = size_of::<LeafNodeMirror>();
        let internal = size_of::<InternalNodeMirror>();
        assert!(leaf <= LEAF_NODE_BYTES);
        assert!(internal <= LEAF_NODE_BYTES + INTERNAL_EDGE_BYTES);
        // An emptied map keeps its root leaf, and one leaf holds a full node.
        assert!(node_bytes(0) >= leaf);
        assert!(node_bytes(NODE_CAPACITY) >= leaf);
        // The first split leaves two leaves under an internal root.
        assert!(node_bytes(NODE_CAPACITY + 1) >= 2 * leaf + internal);
        // A root of one entry over two minimal leaves holds 2 * 5 + 1.
        assert!(node_bytes(2 * MIN_NODE_LEN + 1) >= 2 * leaf + internal);
        for len in 1..=100_000 {
            assert!(node_bytes(len) >= node_bytes(len - 1), "len {len}");
        }
    }

    #[test]
    fn descending_tiny_frames_stay_within_cap() -> Result<(), CanonicalStoreError> {
        const LAST_HEIGHT: u32 = 4_096;
        let cache = LiveTailShieldedCache::new(bounds(0, 0, LAST_HEIGHT));
        let payload = [0];
        for height in (1..=LAST_HEIGHT).rev() {
            assert!(
                cache
                    .admit(&wire(height, &payload), payload.len())?
                    .is_some()
            );
            let entries = cache.entries.read();
            assert_eq!(
                entries.frame_bytes,
                entries.blocks.len() * frame_charge(payload.len())
            );
            assert!(entries.total_bytes() <= MAX_CACHE_BYTES);
            drop(entries);
        }
        let heights = [
            BlockHeight::new(1),
            BlockHeight::new(LAST_HEIGHT),
            BlockHeight::new(2),
        ];
        for (entry, height) in cache.lookup(&heights).into_iter().zip(heights) {
            assert_eq!(entry.map(|entry| entry.block_id.height), Some(height));
        }
        Ok(())
    }

    #[test]
    fn admission_rejects_node_growth_that_would_exceed_the_cap() -> Result<(), CanonicalStoreError>
    {
        let cache = LiveTailShieldedCache::new(bounds(0, 0, 6));
        let tiny = [0];
        let tiny_charge = frame_charge(tiny.len());
        // Fill the cap exactly with one large and four tiny frames. A sixth
        // frame needs another node and is refused.
        assert!(node_bytes(6) > node_bytes(5));
        let large = vec![
            0;
            MAX_CACHE_BYTES
                - node_bytes(5)
                - 4 * tiny_charge
                - EncodedBlock::PREFIX_LEN
                - FRAME_OVERHEAD
        ];
        assert!(cache.admit(&wire(1, &large), large.len())?.is_some());
        for height in 2..=5 {
            assert!(cache.admit(&wire(height, &tiny), tiny.len())?.is_some());
        }
        assert_eq!(cache.entries.read().total_bytes(), MAX_CACHE_BYTES);
        assert!(cache.admit(&wire(5, &tiny), tiny.len())?.is_some());
        assert!(cache.admit(&wire(6, &tiny), tiny.len())?.is_none());

        assert_eq!(cached_heights(&cache), [1, 2, 3, 4, 5]);
        assert_eq!(cache.entries.read().total_bytes(), MAX_CACHE_BYTES);
        assert_exact_accounting(&cache);
        Ok(())
    }

    #[test]
    fn admission_charges_large_frames_and_ignores_duplicate_and_out_of_range_heights()
    -> Result<(), CanonicalStoreError> {
        let cache = LiveTailShieldedCache::new(bounds(1, 1, 4));
        let payload =
            vec![
                0;
                (MAX_CACHE_BYTES - node_bytes(2)) / 2 - EncodedBlock::PREFIX_LEN - FRAME_OVERHEAD
            ];
        for height in [1, 5] {
            assert!(
                cache
                    .admit(&wire(height, &payload), payload.len())?
                    .is_none()
            );
        }
        assert!(cache.entries.read().blocks.is_empty());
        for height in [3, 2] {
            assert!(
                cache
                    .admit(&wire(height, &payload), payload.len())?
                    .is_some()
            );
        }
        let full = cache.entries.read().total_bytes();
        assert!(full <= MAX_CACHE_BYTES);
        assert!(cache.admit(&wire(2, &payload), payload.len())?.is_some());
        // Both frames are unsettled, so nothing is displaced for a third.
        assert!(cache.admit(&wire(4, &[0]), 1)?.is_none());

        assert_eq!(cached_heights(&cache), [2, 3]);
        assert_eq!(cache.entries.read().total_bytes(), full);
        assert_exact_accounting(&cache);
        Ok(())
    }

    // Three frames of this payload fill the cap.
    fn third_of_cap() -> Vec<u8> {
        vec![0; (MAX_CACHE_BYTES - node_bytes(3)) / 3 - EncodedBlock::PREFIX_LEN - FRAME_OVERHEAD]
    }

    #[test]
    fn admissions_displace_only_lower_settled_frames() -> Result<(), CanonicalStoreError> {
        let cache = LiveTailShieldedCache::new(bounds(1, 10, 12));
        let payload = third_of_cap();
        for height in [3, 4, 5] {
            assert!(cache.admit(&wire(height, &payload), 1)?.is_some());
        }
        let full = cache.entries.read().total_bytes();
        assert!(full + frame_charge(payload.len()) > MAX_CACHE_BYTES);
        // Nothing settled lies below height 2, and height 1 is sealed.
        assert!(cache.admit(&wire(2, &payload), 1)?.is_none());
        assert!(cache.admit(&wire(1, &[0]), 1)?.is_none());
        assert_eq!(cached_heights(&cache), [3, 4, 5]);

        // An unsettled frame displaces the lowest settled frame.
        assert!(cache.admit(&wire(11, &payload), 1)?.is_some());
        assert_eq!(cached_heights(&cache), [4, 5, 11]);
        // A higher settled frame displaces a lower one.
        assert!(cache.admit(&wire(6, &payload), 1)?.is_some());
        assert_eq!(cached_heights(&cache), [5, 6, 11]);
        assert!(cache.admit(&wire(12, &payload), 1)?.is_some());
        assert!(cache.admit(&wire(7, &payload), 1)?.is_some());
        assert_eq!(cached_heights(&cache), [7, 11, 12]);
        // Unsettled frames are never displaced.
        assert!(cache.admit(&wire(8, &payload), 1)?.is_some());
        assert!(cache.admit(&wire(9, &payload), 1)?.is_some());
        assert_eq!(cached_heights(&cache), [9, 11, 12]);
        assert!(cache.admit(&wire(4, &payload), 1)?.is_none());
        assert!(
            cache
                .admit(&wire(10, &vec![0; 2 * payload.len()]), 1)?
                .is_none()
        );
        assert_eq!(cached_heights(&cache), [9, 11, 12]);
        assert_exact_accounting(&cache);
        Ok(())
    }

    #[test]
    fn displacement_keeps_the_cache_when_the_frame_cannot_fit() -> Result<(), CanonicalStoreError> {
        let cache = LiveTailShieldedCache::new(bounds(0, 2, 4));
        let payload = third_of_cap();
        for height in [1, 3, 4] {
            assert!(cache.admit(&wire(height, &payload), 1)?.is_some());
        }
        let before = cache.lookup(&[BlockHeight::new(1)]);
        let frame_bytes = cache.entries.read().frame_bytes;
        // Displacing the one settled frame below it leaves too little room.
        let oversized = vec![0; 2 * payload.len()];
        assert!(cache.admit(&wire(2, &oversized), 1)?.is_none());
        assert_eq!(cached_heights(&cache), [1, 3, 4]);
        assert_eq!(cache.entries.read().frame_bytes, frame_bytes);
        let after = cache.lookup(&[BlockHeight::new(1)]);
        let (Some(Some(before)), Some(Some(after))) = (before.first(), after.first()) else {
            return Err(test_failure("a refused admission displaced height 1"));
        };
        assert_eq!(
            before.frame.as_length_prefixed().as_ptr(),
            after.frame.as_length_prefixed().as_ptr()
        );
        Ok(())
    }

    #[test]
    fn over_cap_ascending_read_displaces_one_frame_per_admission() -> Result<(), CanonicalStoreError>
    {
        // Frames large enough that tens of them fill the cap, and the
        // smallest frames, whose node memory dominates their charge.
        for (payload_len, settled) in [(64 * 1024, 3_000), (1, 80_000)] {
            let payload = vec![0; payload_len];
            let unsettled = [settled + 1, settled + 2];
            let cache = LiveTailShieldedCache::new(bounds(0, settled, settled + 2));
            for height in unsettled {
                assert!(cache.admit(&wire(height, &payload), 1)?.is_some());
            }
            let mut filled = false;
            for height in 1..=settled {
                let len_before = cache.entries.read().blocks.len();
                assert!(
                    cache.admit(&wire(height, &payload), 1)?.is_some(),
                    "ascending frame {height} is admitted"
                );
                let entries = cache.entries.read();
                assert!(entries.total_bytes() <= MAX_CACHE_BYTES);
                // Once full, each admission displaces at most one frame.
                if entries.blocks.len() == len_before {
                    filled = true;
                } else {
                    assert_eq!(entries.blocks.len(), len_before + 1);
                    assert!(!filled, "the cache shrank and grew again at {height}");
                }
                drop(entries);
            }
            assert!(filled, "the ascending read filled the cap");
            assert_exact_accounting(&cache);
            // Only the lowest settled frames were displaced, so the cache
            // holds a contiguous settled suffix and every unsettled frame.
            let heights = cached_heights(&cache);
            let (kept_settled, kept_unsettled) = heights
                .split_at_checked(heights.len() - unsettled.len())
                .ok_or_else(|| test_failure("unsettled frames were displaced"))?;
            assert_eq!(kept_unsettled, unsettled);
            assert_eq!(kept_settled.last(), Some(&settled));
            assert!(kept_settled.windows(2).all(|pair| pair[0] + 1 == pair[1]));
        }
        Ok(())
    }

    #[test]
    fn follow_keeps_settled_frames_above_the_new_sealed_tip() -> Result<(), CanonicalStoreError> {
        let cache = LiveTailShieldedCache::new(bounds(0, 5, 8));
        let payload = [7; 32];
        for height in 1..=8 {
            assert!(
                cache
                    .admit(&wire(height, &payload), payload.len())?
                    .is_some()
            );
        }
        let before = cache.lookup(&[BlockHeight::new(3)]);
        let followed = cache.follow(bounds(2, 7, 9), BlockHeight::new(5));
        assert_eq!(cached_heights(&followed), [3, 4, 5]);
        let after = followed.lookup(&[BlockHeight::new(3)]);
        let (Some(Some(before)), Some(Some(after))) = (before.first(), after.first()) else {
            return Err(test_failure("followed cache lost height 3"));
        };
        assert_eq!(
            before.frame.as_length_prefixed().as_ptr(),
            after.frame.as_length_prefixed().as_ptr()
        );
        assert_eq!(
            followed.entries.read().frame_bytes,
            3 * frame_charge(payload.len())
        );
        assert_exact_accounting(&followed);
        // The followed generation admits the newly settled and visible heights.
        for height in [6, 9] {
            assert!(
                followed
                    .admit(&wire(height, &payload), payload.len())?
                    .is_some()
            );
        }
        assert!(followed.admit(&wire(2, &payload), payload.len())?.is_none());
        assert_eq!(cached_heights(&followed), [3, 4, 5, 6, 9]);
        // Following past every frame leaves an empty cache.
        let emptied = followed.follow(bounds(9, 9, 10), BlockHeight::new(9));
        assert_eq!(cached_heights(&emptied), Vec::<u32>::new());
        assert_eq!(emptied.entries.read().frame_bytes, 0);
        Ok(())
    }

    #[test]
    fn mainnet_shaped_1000_blocks_of_8kib_fit_with_zero_misses() -> Result<(), CanonicalStoreError>
    {
        const BLOCK_COUNT: u32 = 1_000;
        let cache = LiveTailShieldedCache::new(bounds(0, 900, BLOCK_COUNT));
        let payload = vec![0x5a; 8 * 1024];
        for height in 1..=BLOCK_COUNT {
            assert!(
                cache
                    .admit(&wire(height, &payload), payload.len())?
                    .is_some(),
                "height {height} must fit in the 24 MiB live-tail cache"
            );
        }
        assert_exact_accounting(&cache);
        let mut unread = 1..=BLOCK_COUNT;
        let mut visited = 0_u32;
        let stopped = cache.visit_cached_prefix(
            &mut unread,
            HeightOrder::Ascending,
            usize::try_from(BLOCK_COUNT).unwrap_or(0),
            |entry| -> Result<ControlFlow<()>, CanonicalStoreError> {
                visited += 1;
                assert_eq!(entry.block_id.height.value(), visited);
                Ok(ControlFlow::Continue(()))
            },
        )?;
        assert!(!stopped);
        assert_eq!(visited, BLOCK_COUNT);
        assert!(unread.is_empty());
        Ok(())
    }
}
