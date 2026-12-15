//! Validated shielded wire frames retained by one canonical secondary generation.

use std::collections::HashMap;

use parking_lot::RwLock;
use zinder_core::{BlockHash, BlockHeight, BlockId};
use zinder_proto::compat::lightwalletd::EncodedBlock;

use crate::settled_shielded_segment::PoolPresenceMask;

use super::{
    CanonicalStoreError, encoded_compact_range::encoded_block_from_payload,
    live_tail::LiveTailShieldedWire,
};

const MAX_CACHE_BYTES: usize = 5 * 1024 * 1024;
// Allow for the shared allocation bookkeeping used by Bytes.
const FRAME_OVERHEAD: usize = 64;
const BUCKET_BYTES: usize = size_of::<(BlockHeight, CachedLiveTailBlock)>() + 1;
// Allow for hashbrown's trailing group of replicated control tags.
const CONTROL_TRAILER_BYTES: usize = 16;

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
    blocks: HashMap<BlockHeight, CachedLiveTailBlock>,
    frame_bytes: usize,
    // Lets an admission that has no settled frame to displace skip the scan.
    lowest_settled: Option<BlockHeight>,
}

impl CacheEntries {
    fn with_blocks(
        blocks: HashMap<BlockHeight, CachedLiveTailBlock>,
        settled_height: BlockHeight,
    ) -> Self {
        Self {
            frame_bytes: blocks.values().map(CachedLiveTailBlock::charge).sum(),
            lowest_settled: blocks
                .keys()
                .copied()
                .filter(|&height| height <= settled_height)
                .min(),
            blocks,
        }
    }

    fn total_bytes(&self) -> usize {
        self.frame_bytes + table_bytes(buckets(self.blocks.capacity()))
    }

    fn bytes_before_new_frame(&self) -> usize {
        let capacity = self.blocks.capacity();
        if self.blocks.len() == capacity {
            self.frame_bytes + table_bytes(buckets(capacity).saturating_mul(2).max(4))
        } else {
            self.total_bytes()
        }
    }

    /// Makes room for a frame at `height` by displacing the lowest settled
    /// frames below it. Frames above the settled tip are never displaced, so
    /// the unsettled window keeps the whole cap, as it had before settled
    /// frames were cached. Returns whether the frame now fits.
    fn displace_settled_below(
        &mut self,
        height: BlockHeight,
        charge: usize,
        settled_height: BlockHeight,
    ) -> bool {
        if self.lowest_settled.is_none_or(|lowest| lowest >= height) {
            return false;
        }
        let mut displaceable = self
            .blocks
            .iter()
            .filter(|&(&cached, _)| cached < height && cached <= settled_height)
            .map(|(&cached, entry)| (cached, entry.charge()))
            .collect::<Vec<_>>();
        displaceable.sort_unstable_by_key(|&(cached, _)| cached);
        let mut kept_len = self.blocks.len();
        let mut kept_frame_bytes = self.frame_bytes;
        let mut displaced_through = None;
        for (cached, cached_charge) in displaceable {
            kept_len -= 1;
            kept_frame_bytes -= cached_charge;
            displaced_through = Some(cached);
            if kept_frame_bytes + charge + table_bytes(fresh_buckets(kept_len + 1))
                <= MAX_CACHE_BYTES
            {
                break;
            }
        }
        let Some(displaced_through) = displaced_through else {
            return false;
        };
        // Removing entries can leave tombstones that hide the table's size
        // from `capacity`, so rebuild a fresh table instead.
        let mut blocks = HashMap::with_capacity(kept_len + 1);
        blocks.extend(
            self.blocks
                .iter()
                .filter(|&(&cached, _)| cached > displaced_through)
                .map(|(&cached, entry)| (cached, entry.clone())),
        );
        let rebuilt = Self::with_blocks(blocks, settled_height);
        if rebuilt.bytes_before_new_frame() + charge > MAX_CACHE_BYTES {
            return false;
        }
        *self = rebuilt;
        true
    }
}

// The map only inserts, so capacity reflects the bucket count at hashbrown's
// load limit. Small tables keep one slot empty instead of applying the 7/8 limit.
fn buckets(capacity: usize) -> usize {
    match capacity {
        0 => 0,
        1..=3 => 4,
        _ => capacity.saturating_mul(8).div_ceil(7).next_power_of_two(),
    }
}

// Buckets hashbrown allocates for `HashMap::with_capacity(len)`. Displacement
// plans with this estimate and checks the rebuilt table's actual capacity.
fn fresh_buckets(len: usize) -> usize {
    match len {
        0 => 0,
        1..=3 => 4,
        4..=7 => 8,
        _ => (len.saturating_mul(8) / 7).next_power_of_two(),
    }
}

const fn table_bytes(bucket_count: usize) -> usize {
    if bucket_count == 0 {
        0
    } else {
        bucket_count * BUCKET_BYTES + CONTROL_TRAILER_BYTES
    }
}

const fn frame_charge(payload_len: usize) -> usize {
    payload_len + EncodedBlock::PREFIX_LEN + FRAME_OVERHEAD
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
        let keeps = |height: BlockHeight| bounds.admits(height) && height <= keep_through;
        if !entries.blocks.keys().all(|&height| keeps(height)) {
            let kept = entries
                .blocks
                .into_iter()
                .filter(|&(height, _)| keeps(height))
                .collect::<Vec<_>>();
            let mut blocks = HashMap::with_capacity(kept.len());
            blocks.extend(kept);
            entries = CacheEntries::with_blocks(blocks, bounds.settled);
        } else if bounds.settled != self.bounds.settled {
            entries = CacheEntries::with_blocks(entries.blocks, bounds.settled);
        }
        debug_assert!(entries.total_bytes() <= MAX_CACHE_BYTES);
        Self {
            bounds,
            entries: RwLock::new(entries),
        }
    }

    pub(super) fn lookup(&self, heights: &[BlockHeight]) -> Vec<Option<CachedLiveTailBlock>> {
        let entries = self.entries.read();
        heights
            .iter()
            .map(|height| entries.blocks.get(height).cloned())
            .collect()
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
        let settled_height = self.bounds.settled;
        let mut entries = self.entries.write();
        if let Some(entry) = entries.blocks.get(&height) {
            return Ok(Some(entry.clone()));
        }
        let charge = frame_charge(wire.shielded_payload.len());
        if entries.bytes_before_new_frame() + charge > MAX_CACHE_BYTES
            && !entries.displace_settled_below(height, charge, settled_height)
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
        if height <= settled_height {
            entries.lowest_settled = Some(
                entries
                    .lowest_settled
                    .map_or(height, |lowest| lowest.min(height)),
            );
        }
        debug_assert!(entries.total_bytes() <= MAX_CACHE_BYTES);
        drop(entries);
        Ok(Some(entry))
    }
}

#[cfg(test)]
mod tests {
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
        let mut heights = cache
            .entries
            .read()
            .blocks
            .keys()
            .map(|height| height.value())
            .collect::<Vec<_>>();
        heights.sort_unstable();
        heights
    }

    #[test]
    fn descending_tiny_frames_stay_within_cap_as_table_grows() -> Result<(), CanonicalStoreError> {
        const LAST_HEIGHT: u32 = 4_096;
        let cache = LiveTailShieldedCache::new(bounds(0, 0, LAST_HEIGHT));
        let payload = [0];
        let charge = payload.len() + EncodedBlock::PREFIX_LEN + FRAME_OVERHEAD;
        let mut previous_buckets = 0;
        let mut growths = 0;
        for height in (1..=LAST_HEIGHT).rev() {
            assert!(
                cache
                    .admit(&wire(height, &payload), payload.len())?
                    .is_some()
            );
            let entries = cache.entries.read();
            let current_buckets = buckets(entries.blocks.capacity());
            if current_buckets != previous_buckets {
                assert_eq!(current_buckets, (previous_buckets * 2).max(4));
                previous_buckets = current_buckets;
                growths += 1;
            }
            assert_eq!(entries.frame_bytes, entries.blocks.len() * charge);
            assert!(entries.total_bytes() <= MAX_CACHE_BYTES);
            drop(entries);
        }
        assert!(growths > 1);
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
    fn admission_rejects_table_growth_that_would_exceed_the_cap() -> Result<(), CanonicalStoreError>
    {
        let cache = LiveTailShieldedCache::new(bounds(0, 0, 4));
        let tiny = [0];
        let tiny_charge = tiny.len() + EncodedBlock::PREFIX_LEN + FRAME_OVERHEAD;
        // Leave space for three tiny frames in the initial table. Only two
        // can fit beside the larger frame before inserting requires growth.
        let large = vec![
            0;
            MAX_CACHE_BYTES
                - table_bytes(4)
                - 3 * tiny_charge
                - EncodedBlock::PREFIX_LEN
                - FRAME_OVERHEAD
        ];
        assert!(cache.admit(&wire(1, &large), large.len())?.is_some());
        for height in [2, 3] {
            assert!(cache.admit(&wire(height, &tiny), tiny.len())?.is_some());
        }
        let before = cache.entries.read().total_bytes();
        assert_eq!(before + tiny_charge, MAX_CACHE_BYTES);
        assert!(cache.admit(&wire(3, &tiny), tiny.len())?.is_some());
        assert!(cache.admit(&wire(4, &tiny), tiny.len())?.is_none());

        let entries = cache.entries.read();
        assert_eq!(entries.blocks.capacity(), 3);
        assert_eq!(entries.blocks.len(), 3);
        assert_eq!(entries.total_bytes(), before);
        Ok(())
    }

    #[test]
    fn admission_charges_large_frames_and_ignores_duplicate_and_out_of_range_heights()
    -> Result<(), CanonicalStoreError> {
        let cache = LiveTailShieldedCache::new(bounds(1, 1, 4));
        let payload =
            vec![
                0;
                (MAX_CACHE_BYTES - table_bytes(4)) / 2 - EncodedBlock::PREFIX_LEN - FRAME_OVERHEAD
            ];
        for height in [1, 5] {
            assert!(
                cache
                    .admit(&wire(height, &payload), payload.len())?
                    .is_none()
            );
        }
        assert_eq!(cache.entries.read().total_bytes(), 0);
        for height in [3, 2] {
            assert!(
                cache
                    .admit(&wire(height, &payload), payload.len())?
                    .is_some()
            );
        }
        assert_eq!(cache.entries.read().total_bytes(), MAX_CACHE_BYTES);
        assert!(cache.admit(&wire(2, &payload), payload.len())?.is_some());
        assert!(cache.admit(&wire(4, &[0]), 1)?.is_none());

        let entries = cache.entries.read();
        assert_eq!(entries.blocks.capacity(), 3);
        assert_eq!(entries.blocks.len(), 2);
        assert_eq!(entries.total_bytes(), MAX_CACHE_BYTES);
        Ok(())
    }

    #[test]
    fn fresh_table_estimate_matches_the_allocated_capacity() {
        for len in 0..=10_000 {
            let blocks = HashMap::<BlockHeight, CachedLiveTailBlock>::with_capacity(len);
            assert_eq!(fresh_buckets(len), buckets(blocks.capacity()), "len {len}");
        }
    }

    // Three frames of this payload fill a four-bucket table to the cap.
    fn third_of_cap() -> Vec<u8> {
        vec![0; (MAX_CACHE_BYTES - table_bytes(4)) / 3 - EncodedBlock::PREFIX_LEN - FRAME_OVERHEAD]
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

        let entries = cache.entries.read();
        assert_eq!(entries.lowest_settled, Some(BlockHeight::new(9)));
        assert_eq!(
            entries.frame_bytes,
            entries
                .blocks
                .values()
                .map(CachedLiveTailBlock::charge)
                .sum::<usize>()
        );
        assert!(entries.total_bytes() <= MAX_CACHE_BYTES);
        drop(entries);
        Ok(())
    }

    #[test]
    fn displacement_keeps_the_cache_when_the_frame_cannot_fit() -> Result<(), CanonicalStoreError> {
        let cache = LiveTailShieldedCache::new(bounds(0, 2, 4));
        let payload = third_of_cap();
        for height in [1, 3, 4] {
            assert!(cache.admit(&wire(height, &payload), 1)?.is_some());
        }
        // Displacing the one settled frame below it leaves too little room.
        let oversized = vec![0; 2 * payload.len()];
        assert!(cache.admit(&wire(2, &oversized), 1)?.is_none());
        assert_eq!(cached_heights(&cache), [1, 3, 4]);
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
            return Err(CanonicalStoreError::ArtifactCorrupt {
                family: crate::ArtifactFamily::CompactBlock,
                reason: "followed cache lost height 3".to_owned(),
            });
        };
        assert_eq!(
            before.frame.as_length_prefixed().as_ptr(),
            after.frame.as_length_prefixed().as_ptr()
        );
        {
            let entries = followed.entries.read();
            assert_eq!(entries.lowest_settled, Some(BlockHeight::new(3)));
            assert_eq!(entries.frame_bytes, 3 * frame_charge(payload.len()));
        }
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
        Ok(())
    }
}
