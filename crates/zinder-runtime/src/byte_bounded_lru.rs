//! Entry- and byte-bounded least-recently-used cache.
//!
//! [`ByteBoundedLru`] enforces both an entry ceiling (`max_entries`) and a
//! byte ceiling (`max_bytes`) while charging a fixed per-entry overhead for
//! map and node metadata. Every [`ByteBoundedLru::get`] and
//! [`ByteBoundedLru::get_mut`] promotes the accessed entry to the
//! most-recently-used position in O(1) time.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;

use slab::Slab;

/// One node in the intrusive doubly-linked recency list.
#[derive(Debug)]
struct Node<K, V> {
    key: K,
    stored: V,
    charged_bytes: usize,
    prev: Option<usize>,
    next: Option<usize>,
}

/// Least-recently-used cache bounded by entry count and total accounted bytes.
///
/// Each stored entry accounts for `payload_bytes + entry_overhead_bytes`.
/// Entries whose accounted size exceeds `max_bytes`, or inserts into a cache
/// with `max_entries == 0`, are not retained (and evict any existing entry for
/// the same key).
#[derive(Debug)]
pub struct ByteBoundedLru<K, V> {
    index: HashMap<K, usize>,
    nodes: Slab<Node<K, V>>,
    head: Option<usize>,
    tail: Option<usize>,
    max_entries: usize,
    max_bytes: usize,
    entry_overhead_bytes: usize,
    total_bytes: usize,
}

impl<K, V> ByteBoundedLru<K, V>
where
    K: Clone + Eq + Hash,
{
    /// Creates an empty cache bounded by `max_entries` and `max_bytes`,
    /// charging `entry_overhead_bytes` for every resident entry.
    #[must_use]
    pub fn new(max_entries: usize, max_bytes: usize, entry_overhead_bytes: usize) -> Self {
        Self {
            index: HashMap::new(),
            nodes: Slab::new(),
            head: None,
            tail: None,
            max_entries,
            max_bytes,
            entry_overhead_bytes,
            total_bytes: 0,
        }
    }

    /// Number of entries currently stored in the cache.
    #[must_use]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Returns `true` when the cache stores no entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Total accounted bytes across all resident entries, including per-entry
    /// overhead.
    #[must_use]
    pub const fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    /// Configured maximum number of resident entries.
    #[must_use]
    pub const fn max_entries(&self) -> usize {
        self.max_entries
    }

    /// Configured maximum accounted bytes across all resident entries.
    #[must_use]
    pub const fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Fixed per-entry overhead charged in addition to each entry's payload.
    #[must_use]
    pub const fn entry_overhead_bytes(&self) -> usize {
        self.entry_overhead_bytes
    }

    /// Looks up `key`, promoting it to the most-recently-used position on hit.
    pub fn get<Q>(&mut self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let slot = *self.index.get(key)?;
        self.promote_to_head(slot);
        self.nodes.get(slot).map(|node| &node.stored)
    }

    /// Looks up `key` mutably, promoting it to the most-recently-used position
    /// on hit.
    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let slot = *self.index.get(key)?;
        self.promote_to_head(slot);
        self.nodes.get_mut(slot).map(|node| &mut node.stored)
    }

    /// Looks up `key` without changing its recency order.
    pub fn peek<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let slot = *self.index.get(key)?;
        self.nodes.get(slot).map(|node| &node.stored)
    }

    /// Inserts or replaces `key` with `stored` and `payload_bytes`, promoting
    /// it to the most-recently-used position and evicting least-recently-used
    /// entries as needed to honor `max_entries` and `max_bytes`.
    ///
    /// Returns the previous stored entry for `key`, if any. When
    /// `max_entries == 0` or `payload_bytes + entry_overhead_bytes > max_bytes`,
    /// the new entry is not retained and any prior entry for `key` is removed
    /// and returned.
    pub fn insert(&mut self, key: K, stored: V, payload_bytes: usize) -> Option<V> {
        let charged_bytes = payload_bytes.saturating_add(self.entry_overhead_bytes);
        if self.max_entries == 0 || charged_bytes > self.max_bytes {
            return self.remove(&key);
        }

        if let Some(&slot) = self.index.get(&key) {
            let previous = self.replace_existing(slot, stored, charged_bytes);
            self.promote_to_head(slot);
            self.evict_excess_bytes(Some(slot));
            return previous;
        }

        while self.nodes.len() >= self.max_entries
            || self.total_bytes.saturating_add(charged_bytes) > self.max_bytes
        {
            if !self.evict_lru() {
                break;
            }
        }

        let slot = self.nodes.insert(Node {
            key: key.clone(),
            stored,
            charged_bytes,
            prev: None,
            next: None,
        });
        self.index.insert(key, slot);
        self.total_bytes = self.total_bytes.saturating_add(charged_bytes);
        self.attach_head(slot);
        None
    }

    /// Removes `key` from the cache and returns its stored entry if present.
    pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let slot = self.index.remove(key)?;
        self.unlink(slot);
        let removed = self.nodes.remove(slot);
        self.total_bytes = self.total_bytes.saturating_sub(removed.charged_bytes);
        Some(removed.stored)
    }

    /// Removes all entries and resets accounted bytes to zero.
    pub fn clear(&mut self) {
        self.index.clear();
        self.nodes.clear();
        self.head = None;
        self.tail = None;
        self.total_bytes = 0;
    }

    fn replace_existing(&mut self, slot: usize, stored: V, charged_bytes: usize) -> Option<V> {
        let node = self.nodes.get_mut(slot)?;
        self.total_bytes = self
            .total_bytes
            .saturating_sub(node.charged_bytes)
            .saturating_add(charged_bytes);
        node.charged_bytes = charged_bytes;
        Some(std::mem::replace(&mut node.stored, stored))
    }

    fn evict_excess_bytes(&mut self, protected_slot: Option<usize>) {
        while self.total_bytes > self.max_bytes {
            if self.tail == protected_slot {
                break;
            }
            if !self.evict_lru() {
                break;
            }
        }
    }

    fn evict_lru(&mut self) -> bool {
        let Some(slot) = self.tail else {
            return false;
        };
        self.unlink(slot);
        let removed = self.nodes.remove(slot);
        self.index.remove(&removed.key);
        self.total_bytes = self.total_bytes.saturating_sub(removed.charged_bytes);
        true
    }

    fn promote_to_head(&mut self, slot: usize) {
        if self.head == Some(slot) {
            return;
        }
        self.unlink(slot);
        self.attach_head(slot);
    }

    fn attach_head(&mut self, slot: usize) {
        let previous_head = self.head;
        if let Some(node) = self.nodes.get_mut(slot) {
            node.prev = None;
            node.next = previous_head;
        }
        if let Some(old_head) = previous_head
            && let Some(old_head_node) = self.nodes.get_mut(old_head)
        {
            old_head_node.prev = Some(slot);
        }
        self.head = Some(slot);
        if self.tail.is_none() {
            self.tail = Some(slot);
        }
    }

    fn unlink(&mut self, slot: usize) {
        let (prev, next) = match self.nodes.get(slot) {
            Some(node) => (node.prev, node.next),
            None => return,
        };
        match prev {
            Some(prev_slot) => {
                if let Some(prev_node) = self.nodes.get_mut(prev_slot) {
                    prev_node.next = next;
                }
            }
            None => self.head = next,
        }
        match next {
            Some(next_slot) => {
                if let Some(next_node) = self.nodes.get_mut(next_slot) {
                    next_node.prev = prev;
                }
            }
            None => self.tail = prev,
        }
        if let Some(node) = self.nodes.get_mut(slot) {
            node.prev = None;
            node.next = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ByteBoundedLru;

    #[test]
    fn get_promotes_hit_entry_so_least_recently_used_is_evicted() {
        let mut cache = ByteBoundedLru::new(2, 1024, 16);
        assert_eq!(cache.insert("A", 1_u32, 8), None);
        assert_eq!(cache.insert("B", 2_u32, 8), None);

        // Accessing A promotes it ahead of B.
        assert_eq!(cache.get(&"A"), Some(&1));

        // Inserting C into a 2-entry cache must evict B, keeping A and C.
        assert_eq!(cache.insert("C", 3_u32, 8), None);
        assert_eq!(cache.peek(&"B"), None);
        assert_eq!(cache.peek(&"A"), Some(&1));
        assert_eq!(cache.peek(&"C"), Some(&3));
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.total_bytes(), 48);
    }

    #[test]
    fn byte_budget_and_per_entry_overhead_evict_lru_and_reject_oversized() {
        // Each entry pays 32 bytes overhead; budget allows 128 bytes total.
        let mut cache = ByteBoundedLru::new(10, 128, 32);

        // A: 16 + 32 = 48 bytes; B: 16 + 32 = 48 bytes -> 96 bytes total.
        assert_eq!(cache.insert("A", vec![1_u8; 16], 16), None);
        assert_eq!(cache.insert("B", vec![2_u8; 16], 16), None);
        assert_eq!(cache.total_bytes(), 96);

        // Hit A so B is LRU, then insert C (48 + 32 = 80 bytes).
        // Keeping A (48) + C (80) = 128 fits after evicting B.
        assert!(cache.get(&"A").is_some());
        assert_eq!(cache.insert("C", vec![3_u8; 48], 48), None);
        assert_eq!(cache.peek(&"B"), None);
        assert!(cache.peek(&"A").is_some());
        assert!(cache.peek(&"C").is_some());
        assert_eq!(cache.total_bytes(), 128);

        // Updating A to 80 + 32 = 112 bytes must evict C so total stays <= 128.
        assert!(cache.insert("A", vec![4_u8; 80], 80).is_some());
        assert_eq!(cache.peek(&"C"), None);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.total_bytes(), 112);

        // Oversized entry (100 + 32 = 132 > 128) is not retained and removes
        // any prior entry for the same key.
        assert!(cache.insert("A", vec![5_u8; 100], 100).is_some());
        assert!(cache.is_empty());
        assert_eq!(cache.total_bytes(), 0);

        // Oversized entry for an absent key leaves existing entries intact.
        assert_eq!(cache.insert("D", vec![6_u8; 16], 16), None);
        assert_eq!(cache.insert("E", vec![7_u8; 100], 100), None);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.total_bytes(), 48);

        cache.clear();
        assert!(cache.is_empty());
        assert_eq!(cache.total_bytes(), 0);
    }
}
