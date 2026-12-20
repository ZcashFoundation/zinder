//! A byte- and entry-bounded LRU for immutable content under a verified identity.

use std::{hash::Hash, num::NonZeroUsize, sync::Arc};

use lru::LruCache;

const DEFAULT_BYTE_CACHE_MAX_ENTRIES: NonZeroUsize = NonZeroUsize::MIN.saturating_add(16_383);

pub(crate) struct ByteCache<K> {
    entries: LruCache<K, Arc<[u8]>>,
    bytes: usize,
}

impl<K: Eq + Hash> Default for ByteCache<K> {
    fn default() -> Self {
        Self::with_max_entries(DEFAULT_BYTE_CACHE_MAX_ENTRIES)
    }
}

impl<K: Eq + Hash> ByteCache<K> {
    pub(crate) fn with_max_entries(max_entries: NonZeroUsize) -> Self {
        Self {
            entries: LruCache::new(max_entries),
            bytes: 0,
        }
    }
}

impl<K: Copy + Eq + Hash> ByteCache<K> {
    pub(crate) fn contains(&self, key: K) -> bool {
        self.entries.contains(&key)
    }

    pub(crate) fn get(&mut self, key: K) -> Option<Arc<[u8]>> {
        self.entries.get(&key).map(Arc::clone)
    }

    pub(crate) fn insert(&mut self, key: K, bytes: Arc<[u8]>, capacity: usize) {
        if bytes.is_empty() || bytes.len() > capacity || self.get(key).is_some() {
            return;
        }
        let max_entries = self.entries.cap().get();
        while self.entries.len() >= max_entries || self.bytes.saturating_add(bytes.len()) > capacity
        {
            let Some((_, removed)) = self.entries.pop_lru() else {
                break;
            };
            self.bytes = self.bytes.saturating_sub(removed.len());
        }
        self.bytes = self.bytes.saturating_add(bytes.len());
        let _ = self.entries.put(key, bytes);
    }

    #[cfg(test)]
    pub(crate) const fn bytes(&self) -> usize {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroUsize, sync::Arc};

    use super::ByteCache;

    #[test]
    fn evicts_least_recently_used_by_entry_and_byte_budget() {
        let cap = NonZeroUsize::MIN.saturating_add(1);
        let mut cache = ByteCache::with_max_entries(cap);
        cache.insert(1_u8, Arc::from([1, 2]), 100);
        cache.insert(2_u8, Arc::from([3, 4]), 100);
        assert_eq!(cache.get(1_u8).as_deref(), Some([1, 2].as_slice()));
        cache.insert(3_u8, Arc::from([5, 6]), 100);
        assert!(cache.get(2_u8).is_none());
        assert!(cache.contains(1_u8));
        assert!(cache.contains(3_u8));
        assert_eq!(cache.bytes(), 4);
    }
}
