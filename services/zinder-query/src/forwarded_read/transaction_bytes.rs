//! Verified transaction bytes forwarded reads share: a byte-bounded LRU
//! cache and one node fetch per transaction, digest, and admission kind at a
//! time.

use std::{collections::HashMap, sync::Arc};

use futures_util::{
    FutureExt as _,
    future::{BoxFuture, Shared, WeakShared},
};
use parking_lot::Mutex;
use tokio::sync::Notify;
use zinder_canonical_facts::SerializedBytesDigest;
use zinder_core::TransactionId;

use super::{CACHE_LOOKUPS_COUNTER, ForwardedReadKind, ForwardedTransactionError};
use crate::MinedTransactionDigest;

type CacheKey = (TransactionId, SerializedBytesDigest);
type FlightKey = (TransactionId, SerializedBytesDigest, ForwardedReadKind);
type FetchOutcome = Result<Arc<[u8]>, ForwardedTransactionError>;
pub(super) type Fetch = Shared<BoxFuture<'static, FetchOutcome>>;

/// The outcome of looking a transaction up before contacting the node.
pub(super) enum Lookup {
    Cached(Arc<[u8]>),
    /// A node fetch to await, either just started or already running for
    /// another caller of the same admission kind.
    Fetch(Fetch),
}

enum BatchPending {
    Resolved(Lookup),
    Miss(usize),
}

pub(super) struct TransactionBytes {
    state: Arc<Mutex<State>>,
    cache_populated: Arc<Notify>,
    capacity: usize,
}

#[derive(Default)]
struct State {
    cache: TransactionCache,
    /// Fetches in progress, keyed by admission kind so a queued `History`
    /// lookup never blocks a `Transaction` point lookup with reserved slots.
    flights: HashMap<FlightKey, (u64, WeakShared<BoxFuture<'static, FetchOutcome>>)>,
    next_flight: u64,
}

impl TransactionBytes {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            state: Arc::default(),
            cache_populated: Arc::default(),
            capacity,
        }
    }

    pub(super) fn cached(&self, mined: &MinedTransactionDigest) -> Option<Arc<[u8]>> {
        let bytes = self.cached_without_metric(mined)?;
        record_lookup("hit");
        Some(bytes)
    }

    pub(super) fn cached_without_metric(
        &self,
        mined: &MinedTransactionDigest,
    ) -> Option<Arc<[u8]>> {
        self.state.lock().cache.get(key_of(mined))
    }

    pub(super) fn cache_populated(&self) -> &Notify {
        &self.cache_populated
    }

    /// Returns the cached bytes of `mined`, joins a fetch of `kind` already
    /// running for them, or starts `fetch`.
    ///
    /// The started fetch caches verified bytes across all kinds and leaves the
    /// running set before it reports its outcome, so a later lookup either hits
    /// the cache or starts a new fetch; a failure is never reused.
    pub(super) fn lookup<Run, Started>(
        &self,
        mined: MinedTransactionDigest,
        kind: ForwardedReadKind,
        fetch: Run,
    ) -> Lookup
    where
        Run: FnOnce() -> Started,
        Started: Future<Output = FetchOutcome> + Send + 'static,
    {
        let cache_key = key_of(&mined);
        let flight_key = (cache_key.0, cache_key.1, kind);
        let mut state = self.state.lock();
        if let Some(bytes) = state.cache.get(cache_key) {
            drop(state);
            record_lookup("hit");
            return Lookup::Cached(bytes);
        }
        if let Some(running) = state
            .flights
            .get(&flight_key)
            .and_then(|(_, weak)| weak.upgrade())
        {
            drop(state);
            record_lookup("coalesced");
            return Lookup::Fetch(running);
        }
        let flight = state.next_flight;
        state.next_flight += 1;
        let registry = Arc::clone(&self.state);
        let cache_notify = Arc::clone(&self.cache_populated);
        let capacity = self.capacity;
        let started = fetch();
        let shared = async move {
            let outcome = started.await;
            let inserted = {
                let mut state = registry.lock();
                let cached_now = outcome.as_ref().is_ok_and(|bytes| {
                    state.cache.insert(cache_key, Arc::clone(bytes), capacity);
                    capacity > 0 && bytes.len() <= capacity
                });
                if state
                    .flights
                    .get(&flight_key)
                    .is_some_and(|(running, _)| *running == flight)
                {
                    state.flights.remove(&flight_key);
                }
                cached_now
            };
            if inserted {
                cache_notify.notify_waiters();
            }
            outcome
        }
        .boxed()
        .shared();
        state
            .flights
            .retain(|_, (_, weak)| weak.upgrade().is_some());
        if let Some(weak) = shared.downgrade() {
            state.flights.insert(flight_key, (flight, weak));
        }
        drop(state);
        record_lookup("miss");
        Lookup::Fetch(shared)
    }

    /// Resolves `mined_transactions` against the cache and in-flight single-flight
    /// entries, starting one shared batch fetch for all distinct cold misses.
    pub(super) fn lookup_batch<Run, Started>(
        &self,
        mined_transactions: &[MinedTransactionDigest],
        kind: ForwardedReadKind,
        fetch_batch: Run,
    ) -> Vec<Lookup>
    where
        Run: FnOnce(Vec<MinedTransactionDigest>) -> Started,
        Started: Future<Output = Vec<FetchOutcome>> + Send + 'static,
    {
        let mut misses = Vec::new();
        let mut miss_positions: HashMap<CacheKey, usize> = HashMap::new();
        let mut hit_count = 0_u64;
        let mut coalesced_count = 0_u64;
        let mut pending = Vec::with_capacity(mined_transactions.len());

        let mut state = self.state.lock();
        state
            .flights
            .retain(|_, (_, weak)| weak.upgrade().is_some());

        for &mined in mined_transactions {
            let cache_key = key_of(&mined);
            if let Some(bytes) = state.cache.get(cache_key) {
                hit_count += 1;
                pending.push(BatchPending::Resolved(Lookup::Cached(bytes)));
                continue;
            }
            let flight_key = (cache_key.0, cache_key.1, kind);
            if let Some(running) = state
                .flights
                .get(&flight_key)
                .and_then(|(_, weak)| weak.upgrade())
            {
                coalesced_count += 1;
                pending.push(BatchPending::Resolved(Lookup::Fetch(running)));
                continue;
            }
            if let Some(&miss_index) = miss_positions.get(&cache_key) {
                coalesced_count += 1;
                pending.push(BatchPending::Miss(miss_index));
                continue;
            }
            let miss_index = misses.len();
            miss_positions.insert(cache_key, miss_index);
            misses.push(mined);
            pending.push(BatchPending::Miss(miss_index));
        }

        let miss_count = u64::try_from(misses.len()).unwrap_or(u64::MAX);
        let miss_handles = if misses.is_empty() {
            Vec::new()
        } else {
            self.register_batch_flights(&mut state, misses, kind, fetch_batch)
        };
        drop(state);

        if hit_count > 0 {
            metrics::counter!(CACHE_LOOKUPS_COUNTER, "outcome" => "hit").increment(hit_count);
        }
        if coalesced_count > 0 {
            metrics::counter!(CACHE_LOOKUPS_COUNTER, "outcome" => "coalesced")
                .increment(coalesced_count);
        }
        if miss_count > 0 {
            metrics::counter!(CACHE_LOOKUPS_COUNTER, "outcome" => "miss").increment(miss_count);
        }

        pending
            .into_iter()
            .map(|entry| match entry {
                BatchPending::Resolved(lookup) => lookup,
                BatchPending::Miss(miss_index) => Lookup::Fetch(miss_handles[miss_index].clone()),
            })
            .collect()
    }

    fn register_batch_flights<Run, Started>(
        &self,
        state: &mut State,
        misses: Vec<MinedTransactionDigest>,
        kind: ForwardedReadKind,
        fetch_batch: Run,
    ) -> Vec<Fetch>
    where
        Run: FnOnce(Vec<MinedTransactionDigest>) -> Started,
        Started: Future<Output = Vec<FetchOutcome>> + Send + 'static,
    {
        let flight_entries: Vec<(CacheKey, FlightKey, u64)> = misses
            .iter()
            .map(|mined| {
                let cache_key = key_of(mined);
                let flight = state.next_flight;
                state.next_flight += 1;
                (cache_key, (cache_key.0, cache_key.1, kind), flight)
            })
            .collect();
        let registry = Arc::clone(&self.state);
        let cache_notify = Arc::clone(&self.cache_populated);
        let capacity = self.capacity;
        let entries_for_cleanup = flight_entries.clone();
        let started = fetch_batch(misses);
        let shared_batch = async move {
            let batch_outcomes = started.await;
            let inserted_any = {
                let mut state = registry.lock();
                let mut inserted = false;
                for ((cache_key, flight_key, flight), outcome) in
                    entries_for_cleanup.into_iter().zip(&batch_outcomes)
                {
                    if let Ok(bytes) = outcome {
                        state.cache.insert(cache_key, Arc::clone(bytes), capacity);
                        if capacity > 0 && bytes.len() <= capacity {
                            inserted = true;
                        }
                    }
                    if state
                        .flights
                        .get(&flight_key)
                        .is_some_and(|(running, _)| *running == flight)
                    {
                        state.flights.remove(&flight_key);
                    }
                }
                inserted
            };
            if inserted_any {
                cache_notify.notify_waiters();
            }
            Arc::new(batch_outcomes)
        }
        .boxed()
        .shared();

        flight_entries
            .into_iter()
            .enumerate()
            .map(|(index, (_, flight_key, flight))| {
                let batch_handle = shared_batch.clone();
                let item_future = async move {
                    let batch_outcomes = batch_handle.await;
                    batch_outcomes.get(index).cloned().unwrap_or_else(|| {
                        Err(ForwardedTransactionError::Node(Arc::new(
                            zinder_source::SourceError::SourceProtocolMismatch {
                                reason: "batched transaction lookup omitted a requested entry",
                            },
                        )))
                    })
                }
                .boxed()
                .shared();
                if let Some(weak) = item_future.downgrade() {
                    state.flights.insert(flight_key, (flight, weak));
                }
                item_future
            })
            .collect()
    }

    #[cfg(test)]
    pub(super) fn running(&self) -> usize {
        self.state
            .lock()
            .flights
            .values()
            .filter(|(_, weak)| weak.upgrade().is_some())
            .count()
    }
}

fn key_of(mined: &MinedTransactionDigest) -> CacheKey {
    (mined.location.transaction_id, mined.serialized_bytes_digest)
}

fn record_lookup(outcome: &'static str) {
    metrics::counter!(CACHE_LOOKUPS_COUNTER, "outcome" => outcome).increment(1);
}

pub(super) type TransactionCache = crate::byte_cache::ByteCache<CacheKey>;
