//! Per-key single-flight coalescer for asynchronous work.
//!
//! [`SharedFlights`] ensures that concurrent callers requesting the same key
//! share one in-flight future and its outcome, without retaining outcomes after
//! completion or holding the internal registry lock while `start()` executes.

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;

use futures_util::FutureExt as _;
use futures_util::future::{BoxFuture, WeakShared};
use parking_lot::Mutex;

type Flight<V> = BoxFuture<'static, V>;

struct FlightRegistry<K, V> {
    entries: HashMap<K, (u64, WeakShared<Flight<V>>)>,
    next_generation: u64,
}

/// Removes a flight entry when its shared future finishes or is cancelled.
struct FlightCleanupGuard<K, V>
where
    K: Eq + Hash,
{
    registry: Arc<Mutex<FlightRegistry<K, V>>>,
    key: K,
    generation: u64,
}

impl<K, V> Drop for FlightCleanupGuard<K, V>
where
    K: Eq + Hash,
{
    fn drop(&mut self) {
        let mut state = self.registry.lock();
        if state
            .entries
            .get(&self.key)
            .is_some_and(|(current, _)| *current == self.generation)
        {
            state.entries.remove(&self.key);
        }
    }
}

/// Per-key single-flight coalescer backed by `WeakShared` futures.
///
/// Concurrent callers of [`SharedFlights::run`] with the same key join the
/// single running future and receive a clone of its output. Once the future
/// finishes, or if every waiter cancels and drops it, the entry is removed by
/// a drop guard so subsequent callers start a fresh flight.
pub struct SharedFlights<K, V> {
    registry: Arc<Mutex<FlightRegistry<K, V>>>,
}

impl<K, V> Clone for SharedFlights<K, V> {
    fn clone(&self) -> Self {
        Self {
            registry: Arc::clone(&self.registry),
        }
    }
}

impl<K, V> Default for SharedFlights<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> SharedFlights<K, V> {
    /// Creates an empty single-flight registry.
    #[must_use]
    pub fn new() -> Self {
        Self {
            registry: Arc::new(Mutex::new(FlightRegistry {
                entries: HashMap::new(),
                next_generation: 0,
            })),
        }
    }

    /// Number of currently live in-flight entries.
    #[must_use]
    pub fn in_flight_count(&self) -> usize {
        self.registry
            .lock()
            .entries
            .values()
            .filter(|(_, weak)| weak.upgrade().is_some())
            .count()
    }
}

impl<K, V> SharedFlights<K, V>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    /// Joins an active flight for `key` or starts a new one by invoking `start`
    /// outside the internal registry lock.
    pub async fn run<Start, Fut>(&self, key: K, start: Start) -> V
    where
        Start: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = V> + Send + 'static,
    {
        let flight = {
            let mut state = self.registry.lock();
            let existing = state.entries.get(&key).and_then(|(_, weak)| weak.upgrade());
            let flight = existing.unwrap_or_else(|| {
                let generation = state.next_generation;
                state.next_generation = state.next_generation.wrapping_add(1);
                let registry = Arc::clone(&self.registry);
                let cleanup_key = key.clone();
                // Moving `start` into the lazy async block guarantees `start()`
                // is invoked only after the mutex guard drops and the shared
                // future is polled.
                let shared = async move {
                    let cleanup = FlightCleanupGuard {
                        registry,
                        key: cleanup_key,
                        generation,
                    };
                    let output = start().await;
                    drop(cleanup);
                    output
                }
                .boxed()
                .shared();
                state
                    .entries
                    .retain(|_, (_, weak)| weak.upgrade().is_some());
                if let Some(weak) = shared.downgrade() {
                    state.entries.insert(key, (generation, weak));
                }
                shared
            });
            drop(state);
            flight
        };
        flight.await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::sync::{Notify, oneshot};

    use super::SharedFlights;

    #[tokio::test]
    async fn coalesces_concurrent_misses_and_invokes_start_outside_lock() -> eyre::Result<()> {
        let flights: SharedFlights<String, usize> = SharedFlights::new();
        let starts = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let mut handles = Vec::new();
        for _ in 0..4 {
            let flights = flights.clone();
            let starts = Arc::clone(&starts);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            handles.push(tokio::spawn(async move {
                let flights_for_start = flights.clone();
                flights
                    .run("same-key".to_owned(), move || {
                        // Calling `in_flight_count()` locks the registry; if
                        // `start()` ran inside the lock this would deadlock.
                        assert_eq!(flights_for_start.in_flight_count(), 1);
                        let attempt = starts.fetch_add(1, Ordering::SeqCst) + 1;
                        async move {
                            entered.notify_one();
                            release.notified().await;
                            attempt * 10
                        }
                    })
                    .await
            }));
        }

        entered.notified().await;
        assert_eq!(flights.in_flight_count(), 1);
        release.notify_waiters();

        for handle in handles {
            assert_eq!(handle.await?, 10);
        }
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert_eq!(flights.in_flight_count(), 0);

        // A later call after completion starts a fresh flight.
        let second = flights
            .run("same-key".to_owned(), {
                let starts = Arc::clone(&starts);
                move || {
                    let attempt = starts.fetch_add(1, Ordering::SeqCst) + 1;
                    async move { attempt * 10 }
                }
            })
            .await;
        assert_eq!(second, 20);
        assert_eq!(starts.load(Ordering::SeqCst), 2);
        assert_eq!(flights.in_flight_count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_removes_flight_and_subsequent_caller_recovers() -> eyre::Result<()> {
        let flights: SharedFlights<&'static str, &'static str> = SharedFlights::new();
        let (entered_tx, entered_rx) = oneshot::channel();
        let (never_tx, never_rx) = oneshot::channel::<&'static str>();

        let cancelled_task = tokio::spawn({
            let flights = flights.clone();
            async move {
                flights
                    .run("recoverable", move || async move {
                        let _ = entered_tx.send(());
                        never_rx.await.unwrap_or("aborted")
                    })
                    .await
            }
        });

        entered_rx.await?;
        assert_eq!(flights.in_flight_count(), 1);

        cancelled_task.abort();
        let _ = cancelled_task.await;
        drop(never_tx);

        // Drop guard removed the cancelled flight immediately.
        assert_eq!(flights.in_flight_count(), 0);

        let recovered = flights
            .run("recoverable", || async { "fresh-outcome" })
            .await;
        assert_eq!(recovered, "fresh-outcome");
        assert_eq!(flights.in_flight_count(), 0);
        Ok(())
    }
}
