//! Blocking-pool work that a cancelled caller takes back before it starts.

use std::sync::Arc;

use parking_lot::Mutex;

/// Work that has not started. Boxed, so that work taken back leaves only an
/// empty pointer in the blocking pool's queue.
type QueuedWork<T> = Arc<Mutex<Option<Box<dyn FnOnce() -> T + Send>>>>;

/// Queues `work` on the blocking pool at once and returns its outcome.
///
/// Dropping the returned future before `work` starts drops `work` with
/// everything it owns, however long the pool stays busy. Tokio would keep a
/// queued closure until a thread picks it up. Work that has started runs to
/// its end and keeps what it owns until then, so move in the permits that
/// bound it.
///
/// # Errors
///
/// Returns the failure reason when `work` panics or the runtime shuts down
/// before it starts.
///
/// # Panics
///
/// Panics outside a Tokio runtime, as [`tokio::task::spawn_blocking`] does.
pub fn run_abandonable_on_blocking_thread<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> impl Future<Output = Result<T, String>> + Send {
    let queued: QueuedWork<T> = Arc::new(Mutex::new(Some(Box::new(work))));
    let abandon = AbandonOnDrop(Arc::clone(&queued));
    let running = tokio::task::spawn_blocking(move || {
        // The lock is released before the work runs, so a caller that leaves
        // never waits for it.
        let started = queued.lock().take();
        started.map(|work| work())
    });
    async move {
        let _abandon = abandon;
        running
            .await
            .map_err(|error| error.to_string())
            .and_then(|outcome| outcome.ok_or_else(|| "the work was abandoned".to_owned()))
    }
}

/// Drops work that has not started when the caller stops waiting.
struct AbandonOnDrop<T>(QueuedWork<T>);

impl<T> Drop for AbandonOnDrop<T> {
    fn drop(&mut self) {
        let abandoned = self.0.lock().take();
        drop(abandoned);
    }
}
