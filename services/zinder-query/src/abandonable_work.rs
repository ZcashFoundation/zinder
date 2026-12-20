//! Blocking-pool work that a cancelled caller takes back before it starts.

use crate::QueryError;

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
/// Returns [`QueryError::BlockingTaskFailed`] when `work` panics or the
/// runtime shuts down before it starts.
///
/// # Panics
///
/// Panics outside a Tokio runtime, as [`tokio::task::spawn_blocking`] does.
pub fn run_abandonable_on_blocking_thread<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> impl Future<Output = Result<T, QueryError>> + Send {
    let running = zinder_source::run_abandonable_on_blocking_thread(work);
    async move {
        running
            .await
            .map_err(|reason| QueryError::BlockingTaskFailed { reason })
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use eyre::Result;

    use super::*;

    /// A runtime whose only blocking thread a test can occupy.
    fn one_blocking_thread() -> Result<tokio::runtime::Runtime> {
        Ok(tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?)
    }

    #[test]
    fn work_cancelled_before_it_starts_is_dropped_at_once() -> Result<()> {
        one_blocking_thread()?.block_on(async {
            let (release, blocked) = std::sync::mpsc::channel::<()>();
            let busy_thread = tokio::task::spawn_blocking(move || blocked.recv());
            let payload = Arc::new(());
            let owned = Arc::clone(&payload);
            let mut work = Box::pin(run_abandonable_on_blocking_thread(move || drop(owned)));
            assert!(futures_util::poll!(&mut work).is_pending());
            assert_eq!(Arc::strong_count(&payload), 2);

            drop(work);
            assert_eq!(Arc::strong_count(&payload), 1);
            assert!(!busy_thread.is_finished());

            release.send(())?;
            busy_thread.await??;
            assert_eq!(run_abandonable_on_blocking_thread(|| 7).await?, 7);
            Ok(())
        })
    }

    #[test]
    fn work_cancelled_after_it_starts_keeps_its_payload_until_it_ends() -> Result<()> {
        one_blocking_thread()?.block_on(async {
            let (entered, started) = tokio::sync::oneshot::channel();
            let (finish, finished) = std::sync::mpsc::channel::<()>();
            let payload = Arc::new(());
            let owned = Arc::clone(&payload);
            let work = run_abandonable_on_blocking_thread(move || {
                let _ = entered.send(());
                let _ = finished.recv_timeout(Duration::from_secs(10));
                drop(owned);
            });
            started.await?;
            drop(work);
            assert_eq!(Arc::strong_count(&payload), 2);

            finish.send(())?;
            // The only blocking thread ends the work before this marker.
            tokio::task::spawn_blocking(|| ()).await?;
            assert_eq!(Arc::strong_count(&payload), 1);
            Ok(())
        })
    }

    #[tokio::test]
    async fn work_that_panics_is_a_failed_task() {
        let outcome = run_abandonable_on_blocking_thread(|| {
            std::panic::resume_unwind(Box::new("stopped"));
        })
        .await;
        assert!(matches!(
            outcome,
            Err(QueryError::BlockingTaskFailed { .. })
        ));
    }
}
