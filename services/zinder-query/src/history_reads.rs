//! Admission shared by consensus header and history proof reads across publications.

use std::{sync::Arc, time::Duration};

use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
    time::{Instant, sleep_until},
};
use tracing::Instrument as _;

use crate::QueryError;

/// How an admitted canonical reader performs its history lookups.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryReadMode {
    /// Blocking storage. A started read retains its slot until the worker returns.
    Blocking,
    /// Asynchronous storage. An admitted read keeps its slot until the task finishes.
    Async,
}

const ACTIVE: usize = 2;
const WAITERS: usize = 4;
const WAIT: Duration = Duration::from_millis(150);
const BURST_CREDITS: u32 = 16;
const REFILL_INTERVAL: Duration = Duration::from_millis(5);
const ROWS_PER_CREDIT: u32 = 32;
const MAX_CREDITS_PER_READ: u32 = 4;

pub(crate) type OpeningCache =
    Arc<parking_lot::Mutex<crate::byte_cache::ByteCache<zinder_core::BlockId>>>;

pub(crate) struct HistoryReadLimit {
    pub(crate) openings: OpeningCache,
    pub(crate) mode: HistoryReadMode,
    active: Arc<Semaphore>,
    capacity: Arc<Semaphore>,
    next_start: Mutex<Instant>,
}

impl HistoryReadLimit {
    pub(crate) fn new(mode: HistoryReadMode) -> Self {
        Self {
            mode,
            openings: Arc::default(),
            active: Arc::new(Semaphore::new(ACTIVE)),
            capacity: Arc::new(Semaphore::new(ACTIVE + WAITERS)),
            next_start: Mutex::new(Instant::now()),
        }
    }

    async fn acquire(
        &self,
        rows: usize,
    ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), QueryError> {
        // Charge shared paths only once. Cap the charge so even a full queue of
        // large proofs can clear within the deadline when the store is fast.
        let credits = u32::try_from(rows)
            .unwrap_or(u32::MAX)
            .div_ceil(ROWS_PER_CREDIT)
            .clamp(1, MAX_CREDITS_PER_READ);
        let place = Arc::clone(&self.capacity)
            .try_acquire_owned()
            .map_err(|_| QueryError::HistoryProofLimitReached)?;
        tokio::time::timeout(WAIT, async {
            // Serialize admission only. A paced request uses no storage slot
            // and a cancelled request spends no credit.
            let mut next = self.next_start.lock().await;
            let now = Instant::now();
            let delay = next
                .saturating_duration_since(now)
                .saturating_sub(REFILL_INTERVAL * (BURST_CREDITS - credits));
            if !delay.is_zero() {
                sleep_until(now + delay).await;
            }
            let slot = Arc::clone(&self.active)
                .acquire_owned()
                .await
                .map_err(|_| QueryError::HistoryProofLimitReached)?;
            *next = (*next).max(Instant::now()) + REFILL_INTERVAL * credits;
            drop(next);
            Ok((place, slot))
        })
        .await
        .map_err(|_| QueryError::HistoryProofLimitReached)?
    }

    pub(crate) async fn run<T: Send + 'static>(
        &self,
        rows: usize,
        read: impl Future<Output = Result<T, QueryError>> + Send + 'static,
    ) -> Result<T, QueryError> {
        self.run_on(self.mode, rows, read).await
    }

    /// Witness pages require a blocking worker even with an asynchronous reader.
    pub(crate) async fn run_blocking<T: Send + 'static>(
        &self,
        rows: usize,
        read: impl Future<Output = Result<T, QueryError>> + Send + 'static,
    ) -> Result<T, QueryError> {
        self.run_on(HistoryReadMode::Blocking, rows, read).await
    }

    async fn run_on<T: Send + 'static>(
        &self,
        mode: HistoryReadMode,
        rows: usize,
        read: impl Future<Output = Result<T, QueryError>> + Send + 'static,
    ) -> Result<T, QueryError> {
        let permit = self.acquire(rows).await?;
        // Dropping a PostgreSQL future cannot confirm that its statement stopped.
        // The worker owns both permits even when the caller drops the join handle.
        let worker = async move {
            let _permit = permit;
            read.await
        }
        .in_current_span();
        let task = match mode {
            HistoryReadMode::Async => tokio::spawn(worker),
            HistoryReadMode::Blocking => {
                tokio::task::spawn_blocking(move || crate::read_on_blocking_thread(worker))
            }
        };
        task.await.map_err(|error| QueryError::BlockingTaskFailed {
            reason: error.to_string(),
        })?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;
    use tokio::sync::oneshot;

    #[tokio::test(start_paused = true)]
    async fn a_burst_is_immediate_then_only_started_reads_spend_credit() -> Result<(), QueryError> {
        let limit = HistoryReadLimit::new(HistoryReadMode::Async);
        for _ in 0..2 {
            let start = Instant::now();
            for _ in 0..BURST_CREDITS {
                drop(limit.acquire(1).await?);
            }
            assert_eq!(Instant::now(), start);
            let mut cancelled = Box::pin(limit.acquire(1));
            assert!(futures_util::poll!(&mut cancelled).is_pending());
            assert_eq!(limit.active.available_permits(), ACTIVE);
            drop(cancelled);
            for count in 1..=4 {
                drop(limit.acquire(1).await?);
                assert_eq!(start.elapsed(), REFILL_INTERVAL * count);
            }
            tokio::time::advance(REFILL_INTERVAL * (BURST_CREDITS + 1)).await;
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn large_proofs_and_header_reads_share_one_budget() -> Result<(), QueryError> {
        let limit = HistoryReadLimit::new(HistoryReadMode::Async);
        let start = Instant::now();
        for rows in [97, 128, 300, 528] {
            drop(limit.acquire(rows).await?);
        }
        assert_eq!(Instant::now(), start);
        let mut cancelled = Box::pin(limit.acquire(528));
        assert!(futures_util::poll!(&mut cancelled).is_pending());
        drop(cancelled);
        for (rows, credits) in [
            (1, 1),
            (32, 2),
            (33, 4),
            (64, 6),
            (65, 9),
            (96, 12),
            (97, 16),
        ] {
            drop(limit.acquire(rows).await?);
            assert_eq!(start.elapsed(), REFILL_INTERVAL * credits);
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn queue_is_bounded_and_releases_waiters_on_timeout_or_cancellation()
    -> Result<(), QueryError> {
        let limit = HistoryReadLimit::new(HistoryReadMode::Async);
        let mut active = Vec::new();
        for _ in 0..ACTIVE {
            active.push(limit.acquire(1).await?);
        }
        let mut waiting = Vec::new();
        for _ in 0..WAITERS {
            let mut waiter = Box::pin(limit.acquire(1));
            assert!(futures_util::poll!(&mut waiter).is_pending());
            waiting.push(waiter);
        }
        let mut excess = Box::pin(limit.acquire(1));
        assert!(matches!(
            futures_util::poll!(&mut excess),
            Poll::Ready(Err(QueryError::HistoryProofLimitReached))
        ));
        drop(waiting.pop());
        assert_eq!(limit.capacity.available_permits(), 1);
        let first = waiting.remove(0);
        drop(active.pop());
        let first = first.await?;
        for waiter in waiting {
            assert!(matches!(
                waiter.await,
                Err(QueryError::HistoryProofLimitReached)
            ));
        }
        drop(active);
        drop(first);
        assert_eq!(limit.capacity.available_permits(), ACTIVE + WAITERS);
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_requests_hold_their_slots_until_the_storage_read_finishes()
    -> Result<(), Box<dyn std::error::Error>> {
        for mode in [HistoryReadMode::Async, HistoryReadMode::Blocking] {
            let limit = HistoryReadLimit::new(mode);
            let (entered, started) = oneshot::channel();
            let (release, finish) = oneshot::channel::<()>();
            let mut read = Box::pin(limit.run(1, async move {
                let _ = entered.send(());
                let _ = finish.await;
                Ok(())
            }));
            assert!(futures_util::poll!(&mut read).is_pending());
            started.await?;
            drop(read);
            assert_eq!(limit.active.available_permits(), ACTIVE - 1, "{mode:?}");
            assert_eq!(limit.capacity.available_permits(), ACTIVE + WAITERS - 1);
            let _ = release.send(());
            let _all = tokio::time::timeout(
                Duration::from_secs(5),
                limit.active.acquire_many(u32::try_from(ACTIVE)?),
            )
            .await??;
            assert_eq!(limit.capacity.available_permits(), ACTIVE + WAITERS);
        }
        Ok(())
    }
}
