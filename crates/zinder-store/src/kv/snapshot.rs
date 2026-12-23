//! Bounded `RocksDB` read-snapshot tracking and shared blocking I/O executor.
//!
//! Single-process serving shares primary `RocksDB` handles directly across
//! concurrent readers and the single writer. Every read acquires a short-lived
//! `Snapshot` through [`ReadSnapshotTracker`] so compaction can never be pinned
//! indefinitely by a long-lived range stream or stalled scan.

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use rust_rocksdb::{DB, ReadOptions, Snapshot};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Default upper bound on how long a single `RocksDB` read snapshot may stay
/// open before reads fail closed and release it for compaction.
pub const DEFAULT_MAX_READ_SNAPSHOT_LIFETIME: Duration = Duration::from_secs(60);

/// Tracks active `RocksDB` read snapshots and enforces a hard lifetime bound.
#[derive(Debug)]
pub struct ReadSnapshotTracker {
    max_lifetime: Duration,
    active: AtomicUsize,
    expired_total: AtomicU64,
    acquired_total: AtomicU64,
}

impl ReadSnapshotTracker {
    /// Creates a tracker enforcing `max_lifetime` on every acquired snapshot.
    #[must_use]
    pub fn new(max_lifetime: Duration) -> Self {
        Self {
            max_lifetime: if max_lifetime.is_zero() {
                Duration::from_millis(1)
            } else {
                max_lifetime
            },
            active: AtomicUsize::new(0),
            expired_total: AtomicU64::new(0),
            acquired_total: AtomicU64::new(0),
        }
    }

    /// Returns the configured maximum snapshot lifetime.
    #[must_use]
    pub const fn max_lifetime(&self) -> Duration {
        self.max_lifetime
    }

    /// Returns how many read snapshots are currently open.
    #[must_use]
    pub fn active_count(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    /// Returns how many read snapshots have expired past [`Self::max_lifetime`].
    #[must_use]
    pub fn expired_count(&self) -> u64 {
        self.expired_total.load(Ordering::Acquire)
    }

    /// Returns how many read snapshots have been acquired in total.
    #[must_use]
    pub fn acquired_count(&self) -> u64 {
        self.acquired_total.load(Ordering::Acquire)
    }

    /// Acquires a bounded snapshot of `db`.
    ///
    /// Dropping the returned guard immediately releases the `RocksDB` snapshot
    /// and updates the active snapshot gauge.
    #[must_use]
    pub fn acquire<'db>(&self, db: &'db DB) -> BoundedReadSnapshot<'db, '_> {
        let snapshot = db.snapshot();
        let created_at = Instant::now();
        let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.acquired_total.fetch_add(1, Ordering::Relaxed);
        record_active_snapshots(active);
        BoundedReadSnapshot {
            snapshot,
            tracker: self,
            created_at,
            deadline: created_at + self.max_lifetime,
            counted_expired: AtomicBool::new(false),
        }
    }

    fn record_expired(&self) {
        self.expired_total.fetch_add(1, Ordering::AcqRel);
        metrics::counter!("zinder_rocksdb_expired_read_snapshots_total").increment(1);
    }

    fn release(&self) {
        let active = self.active.fetch_sub(1, Ordering::AcqRel).saturating_sub(1);
        record_active_snapshots(active);
    }
}

impl Default for ReadSnapshotTracker {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_READ_SNAPSHOT_LIFETIME)
    }
}

fn record_active_snapshots(active: usize) {
    #[expect(
        clippy::cast_precision_loss,
        reason = "snapshot count gauge values fit comfortably within f64 exact integer range"
    )]
    let active_f64 = active as f64;
    metrics::gauge!("zinder_rocksdb_active_read_snapshots").set(active_f64);
}

/// RAII guard owning one `RocksDB` snapshot bounded by [`ReadSnapshotTracker`].
pub struct BoundedReadSnapshot<'db, 'tracker> {
    snapshot: Snapshot<'db>,
    tracker: &'tracker ReadSnapshotTracker,
    created_at: Instant,
    deadline: Instant,
    counted_expired: AtomicBool,
}

/// Lifetime-erased handle to a [`BoundedReadSnapshot`] so internal storage
/// contexts can bind `ReadOptions` and enforce mid-scan expiration with one
/// borrow lifetime.
pub(crate) trait SnapshotReadContext: Sync {
    fn bind_read_options(&self, options: ReadOptions) -> ReadOptions;
    fn check_expired(&self) -> Result<(), Duration>;
    fn max_lifetime(&self) -> Duration;
}

impl SnapshotReadContext for BoundedReadSnapshot<'_, '_> {
    fn bind_read_options(&self, options: ReadOptions) -> ReadOptions {
        Self::bind_read_options(self, options)
    }

    fn check_expired(&self) -> Result<(), Duration> {
        self.check_alive()
    }

    fn max_lifetime(&self) -> Duration {
        self.tracker.max_lifetime()
    }
}

impl<'db> BoundedReadSnapshot<'db, '_> {
    /// Returns the underlying `RocksDB` snapshot.
    #[must_use]
    pub const fn snapshot(&self) -> &Snapshot<'db> {
        &self.snapshot
    }

    /// Returns a copy of `options` bound to this snapshot.
    #[must_use]
    pub fn bind_read_options(&self, mut options: ReadOptions) -> ReadOptions {
        options.set_snapshot(&self.snapshot);
        options
    }

    /// Returns how long this snapshot has been held.
    #[must_use]
    pub fn elapsed(&self) -> Duration {
        self.created_at.elapsed()
    }

    /// Checks whether this snapshot is still within its lifetime bound.
    ///
    /// # Errors
    ///
    /// Returns the elapsed duration once the snapshot exceeds the tracker's
    /// maximum lifetime.
    pub fn check_expired(&self) -> Result<(), Duration> {
        self.check_alive()
    }

    /// Checks whether this snapshot is still within its lifetime bound.
    ///
    /// # Errors
    ///
    /// Returns the elapsed duration once the snapshot exceeds the tracker's
    /// maximum lifetime.
    pub fn check_alive(&self) -> Result<(), Duration> {
        let now = Instant::now();
        if now >= self.deadline {
            if !self.counted_expired.swap(true, Ordering::AcqRel) {
                self.tracker.record_expired();
            }
            return Err(now.saturating_duration_since(self.created_at));
        }
        Ok(())
    }
}

impl Drop for BoundedReadSnapshot<'_, '_> {
    fn drop(&mut self) {
        self.tracker.release();
    }
}

/// Shared bounded concurrency gate for single-process blocking `RocksDB` reads.
#[derive(Clone, Debug)]
pub struct BoundedIoExecutor {
    permits: Arc<Semaphore>,
    max_concurrency: usize,
}

impl BoundedIoExecutor {
    /// Creates an executor permitting at most `max_concurrency` concurrent
    /// blocking storage operations.
    #[must_use]
    pub fn new(max_concurrency: usize) -> Self {
        let max_concurrency = max_concurrency.max(1);
        Self {
            permits: Arc::new(Semaphore::new(max_concurrency)),
            max_concurrency,
        }
    }

    /// Returns the configured concurrency ceiling.
    #[must_use]
    pub const fn max_concurrency(&self) -> usize {
        self.max_concurrency
    }

    /// Returns how many permits are currently available.
    #[must_use]
    pub fn available_permits(&self) -> usize {
        self.permits.available_permits()
    }

    /// Runs `operation` on Tokio's blocking pool under one shared permit.
    ///
    /// # Errors
    ///
    /// Returns an error if the semaphore is closed or the blocking task fails
    /// to join.
    pub async fn run_blocking<Output, Operation>(
        &self,
        operation: Operation,
    ) -> Result<Output, tokio::task::JoinError>
    where
        Output: Send + 'static,
        Operation: FnOnce() -> Output + Send + 'static,
    {
        let permit = self.acquire_permit().await;
        let span = tracing::Span::current();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            span.in_scope(operation)
        })
        .await
    }

    fn acquire_permit(&self) -> impl Future<Output = Option<OwnedSemaphorePermit>> + Send + '_ {
        let permits = Arc::clone(&self.permits);
        async move { permits.acquire_owned().await.ok() }
    }
}

impl Default for BoundedIoExecutor {
    fn default() -> Self {
        let cpus = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
        Self::new((cpus * 4).clamp(8, 64))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tempfile::TempDir;

    use super::{BoundedIoExecutor, ReadSnapshotTracker};
    use crate::{
        RocksDbResourceBudget,
        kv::{RocksDbOpenRole, open_bounded_rocksdb},
    };

    #[test]
    fn bounded_read_snapshot_expires_and_releases_active_count()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = TempDir::new()?;
        let db_path = temp.path().join("db");
        let open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary { path: &db_path },
            RocksDbResourceBudget::for_local_tests(),
            |_, _| Vec::new(),
        )?;
        let db = &open.db;
        let tracker = ReadSnapshotTracker::new(Duration::from_millis(20));

        assert_eq!(tracker.active_count(), 0);
        assert_eq!(tracker.expired_count(), 0);

        let guard = tracker.acquire(db);
        assert_eq!(tracker.active_count(), 1);
        assert!(guard.check_alive().is_ok());

        std::thread::sleep(Duration::from_millis(30));
        assert!(guard.check_alive().is_err());
        assert_eq!(tracker.expired_count(), 1);
        // Repeated checks on the same expired guard only count once.
        assert!(guard.check_alive().is_err());
        assert_eq!(tracker.expired_count(), 1);

        drop(guard);
        assert_eq!(tracker.active_count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn bounded_io_executor_runs_blocking_work_and_returns_permit()
    -> Result<(), Box<dyn std::error::Error>> {
        let executor = BoundedIoExecutor::new(2);
        assert_eq!(executor.max_concurrency(), 2);
        assert_eq!(executor.available_permits(), 2);

        let value = executor.run_blocking(|| 42_u64).await?;
        assert_eq!(value, 42);
        assert_eq!(executor.available_permits(), 2);
        Ok(())
    }
}
