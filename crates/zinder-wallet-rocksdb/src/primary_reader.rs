//! Shared single-process primary publication and bounded snapshot reads for
//! `RocksDbWalletStore`.

use std::{
    collections::VecDeque,
    num::NonZeroU16,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use arc_swap::ArcSwap;
use parking_lot::Mutex;
use rust_rocksdb::{Direction, IteratorMode, ReadOptions};
use tokio::sync::watch;
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, Network, TransparentLockHash, TransparentOutPoint,
    TransparentOutpointSpendStatus,
};
use zinder_store::{BoundedRocksDbOpen, ReadSnapshotTracker};
use zinder_wallet_projection::{
    StoredWalletSpentOutput, StoredWalletUnspentOutput, WalletAddressBalance,
    WalletAddressTransaction, WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletOutpointKey,
    WalletProjectionReadyEvidence, WalletSpentOutput, WalletUnspentOutput,
};

use crate::{
    RocksDbWalletError, RocksDbWalletStore,
    store::{
        ADDRESS_UNSPENT_KEY_BYTES, TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY,
        TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY, TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY,
        TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
        TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY, address_prefix_read_options, column_family,
    },
};

/// Default retention window for replaced wallet epoch snapshots across
/// ordinary block appends.
pub(crate) const DEFAULT_WALLET_EPOCH_PIN_RETENTION: Duration = Duration::from_secs(60);

/// Default upper bound on retained pre-append wallet `RocksDB` snapshots.
pub(crate) const DEFAULT_MAX_RETAINED_WALLET_EPOCHS: usize = 16;

/// Maximum scoped worker threads serving retained wallet snapshot reads.
const MAX_RETAINED_SNAPSHOT_WORKERS: usize = 4;

/// Bounded queue depth for retained snapshot read jobs dispatched by the owner thread.
const MAX_RETAINED_SNAPSHOT_QUEUE: usize = 64;

/// Lifetime-erased handle to either a per-call `BoundedReadSnapshot` (current
/// epoch fast path) or a retained pre-append `RocksDB` snapshot hosted on the
/// dedicated snapshot-owner thread.
pub(crate) trait WalletSnapshotBinder {
    fn bind_read_options(&self, options: ReadOptions) -> ReadOptions;
    fn check_expired(&self) -> Result<(), RocksDbWalletError>;
}

struct BoundedSnapshotAdapter<'a, 'db, 't> {
    snap: &'a zinder_store::BoundedReadSnapshot<'db, 't>,
    max_lifetime: Duration,
}

impl WalletSnapshotBinder for BoundedSnapshotAdapter<'_, '_, '_> {
    fn bind_read_options(&self, options: ReadOptions) -> ReadOptions {
        self.snap.bind_read_options(options)
    }

    fn check_expired(&self) -> Result<(), RocksDbWalletError> {
        self.snap
            .check_expired()
            .map_err(|elapsed| RocksDbWalletError::SnapshotExpired {
                max_lifetime: self.max_lifetime,
                elapsed,
            })
    }
}

struct RetainedSnapshotAdapter<'a, 'db> {
    snap: &'a rust_rocksdb::Snapshot<'db>,
    expires_at: Instant,
    max_lifetime: Duration,
    started_at: Instant,
}

impl WalletSnapshotBinder for RetainedSnapshotAdapter<'_, '_> {
    fn bind_read_options(&self, mut options: ReadOptions) -> ReadOptions {
        options.set_snapshot(self.snap);
        options
    }

    fn check_expired(&self) -> Result<(), RocksDbWalletError> {
        let now = Instant::now();
        if now >= self.expires_at {
            return Err(RocksDbWalletError::SnapshotExpired {
                max_lifetime: self.max_lifetime,
                elapsed: now.saturating_duration_since(self.started_at),
            });
        }
        Ok(())
    }
}

type RetainedSnapshotOp = Box<
    dyn FnOnce(&BoundedRocksDbOpen, &dyn WalletSnapshotBinder) -> Result<(), RocksDbWalletError>
        + Send,
>;

enum SnapshotOwnerCmd {
    Capture {
        epoch_gen: u64,
        ack: mpsc::SyncSender<()>,
    },
    MarkSuperseded {
        epoch_gen: u64,
        superseded_at: Instant,
        ack: mpsc::SyncSender<()>,
    },
    InvalidateAll {
        ack: mpsc::SyncSender<()>,
    },
    InvalidateAllNoAck,
    WithSnapshot {
        epoch_gen: u64,
        call_started: Instant,
        call_deadline: Instant,
        max_call_lifetime: Duration,
        op: RetainedSnapshotOp,
        ack: mpsc::SyncSender<Result<(), RocksDbWalletError>>,
    },
    ActiveCount {
        ack: mpsc::SyncSender<usize>,
    },
    Shutdown,
}

struct RetainedWalletSnapshot<'db> {
    epoch_gen: u64,
    snapshot: rust_rocksdb::Snapshot<'db>,
}

struct RetainedRingSlot<'db> {
    entry: Arc<RetainedWalletSnapshot<'db>>,
    superseded_at: Option<Instant>,
    expires_at: Option<Instant>,
}

struct WorkerJob<'db> {
    entry: Arc<RetainedWalletSnapshot<'db>>,
    expires_at: Instant,
    call_started: Instant,
    call_deadline: Instant,
    max_lifetime: Duration,
    open: Arc<BoundedRocksDbOpen>,
    op: RetainedSnapshotOp,
    ack: mpsc::SyncSender<Result<(), RocksDbWalletError>>,
}

struct ActiveWorkerGuard(Arc<AtomicUsize>);

impl Drop for ActiveWorkerGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct WalletRetainedSnapshotOwner {
    tx: Mutex<Option<mpsc::SyncSender<SnapshotOwnerCmd>>>,
    invalidate_pending: Arc<AtomicBool>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl WalletRetainedSnapshotOwner {
    #[expect(
        clippy::too_many_lines,
        reason = "scoped snapshot owner loop keeps immediate control commands decoupled from bounded worker execution"
    )]
    fn spawn(
        bounded_open: Arc<BoundedRocksDbOpen>,
        epoch_retention: Duration,
        max_retained_epochs: usize,
    ) -> Result<Arc<Self>, RocksDbWalletError> {
        let (tx, rx) = mpsc::sync_channel::<SnapshotOwnerCmd>(64);
        let invalidate_pending = Arc::new(AtomicBool::new(false));
        let invalidate_for_owner = Arc::clone(&invalidate_pending);
        let join = std::thread::Builder::new()
            .name("zinder-wallet-snap-owner".to_owned())
            .spawn(move || {
                let db = &bounded_open.db;
                std::thread::scope(|scope| {
                    let mut ring: VecDeque<RetainedRingSlot<'_>> = VecDeque::new();
                    let sweep = |ring: &mut VecDeque<RetainedRingSlot<'_>>, now: Instant| {
                        while ring.front().is_some_and(|slot| {
                            slot.expires_at.is_some_and(|expires| now >= expires)
                        }) {
                            ring.pop_front();
                        }
                    };
                    let (work_tx, work_rx) =
                        mpsc::sync_channel::<WorkerJob<'_>>(MAX_RETAINED_SNAPSHOT_QUEUE);
                    let work_rx = Arc::new(Mutex::new(work_rx));
                    let in_flight_jobs = Arc::new(AtomicUsize::new(0));
                    let mut workers_spawned = 0_usize;

                    let maybe_spawn_worker =
                        |workers_spawned: &mut usize| -> Result<(), std::io::Error> {
                            let need_worker = *workers_spawned == 0
                                || (*workers_spawned < MAX_RETAINED_SNAPSHOT_WORKERS
                                    && in_flight_jobs.load(Ordering::Acquire) >= *workers_spawned);
                            if !need_worker {
                                return Ok(());
                            }
                            let worker_rx = Arc::clone(&work_rx);
                            let worker_in_flight = Arc::clone(&in_flight_jobs);
                            std::thread::Builder::new()
                                .name("zinder-wallet-snap-worker".to_owned())
                                .spawn_scoped(scope, move || {
                                    loop {
                                        let job = {
                                            let receiver = worker_rx.lock();
                                            receiver.recv()
                                        };
                                        let Ok(job) = job else {
                                            break;
                                        };
                                        let _guard = ActiveWorkerGuard(Arc::clone(&worker_in_flight));
                                        let ack = job.ack.clone();
                                        let outcome = run_retained_job(job);
                                        let _ = ack.send(outcome);
                                    }
                                })?;
                            *workers_spawned += 1;
                            Ok(())
                        };

                    loop {
                        let next_cmd = rx.recv_timeout(Duration::from_secs(1));
                        if invalidate_for_owner.swap(false, Ordering::AcqRel) {
                            ring.clear();
                        }
                        match next_cmd {
                            Ok(SnapshotOwnerCmd::Capture { epoch_gen, ack }) => {
                                let now = Instant::now();
                                sweep(&mut ring, now);
                                if max_retained_epochs > 0 && !epoch_retention.is_zero() {
                                    ring.push_back(RetainedRingSlot {
                                        entry: Arc::new(RetainedWalletSnapshot {
                                            epoch_gen,
                                            snapshot: db.snapshot(),
                                        }),
                                        superseded_at: None,
                                        expires_at: None,
                                    });
                                    while ring.len() > max_retained_epochs {
                                        ring.pop_front();
                                    }
                                }
                                let _ = ack.send(());
                            }
                            Ok(SnapshotOwnerCmd::MarkSuperseded {
                                epoch_gen,
                                superseded_at,
                                ack,
                            }) => {
                                sweep(&mut ring, superseded_at);
                                if let Some(pos) = ring
                                    .iter()
                                    .rposition(|slot| slot.entry.epoch_gen == epoch_gen)
                                {
                                    let slot = &mut ring[pos];
                                    if slot.superseded_at.is_none() {
                                        slot.superseded_at = Some(superseded_at);
                                        slot.expires_at = Some(superseded_at + epoch_retention);
                                    }
                                }
                                let _ = ack.send(());
                            }
                            Ok(SnapshotOwnerCmd::InvalidateAll { ack }) => {
                                ring.clear();
                                let _ = ack.send(());
                            }
                            Ok(SnapshotOwnerCmd::InvalidateAllNoAck) => {
                                ring.clear();
                            }
                            Ok(SnapshotOwnerCmd::WithSnapshot {
                                epoch_gen,
                                call_started,
                                call_deadline,
                                max_call_lifetime,
                                op,
                                ack,
                            }) => {
                                let now = Instant::now();
                                sweep(&mut ring, now);
                                let Some(slot) = ring
                                    .iter()
                                    .rev()
                                    .find(|slot| slot.entry.epoch_gen == epoch_gen)
                                else {
                                    let _ = ack.send(Err(RocksDbWalletError::ReaderInvalidated {
                                        reason: "retained wallet epoch expired or displaced by reorg"
                                            .to_owned(),
                                    }));
                                    continue;
                                };
                                let (Some(_superseded_at), Some(expires_at)) =
                                    (slot.superseded_at, slot.expires_at)
                                else {
                                    let _ = ack.send(Err(RocksDbWalletError::ReaderInvalidated {
                                        reason: "retained wallet snapshot is not superseded yet"
                                            .to_owned(),
                                    }));
                                    continue;
                                };
                                let entry = Arc::clone(&slot.entry);
                                if let Err(source) = maybe_spawn_worker(&mut workers_spawned) {
                                    let _ = ack.send(Err(RocksDbWalletError::ReaderInvalidated {
                                        reason: format!(
                                            "failed to spawn wallet snapshot worker thread: {source}"
                                        ),
                                    }));
                                    continue;
                                }
                                let max_lifetime = max_call_lifetime.min(epoch_retention);
                                let job = WorkerJob {
                                    entry,
                                    expires_at,
                                    call_started,
                                    call_deadline,
                                    max_lifetime,
                                    open: Arc::clone(&bounded_open),
                                    op,
                                    ack,
                                };
                                in_flight_jobs.fetch_add(1, Ordering::AcqRel);
                                if let Err(err) = work_tx.try_send(job) {
                                    in_flight_jobs.fetch_sub(1, Ordering::AcqRel);
                                    let job = match err {
                                        mpsc::TrySendError::Full(job)
                                        | mpsc::TrySendError::Disconnected(job) => job,
                                    };
                                    let _ = job.ack.send(Err(
                                        RocksDbWalletError::ReaderInvalidated {
                                            reason: "wallet retained snapshot worker queue is full"
                                                .to_owned(),
                                        },
                                    ));
                                }
                            }
                            Ok(SnapshotOwnerCmd::ActiveCount { ack }) => {
                                sweep(&mut ring, Instant::now());
                                let _ = ack.send(ring.len());
                            }
                            Ok(SnapshotOwnerCmd::Shutdown)
                            | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                            Err(mpsc::RecvTimeoutError::Timeout) => {
                                sweep(&mut ring, Instant::now());
                            }
                        }
                    }
                    drop(work_tx);
                    // `std::thread::scope` joins all spawned worker threads before returning.
                });
            })
            .map_err(|source| RocksDbWalletError::ReaderInvalidated {
                reason: format!("failed to spawn wallet snapshot owner thread: {source}"),
            })?;
        Ok(Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            invalidate_pending,
            join: Mutex::new(Some(join)),
        }))
    }

    fn invalidate_all_best_effort(&self) {
        self.invalidate_pending.store(true, Ordering::Release);
        if let Some(sender) = self.tx.lock().as_ref() {
            let _ = sender.try_send(SnapshotOwnerCmd::InvalidateAllNoAck);
        }
    }

    fn send(&self, cmd: SnapshotOwnerCmd) -> Result<(), RocksDbWalletError> {
        let sender =
            self.tx
                .lock()
                .clone()
                .ok_or_else(|| RocksDbWalletError::ReaderInvalidated {
                    reason: "wallet retained snapshot owner is stopped".to_owned(),
                })?;
        sender
            .send(cmd)
            .map_err(|_| RocksDbWalletError::ReaderInvalidated {
                reason: "wallet retained snapshot owner disconnected".to_owned(),
            })
    }

    fn active_count(&self) -> usize {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if self
            .send(SnapshotOwnerCmd::ActiveCount { ack: ack_tx })
            .is_err()
        {
            return 0;
        }
        ack_rx.recv().unwrap_or(0)
    }

    fn shutdown_and_join(&self) {
        let tx = self.tx.lock().take();
        if let Some(tx) = tx {
            let _ = tx.send(SnapshotOwnerCmd::Shutdown);
        }
        let handle = self.join.lock().take();
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

impl Drop for WalletRetainedSnapshotOwner {
    fn drop(&mut self) {
        self.shutdown_and_join();
    }
}

fn run_retained_job(job: WorkerJob<'_>) -> Result<(), RocksDbWalletError> {
    let epoch_gen = job.entry.epoch_gen;
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        let expires_at = job.expires_at.min(job.call_deadline);
        let binder = RetainedSnapshotAdapter {
            snap: &job.entry.snapshot,
            expires_at,
            max_lifetime: job.max_lifetime,
            started_at: job.call_started,
        };
        binder.check_expired()?;
        let op_outcome = (job.op)(&job.open, &binder);
        binder.check_expired()?;
        op_outcome
    }));
    outcome.unwrap_or_else(|_| {
        tracing::error!(
            target: "zinder::wallet",
            event = "retained_snapshot_worker_panic",
            epoch_gen,
            "retained wallet snapshot worker panicked"
        );
        Err(RocksDbWalletError::ReaderInvalidated {
            reason: "wallet retained snapshot worker panicked".to_owned(),
        })
    })
}

/// Immutable metadata snapshot of one writer-published wallet epoch.
#[derive(Clone, Debug)]
pub struct WalletPublishedEpoch {
    /// Wallet READY evidence committed at this epoch.
    pub ready_evidence: WalletProjectionReadyEvidence,
    /// Even seqlock generation matching this committed epoch.
    pub epoch_gen: u64,
    /// Reorg generation matching this committed epoch; advances only on
    /// reorg/rollback invalidation, never on ordinary block appends.
    pub reorg_gen: u64,
    /// Monotonic timestamp when this epoch was published in-process.
    pub published_at: Instant,
}

struct RetainedWalletEpoch {
    epoch: Arc<WalletPublishedEpoch>,
    superseded_at: Instant,
}

/// Shared publication state updated by the single wallet projector writer.
#[derive(Clone)]
pub struct WalletPrimaryPublication {
    current: Arc<ArcSwap<WalletPublishedEpoch>>,
    retained_epochs: Arc<Mutex<VecDeque<RetainedWalletEpoch>>>,
    notify: Arc<watch::Sender<u64>>,
    epoch_gen: Arc<AtomicU64>,
    reorg_gen: Arc<AtomicU64>,
    poisoned: Arc<AtomicBool>,
    snapshots: Arc<ReadSnapshotTracker>,
    retained_owner: Arc<WalletRetainedSnapshotOwner>,
    epoch_retention: Duration,
    max_retained_epochs: usize,
}

impl WalletPrimaryPublication {
    pub(super) fn new(
        initial: WalletPublishedEpoch,
        snapshots: Arc<ReadSnapshotTracker>,
        bounded_open: Arc<BoundedRocksDbOpen>,
        epoch_retention: Duration,
        max_retained_epochs: usize,
    ) -> Result<Self, RocksDbWalletError> {
        let initial_gen = initial.epoch_gen;
        let initial_reorg_gen = initial.reorg_gen;
        let (notify, _) = watch::channel(initial_gen);
        let retained_owner =
            WalletRetainedSnapshotOwner::spawn(bounded_open, epoch_retention, max_retained_epochs)?;
        Ok(Self {
            current: Arc::new(ArcSwap::from_pointee(initial)),
            retained_epochs: Arc::new(Mutex::new(VecDeque::new())),
            notify: Arc::new(notify),
            epoch_gen: Arc::new(AtomicU64::new(initial_gen)),
            reorg_gen: Arc::new(AtomicU64::new(initial_reorg_gen)),
            poisoned: Arc::new(AtomicBool::new(false)),
            snapshots,
            retained_owner,
            epoch_retention,
            max_retained_epochs,
        })
    }

    /// Returns whether an unfinished write poisoned this publication.
    #[must_use]
    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    /// Marks the start of an atomic wallet transition write, capturing the
    /// pre-write snapshot on the owner thread when `retain_previous` is true.
    pub(super) fn begin_epoch_write_with_retention(
        &self,
        retain_previous: bool,
    ) -> Result<WalletEpochWriteGuard<'_>, RocksDbWalletError> {
        if self.is_poisoned() {
            return Err(RocksDbWalletError::ReaderInvalidated {
                reason: "wallet primary publication is poisoned after an incomplete write"
                    .to_owned(),
            });
        }
        let prev = self.epoch_gen.load(Ordering::Acquire);
        if (prev & 1) == 1 {
            self.poisoned.store(true, Ordering::Release);
            return Err(RocksDbWalletError::ReaderInvalidated {
                reason: "wallet primary write seqlock is already odd".to_owned(),
            });
        }
        if retain_previous {
            let previous = self.current.load_full();
            let (ack_tx, ack_rx) = mpsc::sync_channel(1);
            self.retained_owner.send(SnapshotOwnerCmd::Capture {
                epoch_gen: previous.epoch_gen,
                ack: ack_tx,
            })?;
            ack_rx
                .recv()
                .map_err(|_| RocksDbWalletError::ReaderInvalidated {
                    reason: "wallet retained snapshot capture failed".to_owned(),
                })?;
        }
        let odd = prev.wrapping_add(1);
        self.epoch_gen
            .compare_exchange(prev, odd, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| RocksDbWalletError::ReaderInvalidated {
                reason: "wallet primary write seqlock contention or incomplete write".to_owned(),
            })?;
        Ok(WalletEpochWriteGuard {
            epoch_gen: &self.epoch_gen,
            poisoned: &self.poisoned,
            retained_owner: &self.retained_owner,
            finished: false,
        })
    }

    /// Publishes an ordinary wallet append while retaining the superseded
    /// epoch snapshot on the owner thread within `epoch_retention`.
    pub(super) fn finish_epoch_append(
        &self,
        mut guard: WalletEpochWriteGuard<'_>,
        ready_evidence: WalletProjectionReadyEvidence,
    ) {
        let now = Instant::now();
        let previous = self.current.load_full();
        let current_reorg = self.reorg_gen.load(Ordering::Acquire);
        let next_gen = self.epoch_gen.load(Ordering::Acquire).wrapping_add(1);
        debug_assert_eq!(next_gen & 1, 0, "wallet epoch commit seqlock must be even");
        let next = WalletPublishedEpoch {
            ready_evidence,
            epoch_gen: next_gen,
            reorg_gen: current_reorg,
            published_at: now,
        };
        if self.max_retained_epochs > 0 && !self.epoch_retention.is_zero() {
            let (ack_tx, ack_rx) = mpsc::sync_channel(1);
            if self
                .retained_owner
                .send(SnapshotOwnerCmd::MarkSuperseded {
                    epoch_gen: previous.epoch_gen,
                    superseded_at: now,
                    ack: ack_tx,
                })
                .is_ok()
            {
                let _ = ack_rx.recv();
            }
            let mut ring = self.retained_epochs.lock();
            prune_retained_wallet_epochs(&mut ring, current_reorg, now, self.epoch_retention);
            ring.push_back(RetainedWalletEpoch {
                epoch: previous,
                superseded_at: now,
            });
            while ring.len() > self.max_retained_epochs {
                ring.pop_front();
            }
            drop(ring);
        }
        self.current.store(Arc::new(next));
        self.epoch_gen.store(next_gen, Ordering::Release);
        guard.finished = true;
        self.notify.send_replace(next_gen);
    }

    /// Publishes a reorg/rollback transition, bumping `reorg_gen` and
    /// immediately dropping all retained pre-reorg snapshots.
    pub(super) fn finish_epoch_reorg(
        &self,
        mut guard: WalletEpochWriteGuard<'_>,
        ready_evidence: WalletProjectionReadyEvidence,
    ) {
        let next_reorg = self
            .reorg_gen
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1);
        self.retained_epochs.lock().clear();
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if self
            .retained_owner
            .send(SnapshotOwnerCmd::InvalidateAll { ack: ack_tx })
            .is_ok()
        {
            let _ = ack_rx.recv();
        }
        let next_gen = self.epoch_gen.load(Ordering::Acquire).wrapping_add(1);
        debug_assert_eq!(next_gen & 1, 0, "wallet epoch commit seqlock must be even");
        let next = WalletPublishedEpoch {
            ready_evidence,
            epoch_gen: next_gen,
            reorg_gen: next_reorg,
            published_at: Instant::now(),
        };
        self.current.store(Arc::new(next));
        self.epoch_gen.store(next_gen, Ordering::Release);
        guard.finished = true;
        self.notify.send_replace(next_gen);
    }

    #[cfg(test)]
    pub(crate) fn test_with_snapshot_cmd(&self, epoch_gen: u64) -> Result<(), RocksDbWalletError> {
        let now = Instant::now();
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.retained_owner.send(SnapshotOwnerCmd::WithSnapshot {
            epoch_gen,
            call_started: now,
            call_deadline: now + Duration::from_secs(5),
            max_call_lifetime: Duration::from_secs(5),
            op: Box::new(|_, _| Ok(())),
            ack: ack_tx,
        })?;
        ack_rx
            .recv()
            .map_err(|_| RocksDbWalletError::ReaderInvalidated {
                reason: "wallet retained snapshot owner disconnected".to_owned(),
            })?
    }

    #[cfg(test)]
    pub(crate) fn test_capture_without_supersede(
        &self,
        epoch_gen: u64,
    ) -> Result<(), RocksDbWalletError> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.retained_owner.send(SnapshotOwnerCmd::Capture {
            epoch_gen,
            ack: ack_tx,
        })?;
        ack_rx
            .recv()
            .map_err(|_| RocksDbWalletError::ReaderInvalidated {
                reason: "wallet retained snapshot owner disconnected".to_owned(),
            })
    }

    /// Returns the number of live retained pre-append `RocksDB` snapshots.
    #[must_use]
    pub fn active_retained_snapshots(&self) -> usize {
        self.retained_owner.active_count()
    }

    /// Unified retention and identity check shared by `snapshot_at` and
    /// `with_bounded_snapshot`.
    fn validate_epoch_for_read(
        &self,
        epoch: &Arc<WalletPublishedEpoch>,
    ) -> Result<(), RocksDbWalletError> {
        if self.is_poisoned() {
            return Err(RocksDbWalletError::ReaderInvalidated {
                reason: "wallet primary publication is poisoned after an incomplete write"
                    .to_owned(),
            });
        }
        let current_reorg = self.reorg_gen.load(Ordering::Acquire);
        if epoch.reorg_gen != current_reorg {
            return Err(RocksDbWalletError::ReaderInvalidated {
                reason: "wallet primary epoch displaced by reorg".to_owned(),
            });
        }
        let current = self.current.load_full();
        if Arc::ptr_eq(&current, epoch) {
            return Ok(());
        }
        let now = Instant::now();
        let retained = {
            let mut ring = self.retained_epochs.lock();
            prune_retained_wallet_epochs(&mut ring, current_reorg, now, self.epoch_retention);
            ring.iter().rev().any(|entry| {
                Arc::ptr_eq(&entry.epoch, epoch)
                    && entry.epoch.reorg_gen == current_reorg
                    && now.saturating_duration_since(entry.superseded_at) <= self.epoch_retention
            })
        };
        if retained {
            Ok(())
        } else {
            Err(RocksDbWalletError::ReaderInvalidated {
                reason:
                    "wallet primary epoch exceeded retention window, was evicted, or belongs to another store"
                        .to_owned(),
            })
        }
    }

    /// Resolves `epoch_gen` from the current epoch or retained metadata ring.
    #[must_use]
    pub fn epoch_by_gen(&self, epoch_gen: u64) -> Option<Arc<WalletPublishedEpoch>> {
        if self.is_poisoned() {
            return None;
        }
        let now = Instant::now();
        let current_reorg = self.reorg_gen.load(Ordering::Acquire);
        let current = self.current.load_full();
        if current.epoch_gen == epoch_gen {
            return Some(current);
        }
        let mut ring = self.retained_epochs.lock();
        prune_retained_wallet_epochs(&mut ring, current_reorg, now, self.epoch_retention);
        ring.iter()
            .rev()
            .find(|entry| {
                entry.epoch.epoch_gen == epoch_gen
                    && entry.epoch.reorg_gen == current_reorg
                    && now.saturating_duration_since(entry.superseded_at) <= self.epoch_retention
            })
            .map(|entry| Arc::clone(&entry.epoch))
    }

    /// Returns the currently published wallet epoch metadata.
    #[must_use]
    pub fn current(&self) -> Arc<WalletPublishedEpoch> {
        self.current.load_full()
    }

    /// Subscribes to monotonic wallet epoch publication notifications.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.notify.subscribe()
    }

    /// Returns the shared bounded read-snapshot tracker.
    #[must_use]
    pub const fn snapshot_tracker(&self) -> &Arc<ReadSnapshotTracker> {
        &self.snapshots
    }
}

fn prune_retained_wallet_epochs(
    ring: &mut VecDeque<RetainedWalletEpoch>,
    current_reorg: u64,
    now: Instant,
    epoch_retention: Duration,
) {
    while ring.front().is_some_and(|entry| {
        entry.epoch.reorg_gen != current_reorg
            || now.saturating_duration_since(entry.superseded_at) > epoch_retention
    }) {
        ring.pop_front();
    }
}

pub(super) struct WalletEpochWriteGuard<'a> {
    epoch_gen: &'a AtomicU64,
    poisoned: &'a AtomicBool,
    retained_owner: &'a WalletRetainedSnapshotOwner,
    finished: bool,
}

impl Drop for WalletEpochWriteGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.poisoned.store(true, Ordering::Release);
            let _ = self.epoch_gen.load(Ordering::Acquire);
            self.retained_owner.invalidate_all_best_effort();
        }
    }
}

/// Cloneable handle granting direct in-process read access to the single
/// primary `RocksDbWalletStore` with zero secondary instances.
#[derive(Clone)]
pub struct WalletPrimaryShare {
    bounded_open: Arc<BoundedRocksDbOpen>,
    network: Network,
    publication: WalletPrimaryPublication,
}

impl WalletPrimaryShare {
    pub(super) fn from_store(
        store: &RocksDbWalletStore,
        publication: WalletPrimaryPublication,
    ) -> Self {
        Self {
            bounded_open: Arc::clone(&store.bounded_open),
            network: store.control.network,
            publication,
        }
    }

    /// Returns a snapshot reader bound to the currently published wallet epoch.
    #[must_use]
    pub fn current_snapshot(&self) -> RocksDbWalletPrimarySnapshot {
        let epoch = self.publication.current();
        RocksDbWalletPrimarySnapshot {
            share: self.clone(),
            epoch,
        }
    }

    /// Returns a snapshot reader bound to `epoch` if it belongs to this
    /// publication and remains current or retained within the retention window.
    #[must_use]
    pub fn snapshot_at(
        &self,
        epoch: Arc<WalletPublishedEpoch>,
    ) -> Option<RocksDbWalletPrimarySnapshot> {
        self.publication.validate_epoch_for_read(&epoch).ok()?;
        Some(RocksDbWalletPrimarySnapshot {
            share: self.clone(),
            epoch,
        })
    }

    /// Subscribes to monotonic wallet epoch publication notifications.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.publication.subscribe()
    }

    /// Returns the currently published wallet epoch metadata.
    #[must_use]
    pub fn current_epoch(&self) -> Arc<WalletPublishedEpoch> {
        self.publication.current()
    }

    /// Returns the shared bounded read-snapshot tracker.
    #[must_use]
    pub const fn snapshot_tracker(&self) -> &Arc<ReadSnapshotTracker> {
        self.publication.snapshot_tracker()
    }

    /// Returns the number of live retained pre-append `RocksDB` snapshots.
    #[must_use]
    pub fn active_retained_snapshots(&self) -> usize {
        self.publication.active_retained_snapshots()
    }

    /// Returns the admitted wallet network.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.network
    }
}

/// Immutable epoch-bound reader backed directly by the wallet primary store
/// and short-lived bounded `RocksDB` snapshots.
#[derive(Clone)]
pub struct RocksDbWalletPrimarySnapshot {
    share: WalletPrimaryShare,
    epoch: Arc<WalletPublishedEpoch>,
}

impl RocksDbWalletPrimarySnapshot {
    /// Returns the captured READY evidence for this epoch.
    #[must_use]
    pub fn ready_evidence(&self) -> &WalletProjectionReadyEvidence {
        &self.epoch.ready_evidence
    }

    /// Returns the admitted network.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.share.network
    }

    /// Returns the shared bounded read-snapshot tracker.
    #[must_use]
    pub const fn snapshot_tracker(&self) -> &Arc<ReadSnapshotTracker> {
        self.share.snapshot_tracker()
    }

    #[cfg(test)]
    pub(crate) fn with_bounded_snapshot<Output: Send + 'static>(
        &self,
        operation: impl FnOnce(
            &BoundedRocksDbOpen,
            &dyn WalletSnapshotBinder,
        ) -> Result<Output, RocksDbWalletError>
        + Send
        + 'static,
    ) -> Result<Output, RocksDbWalletError> {
        self.with_bounded_snapshot_inner(operation)
    }

    #[cfg(not(test))]
    fn with_bounded_snapshot<Output: Send + 'static>(
        &self,
        operation: impl FnOnce(
            &BoundedRocksDbOpen,
            &dyn WalletSnapshotBinder,
        ) -> Result<Output, RocksDbWalletError>
        + Send
        + 'static,
    ) -> Result<Output, RocksDbWalletError> {
        self.with_bounded_snapshot_inner(operation)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "fast-path seqlock check and retained owner fallback share one closure lifetime"
    )]
    fn with_bounded_snapshot_inner<Output: Send + 'static>(
        &self,
        operation: impl FnOnce(
            &BoundedRocksDbOpen,
            &dyn WalletSnapshotBinder,
        ) -> Result<Output, RocksDbWalletError>
        + Send
        + 'static,
    ) -> Result<Output, RocksDbWalletError> {
        self.share
            .publication
            .validate_epoch_for_read(&self.epoch)?;
        let expected_gen = self.epoch.epoch_gen;
        let current_reorg = self.share.publication.reorg_gen.load(Ordering::Acquire);
        let max_lifetime = self.share.publication.snapshots.max_lifetime();
        let gen_before = self.share.publication.epoch_gen.load(Ordering::Acquire);
        if (gen_before & 1) == 1 {
            return Err(RocksDbWalletError::ReaderInvalidated {
                reason: "wallet primary write in progress or incomplete".to_owned(),
            });
        }
        if gen_before == expected_gen {
            let snapshot = self
                .share
                .publication
                .snapshots
                .acquire(&self.share.bounded_open.db);
            let gen_after = self.share.publication.epoch_gen.load(Ordering::Acquire);
            if self.share.publication.is_poisoned() {
                drop(snapshot);
                return Err(RocksDbWalletError::ReaderInvalidated {
                    reason: "wallet primary publication is poisoned after an incomplete write"
                        .to_owned(),
                });
            }
            if gen_after == gen_before
                && self.share.publication.reorg_gen.load(Ordering::Acquire) == current_reorg
            {
                let adapter = BoundedSnapshotAdapter {
                    snap: &snapshot,
                    max_lifetime,
                };
                let outcome = operation(&self.share.bounded_open, &adapter);
                if let Err(elapsed) = snapshot.check_alive() {
                    return Err(RocksDbWalletError::SnapshotExpired {
                        max_lifetime,
                        elapsed,
                    });
                }
                return outcome;
            }
            drop(snapshot);
            if (gen_after & 1) == 1 {
                return Err(RocksDbWalletError::ReaderInvalidated {
                    reason: "wallet primary write raced with snapshot acquisition".to_owned(),
                });
            }
            if self.share.publication.reorg_gen.load(Ordering::Acquire) != current_reorg {
                return Err(RocksDbWalletError::ReaderInvalidated {
                    reason: "wallet primary reorg raced with snapshot acquisition".to_owned(),
                });
            }
        }
        self.share
            .publication
            .validate_epoch_for_read(&self.epoch)?;
        let call_started = Instant::now();
        let call_deadline = call_started + max_lifetime;
        let slot: Arc<Mutex<Option<Result<Output, RocksDbWalletError>>>> =
            Arc::new(Mutex::new(None));
        let slot_for_owner = Arc::clone(&slot);
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.share
            .publication
            .retained_owner
            .send(SnapshotOwnerCmd::WithSnapshot {
                epoch_gen: expected_gen,
                call_started,
                call_deadline,
                max_call_lifetime: max_lifetime,
                op: Box::new(move |open, binder| {
                    let outcome = operation(open, binder);
                    *slot_for_owner.lock() = Some(outcome);
                    Ok(())
                }),
                ack: ack_tx,
            })?;
        let owner_res = ack_rx
            .recv()
            .map_err(|_| RocksDbWalletError::ReaderInvalidated {
                reason: "wallet retained snapshot owner disconnected".to_owned(),
            })?;
        owner_res?;
        slot.lock()
            .take()
            .ok_or_else(|| RocksDbWalletError::ReaderInvalidated {
                reason: "wallet retained snapshot produced no result".to_owned(),
            })?
    }

    /// Reads one current unspent output by exact outpoint.
    pub fn find_unspent_output(
        &self,
        outpoint: TransparentOutPoint,
    ) -> Result<Option<WalletUnspentOutput>, RocksDbWalletError> {
        self.with_bounded_snapshot(move |open, snap| {
            let key = WalletOutpointKey::new(outpoint);
            let family = column_family(open, TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY)?;
            let ro = snap.bind_read_options(zinder_store::cached_point_read_options());
            let Some(encoded) = open
                .db
                .get_cf_opt(&family, key.as_bytes(), &ro)
                .map_err(|source| RocksDbWalletError::rocksdb("primary unspent read", source))?
            else {
                return Ok(None);
            };
            let stored = StoredWalletUnspentOutput::decode_value(key, &encoded)?;
            let block_hash =
                require_block_hash_with_snapshot(open, snap, stored.created_at.block_height)?;
            Ok(Some(stored.into_unspent(block_hash)))
        })
    }

    /// Reads one historical spent output by exact outpoint.
    pub fn find_spent_output(
        &self,
        outpoint: TransparentOutPoint,
    ) -> Result<Option<WalletSpentOutput>, RocksDbWalletError> {
        self.with_bounded_snapshot(move |open, snap| {
            let key = WalletOutpointKey::new(outpoint);
            let family = column_family(open, TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY)?;
            let ro = snap.bind_read_options(zinder_store::cached_point_read_options());
            let Some(encoded) = open
                .db
                .get_cf_opt(&family, key.as_bytes(), &ro)
                .map_err(|source| RocksDbWalletError::rocksdb("primary spent read", source))?
            else {
                return Ok(None);
            };
            let stored = StoredWalletSpentOutput::decode_value(&encoded)?;
            let spent_hash =
                require_block_hash_with_snapshot(open, snap, stored.spent_at.block_height)?;
            Ok(Some(stored.into_spent(spent_hash)))
        })
    }

    /// Reads spend statuses for `outpoints` in input order using batched
    /// snapshot-bound `MultiGet` lookups.
    #[expect(
        clippy::too_many_lines,
        reason = "batched snapshot-bound spend-status lookup keeps unspent/spent MultiGet pairing in one closure"
    )]
    pub fn outpoint_spend_statuses(
        &self,
        outpoints: &[TransparentOutPoint],
        stop_at_first_not_found: bool,
    ) -> Result<Vec<TransparentOutpointSpendStatus>, RocksDbWalletError> {
        if outpoints.is_empty() {
            return Ok(Vec::new());
        }
        let outpoints = outpoints.to_vec();
        self.with_bounded_snapshot(move |open, snap| {
            let unspent_family = column_family(open, TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY)?;
            let ro = snap.bind_read_options(zinder_store::cached_point_read_options());
            let keys: Vec<WalletOutpointKey> = outpoints
                .iter()
                .copied()
                .map(WalletOutpointKey::new)
                .collect();
            let unspent_rows = open.db.batched_multi_get_cf_slice_opt(
                &unspent_family,
                keys.iter().map(|key| key.as_bytes().as_slice()),
                false,
                &ro,
            );
            let mut not_unspent_indices = Vec::new();
            for (index, row) in unspent_rows.iter().enumerate() {
                if matches!(row, Ok(None)) {
                    not_unspent_indices.push(index);
                }
            }
            let spent_rows = if not_unspent_indices.is_empty() {
                Vec::new()
            } else {
                let spent_family = column_family(open, TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY)?;
                open.db.batched_multi_get_cf_slice_opt(
                    &spent_family,
                    not_unspent_indices
                        .iter()
                        .map(|&index| keys[index].as_bytes().as_slice()),
                    false,
                    &ro,
                )
            };
            let mut spent_by_pos = not_unspent_indices.into_iter().zip(spent_rows);
            let mut current_spent = spent_by_pos.next();
            let mut statuses = Vec::with_capacity(outpoints.len());
            for (index, (key, unspent_row)) in keys.iter().zip(unspent_rows).enumerate() {
                snap.check_expired()?;
                let unspent = unspent_row.map_err(|source| {
                    RocksDbWalletError::rocksdb("primary batched unspent read", source)
                })?;
                if let Some(encoded) = unspent {
                    let _ = StoredWalletUnspentOutput::decode_value(*key, &encoded)?;
                    statuses.push(TransparentOutpointSpendStatus::Unspent);
                    continue;
                }
                let spent_entry = match current_spent.take() {
                    Some((pos, row)) if pos == index => {
                        current_spent = spent_by_pos.next();
                        row
                    }
                    other => {
                        let _ = other;
                        return Err(RocksDbWalletError::AdmissionChanged {
                            reason: "primary spend-status batch misalignment",
                        });
                    }
                };
                let spent_bytes = spent_entry.map_err(|source| {
                    RocksDbWalletError::rocksdb("primary batched spent read", source)
                })?;
                if let Some(encoded) = spent_bytes {
                    let stored = StoredWalletSpentOutput::decode_value(&encoded)?;
                    let spent_hash =
                        require_block_hash_with_snapshot(open, snap, stored.spent_at.block_height)?;
                    statuses.push(TransparentOutpointSpendStatus::SpentBy {
                        transaction_id: stored.spent_at.transaction_id,
                        input_kind: stored.input_kind,
                        input_index: stored.input_index,
                        block: zinder_core::BlockId::new(stored.spent_at.block_height, spent_hash),
                    });
                } else {
                    statuses.push(TransparentOutpointSpendStatus::NotFound);
                    if stop_at_first_not_found {
                        break;
                    }
                }
            }
            Ok(statuses)
        })
    }

    /// Reads one bounded page of current outputs for an address.
    pub fn address_unspent_outputs_page(
        &self,
        lock_hash: TransparentLockHash,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, RocksDbWalletError> {
        self.address_unspent_outputs_page_from_height(
            lock_hash,
            BlockHeight::new(0),
            after,
            page_size,
        )
    }

    /// Reads one bounded page of current outputs for an address at or above `start_height`.
    #[expect(
        clippy::too_many_lines,
        reason = "prefix-bounded snapshot page scan keeps key decoding, continuation handling, and block-hash lookup together"
    )]
    pub fn address_unspent_outputs_page_from_height(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, RocksDbWalletError> {
        if after.is_some_and(|key| key.lock_hash() != lock_hash) {
            return Err(RocksDbWalletError::ContinuationAddressMismatch {
                index: TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
            });
        }
        self.with_bounded_snapshot(move |open, snap| {
            let family = column_family(open, TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY)?;
            let address_prefix = lock_hash.as_bytes();
            let lower_bound =
                WalletAddressUnspentOutputKey::first_at_or_after(lock_hash, start_height);
            let start = after
                .as_ref()
                .map_or(lower_bound.as_bytes().as_slice(), |key| {
                    key.as_bytes().as_slice()
                });
            let mut ro = snap.bind_read_options(address_prefix_read_options());
            ro.set_iterate_upper_bound(
                [
                    address_prefix.as_slice(),
                    &[u8::MAX; ADDRESS_UNSPENT_KEY_BYTES],
                ]
                .concat(),
            );
            let mut index_keys = Vec::with_capacity(usize::from(page_size.get()));
            let mut more_rows = false;
            for row in
                open.db
                    .iterator_cf_opt(&family, ro, IteratorMode::From(start, Direction::Forward))
            {
                snap.check_expired()?;
                let (key_bytes, encoded_index) = row.map_err(|source| {
                    RocksDbWalletError::rocksdb("primary address unspent page scan", source)
                })?;
                if !key_bytes.starts_with(&address_prefix) {
                    break;
                }
                if after.is_some_and(|key| key_bytes.as_ref() <= key.as_bytes().as_slice()) {
                    continue;
                }
                if index_keys.len() == usize::from(page_size.get()) {
                    more_rows = true;
                    break;
                }
                let key = WalletAddressUnspentOutputKey::decode(&key_bytes)?;
                if !encoded_index.is_empty() {
                    return Err(RocksDbWalletError::AdmissionChanged {
                        reason: "address unspent index value must be empty",
                    });
                }
                index_keys.push(key);
            }
            if index_keys.is_empty() {
                return Ok(WalletAddressUnspentOutputsPage {
                    outputs: Vec::new(),
                    next_page_after: None,
                });
            }
            let primary_family = column_family(open, TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY)?;
            let primary_keys: Vec<WalletOutpointKey> = index_keys
                .iter()
                .map(|key| WalletOutpointKey::new(key.outpoint()))
                .collect();
            let point_ro = snap.bind_read_options(zinder_store::cached_point_read_options());
            let rows = open.db.batched_multi_get_cf_slice_opt(
                &primary_family,
                primary_keys.iter().map(|key| key.as_bytes().as_slice()),
                false,
                &point_ro,
            );
            let mut outputs = Vec::with_capacity(index_keys.len());
            for (index_key, (primary_key, row)) in
                index_keys.iter().zip(primary_keys.iter().zip(rows))
            {
                snap.check_expired()?;
                let encoded = row
                    .map_err(|source| {
                        RocksDbWalletError::rocksdb("primary address unspent lookup", source)
                    })?
                    .ok_or(RocksDbWalletError::AdmissionChanged {
                        reason: "address unspent index references missing primary row",
                    })?;
                let stored = StoredWalletUnspentOutput::decode_value(*primary_key, &encoded)?;
                if stored.lock_hash() != lock_hash
                    || stored.created_at.block_height != index_key.creation_height()
                {
                    return Err(RocksDbWalletError::AdmissionChanged {
                        reason: "address unspent index disagrees with primary row",
                    });
                }
                let block_hash =
                    require_block_hash_with_snapshot(open, snap, stored.created_at.block_height)?;
                outputs.push(stored.into_unspent(block_hash));
            }
            Ok(WalletAddressUnspentOutputsPage {
                outputs,
                next_page_after: if more_rows {
                    index_keys.last().copied()
                } else {
                    None
                },
            })
        })
    }

    /// Reads one bounded page of transaction history for an address.
    pub fn address_transaction_history_page(
        &self,
        lock_hash: TransparentLockHash,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, RocksDbWalletError> {
        self.address_transaction_history_range_page(
            lock_hash,
            BlockHeightRange::inclusive(BlockHeight::new(0), BlockHeight::new(u32::MAX)),
            after,
            page_size,
        )
    }

    /// Reads one bounded page of transaction history within an inclusive height range.
    pub fn address_transaction_history_range_page(
        &self,
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, RocksDbWalletError> {
        if after.is_some_and(|key| key.lock_hash() != lock_hash) {
            return Err(RocksDbWalletError::ContinuationAddressMismatch {
                index: TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
            });
        }
        self.with_bounded_snapshot(move |open, snap| {
            let family = column_family(open, TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY)?;
            let address_prefix = lock_hash.as_bytes();
            let lower_bound =
                WalletAddressTransactionKey::first_at_or_after(lock_hash, height_range.start);
            let upper_bound =
                WalletAddressTransactionKey::new(lock_hash, height_range.end, u32::MAX);
            let start = after
                .as_ref()
                .map_or(lower_bound.as_bytes().as_slice(), |key| {
                    key.as_bytes().as_slice()
                });
            let mut ro = snap.bind_read_options(address_prefix_read_options());
            let mut exclusive_upper = *upper_bound.as_bytes();
            let mut has_upper = false;
            for byte in exclusive_upper.iter_mut().rev() {
                if *byte < u8::MAX {
                    *byte += 1;
                    has_upper = true;
                    break;
                }
                *byte = 0;
            }
            if has_upper {
                ro.set_iterate_upper_bound(exclusive_upper);
            }
            let mut transactions = Vec::with_capacity(usize::from(page_size.get()));
            let mut last_key = None;
            let mut has_more = false;
            for row in
                open.db
                    .iterator_cf_opt(&family, ro, IteratorMode::From(start, Direction::Forward))
            {
                snap.check_expired()?;
                let (key_bytes, encoded_transaction) = row.map_err(|source| {
                    RocksDbWalletError::rocksdb("primary address tx history scan", source)
                })?;
                if !key_bytes.starts_with(&address_prefix)
                    || key_bytes.as_ref() > upper_bound.as_bytes().as_slice()
                {
                    break;
                }
                if after.is_some_and(|key| key_bytes.as_ref() <= key.as_bytes().as_slice()) {
                    continue;
                }
                if transactions.len() == usize::from(page_size.get()) {
                    has_more = true;
                    break;
                }
                let key = WalletAddressTransactionKey::decode(&key_bytes)?;
                let transaction_id =
                    WalletAddressTransaction::decode_stored_value(key, &encoded_transaction)?;
                let block_hash = require_block_hash_with_snapshot(open, snap, key.block_height())?;
                transactions.push(WalletAddressTransaction::new(
                    key,
                    transaction_id,
                    block_hash,
                ));
                last_key = Some(key);
            }
            Ok(WalletAddressTransactionHistoryPage {
                transactions,
                next_page_after: if has_more { last_key } else { None },
            })
        })
    }

    /// Reads one address's current balance.
    pub fn address_balance(
        &self,
        lock_hash: TransparentLockHash,
    ) -> Result<u64, RocksDbWalletError> {
        self.with_bounded_snapshot(move |open, snap| {
            let key = lock_hash.as_bytes();
            let family = column_family(open, TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY)?;
            let ro = snap.bind_read_options(zinder_store::cached_point_read_options());
            let Some(encoded) = open
                .db
                .get_cf_opt(&family, key, &ro)
                .map_err(|source| RocksDbWalletError::rocksdb("primary balance read", source))?
            else {
                return Ok(0);
            };
            Ok(WalletAddressBalance::decode(&key, &encoded)?.balance_zat)
        })
    }

    /// Reads current balances for `lock_hashes` in input order.
    pub fn address_balances(
        &self,
        lock_hashes: &[TransparentLockHash],
    ) -> Result<Vec<u64>, RocksDbWalletError> {
        if lock_hashes.is_empty() {
            return Ok(Vec::new());
        }
        let lock_hashes = lock_hashes.to_vec();
        self.with_bounded_snapshot(move |open, snap| {
            let family = column_family(open, TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY)?;
            let ro = snap.bind_read_options(zinder_store::cached_point_read_options());
            let keys: Vec<[u8; 32]> = lock_hashes
                .iter()
                .copied()
                .map(TransparentLockHash::as_bytes)
                .collect();
            let rows = open.db.batched_multi_get_cf_slice_opt(
                &family,
                keys.iter().map(<[u8; 32]>::as_slice),
                false,
                &ro,
            );
            let mut balances = Vec::with_capacity(lock_hashes.len());
            for (key, row) in keys.iter().zip(rows) {
                snap.check_expired()?;
                let encoded = row.map_err(|source| {
                    RocksDbWalletError::rocksdb("primary batched balance read", source)
                })?;
                let balance_zat = match encoded {
                    Some(bytes) => WalletAddressBalance::decode(key, &bytes)?.balance_zat,
                    None => 0,
                };
                balances.push(balance_zat);
            }
            Ok(balances)
        })
    }
}

fn require_block_hash_with_snapshot(
    open: &BoundedRocksDbOpen,
    snap: &dyn WalletSnapshotBinder,
    height: BlockHeight,
) -> Result<BlockHash, RocksDbWalletError> {
    let family = column_family(open, crate::store::BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
    let ro = snap.bind_read_options(zinder_store::cached_point_read_options());
    let key = height.value().to_be_bytes();
    let encoded = open
        .db
        .get_cf_opt(&family, key, &ro)
        .map_err(|source| RocksDbWalletError::rocksdb("primary block hash read", source))?
        .ok_or(RocksDbWalletError::AdmissionChanged {
            reason: "wallet block hash is absent for indexed height",
        })?;
    let hash_bytes: [u8; 32] =
        encoded
            .as_slice()
            .try_into()
            .map_err(|_| RocksDbWalletError::AdmissionChanged {
                reason: "wallet block hash row has invalid length",
            })?;
    Ok(BlockHash::from_bytes(hash_bytes))
}

impl RocksDbWalletStore {
    /// Enables in-process primary publication backed by this single wallet
    /// primary `RocksDB` handle and returns a cloneable reader share.
    pub fn enable_primary_publication(
        &mut self,
        max_snapshot_lifetime: Duration,
    ) -> Result<WalletPrimaryShare, RocksDbWalletError> {
        self.enable_primary_publication_with_retention(
            max_snapshot_lifetime,
            DEFAULT_WALLET_EPOCH_PIN_RETENTION,
            DEFAULT_MAX_RETAINED_WALLET_EPOCHS,
        )
    }

    /// Enables in-process primary publication with an explicit retained-epoch
    /// snapshot policy for ordinary block appends.
    pub fn enable_primary_publication_with_retention(
        &mut self,
        max_snapshot_lifetime: Duration,
        epoch_retention: Duration,
        max_retained_epochs: usize,
    ) -> Result<WalletPrimaryShare, RocksDbWalletError> {
        if let Some(existing) = self.primary_publication.clone() {
            if existing.snapshots.max_lifetime() != max_snapshot_lifetime
                || existing.epoch_retention != epoch_retention
                || existing.max_retained_epochs != max_retained_epochs
            {
                return Err(RocksDbWalletError::AdmissionChanged {
                    reason: "wallet primary publication already enabled with different retention policy",
                });
            }
            return Ok(WalletPrimaryShare::from_store(self, existing));
        }
        self.enable_primary_publication_with_tracker_and_retention(
            Arc::new(zinder_store::ReadSnapshotTracker::new(
                max_snapshot_lifetime,
            )),
            epoch_retention,
            max_retained_epochs,
        )
    }

    /// Attaches a shared [`ReadSnapshotTracker`] and enables in-process
    /// publication with an explicit retained-epoch snapshot policy.
    pub fn enable_primary_publication_with_tracker_and_retention(
        &mut self,
        tracker: Arc<zinder_store::ReadSnapshotTracker>,
        epoch_retention: Duration,
        max_retained_epochs: usize,
    ) -> Result<WalletPrimaryShare, RocksDbWalletError> {
        if let Some(existing) = self.primary_publication.clone() {
            if !Arc::ptr_eq(&existing.snapshots, &tracker)
                || existing.epoch_retention != epoch_retention
                || existing.max_retained_epochs != max_retained_epochs
            {
                return Err(RocksDbWalletError::AdmissionChanged {
                    reason: "wallet primary publication already enabled with different tracker or retention policy",
                });
            }
            return Ok(WalletPrimaryShare::from_store(self, existing));
        }
        let initial = WalletPublishedEpoch {
            ready_evidence: self.ready_evidence.clone(),
            epoch_gen: 0,
            reorg_gen: 0,
            published_at: Instant::now(),
        };
        let publication = WalletPrimaryPublication::new(
            initial,
            tracker,
            Arc::clone(&self.bounded_open),
            epoch_retention,
            max_retained_epochs,
        )?;
        self.primary_publication = Some(publication.clone());
        Ok(WalletPrimaryShare::from_store(self, publication))
    }

    /// Returns the attached in-process publication handle, if enabled.
    #[must_use]
    pub const fn primary_publication(&self) -> Option<&WalletPrimaryPublication> {
        self.primary_publication.as_ref()
    }
}
