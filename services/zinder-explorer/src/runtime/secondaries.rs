//! Keeps the Explorer's read-only secondaries current and attaches the view
//! store once it becomes admissible.
//!
//! Only the canonical secondary decides readiness, because the canonical
//! methods read it. The view store is optional: the Explorer starts without
//! it, retries attaching it, and a failed view catch-up withdraws only the
//! views, which the readiness report lists as a degraded dependency.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_runtime::{ComposedReadiness, Readiness, ReadinessCause, ReadinessInput};
use zinder_store::{CanonicalStoreError, StoreAdmissionError};

use super::{ExplorerConfig, ExplorerConfigError, ensure_secondary_directory};
use zinder_materialized_views::{
    MaterializedViewStore, MaterializedViewStoreError, MaterializedViewStoreOptions,
};

use crate::ExplorerQueryGrpcAdapter;
use zinder_materialized_views::MATERIALIZED_VIEW_CATCH_UP_SETTLE_WAIT;

/// How long an Explorer without an admitted view store waits between attempts
/// to attach one.
pub(super) const MATERIALIZED_VIEW_ATTACH_RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// The result of one attempt to open the view store.
#[derive(Debug)]
pub(super) enum ViewStoreOpen {
    /// The store is admitted.
    Admitted(MaterializedViewStore),
    /// No store exists yet, or it cannot be opened now.
    Unavailable(String),
    /// A store exists that this release does not admit, such as one in
    /// another format or one whose manifest is not recorded yet.
    Refused(MaterializedViewStoreError),
    /// The materializer has reserved a sibling for the incompatible container.
    Rebuilding,
}

fn view_open_failure(root: &std::path::Path, error: MaterializedViewStoreError) -> ViewStoreOpen {
    if matches!(error, MaterializedViewStoreError::Open { .. }) {
        return ViewStoreOpen::Unavailable(error.to_string());
    }
    if matches!(
        error,
        MaterializedViewStoreError::Header(StoreAdmissionError::RebuildRequired)
    ) {
        match zinder_store::DerivedStoreRebuild::is_pending(root) {
            Ok(true) => return ViewStoreOpen::Rebuilding,
            Ok(false) => {}
            Err(source) => return ViewStoreOpen::Unavailable(source.to_string()),
        }
    }
    ViewStoreOpen::Refused(error)
}

/// Opens the view store as a secondary when it exists and this release admits
/// it.
pub(super) fn try_open_materialized_view_store(
    explorer_config: &ExplorerConfig,
) -> Result<ViewStoreOpen, ExplorerConfigError> {
    let materialized_view_path =
        MaterializedViewStore::path_for_canonical(&explorer_config.storage.path);
    match MaterializedViewStore::exists_at_path(&materialized_view_path) {
        Ok(true) => {}
        Ok(false) => {
            return Ok(ViewStoreOpen::Unavailable(
                "no materialized-view store exists yet".to_owned(),
            ));
        }
        Err(error) => return Ok(view_open_failure(&materialized_view_path, error)),
    }
    ensure_secondary_directory(explorer_config)?;
    match MaterializedViewStore::open_explorer_views_secondary(
        &materialized_view_path,
        explorer_config
            .storage
            .secondary_path
            .join("materialized-views"),
        MaterializedViewStoreOptions {
            sync_writes: false,
            rocksdb_resource_budget: explorer_config.storage.materialized_view_rocksdb_budget,
            ..MaterializedViewStoreOptions::default()
        },
    ) {
        Ok(store) => Ok(ViewStoreOpen::Admitted(store)),
        Err(error) => Ok(view_open_failure(&materialized_view_path, error)),
    }
}

/// Attaches the view store to the adapter once it becomes admissible.
pub(super) struct ViewAttachment {
    explorer_config: ExplorerConfig,
    adapter: ExplorerQueryGrpcAdapter,
    readiness: Readiness,
    state: Mutex<AttachmentState>,
}

struct AttachmentState {
    store: Option<MaterializedViewStore>,
    next_attempt_at: Instant,
    /// The last reason logged for not attaching, so a retry logs only a change.
    reported: Option<String>,
}

impl ViewAttachment {
    pub(super) fn new(
        explorer_config: ExplorerConfig,
        adapter: ExplorerQueryGrpcAdapter,
        readiness: Readiness,
    ) -> Self {
        Self {
            explorer_config,
            adapter,
            readiness,
            state: Mutex::new(AttachmentState {
                store: None,
                next_attempt_at: Instant::now(),
                reported: None,
            }),
        }
    }

    /// Returns a probe of whether a view store is attached, which reads the
    /// adapter rather than the attachment state, so it never waits on an
    /// open in progress.
    pub(super) fn attached(&self) -> impl Fn() -> bool + Send + 'static {
        let adapter = self.adapter.clone();
        move || adapter.has_materialized_view_store()
    }

    /// Returns the attached store, after trying to attach one when no store
    /// is attached and an attempt is due.
    pub(super) fn store(&self) -> Option<MaterializedViewStore> {
        let mut state = self.state.lock();
        if state.store.is_none() && Instant::now() >= state.next_attempt_at {
            state.next_attempt_at = Instant::now() + MATERIALIZED_VIEW_ATTACH_RETRY_INTERVAL;
            state.store = self.try_attach(&mut state.reported);
        }
        state.store.clone()
    }

    pub(super) fn catch_up(&self) -> Option<Result<(), MaterializedViewStoreError>> {
        let Some(store) = self.store() else {
            let first = MaterializedViewStore::bundled_consumers().first()?;
            return self
                .adapter
                .detached_view_refusal(first.name.as_str())
                .map(Err);
        };
        let repairing = store.repair_pending();
        let outcome = store.try_catch_up();
        if outcome.is_ok() && repairing != store.repair_pending() {
            self.report_identities(&store);
        }
        if matches!(outcome, Err(MaterializedViewStoreError::GenerationChanged)) {
            let mut state = self.state.lock();
            self.adapter.detach_retired_views();
            state.store = None;
            state.next_attempt_at = Instant::now();
            drop(state);
            self.readiness.set_materialized_view_identities(Vec::new());
        }
        Some(outcome.and_then(|()| {
            if store.repair_pending() {
                for name in store.consumer_identities() {
                    store.check_consumer_ready(name)?;
                }
            }
            Ok(())
        }))
    }

    fn report_identities(&self, store: &MaterializedViewStore) {
        self.readiness.set_materialized_view_identities(
            store
                .consumer_identities()
                .filter(|identity| store.has_consumer(*identity))
                .map(|identity| identity.as_str().to_owned())
                .collect(),
        );
    }

    fn try_attach(&self, reported: &mut Option<String>) -> Option<MaterializedViewStore> {
        let reason = match try_open_materialized_view_store(&self.explorer_config) {
            Ok(ViewStoreOpen::Rebuilding) => {
                self.adapter.report_view_rebuild(true);
                let reason = "derived_store_rebuilding".to_owned();
                if reported.as_ref() != Some(&reason) {
                    tracing::info!(
                        target: "zinder::explorer",
                        cause = %reason,
                        "waiting for the materializer to publish rebuilt views"
                    );
                }
                reason
            }
            Ok(ViewStoreOpen::Admitted(store)) => {
                // Only this task attaches, so the slot is still empty here.
                let attached = self.adapter.attach_materialized_view_store(store.clone());
                debug_assert!(attached, "only one view generation attaches at a time");
                self.report_identities(&store);
                tracing::info!(
                    target: "zinder::explorer",
                    event = "materialized_view_store_attached",
                    "materialized-view store attached; materialized-view-backed explorer capabilities enabled"
                );
                return Some(store);
            }
            Ok(ViewStoreOpen::Unavailable(reason)) => {
                self.adapter.detach_retired_views();
                if reported.as_ref() != Some(&reason) {
                    tracing::info!(
                        target: "zinder::explorer",
                        event = "materialized_view_store_unavailable",
                        reason = %reason,
                        "materialized-view store unavailable; serving canonical methods and retrying"
                    );
                }
                reason
            }
            Ok(ViewStoreOpen::Refused(error)) => {
                if matches!(
                    error,
                    MaterializedViewStoreError::Header(StoreAdmissionError::RebuildRequired)
                ) {
                    self.adapter.report_view_rebuild(false);
                } else {
                    self.adapter.detach_retired_views();
                }
                let reason = error.to_string();
                if reported.as_ref() != Some(&reason) {
                    tracing::warn!(
                        target: "zinder::explorer",
                        event = "materialized_view_store_refused",
                        error = %reason,
                        "materialized-view store refused; serving canonical methods and retrying until the views are rebuilt"
                    );
                }
                reason
            }
            Err(error) => {
                self.adapter.detach_retired_views();
                let reason = error.to_string();
                if reported.as_ref() != Some(&reason) {
                    tracing::warn!(
                        target: "zinder::explorer",
                        event = "materialized_view_store_unavailable",
                        error = %reason,
                        "materialized-view store could not be opened; serving canonical methods and retrying"
                    );
                }
                reason
            }
        };
        *reported = Some(reason);
        None
    }
}

/// Refreshes the canonical secondary and the views every `interval`, in
/// separate loops.
///
/// `canonical` catches up the canonical secondary, whose outcome decides
/// readiness. `views` attaches or catches up the view store, or returns
/// `None` while none is attached; its outcome only reports the views as a
/// degraded dependency, and the store itself withdraws them while it fails.
/// A slow or stalled view open or catch-up therefore delays neither the
/// canonical refresh nor shutdown. The returned task ends once both loops
/// stop; the returned worker threads end once their last call returns after
/// that.
pub(super) fn spawn_secondary_catchup_task<Canonical, Views, ViewsAttached>(
    canonical: Option<Canonical>,
    views: ViewRefresh<Views, ViewsAttached>,
    readiness: ComposedReadiness,
    interval: Duration,
    cancel: CancellationToken,
) -> (
    JoinHandle<Result<(), StoreAdmissionError>>,
    CatchUpWorkerThreads,
)
where
    Canonical: Fn() -> Result<(), MaterializedViewStoreError> + Send + Sync + 'static,
    Views: Fn() -> Option<Result<(), MaterializedViewStoreError>> + Send + Sync + 'static,
    ViewsAttached: Fn() -> bool + Send + 'static,
{
    let workers = CatchUpWorkerThreads::default();
    let ViewRefresh {
        catch_up: views,
        attached: views_attached,
    } = views;
    let canonical_loop = canonical.map(|catch_up| {
        let readiness = readiness.clone();
        catch_up_loop(
            catch_up,
            "canonical-catch-up",
            CatchUpCadence {
                interval,
                cancel: cancel.clone(),
                workers: workers.clone(),
            },
            move |report| publish_canonical_catchup(&readiness, report),
        )
    });
    let views_loop = catch_up_loop(
        views,
        "view-catch-up",
        CatchUpCadence {
            interval,
            cancel,
            workers: workers.clone(),
        },
        move |report| {
            let outcome = match report {
                // A stalled catch-up of attached views is a view fault the
                // readiness report lists, until the call returns.
                CatchUpReport::Stalled => {
                    if views_attached() {
                        tracing::warn!(
                            target: "zinder::explorer",
                            event = "materialized_view_secondary_catchup_stalled",
                            "materialized-view secondary catch-up is stalled; the views are withdrawn until it returns"
                        );
                        readiness.publish_input(
                            ReadinessInput::MaterializedViewCatchup,
                            ReadinessCause::StorageUnavailable,
                        );
                    }
                    return Ok(());
                }
                CatchUpReport::Finished(Ok(None)) => return Ok(()),
                CatchUpReport::Finished(Ok(Some(outcome))) => Ok(outcome),
                CatchUpReport::Finished(Err(stopped)) => Err(stopped),
            };
            readiness.publish_input(
                ReadinessInput::MaterializedViewCatchup,
                catch_up_cause(outcome, "materialized_view_secondary_catchup_failed"),
            );
            Ok(())
        },
    );
    let task = tokio::spawn(async move {
        if let Some(canonical_loop) = canonical_loop {
            tokio::try_join!(canonical_loop, views_loop)?;
        } else {
            views_loop.await?;
        }
        Ok(())
    });
    (task, workers)
}

fn publish_canonical_catchup(
    readiness: &ComposedReadiness,
    report: CatchUpReport<Result<(), MaterializedViewStoreError>>,
) -> Result<(), StoreAdmissionError> {
    if let CatchUpReport::Finished(outcome) = report {
        if let Ok(Err(MaterializedViewStoreError::CanonicalSecondary {
            source: CanonicalStoreError::Header(refusal),
            ..
        })) = &outcome
        {
            readiness.publish_input(ReadinessInput::CanonicalCatchup, (*refusal).into());
            if !refusal.is_retryable() {
                return Err(*refusal);
            }
        } else {
            readiness.publish_input(
                ReadinessInput::CanonicalCatchup,
                catch_up_cause(outcome, "canonical_secondary_catchup_failed"),
            );
        }
    }
    Ok(())
}

/// The view store's refresh: `catch_up` attaches or catches up the store,
/// and `attached` tells whether a stalled `catch_up` is a catch-up of
/// attached views rather than an open.
pub(super) struct ViewRefresh<CatchUp, Attached> {
    pub(super) catch_up: CatchUp,
    pub(super) attached: Attached,
}

/// How one catch-up loop runs: every `interval` until `cancel`, on a worker
/// thread registered in `workers`.
struct CatchUpCadence {
    interval: Duration,
    cancel: CancellationToken,
    workers: CatchUpWorkerThreads,
}

/// The catch-up worker threads, which keep running a call that is in flight
/// when their loop stops.
///
/// Shutdown waits a bounded time for them, so a normal stop releases the
/// stores before the runtime returns, and leaves a stalled call behind: a
/// secondary catch-up writes nothing durable, and it must not hold the
/// process after `SIGTERM`. A caller that removes the stores, such as a
/// test, joins them first.
#[derive(Clone, Default)]
pub(super) struct CatchUpWorkerThreads {
    threads: Arc<Mutex<Vec<std::thread::JoinHandle<()>>>>,
}

impl CatchUpWorkerThreads {
    fn register(&self, thread: std::thread::JoinHandle<()>) {
        let mut threads = self.threads.lock();
        threads.retain(|running| !running.is_finished());
        threads.push(thread);
    }

    /// Waits up to `bound` for every worker thread to return from its last
    /// call, and returns whether they all did. Threads still running are left
    /// detached.
    pub(super) async fn join_within(&self, bound: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + bound;
        loop {
            let finished = self
                .threads
                .lock()
                .iter()
                .all(std::thread::JoinHandle::is_finished);
            if finished {
                let threads = std::mem::take(&mut *self.threads.lock());
                for thread in threads {
                    drop(thread.join());
                }
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Waits until every worker thread has returned from its last call.
    ///
    /// Call it after the task from [`spawn_secondary_catchup_task`] ends,
    /// which releases the workers' request channels.
    #[cfg(test)]
    pub(super) fn join(&self) {
        let threads = std::mem::take(&mut *self.threads.lock());
        for thread in threads {
            drop(thread.join());
        }
    }
}

/// Runs `catch_up` every `interval` and passes each outcome to `publish`.
///
/// The calls run on a dedicated worker thread rather than the runtime's
/// blocking pool, because the runtime waits for its blocking pool when it
/// shuts down: a stalled `RocksDB` call there would keep the process alive
/// after `SIGTERM`. Cancellation ends the loop even while a call is in flight.
/// The worker then exits once its call returns, releasing what `catch_up`
/// holds, and a call that never returns ends with the process.
async fn catch_up_loop<CatchUp, Outcome, Publish>(
    catch_up: CatchUp,
    name: &'static str,
    cadence: CatchUpCadence,
    mut publish: Publish,
) -> Result<(), StoreAdmissionError>
where
    CatchUp: Fn() -> Outcome + Send + Sync + 'static,
    Outcome: Send + 'static,
    Publish: FnMut(CatchUpReport<Outcome>) -> Result<(), StoreAdmissionError> + Send + 'static,
{
    let catch_up = Arc::new(catch_up);
    let CatchUpCadence {
        interval,
        cancel,
        workers,
    } = cadence;
    let mut interval = tokio::time::interval(interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut worker: Option<CatchUpWorker<Outcome>> = None;
    loop {
        tokio::select! {
            _ = interval.tick() => {}
            () = cancel.cancelled() => break,
        }
        let reply = worker
            .take()
            .map_or_else(
                || CatchUpWorker::spawn(Arc::clone(&catch_up), name, &workers),
                Ok,
            )
            .and_then(|running| {
                let reply = running.request()?;
                worker = Some(running);
                Ok(reply)
            });
        let Ok(mut reply) = reply else {
            publish(CatchUpReport::Finished(Err(CatchUpWorkerStopped)))?;
            continue;
        };
        // Past the settle bound the call counts as stalled; the loop keeps
        // waiting on the same call rather than starting another.
        let mut settle = std::pin::pin!(tokio::time::sleep(MATERIALIZED_VIEW_CATCH_UP_SETTLE_WAIT));
        let mut stalled = false;
        let outcome = loop {
            tokio::select! {
                outcome = &mut reply => break Some(outcome),
                () = &mut settle, if !stalled => {
                    stalled = true;
                    publish(CatchUpReport::Stalled)?;
                }
                () = cancel.cancelled() => break None,
            }
        };
        let Some(outcome) = outcome else {
            break;
        };
        if outcome.is_err() {
            // The worker's call panicked; the next tick starts another.
            worker = None;
        }
        publish(CatchUpReport::Finished(
            outcome.map_err(|_| CatchUpWorkerStopped),
        ))?;
    }
    Ok(())
}

/// What one catch-up call reports to its loop's publisher.
enum CatchUpReport<Outcome> {
    /// The call is still running past the settle bound.
    Stalled,
    /// The call returned, or its worker stopped.
    Finished(Result<Outcome, CatchUpWorkerStopped>),
}

/// The catch-up worker thread stopped before it answered.
#[derive(Clone, Copy, Debug)]
pub(super) struct CatchUpWorkerStopped;

impl std::fmt::Display for CatchUpWorkerStopped {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the catch-up worker thread stopped before it answered")
    }
}

/// One thread that runs a catch-up per request, detached from the runtime.
struct CatchUpWorker<Outcome> {
    requests: std::sync::mpsc::Sender<tokio::sync::oneshot::Sender<Outcome>>,
}

impl<Outcome: Send + 'static> CatchUpWorker<Outcome> {
    fn spawn<CatchUp>(
        catch_up: Arc<CatchUp>,
        name: &'static str,
        workers: &CatchUpWorkerThreads,
    ) -> Result<Self, CatchUpWorkerStopped>
    where
        CatchUp: Fn() -> Outcome + Send + Sync + 'static,
    {
        let (requests, received) =
            std::sync::mpsc::channel::<tokio::sync::oneshot::Sender<Outcome>>();
        let thread = std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || {
                while let Ok(reply) = received.recv() {
                    drop(reply.send(catch_up()));
                }
            })
            .map_err(|_| CatchUpWorkerStopped)?;
        workers.register(thread);
        Ok(Self { requests })
    }

    fn request(&self) -> Result<tokio::sync::oneshot::Receiver<Outcome>, CatchUpWorkerStopped> {
        let (reply, answer) = tokio::sync::oneshot::channel();
        self.requests
            .send(reply)
            .map_err(|_| CatchUpWorkerStopped)?;
        Ok(answer)
    }
}

fn catch_up_cause(
    outcome: Result<Result<(), MaterializedViewStoreError>, CatchUpWorkerStopped>,
    failure_event: &'static str,
) -> ReadinessCause {
    match outcome {
        Ok(Ok(())) => ReadinessCause::Ready,
        Ok(Err(MaterializedViewStoreError::ConsumerRebuilding {
            consumer,
            applied_height,
            target_height,
        })) => ReadinessCause::view_rebuilding(consumer, applied_height, target_height),
        Ok(Err(error)) => {
            tracing::warn!(
                target: "zinder::explorer",
                event = failure_event,
                error = %error,
                "explorer secondary catch-up failed"
            );
            catch_up_failure_cause(&error)
        }
        Err(stopped) => {
            tracing::warn!(
                target: "zinder::explorer",
                event = failure_event,
                error = %stopped,
                "explorer secondary catch-up worker failed"
            );
            ReadinessCause::StorageUnavailable
        }
    }
}

fn catch_up_failure_cause(error: &MaterializedViewStoreError) -> ReadinessCause {
    if let MaterializedViewStoreError::Header(refusal)
    | MaterializedViewStoreError::CanonicalSecondary {
        source: CanonicalStoreError::Header(refusal),
        ..
    } = error
    {
        return (*refusal).into();
    }
    if matches!(
        error,
        MaterializedViewStoreError::ConsumerSchemaMismatch { .. }
            | MaterializedViewStoreError::ConsumerNotDeclared { .. }
            | MaterializedViewStoreError::ColumnFamilyIdentityMismatch { .. }
            | MaterializedViewStoreError::CanonicalSecondary {
                source: CanonicalStoreError::AdmissionRefused { .. }
                    | CanonicalStoreError::ReorgWindowMismatch { .. },
                ..
            }
    ) {
        ReadinessCause::SchemaMismatch
    } else {
        ReadinessCause::StorageUnavailable
    }
}
