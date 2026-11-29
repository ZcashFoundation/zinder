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
use zinder_store::CanonicalStoreError;

use super::{ExplorerConfig, ExplorerConfigError, ensure_secondary_directory};
use crate::{
    ExplorerQueryGrpcAdapter, MaterializedViewStore, MaterializedViewStoreError,
    MaterializedViewStoreOptions,
};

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
    Refused(String),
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
        Err(error @ MaterializedViewStoreError::Open { .. }) => {
            return Ok(ViewStoreOpen::Unavailable(error.to_string()));
        }
        Err(error) => return Ok(ViewStoreOpen::Refused(error.to_string())),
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
        Err(error @ MaterializedViewStoreError::Open { .. }) => {
            Ok(ViewStoreOpen::Unavailable(error.to_string()))
        }
        Err(error) => Ok(ViewStoreOpen::Refused(error.to_string())),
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

    fn try_attach(&self, reported: &mut Option<String>) -> Option<MaterializedViewStore> {
        let reason = match try_open_materialized_view_store(&self.explorer_config) {
            Ok(ViewStoreOpen::Admitted(store)) => {
                // Only this task attaches, so the slot is still empty here.
                let attached = self.adapter.attach_materialized_view_store(store.clone());
                debug_assert!(attached, "the view store attaches once");
                self.readiness.set_materialized_view_identities(
                    store
                        .consumer_identities()
                        .map(|identity| identity.as_str().to_owned())
                        .collect(),
                );
                tracing::info!(
                    target: "zinder::explorer",
                    event = "materialized_view_store_attached",
                    "materialized-view store attached; materialized-view-backed explorer capabilities enabled"
                );
                return Some(store);
            }
            Ok(ViewStoreOpen::Unavailable(reason)) => {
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
            Ok(ViewStoreOpen::Refused(reason)) => {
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
/// stop.
pub(super) fn spawn_secondary_catchup_task<Canonical, Views>(
    canonical: Option<Canonical>,
    views: Views,
    readiness: ComposedReadiness,
    interval: Duration,
    cancel: CancellationToken,
) -> JoinHandle<()>
where
    Canonical: Fn() -> Result<(), MaterializedViewStoreError> + Send + Sync + 'static,
    Views: Fn() -> Option<Result<(), MaterializedViewStoreError>> + Send + Sync + 'static,
{
    let canonical_loop = canonical.map(|catch_up| {
        let readiness = readiness.clone();
        spawn_catch_up_loop(
            catch_up,
            "canonical-catch-up",
            interval,
            cancel.clone(),
            move |outcome| {
                readiness.publish_input(
                    ReadinessInput::CanonicalCatchup,
                    catch_up_cause(outcome, "canonical_secondary_catchup_failed"),
                );
            },
        )
    });
    let views_loop =
        spawn_catch_up_loop(views, "view-catch-up", interval, cancel, move |outcome| {
            let outcome = match outcome {
                Ok(None) => return,
                Ok(Some(outcome)) => Ok(outcome),
                Err(stopped) => Err(stopped),
            };
            readiness.publish_input(
                ReadinessInput::MaterializedViewCatchup,
                catch_up_cause(outcome, "materialized_view_secondary_catchup_failed"),
            );
        });
    tokio::spawn(async move {
        if let Some(canonical_loop) = canonical_loop {
            drop(canonical_loop.await);
        }
        drop(views_loop.await);
    })
}

/// Runs `catch_up` every `interval` and passes each outcome to `publish`.
///
/// The calls run on a dedicated worker thread rather than the runtime's
/// blocking pool, because the runtime waits for its blocking pool when it
/// shuts down: a stalled `RocksDB` call there would keep the process alive
/// after `SIGTERM`. Cancellation ends the loop even while a call is in flight.
/// The worker then exits once its call returns, releasing what `catch_up`
/// holds, and a call that never returns ends with the process.
fn spawn_catch_up_loop<CatchUp, Outcome, Publish>(
    catch_up: CatchUp,
    name: &'static str,
    interval: Duration,
    cancel: CancellationToken,
    mut publish: Publish,
) -> JoinHandle<()>
where
    CatchUp: Fn() -> Outcome + Send + Sync + 'static,
    Outcome: Send + 'static,
    Publish: FnMut(Result<Outcome, CatchUpWorkerStopped>) + Send + 'static,
{
    let catch_up = Arc::new(catch_up);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut worker: Option<CatchUpWorker<Outcome>> = None;
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                () = cancel.cancelled() => break,
            }
            let reply = match worker.take() {
                Some(running) => Ok(running),
                None => CatchUpWorker::spawn(Arc::clone(&catch_up), name),
            }
            .and_then(|running| {
                let reply = running.request()?;
                worker = Some(running);
                Ok(reply)
            });
            let Ok(reply) = reply else {
                publish(Err(CatchUpWorkerStopped));
                continue;
            };
            tokio::select! {
                outcome = reply => {
                    if outcome.is_err() {
                        // The worker's call panicked; the next tick starts another.
                        worker = None;
                    }
                    publish(outcome.map_err(|_| CatchUpWorkerStopped));
                }
                () = cancel.cancelled() => break,
            }
        }
    })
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
    ) -> Result<Self, CatchUpWorkerStopped>
    where
        CatchUp: Fn() -> Outcome + Send + Sync + 'static,
    {
        let (requests, received) =
            std::sync::mpsc::channel::<tokio::sync::oneshot::Sender<Outcome>>();
        std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || {
                while let Ok(reply) = received.recv() {
                    drop(reply.send(catch_up()));
                }
            })
            .map_err(|_| CatchUpWorkerStopped)?;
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

const fn catch_up_failure_cause(error: &MaterializedViewStoreError) -> ReadinessCause {
    if matches!(
        error,
        MaterializedViewStoreError::SchemaMismatch { .. }
            | MaterializedViewStoreError::ConsumerSchemaMismatch { .. }
            | MaterializedViewStoreError::ConsumerNotDeclared { .. }
            | MaterializedViewStoreError::ColumnFamilyIdentityMismatch { .. }
            | MaterializedViewStoreError::CanonicalSecondary {
                source: CanonicalStoreError::AdmissionRefused { .. },
                ..
            }
    ) {
        ReadinessCause::SchemaMismatch
    } else {
        ReadinessCause::StorageUnavailable
    }
}
