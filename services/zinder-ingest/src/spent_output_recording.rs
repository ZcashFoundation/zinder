//! Background recording of the outputs each block spends.
//!
//! A live commit stays block-local, so the canonical store records the
//! outputs each block's inputs spend after the block commits. This pass
//! resolves runs of blocks above the recorded heights from its own view of
//! the store, remembering the unspent outputs it walked in a bounded
//! [`SpentOutputResolver`], and the writer commits each run between live
//! commits. On `RocksDB` the view is a canonical secondary and the writer
//! commits through its command queue; on PostgreSQL the view is a reader
//! snapshot and each commit takes the writer's fence. The store refuses a
//! run that no longer extends the recorded heights on the chain it holds, as
//! after a reorg replaced a block the run read, and the pass resolves again
//! from the recorded heights. The pass runs only while historical work may
//! run, and cancellation ends it between runs, ends the run it is resolving
//! after the block being read, and abandons a commit it is waiting for.

use std::{
    future::Future,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use thiserror::Error;
use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, ChainEpochId, NetworkUpgradeActivations};
use zinder_postgres::{
    PostgresCanonicalReader, PostgresReaderConfig, PostgresSpentOutputSource,
    PostgresSpentOutputWriter, PostgresStoreError,
};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreError, RawBlobRetention, RocksDbCanonicalSecondary,
    RocksDbOpenResources, RocksDbResourceBudget, SpentOutputCommit, SpentOutputResolver,
    SpentOutputRun, next_spent_output_run_range,
};

use crate::{
    background_pass::{BackgroundSecondary, BackgroundSecondaryHandle, SecondaryOpening},
    runtime_config::{
        HistoricalWorkGate, sleep_or_cancel, wait_until_historical_work_or_cancelled,
    },
    writer::control::CanonicalControlHandle,
};

/// How long the pass waits once every visible block is recorded.
///
/// Keeping this longer than a second cuts idle reopen and catch-up CPU while
/// staying well below the 75-second block target.
const CAUGHT_UP_POLL_INTERVAL: Duration = Duration::from_secs(10);
/// How long the pass waits before resolving again after the writer refused a
/// run (for example, following a reorg).
const REFUSED_POLL_INTERVAL: Duration = Duration::from_secs(1);
/// How long the pass waits before retrying after a store or writer error.
const RETRY_INTERVAL: Duration = Duration::from_secs(10);

/// The canonical writer the pass hands resolved runs to.
pub trait SpentOutputRunWriter: Send + Sync + 'static {
    /// Returns the writer's currently published `(chain_epoch_id, chain_event_sequence)`
    /// marker when available without opening a secondary store.
    fn published_event_fence(&self) -> impl Future<Output = Option<(ChainEpochId, u64)>> + Send {
        std::future::ready(None)
    }

    /// Records `run` between live commits and returns the recorded height,
    /// or `None` for an empty run.
    fn commit_spent_outputs(
        &self,
        run: SpentOutputRun,
    ) -> impl Future<Output = Result<Option<SpentOutputCommit>, SpentOutputRunWriteError>> + Send;
}

/// Why the writer did not record a resolved run.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SpentOutputRunWriteError {
    /// The run no longer extends the recorded heights on the writer's chain,
    /// so the pass resolves again from them.
    #[error("canonical writer refused the spent-output run: {reason}")]
    Refused {
        /// Why the run does not fit.
        reason: String,
    },
    /// The writer could not commit now, so the pass retries later.
    #[error("canonical writer did not record the spent-output run: {reason}")]
    Unavailable {
        /// Why the writer failed or did not answer.
        reason: String,
    },
}

impl SpentOutputRunWriter for CanonicalControlHandle {
    async fn published_event_fence(&self) -> Option<(ChainEpochId, u64)> {
        self.chain_epoch().await.ok().map(|snapshot| {
            let fence = snapshot.fence;
            (fence.chain_epoch_id(), fence.chain_event_sequence())
        })
    }

    async fn commit_spent_outputs(
        &self,
        run: SpentOutputRun,
    ) -> Result<Option<SpentOutputCommit>, SpentOutputRunWriteError> {
        Self::commit_spent_outputs(self, run)
            .await
            .map_err(|status| {
                let reason = status.message().to_owned();
                if status.code() == tonic::Code::Aborted {
                    SpentOutputRunWriteError::Refused { reason }
                } else {
                    SpentOutputRunWriteError::Unavailable { reason }
                }
            })
    }
}

impl SpentOutputRunWriter for PostgresSpentOutputWriter {
    async fn commit_spent_outputs(
        &self,
        run: SpentOutputRun,
    ) -> Result<Option<SpentOutputCommit>, SpentOutputRunWriteError> {
        Self::commit_spent_outputs(self, run)
            .await
            .map_err(|error| {
                let reason = error.to_string();
                if matches!(
                    error,
                    PostgresStoreError::SpentOutputRecord {
                        source: CanonicalStoreError::SpentOutputCommitRefused { .. },
                    }
                ) {
                    SpentOutputRunWriteError::Refused { reason }
                } else {
                    SpentOutputRunWriteError::Unavailable { reason }
                }
            })
    }
}

/// Everything the pass needs to open its canonical secondary and reach the
/// writer.
pub struct SpentOutputRecordingContext<Writer> {
    /// Path of the canonical primary the writer publishes.
    pub canonical_primary_path: PathBuf,
    /// Path of this pass's own canonical secondary.
    pub secondary_path: PathBuf,
    /// Node-observed activations used to admit the store.
    pub network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    /// Raw-blob retention the canonical store was built with.
    pub raw_blob_retention: RawBlobRetention,
    /// Reorg policy the canonical store was built with.
    pub reorg_policy: CanonicalReorgPolicy,
    /// `RocksDB` budget of the secondary.
    pub resource_budget: RocksDbResourceBudget,
    /// Writer that records resolved runs.
    pub writer: Writer,
    /// Gate that admits historical work while the writer follows the tip.
    pub gate: HistoricalWorkGate,
    /// Most unspent outputs the resolver keeps between runs.
    pub cache_max_outputs: usize,
}

/// Everything the pass needs to read a PostgreSQL canonical store and
/// commit to it.
pub(crate) struct PostgresSpentOutputRecordingContext {
    /// Configuration of the pass's own reader of the store.
    pub(crate) reader_config: PostgresReaderConfig,
    /// Committer under the writer's fence.
    pub(crate) writer: PostgresSpentOutputWriter,
    /// Gate that admits historical work while the writer follows the tip.
    pub(crate) gate: HistoricalWorkGate,
    /// Most unspent outputs the resolver keeps between runs.
    pub(crate) cache_max_outputs: usize,
}

/// Spawns the recording pass, which returns once `cancel` fires.
#[must_use]
pub fn spawn_spent_output_recording_task<Writer: SpentOutputRunWriter>(
    context: SpentOutputRecordingContext<Writer>,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(run_spent_output_recording(context, cancel))
}

/// Spawns the recording pass of a PostgreSQL store, which returns once
/// `cancel` fires.
#[must_use]
pub(crate) fn spawn_postgres_spent_output_recording_task(
    context: PostgresSpentOutputRecordingContext,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let source = PostgresRuns {
            config: context.reader_config,
            reader: None,
        };
        record_spent_outputs(
            source,
            &context.writer,
            (&context.gate, context.cache_max_outputs),
            &cancel,
        )
        .await;
    })
}

async fn run_spent_output_recording<Writer: SpentOutputRunWriter>(
    context: SpentOutputRecordingContext<Writer>,
    cancel: CancellationToken,
) {
    let background = BackgroundSecondary {
        canonical_primary_path: &context.canonical_primary_path,
        secondary_path: &context.secondary_path,
        network_upgrade_activations: &context.network_upgrade_activations,
        raw_blob_retention: context.raw_blob_retention,
        reorg_policy: context.reorg_policy,
        resource_budget: context.resource_budget,
    };
    let opening = background.secondary_opening();
    let Some(initial) = background
        .open_when_published::<RocksDbCanonicalSecondaryHandle>(
            || context.gate.record_open_metric(),
            &cancel,
            "spent_output_recording_secondary_unavailable",
        )
        .await
    else {
        return;
    };
    let runs = SecondaryRuns {
        opening,
        secondary: Some(initial.0),
    };
    record_spent_outputs(
        runs,
        &context.writer,
        (&context.gate, context.cache_max_outputs),
        &cancel,
    )
    .await;
}

/// Records runs from `source` through `writer` until `cancel` fires.
async fn record_spent_outputs<Source: RunSource>(
    source: Source,
    writer: &impl SpentOutputRunWriter,
    (gate, cache_max_outputs): (&HistoricalWorkGate, usize),
    cancel: &CancellationToken,
) {
    tracing::info!(
        target: "zinder::ingest",
        event = "spent_output_recording_started",
        cache_max_outputs,
        "spent-output recording started"
    );
    let stop = Arc::new(AtomicBool::new(false));
    let resolver = source
        .resolver(cache_max_outputs)
        .with_stop_signal(Arc::clone(&stop));
    let mut pass = RecordingPass { source, resolver };
    let mut caught_up_fence: Option<(ChainEpochId, u64)> = None;
    loop {
        if !gate.is_open() {
            pass.source.release_idle_reader();
        }
        if wait_until_historical_work_or_cancelled(gate, cancel).await {
            pass.source.release_idle_reader();
            return;
        }
        let Some(fence_before) = cancel
            .run_until_cancelled(writer.published_event_fence())
            .await
        else {
            pass.source.release_idle_reader();
            return;
        };
        if caught_up_fence.is_some() && caught_up_fence == fence_before {
            pass.source.release_idle_reader();
            if sleep_or_cancel(CAUGHT_UP_POLL_INTERVAL, cancel).await {
                return;
            }
            continue;
        }
        let Some((next_pass, outcome)) = record_next_run(pass, writer, (cancel, &stop)).await
        else {
            return;
        };
        pass = next_pass;
        match next_poll_after_outcome(
            outcome,
            &mut pass.source,
            &mut caught_up_fence,
            fence_before,
        ) {
            NextPoll::Stop => return,
            NextPoll::Immediate => {}
            NextPoll::Sleep(delay) => {
                if sleep_or_cancel(delay, cancel).await {
                    return;
                }
            }
        }
    }
}

enum NextPoll {
    Stop,
    Immediate,
    Sleep(Duration),
}

/// Updates idle-reader state and `caught_up_fence` after one recording step.
fn next_poll_after_outcome<Source: RunSource>(
    outcome: Result<StepOutcome, SpentOutputRunWriteError>,
    source: &mut Source,
    caught_up_fence: &mut Option<(ChainEpochId, u64)>,
    fence_before: Option<(ChainEpochId, u64)>,
) -> NextPoll {
    match outcome {
        Ok(StepOutcome::Cancelled) => {
            source.release_idle_reader();
            NextPoll::Stop
        }
        Ok(StepOutcome::Recorded) => {
            *caught_up_fence = None;
            NextPoll::Immediate
        }
        Ok(StepOutcome::CaughtUp) => {
            *caught_up_fence = fence_before;
            source.release_idle_reader();
            NextPoll::Sleep(CAUGHT_UP_POLL_INTERVAL)
        }
        Err(SpentOutputRunWriteError::Refused { reason }) => {
            *caught_up_fence = None;
            source.release_idle_reader();
            metrics::counter!("zinder_ingest_spent_output_runs_refused_total").increment(1);
            tracing::info!(
                target: "zinder::ingest",
                event = "spent_output_run_refused",
                reason = %reason,
                "the canonical writer refused a spent-output run, so the pass resolves it again"
            );
            NextPoll::Sleep(REFUSED_POLL_INTERVAL)
        }
        Err(SpentOutputRunWriteError::Unavailable { reason }) => {
            *caught_up_fence = None;
            source.release_idle_reader();
            metrics::counter!("zinder_ingest_spent_output_recording_retries_total").increment(1);
            tracing::warn!(
                target: "zinder::ingest",
                event = "spent_output_recording_retry",
                reason = %reason,
                retry_interval_seconds = RETRY_INTERVAL.as_secs(),
                "spent-output recording stopped on a transient error and will retry"
            );
            NextPoll::Sleep(RETRY_INTERVAL)
        }
    }
}

enum StepOutcome {
    Recorded,
    CaughtUp,
    Cancelled,
}

/// The view of the store the pass reads and the outputs it remembers between
/// runs.
struct RecordingPass<Source> {
    source: Source,
    resolver: SpentOutputResolver,
}

/// A view of the canonical store the pass resolves runs from.
trait RunSource: Send + Sized + 'static {
    fn resolver(&self, cache_max_outputs: usize) -> SpentOutputResolver {
        SpentOutputResolver::new(cache_max_outputs)
    }

    /// Drops any idle reader handle while caught up or waiting for work.
    fn release_idle_reader(&mut self);

    /// Brings the view up to the store's visible chain and resolves the next
    /// run above the recorded heights, returning `None` when cancelled.
    fn resolve_next_run(
        self,
        resolver: SpentOutputResolver,
        cancel: &CancellationToken,
        stop: &AtomicBool,
    ) -> impl Future<
        Output = Option<(
            Self,
            SpentOutputResolver,
            Result<NextRun, SpentOutputRunWriteError>,
        )>,
    > + Send;
}

/// The heights the store had recorded when the pass looked, and the next run
/// above them, or `None` when every visible block is recorded.
struct NextRun {
    recorded_through: Option<BlockHeight>,
    run: Option<SpentOutputRun>,
}

#[allow(
    clippy::needless_pass_by_value,
    reason = "map_err hands the error over by value"
)]
fn unavailable(error: impl ToString) -> SpentOutputRunWriteError {
    SpentOutputRunWriteError::Unavailable {
        reason: error.to_string(),
    }
}

/// Wrapper that opens a `RocksDB` canonical secondary with the
/// spent-output-recording resource profile.
struct RocksDbCanonicalSecondaryHandle(RocksDbCanonicalSecondary);

impl BackgroundSecondaryHandle for RocksDbCanonicalSecondaryHandle {
    fn open_ready(opening: &SecondaryOpening) -> Result<Self, CanonicalStoreError> {
        opening
            .open_canonical_secondary(RocksDbOpenResources::for_spent_output_recording)
            .map(Self)
    }
}

/// An on-demand `RocksDB` canonical secondary of the writer's primary.
struct SecondaryRuns {
    opening: SecondaryOpening,
    secondary: Option<RocksDbCanonicalSecondary>,
}

impl RunSource for SecondaryRuns {
    #[cfg(target_os = "linux")]
    fn resolver(&self, cache_max_outputs: usize) -> SpentOutputResolver {
        SpentOutputResolver::new(cache_max_outputs).with_background_pacing()
    }

    fn release_idle_reader(&mut self) {
        self.secondary = None;
    }

    async fn resolve_next_run(
        mut self,
        mut resolver: SpentOutputResolver,
        cancel: &CancellationToken,
        stop: &AtomicBool,
    ) -> Option<(
        Self,
        SpentOutputResolver,
        Result<NextRun, SpentOutputRunWriteError>,
    )> {
        let resolve = tokio::task::spawn_blocking(move || {
            // Charge the catch-up to the run's CPU share as well, and end the
            // step however it returns, so a caught-up or failed step leaves no
            // baseline for the next.
            let next = resolver.paced_step(|resolver| self.resolve_paced_run(resolver));
            (self, resolver, next)
        });
        tokio::select! {
            join_outcome = resolve => match join_outcome {
                Ok(outcome) => Some(outcome),
                Err(error) => {
                    tracing::error!(
                        target: "zinder::ingest",
                        event = "spent_output_recording_worker_failed",
                        %error,
                        "RocksDB spent-output resolution blocking task panicked or aborted"
                    );
                    None
                }
            },
            () = cancel.cancelled() => {
                stop.store(true, Ordering::Relaxed);
                None
            }
        }
    }
}

impl SecondaryRuns {
    fn resolve_paced_run(
        &mut self,
        resolver: &mut SpentOutputResolver,
    ) -> Result<NextRun, SpentOutputRunWriteError> {
        // A stop during the initial pacing sleep must not reopen or validate
        // the store through catch-up.
        if resolver.stop_requested() {
            let recorded_through = match self.secondary.as_ref() {
                Some(secondary) => secondary
                    .spent_outputs_recorded_through()
                    .map_err(unavailable)?,
                None => None,
            };
            return Ok(NextRun {
                recorded_through,
                run: None,
            });
        }
        let was_open = self.secondary.is_some();
        if !was_open {
            let opened = self
                .opening
                .open_ready::<RocksDbCanonicalSecondaryHandle>()
                .map_err(unavailable)?;
            self.secondary = Some(opened.0);
        }
        let secondary = self.secondary.as_mut().ok_or_else(|| {
            unavailable("spent-output secondary handle missing after on-demand open")
        })?;
        if was_open {
            secondary.try_catch_up_following().map_err(unavailable)?;
        }
        let recorded_through = secondary
            .spent_outputs_recorded_through()
            .map_err(unavailable)?;
        let Some(range) = secondary
            .next_unrecorded_spent_output_range()
            .map_err(unavailable)?
        else {
            return Ok(NextRun {
                recorded_through,
                run: None,
            });
        };
        let run = secondary
            .resolve_spent_outputs(resolver, range)
            .map_err(unavailable)?;
        Ok(NextRun {
            recorded_through,
            run: Some(run),
        })
    }
}

/// A PostgreSQL reader of the writer's store, opened on first use and again
/// after a read refuses its admission.
struct PostgresRuns {
    config: PostgresReaderConfig,
    reader: Option<PostgresCanonicalReader>,
}

impl PostgresRuns {
    async fn resolve_range_on_os_thread(
        snapshot: zinder_postgres::PostgresCanonicalSnapshot,
        mut resolver: SpentOutputResolver,
        range: zinder_core::BlockHeightRange,
        cancel: &CancellationToken,
        stop: &AtomicBool,
    ) -> Option<(
        SpentOutputResolver,
        Result<SpentOutputRun, PostgresStoreError>,
    )> {
        // Isolate the synchronous SpentOutputSource bridge on a dedicated OS
        // thread outside Tokio worker and blocking pools.
        let runtime = Handle::current();
        let (tx, rx) = oneshot::channel();
        let spawned = std::thread::Builder::new()
            .name("zinder-pg-spent-output".to_owned())
            .spawn(move || {
                let source = PostgresSpentOutputSource::new(&snapshot, runtime);
                let run_outcome = resolver.resolve_run(&source, range);
                let _ = tx.send((resolver, run_outcome));
            });
        if let Err(error) = spawned {
            tracing::error!(
                target: "zinder::ingest",
                event = "spent_output_recording_worker_failed",
                %error,
                "failed to spawn dedicated PostgreSQL spent-output resolution thread"
            );
            return None;
        }
        let thread_outcome = tokio::select! {
            outcome = rx => outcome,
            () = cancel.cancelled() => {
                stop.store(true, Ordering::Relaxed);
                return None;
            }
        };
        thread_outcome.ok()
    }
}

impl RunSource for PostgresRuns {
    fn release_idle_reader(&mut self) {
        self.reader = None;
    }

    async fn resolve_next_run(
        mut self,
        resolver: SpentOutputResolver,
        cancel: &CancellationToken,
        stop: &AtomicBool,
    ) -> Option<(
        Self,
        SpentOutputResolver,
        Result<NextRun, SpentOutputRunWriteError>,
    )> {
        let reader = if let Some(reader) = self.reader.take() {
            reader
        } else {
            let opened = cancel
                .run_until_cancelled(PostgresCanonicalReader::open(self.config.clone()))
                .await?;
            match opened {
                Ok((reader, _, _)) => reader,
                Err(error) => return Some((self, resolver, Err(unavailable(error)))),
            }
        };
        let refreshed = cancel
            .run_until_cancelled(reader.refresh_snapshot())
            .await?;
        let (snapshot, _) = match refreshed {
            Ok(outcome) => outcome,
            Err(error) => return Some((self, resolver, Err(unavailable(error)))),
        };
        let recorded = cancel
            .run_until_cancelled(snapshot.spent_outputs_recorded_through())
            .await?;
        let recorded_through = match recorded {
            Ok(height) => height,
            Err(error) => return Some((self, resolver, Err(unavailable(error)))),
        };
        let Some(range) = next_spent_output_run_range(
            recorded_through,
            snapshot.history_bounds().first_available_height(),
            snapshot.chain_epoch().visible_tip_height,
        ) else {
            self.reader = Some(reader);
            return Some((
                self,
                resolver,
                Ok(NextRun {
                    recorded_through,
                    run: None,
                }),
            ));
        };
        let (resolver, run_outcome) =
            Self::resolve_range_on_os_thread(snapshot, resolver, range, cancel, stop).await?;
        match run_outcome {
            Ok(run) => {
                self.reader = Some(reader);
                Some((
                    self,
                    resolver,
                    Ok(NextRun {
                        recorded_through,
                        run: Some(run),
                    }),
                ))
            }
            Err(error) => Some((self, resolver, Err(unavailable(error)))),
        }
    }
}

/// Sets the recorded-height gauge, which reads 0 while nothing is recorded,
/// such as after a replacement removes every record.
fn set_recorded_height(height: Option<BlockHeight>) {
    metrics::gauge!("zinder_ingest_spent_outputs_recorded_height")
        .set(height.map_or(0.0, |height| f64::from(height.value())));
}

/// Resolves and commits the next run, returning `None` as soon as `cancel`
/// fires.
///
/// Cancellation during resolution sets `stop`, so the resolution ends after
/// the block it is reading instead of finishing the run. Cancellation during
/// a commit leaves the commit whole: the writer applies a queued run in one
/// batch, and PostgreSQL rolls back a transaction whose connection closes
/// before COMMIT.
async fn record_next_run<Source: RunSource>(
    pass: RecordingPass<Source>,
    writer: &impl SpentOutputRunWriter,
    (cancel, stop): (&CancellationToken, &AtomicBool),
) -> Option<(
    RecordingPass<Source>,
    Result<StepOutcome, SpentOutputRunWriteError>,
)> {
    let RecordingPass { source, resolver } = pass;
    let (source, resolver, next) = source.resolve_next_run(resolver, cancel, stop).await?;
    let cached_outputs = resolver.cached_outputs();
    let pass = RecordingPass { source, resolver };
    #[allow(
        clippy::cast_precision_loss,
        reason = "the cached output count is a gauge; f64 precision suffices"
    )]
    metrics::gauge!("zinder_ingest_spent_output_cached_outputs").set(cached_outputs as f64);
    let NextRun {
        recorded_through,
        run,
    } = match next {
        Ok(next) => next,
        Err(error) => return Some((pass, Err(error))),
    };
    set_recorded_height(recorded_through);
    let Some(run) = run else {
        return Some((pass, Ok(StepOutcome::CaughtUp)));
    };
    let counts = run.resolution_counts();
    let row_bytes = u64::try_from(run.row_bytes()).unwrap_or(u64::MAX);
    let committed = tokio::select! {
        committed = writer.commit_spent_outputs(run) => match committed {
            Ok(commit) => commit,
            Err(error) => return Some((pass, Err(error))),
        },
        () = cancel.cancelled() => return Some((pass, Ok(StepOutcome::Cancelled))),
    };
    let Some(commit) = committed else {
        return Some((pass, Ok(StepOutcome::CaughtUp)));
    };
    for (source, resolved) in [
        ("run", counts.in_run),
        ("cache", counts.from_cache),
        ("canonical", counts.from_canonical),
        ("below_retained_floor", counts.below_retained_floor),
    ] {
        metrics::counter!("zinder_ingest_spent_output_resolutions_total", "source" => source)
            .increment(resolved);
    }
    metrics::counter!("zinder_ingest_spent_output_creating_block_reads_total")
        .increment(counts.creating_block_reads);
    metrics::counter!("zinder_ingest_spent_output_recorded_bytes_total").increment(row_bytes);
    set_recorded_height(Some(commit.recorded_through));
    Some((pass, Ok(StepOutcome::Recorded)))
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    use metrics_exporter_prometheus::PrometheusBuilder;
    use parking_lot::Mutex;
    use tokio_util::sync::CancellationToken;
    use zinder_core::{BlockHeight, ChainEpochId};
    use zinder_runtime::{ComposedReadiness, IngestPhase, Readiness};
    use zinder_store::{SpentOutputCommit, SpentOutputResolver};

    use super::{
        CAUGHT_UP_POLL_INTERVAL, NextRun, RunSource, SpentOutputRunWriteError,
        SpentOutputRunWriter, record_spent_outputs, set_recorded_height,
    };
    use crate::runtime_config::HistoricalWorkGate;

    fn test_fence(sequence: u64) -> (ChainEpochId, u64) {
        (ChainEpochId::new(sequence), sequence)
    }

    struct StubWriter {
        fence: Arc<Mutex<Option<(ChainEpochId, u64)>>>,
    }

    impl SpentOutputRunWriter for StubWriter {
        fn published_event_fence(&self) -> impl Future<Output = Option<(ChainEpochId, u64)>> {
            std::future::ready(*self.fence.lock())
        }

        fn commit_spent_outputs(
            &self,
            _run: zinder_store::SpentOutputRun,
        ) -> impl Future<Output = Result<Option<SpentOutputCommit>, SpentOutputRunWriteError>>
        {
            std::future::ready(Ok(None))
        }
    }

    struct CountingSource {
        reader_open: bool,
        opens: Arc<AtomicUsize>,
        releases: Arc<AtomicUsize>,
    }

    impl RunSource for CountingSource {
        fn release_idle_reader(&mut self) {
            if self.reader_open {
                self.reader_open = false;
                self.releases.fetch_add(1, Ordering::AcqRel);
            }
        }

        fn resolve_next_run(
            mut self,
            resolver: SpentOutputResolver,
            _cancel: &CancellationToken,
            _stop: &AtomicBool,
        ) -> impl Future<
            Output = Option<(
                Self,
                SpentOutputResolver,
                Result<NextRun, SpentOutputRunWriteError>,
            )>,
        > {
            if !self.reader_open {
                self.reader_open = true;
                self.opens.fetch_add(1, Ordering::AcqRel);
            }
            std::future::ready(Some((
                self,
                resolver,
                Ok(NextRun {
                    recorded_through: Some(BlockHeight::new(7)),
                    run: None,
                }),
            )))
        }
    }

    #[test]
    fn the_recorded_height_reads_zero_once_no_record_remains() -> Result<(), String> {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let sample = || {
            handle
                .render()
                .lines()
                .find_map(|line| line.strip_prefix("zinder_ingest_spent_outputs_recorded_height "))
                .map(str::to_owned)
                .ok_or_else(|| "missing recorded-height sample".to_owned())
        };
        metrics::with_local_recorder(&recorder, || set_recorded_height(Some(BlockHeight::new(7))));
        assert_eq!(sample()?, "7");
        metrics::with_local_recorder(&recorder, || set_recorded_height(None));
        assert_eq!(sample()?, "0");
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn caught_up_pass_releases_idle_reader_and_skips_reopen_until_fence_advances() {
        let opens = Arc::new(AtomicUsize::new(0));
        let releases = Arc::new(AtomicUsize::new(0));
        let fence = Arc::new(Mutex::new(Some(test_fence(1))));
        let cancel = CancellationToken::new();
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
        let gate = HistoricalWorkGate::new(readiness);

        let source = CountingSource {
            reader_open: false,
            opens: Arc::clone(&opens),
            releases: Arc::clone(&releases),
        };
        let writer = StubWriter {
            fence: Arc::clone(&fence),
        };
        let task = tokio::spawn({
            let cancel = cancel.clone();
            async move {
                record_spent_outputs(source, &writer, (&gate, 16), &cancel).await;
            }
        });

        tokio::task::yield_now().await;
        assert_eq!(opens.load(Ordering::Acquire), 1);
        assert_eq!(releases.load(Ordering::Acquire), 1);

        // Multiple caught-up intervals at the same fence do not reopen.
        for _ in 0..3 {
            tokio::time::advance(CAUGHT_UP_POLL_INTERVAL).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(opens.load(Ordering::Acquire), 1);
        assert_eq!(releases.load(Ordering::Acquire), 1);

        // Advancing the published fence reopens once and releases again when caught up.
        *fence.lock() = Some(test_fence(2));
        tokio::time::advance(CAUGHT_UP_POLL_INTERVAL).await;
        tokio::task::yield_now().await;
        assert_eq!(opens.load(Ordering::Acquire), 2);
        assert_eq!(releases.load(Ordering::Acquire), 2);

        // When the writer exposes no fence, polling reopens on each interval.
        *fence.lock() = None;
        tokio::time::advance(CAUGHT_UP_POLL_INTERVAL).await;
        tokio::task::yield_now().await;
        assert_eq!(opens.load(Ordering::Acquire), 3);
        assert_eq!(releases.load(Ordering::Acquire), 3);

        cancel.cancel();
        let _ = task.await;
    }
}
