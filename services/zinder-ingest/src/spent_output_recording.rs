//! Background recording of the outputs each block spends.
//!
//! A live commit stays block-local, so the canonical store records the
//! outputs each block's inputs spend after the block commits. This pass
//! resolves runs of blocks above the recorded heights on its own canonical
//! secondary, remembering the unspent outputs it walked in a bounded
//! [`SpentOutputResolver`], and the writer commits each run through its
//! command queue between live commits. The store refuses a run that no
//! longer extends the recorded heights on the chain it holds, as after a
//! reorg replaced a block the run read, and the pass resolves again from the
//! recorded heights. The pass runs only while historical work may run.

use std::{future::Future, path::PathBuf, sync::Arc, time::Duration};

use parking_lot::Mutex;
use thiserror::Error;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, NetworkUpgradeActivations};
use zinder_store::{
    CanonicalReorgPolicy, RawBlobRetention, RocksDbCanonicalSecondary, RocksDbResourceBudget,
    SpentOutputCommit, SpentOutputResolver, SpentOutputRun,
};

use crate::{
    background_pass::BackgroundSecondary,
    runtime_config::{
        HistoricalWorkGate, sleep_or_cancel, wait_until_historical_work_or_cancelled,
    },
    writer::control::CanonicalControlHandle,
};

/// How long the pass waits before looking for new blocks once every visible
/// block is recorded, or after the writer refused a run.
const CAUGHT_UP_POLL_INTERVAL: Duration = Duration::from_secs(1);
/// How long the pass waits before retrying after a store or writer error.
const RETRY_INTERVAL: Duration = Duration::from_secs(10);

/// The canonical writer the pass hands resolved runs to.
pub trait SpentOutputRunWriter: Send + Sync + 'static {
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

/// Spawns the recording pass, which returns once `cancel` fires.
#[must_use]
pub fn spawn_spent_output_recording_task<Writer: SpentOutputRunWriter>(
    context: SpentOutputRecordingContext<Writer>,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(run_spent_output_recording(context, cancel))
}

async fn run_spent_output_recording<Writer: SpentOutputRunWriter>(
    context: SpentOutputRecordingContext<Writer>,
    cancel: CancellationToken,
) {
    let Some(secondary) = BackgroundSecondary {
        canonical_primary_path: &context.canonical_primary_path,
        secondary_path: &context.secondary_path,
        network_upgrade_activations: &context.network_upgrade_activations,
        raw_blob_retention: context.raw_blob_retention,
        reorg_policy: context.reorg_policy,
        resource_budget: context.resource_budget,
    }
    .open_when_published(
        || context.gate.record_open_metric(),
        &cancel,
        "spent_output_recording_secondary_unavailable",
    )
    .await
    else {
        return;
    };
    tracing::info!(
        target: "zinder::ingest",
        event = "spent_output_recording_started",
        cache_max_outputs = context.cache_max_outputs,
        "spent-output recording started"
    );
    let pass = Arc::new(Mutex::new(RecordingPass {
        secondary,
        resolver: SpentOutputResolver::new(context.cache_max_outputs),
    }));
    loop {
        if wait_until_historical_work_or_cancelled(&context.gate, &cancel).await {
            return;
        }
        let pause = match record_next_run(&pass, &context.writer).await {
            Ok(StepOutcome::Recorded) => continue,
            Ok(StepOutcome::CaughtUp) => CAUGHT_UP_POLL_INTERVAL,
            Err(SpentOutputRunWriteError::Refused { reason }) => {
                metrics::counter!("zinder_ingest_spent_output_runs_refused_total").increment(1);
                tracing::info!(
                    target: "zinder::ingest",
                    event = "spent_output_run_refused",
                    reason = %reason,
                    "the canonical writer refused a spent-output run, so the pass resolves it again"
                );
                CAUGHT_UP_POLL_INTERVAL
            }
            Err(SpentOutputRunWriteError::Unavailable { reason }) => {
                metrics::counter!("zinder_ingest_spent_output_recording_retries_total")
                    .increment(1);
                tracing::warn!(
                    target: "zinder::ingest",
                    event = "spent_output_recording_retry",
                    reason = %reason,
                    retry_interval_seconds = RETRY_INTERVAL.as_secs(),
                    "spent-output recording stopped on a transient error and will retry"
                );
                RETRY_INTERVAL
            }
        };
        if sleep_or_cancel(pause, &cancel).await {
            return;
        }
    }
}

enum StepOutcome {
    Recorded,
    CaughtUp,
}

/// The secondary the pass reads and the outputs it remembers between runs.
struct RecordingPass {
    secondary: RocksDbCanonicalSecondary,
    resolver: SpentOutputResolver,
}

/// The heights the store had recorded when the pass looked, and the next run
/// above them, or `None` when every visible block is recorded.
struct NextRun {
    recorded_through: Option<BlockHeight>,
    run: Option<SpentOutputRun>,
}

impl RecordingPass {
    /// Catches the secondary up and resolves the next run above the recorded
    /// heights.
    fn resolve_next_run(&mut self) -> Result<NextRun, SpentOutputRunWriteError> {
        let unavailable =
            |error: zinder_store::CanonicalStoreError| SpentOutputRunWriteError::Unavailable {
                reason: error.to_string(),
            };
        self.secondary
            .try_catch_up_following()
            .map_err(unavailable)?;
        let recorded_through = self
            .secondary
            .spent_outputs_recorded_through()
            .map_err(unavailable)?;
        let Some(range) = self
            .secondary
            .next_unrecorded_spent_output_range()
            .map_err(unavailable)?
        else {
            return Ok(NextRun {
                recorded_through,
                run: None,
            });
        };
        let run = self
            .secondary
            .resolve_spent_outputs(&mut self.resolver, range)
            .map_err(unavailable)?;
        Ok(NextRun {
            recorded_through,
            run: Some(run),
        })
    }
}

fn set_recorded_height(height: BlockHeight) {
    metrics::gauge!("zinder_ingest_spent_outputs_recorded_height").set(f64::from(height.value()));
}

async fn record_next_run(
    pass: &Arc<Mutex<RecordingPass>>,
    writer: &impl SpentOutputRunWriter,
) -> Result<StepOutcome, SpentOutputRunWriteError> {
    let resolving = Arc::clone(pass);
    let resolved = tokio::task::spawn_blocking(move || {
        let mut pass = resolving.lock();
        let run = pass.resolve_next_run();
        (run, pass.resolver.cached_outputs())
    })
    .await
    .map_err(|error| SpentOutputRunWriteError::Unavailable {
        reason: error.to_string(),
    })?;
    let (next, cached_outputs) = resolved;
    #[allow(
        clippy::cast_precision_loss,
        reason = "the cached output count is a gauge; f64 precision suffices"
    )]
    metrics::gauge!("zinder_ingest_spent_output_cached_outputs").set(cached_outputs as f64);
    let NextRun {
        recorded_through,
        run,
    } = next?;
    if let Some(recorded_through) = recorded_through {
        set_recorded_height(recorded_through);
    }
    let Some(run) = run else {
        return Ok(StepOutcome::CaughtUp);
    };
    let counts = run.resolution_counts();
    let row_bytes = u64::try_from(run.row_bytes()).unwrap_or(u64::MAX);
    let Some(commit) = writer.commit_spent_outputs(run).await? else {
        return Ok(StepOutcome::CaughtUp);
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
    set_recorded_height(commit.recorded_through);
    Ok(StepOutcome::Recorded)
}
