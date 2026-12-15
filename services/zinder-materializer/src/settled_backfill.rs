//! Resumable historical backfill and startup-tail seeding for views built from
//! settled canonical blocks.
//!
//! The transaction-component summary and the ZIP-317 conventional-fee
//! distribution share this worker. Each backfills from the first available
//! canonical height up to the block before its seeded live tail, one bounded
//! batch per durable coverage update, without advancing a chain-event cursor.

use std::{num::NonZeroU32, sync::Arc, time::Duration};

use parking_lot::RwLock;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, BlockHeightRange, NetworkUpgradeActivations};
use zinder_materialized_views::{
    BlockCommitContext, CONVENTIONAL_FEE_DISTRIBUTION_CONSUMER_NAME,
    ConventionalFeeDistributionConsumer, MaterializedViewConsumerError,
    MaterializedViewConsumerName, MaterializedViewStore, MaterializedViewStoreError,
    TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME, TimedBackfillCoverage, TimedTailCoverage,
    TransactionComponentSummaryConsumer,
};
use zinder_store::RocksDbCanonicalSecondary;

use crate::{
    CanonicalBlockContextReader, MaterializerError,
    canonical_block_context::resolve_batch_activations,
    materialized_view_replay::materialized_view_write_guard,
    replay_schedule::{
        ViewBackfillGate, nonzero_u32, sleep_or_cancel, wait_until_backfill_admitted_or_cancelled,
    },
};

const BACKFILL_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const BACKFILL_CAUGHT_UP_POLL_INTERVAL: Duration = Duration::from_secs(30);
const BACKFILL_BATCH_BLOCKS: NonZeroU32 = nonzero_u32(256);

/// Structured `event` field values one backfilled view logs.
pub(crate) struct SettledBackfillEvents {
    started: &'static str,
    cancelled: &'static str,
    progress: &'static str,
    completed: &'static str,
    retry: &'static str,
    pub(crate) tail_boundary_initialized: &'static str,
}

/// One view the settled-history backfill materializes.
pub(crate) trait SettledBackfillView: 'static {
    const CONSUMER: MaterializedViewConsumerName;
    /// View name used in log messages and errors.
    const LABEL: &'static str;
    const EVENTS: SettledBackfillEvents;

    fn backfill_coverage(
        store: &MaterializedViewStore,
    ) -> Result<Option<TimedBackfillCoverage>, MaterializedViewStoreError>;
    fn tail_coverage(
        store: &MaterializedViewStore,
    ) -> Result<Option<TimedTailCoverage>, MaterializedViewStoreError>;
    fn widen_tail_boundary_for_startup(
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<bool, MaterializerError>;
    fn write_backfill_batch(
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
        next_coverage: TimedBackfillCoverage,
    ) -> Result<(), MaterializedViewConsumerError>;
    fn write_tail_seed_batch(
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
    ) -> Result<(), MaterializedViewConsumerError>;
}

/// The transaction-component summary view.
pub(crate) struct TransactionComponentView;

impl SettledBackfillView for TransactionComponentView {
    const CONSUMER: MaterializedViewConsumerName = TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME;
    const LABEL: &'static str = "transaction-component";
    const EVENTS: SettledBackfillEvents = SettledBackfillEvents {
        started: "transaction_component_backfill_started",
        cancelled: "transaction_component_backfill_cancelled",
        progress: "transaction_component_backfill_progress",
        completed: "transaction_component_backfill_completed",
        retry: "transaction_component_backfill_retry",
        tail_boundary_initialized: "transaction_component_tail_boundary_initialized",
    };

    fn backfill_coverage(
        store: &MaterializedViewStore,
    ) -> Result<Option<TimedBackfillCoverage>, MaterializedViewStoreError> {
        TransactionComponentSummaryConsumer::backfill_coverage(store)
    }

    fn tail_coverage(
        store: &MaterializedViewStore,
    ) -> Result<Option<TimedTailCoverage>, MaterializedViewStoreError> {
        TransactionComponentSummaryConsumer::tail_coverage(store)
    }

    fn widen_tail_boundary_for_startup(
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<bool, MaterializerError> {
        TransactionComponentSummaryConsumer::widen_tail_boundary_for_startup(store, boundary_height)
            .map_err(|error| MaterializerError::MaterializedViewDispatch(error.to_string()))
    }

    fn write_backfill_batch(
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
        next_coverage: TimedBackfillCoverage,
    ) -> Result<(), MaterializedViewConsumerError> {
        TransactionComponentSummaryConsumer::new().write_backfill_batch(
            store,
            blocks,
            next_coverage,
        )
    }

    fn write_tail_seed_batch(
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
    ) -> Result<(), MaterializedViewConsumerError> {
        TransactionComponentSummaryConsumer::new().write_tail_seed_batch(store, blocks)
    }
}

/// The ZIP-317 conventional-fee distribution view.
pub(crate) struct ConventionalFeeDistributionView;

impl SettledBackfillView for ConventionalFeeDistributionView {
    const CONSUMER: MaterializedViewConsumerName = CONVENTIONAL_FEE_DISTRIBUTION_CONSUMER_NAME;
    const LABEL: &'static str = "conventional-fee distribution";
    const EVENTS: SettledBackfillEvents = SettledBackfillEvents {
        started: "conventional_fee_distribution_backfill_started",
        cancelled: "conventional_fee_distribution_backfill_cancelled",
        progress: "conventional_fee_distribution_backfill_progress",
        completed: "conventional_fee_distribution_backfill_completed",
        retry: "conventional_fee_distribution_backfill_retry",
        tail_boundary_initialized: "conventional_fee_distribution_tail_boundary_initialized",
    };

    fn backfill_coverage(
        store: &MaterializedViewStore,
    ) -> Result<Option<TimedBackfillCoverage>, MaterializedViewStoreError> {
        ConventionalFeeDistributionConsumer::backfill_coverage(store)
    }

    fn tail_coverage(
        store: &MaterializedViewStore,
    ) -> Result<Option<TimedTailCoverage>, MaterializedViewStoreError> {
        ConventionalFeeDistributionConsumer::tail_coverage(store)
    }

    fn widen_tail_boundary_for_startup(
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<bool, MaterializerError> {
        ConventionalFeeDistributionConsumer::widen_tail_boundary_for_startup(store, boundary_height)
            .map_err(|error| MaterializerError::MaterializedViewDispatch(error.to_string()))
    }

    fn write_backfill_batch(
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
        next_coverage: TimedBackfillCoverage,
    ) -> Result<(), MaterializedViewConsumerError> {
        ConventionalFeeDistributionConsumer::new().write_backfill_batch(
            store,
            blocks,
            next_coverage,
        )
    }

    fn write_tail_seed_batch(
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
    ) -> Result<(), MaterializedViewConsumerError> {
        ConventionalFeeDistributionConsumer::new().write_tail_seed_batch(store, blocks)
    }
}

/// Seeds the canonical visible range already covered by the event cursor that
/// a newly added view inherits at startup.
///
/// The tail boundary is initialized separately before this call. Batches are
/// cursor-neutral, resumable after a crash, and remain owned by normal reorg
/// events once the tailer starts.
pub(crate) fn seed_visible_tail<V: SettledBackfillView>(
    canonical: &RocksDbCanonicalSecondary,
    activations: &NetworkUpgradeActivations,
    materialized_view_store: &MaterializedViewStore,
    through_height: BlockHeight,
    batch_blocks: NonZeroU32,
) -> Result<(), MaterializerError> {
    loop {
        let tail = V::tail_coverage(materialized_view_store)?.ok_or_else(|| {
            dispatch_error(format!(
                "{} tail boundary is missing during startup seeding",
                V::LABEL
            ))
        })?;
        let next_height = tail
            .complete_through_height
            .map_or(Some(tail.boundary_height), BlockHeight::next)
            .ok_or_else(|| dispatch_error(format!("{} startup tail height overflow", V::LABEL)))?;
        if next_height > through_height {
            return Ok(());
        }
        let batch_end = BlockHeight::new(
            next_height
                .value()
                .saturating_add(batch_blocks.get().saturating_sub(1))
                .min(through_height.value()),
        );
        let contexts = read_canonical_context_batch(
            canonical,
            activations,
            BlockHeightRange::inclusive(next_height, batch_end),
        )?;
        let _write_guard = materialized_view_write_guard();
        V::write_tail_seed_batch(materialized_view_store, &contexts)
            .map_err(|error| dispatch_error(error.to_string()))?;
    }
}

/// Bounded controls for a settled-history backfill.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SettledBackfillConfig {
    /// Maximum settled canonical blocks processed per durable coverage update.
    pub batch_blocks: NonZeroU32,
}

impl SettledBackfillConfig {
    /// Limits the materializer runs each backfill with.
    pub const DEFAULT: Self = Self {
        batch_blocks: BACKFILL_BATCH_BLOCKS,
    };
}

/// Existing storage handles a settled-history backfill reads and writes.
#[derive(Clone)]
pub struct SettledBackfillContext {
    canonical: Arc<RwLock<RocksDbCanonicalSecondary>>,
    activations: Arc<NetworkUpgradeActivations>,
    materialized_view_store: MaterializedViewStore,
}

impl SettledBackfillContext {
    /// Groups the canonical secondary and materialized-view store for task startup.
    #[must_use]
    pub const fn new(
        canonical: Arc<RwLock<RocksDbCanonicalSecondary>>,
        activations: Arc<NetworkUpgradeActivations>,
        materialized_view_store: MaterializedViewStore,
    ) -> Self {
        Self {
            canonical,
            activations,
            materialized_view_store,
        }
    }
}

/// Spawns the non-readiness-blocking transaction-component backfill task.
#[must_use = "await the handle during shutdown"]
pub fn spawn_transaction_component_backfill_task(
    config: SettledBackfillConfig,
    context: SettledBackfillContext,
    backfill_gate: ViewBackfillGate,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(run_backfill::<TransactionComponentView>(
        config,
        context,
        backfill_gate,
        cancel,
    ))
}

/// Spawns the non-readiness-blocking conventional-fee distribution backfill task.
#[must_use = "await the handle during shutdown"]
pub fn spawn_conventional_fee_distribution_backfill_task(
    config: SettledBackfillConfig,
    context: SettledBackfillContext,
    backfill_gate: ViewBackfillGate,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(run_backfill::<ConventionalFeeDistributionView>(
        config,
        context,
        backfill_gate,
        cancel,
    ))
}

async fn run_backfill<V: SettledBackfillView>(
    config: SettledBackfillConfig,
    context: SettledBackfillContext,
    backfill_gate: ViewBackfillGate,
    cancel: CancellationToken,
) {
    tracing::info!(
        target: "zinder::materializer",
        event = V::EVENTS.started,
        batch_blocks = config.batch_blocks.get(),
        "{} historical backfill started",
        V::LABEL
    );

    loop {
        if wait_until_backfill_admitted_or_cancelled(&backfill_gate, &cancel).await {
            return;
        }
        let backfill = backfill_next_batch::<V>(config, context.clone());
        let progress = tokio::select! {
            () = cancel.cancelled() => {
                tracing::info!(
                    target: "zinder::materializer",
                    event = V::EVENTS.cancelled,
                    "{} historical backfill cancelled",
                    V::LABEL
                );
                return;
            }
            progress = backfill => progress,
        };

        match progress {
            Ok(BackfillProgress::Advanced {
                from_height,
                through_height,
                transaction_count,
            }) => {
                tracing::info!(
                    target: "zinder::materializer",
                    event = V::EVENTS.progress,
                    from_height = from_height.value(),
                    through_height = through_height.value(),
                    transaction_count,
                    "{} historical backfill advanced",
                    V::LABEL
                );
            }
            Ok(BackfillProgress::CaughtUp { through_height }) => {
                tracing::info!(
                    target: "zinder::materializer",
                    event = V::EVENTS.completed,
                    through_height = through_height.map(BlockHeight::value),
                    "{} historical backfill is caught up to the settled tip",
                    V::LABEL
                );
                if sleep_or_cancel(BACKFILL_CAUGHT_UP_POLL_INTERVAL, &cancel).await {
                    return;
                }
            }
            Err(error) => {
                tracing::warn!(
                    target: "zinder::materializer",
                    event = V::EVENTS.retry,
                    error = %error,
                    retry_delay_seconds = BACKFILL_RETRY_INTERVAL.as_secs(),
                    "{} historical backfill batch failed; retrying",
                    V::LABEL
                );
                if sleep_or_cancel(BACKFILL_RETRY_INTERVAL, &cancel).await {
                    return;
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BackfillProgress {
    Advanced {
        from_height: BlockHeight,
        through_height: BlockHeight,
        transaction_count: usize,
    },
    CaughtUp {
        through_height: Option<BlockHeight>,
    },
}

async fn backfill_next_batch<V: SettledBackfillView>(
    config: SettledBackfillConfig,
    context: SettledBackfillContext,
) -> Result<BackfillProgress, MaterializerError> {
    tokio::task::spawn_blocking(move || backfill_next_batch_blocking::<V>(config, &context))
        .await
        .map_err(|error| MaterializerError::BlockingTaskFailed {
            reason: error.to_string(),
        })?
}

fn backfill_next_batch_blocking<V: SettledBackfillView>(
    config: SettledBackfillConfig,
    context: &SettledBackfillContext,
) -> Result<BackfillProgress, MaterializerError> {
    let coverage = V::backfill_coverage(&context.materialized_view_store)?;
    let Some(batch) = read_next_backfill_batch::<V>(config, context, coverage)? else {
        return Ok(BackfillProgress::CaughtUp {
            through_height: coverage.map(|coverage| coverage.complete_through_height),
        });
    };
    let transaction_count = batch
        .contexts
        .iter()
        .map(|block| block.transactions.len())
        .sum();
    let next_coverage = TimedBackfillCoverage::new(
        coverage.map_or(batch.first_available_height, |coverage| {
            coverage.complete_from_height
        }),
        batch.through_height,
        coverage.map_or(batch.first_block_time_unix_seconds, |coverage| {
            coverage.complete_from_time_unix_seconds
        }),
        batch.last_block_time_unix_seconds,
    );
    let _write_guard = materialized_view_write_guard();
    V::write_backfill_batch(
        &context.materialized_view_store,
        &batch.contexts,
        next_coverage,
    )
    .map_err(|error| dispatch_error(error.to_string()))?;

    Ok(BackfillProgress::Advanced {
        from_height: batch.from_height,
        through_height: batch.through_height,
        transaction_count,
    })
}

/// One hydrated settled range plus the coverage inputs it advances.
struct HydratedBackfillBatch {
    from_height: BlockHeight,
    through_height: BlockHeight,
    first_available_height: BlockHeight,
    first_block_time_unix_seconds: i64,
    last_block_time_unix_seconds: i64,
    contexts: Vec<BlockCommitContext>,
}

/// Hydrates the next settled range while holding the canonical read lock, or
/// returns `None` once the backfill reaches the live tail or settled tip.
///
/// The lock is released before the materialized-view write so a long batch
/// write never blocks the tailer from advancing the shared secondary.
fn read_next_backfill_batch<V: SettledBackfillView>(
    config: SettledBackfillConfig,
    context: &SettledBackfillContext,
    coverage: Option<TimedBackfillCoverage>,
) -> Result<Option<HydratedBackfillBatch>, MaterializerError> {
    let canonical = context.canonical.read();
    let chain_epoch = canonical.chain_epoch()?;
    let first_available_height = canonical.history_bounds().first_available_height();
    let from_height = next_backfill_height::<V>(coverage, first_available_height)?;
    let Some(target_height) = historical_backfill_target(
        chain_epoch.settled_tip_height,
        V::tail_coverage(&context.materialized_view_store)?,
    ) else {
        return Ok(None);
    };
    if from_height > target_height {
        return Ok(None);
    }
    let through_height = BlockHeight::new(
        from_height
            .value()
            .saturating_add(config.batch_blocks.get().saturating_sub(1))
            .min(target_height.value()),
    );
    let activations = resolve_batch_activations(&canonical, Some(&context.activations))?;
    let contexts = read_canonical_context_batch(
        &canonical,
        &activations,
        BlockHeightRange::inclusive(from_height, through_height),
    )?;
    drop(canonical);
    let (Some(first), Some(last)) = (contexts.first(), contexts.last()) else {
        return Err(dispatch_error(format!(
            "{} backfill hydrated an empty batch",
            V::LABEL
        )));
    };
    Ok(Some(HydratedBackfillBatch {
        from_height,
        through_height,
        first_available_height,
        first_block_time_unix_seconds: first.block_time_unix_seconds,
        last_block_time_unix_seconds: last.block_time_unix_seconds,
        contexts,
    }))
}

fn historical_backfill_target(
    settled_tip_height: BlockHeight,
    tail: Option<TimedTailCoverage>,
) -> Option<BlockHeight> {
    let Some(tail) = tail else {
        return Some(settled_tip_height);
    };
    let height_before_tail = tail.boundary_height.value().checked_sub(1)?;
    Some(BlockHeight::new(
        settled_tip_height.value().min(height_before_tail),
    ))
}

fn next_backfill_height<V: SettledBackfillView>(
    coverage: Option<TimedBackfillCoverage>,
    first_available_height: BlockHeight,
) -> Result<BlockHeight, MaterializerError> {
    let Some(coverage) = coverage else {
        return Ok(first_available_height);
    };
    if coverage.complete_from_height != first_available_height {
        return Err(dispatch_error(format!(
            "{} backfill coverage starts at {}, expected {}",
            V::LABEL,
            coverage.complete_from_height.value(),
            first_available_height.value()
        )));
    }
    coverage
        .complete_through_height
        .next()
        .ok_or_else(|| dispatch_error(format!("{} backfill height overflow", V::LABEL)))
}

/// Hydrates one connected settled range into ordered block contexts.
///
/// The contexts carry no final note-commitment roots and no transparent spend
/// facts: the backfills and tail seeds that call this never read them, so
/// they also never wait for the spent-output record.
fn read_canonical_context_batch(
    canonical: &RocksDbCanonicalSecondary,
    activations: &NetworkUpgradeActivations,
    range: BlockHeightRange,
) -> Result<Vec<BlockCommitContext>, MaterializerError> {
    let contexts = CanonicalBlockContextReader::new(canonical, activations)
        .without_final_roots()
        .without_transparent_spends()
        .read_ordered_block_commit_contexts(range)?;
    if contexts.len() != range.into_iter().len() {
        return Err(dispatch_error(format!(
            "canonical heights {}..={} hydrated {} blocks",
            range.start.value(),
            range.end.value(),
            contexts.len()
        )));
    }
    Ok(contexts)
}

const fn dispatch_error(reason: String) -> MaterializerError {
    MaterializerError::MaterializedViewDispatch(reason)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backfill_resumes_after_contiguous_coverage() -> Result<(), MaterializerError> {
        let first_available_height = BlockHeight::new(101);
        assert_eq!(
            next_backfill_height::<TransactionComponentView>(None, first_available_height)?,
            first_available_height
        );
        assert_eq!(
            next_backfill_height::<ConventionalFeeDistributionView>(
                Some(TimedBackfillCoverage::new(
                    first_available_height,
                    BlockHeight::new(256),
                    1_600_000_000,
                    1_600_000_001,
                )),
                first_available_height
            )?,
            BlockHeight::new(257)
        );
        Ok(())
    }

    #[test]
    fn backfill_rejects_wrong_coverage_floor() {
        let outcome = next_backfill_height::<TransactionComponentView>(
            Some(TimedBackfillCoverage::new(
                BlockHeight::new(100),
                BlockHeight::new(256),
                1_600_000_000,
                1_600_000_001,
            )),
            BlockHeight::new(101),
        );
        assert!(matches!(
            outcome,
            Err(MaterializerError::MaterializedViewDispatch(_))
        ));
    }

    #[test]
    fn historical_backfill_stops_before_the_live_tail() {
        let tail = TimedTailCoverage {
            boundary_height: BlockHeight::new(101),
            complete_through_height: Some(BlockHeight::new(110)),
            complete_through_time_unix_seconds: Some(1_700_000_000),
        };
        assert_eq!(
            historical_backfill_target(BlockHeight::new(105), Some(tail)),
            Some(BlockHeight::new(100))
        );
        assert_eq!(
            historical_backfill_target(BlockHeight::new(99), Some(tail)),
            Some(BlockHeight::new(99))
        );
    }
}
