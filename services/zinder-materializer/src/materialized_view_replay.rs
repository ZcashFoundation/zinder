//! Materialized-view replay driven by canonical storage.
//!
//! The tailer holds the view store primary, follows the materializer's
//! canonical secondary, hydrates each transition's committed block contexts,
//! and hands those contexts to
//! [`zinder_materialized_views::MaterializedViewStore::write_chain_event_page`].
//! Consumer writes, transition progress, and cursor advances land in one
//! materialized-view write batch per dispatched page.
//!
//! Reader processes such as `zinder-explorer` open the same
//! materialized-view store path in secondary mode (per
//! [`zinder_materialized_views::MaterializedViewStore::open_secondary`]) and advance their view via
//! [`zinder_materialized_views::MaterializedViewStore::try_catch_up`].

use std::{
    collections::HashMap,
    num::NonZeroU32,
    path::Path,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use parking_lot::{Mutex, MutexGuard, RwLock};
use prost::Message as _;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, BlockHeightRange, BlockId, ChainEpoch, NetworkUpgradeActivations};
use zinder_materialized_views::MaterializedViewRead;
use zinder_materialized_views::{
    BLOCK_PRODUCTION_TIME_CONSUMER_NAME, BLOCK_SUMMARY_COLUMN_FAMILY, BlockCommitContext,
    BlockKeyedConsumer, BlockProductionTimeConsumer, CONVENTIONAL_FEE_DISTRIBUTION_CONSUMER_NAME,
    ChainEventBlockJoin, ChainEventDispatchConsumers, ChainEventDispatchInputs,
    ChainEventWriteProgress, MaterializedViewConsumer, MaterializedViewConsumerName,
    MaterializedViewDispatch, MaterializedViewError, MaterializedViewReplayStop,
    MaterializedViewState, MaterializedViewStore, MaterializedViewStoreError,
    MaterializedViewStoreOptions, MaterializedViewTransitionPhase,
    MaterializedViewTransitionProgress, MaterializedViewTransitionTarget,
    MaterializedViewWriteMeasurement, PAID_FEE_DISTRIBUTION_CONSUMER_NAME,
    TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME, TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME,
    TRANSPARENT_OUTPOINT_SPEND_INDEX_COLUMN_FAMILY, VALUE_POOL_FLOW_HISTORY_CONSUMER_NAME,
    bundled_materialized_view_consumer_definitions,
};
use zinder_proto::v1::wallet::{MaterializedViewHealth, MaterializedViewStatus};
use zinder_runtime::{
    ComposedReadiness, IngestPhase, Readiness, ReadinessCause, ReadinessInput,
    RuntimeMemorySnapshot,
};
use zinder_store::{
    BlockHashLookup, CanonicalEventCursor, CanonicalEventHistoryRequest, CanonicalEventKind,
    CanonicalReorgPolicy, CanonicalRetainedEvent, CanonicalStoreError, ChainEpochCommitted,
    ChainEvent, ChainRangeReverted, MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS,
    RocksDbCanonicalSecondary, RocksDbResourceBudget,
};

use crate::{
    CanonicalBlockContextReader, MaterializedViewReplayConfig, MaterializerError, PrevoutCache,
    canonical_block_context::{
        DEFAULT_PREVOUT_CACHE_MAX_OUTPUTS, PREVOUT_CACHE_WARMUP_MIN_REMAINING_BLOCKS,
    },
    error::{error_class, outcome_status},
    replay_schedule::{ViewBackfillGate, nonzero_u32, sleep_or_cancel},
    require_genesis_complete_history,
    settled_backfill::{
        ConventionalFeeDistributionView, SettledBackfillView, TransactionComponentView,
        seed_visible_tail,
    },
};

mod transparent_address_ranking;

use transparent_address_ranking::RankingBuildProgress;
pub use transparent_address_ranking::TransparentAddressRankingBuildStep;
pub use zinder_runtime::{
    DEFAULT_DERIVED_MIN_FREE_BYTES as DEFAULT_EXPLORER_VIEWS_MIN_FREE_BYTES, VolumeSpaceGuard,
};

const MATERIALIZED_VIEW_REPLAY_STAGE_READ_EVENTS: &str = "read_events";
const MATERIALIZED_VIEW_REPLAY_STAGE_HYDRATE_BLOCKS: &str = "hydrate_blocks";
const MATERIALIZED_VIEW_REPLAY_STAGE_DISPATCH_EVENT: &str = "dispatch_event";
const MATERIALIZED_VIEW_WRITE_SOURCE_CHAIN_EVENT: &str = "chain_event";
const MATERIALIZED_VIEW_REPLAY_POLICY_LABEL: &str = "canonical-first";
static MATERIALIZED_VIEW_WRITE_LOCK: Mutex<()> = Mutex::new(());

pub(crate) fn materialized_view_write_guard() -> MutexGuard<'static, ()> {
    MATERIALIZED_VIEW_WRITE_LOCK.lock()
}

/// Default poll cadence for the materialized-view tailer when the canonical store is
/// ingesting faster than chain-event notifications arrive.
pub const DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Retained canonical transitions read in one event page.
const MATERIALIZED_VIEW_REPLAY_EVENT_PAGE: NonZeroU32 = nonzero_u32(256);

/// Cadence for refreshing the persisted [`MaterializedViewStatus`] while one
/// catch-up pass stays inside a long rebuild.
const MATERIALIZED_VIEW_STATUS_PERSIST_INTERVAL: Duration = Duration::from_secs(1);

/// Canonical blocks one backfill tail-seed batch hydrates.
const BACKFILL_TAIL_SEED_BATCH_BLOCKS: NonZeroU32 = nonzero_u32(256);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MaterializedViewReplayBudgetState {
    Normal,
    Degraded,
    Paused,
}

impl MaterializedViewReplayBudgetState {
    const fn as_label(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Degraded => "degraded",
            Self::Paused => "paused",
        }
    }

    const fn is_paused(self) -> bool {
        matches!(self, Self::Paused)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct EffectiveMaterializedViewReplayLimits {
    state: MaterializedViewReplayBudgetState,
    batch_blocks: u32,
    memory_budget_bytes: Option<u64>,
    memory_pressure_ratio: Option<f64>,
    phase_gate_engaged: bool,
    volume_space_low: bool,
}

/// Returns whether the canonical writer's phase gives the storage budget
/// exclusively to canonical work by pausing materialized-view replay.
///
/// Replay fails closed until the writer reports
/// [`IngestPhase::FollowingTip`]. This keeps construction, catch-up, and an
/// unreachable writer from admitting materialized-view work.
const fn phase_engages_replay_gate(phase: Option<IngestPhase>) -> bool {
    !matches!(phase, Some(IngestPhase::FollowingTip))
}

#[derive(Clone, Debug)]
struct MaterializedViewReplayBudget {
    config: MaterializedViewReplayConfig,
    memory_state: MaterializedViewReplayBudgetState,
    applied_state: MaterializedViewReplayBudgetState,
    /// Live source of the canonical writer's phase for the canonical-phase
    /// gate; the writer-phase observer stamps the phase `WriterStatus` reports
    /// on this shared handle every second.
    phase_gate: Option<Readiness>,
    /// Process cancellation sampled at replay page boundaries.
    cancel: Option<CancellationToken>,
    /// Free-space floor on the store volume, shared by every budget in the
    /// process so each transition is logged once.
    volume_space: Option<Arc<VolumeSpaceGuard>>,
}

impl MaterializedViewReplayBudget {
    const fn new(config: MaterializedViewReplayConfig) -> Self {
        Self {
            config,
            memory_state: MaterializedViewReplayBudgetState::Normal,
            applied_state: MaterializedViewReplayBudgetState::Normal,
            phase_gate: None,
            cancel: None,
            volume_space: None,
        }
    }

    const fn with_phase_gate(config: MaterializedViewReplayConfig, readiness: Readiness) -> Self {
        Self {
            config,
            memory_state: MaterializedViewReplayBudgetState::Normal,
            applied_state: MaterializedViewReplayBudgetState::Normal,
            phase_gate: Some(readiness),
            cancel: None,
            volume_space: None,
        }
    }

    fn with_phase_gate_and_cancel(
        config: MaterializedViewReplayConfig,
        readiness: Readiness,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            config,
            memory_state: MaterializedViewReplayBudgetState::Normal,
            applied_state: MaterializedViewReplayBudgetState::Normal,
            phase_gate: Some(readiness),
            cancel: Some(cancel),
            volume_space: None,
        }
    }

    fn with_volume_space_guard(mut self, volume_space: Option<Arc<VolumeSpaceGuard>>) -> Self {
        self.volume_space = volume_space;
        self
    }

    fn is_cancelled(&self) -> bool {
        self.cancel
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
    }

    fn evaluate_current(&mut self) -> EffectiveMaterializedViewReplayLimits {
        let phase = self
            .phase_gate
            .as_ref()
            .map_or(Some(IngestPhase::FollowingTip), Readiness::phase);
        self.evaluate(RuntimeMemorySnapshot::sample(), phase)
    }

    fn evaluate(
        &mut self,
        memory_snapshot: RuntimeMemorySnapshot,
        phase: Option<IngestPhase>,
    ) -> EffectiveMaterializedViewReplayLimits {
        let memory_budget_bytes = self
            .config
            .memory_budget_bytes
            .map(std::num::NonZeroU64::get)
            .or(memory_snapshot.cgroup_high_bytes)
            .or(memory_snapshot.cgroup_max_bytes);
        let memory_pressure_bytes = memory_snapshot.non_reclaimable_bytes();
        let memory_pressure_ratio = memory_pressure_bytes.zip(memory_budget_bytes).and_then(
            |(current_bytes, budget_bytes)| {
                (budget_bytes > 0).then(|| u64_to_f64(current_bytes) / u64_to_f64(budget_bytes))
            },
        );
        self.memory_state =
            next_memory_budget_state(self.config, self.memory_state, memory_pressure_ratio);
        let phase_gate_engaged = phase_engages_replay_gate(phase);
        let volume_space_low = self
            .volume_space
            .as_deref()
            .is_some_and(VolumeSpaceGuard::is_low);
        let state = if phase_gate_engaged || volume_space_low {
            MaterializedViewReplayBudgetState::Paused
        } else {
            self.memory_state
        };
        self.applied_state = state;
        EffectiveMaterializedViewReplayLimits {
            state,
            batch_blocks: effective_replay_batch_blocks(self.config, state, memory_pressure_ratio),
            memory_budget_bytes,
            memory_pressure_ratio,
            phase_gate_engaged,
            volume_space_low,
        }
    }
}

/// Tracks memory pressure even while another gate pauses replay.
fn next_memory_budget_state(
    config: MaterializedViewReplayConfig,
    current_state: MaterializedViewReplayBudgetState,
    memory_pressure_ratio: Option<f64>,
) -> MaterializedViewReplayBudgetState {
    let Some(pressure_ratio) = memory_pressure_ratio else {
        return MaterializedViewReplayBudgetState::Normal;
    };
    match current_state {
        MaterializedViewReplayBudgetState::Normal => {
            if pressure_ratio >= config.memory_pause_ratio {
                MaterializedViewReplayBudgetState::Paused
            } else if pressure_ratio >= config.memory_degrade_ratio {
                MaterializedViewReplayBudgetState::Degraded
            } else {
                MaterializedViewReplayBudgetState::Normal
            }
        }
        MaterializedViewReplayBudgetState::Degraded => {
            if pressure_ratio >= config.memory_pause_ratio {
                MaterializedViewReplayBudgetState::Paused
            } else if pressure_ratio < config.memory_resume_ratio {
                MaterializedViewReplayBudgetState::Normal
            } else {
                MaterializedViewReplayBudgetState::Degraded
            }
        }
        MaterializedViewReplayBudgetState::Paused => {
            if pressure_ratio >= config.memory_pause_ratio {
                MaterializedViewReplayBudgetState::Paused
            } else if pressure_ratio >= config.memory_resume_ratio {
                MaterializedViewReplayBudgetState::Degraded
            } else {
                MaterializedViewReplayBudgetState::Normal
            }
        }
    }
}

fn effective_replay_batch_blocks(
    config: MaterializedViewReplayConfig,
    state: MaterializedViewReplayBudgetState,
    memory_pressure_ratio: Option<f64>,
) -> u32 {
    let configured_blocks = config.replay_batch_blocks.get();
    let min_blocks = config.min_replay_batch_blocks.get();
    if state == MaterializedViewReplayBudgetState::Normal {
        return configured_blocks;
    }
    if state == MaterializedViewReplayBudgetState::Paused {
        return 0;
    }
    let midpoint = config.memory_degrade_ratio
        + ((config.memory_pause_ratio - config.memory_degrade_ratio) / 2.0);
    if memory_pressure_ratio.is_some_and(|ratio| ratio >= midpoint) {
        min_blocks
    } else {
        configured_blocks.saturating_div(2).max(min_blocks)
    }
}

/// Opens the replay-host-owned Explorer view store nested under a canonical
/// store path and repairs missing or incompatible bundled views.
///
/// `reorg_policy` is the canonical store's effective window. The store keeps
/// each height undo index only for that many of its newest heights.
pub fn open_primary_materialized_view_store(
    canonical_path: &Path,
    rocksdb_resource_budget: RocksDbResourceBudget,
    reorg_policy: CanonicalReorgPolicy,
) -> Result<MaterializedViewStore, zinder_materialized_views::MaterializedViewStoreError> {
    open_view_generation(
        &MaterializedViewStore::path_for_canonical(canonical_path),
        rocksdb_resource_budget,
        reorg_policy,
    )
}

pub(crate) type PreparedViews = (
    MaterializedViewStore,
    Option<zinder_store::DerivedStoreRebuild>,
);

pub(crate) fn prepare_view_store(
    canonical_path: &Path,
    budget: RocksDbResourceBudget,
    policy: CanonicalReorgPolicy,
) -> Result<PreparedViews, MaterializedViewStoreError> {
    use zinder_store::{DerivedStoreRebuild, StoreAdmissionError};
    let root = MaterializedViewStore::path_for_canonical(canonical_path);
    let path =
        DerivedStoreRebuild::active_path(&root).map_err(MaterializedViewStoreError::Generation)?;
    match open_view_generation(&path, budget, policy) {
        Err(MaterializedViewStoreError::Header(StoreAdmissionError::RebuildRequired)) => {
            let rebuild = DerivedStoreRebuild::begin(&root, &path)
                .map_err(MaterializedViewStoreError::Generation)?;
            let staging = rebuild.staging_path();
            let store = match open_view_generation(staging, budget, policy) {
                // Initial creation can stop between RocksDB's CURRENT and the
                // header batch. Only this unpublished generation is disposable.
                Err(MaterializedViewStoreError::Header(StoreAdmissionError::RebuildRequired)) => {
                    rebuild
                        .discard_staging()
                        .map_err(MaterializedViewStoreError::Generation)?;
                    open_view_generation(staging, budget, policy)?
                }
                outcome => outcome?,
            };
            tracing::warn!(
                target: "zinder::materializer",
                event = "materialized_view_event_coverage_gap",
                "rebuilding the view container; reorg incidents and mempool event counts cannot cover events before retained history"
            );
            Ok((store, Some(rebuild)))
        }
        outcome => Ok((outcome?, None)),
    }
}

fn open_view_generation(
    path: &Path,
    rocksdb_resource_budget: RocksDbResourceBudget,
    reorg_policy: CanonicalReorgPolicy,
) -> Result<MaterializedViewStore, MaterializedViewStoreError> {
    let options = MaterializedViewStoreOptions {
        sync_writes: false,
        rocksdb_resource_budget,
        reorg_policy: Some(reorg_policy),
        ..MaterializedViewStoreOptions::default()
    };
    match MaterializedViewStore::open_explorer_views(path, options) {
        Err(
            MaterializedViewStoreError::ConsumerSchemaMismatch { .. }
            | MaterializedViewStoreError::ExplorerViewManifestRequiresFreshStore,
        ) => MaterializedViewStore::repair_explorer_views(path, options),
        outcome => outcome,
    }
}

/// Prunes the view store's height undo indexes to the reorg window on a
/// blocking thread, logging what each index reclaimed.
///
/// A store written by an earlier release holds undo rows for every height. The
/// pass removes the rows below the window and compacts their range beside
/// replay, which writes only heights above it. Cancellation stops the pass
/// between indexes and between the steps of one; the next start resumes it.
/// Await the handle before shutdown completes, because a running compaction
/// finishes before the task returns.
#[must_use = "the pruning task must be awaited before shutdown completes"]
pub fn spawn_undo_index_pruning_task(
    materialized_view_store: MaterializedViewStore,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::task::spawn_blocking(move || {
        let started_at = Instant::now();
        match materialized_view_store.prune_undo_indexes(|| cancel.is_cancelled()) {
            Ok(prunings) => {
                for pruning in prunings {
                    tracing::info!(
                        target: "zinder::materializer",
                        event = "materialized_view_undo_index_pruned",
                        column_family = pruning.column_family,
                        pruned_through_height = pruning.pruned_through_height.value(),
                        sst_bytes_before = pruning.sst_bytes_before,
                        sst_bytes_after = pruning.sst_bytes_after,
                        elapsed_ms = u64::try_from(started_at.elapsed().as_millis())
                            .unwrap_or(u64::MAX),
                        "reclaimed materialized-view undo rows below the reorg window"
                    );
                }
            }
            Err(error) => tracing::warn!(
                target: "zinder::materializer",
                event = "materialized_view_undo_index_prune_failed",
                error = %error,
                "failed to prune materialized-view undo rows below the reorg window; replay keeps pruning the heights it applies"
            ),
        }
    })
}

/// One block-keyed chain-event consumer selected by the materialized-view store.
#[derive(Clone, Copy)]
struct SelectedBlockConsumer {
    name: MaterializedViewConsumerName,
    join: ChainEventBlockJoin,
    construct: fn() -> Box<dyn BlockKeyedConsumer>,
}

impl SelectedBlockConsumer {
    /// Returns whether the consumer's cursor defines the shared replay boundary
    /// that backfill-owned consumers join at startup.
    const fn defines_replay_boundary(self) -> bool {
        match self.join {
            ChainEventBlockJoin::Replay => true,
            ChainEventBlockJoin::CanonicalBackfill
            | ChainEventBlockJoin::CanonicalSnapshot { .. } => false,
        }
    }

    const fn is_backfill_owned(self) -> bool {
        match self.join {
            ChainEventBlockJoin::CanonicalBackfill => true,
            ChainEventBlockJoin::Replay | ChainEventBlockJoin::CanonicalSnapshot { .. } => false,
        }
    }

    fn receives_chain_events(
        self,
        materialized_view_store: &MaterializedViewStore,
    ) -> Result<bool, MaterializerError> {
        match self.join {
            ChainEventBlockJoin::Replay | ChainEventBlockJoin::CanonicalBackfill => Ok(true),
            ChainEventBlockJoin::CanonicalSnapshot { is_active } => {
                Ok(is_active(materialized_view_store)?)
            }
        }
    }
}

fn selected_block_consumers(
    materialized_view_store: &MaterializedViewStore,
) -> impl Iterator<Item = SelectedBlockConsumer> + '_ {
    bundled_materialized_view_consumer_definitions()
        .iter()
        .filter(|definition| materialized_view_store.has_consumer(definition.schema.name))
        .filter_map(|definition| match definition.dispatch {
            MaterializedViewDispatch::ChainEventBlocks { join, construct } => {
                Some(SelectedBlockConsumer {
                    name: definition.schema.name,
                    join,
                    construct,
                })
            }
            MaterializedViewDispatch::ChainEventEnvelope { .. }
            | MaterializedViewDispatch::MempoolEvents { .. }
            | MaterializedViewDispatch::CanonicalBackfillOnly => None,
        })
}

fn selected_event_only_consumers(
    materialized_view_store: &MaterializedViewStore,
) -> Vec<Box<dyn MaterializedViewConsumer>> {
    bundled_materialized_view_consumer_definitions()
        .iter()
        .filter(|definition| materialized_view_store.has_consumer(definition.schema.name))
        .filter_map(|definition| match definition.dispatch {
            MaterializedViewDispatch::ChainEventEnvelope { construct } => Some(construct()),
            MaterializedViewDispatch::ChainEventBlocks { .. }
            | MaterializedViewDispatch::MempoolEvents { .. }
            | MaterializedViewDispatch::CanonicalBackfillOnly => None,
        })
        .collect()
}

/// Seeds missing event cursors for consumers with dedicated historical backfills.
///
/// A newly declared block consumer normally starts without a cursor, causing
/// every bundled block consumer to replay from retained history. Backfill-owned
/// consumers instead reconstruct settled history from canonical facts. When
/// every other bundled block consumer agrees on one cursor, each missing
/// backfill-owned consumer can join at that exact boundary. A fresh or partially
/// rebuilt materialized-view store is left untouched so the normal replay contract applies.
pub fn seed_backfill_owned_consumer_cursors(
    canonical: &RocksDbCanonicalSecondary,
    activations: &NetworkUpgradeActivations,
    materialized_view_store: &MaterializedViewStore,
) -> Result<(), MaterializerError> {
    let Some(cursor) = unanimous_existing_block_consumer_cursor(materialized_view_store)? else {
        return Ok(());
    };
    let missing_consumers = missing_backfill_consumer_cursors(materialized_view_store, &cursor)?;
    if missing_consumers.is_empty() {
        return Ok(());
    }
    let Some(authoritative_height) =
        materialized_view_store.last_materialized_height_ascending(BLOCK_SUMMARY_COLUMN_FAMILY)?
    else {
        return Ok(());
    };
    BackfillCursorSeed {
        canonical,
        activations,
        materialized_view_store,
        cursor,
        missing_consumers,
        authoritative_height,
    }
    .run()
}

/// One backfill-owned cursor seeding pass over an admitted canonical secondary.
struct BackfillCursorSeed<'canonical> {
    canonical: &'canonical RocksDbCanonicalSecondary,
    activations: &'canonical NetworkUpgradeActivations,
    materialized_view_store: &'canonical MaterializedViewStore,
    cursor: Vec<u8>,
    missing_consumers: Vec<MaterializedViewConsumerName>,
    authoritative_height: BlockHeight,
}

impl BackfillCursorSeed<'_> {
    fn run(&self) -> Result<(), MaterializerError> {
        self.seed_settled_backfill_cursor::<ConventionalFeeDistributionView>()?;
        self.seed_block_production_time_cursor()?;
        self.seed_settled_backfill_cursor::<TransactionComponentView>()?;
        for consumer_name in self.missing_consumers.iter().copied().filter(|name| {
            ![
                CONVENTIONAL_FEE_DISTRIBUTION_CONSUMER_NAME,
                BLOCK_PRODUCTION_TIME_CONSUMER_NAME,
                PAID_FEE_DISTRIBUTION_CONSUMER_NAME,
                TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME,
                VALUE_POOL_FLOW_HISTORY_CONSUMER_NAME,
            ]
            .contains(name)
        }) {
            self.materialized_view_store
                .put_chain_event_cursor(consumer_name, &self.cursor)?;
            tracing::info!(
                target: "zinder::materializer",
                event = "backfill_owned_consumer_cursor_seeded",
                consumer = consumer_name.as_str(),
                "materialized-view consumer joined the existing event boundary; historical coverage remains backfill-owned"
            );
        }
        Ok(())
    }

    fn seed_block_production_time_cursor(&self) -> Result<(), MaterializerError> {
        if self
            .missing_consumers
            .contains(&BLOCK_PRODUCTION_TIME_CONSUMER_NAME)
        {
            let boundary_height = self.authoritative_height.next().ok_or_else(|| {
                MaterializerError::MaterializedViewDispatch(
                    "block-production time tail boundary height overflow".to_owned(),
                )
            })?;
            BlockProductionTimeConsumer::initialize_tail_boundary(
                self.materialized_view_store,
                boundary_height,
            )
            .map_err(|error| MaterializerError::MaterializedViewDispatch(error.to_string()))?;
            self.materialized_view_store
                .put_chain_event_cursor(BLOCK_PRODUCTION_TIME_CONSUMER_NAME, &self.cursor)?;
            tracing::info!(
                target: "zinder::materializer",
                event = "block_production_time_tail_boundary_initialized",
                tail_boundary = boundary_height.value(),
                "block-production time consumer joined the existing materialized-view event boundary"
            );
        }
        if self
            .materialized_view_store
            .consumer_state(BLOCK_PRODUCTION_TIME_CONSUMER_NAME)?
            .is_some()
        {
            return Ok(());
        }
        let chain_epoch = self.canonical.chain_epoch()?;
        let tip_hash = self
            .canonical
            .block_header_at(self.authoritative_height)?
            .ok_or_else(|| {
                MaterializerError::MaterializedViewDispatch(format!(
                    "canonical block {} is missing while seeding block-production time state",
                    self.authoritative_height.value(),
                ))
            })?
            .block_hash;
        self.materialized_view_store.put_consumer_state(
            BLOCK_PRODUCTION_TIME_CONSUMER_NAME,
            MaterializedViewState {
                chain_epoch_id: chain_epoch.id,
                tip_height: self.authoritative_height,
                tip_hash,
                revision: 1,
                coverage: None,
            },
        )?;
        Ok(())
    }

    /// Joins a settled-backfill view to the existing event boundary: widens
    /// its live tail to the settled boundary, seeds the visible blocks the tail
    /// lacks, and gives the view the shared cursor when it has none.
    fn seed_settled_backfill_cursor<V: SettledBackfillView>(
        &self,
    ) -> Result<(), MaterializerError> {
        let cursor_is_missing = self.missing_consumers.contains(&V::CONSUMER);
        let desired_tail_boundary = backfill_consumer_tail_boundary(
            self.canonical.chain_epoch()?.settled_tip_height,
            self.authoritative_height,
            V::LABEL,
        )?;
        let tail_boundary_changed = V::widen_tail_boundary_for_startup(
            self.materialized_view_store,
            desired_tail_boundary,
        )?;
        let tail_needs_seed = V::tail_coverage(self.materialized_view_store)?.is_some_and(|tail| {
            tail.complete_through_height
                .is_none_or(|through| through < self.authoritative_height)
        });
        if !(cursor_is_missing || tail_boundary_changed || tail_needs_seed) {
            return Ok(());
        }
        seed_visible_tail::<V>(
            self.canonical,
            self.activations,
            self.materialized_view_store,
            self.authoritative_height,
            BACKFILL_TAIL_SEED_BATCH_BLOCKS,
        )?;
        if cursor_is_missing {
            self.materialized_view_store
                .put_chain_event_cursor(V::CONSUMER, &self.cursor)?;
        }
        let tail_boundary = V::tail_coverage(self.materialized_view_store)?
            .ok_or_else(|| {
                MaterializerError::MaterializedViewDispatch(format!(
                    "{} tail coverage disappeared during startup",
                    V::LABEL
                ))
            })?
            .boundary_height;
        tracing::info!(
            target: "zinder::materializer",
            event = V::EVENTS.tail_boundary_initialized,
            cursor_seeded = cursor_is_missing,
            tail_boundary = tail_boundary.value(),
            "{} consumer joined the existing materialized-view event boundary",
            V::LABEL
        );
        Ok(())
    }
}

pub(crate) fn unanimous_existing_block_consumer_cursor(
    materialized_view_store: &MaterializedViewStore,
) -> Result<Option<Vec<u8>>, MaterializerError> {
    let mut agreed_cursor: Option<Vec<u8>> = None;
    for consumer in selected_block_consumers(materialized_view_store)
        .filter(|consumer| consumer.defines_replay_boundary())
    {
        let Some(candidate) = materialized_view_store.get_chain_event_cursor(consumer.name)? else {
            return Ok(None);
        };
        if agreed_cursor
            .as_ref()
            .is_some_and(|existing| existing != &candidate)
        {
            return Err(MaterializerError::MaterializedViewDispatch(
                "existing block materialized-view consumer cursors disagree while seeding backfill-owned consumers"
                    .to_owned(),
            ));
        }
        agreed_cursor = Some(candidate);
    }
    Ok(agreed_cursor)
}

fn missing_backfill_consumer_cursors(
    materialized_view_store: &MaterializedViewStore,
    cursor: &[u8],
) -> Result<Vec<MaterializedViewConsumerName>, MaterializerError> {
    let mut missing_consumers = Vec::new();
    for consumer_name in selected_block_consumers(materialized_view_store)
        .filter(|consumer| consumer.is_backfill_owned())
        .map(|consumer| consumer.name)
    {
        match materialized_view_store.get_chain_event_cursor(consumer_name)? {
            Some(existing) if existing != cursor => {
                return Err(MaterializerError::MaterializedViewDispatch(
                    "backfill-owned materialized-view consumer cursor disagrees with the existing block consumer boundary"
                        .to_owned(),
                ));
            }
            Some(_) => {}
            None => missing_consumers.push(consumer_name),
        }
    }
    Ok(missing_consumers)
}

pub(crate) fn backfill_consumer_tail_boundary(
    settled_tip_height: BlockHeight,
    authoritative_height: BlockHeight,
    consumer: &str,
) -> Result<BlockHeight, MaterializerError> {
    BlockHeight::new(settled_tip_height.value().min(authoritative_height.value()))
        .next()
        .ok_or_else(|| {
            MaterializerError::MaterializedViewDispatch(format!(
                "{consumer} live-tail boundary height overflow"
            ))
        })
}

/// Everything the always-on materialized-view tailer owns.
///
/// The canonical secondary is shared behind a lock because advancing it to the
/// writer's newest fence needs exclusive access while every hydration and event
/// read needs only shared access.
pub struct MaterializedViewTailer {
    /// In-process canonical secondary the replay reads through.
    pub canonical: Arc<RwLock<RocksDbCanonicalSecondary>>,
    /// Materialized-view store opened as the single primary writer.
    pub materialized_view_store: MaterializedViewStore,
    /// Replay batch and memory-pressure limits.
    pub config: MaterializedViewReplayConfig,
    /// Network-upgrade activation identity used to derive commitment-tree roots.
    pub activations: Arc<NetworkUpgradeActivations>,
    /// Reorg window the canonical writer commits under.
    pub reorg_window_blocks: u32,
    /// Chain-event retention window the writer prunes under, or `None` when
    /// eviction is disabled and no consumer cursor can expire.
    pub chain_event_retention_window: Option<Duration>,
    /// Stall duration after which a consumer cursor that has not advanced is
    /// reported through [`ReadinessCause::CursorAtRisk`].
    pub cursor_at_risk_warning: Duration,
    /// Spent-output memory replay keeps between passes.
    pub prevout_caches: ReplayPrevoutCaches,
    /// Free-space floor on the store volume, or `None` when the guard is off.
    pub volume_space_guard: Option<Arc<VolumeSpaceGuard>>,
}

/// Spent-output memory the tailer keeps between replay passes.
///
/// Replay and the transparent-address ranking build walk different heights, so
/// each has its own [`PrevoutCache`]. A cache holds memory only while there is
/// history to walk. Each empties while its walker is paused, which returns its
/// memory under memory pressure, and is not warmed again afterwards. The
/// replay cache also empties once replay reaches the canonical fence, and the
/// ranking cache once no ranking build is pending.
#[derive(Debug)]
pub struct ReplayPrevoutCaches {
    replay: Mutex<PrevoutCache>,
    ranking_build: Mutex<PrevoutCache>,
}

impl ReplayPrevoutCaches {
    /// Creates empty caches that each hold at most `max_outputs_per_cache`.
    #[must_use]
    pub fn new(max_outputs_per_cache: usize) -> Self {
        Self {
            replay: Mutex::new(
                PrevoutCache::new(max_outputs_per_cache).with_metrics_label("replay"),
            ),
            ranking_build: Mutex::new(
                PrevoutCache::new(max_outputs_per_cache).with_metrics_label("ranking_build"),
            ),
        }
    }

    fn release_replay(&self) {
        self.replay.lock().release_for_pause();
    }

    fn release_ranking_build(&self) {
        self.ranking_build.lock().release_for_pause();
    }
}

impl Default for ReplayPrevoutCaches {
    /// Caches sized to keep each hash table within about 375 MB.
    fn default() -> Self {
        Self::new(DEFAULT_PREVOUT_CACHE_MAX_OUTPUTS)
    }
}

fn needs_prevout_warm_up(store: &MaterializedViewStore, remaining: u32) -> bool {
    // Switching replay groups discards the previous cache. Learn from the
    // resumed pages instead of rereading the entire prefix on every pass.
    remaining >= PREVOUT_CACHE_WARMUP_MIN_REMAINING_BLOCKS && !store.repair_pending()
}

impl MaterializedViewTailer {
    /// Replays every retained canonical transition into the materialized-view
    /// store and advances a pending transparent-address ranking build.
    ///
    /// The build is scheduled as the spawned tailer schedules it. A build that
    /// trails views rebuilding from canonical heights without a shared cursor
    /// first walks to their height and joins them, so the replay that follows
    /// applies every later height to the ranking with the other views. Any
    /// other pending build advances by one step after replay. The spawned
    /// tailer runs the build on its own worker instead, and its replay waits
    /// while such a build trails it.
    pub fn catch_up(&self) -> Result<(), MaterializerError> {
        let budget = || {
            MaterializedViewReplayBudget::new(self.config)
                .with_volume_space_guard(self.volume_space_guard.clone())
        };
        let has_views = self.materialized_view_store.has_consumer_column_families();
        if has_views {
            self.join_trailing_ranking_build(budget())?;
        }
        let mut pass = ReplayPass::new(budget());
        self.catch_up_with_pass(&mut pass)?;
        if has_views {
            self.advance_ranking_build_step(&mut pass)?;
        }
        Ok(())
    }

    /// Runs one replay pass and stops replay for good when a view refused a
    /// write no retry can heal, so readers withdraw the views instead of
    /// serving rows the refused write would have replaced. Hydration and
    /// storage failures leave replay retrying.
    fn catch_up_with_pass(&self, pass: &mut ReplayPass) -> Result<(), MaterializerError> {
        let outcome = self.replay_with_pass(pass);
        if matches!(outcome, Err(MaterializerError::ViewWriteRefused { .. })) {
            self.stop_replay(MaterializedViewReplayStop::ViewWriteRefused)?;
        }
        outcome
    }

    fn replay_with_pass(&self, pass: &mut ReplayPass) -> Result<(), MaterializerError> {
        if !self.materialized_view_store.has_consumer_column_families() {
            return Ok(());
        }
        self.canonical.write().try_catch_up()?;
        pass.canonical_admitted = true;
        let canonical = self.canonical.read();
        self.replay_event_only_consumers(&canonical, pass)?;
        self.join_transparent_address_ranking_at_genesis(&canonical)?;
        self.replay_block_consumers(&canonical, pass)?;
        if let Some(repair) = self.materialized_view_store.rebuilding_views()
            && !pass.yields()
            && self
                .materialized_view_store
                .chain_event_transition()?
                .is_none()
        {
            self.replay_repairs(&canonical, pass, repair)?;
        }
        if pass.budget.applied_state.is_paused() {
            self.prevout_caches.release_replay();
        } else if matches!(self.replay_caught_up(&canonical), Ok(true)) {
            self.prevout_caches.replay.lock().clear();
        }
        Ok(())
    }

    /// The canonical read guard pins both groups to one fence. Until the last
    /// page publishes its cursors, only matching views follow retained events.
    fn replay_repairs(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        pass: &mut ReplayPass,
        materialized_view_store: MaterializedViewStore,
    ) -> Result<(), MaterializerError> {
        let epoch = canonical.chain_epoch()?;
        let head = self.materialized_view_store.replay_head()?;
        if head
            != Some(BlockId::new(
                epoch.visible_tip_height,
                epoch.visible_tip_hash,
            ))
        {
            return Ok(());
        }
        self.prevout_caches.release_replay();
        let repair = Self {
            canonical: Arc::clone(&self.canonical),
            materialized_view_store,
            config: self.config,
            activations: Arc::clone(&self.activations),
            reorg_window_blocks: self.reorg_window_blocks,
            chain_event_retention_window: self.chain_event_retention_window,
            cursor_at_risk_warning: self.cursor_at_risk_warning,
            prevout_caches: ReplayPrevoutCaches::default(),
            volume_space_guard: self.volume_space_guard.clone(),
        };
        repair.resolve_transition_record(canonical)?;
        repair
            .rebuild_unmaterialized_heights(canonical, pass, FenceCompletion::Always)
            .map(drop)
    }

    /// Replays retained transitions into the block-keyed consumers, then
    /// rebuilds any height range they have not materialized yet.
    ///
    /// The height rebuild is what builds a fresh view store: the canonical
    /// event log is time-pruned, so a store with no consumer cursor cannot be
    /// built from events alone. It also resumes an interrupted build, because a
    /// partial build leaves the consumer head below the fence's visible tip.
    ///
    /// A transition record left by an interrupted pass is resolved first, so
    /// no recovery path chooses block work the record does not allow.
    fn replay_block_consumers(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        pass: &mut ReplayPass,
    ) -> Result<(), MaterializerError> {
        self.resolve_transition_record(canonical)?;
        if let Some(cursor) = persisted_chain_event_cursor(&self.materialized_view_store)? {
            if self.replay_retained_events(canonical, pass, cursor)? == TransitionOutcome::Yielded {
                return Ok(());
            }
            return self
                .rebuild_unmaterialized_heights(canonical, pass, FenceCompletion::WhenHeightsRemain)
                .map(drop);
        }
        require_genesis_complete_history(canonical)?;
        match self.materialized_height()? {
            Some(durable_height)
                if !self.materialized_tip_is_canonical(canonical, durable_height)? =>
            {
                let reverted = self.reorg_window_below(canonical, durable_height);
                tracing::warn!(
                    target: "zinder::materializer",
                    event = "materialized_view_replay_uncursored_head_replaced",
                    durable_height = durable_height.value(),
                    revert_from_height = reverted.start.value(),
                    "materialized-view rows have no unanimous consumer cursor and their newest block is no longer canonical; reverting the reorg window and rebuilding from canonical heights"
                );
                self.rebuild_over_reorg_window(canonical, pass, reverted)
                    .map(drop)
            }
            Some(_) | None => self
                .rebuild_unmaterialized_heights(canonical, pass, FenceCompletion::Always)
                .map(drop),
        }
    }

    /// Validates the transition record an interrupted pass left, before any
    /// block work is chosen.
    ///
    /// An unreadable record, a record in a phase this release cannot
    /// continue, or a record whose surviving tip canonical storage replaced
    /// stops replay and records why, so readers withdraw the views. A record
    /// whose surviving tip is canonical is left for [`Self::resume_point`] to
    /// match against the next transition.
    fn resolve_transition_record(
        &self,
        canonical: &RocksDbCanonicalSecondary,
    ) -> Result<(), MaterializerError> {
        // A stop is terminal: only a rebuild on a fresh path clears it, even
        // when the stopped transition's branch wins again.
        if let Some(stop) = self.materialized_view_store.replay_stop()? {
            record_materialized_view_replay_stop(Some(stop));
            return Err(MaterializerError::ReplayStopped {
                reason: replay_stop_label(stop),
            });
        }
        let recorded = match self.materialized_view_store.chain_event_transition() {
            Ok(Some(recorded)) => recorded,
            Ok(None) => {
                record_materialized_view_replay_stop(None);
                return Ok(());
            }
            Err(error @ MaterializedViewStoreError::Decode { .. }) => {
                self.stop_replay(MaterializedViewReplayStop::TransitionUnsupported)?;
                return Err(error.into());
            }
            Err(error) => return Err(error.into()),
        };
        if recorded.phase != MaterializedViewTransitionPhase::Apply {
            self.stop_replay(MaterializedViewReplayStop::TransitionUnsupported)?;
            return Err(MaterializerError::InterruptedRollbackUnsupported {
                next_height: recorded.next_height,
            });
        }
        if !block_is_canonical(canonical, recorded.surviving_tip)? {
            if self.materialized_view_store.restart_displaced_repair()? {
                return Ok(());
            }
            self.stop_replay(MaterializedViewReplayStop::TransitionReplaced)?;
            return Err(MaterializerError::InterruptedTransitionReplaced {
                surviving_tip_height: recorded.surviving_tip.height,
            });
        }
        Ok(())
    }

    /// Persists why replay stopped, once, and reports it in metrics.
    fn stop_replay(&self, stop: MaterializedViewReplayStop) -> Result<(), MaterializerError> {
        if self.materialized_view_store.replay_stop()? != Some(stop) {
            self.materialized_view_store.record_replay_stop(stop)?;
            tracing::error!(
                target: "zinder::materializer",
                event = "materialized_view_replay_stopped",
                reason = replay_stop_label(stop),
                "materialized-view block replay stopped on a state it cannot continue; rebuild the views on a fresh path"
            );
        }
        record_materialized_view_replay_stop(Some(stop));
        Ok(())
    }

    /// Returns whether the newest block the view checkpointed is still canonical.
    ///
    /// Without a unanimous cursor, retained events cannot show whether a reorg
    /// replaced heights the view already holds, as when a rebuild stops between
    /// pages and the chain reorgs before it resumes. Every page checkpoints the
    /// hash of its last block, and blocks commit to their parents, so a
    /// canonical checkpoint proves every row at or below it is canonical too.
    fn materialized_tip_is_canonical(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        durable_height: BlockHeight,
    ) -> Result<bool, MaterializerError> {
        if self.materialized_view_store.repair_pending()
            && let Some(head) = self.materialized_view_store.replay_head()?
        {
            return block_is_canonical(canonical, head);
        }
        let Some(state) = self
            .materialized_view_store
            .consumer_state(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?
        else {
            return Ok(false);
        };
        if durable_height > state.tip_height {
            return Ok(false);
        }
        Ok(matches!(
            canonical.block_hash_lookup(state.tip_hash)?,
            BlockHashLookup::Resolved(block_id) if block_id.height == state.tip_height
        ))
    }

    /// Replays retained transitions in order and stops at the first one that
    /// does not complete in this pass, so no later transition starts while an
    /// earlier one is partial.
    fn replay_retained_events(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        pass: &mut ReplayPass,
        from_cursor: CanonicalEventCursor,
    ) -> Result<TransitionOutcome, MaterializerError> {
        let mut cursor = from_cursor;
        loop {
            if pass.yields() {
                return Ok(TransitionOutcome::Yielded);
            }
            let read_started_at = Instant::now();
            let page_outcome = read_canonical_event_page(canonical, Some(cursor));
            record_materialized_view_replay_stage(
                MATERIALIZED_VIEW_REPLAY_STAGE_READ_EVENTS,
                read_started_at,
                &page_outcome,
            );
            let page = match page_outcome {
                Ok(page) => page,
                Err(MaterializerError::CanonicalStore(
                    CanonicalStoreError::CanonicalEventCursorExpired {
                        event_sequence,
                        oldest_retained_sequence,
                    },
                )) => {
                    return self.recover_from_canonical_heights(
                        canonical,
                        pass,
                        CanonicalRecoveryCause::ExpiredCursor {
                            event_sequence,
                            oldest_retained_sequence,
                        },
                    );
                }
                Err(error) => return Err(error),
            };
            if page.is_empty() {
                return Ok(TransitionOutcome::Completed);
            }
            for retained in page {
                if pass.yields() {
                    return Ok(TransitionOutcome::Yielded);
                }
                if Self::retained_branch_replaced(canonical, retained)? {
                    return self.recover_from_canonical_heights(
                        canonical,
                        pass,
                        CanonicalRecoveryCause::ReplacedBranch {
                            event_sequence: retained.cursor().event_sequence(),
                        },
                    );
                }
                if self.replay_retained_event(canonical, pass, retained)?
                    == TransitionOutcome::Yielded
                {
                    return Ok(TransitionOutcome::Yielded);
                }
                cursor = retained.cursor();
            }
        }
    }

    /// Returns whether canonical storage replaced the branch `retained`
    /// names, so the heights it covers no longer hold its blocks.
    ///
    /// Replay never applies such an event: reading its heights would write
    /// the replacing branch's rows above the replaced branch's. With a
    /// transition record, the recovery's synthetic transition continues it
    /// under [`Self::resume_point`], so a recovery that yielded is never
    /// replaced by the displaced event on the next pass.
    fn retained_branch_replaced(
        canonical: &RocksDbCanonicalSecondary,
        retained: CanonicalRetainedEvent,
    ) -> Result<bool, MaterializerError> {
        let target = canonical.chain_epoch_at(retained.resulting_epoch_id())?;
        Ok(!block_is_canonical(
            canonical,
            BlockId::new(target.visible_tip_height, target.visible_tip_hash),
        )?)
    }

    fn replay_retained_event(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        pass: &mut ReplayPass,
        retained: CanonicalRetainedEvent,
    ) -> Result<TransitionOutcome, MaterializerError> {
        let resulting_epoch = canonical.chain_epoch_at(retained.resulting_epoch_id())?;
        let event = ChainEvent::from_canonical_retained(
            retained,
            resulting_epoch,
            reverted_epoch(canonical, retained)?,
        )?;
        self.dispatch_committed_range(
            canonical,
            pass,
            &DispatchedTransition {
                chain_epoch: resulting_epoch,
                cursor: retained.cursor(),
                committed_range: retained.committed_range(),
                reverted: reverted_range_of(&event),
                origin: TransitionOrigin::Retained,
            },
        )
    }

    /// Rebuilds the height range the block consumers have not materialized at
    /// the secondary's admitted fence.
    ///
    /// Every page is stamped with the fence cursor, so the consumers resume
    /// event tailing strictly after the transition the fence names. A reorg
    /// that lands during the rebuild is ordered after that fence and replays
    /// its revert over anything the rebuild read from the replaced chain.
    fn rebuild_unmaterialized_heights(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        pass: &mut ReplayPass,
        completion: FenceCompletion,
    ) -> Result<TransitionOutcome, MaterializerError> {
        let chain_epoch = canonical.chain_epoch()?;
        let first_available_height = canonical.history_bounds().first_available_height();
        let start = self
            .materialized_height()?
            .map_or(first_available_height, |head| {
                head.next().unwrap_or(head).max(first_available_height)
            });
        // With no heights left, a recovery still completes at the fence in
        // one metadata-only write, so the cursors leave the retained event
        // or expired position that sent replay here.
        if start > chain_epoch.visible_tip_height
            && completion == FenceCompletion::WhenHeightsRemain
        {
            return Ok(TransitionOutcome::Completed);
        }
        self.dispatch_committed_range(
            canonical,
            pass,
            &DispatchedTransition {
                chain_epoch,
                cursor: fence_cursor(canonical)?,
                committed_range: BlockHeightRange::inclusive(start, chain_epoch.visible_tip_height),
                reverted: None,
                origin: TransitionOrigin::Synthetic,
            },
        )
    }

    /// Recovers block replay from canonical heights when retained events can
    /// no longer drive it: the cursor names pruned history, or the next
    /// retained event names a branch canonical storage replaced.
    ///
    /// Retained events then cannot show whether a reorg replaced rows the
    /// views hold, so the newest checkpointed block decides: when it is still
    /// canonical every row at or below it is too, and replay continues from
    /// canonical heights; otherwise the reorg window below the view's newest
    /// height is reverted first. Either way the cursors move to the admitted
    /// fence.
    fn recover_from_canonical_heights(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        pass: &mut ReplayPass,
        cause: CanonicalRecoveryCause,
    ) -> Result<TransitionOutcome, MaterializerError> {
        require_genesis_complete_history(canonical)?;
        let Some(durable_height) = self.materialized_height()? else {
            return Ok(TransitionOutcome::Completed);
        };
        if self.materialized_tip_is_canonical(canonical, durable_height)? {
            cause.log(durable_height, None);
            return self.rebuild_unmaterialized_heights(canonical, pass, FenceCompletion::Always);
        }
        let reverted = self.reorg_window_below(canonical, durable_height);
        cause.log(durable_height, Some(reverted.start));
        self.rebuild_over_reorg_window(canonical, pass, reverted)
    }

    /// Returns the heights at or below `durable_height` a canonical replacement
    /// could have reached since the view wrote them.
    ///
    /// When the view applied height D the canonical settled tip was at least D
    /// minus the reorg window, so no replacement can reach deeper than that.
    fn reorg_window_below(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        durable_height: BlockHeight,
    ) -> BlockHeightRange {
        let revert_from = BlockHeight::new(
            durable_height
                .value()
                .saturating_sub(self.reorg_window_blocks)
                .saturating_add(1)
                .max(canonical.history_bounds().first_available_height().value()),
        );
        BlockHeightRange::inclusive(revert_from, durable_height)
    }

    /// Reverts `reverted`, then rebuilds from its start through the visible tip.
    ///
    /// Reverting the reorg window below the durable height and rebuilding the
    /// remainder from canonical heights converges on the same rows an
    /// uninterrupted event replay would write.
    fn rebuild_over_reorg_window(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        pass: &mut ReplayPass,
        reverted: BlockHeightRange,
    ) -> Result<TransitionOutcome, MaterializerError> {
        let chain_epoch = canonical.chain_epoch()?;
        self.dispatch_committed_range(
            canonical,
            pass,
            &DispatchedTransition {
                chain_epoch,
                cursor: fence_cursor(canonical)?,
                committed_range: BlockHeightRange::inclusive(
                    reverted.start,
                    chain_epoch.visible_tip_height,
                ),
                reverted: Some(ChainRangeReverted {
                    chain_epoch,
                    block_range: reverted,
                }),
                origin: TransitionOrigin::Synthetic,
            },
        )
    }

    /// Hydrates and dispatches one transition's committed range in bounded pages.
    ///
    /// Only the last page advances the consumer cursors. Every earlier page
    /// records the post-batch state, and its first page commits the revert,
    /// so an interrupted transition resumes at its recorded next height and
    /// never reverts twice. Returns [`TransitionOutcome::Yielded`] when the
    /// pass stops before the last page.
    #[allow(
        clippy::significant_drop_tightening,
        reason = "the hydrator borrows the locked replay cache for every page of the range"
    )]
    fn dispatch_committed_range(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        pass: &mut ReplayPass,
        transition: &DispatchedTransition,
    ) -> Result<TransitionOutcome, MaterializerError> {
        let committed = transition.committed_range;
        // Match the record before any write, a metadata-only one included.
        let resume = self.resume_point(canonical, transition)?;
        if committed.start > committed.end {
            return self.complete_without_heights(pass, transition);
        }
        // A revert applies on the first page, so a reverting transition
        // dispatches that page before it may wait.
        if !resume.revert_pending && pass.waits_for_ranking_build(self, canonical) {
            return Ok(TransitionOutcome::Yielded);
        }
        let mut prevouts = self.prevout_caches.replay.lock();
        let mut hydrator = CanonicalBlockContextReader::with_prevout_cache(
            canonical,
            &self.activations,
            &mut prevouts,
        );
        if !resume.revert_pending
            && needs_prevout_warm_up(
                &self.materialized_view_store,
                block_count(BlockHeightRange::inclusive(resume.start, committed.end)),
            )
            && let Some(below) = resume.start.value().checked_sub(1)
            && !hydrator.warm_prevout_cache(BlockHeight::new(below), &mut || {
                self.persist_status_when_due(canonical, pass);
                pass.warm_up_window()
            })?
        {
            return Ok(TransitionOutcome::Yielded);
        }
        let mut next_height = resume.start;
        let mut first_page = true;
        while next_height <= committed.end {
            let effective_limits = pass.evaluate();
            if effective_limits.state.is_paused()
                || pass.budget.is_cancelled()
                || (!first_page && self.yield_between_pages(canonical, pass))
            {
                return Ok(TransitionOutcome::Yielded);
            }
            let page = replay_page(next_height, committed.end, effective_limits.batch_blocks)?;
            let hydrate_started_at = Instant::now();
            let contexts_outcome = hydrator.read_block_commit_contexts(page);
            record_materialized_view_replay_stage(
                MATERIALIZED_VIEW_REPLAY_STAGE_HYDRATE_BLOCKS,
                hydrate_started_at,
                &contexts_outcome,
            );
            let contexts = contexts_outcome?;
            let partial = (page.end < committed.end)
                .then(|| {
                    last_block_of_page(&contexts, page).and_then(|last_written| {
                        transition.progress_through(last_written, resume.carried)
                    })
                })
                .transpose()?;
            // Hydration can take long enough for admission to close.
            if pass.yields() {
                return Ok(TransitionOutcome::Yielded);
            }
            let written = self.dispatch_page(
                pass,
                &transition.for_page(first_page && resume.revert_pending),
                page,
                &contexts,
                partial.as_ref().map_or(
                    ChainEventWriteProgress::Complete,
                    ChainEventWriteProgress::Partial,
                ),
            )?;
            if !written {
                return Ok(TransitionOutcome::Yielded);
            }
            self.record_replay_progress(page.end, transition.chain_epoch.visible_tip_height);
            self.persist_status_when_due(canonical, pass);
            next_height = page.end.next().ok_or_else(|| {
                MaterializerError::MaterializedViewDispatch(
                    "materialized-view replay height overflow".to_owned(),
                )
            })?;
            first_page = false;
        }
        Ok(TransitionOutcome::Completed)
    }

    // Yield the canonical guard between repair pages so live views can
    // follow new blocks before the next page.
    fn yield_between_pages(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        pass: &ReplayPass,
    ) -> bool {
        self.materialized_view_store.is_repairing_views()
            || pass.waits_for_ranking_build(self, canonical)
    }

    /// Completes a transition with no heights left in one metadata-only
    /// write, or yields when admission closed before it.
    fn complete_without_heights(
        &self,
        pass: &mut ReplayPass,
        transition: &DispatchedTransition,
    ) -> Result<TransitionOutcome, MaterializerError> {
        let written = self.dispatch_page(
            pass,
            transition,
            transition.committed_range,
            &HashMap::new(),
            ChainEventWriteProgress::Complete,
        )?;
        Ok(if written {
            TransitionOutcome::Completed
        } else {
            TransitionOutcome::Yielded
        })
    }

    /// Returns where `transition` starts given the transition record.
    ///
    /// Without a record the transition starts at its committed start. A
    /// record of the same target resumes at its next height without reverting
    /// again, provided the target tip is still canonical. A synthetic
    /// transition that starts exactly at a superseded record's next height,
    /// without a revert, continues it and keeps the record's dirty height and
    /// revert indicator. Any other pairing stops replay.
    fn resume_point(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        transition: &DispatchedTransition,
    ) -> Result<ResumePoint, MaterializerError> {
        let committed = transition.committed_range;
        let Some(recorded) = self.materialized_view_store.chain_event_transition()? else {
            return Ok(ResumePoint {
                start: committed.start,
                revert_pending: transition.reverted.is_some(),
                carried: None,
            });
        };
        let carried = Some(CarriedProgress {
            dirty_from_height: recorded.dirty_from_height,
            reverted: recorded.reverted,
        });
        let next_height = recorded.next_height;
        if recorded.target == transition.target() {
            if !block_is_canonical(canonical, recorded.target.tip)? {
                self.stop_replay(MaterializedViewReplayStop::TransitionReplaced)?;
                return Err(MaterializerError::InterruptedTransitionReplaced {
                    surviving_tip_height: recorded.surviving_tip.height,
                });
            }
            if next_height < committed.start || next_height > committed.end {
                self.stop_replay(MaterializedViewReplayStop::TransitionUnsupported)?;
                return Err(MaterializerError::TransitionRecordMismatch { next_height });
            }
            tracing::info!(
                target: "zinder::materializer",
                event = "materialized_view_transition_resumed",
                event_sequence = transition.cursor.event_sequence(),
                resume_height = next_height.value(),
                dirty_from_height = recorded.dirty_from_height.value(),
                "materialized-view replay resumed an interrupted transition at its recorded next height"
            );
            return Ok(ResumePoint {
                start: next_height,
                revert_pending: false,
                carried,
            });
        }
        if transition.origin == TransitionOrigin::Synthetic
            && transition.reverted.is_none()
            && committed.start == next_height
        {
            tracing::info!(
                target: "zinder::materializer",
                event = "materialized_view_transition_continued",
                resume_height = next_height.value(),
                dirty_from_height = recorded.dirty_from_height.value(),
                "materialized-view replay continued an interrupted transition toward a new target at its admitted fence"
            );
            return Ok(ResumePoint {
                start: next_height,
                revert_pending: false,
                carried,
            });
        }
        self.stop_replay(MaterializedViewReplayStop::TransitionUnsupported)?;
        Err(MaterializerError::TransitionRecordMismatch { next_height })
    }

    /// Writes one page, or nothing when admission closed while the page
    /// waited for the write lock; returns whether it wrote.
    #[allow(
        clippy::too_many_arguments,
        reason = "the pass rechecks admission under the write lock for this page"
    )]
    fn dispatch_page(
        &self,
        pass: &mut ReplayPass,
        transition: &DispatchedTransition,
        page: BlockHeightRange,
        contexts: &HashMap<BlockHeight, Arc<BlockCommitContext>>,
        progress: ChainEventWriteProgress<'_>,
    ) -> Result<bool, MaterializerError> {
        let event = transition.page_event(page);
        let cursor = transition.cursor.as_bytes();
        let inputs = ChainEventDispatchInputs {
            chain_epoch: transition.chain_epoch,
            chain_event: &event,
            chain_cursor: &cursor,
            event_sequence: transition.cursor.event_sequence(),
            settled_tip_height: transition.chain_epoch.settled_tip_height,
        };
        let dispatch_started_at = Instant::now();
        let dispatch_outcome = dispatch_chain_event(
            &self.materialized_view_store,
            inputs,
            contexts,
            progress,
            &mut || !pass.yields(),
        );
        record_materialized_view_replay_stage(
            MATERIALIZED_VIEW_REPLAY_STAGE_DISPATCH_EVENT,
            dispatch_started_at,
            &dispatch_outcome,
        );
        record_materialized_view_replay_event(contexts.len(), dispatch_outcome.as_ref().err());
        dispatch_outcome
    }

    /// Replays retained transitions into consumers that never read block contexts.
    ///
    /// An expired cursor resets the incident log to the retained floor: the log
    /// is honestly window-bounded, so a pruned prefix is unrecoverable and the
    /// only correct resume point is the oldest retained transition.
    fn replay_event_only_consumers(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        pass: &mut ReplayPass,
    ) -> Result<(), MaterializerError> {
        if self
            .materialized_view_store
            .event_only_chain_event_consumer_names()
            .next()
            .is_none()
        {
            return Ok(());
        }
        let retention_floor = canonical.canonical_event_retention_floor()?;
        let mut cursor = persisted_event_only_chain_event_cursor(&self.materialized_view_store)?
            .filter(|cursor| cursor.event_sequence().saturating_add(1) >= retention_floor);
        loop {
            if pass.yields() {
                return Ok(());
            }
            let read_started_at = Instant::now();
            let page_outcome = read_canonical_event_page(canonical, cursor);
            record_materialized_view_replay_stage(
                MATERIALIZED_VIEW_REPLAY_STAGE_READ_EVENTS,
                read_started_at,
                &page_outcome,
            );
            let page = page_outcome?;
            if page.is_empty() {
                return Ok(());
            }
            for retained in page {
                if pass.yields() {
                    return Ok(());
                }
                self.dispatch_event_only_transition(canonical, retained)?;
                cursor = Some(retained.cursor());
            }
        }
    }

    fn dispatch_event_only_transition(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        retained: CanonicalRetainedEvent,
    ) -> Result<(), MaterializerError> {
        let resulting_epoch = canonical.chain_epoch_at(retained.resulting_epoch_id())?;
        let event = ChainEvent::from_canonical_retained(
            retained,
            resulting_epoch,
            reverted_epoch(canonical, retained)?,
        )?;
        let cursor = retained.cursor().as_bytes();
        let inputs = ChainEventDispatchInputs {
            chain_epoch: resulting_epoch,
            chain_event: &event,
            chain_cursor: &cursor,
            event_sequence: retained.cursor().event_sequence(),
            settled_tip_height: resulting_epoch.settled_tip_height,
        };
        let dispatch_started_at = Instant::now();
        let dispatch_outcome =
            dispatch_event_only_chain_event(&self.materialized_view_store, inputs);
        record_materialized_view_replay_stage(
            MATERIALIZED_VIEW_REPLAY_STAGE_DISPATCH_EVENT,
            dispatch_started_at,
            &dispatch_outcome,
        );
        dispatch_outcome?;
        record_materialized_view_consumer_replay_progress(
            self.materialized_view_store
                .event_only_chain_event_consumer_names(),
            resulting_epoch.visible_tip_height,
            resulting_epoch.visible_tip_height,
        );
        Ok(())
    }

    fn materialized_height(&self) -> Result<Option<BlockHeight>, MaterializerError> {
        if self.materialized_view_store.repair_pending() {
            return Ok(self
                .materialized_view_store
                .replay_head()?
                .map(|head| head.height));
        }
        Ok(self
            .materialized_view_store
            .last_materialized_height_ascending(TRANSPARENT_OUTPOINT_SPEND_INDEX_COLUMN_FAMILY)?)
    }

    fn record_replay_progress(&self, progress_height: BlockHeight, canonical_tip: BlockHeight) {
        record_materialized_view_replay_status_metrics(
            Some(progress_height.value()),
            Some(canonical_tip.value()),
        );
        record_materialized_view_consumer_replay_progress(
            self.materialized_view_store.chain_event_consumer_names(),
            progress_height,
            canonical_tip,
        );
    }

    /// Persists the status when the pass's status cadence is due.
    fn persist_status_when_due(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        pass: &mut ReplayPass,
    ) {
        if pass.status_persist_is_due() {
            self.persist_status(canonical, pass.budget.applied_state);
        }
    }

    /// Persists the materialized-view plane's status into the shared materialized-view store.
    ///
    /// The explorer plane surfaces it on `ServerInfo`. Written on the paused
    /// branch too, so a stalled materialized-view plane is observable on the
    /// wire instead of silent. Best-effort: a write failure is logged, never fatal.
    /// The same cadence refreshes the canonical secondary's `RocksDB` gauges,
    /// so the reads that hydration issues stay observable during a rebuild.
    fn persist_status(
        &self,
        canonical: &RocksDbCanonicalSecondary,
        budget_state: MaterializedViewReplayBudgetState,
    ) {
        canonical.record_resource_gauges();
        let indexed_height = match self.materialized_height() {
            Ok(indexed_height) => indexed_height.map(BlockHeight::value),
            Err(error) => {
                tracing::warn!(
                    target: "zinder::materializer",
                    event = "materialized_view_status_consumer_head_read_failed",
                    error = %error,
                    "failed to read the shared wallet-correctness consumer head",
                );
                return;
            }
        };
        let canonical_tip = record_current_materialized_view_replay_tip(canonical);
        let lag_blocks = match (canonical_tip, indexed_height) {
            (Some(tip), Some(indexed)) => u64::from(tip.saturating_sub(indexed)),
            (Some(tip), None) => u64::from(tip),
            (None, _) => 0,
        };
        record_materialized_view_replay_status_metrics(indexed_height, canonical_tip);
        // Equal heights are not enough: views on a displaced branch at the
        // canonical tip's height, or stopped ones, are not live.
        let live = indexed_height.is_some()
            && lag_blocks == 0
            && matches!(self.replay_caught_up(canonical), Ok(true));
        let health = if budget_state.is_paused() {
            MaterializedViewHealth::Paused
        } else if live {
            MaterializedViewHealth::Live
        } else {
            MaterializedViewHealth::CatchingUp
        };
        let status = MaterializedViewStatus {
            health: health as i32,
            indexed_height: indexed_height.unwrap_or(0),
            lag_blocks,
            observed_at_millis: now_unix_millis(),
        };
        let mut bytes = Vec::with_capacity(status.encoded_len());
        if let Err(error) = status.encode(&mut bytes) {
            tracing::warn!(
                target: "zinder::materializer",
                event = "materialized_view_status_encode_failed",
                error = %error,
                "failed to encode materialized-view status record",
            );
            return;
        }
        if let Err(error) = self
            .materialized_view_store
            .put_materialized_view_status(&bytes)
        {
            tracing::warn!(
                target: "zinder::materializer",
                event = "materialized_view_status_persist_failed",
                error = %error,
                "failed to persist materialized-view status record",
            );
        }
    }

    fn refresh_replay_status(
        &self,
        backfill_gate: &ViewBackfillGate,
        limits: EffectiveMaterializedViewReplayLimits,
        poll_interval: Duration,
        replay_succeeded: bool,
    ) {
        record_materialized_view_replay_budget(limits, poll_interval);
        if backfill_gate
            .readiness()
            .input_cause(ReadinessInput::CanonicalCatchup)
            .is_some_and(|cause| cause != ReadinessCause::Ready)
        {
            return;
        }
        let canonical = self.canonical.read();
        let caught_up = replay_succeeded && self.replay_caught_up(&canonical).unwrap_or_else(|error| {
            tracing::warn!(
                target: "zinder::materializer",
                event = "materialized_view_replay_gate_refresh_failed",
                error = %error,
                "failed to compare materialized-view replay with the canonical tip; historical work remains deferred"
            );
            false
        });
        // Historical work obeys every replay gate: the writer's phase, memory,
        // and free space.
        backfill_gate.set_materialized_views_caught_up(caught_up && !limits.state.is_paused());
        self.persist_status(&canonical, limits.state);
        drop(canonical);
    }

    /// Keeps historical work closed until replay reaches the admitted epoch.
    fn replay_caught_up(
        &self,
        canonical: &RocksDbCanonicalSecondary,
    ) -> Result<bool, MaterializerError> {
        Ok(canonical.has_admitted_view()
            && self
                .materialized_view_store
                .replay_complete_at(&canonical.chain_epoch()?)?)
    }
}

/// Whether a rebuild of unmaterialized heights writes a metadata-only
/// completion at the fence when no heights remain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FenceCompletion {
    /// Only after retained events drained, when the cursors already name the
    /// fence.
    WhenHeightsRemain,
    /// On recovery and on views without a unanimous cursor, whose cursors
    /// must move to the fence even when every height is applied.
    Always,
}

/// Why block replay recovers from canonical heights instead of retained events.
#[derive(Clone, Copy, Debug)]
enum CanonicalRecoveryCause {
    /// The persisted cursor names history the canonical store pruned.
    ExpiredCursor {
        event_sequence: u64,
        oldest_retained_sequence: u64,
    },
    /// The next retained event names a branch canonical storage replaced.
    ReplacedBranch { event_sequence: u64 },
}

impl CanonicalRecoveryCause {
    fn log(self, durable_height: BlockHeight, revert_from: Option<BlockHeight>) {
        let revert_from_height = revert_from.map(BlockHeight::value);
        match self {
            Self::ExpiredCursor {
                event_sequence,
                oldest_retained_sequence,
            } => tracing::warn!(
                target: "zinder::materializer",
                event = "materialized_view_replay_cursor_expired",
                persisted_event_sequence = event_sequence,
                oldest_retained_event_sequence = oldest_retained_sequence,
                durable_height = durable_height.value(),
                newest_block_canonical = revert_from.is_none(),
                revert_from_height,
                "materialized-view consumer cursor is older than retained canonical events; replay continues from canonical heights"
            ),
            Self::ReplacedBranch { event_sequence } => tracing::warn!(
                target: "zinder::materializer",
                event = "materialized_view_replay_event_branch_replaced",
                event_sequence,
                durable_height = durable_height.value(),
                newest_block_canonical = revert_from.is_none(),
                revert_from_height,
                "the next retained event names a branch canonical storage replaced; replay continues from canonical heights instead of applying it"
            ),
        }
    }
}

/// One canonical transition being dispatched into the block-keyed consumers.
struct DispatchedTransition {
    chain_epoch: ChainEpoch,
    cursor: CanonicalEventCursor,
    committed_range: BlockHeightRange,
    reverted: Option<ChainRangeReverted>,
    origin: TransitionOrigin,
}

/// Whether a transition replays a retained event or was derived at the
/// admitted fence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TransitionOrigin {
    Retained,
    Synthetic,
}

/// Whether a transition finished in this pass or yielded before its last page.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
enum TransitionOutcome {
    Completed,
    Yielded,
}

/// Where a transition starts, and the record state it continues.
#[derive(Clone, Copy, Debug)]
struct ResumePoint {
    start: BlockHeight,
    revert_pending: bool,
    carried: Option<CarriedProgress>,
}

/// Record fields that persist from an interrupted transition until one
/// completes.
#[derive(Clone, Copy, Debug)]
struct CarriedProgress {
    dirty_from_height: BlockHeight,
    reverted: bool,
}

impl DispatchedTransition {
    /// Returns the transition as it applies to one page of its committed range.
    ///
    /// A revert applies once, on the page that opens the transition.
    fn for_page(&self, first_page: bool) -> Self {
        Self {
            chain_epoch: self.chain_epoch,
            cursor: self.cursor,
            committed_range: self.committed_range,
            reverted: self.reverted.filter(|_| first_page),
            origin: self.origin,
        }
    }

    /// Returns the fence this transition publishes when its final page commits.
    fn target(&self) -> MaterializedViewTransitionTarget {
        MaterializedViewTransitionTarget {
            tip: BlockId::new(
                self.chain_epoch.visible_tip_height,
                self.chain_epoch.visible_tip_hash,
            ),
            settled_tip: BlockId::new(
                self.chain_epoch.settled_tip_height,
                self.chain_epoch.settled_tip_hash,
            ),
            chain_cursor: self.cursor.as_bytes().to_vec(),
        }
    }

    /// Returns the progress record an apply page whose last block is
    /// `last_written` leaves.
    ///
    /// The revert commits with the first page, so every recorded page is in
    /// the apply phase. The dirty height and the revert indicator also keep
    /// what `carried` brings forward from an interrupted transition, until a
    /// transition completes.
    fn progress_through(
        &self,
        last_written: BlockId,
        carried: Option<CarriedProgress>,
    ) -> Result<MaterializedViewTransitionProgress, MaterializerError> {
        let next_height = last_written.height.next().ok_or_else(|| {
            MaterializerError::MaterializedViewDispatch(
                "materialized-view transition resume height overflow".to_owned(),
            )
        })?;
        let own_dirty_height = self
            .reverted
            .map_or(self.committed_range.start, |reverted| {
                reverted.block_range.start.min(self.committed_range.start)
            });
        let dirty_from_height = carried.map_or(own_dirty_height, |carried| {
            carried.dirty_from_height.min(own_dirty_height)
        });
        Ok(MaterializedViewTransitionProgress {
            target: self.target(),
            phase: MaterializedViewTransitionPhase::Apply,
            surviving_tip: last_written,
            next_height,
            dirty_from_height,
            reverted: self.reverted.is_some() || carried.is_some_and(|carried| carried.reverted),
        })
    }

    fn page_event(&self, page: BlockHeightRange) -> ChainEvent {
        let committed = ChainEpochCommitted {
            chain_epoch: self.chain_epoch,
            block_range: page,
        };
        self.reverted
            .map_or(ChainEvent::ChainCommitted { committed }, |reverted| {
                ChainEvent::ChainReorged {
                    reverted,
                    committed,
                }
            })
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "a future ChainEvent variant must not silently replay as a reorg"
)]
const fn reverted_range_of(event: &ChainEvent) -> Option<ChainRangeReverted> {
    match event {
        ChainEvent::ChainReorged { reverted, .. } => Some(*reverted),
        _ => None,
    }
}

fn reverted_epoch(
    canonical: &RocksDbCanonicalSecondary,
    retained: CanonicalRetainedEvent,
) -> Result<Option<ChainEpoch>, MaterializerError> {
    match retained.kind() {
        CanonicalEventKind::Committed => Ok(None),
        CanonicalEventKind::Reorged => Ok(retained
            .previous_epoch_id()
            .map(|epoch_id| canonical.chain_epoch_at(epoch_id))
            .transpose()?),
    }
}

/// Returns the identity of the last block a hydrated page holds.
fn last_block_of_page(
    contexts: &HashMap<BlockHeight, Arc<BlockCommitContext>>,
    page: BlockHeightRange,
) -> Result<BlockId, MaterializerError> {
    contexts
        .get(&page.end)
        .map(|context| BlockId::new(context.height, context.block_hash))
        .ok_or_else(|| {
            MaterializerError::MaterializedViewDispatch(format!(
                "hydrated page {}..={} holds no block at its last height",
                page.start.value(),
                page.end.value(),
            ))
        })
}

/// Returns whether `block` is the canonical block at its height.
fn block_is_canonical(
    canonical: &RocksDbCanonicalSecondary,
    block: BlockId,
) -> Result<bool, MaterializerError> {
    Ok(matches!(
        canonical.block_hash_lookup(block.hash)?,
        BlockHashLookup::Resolved(resolved) if resolved.height == block.height
    ))
}

/// Returns how many heights `range` spans, or zero for an empty range.
const fn block_count(range: BlockHeightRange) -> u32 {
    match range.end.value().checked_sub(range.start.value()) {
        Some(distance) => distance.saturating_add(1),
        None => 0,
    }
}

fn replay_page(
    start: BlockHeight,
    end: BlockHeight,
    batch_blocks: u32,
) -> Result<BlockHeightRange, MaterializerError> {
    let span = batch_blocks
        .clamp(1, MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS)
        .saturating_sub(1);
    let page_end = BlockHeight::new(start.value().saturating_add(span).min(end.value()));
    if page_end < start {
        return Err(MaterializerError::MaterializedViewDispatch(
            "materialized-view replay page starts above its end".to_owned(),
        ));
    }
    Ok(BlockHeightRange::inclusive(start, page_end))
}

fn fence_cursor(
    canonical: &RocksDbCanonicalSecondary,
) -> Result<CanonicalEventCursor, MaterializerError> {
    Ok(CanonicalEventCursor::at(
        canonical.event_fence().chain_event_sequence(),
    )?)
}

fn read_canonical_event_page(
    canonical: &RocksDbCanonicalSecondary,
    cursor: Option<CanonicalEventCursor>,
) -> Result<Vec<CanonicalRetainedEvent>, MaterializerError> {
    let encoded = cursor.map(CanonicalEventCursor::as_bytes);
    Ok(
        canonical.canonical_event_history(CanonicalEventHistoryRequest::new(
            encoded.as_ref().map(<[u8; 9]>::as_slice),
            MATERIALIZED_VIEW_REPLAY_EVENT_PAGE,
        ))?,
    )
}

/// Waits until view work is admitted: the canonical writer follows the tip,
/// memory permits, and the volume holds the configured free space.
///
/// Returns `false` once the runtime is cancelled. Startup work that writes
/// view rows, such as cursor seeding, waits here so it obeys the same gates as
/// replay.
pub async fn wait_for_view_work_admission(
    readiness: Readiness,
    volume_space: Option<Arc<VolumeSpaceGuard>>,
    poll_interval: Duration,
    cancel: &CancellationToken,
) -> bool {
    let mut budget = MaterializedViewReplayBudget::with_phase_gate_and_cancel(
        MaterializedViewReplayConfig::DEFAULT,
        readiness,
        cancel.clone(),
    )
    .with_volume_space_guard(volume_space);
    loop {
        if !budget.evaluate_current().state.is_paused() {
            return true;
        }
        if sleep_or_cancel(poll_interval, cancel).await {
            return false;
        }
    }
}

/// Spawns the materializer's canonical tailer for materialized-view consumers.
///
/// Canonical commits have already succeeded before the tailer sees a
/// transition, so a materialized-view failure is exposed through lag and error
/// metrics and never blocks new chain facts from being indexed. A permanent
/// canonical admission failure closes the backfill gate, cancels the shared
/// workers, and returns the failure through the join handle.
#[must_use = "drop the handle to detach the materialized-view tailer or await it for symmetric shutdown"]
pub fn spawn_materialized_view_tailer_task(
    tailer: MaterializedViewTailer,
    poll_interval: Duration,
    backfill_gate: ViewBackfillGate,
    cancel: CancellationToken,
) -> JoinHandle<Result<(), MaterializerError>> {
    tokio::spawn(run_materialized_view_tailer(
        Arc::new(tailer),
        poll_interval,
        backfill_gate,
        cancel,
    ))
}

async fn run_materialized_view_tailer(
    tailer: Arc<MaterializedViewTailer>,
    poll_interval: Duration,
    backfill_gate: ViewBackfillGate,
    cancel: CancellationToken,
) -> Result<(), MaterializerError> {
    if !tailer
        .materialized_view_store
        .has_consumer_column_families()
    {
        backfill_gate.set_materialized_views_caught_up(true);
        tracing::info!(
            target: "zinder::materializer",
            event = "materialized_view_tailer_disabled",
            "materialized-view tailer disabled because the materialized-view store has no chain-event consumers"
        );
        return Ok(());
    }
    tracing::info!(
        target: "zinder::materializer",
        event = "materialized_view_tailer_started",
        poll_interval_ms = u64::try_from(poll_interval.as_millis()).unwrap_or(u64::MAX),
        replay_batch_blocks = tailer.config.replay_batch_blocks.get(),
        min_replay_batch_blocks = tailer.config.min_replay_batch_blocks.get(),
        replay_policy = MATERIALIZED_VIEW_REPLAY_POLICY_LABEL,
        "materialized-view canonical tailer started"
    );

    let mut budget = MaterializedViewReplayBudget::with_phase_gate_and_cancel(
        tailer.config,
        backfill_gate.readiness().runtime_readiness(),
        cancel.clone(),
    )
    .with_volume_space_guard(tailer.volume_space_guard.clone());
    let mut cursor_risk = CursorRiskWatch::new(&tailer, backfill_gate.readiness());
    let (ranking_build, ranking_builder) =
        transparent_address_ranking::spawn_transparent_address_ranking_builder(
            &tailer,
            poll_interval,
            backfill_gate.readiness().runtime_readiness(),
            cancel.clone(),
        );
    let replay = loop {
        let effective_limits = budget.evaluate_current();
        match run_materialized_view_tailer_pass(&tailer, budget, &ranking_build, &backfill_gate)
            .await
        {
            Ok((next, replay_succeeded)) => {
                budget = next;
                tailer.refresh_replay_status(
                    &backfill_gate,
                    effective_limits,
                    poll_interval,
                    replay_succeeded,
                );
            }
            Err(error) => {
                cancel.cancel();
                break Err(error);
            }
        }
        if let Some(cursor_risk) = cursor_risk.as_mut() {
            cursor_risk.observe(&tailer.materialized_view_store);
        }
        if sleep_or_cancel(poll_interval, &cancel).await {
            break Ok(());
        }
    };
    if let Err(join_error) = ranking_builder.await {
        tracing::warn!(
            target: "zinder::materializer",
            event = "transparent_address_ranking_build_failed",
            error = %join_error,
            "transparent-address ranking build worker stopped abnormally"
        );
    }
    tracing::info!(
        target: "zinder::materializer",
        event = "materialized_view_tailer_cancelled",
        "materialized-view canonical tailer cancelled"
    );
    replay
}

async fn run_materialized_view_tailer_pass(
    tailer: &Arc<MaterializedViewTailer>,
    budget: MaterializedViewReplayBudget,
    ranking_build: &Arc<RankingBuildProgress>,
    backfill_gate: &ViewBackfillGate,
) -> Result<(MaterializedViewReplayBudget, bool), MaterializerError> {
    let started_at = Instant::now();
    let pass_tailer = Arc::clone(tailer);
    let ranking_build = Arc::clone(ranking_build);
    // A panicked pass loses its budget; the copy keeps the phase gate,
    // cancellation, and free-space guard for the next pass.
    let fallback_budget = budget.clone();
    let paused = budget.applied_state.is_paused();
    let joined = tokio::task::spawn_blocking(move || {
        if paused {
            pass_tailer.prevout_caches.release_replay();
            let selection = pass_tailer.canonical.write().check_generation();
            return (budget, false, selection.map_err(MaterializerError::from));
        }
        let mut pass = ReplayPass::new(budget).with_ranking_build(ranking_build);
        let outcome = pass_tailer.catch_up_with_pass(&mut pass);
        (pass.budget, pass.canonical_admitted, outcome)
    })
    .await;
    let (budget, canonical_admitted, outcome) = match joined {
        Ok(completed) => completed,
        Err(join_error) => (
            fallback_budget,
            false,
            Err(MaterializerError::BlockingTaskFailed {
                reason: join_error.to_string(),
            }),
        ),
    };
    // A pointer check can revoke admission but only a full catch-up can restore it.
    if !paused || outcome.is_err() {
        record_materialized_view_tailer_tick(started_at, &outcome);
        publish_canonical_catchup(backfill_gate, canonical_admitted, &outcome);
    }
    let replay_succeeded = outcome.is_ok();
    if let Err(error) = outcome {
        if let MaterializerError::CanonicalStore(canonical) = &error
            && fatal_canonical_refusal(canonical)
        {
            return Err(error);
        }
        tracing::warn!(
            target: "zinder::materializer",
            event = "materialized_view_tailer_replay_failed",
            error = %error,
            "materialized-view tailer failed to replay canonical transitions; retrying"
        );
    }
    Ok((budget, replay_succeeded))
}

pub(crate) fn fatal_canonical_refusal(error: &CanonicalStoreError) -> bool {
    matches!(error, CanonicalStoreError::PathUnavailable { .. })
        || matches!(error, CanonicalStoreError::Header(refusal) if !refusal.is_retryable())
}

// An old generation can still match every view checkpoint. Keep backfills
// closed until the secondary has admitted its replacement.
fn publish_canonical_catchup(
    gate: &ViewBackfillGate,
    canonical_admitted: bool,
    outcome: &Result<(), MaterializerError>,
) {
    if let Err(MaterializerError::CanonicalStore(error)) = outcome {
        publish_canonical_refusal(gate, error);
    } else if canonical_admitted {
        gate.readiness()
            .publish_input(ReadinessInput::CanonicalCatchup, ReadinessCause::Ready);
    }
}

pub(crate) fn publish_canonical_refusal(gate: &ViewBackfillGate, error: &CanonicalStoreError) {
    let cause = if let CanonicalStoreError::Header(refusal) = error {
        (*refusal).into()
    } else {
        ReadinessCause::StorageUnavailable
    };
    gate.set_materialized_views_caught_up(false);
    gate.readiness()
        .publish_input(ReadinessInput::CanonicalCatchup, cause);
}

const SECONDS_PER_HOUR: u64 = 3_600;

/// Mirrors a stalled consumer cursor into the ready-but-warning readiness cause.
///
/// The persisted cursor names a retained canonical transition. Once it stops
/// advancing, the writer's retention sweep walks toward it, so a long stall is
/// the operator's lead time before the plane needs a rebuild. The warning
/// lives on the writer's admission state, which the follow loop keeps under a
/// lag-derived `Ready`; a refusing input such as the upstream probe still
/// supplies the projected cause while it fails.
struct CursorRiskWatch {
    readiness: ComposedReadiness,
    retention_hours: u64,
    warning_after: Duration,
    last_event_sequence: Option<u64>,
    last_advance: Instant,
    warned: bool,
}

impl CursorRiskWatch {
    fn new(tailer: &MaterializedViewTailer, readiness: ComposedReadiness) -> Option<Self> {
        let retention = tailer.chain_event_retention_window?;
        Some(Self {
            readiness,
            retention_hours: whole_hours(retention),
            warning_after: tailer.cursor_at_risk_warning,
            last_event_sequence: None,
            last_advance: Instant::now(),
            warned: false,
        })
    }

    fn observe(&mut self, materialized_view_store: &MaterializedViewStore) {
        let Ok(cursor) = persisted_chain_event_cursor(materialized_view_store) else {
            return;
        };
        let event_sequence = cursor.map(CanonicalEventCursor::event_sequence);
        if event_sequence != self.last_event_sequence {
            self.last_event_sequence = event_sequence;
            self.last_advance = Instant::now();
            self.clear();
            return;
        }
        let stalled_for = self.last_advance.elapsed();
        if stalled_for >= self.warning_after {
            self.raise(whole_hours(stalled_for));
        }
    }

    fn raise(&mut self, stalled_hours: u64) {
        let retention_hours = self.retention_hours;
        self.readiness.update_admission(|state| {
            if matches!(state.cause, ReadinessCause::Ready) {
                state.cause = ReadinessCause::CursorAtRisk {
                    oldest_retained_age_hours: stalled_hours,
                    retention_hours,
                };
            }
        });
        if self.warned {
            return;
        }
        self.warned = true;
        tracing::warn!(
            target: "zinder::materializer",
            event = "materialized_view_replay_cursor_at_risk",
            stalled_hours,
            retention_hours,
            "materialized-view consumer cursor has not advanced; canonical event retention will expire it"
        );
    }

    fn clear(&mut self) {
        self.readiness.update_admission(|state| {
            if matches!(state.cause, ReadinessCause::CursorAtRisk { .. }) {
                state.cause = ReadinessCause::Ready;
            }
        });
        if !self.warned {
            return;
        }
        self.warned = false;
        tracing::info!(
            target: "zinder::materializer",
            event = "materialized_view_replay_cursor_advanced",
            "materialized-view consumer cursor advanced; the cursor-at-risk warning is cleared"
        );
    }
}

const fn whole_hours(duration: Duration) -> u64 {
    duration.as_secs() / SECONDS_PER_HOUR
}

/// Logs the canonical-phase gate engage/disengage transition once per flip.
fn log_phase_gate_transition(last_engaged: &mut Option<bool>, engaged: bool) {
    if *last_engaged == Some(engaged) {
        return;
    }
    let had_prior_state = last_engaged.is_some();
    *last_engaged = Some(engaged);
    if engaged {
        tracing::info!(
            target: "zinder::materializer",
            event = "materialized_view_replay_phase_gate_engaged",
            replay_policy = MATERIALIZED_VIEW_REPLAY_POLICY_LABEL,
            "materialized-view replay paused while canonical bulk catch-up owns the storage budget"
        );
    } else if had_prior_state {
        tracing::info!(
            target: "zinder::materializer",
            event = "materialized_view_replay_phase_gate_disengaged",
            replay_policy = MATERIALIZED_VIEW_REPLAY_POLICY_LABEL,
            "materialized-view replay resumed full scheduling after canonical bulk catch-up completed"
        );
    }
}

/// Spawns the materialized-view replay budget metric sampler.
///
/// The materialized-view tailer can stay inside one replay pass for a whole bulk catch-up
/// (hours), so its outer scheduling boundary is the wrong place to observe
/// phase-gate transitions. This task samples the budget on `sample_interval`,
/// keeping the replay budget gauges tied to current memory pressure and
/// emitting the phase-gate engage/disengage log within one sample of the flip
/// regardless of the tailer's progress. Owning both the gauge and the
/// transition log here keeps them from disagreeing.
#[must_use = "drop the handle to detach the materialized-view replay budget sampler or await it for symmetric shutdown"]
pub fn spawn_materialized_view_replay_budget_metrics_task(
    materialized_view_config: MaterializedViewReplayConfig,
    volume_space_guard: Option<Arc<VolumeSpaceGuard>>,
    sample_interval: Duration,
    readiness: Readiness,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut replay_budget =
            MaterializedViewReplayBudget::with_phase_gate(materialized_view_config, readiness)
                .with_volume_space_guard(volume_space_guard);
        let mut last_phase_gate_engaged: Option<bool> = None;
        loop {
            let effective_limits = replay_budget.evaluate_current();
            record_materialized_view_replay_budget(
                effective_limits,
                DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL,
            );
            log_phase_gate_transition(
                &mut last_phase_gate_engaged,
                effective_limits.phase_gate_engaged,
            );
            if sleep_or_cancel(sample_interval, &cancel).await {
                return;
            }
        }
    })
}

/// Mutable state one catch-up pass carries across its dispatched pages.
struct ReplayPass {
    budget: MaterializedViewReplayBudget,
    // View replay can fail after the canonical reader has recovered.
    canonical_admitted: bool,
    last_status_persist: Option<Instant>,
    /// Progress shared between the spawned tailer's replay and its ranking
    /// build worker, absent when no build worker runs beside replay.
    ranking_build: Option<Arc<RankingBuildProgress>>,
}

impl ReplayPass {
    const fn new(budget: MaterializedViewReplayBudget) -> Self {
        Self {
            budget,
            canonical_admitted: false,
            last_status_persist: None,
            ranking_build: None,
        }
    }

    /// Shares `progress` with the ranking build worker running beside replay.
    fn with_ranking_build(mut self, progress: Arc<RankingBuildProgress>) -> Self {
        self.ranking_build = Some(progress);
        self
    }

    /// Records that the ranking build applied a page.
    fn record_ranking_build_advance(&self) {
        if let Some(progress) = &self.ranking_build {
            progress.record_advance();
        }
    }

    /// Records that a ranking build warm-up toward `target` left its cache at
    /// `reached`.
    fn record_ranking_build_warm_up(&self, target: BlockHeight, reached: BlockHeight) {
        if let Some(progress) = &self.ranking_build {
            progress.record_warm_up(target, reached);
        }
    }

    /// Returns whether replay leaves the next page to a ranking build that
    /// trails it, so the build can join the views instead of chasing them.
    ///
    /// Only a pass that shares progress with a running build worker waits,
    /// and only while that build keeps applying history.
    fn waits_for_ranking_build(
        &self,
        tailer: &MaterializedViewTailer,
        canonical: &RocksDbCanonicalSecondary,
    ) -> bool {
        let Some(progress) = &self.ranking_build else {
            return false;
        };
        let trailing = tailer
            .trailing_ranking_build(canonical)
            .unwrap_or_else(|error| {
                tracing::warn!(
                    target: "zinder::materializer",
                    event = "materialized_view_replay_ranking_build_state_unreadable",
                    error = %error,
                    "could not read the transparent-address ranking build state; Explorer view replay continues without waiting for it"
                );
                None
            });
        progress.replay_waits_for(trailing)
    }

    fn evaluate(&mut self) -> EffectiveMaterializedViewReplayLimits {
        let effective_limits = self.budget.evaluate_current();
        record_materialized_view_replay_budget(
            effective_limits,
            DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL,
        );
        effective_limits
    }

    fn yields(&mut self) -> bool {
        self.budget.is_cancelled() || self.evaluate().state.is_paused()
    }

    /// Returns how many heights the next prevout-cache warm-up window may
    /// span, which is one replay page under the current limits, or `None`
    /// when the pass yields.
    fn warm_up_window(&mut self) -> Option<u32> {
        if self.budget.is_cancelled() {
            return None;
        }
        let limits = self.evaluate();
        (!limits.state.is_paused()).then_some(limits.batch_blocks)
    }

    /// Throttles the in-pass status refresh so a from-genesis rebuild keeps the
    /// operator-facing head truthful without one synced write per page.
    fn status_persist_is_due(&mut self) -> bool {
        if self
            .last_status_persist
            .is_some_and(|at| at.elapsed() < MATERIALIZED_VIEW_STATUS_PERSIST_INTERVAL)
        {
            return false;
        }
        self.last_status_persist = Some(Instant::now());
        true
    }
}

/// Keeps a view's deterministic refusal distinct from failures a retry can
/// heal, so replay stops on the first and retries the second.
fn view_write_error(error: &MaterializedViewError) -> MaterializerError {
    if error.refuses_deterministically() {
        MaterializerError::ViewWriteRefused {
            reason: error.to_string(),
        }
    } else {
        MaterializerError::MaterializedViewDispatch(error.to_string())
    }
}

/// Dispatches block-keyed chain-event consumers against parsed block contexts
/// and lets `MaterializedViewStore` own the write-batch boundary.
///
/// `admitted` runs after the write lock is held, so a write that waited for
/// the lock still obeys the view-work gates; it returns whether it wrote.
pub(crate) fn dispatch_chain_event(
    materialized_view_store: &MaterializedViewStore,
    inputs: ChainEventDispatchInputs<'_>,
    blocks: &HashMap<BlockHeight, Arc<BlockCommitContext>>,
    progress: ChainEventWriteProgress<'_>,
    admitted: &mut dyn FnMut() -> bool,
) -> Result<bool, MaterializerError> {
    let _write_guard = materialized_view_write_guard();
    if !admitted() {
        return Ok(false);
    }
    let mut constructed = Vec::new();
    for selected in selected_block_consumers(materialized_view_store) {
        if selected.receives_chain_events(materialized_view_store)? {
            constructed.push((selected.construct)());
        }
    }
    let mut consumers: Vec<&mut dyn BlockKeyedConsumer> = Vec::with_capacity(constructed.len());
    for consumer in &mut constructed {
        consumers.push(consumer.as_mut());
    }
    let mut event_consumers: [&mut dyn MaterializedViewConsumer; 0] = [];
    let measurements = materialized_view_store
        .write_chain_event_page(
            ChainEventDispatchConsumers {
                block_consumers: consumers.as_mut_slice(),
                event_consumers: &mut event_consumers,
            },
            inputs,
            blocks,
            progress,
        )
        .map_err(|error| view_write_error(&error))?;
    record_materialized_view_write_measurements(
        &measurements,
        MATERIALIZED_VIEW_WRITE_SOURCE_CHAIN_EVENT,
        blocks.len(),
    );
    Ok(true)
}

fn dispatch_event_only_chain_event(
    materialized_view_store: &MaterializedViewStore,
    inputs: ChainEventDispatchInputs<'_>,
) -> Result<(), MaterializerError> {
    let mut constructed = selected_event_only_consumers(materialized_view_store);
    if constructed.is_empty() {
        return Ok(());
    }
    let _write_guard = materialized_view_write_guard();
    let mut block_consumers: [&mut dyn BlockKeyedConsumer; 0] = [];
    let mut event_consumers: Vec<&mut dyn MaterializedViewConsumer> =
        Vec::with_capacity(constructed.len());
    for consumer in &mut constructed {
        event_consumers.push(consumer.as_mut());
    }
    let blocks = HashMap::<BlockHeight, Arc<BlockCommitContext>>::new();
    let measurements = materialized_view_store
        .write_chain_event_chunk_with_event_consumers(
            ChainEventDispatchConsumers {
                block_consumers: &mut block_consumers,
                event_consumers: &mut event_consumers,
            },
            inputs,
            &blocks,
            true,
        )
        .map_err(|error| view_write_error(&error))?;
    record_materialized_view_write_measurements(
        &measurements,
        MATERIALIZED_VIEW_WRITE_SOURCE_CHAIN_EVENT,
        0,
    );
    Ok(())
}

fn persisted_event_only_chain_event_cursor(
    materialized_view_store: &MaterializedViewStore,
) -> Result<Option<CanonicalEventCursor>, MaterializerError> {
    let mut cursor: Option<Vec<u8>> = None;
    for consumer_name in materialized_view_store.event_only_chain_event_consumer_names() {
        let Some(candidate) = materialized_view_store.get_chain_event_cursor(consumer_name)? else {
            return Ok(None);
        };
        if cursor
            .as_ref()
            .is_some_and(|existing| existing != &candidate)
        {
            return Err(MaterializerError::MaterializedViewDispatch(
                "event-only materialized-view consumer cursors disagree".to_owned(),
            ));
        }
        cursor = Some(candidate);
    }
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    decode_persisted_cursor(materialized_view_store, &cursor).map(Some)
}

fn persisted_chain_event_cursor(
    materialized_view_store: &MaterializedViewStore,
) -> Result<Option<CanonicalEventCursor>, MaterializerError> {
    let mut cursor: Option<Vec<u8>> = None;
    for selected in selected_block_consumers(materialized_view_store) {
        if !selected.receives_chain_events(materialized_view_store)? {
            continue;
        }
        let consumer_name = selected.name;
        // A consumer without a cursor is fresh or was reset by a scoped schema
        // rebuild; the plane then rebuilds from canonical heights while the
        // others re-apply the same deterministic rows idempotently.
        let Some(candidate) = materialized_view_store.get_chain_event_cursor(consumer_name)? else {
            return Ok(None);
        };
        if cursor
            .as_ref()
            .is_some_and(|existing| existing != &candidate)
        {
            return Err(MaterializerError::MaterializedViewDispatch(
                "chain materialized-view consumer cursors disagree".to_owned(),
            ));
        }
        cursor = Some(candidate);
    }
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    decode_persisted_cursor(materialized_view_store, &cursor).map(Some)
}

fn decode_persisted_cursor(
    materialized_view_store: &MaterializedViewStore,
    cursor: &[u8],
) -> Result<CanonicalEventCursor, MaterializerError> {
    CanonicalEventCursor::from_persisted(cursor).map_err(|source| {
        MaterializerError::MaterializedViewCursorUnreadable {
            path: materialized_view_store.storage_path().to_path_buf(),
            source,
        }
    })
}

fn record_materialized_view_replay_stage<T>(
    stage: &'static str,
    started_at: Instant,
    outcome: &Result<T, MaterializerError>,
) {
    metrics::histogram!(
        "zinder_materialized_view_replay_stage_duration_seconds",
        "stage" => stage,
        "status" => outcome_status(outcome),
        "error_class" => error_class(outcome.as_ref().err())
    )
    .record(started_at.elapsed());
}

fn record_materialized_view_replay_event(block_count: usize, error: Option<&MaterializerError>) {
    let status = if error.is_some() { "error" } else { "ok" };
    let error_class = error_class(error);
    metrics::counter!(
        "zinder_materialized_view_replay_events_total",
        "status" => status,
        "error_class" => error_class
    )
    .increment(1);
    metrics::counter!(
        "zinder_materialized_view_replay_blocks_total",
        "status" => status,
        "error_class" => error_class
    )
    .increment(usize_to_u64_saturating(block_count));
}

fn record_materialized_view_write_measurements(
    measurements: &[MaterializedViewWriteMeasurement],
    source: &'static str,
    block_count: usize,
) {
    for measurement in measurements {
        let consumer = measurement.consumer.as_str();
        metrics::counter!(
            "zinder_materialized_view_write_operations_total",
            "consumer" => consumer,
            "source" => source
        )
        .increment(measurement.operations);
        metrics::counter!(
            "zinder_materialized_view_write_bytes_total",
            "consumer" => consumer,
            "source" => source
        )
        .increment(measurement.logical_bytes);
        metrics::histogram!(
            "zinder_materialized_view_dispatch_duration_seconds",
            "consumer" => consumer,
            "source" => source
        )
        .record(measurement.dispatch_duration);
        if source == MATERIALIZED_VIEW_WRITE_SOURCE_CHAIN_EVENT {
            metrics::counter!(
                "zinder_materialized_view_replay_dispatches_total",
                "consumer" => consumer
            )
            .increment(1);
            metrics::counter!(
                "zinder_materialized_view_replay_blocks_total",
                "consumer" => consumer
            )
            .increment(usize_to_u64_saturating(block_count));
        }
    }
}

fn record_materialized_view_consumer_replay_progress(
    consumers: impl IntoIterator<Item = MaterializedViewConsumerName>,
    progress_height: BlockHeight,
    canonical_tip_height: BlockHeight,
) {
    let replay_lag_blocks = canonical_tip_height
        .value()
        .saturating_sub(progress_height.value());
    for consumer in consumers {
        let consumer = consumer.as_str();
        metrics::gauge!(
            "zinder_materialized_view_replay_height",
            "consumer" => consumer
        )
        .set(f64::from(progress_height.value()));
        metrics::gauge!(
            "zinder_materialized_view_replay_lag_blocks",
            "consumer" => consumer
        )
        .set(f64::from(replay_lag_blocks));
    }
}

fn record_materialized_view_replay_status_metrics(
    indexed_height: Option<u32>,
    canonical_tip_height: Option<u32>,
) {
    let indexed_height = indexed_height.unwrap_or(0);
    let canonical_tip_height = canonical_tip_height.unwrap_or(0);
    metrics::gauge!("zinder_materialized_view_replay_height").set(f64::from(indexed_height));
    metrics::gauge!("zinder_materialized_view_replay_tip_height")
        .set(f64::from(canonical_tip_height));
    metrics::gauge!("zinder_materialized_view_replay_lag_blocks").set(f64::from(
        canonical_tip_height.saturating_sub(indexed_height),
    ));
}

fn record_current_materialized_view_replay_tip(
    canonical: &RocksDbCanonicalSecondary,
) -> Option<u32> {
    let tip_height = canonical
        .chain_epoch()
        .ok()
        .map(|chain_epoch| chain_epoch.visible_tip_height.value())?;
    metrics::gauge!("zinder_materialized_view_replay_tip_height").set(f64::from(tip_height));
    Some(tip_height)
}

fn now_unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

fn record_materialized_view_replay_budget(
    effective_limits: EffectiveMaterializedViewReplayLimits,
    poll_interval: Duration,
) {
    metrics::gauge!(
        "zinder_materialized_view_replay_policy",
        "policy" => MATERIALIZED_VIEW_REPLAY_POLICY_LABEL
    )
    .set(1.0);
    for state in [
        MaterializedViewReplayBudgetState::Normal,
        MaterializedViewReplayBudgetState::Degraded,
        MaterializedViewReplayBudgetState::Paused,
    ] {
        metrics::gauge!(
            "zinder_materialized_view_replay_budget_state",
            "state" => state.as_label()
        )
        .set(if effective_limits.state == state {
            1.0
        } else {
            0.0
        });
    }
    metrics::gauge!("zinder_materialized_view_replay_effective_batch_blocks")
        .set(f64::from(effective_limits.batch_blocks));
    if let Some(memory_budget_bytes) = effective_limits.memory_budget_bytes {
        metrics::gauge!("zinder_materialized_view_replay_memory_budget_bytes")
            .set(u64_to_f64(memory_budget_bytes));
    }
    metrics::gauge!("zinder_materialized_view_replay_paused").set(
        if effective_limits.state.is_paused() {
            1.0
        } else {
            0.0
        },
    );
    metrics::gauge!("zinder_materialized_view_replay_phase_gate").set(
        if effective_limits.phase_gate_engaged {
            1.0
        } else {
            0.0
        },
    );
    metrics::gauge!("zinder_materialized_view_replay_volume_space_low").set(
        if effective_limits.volume_space_low {
            1.0
        } else {
            0.0
        },
    );
    metrics::gauge!("zinder_materialized_view_replay_budget_seconds").set(
        if effective_limits.state.is_paused() {
            0.0
        } else {
            poll_interval.as_secs_f64()
        },
    );
}

const fn replay_stop_label(stop: MaterializedViewReplayStop) -> &'static str {
    match stop {
        MaterializedViewReplayStop::TransitionReplaced => "transition_replaced",
        MaterializedViewReplayStop::TransitionUnsupported => "transition_unsupported",
        MaterializedViewReplayStop::ViewWriteRefused => "view_write_refused",
        _ => "unknown",
    }
}

/// Sets `zinder_materialized_view_replay_stopped` to 1 for the reason block
/// replay stopped on, and 0 for every other reason.
fn record_materialized_view_replay_stop(stop: Option<MaterializedViewReplayStop>) {
    for reason in [
        MaterializedViewReplayStop::TransitionReplaced,
        MaterializedViewReplayStop::TransitionUnsupported,
        MaterializedViewReplayStop::ViewWriteRefused,
    ] {
        metrics::gauge!(
            "zinder_materialized_view_replay_stopped",
            "reason" => replay_stop_label(reason)
        )
        .set(if stop == Some(reason) { 1.0 } else { 0.0 });
    }
}

fn record_materialized_view_tailer_tick(
    started_at: Instant,
    outcome: &Result<(), MaterializerError>,
) {
    metrics::histogram!(
        "zinder_materialized_view_tailer_tick_duration_seconds",
        "status" => outcome_status(outcome),
        "error_class" => error_class(outcome.as_ref().err())
    )
    .record(started_at.elapsed());
    metrics::counter!(
        "zinder_materialized_view_tailer_ticks_total",
        "status" => outcome_status(outcome),
        "error_class" => error_class(outcome.as_ref().err())
    )
    .increment(1);
}

fn usize_to_u64_saturating(amount: usize) -> u64 {
    u64::try_from(amount).unwrap_or(u64::MAX)
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Prometheus gauges use f64 samples; memory byte counts are diagnostic magnitudes"
)]
fn u64_to_f64(sample: u64) -> f64 {
    sample as f64
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use zinder_core::{BlockHash, ChainEpochId, ChainTipMetadata, Network, UnixTimestampMillis};

    use super::*;

    #[test]
    fn generation_change_withdraws_readiness_and_closes_backfills_until_reopened() {
        let readiness = Readiness::default();
        let composed = ComposedReadiness::new(readiness.clone(), &[]);
        composed.publish_admission(zinder_runtime::ReadinessState::ready(None));
        composed.update_admission(|state| state.phase = Some(IngestPhase::FollowingTip));
        let gate = ViewBackfillGate::new(composed);
        gate.set_materialized_views_caught_up(true);
        assert!(gate.is_open());
        publish_canonical_catchup(
            &gate,
            true,
            &Err(MaterializerError::MaterializedViewDispatch(
                "view failure".into(),
            )),
        );
        assert!(gate.is_open());
        for error in [
            CanonicalStoreError::GenerationChanged,
            CanonicalStoreError::PathUnavailable {
                path: "canonical.active".into(),
                source: std::io::ErrorKind::InvalidData.into(),
            },
        ] {
            publish_canonical_catchup(&gate, false, &Err(error.into()));
            assert_eq!(readiness.report().cause, ReadinessCause::StorageUnavailable);
            assert!(!gate.is_open());
            publish_canonical_catchup(&gate, false, &Ok(()));
            assert_eq!(readiness.report().cause, ReadinessCause::StorageUnavailable);
            publish_canonical_catchup(&gate, true, &Ok(()));
            assert_eq!(readiness.report().cause, ReadinessCause::Ready);
            assert!(!gate.is_open());
            gate.set_materialized_views_caught_up(true);
            assert!(gate.is_open());
        }
    }

    #[test]
    fn temporary_repair_passes_never_scan_the_prefix_to_warm_prevouts()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let options = MaterializedViewStoreOptions {
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        };
        let original = MaterializedViewStore::open(
            directory.path(),
            MaterializedViewStoreOptions {
                consumers: &[zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_SCHEMA],
                ..options
            },
        )?;
        let threshold = PREVOUT_CACHE_WARMUP_MIN_REMAINING_BLOCKS;
        assert!(needs_prevout_warm_up(&original, threshold));
        drop(original);
        let store = MaterializedViewStore::repair_explorer_views(directory.path(), options)?;
        for remaining in [threshold, u32::MAX] {
            let group = store.rebuilding_views().ok_or("missing repair group")?;
            assert!(!needs_prevout_warm_up(&group, remaining));
        }
        Ok(())
    }

    fn replay_config() -> MaterializedViewReplayConfig {
        MaterializedViewReplayConfig {
            replay_batch_blocks: nonzero_u32(100),
            memory_budget_bytes: NonZeroU64::new(1_000),
            memory_degrade_ratio: 0.85,
            memory_pause_ratio: 0.95,
            memory_resume_ratio: 0.75,
            min_replay_batch_blocks: nonzero_u32(10),
        }
    }

    fn cursor_risk_watch(readiness: ComposedReadiness) -> CursorRiskWatch {
        CursorRiskWatch {
            readiness,
            retention_hours: 168,
            warning_after: Duration::from_hours(24),
            last_event_sequence: None,
            last_advance: Instant::now(),
            warned: false,
        }
    }

    #[test]
    fn a_stalled_cursor_warns_only_while_the_runtime_is_otherwise_ready() {
        let readiness = Readiness::default();
        let composed = ComposedReadiness::new(readiness.clone(), &[]);
        let mut watch = cursor_risk_watch(composed.clone());
        composed.publish_admission(zinder_runtime::ReadinessState::syncing(
            Some(10),
            Some(90),
            Some(100),
        ));

        watch.raise(25);

        assert!(matches!(
            readiness.report().cause,
            ReadinessCause::Syncing { .. }
        ));

        composed.publish_admission(zinder_runtime::ReadinessState::ready(Some(100)));
        watch.raise(25);

        assert!(matches!(
            readiness.report().cause,
            ReadinessCause::CursorAtRisk {
                oldest_retained_age_hours: 25,
                retention_hours: 168,
            }
        ));
    }

    #[test]
    fn an_advancing_cursor_clears_the_warning_without_touching_other_causes() {
        let readiness = Readiness::default();
        let composed = ComposedReadiness::new(readiness.clone(), &[]);
        let mut watch = cursor_risk_watch(composed.clone());
        composed.publish_admission(zinder_runtime::ReadinessState::cursor_at_risk(
            25,
            168,
            Some(100),
        ));

        watch.clear();

        assert!(matches!(readiness.report().cause, ReadinessCause::Ready));

        composed.publish_admission(zinder_runtime::ReadinessState::syncing(
            Some(10),
            Some(90),
            Some(100),
        ));
        watch.clear();

        assert!(matches!(
            readiness.report().cause,
            ReadinessCause::Syncing { .. }
        ));
    }

    fn memory_snapshot(current_bytes: u64) -> RuntimeMemorySnapshot {
        RuntimeMemorySnapshot {
            cgroup_current_bytes: Some(current_bytes),
            cgroup_anon_bytes: Some(current_bytes),
            cgroup_max_bytes: Some(1_000),
            ..RuntimeMemorySnapshot::default()
        }
    }

    fn chain_epoch() -> ChainEpoch {
        let tip_hash = BlockHash::from_bytes([0x42; 32]);
        ChainEpoch {
            id: ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(10),
            visible_tip_hash: tip_hash,
            settled_tip_height: BlockHeight::new(10),
            settled_tip_hash: tip_hash,
            artifact_schema_version: zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION,
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(1),
        }
    }

    #[test]
    fn replay_budget_degrades_batch_before_pause() {
        let mut budget = MaterializedViewReplayBudget::new(replay_config());

        let normal = budget.evaluate(memory_snapshot(800), Some(IngestPhase::FollowingTip));
        assert_eq!(normal.state, MaterializedViewReplayBudgetState::Normal);
        assert_eq!(normal.batch_blocks, 100);

        let degraded = budget.evaluate(memory_snapshot(875), Some(IngestPhase::FollowingTip));
        assert_eq!(degraded.state, MaterializedViewReplayBudgetState::Degraded);
        assert_eq!(degraded.batch_blocks, 50);

        let minimum = budget.evaluate(memory_snapshot(925), Some(IngestPhase::FollowingTip));
        assert_eq!(minimum.state, MaterializedViewReplayBudgetState::Degraded);
        assert_eq!(minimum.batch_blocks, 10);

        let paused = budget.evaluate(memory_snapshot(950), Some(IngestPhase::FollowingTip));
        assert_eq!(paused.state, MaterializedViewReplayBudgetState::Paused);
        assert_eq!(paused.batch_blocks, 0);
    }

    #[test]
    fn replay_budget_resumes_paused_replay_as_degraded_work() {
        let mut budget = MaterializedViewReplayBudget::new(replay_config());

        assert_eq!(
            budget
                .evaluate(memory_snapshot(960), Some(IngestPhase::FollowingTip))
                .state,
            MaterializedViewReplayBudgetState::Paused
        );
        assert_eq!(
            budget
                .evaluate(memory_snapshot(900), Some(IngestPhase::FollowingTip))
                .state,
            MaterializedViewReplayBudgetState::Degraded
        );
        assert_eq!(
            budget
                .evaluate(memory_snapshot(800), Some(IngestPhase::FollowingTip))
                .state,
            MaterializedViewReplayBudgetState::Degraded
        );
        assert_eq!(
            budget
                .evaluate(memory_snapshot(700), Some(IngestPhase::FollowingTip))
                .state,
            MaterializedViewReplayBudgetState::Normal
        );
    }

    #[test]
    fn replay_budget_uses_anon_pressure_when_cgroup_stat_is_available() {
        let mut budget = MaterializedViewReplayBudget::new(replay_config());
        let snapshot = RuntimeMemorySnapshot {
            cgroup_current_bytes: Some(980),
            cgroup_max_bytes: Some(1_000),
            cgroup_anon_bytes: Some(200),
            cgroup_active_file_bytes: Some(480),
            cgroup_inactive_file_bytes: Some(300),
            ..RuntimeMemorySnapshot::default()
        };

        let limits = budget.evaluate(snapshot, Some(IngestPhase::FollowingTip));

        assert_eq!(limits.memory_pressure_ratio, Some(0.2));
        assert_eq!(limits.state, MaterializedViewReplayBudgetState::Normal);
        assert_eq!(limits.batch_blocks, 100);
    }

    #[test]
    fn replay_budget_uses_process_rss_anon_when_cgroup_anon_is_absent() {
        let mut budget = MaterializedViewReplayBudget::new(replay_config());
        let snapshot = RuntimeMemorySnapshot {
            cgroup_current_bytes: Some(980),
            cgroup_max_bytes: Some(1_000),
            cgroup_anon_bytes: None,
            cgroup_active_file_bytes: Some(480),
            cgroup_inactive_file_bytes: Some(300),
            process_rss_anon_bytes: Some(875),
            ..RuntimeMemorySnapshot::default()
        };

        let limits = budget.evaluate(snapshot, Some(IngestPhase::FollowingTip));

        assert_eq!(limits.memory_pressure_ratio, Some(0.875));
        assert_eq!(limits.state, MaterializedViewReplayBudgetState::Degraded);
        assert_eq!(limits.batch_blocks, 50);
    }

    #[test]
    fn bulk_catchup_pauses_replay() {
        let mut budget = MaterializedViewReplayBudget::new(replay_config());

        let limits = budget.evaluate(memory_snapshot(800), Some(IngestPhase::BulkCatchup));

        assert!(limits.phase_gate_engaged);
        assert_eq!(limits.state, MaterializedViewReplayBudgetState::Paused);
        assert_eq!(limits.batch_blocks, 0);
    }

    #[test]
    fn unclassified_startup_phase_pauses_replay() {
        let mut budget = MaterializedViewReplayBudget::new(replay_config());

        let limits = budget.evaluate(memory_snapshot(800), None);

        assert!(limits.phase_gate_engaged);
        assert_eq!(limits.state, MaterializedViewReplayBudgetState::Paused);
        assert_eq!(limits.batch_blocks, 0);
    }

    #[test]
    fn absent_phase_gate_does_not_pause_replay() {
        let mut budget = MaterializedViewReplayBudget::new(MaterializedViewReplayConfig {
            memory_budget_bytes: NonZeroU64::new(u64::MAX),
            ..replay_config()
        });

        let limits = budget.evaluate_current();

        assert!(!limits.phase_gate_engaged);
        assert_eq!(limits.state, MaterializedViewReplayBudgetState::Normal);
        assert_eq!(limits.batch_blocks, 100);
    }

    #[test]
    fn installed_but_unclassified_phase_gate_pauses_replay() {
        let readiness = Readiness::default();
        let mut budget = MaterializedViewReplayBudget::with_phase_gate(replay_config(), readiness);

        let limits = budget.evaluate_current();

        assert!(limits.phase_gate_engaged);
        assert_eq!(limits.state, MaterializedViewReplayBudgetState::Paused);
        assert_eq!(limits.batch_blocks, 0);
    }

    #[test]
    fn awaiting_upstream_phase_pauses_replay() {
        let mut budget = MaterializedViewReplayBudget::new(replay_config());

        let limits = budget.evaluate(memory_snapshot(800), Some(IngestPhase::AwaitingUpstream));

        assert!(limits.phase_gate_engaged);
        assert_eq!(limits.state, MaterializedViewReplayBudgetState::Paused);
        assert_eq!(limits.batch_blocks, 0);
    }

    #[test]
    fn memory_pause_persists_when_bulk_catchup_ends() {
        let mut budget = MaterializedViewReplayBudget::new(replay_config());

        let engaged = budget.evaluate(memory_snapshot(950), Some(IngestPhase::BulkCatchup));
        assert!(engaged.phase_gate_engaged);
        assert_eq!(engaged.state, MaterializedViewReplayBudgetState::Paused);

        let paused = budget.evaluate(memory_snapshot(950), Some(IngestPhase::FollowingTip));
        assert!(!paused.phase_gate_engaged);
        assert_eq!(paused.state, MaterializedViewReplayBudgetState::Paused);
        assert_eq!(paused.batch_blocks, 0);

        let recovering = budget.evaluate(memory_snapshot(800), Some(IngestPhase::FollowingTip));
        assert_eq!(
            recovering.state,
            MaterializedViewReplayBudgetState::Degraded
        );
        assert_eq!(recovering.batch_blocks, 50);
    }

    #[test]
    fn phase_gate_disengages_when_phase_leaves_bulk_catchup() {
        let mut budget = MaterializedViewReplayBudget::new(replay_config());

        let engaged = budget.evaluate(memory_snapshot(800), Some(IngestPhase::BulkCatchup));
        assert!(engaged.phase_gate_engaged);
        assert_eq!(engaged.state, MaterializedViewReplayBudgetState::Paused);
        assert_eq!(engaged.batch_blocks, 0);

        let disengaged = budget.evaluate(memory_snapshot(800), Some(IngestPhase::FollowingTip));
        assert!(!disengaged.phase_gate_engaged);
        assert_eq!(disengaged.state, MaterializedViewReplayBudgetState::Normal);
        assert_eq!(disengaged.batch_blocks, 100);
    }

    #[test]
    fn phase_gate_survives_readiness_cause_replacement() {
        let readiness = Readiness::default();
        readiness.set_phase(IngestPhase::BulkCatchup);
        let mut budget =
            MaterializedViewReplayBudget::with_phase_gate(replay_config(), readiness.clone());

        // Bulk catch-up replaces the readiness cause on every committed batch
        // and every upstream-outage backoff; the gate must keep reading
        // BulkCatchup rather than fail open to unthrottled replay.
        readiness.set(zinder_runtime::ReadinessState::syncing(
            Some(1_500_000),
            Some(100),
            Some(1_500_100),
        ));

        let limits = budget.evaluate_current();
        assert!(limits.phase_gate_engaged);
        assert_ne!(limits.state, MaterializedViewReplayBudgetState::Normal);
    }

    #[test]
    fn replay_budget_observes_process_cancellation() {
        let cancel = CancellationToken::new();
        let budget = MaterializedViewReplayBudget::with_phase_gate_and_cancel(
            replay_config(),
            Readiness::default(),
            cancel.clone(),
        );

        assert!(!budget.is_cancelled());
        cancel.cancel();
        assert!(budget.is_cancelled());
    }

    #[test]
    fn phase_gate_transition_logs_once_per_flip() {
        let mut last_engaged = None;

        log_phase_gate_transition(&mut last_engaged, false);
        assert_eq!(last_engaged, Some(false));

        log_phase_gate_transition(&mut last_engaged, true);
        assert_eq!(last_engaged, Some(true));

        log_phase_gate_transition(&mut last_engaged, true);
        assert_eq!(last_engaged, Some(true));

        log_phase_gate_transition(&mut last_engaged, false);
        assert_eq!(last_engaged, Some(false));
    }

    #[test]
    fn replay_pages_stay_within_the_batch_and_canonical_scan_bounds()
    -> Result<(), MaterializerError> {
        let page = replay_page(BlockHeight::new(10), BlockHeight::new(1_000), 100)?;
        assert_eq!(page.start, BlockHeight::new(10));
        assert_eq!(page.end, BlockHeight::new(109));

        let short = replay_page(BlockHeight::new(10), BlockHeight::new(12), 100)?;
        assert_eq!(short.end, BlockHeight::new(12));

        let clamped = replay_page(BlockHeight::new(1), BlockHeight::new(u32::MAX), u32::MAX)?;
        assert_eq!(
            clamped.end,
            BlockHeight::new(MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS)
        );

        let paused = replay_page(BlockHeight::new(5), BlockHeight::new(9), 0)?;
        assert_eq!(paused.end, BlockHeight::new(5));
        Ok(())
    }

    #[test]
    fn only_the_opening_page_of_a_reorg_carries_its_revert() -> Result<(), MaterializerError> {
        let chain_epoch = chain_epoch();
        let transition = DispatchedTransition {
            chain_epoch,
            cursor: CanonicalEventCursor::at(7)?,
            committed_range: BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(4)),
            reverted: Some(ChainRangeReverted {
                chain_epoch,
                block_range: BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(3)),
            }),
            origin: TransitionOrigin::Retained,
        };
        let page = BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(2));

        assert!(matches!(
            transition.for_page(true).page_event(page),
            ChainEvent::ChainReorged { .. }
        ));
        assert!(matches!(
            transition.for_page(false).page_event(page),
            ChainEvent::ChainCommitted { .. }
        ));
        Ok(())
    }

    #[test]
    fn a_write_refused_under_the_write_lock_leaves_the_store_untouched()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let store = MaterializedViewStore::open(
            directory.path(),
            MaterializedViewStoreOptions {
                consumers: MaterializedViewStore::bundled_consumers(),
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        let chain_epoch = chain_epoch();
        let event = ChainEvent::ChainCommitted {
            committed: ChainEpochCommitted {
                chain_epoch,
                block_range: BlockHeightRange::inclusive(BlockHeight::new(5), BlockHeight::new(4)),
            },
        };
        let cursor = CanonicalEventCursor::at(9)?.as_bytes();
        let inputs = ChainEventDispatchInputs {
            chain_epoch,
            chain_event: &event,
            chain_cursor: &cursor,
            event_sequence: 9,
            settled_tip_height: chain_epoch.settled_tip_height,
        };

        let refused = dispatch_chain_event(
            &store,
            inputs,
            &HashMap::new(),
            ChainEventWriteProgress::Complete,
            &mut || false,
        )?;
        assert!(
            !refused,
            "admission closed while the write waited for the lock"
        );
        assert_eq!(
            store.get_chain_event_cursor(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?,
            None
        );

        let written = dispatch_chain_event(
            &store,
            inputs,
            &HashMap::new(),
            ChainEventWriteProgress::Complete,
            &mut || true,
        )?;
        assert!(written);
        assert_eq!(
            store.get_chain_event_cursor(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?,
            Some(cursor.to_vec())
        );
        Ok(())
    }

    #[test]
    fn a_continued_transition_keeps_the_lower_dirty_height_and_the_revert_indicator()
    -> Result<(), MaterializerError> {
        let chain_epoch = chain_epoch();
        let append = DispatchedTransition {
            chain_epoch,
            cursor: CanonicalEventCursor::at(9)?,
            committed_range: BlockHeightRange::inclusive(BlockHeight::new(6), BlockHeight::new(9)),
            reverted: None,
            origin: TransitionOrigin::Synthetic,
        };
        let last_written = BlockId::new(BlockHeight::new(7), chain_epoch.visible_tip_hash);

        let fresh = append.progress_through(last_written, None)?;
        assert_eq!(fresh.dirty_from_height, BlockHeight::new(6));
        assert!(!fresh.reverted);
        assert_eq!(fresh.next_height, BlockHeight::new(8));

        let continued = append.progress_through(
            last_written,
            Some(CarriedProgress {
                dirty_from_height: BlockHeight::new(3),
                reverted: true,
            }),
        )?;
        assert_eq!(continued.dirty_from_height, BlockHeight::new(3));
        assert!(continued.reverted);
        assert_eq!(continued.surviving_tip, last_written);
        Ok(())
    }
}
