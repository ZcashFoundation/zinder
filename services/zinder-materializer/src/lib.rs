//! The only writer of Zinder's materialized-view store.
//!
//! `zinder-materializer` runs as its own process. It reads canonical storage
//! through a process-local `RocksDB` secondary, hydrates one shared block
//! context per height, and writes every bundled Explorer view through
//! [`zinder_materialized_views::MaterializedViewStore`]. The canonical writer
//! never opens the view store and never waits on it; the materializer learns
//! only the writer's phase, through `IngestControl.WriterStatus`, so view work
//! yields to canonical catch-up.

#[cfg(not(any(target_pointer_width = "32", target_pointer_width = "64")))]
compile_error!("Zinder supports only 32-bit and 64-bit pointer-width targets.");

mod canonical_block_context;
mod conventional_fee_distribution_backfill;
mod error;
mod materialized_view_replay;
mod replay_schedule;
pub mod runtime;
mod transaction_component_backfill;
mod writer_phase;

pub use canonical_block_context::{
    CanonicalBlockContextReader, PrevoutCache, require_genesis_complete_history,
};
pub use conventional_fee_distribution_backfill::{
    ConventionalFeeDistributionBackfillConfig, ConventionalFeeDistributionBackfillContext,
    spawn_conventional_fee_distribution_backfill_task,
};
pub use error::MaterializerError;
pub use materialized_view_replay::{
    DEFAULT_EXPLORER_VIEWS_MIN_FREE_BYTES, DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL,
    MaterializedViewTailer, ReplayPrevoutCaches, TransparentAddressRankingBuildStep,
    VolumeSpaceGuard, open_primary_materialized_view_store, seed_backfill_owned_consumer_cursors,
    spawn_materialized_view_replay_budget_metrics_task, spawn_materialized_view_tailer_task,
    spawn_undo_index_pruning_task, wait_for_view_work_admission,
};
pub use replay_schedule::{MaterializedViewReplayConfig, ViewBackfillGate};
pub use transaction_component_backfill::{
    TransactionComponentBackfillConfig, TransactionComponentBackfillContext,
    spawn_transaction_component_backfill_task,
};
pub use writer_phase::{WRITER_PHASE_POLL_INTERVAL, spawn_writer_phase_observer};

/// Stable service name used in logs and operational endpoint labels.
pub const MATERIALIZER_SERVICE_NAME: &str = "zinder-materializer";
