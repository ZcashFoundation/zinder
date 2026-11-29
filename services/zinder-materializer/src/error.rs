//! Errors returned while building and following materialized views.

use zinder_core::{BlockHeight, CommitmentTreeAccumulatorError, TransactionId};
use zinder_materialized_views::MaterializedViewStoreError;
use zinder_store::CanonicalStoreError;

/// Error returned by materialized-view replay, hydration, and backfills.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MaterializerError {
    /// Materialized-view dispatch (consumer apply or store write) failed.
    #[error("materialized-view dispatch failed: {0}")]
    MaterializedViewDispatch(String),

    /// Materialized-view store open or operation failed.
    #[error(transparent)]
    MaterializedViewStore(#[from] MaterializedViewStoreError),

    /// A persisted materialized-view cursor is not a canonical event cursor.
    #[error(
        "materialized-view consumer cursors in {path} are not canonical event cursors; rebuild the views on a fresh path"
    )]
    MaterializedViewCursorUnreadable {
        /// Materialized-view store directory holding the undecodable cursor.
        path: std::path::PathBuf,
        /// Exact decode failure.
        #[source]
        source: CanonicalStoreError,
    },

    /// Materialized views were requested on a store built from a checkpoint.
    #[error(
        "materialized views require canonical history from height 1; this store starts at {first_available_height:?}"
    )]
    MaterializedViewHistoryIncomplete {
        /// First height the canonical store retains.
        first_available_height: BlockHeight,
    },

    /// A non-coinbase transparent input references an unresolvable previous output.
    #[error(
        "transparent prevout {transaction_id:?}:{output_index} cannot be resolved from canonical storage: {reason}"
    )]
    TransparentPrevoutUnresolved {
        /// Transaction that created the referenced output.
        transaction_id: TransactionId,
        /// Output index referenced by the spending transaction input.
        output_index: u32,
        /// Exact resolution failure.
        reason: &'static str,
    },

    /// The canonical commitment-tree checkpoint required to seed derivation is absent.
    #[error("canonical commitment-tree checkpoint is absent at or before height {height:?}")]
    CommitmentTreeCheckpointMissing {
        /// Height whose predecessor state was required.
        height: BlockHeight,
    },

    /// The ordered commitment-tree accumulator rejected a seed or block update.
    #[error("canonical commitment-tree state failed at height {height:?}")]
    CommitmentTreeState {
        /// Height being seeded or applied.
        height: BlockHeight,
        /// Exact accumulator failure.
        #[source]
        source: CommitmentTreeAccumulatorError,
    },

    /// A canonical block holds more transactions than a `u32` index can name.
    #[error("canonical block at height {height:?} has more transactions than a u32 index")]
    TransactionIndexOverflow {
        /// Height of the oversized block.
        height: BlockHeight,
    },

    /// A transition interrupted partway names a target or a surviving tip
    /// that canonical storage has since replaced.
    #[error(
        "an interrupted materialized-view transition left rows through height {surviving_tip_height:?} on a branch canonical storage replaced; the partial generation must be reconciled"
    )]
    InterruptedTransitionReplaced {
        /// Height of the highest block whose rows the interrupted transition left.
        surviving_tip_height: BlockHeight,
    },

    /// The transition record names a different transition than the one
    /// replay reaches next, so continuing either could skip or repeat work.
    #[error(
        "the materialized-view transition record resumes at height {next_height:?}, which the next transition does not continue; the views must be rebuilt"
    )]
    TransitionRecordMismatch {
        /// Height the record names as the next one to apply.
        next_height: BlockHeight,
    },

    /// A view refused a write that no retry can heal, such as a revert whose
    /// undo entry is missing; block replay stops until the views are rebuilt.
    #[error("a materialized view refused a write it cannot accept on retry: {reason}")]
    ViewWriteRefused {
        /// The view's refusal.
        reason: String,
    },

    /// Block replay stopped earlier on a state it could not continue, and
    /// stays stopped until the views are rebuilt on a fresh path.
    #[error(
        "materialized-view block replay is stopped ({reason}); rebuild the views on a fresh path"
    )]
    ReplayStopped {
        /// Why replay stopped, as `zinder_materialized_view_replay_stopped` labels it.
        reason: &'static str,
    },

    /// A transition interrupted in its rollback phase, which this release
    /// cannot resume because it commits every revert in one batch.
    #[error(
        "an interrupted materialized-view rollback stopped before height {next_height:?}; this release cannot resume a paged rollback"
    )]
    InterruptedRollbackUnsupported {
        /// Height the interrupted rollback would have reverted next.
        next_height: BlockHeight,
    },

    /// Canonical storage failed.
    #[error(transparent)]
    CanonicalStore(#[from] CanonicalStoreError),

    /// A `spawn_blocking` task hosting a `RocksDB` call failed to join
    /// (panic or runtime shutdown).
    #[error("blocking storage task failed to join: {reason}")]
    BlockingTaskFailed {
        /// Reason from `tokio::task::JoinError::to_string`.
        reason: String,
    },
}

impl MaterializerError {
    /// Returns the bounded metric label for this error's class.
    #[must_use]
    pub const fn class(&self) -> &'static str {
        match self {
            Self::MaterializedViewDispatch(_) => "materialized_view_dispatch",
            Self::MaterializedViewStore(_) => "materialized_view_store",
            Self::MaterializedViewCursorUnreadable { .. } => "materialized_view_cursor_unreadable",
            Self::MaterializedViewHistoryIncomplete { .. } => {
                "materialized_view_history_incomplete"
            }
            Self::TransparentPrevoutUnresolved { .. } => "transparent_prevout_unresolved",
            Self::CommitmentTreeCheckpointMissing { .. } => "commitment_tree_checkpoint_missing",
            Self::CommitmentTreeState { .. } => "commitment_tree_state",
            Self::TransactionIndexOverflow { .. } => "transaction_index_overflow",
            Self::InterruptedTransitionReplaced { .. } => "interrupted_transition_replaced",
            Self::InterruptedRollbackUnsupported { .. } => "interrupted_rollback_unsupported",
            Self::TransitionRecordMismatch { .. } => "transition_record_mismatch",
            Self::ViewWriteRefused { .. } => "view_write_refused",
            Self::ReplayStopped { .. } => "replay_stopped",
            Self::CanonicalStore(_) => "canonical_store",
            Self::BlockingTaskFailed { .. } => "blocking_task_failed",
        }
    }
}

/// Returns the bounded metric label for an optional error.
pub(crate) const fn error_class(error: Option<&MaterializerError>) -> &'static str {
    match error {
        None => "none",
        Some(error) => error.class(),
    }
}

/// Returns `ok` or `error` for a stage outcome metric label.
pub(crate) const fn outcome_status<T, E>(outcome: &Result<T, E>) -> &'static str {
    if outcome.is_ok() { "ok" } else { "error" }
}
