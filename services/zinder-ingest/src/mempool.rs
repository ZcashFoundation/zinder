//! Mempool concerns owned by `zinder-ingest`.
//!
//! Groups the in-memory live index and hydration of source observations
//! into canonical [`zinder_core::MempoolEntry`] records.

mod entry;
mod index;
mod live_owner;
mod ready_gate;
mod staged_removals;

pub(crate) use entry::record_mempool_hydration_failure;
pub use entry::{MempoolEntryBuildError, build_mempool_entry};
pub(crate) use index::MempoolIndexPreflight;
pub use index::{MempoolApplyOutcome, MempoolIndex, MempoolSnapshotPage};
#[cfg(test)]
pub(crate) use live_owner::MAX_PINNED_SNAPSHOT_WALKS;
pub use live_owner::{
    DEFAULT_RECONCILIATION_BATCH_TARGET_RAW_TRANSACTION_BYTES, LiveMempoolOwner,
    LiveMempoolSnapshotPage, MempoolRetentionSettings, run_live_mempool_owner,
    run_mempool_retention,
};
pub use ready_gate::{
    MempoolReadyGate, MempoolReadySignal, ObservedNodeEndpoint, mempool_ready_channel,
};
#[cfg(test)]
pub(crate) use staged_removals::MAX_STAGED_MEMPOOL_REMOVALS;
pub(crate) use staged_removals::StagedMempoolRemovals;
