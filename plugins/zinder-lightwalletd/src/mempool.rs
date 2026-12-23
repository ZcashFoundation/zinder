//! Mempool surfaces consumed by the lightwalletd compatibility binary.
//!
//! Owns the trait boundary that the gRPC adapter sees ([`MempoolSurface`],
//! [`TipChangeWatcher`]) plus the production wirings backed by the writer's
//! private `IngestControl` gRPC endpoint.

mod exclusions;
mod in_process;
mod ingest_control;
mod postgres;
mod surface;

pub(crate) use exclusions::MAX_EXCLUDED_TXID_SUFFIXES_PER_REQUEST;
pub use exclusions::{MempoolExclusions, MempoolExclusionsError};
pub use in_process::{InProcessMempoolBackend, InProcessMempoolSurface};
pub(crate) use ingest_control::spawn_ingest_control_tip_change_feed;
#[cfg(test)]
pub(crate) use ingest_control::tests::announced_chain_event_wake;
pub use ingest_control::{
    IngestControlMempoolSurface, WatchTipChangeWatcher, spawn_ingest_control_tip_change_publisher,
};
pub(crate) use postgres::PostgresMempoolSurface;
pub use surface::{
    MempoolEventEnvelopeStream, MempoolSnapshotPage, MempoolSurface, MempoolSurfaceError,
    MempoolTransactionLookup, SharedMempoolSurface, SharedTipChangeWatcher, TipChangeWatcher,
    TipChangeWatcherError,
};
