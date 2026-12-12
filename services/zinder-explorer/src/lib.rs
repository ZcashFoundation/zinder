//! Explorer-plane runtime serving block-explorer, dashboard, and analytics reads.
//!
//! `zinder-explorer` is the fourth Zinder deployable. It runs in a separate
//! process from `zinder-ingest` and `zinder-wallet-query`, reads the ingest-owned
//! materialized-view store in secondary mode, and serves the `ExplorerQuery` gRPC surface.
//!
//! See `docs/architecture/explorer-plane.md` for the product surface and
//! `docs/architecture/materialized-view-plane.md` for the materialized-view store this crate reads.

mod grpc;
pub mod runtime;

pub use grpc::{
    CanonicalCatchupFn, EXPLORER_QUERY_FIELD_LIMITS, ExplorerCanonicalSource,
    ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings, SharedCanonicalReaderSlot,
    describe_request_metrics,
};
