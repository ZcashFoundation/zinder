//! gRPC adapters served by the explorer plane.

mod adapter;
mod block_activity;
mod block_paid_fees;
mod block_production;
mod block_transactions;
mod block_view;
mod canonical_read;
mod chain_epoch;
mod chain_reorg_history;
mod chain_view_stamp;
mod commitment_root_search;
mod conventional_fee_distribution;
mod displaced_blocks;
mod error;
#[cfg(test)]
mod fee_parity_tests;
mod fee_summary;
mod freshness;
mod mempool;
mod mempool_event_counts;
mod migration;
mod network_upgrade_activations;
mod network_upgrade_status;
mod overview_snapshot;
mod post_quantum_parts;
mod recent_transactions;
mod request_limits;
mod search;
mod transaction_component_summary;
mod transaction_detail;
mod transaction_history;
mod transparent_address_activity;
mod transparent_address_deltas;
mod transparent_address_ranking;
mod transparent_input;
mod value_pool_balance_history;
mod value_pool_flow;
mod value_pool_summary;
mod wallet_capabilities;

pub use adapter::{ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings, describe_request_metrics};
pub use canonical_read::{CanonicalCatchupFn, ExplorerCanonicalSource, SharedCanonicalReaderSlot};
pub(crate) use chain_view_stamp::PostgresWriterFreshnessSlot;
pub use request_limits::EXPLORER_QUERY_FIELD_LIMITS;

/// Clamps a caller-requested page size to a default and a hard cap.
///
/// `requested == 0` selects `default`; any other value is bounded by `cap`.
pub(crate) const fn clamp_max_entries(requested: u32, default: u32, cap: u32) -> u32 {
    let target = if requested == 0 { default } else { requested };
    if target > cap { cap } else { target }
}
