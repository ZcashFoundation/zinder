//! Resolved ingest configuration types shared by the canonical writer and
//! its historical-work gate.
//!
//! [`IngestRuntimeConfig`] is the seam between `services/zinder-ingest/src/config.rs`'s
//! TOML schema and the runtime; [`HistoricalWorkGate`] is the process-local
//! admission gate that decides when ingest's tree-state passes may run.

use std::{num::NonZeroU64, path::PathBuf, time::Duration};

use tokio_util::sync::CancellationToken;
use zinder_core::BlockHeight;
use zinder_runtime::{ComposedReadiness, IngestPhase};
use zinder_source::{MempoolSourceAdmissionLimits, NodeTarget};

use crate::{CanonicalPipelineLimits, NodeSourceKind, RawBlobPolicy};

const BACKGROUND_WORK_PHASE_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Default lag threshold (in blocks) below which the canonical follower
/// reports `Ready`.
pub const DEFAULT_TIP_FOLLOW_LAG_THRESHOLD_BLOCKS: u64 = 1;

/// Process-local admission gate for ingest's rebuildable historical work.
///
/// Canonical construction and catch-up own the storage budget. Tree-state
/// passes take a batch only while the writer follows the tip. Keeping this
/// state out of readiness avoids exposing an internal scheduler concern as
/// part of the service's public health contract.
#[derive(Clone, Debug)]
pub struct HistoricalWorkGate {
    readiness: ComposedReadiness,
}

impl HistoricalWorkGate {
    /// Creates a gate tied to the writer's own phase.
    #[must_use]
    pub fn new(readiness: ComposedReadiness) -> Self {
        metrics::gauge!("zinder_ingest_historical_work_gate_open").set(0.0);
        Self { readiness }
    }

    /// Returns the writer's readiness composition, which carries its phase.
    #[must_use]
    pub fn readiness(&self) -> ComposedReadiness {
        self.readiness.clone()
    }

    /// Returns whether historical work currently owns any storage budget.
    #[must_use]
    pub fn is_open(&self) -> bool {
        self.readiness.runtime_readiness().phase() == Some(IngestPhase::FollowingTip)
    }

    pub(crate) fn record_open_metric(&self) -> bool {
        let open = self.is_open();
        metrics::gauge!("zinder_ingest_historical_work_gate_open").set(if open {
            1.0
        } else {
            0.0
        });
        open
    }
}

/// Resolved configuration parsed from `services/zinder-ingest/src/config.rs`'s
/// TOML schema.
#[derive(Clone, Debug)]
pub struct IngestRuntimeConfig {
    /// Resolved upstream node endpoint, position 0 of the ordered node list.
    pub node: NodeTarget,
    /// Resolved `[node_fallbacks.N]` endpoints, positions 1 and up in order.
    /// The canonical follower switches to one when the active endpoint fails.
    pub node_fallbacks: Vec<NodeTarget>,
    /// Upstream node source adapter selector.
    pub node_source: NodeSourceKind,
    /// Local canonical store path.
    pub storage_path: PathBuf,
    /// Bounded `RocksDB` resource budget for the canonical store.
    pub canonical_rocksdb_budget: zinder_store::RocksDbResourceBudget,
    /// Selected canonical storage engine (`rocksdb` or `postgres`).
    pub storage_engine: zinder_runtime::StorageEngine,
    /// Resolved writer-role PostgreSQL connection settings when `storage_engine == Postgres`.
    pub postgres_writer: Option<zinder_runtime::ResolvedPostgresPoolSettings>,
    /// Resolved external settled-segment store settings when `storage_engine == Postgres`.
    pub segment_store: Option<zinder_runtime::ResolvedSegmentStoreSettings>,
    /// Optional raw-byte blob write policy for canonical ingest.
    pub raw_blob_policy: RawBlobPolicy,
    /// Whether the canonical store keeps consensus headers and history-proof
    /// rows (`storage.light_client_proofs`).
    pub light_client_proofs: bool,
    /// Number of near-tip blocks the canonical store keeps replaceable by a
    /// reorg.
    pub reorg_window_blocks: u32,
    /// Phase-classifier knobs (`[ingest.phase_classification]`).
    pub phase_classification: PhaseClassificationConfig,
    /// Source-fetch and block-preparation knobs (`[ingest.construction]`).
    pub construction: CanonicalConstructionSettings,
    /// Live mempool admission and durable reconciliation limits (`[ingest.mempool]`).
    pub mempool: MempoolIngestSettings,
    /// Serial-loop knobs (`[ingest.follow]`).
    pub follow: CanonicalFollowSettings,
    /// One-shot or disposable-store `run_overrides` (`[ingest.run_overrides]`).
    pub run_overrides: CanonicalRunOverrides,
}

impl IngestRuntimeConfig {
    /// Longest `request_timeout_secs` of any endpoint in the ordered node
    /// list.
    ///
    /// The canonical writer bounds each node call by it. Every endpoint's
    /// own client still times out its requests after that endpoint's own
    /// timeout, so a call to a fallback with a longer timeout than `[node]`
    /// is not cut short after a switch.
    #[must_use]
    pub fn longest_node_request_timeout(&self) -> Duration {
        self.node_fallbacks
            .iter()
            .map(|fallback| fallback.request_timeout)
            .fold(self.node.request_timeout, Duration::max)
    }
}

/// Resolved `[ingest.mempool]` resource limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MempoolIngestSettings {
    /// Bounds the number and cumulative raw bytes of transactions admitted from
    /// either upstream mempool source.
    pub source_admission_limits: MempoolSourceAdmissionLimits,
    /// Target raw transaction bytes for one durable reconciliation write; a
    /// single protocol-valid transaction may exceed it as a singleton.
    pub reconciliation_batch_target_raw_transaction_bytes: NonZeroU64,
}

/// Resolved `[ingest.phase_classification]` configuration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PhaseClassificationConfig {
    /// Gap at which `zinder-ingest probe` reports `BulkCatchup` instead of
    /// `FollowingTip`. Defaults to `reorg_window_blocks`.
    pub catchup_threshold_blocks: u32,
}

/// Resolved `[ingest.construction]` configuration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CanonicalConstructionSettings {
    /// Shared source-fetch and block-preparation limits.
    pub pipeline_limits: CanonicalPipelineLimits,
}

/// Resolved `[ingest.follow]` configuration.
#[derive(Clone, Copy, Debug)]
pub struct CanonicalFollowSettings {
    /// Maximum delay between tip observations when no chain-tip
    /// notification stream is available.
    pub poll_interval: Duration,
    /// Threshold below which the loop reports `cause=ready` instead of
    /// `cause=syncing` while in [`IngestPhase::FollowingTip`].
    pub lag_threshold_blocks: u64,
    /// Maximum bytes of prepared blocks one replacement may hold before its
    /// atomic commit.
    pub max_replacement_bytes: std::num::NonZeroU64,
}

/// Resolved `[ingest.run_overrides]` configuration.
///
/// Optional knobs that scope or bound a single ingest run. Operators
/// rarely set these; they exist for bounded runs and the historical
/// wallet-serving bootstrap.
#[derive(Clone, Debug, Default)]
pub struct CanonicalRunOverrides {
    /// Stop committing after reaching this height. `None` means run
    /// indefinitely.
    pub target_height: Option<BlockHeight>,
    /// Construct an empty store from the upstream node's checkpoint at this
    /// height when set.
    pub checkpoint_height: Option<BlockHeight>,
}

/// Waits until canonical ingest releases the storage budget to rebuildable
/// historical work.
///
/// Returns `true` when cancellation wins and the caller should exit.
pub(crate) async fn wait_until_historical_work_or_cancelled(
    gate: &HistoricalWorkGate,
    cancel: &CancellationToken,
) -> bool {
    wait_for_work_or_cancelled(|| gate.record_open_metric(), cancel).await
}

/// Waits until `has_work` holds, checking cancellation first.
///
/// Returns `true` when cancellation wins, even if work is ready, so a loop
/// that always finds work still stops.
pub(crate) async fn wait_for_work_or_cancelled(
    has_work: impl Fn() -> bool + Send,
    cancel: &CancellationToken,
) -> bool {
    loop {
        if cancel.is_cancelled() {
            return true;
        }
        if has_work() {
            return false;
        }
        if sleep_or_cancel(BACKGROUND_WORK_PHASE_POLL_INTERVAL, cancel).await {
            return true;
        }
    }
}

/// Sleeps for `duration` unless cancellation arrives first.
///
/// Returns `true` when the caller was cancelled and should stop.
pub(crate) async fn sleep_or_cancel(duration: Duration, cancel: &CancellationToken) -> bool {
    tokio::select! {
        () = cancel.cancelled() => true,
        () = tokio::time::sleep(duration) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn composed_in_phase(phase: IngestPhase) -> ComposedReadiness {
        let composed = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
        composed.update_admission(|admission| admission.phase = Some(phase));
        composed
    }

    #[tokio::test]
    async fn historical_work_waits_for_the_writer_to_follow_the_tip() {
        let readiness = composed_in_phase(IngestPhase::BulkCatchup);
        let gate = HistoricalWorkGate::new(readiness.clone());
        let cancel = CancellationToken::new();
        let waiter_gate = gate.clone();
        let waiter_cancel = cancel.clone();
        let waiter = tokio::spawn(async move {
            wait_until_historical_work_or_cancelled(&waiter_gate, &waiter_cancel).await
        });

        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        assert!(!gate.is_open());

        readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
        let outcome = tokio::time::timeout(Duration::from_secs(2), waiter).await;
        assert!(matches!(outcome, Ok(Ok(false))));
        assert!(gate.is_open());
    }

    #[tokio::test]
    async fn background_work_gate_exits_when_cancelled_before_tip_follow() {
        let gate = HistoricalWorkGate::new(composed_in_phase(IngestPhase::BulkCatchup));
        let cancel = CancellationToken::new();
        cancel.cancel();

        assert!(wait_until_historical_work_or_cancelled(&gate, &cancel).await);
    }

    #[tokio::test]
    async fn background_work_gate_exits_when_cancelled_while_following_the_tip() {
        let gate = HistoricalWorkGate::new(composed_in_phase(IngestPhase::FollowingTip));
        let cancel = CancellationToken::new();
        assert!(!wait_until_historical_work_or_cancelled(&gate, &cancel).await);

        cancel.cancel();
        assert!(wait_until_historical_work_or_cancelled(&gate, &cancel).await);
    }
}
