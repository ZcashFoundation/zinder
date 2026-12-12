//! Replay limits and the admission gate that orders the materializer's work.
//!
//! [`MaterializedViewReplayConfig`] bounds one replay pass. [`ViewBackfillGate`]
//! admits view backfills only while the canonical writer follows the tip and
//! replay covers the visible tip, so readiness-critical replay never competes
//! with optional history.

use std::{
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use tokio_util::sync::CancellationToken;
use zinder_runtime::{ComposedReadiness, IngestPhase};

const BACKFILL_PHASE_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Programmatic limits for materialized-view replay.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MaterializedViewReplayConfig {
    /// Maximum block contexts hydrated and dispatched in one materialized-view replay
    /// write.
    ///
    /// Replay may resume from retained chain events after the writer has
    /// already committed them. Keeping replay memory bounded here prevents a
    /// large retained event from becoming one unbounded in-memory hydration.
    pub replay_batch_blocks: NonZeroU32,
    /// Optional explicit memory budget for materialized-view replay pressure decisions.
    ///
    /// When unset, the replay budget uses the runtime cgroup `memory.high` or
    /// `memory.max` value reported by the runtime memory-pressure sampler.
    pub memory_budget_bytes: Option<NonZeroU64>,
    /// Memory ratio at which materialized-view replay starts shrinking the effective
    /// replay batch size.
    pub memory_degrade_ratio: f64,
    /// Memory ratio at which materialized-view replay stops until pressure drops below
    /// [`Self::memory_resume_ratio`].
    pub memory_pause_ratio: f64,
    /// Memory ratio below which materialized-view replay resumes normal batch sizing.
    pub memory_resume_ratio: f64,
    /// Smallest effective replay batch while memory pressure is degraded.
    pub min_replay_batch_blocks: NonZeroU32,
}

impl MaterializedViewReplayConfig {
    /// Replay limits the materializer runs with.
    pub const DEFAULT: Self = Self {
        replay_batch_blocks: nonzero_u32(100),
        memory_budget_bytes: None,
        memory_degrade_ratio: 0.90,
        memory_pause_ratio: 0.99,
        memory_resume_ratio: 0.80,
        min_replay_batch_blocks: nonzero_u32(10),
    };
}

pub(crate) const fn nonzero_u32(candidate: u32) -> NonZeroU32 {
    match NonZeroU32::new(candidate) {
        Some(nonzero) => nonzero,
        None => NonZeroU32::MIN,
    }
}

/// Admission gate for view backfills inside the materializer.
///
/// The canonical writer's phase arrives through `readiness`, which the
/// materializer stamps with the phase `IngestControl.WriterStatus` reports.
/// Replay publishes whether it covers the visible tip.
#[derive(Clone, Debug)]
pub struct ViewBackfillGate {
    readiness: ComposedReadiness,
    materialized_views_caught_up: tokio::sync::watch::Sender<bool>,
}

impl ViewBackfillGate {
    /// Creates a closed gate tied to the observed writer phase.
    #[must_use]
    pub fn new(readiness: ComposedReadiness) -> Self {
        metrics::gauge!("zinder_materialized_view_backfill_gate_open").set(0.0);
        metrics::gauge!("zinder_materialized_view_replay_caught_up").set(0.0);
        Self {
            readiness,
            materialized_views_caught_up: tokio::sync::watch::Sender::new(false),
        }
    }

    /// Returns the readiness composition whose phase is the writer's observed phase.
    #[must_use]
    pub fn readiness(&self) -> ComposedReadiness {
        self.readiness.clone()
    }

    /// Publishes whether materialized-view replay has materialized the canonical tip.
    pub fn set_materialized_views_caught_up(&self, caught_up: bool) {
        let was_caught_up = self.materialized_views_caught_up.send_replace(caught_up);
        metrics::gauge!("zinder_materialized_view_replay_caught_up").set(if caught_up {
            1.0
        } else {
            0.0
        });
        self.record_open_metric();
        if was_caught_up == caught_up {
            return;
        }
        if caught_up {
            tracing::info!(
                target: "zinder::materializer",
                event = "materialized_view_replay_caught_up",
                "materialized-view replay reached the canonical tip; view backfills may run during tip follow"
            );
        } else {
            tracing::info!(
                target: "zinder::materializer",
                event = "materialized_view_replay_fell_behind",
                "materialized-view replay no longer covers the canonical tip; view backfills are deferred"
            );
        }
    }

    pub(crate) async fn wait_for_replay(&self) {
        let mut replay = self.materialized_views_caught_up.subscribe();
        let _ = replay.wait_for(|caught_up| *caught_up).await;
    }

    /// Returns whether view backfills may take a batch now.
    #[must_use]
    pub fn is_open(&self) -> bool {
        self.readiness.runtime_readiness().phase() == Some(IngestPhase::FollowingTip)
            && *self.materialized_views_caught_up.borrow()
    }

    pub(crate) fn record_open_metric(&self) -> bool {
        let open = self.is_open();
        metrics::gauge!("zinder_materialized_view_backfill_gate_open").set(if open {
            1.0
        } else {
            0.0
        });
        open
    }
}

/// Waits until the gate admits view backfills.
///
/// Returns `true` when cancellation wins and the caller should exit.
pub(crate) async fn wait_until_backfill_admitted_or_cancelled(
    gate: &ViewBackfillGate,
    cancel: &CancellationToken,
) -> bool {
    loop {
        if gate.record_open_metric() {
            return false;
        }
        if sleep_or_cancel(BACKFILL_PHASE_POLL_INTERVAL, cancel).await {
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
    async fn backfills_wait_for_replay_to_cover_the_tip() {
        let gate = ViewBackfillGate::new(composed_in_phase(IngestPhase::FollowingTip));
        let cancel = CancellationToken::new();
        let waiter_gate = gate.clone();
        let waiter_cancel = cancel.clone();
        let waiter = tokio::spawn(async move {
            wait_until_backfill_admitted_or_cancelled(&waiter_gate, &waiter_cancel).await
        });

        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        gate.set_materialized_views_caught_up(true);
        let outcome = tokio::time::timeout(Duration::from_secs(2), waiter).await;
        assert!(matches!(outcome, Ok(Ok(false))));
    }

    #[tokio::test]
    async fn backfills_wait_for_the_writer_to_follow_the_tip() {
        let readiness = composed_in_phase(IngestPhase::BulkCatchup);
        let gate = ViewBackfillGate::new(readiness.clone());
        gate.set_materialized_views_caught_up(true);
        let cancel = CancellationToken::new();
        let waiter_gate = gate.clone();
        let waiter_cancel = cancel.clone();
        let waiter = tokio::spawn(async move {
            wait_until_backfill_admitted_or_cancelled(&waiter_gate, &waiter_cancel).await
        });

        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
        let outcome = tokio::time::timeout(Duration::from_secs(2), waiter).await;
        assert!(matches!(outcome, Ok(Ok(false))));
    }

    #[tokio::test]
    async fn a_cancelled_wait_exits_before_the_gate_opens() {
        let gate = ViewBackfillGate::new(composed_in_phase(IngestPhase::BulkCatchup));
        let cancel = CancellationToken::new();
        cancel.cancel();

        assert!(wait_until_backfill_admitted_or_cancelled(&gate, &cancel).await);
    }
}
