//! Delays between a writer commit and each stage that makes it visible.
//!
//! A new tip passes from the node to the writer, from the writer's commit to
//! the `IngestControl.VisibleChainEvents` stream, to the wallet projector,
//! and to the readers that publish it. Each runtime records the stage it owns
//! in `zinder_chain_tip_visibility_delay_seconds{stage}`.
//!
//! The writer stamps each chain epoch with its wall-clock creation time just
//! before the commit that makes the epoch visible. Every stage after the
//! commit measures from that stamp, so the stages are cumulative and the
//! difference between two of them is the time spent between them. They compare wall clocks, so roles on
//! different hosts need synchronized clocks, and a stage that reads an
//! earlier time than the stamp records zero.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use zinder_core::{ChainEpochId, UnixTimestampMillis};

/// Histogram of the delay one stage added to making a new tip visible.
pub(crate) const CHAIN_TIP_VISIBILITY_DELAY_METRIC: &str =
    "zinder_chain_tip_visibility_delay_seconds";

/// A stage that a committed tip passes through before wallets can read it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChainTipVisibilityStage {
    /// The writer, from the start of the node poll that found the new tip
    /// to the durable commit that made it visible.
    WriterCommit,
    /// The writer's `VisibleChainEvents` stream, from the commit to sending
    /// the commit's event to one subscriber.
    EventSent,
    /// A `VisibleChainEvents` subscriber, from the commit to receiving the
    /// commit's event.
    EventReceived,
    /// The wallet projector, from the commit to applying it to the wallet
    /// store.
    ProjectorApplied,
    /// A reader, from the commit to publishing a view that serves it.
    ReaderPublished,
}

impl ChainTipVisibilityStage {
    /// Value of the `stage` label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WriterCommit => "writer_commit",
            Self::EventSent => "event_sent",
            Self::EventReceived => "event_received",
            Self::ProjectorApplied => "projector_applied",
            Self::ReaderPublished => "reader_published",
        }
    }

    /// Records that one tip spent `delay` in this stage.
    pub fn record(self, delay: Duration) {
        metrics::histogram!(CHAIN_TIP_VISIBILITY_DELAY_METRIC, "stage" => self.as_str())
            .record(delay);
    }

    /// Starts observing this stage for commits made from now on.
    #[must_use]
    pub fn observe_from_now(self) -> ChainTipVisibilityObserver {
        ChainTipVisibilityObserver {
            stage: self,
            since: UnixTimestampMillis::now(),
            next_epoch: AtomicU64::new(0),
        }
    }
}

/// Records the delay from a writer commit to one stage, once per chain epoch,
/// for commits made after the observer started.
///
/// A stage that starts, or reconnects, behind the writer first catches up on
/// commits made before it started. Those delays measure the stage's start,
/// not how quickly it follows the writer, so the observer skips them. A stage
/// that observes an epoch again, such as a reader republishing the same
/// epoch, records nothing, because the tip was already visible.
#[derive(Debug)]
pub struct ChainTipVisibilityObserver {
    stage: ChainTipVisibilityStage,
    since: UnixTimestampMillis,
    /// One more than the highest epoch ID observed, or zero before the first.
    next_epoch: AtomicU64,
}

impl ChainTipVisibilityObserver {
    /// Records the delay from `committed_at`, the creation time of chain
    /// epoch `epoch_id` that the stage now observes, to now.
    ///
    /// Records nothing for an epoch at or below one already observed.
    pub fn observe_commit(&self, epoch_id: ChainEpochId, committed_at: UnixTimestampMillis) {
        let next_epoch = epoch_id.value().saturating_add(1);
        if self.next_epoch.fetch_max(next_epoch, Ordering::Relaxed) >= next_epoch {
            return;
        }
        if committed_at.value() < self.since.value() {
            return;
        }
        let delay_millis = UnixTimestampMillis::now()
            .value()
            .saturating_sub(committed_at.value());
        self.stage.record(Duration::from_millis(delay_millis));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rendered_count(rendered: &str, stage: &str) -> Option<f64> {
        let series = format!("{CHAIN_TIP_VISIBILITY_DELAY_METRIC}_count{{stage=\"{stage}\"}} ");
        rendered
            .lines()
            .find_map(|line| line.strip_prefix(series.as_str())?.parse::<f64>().ok())
    }

    #[test]
    fn observer_records_each_new_epoch_committed_after_it_started()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new()
            .set_buckets(&[0.1, 1.0])?
            .build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);

        let observer = ChainTipVisibilityStage::ReaderPublished.observe_from_now();
        let before_start = UnixTimestampMillis::new(observer.since.value().saturating_sub(1));
        observer.observe_commit(ChainEpochId::new(1), before_start);
        assert_eq!(rendered_count(&handle.render(), "reader_published"), None);

        let committed_at = UnixTimestampMillis::now();
        observer.observe_commit(ChainEpochId::new(2), committed_at);
        assert_eq!(
            rendered_count(&handle.render(), "reader_published"),
            Some(1.0)
        );

        observer.observe_commit(ChainEpochId::new(2), committed_at);
        observer.observe_commit(ChainEpochId::new(1), committed_at);
        assert_eq!(
            rendered_count(&handle.render(), "reader_published"),
            Some(1.0),
            "an epoch at or below one already observed records nothing"
        );

        observer.observe_commit(ChainEpochId::new(3), UnixTimestampMillis::now());
        assert_eq!(
            rendered_count(&handle.render(), "reader_published"),
            Some(2.0)
        );
        Ok(())
    }
}
