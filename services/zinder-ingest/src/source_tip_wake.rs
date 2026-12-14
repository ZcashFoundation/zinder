//! Wakes the canonical follower as soon as the node announces a new tip.
//!
//! The follower finds a new block by polling the node's tip every
//! `ingest.follow.poll_interval_ms`. When the node's indexer endpoint is
//! configured, [`spawn_source_tip_subscription`] also subscribes to the
//! node's `ChainTipChange` stream and turns every notification into a
//! [`SourceTipWake`] announcement, which ends the follower's wait at the tip
//! at once. The notification only starts the next tip observation: the
//! follower still reads the tip and the block from the node as it does on a
//! poll, so a wrong or late notification can cost one extra observation and
//! nothing else. While the stream is down the poll interval stays the only
//! trigger, and the subscription is retried with a growing backoff.

use std::{sync::Arc, time::Duration};

use tokio::{sync::Notify, task::JoinHandle};
use tokio_stream::StreamExt as _;
use tokio_util::sync::CancellationToken;
use zinder_source::{SourceError, ZebraIndexerChainTipSource};

/// Shortest wait before the follower subscribes again after the tip stream
/// failed or ended.
pub const SOURCE_TIP_RESUBSCRIBE_MIN_BACKOFF: Duration = Duration::from_secs(1);

/// Longest wait between two subscription attempts.
pub const SOURCE_TIP_RESUBSCRIBE_MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Ends a canonical follower's wait at the tip when the node announces a new
/// tip.
///
/// An announcement made while the follower is not waiting is kept, at most
/// one, so the next wait ends at once and the follower observes the tip it
/// may have missed. Clones share one signal.
#[derive(Clone, Debug, Default)]
pub struct SourceTipWake {
    announced: Arc<Notify>,
}

impl SourceTipWake {
    /// Creates a wake that no announcement has reached yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Ends the follower's current or next wait at the tip.
    pub fn announce(&self) {
        self.announced.notify_one();
    }

    /// Resolves once an announcement arrives, or at once if one arrived
    /// since the last time this resolved. Cancel-safe.
    pub async fn announced(&self) {
        self.announced.notified().await;
    }
}

/// Resolves on the next announcement of `wake`, and never without one.
pub(crate) async fn source_tip_announced(wake: Option<&SourceTipWake>) {
    match wake {
        Some(wake) => wake.announced().await,
        None => std::future::pending().await,
    }
}

/// Backoff between subscription attempts to the node's tip stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceTipResubscribeBackoff {
    /// Wait after the first failure.
    pub min: Duration,
    /// Longest wait, reached by doubling after each further failure.
    pub max: Duration,
}

impl Default for SourceTipResubscribeBackoff {
    fn default() -> Self {
        Self {
            min: SOURCE_TIP_RESUBSCRIBE_MIN_BACKOFF,
            max: SOURCE_TIP_RESUBSCRIBE_MAX_BACKOFF,
        }
    }
}

/// Subscribes to the node's `ChainTipChange` stream until `cancel` fires and
/// announces every notification on `wake`.
///
/// A stream that fails or ends is subscribed again after `backoff`, which
/// doubles after each attempt that delivers no notification and resets once
/// one does. Each notification announces the wake, also the first one a new
/// subscription sends, so a tip that changed while the stream was down is
/// observed at once.
#[must_use]
pub fn spawn_source_tip_subscription(
    source: ZebraIndexerChainTipSource,
    wake: SourceTipWake,
    backoff: SourceTipResubscribeBackoff,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut next_backoff = backoff.min;
        let mut reported_unavailable = false;
        loop {
            let subscription = tokio::select! {
                () = cancel.cancelled() => return,
                subscription = source.subscribe() => subscription,
            };
            let delivered = match subscription {
                Ok(mut notifications) => {
                    let mut delivered = false;
                    let ended = loop {
                        let notification = tokio::select! {
                            () = cancel.cancelled() => return,
                            notification = notifications.next() => notification,
                        };
                        match notification {
                            Some(Ok(_)) => {
                                if !delivered {
                                    log_source_tip_stream_delivering(reported_unavailable);
                                    reported_unavailable = false;
                                }
                                delivered = true;
                                wake.announce();
                            }
                            Some(Err(error)) => break Some(error),
                            None => break None,
                        }
                    };
                    report_source_tip_stream_ended(ended.as_ref(), &mut reported_unavailable);
                    delivered
                }
                Err(error) => {
                    report_source_tip_stream_ended(Some(&error), &mut reported_unavailable);
                    false
                }
            };
            if delivered {
                next_backoff = backoff.min;
            }
            tokio::select! {
                () = cancel.cancelled() => return,
                () = tokio::time::sleep(next_backoff) => {}
            }
            if !delivered {
                next_backoff = next_backoff.saturating_mul(2).min(backoff.max);
            }
        }
    })
}

fn log_source_tip_stream_delivering(recovered: bool) {
    if recovered {
        tracing::info!(
            target: "zinder::ingest",
            event = "source_tip_stream_recovered",
            "the node's chain-tip stream delivers again; new tips wake the canonical follower"
        );
    } else {
        tracing::debug!(
            target: "zinder::ingest",
            event = "source_tip_stream_delivering",
            "the node's chain-tip stream wakes the canonical follower"
        );
    }
}

/// Logs the first failure after a delivering stream at `warn`, and later
/// ones at `debug`, so a node without the stream logs one warning.
fn report_source_tip_stream_ended(error: Option<&SourceError>, reported_unavailable: &mut bool) {
    let reason = error.map_or_else(|| "the stream ended".to_owned(), ToString::to_string);
    if *reported_unavailable {
        tracing::debug!(
            target: "zinder::ingest",
            event = "source_tip_stream_unavailable",
            reason = %reason,
            "the node's chain-tip stream is still unavailable; the follow poll finds new tips"
        );
    } else {
        tracing::warn!(
            target: "zinder::ingest",
            event = "source_tip_stream_unavailable",
            reason = %reason,
            "the node's chain-tip stream is unavailable; the follow poll finds new tips until it returns"
        );
        *reported_unavailable = true;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{SourceTipWake, source_tip_announced};

    #[tokio::test(start_paused = true)]
    async fn an_announcement_made_before_the_wait_ends_the_next_wait() {
        let wake = SourceTipWake::new();
        wake.announce();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), wake.announced())
                .await
                .is_ok()
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(3600), wake.announced())
                .await
                .is_err(),
            "one announcement ends one wait"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn announcements_while_nobody_waits_end_only_one_wait() {
        let wake = SourceTipWake::new();
        wake.announce();
        wake.announce();
        wake.clone().announce();
        wake.announced().await;
        assert!(
            tokio::time::timeout(Duration::from_secs(3600), wake.announced())
                .await
                .is_err()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_follower_without_a_wake_waits_for_its_poll() {
        assert!(
            tokio::time::timeout(Duration::from_secs(3600), source_tip_announced(None))
                .await
                .is_err()
        );
    }
}
