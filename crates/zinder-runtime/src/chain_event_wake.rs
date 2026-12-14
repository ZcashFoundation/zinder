//! Refreshes a reader as soon as the canonical writer announces a commit.
//!
//! A reader that follows the writer through a `RocksDB` secondary publishes a
//! new tip on its next refresh. A reader that also subscribes to
//! `IngestControl.VisibleChainEvents` learns of each commit when the writer
//! sends its event, which is usually well before its next catch-up tick.
//! [`ChainEventWake`] turns those events into an extra refresh, and the
//! catch-up tick stays the fallback for a reader without the subscription or
//! while it reconnects.

use tokio::sync::watch;

/// Wakes a reader's refresh loop when its `VisibleChainEvents` subscriber
/// receives a newer chain-event sequence.
///
/// The source carries the latest event sequence the subscriber received.
/// Events that arrive while the reader refreshes, or several in a burst,
/// wake it once, so a reader refreshes at most once per wake and never more
/// often than the writer commits. Once the source closes, the wake stays
/// pending forever, and the reader refreshes on its catch-up tick alone.
#[derive(Clone, Debug)]
pub struct ChainEventWake {
    event_sequences: Option<watch::Receiver<u64>>,
}

impl ChainEventWake {
    /// Returns a wake that never fires, for a reader without a chain-event
    /// subscription.
    #[must_use]
    pub const fn none() -> Self {
        Self {
            event_sequences: None,
        }
    }

    /// Returns a wake over the latest chain-event sequence a subscriber
    /// received. Only sequences sent after this call wake the reader, so
    /// build the wake before the task that sends them starts.
    #[must_use]
    pub fn from_event_sequences(mut event_sequences: watch::Receiver<u64>) -> Self {
        event_sequences.mark_unchanged();
        Self {
            event_sequences: Some(event_sequences),
        }
    }

    /// Resolves once the subscriber has received a sequence this wake has
    /// not yet resolved for, and marks it seen.
    ///
    /// Cancel-safe, so a refresh loop can poll it in `tokio::select!`. Never
    /// resolves for a wake without a source, or after its source closes.
    pub async fn announced(&mut self) {
        let Some(event_sequences) = self.event_sequences.as_mut() else {
            return std::future::pending().await;
        };
        if event_sequences.changed().await.is_err() {
            self.event_sequences = None;
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::watch;

    use super::ChainEventWake;

    /// How long a test waits before deciding a wake did not fire. The clock
    /// is paused, so the wait costs no wall time.
    const NO_WAKE_WAIT: Duration = Duration::from_secs(3600);

    async fn wakes_within(wake: &mut ChainEventWake, wait: Duration) -> bool {
        tokio::time::timeout(wait, wake.announced()).await.is_ok()
    }

    #[tokio::test(start_paused = true)]
    async fn a_newer_event_sequence_wakes_the_reader_once() {
        let (event_sequences, receiver) = watch::channel(0_u64);
        let mut wake = ChainEventWake::from_event_sequences(receiver);
        assert!(!wakes_within(&mut wake, NO_WAKE_WAIT).await);

        event_sequences.send_replace(1);
        assert!(wakes_within(&mut wake, Duration::from_millis(1)).await);
        assert!(!wakes_within(&mut wake, NO_WAKE_WAIT).await);
    }

    /// Several events received while the reader was refreshing wake it once.
    #[tokio::test(start_paused = true)]
    async fn a_burst_of_events_wakes_the_reader_once() {
        let (event_sequences, receiver) = watch::channel(0_u64);
        let mut wake = ChainEventWake::from_event_sequences(receiver);
        for event_sequence in 1..=5 {
            event_sequences.send_replace(event_sequence);
        }

        assert!(wakes_within(&mut wake, Duration::from_millis(1)).await);
        assert!(!wakes_within(&mut wake, NO_WAKE_WAIT).await);
    }

    /// A sequence the subscriber received before the wake existed does not
    /// wake the reader, because the reader's first publication already
    /// follows it.
    #[tokio::test(start_paused = true)]
    async fn a_sequence_received_before_the_wake_existed_does_not_wake_the_reader() {
        let (event_sequences, receiver) = watch::channel(0_u64);
        event_sequences.send_replace(7);
        let mut wake = ChainEventWake::from_event_sequences(receiver);

        assert!(!wakes_within(&mut wake, NO_WAKE_WAIT).await);
    }

    /// A closed source leaves the reader on its catch-up tick instead of
    /// waking it in a loop.
    #[tokio::test(start_paused = true)]
    async fn a_closed_source_never_wakes_the_reader_again() {
        let (event_sequences, receiver) = watch::channel(0_u64);
        let mut wake = ChainEventWake::from_event_sequences(receiver);
        drop(event_sequences);

        for _ in 0..3 {
            assert!(!wakes_within(&mut wake, NO_WAKE_WAIT).await);
        }
        assert!(wake.event_sequences.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_wake_without_a_source_never_fires() {
        let mut wake = ChainEventWake::none();

        assert!(!wakes_within(&mut wake, NO_WAKE_WAIT).await);
    }
}
