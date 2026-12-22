//! Recovery of a follower whose wallet stops advancing behind the writer.
//!
//! The follow loop retries every way a wallet can trail the writer: a
//! canonical secondary that has not caught up, a retained-event page that
//! does not cover the secondary, and a transition that has to be planned
//! again. A retry cannot clear a fault held by the secondary's own handle,
//! such as a reader that keeps tailing a write-ahead log the writer no longer
//! appends to. [`WalletStall`] times those retries as one condition and opens
//! the secondary again once it outlasts its limit.

use std::time::Duration;

use tokio::time::Instant;

use super::{CanonicalSecondarySlot, ProjectorError};

/// Longest the wallet may stay behind a writer that answers before the
/// projector opens its canonical secondary again, about two default
/// convergence timeouts.
pub(super) const WALLET_STALL_LIMIT: Duration = Duration::from_mins(1);

/// Ceiling for the wait between reopens, which doubles after each reopen that
/// did not let the wallet advance.
const MAX_REOPEN_INTERVAL: Duration = Duration::from_mins(16);

/// Counter of canonical secondaries opened again for a stalled wallet.
const STALLED_SECONDARY_REOPENS_METRIC: &str =
    "zinder_wallet_projector_stalled_secondary_reopens_total";

/// The retry path a stalled follow loop was on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum StalledPath {
    /// The secondary did not reveal the events the writer attests.
    Converge,
    /// The writer's retained-event page did not cover the secondary.
    EventPage,
    /// A recovered transition had to be planned again.
    Apply,
}

impl StalledPath {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Converge => "converge",
            Self::EventPage => "event_page",
            Self::Apply => "apply",
        }
    }
}

/// How long the wallet has stayed at one height behind the writer.
///
/// Only a retry that follows an answer from the writer may call
/// [`Self::outlasts_limit`], so a writer that is busy or does not answer
/// never leads to a reopen.
#[derive(Debug)]
pub(super) struct WalletStall {
    wallet_height: u32,
    started_at: Option<Instant>,
    reopened_at: Option<Instant>,
    reopen_interval: Duration,
}

impl WalletStall {
    /// Starts over for a wallet that reached `wallet_height`.
    pub(super) const fn at(wallet_height: u32) -> Self {
        Self {
            wallet_height,
            started_at: None,
            reopened_at: None,
            reopen_interval: WALLET_STALL_LIMIT,
        }
    }

    /// Records one more retry behind the writer and returns whether the
    /// secondary is due to be opened again.
    pub(super) fn outlasts_limit(&mut self) -> bool {
        let now = Instant::now();
        let started_at = *self.started_at.get_or_insert(now);
        now.duration_since(self.reopened_at.unwrap_or(started_at)) >= self.reopen_interval
    }

    /// Opens the canonical secondary again and doubles the wait before the
    /// next reopen.
    ///
    /// The fresh handle must continue the previous fence. The writer attests
    /// it like any other secondary on the next convergence round, before the
    /// wallet applies anything from it. A failed reopen ends following.
    pub(super) async fn reopen_secondary(
        &mut self,
        canonical: &mut CanonicalSecondarySlot,
        path: StalledPath,
        target_height: u32,
    ) -> Result<(), ProjectorError> {
        tracing::warn!(
            target: "zinder::projector",
            event = "wallet_projection_stalled",
            path = path.as_str(),
            wallet_height = self.wallet_height,
            secondary_height = canonical.get()?.event_fence().visible_tip().height.value(),
            target_height,
            stalled_seconds = self.started_at.map_or(0, |started_at| started_at.elapsed().as_secs()),
            "the wallet has not advanced while the writer is ahead; opening the canonical secondary again"
        );
        metrics::counter!(STALLED_SECONDARY_REOPENS_METRIC, "path" => path.as_str()).increment(1);
        let mut secondary = canonical.take()?;
        let (secondary, reopened) = tokio::task::spawn_blocking(move || {
            let reopened = secondary.reopen_after_stalled_catch_up();
            (secondary, reopened)
        })
        .await?;
        canonical.restore(secondary);
        reopened?;
        self.reopen_interval = self
            .reopen_interval
            .saturating_mul(2)
            .min(MAX_REOPEN_INTERVAL);
        self.reopened_at = Some(Instant::now());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_REOPEN_INTERVAL, WALLET_STALL_LIMIT, WalletStall};
    use std::time::Duration;
    use tokio::time::Instant;

    #[tokio::test(start_paused = true)]
    async fn a_persistent_stall_spaces_out_its_reopens() {
        let mut stall = WalletStall::at(7);
        assert!(!stall.outlasts_limit());
        tokio::time::advance(WALLET_STALL_LIMIT.saturating_sub(Duration::from_millis(1))).await;
        assert!(!stall.outlasts_limit());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(stall.outlasts_limit());

        stall.reopened_at = Some(Instant::now());
        stall.reopen_interval = MAX_REOPEN_INTERVAL;
        tokio::time::advance(MAX_REOPEN_INTERVAL.saturating_sub(Duration::from_millis(1))).await;
        assert!(!stall.outlasts_limit());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(stall.outlasts_limit());
    }
}
