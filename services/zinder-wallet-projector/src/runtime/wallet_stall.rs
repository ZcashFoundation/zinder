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

/// Longest time between two retries of one stall. After a longer gap, such as a
/// writer that stopped answering, the retries that follow start a new stall.
const RETRY_GAP_LIMIT: Duration = Duration::from_secs(30);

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
/// [`Self::outlasts_limit`], so time the writer spends busy or silent does not
/// lead to a reopen.
#[derive(Debug)]
pub(super) struct WalletStall {
    wallet_height: u32,
    started_at: Option<Instant>,
    retried_at: Option<Instant>,
    reopened_at: Option<Instant>,
    reopen_interval: Duration,
}

impl WalletStall {
    /// Starts over for a wallet that reached `wallet_height`.
    pub(super) const fn at(wallet_height: u32) -> Self {
        Self {
            wallet_height,
            started_at: None,
            retried_at: None,
            reopened_at: None,
            reopen_interval: WALLET_STALL_LIMIT,
        }
    }

    /// Records one more retry behind the writer and returns whether the
    /// secondary is due to be opened again.
    pub(super) fn outlasts_limit(&mut self) -> bool {
        let now = Instant::now();
        let continues = self
            .retried_at
            .replace(now)
            .is_some_and(|retried_at| now.duration_since(retried_at) <= RETRY_GAP_LIMIT);
        let started_at = self.started_at.filter(|_| continues).unwrap_or(now);
        self.started_at = Some(started_at);
        let waiting_since = self
            .reopened_at
            .map_or(started_at, |reopened_at| reopened_at.max(started_at));
        now.duration_since(waiting_since) >= self.reopen_interval
    }

    /// Opens the canonical secondary again and doubles the wait before the
    /// next reopen.
    ///
    /// The fresh handle must continue the previous fence. The writer attests
    /// it like any other secondary on the next convergence round, before the
    /// wallet applies anything from it. The current handle may be healthy, so a
    /// failed reopen keeps it. The caller must catch up before it reads.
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
        if let Err(error) = reopened {
            tracing::warn!(
                target: "zinder::projector",
                event = "stalled_secondary_reopen_failed",
                path = path.as_str(),
                error = %zinder_runtime::ErrorChain(&error),
                "could not open the canonical secondary again; keeping the current one"
            );
        }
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
        assert_eq!(retry_until_due(&mut stall).await, WALLET_STALL_LIMIT);

        stall.reopened_at = Some(Instant::now());
        stall.reopen_interval = MAX_REOPEN_INTERVAL;
        assert_eq!(retry_until_due(&mut stall).await, MAX_REOPEN_INTERVAL);
    }

    #[tokio::test(start_paused = true)]
    async fn a_gap_between_retries_starts_a_new_stall() {
        let mut stall = WalletStall::at(7);
        assert!(!stall.outlasts_limit());
        tokio::time::advance(WALLET_STALL_LIMIT * 5).await;
        assert_eq!(retry_until_due(&mut stall).await, WALLET_STALL_LIMIT);

        stall.reopened_at = Some(Instant::now());
        tokio::time::advance(WALLET_STALL_LIMIT * 5).await;
        assert_eq!(retry_until_due(&mut stall).await, WALLET_STALL_LIMIT);
    }

    /// Retries every second and returns how long the reopen took to fall due.
    async fn retry_until_due(stall: &mut WalletStall) -> Duration {
        let started_at = Instant::now();
        while !stall.outlasts_limit() {
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        started_at.elapsed()
    }
}
