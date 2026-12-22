//! The single repeat of a read whose captured chain epoch another tip
//! replaced.
//!
//! lightwalletd clients cannot pin an epoch, so when a reorg replaces the
//! epoch a call captured, the call may answer from the newer one. The repeat
//! runs the whole read again from a fresh capture, never the rest of the
//! failed one, so an answer always describes one epoch.

use std::{future::Future, sync::Arc};

use tokio::time::{Instant, timeout_at};
use tonic::Status;
use zinder_core::ChainEpochId;
use zinder_query::{QueryError, status_from_query_error};

use crate::{block_methods::CompactBlockReads, tip_wait::TipWait};

const RECAPTURES_COUNTER: &str = "zinder_lightwalletd_served_tip_recaptures_total";

/// Source of a status whose read lost its captured epoch. It stays inside the
/// process, because a gRPC reply carries no source.
#[derive(Debug, thiserror::Error)]
#[error("another tip replaced captured chain epoch {}", .0.value())]
struct EpochReplaced(ChainEpochId);

/// Adds to `status` the epoch `error` reports as replaced, if it reports one,
/// so [`TipWait::recapture_once`] can repeat the read.
pub(crate) fn mark_replaced_epoch(error: &QueryError, mut status: Status) -> Status {
    if let Some(epoch) = error.replaced_epoch() {
        status.set_source(Arc::new(EpochReplaced(epoch)));
    }
    status
}

/// [`status_from_query_error`] for a read that [`TipWait::recapture_once`] can
/// repeat.
pub(crate) fn captured_read_status(error: &QueryError) -> Status {
    mark_replaced_epoch(error, status_from_query_error(error))
}

fn replaced_epoch(status: &Status) -> Option<ChainEpochId> {
    std::error::Error::source(status)?
        .downcast_ref::<EpochReplaced>()
        .map(|replaced| replaced.0)
}

/// How a read that lost its served tip ended.
#[derive(Clone, Copy)]
pub(crate) enum RecaptureOutcome {
    /// The repeated read answered.
    Answered,
    /// The repeated read failed.
    Failed,
    /// No other tip was served in time, so the read was not repeated.
    NotPublished,
}

impl RecaptureOutcome {
    pub(crate) const fn of<T, E>(repeated: &Result<T, E>) -> Self {
        match repeated {
            Ok(_) => Self::Answered,
            Err(_) => Self::Failed,
        }
    }

    pub(crate) fn record(self, method: &'static str) {
        let outcome = match self {
            Self::Answered => "answered",
            Self::Failed => "failed",
            Self::NotPublished => "not_published",
        };
        metrics::counter!(RECAPTURES_COUNTER, "method" => method, "outcome" => outcome)
            .increment(1);
    }
}

impl TipWait {
    /// Runs `attempt`, and once more when it fails because a newer epoch
    /// replaced the one it captured.
    ///
    /// `attempt` must capture its view itself. Before the repeat, this waits
    /// for `reads` to serve a newer epoch, up to the configured tip wait and
    /// `deadline`. When none arrives, the first failure is returned. A
    /// stream may run only its reads before the first message here.
    pub(crate) async fn recapture_once<Reads, Output, Attempt>(
        &self,
        reads: &Reads,
        method: &'static str,
        deadline: Option<Instant>,
        mut attempt: impl FnMut() -> Attempt + Send,
    ) -> Result<Output, Status>
    where
        Reads: CompactBlockReads,
        Attempt: Future<Output = Result<Output, Status>> + Send,
    {
        let lost = match attempt().await {
            Err(status) => status,
            answered => return answered,
        };
        let Some(replaced) = replaced_epoch(&lost) else {
            return Err(lost);
        };
        // An epoch served already needs no wait, so a disabled tip wait still
        // allows the repeat.
        let configured = Instant::now() + self.max_wait();
        let wait_deadline = deadline.map_or(configured, |limit| configured.min(limit));
        let newer = ChainEpochId::new(replaced.value().saturating_add(1));
        let is_expired = deadline.is_some_and(|limit| limit <= Instant::now());
        if is_expired
            || !timeout_at(wait_deadline, self.await_epoch(reads, newer))
                .await
                .unwrap_or(Ok(false))?
        {
            RecaptureOutcome::NotPublished.record(method);
            return Err(lost);
        }
        let repeated = attempt().await;
        RecaptureOutcome::of(&repeated).record(method);
        repeated
    }
}
