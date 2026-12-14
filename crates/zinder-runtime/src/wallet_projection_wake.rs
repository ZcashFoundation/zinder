//! Wakes a reader when the wallet projector publishes a transition.
//!
//! A reader pairs a canonical secondary with a wallet secondary, and a new
//! tip is servable only once the wallet projector has applied it. The
//! projector reports each transition's fence to the canonical writer, which
//! relays it on `IngestControl.WalletProjectionFences`. The wake this module
//! builds announces each relayed fence, so the reader catches its wallet
//! secondary up when the wallet advanced instead of on a backoff guess. The
//! reader's timers stay the fallback.

use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request};
use zinder_proto::v1::ingest::{
    WalletProjectionFencesRequest, ingest_control_client::IngestControlClient,
};

use crate::{AuthenticatedChannel, ChainEventWake};

/// How long a reader waits before subscribing again after the stream fails.
pub const WALLET_PROJECTION_WAKE_RECONNECT_BACKOFF: Duration = Duration::from_millis(500);

/// Longest a subscription may take to open before the reader gives up on it
/// and subscribes again. An open stream that stays idle is never expired.
pub const WALLET_PROJECTION_WAKE_SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Subscribes to `IngestControl.WalletProjectionFences` on `channel` and
/// returns a wake that announces each fence the writer relays, with the task
/// that feeds it.
///
/// The wake exists before the task starts, so it misses no fence. After the
/// stream fails or ends, the task subscribes again after `reconnect_backoff`.
/// A writer that does not implement the RPC is not asked again, and the
/// wake then never fires. The task ends only with `cancel`, so a supervisor
/// can treat its early exit as a failure.
///
/// A subscription that does not open within
/// [`WALLET_PROJECTION_WAKE_SUBSCRIBE_TIMEOUT`] counts as failed.
#[must_use]
pub fn spawn_wallet_projection_wake(
    channel: AuthenticatedChannel,
    reconnect_backoff: Duration,
    cancel: CancellationToken,
) -> (ChainEventWake, JoinHandle<()>) {
    spawn_wallet_projection_wake_within(
        channel,
        (reconnect_backoff, WALLET_PROJECTION_WAKE_SUBSCRIBE_TIMEOUT),
        cancel,
    )
}

/// [`spawn_wallet_projection_wake`] with its subscribe timeout given.
fn spawn_wallet_projection_wake_within(
    channel: AuthenticatedChannel,
    (reconnect_backoff, subscribe_timeout): (Duration, Duration),
    cancel: CancellationToken,
) -> (ChainEventWake, JoinHandle<()>) {
    let (sender, receiver) = watch::channel(0_u64);
    let wake = ChainEventWake::from_event_sequences(receiver);
    let task = tokio::spawn(async move {
        loop {
            let session = cancel
                .run_until_cancelled(run_wallet_projection_session(
                    channel.clone(),
                    subscribe_timeout,
                    &sender,
                ))
                .await;
            match session {
                None => return,
                Some(SessionEnd::Unsupported) => {
                    cancel.cancelled().await;
                    return;
                }
                Some(SessionEnd::Retry) => {}
            }
            if cancel
                .run_until_cancelled(tokio::time::sleep(reconnect_backoff))
                .await
                .is_none()
            {
                return;
            }
        }
    });
    (wake, task)
}

/// How one subscription ended.
enum SessionEnd {
    /// The writer does not relay wallet projection fences.
    Unsupported,
    /// The stream failed or ended, and a new subscription may succeed.
    Retry,
}

async fn run_wallet_projection_session(
    channel: AuthenticatedChannel,
    subscribe_timeout: Duration,
    announced: &watch::Sender<u64>,
) -> SessionEnd {
    let mut client = IngestControlClient::new(channel);
    let subscription = tokio::time::timeout(
        subscribe_timeout,
        client.wallet_projection_fences(Request::new(WalletProjectionFencesRequest {})),
    )
    .await;
    let Ok(subscription) = subscription else {
        tracing::debug!(
            target: "zinder::runtime",
            event = "wallet_projection_wake_subscribe_timed_out",
            "wallet projection fence subscription did not open in time; will retry"
        );
        return SessionEnd::Retry;
    };
    let mut fences = match subscription {
        Ok(response) => response.into_inner(),
        Err(status) if status.code() == Code::Unimplemented => {
            tracing::info!(
                target: "zinder::runtime",
                event = "wallet_projection_wake_unsupported",
                "the canonical writer does not relay wallet projection fences; the reader catches its wallet up on its timers"
            );
            return SessionEnd::Unsupported;
        }
        Err(status) => {
            tracing::debug!(
                target: "zinder::runtime",
                event = "wallet_projection_wake_subscribe_failed",
                code = ?status.code(),
                "wallet projection fence subscription failed; will retry"
            );
            return SessionEnd::Retry;
        }
    };
    loop {
        match fences.message().await {
            // Each relayed fence is a new announcement, even one equal to an
            // earlier fence after the projector restarted.
            Ok(Some(_fence)) => announced.send_modify(|count| *count = count.wrapping_add(1)),
            Ok(None) => return SessionEnd::Retry,
            Err(status) => {
                tracing::debug!(
                    target: "zinder::runtime",
                    event = "wallet_projection_wake_stream_failed",
                    code = ?status.code(),
                    "wallet projection fence stream failed; will retry"
                );
                return SessionEnd::Retry;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;
    use zinder_core::Network;
    use zinder_proto::v1::ingest::WalletProjectionFence;
    use zinder_testkit::IngestControlFixture;

    use super::{spawn_wallet_projection_wake, spawn_wallet_projection_wake_within};
    use crate::connect_zinder_grpc;

    fn fence(event_sequence: u64) -> WalletProjectionFence {
        WalletProjectionFence {
            chain_epoch_id: event_sequence,
            event_sequence,
            visible_tip_height: 100,
        }
    }

    #[tokio::test]
    async fn each_relayed_wallet_fence_announces_the_wake() -> eyre::Result<()> {
        let writer = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
        let channel = connect_zinder_grpc(writer.endpoint(), None).await?;
        let cancel = CancellationToken::new();
        let (mut wake, task) =
            spawn_wallet_projection_wake(channel, Duration::from_millis(10), cancel.clone());

        for event_sequence in [3, 3, 4] {
            writer.report_wallet_projection_fence(fence(event_sequence));
            tokio::time::timeout(Duration::from_secs(10), wake.announced()).await?;
        }
        cancel.cancel();
        task.await?;
        writer.shutdown().await
    }

    #[tokio::test]
    async fn the_wake_stays_quiet_without_a_relayed_fence() -> eyre::Result<()> {
        let writer = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
        let channel = connect_zinder_grpc(writer.endpoint(), None).await?;
        let cancel = CancellationToken::new();
        let (mut wake, task) =
            spawn_wallet_projection_wake(channel, Duration::from_millis(10), cancel.clone());

        let quiet = tokio::time::timeout(Duration::from_millis(200), wake.announced()).await;
        assert!(
            quiet.is_err(),
            "no fence was relayed, so the wake must not fire"
        );
        cancel.cancel();
        task.await?;
        writer.shutdown().await
    }

    #[tokio::test]
    async fn a_writer_without_the_stream_leaves_the_task_waiting_for_cancellation()
    -> eyre::Result<()> {
        let writer = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
        writer.set_wallet_projection_fences_unimplemented(true);
        let channel = connect_zinder_grpc(writer.endpoint(), None).await?;
        let cancel = CancellationToken::new();
        let (_wake, task) =
            spawn_wallet_projection_wake(channel, Duration::from_millis(10), cancel.clone());

        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !task.is_finished(),
            "an unsupported writer must not end the task before cancellation"
        );
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), task).await??;
        writer.shutdown().await
    }

    #[tokio::test]
    async fn a_subscription_that_never_opens_is_retried() -> eyre::Result<()> {
        let writer = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
        writer.set_wallet_projection_fences_stalled(true);
        let channel = connect_zinder_grpc(writer.endpoint(), None).await?;
        let cancel = CancellationToken::new();
        let (mut wake, task) = spawn_wallet_projection_wake_within(
            channel,
            (Duration::from_millis(10), Duration::from_millis(100)),
            cancel.clone(),
        );

        tokio::time::sleep(Duration::from_millis(300)).await;
        writer.set_wallet_projection_fences_stalled(false);
        writer.report_wallet_projection_fence(fence(9));
        tokio::time::timeout(Duration::from_secs(5), wake.announced())
            .await
            .map_err(|_| eyre::eyre!("a stalled subscription was never retried"))?;
        cancel.cancel();
        task.await?;
        writer.shutdown().await
    }
}
