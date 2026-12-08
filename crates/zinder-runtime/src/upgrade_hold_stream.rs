//! Ends open chain-tip streams once the canonical writer holds at an upgrade.

use std::{
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{Stream, future::BoxFuture};
use tonic::Status;

use crate::{
    Readiness, ReadinessCause, WalletRpcMetricsLayer, not_ready_status,
    public_grpc_server::WalletRpcMethod,
};

type ServerStream<Message> = Pin<Box<dyn Stream<Item = Result<Message, Status>> + Send>>;

/// Yields `stream` until `readiness` reports `upgrade_not_decodable`, then
/// the refusal a new `method` call of `surface` gets, then ends.
///
/// [`TrafficReadinessInterceptor`](crate::TrafficReadinessInterceptor)
/// refuses a call whose every answer depends on the chain tip only when the
/// call begins. A long-lived stream of such a call, such as a mempool event
/// stream, ends this way when a hold begins, because the held chain view is
/// no longer the chain tip the stream answers above. The refusal counts as a
/// readiness refusal of `method`. Without `readiness`, `stream` is returned
/// unchanged.
pub fn end_chain_tip_stream_on_upgrade_hold<Message: Send + 'static>(
    stream: ServerStream<Message>,
    readiness: Option<&Readiness>,
    surface: WalletRpcMetricsLayer,
    method: &'static str,
) -> ServerStream<Message> {
    match readiness {
        Some(readiness) => Box::pin(EndOnUpgradeHold {
            stream: Some(stream),
            hold: Box::pin(upgrade_hold_refusal(
                readiness.clone(),
                WalletRpcMethod::of(surface, method),
            )),
        }),
        None => stream,
    }
}

/// Resolves with the hold refusal once `readiness` reports
/// `upgrade_not_decodable`, at once if it already does.
async fn upgrade_hold_refusal(readiness: Readiness, method: WalletRpcMethod) -> Status {
    let mut admission = readiness.subscribe_traffic_admission();
    loop {
        if let Some(park) = readiness.upgrade_not_decodable() {
            method.record_readiness_refusal();
            return not_ready_status(&ReadinessCause::upgrade_not_decodable(park));
        }
        if admission.changed().await.is_err() {
            return std::future::pending().await;
        }
    }
}

struct EndOnUpgradeHold<Message> {
    /// `None` once the stream has ended, by itself or through the hold.
    stream: Option<ServerStream<Message>>,
    hold: BoxFuture<'static, Status>,
}

impl<Message> Stream for EndOnUpgradeHold<Message> {
    type Item = Result<Message, Status>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(stream) = this.stream.as_mut() else {
            return Poll::Ready(None);
        };
        if let Poll::Ready(refusal) = this.hold.as_mut().poll(context) {
            this.stream = None;
            return Poll::Ready(Some(Err(refusal)));
        }
        let next = stream.as_mut().poll_next(context);
        if matches!(next, Poll::Ready(None)) {
            this.stream = None;
        }
        next
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio_stream::{self as stream, StreamExt as _};
    use tonic::Code;
    use zinder_proto::{v1::ops::UpgradeNotDecodableDetail, wire::upgrade_not_decodable_refusal};

    use super::{ServerStream, end_chain_tip_stream_on_upgrade_hold};
    use crate::{Readiness, ReadinessState, WalletRpcMetricsLayer};

    type TestOutcome = Result<(), Box<dyn std::error::Error + Send + Sync>>;

    const PARK: UpgradeNotDecodableDetail = UpgradeNotDecodableDetail {
        height: 3,
        consensus_branch_id: 0xFFFF_FFF0,
        transaction_version: None,
    };

    /// A stream opened while ready keeps serving through readiness changes
    /// that are not a hold, and ends with the hold refusal once one begins.
    #[tokio::test]
    async fn an_open_stream_ends_with_the_refusal_once_a_hold_begins() -> TestOutcome {
        let readiness = Readiness::new(ReadinessState::ready(Some(2)));
        let open: ServerStream<u32> =
            Box::pin(stream::iter([Ok(1), Ok(2)]).chain(stream::pending()));
        let mut guarded = end_chain_tip_stream_on_upgrade_hold(
            open,
            Some(&readiness),
            WalletRpcMetricsLayer::WalletQuery,
            "MempoolEvents",
        );

        assert_eq!(guarded.next().await.transpose()?, Some(1));
        readiness.set(ReadinessState::ready(Some(3)));
        assert_eq!(guarded.next().await.transpose()?, Some(2));

        readiness.set(ReadinessState::upgrade_not_decodable(PARK, Some(2)));
        let refusal = tokio::time::timeout(Duration::from_secs(5), guarded.next())
            .await?
            .and_then(Result::err)
            .ok_or("the stream kept serving after the hold began")?;
        assert_eq!(refusal.code(), Code::Unavailable);
        assert_eq!(upgrade_not_decodable_refusal(&refusal), Some(PARK));
        assert_eq!(
            refusal
                .metadata()
                .get("grpc-retry-pushback-ms")
                .map(|pushback| pushback.to_str())
                .transpose()?,
            Some("-1")
        );
        assert!(guarded.next().await.is_none());
        Ok(())
    }

    /// A stream wrapped while the writer already holds ends at once.
    #[tokio::test]
    async fn a_stream_wrapped_during_a_hold_ends_at_once() -> TestOutcome {
        let readiness = Readiness::new(ReadinessState::upgrade_not_decodable(PARK, Some(2)));
        let open: ServerStream<u32> = Box::pin(stream::iter([Ok(1)]));
        let mut guarded = end_chain_tip_stream_on_upgrade_hold(
            open,
            Some(&readiness),
            WalletRpcMetricsLayer::Lightwalletd,
            "GetMempoolStream",
        );

        let refusal = guarded
            .next()
            .await
            .and_then(Result::err)
            .ok_or("the stream served during a hold")?;
        assert_eq!(upgrade_not_decodable_refusal(&refusal), Some(PARK));
        assert!(guarded.next().await.is_none());
        Ok(())
    }
}
