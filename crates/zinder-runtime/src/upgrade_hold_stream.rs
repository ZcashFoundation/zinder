//! Ends open chain-tip streams once the canonical writer holds at an upgrade.

use std::{
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{Stream, future::BoxFuture};
use tokio::sync::watch;
use tonic::Status;

use crate::{
    Readiness, ReadinessCause, WalletRpcMetricsLayer, not_ready_status,
    public_grpc_server::WalletRpcMethod, readiness::TrafficAdmission,
};

type ServerStream<Message> = Pin<Box<dyn Stream<Item = Result<Message, Status>> + Send>>;

/// Yields `stream` until `readiness` records an upgrade hold, then the
/// refusal a new `method` call of `surface` gets, then ends.
///
/// [`TrafficReadinessInterceptor`](crate::TrafficReadinessInterceptor)
/// refuses a call whose every answer depends on the chain tip only when the
/// call begins. A long-lived stream of such a call, such as a mempool event
/// stream, ends this way when a hold begins, because the held chain view is
/// no longer the chain tip the stream answers above. The stream reads
/// [`ReadinessReport::upgrade_hold`](crate::ReadinessReport::upgrade_hold)
/// rather than the cause, so it ends even when a refusing cause, such as
/// `canonical_tip_unconfirmed`, replaced `upgrade_not_decodable` before the
/// stream observed it, or when the hold began and ended between two
/// observations. The refusal counts as a readiness refusal of `method`.
/// Without `readiness`, `stream` is returned unchanged.
pub fn end_chain_tip_stream_on_upgrade_hold<Message: Send + 'static>(
    stream: ServerStream<Message>,
    readiness: Option<&Readiness>,
    surface: WalletRpcMetricsLayer,
    method: &'static str,
) -> ServerStream<Message> {
    match readiness {
        Some(readiness) => {
            let admission = readiness.subscribe_traffic_admission();
            let admission_at_open = *admission.borrow();
            Box::pin(EndOnUpgradeHold {
                stream: Some(stream),
                hold: Box::pin(upgrade_hold_refusal(
                    admission,
                    admission_at_open,
                    WalletRpcMethod::of(surface, method),
                )),
            })
        }
        None => stream,
    }
}

/// Refuses a stream that opens during a hold or sees a hold begin after open.
async fn upgrade_hold_refusal(
    mut admission: watch::Receiver<TrafficAdmission>,
    admission_at_open: TrafficAdmission,
    method: WalletRpcMethod,
) -> Status {
    loop {
        let hold = admission_at_open.upgrade_hold.or_else(|| {
            let observed = admission.borrow_and_update();
            if observed.upgrade_holds_begun == admission_at_open.upgrade_holds_begun {
                None
            } else {
                observed.latest_upgrade_hold
            }
        });
        if let Some(hold) = hold {
            method.record_readiness_refusal();
            return not_ready_status(&ReadinessCause::upgrade_not_decodable(hold));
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
    use crate::{
        ComposedReadiness, Readiness, ReadinessCause, ReadinessState, WalletRpcMetricsLayer,
    };

    type TestOutcome<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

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

    #[tokio::test]
    async fn a_stream_wrapped_during_a_hold_refuses_after_it_clears_before_poll() -> TestOutcome {
        let readiness = Readiness::new(ReadinessState::upgrade_not_decodable(PARK, Some(2)));
        let mut guarded = open_mempool_events(&readiness);
        readiness.set(ReadinessState::ready(Some(3)));

        assert_eq!(hold_refusal(&mut guarded).await?, PARK);
        Ok(())
    }

    fn open_mempool_events(readiness: &Readiness) -> ServerStream<u32> {
        let open: ServerStream<u32> =
            Box::pin(stream::iter([Ok(1), Ok(2)]).chain(stream::pending()));
        end_chain_tip_stream_on_upgrade_hold(
            open,
            Some(readiness),
            WalletRpcMetricsLayer::WalletQuery,
            "MempoolEvents",
        )
    }

    async fn hold_refusal(
        guarded: &mut ServerStream<u32>,
    ) -> TestOutcome<UpgradeNotDecodableDetail> {
        let refusal = tokio::time::timeout(Duration::from_secs(5), guarded.next())
            .await?
            .and_then(Result::err)
            .ok_or("the stream kept serving after the hold began")?;
        assert_eq!(refusal.code(), Code::Unavailable);
        assert!(guarded.next().await.is_none());
        upgrade_not_decodable_refusal(&refusal).ok_or_else(|| "the refusal names no hold".into())
    }

    /// A hold whose cause an unconfirmed tip replaces before the stream polls
    /// again still ends the stream, because the hold is published apart from
    /// the cause.
    #[tokio::test]
    async fn a_stream_ends_when_an_unconfirmed_tip_replaces_the_hold_before_it_polls() -> TestOutcome
    {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(Some(2)));
        let mut guarded = open_mempool_events(&runtime);
        assert_eq!(guarded.next().await.transpose()?, Some(1));

        composed.publish_writer_upgrade_park(Some(PARK));
        composed.publish_admission(ReadinessState::not_ready(
            ReadinessCause::CanonicalTipUnconfirmed,
        ));
        assert_eq!(
            runtime.report().cause,
            ReadinessCause::CanonicalTipUnconfirmed
        );
        assert_eq!(runtime.report().upgrade_hold, Some(PARK));

        assert_eq!(hold_refusal(&mut guarded).await?, PARK);
        Ok(())
    }

    /// A writer status that reports a hold and an unconfirmed tip together
    /// publishes both in one update, and the stream ends with the hold.
    #[tokio::test]
    async fn a_stream_ends_when_the_hold_arrives_with_an_unconfirmed_tip() -> TestOutcome {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(Some(2)));
        let mut guarded = open_mempool_events(&runtime);
        assert_eq!(guarded.next().await.transpose()?, Some(1));

        composed.publish_admission_and_writer_upgrade_park(
            ReadinessState::not_ready(ReadinessCause::CanonicalTipUnconfirmed),
            Some(PARK),
        );

        assert_eq!(hold_refusal(&mut guarded).await?, PARK);
        Ok(())
    }

    /// A hold that begins and ends before the stream polls again still ends
    /// the stream, with the hold that began.
    #[tokio::test]
    async fn a_stream_ends_for_a_hold_that_ended_before_it_polled() -> TestOutcome {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(Some(2)));
        let mut guarded = open_mempool_events(&runtime);
        assert_eq!(guarded.next().await.transpose()?, Some(1));

        composed.publish_writer_upgrade_park(Some(PARK));
        composed.publish_admission_and_writer_upgrade_park(
            ReadinessState::not_ready(ReadinessCause::CanonicalTipUnconfirmed),
            None,
        );
        assert_eq!(runtime.upgrade_not_decodable(), None);

        assert_eq!(hold_refusal(&mut guarded).await?, PARK);
        Ok(())
    }

    /// A hold that began and ended before the stream opened does not end it.
    #[tokio::test]
    async fn a_hold_that_ended_before_the_stream_opened_leaves_it_open() -> TestOutcome {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(Some(2)));
        composed.publish_writer_upgrade_park(Some(PARK));
        composed.publish_writer_upgrade_park(None);
        let mut guarded = open_mempool_events(&runtime);

        assert_eq!(guarded.next().await.transpose()?, Some(1));
        assert_eq!(guarded.next().await.transpose()?, Some(2));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), guarded.next())
                .await
                .is_err(),
            "the stream ended without a hold"
        );
        Ok(())
    }
}
