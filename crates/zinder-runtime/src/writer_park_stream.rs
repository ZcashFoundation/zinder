//! Ends event streams when the canonical writer can no longer serve them.

use std::{
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{Stream, future::BoxFuture};
use tokio::sync::watch;
use tonic::Status;

use crate::{
    Readiness, WalletRpcMetricsLayer, not_ready_status, public_grpc_server::WalletRpcMethod,
    readiness::TrafficAdmission,
};

type ServerStream<Message> = Pin<Box<dyn Stream<Item = Result<Message, Status>> + Send>>;

/// Watches for a writer halt or upgrade hold throughout an event stream's lifetime.
///
/// Start the watch before awaiting the opening snapshot. A halt can start
/// and clear during that read or between polls of the response stream.
pub struct WriterParkWatch {
    refusal: Option<BoxFuture<'static, Status>>,
}

impl WriterParkWatch {
    /// Watches the traffic gate for `method`, or passes through when no gate is configured.
    #[must_use]
    pub fn new(
        readiness: Option<&Readiness>,
        surface: WalletRpcMetricsLayer,
        method: &'static str,
    ) -> Self {
        let refusal = readiness.map(|readiness| {
            let admission = readiness.subscribe_traffic_admission();
            let admission_at_open = *admission.borrow();
            Box::pin(writer_park_refusal(
                admission,
                admission_at_open,
                WalletRpcMethod::of(surface, method),
            )) as BoxFuture<'static, Status>
        });
        Self { refusal }
    }

    /// Ends the stream with the same refusal a new call would receive.
    ///
    /// A reorg halt ends every event stream. An upgrade hold ends only
    /// tip-dependent streams such as mempool events. A halt takes priority
    /// and counts as one readiness refusal for this method.
    pub fn guard<Message: Send + 'static>(
        self,
        stream: ServerStream<Message>,
    ) -> ServerStream<Message> {
        match self.refusal {
            Some(park) => Box::pin(EndOnWriterPark {
                stream: Some(stream),
                park,
            }),
            None => stream,
        }
    }
}

/// Refuses a stream that opens while the writer parks or sees it park after
/// open.
async fn writer_park_refusal(
    mut admission: watch::Receiver<TrafficAdmission>,
    admission_at_open: TrafficAdmission,
    method: WalletRpcMethod,
) -> Status {
    loop {
        let refusal = admission
            .borrow_and_update()
            .writer_park_since(&admission_at_open, method);
        if let Some(cause) = refusal {
            method.record_readiness_refusal();
            return not_ready_status(&cause);
        }
        if admission.changed().await.is_err() {
            return std::future::pending().await;
        }
    }
}

struct EndOnWriterPark<Message> {
    /// `None` once the stream has ended, by itself or through the park.
    stream: Option<ServerStream<Message>>,
    park: BoxFuture<'static, Status>,
}

impl<Message> Stream for EndOnWriterPark<Message> {
    type Item = Result<Message, Status>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(stream) = this.stream.as_mut() else {
            return Poll::Ready(None);
        };
        if let Poll::Ready(refusal) = this.park.as_mut().poll(context) {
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
    use tonic_types::StatusExt as _;
    use zinder_proto::{
        v1::ops::{ErrorReason, ReorgWindowExceededDetail, UpgradeNotDecodableDetail},
        wire::{decode_reorg_window_exceeded_metadata, upgrade_not_decodable_refusal},
    };

    use super::{ServerStream, WriterParkWatch};
    use crate::{
        ComposedReadiness, Readiness, ReadinessCause, ReadinessInput, ReadinessState,
        WalletRpcMetricsLayer,
    };

    type TestOutcome<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    const PARK: UpgradeNotDecodableDetail = UpgradeNotDecodableDetail {
        height: 3,
        consensus_branch_id: 0xFFFF_FFF0,
        transaction_version: None,
    };

    const HALT: ReorgWindowExceededDetail = ReorgWindowExceededDetail {
        depth: 1_001,
        configured: 1_000,
        covered: Some(1_000),
    };

    /// A stream opened while ready keeps serving through readiness changes
    /// that are not a hold, and ends with the hold refusal once one begins.
    #[tokio::test]
    async fn an_open_stream_ends_with_the_refusal_once_a_hold_begins() -> TestOutcome {
        let readiness = Readiness::new(ReadinessState::ready(Some(2)));
        let open: ServerStream<u32> =
            Box::pin(stream::iter([Ok(1), Ok(2)]).chain(stream::pending()));
        let mut guarded = WriterParkWatch::new(
            Some(&readiness),
            WalletRpcMetricsLayer::NativeIndex,
            "MempoolEvents",
        )
        .guard(open);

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
        let mut guarded = WriterParkWatch::new(
            Some(&readiness),
            WalletRpcMetricsLayer::Lightwalletd,
            "GetMempoolStream",
        )
        .guard(open);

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
        WriterParkWatch::new(
            Some(readiness),
            WalletRpcMetricsLayer::NativeIndex,
            "MempoolEvents",
        )
        .guard(open)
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

    #[tokio::test]
    async fn a_halt_during_open_refuses_the_buffered_first_item() -> TestOutcome {
        let runtime = Readiness::new(ReadinessState::ready(Some(2)));
        let watch = WriterParkWatch::new(
            Some(&runtime),
            WalletRpcMetricsLayer::NativeIndex,
            "FollowBlocks",
        );
        runtime.set(ReadinessState::not_ready(ReadinessCause::from(HALT)));
        runtime.set(ReadinessState::ready(Some(3)));
        let mut guarded = watch.guard(Box::pin(stream::iter([Ok(1)])));
        let refusal = guarded
            .next()
            .await
            .and_then(Result::err)
            .ok_or("missed halt during open")?;
        assert_eq!(refusal.code(), Code::FailedPrecondition);
        assert!(guarded.next().await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn a_halt_between_polls_ends_only_streams_open_during_the_halt() -> TestOutcome {
        let runtime = Readiness::new(ReadinessState::ready(Some(2)));
        let mut before = open_mempool_events(&runtime);
        assert_eq!(before.next().await.transpose()?, Some(1));
        runtime.set(ReadinessState::not_ready(ReadinessCause::from(HALT)));
        let during = open_mempool_events(&runtime);
        runtime.set(ReadinessState::ready(Some(3)));
        for mut guarded in [before, during] {
            let refusal = guarded
                .next()
                .await
                .and_then(Result::err)
                .ok_or("missed halt")?;
            assert_eq!(refusal.code(), Code::FailedPrecondition);
            assert_eq!(
                refusal
                    .get_error_details()
                    .error_info()
                    .map(|info| info.reason.as_str()),
                Some(ErrorReason::ReorgWindowExceeded.as_str_name())
            );
            assert!(guarded.next().await.is_none());
        }
        let mut after = open_mempool_events(&runtime);
        assert_eq!(after.next().await.transpose()?, Some(1));
        Ok(())
    }

    /// The halt outranks a hold and still wakes a stream while admission is closed.
    #[tokio::test]
    async fn an_open_stream_ends_with_the_typed_refusal_once_the_writer_halts() -> TestOutcome {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::with_dependency_inputs(
            runtime.clone(),
            &[ReadinessInput::IngestControl],
        );
        composed.publish_admission(ReadinessState::ready(Some(2)));
        composed.publish_input(ReadinessInput::IngestControl, ReadinessCause::Ready);
        let mut guarded = open_mempool_events(&runtime);
        assert_eq!(guarded.next().await.transpose()?, Some(1));

        composed.publish_admission(ReadinessState::not_ready(
            ReadinessCause::StorageUnavailable,
        ));
        assert_eq!(guarded.next().await.transpose()?, Some(2));

        composed.publish_input_and_writer_upgrade_park(
            ReadinessInput::IngestControl,
            ReadinessCause::from(HALT),
            Some(PARK),
        );
        let refusal = tokio::time::timeout(Duration::from_secs(5), guarded.next())
            .await?
            .and_then(Result::err)
            .ok_or("the stream kept serving after the writer halted")?;
        assert_eq!(refusal.code(), Code::FailedPrecondition);
        let details = refusal.get_error_details();
        let error_info = details
            .error_info()
            .ok_or("the halt refusal carries no ErrorInfo")?;
        assert_eq!(
            error_info.reason,
            ErrorReason::ReorgWindowExceeded.as_str_name()
        );
        let counts = decode_reorg_window_exceeded_metadata(&error_info.metadata);
        assert_eq!(counts.replacement_depth_blocks, Some(1_001));
        assert_eq!(counts.reorg_window_blocks, Some(1_000));
        assert_eq!(counts.covered_depth_blocks, Some(1_000));
        assert!(guarded.next().await.is_none());
        Ok(())
    }

    /// Shutdown outranks a halt, so a stream whose halt shutdown replaced
    /// before it polled keeps its shutdown ending instead.
    #[tokio::test]
    async fn a_stream_ignores_a_halt_that_shutdown_replaced() -> TestOutcome {
        let runtime = Readiness::default();
        let composed = ComposedReadiness::new(runtime.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(Some(2)));
        let mut guarded = open_mempool_events(&runtime);
        assert_eq!(guarded.next().await.transpose()?, Some(1));

        composed.publish_shutting_down();
        composed.publish_input(ReadinessInput::IngestControl, ReadinessCause::from(HALT));
        assert_eq!(runtime.report().cause, ReadinessCause::ShuttingDown);

        assert_eq!(guarded.next().await.transpose()?, Some(2));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), guarded.next())
                .await
                .is_err(),
            "the stream ended on a halt that shutdown replaced"
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_open_mempool_stream_ends_with_upstream_tip_regressed() -> TestOutcome {
        let regression = zinder_proto::v1::ops::UpstreamTipRegressedDetail {
            local_tip_height: 255,
            observed_tip_height: 252,
        };
        let readiness = Readiness::new(ReadinessState::ready(Some(255)));
        let mut native = open_mempool_events(&readiness);
        let compat_open: ServerStream<u32> =
            Box::pin(stream::iter([Ok(10)]).chain(stream::pending()));
        let mut compat = WriterParkWatch::new(
            Some(&readiness),
            WalletRpcMetricsLayer::Lightwalletd,
            "GetMempoolStream",
        )
        .guard(compat_open);

        assert_eq!(native.next().await.transpose()?, Some(1));
        assert_eq!(compat.next().await.transpose()?, Some(10));

        readiness.set(ReadinessState::upstream_tip_regressed(
            regression,
            Some(255),
        ));
        for guarded in [&mut native, &mut compat] {
            let refusal = tokio::time::timeout(Duration::from_secs(5), guarded.next())
                .await?
                .and_then(Result::err)
                .ok_or("the mempool stream kept serving after tip regression")?;
            assert_eq!(refusal.code(), Code::Unavailable);
            assert_eq!(
                zinder_proto::wire::upstream_tip_regressed_refusal(&refusal),
                Some(regression)
            );
            assert!(guarded.next().await.is_none());
        }
        Ok(())
    }
}
