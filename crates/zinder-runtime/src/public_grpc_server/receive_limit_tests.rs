//! The receive limit applied to one request body at a time, through the
//! layer, with time under the test's control.

use std::{
    convert::Infallible,
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};

use bytes::Bytes;
use eyre::{Result, bail};
use http_body::{Body as _, Frame};
use http_body_util::StreamBody;
use metrics_exporter_prometheus::PrometheusBuilder;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Status, body::Body, transport::server::TcpConnectInfo};
use tower::{Layer as _, ServiceExt as _, service_fn};

use super::{ClientAddressSource, GrpcReceiveLimitLayer, GrpcReceiveLimits};

const HEALTH_CHECK_PATH: &str = "/grpc.health.v1.Health/Check";
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(20);
const CLIENT: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 40_000);

type FrameSender = mpsc::Sender<Result<Frame<Bytes>, Status>>;

/// Sends a unary request through a receive limit with `limits` and returns
/// the request body as the handler sees it, with the sender that feeds it.
async fn received_body(layer: &GrpcReceiveLimitLayer) -> Result<(Body, FrameSender)> {
    let (sender, receiver) = mpsc::channel(4);
    let echo = service_fn(|request: http::Request<Body>| async move {
        Ok::<_, Infallible>(http::Response::new(request.into_body()))
    });
    let request = http::Request::post(HEALTH_CHECK_PATH)
        .extension(TcpConnectInfo {
            local_addr: None,
            remote_addr: Some(CLIENT),
        })
        .body(Body::new(StreamBody::new(ReceiverStream::new(receiver))))?;
    let response = layer.layer(echo).oneshot(request).await?;
    Ok((response.into_body(), sender))
}

fn poll_once(body: &mut Body) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
    Pin::new(body).poll_frame(&mut Context::from_waker(Waker::noop()))
}

fn failure_code(polled: Poll<Option<Result<Frame<Bytes>, Status>>>) -> Result<Code> {
    match polled {
        Poll::Ready(Some(Err(status))) => Ok(status.code()),
        Poll::Ready(other) => bail!("expected a failed frame, got {other:?}"),
        Poll::Pending => bail!("expected a failed frame, the body is pending"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_frame_ready_only_after_the_receive_deadline_ends_the_request() -> Result<()> {
    let limits = GrpcReceiveLimits::new(NonZeroUsize::MIN, RECEIVE_TIMEOUT);
    let layer = GrpcReceiveLimitLayer::new(limits, ClientAddressSource::Connection);
    let (mut body, sender) = received_body(&layer).await?;
    assert!(poll_once(&mut body).is_pending());

    // The frame and the deadline are both ready at the next poll.
    tokio::time::advance(RECEIVE_TIMEOUT).await;
    sender
        .send(Ok(Frame::data(Bytes::from_static(&[0, 0, 0, 0, 0]))))
        .await?;
    assert_eq!(failure_code(poll_once(&mut body))?, Code::DeadlineExceeded);
    Ok(())
}

#[tokio::test]
async fn a_compressed_message_takes_a_slot_whatever_the_slot_free_allowance() -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let limits = GrpcReceiveLimits::new(NonZeroUsize::MIN, RECEIVE_TIMEOUT)
        .with_slot_free_message_bytes(usize::MAX);
    let layer = GrpcReceiveLimitLayer::new(limits, ClientAddressSource::Connection);
    let compressed_prefix = || Ok(Frame::data(Bytes::from_static(&[1, 0, 0, 0, 3])));

    let (mut first, first_sender) = received_body(&layer).await?;
    first_sender.send(compressed_prefix()).await?;
    assert!(matches!(poll_once(&mut first), Poll::Ready(Some(Ok(_)))));
    let held = metrics.render();
    assert!(
        held.lines()
            .any(|line| line == r#"zinder_grpc_request_receive_slots_held{pool="request"} 1"#),
        "{held}"
    );

    // The same client already holds the only slot, so its next compressed
    // message is refused.
    let (mut second, second_sender) = received_body(&layer).await?;
    second_sender.send(compressed_prefix()).await?;
    assert_eq!(failure_code(poll_once(&mut second))?, Code::Unavailable);
    Ok(())
}
