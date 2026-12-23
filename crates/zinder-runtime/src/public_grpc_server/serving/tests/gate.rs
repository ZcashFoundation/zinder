//! What the release gate frees, and what it must not delay.

use super::*;

/// Window the stalled client grants each stream, smaller than one message.
const SMALL_WINDOW: u32 = 64 * 1024;

#[tokio::test]
async fn a_stalled_stream_frees_its_data_while_its_producer_keeps_producing() -> Result<()> {
    let mut server = serve(Bounds::default())?;
    let channel = tonic_client(server.address, SMALL_WINDOW).await?;
    let mut stream = open_stream(&channel).await?;
    let mut script = server.next_script().await?;
    // The producer sends until the transport stops taking data, then waits.
    let producer = tokio::spawn(async move { while script.send_message(PAYLOAD).await.is_ok() {} });

    wait_until("every message the stalled stream holds is freed", || {
        server.all_freed(3)
    })
    .await?;
    within_wait_limit(producer).await??;
    let (_, status) = read_to_end(&mut stream).await?;
    assert_eq!(status, Code::Cancelled);
    Ok(())
}

#[tokio::test]
async fn a_paused_stream_whose_data_waits_for_window_is_reset() -> Result<()> {
    let mut server = serve(Bounds::default())?;
    let channel = tonic_client(server.address, SMALL_WINDOW).await?;
    let mut stream = open_stream(&channel).await?;
    let mut script = server.next_script().await?;
    // One message larger than the window, then nothing more: the producer
    // stays open with data still waiting for window.
    script.send_message(PAYLOAD).await?;

    wait_until("the paused stream's message is freed", || {
        server.all_freed(1)
    })
    .await?;
    let (_, status) = read_to_end(&mut stream).await?;
    assert_eq!(status, Code::Cancelled);
    drop(script);
    Ok(())
}

#[tokio::test]
async fn a_finished_stream_whose_tail_waits_for_window_is_reset() -> Result<()> {
    let mut server = serve(Bounds::default())?;
    let channel = tonic_client(server.address, SMALL_WINDOW).await?;
    let mut stream = open_stream(&channel).await?;
    let mut script = server.next_script().await?;
    // The end is queued in the same turn as the message, so the gate sees
    // it when it looks past the message.
    script.send_message(PAYLOAD).await?;
    script.finish().await?;

    // Without the gate, hyper would queue the end behind data the window
    // does not cover, and nothing could release that data or the stream.
    wait_until("the finished stream's message is freed", || {
        server.all_freed(1)
    })
    .await?;
    let (_, status) = read_to_end(&mut stream).await?;
    assert_eq!(status, Code::Cancelled);
    Ok(())
}

#[tokio::test]
async fn a_reader_that_grants_window_late_receives_every_byte_and_the_status() -> Result<()> {
    let mut server = serve(Bounds::default())?;
    let body = raw_request(server.address, 65_535, None).await?.into_body();
    let mut script = server.next_script().await?;
    for round in 0..6 {
        script.send_message(PAYLOAD + round * 7).await?;
        // A pause between messages makes the gate probe the window.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let sent = script.sent.clone();
    script.finish().await?;

    // Reading starts after a pause shorter than the send stall timeout.
    tokio::time::sleep(STALL / 4).await;
    let (received, trailers) = raw_body(body).await?;
    assert!(received == sent, "the body's bytes changed on the way");
    let status = trailers
        .as_ref()
        .and_then(|trailers| trailers.get("grpc-status"));
    assert_eq!(
        status.map(http::HeaderValue::as_bytes),
        Some(b"0".as_slice())
    );
    Ok(())
}

#[tokio::test]
async fn a_slow_reader_is_never_reset() -> Result<()> {
    let mut server = serve(Bounds::default())?;
    let channel = tonic_client(server.address, SMALL_WINDOW).await?;
    let mut stream = open_stream(&channel).await?;
    let mut script = server.next_script().await?;
    let messages = 10;
    let producer = tokio::spawn(async move {
        for _ in 0..messages {
            script.send_message(PAYLOAD).await?;
        }
        script.finish().await
    });

    let mut received = 0;
    while let Some(message) = within_wait_limit(stream.next()).await? {
        message?;
        received += 1;
        // Each read comes well within the send stall timeout.
        tokio::time::sleep(STALL * 3 / 5).await;
    }
    assert_eq!(received, messages);
    within_wait_limit(producer).await???;
    Ok(())
}

#[tokio::test]
async fn a_paused_stream_delivers_what_it_has_without_waiting_for_more() -> Result<()> {
    let mut server = serve(Bounds::default())?;
    let channel = tonic_client(server.address, 16 * 1024 * 1024).await?;
    let mut stream = open_stream(&channel).await?;
    let mut script = server.next_script().await?;
    let started = Instant::now();
    script.send_message(1500).await?;

    let first = within_wait_limit(stream.next()).await?;
    assert!(
        matches!(first, Some(Ok(_))),
        "the paused stream's message did not arrive"
    );
    assert!(
        started.elapsed() < STALL,
        "the message waited {:?} for a later frame",
        started.elapsed()
    );
    drop(script);
    Ok(())
}

#[tokio::test]
async fn a_unary_response_arrives_without_waiting_for_more_frames() -> Result<()> {
    let mut server = serve(Bounds::default())?;
    let body = raw_request(server.address, 65_535, None).await?.into_body();
    let mut script = server.next_script().await?;
    let started = Instant::now();
    script.send_message(400).await?;
    let sent = script.sent.clone();
    script.finish().await?;

    let (received, trailers) = raw_body(body).await?;
    assert!(
        started.elapsed() < STALL,
        "the response waited {:?}",
        started.elapsed()
    );
    assert!(received == sent, "the body's bytes changed on the way");
    assert!(trailers.is_some_and(|trailers| trailers.contains_key("grpc-status")));
    Ok(())
}

/// Reads a 256 KiB response with a 64 KiB window, pacing its reads to read
/// half that window per `half_window_period`, and returns the bytes read,
/// the response's outcome, and the bytes the server sent.
async fn read_paced(
    half_window_period: Duration,
) -> Result<(Vec<u8>, Result<Option<http::HeaderMap>>, Vec<u8>)> {
    const WINDOW: u32 = 64 * 1024;
    const MESSAGES: usize = 16;
    const MESSAGE: usize = 16 * 1024;
    let mut server = serve(Bounds::default())?;
    let response = raw_request(server.address, WINDOW, None).await?;
    let mut script = server.next_script().await?;
    // A reset drops the handler, so a send fails once it happens.
    let producer = tokio::spawn(async move {
        for _ in 0..MESSAGES {
            if script.send_message(MESSAGE).await.is_err() {
                return script.sent;
            }
        }
        let sent = script.sent.clone();
        let _ = script.finish().await;
        sent
    });

    let mut body = response.into_body();
    let mut received = Vec::new();
    let mut trailers = None;
    let outcome = loop {
        let Some(frame) = within_wait_limit(body.frame()).await? else {
            break Ok(trailers);
        };
        let frame = match frame {
            Ok(frame) => frame,
            Err(error) => break Err(error.into()),
        };
        if let Some(chunk) = frame.data_ref() {
            received.extend_from_slice(chunk);
            let read = u32::try_from(chunk.len())?;
            tokio::time::sleep(half_window_period * read / (WINDOW / 2)).await;
        }
        if let Ok(frame_trailers) = frame.into_trailers() {
            trailers = Some(frame_trailers);
        }
    };
    let sent = within_wait_limit(producer).await??;
    Ok((received, outcome, sent))
}

/// A reader is reset only if HTTP/2 holds one piece for the whole timeout.
///
/// A waiting piece goes out once the window covers everything queued ahead of
/// it plus one byte. With 16 KiB messages and this reader's h2 window
/// updates, reading half its window within the timeout covers that, however
/// long the response takes.
#[tokio::test]
async fn a_reader_whose_window_updates_come_within_the_timeout_is_never_reset() -> Result<()> {
    let started = Instant::now();
    let (received, outcome, sent) = read_paced(STALL * 4 / 5).await?;
    assert!(
        started.elapsed() > STALL * 3,
        "the response took only {:?}, too short to show anything",
        started.elapsed()
    );
    assert_eq!(received, sent);
    let trailers = outcome?;
    let status = trailers
        .as_ref()
        .and_then(|trailers| trailers.get("grpc-status"));
    assert_eq!(
        status.map(http::HeaderValue::as_bytes),
        Some(b"0".as_slice())
    );
    Ok(())
}

#[tokio::test]
async fn a_reader_whose_window_updates_come_after_the_timeout_is_reset() -> Result<()> {
    let (received, outcome, sent) = read_paced(STALL * 2).await?;
    assert!(outcome.is_err(), "the response ended normally");
    assert!(received.len() < sent.len(), "every byte arrived");
    Ok(())
}

/// A small single-frame unary response probed whole (<= 16 KiB) still resets
/// and frees its data when the client withholds flow-control window and the
/// ended-stream budget is exhausted.
#[tokio::test]
async fn a_small_unary_response_probed_whole_is_reset_when_window_is_withheld() -> Result<()> {
    const TINY_WINDOW: u32 = 512;
    const SMALL_UNARY_PAYLOAD: usize = 2 * 1024;
    let mut server = serve(Bounds {
        ended_stream_budget: 0,
        ..Bounds::default()
    })?;
    let channel = tonic_client(server.address, TINY_WINDOW).await?;
    let mut stream = open_stream(&channel).await?;
    let mut script = server.next_script().await?;
    script.send_message(SMALL_UNARY_PAYLOAD).await?;
    script.finish().await?;

    wait_until("the stalled small unary response's data is freed", || {
        server.all_freed(1)
    })
    .await?;
    let (_, status) = read_to_end(&mut stream).await?;
    assert_eq!(status, Code::Cancelled);
    Ok(())
}

/// (a) A small response under the per-connection ended-stream budget releases
/// DATA and TRAILERS together without waiting for a `Departure` probe wake.
#[tokio::test]
async fn a_small_response_under_budget_releases_data_and_trailers_without_a_probe_wake()
-> Result<()> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let mut server = serve(Bounds::default())?;
    let body = raw_request(server.address, 65_535, None).await?.into_body();
    let mut script = server.next_script().await?;
    let producer = script.frames.clone();
    script.send_message(1_653).await?;
    let sent = script.sent.clone();
    script.finish().await?;

    within_wait_limit(producer.closed()).await?;
    let (received, trailers) = raw_body(body).await?;
    assert_eq!(received, sent);
    assert_eq!(
        trailers
            .as_ref()
            .and_then(|headers| headers.get("grpc-status"))
            .map(http::HeaderValue::as_bytes),
        Some(b"0".as_slice())
    );
    assert_eq!(
        *server.departure_waits.borrow(),
        0,
        "budgeted small response waited on a Departure probe"
    );
    let rendered = metrics.render();
    assert!(
        !rendered.lines().any(|line| line
            .starts_with("zinder_grpc_response_release_probes_total ")
            && !line.ends_with(" 0")),
        "budgeted small response incremented release probes:\n{rendered}"
    );
    wait_until("the budgeted response's data is freed", || {
        server.all_freed(1)
    })
    .await?;
    Ok(())
}

/// (a) Supervised calls (with `GrpcCallTerminationLayer` holding trailers during
/// lookahead) also release small responses under budget without a probe wake.
#[tokio::test]
async fn a_supervised_small_response_under_budget_skips_probe_waits() -> Result<()> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let calls = Arc::new(OpenGrpcCalls::default());
    let shutdown = CancellationToken::new();
    let mut server = serve(Bounds {
        shutdown: Some((Arc::clone(&calls), shutdown.clone())),
        ..Bounds::default()
    })?;
    let body = raw_request(server.address, 65_535, None).await?.into_body();
    let mut script = server.next_script().await?;
    let producer = script.frames.clone();
    script.send_message(1_653).await?;
    let sent = script.sent.clone();
    script.finish().await?;

    within_wait_limit(producer.closed()).await?;
    let (received, trailers) = raw_body(body).await?;
    assert_eq!(received, sent);
    assert_eq!(
        trailers
            .as_ref()
            .and_then(|headers| headers.get("grpc-status"))
            .map(http::HeaderValue::as_bytes),
        Some(b"0".as_slice())
    );
    assert_eq!(
        *server.departure_waits.borrow(),
        0,
        "supervised budgeted small response waited on a Departure probe"
    );
    let rendered = metrics.render();
    assert!(
        rendered
            .lines()
            .any(|line| line == "zinder_grpc_response_release_probes_total 0")
            || !rendered
                .lines()
                .any(|line| line.starts_with("zinder_grpc_response_release_probes_total ")),
        "supervised budgeted small response incremented release probes:\n{rendered}"
    );
    shutdown.cancel();
    calls.terminate();
    Ok(())
}

/// (b) Exceeding the 64 KiB per-connection ended-stream budget engages full
/// window probe gating and resets excess stalled streams with `CANCEL`.
#[tokio::test]
async fn exceeding_the_ended_stream_budget_engages_probe_gating_and_resets_excess_streams()
-> Result<()> {
    const TINY_WINDOW: u32 = 100;
    const MSG_PAYLOAD: usize = 12 * 1024;
    // 5 streams fit inside 64 KiB (5 * 12,293 = 61,465 B); streams 6 and 7
    // exceed the budget and fall back to per-stream Departure probes.
    const TOTAL_STREAMS: usize = 7;

    let mut server = serve(Bounds::default())?;
    let channel = tonic_client(server.address, TINY_WINDOW).await?;
    let mut streams = Vec::with_capacity(TOTAL_STREAMS);
    let mut scripts = Vec::with_capacity(TOTAL_STREAMS);
    for _ in 0..TOTAL_STREAMS {
        streams.push(open_stream(&channel).await?);
        scripts.push(server.next_script().await?);
    }
    let mut departure_waits = server.departure_waits.clone();
    for mut script in scripts {
        script.send_message(MSG_PAYLOAD).await?;
        script.finish().await?;
    }

    within_wait_limit(departure_waits.wait_for(|waits| *waits >= 2)).await??;
    wait_until(
        "all stalled streams free their data at the deadline",
        || server.all_freed(TOTAL_STREAMS),
    )
    .await?;
    for mut stream in streams {
        let ended = read_to_end(&mut stream).await;
        assert!(
            !matches!(ended, Ok((_, Code::Ok))),
            "expected excess stalled stream to be reset or connection closed, got {ended:?}"
        );
    }
    Ok(())
}

/// (c) A connection stalling its budgeted ended-stream bytes is closed at the
/// send-stall deadline and frees its tracked data even when socket writes are
/// never blocked.
#[tokio::test]
async fn a_connection_stalling_budgeted_bytes_closes_at_the_deadline_and_frees_data() -> Result<()>
{
    const TINY_WINDOW: u32 = 100;
    const MSG_PAYLOAD: usize = 2 * 1024;

    let mut server = serve(Bounds {
        send_stall: STALL,
        write_stall: NEVER,
        ..Bounds::default()
    })?;
    let started = Instant::now();
    let channel = tonic_client(server.address, TINY_WINDOW).await?;
    let mut stream = open_stream(&channel).await?;
    let mut script = server.next_script().await?;
    let producer = script.frames.clone();
    script.send_message(MSG_PAYLOAD).await?;
    script.finish().await?;

    // Budgeted release hands DATA + TRAILERS straight through without waiting
    // on a Departure probe.
    within_wait_limit(producer.closed()).await?;
    assert_eq!(*server.departure_waits.borrow(), 0);

    // Because the client withholds flow-control window, the connection-level
    // stall deadline closes the connection and frees the budgeted chunk.
    wait_until("the stalled budgeted chunk is freed", || {
        server.all_freed(1)
    })
    .await?;
    assert!(
        started.elapsed() >= STALL * 4 / 5,
        "connection closed too early: {:?}",
        started.elapsed()
    );
    assert!(
        started.elapsed() < STALL * 5,
        "connection stayed stalled too long: {:?}",
        started.elapsed()
    );
    let ended = read_to_end(&mut stream).await;
    assert!(
        !matches!(ended, Ok((_, Code::Ok))),
        "stalled budgeted stream unexpectedly succeeded: {ended:?}"
    );
    Ok(())
}

#[derive(Clone)]
struct PendingLargeBody {
    payload: Bytes,
    handler_polls: Arc<AtomicUsize>,
}

impl NamedService for PendingLargeBody {
    const NAME: &'static str = "cash.z.wallet.sdk.rpc.CompactTxStreamer";
}

impl Service<http::Request<Body>> for PendingLargeBody {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: http::Request<Body>) -> Self::Future {
        let payload = self.payload.clone();
        let handler_polls = Arc::clone(&self.handler_polls);
        let mut yielded_pending = false;
        Box::pin(std::future::poll_fn(move |cx| {
            handler_polls.fetch_add(1, Ordering::SeqCst);
            if !yielded_pending {
                yielded_pending = true;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let mut trailers = http::HeaderMap::new();
            trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
            let body = Body::new(StreamBody::new(tokio_stream::iter([
                Ok::<_, Status>(Frame::data(payload.clone())),
                Ok(Frame::trailers(trailers)),
            ])));
            let mut response = http::Response::new(body);
            response.headers_mut().insert(
                http::header::CONTENT_TYPE,
                http::HeaderValue::from_static("application/grpc"),
            );
            Poll::Ready(Ok(response))
        }))
    }
}

/// An async handler yielding `Poll::Pending` keeps inline 64 KiB chunking.
///
/// Without `BoundedChunkRetention`, a slow reader drains a multi-megabyte body
/// without tripping the send-stall deadline only when chunking persists across
/// pending polls.
#[tokio::test]
async fn a_pending_handler_keeps_inline_64kib_chunking_for_a_slow_reader() -> Result<()> {
    const WINDOW: u32 = 64 * 1024;
    const SEND_STALL: Duration = Duration::from_millis(300);
    const BODY_BYTES: usize = 2 * 1024 * 1024;

    let expected: Vec<u8> = (0..BODY_BYTES)
        .map(|offset| u8::try_from(offset % 251).unwrap_or(0))
        .collect();
    let handler_polls = Arc::new(AtomicUsize::new(0));
    let service = PendingLargeBody {
        payload: Bytes::from(expected.clone()),
        handler_polls: Arc::clone(&handler_polls),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let shutdown = CancellationToken::new();
    let server = tokio::spawn(
        PublicGrpcServer::new(SEND_STALL)
            .with_write_stall_timeout(NEVER)
            .layer(crate::public_grpc_server::GrpcSendStallLayer::new(
                SEND_STALL,
            ))
            .add_service(service)
            .serve_with_incoming_shutdown(listener, shutdown.clone().cancelled_owned()),
    );

    let started = Instant::now();
    let mut body = raw_request(address, WINDOW, None).await?.into_body();
    let mut received = Vec::with_capacity(BODY_BYTES);
    let mut trailers = None;
    while let Some(frame) = within_wait_limit(body.frame()).await? {
        let frame = frame?;
        if let Some(chunk) = frame.data_ref() {
            received.extend_from_slice(chunk);
            let read = u32::try_from(chunk.len())?;
            tokio::time::sleep(SEND_STALL / 4 * read / WINDOW).await;
        }
        if let Ok(frame_trailers) = frame.into_trailers() {
            trailers = Some(frame_trailers);
        }
    }

    assert!(
        handler_polls.load(Ordering::SeqCst) >= 2,
        "handler future did not yield Poll::Pending before resolving"
    );
    assert!(
        started.elapsed() > SEND_STALL * 3,
        "response drained in {:?}, too fast to prove chunking against send stall",
        started.elapsed()
    );
    assert!(
        received == expected,
        "response body bytes changed on the way (received {} of {} bytes)",
        received.len(),
        expected.len()
    );
    assert_eq!(
        trailers
            .as_ref()
            .and_then(|headers| headers.get("grpc-status"))
            .map(http::HeaderValue::as_bytes),
        Some(b"0".as_slice())
    );
    shutdown.cancel();
    let _ = within_wait_limit(server).await?;
    Ok(())
}
