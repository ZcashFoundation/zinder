#![allow(
    missing_docs,
    reason = "Unit test names describe the behavior under test."
)]

use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::StreamExt as _;
use zinder_core::{BlockHash, BlockHeight, TransactionId};
use zinder_store::{MempoolEvent, StreamCursorTokenV1};

use super::*;

#[tokio::test(start_paused = true)]
async fn one_read_fans_out_from_each_opening_anchor() -> eyre::Result<()> {
    let (requests, receiver) = mpsc::channel(4);
    let (first, first_batch) = oneshot::channel();
    let (second, second_batch) = oneshot::channel();
    requests
        .send(EventRequest {
            opening_epoch: None,
            after: Some(2),
            reply: first,
        })
        .await?;
    requests
        .send(EventRequest {
            opening_epoch: None,
            after: Some(3),
            reply: second,
        })
        .await?;
    let started = tokio::time::Instant::now();
    let reads = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let read_cursors = Arc::clone(&reads);
    let task = tokio::spawn(poll_events(receiver, move |after, _| {
        read_cursors.lock().push(after);
        std::future::ready(Ok(page([3, 4], false)))
    }));

    let (a, b) = tokio::try_join!(first_batch, second_batch)?;
    let a = a?;
    let b = b?;
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(*reads.lock(), [Some(2)]);
    assert_eq!(started.elapsed(), Duration::ZERO);

    let state = |after_sequence| EventPollState {
        opening_epoch: None,
        requests: requests.clone(),
        after_sequence: Some(after_sequence),
        offset: a.partition_point(|event| event.event_sequence <= after_sequence),
        batch: a.clone(),
    };
    assert_eq!(
        next_polled_mempool_event(state(2))
            .await?
            .map(|(event, _)| event.event_sequence),
        Some(3),
    );
    assert_eq!(
        next_polled_mempool_event(state(3))
            .await?
            .map(|(event, _)| event.event_sequence),
        Some(4),
    );
    drop(requests);
    task.await?;
    assert_eq!(*reads.lock(), [Some(2)]);
    Ok(())
}

#[tokio::test]
async fn exhausted_batch_is_released_while_the_next_poll_waits() -> eyre::Result<()> {
    let (requests, mut pending) = mpsc::channel(1);
    let batch: EventBatch = Arc::from([event(3)]);
    let previous = Arc::downgrade(&batch);
    let state = EventPollState {
        opening_epoch: None,
        requests,
        after_sequence: Some(2),
        batch,
        offset: 0,
    };

    let (envelope, state) = next_polled_mempool_event(state)
        .await?
        .ok_or_else(|| eyre::eyre!("missing last event"))?;
    assert_eq!(envelope.event_sequence, 3);

    let next = next_polled_mempool_event(state);
    tokio::pin!(next);
    assert!(futures_util::poll!(next.as_mut()).is_pending());
    let request = pending.try_recv()?;
    assert_eq!(request.after, Some(3));
    assert!(
        previous.upgrade().is_none(),
        "exhausted batch is still owned"
    );
    Ok(())
}

#[tokio::test]
async fn dropping_the_last_subscriber_cancels_the_in_flight_read() -> eyre::Result<()> {
    let (requests, receiver) = mpsc::channel(1);
    let (reply, batch) = oneshot::channel();
    requests
        .send(EventRequest {
            opening_epoch: None,
            after: Some(2),
            reply,
        })
        .await?;
    let (started, read_started) = oneshot::channel();
    let (cancelled, read_cancelled) = oneshot::channel::<()>();
    let mut hooks = Some((started, cancelled));
    let task = tokio::spawn(poll_events(receiver, move |_, _| {
        let hooks = hooks.take();
        async move {
            let _cancelled = hooks.map(|(started, cancelled)| {
                let _ = started.send(());
                cancelled
            });
            std::future::pending().await
        }
    }));
    read_started.await?;
    drop(batch);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), read_cancelled)
            .await?
            .is_err()
    );
    drop(requests);
    task.await?;
    Ok(())
}

/// A waiting tip subscriber receives each new event within one tick.
///
/// Meanwhile an old cursor replays pages of 256 small events, or pages of a
/// few large events whose stored envelopes fill the reader's byte budget.
#[tokio::test(start_paused = true)]
async fn a_tip_subscriber_progresses_while_an_old_cursor_replays_full_or_byte_truncated_pages()
-> eyre::Result<()> {
    const LARGE_EVENTS_PER_PAGE: u64 = 3;
    let full_page = u64::from(EVENT_BATCH_LIMIT.get());
    for replay_page in [full_page, LARGE_EVENTS_PER_PAGE] {
        let (requests, receiver) = mpsc::channel(4);
        let mut old = 1;
        let mut tip = 10_000;
        let enqueue_pair = async |old, tip| {
            let mut replies = Vec::new();
            for after in [old, tip] {
                let (reply, batch) = oneshot::channel();
                requests
                    .send(EventRequest {
                        opening_epoch: None,
                        after: Some(after),
                        reply,
                    })
                    .await?;
                replies.push(batch);
            }
            Ok::<_, eyre::Report>(replies)
        };
        let mut replies = enqueue_pair(old, tip).await?;
        let task = tokio::spawn(poll_events(receiver, move |after, _| {
            let after = after.unwrap_or_default();
            let (count, more) = if after < 10_000 {
                (replay_page, true)
            } else {
                (1, false)
            };
            std::future::ready(Ok(page(after + 1..=after + count, more)))
        }));
        for _ in 0..3 {
            let newest = replies
                .pop()
                .ok_or_else(|| eyre::eyre!("missing tip subscriber"))?;
            let oldest = replies
                .pop()
                .ok_or_else(|| eyre::eyre!("missing replay subscriber"))?;
            let (old_batch, tip_batch) = tokio::time::timeout(
                POLL_INTERVAL + Duration::from_millis(1),
                futures_util::future::try_join(oldest, newest),
            )
            .await??;
            old += replay_page;
            tip += 1;
            assert_eq!(
                old_batch?.last().map(|event| event.event_sequence),
                Some(old)
            );
            assert_eq!(
                tip_batch?.last().map(|event| event.event_sequence),
                Some(tip)
            );
            replies = enqueue_pair(old, tip).await?;
        }
        drop(replies);
        drop(requests);
        task.await?;
    }
    Ok(())
}

/// A replay after sequence 2 that meets corrupt event 3 ends with the
/// corruption, while a tail after sequence 100, which never reads event 3,
/// keeps waiting and then streams the next event.
#[tokio::test(start_paused = true)]
async fn a_corrupt_event_ends_only_the_streams_that_read_it() -> eyre::Result<()> {
    let (requests, receiver) = mpsc::channel(4);
    let mut replies = Vec::new();
    for after in [2, 100] {
        let (reply, batch) = oneshot::channel();
        requests
            .send(EventRequest {
                opening_epoch: None,
                after: Some(after),
                reply,
            })
            .await?;
        replies.push(batch);
    }
    let tail_reads = Arc::new(AtomicUsize::new(0));
    let reads = Arc::clone(&tail_reads);
    let task = tokio::spawn(poll_events(receiver, move |after, _| {
        std::future::ready(match after {
            Some(2) => Err(store(PostgresStoreError::ArtifactCorrupt {
                family: zinder_store::ArtifactFamily::MempoolEvent,
                reason: "mempool event 3 failed to decode".to_owned(),
            })),
            // The tail first finds nothing new, then the next event.
            _ if reads.fetch_add(1, Ordering::Relaxed) == 0 => Ok(page([], false)),
            _ => Ok(page([101], false)),
        })
    }));

    let tail = replies
        .pop()
        .ok_or_else(|| eyre::eyre!("missing tail subscriber"))?;
    let replay = replies
        .pop()
        .ok_or_else(|| eyre::eyre!("missing replay subscriber"))?;
    let replayed = replay.await?;
    assert!(
        matches!(
            &replayed,
            Err(PostgresMempoolFeedError::Store(error))
                if matches!(error.as_ref(), PostgresStoreError::ArtifactCorrupt { .. })
        ),
        "{replayed:?}"
    );
    let tailed = tail.await??;
    assert_eq!(
        tailed
            .iter()
            .map(|event| event.event_sequence)
            .collect::<Vec<_>>(),
        [101]
    );
    assert_eq!(tail_reads.load(Ordering::Relaxed), 2);
    drop(requests);
    task.await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn idle_streams_share_one_read_per_tick() -> eyre::Result<()> {
    const STREAMS: usize = 200;
    const TICKS: u32 = 10;
    let (requests, receiver) = mpsc::channel(QUEUED_REQUESTS);
    let feed = PostgresMempoolEventFeed { requests };
    let reads = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&reads);
    let poller = tokio::spawn(poll_events(receiver, move |_, _| {
        counted.fetch_add(1, Ordering::Relaxed);
        std::future::ready(Ok(PostgresMempoolEventPage::default()))
    }));
    let streams = (0..STREAMS)
        .map(|_| {
            let mut events = feed.events(Some(7), None);
            tokio::spawn(async move { events.next().await.is_some() })
        })
        .collect::<Vec<_>>();

    tokio::time::sleep(POLL_INTERVAL * TICKS).await;
    let idle_reads = reads.load(Ordering::Relaxed);
    assert!(
        (1..=usize::try_from(TICKS)? + 1).contains(&idle_reads),
        "{STREAMS} idle streams took {idle_reads} reads over {TICKS} ticks",
    );
    for stream in &streams {
        assert!(!stream.is_finished());
    }
    for stream in streams {
        stream.abort();
    }
    drop(feed);
    poller.await?;
    Ok(())
}

#[tokio::test]
async fn retry_recovers_transient_reads_and_stops_after_the_second_failure() {
    let error = || PostgresStoreError::Connect {
        operation: "reading mempool events",
        detail: "transient disconnect".to_owned(),
    };
    for recover in [true, false] {
        let mut calls = 0;
        let retried = read_with_retry(Some(10), None, &mut |after, _| {
            assert_eq!(after, Some(10));
            calls += 1;
            std::future::ready(if recover && calls == 2 {
                Ok(page([11], false))
            } else {
                Err(error())
            })
        })
        .await;
        assert_eq!(calls, 2);
        assert_eq!(retried.is_ok(), recover);
    }
}

#[tokio::test]
async fn poller_preserves_the_pool_retry_budget() {
    let operation = "reading mempool events";
    let serialization_failure = || PostgresStoreError::SerializationFailure {
        operation,
        detail: "serialization retry exhausted".to_owned(),
    };
    let deadline = || PostgresStoreError::ReadDeadlineElapsed { operation };
    for error in [
        &serialization_failure as &dyn Fn() -> PostgresStoreError,
        &deadline,
    ] {
        let mut calls = 0;
        let outcome = read_with_retry(Some(10), None, &mut |_, _| {
            calls += 1;
            std::future::ready(Err(error()))
        })
        .await;
        assert_eq!(calls, 1);
        assert!(outcome.is_err());
    }
}

#[test]
fn expired_cursor_only_fails_subscribers_below_retention() {
    let fetched = Err(store(PostgresStoreError::EventCursorExpired {
        event_sequence: 4,
        oldest_retained_sequence: 8,
    }));
    assert!(matches!(
        event_reply(Some(4), &fetched),
        Some(Err(PostgresMempoolFeedError::Store(error)))
            if matches!(*error, PostgresStoreError::EventCursorExpired { .. })
    ));
    assert!(event_reply(Some(7), &fetched).is_none());
}

#[test]
fn an_uncertified_tip_waits_until_the_grace_lapses() {
    for waiting in [
        PostgresStoreError::MempoolTipCertificationPending,
        PostgresStoreError::MempoolStreamEpochChanged,
    ] {
        assert!(event_reply(Some(4), &Err(store(waiting))).is_none());
    }
    assert!(matches!(
        event_reply(
            Some(4),
            &Err(PostgresMempoolFeedError::TipCertificationLapsed)
        ),
        Some(Err(PostgresMempoolFeedError::TipCertificationLapsed))
    ));
}

fn store(error: PostgresStoreError) -> PostgresMempoolFeedError {
    PostgresMempoolFeedError::Store(Arc::new(error))
}

fn page(sequences: impl IntoIterator<Item = u64>, more: bool) -> PostgresMempoolEventPage {
    PostgresMempoolEventPage {
        events: sequences.into_iter().map(event).collect(),
        more,
    }
}

fn event(sequence: u64) -> MempoolEventEnvelope {
    MempoolEventEnvelope {
        cursor: StreamCursorTokenV1::from_bytes(Vec::new()),
        event_sequence: sequence,
        source_observed_unix_millis: 0,
        event: MempoolEvent::Mined {
            transaction_id: TransactionId::from_bytes([0; 32]),
            mined_height: BlockHeight::new(1),
            block_hash: BlockHash::from_bytes([0; 32]),
        },
    }
}
