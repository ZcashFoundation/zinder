//! PostgreSQL-backed [`MempoolSurface`] implementation for lightwalletd serving.

use std::{collections::VecDeque, future::Future, num::NonZeroU32, sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::{future::join_all, stream::try_unfold};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use zinder_core::{ChainEpochId, TransactionId};
use zinder_postgres::{
    DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES, PostgresMempoolReader, PostgresMempoolSnapshotPage,
    PostgresMempoolTransactionLookup, PostgresStoreError,
};
use zinder_store::{MempoolEventEnvelope, StreamCursorTokenV1};

use super::surface::{
    MempoolEventEnvelopeStream, MempoolSnapshotPage, MempoolSurface, MempoolSurfaceError,
    MempoolTransactionLookup,
};

const POSTGRES_MEMPOOL_EVENT_BATCH_LIMIT: u32 = 256;
const POSTGRES_MEMPOOL_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Live mempool surface backed directly by [`PostgresMempoolReader`].
#[derive(Clone, Debug)]
pub(crate) struct PostgresMempoolSurface {
    reader: PostgresMempoolReader,
    events: mpsc::Sender<EventRequest>,
}

impl PostgresMempoolSurface {
    /// Starts the runtime's shared mempool event poller.
    pub(crate) fn spawn(
        reader: PostgresMempoolReader,
        cancel: CancellationToken,
    ) -> (Self, JoinHandle<()>) {
        let (events, requests) = mpsc::channel(64);
        let poll_reader = reader.clone();
        let task = tokio::spawn(async move {
            let _ = cancel
                .run_until_cancelled(poll_events(requests, |after, opening_epoch| {
                    let poll_reader = &poll_reader;
                    async move {
                        let limit = NonZeroU32::new(POSTGRES_MEMPOOL_EVENT_BATCH_LIMIT)
                            .unwrap_or(NonZeroU32::MIN);
                        match opening_epoch {
                            Some(epoch) => {
                                poll_reader.stream_events_after(after, limit, epoch).await
                            }
                            None => poll_reader.events_after(after, limit).await,
                        }
                    }
                }))
                .await;
        });
        (Self { reader, events }, task)
    }

    async fn read_snapshot_page(
        &self,
        max_entries: u32,
        continuation: Option<&StreamCursorTokenV1>,
    ) -> Result<PostgresMempoolSnapshotPage, MempoolSurfaceError> {
        let max_entries = NonZeroU32::new(max_entries).unwrap_or(NonZeroU32::MAX);
        let page = match continuation {
            Some(cursor) => {
                self.reader
                    .snapshot_page(
                        Some(cursor),
                        max_entries,
                        DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
                    )
                    .await
            }
            None => {
                self.reader
                    .snapshot_page_waiting_for_tip(max_entries, DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES)
                    .await
            }
        };
        page.map_err(|error| map_pg_mempool_error(&error))
    }
}

#[async_trait]
impl MempoolSurface for PostgresMempoolSurface {
    async fn mempool_snapshot_page(
        &self,
        max_entries: u32,
        from_cursor: Option<Vec<u8>>,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
        let continuation = from_cursor
            .filter(|bytes| !bytes.is_empty())
            .map(StreamCursorTokenV1::from_bytes);
        let page = self
            .read_snapshot_page(max_entries, continuation.as_ref())
            .await?;
        Ok(compat_snapshot_page(page))
    }

    async fn mempool_stream_snapshot_page(
        &self,
        max_entries: u32,
        cursor: Vec<u8>,
        opening_epoch: ChainEpochId,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
        let page = self
            .reader
            .stream_snapshot_page(
                &StreamCursorTokenV1::from_bytes(cursor),
                NonZeroU32::new(max_entries).unwrap_or(NonZeroU32::MAX),
                DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
                opening_epoch,
            )
            .await;
        match page {
            Err(PostgresStoreError::MempoolStreamEpochChanged) => std::future::pending().await,
            Ok(page) => Ok(compat_snapshot_page(page)),
            Err(error) => Err(map_pg_mempool_error(&error)),
        }
    }

    async fn open_mempool_stream(
        &self,
        max_entries: u32,
    ) -> Result<(MempoolSnapshotPage, MempoolEventEnvelopeStream), MempoolSurfaceError> {
        let page = self.read_snapshot_page(max_entries, None).await?;
        Ok(open_snapshot_stream(page, self.events.clone()))
    }

    async fn mempool_events(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
    ) -> Result<MempoolEventEnvelopeStream, MempoolSurfaceError> {
        let after_sequence = from_cursor
            .as_ref()
            .map(|token| self.reader.decode_event_cursor(token))
            .transpose()
            .map_err(|error| map_pg_mempool_error(&error))?;
        if after_sequence == Some(u64::MAX) {
            return Err(MempoolSurfaceError::CursorInvalid);
        }
        Ok(event_stream(self.events.clone(), after_sequence, None))
    }

    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
        let outcome = self
            .reader
            .transaction_lookup_if_certified(transaction_id)
            .await
            .map_err(|error| map_pg_mempool_error(&error))?;
        Ok(match outcome {
            PostgresMempoolTransactionLookup::Pending(entry) => {
                MempoolTransactionLookup::Pending(entry)
            }
            PostgresMempoolTransactionLookup::Absent { chain_epoch_id } => {
                MempoolTransactionLookup::Absent { chain_epoch_id }
            }
        })
    }
}

fn open_snapshot_stream(
    page: PostgresMempoolSnapshotPage,
    requests: mpsc::Sender<EventRequest>,
) -> (MempoolSnapshotPage, MempoolEventEnvelopeStream) {
    // A cursor token can be absent even when the log has advanced.
    // Carry the database sequence so pruning during the walk is detected.
    let events = event_stream(
        requests,
        Some(page.latest_sequence),
        Some(page.chain_epoch_id),
    );
    (compat_snapshot_page(page), events)
}

fn compat_snapshot_page(page: PostgresMempoolSnapshotPage) -> MempoolSnapshotPage {
    MempoolSnapshotPage {
        chain_epoch_id: page.chain_epoch_id,
        events_resume_cursor: page.events_resume_cursor,
        entries: page.entries,
        next_cursor: page.next_cursor.map(|cursor| cursor.as_bytes().to_vec()),
    }
}

fn event_stream(
    requests: mpsc::Sender<EventRequest>,
    after_sequence: Option<u64>,
    opening_epoch: Option<ChainEpochId>,
) -> MempoolEventEnvelopeStream {
    let state = EventPollState {
        requests,
        after_sequence,
        opening_epoch,
        batch: Arc::from([]),
        offset: 0,
    };
    Box::pin(try_unfold(state, next_polled_mempool_event))
}

type EventBatch = Arc<[MempoolEventEnvelope]>;

struct EventRequest {
    opening_epoch: Option<ChainEpochId>,
    after: Option<u64>,
    reply: oneshot::Sender<Result<EventBatch, MempoolSurfaceError>>,
}

struct EventPollState {
    requests: mpsc::Sender<EventRequest>,
    after_sequence: Option<u64>,
    opening_epoch: Option<ChainEpochId>,
    batch: EventBatch,
    offset: usize,
}

async fn next_polled_mempool_event(
    mut state: EventPollState,
) -> Result<Option<(MempoolEventEnvelope, EventPollState)>, MempoolSurfaceError> {
    if state.offset == state.batch.len() {
        state.batch = Arc::default();
        let (reply, batch) = oneshot::channel();
        state
            .requests
            .send(EventRequest {
                after: state.after_sequence,
                opening_epoch: state.opening_epoch,
                reply,
            })
            .await
            .map_err(|_| poller_unavailable())?;
        state.batch = batch.await.map_err(|_| poller_unavailable())??;
        state.offset = state
            .batch
            .partition_point(|event| Some(event.event_sequence) <= state.after_sequence);
    }
    let Some(envelope) = state.batch.get(state.offset).cloned() else {
        return Err(poller_unavailable());
    };
    state.offset += 1;
    state.after_sequence = Some(envelope.event_sequence);
    Ok(Some((envelope, state)))
}

fn poller_unavailable() -> MempoolSurfaceError {
    MempoolSurfaceError::Unavailable {
        reason: "PostgreSQL mempool poller stopped".to_owned(),
    }
}

async fn poll_events<Read, Batch>(mut requests: mpsc::Receiver<EventRequest>, mut read: Read)
where
    Read: FnMut(Option<u64>, Option<ChainEpochId>) -> Batch,
    Batch: Future<Output = Result<Vec<MempoolEventEnvelope>, PostgresStoreError>>,
{
    let mut pending = VecDeque::new();
    loop {
        pending.retain(|request: &EventRequest| !request.reply.is_closed());
        if pending.is_empty() {
            let Some(request) = requests.recv().await else {
                return;
            };
            pending.push_back(request);
        }
        // Drain the bounded queue once per tick, including matching requests
        // that arrived while the previous query was in flight.
        for _ in 0..requests.max_capacity() {
            let Ok(request) = requests.try_recv() else {
                break;
            };
            if !request.reply.is_closed() {
                pending.push_back(request);
            }
        }
        let scopes = pending
            .iter()
            .map(|request| request.opening_epoch)
            .collect::<std::collections::BTreeSet<_>>();
        for opening_epoch in scopes {
            poll_anchored(&mut pending, opening_epoch, &mut read).await;
            // An unanchored replay cannot validate any explicit cursor.
            if pending
                .iter()
                .any(|request| request.opening_epoch == opening_epoch && request.after.is_none())
            {
                poll_batch(&mut pending, None, opening_epoch, &mut read).await;
            }
        }
        tokio::time::sleep(POSTGRES_MEMPOOL_POLL_INTERVAL).await;
    }
}

async fn poll_anchored<Read, Batch>(
    pending: &mut VecDeque<EventRequest>,
    opening_epoch: Option<ChainEpochId>,
    read: &mut Read,
) where
    Read: FnMut(Option<u64>, Option<ChainEpochId>) -> Batch,
    Batch: Future<Output = Result<Vec<MempoolEventEnvelope>, PostgresStoreError>>,
{
    let Some(oldest) = pending
        .iter()
        .filter(|request| request.opening_epoch == opening_epoch)
        .filter_map(|request| request.after)
        .min()
    else {
        return;
    };
    let Some(covered_through) = poll_batch(pending, Some(oldest), opening_epoch, read).await else {
        return;
    };
    // One extra read per tick gives cursors beyond the first batch a turn.
    if let Some(position) = pending.iter().position(|request| {
        request.opening_epoch == opening_epoch
            && !request.reply.is_closed()
            && request.after.is_some_and(|after| after >= covered_through)
    }) {
        let after = pending[position].after;
        pending.rotate_left(position + 1);
        poll_batch(pending, after, opening_epoch, read).await;
    }
}

async fn poll_batch<Read, Batch>(
    pending: &mut VecDeque<EventRequest>,
    after: Option<u64>,
    opening_epoch: Option<ChainEpochId>,
    read: &mut Read,
) -> Option<u64>
where
    Read: FnMut(Option<u64>, Option<ChainEpochId>) -> Batch,
    Batch: Future<Output = Result<Vec<MempoolEventEnvelope>, PostgresStoreError>>,
{
    let subscribers_gone = join_all(
        pending
            .iter_mut()
            .filter(|request| request.can_use_batch(after, opening_epoch))
            .map(|request| request.reply.closed()),
    );
    let fetched = tokio::select! {
        biased;
        _ = subscribers_gone => return None,
        fetched = read_with_retry(after, opening_epoch, read) => fetched.map(EventBatch::from),
    };
    let covered_through = match &fetched {
        Ok(events) if events.len() == POSTGRES_MEMPOOL_EVENT_BATCH_LIMIT as usize => {
            events.last().map(|event| event.event_sequence)
        }
        Err(PostgresStoreError::EventCursorExpired {
            oldest_retained_sequence,
            ..
        }) => Some(oldest_retained_sequence.saturating_sub(1)),
        Ok(_) | Err(_) => None,
    };
    for _ in 0..pending.len() {
        let Some(request) = pending.pop_front() else {
            break;
        };
        if request.reply.is_closed() {
            continue;
        }
        let reply = if request.can_use_batch(after, opening_epoch) {
            event_reply(request.after, &fetched)
        } else {
            None
        };
        if let Some(reply) = reply {
            let _ = request.reply.send(reply);
        } else {
            pending.push_back(request);
        }
    }
    covered_through
}

impl EventRequest {
    fn can_use_batch(&self, after: Option<u64>, opening_epoch: Option<ChainEpochId>) -> bool {
        self.opening_epoch == opening_epoch
            && self.after.is_some() == after.is_some()
            && self.after >= after
    }
}

async fn read_with_retry<Read, Batch>(
    after: Option<u64>,
    opening_epoch: Option<ChainEpochId>,
    read: &mut Read,
) -> Result<Vec<MempoolEventEnvelope>, PostgresStoreError>
where
    Read: FnMut(Option<u64>, Option<ChainEpochId>) -> Batch,
    Batch: Future<Output = Result<Vec<MempoolEventEnvelope>, PostgresStoreError>>,
{
    match read(after, opening_epoch).await {
        Err(error)
            if !error.is_fatal_for_reader()
                && !matches!(
                    error,
                    PostgresStoreError::EventCursorExpired { .. }
                        | PostgresStoreError::EventCursorInvalid { .. }
                        | PostgresStoreError::MempoolUnavailable
                        | PostgresStoreError::MempoolTipCertificationPending
                        | PostgresStoreError::MempoolStreamEpochChanged
                        | PostgresStoreError::InvalidRequest { .. }
                        // The pool owns the serialization retry and read deadline.
                        | PostgresStoreError::SerializationFailure { .. }
                        | PostgresStoreError::ReadDeadlineElapsed { .. }
                        | PostgresStoreError::Cancelled
                ) =>
        {
            read(after, opening_epoch).await
        }
        outcome => outcome,
    }
}

fn event_reply(
    after: Option<u64>,
    fetched: &Result<EventBatch, PostgresStoreError>,
) -> Option<Result<EventBatch, MempoolSurfaceError>> {
    match fetched {
        Ok(events)
            if events
                .last()
                .is_some_and(|last| Some(last.event_sequence) > after) =>
        {
            Some(Ok(Arc::clone(events)))
        }
        Ok(_)
        | Err(
            PostgresStoreError::MempoolTipCertificationPending
            | PostgresStoreError::MempoolStreamEpochChanged,
        ) => None,
        Err(PostgresStoreError::EventCursorExpired {
            oldest_retained_sequence,
            ..
        }) if after.is_some_and(|seq| seq.saturating_add(1) >= *oldest_retained_sequence) => None,
        Err(error) => Some(Err(map_pg_mempool_error(error))),
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "PostgresStoreError is #[non_exhaustive]"
)]
fn map_pg_mempool_error(error: &PostgresStoreError) -> MempoolSurfaceError {
    match error {
        PostgresStoreError::EventCursorInvalid { .. } => MempoolSurfaceError::CursorInvalid,
        PostgresStoreError::EventCursorExpired { .. }
        | PostgresStoreError::SnapshotCursorExpired => MempoolSurfaceError::CursorExpired,
        _ => MempoolSurfaceError::Unavailable {
            reason: error.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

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
            std::future::ready(Ok(vec![event(3), event(4)]))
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

    #[tokio::test(start_paused = true)]
    async fn opening_uses_the_snapshot_sequence_even_without_a_cursor_token() -> eyre::Result<()> {
        use tokio_stream::StreamExt as _;

        for anchor in [0, 40] {
            let (requests, receiver) = mpsc::channel(1);
            let page = PostgresMempoolSnapshotPage {
                chain_epoch_id: zinder_core::ChainEpochId::new(1),
                events_resume_cursor: None,
                entries: Vec::new(),
                next_cursor: None,
                snapshot_age_millis: 0,
                latest_sequence: anchor,
            };
            let started = tokio::time::Instant::now();
            let (page, mut events) = open_snapshot_stream(page, requests);
            assert_eq!(page.entries, []);
            assert_eq!(started.elapsed(), Duration::ZERO);

            // Simulate pruning while a snapshot consumer was paused.
            let task = tokio::spawn(poll_events(receiver, move |after, _| {
                assert_eq!(after, Some(anchor));
                std::future::ready(Err(PostgresStoreError::EventCursorExpired {
                    event_sequence: anchor,
                    oldest_retained_sequence: anchor + 2,
                }))
            }));
            assert!(matches!(
                events.next().await,
                Some(Err(MempoolSurfaceError::CursorExpired))
            ));
            drop(events);
            task.await?;
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_tip_subscriber_progresses_during_sustained_old_cursor_replay() -> eyre::Result<()> {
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
        let task = tokio::spawn(poll_events(receiver, |after, _| {
            let after = after.unwrap_or_default();
            let limit = if after < 10_000 {
                u64::from(POSTGRES_MEMPOOL_EVENT_BATCH_LIMIT)
            } else {
                1
            };
            std::future::ready(Ok((after + 1..=after + limit).map(event).collect()))
        }));
        for _ in 0..3 {
            let newest = replies
                .pop()
                .ok_or_else(|| eyre::eyre!("missing tip subscriber"))?;
            let oldest = replies
                .pop()
                .ok_or_else(|| eyre::eyre!("missing replay subscriber"))?;
            let (old_batch, tip_batch) = tokio::time::timeout(
                POSTGRES_MEMPOOL_POLL_INTERVAL + Duration::from_millis(1),
                futures_util::future::try_join(oldest, newest),
            )
            .await??;
            old += u64::from(POSTGRES_MEMPOOL_EVENT_BATCH_LIMIT);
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
                    Ok(vec![event(11)])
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

    fn event(sequence: u64) -> MempoolEventEnvelope {
        MempoolEventEnvelope {
            cursor: StreamCursorTokenV1::from_bytes(Vec::new()),
            event_sequence: sequence,
            source_observed_unix_millis: 0,
            event: zinder_store::MempoolEvent::Mined {
                transaction_id: TransactionId::from_bytes([0; 32]),
                mined_height: zinder_core::BlockHeight::new(1),
                block_hash: zinder_core::BlockHash::from_bytes([0; 32]),
            },
        }
    }

    #[test]
    fn expired_cursor_only_fails_subscribers_below_retention() {
        let fetched = Err(PostgresStoreError::EventCursorExpired {
            event_sequence: 4,
            oldest_retained_sequence: 8,
        });
        assert!(matches!(
            event_reply(Some(4), &fetched),
            Some(Err(MempoolSurfaceError::CursorExpired))
        ));
        assert!(event_reply(Some(7), &fetched).is_none());
    }

    #[test]
    fn postgres_mempool_errors_map_to_surface_vocabulary() {
        assert!(matches!(
            map_pg_mempool_error(&PostgresStoreError::EventCursorInvalid { reason: "bad" }),
            MempoolSurfaceError::CursorInvalid
        ));
        assert!(matches!(
            map_pg_mempool_error(&PostgresStoreError::EventCursorExpired {
                event_sequence: 1,
                oldest_retained_sequence: 5,
            }),
            MempoolSurfaceError::CursorExpired
        ));
        assert!(matches!(
            map_pg_mempool_error(&PostgresStoreError::MempoolUnavailable),
            MempoolSurfaceError::Unavailable { .. }
        ));
    }
}
