//! PostgreSQL-backed [`MempoolSurface`] implementation for lightwalletd serving.

use std::{future::Future, num::NonZeroU32, sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::{future::join_all, stream::try_unfold};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use zinder_core::TransactionId;
use zinder_postgres::{
    DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES, PostgresMempoolReader, PostgresMempoolTransactionLookup,
    PostgresStoreError,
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
                .run_until_cancelled(poll_events(requests, |after| {
                    poll_reader.events_after(
                        after,
                        NonZeroU32::new(POSTGRES_MEMPOOL_EVENT_BATCH_LIMIT)
                            .unwrap_or(NonZeroU32::MIN),
                    )
                }))
                .await;
        });
        (Self { reader, events }, task)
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
        let max_entries = NonZeroU32::new(max_entries).unwrap_or(NonZeroU32::MAX);
        let page = self
            .reader
            .snapshot_page(
                continuation.as_ref(),
                max_entries,
                DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
            )
            .await
            .map_err(|error| map_pg_mempool_error(&error))?;
        Ok(MempoolSnapshotPage {
            chain_epoch_id: page.chain_epoch_id,
            events_resume_cursor: page.events_resume_cursor,
            entries: page.entries,
            next_cursor: page.next_cursor.map(|cursor| cursor.as_bytes().to_vec()),
        })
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
        let state = EventPollState {
            requests: self.events.clone(),
            after_sequence,
            batch: Arc::from([]),
            offset: 0,
        };
        Ok(Box::pin(try_unfold(state, next_polled_mempool_event)))
    }

    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
        let outcome = self
            .reader
            .transaction_lookup(transaction_id)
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

type EventBatch = Arc<[MempoolEventEnvelope]>;

struct EventRequest {
    after: Option<u64>,
    reply: oneshot::Sender<Result<EventBatch, MempoolSurfaceError>>,
}

struct EventPollState {
    requests: mpsc::Sender<EventRequest>,
    after_sequence: Option<u64>,
    batch: EventBatch,
    offset: usize,
}

async fn next_polled_mempool_event(
    mut state: EventPollState,
) -> Result<Option<(MempoolEventEnvelope, EventPollState)>, MempoolSurfaceError> {
    if state.offset == state.batch.len() {
        let (reply, batch) = oneshot::channel();
        state
            .requests
            .send(EventRequest {
                after: state.after_sequence,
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
    Read: FnMut(Option<u64>) -> Batch,
    Batch: Future<Output = Result<Vec<MempoolEventEnvelope>, PostgresStoreError>>,
{
    let mut pending = Vec::new();
    loop {
        pending.retain(|request: &EventRequest| !request.reply.is_closed());
        if pending.is_empty() {
            let Some(request) = requests.recv().await else {
                return;
            };
            pending.push(request);
        }
        // Drain the bounded queue once per tick, including matching requests
        // that arrived while the previous query was in flight.
        for _ in 0..requests.max_capacity() {
            let Ok(request) = requests.try_recv() else {
                break;
            };
            if !request.reply.is_closed() {
                pending.push(request);
            }
        }
        // Reads from the oldest retained row have no expiry check. Keep them
        // separate from explicit cursors, which must be checked for expiry.
        for anchored in [true, false] {
            let first = pending
                .iter()
                .filter(|request| request.after.is_some() == anchored)
                .map(|request| request.after)
                .min();
            if let Some(after) = first {
                let subscribers_gone = join_all(
                    pending
                        .iter_mut()
                        .filter(|request| request.after.is_some() == anchored)
                        .map(|request| request.reply.closed()),
                );
                let fetched = tokio::select! {
                    biased;
                    _ = subscribers_gone => continue,
                    fetched = read(after) => fetched.map(Arc::from),
                };
                fan_out_events(&mut pending, anchored, &fetched);
            }
        }
        tokio::time::sleep(POSTGRES_MEMPOOL_POLL_INTERVAL).await;
    }
}

fn fan_out_events(
    pending: &mut Vec<EventRequest>,
    anchored: bool,
    fetched: &Result<EventBatch, PostgresStoreError>,
) {
    let mut index = 0;
    while let Some(request) = pending.get(index) {
        if request.reply.is_closed() {
            pending.swap_remove(index);
            continue;
        }
        let reply = if request.after.is_some() == anchored {
            event_reply(request.after, fetched)
        } else {
            None
        };
        if let Some(reply) = reply {
            let _ = pending.swap_remove(index).reply.send(reply);
        } else {
            index += 1;
        }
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
        Ok(_) => None,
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
                after: Some(2),
                reply: first,
            })
            .await?;
        requests
            .send(EventRequest {
                after: Some(3),
                reply: second,
            })
            .await?;
        let started = tokio::time::Instant::now();
        let reads = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let read_cursors = Arc::clone(&reads);
        let task = tokio::spawn(poll_events(receiver, move |after| {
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
    async fn dropping_the_last_subscriber_cancels_the_in_flight_read() -> eyre::Result<()> {
        let (requests, receiver) = mpsc::channel(1);
        let (reply, batch) = oneshot::channel();
        requests
            .send(EventRequest {
                after: Some(2),
                reply,
            })
            .await?;
        let (started, read_started) = oneshot::channel();
        let (cancelled, read_cancelled) = oneshot::channel::<()>();
        let mut hooks = Some((started, cancelled));
        let task = tokio::spawn(poll_events(receiver, move |_| {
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
