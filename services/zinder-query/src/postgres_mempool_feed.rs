//! One poller per process for a `PostgreSQL` writer's mempool event log.

use std::{
    collections::{BTreeSet, VecDeque},
    future::Future,
    num::NonZeroU32,
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use futures_util::{
    future::join_all,
    stream::{Stream, try_unfold},
};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use zinder_core::ChainEpochId;
use zinder_postgres::{PostgresMempoolEventPage, PostgresMempoolReader, PostgresStoreError};
use zinder_store::MempoolEventEnvelope;

/// The most events one read returns. The reader returns fewer once their
/// stored envelopes reach its byte budget.
const EVENT_BATCH_LIMIT: NonZeroU32 = NonZeroU32::MIN.saturating_add(255);
const POLL_INTERVAL: Duration = Duration::from_millis(250);
const QUEUED_REQUESTS: usize = 64;

/// Mempool events in log order. The stream ends after its first error.
pub type PostgresMempoolEvents =
    Pin<Box<dyn Stream<Item = Result<MempoolEventEnvelope, PostgresMempoolFeedError>> + Send>>;

/// Why a [`PostgresMempoolEventFeed`] stream ended.
#[derive(Clone, Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresMempoolFeedError {
    /// The store refused or failed the read. Every stream the read served
    /// shares the error, except that a corrupt event ends only the streams
    /// whose cursor the failed read started from.
    #[error(transparent)]
    Store(Arc<PostgresStoreError>),
    /// The writer has not certified its visible tip within the feed's
    /// tip-transition grace.
    #[error("the live mempool has not certified the visible tip within the tip-transition grace")]
    TipCertificationLapsed,
    /// The feed's poller stopped.
    #[error("PostgreSQL mempool poller stopped")]
    Stopped,
}

/// A process's shared reader of a `PostgreSQL` writer's mempool event log.
///
/// The poller reads once per tick for all streams that wait at the same
/// cursor and opening epoch, and gives one stream beyond a full or
/// byte-truncated page its own read, so an idle mempool costs a bounded
/// number of reads however many streams are open.
#[derive(Clone, Debug)]
pub struct PostgresMempoolEventFeed {
    requests: mpsc::Sender<EventRequest>,
}

impl PostgresMempoolEventFeed {
    /// Starts the poller, which stops when `cancel` fires or every feed and
    /// stream is dropped.
    ///
    /// While the writer has not certified a new visible tip, streams wait.
    /// With a `tip_transition_grace`, they fail with
    /// [`PostgresMempoolFeedError::TipCertificationLapsed`] once the tip has
    /// gone uncertified that long.
    #[must_use]
    pub fn spawn(
        reader: PostgresMempoolReader,
        tip_transition_grace: Option<Duration>,
        cancel: CancellationToken,
    ) -> (Self, JoinHandle<()>) {
        let (requests, receiver) = mpsc::channel(QUEUED_REQUESTS);
        let task = tokio::spawn(async move {
            let _stopped = cancel
                .run_until_cancelled(poll_events(receiver, |after, opening_epoch| {
                    let reader = &reader;
                    async move {
                        let read = read_with_retry(after, opening_epoch, &mut |after, epoch| {
                            read_events(reader, after, epoch)
                        })
                        .await;
                        lapse_after_grace(reader, read, tip_transition_grace).await
                    }
                }))
                .await;
        });
        (Self { requests }, task)
    }

    /// Streams the events after `after_sequence`, or from the oldest retained
    /// event, waiting for new events once the stream has caught up.
    ///
    /// With an `opening_epoch`, the stream reads only events of that
    /// canonical epoch and waits once the visible tip moves past it.
    pub fn events(
        &self,
        after_sequence: Option<u64>,
        opening_epoch: Option<ChainEpochId>,
    ) -> PostgresMempoolEvents {
        let state = EventPollState {
            requests: self.requests.clone(),
            after_sequence,
            opening_epoch,
            batch: Arc::from([]),
            offset: 0,
        };
        Box::pin(try_unfold(state, next_polled_mempool_event))
    }
}

async fn read_events(
    reader: &PostgresMempoolReader,
    after: Option<u64>,
    opening_epoch: Option<ChainEpochId>,
) -> Result<PostgresMempoolEventPage, PostgresStoreError> {
    match opening_epoch {
        Some(epoch) => {
            reader
                .stream_events_after(after, EVENT_BATCH_LIMIT, epoch)
                .await
        }
        None => reader.events_after(after, EVENT_BATCH_LIMIT).await,
    }
}

/// Fails an uncertified-tip read once the tip has gone uncertified for
/// `grace`, probing once per read rather than once per stream.
async fn lapse_after_grace(
    reader: &PostgresMempoolReader,
    read: Result<PostgresMempoolEventPage, PostgresStoreError>,
    grace: Option<Duration>,
) -> Result<PostgresMempoolEventPage, PostgresMempoolFeedError> {
    let store = |error| PostgresMempoolFeedError::Store(Arc::new(error));
    match (read, grace) {
        (Err(PostgresStoreError::MempoolTipCertificationPending), Some(grace)) => {
            match reader.uncertified_for().await {
                Ok(Some(uncertified)) if uncertified >= grace => {
                    Err(PostgresMempoolFeedError::TipCertificationLapsed)
                }
                Ok(_) => Err(store(PostgresStoreError::MempoolTipCertificationPending)),
                Err(probe_error) => Err(store(probe_error)),
            }
        }
        (read, _) => read.map_err(store),
    }
}

type EventBatch = Arc<[MempoolEventEnvelope]>;
type FetchedEvents = Result<PostgresMempoolEventPage, PostgresMempoolFeedError>;

struct EventRequest {
    opening_epoch: Option<ChainEpochId>,
    after: Option<u64>,
    reply: oneshot::Sender<Result<EventBatch, PostgresMempoolFeedError>>,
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
) -> Result<Option<(MempoolEventEnvelope, EventPollState)>, PostgresMempoolFeedError> {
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
            .map_err(|_| PostgresMempoolFeedError::Stopped)?;
        state.batch = batch
            .await
            .map_err(|_| PostgresMempoolFeedError::Stopped)??;
        state.offset = state
            .batch
            .partition_point(|event| Some(event.event_sequence) <= state.after_sequence);
    }
    let Some(envelope) = state.batch.get(state.offset).cloned() else {
        return Err(PostgresMempoolFeedError::Stopped);
    };
    state.offset += 1;
    state.after_sequence = Some(envelope.event_sequence);
    Ok(Some((envelope, state)))
}

async fn poll_events<Read, Batch>(mut requests: mpsc::Receiver<EventRequest>, mut read: Read)
where
    Read: FnMut(Option<u64>, Option<ChainEpochId>) -> Batch,
    Batch: Future<Output = FetchedEvents>,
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
            .collect::<BTreeSet<_>>();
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
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn poll_anchored<Read, Batch>(
    pending: &mut VecDeque<EventRequest>,
    opening_epoch: Option<ChainEpochId>,
    read: &mut Read,
) where
    Read: FnMut(Option<u64>, Option<ChainEpochId>) -> Batch,
    Batch: Future<Output = FetchedEvents>,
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

/// Reads one batch and replies to every request it serves, returning the
/// last sequence the batch covers when the log continues past it.
async fn poll_batch<Read, Batch>(
    pending: &mut VecDeque<EventRequest>,
    after: Option<u64>,
    opening_epoch: Option<ChainEpochId>,
    read: &mut Read,
) -> Option<u64>
where
    Read: FnMut(Option<u64>, Option<ChainEpochId>) -> Batch,
    Batch: Future<Output = FetchedEvents>,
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
        fetched = read(after, opening_epoch) => fetched,
    };
    let covered_through = match &fetched {
        Ok(page) if page.more => page.events.last().map(|event| event.event_sequence),
        Ok(_) => None,
        Err(error) => oldest_retained_sequence(error).map(|oldest| oldest.saturating_sub(1)),
    };
    let fetched = fetched.map(|page| EventBatch::from(page.events));
    let failed_on_a_row = failed_on_a_read_row(&fetched);
    for _ in 0..pending.len() {
        let Some(request) = pending.pop_front() else {
            break;
        };
        if request.reply.is_closed() {
            continue;
        }
        // A stream past the read's cursor may never reach a damaged row, so
        // it keeps waiting and reads from its own cursor on a later tick.
        let reply = if request.can_use_batch(after, opening_epoch)
            && (request.after == after || !failed_on_a_row)
        {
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
) -> Result<PostgresMempoolEventPage, PostgresStoreError>
where
    Read: FnMut(Option<u64>, Option<ChainEpochId>) -> Batch,
    Batch: Future<Output = Result<PostgresMempoolEventPage, PostgresStoreError>>,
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
                        | PostgresStoreError::UpstreamTipRegressed { .. }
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

/// Whether a read failed on one of the rows it read rather than on the store,
/// so the failure belongs only to streams that have to read that row.
fn failed_on_a_read_row(fetched: &Result<EventBatch, PostgresMempoolFeedError>) -> bool {
    matches!(
        fetched,
        Err(PostgresMempoolFeedError::Store(error))
            if matches!(error.as_ref(), PostgresStoreError::ArtifactCorrupt { .. })
    )
}

/// The reply a request waiting after `after` takes from a batch, or `None`
/// while it keeps waiting.
fn event_reply(
    after: Option<u64>,
    fetched: &Result<EventBatch, PostgresMempoolFeedError>,
) -> Option<Result<EventBatch, PostgresMempoolFeedError>> {
    match fetched {
        Ok(events)
            if events
                .last()
                .is_some_and(|last| Some(last.event_sequence) > after) =>
        {
            Some(Ok(Arc::clone(events)))
        }
        Ok(_) => None,
        Err(error) if keeps_waiting(after, error) => None,
        Err(error) => Some(Err(error.clone())),
    }
}

/// Whether a request waiting after `after` outlasts a failed read: an
/// uncertified or moved tip, or a cursor older than its own that expired.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "PostgresStoreError is #[non_exhaustive]; every other failure ends the stream"
)]
fn keeps_waiting(after: Option<u64>, error: &PostgresMempoolFeedError) -> bool {
    let PostgresMempoolFeedError::Store(error) = error else {
        return false;
    };
    match error.as_ref() {
        PostgresStoreError::MempoolTipCertificationPending
        | PostgresStoreError::MempoolStreamEpochChanged => true,
        PostgresStoreError::EventCursorExpired {
            oldest_retained_sequence,
            ..
        } => after.is_some_and(|sequence| sequence.saturating_add(1) >= *oldest_retained_sequence),
        _ => false,
    }
}

fn oldest_retained_sequence(error: &PostgresMempoolFeedError) -> Option<u64> {
    if let PostgresMempoolFeedError::Store(error) = error
        && let PostgresStoreError::EventCursorExpired {
            oldest_retained_sequence,
            ..
        } = error.as_ref()
    {
        Some(*oldest_retained_sequence)
    } else {
        None
    }
}

#[cfg(test)]
mod tests;
