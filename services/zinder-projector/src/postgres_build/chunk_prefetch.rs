//! One-chunk-ahead canonical prefetch for the PostgreSQL wallet cold build.
//!
//! The cold build replays canonical heights in fixed chunks. Loading a chunk is
//! canonical I/O (PostgreSQL rows and `.zseg` segment reads) that does not
//! depend on wallet state, so the build loads chunk `N + 1` while chunk `N` is
//! planned and committed. The pipeline holds a single slot: chunk `N + 2` starts
//! loading only after the sink has taken chunk `N + 1`, so at most one load is
//! ever in flight and at most one loaded chunk waits for the sink.
//!
//! The sink still receives chunks in ascending, contiguous order and runs every
//! order-dependent check (heights, parent-hash continuity) itself. A failed load
//! surfaces only when the sink would have consumed that chunk, after every
//! earlier chunk has committed. No load starts once the build has observed
//! cancellation or a sink that can no longer commit, and while the build waits
//! for a chunk it checks both every [`STOP_POLL_INTERVAL`] instead of waiting
//! for the load to finish. Returning early for any reason (cancellation, a lost
//! writer fence, a failed apply, a failed load) asks the in-flight load to
//! stop, waits up to [`PREFETCH_DRAIN_GRACE`] for it, and aborts it after that.
//!
//! A load reads its whole chunk in one canonical read, so the chunk is planned
//! once, then digests it through [`load_and_digest`]. The digests run on a
//! blocking worker in sections that each check for a stop, so a prefetch never
//! occupies a runtime worker while the sink's planning transaction is open and
//! a stopped load digests at most one more section.

use std::{
    future::Future,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::{task::JoinError, time::MissedTickBehavior};
use tokio_util::task::AbortOnDropHandle;
use zinder_core::{BlockHeight, BlockHeightRange};

use super::{PostgresWalletBuildError, check_cancelled};

/// How long a build that returns early waits for its in-flight prefetch to
/// stop before aborting the load's task.
///
/// The build first asks the load to stop. The load checks that request before
/// its canonical read and between digest sections, so a load asked to stop
/// during its read ends once the read returns, and one asked during its digests
/// ends after the current section. Waiting for that work keeps it from reading the store
/// after the build releases its writer fence. A read still waiting on
/// PostgreSQL or the blob store can take much longer: one HTTP range request
/// may make four 30-second attempts. Five seconds lets a decode in progress
/// finish while keeping the early return well inside the 30-second stop grace
/// the deployment manifests give the process, which still has to release the
/// writer fence and shut down its other tasks.
pub(super) const PREFETCH_DRAIN_GRACE: Duration = Duration::from_secs(5);

/// How often the build checks for cancellation and a lost writer fence while
/// it waits for a chunk load.
///
/// A stop is therefore noticed within this interval of arriving, however long
/// the load would still take, and the build then drains the load within
/// [`PREFETCH_DRAIN_GRACE`]. Both checks only read in-memory state.
pub(super) const STOP_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Asks an in-flight load to stop before its next step.
///
/// The build holds one clone and the load another. Setting it never
/// interrupts a read, decode, or digest already running.
#[derive(Clone, Debug, Default)]
pub(super) struct LoadCancellation(Arc<AtomicBool>);

impl LoadCancellation {
    /// Asks the load to stop before its next step.
    fn request(&self) {
        self.0.store(true, Ordering::Release);
    }

    /// Fails with [`PostgresWalletBuildError::Cancelled`] once a stop was requested.
    fn check(&self) -> Result<(), PostgresWalletBuildError> {
        if self.0.load(Ordering::Acquire) {
            return Err(PostgresWalletBuildError::Cancelled);
        }
        Ok(())
    }
}

/// Loads one canonical chunk independently of wallet state.
pub(super) trait CanonicalChunkSource {
    /// Loaded chunk handed to the sink.
    type Chunk: Send + 'static;

    /// Starts loading `range`. The returned future owns everything it needs so
    /// it can run on its own task while the sink applies the previous chunk,
    /// and it should stop with [`PostgresWalletBuildError::Cancelled`] at its
    /// next step once `cancel` is requested. The build does not rely on that:
    /// it stops waiting for the load on its own and aborts it after the drain
    /// grace.
    fn load(
        &self,
        range: BlockHeightRange,
        cancel: LoadCancellation,
    ) -> impl Future<Output = Result<Self::Chunk, PostgresWalletBuildError>> + Send + 'static;
}

/// How many blocks a load digests between two checks of its
/// [`LoadCancellation`].
const DIGEST_SECTION_BLOCKS: usize = 64;

/// Runs `read`, then digests every block it returned, checking `cancel` before
/// the read and before every [`DIGEST_SECTION_BLOCKS`] digests.
///
/// `read` fetches a whole chunk's facts in height order, so the chunk is
/// planned in one canonical read. `digest` turns one block's facts into its
/// loaded form; it runs on a blocking worker, so the hashing never holds a
/// runtime worker. A stop requested during the read takes effect when the read
/// ends, since a blocking decode inside `read` cannot be interrupted. A stop
/// requested during the digests, including before a queued blocking worker
/// starts them, ends them within one section, which bounds the work a stopped
/// load still does after its build returns.
pub(super) async fn load_and_digest<Facts, Loaded, Read, Digest>(
    cancel: &LoadCancellation,
    read: Read,
    digest: Digest,
) -> Result<Vec<Option<Loaded>>, PostgresWalletBuildError>
where
    Facts: Send + 'static,
    Loaded: Send + 'static,
    Read: Future<Output = Result<Vec<Option<Facts>>, PostgresWalletBuildError>>,
    Digest: Fn(Facts) -> Loaded + Send + 'static,
{
    cancel.check()?;
    let facts = read.await?;
    cancel.check()?;
    let cancel = cancel.clone();
    joined(
        tokio::task::spawn_blocking(move || {
            let mut loaded = Vec::with_capacity(facts.len());
            let mut remaining = facts.into_iter().peekable();
            while remaining.peek().is_some() {
                cancel.check()?;
                loaded.extend(
                    remaining
                        .by_ref()
                        .take(DIGEST_SECTION_BLOCKS)
                        .map(|maybe_facts| maybe_facts.map(&digest)),
                );
            }
            Ok(loaded)
        })
        .await,
    )?
}

/// Unwraps a joined task's outcome. A panic resumes on the caller, as it would
/// have had the work run inline; only runtime shutdown cancels a task whose
/// handle is still held.
fn joined<T>(outcome: Result<T, JoinError>) -> Result<T, PostgresWalletBuildError> {
    match outcome {
        Ok(output) => Ok(output),
        Err(join_error) if join_error.is_panic() => {
            std::panic::resume_unwind(join_error.into_panic())
        }
        Err(_) => Err(PostgresWalletBuildError::Cancelled),
    }
}

/// Validates and applies loaded chunks in ascending height order.
pub(super) trait CanonicalChunkSink {
    /// Loaded chunk this sink accepts.
    type Chunk;

    /// Fails once the sink can no longer commit, for example after losing its
    /// writer fence. The driver checks it before starting any load, while it
    /// waits for a load, and before every [`CanonicalChunkSink::apply`]. It
    /// must only read in-memory state.
    fn ensure_writable(&self) -> Result<(), PostgresWalletBuildError>;

    /// Validates and commits `chunk`, which covers exactly `range`.
    fn apply(
        &mut self,
        range: BlockHeightRange,
        chunk: Self::Chunk,
    ) -> impl Future<Output = Result<(), PostgresWalletBuildError>> + Send;
}

/// Ascending, contiguous chunks of at most `step` blocks covering a phase range.
#[derive(Clone, Debug)]
pub(super) struct ChunkRanges {
    next_start: Option<u32>,
    end: u32,
    step: u32,
}

impl ChunkRanges {
    pub(super) const fn new(phase_range: BlockHeightRange, step: NonZeroU32) -> Self {
        Self {
            next_start: Some(phase_range.start.value()),
            end: phase_range.end.value(),
            step: step.get(),
        }
    }
}

impl Iterator for ChunkRanges {
    type Item = BlockHeightRange;

    fn next(&mut self) -> Option<BlockHeightRange> {
        let start = self.next_start.filter(|start| *start <= self.end)?;
        let chunk_end = start.saturating_add(self.step - 1).min(self.end);
        self.next_start = chunk_end.checked_add(1);
        Some(BlockHeightRange::inclusive(
            BlockHeight::new(start),
            BlockHeight::new(chunk_end),
        ))
    }
}

/// Feeds every chunk in `ranges` to `sink`, loading the next chunk while the
/// current one is applied.
///
/// The build checks cancellation and [`CanonicalChunkSink::ensure_writable`]
/// before it starts each load, every [`STOP_POLL_INTERVAL`] while it waits for
/// a chunk, and right after a chunk arrives, so a stop observed at any point
/// starts no further canonical I/O and a slow load cannot hold the build past
/// a stop.
///
/// Every return path, including cancellation, a lost fence, and a failed apply
/// or load, asks the in-flight load to stop, waits up to
/// [`PREFETCH_DRAIN_GRACE`] for it, and discards its result. A load that stops
/// within that grace has ended before the build returns and releases its
/// writer fence. Past the grace the build aborts the load's task, which stops
/// its PostgreSQL reads and blob-store retries at their next await. A
/// settled-segment decode already running on a blocking worker cannot be
/// cancelled: that one chunk's decode runs to completion after the build has
/// returned, reading only the canonical store and writing nothing, unless the
/// process is terminated first at shutdown. Digests already running on a
/// blocking worker see the stop request and end after their current section.
/// Dropping the returned future instead aborts the load's task without waiting.
pub(super) async fn replay_chunks_one_ahead<Source, Sink>(
    source: &Source,
    ranges: ChunkRanges,
    sink: &mut Sink,
    cancelled: &(dyn Fn() -> bool + Send + Sync),
) -> Result<(), PostgresWalletBuildError>
where
    Source: CanonicalChunkSource + Sync,
    Sink: CanonicalChunkSink<Chunk = Source::Chunk> + Send + Sync,
{
    replay_chunks_with_drain_grace(source, ranges, sink, cancelled, PREFETCH_DRAIN_GRACE).await
}

/// [`replay_chunks_one_ahead`] with the drain grace as a parameter, so tests
/// can abandon a stuck load without waiting the production grace.
async fn replay_chunks_with_drain_grace<Source, Sink>(
    source: &Source,
    ranges: ChunkRanges,
    sink: &mut Sink,
    cancelled: &(dyn Fn() -> bool + Send + Sync),
    drain_grace: Duration,
) -> Result<(), PostgresWalletBuildError>
where
    Source: CanonicalChunkSource + Sync,
    Sink: CanonicalChunkSink<Chunk = Source::Chunk> + Send + Sync,
{
    let mut in_flight: Option<InFlightChunk<Source::Chunk>> = None;
    let outcome = replay_into_sink(source, ranges, sink, cancelled, &mut in_flight).await;
    if let Some(load) = in_flight.take() {
        load.drain(drain_grace).await;
    }
    outcome
}

/// Runs the one-ahead loop, leaving any load still in flight in `in_flight`
/// for the caller to drain, whether it was prefetched or is the chunk the
/// build was waiting for.
async fn replay_into_sink<Source, Sink>(
    source: &Source,
    ranges: ChunkRanges,
    sink: &mut Sink,
    cancelled: &(dyn Fn() -> bool + Send + Sync),
    in_flight: &mut Option<InFlightChunk<Source::Chunk>>,
) -> Result<(), PostgresWalletBuildError>
where
    Source: CanonicalChunkSource + Sync,
    Sink: CanonicalChunkSink<Chunk = Source::Chunk> + Send + Sync,
{
    let mut ranges = ranges.peekable();
    while let Some(range) = ranges.next() {
        // Before this chunk's own load, when nothing was prefetched for it.
        ensure_may_continue(sink, cancelled)?;
        let load = in_flight.get_or_insert_with(|| InFlightChunk::start(source, range));
        load.ensure_range(range)?;
        // A stop observed while waiting leaves the load in `in_flight`.
        let loaded = load.wait_unless_stopped(sink, cancelled).await?;
        // The load's task has completed, so nothing is left to drain.
        *in_flight = None;
        let chunk = loaded?;
        // A stop that arrived while this chunk loaded must not start the next.
        ensure_may_continue(sink, cancelled)?;
        *in_flight = ranges
            .peek()
            .map(|&next_range| InFlightChunk::start(source, next_range));
        sink.apply(range, chunk).await?;
    }
    Ok(())
}

/// Fails when the build was cancelled or `sink` can no longer commit.
fn ensure_may_continue<Sink: CanonicalChunkSink>(
    sink: &Sink,
    cancelled: &(dyn Fn() -> bool + Send + Sync),
) -> Result<(), PostgresWalletBuildError> {
    check_cancelled(cancelled)?;
    sink.ensure_writable()
}

/// One chunk load running on its own task. The build drains it with
/// [`InFlightChunk::drain`]; dropping it aborts the task as a last resort.
struct InFlightChunk<Chunk> {
    range: BlockHeightRange,
    cancel: LoadCancellation,
    task: AbortOnDropHandle<Result<Chunk, PostgresWalletBuildError>>,
}

impl<Chunk: Send + 'static> InFlightChunk<Chunk> {
    fn start<Source>(source: &Source, range: BlockHeightRange) -> Self
    where
        Source: CanonicalChunkSource<Chunk = Chunk>,
    {
        let cancel = LoadCancellation::default();
        Self {
            range,
            task: AbortOnDropHandle::new(tokio::spawn(source.load(range, cancel.clone()))),
            cancel,
        }
    }

    /// Fails closed when this load is not for `expected`, the next chunk.
    fn ensure_range(&self, expected: BlockHeightRange) -> Result<(), PostgresWalletBuildError> {
        if self.range == expected {
            return Ok(());
        }
        Err(PostgresWalletBuildError::CanonicalFenceMismatch {
            reason: format!(
                "prefetched canonical chunk {}..={} is not the next chunk {}..={}",
                self.range.start.value(),
                self.range.end.value(),
                expected.start.value(),
                expected.end.value(),
            ),
        })
    }

    /// Waits for the load while checking for cancellation and a lost writer
    /// fence every [`STOP_POLL_INTERVAL`].
    ///
    /// The outer error is a stop observed before the load finished: the task
    /// is still running and must be drained. Otherwise the task has completed
    /// and the inner result is its outcome.
    async fn wait_unless_stopped<Sink: CanonicalChunkSink + Sync>(
        &mut self,
        sink: &Sink,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<Result<Chunk, PostgresWalletBuildError>, PostgresWalletBuildError> {
        let mut stop_poll = tokio::time::interval(STOP_POLL_INTERVAL);
        stop_poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                outcome = &mut self.task => return Ok(joined(outcome).flatten()),
                _ = stop_poll.tick() => ensure_may_continue(sink, cancelled)?,
            }
        }
    }

    /// Asks the load to stop and waits up to `grace` for it, including any
    /// blocking work it is awaiting, then aborts its task. The outcome is
    /// discarded: the build is already returning another one, so a load error
    /// or panic here adds nothing to it.
    async fn drain(mut self, grace: Duration) {
        self.cancel.request();
        if tokio::time::timeout(grace, &mut self.task).await.is_err() {
            self.task.abort();
            tracing::warn!(
                target: "zinder::projector",
                event = "wallet_build_prefetch_abandoned",
                start_height = self.range.start.value(),
                end_height = self.range.end.value(),
                grace_ms = u64::try_from(grace.as_millis()).unwrap_or(u64::MAX),
                "aborted an in-flight canonical chunk load that outlived the drain grace"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use parking_lot::Mutex;
    use tokio::sync::Notify;

    use super::*;

    const WAIT: Duration = Duration::from_secs(5);
    /// Long enough that a build which returned without draining would finish
    /// before the decode worker does, and well inside [`PREFETCH_DRAIN_GRACE`].
    const DECODE_TIME: Duration = Duration::from_millis(200);
    /// Drain grace for tests whose load never finishes.
    const SHORT_GRACE: Duration = Duration::from_millis(50);
    /// How soon a build must return once it is stopped while waiting for a
    /// load: a few stop polls plus [`SHORT_GRACE`], far below [`WAIT`].
    const PROMPT_RETURN: Duration = Duration::from_secs(1);

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum Event {
        LoadStarted(u32),
        DecodeStarted(u32),
        /// A load's future completed, whatever its outcome.
        LoadFinished(u32),
        /// A load's task was dropped before the load finished.
        LoadAborted(u32),
        ApplyStarted(u32),
        ApplyFinished(u32),
        /// The driver polled the cancellation flag and saw it unset.
        CancelPolled,
        /// The driver checked the sink's writer fence and saw it held.
        FenceChecked,
    }

    #[derive(Default)]
    struct Recorder {
        events: Mutex<Vec<Event>>,
        loads_in_flight: AtomicUsize,
        max_loads_in_flight: AtomicUsize,
        changed: Notify,
    }

    impl Recorder {
        fn push(&self, event: Event) {
            self.events.lock().push(event);
            self.changed.notify_waiters();
        }

        fn position(&self, event: Event) -> Option<usize> {
            self.events.lock().iter().position(|seen| *seen == event)
        }

        /// Waits until `reached` holds for the recorded events.
        async fn wait_until(
            &self,
            what: &str,
            reached: impl Fn(&[Event]) -> bool + Send + Sync,
        ) -> Result<(), PostgresWalletBuildError> {
            tokio::time::timeout(WAIT, async {
                loop {
                    let notified = self.changed.notified();
                    if reached(&self.events.lock()) {
                        return;
                    }
                    notified.await;
                }
            })
            .await
            .map_err(|_| PostgresWalletBuildError::CanonicalFenceMismatch {
                reason: format!("timed out waiting for {what}"),
            })
        }

        async fn wait_for(&self, event: Event) -> Result<(), PostgresWalletBuildError> {
            self.wait_until(&format!("{event:?}"), |events| events.contains(&event))
                .await
        }
    }

    /// Records [`Event::LoadAborted`] if dropped before [`LoadGuard::finish`].
    struct LoadGuard {
        recorder: Arc<Recorder>,
        start: u32,
        finished: bool,
    }

    impl LoadGuard {
        fn finish(mut self) {
            self.finished = true;
            let _ = self.recorder.loads_in_flight.fetch_sub(1, Ordering::SeqCst);
            self.recorder.push(Event::LoadFinished(self.start));
        }
    }

    impl Drop for LoadGuard {
        fn drop(&mut self) {
            if !self.finished {
                let _ = self.recorder.loads_in_flight.fetch_sub(1, Ordering::SeqCst);
                self.recorder.push(Event::LoadAborted(self.start));
            }
        }
    }

    /// How the fake source treats the load whose range starts at a height.
    #[derive(Clone, Copy)]
    enum LoadBehavior {
        Succeed,
        FailAt(u32),
        /// Decodes on a blocking worker for [`DECODE_TIME`], as a settled
        /// segment read does, which aborting the load's task cannot stop.
        SlowDecodeAt(u32),
        /// Never finishes, like a read stuck in blob-store retries.
        NeverFinishAt(u32),
        /// Never finishes on its own, but stops with
        /// [`PostgresWalletBuildError::Cancelled`] once the build asks it to.
        StopsWhenAskedAt(u32),
    }

    /// Makes the load at `height` stop the build while the driver awaits it.
    ///
    /// The load waits for the driver's first `poll` after `after`, which is
    /// part of the driver's check before it waits for this load, then sets
    /// `flag`: the build's cancellation flag or the sink's lost fence.
    struct StopWhileAwaited {
        height: u32,
        after: Event,
        poll: Event,
        flag: Arc<AtomicBool>,
    }

    struct FakeSource {
        recorder: Arc<Recorder>,
        behavior: LoadBehavior,
        stop_while_awaited: Option<StopWhileAwaited>,
    }

    impl FakeSource {
        fn new(recorder: &Arc<Recorder>, behavior: LoadBehavior) -> Self {
            Self {
                recorder: Arc::clone(recorder),
                behavior,
                stop_while_awaited: None,
            }
        }
    }

    /// Whether the driver recorded `poll` after `after` was recorded.
    fn polled_after(events: &[Event], after: Event, poll: Event) -> bool {
        events
            .iter()
            .skip_while(|seen| **seen != after)
            .any(|seen| *seen == poll)
    }

    impl CanonicalChunkSource for FakeSource {
        type Chunk = BlockHeightRange;

        fn load(
            &self,
            range: BlockHeightRange,
            cancel: LoadCancellation,
        ) -> impl Future<Output = Result<BlockHeightRange, PostgresWalletBuildError>> + Send + 'static
        {
            let recorder = Arc::clone(&self.recorder);
            let behavior = self.behavior;
            let start = range.start.value();
            let stop_build = self
                .stop_while_awaited
                .as_ref()
                .filter(|stop| stop.height == start)
                .map(|stop| (stop.after, stop.poll, Arc::clone(&stop.flag)));
            async move {
                let in_flight = recorder.loads_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                let _ = recorder
                    .max_loads_in_flight
                    .fetch_max(in_flight, Ordering::SeqCst);
                let guard = LoadGuard {
                    recorder: Arc::clone(&recorder),
                    start,
                    finished: false,
                };
                recorder.push(Event::LoadStarted(start));
                if let Some((after, poll, flag)) = stop_build {
                    recorder
                        .wait_until("a driver poll", |events| polled_after(events, after, poll))
                        .await?;
                    flag.store(true, Ordering::SeqCst);
                }
                let outcome = match behavior {
                    LoadBehavior::SlowDecodeAt(height) if height == start => {
                        let worker = Arc::clone(&recorder);
                        joined(
                            tokio::task::spawn_blocking(move || {
                                worker.push(Event::DecodeStarted(start));
                                std::thread::sleep(DECODE_TIME);
                            })
                            .await,
                        )
                    }
                    LoadBehavior::NeverFinishAt(height) if height == start => {
                        std::future::pending::<()>().await;
                        Ok(())
                    }
                    LoadBehavior::StopsWhenAskedAt(height) if height == start => loop {
                        if let Err(stopped) = cancel.check() {
                            break Err(stopped);
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    },
                    LoadBehavior::Succeed
                    | LoadBehavior::FailAt(_)
                    | LoadBehavior::SlowDecodeAt(_)
                    | LoadBehavior::NeverFinishAt(_)
                    | LoadBehavior::StopsWhenAskedAt(_) => Ok(()),
                };
                tokio::task::yield_now().await;
                guard.finish();
                outcome?;
                match behavior {
                    LoadBehavior::FailAt(height) if height == start => {
                        Err(PostgresWalletBuildError::CanonicalFenceMismatch {
                            reason: format!("injected load failure at {start}"),
                        })
                    }
                    LoadBehavior::Succeed
                    | LoadBehavior::FailAt(_)
                    | LoadBehavior::SlowDecodeAt(_)
                    | LoadBehavior::NeverFinishAt(_)
                    | LoadBehavior::StopsWhenAskedAt(_) => Ok(range),
                }
            }
        }
    }

    /// Records applied chunks.
    ///
    /// Before finishing the first chunk it waits for `wait_before_first_finish`,
    /// then sets `cancel_after_first`, then fails the apply if `fail_first` is
    /// set. With `fence_lost_after_first`, it stops being writable once the
    /// first chunk has applied; with `lost_fence`, once that flag is set.
    struct FakeSink {
        recorder: Arc<Recorder>,
        applied: Vec<BlockHeightRange>,
        wait_before_first_finish: Option<Event>,
        cancel_after_first: Option<Arc<AtomicBool>>,
        fail_first: bool,
        fence_lost_after_first: bool,
        lost_fence: Arc<AtomicBool>,
    }

    impl FakeSink {
        fn new(recorder: &Arc<Recorder>, wait_before_first_finish: Option<Event>) -> Self {
            Self {
                recorder: Arc::clone(recorder),
                applied: Vec::new(),
                wait_before_first_finish,
                cancel_after_first: None,
                fail_first: false,
                fence_lost_after_first: false,
                lost_fence: Arc::new(AtomicBool::new(false)),
            }
        }
    }

    impl CanonicalChunkSink for FakeSink {
        type Chunk = BlockHeightRange;

        /// Reads the fence before recording [`Event::FenceChecked`], so a
        /// load that reacts to the recorded check cannot change its answer.
        fn ensure_writable(&self) -> Result<(), PostgresWalletBuildError> {
            let lost = self.lost_fence.load(Ordering::SeqCst)
                || (self.fence_lost_after_first && !self.applied.is_empty());
            if lost {
                return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
                    reason: "injected lost fence".to_owned(),
                });
            }
            self.recorder.push(Event::FenceChecked);
            Ok(())
        }

        async fn apply(
            &mut self,
            range: BlockHeightRange,
            chunk: BlockHeightRange,
        ) -> Result<(), PostgresWalletBuildError> {
            let start = range.start.value();
            self.recorder.push(Event::ApplyStarted(start));
            if chunk != range {
                return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
                    reason: "sink received a chunk for another range".to_owned(),
                });
            }
            if self.applied.is_empty() {
                if let Some(event) = self.wait_before_first_finish {
                    self.recorder.wait_for(event).await?;
                }
                if let Some(cancel) = &self.cancel_after_first {
                    cancel.store(true, Ordering::SeqCst);
                }
                if self.fail_first {
                    return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
                        reason: "injected apply failure".to_owned(),
                    });
                }
            }
            self.applied.push(range);
            self.recorder.push(Event::ApplyFinished(start));
            Ok(())
        }
    }

    /// A cancellation flag the driver polls, recording each poll that saw it
    /// unset. It reads the flag before recording, so a load that reacts to the
    /// recorded poll cannot change that poll's answer.
    fn polled_flag(
        recorder: &Arc<Recorder>,
        flag: &Arc<AtomicBool>,
    ) -> impl Fn() -> bool + Send + Sync + use<> {
        let recorder = Arc::clone(recorder);
        let flag = Arc::clone(flag);
        move || {
            let cancelled = flag.load(Ordering::SeqCst);
            if !cancelled {
                recorder.push(Event::CancelPolled);
            }
            cancelled
        }
    }

    fn phase(start: u32, end: u32) -> BlockHeightRange {
        BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
    }

    fn step(blocks: u32) -> Result<NonZeroU32, Box<dyn std::error::Error>> {
        Ok(NonZeroU32::new(blocks).ok_or("zero step")?)
    }

    #[test]
    fn chunk_ranges_cover_the_phase_in_ascending_contiguous_chunks()
    -> Result<(), Box<dyn std::error::Error>> {
        let ranges: Vec<_> = ChunkRanges::new(phase(1, 10), step(4)?).collect();
        assert_eq!(ranges, vec![phase(1, 4), phase(5, 8), phase(9, 10)]);

        let single: Vec<_> = ChunkRanges::new(phase(7, 7), step(256)?).collect();
        assert_eq!(single, vec![phase(7, 7)]);

        let top: Vec<_> = ChunkRanges::new(phase(u32::MAX - 2, u32::MAX), step(2)?).collect();
        assert_eq!(
            top,
            vec![phase(u32::MAX - 2, u32::MAX - 1), phase(u32::MAX, u32::MAX)]
        );
        Ok(())
    }

    #[tokio::test]
    async fn the_next_chunk_loads_while_the_current_chunk_applies()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = Arc::new(Recorder::default());
        let source = FakeSource::new(&recorder, LoadBehavior::Succeed);
        // Chunk 1 cannot finish applying until chunk 5's load has started, so
        // a serial loop would time out here instead of passing.
        let mut sink = FakeSink::new(&recorder, Some(Event::LoadStarted(5)));

        replay_chunks_one_ahead(
            &source,
            ChunkRanges::new(phase(1, 14), step(4)?),
            &mut sink,
            &|| false,
        )
        .await?;

        assert_eq!(
            sink.applied,
            vec![phase(1, 4), phase(5, 8), phase(9, 12), phase(13, 14)]
        );
        let before = |earlier: Event, later: Event| -> Result<bool, Box<dyn std::error::Error>> {
            Ok(recorder.position(earlier).ok_or("missing earlier event")?
                < recorder.position(later).ok_or("missing later event")?)
        };
        assert!(before(Event::LoadStarted(5), Event::ApplyFinished(1))?);
        // The slot holds one chunk: chunk N + 2 loads only after chunk N applied.
        assert!(before(Event::ApplyFinished(1), Event::LoadStarted(9))?);
        assert!(before(Event::ApplyFinished(5), Event::LoadStarted(13))?);
        assert_eq!(recorder.max_loads_in_flight.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_prefetch_surfaces_only_after_the_current_chunk_commits()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = Arc::new(Recorder::default());
        let source = FakeSource::new(&recorder, LoadBehavior::FailAt(5));
        // Chunk 1 finishes applying only after chunk 5's load has already failed.
        let mut sink = FakeSink::new(&recorder, Some(Event::LoadFinished(5)));

        let outcome = replay_chunks_one_ahead(
            &source,
            ChunkRanges::new(phase(1, 12), step(4)?),
            &mut sink,
            &|| false,
        )
        .await;

        assert!(matches!(
            outcome,
            Err(PostgresWalletBuildError::CanonicalFenceMismatch { ref reason })
                if reason == "injected load failure at 5"
        ));
        assert_eq!(sink.applied, vec![phase(1, 4)]);
        assert_eq!(recorder.position(Event::ApplyStarted(5)), None);
        assert_eq!(recorder.position(Event::LoadStarted(9)), None);
        Ok(())
    }

    /// Asserts that the build returned only after chunk 5's blocking decode
    /// finished, and that no later chunk started loading.
    fn assert_drained_single_prefetch(recorder: &Recorder) {
        assert!(recorder.position(Event::DecodeStarted(5)).is_some());
        assert!(recorder.position(Event::LoadFinished(5)).is_some());
        assert_eq!(recorder.position(Event::LoadAborted(5)), None);
        assert_eq!(recorder.position(Event::LoadStarted(9)), None);
        assert_eq!(recorder.loads_in_flight.load(Ordering::SeqCst), 0);
        assert_eq!(recorder.max_loads_in_flight.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cancellation_drains_a_decode_that_finishes_within_the_grace()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = Arc::new(Recorder::default());
        let source = FakeSource::new(&recorder, LoadBehavior::SlowDecodeAt(5));
        let cancel = Arc::new(AtomicBool::new(false));
        // Cancellation arrives while chunk 5 is decoding on a blocking worker.
        let mut sink = FakeSink::new(&recorder, Some(Event::DecodeStarted(5)));
        sink.cancel_after_first = Some(Arc::clone(&cancel));

        let outcome = replay_chunks_one_ahead(
            &source,
            ChunkRanges::new(phase(1, 12), step(4)?),
            &mut sink,
            &polled_flag(&recorder, &cancel),
        )
        .await;

        assert!(matches!(outcome, Err(PostgresWalletBuildError::Cancelled)));
        assert_eq!(sink.applied, vec![phase(1, 4)]);
        assert_drained_single_prefetch(&recorder);
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_apply_drains_the_decode_and_starts_no_further_load()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = Arc::new(Recorder::default());
        let source = FakeSource::new(&recorder, LoadBehavior::SlowDecodeAt(5));
        // The first apply fails while chunk 5 is decoding on a blocking worker.
        let mut sink = FakeSink::new(&recorder, Some(Event::DecodeStarted(5)));
        sink.fail_first = true;

        let outcome = replay_chunks_one_ahead(
            &source,
            ChunkRanges::new(phase(1, 12), step(4)?),
            &mut sink,
            &|| false,
        )
        .await;

        assert!(matches!(
            outcome,
            Err(PostgresWalletBuildError::CanonicalFenceMismatch { ref reason })
                if reason == "injected apply failure"
        ));
        assert_eq!(sink.applied, Vec::<BlockHeightRange>::new());
        assert_drained_single_prefetch(&recorder);
        Ok(())
    }

    #[tokio::test]
    async fn a_drained_load_is_asked_to_stop() -> Result<(), Box<dyn std::error::Error>> {
        let recorder = Arc::new(Recorder::default());
        let cancel = Arc::new(AtomicBool::new(false));
        let mut source = FakeSource::new(&recorder, LoadBehavior::StopsWhenAskedAt(5));
        source.stop_while_awaited = Some(StopWhileAwaited {
            height: 5,
            after: Event::ApplyFinished(1),
            poll: Event::CancelPolled,
            flag: Arc::clone(&cancel),
        });
        let mut sink = FakeSink::new(&recorder, None);

        // The production grace: only the stop request can end this load in time.
        let outcome = tokio::time::timeout(
            PROMPT_RETURN,
            replay_chunks_one_ahead(
                &source,
                ChunkRanges::new(phase(1, 12), step(4)?),
                &mut sink,
                &polled_flag(&recorder, &cancel),
            ),
        )
        .await
        .map_err(|_| "the build did not ask its in-flight load to stop")?;

        assert!(matches!(outcome, Err(PostgresWalletBuildError::Cancelled)));
        assert_eq!(sink.applied, vec![phase(1, 4)]);
        // The load ended on its own before the build returned; it was not aborted.
        assert!(recorder.position(Event::LoadFinished(5)).is_some());
        assert_eq!(recorder.position(Event::LoadAborted(5)), None);
        assert_eq!(recorder.position(Event::LoadStarted(9)), None);
        assert_eq!(recorder.loads_in_flight.load(Ordering::SeqCst), 0);
        Ok(())
    }

    /// Runs a build whose chunk 5 load never finishes and which `stop` stops
    /// while the build waits for that load, and checks it returns promptly
    /// through the bounded drain.
    async fn assert_stop_while_awaiting_a_stalled_load_drains(
        stop: impl FnOnce(&mut FakeSource, &mut FakeSink, &Arc<AtomicBool>) + Send,
        expect: impl Fn(&PostgresWalletBuildError) -> bool + Send + Sync,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let recorder = Arc::new(Recorder::default());
        let cancel = Arc::new(AtomicBool::new(false));
        let mut source = FakeSource::new(&recorder, LoadBehavior::NeverFinishAt(5));
        let mut sink = FakeSink::new(&recorder, None);
        stop(&mut source, &mut sink, &cancel);
        let ranges = ChunkRanges::new(phase(1, 12), step(4)?);

        let outcome = tokio::time::timeout(
            PROMPT_RETURN,
            replay_chunks_with_drain_grace(
                &source,
                ranges,
                &mut sink,
                &polled_flag(&recorder, &cancel),
                SHORT_GRACE,
            ),
        )
        .await
        .map_err(|_| "the build waited for the stalled load instead of draining it")?;

        assert!(outcome.as_ref().is_err_and(&expect), "{outcome:?}");
        assert_eq!(sink.applied, vec![phase(1, 4)]);
        // The stop arrived after the driver's check before waiting for chunk 5.
        assert!(recorder.position(Event::LoadStarted(5)).is_some());
        // The stalled load was aborted by the drain, not left running.
        recorder.wait_for(Event::LoadAborted(5)).await?;
        assert_eq!(recorder.position(Event::LoadFinished(5)), None);
        assert_eq!(recorder.position(Event::ApplyStarted(5)), None);
        assert_eq!(recorder.position(Event::LoadStarted(9)), None);
        assert_eq!(recorder.loads_in_flight.load(Ordering::SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_while_awaiting_a_stalled_load_drains_it_within_the_grace()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_stop_while_awaiting_a_stalled_load_drains(
            |source, _, cancel| {
                source.stop_while_awaited = Some(StopWhileAwaited {
                    height: 5,
                    after: Event::ApplyFinished(1),
                    poll: Event::CancelPolled,
                    flag: Arc::clone(cancel),
                });
            },
            |error| matches!(error, PostgresWalletBuildError::Cancelled),
        )
        .await
    }

    #[tokio::test]
    async fn a_fence_lost_while_awaiting_a_stalled_load_drains_it_within_the_grace()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_stop_while_awaiting_a_stalled_load_drains(
            |source, sink, _| {
                source.stop_while_awaited = Some(StopWhileAwaited {
                    height: 5,
                    after: Event::ApplyFinished(1),
                    poll: Event::FenceChecked,
                    flag: Arc::clone(&sink.lost_fence),
                });
            },
            |error| {
                matches!(
                    error,
                    PostgresWalletBuildError::CanonicalFenceMismatch { reason }
                        if reason == "injected lost fence"
                )
            },
        )
        .await
    }

    #[tokio::test]
    async fn a_stop_requested_during_the_read_skips_the_digests()
    -> Result<(), Box<dyn std::error::Error>> {
        let cancel = LoadCancellation::default();
        let digested = Arc::new(Mutex::new(Vec::new()));
        let digest_log = Arc::clone(&digested);

        let outcome = load_and_digest(
            &cancel,
            async {
                cancel.request();
                Ok(vec![Some(1_u32), None, Some(3)])
            },
            move |height: u32| {
                digest_log.lock().push(height);
                height
            },
        )
        .await;

        assert!(matches!(outcome, Err(PostgresWalletBuildError::Cancelled)));
        assert!(digested.lock().is_empty());

        // A stop requested before the read skips the read too.
        let read = AtomicBool::new(false);
        let outcome = load_and_digest(
            &cancel,
            async {
                read.store(true, Ordering::SeqCst);
                Ok(vec![Some(1_u32)])
            },
            |height: u32| height,
        )
        .await;
        assert!(matches!(outcome, Err(PostgresWalletBuildError::Cancelled)));
        assert!(!read.load(Ordering::SeqCst));
        Ok(())
    }

    #[tokio::test]
    async fn a_stop_requested_during_the_digests_ends_them_within_one_section()
    -> Result<(), Box<dyn std::error::Error>> {
        let cancel = LoadCancellation::default();
        let digest_cancel = cancel.clone();
        let digested = Arc::new(AtomicUsize::new(0));
        let digest_count = Arc::clone(&digested);
        let block_count = u32::try_from(DIGEST_SECTION_BLOCKS * 3)?;

        let outcome = load_and_digest(
            &cancel,
            std::future::ready(Ok((1..=block_count).map(Some).collect())),
            move |height: u32| {
                // Stops the load while its first section is being digested.
                if digest_count.fetch_add(1, Ordering::SeqCst) == 0 {
                    digest_cancel.request();
                }
                height
            },
        )
        .await;

        assert!(matches!(outcome, Err(PostgresWalletBuildError::Cancelled)));
        assert_eq!(digested.load(Ordering::SeqCst), DIGEST_SECTION_BLOCKS);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn digests_run_off_the_runtime_thread() -> Result<(), Box<dyn std::error::Error>> {
        let runtime_thread = std::thread::current().id();
        let digest_threads = Arc::new(Mutex::new(Vec::new()));
        let digest_log = Arc::clone(&digest_threads);

        let loaded = load_and_digest(
            &LoadCancellation::default(),
            std::future::ready(Ok((1..=10).map(Some).collect())),
            move |height: u32| {
                digest_log.lock().push(std::thread::current().id());
                height * 2
            },
        )
        .await?;

        assert_eq!(
            loaded,
            (1..=10).map(|height| Some(height * 2)).collect::<Vec<_>>()
        );
        let digest_threads = std::mem::take(&mut *digest_threads.lock());
        assert_eq!(digest_threads.len(), 10);
        // The single-threaded runtime polls this test on its only worker, so
        // no digest may run on this thread.
        assert!(
            digest_threads
                .iter()
                .all(|thread| *thread != runtime_thread)
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_load_that_never_finishes_is_aborted_after_the_grace()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = Arc::new(Recorder::default());
        let source = FakeSource::new(&recorder, LoadBehavior::NeverFinishAt(5));
        let cancel = Arc::new(AtomicBool::new(false));
        // Cancellation arrives once chunk 5's endless load has started.
        let mut sink = FakeSink::new(&recorder, Some(Event::LoadStarted(5)));
        sink.cancel_after_first = Some(Arc::clone(&cancel));

        let outcome = tokio::time::timeout(
            WAIT,
            replay_chunks_with_drain_grace(
                &source,
                ChunkRanges::new(phase(1, 12), step(4)?),
                &mut sink,
                &polled_flag(&recorder, &cancel),
                SHORT_GRACE,
            ),
        )
        .await
        .map_err(|_| "the build waited for a load that never finishes")?;

        assert!(matches!(outcome, Err(PostgresWalletBuildError::Cancelled)));
        assert_eq!(sink.applied, vec![phase(1, 4)]);
        // The abandoned load's task is aborted, not left running.
        recorder.wait_for(Event::LoadAborted(5)).await?;
        assert_eq!(recorder.position(Event::LoadFinished(5)), None);
        assert_eq!(recorder.position(Event::LoadStarted(9)), None);
        assert_eq!(recorder.loads_in_flight.load(Ordering::SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_while_a_chunk_loads_starts_no_further_load()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = Arc::new(Recorder::default());
        let cancel = Arc::new(AtomicBool::new(false));
        let mut source = FakeSource::new(&recorder, LoadBehavior::Succeed);
        // Chunk 5's load passes the driver's check before awaiting it, then
        // cancels the build while the driver waits for it.
        source.stop_while_awaited = Some(StopWhileAwaited {
            height: 5,
            after: Event::ApplyFinished(1),
            poll: Event::CancelPolled,
            flag: Arc::clone(&cancel),
        });
        let mut sink = FakeSink::new(&recorder, None);

        let outcome = replay_chunks_one_ahead(
            &source,
            ChunkRanges::new(phase(1, 12), step(4)?),
            &mut sink,
            &polled_flag(&recorder, &cancel),
        )
        .await;

        assert!(matches!(outcome, Err(PostgresWalletBuildError::Cancelled)));
        assert_eq!(sink.applied, vec![phase(1, 4)]);
        assert!(recorder.position(Event::LoadFinished(5)).is_some());
        assert_eq!(recorder.position(Event::ApplyStarted(5)), None);
        assert_eq!(recorder.position(Event::LoadStarted(9)), None);
        Ok(())
    }

    #[tokio::test]
    async fn a_lost_writer_fence_starts_no_further_load() -> Result<(), Box<dyn std::error::Error>>
    {
        let recorder = Arc::new(Recorder::default());
        let source = FakeSource::new(&recorder, LoadBehavior::Succeed);
        let mut sink = FakeSink::new(&recorder, Some(Event::LoadStarted(5)));
        sink.fence_lost_after_first = true;

        let outcome = replay_chunks_one_ahead(
            &source,
            ChunkRanges::new(phase(1, 12), step(4)?),
            &mut sink,
            &|| false,
        )
        .await;

        assert!(matches!(
            outcome,
            Err(PostgresWalletBuildError::CanonicalFenceMismatch { ref reason })
                if reason == "injected lost fence"
        ));
        assert_eq!(sink.applied, vec![phase(1, 4)]);
        assert_eq!(recorder.position(Event::ApplyStarted(5)), None);
        assert_eq!(recorder.position(Event::LoadStarted(9)), None);
        Ok(())
    }

    #[tokio::test]
    async fn a_prefetch_for_another_range_fails_closed() -> Result<(), Box<dyn std::error::Error>> {
        let recorder = Arc::new(Recorder::default());
        let source = FakeSource::new(&recorder, LoadBehavior::Succeed);
        let in_flight = InFlightChunk::start(&source, phase(5, 8));

        let outcome = in_flight.ensure_range(phase(1, 4));
        in_flight.drain(WAIT).await;

        assert!(matches!(
            outcome,
            Err(PostgresWalletBuildError::CanonicalFenceMismatch { .. })
        ));
        Ok(())
    }
}
