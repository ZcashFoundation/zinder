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
//! cancellation or a sink that can no longer commit, and returning early for
//! any reason (cancellation, a failed apply, a failed load) waits up to
//! [`PREFETCH_DRAIN_GRACE`] for the in-flight load before aborting it.

use std::{future::Future, num::NonZeroU32, time::Duration};

use tokio_util::task::AbortOnDropHandle;
use zinder_core::{BlockHeight, BlockHeightRange};

use super::{PostgresWalletBuildError, check_cancelled};

/// How long a build that returns early waits for its in-flight prefetch
/// before aborting the load's task.
///
/// A load that is already inside its settled-segment decode is finite CPU
/// work over one chunk, and waiting for it keeps that blocking worker from
/// reading the store after the build releases its writer fence. A load still
/// waiting on PostgreSQL or the blob store can take much longer: one HTTP range
/// request may make four 30-second attempts. Five seconds lets a decode in
/// progress finish while keeping the early return well inside the 30-second
/// stop grace the deployment manifests give the process, which still has to
/// release the writer fence and shut down its other tasks.
pub(super) const PREFETCH_DRAIN_GRACE: Duration = Duration::from_secs(5);

/// Loads one canonical chunk independently of wallet state.
pub(super) trait CanonicalChunkSource {
    /// Loaded chunk handed to the sink.
    type Chunk: Send + 'static;

    /// Starts loading `range`. The returned future owns everything it needs so
    /// it can run on its own task while the sink applies the previous chunk.
    fn load(
        &self,
        range: BlockHeightRange,
    ) -> impl Future<Output = Result<Self::Chunk, PostgresWalletBuildError>> + Send + 'static;
}

/// Validates and applies loaded chunks in ascending height order.
pub(super) trait CanonicalChunkSink {
    /// Loaded chunk this sink accepts.
    type Chunk;

    /// Fails once the sink can no longer commit, for example after losing its
    /// writer fence. The driver checks it before starting any load and before
    /// every [`CanonicalChunkSink::apply`].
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
/// before it starts each load, including right after waiting for a chunk, so
/// a stop observed at any point starts no further canonical I/O.
///
/// Every return path, including cancellation and a failed apply or load,
/// waits up to [`PREFETCH_DRAIN_GRACE`] for the in-flight prefetch and
/// discards its result. A load whose settled-segment decode finishes within
/// that grace has ended before the build returns and releases its writer
/// fence. Past the grace the build aborts the load's task, which stops its
/// PostgreSQL reads and blob-store retries at their next await. A decode
/// already running on a blocking worker cannot be cancelled: it runs to
/// completion after the build has returned, reading only the canonical store
/// and writing nothing, unless the process is terminated first at shutdown.
/// Dropping the returned future instead aborts the load's task without waiting.
pub(super) async fn replay_chunks_one_ahead<Source, Sink>(
    source: &Source,
    ranges: ChunkRanges,
    sink: &mut Sink,
    cancelled: &(dyn Fn() -> bool + Send + Sync),
) -> Result<(), PostgresWalletBuildError>
where
    Source: CanonicalChunkSource + Sync,
    Sink: CanonicalChunkSink<Chunk = Source::Chunk> + Send,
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
    Sink: CanonicalChunkSink<Chunk = Source::Chunk> + Send,
{
    let mut prefetched: Option<InFlightChunk<Source::Chunk>> = None;
    let outcome = replay_into_sink(source, ranges, sink, cancelled, &mut prefetched).await;
    if let Some(in_flight) = prefetched.take() {
        in_flight.drain(drain_grace).await;
    }
    outcome
}

/// Runs the one-ahead loop, leaving any load still in flight in `prefetched`
/// for the caller to drain.
async fn replay_into_sink<Source, Sink>(
    source: &Source,
    ranges: ChunkRanges,
    sink: &mut Sink,
    cancelled: &(dyn Fn() -> bool + Send + Sync),
    prefetched: &mut Option<InFlightChunk<Source::Chunk>>,
) -> Result<(), PostgresWalletBuildError>
where
    Source: CanonicalChunkSource + Sync,
    Sink: CanonicalChunkSink<Chunk = Source::Chunk> + Send,
{
    let mut ranges = ranges.peekable();
    while let Some(range) = ranges.next() {
        // Before this chunk's own load, when nothing was prefetched for it.
        ensure_may_continue(sink, cancelled)?;
        let in_flight = prefetched
            .take()
            .unwrap_or_else(|| InFlightChunk::start(source, range));
        let chunk = in_flight.finish(range).await?;
        // A stop that arrived while this chunk loaded must not start the next.
        ensure_may_continue(sink, cancelled)?;
        *prefetched = ranges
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
    task: AbortOnDropHandle<Result<Chunk, PostgresWalletBuildError>>,
}

impl<Chunk: Send + 'static> InFlightChunk<Chunk> {
    fn start<Source>(source: &Source, range: BlockHeightRange) -> Self
    where
        Source: CanonicalChunkSource<Chunk = Chunk>,
    {
        Self {
            range,
            task: AbortOnDropHandle::new(tokio::spawn(source.load(range))),
        }
    }

    async fn finish(self, expected: BlockHeightRange) -> Result<Chunk, PostgresWalletBuildError> {
        if self.range != expected {
            return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
                reason: format!(
                    "prefetched canonical chunk {}..={} is not the next chunk {}..={}",
                    self.range.start.value(),
                    self.range.end.value(),
                    expected.start.value(),
                    expected.end.value(),
                ),
            });
        }
        match self.task.await {
            Ok(loaded) => loaded,
            // A panicking load panics the build, as it did when loads ran inline.
            Err(join_error) if join_error.is_panic() => {
                std::panic::resume_unwind(join_error.into_panic())
            }
            // Only runtime shutdown cancels a task whose handle is still held.
            Err(_) => Err(PostgresWalletBuildError::Cancelled),
        }
    }

    /// Waits up to `grace` for the load to finish, including any blocking
    /// decode it is awaiting, then aborts its task. The outcome is discarded:
    /// the build is already returning another one, so a load error or panic
    /// here adds nothing to it.
    async fn drain(mut self, grace: Duration) {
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

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum Event {
        LoadStarted(u32),
        DecodeStarted(u32),
        LoadFinished(u32),
        /// A load's task was dropped before the load finished.
        LoadAborted(u32),
        ApplyStarted(u32),
        ApplyFinished(u32),
        /// The driver polled the cancellation flag and saw it unset.
        CancelPolled,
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
    }

    /// Makes the load at `height` cancel the build while the driver awaits it.
    ///
    /// The load waits for the driver's first cancellation poll after `after`,
    /// which precedes the driver's wait for this load, then sets `flag`.
    struct CancelWhileAwaited {
        height: u32,
        after: Event,
        flag: Arc<AtomicBool>,
    }

    struct FakeSource {
        recorder: Arc<Recorder>,
        behavior: LoadBehavior,
        cancel_while_awaited: Option<CancelWhileAwaited>,
    }

    impl FakeSource {
        fn new(recorder: &Arc<Recorder>, behavior: LoadBehavior) -> Self {
            Self {
                recorder: Arc::clone(recorder),
                behavior,
                cancel_while_awaited: None,
            }
        }
    }

    /// Whether the driver polled cancellation after `after` was recorded.
    fn polled_after(events: &[Event], after: Event) -> bool {
        events
            .iter()
            .skip_while(|seen| **seen != after)
            .any(|seen| *seen == Event::CancelPolled)
    }

    impl CanonicalChunkSource for FakeSource {
        type Chunk = BlockHeightRange;

        fn load(
            &self,
            range: BlockHeightRange,
        ) -> impl Future<Output = Result<BlockHeightRange, PostgresWalletBuildError>> + Send + 'static
        {
            let recorder = Arc::clone(&self.recorder);
            let behavior = self.behavior;
            let start = range.start.value();
            let cancel = self
                .cancel_while_awaited
                .as_ref()
                .filter(|cancel| cancel.height == start)
                .map(|cancel| (cancel.after, Arc::clone(&cancel.flag)));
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
                if let Some((after, flag)) = cancel {
                    recorder
                        .wait_until("a cancellation poll", |events| polled_after(events, after))
                        .await?;
                    flag.store(true, Ordering::SeqCst);
                }
                match behavior {
                    LoadBehavior::SlowDecodeAt(height) if height == start => {
                        let worker = Arc::clone(&recorder);
                        tokio::task::spawn_blocking(move || {
                            worker.push(Event::DecodeStarted(start));
                            std::thread::sleep(DECODE_TIME);
                        })
                        .await
                        .map_err(|_| {
                            PostgresWalletBuildError::CanonicalFenceMismatch {
                                reason: "decode worker failed".to_owned(),
                            }
                        })?;
                    }
                    LoadBehavior::NeverFinishAt(height) if height == start => {
                        std::future::pending::<()>().await;
                    }
                    LoadBehavior::Succeed
                    | LoadBehavior::FailAt(_)
                    | LoadBehavior::SlowDecodeAt(_)
                    | LoadBehavior::NeverFinishAt(_) => {}
                }
                tokio::task::yield_now().await;
                guard.finish();
                match behavior {
                    LoadBehavior::FailAt(height) if height == start => {
                        Err(PostgresWalletBuildError::CanonicalFenceMismatch {
                            reason: format!("injected load failure at {start}"),
                        })
                    }
                    LoadBehavior::Succeed
                    | LoadBehavior::FailAt(_)
                    | LoadBehavior::SlowDecodeAt(_)
                    | LoadBehavior::NeverFinishAt(_) => Ok(range),
                }
            }
        }
    }

    /// Records applied chunks.
    ///
    /// Before finishing the first chunk it waits for `wait_before_first_finish`,
    /// then sets `cancel_after_first`, then fails the apply if `fail_first` is
    /// set. With `fence_lost_after_first`, it stops being writable once the
    /// first chunk has applied.
    struct FakeSink {
        recorder: Arc<Recorder>,
        applied: Vec<BlockHeightRange>,
        wait_before_first_finish: Option<Event>,
        cancel_after_first: Option<Arc<AtomicBool>>,
        fail_first: bool,
        fence_lost_after_first: bool,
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
            }
        }
    }

    impl CanonicalChunkSink for FakeSink {
        type Chunk = BlockHeightRange;

        fn ensure_writable(&self) -> Result<(), PostgresWalletBuildError> {
            if self.fence_lost_after_first && !self.applied.is_empty() {
                return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
                    reason: "injected lost fence".to_owned(),
                });
            }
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
        source.cancel_while_awaited = Some(CancelWhileAwaited {
            height: 5,
            after: Event::ApplyFinished(1),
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

        let outcome = in_flight.finish(phase(1, 4)).await;

        assert!(matches!(
            outcome,
            Err(PostgresWalletBuildError::CanonicalFenceMismatch { .. })
        ));
        Ok(())
    }
}
