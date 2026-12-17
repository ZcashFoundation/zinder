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
//! earlier chunk has committed. Returning early for any reason, including
//! cancellation, drops the in-flight load, which aborts its task.

use std::{future::Future, num::NonZeroU32};

use tokio_util::task::AbortOnDropHandle;
use zinder_core::{BlockHeight, BlockHeightRange};

use super::{PostgresWalletBuildError, check_cancelled};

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
    let mut ranges = ranges.peekable();
    let mut prefetched: Option<InFlightChunk<Source::Chunk>> = None;

    while let Some(range) = ranges.next() {
        check_cancelled(cancelled)?;
        let in_flight = prefetched
            .take()
            .unwrap_or_else(|| InFlightChunk::start(source, range));
        let chunk = in_flight.finish(range).await?;
        prefetched = ranges
            .peek()
            .map(|&next_range| InFlightChunk::start(source, next_range));
        sink.apply(range, chunk).await?;
    }

    Ok(())
}

/// One chunk load running on its own task; dropping it aborts the load.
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
    use tokio::sync::{Notify, oneshot};

    use super::*;

    const WAIT: Duration = Duration::from_secs(5);

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum Event {
        LoadStarted(u32),
        LoadFinished(u32),
        ApplyStarted(u32),
        ApplyFinished(u32),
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
        }

        fn position(&self, event: Event) -> Option<usize> {
            self.events.lock().iter().position(|seen| *seen == event)
        }

        async fn wait_for(&self, event: Event) -> Result<(), PostgresWalletBuildError> {
            tokio::time::timeout(WAIT, async {
                loop {
                    let notified = self.changed.notified();
                    if self.position(event).is_some() {
                        return;
                    }
                    notified.await;
                }
            })
            .await
            .map_err(|_| PostgresWalletBuildError::CanonicalFenceMismatch {
                reason: format!("timed out waiting for {event:?}"),
            })
        }
    }

    /// How the fake source treats the load whose range starts at a height.
    #[derive(Clone, Copy)]
    enum LoadBehavior {
        Succeed,
        FailAt(u32),
        HangAt(u32),
    }

    struct DropSignal(Option<oneshot::Sender<()>>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    struct FakeSource {
        recorder: Arc<Recorder>,
        behavior: LoadBehavior,
        hang_dropped: Mutex<Option<oneshot::Sender<()>>>,
    }

    impl FakeSource {
        fn new(recorder: &Arc<Recorder>, behavior: LoadBehavior) -> Self {
            Self {
                recorder: Arc::clone(recorder),
                behavior,
                hang_dropped: Mutex::new(None),
            }
        }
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
            let drop_signal = match behavior {
                LoadBehavior::HangAt(height) if height == start => {
                    Some(DropSignal(self.hang_dropped.lock().take()))
                }
                LoadBehavior::Succeed | LoadBehavior::FailAt(_) | LoadBehavior::HangAt(_) => None,
            };
            async move {
                let in_flight = recorder.loads_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                let _ = recorder
                    .max_loads_in_flight
                    .fetch_max(in_flight, Ordering::SeqCst);
                recorder.push(Event::LoadStarted(start));
                recorder.changed.notify_waiters();
                if let Some(_guard) = drop_signal {
                    std::future::pending::<()>().await;
                }
                tokio::task::yield_now().await;
                let _ = recorder.loads_in_flight.fetch_sub(1, Ordering::SeqCst);
                recorder.push(Event::LoadFinished(start));
                recorder.changed.notify_waiters();
                match behavior {
                    LoadBehavior::FailAt(height) if height == start => {
                        Err(PostgresWalletBuildError::CanonicalFenceMismatch {
                            reason: format!("injected load failure at {start}"),
                        })
                    }
                    LoadBehavior::Succeed | LoadBehavior::FailAt(_) | LoadBehavior::HangAt(_) => {
                        Ok(range)
                    }
                }
            }
        }
    }

    /// Records applied chunks. Before finishing the first chunk it waits for
    /// `wait_before_first_finish` and then sets `cancel_after_first`.
    struct FakeSink {
        recorder: Arc<Recorder>,
        applied: Vec<BlockHeightRange>,
        wait_before_first_finish: Option<Event>,
        cancel_after_first: Option<Arc<AtomicBool>>,
    }

    impl FakeSink {
        fn new(recorder: &Arc<Recorder>, wait_before_first_finish: Option<Event>) -> Self {
            Self {
                recorder: Arc::clone(recorder),
                applied: Vec::new(),
                wait_before_first_finish,
                cancel_after_first: None,
            }
        }
    }

    impl CanonicalChunkSink for FakeSink {
        type Chunk = BlockHeightRange;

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
            }
            self.applied.push(range);
            self.recorder.push(Event::ApplyFinished(start));
            Ok(())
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

    #[tokio::test]
    async fn cancellation_drops_the_in_flight_prefetch() -> Result<(), Box<dyn std::error::Error>> {
        let recorder = Arc::new(Recorder::default());
        let (dropped_tx, dropped_rx) = oneshot::channel();
        let source = FakeSource::new(&recorder, LoadBehavior::HangAt(5));
        *source.hang_dropped.lock() = Some(dropped_tx);
        let cancel = Arc::new(AtomicBool::new(false));
        let mut sink = FakeSink::new(&recorder, Some(Event::LoadStarted(5)));
        sink.cancel_after_first = Some(Arc::clone(&cancel));
        let cancelled = {
            let cancel = Arc::clone(&cancel);
            move || cancel.load(Ordering::SeqCst)
        };

        let outcome = replay_chunks_one_ahead(
            &source,
            ChunkRanges::new(phase(1, 12), step(4)?),
            &mut sink,
            &cancelled,
        )
        .await;

        assert!(matches!(outcome, Err(PostgresWalletBuildError::Cancelled)));
        assert_eq!(sink.applied, vec![phase(1, 4)]);
        // The hung load's future is dropped once its task is aborted.
        tokio::time::timeout(WAIT, dropped_rx).await??;
        assert_eq!(recorder.position(Event::LoadFinished(5)), None);
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_apply_drops_the_in_flight_prefetch() -> Result<(), Box<dyn std::error::Error>>
    {
        let recorder = Arc::new(Recorder::default());
        let (dropped_tx, dropped_rx) = oneshot::channel();
        let source = FakeSource::new(&recorder, LoadBehavior::HangAt(5));
        *source.hang_dropped.lock() = Some(dropped_tx);
        // The sink times out waiting for an event that never happens, so the
        // first apply fails while chunk 5 is still loading.
        let mut sink = FakeSink::new(&recorder, Some(Event::LoadFinished(5)));

        tokio::time::pause();
        let outcome = replay_chunks_one_ahead(
            &source,
            ChunkRanges::new(phase(1, 12), step(4)?),
            &mut sink,
            &|| false,
        )
        .await;

        assert!(matches!(
            outcome,
            Err(PostgresWalletBuildError::CanonicalFenceMismatch { .. })
        ));
        assert_eq!(sink.applied, Vec::<BlockHeightRange>::new());
        tokio::time::timeout(WAIT, dropped_rx).await??;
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
