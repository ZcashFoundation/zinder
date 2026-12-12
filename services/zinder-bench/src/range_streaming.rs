//! Concurrent long-range compact-block streaming shared by storage engines.
//!
//! Every reader streams the same contiguous ascending range, from a start
//! height to the store tip, in bounded chunks with no writer running. Each
//! engine supplies one [`RangeChunkReader`] per reader; this module times the
//! readers from one common start, folds every returned block into the shared
//! [`CompactBlockRangeOutputDigest`], and refuses readers that disagree on the
//! output.

use std::future::Future;
use std::num::NonZeroU32;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use serde::Serialize;
use tokio::sync::Barrier;
use zinder_core::{BlockHeight, BlockHeightRange, CompactBlockArtifact};

use crate::BenchError;
use crate::compact_block_range_output::{
    CompactBlockRangeOutputDigest, CompactBlockRangeOutputEvidence,
};
use crate::latency::LatencyPercentilesMillis;

/// Default blocks per streamed chunk, equal to the largest compact-block
/// range `zinder-wallet-query` serves in one request.
pub const DEFAULT_RANGE_STREAMING_CHUNK_BLOCKS: u32 = 1_000;

/// Cache treatment of a measurement that starts right after one complete read
/// of the range, which leaves each engine's caches as warm as they can hold.
pub const RANGE_STREAMING_WARM_CACHE_TREATMENT: &str = "warm-after-full-read";
/// Cache treatment of a measurement that starts on freshly opened readers
/// without a preceding full read.
pub const RANGE_STREAMING_AS_OPENED_CACHE_TREATMENT: &str = "as-opened";
/// Cache treatment of a `PostgreSQL` stream that follows the fresh-reader
/// validation, which read the whole chain and more, with no pre-read of the range.
pub const RANGE_STREAMING_AFTER_VALIDATION_CACHE_TREATMENT: &str = "after-fresh-validation";
/// Page-cache eviction label of a stream that evicted nothing before it ran.
pub const RANGE_STREAMING_NO_EVICTION: &str = "not-requested";

/// Range, reader count, and chunk size for one streaming measurement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RangeStreamingPlan {
    /// First streamed height.
    pub start_height: BlockHeight,
    /// Last streamed height, the store tip.
    pub end_height: BlockHeight,
    /// Concurrent readers that each stream the complete range.
    pub reader_count: NonZeroU32,
    /// Maximum blocks read in one chunk.
    pub chunk_blocks: NonZeroU32,
}

impl RangeStreamingPlan {
    /// Validates that `start_height` does not pass `end_height`.
    pub fn new(
        start_height: BlockHeight,
        end_height: BlockHeight,
        reader_count: NonZeroU32,
        chunk_blocks: NonZeroU32,
    ) -> Result<Self, BenchError> {
        if start_height > end_height {
            return Err(BenchError::invalid_argument(format!(
                "streaming start height {} is above the store tip {}",
                start_height.value(),
                end_height.value()
            )));
        }
        Ok(Self {
            start_height,
            end_height,
            reader_count,
            chunk_blocks,
        })
    }

    /// Number of blocks in the streamed range.
    #[must_use]
    pub fn block_count(&self) -> u64 {
        u64::from(self.end_height.value() - self.start_height.value()) + 1
    }

    fn chunk_ending_after(&self, chunk_start: BlockHeight) -> BlockHeightRange {
        let chunk_end = chunk_start
            .value()
            .saturating_add(self.chunk_blocks.get() - 1)
            .min(self.end_height.value());
        BlockHeightRange::inclusive(chunk_start, BlockHeight::new(chunk_end))
    }
}

/// Blocks one engine returned for one chunk.
#[derive(Clone, Debug)]
pub struct RangeChunk {
    /// Compact blocks in ascending height order.
    pub blocks: Vec<CompactBlockArtifact>,
    /// Stored bytes the engine read to produce `blocks`, when it can tell.
    pub fetched_bytes: u64,
}

/// One engine reader that returns every compact block of a requested range.
pub trait RangeChunkReader: Send + 'static {
    /// Reads every block of `range` in ascending order.
    fn read_chunk(
        &mut self,
        range: BlockHeightRange,
    ) -> impl Future<Output = Result<RangeChunk, BenchError>> + Send;
}

/// Throughput of one reader over the complete range.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RangeStreamingReaderResult {
    /// Zero-based reader ordinal.
    pub worker_index: u32,
    /// Blocks this reader returned.
    pub block_count: u64,
    /// Encoded compact-block protobuf bytes this reader returned.
    pub output_bytes: u64,
    /// Stored bytes this reader fetched from the engine.
    pub fetched_bytes: u64,
    /// Chunks this reader requested.
    pub chunk_count: u64,
    /// Wall time from the common start to this reader's last block.
    pub elapsed_seconds: f64,
    /// `block_count / elapsed_seconds`.
    pub blocks_per_second: f64,
    /// `output_bytes / elapsed_seconds`.
    pub bytes_per_second: f64,
}

/// Complete streaming measurement for one reader count.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RangeStreamingSummary {
    /// First streamed height.
    pub start_height: u32,
    /// Last streamed height.
    pub end_height: u32,
    /// Blocks in the range, streamed once by every reader.
    pub block_count: u64,
    /// Concurrent readers.
    pub reader_count: u32,
    /// Maximum blocks per chunk.
    pub chunk_blocks: u32,
    /// Wall time from the common start to the last reader's last block.
    pub wall_clock_seconds: f64,
    /// Mean of the per-reader block rates, the ADR-0004 streaming statistic.
    pub per_reader_blocks_per_second_mean: f64,
    /// Slowest reader's block rate.
    pub per_reader_blocks_per_second_min: f64,
    /// Mean of the per-reader output byte rates.
    pub per_reader_bytes_per_second_mean: f64,
    /// Blocks returned by all readers divided by `wall_clock_seconds`.
    pub aggregate_blocks_per_second: f64,
    /// Output bytes returned by all readers divided by `wall_clock_seconds`.
    pub aggregate_bytes_per_second: f64,
    /// Per-chunk read latency across every reader.
    pub chunk_latencies_ms: LatencyPercentilesMillis,
    /// Output evidence every reader returned identically.
    pub output: CompactBlockRangeOutputEvidence,
    /// Per-reader throughput.
    pub readers: Vec<RangeStreamingReaderResult>,
}

struct ReaderOutcome {
    result: RangeStreamingReaderResult,
    output: CompactBlockRangeOutputEvidence,
    chunk_latencies_ms: Vec<f64>,
}

/// Streams `plan` once per reader, all readers starting together.
pub async fn run_range_streaming<R: RangeChunkReader>(
    plan: RangeStreamingPlan,
    readers: Vec<R>,
) -> Result<RangeStreamingSummary, BenchError> {
    let expected_readers = usize::try_from(plan.reader_count.get()).unwrap_or(usize::MAX);
    if readers.len() != expected_readers {
        return Err(BenchError::invalid_argument(format!(
            "range streaming expected {expected_readers} readers, received {}",
            readers.len()
        )));
    }
    let start_gate = StartGate {
        barrier: Arc::new(Barrier::new(readers.len())),
        started: Arc::new(OnceLock::new()),
    };
    let mut handles = Vec::with_capacity(readers.len());
    for (worker_index, reader) in (0_u32..).zip(readers) {
        handles.push(tokio::spawn(stream_one_reader(
            plan,
            worker_index,
            reader,
            start_gate.clone(),
        )));
    }
    let mut outcomes = Vec::with_capacity(handles.len());
    let mut first_error = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(outcome)) => outcomes.push(outcome),
            Ok(Err(error)) => {
                first_error.get_or_insert(error);
            }
            Err(join_error) => {
                first_error.get_or_insert_with(|| {
                    BenchError::report_format(format!(
                        "range streaming reader task failed: {join_error}"
                    ))
                });
            }
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    let wall_clock_seconds = outcomes
        .iter()
        .map(|outcome| outcome.result.elapsed_seconds)
        .fold(0.0, f64::max);
    summarize(plan, wall_clock_seconds, &outcomes)
}

/// Releases every reader together and records the one instant all of their
/// timers start from.
#[derive(Clone)]
struct StartGate {
    barrier: Arc<Barrier>,
    started: Arc<OnceLock<Instant>>,
}

impl StartGate {
    /// Waits for every reader, then returns the instant the first released
    /// reader observed. A reader the scheduler polls later still times from
    /// that instant, so its wait for a worker counts against its throughput.
    async fn open(&self) -> Instant {
        self.barrier.wait().await;
        *self.started.get_or_init(Instant::now)
    }
}

async fn stream_one_reader<R: RangeChunkReader>(
    plan: RangeStreamingPlan,
    worker_index: u32,
    mut reader: R,
    start_gate: StartGate,
) -> Result<ReaderOutcome, BenchError> {
    let started = start_gate.open().await;
    let mut digest = CompactBlockRangeOutputDigest::starting_at(plan.start_height);
    let mut fetched_bytes = 0_u64;
    let mut chunk_latencies_ms = Vec::new();
    let mut next_start = Some(plan.start_height);
    while let Some(chunk_start) = next_start.filter(|height| *height <= plan.end_height) {
        let chunk = plan.chunk_ending_after(chunk_start);
        let chunk_started = Instant::now();
        let returned = reader.read_chunk(chunk).await?;
        chunk_latencies_ms.push(chunk_started.elapsed().as_secs_f64() * 1_000.0);
        for block in &returned.blocks {
            digest.push(block)?;
        }
        if digest.next_height() != chunk.end.next().unwrap_or(chunk.end) {
            return Err(BenchError::report_format(format!(
                "range streaming reader {worker_index} returned an incomplete chunk {}..={}",
                chunk.start.value(),
                chunk.end.value()
            )));
        }
        fetched_bytes = fetched_bytes.saturating_add(returned.fetched_bytes);
        next_start = chunk.end.next();
    }
    let elapsed_seconds = started.elapsed().as_secs_f64().max(f64::EPSILON);
    let output = digest.finish()?;
    let chunk_count = u64::try_from(chunk_latencies_ms.len()).unwrap_or(u64::MAX);
    let block_count = u64::from(output.block_count);
    Ok(ReaderOutcome {
        result: RangeStreamingReaderResult {
            worker_index,
            block_count,
            output_bytes: output.stored_bytes,
            fetched_bytes,
            chunk_count,
            elapsed_seconds,
            blocks_per_second: u64_to_f64(block_count) / elapsed_seconds,
            bytes_per_second: u64_to_f64(output.stored_bytes) / elapsed_seconds,
        },
        output,
        chunk_latencies_ms,
    })
}

fn summarize(
    plan: RangeStreamingPlan,
    wall_clock_seconds: f64,
    outcomes: &[ReaderOutcome],
) -> Result<RangeStreamingSummary, BenchError> {
    let first_output = outcomes
        .first()
        .map(|outcome| outcome.output.clone())
        .ok_or_else(|| BenchError::report_format("range streaming ran no readers"))?;
    if outcomes
        .iter()
        .any(|outcome| outcome.output != first_output)
    {
        return Err(BenchError::report_format(
            "range streaming readers returned different compact-block output for one range",
        ));
    }
    if u64::from(first_output.block_count) != plan.block_count() {
        return Err(BenchError::report_format(
            "range streaming output block count disagrees with the planned range",
        ));
    }
    let wall_clock_seconds = wall_clock_seconds.max(f64::EPSILON);
    let reader_count = f64::from(plan.reader_count.get());
    let readers: Vec<_> = outcomes
        .iter()
        .map(|outcome| outcome.result.clone())
        .collect();
    let chunk_samples: Vec<f64> = outcomes
        .iter()
        .flat_map(|outcome| outcome.chunk_latencies_ms.iter().copied())
        .collect();
    let total_blocks: u64 = readers.iter().map(|reader| reader.block_count).sum();
    let total_bytes: u64 = readers.iter().map(|reader| reader.output_bytes).sum();
    Ok(RangeStreamingSummary {
        start_height: plan.start_height.value(),
        end_height: plan.end_height.value(),
        block_count: plan.block_count(),
        reader_count: plan.reader_count.get(),
        chunk_blocks: plan.chunk_blocks.get(),
        wall_clock_seconds,
        per_reader_blocks_per_second_mean: readers
            .iter()
            .map(|reader| reader.blocks_per_second)
            .sum::<f64>()
            / reader_count,
        per_reader_blocks_per_second_min: readers
            .iter()
            .map(|reader| reader.blocks_per_second)
            .fold(f64::INFINITY, f64::min),
        per_reader_bytes_per_second_mean: readers
            .iter()
            .map(|reader| reader.bytes_per_second)
            .sum::<f64>()
            / reader_count,
        aggregate_blocks_per_second: u64_to_f64(total_blocks) / wall_clock_seconds,
        aggregate_bytes_per_second: u64_to_f64(total_bytes) / wall_clock_seconds,
        chunk_latencies_ms: LatencyPercentilesMillis::from_samples(&chunk_samples),
        output: first_output,
        readers,
    })
}

#[allow(
    clippy::cast_precision_loss,
    reason = "block and byte counters convert to f64 only to report rates"
)]
const fn u64_to_f64(count: u64) -> f64 {
    count as f64
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::num::NonZeroU32;

    use zinder_core::{
        BlockHash, BlockHeight, BlockHeightRange, BlockId, CompactBlockArtifact,
        CompactChainMetadata,
    };

    use super::{RangeChunk, RangeChunkReader, RangeStreamingPlan, run_range_streaming};
    use crate::BenchError;

    fn block(height: u32, salt: u8) -> CompactBlockArtifact {
        let hash_byte = u8::try_from(height % 251).unwrap_or(0).wrapping_add(salt);
        CompactBlockArtifact::empty(
            BlockId::new(
                BlockHeight::new(height),
                BlockHash::from_bytes([hash_byte; 32]),
            ),
            BlockHash::from_bytes([hash_byte.wrapping_sub(1); 32]),
            height,
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        )
    }

    struct SyntheticReader {
        salt: u8,
        skip_last: bool,
    }

    impl RangeChunkReader for SyntheticReader {
        fn read_chunk(
            &mut self,
            range: BlockHeightRange,
        ) -> impl Future<Output = Result<RangeChunk, BenchError>> + Send {
            let end = if self.skip_last {
                range.end.value().saturating_sub(1)
            } else {
                range.end.value()
            };
            let blocks = (range.start.value()..=end)
                .map(|height| block(height, self.salt))
                .collect();
            std::future::ready(Ok(RangeChunk {
                blocks,
                fetched_bytes: 10,
            }))
        }
    }

    fn plan(readers: u32) -> Result<RangeStreamingPlan, BenchError> {
        RangeStreamingPlan::new(
            BlockHeight::new(5),
            BlockHeight::new(27),
            NonZeroU32::new(readers).ok_or_else(|| BenchError::invalid_argument("zero"))?,
            NonZeroU32::new(10).ok_or_else(|| BenchError::invalid_argument("zero"))?,
        )
    }

    #[tokio::test]
    async fn every_reader_streams_the_whole_range_in_bounded_chunks() -> Result<(), BenchError> {
        let readers = (0..3)
            .map(|_| SyntheticReader {
                salt: 0,
                skip_last: false,
            })
            .collect();
        let summary = run_range_streaming(plan(3)?, readers).await?;
        assert_eq!(summary.block_count, 23);
        assert_eq!(summary.output.block_count, 23);
        assert_eq!(summary.output.first_height, 5);
        assert_eq!(summary.output.last_height, 27);
        assert_eq!(summary.readers.len(), 3);
        assert!(summary.readers.iter().all(|reader| reader.chunk_count == 3));
        assert_eq!(summary.chunk_latencies_ms.sample_count, 9);
        assert!(summary.per_reader_blocks_per_second_mean > 0.0);
        Ok(())
    }

    /// Returns every chunk immediately after blocking its thread, so on a
    /// current-thread runtime one reader finishes before the next is polled.
    struct BlockingReader;

    const BLOCKING_CHUNK: std::time::Duration = std::time::Duration::from_millis(15);

    impl RangeChunkReader for BlockingReader {
        fn read_chunk(
            &mut self,
            range: BlockHeightRange,
        ) -> impl Future<Output = Result<RangeChunk, BenchError>> + Send {
            std::thread::sleep(BLOCKING_CHUNK);
            let blocks = (range.start.value()..=range.end.value())
                .map(|height| block(height, 0))
                .collect();
            std::future::ready(Ok(RangeChunk {
                blocks,
                fetched_bytes: 0,
            }))
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_reader_polled_late_times_from_the_common_start() -> Result<(), BenchError> {
        let summary = run_range_streaming(plan(2)?, vec![BlockingReader, BlockingReader]).await?;
        let one_reader_work = BLOCKING_CHUNK.as_secs_f64() * 3.0;
        let mut elapsed: Vec<f64> = summary
            .readers
            .iter()
            .map(|reader| reader.elapsed_seconds)
            .collect();
        elapsed.sort_by(f64::total_cmp);
        assert!(
            elapsed
                .first()
                .is_some_and(|first| *first >= one_reader_work)
        );
        assert!(
            elapsed
                .last()
                .is_some_and(|last| *last >= 2.0 * one_reader_work),
            "the reader that waited for the first must count that wait: {elapsed:?}"
        );
        assert!(
            elapsed
                .last()
                .is_some_and(|last| (last - summary.wall_clock_seconds).abs() < 1e-12)
        );
        Ok(())
    }

    #[tokio::test]
    async fn readers_returning_different_blocks_or_short_chunks_fail() -> Result<(), BenchError> {
        let disagreeing = vec![
            SyntheticReader {
                salt: 0,
                skip_last: false,
            },
            SyntheticReader {
                salt: 7,
                skip_last: false,
            },
        ];
        assert!(run_range_streaming(plan(2)?, disagreeing).await.is_err());

        let short = vec![SyntheticReader {
            salt: 0,
            skip_last: true,
        }];
        assert!(run_range_streaming(plan(1)?, short).await.is_err());
        Ok(())
    }
}
