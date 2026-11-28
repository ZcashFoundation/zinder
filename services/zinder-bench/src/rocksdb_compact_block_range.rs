//! Compact-block range measurements through the admitted canonical secondary
//! API and through the canonical reader `zinder-query` serves from.
//!
//! The default mode times fixed ranges ending at the READY tip. The
//! range-streaming mode instead streams one contiguous ascending range from a
//! start height to the tip with concurrent readers, the `RocksDB` baseline for
//! the segmented `PostgreSQL` streaming gate.

use std::{num::NonZeroU32, sync::Arc};

use clap::Args;
use serde::Serialize;
use zinder_bench::{
    BenchError,
    compact_block_range_output::{CompactBlockRangeOutputEvidence, compact_block_range_output},
    range_streaming::{
        DEFAULT_RANGE_STREAMING_CHUNK_BLOCKS, RangeChunk, RangeChunkReader, RangeStreamingPlan,
        RangeStreamingSummary, run_range_streaming,
    },
};
use zinder_compat_lightwalletd::{BLOCK_RANGE_CHUNK_MAX_BYTES, BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES};
use zinder_core::{BlockHeight, BlockHeightRange, CompactBlockArtifact};
use zinder_query::{
    CanonicalReader, DEFAULT_MAX_COMPACT_BLOCK_RANGE, RocksDbCanonicalReader,
    read_on_blocking_thread,
};
use zinder_store::{CanonicalStoreReadyEvidence, HeightOrder, RocksDbStatisticsLevel};

use crate::rocksdb_read_bench::{
    ReadCounters, ReadEnvironment, ReadStore, ReadStoreArgs, ReadyFenceSummary, TimedRead, measure,
    measure_reader,
};

const RANGE_BLOCK_COUNTS: [u32; 3] = [128, 512, 1_024];
const REPORT_FORMAT_VERSION: u16 = 5;

/// CLI contract for `rocksdb-compact-block-range`.
#[derive(Args)]
pub(crate) struct CompactBlockRangeArgs {
    #[command(flatten)]
    pub(crate) store: ReadStoreArgs,
    /// Stream one contiguous ascending range from this height to the READY
    /// tip instead of timing the fixed ranges.
    #[arg(long)]
    streaming_start_height: Option<u32>,
    /// Concurrent readers that each stream the complete range.
    #[arg(long, default_value_t = 1, requires = "streaming_start_height")]
    streaming_readers: u32,
    /// Maximum blocks per streamed chunk.
    #[arg(long, default_value_t = DEFAULT_RANGE_STREAMING_CHUNK_BLOCKS, requires = "streaming_start_height")]
    streaming_chunk_blocks: u32,
}

#[derive(Serialize)]
pub(crate) struct RocksDbCompactBlockRangeReport {
    contract_identity: &'static str,
    report_format_version: u16,
    /// `fixed-cases` or `range-streaming`.
    mode: &'static str,
    /// Raw-blob retention persisted in the measured store, which fixes its stored module set.
    raw_blob_retention: &'static str,
    #[serde(flatten)]
    environment: ReadEnvironment,
    ready_fence: ReadyFenceSummary,
    cases: Vec<CompactBlockRangeCase>,
    bounded_cases: Vec<CompactBlockRangeCase>,
    range_streaming: Option<RangeStreamingSummary>,
}

#[derive(Serialize)]
struct CompactBlockRangeCase {
    io_mode: &'static str,
    order: &'static str,
    max_bytes: Option<usize>,
    requested_block_count: u32,
    range_start_height: u32,
    range_end_height: u32,
    fresh_secondary_open_seconds: f64,
    cold: CompactBlockRangeMeasurement,
    warm: CompactBlockRangeMeasurement,
    canonical_reader: CanonicalReaderRangeCase,
}

/// The same range read through `zinder_query::CanonicalReader` on a second
/// fresh secondary, including the hop to the blocking pool that
/// `zinder-query` makes for every read.
#[derive(Serialize)]
struct CanonicalReaderRangeCase {
    io_mode: &'static str,
    fresh_secondary_open_seconds: f64,
    cold: CompactBlockRangeMeasurement,
    warm: CompactBlockRangeMeasurement,
}

#[derive(Serialize)]
struct CompactBlockRangeMeasurement {
    seconds: f64,
    blocks_per_second: f64,
    #[serde(flatten)]
    counters: ReadCounters,
    output: CompactBlockRangeOutputEvidence,
}

#[derive(Clone, Copy)]
struct RangeRead {
    block_count: u32,
    order: HeightOrder,
    max_bytes: Option<usize>,
}

pub(crate) async fn run_rocksdb_compact_block_range(
    args: &CompactBlockRangeArgs,
) -> Result<RocksDbCompactBlockRangeReport, BenchError> {
    let streaming = args
        .streaming_start_height
        .map(|start_height| {
            Ok::<_, BenchError>((
                BlockHeight::new(start_height),
                nonzero(args.streaming_readers, "--streaming-readers")?,
                nonzero(args.streaming_chunk_blocks, "--streaming-chunk-blocks")?,
            ))
        })
        .transpose()?;
    let (store, environment) = args.store.prepare()?;
    if let Some((start_height, readers, chunk_blocks)) = streaming {
        return run_range_streaming_mode(
            &store,
            environment,
            (start_height, readers, chunk_blocks),
        )
        .await;
    }
    let mut ready = None;
    let mut cases = Vec::new();
    for block_count in RANGE_BLOCK_COUNTS {
        let request = RangeRead {
            block_count,
            order: HeightOrder::Ascending,
            max_bytes: None,
        };
        cases.push(measure_case(&store, &mut ready, request).await?);
    }
    let mut bounded_cases = Vec::new();
    for order in [HeightOrder::Ascending, HeightOrder::Descending] {
        for max_bytes in [
            BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES,
            BLOCK_RANGE_CHUNK_MAX_BYTES,
        ] {
            let request = RangeRead {
                block_count: DEFAULT_MAX_COMPACT_BLOCK_RANGE.get(),
                order,
                max_bytes: Some(max_bytes),
            };
            bounded_cases.push(measure_case(&store, &mut ready, request).await?);
        }
    }
    let ready = ready.ok_or_else(|| BenchError::report_format("no compact-block cases"))?;
    Ok(RocksDbCompactBlockRangeReport {
        contract_identity: "rocksdb-compact-block-range",
        report_format_version: REPORT_FORMAT_VERSION,
        mode: "fixed-cases",
        raw_blob_retention: store.raw_blob_retention.as_kebab_case(),
        environment,
        ready_fence: ready.into(),
        cases,
        bounded_cases,
        range_streaming: None,
    })
}

fn nonzero(count: u32, flag: &str) -> Result<NonZeroU32, BenchError> {
    NonZeroU32::new(count)
        .ok_or_else(|| BenchError::invalid_argument(format!("{flag} must be greater than zero")))
}

/// One streaming reader sharing the process-wide canonical reader, as
/// concurrent `zinder-query` requests do.
struct RocksDbRangeChunkReader {
    reader: Arc<RocksDbCanonicalReader>,
}

impl RangeChunkReader for RocksDbRangeChunkReader {
    async fn read_chunk(&mut self, range: BlockHeightRange) -> Result<RangeChunk, BenchError> {
        let reader = Arc::clone(&self.reader);
        let blocks = tokio::task::spawn_blocking(move || {
            read_on_blocking_thread(reader.compact_blocks_in_range(range))
        })
        .await
        .map_err(|error| BenchError::canonical_read(error.to_string()))?
        .map_err(|error| BenchError::canonical_read(error.to_string()))?;
        Ok(RangeChunk {
            blocks,
            fetched_bytes: 0,
        })
    }
}

async fn run_range_streaming_mode(
    store: &ReadStore,
    environment: ReadEnvironment,
    (start_height, reader_count, chunk_blocks): (BlockHeight, NonZeroU32, NonZeroU32),
) -> Result<RocksDbCompactBlockRangeReport, BenchError> {
    let (secondary, _open_seconds) = store.open("range-streaming", None)?;
    let ready = secondary.ready_evidence();
    if start_height < ready.first_retained_block.height {
        return Err(BenchError::invalid_argument(
            "--streaming-start-height precedes the retained canonical history",
        ));
    }
    let plan = RangeStreamingPlan::new(
        start_height,
        ready.visible_tip.height,
        reader_count,
        chunk_blocks,
    )?;
    let reader = Arc::new(
        RocksDbCanonicalReader::new(secondary)
            .map_err(|error| BenchError::canonical_read(error.to_string()))?,
    );
    let readers = (0..reader_count.get())
        .map(|_| RocksDbRangeChunkReader {
            reader: Arc::clone(&reader),
        })
        .collect();
    let summary = run_range_streaming(plan, readers).await?;
    Ok(RocksDbCompactBlockRangeReport {
        contract_identity: "rocksdb-compact-block-range",
        report_format_version: REPORT_FORMAT_VERSION,
        mode: "range-streaming",
        raw_blob_retention: store.raw_blob_retention.as_kebab_case(),
        environment,
        ready_fence: ready.into(),
        cases: Vec::new(),
        bounded_cases: Vec::new(),
        range_streaming: Some(summary),
    })
}

async fn measure_case(
    store: &ReadStore,
    fence: &mut Option<CanonicalStoreReadyEvidence>,
    request: RangeRead,
) -> Result<CompactBlockRangeCase, BenchError> {
    let order = match request.order {
        HeightOrder::Ascending => "ascending",
        HeightOrder::Descending => "descending",
    };
    let case = format!(
        "range-{}-{order}-{}",
        request.block_count,
        request.max_bytes.unwrap_or_default()
    );
    let (secondary, open_seconds) = store.open(&case, fence.as_ref())?;
    let io_mode = secondary.io_mode().as_str();
    let ready = secondary.ready_evidence();
    *fence = Some(ready);
    let range = range_ending_at_ready_tip(&ready, request.block_count)?;
    let direct = || {
        let sample = measure(&secondary, store.budget.statistics_level, || {
            Ok(match request.max_bytes {
                Some(bytes) => {
                    secondary.compact_blocks_in_range_up_to(range, request.order, bytes)?
                }
                None => secondary.compact_blocks_in_range(range)?,
            })
        })?;
        request.measurement(sample, range)
    };
    let cold = direct()?;
    let warm = direct()?;
    drop(secondary);
    let (secondary, reader_open_seconds) = store.open(&format!("{case}-reader"), Some(&ready))?;
    let reader = Arc::new(
        RocksDbCanonicalReader::new(secondary)
            .map_err(|error| BenchError::canonical_read(error.to_string()))?,
    );
    let reader_cold = request
        .reader_measurement(&reader, range, store.budget.statistics_level)
        .await?;
    let reader_warm = request
        .reader_measurement(&reader, range, store.budget.statistics_level)
        .await?;
    if [&warm.output, &reader_cold.output, &reader_warm.output]
        .into_iter()
        .any(|output| *output != cold.output)
    {
        return Err(BenchError::report_format(format!(
            "compact-block outputs differ for {case}"
        )));
    }
    Ok(CompactBlockRangeCase {
        io_mode,
        order,
        max_bytes: request.max_bytes,
        requested_block_count: request.block_count,
        range_start_height: range.start.value(),
        range_end_height: range.end.value(),
        fresh_secondary_open_seconds: open_seconds,
        cold,
        warm,
        canonical_reader: CanonicalReaderRangeCase {
            io_mode: reader.secondary().io_mode().as_str(),
            fresh_secondary_open_seconds: reader_open_seconds,
            cold: reader_cold,
            warm: reader_warm,
        },
    })
}

impl RangeRead {
    async fn reader_measurement(
        self,
        reader: &Arc<RocksDbCanonicalReader>,
        range: BlockHeightRange,
        level: RocksDbStatisticsLevel,
    ) -> Result<CompactBlockRangeMeasurement, BenchError> {
        let sample = measure_reader(Arc::clone(reader), level, move |reader| {
            self.max_bytes.map_or_else(
                || read_on_blocking_thread(reader.compact_blocks_in_range(range)),
                |bytes| {
                    read_on_blocking_thread(
                        reader.compact_blocks_in_range_up_to(range, self.order, bytes),
                    )
                },
            )
        })
        .await?;
        self.measurement(sample, range)
    }

    fn measurement(
        self,
        sample: TimedRead<Vec<CompactBlockArtifact>>,
        range: BlockHeightRange,
    ) -> Result<CompactBlockRangeMeasurement, BenchError> {
        let TimedRead {
            rows,
            seconds,
            counters,
        } = sample;
        let (returned, count) = if self.max_bytes.is_some() {
            let count = u32::try_from(rows.len())
                .map_err(|_| BenchError::report_format("oversized compact-block chunk"))?;
            if count == 0 || count > self.block_count {
                return Err(BenchError::report_format(
                    "bounded read returned an invalid row count",
                ));
            }
            let returned = match self.order {
                HeightOrder::Ascending => BlockHeightRange::inclusive(
                    range.start,
                    BlockHeight::new(range.start.value() + (count - 1)),
                ),
                HeightOrder::Descending => BlockHeightRange::inclusive(
                    BlockHeight::new(range.end.value() - (count - 1)),
                    range.end,
                ),
            };
            (returned, count)
        } else {
            (range, self.block_count)
        };
        let output = compact_block_range_output(&rows, returned, count)?;
        if count > 1
            && self
                .max_bytes
                .is_some_and(|max| u128::from(output.stored_bytes) > max as u128)
        {
            return Err(BenchError::report_format(
                "multi-block chunk exceeds its stored byte budget",
            ));
        }
        Ok(CompactBlockRangeMeasurement {
            seconds,
            blocks_per_second: f64::from(count) / seconds.max(f64::EPSILON),
            counters,
            output,
        })
    }
}

fn range_ending_at_ready_tip(
    ready: &CanonicalStoreReadyEvidence,
    block_count: u32,
) -> Result<BlockHeightRange, BenchError> {
    let start = block_count
        .checked_sub(1)
        .and_then(|offset| ready.visible_tip.height.value().checked_sub(offset))
        .ok_or_else(|| BenchError::invalid_argument("requested range underflows block height"))?;
    if start < ready.first_retained_block.height.value() {
        return Err(BenchError::invalid_argument(format!(
            "requested {block_count}-block range starts before retained canonical history"
        )));
    }
    Ok(BlockHeightRange::inclusive(
        BlockHeight::new(start),
        ready.visible_tip.height,
    ))
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use super::{
        BenchError, BlockHeight, BlockHeightRange, ReadStore, compact_block_range_output,
        run_range_streaming_mode,
    };

    /// The canonical-reader measurement reads only a secondary at the READY
    /// fence the direct measurement read, so a writer that moved between the
    /// two opens fails the case instead of timing another chain.
    #[test]
    fn the_reader_measurement_refuses_a_secondary_at_another_ready_fence()
    -> Result<(), Box<dyn std::error::Error>> {
        let chain = zinder_testkit::ChainFixture::new(zinder_core::Network::ZcashRegtest)
            .with_raw_blob_retention(zinder_store::RawBlobRetention::None)
            .extend_blocks(4);
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let mut writer = zinder_testkit::CanonicalWriterFixture::publish(
            &zinder_testkit::CanonicalBaseline::new(&chain).through(BlockHeight::new(3)),
            &activations,
        )?;
        let canonical_store = writer.canonical_primary_path().to_path_buf();
        let reorg_policy = writer.canonical_primary()?.reorg_policy();
        let secondaries = tempfile::TempDir::new()?;
        let store = ReadStore {
            primary: canonical_store,
            secondary_root: secondaries.path().to_owned(),
            activations,
            reorg_policy,
            raw_blob_retention: zinder_store::RawBlobRetention::None,
            budget: zinder_store::RocksDbResourceBudget::canonical_reader_defaults(),
            evict_page_cache: false,
        };
        let (direct, _) = store.open("direct", None)?;
        let ready = direct.ready_evidence();
        store.open("same-fence", Some(&ready))?;
        writer.append_live_block(&chain)?;
        let moved = store.open("moved-fence", Some(&ready));
        assert!(
            matches!(moved, Err(BenchError::ReportFormat { .. })),
            "a secondary at a moved fence must fail the case"
        );
        Ok(())
    }

    #[tokio::test]
    async fn bounded_chunks_attribute_one_oversized_block_on_both_read_paths()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_store::{HeightOrder, RocksDbStatisticsLevel};
        let chain = zinder_testkit::ChainFixture::new(zinder_core::Network::ZcashRegtest)
            .with_raw_blob_retention(zinder_store::RawBlobRetention::None)
            .extend_blocks(4);
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let writer = zinder_testkit::CanonicalWriterFixture::publish(
            &zinder_testkit::CanonicalBaseline::new(&chain),
            &activations,
        )?;
        let scratch = tempfile::TempDir::new()?;
        let mut store = ReadStore {
            primary: writer.canonical_primary_path().to_path_buf(),
            secondary_root: scratch.path().into(),
            activations,
            reorg_policy: writer.canonical_primary()?.reorg_policy(),
            raw_blob_retention: zinder_store::RawBlobRetention::None,
            budget: zinder_store::RocksDbResourceBudget::canonical_reader_defaults(),
            evict_page_cache: false,
        };
        for (level, order, block_count) in [
            (RocksDbStatisticsLevel::Full, HeightOrder::Descending, 3),
            (RocksDbStatisticsLevel::Tickers, HeightOrder::Ascending, 3),
            (RocksDbStatisticsLevel::Off, HeightOrder::Ascending, 2),
        ] {
            store.budget.statistics_level = level;
            let request = super::RangeRead {
                block_count,
                order,
                max_bytes: Some(1),
            };
            let case = super::measure_case(&store, &mut None, request).await?;
            let expected_height = match order {
                HeightOrder::Ascending => case.range_start_height,
                HeightOrder::Descending => case.range_end_height,
            };
            for measurement in [
                case.cold,
                case.warm,
                case.canonical_reader.cold,
                case.canonical_reader.warm,
            ] {
                assert_eq!(measurement.output.block_count, 1);
                assert_eq!(measurement.output.first_height, expected_height);
                assert!(measurement.output.stored_bytes > 1);
                let counters = serde_json::to_value(measurement.counters)?;
                assert_eq!(
                    counters["ticker_deltas"].is_object(),
                    level != RocksDbStatisticsLevel::Off
                );
                assert_eq!(
                    counters["histogram_deltas"].is_object(),
                    level == RocksDbStatisticsLevel::Full
                );
                let io = &counters["perf_context"];
                assert!(
                    io["block_cache_hit_count"].as_u64().unwrap_or_default()
                        + io["block_read_count"].as_u64().unwrap_or_default()
                        > 0
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn bounded_chunks_keep_two_blocks_with_an_exact_budget_or_room_left()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_store::{HeightOrder, encode_compact_block_artifact};

        let chain = zinder_testkit::ChainFixture::new(zinder_core::Network::ZcashRegtest)
            .with_raw_blob_retention(zinder_store::RawBlobRetention::None)
            .extend_blocks(3);
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let writer = zinder_testkit::CanonicalWriterFixture::publish(
            &zinder_testkit::CanonicalBaseline::new(&chain),
            &activations,
        )?;
        let scratch = tempfile::TempDir::new()?;
        let store = ReadStore {
            primary: writer.canonical_primary_path().to_path_buf(),
            secondary_root: scratch.path().into(),
            activations,
            reorg_policy: writer.canonical_primary()?.reorg_policy(),
            raw_blob_retention: zinder_store::RawBlobRetention::None,
            budget: zinder_store::RocksDbResourceBudget::canonical_reader_defaults(),
            evict_page_cache: false,
        };

        let blocks = chain.compact_block_artifacts();
        let [first, middle, last] = blocks.as_slice() else {
            return Err("the fixture must contain three compact blocks".into());
        };
        for (order, pair, excluded) in [
            (HeightOrder::Ascending, [first, middle], last),
            (HeightOrder::Descending, [middle, last], first),
        ] {
            let stored_bytes = pair
                .iter()
                .map(|block| encode_compact_block_artifact(block).len())
                .sum::<usize>();
            let one_byte_short_of_three =
                stored_bytes + encode_compact_block_artifact(excluded).len() - 1;
            for budget in [stored_bytes, one_byte_short_of_three] {
                let request = super::RangeRead {
                    block_count: 3,
                    order,
                    max_bytes: Some(budget),
                };
                let case = super::measure_case(&store, &mut None, request).await?;
                assert_eq!(
                    (
                        case.cold.output.block_count,
                        case.cold.output.first_height,
                        case.cold.output.last_height,
                        case.cold.output.stored_bytes,
                    ),
                    (
                        2,
                        pair[0].height().value(),
                        pair[1].height().value(),
                        u64::try_from(stored_bytes)?
                    ),
                    "{order:?} with a {budget}-byte budget"
                );
                assert_eq!(case.cold.output, case.warm.output);
                assert_eq!(case.cold.output, case.canonical_reader.cold.output);
                assert_eq!(case.cold.output, case.canonical_reader.warm.output);
            }
        }
        Ok(())
    }

    /// Every streaming reader returns the canonical compact blocks from the
    /// start height through the READY tip, so the output digest equals the
    /// digest of the chain's own compact blocks over that range.
    #[tokio::test]
    async fn range_streaming_returns_the_canonical_blocks_to_every_reader()
    -> Result<(), Box<dyn std::error::Error>> {
        let chain = zinder_testkit::ChainFixture::new(zinder_core::Network::ZcashRegtest)
            .with_raw_blob_retention(zinder_store::RawBlobRetention::None)
            .extend_blocks(7);
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let writer = zinder_testkit::CanonicalWriterFixture::publish(
            &zinder_testkit::CanonicalBaseline::new(&chain),
            &activations,
        )?;
        let scratch = tempfile::TempDir::new()?;
        let store = ReadStore {
            primary: writer.canonical_primary_path().to_path_buf(),
            secondary_root: scratch.path().into(),
            activations,
            reorg_policy: writer.canonical_primary()?.reorg_policy(),
            raw_blob_retention: zinder_store::RawBlobRetention::None,
            budget: zinder_store::RocksDbResourceBudget::canonical_reader_defaults(),
            evict_page_cache: false,
        };
        let readers = NonZeroU32::new(3).ok_or("three readers")?;
        let chunk = NonZeroU32::new(2).ok_or("two-block chunks")?;
        let report = run_range_streaming_mode(
            &store,
            sample_environment(&store),
            (BlockHeight::new(2), readers, chunk),
        )
        .await?;
        let streamed = report.range_streaming.ok_or("streaming summary present")?;
        let tip = BlockHeight::new(streamed.end_height);
        let expected_blocks: Vec<_> = chain
            .compact_block_artifacts()
            .into_iter()
            .filter(|block| block.height() >= BlockHeight::new(2) && block.height() <= tip)
            .collect();
        let expected_count = u32::try_from(expected_blocks.len())?;
        let oracle = compact_block_range_output(
            &expected_blocks,
            BlockHeightRange::inclusive(BlockHeight::new(2), tip),
            expected_count,
        )?;
        assert_eq!(streamed.output, oracle);
        assert_eq!(streamed.reader_count, 3);
        assert_eq!(streamed.readers.len(), 3);
        assert!(report.cases.is_empty() && report.bounded_cases.is_empty());
        assert_eq!(report.mode, "range-streaming");

        let before_history = run_range_streaming_mode(
            &store,
            sample_environment(&store),
            (BlockHeight::new(0), readers, chunk),
        )
        .await;
        assert!(matches!(
            before_history,
            Err(BenchError::InvalidArgument { .. })
        ));
        Ok(())
    }

    fn sample_environment(store: &ReadStore) -> crate::rocksdb_read_bench::ReadEnvironment {
        crate::rocksdb_read_bench::ReadEnvironment::for_tests(store)
    }
}
