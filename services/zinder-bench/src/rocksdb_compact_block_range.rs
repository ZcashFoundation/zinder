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
        DEFAULT_RANGE_STREAMING_CHUNK_BLOCKS, RANGE_STREAMING_AS_OPENED_CACHE_TREATMENT,
        RANGE_STREAMING_WARM_CACHE_TREATMENT, RangeChunk, RangeChunkReader, RangeStreamingPlan,
        RangeStreamingSummary, run_range_streaming,
    },
    report::{
        BenchmarkRunProvenance, ReportProvenance, RunnerProvenance, is_immutable_image_reference,
        is_valid_benchmark_trial_id,
    },
};
use zinder_compat_lightwalletd::{BLOCK_RANGE_CHUNK_MAX_BYTES, BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES};
use zinder_core::{BlockHeight, BlockHeightRange, CompactBlockArtifact, UnixTimestampMillis};
use zinder_query::{
    CanonicalReader, DEFAULT_MAX_COMPACT_BLOCK_RANGE, RocksDbCanonicalReader,
    read_on_blocking_thread,
};
use zinder_store::{
    CanonicalStoreReadyEvidence, HeightOrder, RawBlobRetention, RocksDbStatisticsLevel,
};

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
    #[command(flatten)]
    provenance: CampaignProvenanceArgs,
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
    /// Stream the range once with one reader before the measured pass, so the
    /// readers start from caches warmed by a full read, as the segmented
    /// `PostgreSQL` arm's readers do after its fresh validation.
    #[arg(long, requires = "streaming_start_height")]
    streaming_warm_up: bool,
}

/// Campaign identity and the resource envelope of the measuring container.
#[derive(Args)]
struct CampaignProvenanceArgs {
    /// Campaign trial identity shared by the arms of one trial.
    #[arg(long)]
    trial_id: Option<String>,
    /// Stable operator label for the runner.
    #[arg(long)]
    runner_id: Option<String>,
    /// Machine running this measurement, for campaigns spread over hosts.
    #[arg(long)]
    runner_host: Option<String>,
    /// CPU limit applied to the benchmark container, in logical cores.
    #[arg(long)]
    cpu_limit_cores: Option<f64>,
    /// Memory limit applied to the benchmark container, in bytes.
    #[arg(long)]
    memory_limit_bytes: Option<u64>,
    /// Stable operator-defined storage performance class.
    #[arg(long)]
    storage_class: Option<String>,
    /// Immutable container image reference for the measured binary.
    #[arg(long)]
    image_reference: Option<String>,
}

impl CampaignProvenanceArgs {
    fn validate(&self) -> Result<(), BenchError> {
        for (flag, label) in [
            ("--trial-id", self.trial_id.as_deref()),
            ("--runner-host", self.runner_host.as_deref()),
        ] {
            if label.is_some_and(|label| !is_valid_benchmark_trial_id(label)) {
                return Err(BenchError::invalid_argument(format!(
                    "{flag} must be nonblank ASCII without control chars or path separators"
                )));
            }
        }
        if self
            .cpu_limit_cores
            .is_some_and(|cores| !cores.is_finite() || cores <= 0.0)
            || self.memory_limit_bytes == Some(0)
        {
            return Err(BenchError::invalid_argument(
                "--cpu-limit-cores and --memory-limit-bytes must be greater than zero",
            ));
        }
        if self
            .image_reference
            .as_deref()
            .is_some_and(|reference| !is_immutable_image_reference(reference))
        {
            return Err(BenchError::invalid_argument(
                "--image-reference must be a sha256 image ID or digest-pinned reference",
            ));
        }
        Ok(())
    }

    fn provenance(
        &self,
        software_revision: &str,
        (started_at_unix_millis, completed_at_unix_millis): (u64, u64),
    ) -> ReportProvenance {
        ReportProvenance {
            benchmark_version: env!("CARGO_PKG_VERSION"),
            software_revision: Some(software_revision.to_owned()),
            run: BenchmarkRunProvenance {
                trial_id: self.trial_id.clone(),
                fixture_cache_policy: None,
                started_at_unix_millis,
                completed_at_unix_millis,
            },
            runner: RunnerProvenance {
                id: self.runner_id.clone(),
                host_id: self.runner_host.clone(),
                cpu_limit_cores: self.cpu_limit_cores,
                memory_limit_bytes: self.memory_limit_bytes,
                storage_class: self.storage_class.clone(),
            },
            image_reference: self.image_reference.clone(),
            target_os: std::env::consts::OS,
            target_arch: std::env::consts::ARCH,
        }
    }
}

#[derive(Serialize)]
pub(crate) struct RocksDbCompactBlockRangeReport {
    contract_identity: &'static str,
    report_format_version: u16,
    /// `fixed-cases` or `range-streaming`.
    mode: &'static str,
    /// Raw-blob retention the measured store admitted, which fixes its stored
    /// module set. A reader requirement of `none` also admits an `all` store,
    /// so this is read from the opened store, not from `--raw-blob-retention`.
    raw_blob_retention: &'static str,
    /// Trial, run interval, runner, and container resource limits.
    provenance: ReportProvenance,
    #[serde(flatten)]
    environment: ReadEnvironment,
    ready_fence: ReadyFenceSummary,
    cases: Vec<CompactBlockRangeCase>,
    bounded_cases: Vec<CompactBlockRangeCase>,
    /// Cache state the streaming readers started from, in range-streaming mode.
    range_streaming_cache_treatment: Option<&'static str>,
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

/// One range-streaming measurement request.
#[derive(Clone, Copy)]
struct StreamingRequest {
    start_height: BlockHeight,
    reader_count: NonZeroU32,
    chunk_blocks: NonZeroU32,
    warm_up: bool,
}

/// What one mode measured, before the report adds provenance.
struct ModeMeasurement {
    mode: &'static str,
    ready: CanonicalStoreReadyEvidence,
    raw_blob_retention: RawBlobRetention,
    cases: Vec<CompactBlockRangeCase>,
    bounded_cases: Vec<CompactBlockRangeCase>,
    range_streaming_cache_treatment: Option<&'static str>,
    range_streaming: Option<RangeStreamingSummary>,
}

pub(crate) async fn run_rocksdb_compact_block_range(
    args: &CompactBlockRangeArgs,
) -> Result<RocksDbCompactBlockRangeReport, BenchError> {
    let started_at_unix_millis = UnixTimestampMillis::now().value();
    args.provenance.validate()?;
    let streaming = args
        .streaming_start_height
        .map(|start_height| {
            Ok::<_, BenchError>(StreamingRequest {
                start_height: BlockHeight::new(start_height),
                reader_count: nonzero(args.streaming_readers, "--streaming-readers")?,
                chunk_blocks: nonzero(args.streaming_chunk_blocks, "--streaming-chunk-blocks")?,
                warm_up: args.streaming_warm_up,
            })
        })
        .transpose()?;
    let (store, environment) = args.store.prepare()?;
    let measured = match streaming {
        Some(request) => run_range_streaming_mode(&store, request).await?,
        None => run_fixed_cases_mode(&store).await?,
    };
    let provenance = args.provenance.provenance(
        &args.store.software_revision,
        (started_at_unix_millis, UnixTimestampMillis::now().value()),
    );
    Ok(RocksDbCompactBlockRangeReport {
        contract_identity: "rocksdb-compact-block-range",
        report_format_version: REPORT_FORMAT_VERSION,
        mode: measured.mode,
        raw_blob_retention: measured.raw_blob_retention.as_kebab_case(),
        provenance,
        environment,
        ready_fence: measured.ready.into(),
        cases: measured.cases,
        bounded_cases: measured.bounded_cases,
        range_streaming_cache_treatment: measured.range_streaming_cache_treatment,
        range_streaming: measured.range_streaming,
    })
}

async fn run_fixed_cases_mode(store: &ReadStore) -> Result<ModeMeasurement, BenchError> {
    let mut ready = None;
    let mut raw_blob_retention = None;
    let mut cases = Vec::new();
    for block_count in RANGE_BLOCK_COUNTS {
        let request = RangeRead {
            block_count,
            order: HeightOrder::Ascending,
            max_bytes: None,
        };
        cases.push(measure_case(store, (&mut ready, &mut raw_blob_retention), request).await?);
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
            bounded_cases
                .push(measure_case(store, (&mut ready, &mut raw_blob_retention), request).await?);
        }
    }
    let ready = ready.ok_or_else(|| BenchError::report_format("no compact-block cases"))?;
    let raw_blob_retention =
        raw_blob_retention.ok_or_else(|| BenchError::report_format("no compact-block cases"))?;
    Ok(ModeMeasurement {
        mode: "fixed-cases",
        ready,
        raw_blob_retention,
        cases,
        bounded_cases,
        range_streaming_cache_treatment: None,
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
    request: StreamingRequest,
) -> Result<ModeMeasurement, BenchError> {
    let (secondary, _open_seconds) = store.open("range-streaming", None)?;
    let ready = secondary.ready_evidence();
    let raw_blob_retention = secondary.raw_blob_retention();
    if request.start_height < ready.first_retained_block.height {
        return Err(BenchError::invalid_argument(
            "--streaming-start-height precedes the retained canonical history",
        ));
    }
    let plan = RangeStreamingPlan::new(
        request.start_height,
        ready.visible_tip.height,
        request.reader_count,
        request.chunk_blocks,
    )?;
    let reader = Arc::new(
        RocksDbCanonicalReader::new(secondary)
            .map_err(|error| BenchError::canonical_read(error.to_string()))?,
    );
    let chunk_readers = |count: u32| {
        (0..count)
            .map(|_| RocksDbRangeChunkReader {
                reader: Arc::clone(&reader),
            })
            .collect::<Vec<_>>()
    };
    let warm_up = if request.warm_up {
        let one_reader = RangeStreamingPlan {
            reader_count: NonZeroU32::MIN,
            ..plan
        };
        Some(run_range_streaming(one_reader, chunk_readers(1)).await?)
    } else {
        None
    };
    let summary = run_range_streaming(plan, chunk_readers(plan.reader_count.get())).await?;
    if warm_up.is_some_and(|warm| warm.output != summary.output) {
        return Err(BenchError::report_format(
            "the warm-up pass and the measured pass returned different compact blocks",
        ));
    }
    Ok(ModeMeasurement {
        mode: "range-streaming",
        ready,
        raw_blob_retention,
        cases: Vec::new(),
        bounded_cases: Vec::new(),
        range_streaming_cache_treatment: Some(if request.warm_up {
            RANGE_STREAMING_WARM_CACHE_TREATMENT
        } else {
            RANGE_STREAMING_AS_OPENED_CACHE_TREATMENT
        }),
        range_streaming: Some(summary),
    })
}

/// Opens at `fence` when one is set, then records the READY fence and the
/// raw-blob retention the opened store admitted.
async fn measure_case(
    store: &ReadStore,
    (fence, raw_blob_retention): (
        &mut Option<CanonicalStoreReadyEvidence>,
        &mut Option<RawBlobRetention>,
    ),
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
    *raw_blob_retention = Some(secondary.raw_blob_retention());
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
            let case = super::measure_case(&store, (&mut None, &mut None), request).await?;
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
                let case = super::measure_case(&store, (&mut None, &mut None), request).await?;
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
            super::StreamingRequest {
                start_height: BlockHeight::new(2),
                reader_count: readers,
                chunk_blocks: chunk,
                warm_up: true,
            },
        )
        .await?;
        assert_eq!(
            report.range_streaming_cache_treatment,
            Some("warm-after-full-read")
        );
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
            super::StreamingRequest {
                start_height: BlockHeight::new(0),
                reader_count: readers,
                chunk_blocks: chunk,
                warm_up: false,
            },
        )
        .await;
        assert!(matches!(
            before_history,
            Err(BenchError::InvalidArgument { .. })
        ));
        Ok(())
    }

    /// The default `none` requirement also admits a store that keeps raw
    /// blocks, so both modes report the retention the store admitted.
    #[tokio::test]
    async fn an_all_store_opened_with_the_default_requirement_reports_all()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_store::RawBlobRetention;

        let chain = zinder_testkit::ChainFixture::new(zinder_core::Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::All)
            .extend_blocks(4);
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
            raw_blob_retention: RawBlobRetention::None,
            budget: zinder_store::RocksDbResourceBudget::canonical_reader_defaults(),
            evict_page_cache: false,
        };
        let streamed = run_range_streaming_mode(
            &store,
            super::StreamingRequest {
                start_height: BlockHeight::new(1),
                reader_count: NonZeroU32::MIN,
                chunk_blocks: NonZeroU32::MIN,
                warm_up: false,
            },
        )
        .await?;
        assert_eq!(streamed.raw_blob_retention, RawBlobRetention::All);

        let mut raw_blob_retention = None;
        super::measure_case(
            &store,
            (&mut None, &mut raw_blob_retention),
            super::RangeRead {
                block_count: 2,
                order: zinder_store::HeightOrder::Ascending,
                max_bytes: None,
            },
        )
        .await?;
        assert_eq!(raw_blob_retention, Some(RawBlobRetention::All));
        Ok(())
    }
}
