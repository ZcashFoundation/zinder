//! Compact-block range streaming through the canonical reader `zinder-wallet-query`
//! serves from.
//!
//! Streams one contiguous ascending range from a start height to the READY tip
//! with concurrent readers, the `RocksDB` baseline for the `PostgreSQL`
//! streaming gate.

use std::{num::NonZeroU32, sync::Arc};

use clap::Args;
use serde::Serialize;
use zinder_bench::{
    BenchError,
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
use zinder_core::{BlockHeight, BlockHeightRange, UnixTimestampMillis};
use zinder_store::{CanonicalStoreReadyEvidence, RawBlobRetention};
use zinder_wallet_query::{CanonicalReader, RocksDbCanonicalReader, read_on_blocking_thread};

mod read_store;

use read_store::{ReadEnvironment, ReadStore, ReadStoreArgs, ReadyFenceSummary};

const REPORT_FORMAT_VERSION: u16 = 5;

/// CLI contract for `rocksdb-compact-block-range`.
#[derive(Args)]
pub(crate) struct CompactBlockRangeArgs {
    #[command(flatten)]
    pub(crate) store: ReadStoreArgs,
    #[command(flatten)]
    provenance: CampaignProvenanceArgs,
    /// Stream one contiguous ascending range from this height to the READY tip.
    #[arg(long)]
    streaming_start_height: u32,
    /// Concurrent readers that each stream the complete range.
    #[arg(long, default_value_t = 1)]
    streaming_readers: u32,
    /// Maximum blocks per streamed chunk.
    #[arg(long, default_value_t = DEFAULT_RANGE_STREAMING_CHUNK_BLOCKS)]
    streaming_chunk_blocks: u32,
    /// Stream the range once with one reader before the measured pass, so the
    /// readers start from caches warmed by a full read, as the `PostgreSQL`
    /// arm's readers do after its fresh validation.
    #[arg(long)]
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
    /// Always `range-streaming`.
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
    cases: [(); 0],
    bounded_cases: [(); 0],
    /// Cache state the streaming readers started from.
    range_streaming_cache_treatment: &'static str,
    range_streaming: RangeStreamingSummary,
}

/// One range-streaming measurement request.
#[derive(Clone, Copy)]
struct StreamingRequest {
    start_height: BlockHeight,
    reader_count: NonZeroU32,
    chunk_blocks: NonZeroU32,
    warm_up: bool,
}

/// What the streaming run measured, before the report adds provenance.
struct StreamingMeasurement {
    ready: CanonicalStoreReadyEvidence,
    raw_blob_retention: RawBlobRetention,
    range_streaming_cache_treatment: &'static str,
    range_streaming: RangeStreamingSummary,
}

pub(crate) async fn run_rocksdb_compact_block_range(
    args: &CompactBlockRangeArgs,
) -> Result<RocksDbCompactBlockRangeReport, BenchError> {
    let started_at_unix_millis = UnixTimestampMillis::now().value();
    args.provenance.validate()?;
    let request = StreamingRequest {
        start_height: BlockHeight::new(args.streaming_start_height),
        reader_count: nonzero(args.streaming_readers, "--streaming-readers")?,
        chunk_blocks: nonzero(args.streaming_chunk_blocks, "--streaming-chunk-blocks")?,
        warm_up: args.streaming_warm_up,
    };
    let (store, environment) = args.store.prepare()?;
    let measured = run_range_streaming_mode(&store, request).await?;
    let provenance = args.provenance.provenance(
        &args.store.software_revision,
        (started_at_unix_millis, UnixTimestampMillis::now().value()),
    );
    Ok(build_range_streaming_report(
        measured,
        provenance,
        environment,
    ))
}

fn build_range_streaming_report(
    measured: StreamingMeasurement,
    provenance: ReportProvenance,
    environment: ReadEnvironment,
) -> RocksDbCompactBlockRangeReport {
    RocksDbCompactBlockRangeReport {
        contract_identity: "rocksdb-compact-block-range",
        report_format_version: REPORT_FORMAT_VERSION,
        mode: "range-streaming",
        raw_blob_retention: measured.raw_blob_retention.as_kebab_case(),
        provenance,
        environment,
        ready_fence: measured.ready.into(),
        cases: [],
        bounded_cases: [],
        range_streaming_cache_treatment: measured.range_streaming_cache_treatment,
        range_streaming: measured.range_streaming,
    }
}

fn nonzero(count: u32, flag: &str) -> Result<NonZeroU32, BenchError> {
    NonZeroU32::new(count)
        .ok_or_else(|| BenchError::invalid_argument(format!("{flag} must be greater than zero")))
}

/// One streaming reader sharing the process-wide canonical reader, as
/// concurrent `zinder-wallet-query` requests do.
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
) -> Result<StreamingMeasurement, BenchError> {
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
    Ok(StreamingMeasurement {
        ready,
        raw_blob_retention,
        range_streaming_cache_treatment: if request.warm_up {
            RANGE_STREAMING_WARM_CACHE_TREATMENT
        } else {
            RANGE_STREAMING_AS_OPENED_CACHE_TREATMENT
        },
        range_streaming: summary,
    })
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use zinder_bench::compact_block_range_output::compact_block_range_output;

    use super::{BenchError, BlockHeight, BlockHeightRange, ReadStore, run_range_streaming_mode};

    /// A secondary opened against a READY fence refuses a store whose writer
    /// moved since the fence was read, instead of timing another chain.
    #[test]
    fn a_secondary_refuses_another_ready_fence() -> Result<(), Box<dyn std::error::Error>> {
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
            "warm-after-full-read"
        );
        let streamed = report.range_streaming;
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
    /// blocks, so the report names the retention the store admitted.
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
        Ok(())
    }

    #[tokio::test]
    async fn serialized_v5_range_streaming_report_preserves_empty_case_arrays()
    -> Result<(), Box<dyn std::error::Error>> {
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
        };
        let measured = run_range_streaming_mode(
            &store,
            super::StreamingRequest {
                start_height: BlockHeight::new(1),
                reader_count: NonZeroU32::MIN,
                chunk_blocks: NonZeroU32::MIN,
                warm_up: false,
            },
        )
        .await?;
        let provenance = super::CampaignProvenanceArgs {
            trial_id: None,
            runner_id: None,
            runner_host: None,
            cpu_limit_cores: None,
            memory_limit_bytes: None,
            storage_class: None,
            image_reference: None,
        }
        .provenance("test-rev", (1, 2));
        let environment =
            super::ReadEnvironment::for_test(store.primary, store.budget.block_cache_bytes);
        let report = super::build_range_streaming_report(measured, provenance, environment);
        let serialized = serde_json::to_value(&report)?;
        assert_eq!(serialized["report_format_version"], 5);
        assert_eq!(serialized["mode"], "range-streaming");
        assert_eq!(serialized["cases"], serde_json::json!([]));
        assert_eq!(serialized["bounded_cases"], serde_json::json!([]));
        Ok(())
    }
}
