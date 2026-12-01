//! CLI adapter for `zinder-bench postgres-segmented`.

use std::{
    env, fs,
    num::NonZeroU32,
    path::{Path, PathBuf},
};

use clap::{Args, ValueEnum};
use sha2::{Digest, Sha256};
use zinder_bench::{
    BenchError,
    fixture::FixtureManifest,
    postgres_segmented::{
        DEFAULT_MIN_COMMIT_SAMPLES_PER_PHASE, PostgresSegmentedConfig, RangeStreamingConfig,
        attach::AttachConfig,
        mark_build_report_validated,
        pooler::{PgBouncerSettings, read_pgbouncer_settings},
        reader::ReaderConnectionMode,
        run_postgres_segmented_benchmark,
        schema::{
            DEFAULT_LIVE_TAIL_MAX_BLOCKS, DEFAULT_POSTGRES_SEGMENTED_SCHEMA,
            DEFAULT_SETTLED_SEGMENT_BLOCKS, MAX_SETTLED_SEGMENT_BYTES,
        },
    },
    preparation_stages::{PreparationStageSeconds, preparation_stages_from_prometheus},
    range_streaming::{
        DEFAULT_RANGE_STREAMING_CHUNK_BLOCKS, RANGE_STREAMING_NO_EVICTION,
        RANGE_STREAMING_WARM_CACHE_TREATMENT,
    },
    recorder::install_recorder,
    report::{
        BenchmarkReport, FixtureCachePolicy, FixtureSummary, MATCHED_CANONICAL_PUBLICATION_MODE,
        PostgresSegmentedBaselineInput, PostgresSegmentedReportInputs,
        PostgresSegmentedRuntimeEvidence, PostgresSegmentedStreamingBaselineInput,
        RocksDbBuildBaseline, build_postgres_segmented_storage_report,
        is_immutable_image_reference, is_valid_benchmark_trial_id,
    },
    rss::peak_rss,
};
use zinder_core::{BlockHeight, UnixTimestampMillis};

/// Report contract and format the streaming baseline parser accepts.
const ROCKSDB_COMPACT_BLOCK_RANGE_CONTRACT: &str = "rocksdb-compact-block-range";
const ROCKSDB_COMPACT_BLOCK_RANGE_STREAMING_FORMAT_VERSION: u64 = 5;
/// Lifecycle report format that carries fixture provenance, WAL bytes, and preparation stages.
const ROCKSDB_STORAGE_LIFECYCLE_BASELINE_FORMAT_VERSION: u64 = 2;

const DEFAULT_POSTGRES_DATABASE_URL_ENV: &str = "ZINDER_BENCH_POSTGRES_DATABASE_URL";

/// Cli reader connection mode mapped cleanly to [`ReaderConnectionMode`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
#[clap(rename_all = "kebab-case")]
pub(super) enum CliReaderMode {
    /// Readers connect directly to PostgreSQL without an external pooler.
    #[default]
    Direct,
    /// Readers connect through `PgBouncer` in transaction pooling mode.
    PgbouncerTransaction,
}

impl From<CliReaderMode> for ReaderConnectionMode {
    fn from(mode: CliReaderMode) -> Self {
        match mode {
            CliReaderMode::Direct => Self::Direct,
            CliReaderMode::PgbouncerTransaction => Self::PgbouncerTransaction,
        }
    }
}

/// How an attach run's two tip phases divide the tip blocks.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
#[clap(rename_all = "kebab-case")]
pub(super) enum CliTipPhaseLayout {
    /// The phases follow the two halves of the tip blocks on one database.
    #[default]
    Split,
    /// Each phase follows every tip block on its own copy of the build.
    ReplayedOnCopies,
}

/// CLI options for `zinder-bench postgres-segmented`.
#[derive(Args)]
pub(super) struct PostgresSegmentedArgs {
    /// Captured fixture directory containing `manifest.json` and `.seg` files;
    /// with `--attach-build-fixture`, the tip fixture that starts after the build tip.
    #[arg(long)]
    fixture: PathBuf,
    /// Continue the completed build of this fixture in `--schema` instead of
    /// building: follow every `--fixture` block as the tip under readers, then
    /// stream the build's range when `--streaming-start-height` is set.
    #[arg(long, conflicts_with_all = ["rocksdb_baseline_report", "tip_follow_blocks"])]
    attach_build_fixture: Option<PathBuf>,
    /// Environment variable carrying a `PgBouncer` admin console URL (database
    /// `pgbouncer`); a pooled run requires it to record the pooler settings
    /// and to confirm that every reader connects through the pooler.
    #[arg(long)]
    pooler_admin_database_url_env: Option<String>,
    /// How the tip phases divide the tip blocks; `replayed-on-copies`
    /// requires `--uncontended-database-url-env`.
    #[arg(long, value_enum, default_value_t = CliTipPhaseLayout::Split)]
    tip_phase_layout: CliTipPhaseLayout,
    /// Environment variable carrying the writer URL of a second copy of the
    /// build, on which the uncontended phase follows every tip block. An
    /// empty value means the split layout.
    #[arg(long, requires = "attach_build_fixture")]
    uncontended_database_url_env: Option<String>,
    /// JSON-lines file that receives each phase's results as it completes;
    /// defaults to `<report>.phases.jsonl` when `--report` is set.
    #[arg(long)]
    phase_log: Option<PathBuf>,
    /// Environment variable carrying the primary writer PostgreSQL URL.
    #[arg(long, default_value = DEFAULT_POSTGRES_DATABASE_URL_ENV)]
    database_url_env: String,
    /// Optional environment variable carrying a separate reader/PgBouncer URL.
    #[arg(long)]
    reader_database_url_env: Option<String>,
    /// Reader connection pooler mode (`direct` or `pgbouncer-transaction`).
    #[arg(long, value_enum, default_value_t = CliReaderMode::Direct)]
    reader_mode: CliReaderMode,
    /// Target PostgreSQL schema isolated for this benchmark run.
    #[arg(long, default_value = DEFAULT_POSTGRES_SEGMENTED_SCHEMA)]
    schema: String,
    /// Directory of the content-addressed segment blob store that holds the
    /// sealed settled segments; an attach run passes the build's directory.
    #[arg(long)]
    segment_blob_dir: PathBuf,
    /// Also persist and verify `ZSBLKB01` raw consensus block segments.
    #[arg(long, default_value_t = false)]
    full_blocks: bool,
    /// Maximum byte size allowed for any single settled segment (`<= 256 MiB`).
    #[arg(long, default_value_t = MAX_SETTLED_SEGMENT_BYTES)]
    max_segment_bytes: u64,
    /// Target blocks sealed per settled segment batch.
    #[arg(long, default_value_t = DEFAULT_SETTLED_SEGMENT_BLOCKS)]
    settled_segment_blocks: u32,
    /// Maximum blocks retained in `{schema}.canonical_live_tail`.
    #[arg(long, default_value_t = DEFAULT_LIVE_TAIL_MAX_BLOCKS)]
    live_tail_max_blocks: u32,
    /// Trailing blocks replayed one-by-one across uncontended and reader-contended phases.
    #[arg(long)]
    tip_follow_blocks: Option<u32>,
    /// Concurrent `REPEATABLE READ READ ONLY` reader workers active during contended tip-follow.
    #[arg(long, default_value_t = 4)]
    concurrent_readers: u32,
    /// Synthetic mempool transactions admitted and evicted per tip block.
    #[arg(long, default_value_t = 8)]
    mempool_churn_txs_per_block: u32,
    /// Commits each tip phase needs before the commit gate judges it.
    #[arg(long, default_value_t = DEFAULT_MIN_COMMIT_SAMPLES_PER_PHASE)]
    min_commit_samples_per_phase: u32,
    /// Blocks parsed concurrently; a build baseline must report the same value.
    #[arg(long, default_value_t = NonZeroU32::MIN)]
    block_prepare_concurrency: NonZeroU32,
    /// Optional `RocksDB` lifecycle baseline report JSON (`rocksdb-storage-lifecycle`) matching the fixture network, range, retention, and canonical-plus-wallet scope for ADR-0004 Decision 7 build/storage comparison.
    #[arg(long)]
    rocksdb_baseline_report: Option<PathBuf>,
    /// First height of the long-range streaming measurement; the range ends at
    /// the build tip, which is the persisted tip of a build run.
    #[arg(long)]
    streaming_start_height: Option<u32>,
    /// Concurrent readers that each stream the complete range.
    #[arg(long, default_value_t = 1, requires = "streaming_start_height")]
    streaming_readers: u32,
    /// Maximum blocks per streamed chunk, each read in one short read-only transaction.
    #[arg(long, default_value_t = DEFAULT_RANGE_STREAMING_CHUNK_BLOCKS, requires = "streaming_start_height")]
    streaming_chunk_blocks: u32,
    /// Stream the exact range once with one reader, untimed, right before
    /// the measured pass, as `rocksdb-compact-block-range --streaming-warm-up`
    /// does; the writer connection and its in-memory state are released first.
    #[arg(long, requires = "streaming_start_height")]
    streaming_warm_up: bool,
    /// Optional `rocksdb-compact-block-range` streaming report over the same build fixture, range, reader count, chunk size, and warm cache treatment, streamed without page-cache eviction.
    #[arg(long, requires = "streaming_warm_up")]
    rocksdb_streaming_baseline_report: Option<PathBuf>,
    /// CPU limit applied to the benchmark client container, in logical cores.
    #[arg(long)]
    client_cpu_limit_cores: Option<f64>,
    /// Memory limit applied to the benchmark client container, in bytes.
    #[arg(long)]
    client_memory_limit_bytes: Option<u64>,
    /// CPU limit applied to the database container, in logical cores.
    #[arg(long)]
    database_cpu_limit_cores: Option<f64>,
    /// Memory limit applied to the database container, in bytes.
    #[arg(long)]
    database_memory_limit_bytes: Option<u64>,
    /// Immutable image reference for the measured database container.
    #[arg(long)]
    database_image_reference: Option<String>,
    /// CPU limit applied to the connection pooler container (`PgBouncer`), in logical cores.
    #[arg(long)]
    pooler_cpu_limit_cores: Option<f64>,
    /// Memory limit applied to the connection pooler container (`PgBouncer`), in bytes.
    #[arg(long)]
    pooler_memory_limit_bytes: Option<u64>,
    /// Immutable image reference for the measured connection pooler container (`PgBouncer`).
    #[arg(long)]
    pooler_image_reference: Option<String>,
    /// Write the JSON report to this path instead of stdout (fails if file already exists).
    #[arg(long)]
    report: Option<PathBuf>,
    /// Source revision of the measured binary.
    #[arg(long)]
    software_revision: Option<String>,
    /// Campaign trial identity; requires `--fixture-cache-policy`.
    #[arg(long)]
    trial_id: Option<String>,
    /// Controlled fixture-cache treatment; requires `--trial-id`.
    #[arg(long, value_enum)]
    fixture_cache_policy: Option<FixtureCachePolicy>,
    /// Stable operator label for the complete benchmark arm.
    #[arg(long)]
    runner_id: Option<String>,
    /// Machine running this benchmark arm, for campaigns spread over hosts.
    #[arg(long)]
    runner_host: Option<String>,
    /// Aggregate CPU limit for the complete benchmark arm.
    #[arg(long)]
    cpu_limit_cores: Option<f64>,
    /// Aggregate memory limit for the complete benchmark arm, in bytes.
    #[arg(long)]
    memory_limit_bytes: Option<u64>,
    /// Stable operator-defined storage performance class.
    #[arg(long)]
    storage_class: Option<String>,
    /// Immutable container image reference for the measured binary.
    #[arg(long)]
    image_reference: Option<String>,
}

pub(super) struct PostgresSegmentedCommandOutput {
    pub report: BenchmarkReport,
    pub report_path: Option<PathBuf>,
}

pub(super) async fn run_postgres_segmented_cli(
    args: PostgresSegmentedArgs,
) -> Result<PostgresSegmentedCommandOutput, BenchError> {
    let run_started_at_unix_millis = UnixTimestampMillis::now().value();
    if let Some(ref report_path) = args.report
        && report_path.exists()
    {
        return Err(BenchError::invalid_argument(format!(
            "report path {} already exists; refuse to overwrite existing artifact",
            report_path.display()
        )));
    }

    validate_cli_provenance_and_partitions(&args, run_started_at_unix_millis)?;
    let metrics = install_recorder()?;
    let manifest = FixtureManifest::read(&args.fixture)?;
    let fixture_summary = FixtureSummary::try_from(&manifest)?;
    let build_fixture_summary = args
        .attach_build_fixture
        .as_deref()
        .map(|path| FixtureManifest::read(path).and_then(|build| FixtureSummary::try_from(&build)))
        .transpose()?;
    let baselines = read_baselines(
        &args,
        &fixture_summary,
        build_fixture_summary.as_ref().unwrap_or(&fixture_summary),
    )?;

    let (writer_url, reader_url, pooler_admin_url) = read_connection_urls(&args)?;
    let uncontended_url = read_uncontended_url(&args)?;
    let pooler_settings =
        read_pooler_settings(&args, reader_url.as_deref(), pooler_admin_url.as_deref()).await?;

    let run_report = run_postgres_segmented_benchmark(PostgresSegmentedConfig {
        fixture_directory: args.fixture.clone(),
        database_url: writer_url.clone(),
        reader_database_url: reader_url,
        pooler_admin_database_url: pooler_admin_url,
        schema_name: args.schema.clone(),
        segment_blob_directory: args.segment_blob_dir.clone(),
        reader_mode: args.reader_mode.into(),
        full_blocks: args.full_blocks,
        max_segment_bytes: args.max_segment_bytes,
        settled_segment_blocks: args.settled_segment_blocks,
        live_tail_max_blocks: args.live_tail_max_blocks,
        tip_follow_blocks: args.tip_follow_blocks,
        concurrent_readers: args.concurrent_readers,
        mempool_churn_txs_per_block: args.mempool_churn_txs_per_block,
        min_commit_samples_per_phase: args.min_commit_samples_per_phase,
        range_streaming: baselines.range_streaming,
        block_prepare_concurrency: args.block_prepare_concurrency,
        attach: args
            .attach_build_fixture
            .clone()
            .map(|build_fixture_directory| AttachConfig {
                build_fixture_directory,
            }),
        phase_log: phase_log_path(&args),
        uncontended_database_url: uncontended_url,
    })
    .await?;
    require_streaming_digest_parity(&run_report, baselines.streaming_baseline.as_ref())?;

    let report_path = args.report.clone();
    let validated_build_schema = run_report
        .attached_build
        .is_none()
        .then(|| run_report.schema_name.clone());
    let construction_stage_metrics = preparation_stages_from_prometheus(&metrics.render());
    let mut inputs = report_inputs(args, run_report, baselines, run_started_at_unix_millis);
    inputs.construction_stage_metrics = construction_stage_metrics;
    inputs.pooler_settings = pooler_settings;
    let report = build_postgres_segmented_storage_report(fixture_summary, inputs);
    report.validate()?;
    if let Some(schema_name) = validated_build_schema {
        mark_build_report_validated(&writer_url, &schema_name).await?;
    }
    Ok(PostgresSegmentedCommandOutput {
        report,
        report_path,
    })
}

/// The writer, reader, and pooler admin URLs named by their `--*-env` flags.
fn read_connection_urls(
    args: &PostgresSegmentedArgs,
) -> Result<(String, Option<String>, Option<String>), BenchError> {
    let optional = |var_name: Option<&str>, flag: &str| {
        var_name
            .map(|var_name| read_env_url(var_name, flag))
            .transpose()
    };
    Ok((
        read_env_url(&args.database_url_env, "--database-url-env")?,
        optional(
            args.reader_database_url_env.as_deref(),
            "--reader-database-url-env",
        )?,
        optional(
            args.pooler_admin_database_url_env.as_deref(),
            "--pooler-admin-database-url-env",
        )?,
    ))
}

/// The uncontended copy's writer URL, which `--tip-phase-layout` must agree
/// with: present for `replayed-on-copies`, absent or empty for `split`.
fn read_uncontended_url(args: &PostgresSegmentedArgs) -> Result<Option<String>, BenchError> {
    let url = args
        .uncontended_database_url_env
        .as_deref()
        .and_then(|var_name| env::var(var_name).ok())
        .filter(|url| !url.trim().is_empty());
    match (args.tip_phase_layout, url) {
        (CliTipPhaseLayout::Split, None) => Ok(None),
        (CliTipPhaseLayout::ReplayedOnCopies, Some(url)) => Ok(Some(url)),
        (CliTipPhaseLayout::Split, Some(_)) => Err(BenchError::invalid_argument(
            "--uncontended-database-url-env names a copy, which only --tip-phase-layout replayed-on-copies uses",
        )),
        (CliTipPhaseLayout::ReplayedOnCopies, None) => Err(BenchError::invalid_argument(
            "--tip-phase-layout replayed-on-copies requires --uncontended-database-url-env naming a nonempty URL of a second copy of the build",
        )),
    }
}

/// The phase log path: `--phase-log`, or `<report>.phases.jsonl` beside `--report`.
fn phase_log_path(args: &PostgresSegmentedArgs) -> Option<PathBuf> {
    args.phase_log.clone().or_else(|| {
        args.report.as_ref().map(|report| {
            let mut file_name = report.file_name().unwrap_or_default().to_os_string();
            file_name.push(".phases.jsonl");
            report.with_file_name(file_name)
        })
    })
}

/// Reads the `PgBouncer` settings of a pooled run before any database work.
async fn read_pooler_settings(
    args: &PostgresSegmentedArgs,
    reader_url: Option<&str>,
    admin_url: Option<&str>,
) -> Result<Option<PgBouncerSettings>, BenchError> {
    let Some(admin_url) = admin_url else {
        if args.reader_mode == CliReaderMode::PgbouncerTransaction {
            return Err(BenchError::invalid_argument(
                "--reader-mode pgbouncer-transaction requires --pooler-admin-database-url-env, which confirms that the readers connect through PgBouncer",
            ));
        }
        return Ok(None);
    };
    if args.reader_mode != CliReaderMode::PgbouncerTransaction {
        return Err(BenchError::invalid_argument(
            "--pooler-admin-database-url-env requires --reader-mode pgbouncer-transaction",
        ));
    }
    let reader_url = reader_url.ok_or_else(|| {
        BenchError::invalid_argument(
            "--pooler-admin-database-url-env requires --reader-database-url-env",
        )
    })?;
    let settings = read_pgbouncer_settings(admin_url, reader_url).await?;
    if settings.pool_mode != "transaction" {
        return Err(BenchError::invalid_argument(format!(
            "PgBouncer pools the readers in `{}` mode; --reader-mode pgbouncer-transaction needs `transaction`",
            settings.pool_mode
        )));
    }
    Ok(Some(settings))
}

fn file_sha256(raw: &[u8]) -> String {
    hex::encode(Sha256::digest(raw))
}

/// Baselines and streaming configuration validated before any database work.
struct ValidatedBaselines {
    baseline: Option<PostgresSegmentedBaselineInput>,
    streaming_baseline: Option<PostgresSegmentedStreamingBaselineInput>,
    range_streaming: Option<RangeStreamingConfig>,
}

/// Reads the baselines before any database work. A streaming baseline covers
/// the build fixture, which is `--attach-build-fixture` for an attach run.
fn read_baselines(
    args: &PostgresSegmentedArgs,
    fixture_summary: &FixtureSummary,
    build_fixture_summary: &FixtureSummary,
) -> Result<ValidatedBaselines, BenchError> {
    let baseline = args
        .rocksdb_baseline_report
        .as_deref()
        .map(|path| {
            read_rocksdb_baseline_report(
                path,
                &BaselineExpectation {
                    fixture: fixture_summary,
                    full_blocks: args.full_blocks,
                    block_prepare_concurrency: args.block_prepare_concurrency.get(),
                },
            )
        })
        .transpose()?;
    let range_streaming = streaming_config(args)?;
    let streaming_baseline = args
        .rocksdb_streaming_baseline_report
        .as_deref()
        .zip(range_streaming)
        .map(|(path, streaming)| {
            read_rocksdb_streaming_baseline_report(
                path,
                &StreamingBaselineExpectation {
                    fixture: build_fixture_summary,
                    full_blocks: args.full_blocks,
                    streaming,
                },
            )
        })
        .transpose()?;
    Ok(ValidatedBaselines {
        baseline,
        streaming_baseline,
        range_streaming,
    })
}

fn report_inputs(
    args: PostgresSegmentedArgs,
    run: zinder_bench::postgres_segmented::PostgresSegmentedRunReport,
    baselines: ValidatedBaselines,
    run_started_at_unix_millis: u64,
) -> PostgresSegmentedReportInputs {
    PostgresSegmentedReportInputs {
        run,
        baseline: baselines.baseline,
        streaming_baseline: baselines.streaming_baseline,
        construction_stage_metrics: Vec::new(),
        pooler_settings: None,
        runtime_evidence: PostgresSegmentedRuntimeEvidence {
            database_image_reference: args.database_image_reference,
            pooler_image_reference: args.pooler_image_reference,
            client_cpu_limit_cores: args.client_cpu_limit_cores,
            client_memory_limit_bytes: args.client_memory_limit_bytes,
            database_cpu_limit_cores: args.database_cpu_limit_cores,
            database_memory_limit_bytes: args.database_memory_limit_bytes,
            pooler_cpu_limit_cores: args.pooler_cpu_limit_cores,
            pooler_memory_limit_bytes: args.pooler_memory_limit_bytes,
        },
        benchmark_client_peak_rss: peak_rss(),
        software_revision: args.software_revision,
        trial_id: args.trial_id,
        fixture_cache_policy: args.fixture_cache_policy,
        run_started_at_unix_millis,
        run_completed_at_unix_millis: UnixTimestampMillis::now().value(),
        runner_id: args.runner_id,
        runner_host: args.runner_host,
        cpu_limit_cores: args.cpu_limit_cores,
        memory_limit_bytes: args.memory_limit_bytes,
        storage_class: args.storage_class,
        image_reference: args.image_reference,
    }
}

fn streaming_config(
    args: &PostgresSegmentedArgs,
) -> Result<Option<RangeStreamingConfig>, BenchError> {
    let Some(start_height) = args.streaming_start_height else {
        return Ok(None);
    };
    let reader_count = NonZeroU32::new(args.streaming_readers).ok_or_else(|| {
        BenchError::invalid_argument("--streaming-readers must be greater than zero")
    })?;
    let chunk_blocks = NonZeroU32::new(args.streaming_chunk_blocks).ok_or_else(|| {
        BenchError::invalid_argument("--streaming-chunk-blocks must be greater than zero")
    })?;
    Ok(Some(RangeStreamingConfig {
        start_height: BlockHeight::new(start_height),
        reader_count,
        chunk_blocks,
        pre_read: args.streaming_warm_up,
    }))
}

/// Fails the run when both engines streamed the same range but returned
/// different blocks: the throughput ratio would then compare unequal work.
fn require_streaming_digest_parity(
    run: &zinder_bench::postgres_segmented::PostgresSegmentedRunReport,
    baseline: Option<&PostgresSegmentedStreamingBaselineInput>,
) -> Result<(), BenchError> {
    let (Some(streamed), Some(base)) = (run.range_streaming.as_ref(), baseline) else {
        return Ok(());
    };
    if streamed.output.digest_sha256 != base.output_digest_sha256 {
        return Err(BenchError::report_format(format!(
            "PostgreSQL streamed output digest {} differs from the RocksDB baseline digest {} over the same range",
            streamed.output.digest_sha256, base.output_digest_sha256
        )));
    }
    Ok(())
}

fn validate_cli_provenance_and_partitions(
    args: &PostgresSegmentedArgs,
    _started: u64,
) -> Result<(), BenchError> {
    validate_positive_f64(args.cpu_limit_cores, "--cpu-limit-cores")?;
    validate_positive_f64(args.client_cpu_limit_cores, "--client-cpu-limit-cores")?;
    validate_positive_f64(args.database_cpu_limit_cores, "--database-cpu-limit-cores")?;
    validate_positive_f64(args.pooler_cpu_limit_cores, "--pooler-cpu-limit-cores")?;
    validate_positive_u64(args.memory_limit_bytes, "--memory-limit-bytes")?;
    validate_positive_u64(
        args.client_memory_limit_bytes,
        "--client-memory-limit-bytes",
    )?;
    validate_positive_u64(
        args.database_memory_limit_bytes,
        "--database-memory-limit-bytes",
    )?;
    validate_positive_u64(
        args.pooler_memory_limit_bytes,
        "--pooler-memory-limit-bytes",
    )?;

    if args
        .runner_host
        .as_deref()
        .is_some_and(|host| !is_valid_benchmark_trial_id(host))
    {
        return Err(BenchError::invalid_argument(
            "--runner-host must be nonblank ASCII without control chars or path separators",
        ));
    }
    match (&args.trial_id, args.fixture_cache_policy) {
        (None, None) => {}
        (Some(trial_id), Some(_)) if is_valid_benchmark_trial_id(trial_id) => {}
        (Some(_), Some(_)) => {
            return Err(BenchError::invalid_argument(
                "--trial-id must be nonblank ASCII without control chars or path separators",
            ));
        }
        _ => {
            return Err(BenchError::invalid_argument(
                "--trial-id and --fixture-cache-policy must be supplied together",
            ));
        }
    }

    for (flag, img_opt) in [
        ("--image-reference", args.image_reference.as_deref()),
        (
            "--database-image-reference",
            args.database_image_reference.as_deref(),
        ),
        (
            "--pooler-image-reference",
            args.pooler_image_reference.as_deref(),
        ),
    ] {
        if img_opt.is_some_and(|r| !is_immutable_image_reference(r)) {
            return Err(BenchError::invalid_argument(format!(
                "{flag} must be a sha256 image ID or digest-pinned reference"
            )));
        }
    }

    validate_resource_partition_totals(args)
}

fn validate_resource_partition_totals(args: &PostgresSegmentedArgs) -> Result<(), BenchError> {
    if args.reader_mode == CliReaderMode::Direct
        && (args.pooler_cpu_limit_cores.is_some()
            || args.pooler_memory_limit_bytes.is_some()
            || args.pooler_image_reference.is_some())
    {
        return Err(BenchError::invalid_argument(
            "--pooler-* flags are only valid with --reader-mode pgbouncer-transaction",
        ));
    }

    validate_cpu_budget_partition(args)?;
    validate_memory_budget_partition(args)
}

fn validate_cpu_budget_partition(args: &PostgresSegmentedArgs) -> Result<(), BenchError> {
    let any_cpu = args.cpu_limit_cores.is_some()
        || args.client_cpu_limit_cores.is_some()
        || args.database_cpu_limit_cores.is_some()
        || args.pooler_cpu_limit_cores.is_some();
    if !any_cpu {
        return Ok(());
    }
    match args.reader_mode {
        CliReaderMode::Direct => match (
            args.cpu_limit_cores,
            args.client_cpu_limit_cores,
            args.database_cpu_limit_cores,
        ) {
            (Some(agg), Some(cli), Some(db))
                if (cli + db - agg).abs() <= f64::EPSILON * agg.max(1.0) => {}
            (Some(_), Some(_), Some(_)) => {
                return Err(BenchError::invalid_argument(
                    "--client-cpu-limit-cores plus --database-cpu-limit-cores must equal --cpu-limit-cores",
                ));
            }
            _ => {
                return Err(BenchError::invalid_argument(
                    "Direct CPU partition requires --cpu-limit-cores, --client-cpu-limit-cores, and --database-cpu-limit-cores together",
                ));
            }
        },
        CliReaderMode::PgbouncerTransaction => match (
            args.cpu_limit_cores,
            args.client_cpu_limit_cores,
            args.database_cpu_limit_cores,
            args.pooler_cpu_limit_cores,
        ) {
            (Some(agg), Some(cli), Some(db), Some(pool))
                if (cli + db + pool - agg).abs() <= f64::EPSILON * agg.max(1.0) => {}
            (Some(_), Some(_), Some(_), Some(_)) => {
                return Err(BenchError::invalid_argument(
                    "--client-cpu-limit-cores + --database-cpu-limit-cores + --pooler-cpu-limit-cores must equal --cpu-limit-cores",
                ));
            }
            _ => {
                return Err(BenchError::invalid_argument(
                    "Pooled CPU partition requires --cpu-limit-cores, --client-cpu-limit-cores, --database-cpu-limit-cores, and --pooler-cpu-limit-cores together",
                ));
            }
        },
    }
    Ok(())
}

fn validate_memory_budget_partition(args: &PostgresSegmentedArgs) -> Result<(), BenchError> {
    let any_mem = args.memory_limit_bytes.is_some()
        || args.client_memory_limit_bytes.is_some()
        || args.database_memory_limit_bytes.is_some()
        || args.pooler_memory_limit_bytes.is_some();
    if !any_mem {
        return Ok(());
    }
    match args.reader_mode {
        CliReaderMode::Direct => match (
            args.memory_limit_bytes,
            args.client_memory_limit_bytes,
            args.database_memory_limit_bytes,
        ) {
            (Some(agg), Some(cli), Some(db)) if cli.checked_add(db) == Some(agg) => {}
            (Some(_), Some(_), Some(_)) => {
                return Err(BenchError::invalid_argument(
                    "--client-memory-limit-bytes plus --database-memory-limit-bytes must equal --memory-limit-bytes",
                ));
            }
            _ => {
                return Err(BenchError::invalid_argument(
                    "Direct memory partition requires --memory-limit-bytes, --client-memory-limit-bytes, and --database-memory-limit-bytes together",
                ));
            }
        },
        CliReaderMode::PgbouncerTransaction => match (
            args.memory_limit_bytes,
            args.client_memory_limit_bytes,
            args.database_memory_limit_bytes,
            args.pooler_memory_limit_bytes,
        ) {
            (Some(agg), Some(cli), Some(db), Some(pool))
                if cli.checked_add(db).and_then(|s| s.checked_add(pool)) == Some(agg) => {}
            (Some(_), Some(_), Some(_), Some(_)) => {
                return Err(BenchError::invalid_argument(
                    "--client-memory-limit-bytes + --database-memory-limit-bytes + --pooler-memory-limit-bytes must equal --memory-limit-bytes",
                ));
            }
            _ => {
                return Err(BenchError::invalid_argument(
                    "Pooled memory partition requires --memory-limit-bytes, --client-memory-limit-bytes, --database-memory-limit-bytes, and --pooler-memory-limit-bytes together",
                ));
            }
        },
    }
    Ok(())
}

fn validate_positive_f64(candidate: Option<f64>, flag: &str) -> Result<(), BenchError> {
    if let Some(number) = candidate
        && (!number.is_finite() || number <= 0.0)
    {
        return Err(BenchError::invalid_argument(format!(
            "{flag} must be finite and greater than zero"
        )));
    }
    Ok(())
}

fn validate_positive_u64(candidate: Option<u64>, flag: &str) -> Result<(), BenchError> {
    if candidate == Some(0) {
        return Err(BenchError::invalid_argument(format!(
            "{flag} must be greater than zero"
        )));
    }
    Ok(())
}

fn read_env_url(env_var: &str, flag: &str) -> Result<String, BenchError> {
    if env_var.trim().is_empty() {
        return Err(BenchError::invalid_argument(format!(
            "{flag} must name a nonblank environment variable"
        )));
    }
    env::var(env_var).map_err(|_| {
        BenchError::invalid_argument(format!(
            "environment variable {env_var} must contain the PostgreSQL URL"
        ))
    })
}

struct BaselineExpectation<'a> {
    fixture: &'a FixtureSummary,
    full_blocks: bool,
    block_prepare_concurrency: u32,
}

struct StreamingBaselineExpectation<'a> {
    fixture: &'a FixtureSummary,
    full_blocks: bool,
    streaming: RangeStreamingConfig,
}

fn json_req_f64(doc: &serde_json::Value, ptr: &str) -> Result<f64, BenchError> {
    let number = doc
        .pointer(ptr)
        .and_then(serde_json::Value::as_f64)
        .ok_or_else(|| BenchError::report_format(format!("baseline missing {ptr}")))?;
    if !number.is_finite() || number <= 0.0 {
        return Err(BenchError::report_format(format!(
            "baseline {ptr} must be finite and positive"
        )));
    }
    Ok(number)
}

fn json_req_u64(doc: &serde_json::Value, ptr: &str) -> Result<u64, BenchError> {
    doc.pointer(ptr)
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| BenchError::report_format(format!("baseline missing {ptr}")))
}

fn json_req_str<'a>(doc: &'a serde_json::Value, ptr: &str) -> Result<&'a str, BenchError> {
    doc.pointer(ptr)
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| BenchError::report_format(format!("baseline missing {ptr}")))
}

fn json_req_bool(doc: &serde_json::Value, ptr: &str) -> Result<bool, BenchError> {
    doc.pointer(ptr)
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| BenchError::report_format(format!("baseline missing {ptr}")))
}

fn is_lowercase_sha256_hex(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn read_rocksdb_baseline_report(
    path: &Path,
    expected: &BaselineExpectation<'_>,
) -> Result<PostgresSegmentedBaselineInput, BenchError> {
    let raw = fs::read(path).map_err(|err| BenchError::io(path, err))?;
    let json_doc: serde_json::Value = serde_json::from_slice(&raw)
        .map_err(|err| BenchError::report_format(format!("invalid baseline report JSON: {err}")))?;
    if json_req_str(&json_doc, "/contract_identity")? != "benchmark-report" {
        return Err(BenchError::report_format(
            "baseline report contract_identity is unsupported",
        ));
    }
    match json_req_str(&json_doc, "/measurement_kind")? {
        "rocksdb-storage-lifecycle" => {
            parse_rocksdb_lifecycle_baseline(&json_doc, expected).map(|baseline| {
                PostgresSegmentedBaselineInput {
                    report_sha256: file_sha256(&raw),
                    ..baseline
                }
            })
        }
        "rocksdb-canonical-fixture-replay" => {
            if json_req_str(&json_doc, "/storage_candidate/canonical_engine")? != "rocksdb" {
                return Err(BenchError::report_format(
                    "baseline report canonical_engine is not rocksdb",
                ));
            }
            Err(BenchError::report_format(
                "rocksdb-canonical-fixture-replay is canonical-only and lacks wallet projection; supply a matching rocksdb-storage-lifecycle baseline",
            ))
        }
        "canonical-replay-storage" => {
            let candidate_engine = json_req_str(&json_doc, "/storage_candidate/canonical_engine")?;
            let storage_engine = json_req_str(&json_doc, "/round_trip/storage/engine")?;
            if candidate_engine != "rocksdb" || storage_engine != "rocksdb" {
                return Err(BenchError::report_format(format!(
                    "canonical-replay-storage baseline uses engine `{candidate_engine}/{storage_engine}`, not rocksdb"
                )));
            }
            Err(BenchError::report_format(
                "canonical-replay-storage is a block-local canonical-only report without wallet projection; supply a matching rocksdb-storage-lifecycle baseline",
            ))
        }
        other => Err(BenchError::report_format(format!(
            "unsupported baseline report measurement_kind `{other}`"
        ))),
    }
}

fn parse_rocksdb_lifecycle_baseline(
    json_doc: &serde_json::Value,
    expected: &BaselineExpectation<'_>,
) -> Result<PostgresSegmentedBaselineInput, BenchError> {
    if json_req_u64(json_doc, "/report_format_version")?
        != ROCKSDB_STORAGE_LIFECYCLE_BASELINE_FORMAT_VERSION
        || json_req_str(json_doc, "/storage_candidate/id")? != "rocksdb-storage-lifecycle"
        || json_req_str(json_doc, "/storage_candidate/canonical_engine")? != "rocksdb"
        || json_req_str(json_doc, "/storage_candidate/topology")? != "rocksdb"
    {
        return Err(BenchError::report_format(
            "baseline must be a rocksdb-storage-lifecycle report in format 2",
        ));
    }
    validate_lifecycle_baseline_work(json_doc, expected)?;
    validate_lifecycle_baseline_dataset(json_doc, expected.fixture)?;
    Ok(PostgresSegmentedBaselineInput {
        build: parse_lifecycle_build_baseline(json_doc)?,
        fixture_manifest_sha256: expected.fixture.digest_sha256.clone(),
        network: expected.fixture.network.clone(),
        first_height: expected.fixture.from_height,
        tip_height: expected.fixture.to_height,
        block_count: u64::from(expected.fixture.block_count),
        sequence_digest_sha256: expected
            .fixture
            .canonical_block_facts_digest_evidence
            .sequence_digest_sha256
            .clone(),
        full_blocks: expected.full_blocks,
        includes_wallet_projection: true,
        report_sha256: String::new(),
    })
}

/// Rejects a lifecycle baseline that did different work: built from a node or
/// another fixture, with another stored module set, checkpoint coverage, or
/// block-preparation concurrency.
fn validate_lifecycle_baseline_work(
    json_doc: &serde_json::Value,
    expected: &BaselineExpectation<'_>,
) -> Result<(), BenchError> {
    if json_req_str(json_doc, "/source/family")? != "canonical-fixture"
        || json_doc
            .pointer("/source/fixture_manifest_sha256")
            .and_then(serde_json::Value::as_str)
            != Some(expected.fixture.digest_sha256.as_str())
    {
        return Err(BenchError::report_format(
            "build baseline must be a fixture-fed lifecycle over the same fixture manifest digest",
        ));
    }
    let expected_retention = if expected.full_blocks { "all" } else { "none" };
    if json_req_str(json_doc, "/resource_limits/raw_blob_retention")? != expected_retention {
        return Err(BenchError::report_format(format!(
            "build baseline stored module set differs: PostgreSQL full_blocks={} needs RocksDB raw_blob_retention {expected_retention}",
            expected.full_blocks
        )));
    }
    if json_req_str(json_doc, "/resource_limits/tree_state_checkpoint_coverage")?
        != "cadence-and-tip"
    {
        return Err(BenchError::report_format(
            "build baseline must persist cadence-and-tip tree-state checkpoints, as the PostgreSQL arm does",
        ));
    }
    let publication_mode = json_req_str(json_doc, "/resource_limits/canonical_publication_mode")?;
    if publication_mode != MATCHED_CANONICAL_PUBLICATION_MODE {
        return Err(BenchError::report_format(format!(
            "build baseline publishes with `{publication_mode}`; a matched baseline publishes `{MATCHED_CANONICAL_PUBLICATION_MODE}` without re-reading its rows, which is why the PostgreSQL build time excludes fresh validation"
        )));
    }
    let rocksdb_concurrency = json_req_u64(json_doc, "/resource_limits/block_prepare_concurrency")?;
    if rocksdb_concurrency != u64::from(expected.block_prepare_concurrency) {
        return Err(BenchError::report_format(format!(
            "--block-prepare-concurrency ({}) differs from the RocksDB baseline ({rocksdb_concurrency})",
            expected.block_prepare_concurrency
        )));
    }
    Ok(())
}

fn parse_lifecycle_build_baseline(
    json_doc: &serde_json::Value,
) -> Result<RocksDbBuildBaseline, BenchError> {
    let phase =
        |name: &str| json_req_non_negative_f64(json_doc, &format!("/phase_durations/{name}"));
    let canonical_seconds = phase("source_discovery_seconds")?
        + phase("canonical_store_initialization_seconds")?
        + phase("canonical_source_load_seconds")?
        + phase("canonical_cold_validation_seconds")?
        + phase("canonical_ready_publication_seconds")?
        + phase("canonical_cold_reopen_seconds")?;
    let wallet_build_seconds = phase("wallet_build_seconds")?;
    let wallet_cold_validation_seconds = json_req_non_negative_f64(
        json_doc,
        "/wallet_storage_ready/phase_durations/cold_validation_seconds",
    )?;
    let total_seconds = json_req_non_negative_f64(json_doc, "/phase_durations/total_seconds")?;
    if wallet_cold_validation_seconds > wallet_build_seconds {
        return Err(BenchError::report_format(
            "baseline wallet cold validation exceeds the wallet build it is part of",
        ));
    }
    // The wallet build re-reads every wallet family before READY; the
    // PostgreSQL build reads nothing back, so both arms drop the read-back.
    let wallet_seconds =
        wallet_build_seconds - wallet_cold_validation_seconds + phase("final_cold_reopen_seconds")?;
    let canonical_physical_bytes =
        json_req_u64(json_doc, "/canonical_storage_ready/physical_store_bytes")?;
    let wallet_physical_bytes =
        json_req_u64(json_doc, "/wallet_storage_ready/physical_store_bytes")?;
    if canonical_physical_bytes.saturating_add(wallet_physical_bytes) == 0 {
        return Err(BenchError::report_format(
            "baseline storage bytes must be positive",
        ));
    }
    let preparation_stages: Vec<PreparationStageSeconds> = serde_json::from_value(
        json_doc
            .pointer("/canonical_preparation_stages")
            .cloned()
            .ok_or_else(|| {
                BenchError::report_format("baseline missing /canonical_preparation_stages")
            })?,
    )
    .map_err(|err| {
        BenchError::report_format(format!("invalid baseline preparation stages: {err}"))
    })?;
    Ok(RocksDbBuildBaseline {
        canonical_seconds,
        wallet_seconds,
        total_seconds: total_seconds - wallet_cold_validation_seconds,
        wallet_cold_validation_seconds,
        canonical_physical_bytes,
        wallet_physical_bytes,
        canonical_wal_bytes: json_req_u64(json_doc, "/canonical_storage_ready/wal_file_bytes")?,
        wallet_wal_bytes: json_req_u64(json_doc, "/wallet_storage_ready/wal_file_bytes")?,
        block_prepare_concurrency: u32::try_from(json_req_u64(
            json_doc,
            "/resource_limits/block_prepare_concurrency",
        )?)
        .map_err(|_| BenchError::report_format("baseline block_prepare_concurrency exceeds u32"))?,
        tree_hashing_workers: u32::try_from(json_req_u64(
            json_doc,
            "/resource_limits/tree_hashing_workers",
        )?)
        .map_err(|_| BenchError::report_format("baseline tree_hashing_workers exceeds u32"))?,
        cpu_limit_cores: json_opt_positive_f64(json_doc, "/provenance/runner/cpu_limit_cores")?,
        memory_limit_bytes: json_opt_u64(json_doc, "/provenance/runner/memory_limit_bytes")?,
        preparation_stages,
    })
}

/// Reads an optional finite positive number; `null` or absent reads as `None`.
fn json_opt_positive_f64(doc: &serde_json::Value, ptr: &str) -> Result<Option<f64>, BenchError> {
    match doc.pointer(ptr) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(_) => json_req_f64(doc, ptr).map(Some),
    }
}

/// Reads an optional unsigned integer; `null` or absent reads as `None`.
fn json_opt_u64(doc: &serde_json::Value, ptr: &str) -> Result<Option<u64>, BenchError> {
    match doc.pointer(ptr) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(_) => json_req_u64(doc, ptr).map(Some),
    }
}

fn json_req_non_negative_f64(doc: &serde_json::Value, ptr: &str) -> Result<f64, BenchError> {
    let number = doc
        .pointer(ptr)
        .and_then(serde_json::Value::as_f64)
        .ok_or_else(|| BenchError::report_format(format!("baseline missing {ptr}")))?;
    if !number.is_finite() || number < 0.0 {
        return Err(BenchError::report_format(format!(
            "baseline {ptr} must be finite and non-negative"
        )));
    }
    Ok(number)
}

fn read_rocksdb_streaming_baseline_report(
    path: &Path,
    expected: &StreamingBaselineExpectation<'_>,
) -> Result<PostgresSegmentedStreamingBaselineInput, BenchError> {
    let raw = fs::read(path).map_err(|err| BenchError::io(path, err))?;
    let json_doc: serde_json::Value = serde_json::from_slice(&raw).map_err(|err| {
        BenchError::report_format(format!("invalid streaming baseline report JSON: {err}"))
    })?;
    if json_req_str(&json_doc, "/contract_identity")? != ROCKSDB_COMPACT_BLOCK_RANGE_CONTRACT
        || json_req_u64(&json_doc, "/report_format_version")?
            != ROCKSDB_COMPACT_BLOCK_RANGE_STREAMING_FORMAT_VERSION
        || json_req_str(&json_doc, "/mode")? != "range-streaming"
    {
        return Err(BenchError::report_format(
            "streaming baseline must be a rocksdb-compact-block-range v5 range-streaming report",
        ));
    }
    validate_streaming_baseline_corpus(&json_doc, expected)?;
    let start_height = json_req_u64(&json_doc, "/range_streaming/start_height")?;
    let end_height = json_req_u64(&json_doc, "/range_streaming/end_height")?;
    let reader_count = json_req_u64(&json_doc, "/range_streaming/reader_count")?;
    let chunk_blocks = json_req_u64(&json_doc, "/range_streaming/chunk_blocks")?;
    let wanted = (
        u64::from(expected.streaming.start_height.value()),
        u64::from(expected.fixture.to_height),
        u64::from(expected.streaming.reader_count.get()),
        u64::from(expected.streaming.chunk_blocks.get()),
    );
    if (start_height, end_height, reader_count, chunk_blocks) != wanted {
        return Err(BenchError::report_format(format!(
            "streaming baseline range {start_height}..={end_height} with {reader_count} readers in {chunk_blocks}-block chunks differs from the configured {}..={} with {} readers in {}-block chunks",
            wanted.0, wanted.1, wanted.2, wanted.3
        )));
    }
    let output_digest = json_req_str(&json_doc, "/range_streaming/output/digest_sha256")?;
    if !is_lowercase_sha256_hex(output_digest) {
        return Err(BenchError::report_format(
            "streaming baseline output digest is not lowercase SHA-256 hex",
        ));
    }
    let cache_treatment = json_req_str(&json_doc, "/range_streaming_cache_treatment")?;
    if cache_treatment != RANGE_STREAMING_WARM_CACHE_TREATMENT {
        return Err(BenchError::report_format(format!(
            "streaming baseline cache treatment `{cache_treatment}` differs from `{RANGE_STREAMING_WARM_CACHE_TREATMENT}`: both engines pre-read the exact range once, so stream RocksDB with --streaming-warm-up"
        )));
    }
    let page_cache_eviction = json_req_str(&json_doc, "/page_cache_eviction")?;
    if page_cache_eviction != RANGE_STREAMING_NO_EVICTION {
        return Err(BenchError::report_format(format!(
            "streaming baseline page-cache eviction `{page_cache_eviction}` differs from `{RANGE_STREAMING_NO_EVICTION}`: the PostgreSQL client cannot evict its server's caches, so stream RocksDB without --evict-page-cache"
        )));
    }
    Ok(PostgresSegmentedStreamingBaselineInput {
        report_sha256: file_sha256(&raw),
        fixture_manifest_sha256: expected.fixture.digest_sha256.clone(),
        full_blocks: expected.full_blocks,
        start_height: expected.streaming.start_height.value(),
        end_height: expected.fixture.to_height,
        reader_count: expected.streaming.reader_count.get(),
        chunk_blocks: expected.streaming.chunk_blocks.get(),
        per_reader_blocks_per_second_mean: json_req_f64(
            &json_doc,
            "/range_streaming/per_reader_blocks_per_second_mean",
        )?,
        per_reader_bytes_per_second_mean: json_req_f64(
            &json_doc,
            "/range_streaming/per_reader_bytes_per_second_mean",
        )?,
        output_block_count: u32::try_from(json_req_u64(
            &json_doc,
            "/range_streaming/output/block_count",
        )?)
        .map_err(|_| BenchError::report_format("streaming baseline block count exceeds u32"))?,
        output_digest_sha256: output_digest.to_owned(),
        cache_treatment: cache_treatment.to_owned(),
        page_cache_eviction: page_cache_eviction.to_owned(),
        cpu_limit_cores: json_opt_positive_f64(&json_doc, "/provenance/runner/cpu_limit_cores")?,
        memory_limit_bytes: json_opt_u64(&json_doc, "/provenance/runner/memory_limit_bytes")?,
    })
}

fn validate_streaming_baseline_corpus(
    json_doc: &serde_json::Value,
    expected: &StreamingBaselineExpectation<'_>,
) -> Result<(), BenchError> {
    let fixture = expected.fixture;
    let expected_retention = if expected.full_blocks { "all" } else { "none" };
    if json_req_str(json_doc, "/fixture_manifest_digest_sha256")? != fixture.digest_sha256 {
        return Err(BenchError::report_format(
            "streaming baseline was built from a different fixture manifest digest",
        ));
    }
    if json_req_str(json_doc, "/raw_blob_retention")? != expected_retention {
        return Err(BenchError::report_format(format!(
            "streaming baseline stored module set differs: PostgreSQL full_blocks={} needs RocksDB raw_blob_retention {expected_retention}",
            expected.full_blocks
        )));
    }
    if json_req_u64(json_doc, "/ready_fence/first_retained_height")?
        != u64::from(fixture.from_height)
        || json_req_u64(json_doc, "/ready_fence/visible_tip_height")?
            != u64::from(fixture.to_height)
        || json_req_str(json_doc, "/ready_fence/visible_tip_hash_hex")? != fixture.tip_hash_hex
    {
        return Err(BenchError::report_format(
            "streaming baseline READY fence does not cover the fixture height range and tip",
        ));
    }
    Ok(())
}

fn validate_lifecycle_baseline_dataset(
    json_doc: &serde_json::Value,
    fixture: &FixtureSummary,
) -> Result<(), BenchError> {
    if json_req_str(json_doc, "/canonical_storage_ready/scope")? != "canonical-storage-ready"
        || json_req_str(json_doc, "/wallet_storage_ready/scope")? != "wallet-storage-ready"
        || !json_req_bool(
            json_doc,
            "/canonical_storage_ready/cold_reopen_evidence_match",
        )?
        || !json_req_bool(json_doc, "/wallet_storage_ready/cold_reopen_evidence_match")?
        || !json_req_bool(json_doc, "/wallet_storage_ready/canonical_fence_match")?
    {
        return Err(BenchError::report_format(
            "baseline lifecycle report lacks verified canonical and wallet READY evidence",
        ));
    }
    let network = json_req_str(json_doc, "/source/network")?;
    let first_height = json_req_u64(
        json_doc,
        "/canonical_storage_ready/first_retained_block/height",
    )?;
    let tip_height = json_req_u64(json_doc, "/canonical_storage_ready/visible_tip/height")?;
    let tip_hash = json_req_str(json_doc, "/canonical_storage_ready/visible_tip/hash_hex")?;
    let block_count = json_req_u64(json_doc, "/canonical_storage_ready/block_count")?;
    let wallet_blocks = json_req_u64(json_doc, "/wallet_storage_ready/scanned_block_count")?;
    let can_digest = json_req_str(json_doc, "/canonical_storage_ready/sequence_digest/sha256")?;
    let wal_digest = json_req_str(
        json_doc,
        "/wallet_storage_ready/source_sequence_digest/sha256",
    )?;
    let expected_digest = &fixture
        .canonical_block_facts_digest_evidence
        .sequence_digest_sha256;

    if network != fixture.network
        || first_height != u64::from(fixture.from_height)
        || tip_height != u64::from(fixture.to_height)
        || tip_hash != fixture.tip_hash_hex
        || block_count != u64::from(fixture.block_count)
        || wallet_blocks != block_count
        || !is_lowercase_sha256_hex(can_digest)
        || can_digest != *expected_digest
        || wal_digest != *expected_digest
    {
        return Err(BenchError::report_format(
            "baseline lifecycle report network, height range, block count, tip hash, or sequence digest disagrees with fixture",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        BaselineExpectation, CliReaderMode, PostgresSegmentedArgs, StreamingBaselineExpectation,
        read_rocksdb_baseline_report, read_rocksdb_streaming_baseline_report,
        validate_cli_provenance_and_partitions,
    };
    use clap::Parser;
    use std::io::Write;
    use tempfile::NamedTempFile;
    use zinder_bench::fixture::{
        CanonicalBlockFactsDigestEvidence, FIXTURE_CONTRACT_IDENTITY, FIXTURE_FORMAT_VERSION,
        WorkloadDensity,
    };
    use zinder_bench::report::FixtureSummary;

    #[derive(Parser)]
    struct TestCli {
        #[command(flatten)]
        args: PostgresSegmentedArgs,
    }

    fn test_fixture_summary() -> FixtureSummary {
        FixtureSummary {
            contract_identity: FIXTURE_CONTRACT_IDENTITY.to_owned(),
            fixture_format_version: FIXTURE_FORMAT_VERSION,
            canonical_artifact_schema_version: 2,
            canonical_block_facts_digest_evidence: CanonicalBlockFactsDigestEvidence {
                block_digest_version: 1,
                sequence_digest_version: 1,
                block_count: 10,
                sequence_digest_sha256: "22".repeat(32),
            },
            tip_hash_hex: "11".repeat(32),
            digest_sha256: "33".repeat(32),
            network: "zcash-regtest".to_owned(),
            from_height: 1,
            to_height: 10,
            block_count: 10,
            workload_density: WorkloadDensity {
                block_count: 10,
                raw_block_bytes: 1_400,
                transaction_count: 10,
                transparent_input_count: 0,
                transparent_output_count: 10,
                blocks_with_transparent_inputs: 0,
                blocks_with_transparent_outputs: 10,
                max_raw_block_bytes_per_block: 140,
                max_transactions_per_block: 1,
                max_transparent_inputs_per_block: 0,
                max_transparent_outputs_per_block: 1,
            },
            segment_count: 1,
        }
    }

    fn valid_lifecycle_baseline_json() -> serde_json::Value {
        let stages: Vec<serde_json::Value> =
            zinder_bench::preparation_stages::REQUIRED_MATCHED_PREPARATION_STAGES
                .iter()
                .map(|stage| serde_json::json!({ "stage": stage, "seconds": 0.5, "samples": 10 }))
                .collect();
        serde_json::json!({
            "contract_identity": "benchmark-report",
            "report_format_version": 2,
            "measurement_kind": "rocksdb-storage-lifecycle",
            "storage_candidate": {
                "id": "rocksdb-storage-lifecycle",
                "canonical_engine": "rocksdb",
                "topology": "rocksdb"
            },
            "source": {
                "family": "canonical-fixture",
                "network": "zcash-regtest",
                "fixture_manifest_sha256": "33".repeat(32)
            },
            "provenance": {
                "runner": { "cpu_limit_cores": 7.5, "memory_limit_bytes": 16_642_998_272_u64 }
            },
            "resource_limits": {
                "raw_blob_retention": "none",
                "tree_state_checkpoint_coverage": "cadence-and-tip",
                "canonical_publication_mode": "trusted-fresh",
                "block_prepare_concurrency": 4,
                "tree_hashing_workers": 1
            },
            "phase_durations": {
                "source_discovery_seconds": 0.5,
                "canonical_store_initialization_seconds": 0.5,
                "canonical_source_load_seconds": 5.0,
                "canonical_cold_validation_seconds": 0.0,
                "canonical_ready_publication_seconds": 0.5,
                "canonical_cold_reopen_seconds": 0.5,
                "wallet_build_seconds": 4.5,
                "final_cold_reopen_seconds": 0.5,
                "total_seconds": 12.5
            },
            "canonical_preparation_stages": stages,
            "canonical_storage_ready": {
                "scope": "canonical-storage-ready",
                "first_retained_block": { "height": 1, "hash_hex": "aa".repeat(32) },
                "visible_tip": { "height": 10, "hash_hex": "11".repeat(32) },
                "block_count": 10,
                "sequence_digest": { "sha256": "22".repeat(32) },
                "physical_store_bytes": 800_000_u64,
                "wal_file_bytes": 4_096_u64,
                "cold_reopen_evidence_match": true
            },
            "wallet_storage_ready": {
                "scope": "wallet-storage-ready",
                "phase_durations": { "cold_validation_seconds": 1.5 },
                "scanned_block_count": 10,
                "source_sequence_digest": { "sha256": "22".repeat(32) },
                "physical_store_bytes": 187_654_u64,
                "wal_file_bytes": 0_u64,
                "cold_reopen_evidence_match": true,
                "canonical_fence_match": true
            }
        })
    }

    fn lifecycle_expectation(
        fixture: &zinder_bench::report::FixtureSummary,
        full_blocks: bool,
    ) -> BaselineExpectation<'_> {
        BaselineExpectation {
            fixture,
            full_blocks,
            block_prepare_concurrency: 4,
        }
    }

    fn write_json_temp(doc: &serde_json::Value) -> Result<NamedTempFile, crate::BenchError> {
        let mut file =
            NamedTempFile::new().map_err(|err| crate::BenchError::io("baseline-test.json", err))?;
        file.write_all(doc.to_string().as_bytes())
            .map_err(|err| crate::BenchError::io("write baseline json", err))?;
        Ok(file)
    }

    #[test]
    fn matching_lifecycle_baseline_parses_canonical_plus_wallet_metrics()
    -> Result<(), crate::BenchError> {
        let fixture = test_fixture_summary();
        let file = write_json_temp(&valid_lifecycle_baseline_json())?;
        let parsed =
            read_rocksdb_baseline_report(file.path(), &lifecycle_expectation(&fixture, false))?;
        assert_eq!(parsed.build.total_seconds, 11.0);
        assert_eq!(parsed.build.canonical_seconds, 7.0);
        assert_eq!(parsed.build.wallet_seconds, 3.5);
        assert_eq!(parsed.build.wallet_cold_validation_seconds, 1.5);
        assert_eq!(parsed.build.canonical_physical_bytes, 800_000);
        assert_eq!(parsed.build.canonical_wal_bytes, 4_096);
        assert_eq!(parsed.build.block_prepare_concurrency, 4);
        assert_eq!(parsed.build.cpu_limit_cores, Some(7.5));
        assert_eq!(parsed.build.memory_limit_bytes, Some(16_642_998_272));
        assert_eq!(parsed.build.preparation_stages.len(), 8);
        assert!(parsed.includes_wallet_projection);
        assert!(!parsed.full_blocks);

        let mut full = valid_lifecycle_baseline_json();
        full["resource_limits"]["raw_blob_retention"] = serde_json::json!("all");
        let full_parsed = read_rocksdb_baseline_report(
            write_json_temp(&full)?.path(),
            &lifecycle_expectation(&fixture, true),
        )?;
        assert!(full_parsed.full_blocks);

        let mut longer_read_back = valid_lifecycle_baseline_json();
        longer_read_back["wallet_storage_ready"]["phase_durations"]["cold_validation_seconds"] =
            serde_json::json!(5.0);
        assert!(
            read_rocksdb_baseline_report(
                write_json_temp(&longer_read_back)?.path(),
                &lifecycle_expectation(&fixture, false),
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn baseline_rejects_postgres_diagnostic_and_canonical_only_reports()
    -> Result<(), crate::BenchError> {
        let fixture = test_fixture_summary();
        let expected = lifecycle_expectation(&fixture, false);

        let pg_diag = write_json_temp(&serde_json::json!({
            "contract_identity": "benchmark-report",
            "report_format_version": 1,
            "measurement_kind": "canonical-replay-storage",
            "storage_candidate": {
                "id": "postgres-canonical-replay-storage",
                "canonical_engine": "postgres",
                "topology": "postgres-diagnostic"
            },
            "round_trip": {
                "wall_clock_seconds": 4.25,
                "physical_storage_bytes": 123_456_u64,
                "storage": { "engine": "postgres" }
            }
        }))?;
        let pg_err = read_rocksdb_baseline_report(pg_diag.path(), &expected)
            .err()
            .ok_or_else(|| crate::BenchError::report_format("pg diagnostic must fail"))?;
        assert!(pg_err.to_string().contains("not rocksdb"));

        let rocks_replay = write_json_temp(&serde_json::json!({
            "contract_identity": "benchmark-report",
            "report_format_version": 1,
            "measurement_kind": "rocksdb-canonical-fixture-replay",
            "storage_candidate": {
                "id": "rocksdb-canonical-fixture-replay",
                "canonical_engine": "rocksdb",
                "topology": "rocksdb"
            },
            "total_seconds": 12.5,
            "physical_store_bytes": 987_654_u64
        }))?;
        let replay_err = read_rocksdb_baseline_report(rocks_replay.path(), &expected)
            .err()
            .ok_or_else(|| crate::BenchError::report_format("canonical-only report must fail"))?;
        assert!(replay_err.to_string().contains("canonical-only"));
        Ok(())
    }

    #[test]
    fn lifecycle_baseline_rejects_mismatched_network_range_and_retention()
    -> Result<(), crate::BenchError> {
        let fixture = test_fixture_summary();
        let expected = lifecycle_expectation(&fixture, false);

        for (pointer, replacement) in [
            ("/report_format_version", serde_json::json!(1)),
            ("/source/family", serde_json::json!("zebra-json-rpc")),
            (
                "/source/fixture_manifest_sha256",
                serde_json::json!("44".repeat(32)),
            ),
            (
                "/resource_limits/tree_state_checkpoint_coverage",
                serde_json::json!("every-block"),
            ),
            (
                "/resource_limits/block_prepare_concurrency",
                serde_json::json!(8),
            ),
            (
                "/resource_limits/canonical_publication_mode",
                serde_json::json!("cold-certified"),
            ),
            ("/provenance/runner/cpu_limit_cores", serde_json::json!(0.0)),
        ] {
            let mut tampered = valid_lifecycle_baseline_json();
            if let Some(slot) = tampered.pointer_mut(pointer) {
                *slot = replacement;
            }
            assert!(
                read_rocksdb_baseline_report(write_json_temp(&tampered)?.path(), &expected)
                    .is_err(),
                "baseline with tampered {pointer} must be rejected"
            );
        }

        let mut wrong_net = valid_lifecycle_baseline_json();
        wrong_net["source"]["network"] = serde_json::json!("zcash-testnet");
        assert!(
            read_rocksdb_baseline_report(write_json_temp(&wrong_net)?.path(), &expected).is_err()
        );

        let mut wrong_range = valid_lifecycle_baseline_json();
        wrong_range["canonical_storage_ready"]["visible_tip"]["height"] = serde_json::json!(20);
        assert!(
            read_rocksdb_baseline_report(write_json_temp(&wrong_range)?.path(), &expected).is_err()
        );

        let mut wrong_digest = valid_lifecycle_baseline_json();
        wrong_digest["canonical_storage_ready"]["sequence_digest"]["sha256"] =
            serde_json::json!("99".repeat(32));
        assert!(
            read_rocksdb_baseline_report(write_json_temp(&wrong_digest)?.path(), &expected)
                .is_err()
        );

        let full_blocks_expected = lifecycle_expectation(&fixture, true);
        assert!(
            read_rocksdb_baseline_report(
                write_json_temp(&valid_lifecycle_baseline_json())?.path(),
                &full_blocks_expected
            )
            .is_err()
        );
        Ok(())
    }

    fn valid_streaming_baseline_json() -> serde_json::Value {
        serde_json::json!({
            "contract_identity": "rocksdb-compact-block-range",
            "report_format_version": 5,
            "mode": "range-streaming",
            "fixture_manifest_digest_sha256": "33".repeat(32),
            "raw_blob_retention": "none",
            "provenance": {
                "runner": { "cpu_limit_cores": 7.5, "memory_limit_bytes": null }
            },
            "ready_fence": {
                "first_retained_height": 1,
                "visible_tip_height": 10,
                "visible_tip_hash_hex": "11".repeat(32)
            },
            "range_streaming_cache_treatment": "warm-after-full-read",
            "page_cache_eviction": "not-requested",
            "range_streaming": {
                "start_height": 4,
                "end_height": 10,
                "reader_count": 2,
                "chunk_blocks": 3,
                "per_reader_blocks_per_second_mean": 900.0,
                "per_reader_bytes_per_second_mean": 90_000.0,
                "output": { "block_count": 7, "digest_sha256": "ab".repeat(32) }
            }
        })
    }

    fn streaming_expectation(
        fixture: &zinder_bench::report::FixtureSummary,
        full_blocks: bool,
    ) -> Result<StreamingBaselineExpectation<'_>, crate::BenchError> {
        let nonzero = |value| {
            std::num::NonZeroU32::new(value)
                .ok_or_else(|| crate::BenchError::invalid_argument("zero"))
        };
        Ok(StreamingBaselineExpectation {
            fixture,
            full_blocks,
            streaming: zinder_bench::postgres_segmented::RangeStreamingConfig {
                start_height: zinder_core::BlockHeight::new(4),
                reader_count: nonzero(2)?,
                chunk_blocks: nonzero(3)?,
                pre_read: true,
            },
        })
    }

    #[test]
    fn streaming_baseline_parses_matching_range_and_rejects_other_work()
    -> Result<(), crate::BenchError> {
        let fixture = test_fixture_summary();
        let expected = streaming_expectation(&fixture, false)?;
        let parsed = read_rocksdb_streaming_baseline_report(
            write_json_temp(&valid_streaming_baseline_json())?.path(),
            &expected,
        )?;
        assert_eq!(parsed.output_block_count, 7);
        assert_eq!(parsed.per_reader_blocks_per_second_mean, 900.0);
        assert_eq!(parsed.output_digest_sha256, "ab".repeat(32));
        assert_eq!(parsed.cache_treatment, "warm-after-full-read");
        assert_eq!(parsed.cpu_limit_cores, Some(7.5));
        assert_eq!(parsed.memory_limit_bytes, None);

        for (pointer, replacement) in [
            ("/range_streaming/reader_count", serde_json::json!(4)),
            ("/range_streaming/start_height", serde_json::json!(1)),
            ("/range_streaming/chunk_blocks", serde_json::json!(1000)),
            (
                "/fixture_manifest_digest_sha256",
                serde_json::json!("44".repeat(32)),
            ),
            ("/raw_blob_retention", serde_json::json!("all")),
            ("/ready_fence/visible_tip_height", serde_json::json!(9)),
            ("/report_format_version", serde_json::json!(4)),
            ("/mode", serde_json::json!("fixed-cases")),
            (
                "/range_streaming_cache_treatment",
                serde_json::json!("as-opened"),
            ),
        ] {
            let mut tampered = valid_streaming_baseline_json();
            if let Some(slot) = tampered.pointer_mut(pointer) {
                *slot = replacement;
            }
            assert!(
                read_rocksdb_streaming_baseline_report(
                    write_json_temp(&tampered)?.path(),
                    &expected
                )
                .is_err(),
                "baseline with tampered {pointer} must be rejected"
            );
        }

        let full_blocks = streaming_expectation(&fixture, true)?;
        assert!(
            read_rocksdb_streaming_baseline_report(
                write_json_temp(&valid_streaming_baseline_json())?.path(),
                &full_blocks
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn pgbouncer_resource_partition_requires_pooler_and_accepts_matched_envelope()
    -> Result<(), crate::BenchError> {
        let valid = TestCli::try_parse_from([
            "test",
            "--fixture",
            "/tmp/fx",
            "--segment-blob-dir",
            "/tmp/fx-segment-blobs",
            "--reader-mode",
            "pgbouncer-transaction",
            "--cpu-limit-cores",
            "8.0",
            "--memory-limit-bytes",
            "17179869184",
            "--client-cpu-limit-cores",
            "1.5",
            "--client-memory-limit-bytes",
            "8053063680",
            "--database-cpu-limit-cores",
            "6.0",
            "--database-memory-limit-bytes",
            "8589934592",
            "--pooler-cpu-limit-cores",
            "0.5",
            "--pooler-memory-limit-bytes",
            "536870912",
        ])
        .map_err(|err| crate::BenchError::invalid_argument(err.to_string()))?;
        assert_eq!(valid.args.reader_mode, CliReaderMode::PgbouncerTransaction);
        validate_cli_provenance_and_partitions(&valid.args, 0)?;

        let mut missing_pooler = valid.args;
        missing_pooler.pooler_cpu_limit_cores = None;
        assert!(validate_cli_provenance_and_partitions(&missing_pooler, 0).is_err());

        missing_pooler.pooler_cpu_limit_cores = Some(1.0);
        assert!(validate_cli_provenance_and_partitions(&missing_pooler, 0).is_err());
        Ok(())
    }
}
