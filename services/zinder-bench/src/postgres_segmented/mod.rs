//! Segmented `PostgreSQL` build, tip-following, mempool churn, and pooled
//! concurrent reader benchmark arm (ADR-0004 Decision 7 diagnostic harness).

pub mod attach;
pub mod database;
pub mod loader;
pub mod phase_log;
pub mod pooler;
pub mod preparation;
pub mod range_reader;
pub mod reader;
pub mod schema;
pub mod segment_blob_store;
pub mod segment_builder;
pub mod storage_footprint;
pub mod tip_follow;
pub mod wallet_projection;
pub mod wallet_tables;

use std::fmt;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;
use zinder_core::{BlockHash, BlockHeight, Network};

use crate::canonical_replay_storage::postgres::PostgresServerSettings;
use crate::error::BenchError;
use crate::fixture::{FixtureManifest, FixtureNodeSource};
use crate::latency::P99_DISTINCT_FROM_MAX_MIN_SAMPLES;
use crate::range_streaming::{RangeStreamingPlan, RangeStreamingSummary, run_range_streaming};

use attach::{AttachConfig, AttachedBuildEvidence, attach_built_schema};
use phase_log::PhaseLog;
use pooler::{PooledReaderClients, PooledReaderSet};

use database::{
    PostgresConnection, WalLsn, candidate_error, close_postgres, connect_postgres,
    measure_pg_wal_directory_bytes, measure_wal_lsn, read_build_recorded_at_unix_micros,
    read_server_settings, reject_existing_schema, require_checkpoint_privilege,
    run_durable_checkpoint, vacuum_built_schema, validate_required_posture, wal_bytes_delta,
};
use loader::{
    BulkStreamConfig, BulkStreamOutcome, WriterFenceHandle, acquire_post_finalize_writer_term,
    execute_streaming_bulk_load, mark_schema_build_report_validated, mark_schema_completed,
};
use preparation::{
    CheckpointPolicy, PreparationTimers, StreamingPrepareState, seed_commitment_trees,
    verify_derived_subtree_roots,
};
use range_reader::PostgresRangeChunkReader;
use reader::{
    ConcurrentReaderPoolConfig, ConcurrentReaderSummary, PersistedValidationSummary,
    ReaderConnectionMode, ValidationExpectations, spawn_concurrent_readers,
    validate_persisted_state_read_only,
};
use schema::{BENCHMARK_LEASE_DURATION_MS, MAX_SETTLED_SEGMENT_BYTES, validate_schema_name};
use segment_blob_store::{LocalSegmentBlobStore, SegmentBlobStore};
use storage_footprint::{StorageFootprintSummary, measure_storage_footprint};
use tip_follow::{
    LatencyPercentilesMillis, TipAdvanceTarget, TipFollowParameters, TipFollowRunMetrics,
    TipFollowState, TipPhaseCommits,
};
use wallet_projection::ProvisionalWalletProjection;

/// Inputs configuring one segmented `PostgreSQL` benchmark run.
///
/// Connection strings remain redacted in [`fmt::Debug`].
#[derive(Clone)]
pub struct PostgresSegmentedConfig {
    /// Captured fixture directory containing `manifest.json` and `.seg` files.
    pub fixture_directory: PathBuf,
    /// Writer `PostgreSQL` connection URL (direct primary connection).
    pub database_url: String,
    /// Optional separate connection URL for concurrent readers (e.g. `PgBouncer` transaction pool).
    pub reader_database_url: Option<String>,
    /// `PgBouncer` admin console URL; a pooled run needs it to confirm that
    /// its readers connect through the pooler.
    pub pooler_admin_database_url: Option<String>,
    /// Target `PostgreSQL` schema isolated for this benchmark run.
    pub schema_name: String,
    /// Directory of the content-addressed segment blob store that holds every
    /// sealed settled segment; an attach run passes the build's directory.
    pub segment_blob_directory: PathBuf,
    /// Declared reader pooling mode.
    pub reader_mode: ReaderConnectionMode,
    /// Retain raw consensus block blobs (`ZSBLKB01` + `canonical_live_tail.raw_block_bytes`).
    pub full_blocks: bool,
    /// Maximum byte size permitted for any single settled segment (`<= 256 MiB`).
    pub max_segment_bytes: u64,
    /// Number of contiguous blocks sealed per settled segment batch.
    pub settled_segment_blocks: u32,
    /// Maximum rows retained in `{schema}.canonical_live_tail`.
    pub live_tail_max_blocks: u32,
    /// Optional explicit number of trailing blocks replayed one-by-one during tip-follow phases.
    pub tip_follow_blocks: Option<u32>,
    /// Number of concurrent read-only workers spawned during the contended tip-follow phase.
    pub concurrent_readers: u32,
    /// Synthetic mempool transactions admitted+evicted per tip block.
    pub mempool_churn_txs_per_block: u32,
    /// Commits each tip phase needs before the commit gate is evaluated.
    pub min_commit_samples_per_phase: u32,
    /// Optional long-range streaming measurement run with no writer active.
    pub range_streaming: Option<RangeStreamingConfig>,
    /// Blocks parsed concurrently, matched to the `RocksDB` writer's setting.
    pub block_prepare_concurrency: NonZeroU32,
    /// Completed build to continue instead of building; `fixture_directory`
    /// then holds the tip fixture that starts after the build tip.
    pub attach: Option<AttachConfig>,
    /// JSON-lines file that receives each phase's results as it completes.
    pub phase_log: Option<PathBuf>,
    /// Writer URL of a second, equivalent copy of the build for an attach
    /// run. With it, the uncontended phase follows every tip block on this
    /// copy and the contended phase replays the same blocks on
    /// `database_url`, so the phases differ only in reader contention.
    pub uncontended_database_url: Option<String>,
}

/// How the two tip phases divide the tip blocks.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TipPhaseLayout {
    /// The uncontended phase follows the first half of the tip blocks and
    /// the contended phase the second half, on one database.
    #[default]
    Split,
    /// Each phase follows every tip block, the uncontended phase on one copy
    /// of the build and the contended phase on another.
    ReplayedOnCopies,
}

impl TipPhaseLayout {
    /// Report label of the layout.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Split => "split",
            Self::ReplayedOnCopies => "replayed-on-copies",
        }
    }
}

/// Commits each tip phase needs, by default, before the commit gate is
/// evaluated: twice the samples at which nearest-rank `p99` differs from `max`.
pub const DEFAULT_MIN_COMMIT_SAMPLES_PER_PHASE: u32 = 200;

/// Tip-followed blocks when `tip_follow_blocks` is unset: enough for each of
/// the two tip phases to reach the default commit samples.
pub const DEFAULT_TIP_FOLLOW_BLOCKS: u64 = 2 * DEFAULT_MIN_COMMIT_SAMPLES_PER_PHASE as u64;

const _: () = assert!(
    DEFAULT_MIN_COMMIT_SAMPLES_PER_PHASE as u64 >= P99_DISTINCT_FROM_MAX_MIN_SAMPLES,
    "the default commit samples must separate p99 from max"
);

/// Long-range compact-block streaming measured after the build completes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RangeStreamingConfig {
    /// First streamed height; the range ends at the persisted tip.
    pub start_height: BlockHeight,
    /// Concurrent readers that each stream the complete range.
    pub reader_count: NonZeroU32,
    /// Maximum blocks read in one short read-only transaction.
    pub chunk_blocks: NonZeroU32,
    /// Stream the exact range once with one reader, untimed, right before
    /// the measured pass.
    pub pre_read: bool,
}

impl fmt::Debug for PostgresSegmentedConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresSegmentedConfig")
            .field("fixture_directory", &self.fixture_directory)
            .field("database_url", &"<redacted>")
            .field(
                "reader_database_url",
                &self.reader_database_url.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "pooler_admin_database_url",
                &self
                    .pooler_admin_database_url
                    .as_ref()
                    .map(|_| "<redacted>"),
            )
            .field("schema_name", &self.schema_name)
            .field("segment_blob_directory", &self.segment_blob_directory)
            .field("reader_mode", &self.reader_mode)
            .field("full_blocks", &self.full_blocks)
            .field("max_segment_bytes", &self.max_segment_bytes)
            .field("settled_segment_blocks", &self.settled_segment_blocks)
            .field("live_tail_max_blocks", &self.live_tail_max_blocks)
            .field("tip_follow_blocks", &self.tip_follow_blocks)
            .field("concurrent_readers", &self.concurrent_readers)
            .field(
                "mempool_churn_txs_per_block",
                &self.mempool_churn_txs_per_block,
            )
            .field(
                "min_commit_samples_per_phase",
                &self.min_commit_samples_per_phase,
            )
            .field("range_streaming", &self.range_streaming)
            .field("block_prepare_concurrency", &self.block_prepare_concurrency)
            .field("attach", &self.attach)
            .field("phase_log", &self.phase_log)
            .field(
                "uncontended_database_url",
                &self.uncontended_database_url.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Phase-level wall-clock timings captured across build, tip-following, validation, and measurement.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PostgresSegmentedBuildTimings {
    /// End-to-end duration across all phases.
    pub wall_clock_seconds: f64,
    /// Bulk-prefix fixture parse, canonical construction, and replay encoding duration.
    pub prepare_seconds: f64,
    /// Tip-follow block fetch, canonical preparation, and replay encoding duration.
    pub tip_prepare_seconds: f64,
    /// Schema and table creation DDL duration.
    pub schema_create_seconds: f64,
    /// Provisional wallet projection construction and final UTXO sort duration.
    pub wallet_projection_seconds: f64,
    /// Settled segment sealing duration (`ZSHRNG02`, `ZSTSUP01`, optional `ZSBLKB01`).
    pub seal_seconds: f64,
    /// Binary `COPY` persistence duration for bulk tables.
    pub bulk_copy_seconds: f64,
    /// Part of `bulk_copy_seconds` spent copying wallet tables.
    pub wallet_copy_seconds: f64,
    /// PK/index construction, `ANALYZE`, and post-finalize writer-term acquisition duration.
    pub finalize_seconds: f64,
    /// Part of `finalize_seconds` spent indexing and analyzing wallet tables.
    pub wallet_finalize_seconds: f64,
    /// `CHECKPOINT` after the build, which writes the loaded pages to the data files.
    pub durable_checkpoint_seconds: f64,
    /// `VACUUM (FREEZE)` of the built tables and its `CHECKPOINT`, after the
    /// compared build; zero for an attach run.
    pub post_build_vacuum_seconds: f64,
    /// Uncontended tip-follow phase duration (`0` concurrent readers).
    pub uncontended_tip_follow_seconds: f64,
    /// Contended tip-follow phase duration (`N` concurrent readers active).
    pub contended_tip_follow_seconds: f64,
    /// Fresh-connection validation duration.
    pub fresh_validation_seconds: f64,
    /// Relation/TOAST/index/WAL footprint query duration.
    pub footprint_measurement_seconds: f64,
    /// Subtree-root verification and the transaction that marks the schema
    /// complete, after the tip phases.
    pub completion_seconds: f64,
    /// Long-range streaming measurement duration, including reader connects.
    pub range_streaming_seconds: f64,
}

/// Complete domain output produced by [`run_postgres_segmented_benchmark`].
#[derive(Clone, Debug)]
pub struct PostgresSegmentedRunReport {
    /// Isolated `PostgreSQL` schema written and validated.
    pub schema_name: String,
    /// Schema format version.
    pub schema_version: u16,
    /// Target chain network.
    pub network: Network,
    /// Whether `ZSBLKB01` raw blocks were retained.
    pub full_blocks: bool,
    /// Settled segment byte cap used.
    pub max_segment_bytes: u64,
    /// Target settled segment span in blocks.
    pub settled_segment_blocks: u32,
    /// Upper bound on `{schema}.canonical_live_tail` rows.
    pub live_tail_max_blocks: u32,
    /// Declared reader pooling topology.
    pub reader_mode: ReaderConnectionMode,
    /// Configured number of concurrent readers during contended tip-follow.
    pub concurrent_readers: u32,
    /// Configured mempool churn entries per block.
    pub mempool_churn_txs_per_block: u32,
    /// Commits each tip phase needs before the commit gate is evaluated.
    pub min_commit_samples_per_phase: u32,
    /// Reader clients the `PgBouncer` admin console listed, for a pooled run.
    pub pooled_reader_clients: Option<PooledReaderClients>,
    /// Blocks loaded in initial bulk prefix.
    pub bulk_block_count: u64,
    /// Blocks committed incrementally during tip-following phases.
    pub tip_follow_block_count: u64,
    /// Total blocks persisted (`bulk_block_count + tip_follow_block_count`).
    pub total_block_count: u64,
    /// First persisted height.
    pub first_height: BlockHeight,
    /// Final persisted tip height.
    pub tip_height: BlockHeight,
    /// Final persisted tip block hash.
    pub tip_hash: BlockHash,
    /// Validated backend-neutral sequence digest hex over all committed blocks.
    pub persisted_sequence_digest_hex: String,
    /// Reconstructed and verified settled blocks from `ZSHRNG02` + `ZSTSUP01`.
    pub settled_blocks_verified: u64,
    /// Verified live-tail blocks from `canonical_live_tail`.
    pub live_tail_blocks_verified: u64,
    /// Verified raw consensus blocks from `ZSBLKB01`.
    pub raw_blocks_verified: u64,
    /// Observed `PostgreSQL` configuration and durability posture.
    pub server_settings: PostgresServerSettings,
    /// Phase timings.
    pub timings: PostgresSegmentedBuildTimings,
    /// Uncontended/contended tip-follow latencies and mempool/sealing totals.
    pub tip_follow: TipFollowRunMetrics,
    /// Concurrent pooled reader workload and streaming throughput metrics.
    pub reader_workload: ConcurrentReaderSummary,
    /// Reader transaction latency percentiles in milliseconds.
    pub reader_latencies_ms: LatencyPercentilesMillis,
    /// Non-double-counted relation/TOAST/index/WAL footprint.
    pub footprint: StorageFootprintSummary,
    /// Long-range compact-block streaming with no writer active, when configured.
    pub range_streaming: Option<RangeStreamingSummary>,
    /// Whether the stream followed an untimed pre-read of the exact range.
    pub range_streaming_pre_read: bool,
    /// Canonical block preparation the build performed.
    pub preparation: PreparationEvidence,
    /// Whether the post-build `CHECKPOINT` ran; it needs superuser or `pg_checkpoint`.
    pub durable_checkpoint_performed: bool,
    /// Largest live unspent transparent output set the client held in memory.
    pub peak_live_utxo_entries: u64,
    /// Completed build this run continued, for an attach run.
    pub attached_build: Option<AttachedBuildEvidence>,
    /// How the tip phases divided the tip blocks.
    pub tip_phase_layout: TipPhaseLayout,
    /// First and last height the uncontended and the contended phase followed.
    pub tip_phase_heights: TipPhaseHeightRanges,
    /// Time spent attaching to the uncontended copy, for a replayed layout.
    pub uncontended_copy_attach_duration: Option<Duration>,
    /// Time the `CHECKPOINT` between the uncontended and the contended copy
    /// took, for a replayed layout; set exactly when it ran.
    pub checkpoint_between_copies_duration: Option<Duration>,
    /// Set once the run released the writer session before streaming.
    pub writer_state_released: Option<WriterStateReleased>,
    /// Sequence digest over only the blocks this run prepared: the whole
    /// chain for a build run, the tip fixture for an attach run.
    pub run_sequence_digest_hex: String,
    /// `schema_meta.recorded_at` of the build, in Unix microseconds: this
    /// run's own for a build run, the continued build's for an attach run.
    pub build_recorded_at_unix_micros: i64,
}

/// Proof that a run closed its writer connection and dropped the writer's
/// in-memory state: the live unspent-output map, the commitment trees, and
/// the preparation state.
///
/// Only the run's release step creates one, and that step consumes the
/// session, so no report can carry it while the state is alive.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriterStateReleased(());

#[cfg(test)]
impl WriterStateReleased {
    /// A proof for report tests, which hold no writer session.
    pub(crate) const fn for_report_tests() -> Self {
        Self(())
    }
}

/// Block preparation settings and stage timings recorded for a run.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparationEvidence {
    /// Blocks parsed concurrently.
    pub block_prepare_concurrency: NonZeroU32,
    /// Whether note commitments were hashed into commitment trees.
    pub commitment_tree_hashing: bool,
    /// Summed stage timings.
    pub timers: PreparationTimers,
}

struct PreparedSourceInputs {
    network: Network,
    manifest: FixtureManifest,
    manifest_sha256: String,
    source: FixtureNodeSource,
    source_open_duration: Duration,
    bulk_count: usize,
    tip_count: usize,
    build_manifest: Option<FixtureManifest>,
    chain_first_height: BlockHeight,
    chain_block_count: u64,
    segment_blob_store: Arc<dyn SegmentBlobStore>,
}

struct BulkSessionOutcome {
    writer_conn: PostgresConnection,
    server_settings: PostgresServerSettings,
    build_recorded_at_unix_micros: i64,
    bulk_stream: BulkStreamOutcome,
    wal_after_bulk: WalLsn,
    bulk_wal_bytes: u64,
    wallet_projection: ProvisionalWalletProjection,
    durable_checkpoint: (Duration, bool),
    post_build_vacuum: Duration,
}

struct TipAndFootprintOutcome {
    uncontended_duration: Duration,
    contended_duration: Duration,
    completion_duration: Duration,
    footprint_duration: Duration,
    extra_prepare_duration: Duration,
    tip_follow: TipFollowRunMetrics,
    reader_workload: ConcurrentReaderSummary,
    reader_latencies_ms: LatencyPercentilesMillis,
    footprint: StorageFootprintSummary,
    first_height: BlockHeight,
    tip_height: BlockHeight,
    tip_hash: BlockHash,
    oracle_sequence_digest_hex: String,
    total_tx_count: u64,
    total_checkpoint_count: u64,
    subtree_root_count: u64,
    wallet_unspent_outputs: u64,
    wallet_spent_outputs: u64,
    wallet_address_tx_entries: u64,
    pooled_contended_clients: Option<u64>,
    phase_heights: TipPhaseHeightRanges,
}

struct ContendedPhaseContext<'a> {
    config: &'a PostgresSegmentedConfig,
    network: Network,
    segment_blob_store: &'a Arc<dyn SegmentBlobStore>,
    tip_state: &'a mut TipFollowState,
    advance_target: &'a mut TipAdvanceTarget<'a>,
}

/// Runs the segmented `PostgreSQL` build, tip-following, mempool churn, pooled reader
/// workload, footprint measurement, and fresh-connection validation end-to-end.
pub async fn run_postgres_segmented_benchmark(
    config: PostgresSegmentedConfig,
) -> Result<PostgresSegmentedRunReport, BenchError> {
    let run_started = Instant::now();
    validate_run_config(&config)?;
    require_run_privileges(&config).await?;
    let mut phase_log = PhaseLog::create(config.phase_log.as_deref())?;

    let prepared = open_streaming_source(&config).await?;
    let replay = Box::pin(replay_uncontended_on_copy(
        &config,
        &prepared,
        &mut phase_log,
    ))
    .await?;
    let (mut bulk, attached_build) =
        Box::pin(open_writer_session(&config, &prepared, &mut phase_log)).await?;
    if replay.as_ref().is_some_and(|copy| {
        copy.build_recorded_at_unix_micros != bulk.build_recorded_at_unix_micros
    }) {
        return Err(BenchError::invalid_argument(
            "the uncontended and contended databases are copies of different builds",
        ));
    }
    let uncontended_copy_attach_duration = replay.as_ref().map(|copy| copy.attach_duration);
    let checkpoint_between_copies_duration =
        replay.as_ref().map(|copy| copy.checkpoint_between_copies);
    let tip_outcome = Box::pin(execute_tip_and_footprint_phase(
        &config,
        &prepared,
        &mut bulk,
        &mut phase_log,
        replay,
    ))
    .await?;
    phase_log.record("footprint", footprint_details(&tip_outcome.footprint))?;

    let expectations = build_validation_expectations(&config, &prepared, &tip_outcome);
    let blob_store = Arc::clone(&prepared.segment_blob_store);
    let (validation, fresh_val_duration) =
        validate_on_a_fresh_connection(&config, &expectations, &*blob_store, &mut phase_log)
            .await?;
    // An attach run streams its build's range, the range the RocksDB store
    // built from the same build fixture holds.
    let streamed_tip = attached_build
        .as_ref()
        .map_or(tip_outcome.tip_height, |build| build.build_tip_height);
    let peak_live_utxo_entries = bulk.wallet_projection.peak_live_utxo_count();
    let run_sequence_digest_hex = hex::encode(
        bulk.bulk_stream
            .prepare_state
            .run_sequence_builder
            .clone()
            .finish()
            .as_bytes(),
    );
    let mut report = assemble_run_report(
        &config,
        &prepared,
        &bulk,
        run_started.elapsed(),
        fresh_val_duration,
        tip_outcome,
        validation,
    );
    report.peak_live_utxo_entries = peak_live_utxo_entries;
    report.attached_build = attached_build;
    report.uncontended_copy_attach_duration = uncontended_copy_attach_duration;
    report.checkpoint_between_copies_duration = checkpoint_between_copies_duration;
    report.run_sequence_digest_hex = run_sequence_digest_hex;

    // The RocksDB stream runs in its own process with nothing but its
    // readers, so the client releases the fixture source and the whole
    // writer session first.
    let network = prepared.network;
    drop(prepared);
    report.writer_state_released = Some(release_writer_state(bulk).await?);
    stream_into_report(
        &config,
        (network, streamed_tip, blob_store),
        &mut report,
        &mut phase_log,
    )
    .await?;
    report.timings.wall_clock_seconds = run_started.elapsed().as_secs_f64();
    Ok(report)
}

/// Closes the writer connection and drops every other part of the session.
async fn release_writer_state(
    session: BulkSessionOutcome,
) -> Result<WriterStateReleased, BenchError> {
    // Naming every field, without `..`, makes a new session field fail to
    // compile here until it is released too.
    let BulkSessionOutcome {
        writer_conn,
        server_settings,
        build_recorded_at_unix_micros: _,
        bulk_stream,
        wal_after_bulk,
        bulk_wal_bytes: _,
        wallet_projection,
        durable_checkpoint: _,
        post_build_vacuum: _,
    } = session;
    drop((
        bulk_stream,
        wallet_projection,
        server_settings,
        wal_after_bulk,
    ));
    close_postgres(writer_conn).await?;
    Ok(WriterStateReleased(()))
}

/// Fails before any work when the role cannot measure what the report needs:
/// the `pg_wal` directory on the measured database, and `CHECKPOINT` on both
/// copies of a replayed layout.
async fn require_run_privileges(config: &PostgresSegmentedConfig) -> Result<(), BenchError> {
    let replayed = config.uncontended_database_url.is_some();
    for database_url in std::iter::once(config.database_url.as_str())
        .chain(config.uncontended_database_url.as_deref())
    {
        let conn =
            connect_postgres(database_url, "connecting to check the role's privileges").await?;
        let checked = async {
            measure_pg_wal_directory_bytes(&conn.client).await?;
            if replayed {
                require_checkpoint_privilege(&conn.client).await?;
            }
            Ok::<(), BenchError>(())
        }
        .await;
        let closed = close_postgres(conn).await;
        checked?;
        closed?;
    }
    Ok(())
}

/// Validates the persisted chain on a fresh reader connection and logs it.
async fn validate_on_a_fresh_connection(
    config: &PostgresSegmentedConfig,
    expectations: &ValidationExpectations,
    segment_blob_store: &dyn SegmentBlobStore,
    phase_log: &mut PhaseLog,
) -> Result<(PersistedValidationSummary, Duration), BenchError> {
    let validation_url = config
        .reader_database_url
        .as_deref()
        .unwrap_or(&config.database_url);
    let (validation, duration) =
        run_fresh_reader_validation(validation_url, expectations, segment_blob_store).await?;
    phase_log.record(
        "fresh_validation",
        json!({
            "seconds": duration.as_secs_f64(),
            "persisted_sequence_digest_hex": validation.observed_sequence_digest_hex,
            "settled_blocks_verified": validation.settled_blocks_verified,
            "live_tail_blocks_verified": validation.live_tail_blocks_verified,
        }),
    )?;
    Ok((validation, duration))
}

/// Streams the configured range up to `streamed_tip` and records it in `report`.
async fn stream_into_report(
    config: &PostgresSegmentedConfig,
    (network, streamed_tip, segment_blob_store): (Network, BlockHeight, Arc<dyn SegmentBlobStore>),
    report: &mut PostgresSegmentedRunReport,
    phase_log: &mut PhaseLog,
) -> Result<(), BenchError> {
    let streaming_started = Instant::now();
    let streamed =
        run_configured_range_streaming(config, (network, streamed_tip), &segment_blob_store)
            .await?;
    let range_streaming_duration = streaming_started.elapsed();
    if let Some((summary, pooled_streaming_clients)) = streamed {
        phase_log.record("range_streaming", serde_json::to_value(&summary)?)?;
        report.timings.range_streaming_seconds = range_streaming_duration.as_secs_f64();
        report.range_streaming = Some(summary);
        if let Some(clients) = report.pooled_reader_clients.as_mut() {
            clients.range_streaming = pooled_streaming_clients;
        }
    }
    Ok(())
}

/// Builds the schema, or attaches to a completed build, and logs that phase.
async fn open_writer_session(
    config: &PostgresSegmentedConfig,
    prepared: &PreparedSourceInputs,
    phase_log: &mut PhaseLog,
) -> Result<(BulkSessionOutcome, Option<AttachedBuildEvidence>), BenchError> {
    if let Some(build_manifest) = prepared.build_manifest.as_ref() {
        let (session, evidence) = attach_built_schema(config, prepared, build_manifest).await?;
        phase_log.record(
            "attach",
            json!({
                "attach_seconds": evidence.attach_duration.as_secs_f64(),
                "vacuum_wait_seconds": evidence.vacuum_wait_duration.as_secs_f64(),
                "build_fixture_manifest_sha256": evidence.build_fixture_manifest_sha256,
                "build_tip_height": evidence.build_tip_height.value(),
                "writer_epoch": evidence.writer_epoch,
                "live_tail_blocks": session.bulk_stream.initial_tail.len(),
                "live_utxo_entries": session.wallet_projection.live_utxo_count(),
            }),
        )?;
        return Ok((session, Some(evidence)));
    }
    let session = execute_writer_bulk_phase(config, prepared).await?;
    let timings = &session.bulk_stream.timings;
    phase_log.record(
        "build",
        json!({
            "bulk_block_count": prepared.bulk_count,
            "prepare_seconds": (prepared.source_open_duration + timings.prepare_duration).as_secs_f64(),
            "schema_create_seconds": timings.schema_create_duration.as_secs_f64(),
            "wallet_projection_seconds": timings.wallet_projection_duration.as_secs_f64(),
            "seal_seconds": timings.seal_duration.as_secs_f64(),
            "bulk_copy_seconds": timings.copy_duration.as_secs_f64(),
            "wallet_copy_seconds": timings.wallet_copy_duration.as_secs_f64(),
            "finalize_seconds": timings.finalize_duration.as_secs_f64(),
            "wallet_finalize_seconds": timings.wallet_finalize_duration.as_secs_f64(),
            "durable_checkpoint_seconds": session.durable_checkpoint.0.as_secs_f64(),
            "durable_checkpoint_performed": session.durable_checkpoint.1,
            "bulk_wal_bytes": session.bulk_wal_bytes,
            "post_build_vacuum_seconds": session.post_build_vacuum.as_secs_f64(),
        }),
    )?;
    Ok((session, None))
}

fn footprint_details(footprint: &StorageFootprintSummary) -> serde_json::Value {
    json!({
        "canonical_storage_bytes": footprint.canonical_storage_bytes,
        "wallet_storage_bytes": footprint.wallet_storage_bytes,
        "total_storage_bytes": footprint.total_storage_bytes,
        "recovery_wal_bytes": footprint.recovery_wal_bytes,
        "pg_wal_directory_bytes": footprint.pg_wal_directory_bytes,
        "bulk_wal_bytes": footprint.bulk_wal_bytes,
        "tip_follow_wal_bytes": footprint.tip_follow_wal_bytes,
        "live_tail_rows": footprint.live_tail_rows,
    })
}

fn tip_phase_details(
    range: Option<(u32, u32)>,
    duration: Duration,
    phase: &TipPhaseCommits,
    readers: Option<&ConcurrentReaderSummary>,
) -> serde_json::Value {
    json!({
        "first_height": range.map(|(start, _)| start),
        "last_height": range.map(|(_, end)| end),
        "seconds": duration.as_secs_f64(),
        "commit_latencies_ms": phase.latencies_ms,
        "commits": phase.commits,
        "reader_ready_workers": readers.map(|summary| summary.ready_workers),
        "reader_overlapping_workers": readers.map(|summary| summary.overlapping_workers),
        "reader_completed_transactions": readers.map(|summary| summary.completed_transactions),
        "reader_blocks_per_second_mean": readers.map(|summary| summary.per_reader_blocks_per_second_mean),
    })
}

/// Streams the configured range through `config.range_streaming.reader_count`
/// fresh reader connections, or returns `None` when streaming is not configured.
async fn run_configured_range_streaming(
    config: &PostgresSegmentedConfig,
    (network, tip_height): (Network, BlockHeight),
    segment_blob_store: &Arc<dyn SegmentBlobStore>,
) -> Result<Option<(RangeStreamingSummary, Option<u64>)>, BenchError> {
    let Some(streaming) = config.range_streaming else {
        return Ok(None);
    };
    let plan = RangeStreamingPlan::new(
        streaming.start_height,
        tip_height,
        streaming.reader_count,
        streaming.chunk_blocks,
    )?;
    let reader_url = config
        .reader_database_url
        .as_deref()
        .unwrap_or(&config.database_url);
    let admin_and_readers = config
        .pooler_admin_database_url
        .as_deref()
        .map(|admin_url| (admin_url, PooledReaderSet::tag(reader_url, "streaming")));
    let reader_url = admin_and_readers
        .as_ref()
        .map_or(reader_url, |(_, set)| set.reader_database_url.as_str());
    let mut readers = Vec::with_capacity(usize::try_from(plan.reader_count.get()).unwrap_or(1));
    for _ in 0..plan.reader_count.get() {
        readers.push(
            PostgresRangeChunkReader::connect(
                reader_url,
                &config.schema_name,
                network,
                Arc::clone(segment_blob_store),
            )
            .await?,
        );
    }
    let pooled_reader_clients = match admin_and_readers.as_ref() {
        Some((admin_url, set)) => Some(
            set.require_pooled(admin_url, plan.reader_count.get())
                .await?,
        ),
        None => None,
    };
    // The untimed pre-read streams the exact range once with one reader, as
    // `rocksdb-compact-block-range --streaming-warm-up` does.
    let pre_read = if streaming.pre_read {
        let one_reader = RangeStreamingPlan {
            reader_count: NonZeroU32::MIN,
            ..plan
        };
        let reader = PostgresRangeChunkReader::connect(
            reader_url,
            &config.schema_name,
            network,
            Arc::clone(segment_blob_store),
        )
        .await?;
        Some(run_range_streaming(one_reader, vec![reader]).await?)
    } else {
        None
    };
    let summary = run_range_streaming(plan, readers).await?;
    if pre_read.is_some_and(|warm| warm.output != summary.output) {
        return Err(database::candidate_error(
            "the pre-read and the measured stream returned different compact blocks",
        ));
    }
    Ok(Some((summary, pooled_reader_clients)))
}

async fn open_streaming_source(
    config: &PostgresSegmentedConfig,
) -> Result<PreparedSourceInputs, BenchError> {
    let manifest = FixtureManifest::read(&config.fixture_directory)?;
    let network = manifest.network_typed()?;
    let manifest_sha256 = manifest.digest_sha256()?;
    let total_blocks = usize::try_from(manifest.block_count)
        .map_err(|_| BenchError::fixture_format("manifest.block_count exceeds usize"))?;
    let build_manifest = config
        .attach
        .as_ref()
        .map(|attach| FixtureManifest::read(&attach.build_fixture_directory))
        .transpose()?;
    let tip_count = match (&build_manifest, config.tip_follow_blocks) {
        (Some(_), Some(_)) => {
            return Err(BenchError::invalid_argument(
                "an attach run follows every block of the tip fixture; omit --tip-follow-blocks",
            ));
        }
        (Some(_), None) => total_blocks,
        (None, explicit) => resolve_tip_follow_block_count(total_blocks, explicit)?,
    };
    let (chain_first_height, chain_block_count) = build_manifest.as_ref().map_or_else(
        || {
            (
                BlockHeight::new(manifest.from_height),
                u64::from(manifest.block_count),
            )
        },
        |build| {
            (
                BlockHeight::new(build.from_height),
                u64::from(build.block_count).saturating_add(u64::from(manifest.block_count)),
            )
        },
    );
    if tip_count < 2 && config.concurrent_readers > 0 {
        return Err(BenchError::invalid_argument(
            "--concurrent-readers must be 0 when fewer than 2 tip-follow blocks are configured (no contended tip-follow phase)",
        ));
    }
    if build_manifest.is_none() && tip_count > 0 && config.range_streaming.is_some() {
        return Err(BenchError::invalid_argument(
            "range streaming in a build run requires --tip-follow-blocks 0 so the streamed tip is the fixture tip",
        ));
    }
    let bulk_count = total_blocks - tip_count;

    let dir = config.fixture_directory.clone();
    let manifest_for_open = manifest.clone();
    let started = Instant::now();
    let source =
        tokio::task::spawn_blocking(move || FixtureNodeSource::open(&dir, &manifest_for_open))
            .await
            .map_err(|err| {
                database::candidate_error(format!("opening streaming fixture source: {err}"))
            })??;
    let source_open_duration = started.elapsed();
    let segment_blob_store = LocalSegmentBlobStore::open_shared(&config.segment_blob_directory)?;

    Ok(PreparedSourceInputs {
        network,
        manifest,
        manifest_sha256,
        source,
        source_open_duration,
        bulk_count,
        tip_count,
        build_manifest,
        chain_first_height,
        chain_block_count,
        segment_blob_store,
    })
}

async fn execute_writer_bulk_phase(
    config: &PostgresSegmentedConfig,
    prepared: &PreparedSourceInputs,
) -> Result<BulkSessionOutcome, BenchError> {
    let mut writer_conn =
        connect_postgres(&config.database_url, "connecting postgres writer").await?;
    reject_existing_schema(&writer_conn.client, &config.schema_name).await?;
    let server_settings = read_server_settings(&writer_conn.client).await?;
    validate_required_posture(&server_settings)?;

    let wal_start = measure_wal_lsn(&writer_conn.client).await?;
    let mut wallet_projection = ProvisionalWalletProjection::new();
    let prepare_state = build_prepare_state(config, prepared)?;
    let stream_cfg = BulkStreamConfig {
        manifest: &prepared.manifest,
        manifest_sha256: &prepared.manifest_sha256,
        schema_name: &config.schema_name,
        full_blocks: config.full_blocks,
        max_segment_bytes: config.max_segment_bytes,
        settled_segment_blocks: config.settled_segment_blocks,
        live_tail_max_blocks: config.live_tail_max_blocks,
        bulk_block_count: prepared.bulk_count,
        seed_lease_duration_ms: BENCHMARK_LEASE_DURATION_MS,
        post_finalize_lease_duration_ms: BENCHMARK_LEASE_DURATION_MS,
        segment_blob_store: Arc::clone(&prepared.segment_blob_store),
    };
    let mut bulk_stream = execute_streaming_bulk_load(
        &mut writer_conn.client,
        &prepared.source,
        &stream_cfg,
        prepare_state,
        &mut wallet_projection,
    )
    .await?;
    let checkpoint_started = Instant::now();
    let checkpoint_performed = run_durable_checkpoint(&writer_conn.client).await?;
    let durable_checkpoint = (checkpoint_started.elapsed(), checkpoint_performed);
    let wal_after_build = measure_wal_lsn(&writer_conn.client).await?;
    let bulk_wal_bytes = wal_bytes_delta(&writer_conn.client, &wal_start, &wal_after_build).await?;
    let (post_build_vacuum, writer_epoch) = vacuum_build_and_renew_writer_term(
        &writer_conn.client,
        &config.schema_name,
        bulk_stream.writer_epoch,
    )
    .await?;
    bulk_stream.writer_epoch = writer_epoch;
    let wal_after_bulk = measure_wal_lsn(&writer_conn.client).await?;
    let build_recorded_at_unix_micros =
        read_build_recorded_at_unix_micros(&writer_conn.client, &config.schema_name).await?;

    Ok(BulkSessionOutcome {
        writer_conn,
        server_settings,
        build_recorded_at_unix_micros,
        bulk_stream,
        wal_after_bulk,
        bulk_wal_bytes,
        wallet_projection,
        durable_checkpoint,
        post_build_vacuum,
    })
}

/// Freezes the built tables and takes a fresh writer term for tip following.
///
/// The vacuum and its `CHECKPOINT` can outlast the lease the build granted,
/// so the term follows them. Returns the vacuum's duration and the new epoch.
pub async fn vacuum_build_and_renew_writer_term(
    client: &tokio_postgres::Client,
    schema_name: &str,
    writer_epoch: i64,
) -> Result<(Duration, i64), BenchError> {
    let vacuum_started = Instant::now();
    vacuum_built_schema(client, schema_name).await?;
    let post_build_vacuum = vacuum_started.elapsed();
    let renewed_epoch = acquire_post_finalize_writer_term(
        client,
        schema_name,
        writer_epoch,
        BENCHMARK_LEASE_DURATION_MS,
    )
    .await?;
    Ok((post_build_vacuum, renewed_epoch))
}

/// Seeds preparation for the fixture: commitment trees when they can be
/// seeded, the configured concurrency, and checkpoints at the cadence, the
/// bulk tip, and every tip-followed block.
fn build_prepare_state(
    config: &PostgresSegmentedConfig,
    prepared: &PreparedSourceInputs,
) -> Result<StreamingPrepareState, BenchError> {
    let first_height = BlockHeight::new(prepared.manifest.from_height);
    let bulk_tip = u32::try_from(prepared.bulk_count)
        .ok()
        .and_then(|count| {
            prepared
                .manifest
                .from_height
                .checked_add(count.checked_sub(1)?)
        })
        .map(BlockHeight::new)
        .ok_or_else(|| BenchError::invalid_argument("bulk prefix height overflows u32"))?;
    let policy = CheckpointPolicy {
        build_tip: Some(bulk_tip),
        every_block_from: (prepared.tip_count > 0).then(|| bulk_tip.next()).flatten(),
    };
    let state = StreamingPrepareState::new(
        prepared.manifest.activations_typed()?,
        config.full_blocks,
        first_height,
    )
    .with_block_prepare_concurrency(config.block_prepare_concurrency)
    .with_checkpoint_policy(policy);
    Ok(
        match seed_commitment_trees(&prepared.manifest, &config.fixture_directory)? {
            Some((trees, tree_sizes)) => state.with_commitment_trees(trees, tree_sizes),
            None => state,
        },
    )
}

/// The uncontended phase of a replayed layout, followed on its own copy.
struct UncontendedReplay {
    metrics: TipFollowRunMetrics,
    duration: Duration,
    extra_prepare_duration: Duration,
    attach_duration: Duration,
    checkpoint_between_copies: Duration,
    build_recorded_at_unix_micros: i64,
}

/// Follows the uncontended phase of a replayed layout on its own copy.
///
/// It attaches to the uncontended copy of the build, follows every tip block
/// there without readers, and completes that copy. A `CHECKPOINT` then
/// writes that copy's dirty pages, so the background writer does not flush
/// them during the contended phase, and the copy's writer state is released
/// before the contended copy is attached.
async fn replay_uncontended_on_copy(
    config: &PostgresSegmentedConfig,
    prepared: &PreparedSourceInputs,
    phase_log: &mut PhaseLog,
) -> Result<Option<UncontendedReplay>, BenchError> {
    let (Some(url), Some(build_manifest)) = (
        config.uncontended_database_url.as_deref(),
        prepared.build_manifest.as_ref(),
    ) else {
        return Ok(None);
    };
    let copy_config = PostgresSegmentedConfig {
        database_url: url.to_owned(),
        ..config.clone()
    };
    let (mut session, evidence) =
        attach_built_schema(&copy_config, prepared, build_manifest).await?;
    phase_log.record(
        "attach",
        json!({
            "copy": "uncontended",
            "attach_seconds": evidence.attach_duration.as_secs_f64(),
            "vacuum_wait_seconds": evidence.vacuum_wait_duration.as_secs_f64(),
            "writer_epoch": evidence.writer_epoch,
        }),
    )?;
    let range = full_tip_follow_heights(prepared)?;
    let mut tip_state = TipFollowState::new(
        tip_follow_parameters(&copy_config, prepared, session.bulk_stream.writer_epoch),
        std::mem::take(&mut session.bulk_stream.initial_tail),
        session.bulk_stream.initial_max_segment_bytes,
    );
    let mut advance_target = TipAdvanceTarget {
        source: &prepared.source,
        prepare_state: &mut session.bulk_stream.prepare_state,
        wallet_projection: &mut session.wallet_projection,
    };
    let started = Instant::now();
    let phase = tip_state
        .advance_height_range(&mut session.writer_conn.client, &mut advance_target, range)
        .await?;
    let duration = started.elapsed();
    let mut details = tip_phase_details(range, duration, &phase, None);
    details["copy"] = json!("uncontended");
    phase_log.record("uncontended_tip_follow", details)?;
    complete_persisted_chain(&copy_config, prepared, &session).await?;
    let checkpoint_between_copies = checkpoint_between_copies(&session.writer_conn.client).await?;
    phase_log.record(
        "checkpoint_between_copies",
        json!({ "seconds": checkpoint_between_copies.as_secs_f64() }),
    )?;
    let extra_prepare_duration = tip_state.extra_prepare_duration();
    let metrics = tip_state.into_metrics(phase, TipPhaseCommits::default());
    let build_recorded_at_unix_micros = session.build_recorded_at_unix_micros;
    release_writer_state(session).await?;
    Ok(Some(UncontendedReplay {
        metrics,
        duration,
        extra_prepare_duration,
        attach_duration: evidence.attach_duration,
        checkpoint_between_copies,
        build_recorded_at_unix_micros,
    }))
}

/// Runs the `CHECKPOINT` that separates the two copies of a replayed layout
/// and returns how long it took; it returns once the checkpoint completes.
async fn checkpoint_between_copies(
    client: &tokio_postgres::Client,
) -> Result<Duration, BenchError> {
    let started = Instant::now();
    if !run_durable_checkpoint(client).await? {
        return Err(candidate_error(
            "the CHECKPOINT between the copies needs superuser or pg_checkpoint",
        ));
    }
    Ok(started.elapsed())
}

async fn execute_tip_and_footprint_phase(
    config: &PostgresSegmentedConfig,
    prepared: &PreparedSourceInputs,
    bulk: &mut BulkSessionOutcome,
    phase_log: &mut PhaseLog,
    replay: Option<UncontendedReplay>,
) -> Result<TipAndFootprintOutcome, BenchError> {
    let mut tip_state = TipFollowState::new(
        tip_follow_parameters(config, prepared, bulk.bulk_stream.writer_epoch),
        std::mem::take(&mut bulk.bulk_stream.initial_tail),
        bulk.bulk_stream.initial_max_segment_bytes,
    );
    let (uncontended_range, contended_range) = tip_phase_heights(config, prepared)?;
    let mut advance_target = TipAdvanceTarget {
        source: &prepared.source,
        prepare_state: &mut bulk.bulk_stream.prepare_state,
        wallet_projection: &mut bulk.wallet_projection,
    };

    let (uncontended_stats, uncontended_duration) = if let Some(copy) = replay.as_ref() {
        (copy.metrics.uncontended.clone(), copy.duration)
    } else {
        let uncontended_started = Instant::now();
        let uncontended_stats = tip_state
            .advance_height_range(
                &mut bulk.writer_conn.client,
                &mut advance_target,
                uncontended_range,
            )
            .await?;
        let uncontended_duration = uncontended_started.elapsed();
        if uncontended_range.is_some() {
            phase_log.record(
                "uncontended_tip_follow",
                tip_phase_details(
                    uncontended_range,
                    uncontended_duration,
                    &uncontended_stats,
                    None,
                ),
            )?;
        }
        (uncontended_stats, uncontended_duration)
    };

    let contended = run_contended_phase(
        ContendedPhaseContext {
            config,
            network: prepared.network,
            segment_blob_store: &prepared.segment_blob_store,
            tip_state: &mut tip_state,
            advance_target: &mut advance_target,
        },
        &mut bulk.writer_conn.client,
        contended_range,
    )
    .await?;
    if contended_range.is_some() {
        phase_log.record(
            "contended_tip_follow",
            tip_phase_details(
                contended_range,
                contended.duration,
                &contended.phase,
                Some(&contended.readers),
            ),
        )?;
    }

    let completion_duration = timed(complete_persisted_chain(config, prepared, bulk)).await?;
    let mut outcome = measure_final_tip_and_footprint(
        config,
        prepared.segment_blob_store.as_ref(),
        bulk,
        (uncontended_duration, contended.duration),
        tip_state,
        (uncontended_stats, contended.phase),
        contended.readers,
        prepared.chain_first_height,
    )
    .await?;
    outcome.pooled_contended_clients = contended.pooled_reader_clients;
    outcome.phase_heights = (uncontended_range, contended_range);
    outcome.completion_duration = completion_duration;
    if let Some(copy) = replay {
        outcome.add_uncontended_copy(&copy);
    }
    Ok(outcome)
}

impl TipAndFootprintOutcome {
    /// Adds the churn, seals, and preparation of the uncontended copy.
    fn add_uncontended_copy(&mut self, copy: &UncontendedReplay) {
        let tip = &mut self.tip_follow;
        tip.tail_seal_transitions += copy.metrics.tail_seal_transitions;
        tip.mempool_admits += copy.metrics.mempool_admits;
        tip.mempool_evictions += copy.metrics.mempool_evictions;
        tip.max_segment_bytes_observed = tip
            .max_segment_bytes_observed
            .max(copy.metrics.max_segment_bytes_observed);
        self.extra_prepare_duration += copy.extra_prepare_duration;
    }
}

/// Runs `step` and returns how long it took.
async fn timed(
    step: impl std::future::Future<Output = Result<(), BenchError>>,
) -> Result<Duration, BenchError> {
    let started = Instant::now();
    step.await?;
    Ok(started.elapsed())
}

/// The layout the run follows: replayed when it has an uncontended copy.
const fn tip_phase_layout(config: &PostgresSegmentedConfig) -> TipPhaseLayout {
    if config.uncontended_database_url.is_some() {
        TipPhaseLayout::ReplayedOnCopies
    } else {
        TipPhaseLayout::Split
    }
}

/// Heights each phase follows: halves of the tip blocks when split, every
/// tip block for both phases when replayed on copies.
fn tip_phase_heights(
    config: &PostgresSegmentedConfig,
    prepared: &PreparedSourceInputs,
) -> Result<TipPhaseHeightRanges, BenchError> {
    match tip_phase_layout(config) {
        TipPhaseLayout::Split => {
            split_tip_follow_heights(&prepared.manifest, prepared.bulk_count, prepared.tip_count)
        }
        TipPhaseLayout::ReplayedOnCopies => {
            let full = full_tip_follow_heights(prepared)?;
            Ok((full, full))
        }
    }
}

/// Every tip-followed height, or `None` without tip blocks.
fn full_tip_follow_heights(
    prepared: &PreparedSourceInputs,
) -> Result<Option<(u32, u32)>, BenchError> {
    if prepared.tip_count == 0 {
        return Ok(None);
    }
    let bulk = u32::try_from(prepared.bulk_count)
        .map_err(|_| BenchError::invalid_argument("bulk_count exceeds u32"))?;
    let tip = u32::try_from(prepared.tip_count)
        .map_err(|_| BenchError::invalid_argument("tip_count exceeds u32"))?;
    let start = prepared.manifest.from_height.saturating_add(bulk);
    Ok(Some((start, start.saturating_add(tip - 1))))
}

fn tip_follow_parameters(
    config: &PostgresSegmentedConfig,
    prepared: &PreparedSourceInputs,
    writer_epoch: i64,
) -> TipFollowParameters {
    TipFollowParameters {
        network: prepared.network,
        schema_name: config.schema_name.clone(),
        fence: WriterFenceHandle {
            writer_epoch,
            lease_duration_ms: BENCHMARK_LEASE_DURATION_MS,
        },
        full_blocks: config.full_blocks,
        max_segment_bytes: config.max_segment_bytes,
        settled_segment_blocks: config.settled_segment_blocks,
        live_tail_max_blocks: config.live_tail_max_blocks,
        mempool_churn_txs_per_block: config.mempool_churn_txs_per_block,
        segment_blob_store: Arc::clone(&prepared.segment_blob_store),
    }
}

/// Checks the subtree roots the run derived against the fixture and records
/// the whole persisted chain's digest as the completed schema's oracle, which
/// the fresh-reader validation then checks.
async fn complete_persisted_chain(
    config: &PostgresSegmentedConfig,
    prepared: &PreparedSourceInputs,
    bulk: &BulkSessionOutcome,
) -> Result<(), BenchError> {
    let prepare_state = &bulk.bulk_stream.prepare_state;
    if prepare_state.hashes_commitment_trees()
        && let Some((tip_height, _, _)) = prepare_state.last_block_meta
    {
        verify_derived_subtree_roots(
            &prepare_state.derived_subtree_roots,
            &prepared.manifest.subtree_root_artifacts()?,
            (BlockHeight::new(prepared.manifest.from_height), tip_height),
        )?;
    }
    let chain_digest_hex = hex::encode(prepare_state.sequence_builder.clone().finish().as_bytes());
    mark_schema_completed(
        &bulk.writer_conn.client,
        &config.schema_name,
        &chain_digest_hex,
    )
    .await
}

/// Records that a build run's report validated, which lets attach runs
/// continue its schema.
///
/// Call it only once the report validates: a build whose report failed keeps
/// a completed schema that attach runs still refuse.
pub async fn mark_build_report_validated(
    database_url: &str,
    schema_name: &str,
) -> Result<(), BenchError> {
    validate_schema_name(schema_name)?;
    let conn = connect_postgres(database_url, "connecting to mark the build validated").await?;
    let marked = mark_schema_build_report_validated(&conn.client, schema_name).await;
    let closed = close_postgres(conn).await;
    marked?;
    closed
}

/// Inclusive height ranges of the uncontended and the contended tip phase.
pub type TipPhaseHeightRanges = (Option<(u32, u32)>, Option<(u32, u32)>);

#[allow(
    clippy::too_many_arguments,
    reason = "packages finished tip-follow metrics and queries final WAL/relation footprint"
)]
async fn measure_final_tip_and_footprint(
    config: &PostgresSegmentedConfig,
    segment_blob_store: &dyn SegmentBlobStore,
    bulk: &BulkSessionOutcome,
    durations: (Duration, Duration),
    tip_state: TipFollowState,
    phases: (TipPhaseCommits, TipPhaseCommits),
    reader_workload: ConcurrentReaderSummary,
    first_height: BlockHeight,
) -> Result<TipAndFootprintOutcome, BenchError> {
    let wal_end = measure_wal_lsn(&bulk.writer_conn.client).await?;
    let tip_follow_wal_bytes =
        wal_bytes_delta(&bulk.writer_conn.client, &bulk.wal_after_bulk, &wal_end).await?;

    let fp_started = Instant::now();
    let footprint = measure_storage_footprint(
        &bulk.writer_conn.client,
        &config.schema_name,
        bulk.bulk_wal_bytes,
        tip_follow_wal_bytes,
        segment_blob_store,
    )
    .await?;
    let footprint_duration = fp_started.elapsed();
    let extra_prepare_duration = tip_state.extra_prepare_duration();
    let reader_latencies_ms =
        LatencyPercentilesMillis::from_samples(&reader_workload.tx_latencies_ms);
    let tip_follow = tip_state.into_metrics(phases.0, phases.1);

    let (tip_height, tip_hash, _) =
        bulk.bulk_stream
            .prepare_state
            .last_block_meta
            .ok_or_else(|| {
                database::candidate_error("missing tip block identity after benchmark completion")
            })?;
    let oracle_sequence_digest_hex = hex::encode(
        bulk.bulk_stream
            .prepare_state
            .sequence_builder
            .clone()
            .finish()
            .as_bytes(),
    );

    Ok(TipAndFootprintOutcome {
        uncontended_duration: durations.0,
        contended_duration: durations.1,
        completion_duration: Duration::ZERO,
        footprint_duration,
        extra_prepare_duration,
        tip_follow,
        reader_workload,
        reader_latencies_ms,
        footprint,
        first_height,
        tip_height,
        tip_hash,
        oracle_sequence_digest_hex,
        total_tx_count: bulk.bulk_stream.prepare_state.total_tx_count,
        total_checkpoint_count: bulk.bulk_stream.prepare_state.total_checkpoint_count,
        subtree_root_count: bulk.bulk_stream.prepare_state.total_subtree_root_count,
        wallet_unspent_outputs: bulk.wallet_projection.live_utxo_count(),
        wallet_spent_outputs: bulk
            .wallet_projection
            .utxo_count()
            .saturating_sub(bulk.wallet_projection.live_utxo_count()),
        wallet_address_tx_entries: bulk.wallet_projection.address_tx_count(),
        pooled_contended_clients: None,
        phase_heights: (None, None),
    })
}

fn split_tip_follow_heights(
    manifest: &FixtureManifest,
    bulk_count: usize,
    tip_count: usize,
) -> Result<TipPhaseHeightRanges, BenchError> {
    if tip_count == 0 {
        return Ok((None, None));
    }
    let bulk_u32 = u32::try_from(bulk_count)
        .map_err(|_| BenchError::invalid_argument("bulk_count exceeds u32"))?;
    let tip_u32 = u32::try_from(tip_count)
        .map_err(|_| BenchError::invalid_argument("tip_count exceeds u32"))?;
    let tip_start = manifest.from_height.saturating_add(bulk_u32);
    let tip_end = tip_start.saturating_add(tip_u32 - 1);
    if tip_u32 == 1 {
        return Ok((Some((tip_start, tip_start)), None));
    }
    let first_half_len = tip_u32.div_ceil(2);
    let first_end = tip_start.saturating_add(first_half_len - 1);
    let second_start = first_end.saturating_add(1);
    Ok((Some((tip_start, first_end)), Some((second_start, tip_end))))
}

fn build_validation_expectations(
    config: &PostgresSegmentedConfig,
    prepared: &PreparedSourceInputs,
    tip_outcome: &TipAndFootprintOutcome,
) -> ValidationExpectations {
    ValidationExpectations {
        schema_name: config.schema_name.clone(),
        network: prepared.network,
        full_blocks: config.full_blocks,
        max_segment_bytes: config.max_segment_bytes,
        live_tail_max_blocks: config.live_tail_max_blocks,
        expected_first_height: tip_outcome.first_height,
        expected_tip_height: tip_outcome.tip_height,
        expected_tip_hash: tip_outcome.tip_hash,
        expected_sequence_digest_hex: tip_outcome.oracle_sequence_digest_hex.clone(),
        expected_transaction_location_rows: tip_outcome.total_tx_count,
        expected_block_header_rows: prepared.chain_block_count,
        expected_tree_state_checkpoint_rows: tip_outcome.total_checkpoint_count,
        expected_subtree_root_rows: tip_outcome.subtree_root_count,
        expected_unspent_outputs: tip_outcome.wallet_unspent_outputs,
        expected_spent_outputs: tip_outcome.wallet_spent_outputs,
        expected_address_tx_entries: tip_outcome.wallet_address_tx_entries,
    }
}

fn validate_run_config(config: &PostgresSegmentedConfig) -> Result<(), BenchError> {
    validate_schema_name(&config.schema_name)?;
    if config.segment_blob_directory.as_os_str().is_empty() {
        return Err(BenchError::invalid_argument(
            "--segment-blob-dir must name the segment blob store directory",
        ));
    }
    if config.max_segment_bytes == 0 || config.max_segment_bytes > MAX_SETTLED_SEGMENT_BYTES {
        return Err(BenchError::invalid_argument(format!(
            "--max-segment-bytes must be within 1..={MAX_SETTLED_SEGMENT_BYTES}"
        )));
    }
    if config.settled_segment_blocks == 0 {
        return Err(BenchError::invalid_argument(
            "--settled-segment-blocks must be at least 1",
        ));
    }
    if config.live_tail_max_blocks == 0 {
        return Err(BenchError::invalid_argument(
            "--live-tail-max-blocks must be at least 1",
        ));
    }
    if config.reader_database_url.is_none()
        && config.reader_mode == ReaderConnectionMode::PgbouncerTransaction
    {
        return Err(BenchError::invalid_argument(
            "--reader-mode pgbouncer-transaction requires --reader-database-url-env or distinct reader URL",
        ));
    }
    let pooled = config.reader_mode == ReaderConnectionMode::PgbouncerTransaction;
    if pooled != config.pooler_admin_database_url.is_some() {
        return Err(BenchError::invalid_argument(
            "--reader-mode pgbouncer-transaction requires --pooler-admin-database-url-env, which confirms the readers connect through PgBouncer, and a direct run takes no admin URL",
        ));
    }
    if config.uncontended_database_url.is_some() && config.attach.is_none() {
        return Err(BenchError::invalid_argument(
            "--uncontended-database-url-env names a second copy of a build; it requires --attach-build-fixture",
        ));
    }
    if config.min_commit_samples_per_phase == 0 {
        return Err(BenchError::invalid_argument(
            "--min-commit-samples-per-phase must be at least 1",
        ));
    }
    Ok(())
}

fn resolve_tip_follow_block_count(
    total_blocks: usize,
    explicit: Option<u32>,
) -> Result<usize, BenchError> {
    if total_blocks < 2 {
        return Err(BenchError::invalid_argument(
            "postgres-segmented requires a fixture with at least 2 blocks",
        ));
    }
    let Some(count) = explicit else {
        let default_blocks = usize::try_from(DEFAULT_TIP_FOLLOW_BLOCKS).unwrap_or(usize::MAX);
        return Ok(if total_blocks > default_blocks {
            default_blocks
        } else {
            (total_blocks / 3).max(1)
        });
    };
    let count_usize = usize::try_from(count)
        .map_err(|_| BenchError::invalid_argument("--tip-follow-blocks exceeds usize"))?;
    if count_usize >= total_blocks {
        return Err(BenchError::invalid_argument(format!(
            "--tip-follow-blocks ({count_usize}) must leave at least 1 bulk block from {total_blocks} total blocks"
        )));
    }
    Ok(count_usize)
}

/// What the reader-contended tip phase measured.
#[derive(Default)]
struct ContendedPhaseOutcome {
    phase: TipPhaseCommits,
    duration: Duration,
    readers: ConcurrentReaderSummary,
    /// Reader clients `PgBouncer` listed once every reader was connected.
    pooled_reader_clients: Option<u64>,
}

async fn run_contended_phase(
    ctx: ContendedPhaseContext<'_>,
    writer_client: &mut tokio_postgres::Client,
    contended_range: Option<(u32, u32)>,
) -> Result<ContendedPhaseOutcome, BenchError> {
    if contended_range.is_none() {
        return Ok(ContendedPhaseOutcome::default());
    }
    let reader_url = ctx
        .config
        .reader_database_url
        .as_deref()
        .unwrap_or(&ctx.config.database_url);
    let admin_and_readers = ctx
        .config
        .pooler_admin_database_url
        .as_deref()
        .map(|admin_url| (admin_url, PooledReaderSet::tag(reader_url, "contended")));
    let reader_url = admin_and_readers
        .as_ref()
        .map_or(reader_url, |(_, set)| set.reader_database_url.as_str());
    let mut pool = if ctx.config.concurrent_readers > 0 {
        Some(
            spawn_concurrent_readers(ConcurrentReaderPoolConfig {
                database_url: reader_url.to_owned(),
                schema_name: ctx.config.schema_name.clone(),
                reader_count: ctx.config.concurrent_readers,
                network: ctx.network,
                connection_mode: ctx.config.reader_mode,
                live_tail_max_blocks: ctx.config.live_tail_max_blocks,
                segment_blob_store: Arc::clone(ctx.segment_blob_store),
            })
            .await?,
        )
    } else {
        None
    };

    let mut pooled_reader_clients = None;
    if let Some(ref mut active_pool) = pool {
        let ready = match active_pool.begin_writer_phase().await {
            Ok(()) => match admin_and_readers.as_ref() {
                Some((admin_url, set)) => set
                    .require_pooled(admin_url, ctx.config.concurrent_readers)
                    .await
                    .map(Some),
                None => Ok(None),
            },
            Err(err) => Err(err),
        };
        match ready {
            Ok(observed) => pooled_reader_clients = observed,
            Err(err) => {
                if let Some(failed_pool) = pool {
                    let _ = failed_pool.stop_and_collect().await?;
                }
                return Err(err);
            }
        }
    }

    let started = Instant::now();
    let commit_outcome = ctx
        .tip_state
        .advance_height_range(writer_client, ctx.advance_target, contended_range)
        .await;
    let duration = started.elapsed();
    let reader_outcome = match pool {
        Some(active_pool) => Some(active_pool.stop_and_collect().await),
        None => None,
    };

    let phase = commit_outcome?;
    let readers = match reader_outcome {
        Some(res) => res?,
        None => ConcurrentReaderSummary::default(),
    };
    Ok(ContendedPhaseOutcome {
        phase,
        duration,
        readers,
        pooled_reader_clients,
    })
}

async fn run_fresh_reader_validation(
    database_url: &str,
    expectations: &ValidationExpectations,
    segment_blob_store: &dyn SegmentBlobStore,
) -> Result<(PersistedValidationSummary, Duration), BenchError> {
    let started = Instant::now();
    let conn = connect_postgres(database_url, "connecting fresh validation reader").await?;
    let validation =
        validate_persisted_state_read_only(&conn.client, expectations, segment_blob_store).await;
    let close_res = close_postgres(conn).await;
    let summary = validation?;
    close_res?;
    Ok((summary, started.elapsed()))
}

#[allow(
    clippy::too_many_arguments,
    reason = "final assembly helper packages immutable completed stage outputs into report struct"
)]
fn assemble_run_report(
    config: &PostgresSegmentedConfig,
    prepared: &PreparedSourceInputs,
    bulk: &BulkSessionOutcome,
    wall_clock_duration: Duration,
    fresh_val_duration: Duration,
    tip_outcome: TipAndFootprintOutcome,
    validation: PersistedValidationSummary,
) -> PostgresSegmentedRunReport {
    let bulk_stream = &bulk.bulk_stream;
    let bulk_prepare =
        (prepared.source_open_duration + bulk_stream.timings.prepare_duration).as_secs_f64();
    let tip_prepare = tip_outcome.extra_prepare_duration.as_secs_f64();
    let timings = PostgresSegmentedBuildTimings {
        wall_clock_seconds: wall_clock_duration.as_secs_f64(),
        prepare_seconds: bulk_prepare,
        tip_prepare_seconds: tip_prepare,
        schema_create_seconds: bulk_stream.timings.schema_create_duration.as_secs_f64(),
        wallet_projection_seconds: bulk_stream.timings.wallet_projection_duration.as_secs_f64(),
        seal_seconds: bulk_stream.timings.seal_duration.as_secs_f64(),
        bulk_copy_seconds: bulk_stream.timings.copy_duration.as_secs_f64(),
        wallet_copy_seconds: bulk_stream.timings.wallet_copy_duration.as_secs_f64(),
        finalize_seconds: bulk_stream.timings.finalize_duration.as_secs_f64(),
        wallet_finalize_seconds: bulk_stream.timings.wallet_finalize_duration.as_secs_f64(),
        durable_checkpoint_seconds: bulk.durable_checkpoint.0.as_secs_f64(),
        post_build_vacuum_seconds: bulk.post_build_vacuum.as_secs_f64(),
        uncontended_tip_follow_seconds: tip_outcome.uncontended_duration.as_secs_f64(),
        contended_tip_follow_seconds: tip_outcome.contended_duration.as_secs_f64(),
        fresh_validation_seconds: fresh_val_duration.as_secs_f64(),
        footprint_measurement_seconds: tip_outcome.footprint_duration.as_secs_f64(),
        completion_seconds: tip_outcome.completion_duration.as_secs_f64(),
        range_streaming_seconds: 0.0,
    };
    PostgresSegmentedRunReport {
        schema_name: config.schema_name.clone(),
        schema_version: schema::POSTGRES_SEGMENTED_SCHEMA_VERSION,
        network: prepared.network,
        full_blocks: config.full_blocks,
        max_segment_bytes: config.max_segment_bytes,
        settled_segment_blocks: config.settled_segment_blocks,
        live_tail_max_blocks: config.live_tail_max_blocks,
        reader_mode: config.reader_mode,
        concurrent_readers: config.concurrent_readers,
        mempool_churn_txs_per_block: config.mempool_churn_txs_per_block,
        min_commit_samples_per_phase: config.min_commit_samples_per_phase,
        pooled_reader_clients: config.pooler_admin_database_url.as_ref().map(|_| {
            PooledReaderClients {
                contended_phase: tip_outcome.pooled_contended_clients,
                range_streaming: None,
            }
        }),
        bulk_block_count: u64::try_from(prepared.bulk_count).unwrap_or(0),
        tip_follow_block_count: u64::try_from(prepared.tip_count).unwrap_or(0),
        total_block_count: u64::from(prepared.manifest.block_count),
        first_height: tip_outcome.first_height,
        tip_height: tip_outcome.tip_height,
        tip_hash: tip_outcome.tip_hash,
        persisted_sequence_digest_hex: validation.observed_sequence_digest_hex,
        settled_blocks_verified: validation.settled_blocks_verified,
        live_tail_blocks_verified: validation.live_tail_blocks_verified,
        raw_blocks_verified: validation.raw_blocks_verified,
        server_settings: bulk.server_settings.clone(),
        timings,
        tip_follow: tip_outcome.tip_follow,
        reader_workload: tip_outcome.reader_workload,
        reader_latencies_ms: tip_outcome.reader_latencies_ms,
        footprint: tip_outcome.footprint,
        range_streaming: None,
        range_streaming_pre_read: config
            .range_streaming
            .is_some_and(|streaming| streaming.pre_read),
        preparation: PreparationEvidence {
            block_prepare_concurrency: bulk_stream.prepare_state.block_prepare_concurrency(),
            commitment_tree_hashing: bulk_stream.prepare_state.hashes_commitment_trees(),
            timers: bulk_stream.prepare_state.timers,
        },
        durable_checkpoint_performed: bulk.durable_checkpoint.1,
        peak_live_utxo_entries: 0,
        attached_build: None,
        tip_phase_layout: tip_phase_layout(config),
        tip_phase_heights: tip_outcome.phase_heights,
        uncontended_copy_attach_duration: None,
        checkpoint_between_copies_duration: None,
        writer_state_released: None,
        run_sequence_digest_hex: String::new(),
        build_recorded_at_unix_micros: bulk.build_recorded_at_unix_micros,
    }
}
