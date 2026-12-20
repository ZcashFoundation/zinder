//! Production-path PostgreSQL canonical and wallet qualification harness.
//!
//! Exercises the shipped `PostgresCanonicalBuilder`, `PostgresCanonicalWriter`,
//! `build_postgres_wallet_from_canonical`, `PostgresCanonicalReader`,
//! `PostgresWalletStore`, and `PostgresWalletSnapshot` paths across both
//! `full-blocks` and `lean` profiles without using the legacy benchmark schema.

use std::fmt;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use secrecy::{ExposeSecret, SecretString};
use serde::Serialize;
use tokio_postgres::Client;
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, CommitmentTreeAccumulator,
    CommitmentTreeCheckpoint, CommitmentTreeFrontiers, Network, NetworkUpgradeActivations,
    UnixTimestampMillis,
};
use zinder_ingest::{
    CommitmentTreeSizes, RawBlobPolicy, position_canonical_block, prepare_canonical_block,
};
use zinder_postgres::{
    LiveAppendCommit, PostgresCanonicalBuilder, PostgresCanonicalReader, PostgresCanonicalSnapshot,
    PostgresCanonicalWriter, PostgresPoolConfig, PostgresReaderConfig, PostgresWalletSnapshot,
    PostgresWalletStore, PostgresWriterConfig, upgrade_canonical_schema, upgrade_wallet_schema,
    validate_postgres_identifier,
};
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_source::SourceBlock;
use zinder_store::{
    CanonicalBuildBlock, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
    TREE_STATE_CHECKPOINT_STRIDE,
};
use zinder_wallet_projector::postgres_build::{
    DEFAULT_POSTGRES_BUILD_CHUNK_BLOCKS, DEFAULT_POSTGRES_BUILD_MAX_LOGICAL_BYTES,
    PostgresWalletBuildOptions, PostgresWalletBuildReport, build_postgres_wallet_from_canonical,
};

use crate::BenchError;
use crate::canonical_fixture_replay::{
    CANONICAL_FIXTURE_REPLAY_PLAN_FILE_NAME, CanonicalFixtureReplayPlan,
};
use crate::fixture::{FixtureManifest, read_segment_blocks};
use crate::latency::LatencyPercentilesMillis;
use crate::range_streaming::{
    DEFAULT_RANGE_STREAMING_CHUNK_BLOCKS, RangeChunk, RangeChunkReader, RangeStreamingPlan,
    RangeStreamingSummary, run_range_streaming,
};

use super::database::{
    close_postgres, connect_postgres, i64_to_u64, postgres_error, reject_existing_schema,
};

/// Default concurrent reader counts measured during qualification streaming.
pub const DEFAULT_QUALIFY_STREAMING_CLIENTS: [u32; 2] = [64, 200];

/// Default block window length streamed by each concurrent reader.
pub const DEFAULT_QUALIFY_STREAMING_BLOCKS: u32 = 10_000;

/// Default reorg window configured for qualification stores.
pub const DEFAULT_QUALIFY_REORG_WINDOW_BLOCKS: u32 = 100;

/// Default production settled-segment stride in blocks.
pub const DEFAULT_QUALIFY_SEGMENT_BLOCKS: u32 = 4_096;

const QUALIFY_REPORT_FORMAT_VERSION: u32 = 1;
const QUALIFY_BULK_BATCH_BLOCKS: u32 = 128;
const QUALIFY_RELATION_FOOTPRINT_SQL: &str = r"
SELECT
    c.relname::TEXT,
    pg_relation_size(c.oid, 'main')::BIGINT AS heap_bytes,
    CASE
        WHEN c.reltoastrelid <> 0 THEN pg_total_relation_size(c.reltoastrelid)::BIGINT
        ELSE 0::BIGINT
    END AS toast_bytes,
    pg_indexes_size(c.oid)::BIGINT AS index_bytes,
    pg_total_relation_size(c.oid)::BIGINT AS total_relation_bytes
FROM pg_class AS c
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = $1
  AND c.relkind IN ('r', 'p')
ORDER BY c.relname ASC
";

/// Storage retention profile qualified on the production PostgreSQL path.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum QualifyWalletProfile {
    /// Full-blocks profile (`raw_blob_retention = All`).
    FullBlocks,
    /// Lean profile (`raw_blob_retention = None`).
    Lean,
}

impl QualifyWalletProfile {
    /// Short identifier suffix used for schema and blob subdirectories.
    #[must_use]
    pub const fn slug(self) -> &'static str {
        match self {
            Self::FullBlocks => "full",
            Self::Lean => "lean",
        }
    }

    /// Corresponding canonical raw-blob retention policy.
    #[must_use]
    pub const fn raw_blob_retention(self) -> RawBlobRetention {
        match self {
            Self::FullBlocks => RawBlobRetention::All,
            Self::Lean => RawBlobRetention::None,
        }
    }
}

/// Configuration for one production-path PostgreSQL wallet qualification run.
#[derive(Clone)]
pub struct QualifyPostgresWalletConfig {
    /// Captured fixture directory containing `manifest.json` and `.seg` files.
    pub fixture_directory: PathBuf,
    /// Primary writer PostgreSQL connection URL.
    pub database_url: SecretString,
    /// Optional separate reader/pooler PostgreSQL connection URL.
    pub reader_database_url: Option<SecretString>,
    /// Schema prefix isolated for this run (`{prefix}_{profile}_{canonical|wallet}`).
    pub schema_prefix: String,
    /// Root directory for content-addressed `.zseg` segment blobs.
    pub segment_blob_directory: PathBuf,
    /// Ordered profiles to qualify (for example `[FullBlocks, Lean]`).
    pub profiles: Vec<QualifyWalletProfile>,
    /// Reorg window depth configured on canonical and wallet stores.
    pub reorg_window_blocks: u32,
    /// Settled segment stride in blocks (default `4_096`).
    pub segment_blocks: u32,
    /// Maximum canonical blocks fetched and planned per wallet cold-build batch.
    pub wallet_chunk_blocks: NonZeroU32,
    /// Accounted logical-byte ceiling per wallet cold-build batch.
    pub wallet_max_transition_logical_bytes: NonZeroU64,
    /// Concurrent reader counts measured on the streaming pass (default `[64, 200]`).
    pub streaming_client_counts: Vec<NonZeroU32>,
    /// Target block window length streamed by each reader (default `10_000`).
    pub streaming_block_count: NonZeroU32,
    /// Maximum blocks per streamed compact-block range chunk.
    pub streaming_chunk_blocks: NonZeroU32,
    /// Trailing fixture blocks replayed one-by-one via `commit_live_append`.
    pub live_append_blocks: u32,
}

impl fmt::Debug for QualifyPostgresWalletConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QualifyPostgresWalletConfig")
            .field("fixture_directory", &self.fixture_directory)
            .field("database_url", &"<redacted>")
            .field(
                "reader_database_url",
                &self.reader_database_url.as_ref().map(|_| "<redacted>"),
            )
            .field("schema_prefix", &self.schema_prefix)
            .field("segment_blob_directory", &self.segment_blob_directory)
            .field("profiles", &self.profiles)
            .field("reorg_window_blocks", &self.reorg_window_blocks)
            .field("segment_blocks", &self.segment_blocks)
            .field("wallet_chunk_blocks", &self.wallet_chunk_blocks)
            .field(
                "wallet_max_transition_logical_bytes",
                &self.wallet_max_transition_logical_bytes,
            )
            .field("streaming_client_counts", &self.streaming_client_counts)
            .field("streaming_block_count", &self.streaming_block_count)
            .field("streaming_chunk_blocks", &self.streaming_chunk_blocks)
            .field("live_append_blocks", &self.live_append_blocks)
            .finish()
    }
}

/// Complete JSON report emitted by `qualify-postgres-wallet`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct QualifyPostgresWalletReport {
    /// Report contract identifier.
    pub contract: &'static str,
    /// Report schema version.
    pub format_version: u32,
    /// Fixture network name.
    pub network: String,
    /// First fixture height.
    pub from_height: u32,
    /// Last fixture height.
    pub to_height: u32,
    /// Configured wallet cold-build chunk block count.
    pub wallet_chunk_blocks: u32,
    /// Configured wallet cold-build logical byte ceiling.
    pub wallet_max_transition_logical_bytes: u64,
    /// Per-profile qualification results.
    pub profiles: Vec<QualifyProfileReport>,
}

/// Qualification measurements for one retention profile (`full-blocks` or `lean`).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct QualifyProfileReport {
    /// Profile qualified.
    pub profile: QualifyWalletProfile,
    /// Canonical PostgreSQL schema name.
    pub canonical_schema: String,
    /// Wallet PostgreSQL schema name.
    pub wallet_schema: String,
    /// Canonical cold build wall time in seconds.
    pub canonical_build_seconds: f64,
    /// Wallet cold build wall time in seconds.
    pub wallet_build_seconds: f64,
    /// Combined canonical + wallet build wall time in seconds.
    pub total_build_seconds: f64,
    /// Wallet cold-build counters and logical row counts.
    pub wallet_build: WalletBuildSummary,
    /// Verified READY wallet snapshot tip height.
    pub verified_wallet_tip_height: u32,
    /// Per-relation canonical schema footprint.
    pub canonical_footprint: SchemaFootprintReport,
    /// Per-relation wallet schema footprint.
    pub wallet_footprint: SchemaFootprintReport,
    /// Total `.zseg` blob bytes stored on disk.
    pub segment_blob_bytes: u64,
    /// Total `.zseg` blob objects stored on disk.
    pub segment_blob_objects: u64,
    /// Sum of canonical SQL + wallet SQL + segment blob bytes.
    pub combined_storage_bytes: u64,
    /// Live-append commit latency percentiles across the replayed tail.
    pub live_commits: LiveCommitLatencySummary,
    /// Concurrent compact-block range streaming measurements per client count.
    pub streaming: Vec<RangeStreamingSummary>,
}

/// Key boundedness and evidence counters from `build_postgres_wallet_from_canonical`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct WalletBuildSummary {
    /// Total canonical blocks replayed into the wallet.
    pub scanned_block_count: u64,
    /// Total canonical transactions inspected.
    pub scanned_transaction_count: u64,
    /// Number of atomic transition batches committed.
    pub applied_batch_count: u64,
    /// Adaptive splits triggered by the logical-byte ceiling.
    pub adaptive_split_count: u64,
    /// Peak accounted logical bytes in any single batch.
    pub peak_batch_logical_bytes: u64,
    /// Logical transparent unspent output count at READY.
    pub transparent_unspent_output_count: u64,
    /// Logical transparent spent output count at READY.
    pub transparent_spent_output_count: u64,
    /// Logical transparent address transaction count at READY.
    pub transparent_address_transaction_count: u64,
    /// Logical transparent address balance count at READY.
    pub transparent_address_balance_count: u64,
    /// Total UTXO value in zatoshis at READY.
    pub total_value_zat: u64,
}

/// Non-double-counted per-relation footprint summary for one PostgreSQL schema.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SchemaFootprintReport {
    /// Schema name measured.
    pub schema_name: String,
    /// Sum of main heap fork bytes across all relations.
    pub total_heap_bytes: u64,
    /// Sum of TOAST relation bytes across all relations.
    pub total_toast_bytes: u64,
    /// Sum of index bytes across all relations.
    pub total_index_bytes: u64,
    /// Sum of `pg_total_relation_size` across all relations.
    pub total_relation_bytes: u64,
    /// Per-relation breakdown ordered by relation name.
    pub relations: Vec<QualifyRelationFootprint>,
}

/// Per-table PostgreSQL footprint measured via `pg_total_relation_size`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct QualifyRelationFootprint {
    /// Table name inside the schema.
    pub table_name: String,
    /// Exact row count.
    pub row_count: u64,
    /// Main fork bytes (`pg_relation_size(c.oid, 'main')`).
    pub heap_bytes: u64,
    /// TOAST relation bytes (`pg_total_relation_size(c.reltoastrelid)`).
    pub toast_bytes: u64,
    /// Index bytes (`pg_indexes_size(c.oid)`).
    pub index_bytes: u64,
    /// Total disk bytes (`pg_total_relation_size(c.oid)`).
    pub total_relation_bytes: u64,
}

/// Live-append commit latency summary, separating seal-boundary commits.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct LiveCommitLatencySummary {
    /// Total blocks appended via `PostgresCanonicalWriter::commit_live_append`.
    pub appended_blocks: u64,
    /// Commits whose `settled_tip` crossed a `segment_blocks` seal boundary.
    pub seal_boundary_commits: u64,
    /// Latency percentiles across all live-append commits.
    pub all_commits_ms: LatencyPercentilesMillis,
    /// Latency percentiles across seal-boundary live-append commits only.
    pub seal_boundary_commits_ms: LatencyPercentilesMillis,
    /// Latency percentiles across non-boundary live-append commits only.
    pub non_boundary_commits_ms: LatencyPercentilesMillis,
}

/// Runs the production-path PostgreSQL wallet qualification harness.
pub async fn run_qualify_postgres_wallet(
    config: &QualifyPostgresWalletConfig,
) -> Result<QualifyPostgresWalletReport, BenchError> {
    validate_qualify_config(config)?;
    let manifest = FixtureManifest::read(&config.fixture_directory)?;
    let network = manifest.network_typed()?;
    let activations = manifest.activations_typed()?;

    let mut profile_reports = Vec::with_capacity(config.profiles.len());
    for &profile in &config.profiles {
        let report = Box::pin(qualify_single_profile(
            config,
            &manifest,
            &activations,
            profile,
        ))
        .await?;
        profile_reports.push(report);
    }

    Ok(QualifyPostgresWalletReport {
        contract: "qualify-postgres-wallet",
        format_version: QUALIFY_REPORT_FORMAT_VERSION,
        network: zinder_core::wire::encode_zinder_native_chain_name(network).to_owned(),
        from_height: manifest.from_height,
        to_height: manifest.to_height,
        wallet_chunk_blocks: config.wallet_chunk_blocks.get(),
        wallet_max_transition_logical_bytes: config.wallet_max_transition_logical_bytes.get(),
        profiles: profile_reports,
    })
}

fn validate_qualify_config(config: &QualifyPostgresWalletConfig) -> Result<(), BenchError> {
    if config.profiles.is_empty() {
        return Err(BenchError::invalid_argument(
            "at least one qualification profile must be selected",
        ));
    }
    if config.segment_blocks == 0 {
        return Err(BenchError::invalid_argument(
            "segment-blocks must be greater than zero",
        ));
    }
    if config.streaming_client_counts.is_empty() {
        return Err(BenchError::invalid_argument(
            "at least one streaming client count must be specified",
        ));
    }
    for &profile in &config.profiles {
        let (canonical_schema, wallet_schema) =
            profile_schema_names(&config.schema_prefix, profile);
        validate_postgres_identifier(&canonical_schema, "canonical schema name")
            .map_err(|err| BenchError::invalid_argument(err.to_string()))?;
        validate_postgres_identifier(&wallet_schema, "wallet schema name")
            .map_err(|err| BenchError::invalid_argument(err.to_string()))?;
    }
    Ok(())
}

fn profile_schema_names(prefix: &str, profile: QualifyWalletProfile) -> (String, String) {
    let slug = profile.slug();
    (
        format!("{prefix}_{slug}_canon"),
        format!("{prefix}_{slug}_wallet"),
    )
}

struct PreparedQualifyChain {
    predecessor: CommitmentTreeCheckpoint,
    baseline_blocks: Vec<CanonicalBuildBlock>,
    live_blocks: Vec<CanonicalBuildBlock>,
}

async fn qualify_single_profile(
    config: &QualifyPostgresWalletConfig,
    manifest: &FixtureManifest,
    activations: &NetworkUpgradeActivations,
    profile: QualifyWalletProfile,
) -> Result<QualifyProfileReport, BenchError> {
    let network = manifest.network_typed()?;
    let (canonical_schema, wallet_schema) = profile_schema_names(&config.schema_prefix, profile);
    let blob_dir = config.segment_blob_directory.join(profile.slug());
    let blob_store: Arc<dyn SegmentBlobStore> = Arc::new(
        FsSegmentBlobStore::open(&blob_dir)
            .map_err(|err| qualify_error(format!("open segment blob store: {err}")))?,
    );

    initialize_profile_schemas(config, &canonical_schema, &wallet_schema, network).await?;

    let chain = prepare_qualify_chain(config, manifest, activations, profile)?;
    let canonical_started = Instant::now();
    let mut writer = build_production_canonical(
        config,
        &canonical_schema,
        Arc::clone(&blob_store),
        activations,
        (profile, chain.predecessor, chain.baseline_blocks),
    )
    .await?;
    let canonical_build_seconds = canonical_started.elapsed().as_secs_f64();

    let live_commits = replay_production_live_appends(
        &mut writer,
        chain.live_blocks,
        activations,
        config.reorg_window_blocks,
        config.segment_blocks,
    )
    .await?;
    writer
        .release_lease()
        .await
        .map_err(|err| qualify_error(format!("release canonical writer lease: {err}")))?;

    let (wallet_report, wallet_build_seconds) = build_production_wallet(
        config,
        &canonical_schema,
        &wallet_schema,
        Arc::clone(&blob_store),
        network,
    )
    .await?;

    let verified_wallet_tip_height =
        verify_ready_wallet_snapshot(config, &wallet_schema, network, &wallet_report).await?;

    let (canonical_footprint, wallet_footprint) =
        measure_profile_footprints(config, &canonical_schema, &wallet_schema).await?;
    let (segment_blob_bytes, segment_blob_objects) = measure_blob_directory_bytes(&blob_dir)?;
    let combined_storage_bytes = canonical_footprint
        .total_relation_bytes
        .saturating_add(wallet_footprint.total_relation_bytes)
        .saturating_add(segment_blob_bytes);

    let streaming =
        run_production_streaming(config, &canonical_schema, blob_store, network).await?;

    Ok(QualifyProfileReport {
        profile,
        canonical_schema,
        wallet_schema,
        canonical_build_seconds,
        wallet_build_seconds,
        total_build_seconds: canonical_build_seconds + wallet_build_seconds,
        wallet_build: summarize_wallet_build(&wallet_report),
        verified_wallet_tip_height,
        canonical_footprint,
        wallet_footprint,
        segment_blob_bytes,
        segment_blob_objects,
        combined_storage_bytes,
        live_commits,
        streaming,
    })
}

async fn initialize_profile_schemas(
    config: &QualifyPostgresWalletConfig,
    canonical_schema: &str,
    wallet_schema: &str,
    network: Network,
) -> Result<(), BenchError> {
    let conn = connect_postgres(
        config.database_url.expose_secret(),
        "checking qualification target schemas",
    )
    .await?;
    reject_existing_schema(&conn.client, canonical_schema).await?;
    reject_existing_schema(&conn.client, wallet_schema).await?;
    close_postgres(conn).await?;

    let canon_pool = PostgresPoolConfig::new(config.database_url.clone(), canonical_schema);
    let wallet_pool = PostgresPoolConfig::new(config.database_url.clone(), wallet_schema);
    upgrade_canonical_schema(&canon_pool, network)
        .await
        .map_err(|err| qualify_error(format!("initialize canonical schema: {err}")))?;
    upgrade_wallet_schema(&wallet_pool, canonical_schema, network)
        .await
        .map_err(|err| qualify_error(format!("initialize wallet schema: {err}")))?;
    Ok(())
}

fn prepare_qualify_chain(
    config: &QualifyPostgresWalletConfig,
    manifest: &FixtureManifest,
    activations: &NetworkUpgradeActivations,
    profile: QualifyWalletProfile,
) -> Result<PreparedQualifyChain, BenchError> {
    let total_blocks = manifest
        .to_height
        .checked_sub(manifest.from_height)
        .and_then(|span| span.checked_add(1))
        .ok_or_else(|| BenchError::invalid_argument("fixture height range is empty"))?;
    let live_count = config
        .live_append_blocks
        .min(total_blocks.saturating_sub(1));
    let baseline_end = manifest.to_height - live_count;

    let predecessor = load_predecessor_checkpoint(config, manifest, activations)?;
    let mut tree_sizes =
        CommitmentTreeSizes::from_tip_metadata(predecessor.frontiers.tip_metadata());
    let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
        predecessor.block_id.height,
        &predecessor.frontiers,
        activations,
    )
    .map_err(|err| qualify_error(format!("seed commitment tree accumulator: {err}")))?;

    let raw_policy = RawBlobPolicy::from(profile.raw_blob_retention());
    let all_blocks = build_blocks_from_manifest(
        config,
        manifest,
        activations,
        (BlockHeight::new(baseline_end), raw_policy),
        (&mut tree_sizes, &mut accumulator),
    )?;

    let baseline_len = usize::try_from(baseline_end - manifest.from_height + 1)
        .map_err(|_| BenchError::invalid_argument("baseline block count overflow"))?;
    let mut baseline_blocks = all_blocks;
    let live_blocks = baseline_blocks.split_off(baseline_len);

    Ok(PreparedQualifyChain {
        predecessor,
        baseline_blocks,
        live_blocks,
    })
}

fn load_predecessor_checkpoint(
    config: &QualifyPostgresWalletConfig,
    manifest: &FixtureManifest,
    activations: &NetworkUpgradeActivations,
) -> Result<CommitmentTreeCheckpoint, BenchError> {
    let network = activations.network();
    let plan_path = config
        .fixture_directory
        .join(CANONICAL_FIXTURE_REPLAY_PLAN_FILE_NAME);
    if plan_path.exists() {
        let plan = CanonicalFixtureReplayPlan::read_contract(
            &config.fixture_directory,
            manifest,
            activations,
        )?;
        return plan.history_predecessor_checkpoint();
    }
    if manifest.from_height == 1 {
        return Ok(CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(0), network.genesis_hash()),
            0,
            CommitmentTreeFrontiers::default(),
        ));
    }
    Err(BenchError::invalid_argument(format!(
        "fixture starts at height {} without {}",
        manifest.from_height, CANONICAL_FIXTURE_REPLAY_PLAN_FILE_NAME
    )))
}

fn build_blocks_from_manifest(
    config: &QualifyPostgresWalletConfig,
    manifest: &FixtureManifest,
    activations: &NetworkUpgradeActivations,
    options: (BlockHeight, RawBlobPolicy),
    state: (&mut CommitmentTreeSizes, &mut CommitmentTreeAccumulator),
) -> Result<Vec<CanonicalBuildBlock>, BenchError> {
    let (baseline_end, raw_policy) = options;
    let (tree_sizes, accumulator) = state;
    let network = manifest.network_typed()?;
    let mut built = Vec::new();
    for segment in &manifest.segments {
        let blocks = read_segment_blocks(&config.fixture_directory, segment, network)?;
        for source_block in blocks {
            let needs_checkpoint = source_block
                .height
                .value()
                .is_multiple_of(TREE_STATE_CHECKPOINT_STRIDE)
                || source_block.height >= baseline_end;
            let block = build_single_canonical_block(
                &source_block,
                activations,
                (raw_policy, needs_checkpoint),
                (tree_sizes, accumulator),
            )?;
            built.push(block);
        }
    }
    Ok(built)
}

fn build_single_canonical_block(
    source_block: &SourceBlock,
    activations: &NetworkUpgradeActivations,
    options: (RawBlobPolicy, bool),
    state: (&mut CommitmentTreeSizes, &mut CommitmentTreeAccumulator),
) -> Result<CanonicalBuildBlock, BenchError> {
    let (raw_policy, needs_checkpoint) = options;
    let (tree_sizes, accumulator) = state;
    let prepared = prepare_canonical_block(source_block, activations, raw_policy)?;
    let positioned = position_canonical_block(prepared, tree_sizes)?;

    let mut sapling_cmus = Vec::new();
    let mut orchard_cmxs = Vec::new();
    let mut ironwood_cmxs = Vec::new();
    for tx in positioned.compact_block.transactions() {
        sapling_cmus.extend(tx.data.sapling_outputs.iter().map(|out| out.commitment));
        orchard_cmxs.extend(tx.data.orchard_actions.iter().map(|act| act.commitment));
        ironwood_cmxs.extend(tx.data.ironwood_actions.iter().map(|act| act.commitment));
    }
    accumulator
        .append_block_commitments(
            source_block.height,
            &sapling_cmus,
            &orchard_cmxs,
            &ironwood_cmxs,
        )
        .map_err(|err| qualify_error(format!("append commitment tree: {err}")))?;

    let tree_state_checkpoint = if needs_checkpoint {
        let frontiers = accumulator
            .validated_frontiers()
            .map_err(|err| qualify_error(format!("snapshot tree frontiers: {err}")))?;
        Some(CommitmentTreeCheckpoint::new(
            BlockId::new(source_block.height, source_block.hash),
            source_block.block_time_seconds,
            frontiers,
        ))
    } else {
        None
    };

    Ok(CanonicalBuildBlock {
        proof_input: None,
        facts: positioned.facts,
        replay_envelope: positioned.replay_envelope,
        compact_block: positioned.compact_block,
        tip_metadata: positioned.tip_metadata,
        tree_state_checkpoint,
        transaction_blobs: positioned.retained_raw_blobs.transaction_blobs,
        block_blob: positioned.retained_raw_blobs.block_blob,
    })
}

async fn build_production_canonical(
    config: &QualifyPostgresWalletConfig,
    canonical_schema: &str,
    blob_store: Arc<dyn SegmentBlobStore>,
    activations: &NetworkUpgradeActivations,
    payload: (
        QualifyWalletProfile,
        CommitmentTreeCheckpoint,
        Vec<CanonicalBuildBlock>,
    ),
) -> Result<PostgresCanonicalWriter, BenchError> {
    let (profile, predecessor, mut baseline_blocks) = payload;
    let last_baseline = baseline_blocks
        .last()
        .ok_or_else(|| BenchError::invalid_argument("baseline block list is empty"))?;
    let build_tip = BlockId::new(
        last_baseline.facts.block_header.height,
        last_baseline.facts.block_header.block_hash,
    );
    let settled_tip =
        compute_baseline_settled_tip(&predecessor, &baseline_blocks, config.reorg_window_blocks);
    let reorg_policy = CanonicalReorgPolicy::new(config.reorg_window_blocks)
        .map_err(|err| BenchError::invalid_argument(err.to_string()))?;

    let build_plan = if predecessor.block_id.height.value() == 0 {
        CanonicalStoreBuildPlan::complete(
            activations,
            predecessor.block_time_seconds,
            build_tip,
            profile.raw_blob_retention(),
            reorg_policy,
        )?
    } else {
        CanonicalStoreBuildPlan::checkpointed(
            activations,
            predecessor,
            build_tip,
            profile.raw_blob_retention(),
            reorg_policy,
        )?
    };

    let pool = PostgresPoolConfig::new(config.database_url.clone(), canonical_schema);
    let mut writer_cfg = PostgresWriterConfig::new(pool, blob_store, "zinder-bench-qualify");
    writer_cfg.segment_blocks = config.segment_blocks;

    let cursor_auth_key = [0x42_u8; 32];
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(writer_cfg, build_plan, cursor_auth_key)
            .await
            .map_err(|err| qualify_error(format!("begin canonical construction: {err}")))?;

    let batch_size = usize::try_from(QUALIFY_BULK_BATCH_BLOCKS).unwrap_or(128);
    while !baseline_blocks.is_empty() {
        let take = batch_size.min(baseline_blocks.len());
        let batch: Vec<CanonicalBuildBlock> = baseline_blocks.drain(..take).collect();
        builder
            .bulk_load_blocks(batch, Vec::new())
            .await
            .map_err(|err| qualify_error(format!("bulk load canonical blocks: {err}")))?;
    }

    let (writer, _fence) = builder
        .finish_baseline(settled_tip, UnixTimestampMillis::now(), activations)
        .await
        .map_err(|err| qualify_error(format!("finish canonical baseline: {err}")))?;
    Ok(writer)
}

fn compute_baseline_settled_tip(
    predecessor: &CommitmentTreeCheckpoint,
    baseline_blocks: &[CanonicalBuildBlock],
    reorg_window_blocks: u32,
) -> BlockId {
    let Some(last) = baseline_blocks.last() else {
        return predecessor.block_id;
    };
    let target_height = last
        .facts
        .block_header
        .height
        .value()
        .saturating_sub(reorg_window_blocks);
    if target_height <= predecessor.block_id.height.value() {
        return predecessor.block_id;
    }
    baseline_blocks
        .iter()
        .find(|blk| blk.facts.block_header.height.value() == target_height)
        .map_or(predecessor.block_id, |blk| {
            BlockId::new(
                blk.facts.block_header.height,
                blk.facts.block_header.block_hash,
            )
        })
}

async fn replay_production_live_appends(
    writer: &mut PostgresCanonicalWriter,
    live_blocks: Vec<CanonicalBuildBlock>,
    activations: &NetworkUpgradeActivations,
    reorg_window_blocks: u32,
    segment_blocks: u32,
) -> Result<LiveCommitLatencySummary, BenchError> {
    let mut all_samples_ms = Vec::with_capacity(live_blocks.len());
    let mut boundary_samples_ms = Vec::new();
    let mut non_boundary_samples_ms = Vec::new();
    let mut prev_settled = writer.visible_epoch().settled_tip_height.value();

    for block in live_blocks {
        let block_height = block.facts.block_header.height.value();
        let next_settled_height = block_height
            .saturating_sub(reorg_window_blocks)
            .max(prev_settled);
        let settled_hash = resolve_writer_block_hash(
            writer,
            next_settled_height,
            block_height,
            block.facts.block_header.block_hash,
        )
        .await?;
        let settled_tip = BlockId::new(BlockHeight::new(next_settled_height), settled_hash);
        let crosses_boundary =
            crosses_seal_boundary(prev_settled, next_settled_height, segment_blocks);

        let started = Instant::now();
        writer
            .commit_live_append(
                LiveAppendCommit {
                    block,
                    subtree_roots: Vec::new(),
                    settled_tip,
                    created_at: UnixTimestampMillis::now(),
                },
                activations,
            )
            .await
            .map_err(|err| qualify_error(format!("commit live append at {block_height}: {err}")))?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;

        all_samples_ms.push(elapsed_ms);
        if crosses_boundary {
            boundary_samples_ms.push(elapsed_ms);
        } else {
            non_boundary_samples_ms.push(elapsed_ms);
        }
        prev_settled = next_settled_height;
    }

    Ok(LiveCommitLatencySummary {
        appended_blocks: u64::try_from(all_samples_ms.len()).unwrap_or(u64::MAX),
        seal_boundary_commits: u64::try_from(boundary_samples_ms.len()).unwrap_or(u64::MAX),
        all_commits_ms: LatencyPercentilesMillis::from_samples(&all_samples_ms),
        seal_boundary_commits_ms: LatencyPercentilesMillis::from_samples(&boundary_samples_ms),
        non_boundary_commits_ms: LatencyPercentilesMillis::from_samples(&non_boundary_samples_ms),
    })
}

async fn resolve_writer_block_hash(
    writer: &PostgresCanonicalWriter,
    target_height: u32,
    current_height: u32,
    current_hash: BlockHash,
) -> Result<BlockHash, BenchError> {
    if target_height == current_height {
        return Ok(current_hash);
    }
    let epoch = writer.visible_epoch();
    if target_height == epoch.settled_tip_height.value() {
        return Ok(epoch.settled_tip_hash);
    }
    writer
        .block_hash_at_height(BlockHeight::new(target_height))
        .await
        .map_err(|err| qualify_error(format!("lookup settled block hash {target_height}: {err}")))?
        .ok_or_else(|| {
            qualify_error(format!(
                "missing canonical block hash at settled height {target_height}"
            ))
        })
}

const fn crosses_seal_boundary(prev_settled: u32, next_settled: u32, segment_blocks: u32) -> bool {
    if next_settled <= prev_settled || segment_blocks == 0 {
        return false;
    }
    (prev_settled / segment_blocks) < (next_settled / segment_blocks)
}

async fn build_production_wallet(
    config: &QualifyPostgresWalletConfig,
    canonical_schema: &str,
    wallet_schema: &str,
    blob_store: Arc<dyn SegmentBlobStore>,
    network: Network,
) -> Result<(PostgresWalletBuildReport, f64), BenchError> {
    let reader_url = config
        .reader_database_url
        .clone()
        .unwrap_or_else(|| config.database_url.clone());
    let canonical_pool = PostgresPoolConfig::new(reader_url, canonical_schema);
    let canonical_reader = PostgresReaderConfig::new(canonical_pool, blob_store, network);
    let wallet_pool = PostgresPoolConfig::new(config.database_url.clone(), wallet_schema);
    let build_options = PostgresWalletBuildOptions::new(
        canonical_reader,
        wallet_pool,
        "zinder-bench-qualify-wallet",
        config.reorg_window_blocks,
    )
    .with_chunk_blocks(config.wallet_chunk_blocks)
    .with_max_transition_logical_bytes(config.wallet_max_transition_logical_bytes);

    let started = Instant::now();
    let outcome = build_postgres_wallet_from_canonical(build_options)
        .await
        .map_err(|err| qualify_error(format!("build production postgres wallet: {err}")))?;
    let elapsed_seconds = started.elapsed().as_secs_f64();
    Ok((outcome.report, elapsed_seconds))
}

async fn verify_ready_wallet_snapshot(
    config: &QualifyPostgresWalletConfig,
    wallet_schema: &str,
    network: Network,
    report: &PostgresWalletBuildReport,
) -> Result<u32, BenchError> {
    let reader_url = config
        .reader_database_url
        .clone()
        .unwrap_or_else(|| config.database_url.clone());
    let wallet_pool = PostgresPoolConfig::new(reader_url, wallet_schema);
    let store = PostgresWalletStore::open(wallet_pool.clone(), network, None)
        .await
        .map_err(|err| qualify_error(format!("open READY PostgresWalletStore: {err}")))?;
    let snapshot = PostgresWalletSnapshot::open(wallet_pool, network)
        .await
        .map_err(|err| qualify_error(format!("open READY PostgresWalletSnapshot: {err}")))?;
    let evidence = snapshot
        .ready_evidence()
        .map_err(|err| qualify_error(format!("read wallet READY evidence: {err}")))?;
    if evidence.source_position != report.source_position {
        return Err(qualify_error(
            "verified PostgresWalletSnapshot source_position disagrees with cold-build report",
        ));
    }
    if store.snapshot().pinned_tip() != snapshot.pinned_tip() {
        return Err(qualify_error(
            "PostgresWalletStore and PostgresWalletSnapshot pinned tips disagree",
        ));
    }
    Ok(snapshot.pinned_tip().height.value())
}

async fn measure_profile_footprints(
    config: &QualifyPostgresWalletConfig,
    canonical_schema: &str,
    wallet_schema: &str,
) -> Result<(SchemaFootprintReport, SchemaFootprintReport), BenchError> {
    let conn = connect_postgres(
        config.database_url.expose_secret(),
        "measuring qualification relation footprints",
    )
    .await?;
    let canonical = measure_schema_footprint(&conn.client, canonical_schema).await?;
    let wallet = measure_schema_footprint(&conn.client, wallet_schema).await?;
    close_postgres(conn).await?;
    Ok((canonical, wallet))
}

async fn measure_schema_footprint(
    client: &Client,
    schema_name: &str,
) -> Result<SchemaFootprintReport, BenchError> {
    let rows = client
        .query(QUALIFY_RELATION_FOOTPRINT_SQL, &[&schema_name])
        .await
        .map_err(|err| postgres_error("measuring qualification relation footprint", &err))?;

    let mut relations = Vec::with_capacity(rows.len());
    let mut total_heap_bytes = 0_u64;
    let mut total_toast_bytes = 0_u64;
    let mut total_index_bytes = 0_u64;
    let mut total_relation_bytes = 0_u64;

    for row in rows {
        let table_name: String = row.get(0);
        let count_sql = format!("SELECT COUNT(*)::BIGINT FROM {schema_name}.{table_name}");
        let row_count_raw: i64 = client
            .query_one(&count_sql, &[])
            .await
            .map_err(|err| postgres_error("counting qualification table rows", &err))?
            .get(0);
        let heap_bytes = i64_to_u64(row.get(1), "heap_bytes")?;
        let toast_bytes = i64_to_u64(row.get(2), "toast_bytes")?;
        let index_bytes = i64_to_u64(row.get(3), "index_bytes")?;
        let rel_total = i64_to_u64(row.get(4), "total_relation_bytes")?;
        total_heap_bytes = total_heap_bytes.saturating_add(heap_bytes);
        total_toast_bytes = total_toast_bytes.saturating_add(toast_bytes);
        total_index_bytes = total_index_bytes.saturating_add(index_bytes);
        total_relation_bytes = total_relation_bytes.saturating_add(rel_total);
        relations.push(QualifyRelationFootprint {
            table_name,
            row_count: i64_to_u64(row_count_raw, "row_count")?,
            heap_bytes,
            toast_bytes,
            index_bytes,
            total_relation_bytes: rel_total,
        });
    }

    Ok(SchemaFootprintReport {
        schema_name: schema_name.to_owned(),
        total_heap_bytes,
        total_toast_bytes,
        total_index_bytes,
        total_relation_bytes,
        relations,
    })
}

fn measure_blob_directory_bytes(root: &Path) -> Result<(u64, u64), BenchError> {
    if !root.exists() {
        return Ok((0, 0));
    }
    let mut stack = vec![root.to_path_buf()];
    let mut total_bytes = 0_u64;
    let mut object_count = 0_u64;
    while let Some(dir) = stack.pop() {
        let entries = std::fs::read_dir(&dir).map_err(|source| BenchError::Io {
            path: dir.clone(),
            source,
        })?;
        for entry in entries {
            let entry = entry.map_err(|source| BenchError::Io {
                path: dir.clone(),
                source,
            })?;
            let path = entry.path();
            let meta = entry.metadata().map_err(|source| BenchError::Io {
                path: path.clone(),
                source,
            })?;
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file() {
                total_bytes = total_bytes.saturating_add(meta.len());
                object_count = object_count.saturating_add(1);
            }
        }
    }
    Ok((total_bytes, object_count))
}

struct ProductionCanonicalRangeReader {
    snapshot: PostgresCanonicalSnapshot,
}

impl RangeChunkReader for ProductionCanonicalRangeReader {
    async fn read_chunk(&mut self, range: BlockHeightRange) -> Result<RangeChunk, BenchError> {
        let blocks = self
            .snapshot
            .compact_blocks_in_range(range)
            .await
            .map_err(|err| qualify_error(format!("stream compact_blocks_in_range: {err}")))?;
        Ok(RangeChunk {
            blocks,
            fetched_bytes: 0,
        })
    }
}

async fn run_production_streaming(
    config: &QualifyPostgresWalletConfig,
    canonical_schema: &str,
    blob_store: Arc<dyn SegmentBlobStore>,
    network: Network,
) -> Result<Vec<RangeStreamingSummary>, BenchError> {
    let reader_url = config
        .reader_database_url
        .clone()
        .unwrap_or_else(|| config.database_url.clone());
    let pool_cfg = PostgresPoolConfig::new(reader_url, canonical_schema);
    let reader_cfg = PostgresReaderConfig::new(pool_cfg, blob_store, network);
    let (_reader, snapshot, _status) = PostgresCanonicalReader::open(reader_cfg)
        .await
        .map_err(|err| qualify_error(format!("open PostgresCanonicalReader: {err}")))?;

    let first_available = snapshot.history_bounds().first_available_height().value();
    let tip_height = snapshot.chain_epoch().visible_tip_height.value();
    let start_height = tip_height
        .saturating_sub(config.streaming_block_count.get().saturating_sub(1))
        .max(first_available);

    let mut summaries = Vec::with_capacity(config.streaming_client_counts.len());
    for &client_count in &config.streaming_client_counts {
        let plan = RangeStreamingPlan::new(
            BlockHeight::new(start_height),
            BlockHeight::new(tip_height),
            client_count,
            config.streaming_chunk_blocks,
        )?;
        let readers: Vec<ProductionCanonicalRangeReader> = (0..client_count.get())
            .map(|_| ProductionCanonicalRangeReader {
                snapshot: snapshot.clone(),
            })
            .collect();
        let summary = run_range_streaming(plan, readers).await?;
        summaries.push(summary);
    }
    Ok(summaries)
}

fn summarize_wallet_build(report: &PostgresWalletBuildReport) -> WalletBuildSummary {
    WalletBuildSummary {
        scanned_block_count: report.scanned_block_count,
        scanned_transaction_count: report.scanned_transaction_count,
        applied_batch_count: report.applied_batch_count,
        adaptive_split_count: report.adaptive_split_count,
        peak_batch_logical_bytes: report.peak_batch_logical_bytes,
        transparent_unspent_output_count: report.row_counts.transparent_unspent_output_count,
        transparent_spent_output_count: report.row_counts.transparent_spent_output_count,
        transparent_address_transaction_count: report
            .row_counts
            .transparent_address_transaction_count,
        transparent_address_balance_count: report.row_counts.transparent_address_balance_count,
        total_value_zat: report.utxo_summary.total_value_zat,
    }
}

fn qualify_error(reason: impl Into<String>) -> BenchError {
    BenchError::StorageCandidate {
        candidate: "postgres-production-wallet",
        reason: reason.into(),
    }
}

/// Returns default configuration values used by the CLI adapter.
#[must_use]
pub const fn default_qualify_tuning() -> (NonZeroU32, NonZeroU64, u32, u32, u32) {
    (
        DEFAULT_POSTGRES_BUILD_CHUNK_BLOCKS,
        DEFAULT_POSTGRES_BUILD_MAX_LOGICAL_BYTES,
        DEFAULT_QUALIFY_SEGMENT_BLOCKS,
        DEFAULT_QUALIFY_REORG_WINDOW_BLOCKS,
        DEFAULT_RANGE_STREAMING_CHUNK_BLOCKS,
    )
}

/// Returns the default timeout used by qualification builds.
#[must_use]
pub const fn default_qualify_lease_ttl() -> Duration {
    Duration::from_secs(30)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_boundary_detection_identifies_stride_crossings() {
        assert!(!crosses_seal_boundary(4_094, 4_095, 4_096));
        assert!(crosses_seal_boundary(4_095, 4_096, 4_096));
        assert!(crosses_seal_boundary(4_095, 8_192, 4_096));
        assert!(!crosses_seal_boundary(4_096, 4_096, 4_096));
        assert!(!crosses_seal_boundary(4_096, 4_097, 4_096));
    }

    #[test]
    fn profile_schema_names_are_valid_and_distinct() {
        let (full_c, full_w) = profile_schema_names("zqual", QualifyWalletProfile::FullBlocks);
        let (lean_c, lean_w) = profile_schema_names("zqual", QualifyWalletProfile::Lean);
        assert_ne!(full_c, lean_c);
        assert_ne!(full_w, lean_w);
        assert!(validate_postgres_identifier(&full_c, "full_c").is_ok());
        assert!(validate_postgres_identifier(&full_w, "full_w").is_ok());
        assert!(validate_postgres_identifier(&lean_c, "lean_c").is_ok());
        assert!(validate_postgres_identifier(&lean_w, "lean_w").is_ok());
    }

    #[test]
    fn default_tuning_uses_phase2a_cold_build_defaults() {
        let (chunk_blocks, max_bytes, segment_blocks, reorg_window, _) = default_qualify_tuning();
        assert_eq!(chunk_blocks.get(), 1_024);
        assert_eq!(max_bytes.get(), 64 * 1024 * 1024);
        assert_eq!(segment_blocks, 4_096);
        assert_eq!(reorg_window, 100);
    }
}
