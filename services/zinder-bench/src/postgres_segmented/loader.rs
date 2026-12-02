//! Streaming bulk fixture ingestion, binary `COPY`, finalized index creation,
//! fenced lease management, and atomic incremental tip+settlement commits.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Transaction};
use zinder_core::wire::{
    decode_internal_block_hash, encode_internal_block_hash, encode_internal_transaction_id,
    encode_zinder_native_chain_name,
};
use zinder_core::{
    BlockHash, BlockHeight, Network, ShieldedProtocol, SubtreeRootArtifact, TransparentOutPoint,
};

use crate::error::BenchError;
use crate::fixture::{FixtureManifest, FixtureNodeSource};

use super::database::{
    candidate_error, i64_to_u32, postgres_error, u32_to_i64, u64_to_i64, usize_to_i64,
};
use super::schema::{
    BENCHMARK_WRITER_ID, POSTGRES_SEGMENTED_CONTRACT_IDENTITY, POSTGRES_SEGMENTED_SCHEMA_VERSION,
    build_analyze_sql, build_create_schema_sql, build_finalize_schema_sql,
    build_wallet_analyze_sql, build_wallet_finalize_schema_sql,
};
use super::segment_blob_store::{SegmentBlobStore, persist_sealed_bundle_blobs};
use super::segment_builder::{
    PreparedSegmentedBlock, SealedSegmentBundle, SealedSegmentBytes, seal_settled_segments,
};
use super::wallet_projection::{
    LiveUtxoEntry, ProvisionalWalletProjection, WalletBlockDelta, WalletRollback,
};
use super::wallet_tables::{
    copy_address_tx_staging, copy_spend_staging, copy_unspent_outputs, persist_tip_wallet_delta,
    rollback_wallet_live_tail, seal_wallet_live_tail,
};

pub use super::preparation::{StreamingPrepareState, prepare_block_range_from_source};

const STREAM_FETCH_WINDOW_BLOCKS: u32 = 64;
const STREAM_MAX_BATCH_BLOCKS: usize = 2_048;
const MAX_PENDING_WALLET_BATCH_ROWS: u64 = 65_536;
const TRANSACTION_LOCATION_KIND_LIVE: i16 = 0;
const TRANSACTION_LOCATION_KIND_SETTLED: i16 = 1;

/// Active fenced writer ownership term passed into tip-commit and settlement transactions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriterFenceHandle {
    /// Expected monotonic `writer_epoch` held in `{schema}.canonical_writer_fence`.
    pub writer_epoch: i64,
    /// Lease extension duration applied on successful fencing renewal, in milliseconds.
    pub lease_duration_ms: i64,
}

/// Pre-sealed settled-segment bundle trio applied atomically inside a fenced commit.
///
/// Its blobs are already durable in the segment blob store, so committing
/// it only inserts their catalog rows and retires the sealed live-tail rows.
#[derive(Clone, Debug)]
pub struct PendingSealTransition {
    /// Sealed `ZSHRNG02`, `ZSTSUP01`, and optional `ZSBLKB01` segments.
    pub bundles: Vec<SealedSegmentBundle>,
    /// Lowest block height covered by `bundles`, the oldest live-tail block.
    pub first_sealed_height: BlockHeight,
    /// Inclusive highest block height covered by `bundles`.
    pub settled_height: BlockHeight,
    /// Block hash at `settled_height` recorded in `chain_event`.
    pub settled_hash: BlockHash,
    /// Previous block hash at `settled_height` recorded in `chain_event`.
    pub settled_prev: BlockHash,
    /// Number of tail blocks evicted from `{schema}.canonical_live_tail`.
    pub seal_count: usize,
    /// Largest single settled segment payload across `bundles`.
    pub max_segment_bytes_observed: u64,
    /// Post-seal live-tail base anchor written to `schema_meta` when present.
    pub post_seal_live_tail_base_anchor_json: Option<String>,
}

/// Settled segment layout a seal follows.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SealLayout {
    /// Active network.
    pub network: Network,
    /// Maximum blocks grouped into each settled segment.
    pub settled_segment_blocks: u32,
    /// Whether `ZSBLKB01` raw block segments are sealed.
    pub full_blocks: bool,
    /// Settled segment byte upper bound.
    pub max_segment_bytes: u64,
}

impl PendingSealTransition {
    /// Seals `blocks`, the oldest live-tail blocks, and persists every sealed
    /// segment durably in `store`: the first step of a seal. The returned
    /// transition is the second step, committed by a fenced tip or
    /// settlement transaction.
    pub async fn seal_and_persist(
        layout: SealLayout,
        blocks: Vec<PreparedSegmentedBlock>,
        store: Arc<dyn SegmentBlobStore>,
    ) -> Result<Self, BenchError> {
        let seal_count = blocks.len();
        let first_sealed_height = blocks
            .first()
            .map(|block| block.height)
            .ok_or_else(|| candidate_error("empty tail seal slice"))?;
        let last = blocks
            .last()
            .ok_or_else(|| candidate_error("empty tail seal slice"))?;
        let (settled_height, settled_hash, settled_prev) =
            (last.height, last.block_hash, last.previous_block_hash);
        let sealed = seal_settled_segments(
            layout.network,
            blocks,
            layout.settled_segment_blocks,
            layout.full_blocks,
            layout.max_segment_bytes,
        )
        .await?;
        let bundles = persist_sealed_bundle_blobs(store, sealed.bundles).await?;
        Ok(Self {
            bundles,
            first_sealed_height,
            settled_height,
            settled_hash,
            settled_prev,
            seal_count,
            max_segment_bytes_observed: sealed.max_segment_bytes_observed,
            post_seal_live_tail_base_anchor_json: None,
        })
    }

    /// Attaches the post-seal live-tail preparation anchor stored alongside
    /// `settled_tip_height` when this seal commits.
    #[must_use]
    pub fn with_post_seal_live_tail_base_anchor_json(mut self, anchor_json: String) -> Self {
        self.post_seal_live_tail_base_anchor_json = Some(anchor_json);
        self
    }
}

/// Breakdown of bulk-load build durations before steady-state tip-following.
#[derive(Clone, Debug, Default)]
pub struct BulkLoadTimings {
    /// Fixture block read, canonical preparation, tree hashing, and encoding.
    pub prepare_duration: Duration,
    /// DDL schema and table creation time (`CREATE SCHEMA`, `CREATE TABLE`, `STORAGE EXTERNAL`).
    pub schema_create_duration: Duration,
    /// Provisional wallet projection construction and final UTXO sort duration.
    pub wallet_projection_duration: Duration,
    /// Blocking `ZSHRNG02`, `ZSTSUP01`, and optional `ZSBLKB01` segment sealing
    /// and durable blob persistence duration.
    pub seal_duration: Duration,
    /// Binary `COPY` stream time into unindexed bulk tables, canonical and wallet.
    pub copy_duration: Duration,
    /// Part of `copy_duration` spent copying wallet tables.
    pub wallet_copy_duration: Duration,
    /// Primary key/index creation, `ANALYZE`, and post-finalize writer term acquisition.
    pub finalize_duration: Duration,
    /// Part of `finalize_duration` spent indexing and analyzing wallet tables.
    pub wallet_finalize_duration: Duration,
}

/// Configuration driving streaming bulk ingest without retaining all fixture blocks in RAM.
///
/// The caller supplies the seeded [`StreamingPrepareState`] that fixes tree
/// hashing, preparation concurrency, and checkpoint heights.
pub struct BulkStreamConfig<'a> {
    /// Parsed fixture manifest.
    pub manifest: &'a FixtureManifest,
    /// Normalized SHA-256 hex digest of `manifest`.
    pub manifest_sha256: &'a str,
    /// Target isolated schema name.
    pub schema_name: &'a str,
    /// Retain raw consensus block payloads (`ZSBLKB01` + `raw_block_bytes`).
    pub full_blocks: bool,
    /// Maximum single settled segment size (`<= 256 MiB`).
    pub max_segment_bytes: u64,
    /// Target block span per settled segment batch.
    pub settled_segment_blocks: u32,
    /// Upper bound on `{schema}.canonical_live_tail` rows.
    pub live_tail_max_blocks: u32,
    /// Number of initial blocks loaded by the streaming bulk phase.
    pub bulk_block_count: usize,
    /// Initial seed lease duration applied during bulk control-row creation.
    pub seed_lease_duration_ms: i64,
    /// Fresh lease duration granted when acquiring the post-finalize writer term.
    pub post_finalize_lease_duration_ms: i64,
    /// Durable store that receives every sealed settled segment.
    pub segment_blob_store: Arc<dyn SegmentBlobStore>,
}

/// Outputs produced by [`execute_streaming_bulk_load`] to initialize tip-following.
pub struct BulkStreamOutcome {
    /// Phased build durations measured across streaming preparation, DDL, wallet, seal, COPY, finalize.
    pub timings: BulkLoadTimings,
    /// Unsealed live-tail blocks remaining at the end of bulk ingest (`<= live_tail_max_blocks`).
    pub initial_tail: Vec<PreparedSegmentedBlock>,
    /// Largest single settled segment byte length produced during bulk sealing.
    pub initial_max_segment_bytes: u64,
    /// Active fenced `writer_epoch` acquired after `FINALIZE` + `ANALYZE`.
    pub writer_epoch: i64,
    /// Cumulative preparation state ready to continue over tip-follow blocks.
    pub prepare_state: StreamingPrepareState,
    /// Number of subtree roots copied during bulk ingest.
    pub subtree_root_count: u64,
}

/// Seeded schema metadata parameters inserted into `{schema}.schema_meta`.
pub struct SchemaSeedMetadata<'a> {
    /// Validated schema name.
    pub schema_name: &'a str,
    /// Network identifier.
    pub network: Network,
    /// Whether `ZSBLKB01` + `raw_block_bytes` retention is enabled.
    pub full_blocks: bool,
    /// Configured settled segment byte cap.
    pub max_segment_bytes: u64,
    /// Configured settled segment block span.
    pub settled_segment_blocks: u32,
    /// Configured live-tail upper bound in blocks.
    pub live_tail_max_blocks: u32,
    /// Fixture manifest schema revision.
    pub fixture_format_version: u32,
    /// Fixture manifest SHA-256 hex digest.
    pub fixture_manifest_sha256: &'a str,
    /// Expected full-run canonical sequence digest hex.
    pub expected_sequence_digest_hex: &'a str,
    /// Serialized preparation anchor right before the persisted live tail.
    pub live_tail_base_anchor_json: &'a str,
}

/// All atomic updates applied during a single incremental tip-follow block commit.
pub struct TipCommitPayload<'a> {
    /// Active fenced writer term verified inside the tip transaction.
    pub fence: WriterFenceHandle,
    /// Whether raw block retention is active.
    pub full_blocks: bool,
    /// Prepared block being appended to the tip.
    pub block: &'a PreparedSegmentedBlock,
    /// Pre-validated wallet UTXO/address changes.
    pub wallet_delta: &'a WalletBlockDelta,
    /// Mempool transaction IDs evicted atomically as mined in this block.
    pub evicted_mempool_txids: &'a [[u8; 32]],
    /// Optional pre-sealed settled transition committed atomically with the tip append.
    pub pending_seal: Option<&'a PendingSealTransition>,
}

fn seed_manifest_subtree_roots(
    mut prepare_state: StreamingPrepareState,
    from_height: u32,
    subtree_roots: &[SubtreeRootArtifact],
) -> StreamingPrepareState {
    if !prepare_state.has_manifest_subtree_roots() {
        prepare_state = prepare_state.with_manifest_subtree_roots(subtree_roots.to_vec());
    }
    if prepare_state.total_subtree_root_count == 0 {
        let preexisting = subtree_roots
            .iter()
            .filter(|root| root.completing_block_height.value() < from_height)
            .count();
        prepare_state = prepare_state
            .with_preexisting_subtree_root_count(u64::try_from(preexisting).unwrap_or(0));
    }
    prepare_state
}

fn estimated_prepared_block_bytes(block: &PreparedSegmentedBlock) -> u64 {
    let raw_len = block.raw_block_bytes.as_ref().map_or(0, Vec::len);
    u64::try_from(
        block.compact_block_bytes.len()
            + block.canonical_facts_bytes.len()
            + raw_len
            + block.raw_tx_slices.len() * 16,
    )
    .unwrap_or(u64::MAX)
}

/// Streams settled batches + initial tail from `source` into `PostgreSQL` without
/// keeping full fixture blocks resident in RAM, timing every build stage accurately.
pub async fn execute_streaming_bulk_load(
    client: &mut Client,
    source: &FixtureNodeSource,
    cfg: &BulkStreamConfig<'_>,
    prepare_state: StreamingPrepareState,
    wallet_projection: &mut ProvisionalWalletProjection,
) -> Result<BulkStreamOutcome, BenchError> {
    if cfg.bulk_block_count == 0 {
        return Err(BenchError::invalid_argument(
            "bulk prefix must contain at least 1 block",
        ));
    }
    let network = cfg.manifest.network_typed()?;
    let subtree_roots = cfg.manifest.subtree_root_artifacts()?;
    let mut prepare_state =
        seed_manifest_subtree_roots(prepare_state, cfg.manifest.from_height, &subtree_roots);
    let mut timings = BulkLoadTimings::default();

    let schema_started = Instant::now();
    client
        .batch_execute(&build_create_schema_sql(cfg.schema_name)?)
        .await
        .map_err(|err| postgres_error("creating postgres-segmented schema", &err))?;
    timings.schema_create_duration = schema_started.elapsed();

    let txn = client
        .transaction()
        .await
        .map_err(|err| postgres_error("starting bulk load transaction", &err))?;

    let mut ctx = StreamingTxnContext {
        txn: &txn,
        source,
        cfg,
        network,
        prepare_state: &mut prepare_state,
        wallet_projection,
        timings: &mut timings,
        max_segment_bytes_observed: 0,
        settled_tip: None,
    };

    let bulk_u32 = u32::try_from(cfg.bulk_block_count)
        .map_err(|_| BenchError::invalid_argument("bulk_block_count exceeds u32"))?;
    let settled_count = cfg
        .bulk_block_count
        .saturating_sub(usize::try_from(cfg.live_tail_max_blocks).unwrap_or(128));
    let settled_end_h = u32::try_from(settled_count)
        .ok()
        .filter(|&c| c > 0)
        .map(|c| cfg.manifest.from_height + c - 1);
    let tail_start_h = settled_end_h.map_or(cfg.manifest.from_height, |s| s + 1);
    let bulk_end_h = cfg.manifest.from_height + bulk_u32 - 1;

    if let Some(settled_end) = settled_end_h {
        stream_and_copy_settled_prefix(&mut ctx, cfg.manifest.from_height, settled_end).await?;
    }
    let live_tail_base_anchor_json = ctx.prepare_state.to_live_tail_base_anchor_json()?;
    let (initial_tail, first_tail_bounds) =
        stream_and_copy_tail_and_finalize_bulk(&mut ctx, tail_start_h, bulk_end_h, &subtree_roots)
            .await?;

    let settled_tip = ctx.settled_tip;
    let max_segment_bytes_observed = ctx.max_segment_bytes_observed;
    seed_and_commit_bulk_txn(
        txn,
        SeedAndCommitBulkArgs {
            cfg,
            network,
            settled_tip,
            live_tail_base_anchor_json: &live_tail_base_anchor_json,
            first_tail_bounds,
            timings: &mut timings,
        },
    )
    .await?;

    let writer_epoch =
        finalize_schema_and_acquire_term(client, cfg, settled_tip, &mut timings).await?;
    let subtree_root_count = prepare_state.total_subtree_root_count;

    Ok(BulkStreamOutcome {
        timings,
        initial_tail,
        initial_max_segment_bytes: max_segment_bytes_observed,
        writer_epoch,
        prepare_state,
        subtree_root_count,
    })
}

struct SeedAndCommitBulkArgs<'a> {
    cfg: &'a BulkStreamConfig<'a>,
    network: Network,
    settled_tip: Option<BlockHeight>,
    live_tail_base_anchor_json: &'a str,
    first_tail_bounds: (BlockHeight, BlockHash, BlockHash, BlockHeight, BlockHash),
    timings: &'a mut BulkLoadTimings,
}

async fn seed_and_commit_bulk_txn(
    txn: Transaction<'_>,
    args: SeedAndCommitBulkArgs<'_>,
) -> Result<(), BenchError> {
    let copy_seed_started = Instant::now();
    let seed_meta = SchemaSeedMetadata {
        schema_name: args.cfg.schema_name,
        network: args.network,
        full_blocks: args.cfg.full_blocks,
        max_segment_bytes: args.cfg.max_segment_bytes,
        settled_segment_blocks: args.cfg.settled_segment_blocks,
        live_tail_max_blocks: args.cfg.live_tail_max_blocks,
        fixture_format_version: args.cfg.manifest.fixture_format_version,
        fixture_manifest_sha256: args.cfg.manifest_sha256,
        expected_sequence_digest_hex: &args
            .cfg
            .manifest
            .canonical_block_facts_digest_evidence
            .sequence_digest_sha256,
        live_tail_base_anchor_json: args.live_tail_base_anchor_json,
    };
    seed_control_tables(
        &txn,
        &seed_meta,
        args.settled_tip,
        args.cfg.seed_lease_duration_ms,
        args.first_tail_bounds,
    )
    .await?;
    txn.commit()
        .await
        .map_err(|err| postgres_error("committing bulk COPY payload", &err))?;
    args.timings.copy_duration += copy_seed_started.elapsed();
    Ok(())
}

struct StreamingTxnContext<'a, 't> {
    txn: &'a Transaction<'t>,
    source: &'a FixtureNodeSource,
    cfg: &'a BulkStreamConfig<'a>,
    network: Network,
    prepare_state: &'a mut StreamingPrepareState,
    wallet_projection: &'a mut ProvisionalWalletProjection,
    timings: &'a mut BulkLoadTimings,
    max_segment_bytes_observed: u64,
    settled_tip: Option<BlockHeight>,
}

async fn stream_and_copy_settled_prefix(
    ctx: &mut StreamingTxnContext<'_, '_>,
    start_height: u32,
    end_height: u32,
) -> Result<(), BenchError> {
    let max_batch_blocks = usize::try_from(ctx.cfg.settled_segment_blocks)
        .unwrap_or(1_000)
        .clamp(1, STREAM_MAX_BATCH_BLOCKS);
    let max_batch_bytes = ctx.cfg.max_segment_bytes;
    let mut batch_blocks = Vec::new();
    let mut batch_est_bytes = 0_u64;
    let mut cursor_h = start_height;

    while cursor_h <= end_height {
        let slots_left = max_batch_blocks.saturating_sub(batch_blocks.len()).max(1);
        let win_u32 = u32::try_from(slots_left)
            .unwrap_or(STREAM_FETCH_WINDOW_BLOCKS)
            .min(STREAM_FETCH_WINDOW_BLOCKS);
        let chunk_end = cursor_h.saturating_add(win_u32 - 1).min(end_height);

        let prep_started = Instant::now();
        let chunk =
            prepare_block_range_from_source(ctx.source, ctx.prepare_state, cursor_h, chunk_end)
                .await?;
        ctx.timings.prepare_duration += prep_started.elapsed();

        let wallet_started = Instant::now();
        for prepared in &chunk {
            let _ = ctx
                .wallet_projection
                .apply_block_for_bulk(&prepared.facts)?;
        }
        ctx.timings.wallet_projection_duration += wallet_started.elapsed();

        if ctx.wallet_projection.pending_spent_utxo_count() >= MAX_PENDING_WALLET_BATCH_ROWS
            || ctx.wallet_projection.pending_address_tx_count() >= MAX_PENDING_WALLET_BATCH_ROWS
        {
            flush_pending_wallet_batches(ctx).await?;
        }

        for prepared in chunk {
            batch_est_bytes =
                batch_est_bytes.saturating_add(estimated_prepared_block_bytes(&prepared));
            batch_blocks.push(prepared);
        }
        cursor_h = chunk_end.saturating_add(1);

        if batch_blocks.len() >= max_batch_blocks
            || batch_est_bytes >= max_batch_bytes
            || cursor_h > end_height
        {
            let batch = std::mem::take(&mut batch_blocks);
            batch_est_bytes = 0;
            flush_settled_batch(ctx, batch).await?;
        }
    }
    Ok(())
}

async fn flush_pending_wallet_batches(
    ctx: &mut StreamingTxnContext<'_, '_>,
) -> Result<(), BenchError> {
    let wallet_started = Instant::now();
    let spent_utxos = ctx.wallet_projection.drain_pending_spent_utxos_sorted();
    let addr_rows = ctx.wallet_projection.drain_address_tx_rows();
    ctx.timings.wallet_projection_duration += wallet_started.elapsed();

    let copy_started = Instant::now();
    let schema = ctx.cfg.schema_name;
    copy_spend_staging(ctx.txn, schema, &spent_utxos).await?;
    copy_address_tx_staging(ctx.txn, schema, &addr_rows).await?;
    let copy_elapsed = copy_started.elapsed();
    ctx.timings.copy_duration += copy_elapsed;
    ctx.timings.wallet_copy_duration += copy_elapsed;
    Ok(())
}

async fn flush_settled_batch(
    ctx: &mut StreamingTxnContext<'_, '_>,
    batch: Vec<PreparedSegmentedBlock>,
) -> Result<(), BenchError> {
    if batch.is_empty() {
        return Ok(());
    }
    if let Some(last) = batch.last() {
        ctx.settled_tip = Some(last.height);
    }

    let schema = ctx.cfg.schema_name;
    let copy_idx_started = Instant::now();
    copy_canonical_indexes(ctx.txn, schema, &batch, TRANSACTION_LOCATION_KIND_SETTLED).await?;
    ctx.timings.copy_duration += copy_idx_started.elapsed();

    flush_pending_wallet_batches(ctx).await?;

    let seal_started = Instant::now();
    let sealed = seal_settled_segments(
        ctx.network,
        batch,
        ctx.cfg.settled_segment_blocks,
        ctx.cfg.full_blocks,
        ctx.cfg.max_segment_bytes,
    )
    .await?;
    let bundles =
        persist_sealed_bundle_blobs(Arc::clone(&ctx.cfg.segment_blob_store), sealed.bundles)
            .await?;
    ctx.timings.seal_duration += seal_started.elapsed();
    ctx.max_segment_bytes_observed = ctx
        .max_segment_bytes_observed
        .max(sealed.max_segment_bytes_observed);

    let copy_seg_started = Instant::now();
    copy_settled_bundles(ctx.txn, schema, ctx.cfg.full_blocks, &bundles).await?;
    ctx.timings.copy_duration += copy_seg_started.elapsed();
    Ok(())
}

async fn stream_and_copy_tail_and_finalize_bulk(
    ctx: &mut StreamingTxnContext<'_, '_>,
    tail_start_h: u32,
    bulk_end_h: u32,
    subtree_roots: &[SubtreeRootArtifact],
) -> Result<
    (
        Vec<PreparedSegmentedBlock>,
        (BlockHeight, BlockHash, BlockHash, BlockHeight, BlockHash),
    ),
    BenchError,
> {
    ctx.prepare_state.set_capture_pre_block_checkpoints(true);
    let prep_started = Instant::now();
    let initial_tail =
        prepare_block_range_from_source(ctx.source, ctx.prepare_state, tail_start_h, bulk_end_h)
            .await?;
    ctx.timings.prepare_duration += prep_started.elapsed();

    let wallet_started = Instant::now();
    for prepared in &initial_tail {
        let _ = ctx
            .wallet_projection
            .apply_block_for_bulk(&prepared.facts)?;
    }
    ctx.timings.wallet_projection_duration += wallet_started.elapsed();

    flush_pending_wallet_batches(ctx).await?;

    let wallet_sort_started = Instant::now();
    let live_utxos = ctx.wallet_projection.sorted_live_utxo_refs();
    ctx.timings.wallet_projection_duration += wallet_sort_started.elapsed();

    let schema = ctx.cfg.schema_name;
    let copy_started = Instant::now();
    copy_canonical_live_tail(ctx.txn, schema, ctx.cfg.full_blocks, &initial_tail).await?;
    copy_canonical_indexes(
        ctx.txn,
        schema,
        &initial_tail,
        TRANSACTION_LOCATION_KIND_LIVE,
    )
    .await?;
    let bulk_subtree_roots: Vec<SubtreeRootArtifact> = subtree_roots
        .iter()
        .filter(|root| root.completing_block_height.value() <= bulk_end_h)
        .cloned()
        .collect();
    copy_subtree_roots(ctx.txn, schema, &bulk_subtree_roots).await?;
    let wallet_copy_started = Instant::now();
    copy_unspent_outputs(ctx.txn, schema, &live_utxos).await?;
    ctx.timings.wallet_copy_duration += wallet_copy_started.elapsed();
    ctx.timings.copy_duration += copy_started.elapsed();

    let (first_h, first_hash, first_prev) = ctx
        .prepare_state
        .first_block_meta
        .ok_or_else(|| candidate_error("missing first block identity after bulk stream"))?;
    let (tip_h, tip_hash, _tip_prev) = ctx
        .prepare_state
        .last_block_meta
        .ok_or_else(|| candidate_error("missing tip block identity after bulk stream"))?;

    Ok((
        initial_tail,
        (first_h, first_hash, first_prev, tip_h, tip_hash),
    ))
}

async fn finalize_schema_and_acquire_term(
    client: &Client,
    cfg: &BulkStreamConfig<'_>,
    settled_tip: Option<BlockHeight>,
    timings: &mut BulkLoadTimings,
) -> Result<i64, BenchError> {
    let finalize_started = Instant::now();
    client
        .batch_execute(&build_finalize_schema_sql(cfg.schema_name)?)
        .await
        .map_err(|err| postgres_error("finalizing segmented schema indexes", &err))?;
    client
        .batch_execute(&build_analyze_sql(cfg.schema_name)?)
        .await
        .map_err(|err| postgres_error("analyzing segmented schema tables", &err))?;
    let wallet_finalize_started = Instant::now();
    client
        .batch_execute(&build_wallet_finalize_schema_sql(
            cfg.schema_name,
            settled_tip,
        )?)
        .await
        .map_err(|err| postgres_error("finalizing segmented wallet indexes", &err))?;
    client
        .batch_execute(&build_wallet_analyze_sql(cfg.schema_name)?)
        .await
        .map_err(|err| postgres_error("analyzing segmented wallet tables", &err))?;
    timings.wallet_finalize_duration = wallet_finalize_started.elapsed();
    let writer_epoch = acquire_post_finalize_writer_term(
        client,
        cfg.schema_name,
        1,
        cfg.post_finalize_lease_duration_ms,
    )
    .await?;
    timings.finalize_duration = finalize_started.elapsed();
    Ok(writer_epoch)
}

/// Atomically advances `writer_epoch` after bulk finalization and grants a fresh lease.
///
/// Replaces the seed term without requiring `lease_expires_at > clock_timestamp()` so
/// slow bulk builds recover cleanly while still rejecting superseded epochs/writers.
pub async fn acquire_post_finalize_writer_term(
    client: &Client,
    schema_name: &str,
    expected_epoch: i64,
    lease_duration_ms: i64,
) -> Result<i64, BenchError> {
    if lease_duration_ms <= 0 {
        return Err(BenchError::invalid_argument(
            "writer lease duration must be positive",
        ));
    }
    let bumped_epoch = expected_epoch
        .checked_add(1)
        .ok_or_else(|| candidate_error("writer_epoch overflow during post-finalize renewal"))?;
    let row = client
        .query_opt(
            &format!(
                r"
UPDATE {schema_name}.canonical_writer_fence
SET
    writer_epoch = $1,
    lease_expires_at = clock_timestamp() + ($2::BIGINT * INTERVAL '1 millisecond'),
    updated_at = clock_timestamp()
WHERE singleton
  AND writer_epoch = $3
  AND writer_id = $4
RETURNING writer_epoch
"
            ),
            &[
                &bumped_epoch,
                &lease_duration_ms,
                &expected_epoch,
                &BENCHMARK_WRITER_ID,
            ],
        )
        .await
        .map_err(|err| postgres_error("acquiring post-finalize writer fence term", &err))?;
    let granted = row.ok_or_else(|| {
        candidate_error("post-finalize writer fence superseded before acquiring tip term")
    })?;
    Ok(granted.get(0))
}

async fn seed_control_tables(
    txn: &Transaction<'_>,
    meta: &SchemaSeedMetadata<'_>,
    settled_tip: Option<BlockHeight>,
    seed_lease_duration_ms: i64,
    bounds: (BlockHeight, BlockHash, BlockHash, BlockHeight, BlockHash),
) -> Result<(), BenchError> {
    let schema = meta.schema_name;
    let network_name = encode_zinder_native_chain_name(meta.network);
    insert_schema_meta_row(
        txn,
        meta,
        network_name,
        settled_tip,
        (bounds.0, bounds.3, bounds.4),
    )
    .await?;
    insert_fence_and_epoch(
        txn,
        schema,
        network_name,
        seed_lease_duration_ms,
        (bounds.2, bounds.3, bounds.4),
    )
    .await
}

async fn insert_schema_meta_row(
    txn: &Transaction<'_>,
    meta: &SchemaSeedMetadata<'_>,
    network_name: &str,
    settled_tip: Option<BlockHeight>,
    tip_bounds: (BlockHeight, BlockHeight, BlockHash),
) -> Result<(), BenchError> {
    let (first_height, canonical_tip_height, canonical_tip_hash) = tip_bounds;
    let schema = meta.schema_name;
    let settled_tip_pg = settled_tip.map(|h| u32_to_i64(h.value()));
    let tip_hash_wire = encode_internal_block_hash(canonical_tip_hash);
    txn.execute(
        &format!(
            r"
INSERT INTO {schema}.schema_meta (
    singleton, contract_identity, schema_version, network, artifact_schema_version,
    full_blocks, max_segment_bytes, settled_segment_blocks, live_tail_max_blocks,
    completed, first_height, settled_tip_height, live_tail_base_anchor_json, canonical_tip_height,
    canonical_tip_hash, expected_sequence_digest, fixture_format_version, fixture_manifest_sha256
) VALUES (TRUE, $1, $2, $3, $4, $5, $6, $7, $8, FALSE, $9, $10, $11, $12, $13, $14, $15, $16)
"
        ),
        &[
            &POSTGRES_SEGMENTED_CONTRACT_IDENTITY,
            &i32::from(POSTGRES_SEGMENTED_SCHEMA_VERSION),
            &network_name,
            &i32::from(zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION.value()),
            &meta.full_blocks,
            &u64_to_i64(meta.max_segment_bytes, "max_segment_bytes")?,
            &u32_to_i64(meta.settled_segment_blocks),
            &u32_to_i64(meta.live_tail_max_blocks),
            &u32_to_i64(first_height.value()),
            &settled_tip_pg,
            &meta.live_tail_base_anchor_json,
            &u32_to_i64(canonical_tip_height.value()),
            &tip_hash_wire.as_slice(),
            &meta.expected_sequence_digest_hex,
            &i32::try_from(meta.fixture_format_version)
                .map_err(|_| candidate_error("fixture_format_version exceeds i32"))?,
            &meta.fixture_manifest_sha256,
        ],
    )
    .await
    .map_err(|err| postgres_error("inserting schema_meta", &err))?;
    Ok(())
}

async fn insert_fence_and_epoch(
    txn: &Transaction<'_>,
    schema: &str,
    network_name: &str,
    seed_lease_duration_ms: i64,
    chain_bounds: (BlockHash, BlockHeight, BlockHash),
) -> Result<(), BenchError> {
    let (genesis_prev_hash, canonical_tip_height, canonical_tip_hash) = chain_bounds;
    txn.execute(
        &format!(
            r"
INSERT INTO {schema}.canonical_writer_fence (
    singleton, writer_epoch, writer_id, lease_expires_at, updated_at
) VALUES (
    TRUE, 1, $1,
    clock_timestamp() + ($2::BIGINT * INTERVAL '1 millisecond'),
    clock_timestamp()
)
"
        ),
        &[&BENCHMARK_WRITER_ID, &seed_lease_duration_ms],
    )
    .await
    .map_err(|err| postgres_error("seeding canonical_writer_fence", &err))?;

    txn.execute(
        &format!(
            "INSERT INTO {schema}.chain_epoch (epoch, network, genesis_hash) VALUES (1, $1, $2)"
        ),
        &[
            &network_name,
            &encode_internal_block_hash(genesis_prev_hash).as_slice(),
        ],
    )
    .await
    .map_err(|err| postgres_error("inserting initial chain_epoch", &err))?;

    txn.execute(
        &format!(
            "INSERT INTO {schema}.chain_event (epoch, event_kind, height, block_hash, previous_hash) VALUES (1, 'bulk_seed', $1, $2, $3)"
        ),
        &[
            &u32_to_i64(canonical_tip_height.value()),
            &encode_internal_block_hash(canonical_tip_hash).as_slice(),
            &encode_internal_block_hash(genesis_prev_hash).as_slice(),
        ],
    )
    .await
    .map_err(|err| postgres_error("inserting bulk_seed chain_event", &err))?;
    Ok(())
}

/// Inserts the catalog rows of settled bundles (`ZSHRNG02`, `ZSTSUP01`,
/// optional `ZSBLKB01`), whose blobs are already durable, into
/// `{schema}.canonical_settled_segment` via binary `COPY`.
pub async fn copy_settled_bundles(
    txn: &Transaction<'_>,
    schema: &str,
    full_blocks: bool,
    bundles: &[SealedSegmentBundle],
) -> Result<(), BenchError> {
    if bundles.is_empty() {
        return Ok(());
    }
    let sink = txn
        .copy_in(&format!(
            "COPY {schema}.canonical_settled_segment (segment_kind, start_height, end_height, artifact_schema_version, compression_codec, chunk_blocks, per_block_framing, segment_sha256, index_sha256, content_sha256, segment_byte_len) FROM STDIN BINARY"
        ))
        .await
        .map_err(|err| postgres_error("starting canonical_settled_segment COPY", &err))?;
    let writer = BinaryCopyInWriter::new(
        sink,
        &[
            Type::TEXT,
            Type::INT8,
            Type::INT8,
            Type::INT4,
            Type::TEXT,
            Type::INT4,
            Type::BOOL,
            Type::BYTEA,
            Type::BYTEA,
            Type::BYTEA,
            Type::INT8,
        ],
    );
    futures_util::pin_mut!(writer);

    let artifact_ver = i32::from(zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION.value());
    let sup_chunks = i32::from(zinder_segments::SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS);
    for bundle in bundles {
        write_settled_row(
            writer.as_mut(),
            SettledSegmentSpec {
                kind: "shielded",
                artifact_ver,
                codec: "none",
                chunk_blocks: None,
                per_block_framing: false,
            },
            &bundle.shielded,
        )
        .await?;
        write_settled_row(
            writer.as_mut(),
            SettledSegmentSpec {
                kind: "supplement",
                artifact_ver,
                codec: "zstd",
                chunk_blocks: Some(sup_chunks),
                per_block_framing: false,
            },
            &bundle.supplement,
        )
        .await?;
        if full_blocks && let Some(raw_seg) = bundle.raw_block.as_ref() {
            write_settled_row(
                writer.as_mut(),
                SettledSegmentSpec {
                    kind: "raw_block",
                    artifact_ver,
                    codec: "zstd",
                    chunk_blocks: None,
                    per_block_framing: true,
                },
                raw_seg,
            )
            .await?;
        }
    }
    writer
        .finish()
        .await
        .map_err(|err| postgres_error("finishing canonical_settled_segment COPY", &err))?;
    Ok(())
}

struct SettledSegmentSpec {
    kind: &'static str,
    artifact_ver: i32,
    codec: &'static str,
    chunk_blocks: Option<i32>,
    per_block_framing: bool,
}

async fn write_settled_row(
    writer: std::pin::Pin<&mut BinaryCopyInWriter>,
    spec: SettledSegmentSpec,
    seg: &SealedSegmentBytes,
) -> Result<(), BenchError> {
    let len_pg = usize_to_i64(seg.bytes.len(), "segment_byte_len")?;
    writer
        .write(&[
            &spec.kind,
            &u32_to_i64(seg.start_height.value()),
            &u32_to_i64(seg.end_height.value()),
            &spec.artifact_ver,
            &spec.codec,
            &spec.chunk_blocks,
            &spec.per_block_framing,
            &seg.segment_sha256.as_slice(),
            &seg.index_sha256.as_slice(),
            &seg.content_sha256.as_bytes().as_slice(),
            &len_pg,
        ])
        .await
        .map_err(|err| postgres_error("writing canonical_settled_segment COPY row", &err))
}

async fn copy_canonical_live_tail(
    txn: &Transaction<'_>,
    schema: &str,
    full_blocks: bool,
    tail_blocks: &[PreparedSegmentedBlock],
) -> Result<(), BenchError> {
    if tail_blocks.is_empty() {
        return Ok(());
    }
    let sink = txn
        .copy_in(&format!(
            "COPY {schema}.canonical_live_tail (height, block_hash, previous_hash, epoch, compact_block_bytes, canonical_facts_bytes, raw_block_bytes) FROM STDIN BINARY"
        ))
        .await
        .map_err(|err| postgres_error("starting canonical_live_tail COPY", &err))?;
    let writer = BinaryCopyInWriter::new(
        sink,
        &[
            Type::INT8,
            Type::BYTEA,
            Type::BYTEA,
            Type::INT8,
            Type::BYTEA,
            Type::BYTEA,
            Type::BYTEA,
        ],
    );
    futures_util::pin_mut!(writer);
    for block in tail_blocks {
        let raw_opt = if full_blocks {
            block.raw_block_bytes.as_deref()
        } else {
            None
        };
        writer
            .as_mut()
            .write(&[
                &u32_to_i64(block.height.value()),
                &encode_internal_block_hash(block.block_hash).as_slice(),
                &encode_internal_block_hash(block.previous_block_hash).as_slice(),
                &1_i64,
                &block.compact_block_bytes.as_slice(),
                &block.canonical_facts_bytes.as_slice(),
                &raw_opt,
            ])
            .await
            .map_err(|err| postgres_error("writing canonical_live_tail COPY row", &err))?;
    }
    writer
        .finish()
        .await
        .map_err(|err| postgres_error("finishing canonical_live_tail COPY", &err))?;
    Ok(())
}

async fn copy_canonical_indexes(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[PreparedSegmentedBlock],
    tx_segment_kind: i16,
) -> Result<(), BenchError> {
    if blocks.is_empty() {
        return Ok(());
    }
    copy_block_headers(txn, schema, blocks).await?;
    copy_tree_state_checkpoints(txn, schema, blocks).await?;
    copy_transaction_locations(txn, schema, blocks, tx_segment_kind).await
}

async fn copy_block_headers(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[PreparedSegmentedBlock],
) -> Result<(), BenchError> {
    let sink = txn
        .copy_in(&format!(
            "COPY {schema}.block_header (height, block_hash, previous_hash, epoch, version, time_unix, bits, nonce, merkle_root, final_sapling_root, sapling_commitment_tree_size, orchard_commitment_tree_size, ironwood_commitment_tree_size, block_size_bytes, transaction_count) FROM STDIN BINARY"
        ))
        .await
        .map_err(|err| postgres_error("starting block_header COPY", &err))?;
    let writer = BinaryCopyInWriter::new(
        sink,
        &[
            Type::INT8,
            Type::BYTEA,
            Type::BYTEA,
            Type::INT8,
            Type::INT8,
            Type::INT8,
            Type::INT8,
            Type::BYTEA,
            Type::BYTEA,
            Type::BYTEA,
            Type::INT8,
            Type::INT8,
            Type::INT8,
            Type::INT8,
            Type::INT8,
        ],
    );
    futures_util::pin_mut!(writer);
    for block in blocks {
        let hdr = &block.facts.block_header;
        let meta = block.compact_block.chain_metadata();
        let tx_count = usize_to_i64(block.facts.transactions.len(), "transaction_count")?;
        writer
            .as_mut()
            .write(&[
                &u32_to_i64(hdr.height.value()),
                &encode_internal_block_hash(hdr.block_hash).as_slice(),
                &encode_internal_block_hash(hdr.parent_hash).as_slice(),
                &1_i64,
                &u32_to_i64(hdr.version),
                &hdr.block_time,
                &u32_to_i64(hdr.bits),
                &hdr.nonce.as_slice(),
                &hdr.merkle_root_hash.as_slice(),
                &hdr.commitment_bytes.as_slice(),
                &u32_to_i64(meta.sapling_commitment_tree_size),
                &u32_to_i64(meta.orchard_commitment_tree_size),
                &u32_to_i64(meta.ironwood_commitment_tree_size),
                &u64_to_i64(hdr.block_size_bytes, "block_size_bytes")?,
                &tx_count,
            ])
            .await
            .map_err(|err| postgres_error("writing block_header COPY row", &err))?;
    }
    writer
        .finish()
        .await
        .map_err(|err| postgres_error("finishing block_header COPY", &err))?;
    Ok(())
}

async fn copy_tree_state_checkpoints(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[PreparedSegmentedBlock],
) -> Result<(), BenchError> {
    let sink = txn
        .copy_in(&format!(
            "COPY {schema}.tree_state_checkpoint (height, block_hash, sapling_tree_size, orchard_tree_size, ironwood_tree_size, commitment_bytes, sapling_frontier, orchard_frontier, ironwood_frontier) FROM STDIN BINARY"
        ))
        .await
        .map_err(|err| postgres_error("starting tree_state_checkpoint COPY", &err))?;
    let writer = BinaryCopyInWriter::new(
        sink,
        &[
            Type::INT8,
            Type::BYTEA,
            Type::INT8,
            Type::INT8,
            Type::INT8,
            Type::BYTEA,
            Type::BYTEA,
            Type::BYTEA,
            Type::BYTEA,
        ],
    );
    futures_util::pin_mut!(writer);
    for block in blocks {
        let Some(frontiers) = block.tree_state_checkpoint.as_ref() else {
            continue;
        };
        let meta = block.compact_block.chain_metadata();
        let commitment = block.facts.block_header.commitment_bytes;
        writer
            .as_mut()
            .write(&[
                &u32_to_i64(block.height.value()),
                &encode_internal_block_hash(block.block_hash).as_slice(),
                &u32_to_i64(meta.sapling_commitment_tree_size),
                &u32_to_i64(meta.orchard_commitment_tree_size),
                &u32_to_i64(meta.ironwood_commitment_tree_size),
                &commitment.as_slice(),
                &frontiers.sapling.as_deref(),
                &frontiers.orchard.as_deref(),
                &frontiers.ironwood.as_deref(),
            ])
            .await
            .map_err(|err| postgres_error("writing tree_state_checkpoint COPY row", &err))?;
    }
    writer
        .finish()
        .await
        .map_err(|err| postgres_error("finishing tree_state_checkpoint COPY", &err))?;
    Ok(())
}

async fn copy_transaction_locations(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[PreparedSegmentedBlock],
    tx_segment_kind: i16,
) -> Result<(), BenchError> {
    let sink = txn
        .copy_in(&format!(
            "COPY {schema}.transaction_location (txid, block_height, block_hash, tx_index, segment_kind) FROM STDIN BINARY"
        ))
        .await
        .map_err(|err| postgres_error("starting transaction_location COPY", &err))?;
    let writer = BinaryCopyInWriter::new(
        sink,
        &[Type::BYTEA, Type::INT8, Type::BYTEA, Type::INT8, Type::INT2],
    );
    futures_util::pin_mut!(writer);
    for block in blocks {
        let height_pg = u32_to_i64(block.height.value());
        let block_hash_wire = encode_internal_block_hash(block.block_hash);
        for (tx_pos, tx) in block.facts.transactions.iter().enumerate() {
            let tx_idx_pg = usize_to_i64(tx_pos, "tx_index")?;
            let txid_wire = encode_internal_transaction_id(tx.public_facts.transaction_id);
            writer
                .as_mut()
                .write(&[
                    &txid_wire.as_slice(),
                    &height_pg,
                    &block_hash_wire.as_slice(),
                    &tx_idx_pg,
                    &tx_segment_kind,
                ])
                .await
                .map_err(|err| postgres_error("writing transaction_location COPY row", &err))?;
        }
    }
    writer
        .finish()
        .await
        .map_err(|err| postgres_error("finishing transaction_location COPY", &err))?;
    Ok(())
}

fn subtree_pool_pg(root: &SubtreeRootArtifact) -> Result<i16, BenchError> {
    match root.protocol {
        ShieldedProtocol::Sapling => Ok(1),
        ShieldedProtocol::Orchard => Ok(2),
        ShieldedProtocol::Ironwood => Ok(3),
        _ => Err(candidate_error(format!(
            "unsupported shielded protocol variant for subtree root {}",
            root.subtree_index.value()
        ))),
    }
}

async fn copy_subtree_roots(
    txn: &Transaction<'_>,
    schema: &str,
    subtree_roots: &[SubtreeRootArtifact],
) -> Result<(), BenchError> {
    if subtree_roots.is_empty() {
        return Ok(());
    }
    let sink = txn
        .copy_in(&format!(
            "COPY {schema}.subtree_root (pool, subtree_index, root_hash, completing_block_height, completing_block_hash) FROM STDIN BINARY"
        ))
        .await
        .map_err(|err| postgres_error("starting subtree_root COPY", &err))?;
    let writer = BinaryCopyInWriter::new(
        sink,
        &[Type::INT2, Type::INT8, Type::BYTEA, Type::INT8, Type::BYTEA],
    );
    futures_util::pin_mut!(writer);
    for root in subtree_roots {
        let pool_pg = subtree_pool_pg(root)?;
        let completing_hash_wire = encode_internal_block_hash(root.completing_block_hash);
        let root_hash_bytes = root.root_hash.as_bytes();
        writer
            .as_mut()
            .write(&[
                &pool_pg,
                &u32_to_i64(root.subtree_index.value()),
                &root_hash_bytes.as_slice(),
                &u32_to_i64(root.completing_block_height.value()),
                &completing_hash_wire.as_slice(),
            ])
            .await
            .map_err(|err| postgres_error("writing subtree_root COPY row", &err))?;
    }
    writer
        .finish()
        .await
        .map_err(|err| postgres_error("finishing subtree_root COPY", &err))?;
    Ok(())
}

async fn insert_tip_subtree_roots(
    txn: &Transaction<'_>,
    schema: &str,
    subtree_roots: &[SubtreeRootArtifact],
) -> Result<(), BenchError> {
    for root in subtree_roots {
        let pool_pg = subtree_pool_pg(root)?;
        let root_hash_bytes = root.root_hash.as_bytes();
        let completing_hash_wire = encode_internal_block_hash(root.completing_block_hash);
        txn.execute(
            &format!(
                "INSERT INTO {schema}.subtree_root (pool, subtree_index, root_hash, completing_block_height, completing_block_hash) VALUES ($1, $2, $3, $4, $5)"
            ),
            &[
                &pool_pg,
                &u32_to_i64(root.subtree_index.value()),
                &root_hash_bytes.as_slice(),
                &u32_to_i64(root.completing_block_height.value()),
                &completing_hash_wire.as_slice(),
            ],
        )
        .await
        .map_err(|err| postgres_error("inserting tip subtree_root", &err))?;
    }
    Ok(())
}

/// Atomically persists a tip block, fence renewal, and optional pre-sealed tail transition.
///
/// Updates canonical index tables, wallet delta, mempool evictions, `canonical_live_tail`,
/// and (when `pending_seal` is present) `canonical_settled_segment` eviction in one txn.
///
/// Returns the time spent writing the seal, zero without one.
pub async fn persist_tip_block_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    payload: &TipCommitPayload<'_>,
) -> Result<Duration, BenchError> {
    renew_writer_fence(txn, schema, payload.fence).await?;
    let block = payload.block;
    insert_single_header_and_indexes(txn, schema, block).await?;
    persist_tip_wallet_delta(txn, schema, payload.wallet_delta).await?;
    evict_mined_mempool_in_txn(txn, schema, block.height, payload.evicted_mempool_txids).await?;
    insert_live_tail_and_advance_tip(txn, schema, payload.full_blocks, block).await?;
    let Some(seal) = payload.pending_seal else {
        return Ok(Duration::ZERO);
    };
    let started = Instant::now();
    apply_sealed_tail_transition_in_txn(txn, schema, payload.full_blocks, seal).await?;
    Ok(started.elapsed())
}

async fn renew_writer_fence(
    txn: &Transaction<'_>,
    schema: &str,
    fence: WriterFenceHandle,
) -> Result<(), BenchError> {
    let renewed = txn
        .query_opt(
            &format!(
                r"
UPDATE {schema}.canonical_writer_fence
SET
    lease_expires_at = clock_timestamp() + ($1::BIGINT * INTERVAL '1 millisecond'),
    updated_at = clock_timestamp()
WHERE singleton
  AND writer_epoch = $2
  AND writer_id = $3
  AND lease_expires_at > clock_timestamp()
RETURNING writer_epoch
"
            ),
            &[
                &fence.lease_duration_ms,
                &fence.writer_epoch,
                &BENCHMARK_WRITER_ID,
            ],
        )
        .await
        .map_err(|err| postgres_error("renewing canonical_writer_fence", &err))?;
    if renewed.is_none() {
        return Err(candidate_error(
            "canonical_writer_fence lease expired or fenced by another epoch",
        ));
    }
    Ok(())
}

async fn insert_single_header_and_indexes(
    txn: &Transaction<'_>,
    schema: &str,
    block: &PreparedSegmentedBlock,
) -> Result<(), BenchError> {
    let hdr = &block.facts.block_header;
    let meta = block.compact_block.chain_metadata();
    let tx_count = usize_to_i64(block.facts.transactions.len(), "transaction_count")?;
    let height_pg = u32_to_i64(hdr.height.value());
    let block_hash_wire = encode_internal_block_hash(hdr.block_hash);

    txn.execute(
        &format!(
            r"
INSERT INTO {schema}.block_header (
    height, block_hash, previous_hash, epoch, version, time_unix, bits,
    nonce, merkle_root, final_sapling_root, sapling_commitment_tree_size,
    orchard_commitment_tree_size, ironwood_commitment_tree_size,
    block_size_bytes, transaction_count
) VALUES ($1, $2, $3, 1, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
"
        ),
        &[
            &height_pg,
            &block_hash_wire.as_slice(),
            &encode_internal_block_hash(hdr.parent_hash).as_slice(),
            &u32_to_i64(hdr.version),
            &hdr.block_time,
            &u32_to_i64(hdr.bits),
            &hdr.nonce.as_slice(),
            &hdr.merkle_root_hash.as_slice(),
            &hdr.commitment_bytes.as_slice(),
            &u32_to_i64(meta.sapling_commitment_tree_size),
            &u32_to_i64(meta.orchard_commitment_tree_size),
            &u32_to_i64(meta.ironwood_commitment_tree_size),
            &u64_to_i64(hdr.block_size_bytes, "block_size_bytes")?,
            &tx_count,
        ],
    )
    .await
    .map_err(|err| postgres_error("inserting tip block_header", &err))?;

    if let Some(frontiers) = block.tree_state_checkpoint.as_ref() {
        txn.execute(
            &format!(
                "INSERT INTO {schema}.tree_state_checkpoint (height, block_hash, sapling_tree_size, orchard_tree_size, ironwood_tree_size, commitment_bytes, sapling_frontier, orchard_frontier, ironwood_frontier) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"
            ),
            &[
                &height_pg,
                &block_hash_wire.as_slice(),
                &u32_to_i64(meta.sapling_commitment_tree_size),
                &u32_to_i64(meta.orchard_commitment_tree_size),
                &u32_to_i64(meta.ironwood_commitment_tree_size),
                &hdr.commitment_bytes.as_slice(),
                &frontiers.sapling.as_deref(),
                &frontiers.orchard.as_deref(),
                &frontiers.ironwood.as_deref(),
            ],
        )
        .await
        .map_err(|err| postgres_error("inserting tip tree_state_checkpoint", &err))?;
    }
    insert_tip_subtree_roots(txn, schema, &block.completed_subtree_roots).await?;
    insert_tip_transaction_locations(txn, schema, block, height_pg, &block_hash_wire).await
}

async fn insert_tip_transaction_locations(
    txn: &Transaction<'_>,
    schema: &str,
    block: &PreparedSegmentedBlock,
    height_pg: i64,
    block_hash_wire: &[u8; 32],
) -> Result<(), BenchError> {
    let txids: Vec<[u8; 32]> = block
        .facts
        .transactions
        .iter()
        .map(|tx| encode_internal_transaction_id(tx.public_facts.transaction_id))
        .collect();
    let tx_indexes = (0..txids.len())
        .map(|tx_pos| usize_to_i64(tx_pos, "tx_index"))
        .collect::<Result<Vec<_>, _>>()?;
    if !txids.is_empty() {
        txn.execute(
            &format!(
                "INSERT INTO {schema}.transaction_location (txid, block_height, block_hash, tx_index, segment_kind)
                 SELECT txid, $2, $3, tx_index, 0 FROM UNNEST($1::BYTEA[], $4::BIGINT[]) AS t(txid, tx_index)"
            ),
            &[
                &byte_slices(&txids),
                &height_pg,
                &block_hash_wire.as_slice(),
                &tx_indexes,
            ],
        )
        .await
        .map_err(|err| postgres_error("inserting tip transaction_location", &err))?;
    }
    Ok(())
}

/// Borrows fixed-width identifiers as the `BYTEA[]` elements of one batched statement.
pub(super) fn byte_slices(identifiers: &[[u8; 32]]) -> Vec<&[u8]> {
    identifiers.iter().map(<[u8; 32]>::as_slice).collect()
}

async fn evict_mined_mempool_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    height: BlockHeight,
    txids: &[[u8; 32]],
) -> Result<(), BenchError> {
    if txids.is_empty() {
        return Ok(());
    }
    let height_pg = u32_to_i64(height.value());
    let txid_array = byte_slices(txids);
    txn.execute(
        &format!("DELETE FROM {schema}.mempool_active_entry WHERE txid = ANY($1::BYTEA[])"),
        &[&txid_array],
    )
    .await
    .map_err(|err| postgres_error("evicting mined mempool_active_entry", &err))?;
    txn.execute(
        &format!(
            "INSERT INTO {schema}.mempool_event (event_kind, txid, block_height)
             SELECT 'evict_mined', txid, $2 FROM UNNEST($1::BYTEA[]) WITH ORDINALITY AS e(txid, position)
             ORDER BY position"
        ),
        &[&txid_array, &height_pg],
    )
    .await
    .map_err(|err| postgres_error("inserting evict_mined mempool_event", &err))?;
    Ok(())
}

async fn insert_live_tail_and_advance_tip(
    txn: &Transaction<'_>,
    schema: &str,
    full_blocks: bool,
    block: &PreparedSegmentedBlock,
) -> Result<(), BenchError> {
    let raw_opt = if full_blocks {
        block.raw_block_bytes.as_deref()
    } else {
        None
    };
    let height_pg = u32_to_i64(block.height.value());
    let block_hash_wire = encode_internal_block_hash(block.block_hash);
    let prev_hash_wire = encode_internal_block_hash(block.previous_block_hash);

    txn.execute(
        &format!(
            "INSERT INTO {schema}.canonical_live_tail (height, block_hash, previous_hash, epoch, compact_block_bytes, canonical_facts_bytes, raw_block_bytes) VALUES ($1, $2, $3, 1, $4, $5, $6)"
        ),
        &[
            &height_pg,
            &block_hash_wire.as_slice(),
            &prev_hash_wire.as_slice(),
            &block.compact_block_bytes.as_slice(),
            &block.canonical_facts_bytes.as_slice(),
            &raw_opt,
        ],
    )
    .await
    .map_err(|err| postgres_error("inserting tip block into canonical_live_tail", &err))?;

    txn.execute(
        &format!(
            "INSERT INTO {schema}.chain_event (epoch, event_kind, height, block_hash, previous_hash) VALUES (1, 'tip_append', $1, $2, $3)"
        ),
        &[
            &height_pg,
            &block_hash_wire.as_slice(),
            &prev_hash_wire.as_slice(),
        ],
    )
    .await
    .map_err(|err| postgres_error("inserting tip_append chain_event", &err))?;

    txn.execute(
        &format!(
            "UPDATE {schema}.schema_meta SET canonical_tip_height = $1, canonical_tip_hash = $2 WHERE singleton"
        ),
        &[&height_pg, &block_hash_wire.as_slice()],
    )
    .await
    .map_err(|err| postgres_error("updating canonical tip metadata", &err))?;
    Ok(())
}

/// Marks `schema_meta.completed = TRUE` once all bulk, tip-follow, and sealing
/// phases finish, recording `expected_sequence_digest_hex` as the digest of
/// the whole persisted chain.
pub async fn mark_schema_completed(
    client: &Client,
    schema_name: &str,
    expected_sequence_digest_hex: &str,
) -> Result<(), BenchError> {
    let rows = client
        .execute(
            &format!(
                "UPDATE {schema_name}.schema_meta SET completed = TRUE, expected_sequence_digest = $1 WHERE singleton"
            ),
            &[&expected_sequence_digest_hex],
        )
        .await
        .map_err(|err| postgres_error("marking schema_meta.completed", &err))?;
    if rows != 1 {
        return Err(candidate_error(
            "schema_meta singleton missing during completion",
        ));
    }
    Ok(())
}

/// Sets `schema_meta.build_report_validated` on a completed build schema.
pub async fn mark_schema_build_report_validated(
    client: &Client,
    schema_name: &str,
) -> Result<(), BenchError> {
    let rows = client
        .execute(
            &format!(
                "UPDATE {schema_name}.schema_meta SET build_report_validated = TRUE
                 WHERE singleton AND completed"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("marking schema_meta.build_report_validated", &err))?;
    if rows != 1 {
        return Err(candidate_error(
            "only a completed build schema can be marked validated",
        ));
    }
    Ok(())
}

/// Fences, seals, and atomically commits `seal` inside its own transaction when
/// invoked standalone (also called in-transaction from `persist_tip_block_in_txn`).
pub async fn persist_sealed_tail_transition(
    client: &mut Client,
    schema: &str,
    fence: WriterFenceHandle,
    full_blocks: bool,
    seal: &PendingSealTransition,
) -> Result<(), BenchError> {
    let txn = client
        .transaction()
        .await
        .map_err(|err| postgres_error("starting settled transition txn", &err))?;
    renew_writer_fence(&txn, schema, fence).await?;
    apply_sealed_tail_transition_in_txn(&txn, schema, full_blocks, seal).await?;
    txn.commit()
        .await
        .map_err(|err| postgres_error("committing settled segment transition", &err))?;
    Ok(())
}

async fn apply_sealed_tail_transition_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    full_blocks: bool,
    seal: &PendingSealTransition,
) -> Result<(), BenchError> {
    copy_settled_bundles(txn, schema, full_blocks, &seal.bundles).await?;
    seal_wallet_live_tail(txn, schema, seal.first_sealed_height, seal.settled_height).await?;

    // Both statements touch only the sealed blocks. Every row below them was
    // promoted by an earlier seal, so an open lower bound would scan the whole
    // settled history for the few rows that change.
    let first_h_pg = u32_to_i64(seal.first_sealed_height.value());
    let settled_h_pg = u32_to_i64(seal.settled_height.value());
    let evicted = txn
        .execute(
            &format!("DELETE FROM {schema}.canonical_live_tail WHERE height BETWEEN $1 AND $2"),
            &[&first_h_pg, &settled_h_pg],
        )
        .await
        .map_err(|err| postgres_error("evicting sealed canonical_live_tail rows", &err))?;
    if usize::try_from(evicted).ok() != Some(seal.seal_count) {
        return Err(candidate_error(format!(
            "sealing heights {}..={} evicted {evicted} canonical_live_tail rows, not {}",
            seal.first_sealed_height.value(),
            seal.settled_height.value(),
            seal.seal_count
        )));
    }

    txn.execute(
        &format!(
            "UPDATE {schema}.transaction_location SET segment_kind = 1 WHERE block_height BETWEEN $1 AND $2 AND segment_kind = 0"
        ),
        &[&first_h_pg, &settled_h_pg],
    )
    .await
    .map_err(|err| postgres_error("promoting transaction_location segment_kind", &err))?;

    txn.execute(
        &format!(
            "INSERT INTO {schema}.chain_event (epoch, event_kind, height, block_hash, previous_hash) VALUES (1, 'segment_seal', $1, $2, $3)"
        ),
        &[
            &settled_h_pg,
            &encode_internal_block_hash(seal.settled_hash).as_slice(),
            &encode_internal_block_hash(seal.settled_prev).as_slice(),
        ],
    )
    .await
    .map_err(|err| postgres_error("inserting segment_seal chain_event", &err))?;

    if let Some(anchor_json) = &seal.post_seal_live_tail_base_anchor_json {
        txn.execute(
            &format!(
                "UPDATE {schema}.schema_meta SET settled_tip_height = $1, live_tail_base_anchor_json = $2 WHERE singleton"
            ),
            &[&settled_h_pg, anchor_json],
        )
        .await
    } else {
        txn.execute(
            &format!("UPDATE {schema}.schema_meta SET settled_tip_height = $1 WHERE singleton"),
            &[&settled_h_pg],
        )
        .await
    }
    .map_err(|err| postgres_error("updating settled_tip_height", &err))?;
    Ok(())
}

/// What a live-tail rollback removed and restored.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct LiveTailRollback {
    /// Canonical blocks removed above the fork.
    pub removed_blocks: u64,
    /// Wallet rows the rollback removed and restored.
    pub wallet: WalletRollback,
}

/// Fences and rolls the live tail back to `fork_height` inside `txn`, the
/// canonical blocks and the wallet together.
///
/// The fork must be at or above the settled tip and below the canonical tip:
/// settled segments are immutable, and a reorg only replaces live blocks.
/// `unspent_created_above` lists the unspent outputs created above the fork.
pub async fn rollback_live_tail_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    fence: WriterFenceHandle,
    fork_height: BlockHeight,
    unspent_created_above: &[(TransparentOutPoint, LiveUtxoEntry)],
) -> Result<LiveTailRollback, BenchError> {
    renew_writer_fence(txn, schema, fence).await?;
    let removed_blocks = rollback_canonical_live_tail(txn, schema, fork_height).await?;
    let wallet = rollback_wallet_live_tail(txn, schema, fork_height, unspent_created_above).await?;
    Ok(LiveTailRollback {
        removed_blocks,
        wallet,
    })
}

async fn rollback_canonical_live_tail(
    txn: &Transaction<'_>,
    schema: &str,
    fork_height: BlockHeight,
) -> Result<u64, BenchError> {
    let meta = txn
        .query_one(
            &format!(
                "SELECT settled_tip_height, canonical_tip_height FROM {schema}.schema_meta WHERE singleton FOR UPDATE"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("reading tips for a live-tail rollback", &err))?;
    let settled_tip = meta
        .get::<_, Option<i64>>(0)
        .map(|height| i64_to_u32(height, "settled_tip_height"))
        .transpose()?;
    let canonical_tip = i64_to_u32(meta.get(1), "canonical_tip_height")?;
    if settled_tip.is_some_and(|settled| fork_height.value() < settled)
        || fork_height.value() >= canonical_tip
    {
        return Err(candidate_error(format!(
            "a live-tail rollback to {} needs a fork at or above the settled tip {settled_tip:?} and below the canonical tip {canonical_tip}",
            fork_height.value()
        )));
    }
    let fork_pg = u32_to_i64(fork_height.value());
    let fork_row = txn
        .query_one(
            &format!(
                "SELECT block_hash, previous_hash FROM {schema}.block_header WHERE height = $1"
            ),
            &[&fork_pg],
        )
        .await
        .map_err(|err| postgres_error("reading the fork block header", &err))?;
    let fork_hash = decode_internal_block_hash(fork_row.get::<_, &[u8]>(0))
        .map_err(|err| candidate_error(format!("invalid fork block hash: {err}")))?;
    let removed = txn
        .execute(
            &format!("DELETE FROM {schema}.canonical_live_tail WHERE height > $1"),
            &[&fork_pg],
        )
        .await
        .map_err(|err| postgres_error("rolling back canonical_live_tail rows", &err))?;
    if removed != u64::from(canonical_tip - fork_height.value()) {
        return Err(candidate_error(format!(
            "rolling back to {} removed {removed} live-tail blocks below tip {canonical_tip}",
            fork_height.value()
        )));
    }
    for (table, height_column) in [
        ("block_header", "height"),
        ("tree_state_checkpoint", "height"),
        ("transaction_location", "block_height"),
        ("subtree_root", "completing_block_height"),
    ] {
        txn.execute(
            &format!("DELETE FROM {schema}.{table} WHERE {height_column} > $1"),
            &[&fork_pg],
        )
        .await
        .map_err(|err| postgres_error("rolling back canonical index rows", &err))?;
    }
    record_rollback_tip(txn, schema, fork_pg, (&fork_hash, fork_row.get(1))).await?;
    Ok(removed)
}

async fn record_rollback_tip(
    txn: &Transaction<'_>,
    schema: &str,
    fork_pg: i64,
    (fork_hash, fork_previous_hash): (&BlockHash, &[u8]),
) -> Result<(), BenchError> {
    let fork_hash_wire = encode_internal_block_hash(*fork_hash);
    txn.execute(
        &format!(
            "INSERT INTO {schema}.chain_event (epoch, event_kind, height, block_hash, previous_hash) VALUES (1, 'reorg_rollback', $1, $2, $3)"
        ),
        &[&fork_pg, &fork_hash_wire.as_slice(), &fork_previous_hash],
    )
    .await
    .map_err(|err| postgres_error("inserting reorg_rollback chain_event", &err))?;
    txn.execute(
        &format!(
            "UPDATE {schema}.schema_meta SET canonical_tip_height = $1, canonical_tip_hash = $2 WHERE singleton"
        ),
        &[&fork_pg, &fork_hash_wire.as_slice()],
    )
    .await
    .map_err(|err| postgres_error("rewinding canonical tip metadata", &err))?;
    Ok(())
}
