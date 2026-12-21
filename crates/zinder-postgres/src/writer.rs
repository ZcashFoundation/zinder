//! Fenced PostgreSQL canonical builder (`PostgresCanonicalBuilder`) and live writer (`PostgresCanonicalWriter`).

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use tokio_postgres::Transaction;
use tokio_postgres::types::Type;
use zinder_canonical_facts::{
    CanonicalBlockFactsDigest, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
    decode_canonical_block_replay,
};
use zinder_core::history::HistoryTree;
use zinder_core::{
    ArtifactSchemaVersion, BlockHash, BlockHeight, BlockId, ChainEpoch, ChainEpochId,
    ChainTipMetadata, Network, NetworkUpgradeActivations, ShieldedProtocol, StandardFee,
    UnixTimestampMillis,
};
use zinder_segment_store::SegmentBlobStore;
use zinder_segments::aligned_segment_end_height;
use zinder_store::schema_admission::AdmittedSchema;
use zinder_store::{
    ArtifactFamily, CanonicalActivationSchedule, CanonicalBuildBlock, CanonicalBuildSubtreeRoot,
    CanonicalEventFence, CanonicalReorgPolicy, CanonicalStoreBuildPlan,
    DEFAULT_SETTLED_SEGMENT_BLOCKS, RawBlobRetention,
};

use crate::canonical_admission;
use crate::connection::{PostgresClientPool, PostgresPoolConfig};
use crate::encoding::{
    EVENT_KIND_COMMITTED, EVENT_KIND_REVERTED, PersistedActivationJournal,
    PersistedChainEventRecord, PersistedCoinbaseOutput, PersistedDisplacedDetail,
    PersistedDisplacedSummary, decode_frontiers_bytes, decode_raw_blob_retention,
    decode_sequence_digest_parts, encode_block_header_bytes, encode_chain_tip_metadata_bytes,
    encode_frontiers_bytes, encode_raw_blob_retention, i64_to_u32, i64_to_u64, protocol_to_i16,
    slice_to_array32, u32_to_i32, u64_to_i64, validate_admitted_sequence_digest_counts,
};
use crate::reader::PostgresWriterUpgradePark;
use crate::reorg_halt::{PostgresWriterReorgHalt, ReorgHaltFence};
use crate::schema::{require_empty_store, validate_schema_name};
use crate::segment_sealer::{
    DEFAULT_MAX_SETTLED_SEGMENT_BYTES, SealBatchParams, SettledSegmentBlock,
};
use crate::writer_mempool::PostgresMempoolWriter;
use crate::writer_sql::{
    LiveTailEncoding, PreparedBlockRows, extract_and_decode_live_tail_rows,
    insert_prepared_block_batches, insert_prepared_block_batches_staging_above,
    insert_settled_segment_bundles, prepare_build_block, seal_live_tail_range,
};
use crate::{PostgresStoreError, verify_required_tables_present_in_txn};

mod construction_seal;
mod light_client_proofs;

use construction_seal::{
    ConstructionLease, ConstructionStageTimers, InFlightSeal, LiveAppendStageTimers,
    LiveBackgroundSealer, LiveSealerConfig, MemorySealJob,
};
use light_client_proofs::{ConstructionHistory, refuse_proof_inputs};

const CURRENT_ARTIFACT_SCHEMA: ArtifactSchemaVersion = ArtifactSchemaVersion::new(1);
const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(30);
const DEFAULT_MAX_UNSEALED_SETTLED_STRIDES: u32 = 2;
const MAX_LIVE_TAIL_PRUNE_BATCH: i64 = 256;
const FAST_LIVE_TAIL_PRUNE: Duration = Duration::from_millis(250);
const FAST_PRUNES_BEFORE_GROWTH: u8 = 8;
const LIVE_APPEND_PRUNE_BUDGET: Duration = Duration::from_secs(5);
const MAX_PRUNE_STATEMENT_TIME: Duration = Duration::from_secs(2);
const PRUNE_FINISH_MARGIN: Duration = Duration::from_millis(250);
const MIN_PRUNE_RETRY_TIME: Duration = Duration::from_millis(100);
const DELETE_SEALED_LIVE_TAIL: &str = "pruning sealed live_tail_block";
// Outlasts an abandoned prune DELETE, which holds the fence row until its
// server-side statement timeout ends.
const WRITER_LEASE_RELEASE_TIMEOUT: Duration =
    MAX_PRUNE_STATEMENT_TIME.saturating_add(Duration::from_secs(1));
const CONSTRUCTION_RESET_TABLES: [&str; 15] = [
    "chain_epoch",
    "settled_segment_catalog",
    "settled_raw_block_segment_catalog",
    "block_header",
    "light_client_proof",
    "live_tail_block",
    "transaction_location",
    "subtree_root",
    "tree_state_checkpoint",
    "chain_event",
    "displaced_block",
    "displaced_root",
    "tree_state_verification",
    "block_spent_output",
    "block_spent_output_script",
];
const CONSTRUCTION_RESET_TIMEOUT: Duration = Duration::from_secs(120);

/// Configuration for `PostgresCanonicalBuilder` and `PostgresCanonicalWriter`.
#[derive(Clone, Debug)]
pub struct PostgresWriterConfig {
    /// Pool and TLS configuration pointing to the primary/pooler write endpoint.
    pub pool: PostgresPoolConfig,
    /// Shared immutable blob store (`S3`/`R2` or `Fs`) receiving settled `.zseg` blobs.
    pub blob_store: std::sync::Arc<dyn SegmentBlobStore>,
    /// Writer slot stored in `canonical_writer_fence`.
    owner_id: String,
    instance: Arc<tokio::sync::Mutex<WriterInstance>>,
    /// Lease duration renewed with `clock_timestamp()` on every transaction.
    pub lease_ttl: Duration,
    /// Target number of blocks per settled segment bundle.
    pub segment_blocks: u32,
    /// Maximum byte size per `.zseg` blob before splitting.
    pub max_segment_bytes: u64,
    /// Optional ceiling on unsealed settled blocks before live appends apply backpressure.
    max_unsealed_settled_blocks: Option<u32>,
    /// Construction schedule of a store that keeps light-client proofs.
    light_client_proofs: Option<NetworkUpgradeActivations>,
}

impl PostgresWriterConfig {
    /// Starts a writer instance for the slot named by `owner_id`.
    ///
    /// A new instance can reclaim the slot immediately. Clones reconnect only
    /// while the same instance still owns the slot, even after lease expiry.
    #[must_use]
    pub fn new(
        pool: PostgresPoolConfig,
        blob_store: std::sync::Arc<dyn SegmentBlobStore>,
        owner_id: impl Into<String>,
    ) -> Self {
        Self {
            pool,
            blob_store,
            owner_id: owner_id.into(),
            instance: Arc::default(),
            lease_ttl: DEFAULT_LEASE_TTL,
            segment_blocks: DEFAULT_SETTLED_SEGMENT_BLOCKS,
            max_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
            max_unsealed_settled_blocks: None,
            light_client_proofs: None,
        }
    }

    /// Sets the maximum number of settled blocks that may remain unsealed in
    /// `live_tail_block` before [`PostgresCanonicalWriter::commit_live_append`]
    /// refuses further appends with backpressure.
    #[must_use]
    pub const fn with_max_unsealed_settled_blocks(mut self, max_blocks: u32) -> Self {
        self.max_unsealed_settled_blocks = Some(max_blocks);
        self
    }

    fn effective_max_unsealed_settled_blocks(&self) -> u32 {
        let stride = self.segment_blocks.max(1);
        self.max_unsealed_settled_blocks
            .unwrap_or_else(|| stride.saturating_mul(DEFAULT_MAX_UNSEALED_SETTLED_STRIDES))
            .max(1)
    }

    /// Keeps consensus headers and ZIP 221 history proofs, built under `activations`.
    ///
    /// Construction requires a build plan that selects light-client proofs
    /// under the same schedule. A ready store opens only with the selection it
    /// was built with.
    #[must_use]
    pub fn with_light_client_proofs(mut self, activations: &NetworkUpgradeActivations) -> Self {
        self.light_client_proofs = Some(activations.clone());
        self
    }

    /// Opens the pool, admits the store for the writer, and claims the
    /// writer fence.
    ///
    /// The claim commits only while the same assessment, repeated under the
    /// fence, still opens the writer on that admission and every required
    /// table exists.
    async fn acquire(
        &self,
        network: Network,
        purpose: WriterPurpose,
    ) -> Result<(PostgresClientPool, u64), PostgresStoreError> {
        let pool = PostgresClientPool::new_async(self.pool.clone()).await?;
        let admitted = canonical_admission::admit_writer(&pool, network).await?;
        let term = acquire_writer_fence(
            &pool,
            &self.owner_id,
            self.lease_ttl,
            Arc::clone(&self.instance),
            (purpose, network, admitted),
        )
        .await?;
        Ok((pool, term))
    }
}

/// What a writer opens the store for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriterPurpose {
    /// Builds the baseline in a schema initialized by `zinder migrate apply`.
    Construct,
    /// Follows a READY store.
    Follow,
}

struct LeaseHeartbeatGuard {
    stop_tx: tokio::sync::watch::Sender<bool>,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for LeaseHeartbeatGuard {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
        self.handle.abort();
    }
}

/// Time between the background renewals of a lease that lasts `lease_ttl`.
pub(crate) fn lease_renewal_interval(lease_ttl: Duration) -> Duration {
    (lease_ttl / 3).max(Duration::from_millis(250))
}

fn spawn_lease_heartbeat(
    pool: PostgresClientPool,
    owner_id: String,
    lease_term: u64,
    lease_ttl: Duration,
) -> LeaseHeartbeatGuard {
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let interval = lease_renewal_interval(lease_ttl);
    let handle = tokio::spawn(async move {
        let schema = pool.schema_name().to_owned();
        loop {
            tokio::select! {
                _ = stop_rx.changed() => return,
                () = tokio::time::sleep(interval) => {}
            }
            let renew_res =
                renew_fence_once(&pool, &schema, &owner_id, lease_term, lease_ttl).await;
            if let Err(err) = renew_res {
                tracing::warn!(
                    target: "zinder::postgres",
                    event = "writer_lease_heartbeat_failed",
                    lease_term,
                    %err,
                    "background writer lease renewal stopped"
                );
                if matches!(err, PostgresStoreError::WriterFenceLost { .. }) {
                    return;
                }
            }
        }
    });
    LeaseHeartbeatGuard { stop_tx, handle }
}

async fn renew_fence_once(
    pool: &PostgresClientPool,
    schema: &str,
    owner_id: &str,
    lease_term: u64,
    lease_ttl: Duration,
) -> Result<(), PostgresStoreError> {
    let schema = schema.to_owned();
    let owner_id = owner_id.to_owned();
    pool.with_write_transaction("renewing canonical_writer_fence lease", move |txn| {
        Box::pin(async move {
            verify_and_renew_fence_txn(&txn, &schema, &owner_id, lease_term, lease_ttl).await?;
            Ok((txn, ()))
        })
    })
    .await
}

async fn read_tree_state_checkpoint(
    pool: &PostgresClientPool,
    height: BlockHeight,
) -> Result<Option<zinder_core::CommitmentTreeCheckpoint>, PostgresStoreError> {
    let schema = pool.schema_name();
    let h_i64 = i64::from(height.value());
    let sql = format!(
        "SELECT height, block_hash, block_time, frontiers_bytes \
             FROM {schema}.tree_state_checkpoint \
             WHERE height <= $1 ORDER BY height DESC LIMIT 1"
    );
    let Some(row) = pool
        .query_typed_opt(
            "reading writer tree_state_checkpoint at or before height",
            &sql,
            &[(&h_i64, Type::INT8)],
        )
        .await?
    else {
        return Ok(None);
    };
    let cp_height = BlockHeight::new(i64_to_u32(row.get(0), ArtifactFamily::TreeState, "height")?);
    let hash_bytes = slice_to_array32(row.get(1), ArtifactFamily::TreeState, "block_hash")?;
    let time_secs = i64_to_u32(row.get(2), ArtifactFamily::TreeState, "block_time")?;
    let frontiers = decode_frontiers_bytes(row.get(3), ArtifactFamily::TreeState)?;
    Ok(Some(zinder_core::CommitmentTreeCheckpoint::new(
        BlockId::new(cp_height, BlockHash::from_bytes(hash_bytes)),
        time_secs,
        frontiers,
    )))
}

/// Cold construction builder loading initial history into PostgreSQL + R2/S3/FS segments.
pub struct PostgresCanonicalBuilder {
    pool: PostgresClientPool,
    blob_store: std::sync::Arc<dyn SegmentBlobStore>,
    owner_id: String,
    lease_ttl: Duration,
    lease_term: u64,
    heartbeat: Option<LeaseHeartbeatGuard>,
    segment_blocks: u32,
    max_segment_bytes: u64,
    max_unsealed_settled_blocks: u32,
    build_plan: CanonicalStoreBuildPlan,
    reorg_policy: CanonicalReorgPolicy,
    cursor_auth_key: [u8; 32],
    next_unsealed_height: BlockHeight,
    sealed_tip_height: BlockHeight,
    sequence_digest: CanonicalBlockFactsSequenceDigest,
    visible_sequence_digest: CanonicalBlockFactsSequenceDigest,
    last_loaded_tip: Option<(BlockHeight, BlockHash, ChainTipMetadata, Vec<u8>)>,
    ancestors: Vec<(u32, [u8; 32])>,
    // Blocks at or below this height are sealed from memory and never staged in
    // `live_tail_block`. Every valid settled tip lies at or above it, so the sealed chunks match
    // the ones `finish_baseline` would seal from staged rows.
    memory_seal_limit: Option<BlockHeight>,
    pending_seal: Vec<SettledSegmentBlock>,
    // At most one memory seal runs beside the next batch inserts. `next_unsealed_height` already
    // counts its blocks; `sequence_digest` and `sealed_tip_height` advance when it is joined,
    // because its digest is the next seal's preceding digest.
    in_flight_seal: Option<InFlightSeal>,
    seal_failed: bool,
    stage_timers: ConstructionStageTimers,
    /// History rows of a build that keeps light-client proofs.
    light_client_history: Option<ConstructionHistory>,
}

/// Lets a construction transaction commit before its WAL reaches disk.
///
/// A store under construction is not ready, and a writer that finds it not ready rebuilds it
/// from empty tables, so a crash can only lose work a restart redoes. The synchronous ready
/// commit in `finish_baseline` flushes every earlier construction commit before READY.
async fn defer_construction_commit_flush(txn: &Transaction<'_>) -> Result<(), PostgresStoreError> {
    txn.batch_execute("SET LOCAL synchronous_commit = off")
        .await
        .map_err(|err| PostgresStoreError::sql("deferring construction commit flush", &err))
}

/// End height of the last `aligned_segment_end_height` stride at or below `settled_floor`.
fn aligned_seal_end_for(
    seal_start: BlockHeight,
    settled_floor: BlockHeight,
    segment_blocks: u32,
) -> Option<BlockHeight> {
    let stride = segment_blocks.max(1);
    if settled_floor < seal_start {
        return None;
    }
    let first_end = aligned_segment_end_height(seal_start, stride).ok()?;
    if first_end > settled_floor {
        return None;
    }
    let extra_strides = (settled_floor.value() - first_end.value()) / stride;
    let seal_end = first_end
        .value()
        .checked_add(extra_strides.checked_mul(stride)?)?;
    Some(BlockHeight::new(seal_end))
}

/// End height of the last aligned segment stride that lies at or below `build_tip - reorg_window`.
fn memory_seal_limit_for(
    first_height: BlockHeight,
    build_tip: BlockHeight,
    reorg_window_blocks: u32,
    segment_blocks: u32,
) -> Option<BlockHeight> {
    let settled_floor = BlockHeight::new(build_tip.value().checked_sub(reorg_window_blocks)?);
    aligned_seal_end_for(first_height, settled_floor, segment_blocks)
}

/// Admits the writer's light-client proof selection against the build plan.
///
/// The plan records the selection and the schedule's fingerprint, so a writer
/// must select proofs exactly when the plan does, under the plan's schedule.
fn construction_history(
    proof_schedule: Option<NetworkUpgradeActivations>,
    plan: &CanonicalStoreBuildPlan,
) -> Result<Option<ConstructionHistory>, PostgresStoreError> {
    match (proof_schedule, plan.light_client_proofs()) {
        (None, false) => Ok(None),
        (Some(activations), true) => {
            let planned = plan.network_upgrade_activations_fingerprint();
            if activations.fingerprint(planned.version()) != planned {
                return Err(PostgresStoreError::InvalidRequest {
                    reason: "the light-client proof schedule differs from the build plan's activation schedule".to_owned(),
                });
            }
            Ok(Some(ConstructionHistory {
                activations,
                tree: HistoryTree::default(),
                through: plan.history_predecessor().block_id.height,
            }))
        }
        (configured, planned) => Err(PostgresStoreError::InvalidRequest {
            reason: format!(
                "writer light-client proofs ({}) disagree with the build plan ({planned})",
                configured.is_some()
            ),
        }),
    }
}

impl PostgresCanonicalBuilder {
    /// Initializes schema and acquires an exclusive writer fence for cold baseline construction.
    ///
    /// The writer's light-client proof selection must match the build plan's,
    /// which this checks before connecting.
    pub async fn begin_construction(
        config: PostgresWriterConfig,
        build_plan: CanonicalStoreBuildPlan,
        cursor_auth_key: [u8; 32],
    ) -> Result<Self, PostgresStoreError> {
        let light_client_history =
            construction_history(config.light_client_proofs.clone(), &build_plan)?;
        let (pool, lease_term) = config
            .acquire(build_plan.network(), WriterPurpose::Construct)
            .await?;
        let reset = reset_for_fresh_construction(
            &pool,
            &FreshConstructionInit {
                owner_id: &config.owner_id,
                lease_term,
                lease_ttl: config.lease_ttl,
                plan: &build_plan,
                segment_blocks: config.segment_blocks,
                cursor_auth_key,
            },
        )
        .await;
        if let Err(error) = reset {
            if let Err(release_error) =
                release_writer_fence(&pool, &config.owner_id, lease_term).await
            {
                tracing::warn!(%release_error, "could not release PostgreSQL writer lease after reset failure");
            }
            return Err(error);
        }
        let heartbeat = Some(spawn_lease_heartbeat(
            pool.clone(),
            config.owner_id.clone(),
            lease_term,
            config.lease_ttl,
        ));

        let first_h = build_plan.history_bounds().first_available_height();
        let sealed_tip_height = build_plan.history_predecessor().block_id.height;
        let memory_seal_limit = memory_seal_limit_for(
            first_h,
            build_plan.build_tip().height,
            build_plan.reorg_policy().reorg_window_blocks(),
            config.segment_blocks.max(1),
        );
        let initial_seq = CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::V1,
        )
        .finish();
        let max_unsealed_settled_blocks = config.effective_max_unsealed_settled_blocks();
        Ok(Self {
            pool,
            blob_store: config.blob_store,
            owner_id: config.owner_id,
            lease_ttl: config.lease_ttl,
            lease_term,
            heartbeat,
            segment_blocks: config.segment_blocks.max(1),
            max_segment_bytes: config.max_segment_bytes.max(1024),
            max_unsealed_settled_blocks,
            reorg_policy: build_plan.reorg_policy(),
            build_plan,
            cursor_auth_key,
            next_unsealed_height: first_h,
            sealed_tip_height,
            sequence_digest: initial_seq,
            visible_sequence_digest: initial_seq,
            last_loaded_tip: None,
            ancestors: Vec::new(),
            memory_seal_limit,
            pending_seal: Vec::new(),
            in_flight_seal: None,
            seal_failed: false,
            stage_timers: ConstructionStageTimers::register(),
            light_client_history,
        })
    }

    /// Stops construction and releases its writer lease.
    pub async fn release_lease(mut self) -> Result<(), PostgresStoreError> {
        drop(self.heartbeat.take());
        if let Some(seal) = self.in_flight_seal.take() {
            seal.abort().await;
        }
        release_writer_fence(&self.pool, &self.owner_id, self.lease_term).await
    }

    /// Validates, inserts, and opportunistically seals a contiguous chunk of historical blocks.
    ///
    /// A settled chunk sealed from memory is encoded, uploaded, and recorded in the segment
    /// catalog while later batches load. A failed seal is returned by a later call to this
    /// method, or by [`Self::finish_baseline`] at the latest, and the builder then refuses
    /// further batches and publication.
    pub async fn bulk_load_blocks(
        &mut self,
        blocks: Vec<CanonicalBuildBlock>,
        subtree_roots: Vec<CanonicalBuildSubtreeRoot>,
    ) -> Result<(), PostgresStoreError> {
        let started_at = Instant::now();
        let loaded = self.load_block_batch(blocks, subtree_roots).await;
        self.stage_timers.bulk_load.record(started_at.elapsed());
        loaded
    }

    async fn load_block_batch(
        &mut self,
        blocks: Vec<CanonicalBuildBlock>,
        subtree_roots: Vec<CanonicalBuildSubtreeRoot>,
    ) -> Result<(), PostgresStoreError> {
        self.ensure_no_failed_seal()?;
        if self
            .in_flight_seal
            .as_ref()
            .is_some_and(InFlightSeal::is_finished)
        {
            self.join_in_flight_seal().await?;
        }

        let started_at = Instant::now();
        let mut staged_history = if let Some(history) = &self.light_client_history {
            history.stage(self.build_plan.raw_blob_retention(), &blocks)?
        } else {
            refuse_proof_inputs(&blocks)?;
            None
        };
        let mut prepared = self.prepare_block_batch(&blocks)?;
        if let Some(staged) = staged_history.as_mut() {
            staged.attach(&mut prepared)?;
        }
        self.stage_timers.prepare.record(started_at.elapsed());

        let started_at = Instant::now();
        let prepared = self.insert_block_batch(prepared, subtree_roots).await?;
        self.stage_timers.batch_insert.record(started_at.elapsed());
        self.visible_sequence_digest = fold_sequence_digests(
            self.visible_sequence_digest,
            prepared.iter().map(|row| row.settled_block.block_digest),
        )?;
        if let (Some(history), Some(staged)) = (self.light_client_history.as_mut(), staged_history)
        {
            history.commit(staged);
        }

        if let Some(limit) = self.memory_seal_limit {
            self.pending_seal.extend(
                prepared
                    .into_iter()
                    .filter(|row| row.height <= limit)
                    .map(|row| row.settled_block),
            );
            return self.seal_pending_memory_chunks().await;
        }
        self.eagerly_seal_settled_chunks().await
    }

    fn prepare_block_batch(
        &mut self,
        blocks: &[CanonicalBuildBlock],
    ) -> Result<Vec<PreparedBlockRows>, PostgresStoreError> {
        let raw_ret = self.build_plan.raw_blob_retention();
        let mut prepared = Vec::with_capacity(blocks.len());
        let mut prev_h_opt = self.last_loaded_tip.as_ref().map(|t| (t.0, t.1));
        for blk in blocks {
            let live_tail_encoding = if self
                .memory_seal_limit
                .is_some_and(|limit| blk.facts.block_header.height <= limit)
            {
                LiveTailEncoding::Skip
            } else {
                LiveTailEncoding::Encode
            };
            let row = prepare_build_block(blk, raw_ret, live_tail_encoding)?;
            validate_block_linkage(&self.build_plan, prev_h_opt, &row)?;
            prev_h_opt = Some((row.height, row.block_hash));
            prepared.push(row);
        }

        if let Some(last_row) = prepared.last() {
            let last_blk = blocks
                .last()
                .ok_or_else(|| PostgresStoreError::InvalidRequest {
                    reason: "empty prepared batch".to_owned(),
                })?;
            let frontiers_bytes = encode_frontiers_bytes(
                &last_blk
                    .tree_state_checkpoint
                    .as_ref()
                    .map_or_else(Default::default, |cp| cp.frontiers.clone()),
            );
            for p in &prepared {
                if p.height.value().is_multiple_of(32)
                    || p.height == self.build_plan.build_tip().height
                {
                    self.ancestors
                        .push((p.height.value(), p.block_hash.as_bytes()));
                }
            }
            self.last_loaded_tip = Some((
                last_row.height,
                last_row.block_hash,
                last_blk.tip_metadata,
                frontiers_bytes,
            ));
        }
        Ok(prepared)
    }

    async fn insert_block_batch(
        &self,
        prepared: Vec<PreparedBlockRows>,
        subtree_roots: Vec<CanonicalBuildSubtreeRoot>,
    ) -> Result<Vec<PreparedBlockRows>, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let lease = self.construction_lease();
        let memory_seal_limit = self.memory_seal_limit;
        self.pool
            .with_write_transaction("loading construction block batch", move |txn| {
                Box::pin(async move {
                    defer_construction_commit_flush(&txn).await?;
                    verify_and_renew_fence_txn(
                        &txn,
                        &schema,
                        &lease.owner_id,
                        lease.term,
                        lease.ttl,
                    )
                    .await?;
                    insert_prepared_block_batches_staging_above(
                        &txn,
                        &schema,
                        &prepared,
                        &subtree_roots,
                        memory_seal_limit,
                    )
                    .await?;
                    Ok((txn, prepared))
                })
            })
            .await
    }

    fn construction_lease(&self) -> ConstructionLease {
        ConstructionLease {
            owner_id: self.owner_id.clone(),
            term: self.lease_term,
            ttl: self.lease_ttl,
        }
    }

    fn ensure_no_failed_seal(&self) -> Result<(), PostgresStoreError> {
        if self.seal_failed {
            return Err(PostgresStoreError::InvalidRequest {
                reason: "an earlier settled segment seal failed; construction must restart"
                    .to_owned(),
            });
        }
        Ok(())
    }

    /// Waits for the running memory seal and advances to the catalog position it committed.
    async fn join_in_flight_seal(&mut self) -> Result<(), PostgresStoreError> {
        let Some(in_flight) = self.in_flight_seal.take() else {
            return Ok(());
        };
        // Cancelling this future drops and aborts the seal, so the builder counts as failed
        // until the seal completes; a later seal must never build past a missing chunk.
        self.seal_failed = true;
        let started_at = Instant::now();
        let joined = in_flight.join().await;
        self.stage_timers.seal_wait.record(started_at.elapsed());
        let outcome = joined?;
        self.sequence_digest = outcome.next_digest;
        self.sealed_tip_height = outcome.end_height;
        self.seal_failed = false;
        Ok(())
    }

    async fn seal_pending_memory_chunks(&mut self) -> Result<(), PostgresStoreError> {
        let stride = self.segment_blocks.max(1);
        loop {
            let stride_end = aligned_segment_end_height(self.next_unsealed_height, stride)
                .map_err(|err| PostgresStoreError::SegmentCodec {
                    reason: format!("computing aligned memory seal boundary: {err}"),
                })?;
            let needed = usize::try_from(
                stride_end
                    .value()
                    .saturating_sub(self.next_unsealed_height.value())
                    .saturating_add(1),
            )
            .unwrap_or(usize::MAX);
            if self.pending_seal.len() < needed {
                break;
            }
            self.join_in_flight_seal().await?;
            let blocks: Vec<SettledSegmentBlock> = self.pending_seal.drain(..needed).collect();
            let first = blocks
                .first()
                .map(|block| block.facts.block_header.height)
                .ok_or_else(|| PostgresStoreError::InvalidRequest {
                    reason: "empty memory seal chunk".to_owned(),
                })?;
            if first != self.next_unsealed_height {
                return Err(PostgresStoreError::InvalidRequest {
                    reason: format!(
                        "memory seal chunk starts at {} but next unsealed height is {}",
                        first.value(),
                        self.next_unsealed_height.value()
                    ),
                });
            }
            let end_height = blocks
                .last()
                .map_or(first, |block| block.facts.block_header.height);
            let params = SealBatchParams {
                network: self.build_plan.network(),
                raw_blob_retention: self.build_plan.raw_blob_retention(),
                segment_blocks: self.segment_blocks,
                max_segment_bytes: self.max_segment_bytes,
                preceding_sequence_digest: self.sequence_digest,
            };
            let job = MemorySealJob {
                pool: self.pool.clone(),
                blob_store: std::sync::Arc::clone(&self.blob_store),
                lease: self.construction_lease(),
                params,
                blocks,
                end_height,
                timers: self.stage_timers.clone(),
            };
            self.in_flight_seal = Some(job.spawn());
            if let Some(next) = end_height.next() {
                self.next_unsealed_height = next;
            }
        }
        Ok(())
    }

    async fn eagerly_seal_settled_chunks(&mut self) -> Result<(), PostgresStoreError> {
        let Some((tip_h, _, _, _)) = &self.last_loaded_tip else {
            return Ok(());
        };
        let keep_tail = self
            .reorg_policy
            .reorg_window_blocks()
            .saturating_add(self.segment_blocks);
        let safe_seal_limit = BlockHeight::new(tip_h.value().saturating_sub(keep_tail));
        let Some(seal_end) = aligned_seal_end_for(
            self.next_unsealed_height,
            safe_seal_limit,
            self.segment_blocks,
        ) else {
            return Ok(());
        };
        self.seal_up_to_height(seal_end).await
    }

    async fn seal_up_to_height(
        &mut self,
        end_height: BlockHeight,
    ) -> Result<(), PostgresStoreError> {
        if end_height < self.next_unsealed_height {
            return Ok(());
        }
        let params = SealBatchParams {
            network: self.build_plan.network(),
            raw_blob_retention: self.build_plan.raw_blob_retention(),
            segment_blocks: self.segment_blocks,
            max_segment_bytes: self.max_segment_bytes,
            preceding_sequence_digest: self.sequence_digest,
        };
        let (bundles, next_digest) = seal_live_tail_range(
            &self.pool,
            &self.blob_store,
            params,
            self.next_unsealed_height,
            end_height,
        )
        .await?;

        let schema = self.pool.schema_name().to_owned();
        let owner_id = self.owner_id.clone();
        let term = self.lease_term;
        let ttl = self.lease_ttl;
        self.pool
            .with_write_transaction("committing sealed baseline segments", move |txn| {
                Box::pin(async move {
                    verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl).await?;
                    insert_settled_segment_bundles(&txn, &schema, &bundles).await?;
                    Ok((txn, ()))
                })
            })
            .await?;

        self.sequence_digest = next_digest;
        self.sealed_tip_height = end_height;
        if let Some(next) = end_height.next() {
            self.next_unsealed_height = next;
        }
        let mut prune = LiveTailPrune::default();
        while prune
            .step(
                &self.pool,
                (&self.owner_id, self.lease_term),
                Some(i64::from(end_height.value()) + 1),
                1,
            )
            .await
        {}
        Ok(())
    }

    /// Confirms that the persisted fixed-tip checkpoint matches the source observation.
    pub async fn confirm_source_tip_checkpoint(
        &self,
        source: &zinder_core::CommitmentTreeCheckpoint,
    ) -> Result<(), PostgresStoreError> {
        let tip = self.build_plan.build_tip();
        let matches_loaded_tip =
            self.last_loaded_tip
                .as_ref()
                .is_some_and(|(height, hash, metadata, _)| {
                    BlockId::new(*height, *hash) == tip && *metadata == source.tip_metadata()
                });
        if source.block_id != tip || !matches_loaded_tip {
            return Err(PostgresStoreError::InvalidRequest {
                reason: "source checkpoint identity or tree positions differ from the fixed canonical tip".to_owned(),
            });
        }
        let persisted = read_tree_state_checkpoint(&self.pool, tip.height).await?;
        if persisted.as_ref() != Some(source) {
            return Err(PostgresStoreError::InvalidRequest {
                reason: "persisted fixed-tip checkpoint differs from the source-authenticated checkpoint".to_owned(),
            });
        }
        Ok(())
    }

    /// Requires the baseline's settled tip to be a loaded block within the
    /// reorg window below `visible_tip`.
    async fn validate_baseline_settled_tip(
        &self,
        visible_tip: BlockId,
        settled_tip: BlockId,
    ) -> Result<(), PostgresStoreError> {
        validate_settled_tip_bounds(
            visible_tip.height,
            settled_tip,
            self.build_plan.history_bounds().first_available_height(),
            self.reorg_policy,
        )?;
        require_canonical_settled_hash(
            settled_tip,
            read_block_hash_at_height(&self.pool, settled_tip.height).await?,
        )
    }

    /// Joins the running memory seal, then seals the staged blocks through `settled_tip`.
    async fn seal_through_settled_tip(
        &mut self,
        settled_tip: BlockHeight,
    ) -> Result<(), PostgresStoreError> {
        self.ensure_no_failed_seal()?;
        self.join_in_flight_seal().await?;
        if settled_tip >= self.next_unsealed_height {
            let started_at = Instant::now();
            self.seal_up_to_height(settled_tip).await?;
            self.stage_timers.tail_seal.record(started_at.elapsed());
        }
        Ok(())
    }

    /// Seals the baseline through `settled_tip`, records epoch 1, and transitions the store to READY.
    pub async fn finish_baseline(
        self,
        settled_tip: BlockId,
        created_at: UnixTimestampMillis,
        activations: &NetworkUpgradeActivations,
    ) -> Result<(PostgresCanonicalWriter, CanonicalEventFence), PostgresStoreError> {
        let pool = self.pool.clone();
        let owner_id = self.owner_id.clone();
        let term = self.lease_term;
        let outcome = self
            .finish_baseline_inner(settled_tip, created_at, activations)
            .await;
        release_after_error(&pool, &owner_id, term, outcome).await
    }

    async fn finish_baseline_inner(
        mut self,
        settled_tip: BlockId,
        created_at: UnixTimestampMillis,
        activations: &NetworkUpgradeActivations,
    ) -> Result<(PostgresCanonicalWriter, CanonicalEventFence), PostgresStoreError> {
        self.ensure_no_failed_seal()?;
        let (tip_h, tip_hash, tip_meta, tip_frontiers) =
            self.last_loaded_tip
                .clone()
                .ok_or_else(|| PostgresStoreError::InvalidRequest {
                    reason: "cannot finish baseline before loading blocks".to_owned(),
                })?;
        let visible_tip = BlockId::new(tip_h, tip_hash);
        if visible_tip != self.build_plan.build_tip() {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "loaded tip {} does not match build plan tip {}",
                    visible_tip.height.value(),
                    self.build_plan.build_tip().height.value()
                ),
            });
        }
        self.require_history_coverage(visible_tip.height, activations)?;
        self.validate_baseline_settled_tip(visible_tip, settled_tip)
            .await?;
        self.seal_through_settled_tip(settled_tip.height).await?;

        let (visible_epoch, journal, schedule, schedule_json) = self.prepare_baseline_epoch(
            (visible_tip, settled_tip),
            created_at,
            tip_meta,
            activations,
        )?;
        let event_payload =
            self.encode_baseline_event(visible_tip, settled_tip, created_at, tip_meta)?;

        let _heartbeat = self.heartbeat.take();
        commit_baseline_ready_txn(
            &self.pool,
            &self.owner_id,
            self.lease_term,
            self.lease_ttl,
            BaselineReadyCommit {
                visible_epoch,
                tip_frontiers_bytes: tip_frontiers.clone(),
                sequence_digest: self.sequence_digest,
                visible_sequence_digest: self.visible_sequence_digest,
                schedule_json,
                event_payload,
            },
        )
        .await?;

        let fence = CanonicalEventFence::new(
            crate::schema::CANONICAL_SCHEMA_FORMAT_VERSION_U16,
            visible_epoch.id,
            1,
            visible_tip,
            self.visible_sequence_digest,
        );
        let writer = self.into_ready_writer(visible_epoch, &tip_frontiers, journal, schedule)?;
        Ok((writer, fence))
    }

    fn into_ready_writer(
        self,
        visible_epoch: ChainEpoch,
        tip_frontiers: &[u8],
        journal: PersistedActivationJournal,
        schedule: CanonicalActivationSchedule,
    ) -> Result<PostgresCanonicalWriter, PostgresStoreError> {
        let visible_tip_frontiers =
            decode_frontiers_bytes(tip_frontiers, ArtifactFamily::TreeState)?;
        let live_timers = LiveAppendStageTimers::register();
        let sealer = LiveBackgroundSealer::spawn(LiveSealerConfig {
            pool: self.pool.clone(),
            blob_store: Arc::clone(&self.blob_store),
            owner_id: self.owner_id.clone(),
            lease_term: self.lease_term,
            lease_ttl: self.lease_ttl,
            network: self.build_plan.network(),
            raw_blob_retention: self.build_plan.raw_blob_retention(),
            segment_blocks: self.segment_blocks,
            max_segment_bytes: self.max_segment_bytes,
            initial_sealed_tip: self.sealed_tip_height,
            initial_sequence_digest: self.sequence_digest,
            initial_settled_tip: visible_epoch.settled_tip_height,
            timers: live_timers.clone(),
        });
        Ok(PostgresCanonicalWriter {
            pool: self.pool,
            owner_id: self.owner_id,
            lease_ttl: self.lease_ttl,
            lease_term: self.lease_term,
            max_unsealed_settled_blocks: self.max_unsealed_settled_blocks,
            network: self.build_plan.network(),
            raw_blob_retention: self.build_plan.raw_blob_retention(),
            reorg_policy: self.reorg_policy,
            history_bounds: self.build_plan.history_bounds(),
            journal,
            schedule,
            cursor_auth_key: self.cursor_auth_key,
            visible_epoch,
            visible_tip_frontiers,
            sealer,
            live_timers,
            visible_sequence_digest: self.visible_sequence_digest,
            visible_event_sequence: 1,
            oldest_retained_event_sequence: 1,
            light_client_proofs: self.light_client_history.is_some(),
            history_tree: self.light_client_history.map(|history| history.tree),
        })
    }

    /// Requires stored history rows for every loaded block under the published schedule.
    ///
    /// Each committed batch stored one row per block and continued the previous
    /// batch, so rows through the tip mean contiguous coverage without a scan.
    fn require_history_coverage(
        &self,
        tip: BlockHeight,
        activations: &NetworkUpgradeActivations,
    ) -> Result<(), PostgresStoreError> {
        let Some(history) = &self.light_client_history else {
            return Ok(());
        };
        if history.through != tip {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "light-client history rows end at height {}, below the loaded tip {}",
                    history.through.value(),
                    tip.value()
                ),
            });
        }
        if !activations.preserves_through(&history.activations, tip) {
            return Err(PostgresStoreError::InvalidRequest {
                reason: "the published activation schedule changes upgrades the light-client history was built under".to_owned(),
            });
        }
        Ok(())
    }

    fn prepare_baseline_epoch(
        &self,
        tips: (BlockId, BlockId),
        created_at: UnixTimestampMillis,
        tip_meta: ChainTipMetadata,
        activations: &NetworkUpgradeActivations,
    ) -> Result<BaselineEpochSetup, PostgresStoreError> {
        let (visible_tip, settled_tip) = tips;
        let journal = PersistedActivationJournal::from_activations(
            self.build_plan.network_upgrade_activations_fingerprint(),
            visible_tip,
            activations,
        );
        let schedule = journal
            .to_schedule(self.build_plan.network())?
            .ok_or_else(|| PostgresStoreError::admission("missing initial schedule revision"))?;
        let schedule_json = serde_json::to_string(&journal)
            .map_err(|err| PostgresStoreError::config(format!("schedule json: {err}")))?;

        let visible_epoch = ChainEpoch {
            id: ChainEpochId::new(1),
            network: self.build_plan.network(),
            visible_tip_height: visible_tip.height,
            visible_tip_hash: visible_tip.hash,
            settled_tip_height: settled_tip.height,
            settled_tip_hash: settled_tip.hash,
            artifact_schema_version: CURRENT_ARTIFACT_SCHEMA,
            tip_metadata: tip_meta,
            created_at,
        };
        Ok((visible_epoch, journal, schedule, schedule_json))
    }

    fn encode_baseline_event(
        &self,
        visible_tip: BlockId,
        settled_tip: BlockId,
        created_at: UnixTimestampMillis,
        tip_meta: ChainTipMetadata,
    ) -> Result<Vec<u8>, PostgresStoreError> {
        let mut locator = vec![(visible_tip.height.value(), visible_tip.hash.as_bytes())];
        for &(h, hash) in self.ancestors.iter().rev().take(16) {
            if h < visible_tip.height.value() {
                locator.push((h, hash));
            }
        }
        PersistedChainEventRecord {
            event_kind: EVENT_KIND_COMMITTED,
            visible_epoch_id: 1,
            visible_tip_height: visible_tip.height.value(),
            visible_tip_hash: visible_tip.hash.as_bytes(),
            settled_tip_height: settled_tip.height.value(),
            settled_tip_hash: settled_tip.hash.as_bytes(),
            created_at_ms: created_at.value(),
            sapling_tree_size: tip_meta.sapling_commitment_tree_size,
            orchard_tree_size: tip_meta.orchard_commitment_tree_size,
            ironwood_tree_size: tip_meta.ironwood_commitment_tree_size,
            range_start: self
                .build_plan
                .history_bounds()
                .first_available_height()
                .value(),
            range_end: visible_tip.height.value(),
            locator_entries: locator,
            reverted_epoch_id: None,
            reverted_tip_height: None,
            reverted_tip_hash: None,
            reverted_settled_height: None,
            reverted_settled_hash: None,
            reverted_created_at_ms: None,
            reverted_sapling_size: None,
            reverted_orchard_size: None,
            reverted_ironwood_size: None,
            reverted_range_end: None,
        }
        .encode_json()
    }
}

/// Parameters for committing one contiguous live append onto [`PostgresCanonicalWriter`].
#[derive(Debug)]
pub struct LiveAppendCommit {
    /// Block artifacts and checkpoint frontiers for the appended block.
    pub block: CanonicalBuildBlock,
    /// Subtree roots completed within the appended block.
    pub subtree_roots: Vec<CanonicalBuildSubtreeRoot>,
    /// Cumulative settled tip after this append completes.
    pub settled_tip: BlockId,
    /// Commit wall-clock timestamp recorded on the resulting [`ChainEpoch`].
    pub created_at: UnixTimestampMillis,
}

struct BaselineReadyCommit {
    visible_epoch: ChainEpoch,
    tip_frontiers_bytes: Vec<u8>,
    sequence_digest: CanonicalBlockFactsSequenceDigest,
    visible_sequence_digest: CanonicalBlockFactsSequenceDigest,
    schedule_json: String,
    event_payload: Vec<u8>,
}

async fn write_baseline_ready_rows(
    txn: &Transaction<'_>,
    schema: &str,
    ready: &BaselineReadyCommit,
) -> Result<(), PostgresStoreError> {
    let epoch = ready.visible_epoch;
    let tip_hash = epoch.visible_tip_hash.as_bytes();
    let settled_hash = epoch.settled_tip_hash.as_bytes();
    let seq_digest = ready.sequence_digest.as_bytes();
    let seq_ver = i32::from(ready.sequence_digest.version().value());
    let seq_cnt = u64_to_i64(ready.sequence_digest.block_count(), "sequence_block_count")?;
    let vis_seq_digest = ready.visible_sequence_digest.as_bytes();
    let vis_seq_ver = i32::from(ready.visible_sequence_digest.version().value());
    let vis_seq_cnt = u64_to_i64(
        ready.visible_sequence_digest.block_count(),
        "visible_sequence_block_count",
    )?;
    let tip_meta_bytes = encode_chain_tip_metadata_bytes(epoch.tip_metadata);
    let created_ms = u64_to_i64(epoch.created_at.value(), "created_at_ms")?;

    let epoch_sql = format!(
        "INSERT INTO {schema}.chain_epoch \
         (epoch_id, visible_tip_height, visible_tip_hash, settled_tip_height, settled_tip_hash, event_sequence, created_at_ms, visible_tip_frontiers, sequence_digest_version, sequence_block_count, sequence_digest, visible_sequence_digest_version, visible_sequence_block_count, visible_sequence_digest) \
         VALUES (1, $1, $2, $3, $4, 1, $5, $6, $7, $8, $9, $10, $11, $12)"
    );
    txn.execute_typed(
        &epoch_sql,
        &[
            (&i64::from(epoch.visible_tip_height.value()), Type::INT8),
            (&tip_hash.as_slice(), Type::BYTEA),
            (&i64::from(epoch.settled_tip_height.value()), Type::INT8),
            (&settled_hash.as_slice(), Type::BYTEA),
            (&created_ms, Type::INT8),
            (&ready.tip_frontiers_bytes.as_slice(), Type::BYTEA),
            (&seq_ver, Type::INT4),
            (&seq_cnt, Type::INT8),
            (&seq_digest.as_slice(), Type::BYTEA),
            (&vis_seq_ver, Type::INT4),
            (&vis_seq_cnt, Type::INT8),
            (&vis_seq_digest.as_slice(), Type::BYTEA),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting baseline chain_epoch", &err))?;

    let evt_sql = format!(
        "INSERT INTO {schema}.chain_event (event_sequence, event_kind, epoch_id, payload_bytes) \
         VALUES (1, 1, 1, $1)"
    );
    txn.execute_typed(&evt_sql, &[(&ready.event_payload.as_slice(), Type::BYTEA)])
        .await
        .map_err(|err| PostgresStoreError::sql("inserting baseline chain_event", &err))?;

    let meta_sql = format!(
        "UPDATE {schema}.store_metadata SET \
             activation_schedule_json = $1, ready = TRUE, visible_epoch_id = 1, \
             visible_tip_height = $2, visible_tip_hash = $3, \
             visible_tip_commitment_sizes = $4, visible_tip_frontiers = $5, \
             visible_event_sequence = 1, settled_tip_height = $6, settled_tip_hash = $7, \
             sequence_digest_version = $8, sequence_block_count = $9, sequence_digest = $10, \
             visible_sequence_digest_version = $11, visible_sequence_block_count = $12, visible_sequence_digest = $13, \
             oldest_retained_event_sequence = 1, epoch_created_at_ms = $14, visible_tip_published_at = clock_timestamp(), updated_at = clock_timestamp() \
         WHERE id = 1"
    );
    txn.execute_typed(
        &meta_sql,
        &[
            (&ready.schedule_json, Type::TEXT),
            (&i64::from(epoch.visible_tip_height.value()), Type::INT8),
            (&tip_hash.as_slice(), Type::BYTEA),
            (&tip_meta_bytes.as_slice(), Type::BYTEA),
            (&ready.tip_frontiers_bytes.as_slice(), Type::BYTEA),
            (&i64::from(epoch.settled_tip_height.value()), Type::INT8),
            (&settled_hash.as_slice(), Type::BYTEA),
            (&seq_ver, Type::INT4),
            (&seq_cnt, Type::INT8),
            (&seq_digest.as_slice(), Type::BYTEA),
            (&vis_seq_ver, Type::INT4),
            (&vis_seq_cnt, Type::INT8),
            (&vis_seq_digest.as_slice(), Type::BYTEA),
            (&created_ms, Type::INT8),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("marking store_metadata READY", &err))?;
    Ok(())
}

async fn commit_baseline_ready_txn(
    pool: &PostgresClientPool,
    owner_id: &str,
    lease_term: u64,
    lease_ttl: Duration,
    ready: BaselineReadyCommit,
) -> Result<(), PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    let owner_owned = owner_id.to_owned();
    pool.with_write_transaction("publishing postgres READY canonical baseline", move |txn| {
        Box::pin(async move {
            verify_and_renew_fence_txn(&txn, &schema, &owner_owned, lease_term, lease_ttl).await?;
            write_baseline_ready_rows(&txn, &schema, &ready).await?;
            Ok((txn, ()))
        })
    })
    .await
}

/// Fenced writer handle owning READY canonical state on PostgreSQL + external segment blobs.
pub struct PostgresCanonicalWriter {
    pool: PostgresClientPool,
    owner_id: String,
    lease_ttl: Duration,
    lease_term: u64,
    max_unsealed_settled_blocks: u32,
    network: Network,
    raw_blob_retention: RawBlobRetention,
    reorg_policy: CanonicalReorgPolicy,
    history_bounds: zinder_core::CanonicalHistoryBounds,
    journal: PersistedActivationJournal,
    schedule: CanonicalActivationSchedule,
    cursor_auth_key: [u8; 32],
    visible_epoch: ChainEpoch,
    visible_tip_frontiers: zinder_core::CommitmentTreeFrontiers,
    sealer: LiveBackgroundSealer,
    live_timers: LiveAppendStageTimers,
    visible_sequence_digest: CanonicalBlockFactsSequenceDigest,
    visible_event_sequence: u64,
    oldest_retained_event_sequence: u64,
    /// Whether the store keeps light-client proofs, fixed at construction.
    light_client_proofs: bool,
    /// History tree through the visible tip, restored from stored peaks when absent.
    history_tree: Option<HistoryTree>,
}

impl PostgresCanonicalWriter {
    /// Admits an initialized PostgreSQL canonical schema for its writer on
    /// `network` without taking a lease or running DDL.
    ///
    /// An absent or empty schema waits with
    /// [`PostgresStoreError::SchemaAdmissionWait`] carrying
    /// [`zinder_store::schema_admission::ReasonCode::StoreUninitialized`].
    pub async fn admit_writer(
        pool_config: &PostgresPoolConfig,
        network: Network,
    ) -> Result<(), PostgresStoreError> {
        let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
        let _ = canonical_admission::admit_writer(&pool, network).await?;
        crate::verify_canonical_layout_with_pool(&pool).await
    }

    /// Opens an already READY PostgreSQL canonical store as its fenced active writer.
    pub async fn open_ready(
        config: PostgresWriterConfig,
        network: Network,
        expected_raw_retention: RawBlobRetention,
        expected_reorg_policy: CanonicalReorgPolicy,
        observed_activations: &NetworkUpgradeActivations,
    ) -> Result<Self, PostgresStoreError> {
        let (pool, lease_term) = config.acquire(network, WriterPurpose::Follow).await?;
        let max_unsealed_settled_blocks = config.effective_max_unsealed_settled_blocks();
        let outcome = async {
            let loaded = load_ready_writer(ReadyWriterOpenParams {
                pool: pool.clone(),
                blob_store: config.blob_store,
                owner_id: config.owner_id.clone(),
                lease_ttl: config.lease_ttl,
                lease_term,
                segment_blocks: config.segment_blocks.max(1),
                max_segment_bytes: config.max_segment_bytes.max(1024),
                max_unsealed_settled_blocks,
                expected_network: network,
                expected_retention: expected_raw_retention,
                expected_light_client_proofs: config.light_client_proofs.is_some(),
                expected_reorg: expected_reorg_policy,
            })
            .await?;
            let mut writer = loaded.writer;
            // A refused schedule must leave the store unchanged, so the
            // window raise is persisted only after the schedule is admitted.
            writer
                .admit_network_upgrade_schedule(observed_activations)
                .await?;
            if loaded.raises_reorg_window {
                raise_reorg_window_blocks_txn(&writer).await?;
            }
            Ok(writer)
        }
        .await;
        release_after_error(&pool, &config.owner_id, lease_term, outcome).await
    }

    /// Opens a fenced live mempool writer backed by the same PostgreSQL schema and auth key.
    pub async fn open_mempool_writer(&self) -> Result<PostgresMempoolWriter, PostgresStoreError> {
        PostgresMempoolWriter::acquire(
            self.pool.clone(),
            self.network,
            (self.owner_id.clone(), self.lease_term),
            self.lease_ttl,
            self.cursor_auth_key,
        )
        .await
    }

    /// Returns the active event fence visible at this writer's latest commit.
    #[must_use]
    pub fn event_fence(&self) -> CanonicalEventFence {
        CanonicalEventFence::new(
            crate::schema::CANONICAL_SCHEMA_FORMAT_VERSION_U16,
            self.visible_epoch.id,
            self.visible_event_sequence,
            BlockId::new(
                self.visible_epoch.visible_tip_height,
                self.visible_epoch.visible_tip_hash,
            ),
            self.visible_sequence_digest,
        )
    }

    /// Returns the writer's admitted settled sequence digest.
    #[must_use]
    pub fn sequence_digest(&self) -> CanonicalBlockFactsSequenceDigest {
        self.sealer.sequence_digest()
    }

    /// Returns the writer's full-tip source sequence digest through the visible tip.
    #[must_use]
    pub const fn visible_sequence_digest(&self) -> CanonicalBlockFactsSequenceDigest {
        self.visible_sequence_digest
    }

    /// Returns the highest block height sealed into immutable `.zseg` bundles.
    #[must_use]
    pub fn sealed_tip_height(&self) -> BlockHeight {
        self.sealer.sealed_tip_height()
    }

    /// Waits for the background sealer to finish sealing every completed settled
    /// segment stride and draining pending `live_tail_block` prunes.
    ///
    /// Returns the first error encountered by the background sealer if sealing
    /// or pruning could not complete.
    pub async fn flush_background_sealer(&self) -> Result<(), PostgresStoreError> {
        self.sealer.flush().await
    }

    /// Returns the durable history bounds committed by this store.
    #[must_use]
    pub const fn history_bounds(&self) -> zinder_core::CanonicalHistoryBounds {
        self.history_bounds
    }

    /// Returns the writer's active lease term number.
    #[must_use]
    pub const fn lease_term(&self) -> u64 {
        self.lease_term
    }

    /// Returns the writer's admitted network-upgrade activation schedule.
    #[must_use]
    pub const fn activation_schedule(&self) -> &CanonicalActivationSchedule {
        &self.schedule
    }

    /// Returns the blockchain network configured for this store.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.network
    }

    /// Returns the immutable raw-blob retention policy admitted by this store.
    #[must_use]
    pub const fn raw_blob_retention(&self) -> RawBlobRetention {
        self.raw_blob_retention
    }

    /// Returns whether the store keeps consensus headers and ZIP 221 history proofs.
    #[must_use]
    pub const fn light_client_proofs(&self) -> bool {
        self.light_client_proofs
    }

    /// Returns the bounded live reorg window depth enforced by this writer.
    #[must_use]
    pub const fn reorg_policy(&self) -> CanonicalReorgPolicy {
        self.reorg_policy
    }

    /// Returns the writer fence lease TTL renewed on every write transaction.
    #[must_use]
    pub const fn lease_ttl(&self) -> Duration {
        self.lease_ttl
    }

    /// Returns the latest committed [`ChainEpoch`] at the writer's visible tip.
    #[must_use]
    pub const fn visible_epoch(&self) -> ChainEpoch {
        self.visible_epoch
    }

    /// Returns the commitment-tree frontiers persisted at the visible tip.
    #[must_use]
    pub const fn visible_tip_frontiers(&self) -> &zinder_core::CommitmentTreeFrontiers {
        &self.visible_tip_frontiers
    }

    /// Reads the canonical block hash committed at `height`, if present in `block_header`.
    pub async fn block_hash_at_height(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockHash>, PostgresStoreError> {
        read_block_hash_at_height(&self.pool, height).await
    }

    /// Reads the newest persisted [`zinder_core::CommitmentTreeCheckpoint`] at or below `height`.
    pub async fn tree_state_checkpoint_at_or_before(
        &self,
        height: BlockHeight,
    ) -> Result<Option<zinder_core::CommitmentTreeCheckpoint>, PostgresStoreError> {
        read_tree_state_checkpoint(
            &self.pool,
            height.min(self.visible_epoch.visible_tip_height),
        )
        .await
    }

    /// Returns a publisher of this writer's freshness attestation that shares
    /// its pool and fence term.
    #[must_use]
    pub fn writer_freshness_publisher(&self) -> crate::PostgresWriterFreshnessPublisher {
        crate::PostgresWriterFreshnessPublisher {
            pool: self.pool.clone(),
            owner_id: self.owner_id.clone(),
            lease_term: self.lease_term,
        }
    }

    /// Returns a publisher that shares this writer's pool and fence term.
    #[must_use]
    pub fn standard_fee_publisher(
        &self,
        commit_fence: std::sync::Arc<PostgresFeeCommitFence>,
    ) -> PostgresStandardFeePublisher {
        PostgresStandardFeePublisher {
            pool: self.pool.clone(),
            recovery_pool: self.pool.isolated_write_pool(),
            commit_fence,
            owner_id: self.owner_id.clone(),
            lease_term: self.lease_term,
        }
    }

    /// Returns a verifier of this store's settled tree-state checkpoints that
    /// records its progress under this writer's fence term, on a connection
    /// of its own.
    #[must_use]
    pub fn tree_state_verifier(&self) -> crate::PostgresTreeStateVerifier {
        crate::PostgresTreeStateVerifier::new(
            self.pool.isolated_write_pool(),
            self.owner_id.clone(),
            self.lease_term,
            self.lease_ttl,
        )
    }

    /// Returns a committer of spent-output runs for this writer's store.
    ///
    /// It commits on its own connection, and each commit checks and renews
    /// this writer's fence.
    #[must_use]
    pub fn spent_output_writer(&self) -> crate::PostgresSpentOutputWriter {
        crate::PostgresSpentOutputWriter::new(
            self.pool.isolated_write_pool(),
            self.owner_id.clone(),
            self.lease_term,
            self.lease_ttl,
        )
    }

    /// Renews the fenced lease heartbeat via database `clock_timestamp()`.
    pub async fn renew_lease(&self) -> Result<(), PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let owner_id = self.owner_id.clone();
        let term = self.lease_term;
        let ttl = self.lease_ttl;
        self.pool
            .with_write_transaction("renewing canonical_writer_fence lease", move |txn| {
                Box::pin(async move {
                    verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl).await?;
                    Ok((txn, ()))
                })
            })
            .await
    }

    /// Releases the canonical lease and this owner's mempool lease for immediate takeover.
    ///
    /// Call after stopping tasks that publish through this writer. A superseded
    /// fence term leaves the current owner's leases intact.
    pub async fn release_lease(mut self) -> Result<(), PostgresStoreError> {
        self.sealer.shutdown().await;
        release_writer_fence(&self.pool, &self.owner_id, self.lease_term).await
    }

    /// Returns the upgrade park recorded in the store, whatever lease term
    /// recorded it, so a writer that takes the fence can confirm or clear a
    /// predecessor's hold.
    pub async fn upgrade_park(
        &self,
    ) -> Result<Option<PostgresWriterUpgradePark>, PostgresStoreError> {
        crate::reader::read_writer_upgrade_park(&self.pool, self.pool.schema_name()).await
    }

    /// Records that this writer holds below `park`, the first block its build
    /// cannot decode, so that readers report it.
    ///
    /// The write runs in one transaction with the writer-fence check, so only
    /// the writer that holds a live lease records it, and it fails unless it
    /// wrote the row. The row stays until a writer clears it.
    pub async fn record_upgrade_park(
        &self,
        park: PostgresWriterUpgradePark,
    ) -> Result<(), PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let owner_id = self.owner_id.clone();
        let term = self.lease_term;
        let ttl = self.lease_ttl;
        let term_i64 = u64_to_i64(term, "lease_term")?;
        self.pool
            .with_write_transaction("recording the postgres writer upgrade park", move |txn| {
                Box::pin(async move {
                    verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl).await?;
                    let written = txn
                        .execute_typed(
                            &format!(
                                "INSERT INTO {schema}.canonical_writer_park
                                     (id, undecodable_height, consensus_branch_id,
                                      transaction_version, tip_unconfirmed, lease_term, observed_at)
                                 VALUES (1, $1, $2, $3, $4, $5, clock_timestamp())
                                 ON CONFLICT (id) DO UPDATE SET
                                    undecodable_height = EXCLUDED.undecodable_height,
                                    consensus_branch_id = EXCLUDED.consensus_branch_id,
                                    transaction_version = EXCLUDED.transaction_version,
                                    tip_unconfirmed = EXCLUDED.tip_unconfirmed,
                                    lease_term = EXCLUDED.lease_term,
                                    observed_at = EXCLUDED.observed_at"
                            ),
                            &[
                                (&i64::from(park.height.value()), Type::INT8),
                                (&i64::from(park.consensus_branch_id.value()), Type::INT8),
                                (&park.transaction_version.map(i64::from), Type::INT8),
                                (&park.tip_unconfirmed, Type::BOOL),
                                (&term_i64, Type::INT8),
                            ],
                        )
                        .await
                        .map_err(|err| {
                            PostgresStoreError::sql(
                                "recording the postgres writer upgrade park",
                                &err,
                            )
                        })?;
                    if written != 1 {
                        return Err(PostgresStoreError::admission(format!(
                            "recording the writer upgrade park wrote {written} rows instead of 1"
                        )));
                    }
                    Ok((txn, ()))
                })
            })
            .await
    }

    /// Removes the upgrade park from the store, whatever lease term recorded
    /// it, once this writer committed a block at or above it or found that no
    /// upgrade table activates an undecodable branch at or below it.
    ///
    /// When the row records an unconfirmed tip, the follower keeps it until
    /// the node confirms that tip or the writer replaces it.
    ///
    /// The delete runs in one transaction with the writer-fence check, so
    /// only the writer that holds a live lease clears it.
    pub async fn clear_upgrade_park(&self) -> Result<(), PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let owner_id = self.owner_id.clone();
        let term = self.lease_term;
        let ttl = self.lease_ttl;
        self.pool
            .with_write_transaction("clearing the postgres writer upgrade park", move |txn| {
                Box::pin(async move {
                    verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl).await?;
                    txn.execute_typed(
                        &format!("DELETE FROM {schema}.canonical_writer_park WHERE id = 1"),
                        &[],
                    )
                    .await
                    .map_err(|err| {
                        PostgresStoreError::sql("clearing the postgres writer upgrade park", &err)
                    })?;
                    Ok((txn, ()))
                })
            })
            .await
    }

    /// Returns the reorg halt recorded in the store, whatever lease term
    /// recorded it, so a writer that takes the fence keeps a predecessor's
    /// halt until its own node confirms the stored tip.
    pub async fn reorg_halt(&self) -> Result<Option<PostgresWriterReorgHalt>, PostgresStoreError> {
        crate::reorg_halt::read_reorg_halt(&self.pool).await
    }

    /// Returns any tip regression recorded in `writer_freshness`, whatever
    /// lease term recorded it, so a restarted writer preserves the refusal
    /// until its node confirms the stored tip or serves a replacement branch.
    pub async fn stored_tip_regression(
        &self,
    ) -> Result<Option<crate::PostgresWriterTipRegression>, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let epoch_id = self.visible_epoch.id.value();
        let visible_tip = self.visible_epoch.visible_tip_height;
        self.pool
            .with_read_transaction("reading postgres writer tip regression", move |txn| {
                Box::pin(async move {
                    let raw =
                        crate::writer_freshness::read_raw_writer_freshness(&txn, &schema).await?;
                    let observed = crate::writer_freshness::decode_observed_tip_regression(
                        raw,
                        epoch_id,
                        visible_tip,
                    )?;
                    Ok((txn, observed.regression))
                })
            })
            .await
    }

    /// Records that this writer stopped on a node fork deeper than its reorg
    /// window, so that readers refuse traffic over it after this writer
    /// releases its lease.
    ///
    /// The write runs in one transaction with the writer-fence check, so only
    /// the writer that holds a live lease records it, and it fails unless it
    /// wrote the row. The halt stays until a writer clears it.
    pub async fn record_reorg_halt(
        &self,
        halt: PostgresWriterReorgHalt,
    ) -> Result<(), PostgresStoreError> {
        crate::reorg_halt::record_reorg_halt(&self.pool, &self.reorg_halt_fence(), halt).await
    }

    /// Clears the reorg halt, whatever lease term recorded it, and returns
    /// whether the store held one.
    ///
    /// Call it only once this writer's node confirmed the store's visible tip
    /// or the writer committed a replacement its node serves; taking the
    /// fence alone confirms nothing. The write runs in one transaction with
    /// the writer-fence check, so only the writer that holds a live lease
    /// clears it.
    pub async fn clear_reorg_halt(&self) -> Result<bool, PostgresStoreError> {
        crate::reorg_halt::clear_reorg_halt(&self.pool, &self.reorg_halt_fence()).await
    }

    fn reorg_halt_fence(&self) -> ReorgHaltFence<'_> {
        ReorgHaltFence {
            owner_id: &self.owner_id,
            lease_term: self.lease_term,
            lease_ttl: self.lease_ttl,
        }
    }

    /// Monotonically admits a newer `NetworkUpgradeActivations` revision if changed above visible tip.
    pub async fn admit_network_upgrade_schedule(
        &mut self,
        observed_activations: &NetworkUpgradeActivations,
    ) -> Result<(), PostgresStoreError> {
        if observed_activations.network() != self.network {
            return Err(PostgresStoreError::admission(format!(
                "network upgrade activations network {:?} disagrees with {:?}",
                observed_activations.network(),
                self.network
            )));
        }
        if observed_activations == self.schedule.activations() {
            return Ok(());
        }
        let tip = BlockId::new(
            self.visible_epoch.visible_tip_height,
            self.visible_epoch.visible_tip_hash,
        );
        if !observed_activations.preserves_through(self.schedule.activations(), tip.height) {
            return Err(PostgresStoreError::NetworkUpgradeScheduleConflict {
                admitted_revision: self.schedule.revision(),
                canonical_tip_height: tip.height,
            });
        }
        let next_schedule = self
            .schedule
            .next_revision(tip, observed_activations.clone())
            .map_err(|err| PostgresStoreError::admission(err.to_string()))?;
        let mut next_journal = self.journal.clone();
        next_journal.push_revision(tip, observed_activations);
        let schedule_json = serde_json::to_string(&next_journal)
            .map_err(|err| PostgresStoreError::config(format!("schedule json: {err}")))?;

        let schema = self.pool.schema_name().to_owned();
        let owner_id = self.owner_id.clone();
        let term = self.lease_term;
        let ttl = self.lease_ttl;
        self.pool
            .with_write_transaction("updating activation_schedule_json", move |txn| Box::pin(async move {
                verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl).await?;
                txn.execute_typed(
                    &format!(
                        "UPDATE {schema}.store_metadata SET activation_schedule_json = $1, updated_at = clock_timestamp() WHERE id = 1"
                    ),
                    &[(&schedule_json, Type::TEXT)],
                )
                .await
                .map_err(|err| PostgresStoreError::sql("updating activation schedule", &err))?;
                Ok((txn, ()))
            }))
            .await?;

        self.journal = next_journal;
        self.schedule = next_schedule;
        Ok(())
    }

    /// Appends one contiguous block above the visible tip, advancing the settled tip if requested.
    pub async fn commit_live_append(
        &mut self,
        commit: LiveAppendCommit,
        activations: &NetworkUpgradeActivations,
    ) -> Result<CanonicalEventFence, PostgresStoreError> {
        let total_started = Instant::now();
        self.sealer.check_health()?;
        self.enforce_unsealed_backlog_limit(commit.settled_tip.height)?;

        let prepare_started = Instant::now();
        let (txn_input, next_frontiers, history_tree) =
            self.prepare_live_append(commit, activations).await?;
        let next_epoch = txn_input.next_epoch;
        let next_event_seq = txn_input.next_event_seq;
        let next_visible_seq_digest = txn_input.next_visible_seq_digest;
        let prepare_elapsed = prepare_started.elapsed();
        self.live_timers.prepare.record(prepare_elapsed);

        let sql_started = Instant::now();
        self.apply_live_append_txn(txn_input).await?;
        let sql_elapsed = sql_started.elapsed();
        self.live_timers.append_sql.record(sql_elapsed);

        self.visible_epoch = next_epoch;
        self.visible_tip_frontiers = next_frontiers;
        self.visible_event_sequence = next_event_seq;
        self.history_tree = history_tree;
        self.visible_sequence_digest = next_visible_seq_digest;
        self.sealer
            .advance_settled_tip(next_epoch.settled_tip_height)?;

        let total_elapsed = total_started.elapsed();
        self.live_timers.live_append.record(total_elapsed);
        tracing::debug!(
            target: "zinder::postgres",
            event = "live_append_committed",
            height = next_epoch.visible_tip_height.value(),
            settled_tip = next_epoch.settled_tip_height.value(),
            sealed_tip = self.sealer.sealed_tip_height().value(),
            prepare_ms = prepare_elapsed.as_secs_f64() * 1_000.0,
            append_sql_ms = sql_elapsed.as_secs_f64() * 1_000.0,
            total_ms = total_elapsed.as_secs_f64() * 1_000.0,
            "committed postgres canonical live append"
        );
        Ok(self.event_fence())
    }

    fn enforce_unsealed_backlog_limit(
        &self,
        next_settled_tip: BlockHeight,
    ) -> Result<(), PostgresStoreError> {
        let sealed_tip = self.sealer.sealed_tip_height();
        let unsealed_blocks = next_settled_tip.value().saturating_sub(sealed_tip.value());
        if unsealed_blocks <= self.max_unsealed_settled_blocks {
            return Ok(());
        }
        let detail = self
            .sealer
            .last_transient_error()
            .map_or_else(String::new, |err| format!("; last sealer error: {err}"));
        Err(PostgresStoreError::publication(format!(
            "unsealed settled backlog of {unsealed_blocks} blocks exceeds ceiling of {} blocks (sealed_tip={}, settled_tip={}){detail}",
            self.max_unsealed_settled_blocks,
            sealed_tip.value(),
            next_settled_tip.value()
        )))
    }

    async fn prepare_live_append(
        &mut self,
        commit: LiveAppendCommit,
        activations: &NetworkUpgradeActivations,
    ) -> Result<
        (
            LiveAppendTxnInput,
            zinder_core::CommitmentTreeFrontiers,
            Option<HistoryTree>,
        ),
        PostgresStoreError,
    > {
        self.admit_network_upgrade_schedule(activations).await?;
        let mut prepared = prepare_build_block(
            &commit.block,
            self.raw_blob_retention,
            LiveTailEncoding::Encode,
        )?;
        self.validate_live_append_target(&prepared, commit.settled_tip)?;
        let history_tree = self
            .stage_appended_history(&commit.block, &mut prepared)
            .await?;
        let canonical_settled_hash = if commit.settled_tip.height == prepared.height {
            Some(prepared.block_hash)
        } else if commit.settled_tip.height == self.visible_epoch.settled_tip_height {
            Some(self.visible_epoch.settled_tip_hash)
        } else {
            self.block_hash_at_height(commit.settled_tip.height).await?
        };
        require_canonical_settled_hash(commit.settled_tip, canonical_settled_hash)?;

        let next_epoch_id = self.visible_epoch.id.value().saturating_add(1);
        let next_event_seq = self.visible_event_sequence.saturating_add(1);
        let next_frontiers = commit.block.tree_state_checkpoint.as_ref().map_or_else(
            || self.visible_tip_frontiers.clone(),
            |cp| cp.frontiers.clone(),
        );
        let next_epoch = ChainEpoch {
            id: ChainEpochId::new(next_epoch_id),
            network: self.network,
            visible_tip_height: prepared.height,
            visible_tip_hash: prepared.block_hash,
            settled_tip_height: commit.settled_tip.height,
            settled_tip_hash: commit.settled_tip.hash,
            artifact_schema_version: CURRENT_ARTIFACT_SCHEMA,
            tip_metadata: commit.block.tip_metadata,
            created_at: commit.created_at,
        };
        let event_payload = self.encode_committed_append_event(&next_epoch, &prepared)?;
        let next_visible_seq_digest = fold_sequence_digests(
            self.visible_sequence_digest,
            [prepared.settled_block.block_digest],
        )?;
        let txn_input = LiveAppendTxnInput {
            prepared,
            subtree_roots: commit.subtree_roots,
            next_epoch,
            next_event_seq,
            next_frontiers_bytes: encode_frontiers_bytes(&next_frontiers),
            next_visible_seq_digest,
            event_payload,
        };
        Ok((txn_input, next_frontiers, history_tree))
    }

    fn validate_live_append_target(
        &self,
        prepared: &PreparedBlockRows,
        settled_tip: BlockId,
    ) -> Result<(), PostgresStoreError> {
        let expected_next = self
            .visible_epoch
            .visible_tip_height
            .next()
            .ok_or_else(|| PostgresStoreError::InvalidRequest {
                reason: "visible tip height overflow".to_owned(),
            })?;
        if prepared.height != expected_next
            || prepared.parent_hash != self.visible_epoch.visible_tip_hash
        {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "live append block {} (parent {:?}) does not extend visible tip {}",
                    prepared.height.value(),
                    prepared.parent_hash,
                    self.visible_epoch.visible_tip_height.value()
                ),
            });
        }
        validate_settled_tip_bounds(
            prepared.height,
            settled_tip,
            self.history_bounds.first_available_height(),
            self.reorg_policy,
        )?;
        if settled_tip.height < self.visible_epoch.settled_tip_height {
            return Err(PostgresStoreError::InvalidRequest {
                reason: "settled_tip cannot move backwards".to_owned(),
            });
        }
        Ok(())
    }

    fn encode_committed_append_event(
        &self,
        next_epoch: &ChainEpoch,
        prepared: &PreparedBlockRows,
    ) -> Result<Vec<u8>, PostgresStoreError> {
        PersistedChainEventRecord {
            event_kind: EVENT_KIND_COMMITTED,
            visible_epoch_id: next_epoch.id.value(),
            visible_tip_height: prepared.height.value(),
            visible_tip_hash: prepared.block_hash.as_bytes(),
            settled_tip_height: next_epoch.settled_tip_height.value(),
            settled_tip_hash: next_epoch.settled_tip_hash.as_bytes(),
            created_at_ms: next_epoch.created_at.value(),
            sapling_tree_size: next_epoch.tip_metadata.sapling_commitment_tree_size,
            orchard_tree_size: next_epoch.tip_metadata.orchard_commitment_tree_size,
            ironwood_tree_size: next_epoch.tip_metadata.ironwood_commitment_tree_size,
            range_start: prepared.height.value(),
            range_end: prepared.height.value(),
            locator_entries: vec![
                (prepared.height.value(), prepared.block_hash.as_bytes()),
                (
                    self.visible_epoch.visible_tip_height.value(),
                    self.visible_epoch.visible_tip_hash.as_bytes(),
                ),
            ],
            reverted_epoch_id: None,
            reverted_tip_height: None,
            reverted_tip_hash: None,
            reverted_settled_height: None,
            reverted_settled_hash: None,
            reverted_created_at_ms: None,
            reverted_sapling_size: None,
            reverted_orchard_size: None,
            reverted_ironwood_size: None,
            reverted_range_end: None,
        }
        .encode_json()
    }

    async fn apply_live_append_txn(
        &self,
        input: LiveAppendTxnInput,
    ) -> Result<(), PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let owner_id = self.owner_id.clone();
        let term = self.lease_term;
        let ttl = self.lease_ttl;
        let settled_i64 = i64::from(input.next_epoch.settled_tip_height.value());
        let visible_h_i64 = i64::from(input.next_epoch.visible_tip_height.value());
        let visible_hash = input.next_epoch.visible_tip_hash.as_bytes();
        let settled_hash = input.next_epoch.settled_tip_hash.as_bytes();
        let epoch_i64 = u64_to_i64(input.next_epoch.id.value(), "epoch_id")?;
        let evt_seq_i64 = u64_to_i64(input.next_event_seq, "event_sequence")?;
        let created_ms = u64_to_i64(input.next_epoch.created_at.value(), "created_at_ms")?;
        let meta_sizes = encode_chain_tip_metadata_bytes(input.next_epoch.tip_metadata);
        let vis_seq_ver = i32::from(input.next_visible_seq_digest.version().value());
        let vis_seq_cnt = u64_to_i64(
            input.next_visible_seq_digest.block_count(),
            "visible_sequence_block_count",
        )?;
        let vis_seq_bytes = input.next_visible_seq_digest.as_bytes();
        let new_blk = input.prepared;

        self.pool
            .with_write_transaction("committing postgres canonical live append", move |txn| {
                Box::pin(async move {
                    verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl).await?;
                    insert_prepared_block_batches(&txn, &schema, &[new_blk], &input.subtree_roots)
                        .await?;
                    insert_epoch_and_event_txn(
                        &txn,
                        &schema,
                        EpochEventTxnRow {
                            epoch_i64,
                            visible_h_i64,
                            visible_hash,
                            settled_i64,
                            settled_hash,
                            evt_seq_i64,
                            created_ms,
                            event_kind: EVENT_KIND_COMMITTED,
                            frontiers_bytes: input.next_frontiers_bytes,
                            meta_sizes,
                            event_payload: input.event_payload,
                            vis_seq_ver,
                            vis_seq_cnt,
                            vis_seq_bytes,
                        },
                    )
                    .await?;
                    crate::writer_freshness::clear_tip_regression_in_txn(&txn, &schema).await?;
                    Ok((txn, ()))
                })
            })
            .await
    }

    /// Replaces the unsettled canonical suffix starting at `first_replaced_height` and archives displaced blocks.
    pub async fn commit_live_replacement(
        &mut self,
        first_replaced_height: BlockHeight,
        replacement: Vec<(CanonicalBuildBlock, Vec<CanonicalBuildSubtreeRoot>)>,
        activations: &NetworkUpgradeActivations,
        created_at: UnixTimestampMillis,
    ) -> Result<CanonicalEventFence, PostgresStoreError> {
        self.sealer.check_health()?;
        self.admit_network_upgrade_schedule(activations).await?;
        self.validate_replacement_bounds(first_replaced_height, &replacement)?;
        let (first_parent_hash, mut prepared_blocks, all_roots, next_epoch, next_frontiers) =
            self.prepare_replacement_state(first_replaced_height, &replacement, created_at)?;
        let next_visible_seq_digest = self
            .compute_replacement_visible_digest(first_replaced_height, &prepared_blocks)
            .await?;
        let history_tree = self
            .stage_replacement_history(
                (first_replaced_height, first_parent_hash),
                replacement.iter().map(|(block, _)| block),
                &mut prepared_blocks,
            )
            .await?;
        let next_event_seq = self.visible_event_sequence.saturating_add(1);
        let next_frontiers_bytes = encode_frontiers_bytes(&next_frontiers);
        let event_payload = self.encode_reorg_event_payload(first_replaced_height, &next_epoch)?;

        self.execute_live_replacement_txn(LiveReplacementTxnInput {
            first_replaced_height,
            first_parent_hash,
            prepared_blocks,
            all_roots,
            next_epoch,
            next_visible_seq_digest,
            next_event_seq,
            next_frontiers_bytes,
            event_payload,
            created_at,
        })
        .await?;

        self.visible_epoch = next_epoch;
        self.visible_tip_frontiers = next_frontiers;
        self.visible_sequence_digest = next_visible_seq_digest;
        self.visible_event_sequence = next_event_seq;
        self.history_tree = history_tree;
        Ok(self.event_fence())
    }

    async fn compute_replacement_visible_digest(
        &self,
        first_replaced_height: BlockHeight,
        prepared_blocks: &[PreparedBlockRows],
    ) -> Result<CanonicalBlockFactsSequenceDigest, PostgresStoreError> {
        let Some(prefix_end) = first_replaced_height.value().checked_sub(1) else {
            return Err(PostgresStoreError::InvalidRequest {
                reason: "replacement start height cannot be zero".to_owned(),
            });
        };
        let prefix = loop {
            let (sealed_tip_height, sealed_digest) = self.sealer.sealed_frontier();
            if prefix_end < sealed_tip_height.value() {
                return Err(PostgresStoreError::InvalidRequest {
                    reason: format!(
                        "replacement prefix end {prefix_end} precedes sealed tip {}",
                        sealed_tip_height.value()
                    ),
                });
            }
            if prefix_end == sealed_tip_height.value() {
                break sealed_digest;
            }
            let tail_start =
                sealed_tip_height
                    .next()
                    .ok_or_else(|| PostgresStoreError::InvalidRequest {
                        reason: "sealed tip height overflow".to_owned(),
                    })?;
            let tail_end = BlockHeight::new(prefix_end);
            match read_live_tail_range_for_digest(&self.pool, tail_start, tail_end).await {
                Ok(blocks) => {
                    break fold_sequence_digests(
                        sealed_digest,
                        blocks.into_iter().map(|blk| blk.block_digest),
                    )?;
                }
                Err(PostgresStoreError::ArtifactUnavailable { .. })
                    if self.sealer.sealed_tip_height() > sealed_tip_height => {}
                Err(error) => return Err(error),
            }
        };
        fold_sequence_digests(
            prefix,
            prepared_blocks
                .iter()
                .map(|blk| blk.settled_block.block_digest),
        )
    }

    async fn execute_live_replacement_txn(
        &self,
        input: LiveReplacementTxnInput,
    ) -> Result<(), PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let owner_id = self.owner_id.clone();
        let term = self.lease_term;
        let ttl = self.lease_ttl;
        let first_h = input.first_replaced_height;
        let first_parent_hash = input.first_parent_hash;
        let light_client_proofs = self.light_client_proofs;
        let first_i64 = i64::from(first_h.value());
        let evt_seq_i64 = u64_to_i64(input.next_event_seq, "displacement_event_sequence")?;
        let epoch_i64 = u64_to_i64(input.next_epoch.id.value(), "epoch_id")?;
        let created_ms = u64_to_i64(input.created_at.value(), "displaced_at_ms")?;
        let vis_seq_digest = input.next_visible_seq_digest;
        let next_epoch = input.next_epoch;
        let prepared_blocks = input.prepared_blocks;
        let all_roots = input.all_roots;
        let epoch_event = EpochEventTxnRow {
            epoch_i64,
            visible_h_i64: i64::from(next_epoch.visible_tip_height.value()),
            visible_hash: next_epoch.visible_tip_hash.as_bytes(),
            settled_i64: i64::from(next_epoch.settled_tip_height.value()),
            settled_hash: next_epoch.settled_tip_hash.as_bytes(),
            evt_seq_i64,
            created_ms,
            event_kind: EVENT_KIND_REVERTED,
            frontiers_bytes: input.next_frontiers_bytes,
            meta_sizes: encode_chain_tip_metadata_bytes(next_epoch.tip_metadata),
            event_payload: input.event_payload,
            vis_seq_ver: i32::from(vis_seq_digest.version().value()),
            vis_seq_cnt: u64_to_i64(vis_seq_digest.block_count(), "visible_sequence_block_count")?,
            vis_seq_bytes: vis_seq_digest.as_bytes(),
        };

        self.pool
            .with_write_transaction(
                "committing postgres canonical live replacement",
                move |txn| {
                    Box::pin(async move {
                        verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl).await?;
                        verify_replacement_parent_txn(&txn, &schema, first_h, first_parent_hash)
                            .await?;
                        archive_displaced_rows_txn(
                            &txn,
                            &schema,
                            DisplacementArchiveTarget {
                                first_replaced_height: first_i64,
                                displacement_seq: evt_seq_i64,
                                displacement_epoch_id: next_epoch.id.value(),
                                displaced_at_ms: created_ms,
                            },
                        )
                        .await?;
                        delete_suffix_from_height_txn(
                            &txn,
                            &schema,
                            first_i64,
                            light_client_proofs,
                        )
                        .await?;
                        insert_prepared_block_batches(&txn, &schema, &prepared_blocks, &all_roots)
                            .await?;
                        insert_epoch_and_event_txn(&txn, &schema, epoch_event).await?;
                        crate::writer_freshness::clear_tip_regression_in_txn(&txn, &schema).await?;
                        Ok((txn, ()))
                    })
                },
            )
            .await
    }

    fn validate_replacement_bounds(
        &self,
        first_replaced_height: BlockHeight,
        replacement: &[(CanonicalBuildBlock, Vec<CanonicalBuildSubtreeRoot>)],
    ) -> Result<(), PostgresStoreError> {
        if replacement.is_empty() {
            return Err(PostgresStoreError::InvalidRequest {
                reason: "live replacement must contain at least one block".to_owned(),
            });
        }
        let settled_h = self.visible_epoch.settled_tip_height;
        if first_replaced_height <= settled_h
            || first_replaced_height > self.visible_epoch.visible_tip_height
        {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "replacement start {} must be in ({}..={})",
                    first_replaced_height.value(),
                    settled_h.value(),
                    self.visible_epoch.visible_tip_height.value()
                ),
            });
        }
        let displaced_count =
            self.visible_epoch.visible_tip_height.value() - first_replaced_height.value() + 1;
        if displaced_count > self.reorg_policy.reorg_window_blocks() {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "displaced suffix ({displaced_count} blocks) exceeds reorg_window_blocks {}",
                    self.reorg_policy.reorg_window_blocks()
                ),
            });
        }
        let window = self.reorg_policy.reorg_window_blocks();
        let visible_lag = u32::try_from(replacement.len())
            .unwrap_or(u32::MAX)
            .saturating_add(first_replaced_height.value() - 1 - settled_h.value());
        if visible_lag > window {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "replacement tip is {visible_lag} blocks above the settled tip, beyond its \
                     {window}-block reorg window"
                ),
            });
        }
        Ok(())
    }

    fn prepare_replacement_state(
        &self,
        first_replaced_height: BlockHeight,
        replacement: &[(CanonicalBuildBlock, Vec<CanonicalBuildSubtreeRoot>)],
        created_at: UnixTimestampMillis,
    ) -> Result<PreparedReplacementState, PostgresStoreError> {
        let (prepared_blocks, all_roots) = prepare_replacement_block_rows(
            first_replaced_height,
            replacement,
            self.raw_blob_retention,
        )?;
        let first_parent_hash = prepared_blocks
            .first()
            .ok_or_else(|| PostgresStoreError::InvalidRequest {
                reason: "empty prepared replacement".to_owned(),
            })?
            .parent_hash;
        let last_rep =
            prepared_blocks
                .last()
                .ok_or_else(|| PostgresStoreError::InvalidRequest {
                    reason: "empty prepared replacement".to_owned(),
                })?;
        let last_blk = &replacement
            .last()
            .ok_or_else(|| PostgresStoreError::InvalidRequest {
                reason: "empty replacement".to_owned(),
            })?
            .0;
        let next_frontiers = last_blk
            .tree_state_checkpoint
            .as_ref()
            .ok_or_else(|| PostgresStoreError::InvalidRequest {
                reason: format!(
                    "live replacement tip {} requires a tree_state_checkpoint",
                    last_rep.height.value()
                ),
            })?
            .frontiers
            .clone();
        let next_epoch = ChainEpoch {
            id: ChainEpochId::new(self.visible_epoch.id.value().saturating_add(1)),
            network: self.network,
            visible_tip_height: last_rep.height,
            visible_tip_hash: last_rep.block_hash,
            settled_tip_height: self.visible_epoch.settled_tip_height,
            settled_tip_hash: self.visible_epoch.settled_tip_hash,
            artifact_schema_version: CURRENT_ARTIFACT_SCHEMA,
            tip_metadata: last_blk.tip_metadata,
            created_at,
        };
        Ok((
            first_parent_hash,
            prepared_blocks,
            all_roots,
            next_epoch,
            next_frontiers,
        ))
    }

    fn encode_reorg_event_payload(
        &self,
        first_replaced_height: BlockHeight,
        next_epoch: &ChainEpoch,
    ) -> Result<Vec<u8>, PostgresStoreError> {
        let old_tip_h = self.visible_epoch.visible_tip_height;
        PersistedChainEventRecord {
            event_kind: EVENT_KIND_REVERTED,
            visible_epoch_id: next_epoch.id.value(),
            visible_tip_height: next_epoch.visible_tip_height.value(),
            visible_tip_hash: next_epoch.visible_tip_hash.as_bytes(),
            settled_tip_height: next_epoch.settled_tip_height.value(),
            settled_tip_hash: next_epoch.settled_tip_hash.as_bytes(),
            created_at_ms: next_epoch.created_at.value(),
            sapling_tree_size: next_epoch.tip_metadata.sapling_commitment_tree_size,
            orchard_tree_size: next_epoch.tip_metadata.orchard_commitment_tree_size,
            ironwood_tree_size: next_epoch.tip_metadata.ironwood_commitment_tree_size,
            range_start: first_replaced_height.value(),
            range_end: next_epoch.visible_tip_height.value(),
            locator_entries: vec![(
                next_epoch.visible_tip_height.value(),
                next_epoch.visible_tip_hash.as_bytes(),
            )],
            reverted_epoch_id: Some(self.visible_epoch.id.value()),
            reverted_tip_height: Some(old_tip_h.value()),
            reverted_tip_hash: Some(self.visible_epoch.visible_tip_hash.as_bytes()),
            reverted_settled_height: Some(self.visible_epoch.settled_tip_height.value()),
            reverted_settled_hash: Some(self.visible_epoch.settled_tip_hash.as_bytes()),
            reverted_created_at_ms: Some(self.visible_epoch.created_at.value()),
            reverted_sapling_size: Some(
                self.visible_epoch.tip_metadata.sapling_commitment_tree_size,
            ),
            reverted_orchard_size: Some(
                self.visible_epoch.tip_metadata.orchard_commitment_tree_size,
            ),
            reverted_ironwood_size: Some(
                self.visible_epoch
                    .tip_metadata
                    .ironwood_commitment_tree_size,
            ),
            reverted_range_end: Some(old_tip_h.value()),
        }
        .encode_json()
    }

    /// Prunes retained chain events strictly below `new_oldest_retained_sequence`.
    pub async fn prune_events_before(
        &mut self,
        new_oldest_retained_sequence: u64,
    ) -> Result<(), PostgresStoreError> {
        let floor = new_oldest_retained_sequence.min(self.visible_event_sequence.max(1));
        if floor <= self.oldest_retained_event_sequence {
            return Ok(());
        }
        let schema = self.pool.schema_name().to_owned();
        let owner_id = self.owner_id.clone();
        let term = self.lease_term;
        let ttl = self.lease_ttl;
        let floor_i64 = u64_to_i64(floor, "oldest_retained_event_sequence")?;
        self.pool
            .with_write_transaction("pruning canonical chain_event rows", move |txn| Box::pin(async move {
                verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl).await?;
                for (table, col) in [
                    ("chain_event", "event_sequence"),
                    ("displaced_block", "displacement_event_sequence"),
                    ("displaced_root", "displacement_event_sequence"),
                ] {
                    txn.execute_typed(
                        &format!("DELETE FROM {schema}.{table} WHERE {col} < $1"),
                        &[(&floor_i64, Type::INT8)],
                    )
                    .await
                    .map_err(|err| PostgresStoreError::sql("deleting pruned chain_event rows", &err))?;
                }
                txn.execute_typed(
                    &format!(
                        "UPDATE {schema}.store_metadata SET oldest_retained_event_sequence = $1, updated_at = clock_timestamp() WHERE id = 1"
                    ),
                    &[(&floor_i64, Type::INT8)],
                )
                .await
                .map_err(|err| PostgresStoreError::sql("updating event retention floor", &err))?;
                Ok((txn, ()))
            }))
            .await?;
        self.oldest_retained_event_sequence = floor;
        Ok(())
    }

    /// Prunes retained chain events whose committed epoch predates `cutoff`.
    pub async fn prune_events_older_than(
        &mut self,
        cutoff: UnixTimestampMillis,
    ) -> Result<(), PostgresStoreError> {
        let schema = self.pool.schema_name();
        let cutoff_ms = u64_to_i64(cutoff.value(), "event_retention_cutoff_ms")?;
        let sql = format!(
            "SELECT COALESCE(MAX(ce.event_sequence), 0) \
             FROM {schema}.chain_event ce \
             JOIN {schema}.chain_epoch ep ON ep.epoch_id = ce.epoch_id \
             WHERE ep.created_at_ms < $1"
        );
        let Some(row) = self
            .pool
            .query_typed_opt(
                "finding expired chain_event retention floor",
                &sql,
                &[(&cutoff_ms, Type::INT8)],
            )
            .await?
        else {
            return Ok(());
        };
        let expired_max = i64_to_u64(
            row.get(0),
            ArtifactFamily::BlockHeader,
            "expired_event_sequence",
        )?;
        if expired_max > 0 {
            self.prune_events_before(expired_max.saturating_add(1))
                .await?;
        }
        Ok(())
    }
}

struct LiveReplacementTxnInput {
    first_replaced_height: BlockHeight,
    first_parent_hash: BlockHash,
    prepared_blocks: Vec<PreparedBlockRows>,
    all_roots: Vec<CanonicalBuildSubtreeRoot>,
    next_epoch: ChainEpoch,
    next_visible_seq_digest: CanonicalBlockFactsSequenceDigest,
    next_event_seq: u64,
    next_frontiers_bytes: Vec<u8>,
    event_payload: Vec<u8>,
    created_at: UnixTimestampMillis,
}

async fn verify_replacement_parent_txn(
    txn: &Transaction<'_>,
    schema: &str,
    first_replaced_height: BlockHeight,
    expected_parent_hash: BlockHash,
) -> Result<(), PostgresStoreError> {
    let pred_h = first_replaced_height.value().saturating_sub(1);
    let stored_hash = if pred_h == 0 {
        let row = txn
            .query_typed_opt(
                &format!(
                    "SELECT history_predecessor_hash FROM {schema}.store_metadata WHERE id = 1"
                ),
                &[],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("reading predecessor hash for reorg", &err))?
            .ok_or_else(|| PostgresStoreError::StoreNotReady {
                schema: schema.to_owned(),
            })?;
        slice_to_array32(
            row.get::<_, &[u8]>(0),
            ArtifactFamily::BlockHeader,
            "history_predecessor_hash",
        )?
    } else {
        let pred_i64 = i64::from(pred_h);
        let row = txn
            .query_typed_opt(
                &format!("SELECT block_hash FROM {schema}.block_header WHERE height = $1"),
                &[(&pred_i64, Type::INT8)],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("reading parent header for reorg", &err))?
            .ok_or_else(|| PostgresStoreError::InvalidRequest {
                reason: format!("missing canonical parent header at height {pred_h} for reorg"),
            })?;
        slice_to_array32(
            row.get::<_, &[u8]>(0),
            ArtifactFamily::BlockHeader,
            "block_hash",
        )?
    };
    if stored_hash != expected_parent_hash.as_bytes() {
        return Err(PostgresStoreError::InvalidRequest {
            reason: format!(
                "replacement start {} parent {:?} != canonical parent hash {:?}",
                first_replaced_height.value(),
                expected_parent_hash,
                BlockHash::from_bytes(stored_hash)
            ),
        });
    }
    Ok(())
}

struct LiveAppendTxnInput {
    prepared: PreparedBlockRows,
    subtree_roots: Vec<CanonicalBuildSubtreeRoot>,
    next_epoch: ChainEpoch,
    next_event_seq: u64,
    next_frontiers_bytes: Vec<u8>,
    next_visible_seq_digest: CanonicalBlockFactsSequenceDigest,
    event_payload: Vec<u8>,
}

struct EpochEventTxnRow {
    epoch_i64: i64,
    visible_h_i64: i64,
    visible_hash: [u8; 32],
    settled_i64: i64,
    settled_hash: [u8; 32],
    evt_seq_i64: i64,
    created_ms: i64,
    event_kind: u8,
    frontiers_bytes: Vec<u8>,
    meta_sizes: Vec<u8>,
    event_payload: Vec<u8>,
    vis_seq_ver: i32,
    vis_seq_cnt: i64,
    vis_seq_bytes: [u8; 32],
}

async fn insert_epoch_and_event_txn(
    txn: &Transaction<'_>,
    schema: &str,
    row: EpochEventTxnRow,
) -> Result<(), PostgresStoreError> {
    // Update `store_metadata` without overwriting the sealed `sequence_digest` columns owned by
    // the background sealer, and read back the current sealed digest for `chain_epoch`.
    let meta_sql = format!(
        "UPDATE {schema}.store_metadata SET \
             visible_epoch_id = $1, visible_tip_height = $2, visible_tip_hash = $3, \
             visible_tip_commitment_sizes = $4, visible_tip_frontiers = $5, \
             visible_event_sequence = $6, settled_tip_height = $7, settled_tip_hash = $8, \
             visible_sequence_digest_version = $9, visible_sequence_block_count = $10, visible_sequence_digest = $11, \
             epoch_created_at_ms = $12, visible_tip_published_at = clock_timestamp(), updated_at = clock_timestamp() \
         WHERE id = 1 \
         RETURNING sequence_digest_version, sequence_block_count, sequence_digest"
    );
    let sealed_row = txn
        .query_typed_one(
            &meta_sql,
            &[
                (&row.epoch_i64, Type::INT8),
                (&row.visible_h_i64, Type::INT8),
                (&row.visible_hash.as_slice(), Type::BYTEA),
                (&row.meta_sizes.as_slice(), Type::BYTEA),
                (&row.frontiers_bytes.as_slice(), Type::BYTEA),
                (&row.evt_seq_i64, Type::INT8),
                (&row.settled_i64, Type::INT8),
                (&row.settled_hash.as_slice(), Type::BYTEA),
                (&row.vis_seq_ver, Type::INT4),
                (&row.vis_seq_cnt, Type::INT8),
                (&row.vis_seq_bytes.as_slice(), Type::BYTEA),
                (&row.created_ms, Type::INT8),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("updating store_metadata epoch", &err))?;
    let seq_ver: i32 = sealed_row.get(0);
    let seq_cnt: i64 = sealed_row.get(1);
    let seq_bytes: Vec<u8> = sealed_row.get(2);

    let epoch_sql = format!(
        "INSERT INTO {schema}.chain_epoch \
         (epoch_id, visible_tip_height, visible_tip_hash, settled_tip_height, settled_tip_hash, event_sequence, created_at_ms, visible_tip_frontiers, sequence_digest_version, sequence_block_count, sequence_digest, visible_sequence_digest_version, visible_sequence_block_count, visible_sequence_digest) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)"
    );
    txn.execute_typed(
        &epoch_sql,
        &[
            (&row.epoch_i64, Type::INT8),
            (&row.visible_h_i64, Type::INT8),
            (&row.visible_hash.as_slice(), Type::BYTEA),
            (&row.settled_i64, Type::INT8),
            (&row.settled_hash.as_slice(), Type::BYTEA),
            (&row.evt_seq_i64, Type::INT8),
            (&row.created_ms, Type::INT8),
            (&row.frontiers_bytes.as_slice(), Type::BYTEA),
            (&seq_ver, Type::INT4),
            (&seq_cnt, Type::INT8),
            (&seq_bytes.as_slice(), Type::BYTEA),
            (&row.vis_seq_ver, Type::INT4),
            (&row.vis_seq_cnt, Type::INT8),
            (&row.vis_seq_bytes.as_slice(), Type::BYTEA),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting chain_epoch", &err))?;

    let event_sql = format!(
        "INSERT INTO {schema}.chain_event (event_sequence, event_kind, epoch_id, payload_bytes) VALUES ($1,$2,$3,$4)"
    );
    txn.execute_typed(
        &event_sql,
        &[
            (&row.evt_seq_i64, Type::INT8),
            (&i16::from(row.event_kind), Type::INT2),
            (&row.epoch_i64, Type::INT8),
            (&row.event_payload.as_slice(), Type::BYTEA),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting chain_event", &err))?;
    Ok(())
}

type PreparedReplacementState = (
    BlockHash,
    Vec<PreparedBlockRows>,
    Vec<CanonicalBuildSubtreeRoot>,
    ChainEpoch,
    zinder_core::CommitmentTreeFrontiers,
);

#[derive(Clone, Copy)]
struct DisplacementArchiveTarget {
    first_replaced_height: i64,
    displacement_seq: i64,
    displacement_epoch_id: u64,
    displaced_at_ms: i64,
}

async fn archive_displaced_rows_txn(
    txn: &Transaction<'_>,
    schema: &str,
    target: DisplacementArchiveTarget,
) -> Result<(), PostgresStoreError> {
    let sql = format!(
        "SELECT l.height, l.block_hash, l.canonical_replay_bytes, l.raw_block_bytes, c.frontiers_bytes \
         FROM {schema}.live_tail_block l \
         LEFT JOIN {schema}.tree_state_checkpoint c ON c.height = l.height \
         WHERE l.height >= $1 ORDER BY l.height ASC"
    );
    let rows = txn
        .query_typed(&sql, &[(&target.first_replaced_height, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("reading displaced live_tail rows", &err))?;

    let displaced_at_u64 = i64_to_u64(
        target.displaced_at_ms,
        ArtifactFamily::CompactBlock,
        "displaced_at_ms",
    )?;
    for row in rows {
        archive_single_displaced_row_txn(
            txn,
            schema,
            &row,
            target.displacement_seq,
            (target.displacement_epoch_id, displaced_at_u64),
        )
        .await?;
    }
    Ok(())
}

async fn archive_single_displaced_row_txn(
    txn: &Transaction<'_>,
    schema: &str,
    row: &tokio_postgres::Row,
    displacement_seq: i64,
    epoch_and_time_ms: (u64, u64),
) -> Result<(), PostgresStoreError> {
    let (displacement_epoch_id, displaced_at_u64) = epoch_and_time_ms;
    let height_i64: i64 = row.get(0);
    let height = BlockHeight::new(i64_to_u32(
        height_i64,
        ArtifactFamily::CompactBlock,
        "height",
    )?);
    let block_hash = slice_to_array32(
        row.get::<_, &[u8]>(1),
        ArtifactFamily::CompactBlock,
        "block_hash",
    )?;
    let (summary_bytes, detail_bytes, final_roots) = encode_displaced_row_payloads(
        row,
        height,
        block_hash,
        displacement_epoch_id,
        displaced_at_u64,
    )?;

    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.displaced_block \
             (displacement_event_sequence, block_height, block_hash, summary_payload, detail_payload) \
             VALUES ($1,$2,$3,$4,$5)"
        ),
        &[
            (&displacement_seq, Type::INT8),
            (&height_i64, Type::INT8),
            (&block_hash.as_slice(), Type::BYTEA),
            (&summary_bytes.as_slice(), Type::BYTEA),
            (&detail_bytes.as_slice(), Type::BYTEA),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting displaced_block archive", &err))?;

    if let Some(roots) = final_roots {
        insert_displaced_roots_txn(txn, schema, displacement_seq, height_i64, roots).await?;
    }
    Ok(())
}

type BaselineEpochSetup = (
    ChainEpoch,
    PersistedActivationJournal,
    CanonicalActivationSchedule,
    String,
);

type DisplacedPayloads = (
    Vec<u8>,
    Vec<u8>,
    Option<zinder_core::BlockFinalNoteCommitmentRoots>,
);

fn encode_displaced_row_payloads(
    row: &tokio_postgres::Row,
    height: BlockHeight,
    block_hash: [u8; 32],
    displacement_epoch_id: u64,
    displaced_at_u64: u64,
) -> Result<DisplacedPayloads, PostgresStoreError> {
    let replay_bytes: Vec<u8> = row.get(2);
    let raw_block_bytes: Option<Vec<u8>> = row.get(3);
    let frontiers_bytes: Option<Vec<u8>> = row.get(4);
    let facts = decode_canonical_block_replay(&replay_bytes)
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()))?
        .into_facts();

    let final_roots = frontiers_bytes
        .as_deref()
        .map(|b| decode_frontiers_bytes(b, ArtifactFamily::CompactBlock))
        .transpose()?
        .map(|f| {
            f.final_note_commitment_roots(BlockId::new(height, BlockHash::from_bytes(block_hash)))
        });

    let coinbase_outputs = facts
        .transactions
        .first()
        .into_iter()
        .flat_map(|coinbase| &coinbase.transparent_outputs)
        .map(PersistedCoinbaseOutput::from)
        .collect();
    let tx_ids = facts
        .transactions
        .iter()
        .map(|tx| tx.public_facts.transaction_id.as_bytes())
        .collect();

    let summary_bytes = serde_json::to_vec(&PersistedDisplacedSummary {
        block_hash,
        header_bytes: encode_block_header_bytes(&facts.block_header),
        transaction_ids: tx_ids,
        coinbase_outputs,
        displacement_epoch_id,
        displaced_at_ms: displaced_at_u64,
    })
    .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()))?;

    let raw_roots = final_roots.map(|r| {
        (
            r.block_hash.as_bytes(),
            r.sapling
                .map(zinder_core::FinalNoteCommitmentRoot::as_bytes),
            r.orchard
                .map(zinder_core::FinalNoteCommitmentRoot::as_bytes),
            r.ironwood
                .map(zinder_core::FinalNoteCommitmentRoot::as_bytes),
        )
    });
    let detail_bytes = serde_json::to_vec(&PersistedDisplacedDetail {
        canonical_replay_bytes: replay_bytes,
        raw_block_bytes,
        final_roots: raw_roots,
        displacement_epoch_id,
        displaced_at_ms: displaced_at_u64,
    })
    .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()))?;
    Ok((summary_bytes, detail_bytes, final_roots))
}

async fn insert_displaced_roots_txn(
    txn: &Transaction<'_>,
    schema: &str,
    displacement_seq: i64,
    height_i64: i64,
    roots: zinder_core::BlockFinalNoteCommitmentRoots,
) -> Result<(), PostgresStoreError> {
    let block_hash = roots.block_hash.as_bytes();
    for (proto, root_opt) in [
        (ShieldedProtocol::Sapling, roots.sapling),
        (ShieldedProtocol::Orchard, roots.orchard),
        (ShieldedProtocol::Ironwood, roots.ironwood),
    ] {
        if let Some(root) = root_opt {
            let p_i16 = protocol_to_i16(proto)?;
            let r_bytes = root.as_bytes();
            txn.execute_typed(
                &format!(
                    "INSERT INTO {schema}.displaced_root \
                     (final_root_bytes, protocol, displacement_event_sequence, block_height, block_hash) \
                     VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING"
                ),
                &[
                    (&r_bytes.as_slice(), Type::BYTEA),
                    (&p_i16, Type::INT2),
                    (&displacement_seq, Type::INT8),
                    (&height_i64, Type::INT8),
                    (&block_hash.as_slice(), Type::BYTEA),
                ],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("inserting displaced_root index", &err))?;
        }
    }
    Ok(())
}

async fn delete_suffix_from_height_txn(
    txn: &Transaction<'_>,
    schema: &str,
    from_height: i64,
    light_client_proofs: bool,
) -> Result<(), PostgresStoreError> {
    let proof_table = light_client_proofs.then_some("light_client_proof");
    for table in [
        "live_tail_block",
        "block_header",
        "transaction_location",
        "tree_state_checkpoint",
        "block_spent_output",
        "block_spent_output_script",
        #[cfg(zinder_migration_rehearsal)]
        crate::schema::REHEARSAL_TABLE,
    ]
    .into_iter()
    .chain(proof_table)
    {
        let col = if table == "transaction_location" {
            "block_height"
        } else {
            "height"
        };
        txn.execute_typed(
            &format!("DELETE FROM {schema}.{table} WHERE {col} >= $1"),
            &[(&from_height, Type::INT8)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("deleting displaced suffix", &err))?;
    }
    txn.execute_typed(
        &format!("DELETE FROM {schema}.subtree_root WHERE completing_height >= $1"),
        &[(&from_height, Type::INT8)],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("deleting displaced subtree_roots", &err))?;
    Ok(())
}

#[derive(Clone, Debug, Default)]
struct WriterInstance {
    id: Option<String>,
    claim: FenceClaim,
}

#[derive(Clone, Debug, Default)]
enum FenceClaim {
    #[default]
    Initial,
    Vacant,
    Observed {
        term: i64,
        instance_id: String,
    },
    Held,
}

fn new_instance_id() -> Result<String, PostgresStoreError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|source| PostgresStoreError::Config {
        reason: format!("failed to generate postgres writer instance UUID: {source}"),
    })?;
    // UUIDv4 version and variant bits.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(hex::encode(bytes))
}

impl WriterInstance {
    /// Claims the fence in `txn`.
    ///
    /// The first observation locks the fence row `FOR UPDATE`, so it waits
    /// for a transaction that holds the row, such as a schema owner ending
    /// the lease term, and observes the term that transaction committed. An
    /// observation taken before such a commit would make the claim fail as
    /// if another writer held the fence.
    /// Reads and locks `canonical_writer_fence` row 1, returning whether a
    /// different owner currently holds an unexpired lease.
    async fn observe_fence_row(
        &mut self,
        txn: &Transaction<'_>,
        schema: &str,
        owner: &str,
    ) -> Result<bool, PostgresStoreError> {
        let row = txn
            .query_typed_opt(
                &format!(
                    "SELECT lease_term, instance_id::text, owner_id, \
                     (lease_expires_at >= clock_timestamp()) AS active \
                     FROM {schema}.canonical_writer_fence WHERE id = 1 FOR UPDATE"
                ),
                &[],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("observing writer fence", &err))?;
        let mut active_other_owner = false;
        self.claim = row.map_or(FenceClaim::Vacant, |row| {
            let observed_owner: String = row.get(2);
            let observed_active: bool = row.get(3);
            active_other_owner = observed_active && observed_owner != owner;
            FenceClaim::Observed {
                term: row.get(0),
                instance_id: row.get(1),
            }
        });
        Ok(active_other_owner)
    }

    /// Claims the fence in `txn`.
    ///
    /// The first observation locks the fence row `FOR UPDATE`, so it waits
    /// for a transaction that holds the row, such as a schema owner ending
    /// the lease term, and observes the term that transaction committed. An
    /// observation taken before such a commit would make the claim fail as
    /// if another writer held the fence.
    async fn claim_fence(
        &mut self,
        txn: &Transaction<'_>,
        schema: &str,
        (owner, ttl_secs): (&str, f64),
    ) -> Result<u64, PostgresStoreError> {
        // Save the comparison before sending any write. Even RETURNING can be lost.
        let active_other_owner = if matches!(self.claim, FenceClaim::Initial) {
            self.observe_fence_row(txn, schema, owner).await?
        } else {
            false
        };
        let id: &String = match &mut self.id {
            Some(id) => id,
            None => self.id.insert(new_instance_id()?),
        };
        if matches!(self.claim, FenceClaim::Vacant)
            && let Some(row) = txn
                .query_typed_opt(
                    &format!(
                        "INSERT INTO {schema}.canonical_writer_fence
                             (id, owner_id, instance_id, lease_term, lease_expires_at)
                         VALUES (1, $1, $3::text::uuid, 1, clock_timestamp() + make_interval(secs => $2))
                         ON CONFLICT (id) DO NOTHING RETURNING lease_term"
                    ),
                    &[(&owner, Type::TEXT), (&ttl_secs, Type::FLOAT8), (id, Type::TEXT)],
                )
                .await
                .map_err(|err| PostgresStoreError::sql("inserting writer fence", &err))?
        {
            return i64_to_u64(row.get(0), ArtifactFamily::BlockHeader, "lease_term");
        }

        let (previous_term, previous_id) = match &self.claim {
            FenceClaim::Observed { term, instance_id } => (Some(*term), Some(instance_id.as_str())),
            FenceClaim::Initial | FenceClaim::Vacant | FenceClaim::Held => (None, None),
        };
        let row = txn
            .query_typed_opt(
                &format!(
                    "UPDATE {schema}.canonical_writer_fence
                     SET lease_term = lease_term + 1,
                         owner_id = $1, instance_id = $3::text::uuid,
                         lease_expires_at = clock_timestamp() + make_interval(secs => $2),
                         fenced_at = clock_timestamp()
                     WHERE id = 1 AND (
                         (owner_id = $1 AND instance_id = $3::text::uuid)
                         OR (lease_term = $4 AND instance_id = $5::text::uuid
                             AND (owner_id = $1 OR lease_expires_at < clock_timestamp())))
                     RETURNING lease_term"
                ),
                &[
                    (&owner, Type::TEXT),
                    (&ttl_secs, Type::FLOAT8),
                    (id, Type::TEXT),
                    (&previous_term, Type::INT8),
                    (&previous_id, Type::TEXT),
                ],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("acquiring writer fence", &err))?
            .ok_or_else(|| {
                let reason = if active_other_owner {
                    crate::error::ACTIVE_CANONICAL_FENCE_HELD_REASON
                } else {
                    "canonical writer fence changed or is held by another owner"
                };
                PostgresStoreError::WriterFenceLost {
                    expected_term: 0,
                    reason: reason.to_owned(),
                }
            })?;
        i64_to_u64(row.get(0), ArtifactFamily::BlockHeader, "lease_term")
    }
}

async fn acquire_writer_fence(
    pool: &PostgresClientPool,
    owner_id: &str,
    lease_ttl: Duration,
    instance: Arc<tokio::sync::Mutex<WriterInstance>>,
    (purpose, network, admitted): (WriterPurpose, Network, AdmittedSchema),
) -> Result<u64, PostgresStoreError> {
    let schema = validate_schema_name(pool.schema_name())?.to_owned();
    let owner = owner_id.to_owned();
    let ttl_secs = lease_ttl.as_secs_f64().max(1.0);
    let instance = instance.lock_owned().await;
    let (term, mut instance) = pool
        .with_write_transaction("acquiring canonical_writer_fence lease", move |txn| {
            Box::pin(async move {
                let mut instance = instance;
                // Stage the claim until the transaction is ready to commit.
                // A recheck that refuses, or a caller that drops the open
                // while a statement runs, ends a transaction that never
                // commits, so its observation describes no write of this
                // instance. Saving it would bind the next open to a term the
                // owner may end since.
                let mut staged = (*instance).clone();
                let claimed = async {
                    let term = staged
                        .claim_fence(&txn, &schema, (&owner, ttl_secs))
                        .await?;
                    // The claim holds the fence row, so every statement here
                    // sees each owner step that took the fence before it.
                    canonical_admission::recheck_writer_in_txn(&txn, &schema, network, admitted)
                        .await?;
                    verify_required_tables_present_in_txn(&txn, &schema).await?;
                    if purpose == WriterPurpose::Construct {
                        // A store that construction must refuse keeps its term.
                        let network = zinder_core::wire::encode_zinder_native_chain_name(network);
                        check_construction_reset(&txn, &schema, network).await?;
                    }
                    Ok(term)
                }
                .await;
                // A lost connection is when a replacement of this writer
                // starts, so the retry keeps the observation and cannot
                // displace a writer that claimed the fence after it.
                if claimed
                    .as_ref()
                    .is_err_and(PostgresStoreError::is_connection_failure)
                {
                    *instance = staged.clone();
                }
                let term = claimed?;
                // Only the commit remains, and its outcome can be lost after
                // the server applies it, so a retry keeps this observation.
                *instance = staged;
                Ok((txn, (term, instance)))
            })
        })
        .await?;
    instance.claim = FenceClaim::Held;
    drop(instance);
    Ok(term)
}

pub(crate) async fn verify_and_renew_fence_txn(
    txn: &Transaction<'_>,
    schema: &str,
    owner_id: &str,
    lease_term: u64,
    lease_ttl: Duration,
) -> Result<(), PostgresStoreError> {
    let term_i64 = u64_to_i64(lease_term, "lease_term")?;
    let ttl_secs = lease_ttl.as_secs_f64().max(1.0);
    let sql = format!(
        "UPDATE {schema}.canonical_writer_fence \
         SET lease_expires_at = clock_timestamp() + make_interval(secs => $1), \
             fenced_at = clock_timestamp() \
         WHERE id = 1 AND owner_id = $2 AND lease_term = $3 \
           AND lease_expires_at >= clock_timestamp()"
    );
    let updated = txn
        .execute_typed(
            &sql,
            &[
                (&ttl_secs, Type::FLOAT8),
                (&owner_id, Type::TEXT),
                (&term_i64, Type::INT8),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("verifying writer fence", &err))?;
    if updated == 0 {
        return Err(PostgresStoreError::WriterFenceLost {
            expected_term: lease_term,
            reason: "canonical writer fence expired or was preempted".to_owned(),
        });
    }
    Ok(())
}

async fn release_after_error<T>(
    pool: &PostgresClientPool,
    owner_id: &str,
    term: u64,
    outcome: Result<T, PostgresStoreError>,
) -> Result<T, PostgresStoreError> {
    if outcome.is_err()
        && let Err(error) = release_writer_fence(pool, owner_id, term).await
    {
        tracing::warn!(%error, "could not release PostgreSQL writer leases after admission failure");
    }
    outcome
}

async fn release_writer_fence(
    pool: &PostgresClientPool,
    owner_id: &str,
    lease_term: u64,
) -> Result<(), PostgresStoreError> {
    const OPERATION: &str = "releasing PostgreSQL writer leases";
    let schema = pool.schema_name().to_owned();
    let owner_id = owner_id.to_owned();
    let term = u64_to_i64(lease_term, "lease_term")?;
    let release = pool.with_write_transaction(OPERATION, move |txn| {
        Box::pin(async move {
            txn.execute_typed(
                &format!(
                    "WITH released AS (
                        UPDATE {schema}.canonical_writer_fence
                        SET lease_expires_at = clock_timestamp() - interval '1 millisecond'
                        WHERE id = 1 AND owner_id = $1 AND lease_term = $2
                        RETURNING owner_id
                    )
                    UPDATE {schema}.mempool_writer_state
                    SET heartbeat_expires_at = clock_timestamp() - interval '1 millisecond',
                        certification_lost_at = CASE WHEN certified_tip_height IS NOT NULL
                            THEN clock_timestamp() ELSE certification_lost_at END,
                        certified_tip_height = NULL, certified_tip_hash = NULL
                    WHERE id = 1 AND writer_identity = (SELECT owner_id FROM released)"
                ),
                &[(&owner_id, Type::TEXT), (&term, Type::INT8)],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("releasing PostgreSQL writer leases", &err))?;
            Ok((txn, ()))
        })
    });
    tokio::time::timeout(WRITER_LEASE_RELEASE_TIMEOUT, release)
        .await
        .map_err(|_| PostgresStoreError::WriteDeadlineElapsed {
            operation: OPERATION,
        })?
}

struct LiveTailPrune {
    batch: i64,
    fast_batches: u8,
    pending: bool,
}

impl Default for LiveTailPrune {
    fn default() -> Self {
        Self {
            batch: 64,
            fast_batches: 0,
            pending: true,
        }
    }
}

impl LiveTailPrune {
    pub(super) fn mark_pending(&mut self) {
        self.pending = true;
    }

    pub(super) const fn is_pending(&self) -> bool {
        self.pending
    }

    // Construction can continue after progress or a smaller limit. A live
    // append allows one smaller retry under the same fence lock.
    async fn step(
        &mut self,
        pool: &PostgresClientPool,
        (owner_id, term): (&str, u64),
        baseline_end_exclusive: Option<i64>,
        attempts: u8,
    ) -> bool {
        self.step_fenced(pool, (owner_id, term), baseline_end_exclusive, attempts)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "could not prune the sealed PostgreSQL live tail");
                false
            })
    }

    pub(super) async fn step_fenced(
        &mut self,
        pool: &PostgresClientPool,
        (owner_id, term): (&str, u64),
        baseline_end_exclusive: Option<i64>,
        attempts: u8,
    ) -> Result<bool, PostgresStoreError> {
        if !self.pending {
            return Ok(false);
        }
        let schema = pool.schema_name().to_owned();
        let owner_id = owner_id.to_owned();
        let limit = self.batch;
        let max_statement_time = pool.statement_timeout().min(MAX_PRUNE_STATEMENT_TIME);
        let outcome = pool
            .with_write_transaction("pruning sealed live tail", move |mut txn| {
                Box::pin(async move {
                    let fence = SharedFence {
                        schema: &schema,
                        owner: &owner_id,
                        term,
                    };
                    let lease_remaining =
                        lock_shared_fence(&txn, &fence, max_statement_time).await?;
                    let deadline = Instant::now() + lease_remaining.min(LIVE_APPEND_PRUNE_BUDGET);
                    let batch = prune_under_fence(
                        &mut txn,
                        &fence,
                        baseline_end_exclusive,
                        limit,
                        (deadline, attempts, max_statement_time),
                    )
                    .await?;
                    Ok((txn, batch))
                })
            })
            .await;
        match outcome {
            Ok((batch, pruned)) => {
                if batch < self.batch || pruned.is_none() {
                    self.fast_batches = 0;
                }
                self.batch = batch;
                if let Some(pruned) = pruned {
                    self.pending = pruned.pending;
                    self.record_success(pruned.removed == batch, pruned.elapsed);
                    Ok(pruned.removed > 0 && pruned.pending)
                } else {
                    Ok(batch < limit)
                }
            }
            Err(error @ PostgresStoreError::WriterFenceLost { .. }) => {
                self.fast_batches = 0;
                Err(error)
            }
            Err(error) => {
                self.fast_batches = 0;
                tracing::warn!(%error, "could not prune the sealed PostgreSQL live tail");
                Ok(false)
            }
        }
    }

    fn record_success(&mut self, full_batch: bool, delete_time: Duration) {
        if !full_batch || delete_time > FAST_LIVE_TAIL_PRUNE {
            self.fast_batches = 0;
            return;
        }
        self.fast_batches += 1;
        if self.fast_batches == FAST_PRUNES_BEFORE_GROWTH {
            self.batch = (self.batch + 1).min(MAX_LIVE_TAIL_PRUNE_BATCH);
            self.fast_batches = 0;
        }
    }
}

/// A writer's fence, which a background transaction locks without renewing
/// the lease.
pub(crate) struct SharedFence<'a> {
    pub(crate) schema: &'a str,
    pub(crate) owner: &'a str,
    pub(crate) term: u64,
}

impl SharedFence<'_> {
    fn lost(&self) -> PostgresStoreError {
        PostgresStoreError::WriterFenceLost {
            expected_term: self.term,
            reason: "canonical writer fence expired or was preempted".to_owned(),
        }
    }
}

/// Locks `fence` until `txn` ends and returns the lease time left, or fails
/// with [`PostgresStoreError::WriterFenceLost`] when the lease expired or
/// another owner or term holds the fence.
///
/// The lock orders `txn` with the writer's block commits, replacements, and
/// renewals, which wait for it. From the lock on, the server ends each later
/// statement of `txn`, and the session after each pause between statements,
/// at `step` or an eighth of the lease time left, whichever is shorter, so
/// the lock ends even when the caller stops responding.
pub(crate) async fn lock_shared_fence(
    txn: &Transaction<'_>,
    fence: &SharedFence<'_>,
    step: Duration,
) -> Result<Duration, PostgresStoreError> {
    let schema = fence.schema;
    let term_i64 = u64_to_i64(fence.term, "lease_term")?;
    let step_ms = i64::try_from(step.as_millis()).unwrap_or(i64::MAX);
    txn.batch_execute("SET LOCAL lock_timeout = '4s'")
        .await
        .map_err(|error| {
            PostgresStoreError::sql("setting the writer fence lock timeout", &error)
        })?;
    // Check expiry after acquiring the lock. FOR SHARE excludes even non-key
    // updates, including a replacement writer's change of owner and term.
    // The limits take effect in the statement that takes the lock, so no
    // pause after it goes unbounded.
    let row = txn.query_typed_opt(
        &format!("WITH locked AS MATERIALIZED (
            SELECT lease_expires_at FROM {schema}.canonical_writer_fence
            WHERE id = 1 AND owner_id = $1 AND lease_term = $2 FOR SHARE
        ), lease AS MATERIALIZED (
            SELECT GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (lease_expires_at - clock_timestamp())) * 1000))::BIGINT AS left_ms
            FROM locked
        ), step AS (
            SELECT left_ms, GREATEST(1, LEAST($3, left_ms / 8))::TEXT AS ms FROM lease
        )
        SELECT left_ms,
            set_config('statement_timeout', ms, true),
            set_config('idle_in_transaction_session_timeout', ms, true)
        FROM step"),
        &[
            (&fence.owner, Type::TEXT),
            (&term_i64, Type::INT8),
            (&step_ms, Type::INT8),
        ],
    ).await.map_err(|error| PostgresStoreError::sql("locking the writer fence", &error))?;
    let remaining_ms = row.map_or(0, |row| row.get::<_, i64>(0));
    if remaining_ms == 0 {
        return Err(fence.lost());
    }
    Ok(Duration::from_millis(
        u64::try_from(remaining_ms).unwrap_or(0),
    ))
}

struct PrunedLiveTail {
    removed: i64,
    pending: bool,
    elapsed: Duration,
}

async fn prune_under_fence(
    txn: &mut Transaction<'_>,
    fence: &SharedFence<'_>,
    baseline_end_exclusive: Option<i64>,
    mut batch: i64,
    (deadline, attempts, max_statement_time): (Instant, u8, Duration),
) -> Result<(i64, Option<PrunedLiveTail>), PostgresStoreError> {
    for attempt in 0..attempts {
        let savepoint = txn.transaction().await.map_err(|error| {
            PostgresStoreError::sql("starting live tail prune savepoint", &error)
        })?;
        let remaining = deadline
            .saturating_duration_since(Instant::now())
            .saturating_sub(PRUNE_FINISH_MARGIN);
        let timeout_ms = remaining
            .as_millis()
            .min(max_statement_time.as_millis().max(1));
        if timeout_ms == 0 || (attempt > 0 && remaining < MIN_PRUNE_RETRY_TIME) {
            savepoint.rollback().await.map_err(|error| {
                PostgresStoreError::sql("closing unused live tail prune savepoint", &error)
            })?;
            break;
        }
        match prune_live_tail_batch(&savepoint, fence, baseline_end_exclusive, batch, timeout_ms)
            .await
        {
            Ok(pruned) => {
                savepoint.commit().await.map_err(|error| {
                    PostgresStoreError::sql("releasing live tail prune savepoint", &error)
                })?;
                return Ok((batch, Some(pruned)));
            }
            Err(PostgresStoreError::Sql {
                operation: DELETE_SEALED_LIVE_TAIL,
                code: Some(code),
                ..
            }) if code == tokio_postgres::error::SqlState::QUERY_CANCELED.code() => {
                savepoint.rollback().await.map_err(|error| {
                    PostgresStoreError::sql("rolling back live tail prune savepoint", &error)
                })?;
                let smaller = (batch / 2).max(1);
                tracing::warn!(
                    batch,
                    next_batch_rows = smaller,
                    "sealed PostgreSQL live tail delete timed out"
                );
                if smaller == batch {
                    break;
                }
                batch = smaller;
            }
            Err(error) => return Err(error),
        }
    }
    Ok((batch, None))
}

async fn prune_live_tail_batch(
    txn: &Transaction<'_>,
    fence: &SharedFence<'_>,
    baseline_end_exclusive: Option<i64>,
    limit: i64,
    timeout_ms: u128,
) -> Result<PrunedLiveTail, PostgresStoreError> {
    // Use a server timeout so budget expiry never abandons a running DELETE.
    txn.batch_execute(&format!("SET LOCAL statement_timeout = '{timeout_ms}ms'"))
        .await
        .map_err(|error| PostgresStoreError::sql("setting live tail prune timeout", &error))?;
    let started = Instant::now();
    let schema = fence.schema;
    let term_i64 = u64_to_i64(fence.term, "lease_term")?;
    // The pending check shares the DELETE snapshot, so exclude the rows it returns.
    let row = txn
        .query_typed_one(
            &format!(
                "WITH cutoff AS MATERIALIZED (
            SELECT COALESCE($1, (SELECT start_height FROM {schema}.settled_segment_catalog
                                 ORDER BY end_height DESC LIMIT 1)) AS height
        ), batch AS (
            SELECT height FROM {schema}.live_tail_block
            WHERE height < (SELECT height FROM cutoff)
            ORDER BY height LIMIT $2 FOR UPDATE SKIP LOCKED
        ), deleted AS (
            DELETE FROM {schema}.live_tail_block AS tail
            USING batch, {schema}.canonical_writer_fence AS fence
            WHERE tail.height = batch.height
              AND fence.id = 1 AND fence.owner_id = $3 AND fence.lease_term = $4
              AND fence.lease_expires_at > clock_timestamp()
            RETURNING tail.height
        ), removed AS MATERIALIZED (
            SELECT COUNT(*) AS rows FROM deleted
        )
        SELECT removed.rows, EXISTS (
            SELECT 1 FROM {schema}.live_tail_block AS tail
            WHERE tail.height < (SELECT height FROM cutoff)
              AND NOT EXISTS (SELECT 1 FROM deleted WHERE deleted.height = tail.height)
        ), COALESCE(fence.lease_expires_at > clock_timestamp(), FALSE)
        FROM removed LEFT JOIN {schema}.canonical_writer_fence AS fence
          ON fence.id = 1 AND fence.owner_id = $3 AND fence.lease_term = $4"
            ),
            &[
                (&baseline_end_exclusive, Type::INT8),
                (&limit, Type::INT8),
                (&fence.owner, Type::TEXT),
                (&term_i64, Type::INT8),
            ],
        )
        .await
        .map_err(|error| PostgresStoreError::sql(DELETE_SEALED_LIVE_TAIL, &error))?;
    if !row.get::<_, bool>(2) {
        return Err(fence.lost());
    }
    Ok(PrunedLiveTail {
        removed: row.get(0),
        pending: row.get(1),
        elapsed: started.elapsed(),
    })
}

struct FreshConstructionInit<'a> {
    owner_id: &'a str,
    lease_term: u64,
    lease_ttl: Duration,
    plan: &'a CanonicalStoreBuildPlan,
    segment_blocks: u32,
    cursor_auth_key: [u8; 32],
}

async fn reset_for_fresh_construction(
    pool: &PostgresClientPool,
    init: &FreshConstructionInit<'_>,
) -> Result<(), PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    let owner_owned = init.owner_id.to_owned();
    let lease_term = init.lease_term;
    let lease_ttl = init.lease_ttl;
    let net_name =
        zinder_core::wire::encode_zinder_native_chain_name(init.plan.network()).to_owned();
    let ret_str = encode_raw_blob_retention(init.plan.raw_blob_retention()).to_owned();
    let light_client_proofs = init.plan.light_client_proofs();
    let reorg_i32 = u32_to_i32(
        init.plan.reorg_policy().reorg_window_blocks(),
        "reorg_window_blocks",
    )?;
    let first_h = i64::from(init.plan.history_bounds().first_available_height().value());
    let pred = init.plan.history_predecessor();
    let pred_h = i64::from(pred.block_id.height.value());
    let pred_hash = pred.block_id.hash.as_bytes();
    let pred_time = i64::from(pred.block_time_seconds);
    let pred_seed = encode_frontiers_bytes(&pred.frontiers);
    let pred_digest = init.plan.history_predecessor_digest();
    let seg_blocks_i32 = u32_to_i32(init.segment_blocks.max(1), "segment_blocks")?;
    let cursor_auth_key = init.cursor_auth_key;

    pool.with_write_transaction("initializing store_metadata for construction", move |txn| {
        Box::pin(async move {
            verify_and_renew_fence_txn(
                &txn,
                &schema,
                &owner_owned,
                lease_term,
                CONSTRUCTION_RESET_TIMEOUT.saturating_add(lease_ttl),
            )
            .await?;
            check_construction_reset(&txn, &schema, &net_name).await?;
            txn.execute_typed(
                &format!(
                    "UPDATE {schema}.mempool_writer_state
                     SET certification_lost_at = CASE WHEN certified_tip_height IS NOT NULL
                             THEN clock_timestamp() ELSE certification_lost_at END,
                         certified_tip_height = NULL, certified_tip_hash = NULL,
                         heartbeat_expires_at = '-infinity'
                     WHERE id = 1"
                ),
                &[],
            )
            .await
            .map_err(|err| {
                PostgresStoreError::sql("revoking mempool certification for construction", &err)
            })?;
            clear_canonical_tables_txn(&txn, &schema).await?;
            upsert_initial_metadata_txn(
                &txn,
                &schema,
                InitialMetadataRow {
                    net_name,
                    ret_str,
                    light_client_proofs,
                    reorg_i32,
                    first_h,
                    pred_h,
                    pred_hash,
                    pred_time,
                    pred_seed,
                    pred_digest,
                    cursor_auth_key,
                    seg_blocks_i32,
                },
            )
            .await?;
            verify_and_renew_fence_txn(&txn, &schema, &owner_owned, lease_term, lease_ttl).await?;
            Ok((txn, ()))
        })
    })
    .await
}

struct InitialMetadataRow {
    net_name: String,
    ret_str: String,
    light_client_proofs: bool,
    reorg_i32: i32,
    first_h: i64,
    pred_h: i64,
    pred_hash: [u8; 32],
    pred_time: i64,
    pred_seed: Vec<u8>,
    pred_digest: [u8; 32],
    cursor_auth_key: [u8; 32],
    seg_blocks_i32: i32,
}

async fn check_construction_reset(
    txn: &Transaction<'_>,
    schema: &str,
    expected_network: &str,
) -> Result<(), PostgresStoreError> {
    let identity = txn
        .query_typed_opt(
            &format!("SELECT ready, network FROM {schema}.store_metadata WHERE id = 1 FOR UPDATE"),
            &[],
        )
        .await
        .map_err(|err| {
            PostgresStoreError::sql("locking canonical store identity for construction", &err)
        })?;
    if let Some(row) = identity {
        let network: &str = row.get(1);
        if network != expected_network {
            return Err(PostgresStoreError::admission(format!(
                "schema '{schema}' has network '{network}', expected '{expected_network}'"
            )));
        }
        if row.get(0) {
            return Err(PostgresStoreError::StoreAlreadyReady {
                schema: schema.to_owned(),
            });
        }
    } else {
        require_empty_store(txn, schema).await?;
    }

    let missing = txn
        .query_typed(
            "SELECT rel FROM unnest($1::TEXT[]) AS tables(rel)
         WHERE NOT pg_catalog.has_table_privilege(rel, 'TRUNCATE')",
            &[(
                &CONSTRUCTION_RESET_TABLES
                    .map(|table| format!("{schema}.{table}"))
                    .as_slice(),
                Type::TEXT_ARRAY,
            )],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("checking canonical TRUNCATE privileges", &err))?;
    if !missing.is_empty() {
        let names = missing
            .iter()
            .map(|row| row.get::<_, &str>(0))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(PostgresStoreError::admission(format!(
            "writer role requires TRUNCATE on {names}"
        )));
    }
    Ok(())
}

async fn clear_canonical_tables_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let tables = CONSTRUCTION_RESET_TABLES
        .map(|table| format!("{schema}.{table}"))
        .join(", ");
    txn.batch_execute(&format!(
        "SET LOCAL lock_timeout = '5s';
         SET LOCAL statement_timeout = '{}ms';
         TRUNCATE {tables}",
        CONSTRUCTION_RESET_TIMEOUT.as_millis()
    ))
    .await
    .map_err(|err| PostgresStoreError::sql("clearing incomplete table state", &err))
}

async fn upsert_initial_metadata_txn(
    txn: &Transaction<'_>,
    schema: &str,
    row: InitialMetadataRow,
) -> Result<(), PostgresStoreError> {
    let zero_sizes = encode_chain_tip_metadata_bytes(ChainTipMetadata::new(0, 0, 0));
    let zero_hash = [0_u8; 32];
    let init_seq =
        CanonicalBlockFactsSequenceDigestBuilder::new(CanonicalBlockFactsSequenceDigestVersion::V1)
            .finish();
    let seq_ver = i32::from(init_seq.version().value());
    let seq_bytes = init_seq.as_bytes();
    let meta_sql = format!(
        "INSERT INTO {schema}.store_metadata ( \
             id, canonical_identity, network, raw_blob_retention, reorg_window_blocks, \
             history_first_height, history_predecessor_height, history_predecessor_hash, \
             history_predecessor_timestamp, history_predecessor_seed, history_predecessor_digest, \
             construction_manifest_version, construction_manifest_sha256, cursor_auth_key, \
             activation_schedule_json, segment_blocks, ready, visible_epoch_id, visible_tip_height, \
             visible_tip_hash, visible_tip_time, visible_tip_commitment_sizes, visible_tip_frontiers, \
             visible_event_sequence, settled_tip_height, settled_tip_hash, \
             sequence_digest_version, sequence_block_count, sequence_digest, \
             visible_sequence_digest_version, visible_sequence_block_count, visible_sequence_digest, \
             oldest_retained_event_sequence, epoch_created_at_ms, light_client_proofs \
         ) VALUES ( \
             1,'canonical:' || pg_catalog.gen_random_uuid()::TEXT,$1,$2,$3,$4,$5,$6,$7,$8,$9,1,$10,$11,NULL,$12,FALSE,0,0,$13,0,$14,$8,0,0,$13,$15,0,$16,$15,0,$16,1,0,$17 \
         ) ON CONFLICT (id) DO UPDATE SET \
             canonical_identity = EXCLUDED.canonical_identity, \
             network = EXCLUDED.network, \
             raw_blob_retention = EXCLUDED.raw_blob_retention, \
             light_client_proofs = EXCLUDED.light_client_proofs, \
             reorg_window_blocks = EXCLUDED.reorg_window_blocks, \
             history_first_height = EXCLUDED.history_first_height, \
             history_predecessor_height = EXCLUDED.history_predecessor_height, \
             history_predecessor_hash = EXCLUDED.history_predecessor_hash, \
             history_predecessor_timestamp = EXCLUDED.history_predecessor_timestamp, \
             history_predecessor_seed = EXCLUDED.history_predecessor_seed, \
             history_predecessor_digest = EXCLUDED.history_predecessor_digest, \
             cursor_auth_key = EXCLUDED.cursor_auth_key, \
             activation_schedule_json = NULL, segment_blocks = EXCLUDED.segment_blocks, ready = FALSE, \
             updated_at = clock_timestamp()"
    );
    txn.execute_typed(
        &meta_sql,
        &[
            (&row.net_name, Type::TEXT),
            (&row.ret_str, Type::TEXT),
            (&row.reorg_i32, Type::INT4),
            (&row.first_h, Type::INT8),
            (&row.pred_h, Type::INT8),
            (&row.pred_hash.as_slice(), Type::BYTEA),
            (&row.pred_time, Type::INT8),
            (&row.pred_seed.as_slice(), Type::BYTEA),
            (&row.pred_digest.as_slice(), Type::BYTEA),
            (&zero_hash.as_slice(), Type::BYTEA),
            (&row.cursor_auth_key.as_slice(), Type::BYTEA),
            (&row.seg_blocks_i32, Type::INT4),
            (&zero_hash.as_slice(), Type::BYTEA),
            (&zero_sizes.as_slice(), Type::BYTEA),
            (&seq_ver, Type::INT4),
            (&seq_bytes.as_slice(), Type::BYTEA),
            (&row.light_client_proofs, Type::BOOL),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("upserting construction store_metadata", &err))?;

    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.tree_state_checkpoint (height, block_hash, block_time, frontiers_bytes) VALUES ($1,$2,$3,$4)"
        ),
        &[
            (&row.pred_h, Type::INT8),
            (&row.pred_hash.as_slice(), Type::BYTEA),
            (&row.pred_time, Type::INT8),
            (&row.pred_seed.as_slice(), Type::BYTEA),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting predecessor tree_state_checkpoint", &err))?;
    Ok(())
}

fn validate_block_linkage(
    plan: &CanonicalStoreBuildPlan,
    prev: Option<(BlockHeight, BlockHash)>,
    row: &PreparedBlockRows,
) -> Result<(), PostgresStoreError> {
    match prev {
        None => {
            if row.height != plan.history_bounds().first_available_height()
                || row.parent_hash != plan.history_predecessor().block_id.hash
            {
                return Err(PostgresStoreError::InvalidRequest {
                    reason: format!(
                        "first block {} (parent {:?}) disagrees with build plan floor {}",
                        row.height.value(),
                        row.parent_hash,
                        plan.history_bounds().first_available_height().value()
                    ),
                });
            }
        }
        Some((prev_h, prev_hash)) => {
            let expected = prev_h
                .next()
                .ok_or_else(|| PostgresStoreError::InvalidRequest {
                    reason: "block height overflow".to_owned(),
                })?;
            if row.height != expected || row.parent_hash != prev_hash {
                return Err(PostgresStoreError::InvalidRequest {
                    reason: format!(
                        "non-contiguous block {} after {}",
                        row.height.value(),
                        prev_h.value()
                    ),
                });
            }
        }
    }
    Ok(())
}

/// Requires the settled tip to be a retained block no more than the reorg
/// window below the visible tip, as `RocksDB` does, so every Settled cursor
/// anchors on a stored block.
fn validate_settled_tip_bounds(
    visible_height: BlockHeight,
    settled_tip: BlockId,
    first_height: BlockHeight,
    reorg_policy: CanonicalReorgPolicy,
) -> Result<(), PostgresStoreError> {
    if settled_tip.height < first_height || settled_tip.height > visible_height {
        return Err(PostgresStoreError::InvalidRequest {
            reason: format!(
                "settled_tip {} outside retained history [{}..={}]",
                settled_tip.height.value(),
                first_height.value(),
                visible_height.value()
            ),
        });
    }
    let lag = visible_height.value() - settled_tip.height.value();
    if lag > reorg_policy.reorg_window_blocks() {
        return Err(PostgresStoreError::InvalidRequest {
            reason: format!(
                "unsettled suffix ({lag} blocks) exceeds reorg_window_blocks {}",
                reorg_policy.reorg_window_blocks()
            ),
        });
    }
    Ok(())
}

async fn read_block_hash_at_height(
    pool: &PostgresClientPool,
    height: BlockHeight,
) -> Result<Option<BlockHash>, PostgresStoreError> {
    let schema = pool.schema_name();
    let h_i64 = i64::from(height.value());
    let sql = format!("SELECT block_hash FROM {schema}.block_header WHERE height = $1");
    let Some(row) = pool
        .query_typed_opt(
            "reading block_header hash by height",
            &sql,
            &[(&h_i64, Type::INT8)],
        )
        .await?
    else {
        return Ok(None);
    };
    let hash_bytes = slice_to_array32(row.get(0), ArtifactFamily::BlockHeader, "block_hash")?;
    Ok(Some(BlockHash::from_bytes(hash_bytes)))
}

/// Requires `settled_tip` to name `canonical_hash`, the block stored at its
/// height.
fn require_canonical_settled_hash(
    settled_tip: BlockId,
    canonical_hash: Option<BlockHash>,
) -> Result<(), PostgresStoreError> {
    if canonical_hash == Some(settled_tip.hash) {
        return Ok(());
    }
    Err(PostgresStoreError::InvalidRequest {
        reason: format!(
            "settled_tip {} is not the canonical block at its height",
            settled_tip.height.value()
        ),
    })
}

struct ReadyWriterOpenParams {
    pool: PostgresClientPool,
    blob_store: std::sync::Arc<dyn SegmentBlobStore>,
    owner_id: String,
    lease_ttl: Duration,
    lease_term: u64,
    segment_blocks: u32,
    max_segment_bytes: u64,
    max_unsealed_settled_blocks: u32,
    expected_network: Network,
    expected_retention: RawBlobRetention,
    expected_light_client_proofs: bool,
    expected_reorg: CanonicalReorgPolicy,
}

/// A READY writer decoded under the requested reorg window, and whether that
/// window raises the stored one, which the open has not persisted yet.
struct LoadedReadyWriter {
    writer: PostgresCanonicalWriter,
    raises_reorg_window: bool,
}

async fn load_ready_writer(
    params: ReadyWriterOpenParams,
) -> Result<LoadedReadyWriter, PostgresStoreError> {
    let schema = params.pool.schema_name().to_owned();
    let row = params
        .pool
        .query_typed_opt(
            "reading READY store_metadata for writer reopen",
            &format!(
                "SELECT canonical_identity, network, raw_blob_retention, reorg_window_blocks, \
                        history_predecessor_height, history_predecessor_hash, cursor_auth_key, \
                        activation_schedule_json, ready, visible_epoch_id, visible_tip_height, \
                        visible_tip_hash, visible_tip_commitment_sizes, visible_tip_frontiers, \
                        visible_event_sequence, settled_tip_height, settled_tip_hash, \
                        sequence_digest_version, sequence_block_count, sequence_digest, \
                        visible_sequence_digest_version, visible_sequence_block_count, \
                        visible_sequence_digest, oldest_retained_event_sequence, \
                        epoch_created_at_ms, light_client_proofs \
                 FROM {schema}.store_metadata WHERE id = 1"
            ),
            &[],
        )
        .await?
        .ok_or_else(|| PostgresStoreError::StoreNotReady {
            schema: schema.clone(),
        })?;

    let raises_reorg_window = admit_ready_metadata_policy(&params, &schema, &row)?;
    let pred_h: i64 = row.get(4);
    let sealed_row = params
        .pool
        .query_typed_opt(
            "reading max sealed end_height for writer reopen",
            &format!(
                "SELECT COALESCE(MAX(end_height), -1)::INT8 FROM {schema}.settled_segment_catalog"
            ),
            &[],
        )
        .await?
        .ok_or_else(|| PostgresStoreError::StoreNotReady {
            schema: schema.clone(),
        })?;
    let sealed_tip_raw: i64 = sealed_row.get(0);
    let sealed_tip_height = if sealed_tip_raw == -1 {
        BlockHeight::new(i64_to_u32(
            pred_h,
            ArtifactFamily::CompactBlock,
            "history_predecessor_height",
        )?)
    } else {
        BlockHeight::new(i64_to_u32(
            sealed_tip_raw,
            ArtifactFamily::CompactBlock,
            "sealed_tip_height",
        )?)
    };
    let effective_reorg = params.expected_reorg;
    let writer = decode_ready_writer_from_row(
        params,
        effective_reorg,
        (sealed_tip_height, sealed_tip_raw),
        &row,
    )?;
    Ok(LoadedReadyWriter {
        writer,
        raises_reorg_window,
    })
}

fn prepare_replacement_block_rows(
    first_replaced_height: BlockHeight,
    replacement: &[(CanonicalBuildBlock, Vec<CanonicalBuildSubtreeRoot>)],
    raw_blob_retention: RawBlobRetention,
) -> Result<(Vec<PreparedBlockRows>, Vec<CanonicalBuildSubtreeRoot>), PostgresStoreError> {
    let mut prepared_blocks = Vec::with_capacity(replacement.len());
    let mut all_roots = Vec::new();
    let mut expected_height = Some(first_replaced_height);
    let mut expected_prev_hash: Option<BlockHash> = None;
    for (blk, roots) in replacement {
        let row = prepare_build_block(blk, raw_blob_retention, LiveTailEncoding::Encode)?;
        let expected_h = expected_height.ok_or_else(|| PostgresStoreError::InvalidRequest {
            reason: "replacement block height overflow".to_owned(),
        })?;
        if row.height != expected_h {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "replacement block height {} != expected {}",
                    row.height.value(),
                    expected_h.value()
                ),
            });
        }
        if let Some(prev_hash) = expected_prev_hash
            && row.parent_hash != prev_hash
        {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "replacement block {} parent {:?} != prior hash {prev_hash:?}",
                    row.height.value(),
                    row.parent_hash
                ),
            });
        }
        expected_height = expected_h.next();
        expected_prev_hash = Some(row.block_hash);
        prepared_blocks.push(row);
        all_roots.extend_from_slice(roots);
    }
    Ok((prepared_blocks, all_roots))
}

/// Admits the stored metadata for `params` and reports whether the requested
/// reorg window raises the stored one. It writes nothing.
fn admit_ready_metadata_policy(
    params: &ReadyWriterOpenParams,
    schema: &str,
    row: &tokio_postgres::Row,
) -> Result<bool, PostgresStoreError> {
    if !row.get::<_, bool>(8) {
        return Err(PostgresStoreError::StoreNotReady {
            schema: schema.to_owned(),
        });
    }
    let stored_network = zinder_core::wire::decode_zinder_native_chain_name(row.get::<_, &str>(1))
        .map_err(|err| PostgresStoreError::admission(err.to_string()))?;
    if stored_network != params.expected_network {
        return Err(PostgresStoreError::admission(format!(
            "stored network {stored_network:?} != {:?}",
            params.expected_network
        )));
    }
    let stored_retention = decode_raw_blob_retention(row.get::<_, &str>(2))?;
    if stored_retention != params.expected_retention {
        return Err(PostgresStoreError::admission(format!(
            "stored raw_blob_retention {stored_retention:?} != {:?}",
            params.expected_retention
        )));
    }
    let stored_proofs: bool = row.get(25);
    if stored_proofs != params.expected_light_client_proofs {
        return Err(PostgresStoreError::admission(format!(
            "stored light_client_proofs {stored_proofs} != configured {}; changing it requires a rebuild",
            params.expected_light_client_proofs
        )));
    }
    let stored_predecessor: i64 = row.get(4);
    if stored_proofs && stored_predecessor != 0 {
        return Err(PostgresStoreError::admission(format!(
            "store_metadata keeps light-client proofs for a history that starts after checkpoint {stored_predecessor}"
        )));
    }
    let stored_reorg_u32 = i64_to_u32(
        i64::from(row.get::<_, i32>(3)),
        ArtifactFamily::BlockHeader,
        "reorg_window_blocks",
    )?;
    match params
        .expected_reorg
        .reorg_window_blocks()
        .cmp(&stored_reorg_u32)
    {
        std::cmp::Ordering::Greater => {
            u32_to_i32(
                params.expected_reorg.reorg_window_blocks(),
                "reorg_window_blocks",
            )?;
            Ok(true)
        }
        std::cmp::Ordering::Less => Err(PostgresStoreError::admission(format!(
            "configured reorg window {} < stored {stored_reorg_u32}",
            params.expected_reorg.reorg_window_blocks()
        ))),
        std::cmp::Ordering::Equal => Ok(false),
    }
}

async fn raise_reorg_window_blocks_txn(
    writer: &PostgresCanonicalWriter,
) -> Result<(), PostgresStoreError> {
    let raised_i32 = u32_to_i32(
        writer.reorg_policy.reorg_window_blocks(),
        "reorg_window_blocks",
    )?;
    let schema_owned = writer.pool.schema_name().to_owned();
    let owner_owned = writer.owner_id.clone();
    let lease_term = writer.lease_term;
    let lease_ttl = writer.lease_ttl;
    writer
        .pool
        .with_write_transaction("raising reorg_window_blocks", move |txn| {
            Box::pin(async move {
                verify_and_renew_fence_txn(
                    &txn,
                    &schema_owned,
                    &owner_owned,
                    lease_term,
                    lease_ttl,
                )
                .await?;
                txn.execute_typed(
                    &format!(
                        "UPDATE {schema_owned}.store_metadata SET reorg_window_blocks = $1 WHERE id = 1"
                    ),
                    &[(&raised_i32, Type::INT4)],
                )
                .await
                .map_err(|err| PostgresStoreError::sql("raising reorg_window_blocks", &err))?;
                Ok((txn, ()))
            })
        })
        .await
}

fn decode_ready_history_bounds(
    row: &tokio_postgres::Row,
) -> Result<zinder_core::CanonicalHistoryBounds, PostgresStoreError> {
    let pred_h: i64 = row.get(4);
    if pred_h <= 0 {
        return Ok(zinder_core::CanonicalHistoryBounds::complete());
    }
    let pred_hash = slice_to_array32(
        row.get::<_, &[u8]>(5),
        ArtifactFamily::BlockHeader,
        "pred_hash",
    )?;
    zinder_core::CanonicalHistoryBounds::checkpointed(BlockId::new(
        BlockHeight::new(i64_to_u32(pred_h, ArtifactFamily::BlockHeader, "pred_h")?),
        BlockHash::from_bytes(pred_hash),
    ))
    .map_err(|err| PostgresStoreError::admission(err.to_string()))
}

fn decode_ready_writer_from_row(
    params: ReadyWriterOpenParams,
    effective_reorg: CanonicalReorgPolicy,
    (sealed_tip_height, sealed_tip_raw): (BlockHeight, i64),
    row: &tokio_postgres::Row,
) -> Result<PostgresCanonicalWriter, PostgresStoreError> {
    let history_bounds = decode_ready_history_bounds(row)?;

    let cursor_auth_key = slice_to_array32(
        row.get::<_, &[u8]>(6),
        ArtifactFamily::BlockHeader,
        "cursor_auth_key",
    )?;
    let sched_json: Option<String> = row.get(7);
    let journal: PersistedActivationJournal = serde_json::from_str(
        sched_json
            .as_deref()
            .ok_or_else(|| PostgresStoreError::admission("missing activation_schedule_json"))?,
    )
    .map_err(|err| PostgresStoreError::admission(err.to_string()))?;
    let schedule = journal
        .to_schedule(params.expected_network)?
        .ok_or_else(|| PostgresStoreError::admission("empty schedule journal"))?;

    let visible_epoch = decode_ready_epoch(row, params.expected_network)?;
    let visible_tip_frontiers =
        decode_frontiers_bytes(row.get::<_, &[u8]>(13), ArtifactFamily::TreeState)?;
    let visible_event_sequence = i64_to_u64(
        row.get(14),
        ArtifactFamily::BlockHeader,
        "visible_event_sequence",
    )?;
    let sequence_digest = decode_sequence_digest_parts(row.get(17), row.get(18), row.get(19))?;
    let visible_sequence_digest =
        decode_sequence_digest_parts(row.get(20), row.get(21), row.get(22))?;
    validate_admitted_sequence_digest_counts(
        history_bounds.first_available_height(),
        visible_epoch.visible_tip_height,
        visible_sequence_digest.block_count(),
        sealed_tip_raw,
        sequence_digest.block_count(),
    )?;
    let oldest_retained_event_sequence = i64_to_u64(
        row.get(23),
        ArtifactFamily::BlockHeader,
        "oldest_retained_event_sequence",
    )?;

    let live_timers = LiveAppendStageTimers::register();
    let sealer = LiveBackgroundSealer::spawn(LiveSealerConfig {
        pool: params.pool.clone(),
        blob_store: Arc::clone(&params.blob_store),
        owner_id: params.owner_id.clone(),
        lease_term: params.lease_term,
        lease_ttl: params.lease_ttl,
        network: params.expected_network,
        raw_blob_retention: params.expected_retention,
        segment_blocks: params.segment_blocks,
        max_segment_bytes: params.max_segment_bytes,
        initial_sealed_tip: sealed_tip_height,
        initial_sequence_digest: sequence_digest,
        initial_settled_tip: visible_epoch.settled_tip_height,
        timers: live_timers.clone(),
    });
    Ok(PostgresCanonicalWriter {
        pool: params.pool,
        owner_id: params.owner_id,
        lease_ttl: params.lease_ttl,
        lease_term: params.lease_term,
        max_unsealed_settled_blocks: params.max_unsealed_settled_blocks,
        network: params.expected_network,
        raw_blob_retention: params.expected_retention,
        reorg_policy: effective_reorg,
        history_bounds,
        journal,
        schedule,
        cursor_auth_key,
        visible_epoch,
        visible_tip_frontiers,
        sealer,
        live_timers,
        visible_sequence_digest,
        visible_event_sequence,
        oldest_retained_event_sequence,
        light_client_proofs: params.expected_light_client_proofs,
        history_tree: None,
    })
}

fn decode_ready_epoch(
    row: &tokio_postgres::Row,
    network: Network,
) -> Result<ChainEpoch, PostgresStoreError> {
    let visible_epoch_id = i64_to_u64(row.get(9), ArtifactFamily::BlockHeader, "visible_epoch_id")?;
    let visible_tip_height = BlockHeight::new(i64_to_u32(
        row.get(10),
        ArtifactFamily::BlockHeader,
        "visible_tip_height",
    )?);
    let visible_tip_hash = BlockHash::from_bytes(slice_to_array32(
        row.get::<_, &[u8]>(11),
        ArtifactFamily::BlockHeader,
        "visible_tip_hash",
    )?);
    let tip_metadata = crate::encoding::decode_chain_tip_metadata_bytes(
        row.get::<_, &[u8]>(12),
        ArtifactFamily::BlockHeader,
    )?;
    let settled_tip_height = BlockHeight::new(i64_to_u32(
        row.get(15),
        ArtifactFamily::BlockHeader,
        "settled_tip_height",
    )?);
    let settled_tip_hash = BlockHash::from_bytes(slice_to_array32(
        row.get::<_, &[u8]>(16),
        ArtifactFamily::BlockHeader,
        "settled_tip_hash",
    )?);
    let created_ms = i64_to_u64(
        row.get(24),
        ArtifactFamily::BlockHeader,
        "epoch_created_at_ms",
    )?;
    Ok(ChainEpoch {
        id: ChainEpochId::new(visible_epoch_id),
        network,
        visible_tip_height,
        visible_tip_hash,
        settled_tip_height,
        settled_tip_hash,
        artifact_schema_version: CURRENT_ARTIFACT_SCHEMA,
        tip_metadata,
        created_at: UnixTimestampMillis::new(created_ms),
    })
}

async fn read_live_tail_range_for_digest(
    pool: &PostgresClientPool,
    start_height: BlockHeight,
    end_height: BlockHeight,
) -> Result<Vec<SettledSegmentBlock>, PostgresStoreError> {
    let schema = pool.schema_name();
    let sql = format!(
        "SELECT height, compact_block_bytes, canonical_replay_bytes, NULL::BYTEA, NULL::BYTEA \
         FROM {schema}.live_tail_block WHERE height >= $1 AND height <= $2 ORDER BY height ASC"
    );
    let rows = pool
        .query_typed(
            "reading live_tail_block prefix for replacement digest",
            &sql,
            &[
                (&i64::from(start_height.value()), Type::INT8),
                (&i64::from(end_height.value()), Type::INT8),
            ],
        )
        .await?;
    extract_and_decode_live_tail_rows(rows, Some((start_height, end_height))).await
}

fn fold_sequence_digests(
    prefix: CanonicalBlockFactsSequenceDigest,
    digests: impl IntoIterator<Item = CanonicalBlockFactsDigest>,
) -> Result<CanonicalBlockFactsSequenceDigest, PostgresStoreError> {
    let mut builder = CanonicalBlockFactsSequenceDigestBuilder::resume_from_prefix(prefix);
    for digest in digests {
        builder
            .try_append(digest)
            .map_err(|err| PostgresStoreError::SegmentCodec {
                reason: format!("sequence digest length overflow: {err}"),
            })?;
    }
    Ok(builder.finish())
}

/// Serializes standard fee commits with upstream endpoint activation.
#[derive(Default)]
pub struct PostgresFeeCommitFence {
    unresolved: tokio::sync::Mutex<bool>,
}

impl PostgresFeeCommitFence {
    /// Runs an endpoint activation only when no fee commit can still take effect.
    /// Returns `None` if activation must be retried.
    pub fn try_activate<T>(&self, activate: impl FnOnce() -> T) -> Option<T> {
        let unresolved = self.unresolved.try_lock().ok()?;
        (!*unresolved).then(activate)
    }
}

/// Publishes upstream fee observations under a canonical writer's lease.
pub struct PostgresStandardFeePublisher {
    pool: PostgresClientPool,
    recovery_pool: PostgresClientPool,
    commit_fence: std::sync::Arc<PostgresFeeCommitFence>,
    owner_id: String,
    lease_term: u64,
}

impl PostgresStandardFeePublisher {
    /// Publishes a fee observed at `epoch` if that epoch and this writer's
    /// lease are still current. Returns whether the observation was accepted.
    ///
    /// The caller records `observation_started_at` before requesting the fee
    /// and verifies the upstream tip on both sides of the fee RPC.
    pub async fn publish(
        &self,
        epoch: ChainEpoch,
        fee: StandardFee,
        observation_started_at: Instant,
    ) -> Result<bool, PostgresStoreError> {
        let deadline = tokio::time::Instant::now() + crate::DEFAULT_STATEMENT_TIMEOUT;
        self.publish_until(
            epoch,
            fee,
            observation_started_at,
            (deadline, std::future::pending(), || true),
        )
        .await
    }

    /// Publishes an observation if its source is current before commit.
    ///
    /// The deadline covers the server's commit response. The interruption
    /// future cancels checkout or SQL preparation. The source check runs under
    /// the same fence as endpoint activation. After an ambiguous commit, call
    /// [`Self::resolve_unknown_commit`] before publishing again.
    pub async fn publish_until(
        &self,
        epoch: ChainEpoch,
        fee: StandardFee,
        observation_started_at: Instant,
        (deadline, interrupted, source_is_current): (
            tokio::time::Instant,
            impl std::future::Future<Output = ()> + Send,
            impl FnOnce() -> bool + Send,
        ),
    ) -> Result<bool, PostgresStoreError> {
        const OPERATION: &str = "publishing postgres standard fee";
        let schema = self.pool.schema_name();
        // The reader rechecks the fence after any concurrent canonical commit.
        // The upsert preserves publications from newer terms and epochs.
        let sql = format!(
            "INSERT INTO {schema}.canonical_standard_fee AS previous
                 (id, standard_fee_zatoshis, estimator_version, epoch_id, tip_height,
                  tip_hash, lease_term, observed_at)
             SELECT 1, $1, $2, $3, $4, $5, f.lease_term,
                    statement_timestamp() - make_interval(secs => $8)
               FROM {schema}.store_metadata m
               JOIN {schema}.canonical_writer_fence f USING (id)
              WHERE m.id = 1 AND m.ready AND m.visible_epoch_id = $3
                AND m.visible_tip_height = $4 AND m.visible_tip_hash = $5
                AND f.owner_id = $6 AND f.lease_term = $7
                AND f.lease_expires_at > statement_timestamp()
             ON CONFLICT (id) DO UPDATE SET
                standard_fee_zatoshis = EXCLUDED.standard_fee_zatoshis,
                estimator_version = EXCLUDED.estimator_version,
                epoch_id = EXCLUDED.epoch_id, tip_height = EXCLUDED.tip_height,
                tip_hash = EXCLUDED.tip_hash, lease_term = EXCLUDED.lease_term,
                observed_at = EXCLUDED.observed_at
             WHERE (previous.lease_term, previous.epoch_id, previous.observed_at)
                <= (EXCLUDED.lease_term, EXCLUDED.epoch_id, EXCLUDED.observed_at)"
        );
        let owner_id = self.owner_id.clone();
        let lease_term = u64_to_i64(self.lease_term, "lease_term")?;
        let cancelled = async {
            tokio::select! {
                () = interrupted => {}
                () = tokio::time::sleep_until(deadline) => {}
            }
        };
        let authorize = async {
            let mut unresolved = self.commit_fence.unresolved.lock().await;
            if *unresolved || !source_is_current() || tokio::time::Instant::now() >= deadline {
                return None;
            }
            *unresolved = true;
            Some(unresolved)
        };
        let committed = self
            .pool
            .with_write_transaction_until(
                OPERATION,
                deadline,
                move |txn| {
                    Box::pin(async move {
                        let elapsed = observation_started_at.elapsed().as_secs_f64();
                        let rows = txn
                            .execute_typed(
                                &sql,
                                &[
                                    (
                                        &u64_to_i64(fee.fee_zat(), "standard_fee_zatoshis")?,
                                        Type::INT8,
                                    ),
                                    (&i64::from(fee.estimator_version()), Type::INT8),
                                    (&u64_to_i64(epoch.id.value(), "epoch_id")?, Type::INT8),
                                    (&i64::from(epoch.visible_tip_height.value()), Type::INT8),
                                    (&epoch.visible_tip_hash.as_bytes().as_slice(), Type::BYTEA),
                                    (&owner_id, Type::TEXT),
                                    (&lease_term, Type::INT8),
                                    (&elapsed, Type::FLOAT8),
                                ],
                            )
                            .await
                            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
                        Ok((txn, rows == 1))
                    })
                },
                (cancelled, authorize),
            )
            .await?;
        let Some((published, mut unresolved)) = committed else {
            return Ok(false);
        };
        *unresolved = false;
        drop(unresolved);
        Ok(published)
    }

    /// Invalidates this writer's fee after an unacknowledged commit.
    ///
    /// Activation remains fenced until the invalidation is acknowledged.
    pub async fn resolve_unknown_commit(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<(), PostgresStoreError> {
        const OPERATION: &str = "invalidating an unacknowledged postgres standard fee";
        let expired = || PostgresStoreError::WriteDeadlineElapsed {
            operation: OPERATION,
        };
        let mut unresolved = tokio::time::timeout_at(deadline, self.commit_fence.unresolved.lock())
            .await
            .map_err(|_| expired())?;
        if !*unresolved {
            return Ok(());
        }
        let schema = self.recovery_pool.schema_name().to_owned();
        let lease_term = u64_to_i64(self.lease_term, "lease_term")?;
        let invalidate = self.recovery_pool.with_write_transaction(OPERATION, move |txn| {
            Box::pin(async move {
                // A row lock would miss an insertion that is still invisible.
                txn.batch_execute(&format!(
                    "LOCK TABLE {schema}.canonical_standard_fee IN SHARE ROW EXCLUSIVE MODE"
                ))
                .await
                .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
                txn.execute_typed(
                    &format!("UPDATE {schema}.canonical_standard_fee SET observed_at = '-infinity' WHERE id = 1 AND lease_term = $1"),
                    &[(&lease_term, Type::INT8)],
                )
                .await
                .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
                Ok((txn, ()))
            })
        });
        tokio::time::timeout_at(deadline, invalidate)
            .await
            .map_err(|_| expired())??;
        *unresolved = false;
        drop(unresolved);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct PruneTestEnv {
        schema: String,
        pool: PostgresClientPool,
        client: tokio_postgres::Client,
        driver: tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>,
        term: u64,
    }

    impl PruneTestEnv {
        async fn setup(label: &str, statement_timeout: Duration) -> eyre::Result<Self> {
            let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
            let schema = format!("zpg_prune_{label}_{}", std::process::id());
            let mut config =
                PostgresPoolConfig::new(secrecy::SecretString::from(url.clone()), &schema);
            config.statement_timeout = statement_timeout;
            let pool = PostgresClientPool::new(config)?;
            let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
            let driver = tokio::spawn(connection);
            let network = Network::ZcashRegtest;
            crate::schema::provision_schema(&pool, network).await?;
            let admitted = canonical_admission::admit_writer(&pool, network).await?;
            let term = acquire_writer_fence(
                &pool,
                "pruner",
                Duration::from_secs(30),
                Arc::default(),
                (WriterPurpose::Construct, network, admitted),
            )
            .await?;
            client
                .batch_execute(&format!(
                    "INSERT INTO {schema}.live_tail_block
                 SELECT h, '', '', '', '', '', NULL, NULL FROM generate_series(1, 8) AS rows(h);
                 CREATE FUNCTION {schema}.slow_prune() RETURNS trigger LANGUAGE plpgsql AS $$
                 BEGIN
                     IF (SELECT count(*) FROM pruned) > 1 THEN PERFORM pg_sleep(3); END IF;
                     RETURN NULL;
                 END $$;
                 CREATE TRIGGER slow_prune AFTER DELETE ON {schema}.live_tail_block
                 REFERENCING OLD TABLE AS pruned FOR EACH STATEMENT
                 EXECUTE FUNCTION {schema}.slow_prune()"
                ))
                .await?;
            Ok(Self {
                schema,
                pool,
                client,
                driver,
                term,
            })
        }

        async fn cleanup(self) -> eyre::Result<()> {
            let dropped =
                zinder_testkit::postgres::drop_test_schema(&self.client, &self.schema).await;
            self.driver.abort();
            dropped.map_err(Into::into)
        }
    }

    /// A schema that gained an object after the preflight found it empty is
    /// not provisioned, even when no name conflicts.
    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn provisioning_refuses_a_schema_that_is_no_longer_empty() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_provision_race_{}", std::process::id());
        let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(connection);
        client
            .batch_execute(&format!(
                "CREATE SCHEMA {schema}; CREATE TABLE {schema}.unrelated (id INT4)"
            ))
            .await?;
        let pool = PostgresClientPool::new(PostgresPoolConfig::new(
            secrecy::SecretString::from(url),
            &schema,
        ))?;
        let provisioned = crate::schema::provision_schema(&pool, Network::ZcashRegtest).await;
        let relations: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_class WHERE relnamespace = $1::text::regnamespace",
                &[&schema],
            )
            .await?
            .get(0);
        zinder_testkit::postgres::drop_test_schema(&client, &schema).await?;
        driver.abort();
        assert!(
            matches!(
                provisioned,
                Err(PostgresStoreError::SerializationFailure { .. })
            ),
            "{provisioned:?}"
        );
        assert_eq!(relations, 1);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn prune_budget_starts_after_waiting_for_the_fence() -> eyre::Result<()> {
        let mut env = PruneTestEnv::setup("wait", Duration::from_secs(15)).await?;
        let schema = &env.schema;
        let pool = &env.pool;
        let term = env.term;
        let client = &mut env.client;
        let lock = client.transaction().await?;
        let lease_expiry_sql = format!(
            "SELECT lease_expires_at::text FROM {schema}.canonical_writer_fence WHERE id = 1"
        );
        let original_expiry: String = lock
            .query_one(&format!("{lease_expiry_sql} FOR UPDATE"), &[])
            .await?
            .get(0);

        let mut prune = LiveTailPrune {
            batch: 2,
            ..LiveTailPrune::default()
        };
        let started = Instant::now();
        let (progress, unlock) =
            tokio::join!(prune.step(pool, ("pruner", term), Some(9), 2), async {
                tokio::time::sleep(Duration::from_millis(3350)).await;
                lock.rollback().await
            });
        unlock?;
        assert!(started.elapsed() >= Duration::from_secs(5));
        assert!(progress);
        assert_eq!(prune.batch, 1);
        let rows: i64 = client
            .query_one(
                &format!("SELECT COUNT(*) FROM {schema}.live_tail_block"),
                &[],
            )
            .await?
            .get(0);
        assert_eq!(rows, 7);
        let expiry_after_prune: String = client.query_one(&lease_expiry_sql, &[]).await?.get(0);
        assert_eq!(expiry_after_prune, original_expiry);
        env.cleanup().await
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn prune_rejects_a_lease_that_expired_after_locking_the_fence() -> eyre::Result<()> {
        let mut env = PruneTestEnv::setup("expired", Duration::from_secs(15)).await?;
        let schema = &env.schema;
        env.client
            .batch_execute(&format!(
                "UPDATE {schema}.canonical_writer_fence
             SET lease_expires_at = clock_timestamp() + INTERVAL '1 second' WHERE id = 1"
            ))
            .await?;
        let txn = env.client.transaction().await?;
        let term = env.term;
        let fence = SharedFence {
            schema,
            owner: "pruner",
            term,
        };
        let remaining = lock_shared_fence(&txn, &fence, Duration::from_secs(2)).await?;
        // The lock limits pauses to an eighth of the lease left; lift that
        // limit to reach the expiry the delete must check.
        txn.batch_execute("SET LOCAL idle_in_transaction_session_timeout = 0")
            .await?;
        tokio::time::sleep(remaining + Duration::from_millis(100)).await;

        let outcome = prune_live_tail_batch(&txn, &fence, Some(9), 1, 2000).await;
        assert!(matches!(outcome,
            Err(PostgresStoreError::WriterFenceLost { expected_term, .. }) if expected_term == term
        ));
        let remaining_rows: i64 = txn
            .query_one(
                &format!("SELECT count(*) FROM {schema}.live_tail_block"),
                &[],
            )
            .await?
            .get(0);
        assert_eq!(remaining_rows, 8);
        txn.rollback().await?;
        env.cleanup().await
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn a_pause_after_locking_the_fence_ends_the_session() -> eyre::Result<()> {
        let env = PruneTestEnv::setup("pause", Duration::from_secs(15)).await?;
        let schema = &env.schema;
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let (mut holder, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        let holder_driver = tokio::spawn(connection);
        let txn = holder.transaction().await?;
        let fence = SharedFence {
            schema,
            owner: "pruner",
            term: env.term,
        };
        lock_shared_fence(&txn, &fence, Duration::from_millis(200)).await?;

        // The holder sends nothing more, as a client whose connection stalled.
        tokio::time::timeout(
            Duration::from_secs(2),
            renew_fence_once(
                &env.pool,
                schema,
                "pruner",
                env.term,
                Duration::from_secs(30),
            ),
        )
        .await??;
        assert!(txn.batch_execute("SELECT 1").await.is_err());
        drop(txn);
        holder_driver.abort();
        env.cleanup().await
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn prune_preserves_the_configured_statement_timeout() -> eyre::Result<()> {
        let env = PruneTestEnv::setup("timeout", Duration::from_millis(100)).await?;
        let mut prune = LiveTailPrune::default();
        let started = Instant::now();
        prune
            .step(&env.pool, ("pruner", env.term), Some(9), 2)
            .await;
        assert_eq!(prune.batch, 16, "both slow deletes must time out");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "pruning raised the configured timeout"
        );
        env.cleanup().await
    }

    #[test]
    fn memory_seal_limit_ends_at_the_last_full_chunk_below_the_reorg_window() {
        let limit = |first, tip, window, segment| {
            memory_seal_limit_for(
                BlockHeight::new(first),
                BlockHeight::new(tip),
                window,
                segment,
            )
            .map(BlockHeight::value)
        };
        assert_eq!(limit(1, 23, 5, 4), Some(16));
        assert_eq!(limit(1, 24, 5, 4), Some(16));
        assert_eq!(limit(1, 25, 5, 4), Some(20));
        assert_eq!(limit(1, 8, 5, 4), None);
        assert_eq!(limit(1, 23, 100, 4), None);
        assert_eq!(limit(1, 3_588_047, 1_000, 4_096), Some(3_584_000));
        assert_eq!(limit(1_000_001, 1_010_000, 1_000, 4_096), Some(1_007_616));
    }
}
