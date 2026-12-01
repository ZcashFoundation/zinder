//! Streaming tip-following commit loop, mempool churn driver, pre-commit
//! atomic live-tail settlement, and nearest-rank latency statistics.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio_postgres::Client;
use zinder_core::{BlockHeight, Network};
use zinder_source::NodeSource;

use crate::error::BenchError;
use crate::fixture::FixtureNodeSource;

use super::database::{candidate_error, postgres_error, u32_to_i64, usize_to_i64};
use super::loader::{
    LiveTailRollback, PendingSealTransition, SealLayout, StreamingPrepareState, TipCommitPayload,
    WriterFenceHandle, byte_slices, persist_tip_block_in_txn, rollback_live_tail_in_txn,
};
use super::preparation::PrepareStateCheckpoint;
use super::segment_blob_store::SegmentBlobStore;
use super::segment_builder::PreparedSegmentedBlock;
use super::wallet_projection::ProvisionalWalletProjection;

pub use crate::latency::LatencyPercentilesMillis;

/// Configuration constructing [`TipFollowState`].
pub struct TipFollowParameters {
    /// Active network.
    pub network: Network,
    /// Validated target `PostgreSQL` schema name.
    pub schema_name: String,
    /// Active fenced writer term verified on every tip commit.
    pub fence: WriterFenceHandle,
    /// Whether `ZSBLKB01` / `raw_block_bytes` retention is enabled.
    pub full_blocks: bool,
    /// Settled segment byte upper bound.
    pub max_segment_bytes: u64,
    /// Maximum blocks grouped into each settled segment.
    pub settled_segment_blocks: u32,
    /// Upper bound on rows kept in `{schema}.canonical_live_tail`.
    pub live_tail_max_blocks: u32,
    /// Number of synthetic mempool transactions admitted+evicted per tip block.
    pub mempool_churn_txs_per_block: u32,
    /// Durable store that receives the segments each seal produces.
    pub segment_blob_store: Arc<dyn SegmentBlobStore>,
}

/// Shared source + preparation + wallet accumulator advanced across tip blocks.
pub struct TipAdvanceTarget<'a> {
    /// Random-access streaming fixture block source.
    pub source: &'a FixtureNodeSource,
    /// Shared canonical sequence & tree-size preparation accumulator.
    pub prepare_state: &'a mut StreamingPrepareState,
    /// Provisional wallet projection state updated upon commit.
    pub wallet_projection: &'a mut ProvisionalWalletProjection,
}

/// Commits that rank slowest in each phase's report summary.
pub const SLOWEST_COMMITS_REPORTED: usize = 5;

/// Time one tip commit spent in each operation, in milliseconds.
///
/// `total_ms` runs from the mempool admission to the end of the post-commit
/// bookkeeping, so it is at least the sum of the four operations before
/// `seal_write_ms`; `seal_write_ms` is the part of `block_transaction_ms`
/// spent writing a seal.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct TipCommitTiming {
    /// Height of the committed block.
    pub height: u32,
    /// Whole commit, the gated sample.
    pub total_ms: f64,
    /// Synthetic mempool admission, in its own transaction before the block.
    pub mempool_admission_ms: f64,
    /// Wallet delta staging and mined-eviction planning, in the client.
    pub wallet_staging_ms: f64,
    /// Building the settled segments of a seal and persisting their blobs
    /// durably, in the client; zero without a seal.
    pub seal_preparation_ms: f64,
    /// The block transaction, from `BEGIN` through `COMMIT`.
    pub block_transaction_ms: f64,
    /// Seal statements inside the block transaction; zero without a seal.
    pub seal_write_ms: f64,
    /// Whether this commit sealed live-tail blocks into settled segments.
    pub sealed: bool,
}

/// Every commit of one tip-follow phase and their latency percentiles.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TipPhaseCommits {
    /// Nearest-rank percentiles of `total_ms`.
    pub latencies_ms: LatencyPercentilesMillis,
    /// Commits in height order.
    pub commits: Vec<TipCommitTiming>,
}

impl TipPhaseCommits {
    /// Summarizes `commits`, given in height order.
    #[must_use]
    pub fn from_commits(commits: Vec<TipCommitTiming>) -> Self {
        let samples: Vec<f64> = commits.iter().map(|commit| commit.total_ms).collect();
        Self {
            latencies_ms: LatencyPercentilesMillis::from_samples(&samples),
            commits,
        }
    }

    /// The [`SLOWEST_COMMITS_REPORTED`] slowest commits, slowest first.
    #[must_use]
    pub fn slowest(&self) -> Vec<TipCommitTiming> {
        let mut ranked = self.commits.clone();
        ranked.sort_by(|left, right| right.total_ms.total_cmp(&left.total_ms));
        ranked.truncate(SLOWEST_COMMITS_REPORTED);
        ranked
    }
}

/// Accumulated tip-follow outcome returned at end of both tip-follow phases.
#[derive(Clone, Debug)]
pub struct TipFollowRunMetrics {
    /// Commits and latency percentiles of the uncontended phase.
    pub uncontended: TipPhaseCommits,
    /// Commits and latency percentiles of the reader-contended phase.
    pub contended: TipPhaseCommits,
    /// Count of runtime tail-to-settled segment transitions executed.
    pub tail_seal_transitions: u64,
    /// Count of mempool admit operations executed.
    pub mempool_admits: u64,
    /// Count of mempool eviction operations executed.
    pub mempool_evictions: u64,
    /// Largest single sealed segment byte length observed across build + runtime seals.
    pub max_segment_bytes_observed: u64,
}

/// Mutable state tracking mempool churn and live-tail blocks eligible for sealing.
pub struct TipFollowState {
    network: Network,
    schema_name: String,
    fence: WriterFenceHandle,
    full_blocks: bool,
    max_segment_bytes: u64,
    settled_segment_blocks: u32,
    live_tail_max_blocks: u32,
    mempool_churn_txs_per_block: u32,
    tail_buffer: Vec<PreparedSegmentedBlock>,
    active_mempool_txids: VecDeque<[u8; 32]>,
    mempool_seq_counter: u64,
    max_segment_bytes_observed: u64,
    tail_seal_transitions: u64,
    mempool_admits: u64,
    mempool_evictions: u64,
    extra_prepare_duration: Duration,
    segment_blob_store: Arc<dyn SegmentBlobStore>,
}

impl TipFollowState {
    /// Initializes tip-follow tracking from already-loaded unsealed `tail_buffer` rows.
    #[must_use]
    pub fn new(
        params: TipFollowParameters,
        initial_tail_blocks: Vec<PreparedSegmentedBlock>,
        initial_max_segment_bytes: u64,
    ) -> Self {
        Self {
            network: params.network,
            schema_name: params.schema_name,
            fence: params.fence,
            full_blocks: params.full_blocks,
            max_segment_bytes: params.max_segment_bytes,
            settled_segment_blocks: params.settled_segment_blocks,
            live_tail_max_blocks: params.live_tail_max_blocks,
            mempool_churn_txs_per_block: params.mempool_churn_txs_per_block,
            tail_buffer: initial_tail_blocks,
            active_mempool_txids: VecDeque::new(),
            mempool_seq_counter: 0,
            max_segment_bytes_observed: initial_max_segment_bytes,
            tail_seal_transitions: 0,
            mempool_admits: 0,
            mempool_evictions: 0,
            extra_prepare_duration: Duration::ZERO,
            segment_blob_store: params.segment_blob_store,
        }
    }

    /// Streams `[start_height..=end_height]` one block at a time, admits mempool entries,
    /// pre-seals any excess tail batch, and atomically commits tip + settlement under fence.
    pub async fn advance_height_range(
        &mut self,
        client: &mut Client,
        target: &mut TipAdvanceTarget<'_>,
        height_range: Option<(u32, u32)>,
    ) -> Result<TipPhaseCommits, BenchError> {
        let Some((start_h, end_h)) = height_range else {
            return Ok(TipPhaseCommits::default());
        };
        if start_h > end_h {
            return Ok(TipPhaseCommits::default());
        }
        let block_span = usize::try_from(end_h - start_h + 1).unwrap_or(0);
        let mut commits = Vec::with_capacity(block_span);
        for height_val in start_h..=end_h {
            let prep_started = Instant::now();
            let source_block = target
                .source
                .fetch_block_at(BlockHeight::new(height_val))
                .await
                .map_err(|err| {
                    candidate_error(format!("fetching tip block {height_val}: {err}"))
                })?;
            let block = target
                .prepare_state
                .prepare_source_block_blocking(source_block)
                .await?;
            self.extra_prepare_duration += prep_started.elapsed();

            let commit = self
                .follow_prepared_block(client, block, target.wallet_projection)
                .await?;
            commits.push(commit);
        }
        Ok(TipPhaseCommits::from_commits(commits))
    }

    /// Commits one already-prepared block as the new tip, sealing the oldest
    /// live-tail blocks first when the tail is full, and keeps it in the tail.
    pub async fn follow_prepared_block(
        &mut self,
        client: &mut Client,
        block: PreparedSegmentedBlock,
        wallet_projection: &mut ProvisionalWalletProjection,
    ) -> Result<TipCommitTiming, BenchError> {
        let commit = self
            .commit_prepared_tip_block(client, &block, wallet_projection)
            .await?;
        self.tail_buffer.push(block);
        Ok(commit)
    }

    /// Rolls the live tail back to `fork_height` in one fenced transaction,
    /// then drops the removed blocks from the tail, restores `prepare_state`
    /// and the projection, and restores the outputs their spends displaced.
    ///
    /// Returns the removed blocks, oldest first, with what the rollback removed.
    pub async fn rollback_live_tail(
        &mut self,
        client: &mut Client,
        prepare_state: &mut StreamingPrepareState,
        wallet_projection: &mut ProvisionalWalletProjection,
        fork_height: BlockHeight,
    ) -> Result<(Vec<PreparedSegmentedBlock>, LiveTailRollback), BenchError> {
        let kept = self
            .tail_buffer
            .iter()
            .take_while(|block| block.height <= fork_height)
            .count();
        let pre_fork_checkpoint = self
            .tail_buffer
            .get(kept)
            .map(|block| {
                block.pre_block_checkpoint.clone().ok_or_else(|| {
                    candidate_error(format!(
                        "live-tail block {} has no pre-block preparation checkpoint for rollback",
                        block.height.value()
                    ))
                })
            })
            .transpose()?;
        let unspent_created_above = wallet_projection.unspent_created_above(fork_height);
        let txn = client
            .transaction()
            .await
            .map_err(|err| postgres_error("starting live-tail rollback transaction", &err))?;
        let rollback = rollback_live_tail_in_txn(
            &txn,
            &self.schema_name,
            self.fence,
            fork_height,
            &unspent_created_above,
        )
        .await?;
        txn.commit()
            .await
            .map_err(|err| postgres_error("committing live-tail rollback", &err))?;
        wallet_projection.apply_rollback(fork_height, &rollback.wallet);
        let removed = self.tail_buffer.split_off(kept);
        if u64::try_from(removed.len()).ok() != Some(rollback.removed_blocks) {
            return Err(candidate_error(format!(
                "the rollback removed {} persisted blocks but {} tail blocks",
                rollback.removed_blocks,
                removed.len()
            )));
        }
        let checkpoint = pre_fork_checkpoint.ok_or_else(|| {
            candidate_error(format!(
                "missing pre-block preparation checkpoint for rollback to {}",
                fork_height.value()
            ))
        })?;
        prepare_state.restore(checkpoint);
        Ok((removed, rollback))
    }

    async fn commit_prepared_tip_block(
        &mut self,
        client: &mut Client,
        block: &PreparedSegmentedBlock,
        wallet_projection: &mut ProvisionalWalletProjection,
    ) -> Result<TipCommitTiming, BenchError> {
        let started = Instant::now();
        self.admit_mempool_entries(client, block.height).await?;
        let admitted = Instant::now();

        let staged_wallet = wallet_projection.stage_block(&block.facts)?;
        let evict_count = self.planned_mined_eviction_count();
        let evicted_txids: Vec<[u8; 32]> = self
            .active_mempool_txids
            .iter()
            .take(evict_count)
            .copied()
            .collect();
        let staged = Instant::now();
        let pending_seal = self.prepare_precommit_seal_transition(block).await?;
        let seal_prepared = Instant::now();

        let txn = client
            .transaction()
            .await
            .map_err(|err| postgres_error("starting tip-follow transaction", &err))?;
        let payload = TipCommitPayload {
            fence: self.fence,
            full_blocks: self.full_blocks,
            block,
            wallet_delta: &staged_wallet.delta,
            evicted_mempool_txids: &evicted_txids,
            pending_seal: pending_seal.as_ref(),
        };
        let seal_write = persist_tip_block_in_txn(&txn, &self.schema_name, &payload).await?;
        txn.commit()
            .await
            .map_err(|err| postgres_error("committing tip-follow transaction", &err))?;
        let committed = Instant::now();

        wallet_projection.commit_staged_persisted(staged_wallet);
        for _ in 0..evicted_txids.len() {
            let _ = self.active_mempool_txids.pop_front();
        }
        self.mempool_evictions = self
            .mempool_evictions
            .saturating_add(u64::try_from(evicted_txids.len()).unwrap_or(0));

        let sealed = pending_seal.is_some();
        if let Some(seal) = pending_seal {
            self.tail_buffer.drain(..seal.seal_count);
            self.max_segment_bytes_observed = self
                .max_segment_bytes_observed
                .max(seal.max_segment_bytes_observed);
            self.tail_seal_transitions = self.tail_seal_transitions.saturating_add(1);
        }

        let millis = |duration: Duration| duration.as_secs_f64() * 1000.0;
        Ok(TipCommitTiming {
            height: block.height.value(),
            total_ms: millis(started.elapsed()),
            mempool_admission_ms: millis(admitted - started),
            wallet_staging_ms: millis(staged - admitted),
            seal_preparation_ms: millis(seal_prepared - staged),
            block_transaction_ms: millis(committed - seal_prepared),
            seal_write_ms: millis(seal_write),
            sealed,
        })
    }

    async fn prepare_precommit_seal_transition(
        &self,
        next_block: &PreparedSegmentedBlock,
    ) -> Result<Option<PendingSealTransition>, BenchError> {
        let max_tail = usize::try_from(self.live_tail_max_blocks)
            .unwrap_or(128)
            .max(1);
        let projected_len = self.tail_buffer.len().saturating_add(1);
        if projected_len <= max_tail || self.tail_buffer.is_empty() {
            return Ok(None);
        }
        let excess = projected_len.saturating_sub(max_tail);
        let preferred_batch = (self.tail_buffer.len() / 2).max(excess).min(
            usize::try_from(self.settled_segment_blocks)
                .unwrap_or(1)
                .max(excess),
        );
        let seal_count = preferred_batch.min(self.tail_buffer.len());
        let candidate_slice = self.tail_buffer[..seal_count].to_vec();
        let post_seal_anchor_json = self
            .tail_buffer
            .get(seal_count)
            .unwrap_or(next_block)
            .pre_block_checkpoint
            .as_ref()
            .map(PrepareStateCheckpoint::to_live_tail_base_anchor_json)
            .transpose()?;
        let layout = SealLayout {
            network: self.network,
            settled_segment_blocks: self.settled_segment_blocks,
            full_blocks: self.full_blocks,
            max_segment_bytes: self.max_segment_bytes,
        };
        // The blobs are durable before the block transaction that catalogs them begins.
        let mut pending = PendingSealTransition::seal_and_persist(
            layout,
            candidate_slice,
            Arc::clone(&self.segment_blob_store),
        )
        .await?;
        if let Some(anchor_json) = post_seal_anchor_json {
            pending = pending.with_post_seal_live_tail_base_anchor_json(anchor_json);
        }
        Ok(Some(pending))
    }

    /// Returns extra source-prepare duration accumulated while streaming tip blocks.
    #[must_use]
    pub const fn extra_prepare_duration(&self) -> Duration {
        self.extra_prepare_duration
    }

    /// Returns cumulative mempool/sealing totals alongside uncontended & contended percentiles.
    #[must_use]
    pub fn into_metrics(
        self,
        uncontended: TipPhaseCommits,
        contended: TipPhaseCommits,
    ) -> TipFollowRunMetrics {
        TipFollowRunMetrics {
            uncontended,
            contended,
            tail_seal_transitions: self.tail_seal_transitions,
            mempool_admits: self.mempool_admits,
            mempool_evictions: self.mempool_evictions,
            max_segment_bytes_observed: self.max_segment_bytes_observed,
        }
    }

    fn planned_mined_eviction_count(&self) -> usize {
        let target = usize::try_from(self.mempool_churn_txs_per_block).unwrap_or(0);
        if self.active_mempool_txids.len() > target {
            self.active_mempool_txids
                .len()
                .saturating_sub(target)
                .min(target)
        } else {
            0
        }
    }

    async fn admit_mempool_entries(
        &mut self,
        client: &mut Client,
        block_height: BlockHeight,
    ) -> Result<(), BenchError> {
        if self.mempool_churn_txs_per_block == 0 {
            return Ok(());
        }
        let schema = &self.schema_name;
        let height_pg = u32_to_i64(block_height.value());
        let mut bumped_seq = self.mempool_seq_counter;
        let staged_txids: Vec<[u8; 32]> = (0..self.mempool_churn_txs_per_block)
            .map(|_| {
                bumped_seq = bumped_seq.saturating_add(1);
                synthetic_mempool_txid(block_height, bumped_seq)
            })
            .collect();
        let txid_array = byte_slices(&staged_txids);
        let payload = vec![0x05_u8; 256];
        let payload_len = usize_to_i64(payload.len(), "mempool tx len")?;
        let txn = client
            .transaction()
            .await
            .map_err(|err| postgres_error("starting mempool admit txn", &err))?;
        txn.execute(
            &format!(
                "INSERT INTO {schema}.mempool_active_entry (txid, raw_tx_bytes, tx_byte_len)
                 SELECT txid, $2, $3 FROM UNNEST($1::BYTEA[]) AS a(txid)"
            ),
            &[&txid_array, &payload.as_slice(), &payload_len],
        )
        .await
        .map_err(|err| postgres_error("inserting mempool_active_entry", &err))?;
        txn.execute(
            &format!(
                "INSERT INTO {schema}.mempool_event (event_kind, txid, block_height)
                 SELECT 'admit', txid, $2 FROM UNNEST($1::BYTEA[]) WITH ORDINALITY AS a(txid, position)
                 ORDER BY position"
            ),
            &[&txid_array, &height_pg],
        )
        .await
        .map_err(|err| postgres_error("inserting admit mempool_event", &err))?;
        txn.commit()
            .await
            .map_err(|err| postgres_error("committing mempool admit txn", &err))?;

        self.mempool_seq_counter = bumped_seq;
        self.mempool_admits = self
            .mempool_admits
            .saturating_add(u64::try_from(staged_txids.len()).unwrap_or(0));
        self.active_mempool_txids.extend(staged_txids);
        Ok(())
    }
}

fn synthetic_mempool_txid(height: BlockHeight, counter: u64) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"zinder-bench-mempool-churn-v1");
    hasher.update(height.value().to_le_bytes());
    hasher.update(counter.to_le_bytes());
    hasher.finalize().into()
}
