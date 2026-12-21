//! Background segment sealing for PostgreSQL construction and live tip following.

use std::sync::Arc;
use std::time::{Duration, Instant};

use metrics::Histogram;
use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_postgres::types::Type;
use zinder_canonical_facts::CanonicalBlockFactsSequenceDigest;
use zinder_core::{BlockHeight, Network};
use zinder_segment_store::SegmentBlobStore;
use zinder_segments::aligned_segment_end_height;
use zinder_store::RawBlobRetention;

use super::{
    LiveTailPrune, MAX_PRUNE_STATEMENT_TIME, defer_construction_commit_flush,
    spawn_lease_heartbeat, verify_and_renew_fence_txn,
};
use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::encoding::u64_to_i64;
use crate::segment_sealer::{
    SealBatchParams, SealedSegmentBatches, SettledSegmentBlock, seal_settled_segments,
    upload_sealed_bundles,
};
use crate::writer_sql::{insert_settled_segment_bundles, read_contiguous_live_tail_blocks};

const CONSTRUCTION_STAGE_DURATION_METRIC: &str =
    "zinder_store_postgres_construction_stage_duration_seconds";
const LIVE_APPEND_STAGE_DURATION_METRIC: &str =
    "zinder_store_postgres_live_append_stage_duration_seconds";
const SEALER_INITIAL_RETRY_BACKOFF: Duration = Duration::from_millis(50);
const SEALER_MAX_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const SEALER_SHUTDOWN_TIMEOUT: Duration =
    MAX_PRUNE_STATEMENT_TIME.saturating_add(Duration::from_secs(1));

/// Durations of the PostgreSQL construction sink's stages, resolved once per construction.
#[derive(Clone)]
pub(super) struct ConstructionStageTimers {
    pub(super) bulk_load: Histogram,
    pub(super) prepare: Histogram,
    pub(super) batch_insert: Histogram,
    pub(super) seal_wait: Histogram,
    pub(super) seal_encode: Histogram,
    pub(super) blob_upload: Histogram,
    pub(super) catalog_commit: Histogram,
    pub(super) tail_seal: Histogram,
}

impl ConstructionStageTimers {
    pub(super) fn register() -> Self {
        let stage = |stage: &'static str| metrics::histogram!(CONSTRUCTION_STAGE_DURATION_METRIC, "stage" => stage);
        Self {
            bulk_load: stage("bulk_load"),
            prepare: stage("prepare"),
            batch_insert: stage("batch_insert"),
            seal_wait: stage("seal_wait"),
            seal_encode: stage("seal_encode"),
            blob_upload: stage("blob_upload"),
            catalog_commit: stage("catalog_commit"),
            tail_seal: stage("tail_seal"),
        }
    }
}

/// Durations of the PostgreSQL live-append critical path and background sealer stages.
#[derive(Clone)]
pub(super) struct LiveAppendStageTimers {
    pub(super) live_append: Histogram,
    pub(super) prepare: Histogram,
    pub(super) append_sql: Histogram,
    pub(super) seal_read: Histogram,
    pub(super) seal_encode: Histogram,
    pub(super) blob_upload: Histogram,
    pub(super) catalog_commit: Histogram,
    pub(super) tail_prune: Histogram,
}

impl LiveAppendStageTimers {
    pub(super) fn register() -> Self {
        let stage = |stage: &'static str| metrics::histogram!(LIVE_APPEND_STAGE_DURATION_METRIC, "stage" => stage);
        Self {
            live_append: stage("live_append"),
            prepare: stage("prepare"),
            append_sql: stage("append_sql"),
            seal_read: stage("seal_read"),
            seal_encode: stage("seal_encode"),
            blob_upload: stage("blob_upload"),
            catalog_commit: stage("catalog_commit"),
            tail_prune: stage("tail_prune"),
        }
    }
}

/// Writer lease identity every construction transaction verifies and renews.
#[derive(Clone)]
pub(super) struct ConstructionLease {
    pub(super) owner_id: String,
    pub(super) term: u64,
    pub(super) ttl: Duration,
}

/// One full chunk of settled blocks to encode, upload, and record in the segment catalog.
pub(super) struct MemorySealJob {
    pub(super) pool: PostgresClientPool,
    pub(super) blob_store: Arc<dyn SegmentBlobStore>,
    pub(super) lease: ConstructionLease,
    pub(super) params: SealBatchParams,
    pub(super) blocks: Vec<SettledSegmentBlock>,
    pub(super) end_height: BlockHeight,
    pub(super) timers: ConstructionStageTimers,
}

/// Catalog position a completed memory seal advanced the builder to.
pub(super) struct MemorySealOutcome {
    pub(super) end_height: BlockHeight,
    pub(super) next_digest: CanonicalBlockFactsSequenceDigest,
}

impl MemorySealJob {
    /// Starts the seal on the runtime. The caller joins it before starting the next seal, so
    /// catalog rows commit in sequence-digest order.
    pub(super) fn spawn(self) -> InFlightSeal {
        InFlightSeal {
            handle: tokio::spawn(self.run()),
        }
    }

    async fn run(self) -> Result<MemorySealOutcome, PostgresStoreError> {
        let Self {
            pool,
            blob_store,
            lease,
            params,
            blocks,
            end_height,
            timers,
        } = self;
        let started_at = Instant::now();
        let (bundles, next_digest) = seal_settled_segments(params, blocks).await?;
        timers.seal_encode.record(started_at.elapsed());

        let started_at = Instant::now();
        upload_sealed_bundles(&blob_store, &bundles).await?;
        timers.blob_upload.record(started_at.elapsed());

        let started_at = Instant::now();
        let schema = pool.schema_name().to_owned();
        pool.with_write_transaction("committing memory-sealed baseline segments", move |txn| {
            Box::pin(async move {
                defer_construction_commit_flush(&txn).await?;
                verify_and_renew_fence_txn(&txn, &schema, &lease.owner_id, lease.term, lease.ttl)
                    .await?;
                insert_settled_segment_bundles(&txn, &schema, &bundles).await?;
                Ok((txn, ()))
            })
        })
        .await?;
        timers.catalog_commit.record(started_at.elapsed());
        Ok(MemorySealOutcome {
            end_height,
            next_digest,
        })
    }
}

/// A memory seal running on the runtime. Dropping it aborts the seal, as a crash would.
pub(super) struct InFlightSeal {
    handle: JoinHandle<Result<MemorySealOutcome, PostgresStoreError>>,
}

impl InFlightSeal {
    pub(super) fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }

    pub(super) async fn abort(mut self) {
        self.handle.abort();
        let _ = (&mut self.handle).await;
    }

    pub(super) async fn join(mut self) -> Result<MemorySealOutcome, PostgresStoreError> {
        (&mut self.handle)
            .await
            .map_err(|err| PostgresStoreError::SegmentCodec {
                reason: format!("memory seal task panicked or aborted: {err}"),
            })?
    }
}

impl Drop for InFlightSeal {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// Immutable configuration passed to the live background sealer task.
pub(super) struct LiveSealerConfig {
    pub(super) pool: PostgresClientPool,
    pub(super) blob_store: Arc<dyn SegmentBlobStore>,
    pub(super) owner_id: String,
    pub(super) lease_term: u64,
    pub(super) lease_ttl: Duration,
    pub(super) network: Network,
    pub(super) raw_blob_retention: RawBlobRetention,
    pub(super) segment_blocks: u32,
    pub(super) max_segment_bytes: u64,
    pub(super) initial_sealed_tip: BlockHeight,
    pub(super) initial_sequence_digest: CanonicalBlockFactsSequenceDigest,
    pub(super) initial_settled_tip: BlockHeight,
    pub(super) timers: LiveAppendStageTimers,
}

#[derive(Clone, Debug)]
enum SealerFatalError {
    WriterFenceLost { expected_term: u64, reason: String },
    SegmentCodec { reason: String },
}

impl SealerFatalError {
    fn from_store_error(error: &PostgresStoreError) -> Self {
        if let PostgresStoreError::WriterFenceLost {
            expected_term,
            reason,
        } = error
        {
            return Self::WriterFenceLost {
                expected_term: *expected_term,
                reason: reason.clone(),
            };
        }
        Self::SegmentCodec {
            reason: format!("background segment sealer failed: {error}"),
        }
    }

    fn to_store_error(&self) -> PostgresStoreError {
        match self {
            Self::WriterFenceLost {
                expected_term,
                reason,
            } => PostgresStoreError::WriterFenceLost {
                expected_term: *expected_term,
                reason: reason.clone(),
            },
            Self::SegmentCodec { reason } => PostgresStoreError::SegmentCodec {
                reason: reason.clone(),
            },
        }
    }
}

struct SealerSharedState {
    sealed_tip_height: BlockHeight,
    sequence_digest: CanonicalBlockFactsSequenceDigest,
    settled_tip_height: BlockHeight,
    prune_pending: bool,
    prune_step_needed: bool,
    fatal_error: Option<SealerFatalError>,
    last_transient_error: Option<String>,
}

enum SealerCommand {
    Notify,
    Flush(oneshot::Sender<Result<(), PostgresStoreError>>),
    Shutdown,
}

/// Supervised bounded background sealer for live appends (`max 1` stride in flight).
pub(super) struct LiveBackgroundSealer {
    cmd_tx: mpsc::Sender<SealerCommand>,
    stop_tx: watch::Sender<bool>,
    shared: Arc<Mutex<SealerSharedState>>,
    segment_blocks: u32,
    handle: Option<JoinHandle<()>>,
}

impl LiveBackgroundSealer {
    pub(super) fn spawn(config: LiveSealerConfig) -> Self {
        let (cmd_tx, cmd_rx) = mpsc::channel(1);
        let (stop_tx, stop_rx) = watch::channel(false);
        let segment_blocks = config.segment_blocks.max(1);
        let has_unsealed_stride = config
            .initial_sealed_tip
            .next()
            .and_then(|start| {
                next_single_stride_end_for(start, config.initial_settled_tip, segment_blocks)
            })
            .is_some();
        let shared = Arc::new(Mutex::new(SealerSharedState {
            sealed_tip_height: config.initial_sealed_tip,
            sequence_digest: config.initial_sequence_digest,
            settled_tip_height: config.initial_settled_tip,
            prune_pending: true,
            prune_step_needed: false,
            fatal_error: None,
            last_transient_error: None,
        }));
        let worker = SealerWorker {
            config,
            cmd_rx,
            stop_rx,
            shared: Arc::clone(&shared),
            live_tail_prune: LiveTailPrune::default(),
        };
        let handle = tokio::spawn(worker.run());
        if has_unsealed_stride {
            let _ = cmd_tx.try_send(SealerCommand::Notify);
        }
        Self {
            cmd_tx,
            stop_tx,
            shared,
            segment_blocks,
            handle: Some(handle),
        }
    }

    pub(super) fn sealed_tip_height(&self) -> BlockHeight {
        self.shared.lock().sealed_tip_height
    }

    pub(super) fn sequence_digest(&self) -> CanonicalBlockFactsSequenceDigest {
        self.shared.lock().sequence_digest
    }

    pub(super) fn sealed_frontier(&self) -> (BlockHeight, CanonicalBlockFactsSequenceDigest) {
        let state = self.shared.lock();
        (state.sealed_tip_height, state.sequence_digest)
    }

    pub(super) fn last_transient_error(&self) -> Option<String> {
        self.shared.lock().last_transient_error.clone()
    }

    pub(super) fn check_health(&self) -> Result<(), PostgresStoreError> {
        if let Some(fatal) = &self.shared.lock().fatal_error {
            return Err(fatal.to_store_error());
        }
        if self.cmd_tx.is_closed() || self.handle.as_ref().is_some_and(JoinHandle::is_finished) {
            return Err(PostgresStoreError::SegmentCodec {
                reason: "background segment sealer task exited unexpectedly".to_owned(),
            });
        }
        Ok(())
    }

    pub(super) fn advance_settled_tip(
        &self,
        settled_tip: BlockHeight,
    ) -> Result<(), PostgresStoreError> {
        let should_notify = {
            let mut state = self.shared.lock();
            if let Some(fatal) = &state.fatal_error {
                return Err(fatal.to_store_error());
            }
            if settled_tip > state.settled_tip_height {
                state.settled_tip_height = settled_tip;
            }
            let has_stride = state
                .sealed_tip_height
                .next()
                .and_then(|start| {
                    next_single_stride_end_for(start, state.settled_tip_height, self.segment_blocks)
                })
                .is_some();
            if state.prune_pending {
                state.prune_step_needed = true;
            }
            has_stride || state.prune_step_needed
        };
        if !should_notify {
            return self.check_health();
        }
        match self.cmd_tx.try_send(SealerCommand::Notify) {
            Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => Ok(()),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.check_health()?;
                Err(PostgresStoreError::SegmentCodec {
                    reason: "background segment sealer channel closed".to_owned(),
                })
            }
        }
    }

    pub(super) async fn flush(&self) -> Result<(), PostgresStoreError> {
        self.check_health()?;
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SealerCommand::Flush(reply_tx))
            .await
            .is_err()
        {
            self.check_health()?;
            return Err(PostgresStoreError::SegmentCodec {
                reason: "background segment sealer stopped before flush".to_owned(),
            });
        }
        if let Ok(outcome) = reply_rx.await {
            outcome
        } else {
            self.check_health()?;
            Err(PostgresStoreError::SegmentCodec {
                reason: "background segment sealer dropped flush reply".to_owned(),
            })
        }
    }

    pub(super) async fn shutdown(&mut self) {
        let _ = self.stop_tx.send(true);
        let _ = self.cmd_tx.try_send(SealerCommand::Shutdown);
        let Some(mut handle) = self.handle.take() else {
            return;
        };
        if tokio::time::timeout(SEALER_SHUTDOWN_TIMEOUT, &mut handle)
            .await
            .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
    }
}

impl Drop for LiveBackgroundSealer {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

struct SealerWorker {
    config: LiveSealerConfig,
    cmd_rx: mpsc::Receiver<SealerCommand>,
    stop_rx: watch::Receiver<bool>,
    shared: Arc<Mutex<SealerSharedState>>,
    live_tail_prune: LiveTailPrune,
}

impl SealerWorker {
    async fn run(mut self) {
        let mut retry_delay: Option<Duration> = None;
        loop {
            if *self.stop_rx.borrow() || self.has_fatal_error() {
                return;
            }
            tokio::select! {
                _ = self.stop_rx.changed() => return,
                command = self.cmd_rx.recv() => {
                    match command {
                        None | Some(SealerCommand::Shutdown) => return,
                        Some(SealerCommand::Notify) => {
                            let _ = self.drain_work(false, &mut retry_delay).await;
                        }
                        Some(SealerCommand::Flush(reply_tx)) => {
                            let outcome = self.drain_work(true, &mut retry_delay).await;
                            let _ = reply_tx.send(outcome);
                        }
                    }
                }
                () = sleep_retry(retry_delay), if retry_delay.is_some() => {
                    let _ = self.drain_work(false, &mut retry_delay).await;
                }
            }
        }
    }

    fn has_fatal_error(&self) -> bool {
        self.shared.lock().fatal_error.is_some()
    }

    async fn drain_work(
        &mut self,
        is_flush: bool,
        retry_delay: &mut Option<Duration>,
    ) -> Result<(), PostgresStoreError> {
        self.seal_pending_strides(is_flush, retry_delay).await?;
        self.prune_pending_tail().await
    }

    async fn seal_pending_strides(
        &mut self,
        fail_fast_transient: bool,
        retry_delay: &mut Option<Duration>,
    ) -> Result<(), PostgresStoreError> {
        loop {
            if *self.stop_rx.borrow() {
                return Ok(());
            }
            let next_job = {
                let state = self.shared.lock();
                if let Some(fatal) = &state.fatal_error {
                    return Err(fatal.to_store_error());
                }
                state.sealed_tip_height.next().and_then(|start| {
                    let end = next_single_stride_end_for(
                        start,
                        state.settled_tip_height,
                        self.config.segment_blocks,
                    )?;
                    Some((start, end, state.sequence_digest))
                })
            };
            let Some((seal_start, seal_end, preceding_digest)) = next_job else {
                *retry_delay = None;
                return Ok(());
            };
            match self
                .seal_one_stride(seal_start, seal_end, preceding_digest)
                .await
            {
                Ok(next_digest) => {
                    let mut state = self.shared.lock();
                    state.sealed_tip_height = seal_end;
                    state.sequence_digest = next_digest;
                    state.last_transient_error = None;
                    state.prune_pending = true;
                    state.prune_step_needed = true;
                    drop(state);
                    self.live_tail_prune.mark_pending();
                    *retry_delay = None;
                }
                Err(error) if is_transient_sealer_error(&error) => {
                    self.record_transient_error(seal_start, seal_end, &error, retry_delay);
                    if fail_fast_transient {
                        return Err(error);
                    }
                    return Ok(());
                }
                Err(error) => {
                    self.record_fatal_error(seal_start, seal_end, &error);
                    return Err(error);
                }
            }
        }
    }

    async fn seal_one_stride(
        &self,
        seal_start: BlockHeight,
        seal_end: BlockHeight,
        preceding_sequence_digest: CanonicalBlockFactsSequenceDigest,
    ) -> Result<CanonicalBlockFactsSequenceDigest, PostgresStoreError> {
        let _heartbeat = spawn_lease_heartbeat(
            self.config.pool.clone(),
            self.config.owner_id.clone(),
            self.config.lease_term,
            self.config.lease_ttl,
        );
        let read_started = Instant::now();
        let blocks =
            read_contiguous_live_tail_blocks(&self.config.pool, seal_start, seal_end).await?;
        let seal_read_elapsed = read_started.elapsed();
        self.config.timers.seal_read.record(seal_read_elapsed);

        let encode_started = Instant::now();
        let params = SealBatchParams {
            network: self.config.network,
            raw_blob_retention: self.config.raw_blob_retention,
            segment_blocks: self.config.segment_blocks,
            max_segment_bytes: self.config.max_segment_bytes,
            preceding_sequence_digest,
        };
        let (bundles, next_digest) = seal_settled_segments(params, blocks).await?;
        let seal_encode_elapsed = encode_started.elapsed();
        self.config.timers.seal_encode.record(seal_encode_elapsed);

        let upload_started = Instant::now();
        upload_sealed_bundles(&self.config.blob_store, &bundles).await?;
        let blob_upload_elapsed = upload_started.elapsed();
        self.config.timers.blob_upload.record(blob_upload_elapsed);

        let commit_started = Instant::now();
        commit_sealed_catalog_txn(
            &self.config.pool,
            &ConstructionLease {
                owner_id: self.config.owner_id.clone(),
                term: self.config.lease_term,
                ttl: self.config.lease_ttl,
            },
            bundles,
            next_digest,
        )
        .await?;
        let catalog_commit_elapsed = commit_started.elapsed();
        self.config
            .timers
            .catalog_commit
            .record(catalog_commit_elapsed);

        tracing::info!(
            target: "zinder::postgres",
            event = "live_background_seal_committed",
            seal_start = seal_start.value(),
            seal_end = seal_end.value(),
            seal_read_ms = seal_read_elapsed.as_secs_f64() * 1_000.0,
            seal_encode_ms = seal_encode_elapsed.as_secs_f64() * 1_000.0,
            blob_upload_ms = blob_upload_elapsed.as_secs_f64() * 1_000.0,
            catalog_commit_ms = catalog_commit_elapsed.as_secs_f64() * 1_000.0,
            "committed background settled segment stride"
        );
        Ok(next_digest)
    }

    async fn prune_pending_tail(&mut self) -> Result<(), PostgresStoreError> {
        let should_prune = {
            let mut state = self.shared.lock();
            if !state.prune_pending || !state.prune_step_needed {
                false
            } else {
                state.prune_step_needed = false;
                true
            }
        };
        if !should_prune || *self.stop_rx.borrow() {
            return Ok(());
        }
        let prune_started = Instant::now();
        let step_outcome = self
            .live_tail_prune
            .step_fenced(
                &self.config.pool,
                (&self.config.owner_id, self.config.lease_term),
                None,
                2,
            )
            .await;
        let prune_elapsed = prune_started.elapsed();
        self.config.timers.tail_prune.record(prune_elapsed);
        match step_outcome {
            Ok(more_work) => {
                self.shared.lock().prune_pending = self.live_tail_prune.is_pending();
                tracing::debug!(
                    target: "zinder::postgres",
                    event = "live_background_tail_pruned",
                    more_work,
                    tail_prune_ms = prune_elapsed.as_secs_f64() * 1_000.0,
                    "completed background live_tail_block prune step"
                );
                Ok(())
            }
            Err(error) => {
                self.shared.lock().fatal_error = Some(SealerFatalError::from_store_error(&error));
                Err(error)
            }
        }
    }

    fn record_transient_error(
        &self,
        seal_start: BlockHeight,
        seal_end: BlockHeight,
        error: &PostgresStoreError,
        retry_delay: &mut Option<Duration>,
    ) {
        let next_delay = retry_delay.map_or(SEALER_INITIAL_RETRY_BACKOFF, |prev| {
            prev.saturating_mul(2).min(SEALER_MAX_RETRY_BACKOFF)
        });
        *retry_delay = Some(next_delay);
        self.shared.lock().last_transient_error = Some(error.to_string());
        tracing::warn!(
            target: "zinder::postgres",
            event = "live_background_seal_transient_error",
            seal_start = seal_start.value(),
            seal_end = seal_end.value(),
            retry_ms = next_delay.as_millis(),
            %error,
            "background segment seal hit transient error; scheduling retry"
        );
    }

    fn record_fatal_error(
        &self,
        seal_start: BlockHeight,
        seal_end: BlockHeight,
        error: &PostgresStoreError,
    ) {
        self.shared.lock().fatal_error = Some(SealerFatalError::from_store_error(error));
        tracing::error!(
            target: "zinder::postgres",
            event = "live_background_seal_fatal_error",
            seal_start = seal_start.value(),
            seal_end = seal_end.value(),
            %error,
            "background segment sealer stopped on fatal error"
        );
    }
}

async fn sleep_retry(delay: Option<Duration>) {
    if let Some(duration) = delay {
        tokio::time::sleep(duration).await;
    }
}

fn is_transient_sealer_error(error: &PostgresStoreError) -> bool {
    matches!(
        error,
        PostgresStoreError::SegmentStore { .. }
            | PostgresStoreError::SerializationFailure { .. }
            | PostgresStoreError::Connect { .. }
            | PostgresStoreError::ReadDeadlineElapsed { .. }
            | PostgresStoreError::WriteDeadlineElapsed { .. }
    )
}

/// End height of the next single aligned segment stride starting at `seal_start`
/// that fits at or below `settled_floor`.
pub(super) fn next_single_stride_end_for(
    seal_start: BlockHeight,
    settled_floor: BlockHeight,
    segment_blocks: u32,
) -> Option<BlockHeight> {
    let stride = segment_blocks.max(1);
    if settled_floor < seal_start {
        return None;
    }
    let first_end = aligned_segment_end_height(seal_start, stride).ok()?;
    (first_end <= settled_floor).then_some(first_end)
}

async fn commit_sealed_catalog_txn(
    pool: &PostgresClientPool,
    lease: &ConstructionLease,
    bundles: SealedSegmentBatches,
    next_digest: CanonicalBlockFactsSequenceDigest,
) -> Result<(), PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    let lease = lease.clone();
    let seq_ver = i32::from(next_digest.version().value());
    let seq_cnt = u64_to_i64(next_digest.block_count(), "sequence_block_count")?;
    let seq_bytes = next_digest.as_bytes();
    pool.with_write_transaction("committing background settled segment catalog", move |txn| {
        Box::pin(async move {
            verify_and_renew_fence_txn(&txn, &schema, &lease.owner_id, lease.term, lease.ttl)
                .await?;
            if !bundles.is_empty() {
                insert_settled_segment_bundles(&txn, &schema, &bundles).await?;
            }
            let meta_sql = format!(
                "UPDATE {schema}.store_metadata SET \
                     sequence_digest_version = $1, sequence_block_count = $2, sequence_digest = $3, \
                     updated_at = clock_timestamp() \
                 WHERE id = 1"
            );
            txn.execute_typed(
                &meta_sql,
                &[
                    (&seq_ver, Type::INT4),
                    (&seq_cnt, Type::INT8),
                    (&seq_bytes.as_slice(), Type::BYTEA),
                ],
            )
            .await
            .map_err(|err| {
                PostgresStoreError::sql("updating store_metadata sealed sequence digest", &err)
            })?;
            Ok((txn, ()))
        })
    })
    .await
}
