//! Bounded PostgreSQL wallet projection cold build from an admitted canonical snapshot.
//!
//! # Build State Machine
//!
//! 1. **Admission**: Opens the canonical store through [`zinder_postgres::PostgresCanonicalReader`]
//!    at a fixed [`zinder_postgres::PostgresCanonicalSnapshot`] (either the latest READY epoch or
//!    an explicit historical `ChainEpochId`), verifies there is no recorded
//!    canonical damage and that the replay contract matches
//!    `REQUIRED_CANONICAL_REPLAY_CONTRACT`, and binds the build target to that
//!    fixed `(epoch_id, visible_tip, settled_tip, sequence_digest, event_sequence)`.
//! 2. **Fencing and empty/resumable check**: Claims a [`zinder_postgres::PostgresWalletWriterFence`]
//!    on `wallet_writer_fence` and keeps it renewed while the build runs. Opens
//!    the wallet schema via [`zinder_postgres::PostgresWalletStore::begin_cold_build`], which:
//!    - refuses an already-READY wallet (`StoreAlreadyReady`);
//!    - refuses any non-empty wallet lacking `wallet_control` row 1 using
//!      `require_empty_wallet_store`;
//!    - truncates any prior interrupted `BUILD_STATE_BUILDING` tables for the
//!      same network/contract under the fence and writes a fresh
//!      `BUILD_STATE_BUILDING` control row at `predecessor_tip`.
//! 3. **Bounded replay**: Walks retained canonical heights from
//!    `first_available_height()` through `settled_tip` (advancing `settled_tip`
//!    with each batch) and then through `visible_tip` (retaining `reorg_undo` rows
//!    for the live suffix), loading `chunk_blocks` canonical blocks at a time
//!    in one read through
//!    [`zinder_postgres::PostgresCanonicalSnapshot::block_replay_facts_batch`] and
//!    planning each batch inside a `REPEATABLE READ READ ONLY` wallet
//!    transaction through `WalletTransitionPlanner`. Dense chunks that hit
//!    `LogicalByteLimitExceeded` split adaptively without mutating the store.
//!    The next chunk loads on its own task while the current chunk is planned
//!    and committed (one chunk ahead, never more); its parent-hash linkage is
//!    checked only when it becomes the current chunk.
//! 4. **Atomic READY publication and fence release**: Only on the final batch
//!    reaching `visible_tip` does `finish_ready` transition `wallet_control` from
//!    `BUILD_STATE_BUILDING` to `BUILD_STATE_READY` atomically with the final
//!    row writes and complete `WalletProjectionReadyEvidence`. Any crash or
//!    cancellation before that final commit leaves `BUILD_STATE_BUILDING`, which
//!    [`zinder_postgres::PostgresWalletSnapshot`] refuses (`StoreNotReady`). The writer fence is
//!    released at the end of the build on both success and failure paths.

use std::{
    collections::VecDeque,
    future::Future,
    num::{NonZeroU32, NonZeroU64},
    sync::Arc,
    time::{Duration, Instant},
};

use thiserror::Error;
use tokio::sync::watch;
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
    CanonicalBlockReplayFormatVersion, ValidatedCanonicalBlockReplay,
};
use zinder_core::{BlockHash, BlockHeight, BlockHeightRange, BlockId, ChainEpoch};
use zinder_postgres::{
    PostgresCanonicalReader, PostgresCanonicalSnapshot, PostgresPoolConfig, PostgresReaderConfig,
    PostgresStoreError, PostgresWalletBuildSession, PostgresWalletStore, PostgresWalletWriterFence,
    PostgresWriterFenceStatus, validate_postgres_identifier,
};
use zinder_store::CanonicalEventFence;
use zinder_wallet_projection::TransparentUtxoSetCommitment;
use zinder_wallet_projection::{
    REQUIRED_CANONICAL_REPLAY_CONTRACT, WALLET_STORE_CONTROL_KEY, WalletCanonicalSourceIdentity,
    WalletProjectionAccumulator, WalletProjectionBuildPlan, WalletProjectionBuildState,
    WalletProjectionContractError, WalletProjectionDigest, WalletProjectionFamilyRowCounts,
    WalletProjectionReadyEvidence, WalletProjectionSourcePosition, WalletStoreControlRecord,
    WalletTransitionError, WalletTransitionPlanLimits, WalletTransitionPlanner,
    WalletUndoSuffixCheck, WalletUtxoSetSummary, validate_transition_logical_byte_limit,
};

use self::chunk_prefetch::{
    CanonicalChunkSink, CanonicalChunkSource, ChunkRanges, LoadCancellation, load_and_digest,
    replay_chunks_one_ahead,
};

mod chunk_prefetch;

/// Default maximum canonical blocks fetched and planned per cold-build batch.
pub const DEFAULT_POSTGRES_BUILD_CHUNK_BLOCKS: NonZeroU32 = match NonZeroU32::new(1_024) {
    Some(blocks) => blocks,
    None => NonZeroU32::MIN,
};

/// Default logical-byte ceiling enforced on each planned transition batch.
pub const DEFAULT_POSTGRES_BUILD_MAX_LOGICAL_BYTES: NonZeroU64 =
    match NonZeroU64::new(64 * 1024 * 1024) {
        Some(bytes) => bytes,
        None => NonZeroU64::MIN,
    };

/// Default lease TTL for the wallet writer fence held during a cold build.
pub const DEFAULT_POSTGRES_BUILD_LEASE_TTL: Duration = Duration::from_secs(30);

/// Configuration for one bounded PostgreSQL wallet projection cold build.
#[derive(Clone, Debug)]
pub struct PostgresWalletBuildOptions {
    /// Canonical PostgreSQL + `.zseg` reader configuration.
    pub canonical_reader: PostgresReaderConfig,
    /// Optional historical canonical epoch to pin; `None` pins the current READY epoch.
    pub canonical_epoch: Option<zinder_core::ChainEpochId>,
    /// Target PostgreSQL wallet schema pool configuration.
    pub wallet_pool: PostgresPoolConfig,
    /// Owner identifier recorded in `wallet_writer_fence`.
    pub writer_owner_id: String,
    /// Lease duration claimed and renewed on `wallet_writer_fence`.
    pub writer_lease_ttl: Duration,
    /// Maximum reorg rollback depth configured on `wallet_control`.
    pub supported_reorg_depth: u32,
    /// Maximum canonical blocks fetched and planned per batch.
    pub chunk_blocks: NonZeroU32,
    /// Accounted logical-byte ceiling for one planned transition batch.
    pub max_transition_logical_bytes: NonZeroU64,
    /// Optional accounted byte limit on the retained live `reorg_undo` suffix.
    pub max_accounted_reorg_undo_bytes: Option<u64>,
    /// Whether the planner caches durable point reads inside unused batch budget.
    pub remember_durable_reads: bool,
}

impl PostgresWalletBuildOptions {
    /// Constructs cold-build options with bounded defaults (`1_024` blocks per
    /// chunk, `64 MiB` transition ceiling, `30s` writer lease).
    #[must_use]
    pub fn new(
        canonical_reader: PostgresReaderConfig,
        wallet_pool: PostgresPoolConfig,
        writer_owner_id: impl Into<String>,
        supported_reorg_depth: u32,
    ) -> Self {
        Self {
            canonical_reader,
            canonical_epoch: None,
            wallet_pool,
            writer_owner_id: writer_owner_id.into(),
            writer_lease_ttl: DEFAULT_POSTGRES_BUILD_LEASE_TTL,
            supported_reorg_depth,
            chunk_blocks: DEFAULT_POSTGRES_BUILD_CHUNK_BLOCKS,
            max_transition_logical_bytes: DEFAULT_POSTGRES_BUILD_MAX_LOGICAL_BYTES,
            max_accounted_reorg_undo_bytes: None,
            remember_durable_reads: true,
        }
    }

    /// Overrides the maximum canonical blocks fetched and planned per cold-build batch.
    #[must_use]
    pub const fn with_chunk_blocks(mut self, chunk_blocks: NonZeroU32) -> Self {
        self.chunk_blocks = chunk_blocks;
        self
    }

    /// Overrides the logical-byte ceiling enforced on each planned transition batch.
    #[must_use]
    pub const fn with_max_transition_logical_bytes(mut self, max_bytes: NonZeroU64) -> Self {
        self.max_transition_logical_bytes = max_bytes;
        self
    }
}

/// Measured evidence and boundedness counters from one PostgreSQL cold build.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PostgresWalletBuildReport {
    /// Exact canonical epoch, tip, and event sequence represented by the store.
    pub source_position: WalletProjectionSourcePosition,
    /// Authenticated digest of every canonical facts row through the source tip.
    pub source_sequence_digest: CanonicalBlockFactsSequenceDigest,
    /// Canonical settled tip bounding the retained undo suffix.
    pub settled_tip: BlockId,
    /// Digest of all seven logical wallet row families.
    pub projection_digest: WalletProjectionDigest,
    /// Full durable row accumulator from which `projection_digest` is derived.
    pub projection_accumulator: WalletProjectionAccumulator,
    /// Exact row counts published with `READY`.
    pub row_counts: WalletProjectionFamilyRowCounts,
    /// Exact current transparent UTXO aggregate.
    pub utxo_summary: WalletUtxoSetSummary,
    /// Total canonical blocks replayed across all batches.
    pub scanned_block_count: u64,
    /// Total canonical transactions inspected across all batches.
    pub scanned_transaction_count: u64,
    /// Number of atomic transition batches committed to PostgreSQL.
    pub applied_batch_count: u64,
    /// Number of times a dense chunk was split to stay within `max_transition_logical_bytes`.
    pub adaptive_split_count: u64,
    /// Maximum block count loaded in any single chunk (`<= options.chunk_blocks`).
    pub max_chunk_blocks_loaded: u32,
    /// Peak accounted logical bytes reached by any single planned batch.
    pub peak_batch_logical_bytes: u64,
    /// Peak accounted `reorg_undo` logical bytes observed during live-tail planning.
    pub peak_accounted_reorg_undo_bytes: u64,
    /// Complete wall-clock build duration.
    pub total_duration: Duration,
}

impl PostgresWalletBuildReport {
    /// Returns the exact canonical source identity represented by this READY build.
    #[must_use]
    pub const fn canonical_source_identity(&self) -> WalletCanonicalSourceIdentity {
        WalletCanonicalSourceIdentity::new(
            self.source_position,
            self.source_sequence_digest,
            self.settled_tip,
        )
    }
}

/// Admitted READY PostgreSQL wallet store and its cold-build report.
pub struct PostgresWalletBuildOutcome {
    /// Admitted READY wallet store (`writer_fence()` is `None` because the
    /// cold-build fence was released at completion).
    pub store: PostgresWalletStore,
    /// Measured evidence and boundedness counters from construction.
    pub report: PostgresWalletBuildReport,
}

/// Failure during PostgreSQL wallet projection cold build.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PostgresWalletBuildError {
    /// Build configuration failed validation before touching storage.
    #[error("invalid postgres wallet build configuration: {reason}")]
    InvalidConfig {
        /// Validation detail.
        reason: String,
    },
    /// Canonical reader admission or block replay failed.
    #[error("canonical postgres store failed during wallet build: {source}")]
    CanonicalStore {
        /// Underlying canonical store failure.
        #[source]
        source: PostgresStoreError,
    },
    /// Wallet schema admission, fencing, or commit failed.
    #[error("wallet postgres store failed during wallet build: {source}")]
    WalletStore {
        /// Underlying wallet store failure.
        #[source]
        source: PostgresStoreError,
    },
    /// Shared transition planner rejected a batch or hit a budget ceiling.
    #[error("wallet projection transition planning failed: {source}")]
    Transition {
        /// Underlying transition planner failure.
        #[source]
        source: WalletTransitionError<PostgresStoreError>,
    },
    /// Durable wallet or canonical facts contract failed validation.
    #[error("wallet projection contract failed: {source}")]
    Contract {
        /// Underlying projection contract failure.
        #[from]
        source: WalletProjectionContractError,
    },
    /// Canonical snapshot fence or linkage disagreed with the admitted build plan.
    #[error("canonical source fence mismatch: {reason}")]
    CanonicalFenceMismatch {
        /// Exact linkage or fence failure detail.
        reason: String,
    },
    /// Build stopped cleanly due to cooperative cancellation before publishing READY.
    #[error("postgres wallet projection build cancelled")]
    Cancelled,
}

/// Runs a bounded PostgreSQL wallet cold build from an admitted canonical
/// snapshot and publishes `READY` atomically with the final batch.
///
/// The `wallet_writer_fence` is held throughout the build and released before
/// returning on both success and failure.
pub async fn build_postgres_wallet_from_canonical(
    options: PostgresWalletBuildOptions,
) -> Result<PostgresWalletBuildOutcome, PostgresWalletBuildError> {
    build_postgres_wallet_from_canonical_with_cancellation(options, || false).await
}

/// Runs a bounded PostgreSQL wallet cold build while polling `cancelled`
/// between canonical chunk fetches and batch commits.
///
/// Cancellation before the final `finish_ready` commit leaves the wallet schema
/// in `BUILD_STATE_BUILDING` (never publishing a partial `READY`) and releases
/// the `wallet_writer_fence`.
pub async fn build_postgres_wallet_from_canonical_with_cancellation(
    options: PostgresWalletBuildOptions,
    cancelled: impl Fn() -> bool + Send + Sync,
) -> Result<PostgresWalletBuildOutcome, PostgresWalletBuildError> {
    let started = Instant::now();
    validate_build_options(&options)?;
    check_cancelled(&cancelled)?;

    let (_canonical_reader, canonical_snapshot, fence_status) =
        admit_canonical_source(&options).await?;
    let plan = validate_canonical_admission(&canonical_snapshot, &fence_status, &options)?;
    check_cancelled(&cancelled)?;

    PostgresWalletStore::admit_writer(&options.wallet_pool, canonical_snapshot.network())
        .await
        .map_err(|source| PostgresWalletBuildError::WalletStore { source })?;

    let fence = PostgresWalletStore::claim_writer_fence(
        &options.wallet_pool,
        &options.writer_owner_id,
        options.writer_lease_ttl,
    )
    .await
    .map_err(|source| PostgresWalletBuildError::WalletStore { source })?;

    let heartbeat = spawn_wallet_lease_heartbeat(
        options.wallet_pool.clone(),
        fence.clone(),
        options.writer_lease_ttl,
    );

    let build_outcome = execute_fenced_cold_build(
        &options,
        &canonical_snapshot,
        &plan,
        fence.clone(),
        &heartbeat,
        &cancelled,
    )
    .await;

    drop(heartbeat);
    release_fence_after_build(&options.wallet_pool, &fence, build_outcome, started).await
}

struct AdmittedCanonicalBuildPlan {
    epoch: ChainEpoch,
    event_fence: CanonicalEventFence,
    first_height: BlockHeight,
    predecessor_tip: BlockId,
    settled_tip: BlockId,
}

struct BuildProgressState {
    base_evidence: WalletProjectionReadyEvidence,
    writer_generation: u64,
    expected_parent_hash: BlockHash,
    scanned_block_count: u64,
    scanned_transaction_count: u64,
    applied_batch_count: u64,
    adaptive_split_count: u64,
    max_chunk_blocks_loaded: u32,
    peak_batch_logical_bytes: u64,
    peak_accounted_reorg_undo_bytes: u64,
}

impl BuildProgressState {
    fn new(plan: &AdmittedCanonicalBuildPlan) -> Self {
        let accumulator = WalletProjectionAccumulator::empty();
        let digest = accumulator.display_digest();
        let initial_seq = CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::V1,
        )
        .finish();
        let base_evidence = WalletProjectionReadyEvidence {
            source_position: WalletProjectionSourcePosition::new(
                plan.epoch.id,
                plan.predecessor_tip,
                plan.event_fence.chain_event_sequence(),
            ),
            source_sequence_digest: initial_seq,
            settled_tip: plan.predecessor_tip,
            projection_digest: digest,
            projection_accumulator: accumulator,
            row_counts: WalletProjectionFamilyRowCounts::default(),
            utxo_summary: WalletUtxoSetSummary {
                utxo_count: 0,
                total_value_zat: 0,
                commitment: TransparentUtxoSetCommitment::empty(),
            },
        };
        Self {
            base_evidence,
            writer_generation: 0,
            expected_parent_hash: plan.predecessor_tip.hash,
            scanned_block_count: 0,
            scanned_transaction_count: 0,
            applied_batch_count: 0,
            adaptive_split_count: 0,
            max_chunk_blocks_loaded: 0,
            peak_batch_logical_bytes: 0,
            peak_accounted_reorg_undo_bytes: 0,
        }
    }

    const fn record_replayed_block(&mut self) {
        self.scanned_block_count = self.scanned_block_count.saturating_add(1);
    }

    fn into_report(
        self,
        ready: &WalletProjectionReadyEvidence,
        total_duration: Duration,
    ) -> PostgresWalletBuildReport {
        PostgresWalletBuildReport {
            source_position: ready.source_position,
            source_sequence_digest: ready.source_sequence_digest,
            settled_tip: ready.settled_tip,
            projection_digest: ready.projection_digest,
            projection_accumulator: ready.projection_accumulator.clone(),
            row_counts: ready.row_counts,
            utxo_summary: ready.utxo_summary.clone(),
            scanned_block_count: self.scanned_block_count,
            scanned_transaction_count: self.scanned_transaction_count,
            applied_batch_count: self.applied_batch_count,
            adaptive_split_count: self.adaptive_split_count,
            max_chunk_blocks_loaded: self.max_chunk_blocks_loaded,
            peak_batch_logical_bytes: self.peak_batch_logical_bytes,
            peak_accounted_reorg_undo_bytes: self.peak_accounted_reorg_undo_bytes,
            total_duration,
        }
    }
}

pub(crate) struct LeaseHeartbeatGuard {
    stop_tx: watch::Sender<bool>,
    lost_rx: watch::Receiver<Option<(u64, String)>>,
    handle: tokio::task::JoinHandle<()>,
}

impl LeaseHeartbeatGuard {
    pub(crate) fn lost_fence(&self) -> Option<PostgresStoreError> {
        self.lost_rx
            .borrow()
            .as_ref()
            .map(
                |(expected_term, reason)| PostgresStoreError::WriterFenceLost {
                    expected_term: *expected_term,
                    reason: reason.clone(),
                },
            )
    }
}

impl Drop for LeaseHeartbeatGuard {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
        self.handle.abort();
    }
}

pub(crate) fn spawn_wallet_lease_heartbeat(
    pool_config: PostgresPoolConfig,
    fence: PostgresWalletWriterFence,
    lease_ttl: Duration,
) -> LeaseHeartbeatGuard {
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let (lost_tx, lost_rx) = watch::channel(None);
    let interval = (lease_ttl / 3).max(Duration::from_millis(250));
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop_rx.changed() => return,
                () = tokio::time::sleep(interval) => {}
            }
            if let Err(err) =
                PostgresWalletStore::renew_writer_fence(&pool_config, &fence, lease_ttl).await
            {
                tracing::warn!(
                    target: "zinder::projector",
                    event = "wallet_writer_lease_heartbeat_failed",
                    lease_term = fence.lease_term,
                    %err,
                    "background wallet writer lease renewal failed"
                );
                if let PostgresStoreError::WriterFenceLost {
                    expected_term,
                    reason,
                } = err
                {
                    let _ = lost_tx.send(Some((expected_term, reason)));
                    return;
                }
            }
        }
    });
    LeaseHeartbeatGuard {
        stop_tx,
        lost_rx,
        handle,
    }
}

async fn release_fence_after_build(
    wallet_pool: &PostgresPoolConfig,
    fence: &PostgresWalletWriterFence,
    build_outcome: Result<(PostgresWalletStore, BuildProgressState), PostgresWalletBuildError>,
    started: Instant,
) -> Result<PostgresWalletBuildOutcome, PostgresWalletBuildError> {
    let release_res = PostgresWalletStore::release_writer_fence(wallet_pool, fence).await;
    match build_outcome {
        Ok((mut store, progress)) => {
            release_res.map_err(|source| PostgresWalletBuildError::WalletStore { source })?;
            store.set_writer_fence(None);
            let ready = store
                .snapshot()
                .ready_evidence()
                .map_err(|source| PostgresWalletBuildError::WalletStore { source })?
                .clone();
            let report = progress.into_report(&ready, started.elapsed());
            Ok(PostgresWalletBuildOutcome { store, report })
        }
        Err(build_err) => {
            if let Err(release_err) = release_res {
                tracing::warn!(
                    target: "zinder::projector",
                    event = "wallet_writer_lease_release_failed",
                    %release_err,
                    "could not release wallet writer fence after cold-build failure"
                );
            }
            Err(build_err)
        }
    }
}

fn validate_build_options(
    options: &PostgresWalletBuildOptions,
) -> Result<(), PostgresWalletBuildError> {
    if options.writer_owner_id.is_empty() {
        return Err(PostgresWalletBuildError::InvalidConfig {
            reason: "writer_owner_id must not be empty".to_owned(),
        });
    }
    if options.writer_lease_ttl.is_zero() {
        return Err(PostgresWalletBuildError::InvalidConfig {
            reason: "writer_lease_ttl must be non-zero".to_owned(),
        });
    }
    validate_transition_logical_byte_limit::<PostgresStoreError>(
        options.max_transition_logical_bytes,
    )
    .map_err(|source| PostgresWalletBuildError::Transition { source })?;
    PostgresCanonicalReader::validate_config(&options.canonical_reader)
        .map_err(|source| PostgresWalletBuildError::CanonicalStore { source })?;
    let _ = validate_postgres_identifier(&options.wallet_pool.schema_name, "wallet schema name")
        .map_err(|source| PostgresWalletBuildError::WalletStore { source })?;
    Ok(())
}

async fn admit_canonical_source(
    options: &PostgresWalletBuildOptions,
) -> Result<
    (
        PostgresCanonicalReader,
        PostgresCanonicalSnapshot,
        PostgresWriterFenceStatus,
    ),
    PostgresWalletBuildError,
> {
    let reader_cfg = options.canonical_reader.clone();
    match options.canonical_epoch {
        Some(epoch_id) => PostgresCanonicalReader::open_at_epoch(reader_cfg, epoch_id).await,
        None => PostgresCanonicalReader::open(reader_cfg).await,
    }
    .map_err(|source| PostgresWalletBuildError::CanonicalStore { source })
}

fn validate_canonical_admission(
    snapshot: &PostgresCanonicalSnapshot,
    fence_status: &PostgresWriterFenceStatus,
    options: &PostgresWalletBuildOptions,
) -> Result<AdmittedCanonicalBuildPlan, PostgresWalletBuildError> {
    if let Some(damage) = fence_status.canonical_store_damaged {
        return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
            reason: format!("canonical store reports recorded damage: {damage:?}"),
        });
    }
    let event_fence = snapshot.event_fence();
    if event_fence.replay_contract() != REQUIRED_CANONICAL_REPLAY_CONTRACT {
        return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
            reason: format!(
                "canonical replay contract {:?} differs from required {:?}",
                event_fence.replay_contract(),
                REQUIRED_CANONICAL_REPLAY_CONTRACT
            ),
        });
    }
    let reorg_window = snapshot.reorg_window_blocks();
    if options.supported_reorg_depth < reorg_window {
        return Err(PostgresWalletBuildError::InvalidConfig {
            reason: format!(
                "supported_reorg_depth {} < canonical reorg_window_blocks {reorg_window}",
                options.supported_reorg_depth
            ),
        });
    }
    let epoch = snapshot.chain_epoch();
    let visible_tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
    if event_fence.visible_tip() != visible_tip || event_fence.chain_epoch_id() != epoch.id {
        return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
            reason: "canonical event fence disagrees with admitted chain epoch".to_owned(),
        });
    }
    if event_fence.chain_event_sequence() == 0 {
        return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
            reason: "canonical event sequence must be >= 1".to_owned(),
        });
    }
    let bounds = snapshot.history_bounds();
    let first_height = bounds.first_available_height();
    let predecessor_tip = bounds
        .preceding_checkpoint()
        .unwrap_or_else(|| BlockId::new(BlockHeight::new(0), snapshot.network().genesis_hash()));
    let settled_tip = BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash);
    if epoch.visible_tip_height < first_height
        || settled_tip.height < predecessor_tip.height
        || epoch.visible_tip_height < settled_tip.height
    {
        return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
            reason: "canonical epoch tip bounds are inconsistent with retained history".to_owned(),
        });
    }
    let live_span = epoch
        .visible_tip_height
        .value()
        .saturating_sub(settled_tip.height.value());
    if live_span > options.supported_reorg_depth {
        return Err(PostgresWalletBuildError::InvalidConfig {
            reason: format!(
                "canonical unsettled live span {live_span} exceeds supported_reorg_depth {}",
                options.supported_reorg_depth
            ),
        });
    }
    Ok(AdmittedCanonicalBuildPlan {
        epoch,
        event_fence,
        first_height,
        predecessor_tip,
        settled_tip,
    })
}

#[allow(
    clippy::too_many_arguments,
    reason = "cold build threads the canonical plan, lease, and cancellation through explicitly"
)]
async fn execute_fenced_cold_build(
    options: &PostgresWalletBuildOptions,
    canonical: &PostgresCanonicalSnapshot,
    plan: &AdmittedCanonicalBuildPlan,
    fence: PostgresWalletWriterFence,
    heartbeat: &LeaseHeartbeatGuard,
    cancelled: &(dyn Fn() -> bool + Send + Sync),
) -> Result<(PostgresWalletStore, BuildProgressState), PostgresWalletBuildError> {
    let session = PostgresWalletStore::begin_cold_build(
        options.wallet_pool.clone(),
        canonical.network(),
        options.supported_reorg_depth,
        plan.predecessor_tip,
        fence,
    )
    .await
    .map_err(|source| PostgresWalletBuildError::WalletStore { source })?;

    let mut progress = BuildProgressState::new(plan);
    let mut session_slot = Some(session);
    let settled_store = if plan.first_height <= plan.settled_tip.height {
        let ctx = PhaseExecutionContext {
            options,
            canonical,
            plan,
            is_settled_phase: true,
        };
        replay_phase_in_chunks(
            &mut session_slot,
            &ctx,
            BlockHeightRange::inclusive(plan.first_height, plan.settled_tip.height),
            &mut progress,
            heartbeat,
            cancelled,
        )
        .await?
    } else {
        None
    };

    let finished_store = if plan.settled_tip.height < plan.epoch.visible_tip_height {
        let live_start = plan.settled_tip.height.next().ok_or_else(|| {
            PostgresWalletBuildError::CanonicalFenceMismatch {
                reason: "live tail starts beyond the block height domain".to_owned(),
            }
        })?;
        let ctx = PhaseExecutionContext {
            options,
            canonical,
            plan,
            is_settled_phase: false,
        };
        replay_phase_in_chunks(
            &mut session_slot,
            &ctx,
            BlockHeightRange::inclusive(live_start, plan.epoch.visible_tip_height),
            &mut progress,
            heartbeat,
            cancelled,
        )
        .await?
    } else {
        settled_store
    };

    let store = finished_store.ok_or_else(|| PostgresWalletBuildError::CanonicalFenceMismatch {
        reason: "cold build ended without publishing READY at canonical visible_tip".to_owned(),
    })?;
    Ok((store, progress))
}

struct PhaseExecutionContext<'a> {
    options: &'a PostgresWalletBuildOptions,
    canonical: &'a PostgresCanonicalSnapshot,
    plan: &'a AdmittedCanonicalBuildPlan,
    is_settled_phase: bool,
}

#[allow(
    clippy::too_many_arguments,
    reason = "the phase loop tracks explicit session, context, bounds, progress, lease, and cancellation"
)]
async fn replay_phase_in_chunks(
    session_slot: &mut Option<PostgresWalletBuildSession>,
    ctx: &PhaseExecutionContext<'_>,
    phase_range: BlockHeightRange,
    progress: &mut BuildProgressState,
    heartbeat: &LeaseHeartbeatGuard,
    cancelled: &(dyn Fn() -> bool + Send + Sync),
) -> Result<Option<PostgresWalletStore>, PostgresWalletBuildError> {
    let source = SnapshotChunkSource {
        canonical: Arc::new(ctx.canonical.clone()),
    };
    let mut sink = ChunkApplier {
        session_slot,
        ctx,
        progress,
        heartbeat,
        cancelled,
        finished_store: None,
    };
    replay_chunks_one_ahead(
        &source,
        ChunkRanges::new(phase_range, ctx.options.chunk_blocks),
        &mut sink,
        cancelled,
    )
    .await?;
    Ok(sink.finished_store)
}

/// Canonical blocks loaded for one chunk, in requested height order, before
/// any order-dependent validation.
type LoadedCanonicalChunk = Vec<Option<ValidatedCanonicalBlockReplay>>;

/// Loads chunks from the admitted canonical snapshot on prefetch tasks.
struct SnapshotChunkSource {
    canonical: Arc<PostgresCanonicalSnapshot>,
}

impl CanonicalChunkSource for SnapshotChunkSource {
    type Chunk = LoadedCanonicalChunk;

    fn load(
        &self,
        range: BlockHeightRange,
        cancel: LoadCancellation,
    ) -> impl Future<Output = Result<LoadedCanonicalChunk, PostgresWalletBuildError>> + Send + 'static
    {
        let canonical = Arc::clone(&self.canonical);
        async move { load_canonical_chunk(&canonical, range, &cancel).await }
    }
}

/// Validates each loaded chunk against the build's parent-hash chain and
/// commits it, in ascending height order.
struct ChunkApplier<'a, 'ctx> {
    session_slot: &'a mut Option<PostgresWalletBuildSession>,
    ctx: &'a PhaseExecutionContext<'ctx>,
    progress: &'a mut BuildProgressState,
    heartbeat: &'a LeaseHeartbeatGuard,
    cancelled: &'a (dyn Fn() -> bool + Send + Sync),
    finished_store: Option<PostgresWalletStore>,
}

impl CanonicalChunkSink for ChunkApplier<'_, '_> {
    type Chunk = LoadedCanonicalChunk;

    fn ensure_writable(&self) -> Result<(), PostgresWalletBuildError> {
        ensure_fence_alive(self.heartbeat)
    }

    async fn apply(
        &mut self,
        range: BlockHeightRange,
        loaded: LoadedCanonicalChunk,
    ) -> Result<(), PostgresWalletBuildError> {
        let chunk = validate_loaded_chunk(range, loaded, self.progress)?;
        let is_final_chunk_of_build = range.end == self.ctx.plan.epoch.visible_tip_height;
        self.finished_store = apply_chunk_with_adaptive_split(
            self.session_slot,
            self.ctx,
            chunk,
            is_final_chunk_of_build,
            self.progress,
            self.cancelled,
        )
        .await?;
        Ok(())
    }
}

/// Refuses the next chunk once the lease heartbeat has recorded a lost writer
/// fence, so a builder that lost its lease never validates or plans against
/// tables a new owner may have truncated.
fn ensure_fence_alive(heartbeat: &LeaseHeartbeatGuard) -> Result<(), PostgresWalletBuildError> {
    heartbeat.lost_fence().map_or(Ok(()), |lost| {
        Err(PostgresWalletBuildError::WalletStore { source: lost })
    })
}

/// Fetches `range` in one canonical read and computes each block's replay
/// digest.
///
/// The whole chunk is planned in one PostgreSQL read transaction. Digests run
/// on a blocking worker, and the load stops before its read or its next digest
/// section once `cancel` is requested. It runs ahead of the wallet writer, so it reads
/// no build progress and checks no linkage.
async fn load_canonical_chunk(
    canonical: &PostgresCanonicalSnapshot,
    range: BlockHeightRange,
    cancel: &LoadCancellation,
) -> Result<LoadedCanonicalChunk, PostgresWalletBuildError> {
    let heights: Vec<BlockHeight> = range.into_iter().collect();
    load_and_digest(
        cancel,
        async {
            canonical
                .block_replay_facts_batch(&heights)
                .await
                .map_err(|source| PostgresWalletBuildError::CanonicalStore { source })
        },
        replay_from_authenticated_facts,
    )
    .await
}

/// Encodes and hashes one block's authenticated facts into its replay.
fn replay_from_authenticated_facts(facts: CanonicalBlockFacts) -> ValidatedCanonicalBlockReplay {
    ValidatedCanonicalBlockReplay::from_authenticated_facts(
        facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    )
}

/// Checks that `loaded` holds exactly the blocks of `range`, each linked to its
/// predecessor, and advances the build's parent-hash chain past them.
fn validate_loaded_chunk(
    range: BlockHeightRange,
    loaded: LoadedCanonicalChunk,
    progress: &mut BuildProgressState,
) -> Result<Arc<[ValidatedCanonicalBlockReplay]>, PostgresWalletBuildError> {
    let heights: Vec<BlockHeight> = range.into_iter().collect();
    let chunk_len = u32::try_from(heights.len()).unwrap_or(u32::MAX);
    progress.max_chunk_blocks_loaded = progress.max_chunk_blocks_loaded.max(chunk_len);

    if loaded.len() != heights.len() {
        return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
            reason: format!(
                "canonical batch returned {} blocks for {} requested heights",
                loaded.len(),
                heights.len()
            ),
        });
    }

    let mut replays = Vec::with_capacity(heights.len());
    for (expected_height, maybe_replay) in heights.into_iter().zip(loaded) {
        let replay =
            maybe_replay.ok_or_else(|| PostgresWalletBuildError::CanonicalFenceMismatch {
                reason: format!(
                    "canonical snapshot is missing block facts at height {}",
                    expected_height.value()
                ),
            })?;
        let header = &replay.facts().block_header;
        if header.height != expected_height {
            return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
                reason: format!(
                    "canonical block height {} != expected {}",
                    header.height.value(),
                    expected_height.value()
                ),
            });
        }
        if header.parent_hash != progress.expected_parent_hash {
            return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
                reason: format!(
                    "canonical parent hash mismatch at height {}",
                    expected_height.value()
                ),
            });
        }
        progress.expected_parent_hash = header.block_hash;
        progress.scanned_transaction_count = progress
            .scanned_transaction_count
            .saturating_add(u64::try_from(replay.facts().transactions.len()).unwrap_or(u64::MAX));
        progress.record_replayed_block();
        replays.push(replay);
    }

    Ok(Arc::from(replays))
}

#[allow(
    clippy::too_many_arguments,
    reason = "adaptive slice loop tracks explicit session, context, chunk bounds, and progress"
)]
async fn apply_chunk_with_adaptive_split(
    session_slot: &mut Option<PostgresWalletBuildSession>,
    ctx: &PhaseExecutionContext<'_>,
    chunk: Arc<[ValidatedCanonicalBlockReplay]>,
    is_final_chunk_of_build: bool,
    progress: &mut BuildProgressState,
    cancelled: &(dyn Fn() -> bool + Send + Sync),
) -> Result<Option<PostgresWalletStore>, PostgresWalletBuildError> {
    let mut pending = VecDeque::from([(0_usize, chunk.len())]);
    let mut finished_store = None;

    while let Some((start, end)) = pending.pop_front() {
        check_cancelled(cancelled)?;
        let is_final_slice = is_final_chunk_of_build && end == chunk.len();
        let session = session_slot.as_ref().ok_or_else(|| {
            PostgresWalletBuildError::CanonicalFenceMismatch {
                reason: "build session already consumed before final slice".to_owned(),
            }
        })?;

        let planned = plan_subslice(
            session,
            ctx,
            Arc::clone(&chunk),
            (start, end),
            is_final_slice,
            &progress.base_evidence,
        )
        .await;

        match planned {
            Ok(transition) => {
                // Cancellation during the planning transaction must leave the
                // store BUILDING, not publish the planned READY.
                check_cancelled(cancelled)?;
                let sub_end_tip = replay_block_id(&chunk[end - 1]);
                let next_settled_tip = subslice_settled_tip(ctx, &chunk[start..end]);
                match commit_planned_subslice(
                    session_slot,
                    ctx,
                    transition,
                    (sub_end_tip, next_settled_tip, is_final_slice),
                    progress,
                )
                .await
                {
                    Ok(maybe_store) => finished_store = maybe_store,
                    Err(PostgresWalletBuildError::Transition {
                        source: WalletTransitionError::LogicalByteLimitExceeded { .. },
                    }) if end - start > 1 => {
                        enqueue_split(&mut pending, start, end, progress);
                    }
                    Err(err) => return Err(err),
                }
            }
            Err(PostgresWalletBuildError::Transition {
                source: WalletTransitionError::LogicalByteLimitExceeded { .. },
            }) if end - start > 1 => {
                enqueue_split(&mut pending, start, end, progress);
            }
            Err(err) => return Err(err),
        }
    }

    Ok(finished_store)
}

async fn commit_planned_subslice(
    session_slot: &mut Option<PostgresWalletBuildSession>,
    ctx: &PhaseExecutionContext<'_>,
    mut transition: zinder_wallet_projection::PlannedWalletTransition,
    (sub_end_tip, next_settled_tip, is_final_slice): (BlockId, BlockId, bool),
    progress: &mut BuildProgressState,
) -> Result<Option<PostgresWalletStore>, PostgresWalletBuildError> {
    let next_gen = progress
        .writer_generation
        .checked_add(1)
        .ok_or(WalletTransitionError::TransitionGenerationOverflow)
        .map_err(|source| PostgresWalletBuildError::Transition { source })?;
    let next_control = build_next_control(
        ctx,
        next_gen,
        next_settled_tip,
        is_final_slice,
        &transition.ready_evidence,
    );
    let encoded_control = next_control.encode()?;
    transition
        .logical_bytes
        .reserve_control(WALLET_STORE_CONTROL_KEY, &encoded_control)
        .map_err(|source| PostgresWalletBuildError::Transition { source })?;

    let publication = transition.to_publication(progress.writer_generation, next_control)?;
    progress.peak_batch_logical_bytes = progress
        .peak_batch_logical_bytes
        .max(transition.logical_bytes.accounted_bytes());
    progress.peak_accounted_reorg_undo_bytes = progress
        .peak_accounted_reorg_undo_bytes
        .max(transition.peak_undo_bytes);
    progress.applied_batch_count = progress.applied_batch_count.saturating_add(1);
    progress.base_evidence = transition.ready_evidence;
    progress.writer_generation = next_gen;

    if is_final_slice {
        verify_final_ready_evidence(ctx.plan, &progress.base_evidence)?;
        let owned_session = session_slot.take().ok_or_else(|| {
            PostgresWalletBuildError::CanonicalFenceMismatch {
                reason: "build session missing for final READY publication".to_owned(),
            }
        })?;
        let store = owned_session
            .finish_ready(publication)
            .await
            .map_err(|source| PostgresWalletBuildError::WalletStore { source })?;
        Ok(Some(store))
    } else {
        let mut_session = session_slot.as_mut().ok_or_else(|| {
            PostgresWalletBuildError::CanonicalFenceMismatch {
                reason: "build session missing for BUILDING batch".to_owned(),
            }
        })?;
        mut_session
            .apply_building_batch(sub_end_tip, publication)
            .await
            .map_err(|source| PostgresWalletBuildError::WalletStore { source })?;
        Ok(None)
    }
}

fn enqueue_split(
    pending: &mut VecDeque<(usize, usize)>,
    start: usize,
    end: usize,
    progress: &mut BuildProgressState,
) {
    let mid = start + (end - start) / 2;
    pending.push_front((mid, end));
    pending.push_front((start, mid));
    progress.adaptive_split_count = progress.adaptive_split_count.saturating_add(1);
}

#[allow(
    clippy::too_many_arguments,
    reason = "planner bridge passes explicit slice bounds and base evidence across spawn_blocking"
)]
async fn plan_subslice(
    session: &PostgresWalletBuildSession,
    ctx: &PhaseExecutionContext<'_>,
    chunk: Arc<[ValidatedCanonicalBlockReplay]>,
    (start, end): (usize, usize),
    is_final_slice: bool,
    base: &WalletProjectionReadyEvidence,
) -> Result<zinder_wallet_projection::PlannedWalletTransition, PostgresWalletBuildError> {
    let control = session.control().clone();
    let base_clone = base.clone();
    let max_undo_bytes = if ctx.is_settled_phase {
        None
    } else {
        ctx.options.max_accounted_reorg_undo_bytes
    };
    let limits = WalletTransitionPlanLimits {
        max_logical_bytes: ctx.options.max_transition_logical_bytes,
        max_undo_bytes,
        remember_durable_reads: ctx.options.remember_durable_reads,
    };
    let resulting_settled_tip = subslice_settled_tip(ctx, &chunk[start..end]);
    let sub_end_tip = replay_block_id(&chunk[end - 1]);
    let next_source_position = WalletProjectionSourcePosition::new(
        ctx.plan.epoch.id,
        sub_end_tip,
        ctx.plan.event_fence.chain_event_sequence(),
    );
    let undo_suffix_check = if is_final_slice {
        WalletUndoSuffixCheck::Full
    } else {
        WalletUndoSuffixCheck::Incremental
    };

    let plan_outcome = session
        .read_transaction_async(move |read_txn| {
            let sub_slice = &chunk[start..end];
            let first_height = sub_slice[0].facts().block_header.height;
            let last_height = sub_slice[sub_slice.len() - 1].facts().block_header.height;
            let range = BlockHeightRange::inclusive(first_height, last_height);

            let planned = (|| {
                let mut planner = WalletTransitionPlanner::from_ready_evidence(
                    read_txn,
                    &control,
                    &base_clone,
                    limits,
                )?;
                planner.apply_replay_range(range, sub_slice.iter().cloned().map(Ok))?;
                planner.advance_settled_tip(resulting_settled_tip)?;
                planner.require_publishable_undo_suffix(undo_suffix_check)?;
                planner.finish(next_source_position)
            })();

            match planned {
                Ok(transition) => Ok(Ok(transition)),
                Err(WalletTransitionError::Store(store_err)) => Err(store_err),
                Err(other) => Ok(Err(other)),
            }
        })
        .await
        .map_err(|source| PostgresWalletBuildError::WalletStore { source })?;

    plan_outcome.map_err(|source| PostgresWalletBuildError::Transition { source })
}

fn subslice_settled_tip(
    ctx: &PhaseExecutionContext<'_>,
    sub_slice: &[ValidatedCanonicalBlockReplay],
) -> BlockId {
    if ctx.is_settled_phase {
        replay_block_id(&sub_slice[sub_slice.len() - 1])
    } else {
        ctx.plan.settled_tip
    }
}

fn build_next_control(
    ctx: &PhaseExecutionContext<'_>,
    writer_generation: u64,
    next_settled_tip: BlockId,
    is_final_slice: bool,
    ready_evidence: &WalletProjectionReadyEvidence,
) -> WalletStoreControlRecord {
    let build_state = if is_final_slice {
        WalletProjectionBuildState::Ready(ready_evidence.clone())
    } else {
        WalletProjectionBuildState::Building(WalletProjectionBuildPlan::new(next_settled_tip))
    };
    WalletStoreControlRecord {
        network: ctx.canonical.network(),
        supported_reorg_depth: ctx.options.supported_reorg_depth,
        writer_generation,
        build_state,
    }
}

fn verify_final_ready_evidence(
    plan: &AdmittedCanonicalBuildPlan,
    ready: &WalletProjectionReadyEvidence,
) -> Result<(), PostgresWalletBuildError> {
    if ready.source_sequence_digest != plan.event_fence.sequence_digest() {
        return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
            reason: "replayed canonical sequence digest differs from admitted canonical fence"
                .to_owned(),
        });
    }
    if ready.source_position.tip != plan.event_fence.visible_tip() {
        return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
            reason: "replayed visible tip differs from admitted canonical fence".to_owned(),
        });
    }
    if ready.settled_tip != plan.settled_tip {
        return Err(PostgresWalletBuildError::CanonicalFenceMismatch {
            reason: "replayed settled tip differs from admitted canonical epoch".to_owned(),
        });
    }
    Ok(())
}

pub(crate) fn replay_block_id(replay: &ValidatedCanonicalBlockReplay) -> BlockId {
    let header = &replay.facts().block_header;
    BlockId::new(header.height, header.block_hash)
}

fn check_cancelled(
    cancelled: &(dyn Fn() -> bool + Send + Sync),
) -> Result<(), PostgresWalletBuildError> {
    if cancelled() {
        return Err(PostgresWalletBuildError::Cancelled);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use secrecy::SecretString;
    use tempfile::TempDir;
    use zinder_core::Network;
    use zinder_postgres::{PostgresPoolConfig, PostgresReaderConfig};
    use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
    use zinder_wallet_projection::MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES;

    use super::*;

    fn test_options(
        dir: &TempDir,
        wallet_schema: &str,
        owner_id: &str,
    ) -> Result<PostgresWalletBuildOptions, Box<dyn std::error::Error>> {
        let blob_store: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(dir.path())?);
        let dsn =
            SecretString::from("postgresql://postgres:postgres@127.0.0.1:5432/zinder".to_owned());
        let canonical_reader = PostgresReaderConfig::new(
            PostgresPoolConfig::new(dsn.clone(), "zinder_canon"),
            blob_store,
            Network::ZcashRegtest,
        );
        let wallet_pool = PostgresPoolConfig::new(dsn, wallet_schema);
        Ok(PostgresWalletBuildOptions::new(
            canonical_reader,
            wallet_pool,
            owner_id,
            16,
        ))
    }

    /// Builds a heartbeat guard whose loss channel already holds `lost`.
    fn heartbeat_reporting(lost: Option<(u64, String)>) -> LeaseHeartbeatGuard {
        let (stop_tx, _stop_rx) = watch::channel(false);
        let (_lost_tx, lost_rx) = watch::channel(lost);
        LeaseHeartbeatGuard {
            stop_tx,
            lost_rx,
            handle: tokio::spawn(async {}),
        }
    }

    #[tokio::test]
    async fn a_lost_writer_fence_refuses_the_next_chunk() {
        let lost = heartbeat_reporting(Some((7, "lease taken by projector-2".to_owned())));
        assert!(matches!(
            ensure_fence_alive(&lost),
            Err(PostgresWalletBuildError::WalletStore {
                source: PostgresStoreError::WriterFenceLost {
                    expected_term: 7,
                    ref reason,
                },
            }) if reason == "lease taken by projector-2"
        ));

        let held = heartbeat_reporting(None);
        assert!(matches!(ensure_fence_alive(&held), Ok(())));
    }

    #[test]
    fn build_options_validation_rejects_invalid_inputs_and_state_is_constant_size()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TempDir::new()?;
        let valid = test_options(&dir, "zinder_wallet", "projector-1")?;
        validate_build_options(&valid)?;

        let empty_owner = test_options(&dir, "zinder_wallet", "")?;
        assert!(matches!(
            validate_build_options(&empty_owner),
            Err(PostgresWalletBuildError::InvalidConfig { .. })
        ));

        let mut zero_ttl = test_options(&dir, "zinder_wallet", "projector-1")?;
        zero_ttl.writer_lease_ttl = Duration::ZERO;
        assert!(matches!(
            validate_build_options(&zero_ttl),
            Err(PostgresWalletBuildError::InvalidConfig { .. })
        ));

        let mut huge_limit = test_options(&dir, "zinder_wallet", "projector-1")?;
        huge_limit.max_transition_logical_bytes =
            NonZeroU64::new(MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES + 1)
                .ok_or("non-zero")?;
        assert!(matches!(
            validate_build_options(&huge_limit),
            Err(PostgresWalletBuildError::Transition {
                source: WalletTransitionError::InvalidLogicalByteLimit { .. }
            })
        ));

        let bad_schema = test_options(&dir, "pg_bad", "projector-1")?;
        assert!(matches!(
            validate_build_options(&bad_schema),
            Err(PostgresWalletBuildError::WalletStore { .. })
        ));

        // Structural O(1) progress state: no chain or UTXO collections live in BuildProgressState.
        assert!(std::mem::size_of::<BuildProgressState>() < 8192);
        Ok(())
    }

    use zinder_canonical_facts::{
        CanonicalBlockFacts, CanonicalBlockFactsDigest, CanonicalBlockFactsSequenceDigest,
        SerializedBytesDigest,
    };
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, BlockHeaderArtifact, BlockHeight, BlockId, ChainEpoch,
        ChainEpochId, ChainTipMetadata, UnixTimestampMillis,
    };
    use zinder_store::CanonicalEventFence;
    use zinder_wallet_projection::WalletProjectionSourcePosition;

    fn sequence_digest(
        count: u64,
    ) -> Result<CanonicalBlockFactsSequenceDigest, Box<dyn std::error::Error>> {
        let mut builder = CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::V1,
        );
        for index in 0..count {
            builder.try_append(reference_digest(index))?;
        }
        Ok(builder.finish())
    }

    fn reference_digest(index: u64) -> CanonicalBlockFactsDigest {
        let mut bytes = [0_u8; 32];
        bytes[..8].copy_from_slice(&index.to_le_bytes());
        CanonicalBlockFactsDigest::from_reference_encoding(
            CanonicalBlockFactsDigestVersion::V1,
            &bytes,
        )
    }

    fn plan_at_fence(
        fence_digest: CanonicalBlockFactsSequenceDigest,
    ) -> AdmittedCanonicalBuildPlan {
        let visible_tip = BlockId::new(BlockHeight::new(16), BlockHash::from_bytes([0x16; 32]));
        let settled_tip = BlockId::new(BlockHeight::new(13), BlockHash::from_bytes([0x13; 32]));
        let epoch = ChainEpoch {
            id: ChainEpochId::new(3),
            network: Network::ZcashRegtest,
            visible_tip_height: visible_tip.height,
            visible_tip_hash: visible_tip.hash,
            settled_tip_height: settled_tip.height,
            settled_tip_hash: settled_tip.hash,
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(0),
        };
        AdmittedCanonicalBuildPlan {
            epoch,
            event_fence: CanonicalEventFence::new(7, epoch.id, 9, visible_tip, fence_digest),
            first_height: BlockHeight::new(1),
            predecessor_tip: BlockId::new(BlockHeight::new(0), BlockHash::from_bytes([0; 32])),
            settled_tip,
        }
    }

    fn linked_replay(height: u32, parent: u8) -> ValidatedCanonicalBlockReplay {
        let hash_byte = u8::try_from(height).unwrap_or(u8::MAX);
        let block_hash = BlockHash::from_bytes([hash_byte; 32]);
        let facts = CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                BlockHeight::new(height),
                block_hash,
                BlockHash::from_bytes([parent; 32]),
                [0; 32],
                [0; 32],
                i64::from(height),
                0,
                [0; 32],
                0,
                0,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
                &block_hash.as_bytes(),
            ),
            transactions: Vec::new(),
        };
        ValidatedCanonicalBlockReplay::from_authenticated_facts(
            facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )
    }

    fn heights(start: u32, end: u32) -> BlockHeightRange {
        BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
    }

    fn fence_mismatch_reason<T>(
        outcome: Result<T, PostgresWalletBuildError>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        match outcome {
            Err(PostgresWalletBuildError::CanonicalFenceMismatch { reason }) => Ok(reason),
            Err(other) => Err(format!("unexpected error {other}").into()),
            Ok(_) => Err("expected a canonical fence mismatch".into()),
        }
    }

    #[test]
    fn loaded_chunks_must_link_to_the_previously_validated_chunk()
    -> Result<(), Box<dyn std::error::Error>> {
        let plan = plan_at_fence(sequence_digest(16)?);
        let mut progress = BuildProgressState::new(&plan);

        // Heights 1..=2 link to the zero-hash predecessor and to each other.
        let first = vec![Some(linked_replay(1, 0)), Some(linked_replay(2, 1))];
        let chunk = validate_loaded_chunk(heights(1, 2), first, &mut progress)?;
        assert_eq!(chunk.len(), 2);
        assert_eq!(
            progress.expected_parent_hash,
            BlockHash::from_bytes([2; 32])
        );
        assert_eq!(progress.scanned_block_count, 2);

        // A prefetched chunk is checked against the chain as it stands when it
        // is consumed, so a chunk that skips block 3 fails closed.
        let skipped = vec![Some(linked_replay(3, 9)), Some(linked_replay(4, 3))];
        let reason =
            fence_mismatch_reason(validate_loaded_chunk(heights(3, 4), skipped, &mut progress))?;
        assert_eq!(reason, "canonical parent hash mismatch at height 3");

        // A break inside the chunk also fails closed.
        let mut broken_inside = BuildProgressState::new(&plan);
        let reason = fence_mismatch_reason(validate_loaded_chunk(
            heights(1, 2),
            vec![Some(linked_replay(1, 0)), Some(linked_replay(2, 7))],
            &mut broken_inside,
        ))?;
        assert_eq!(reason, "canonical parent hash mismatch at height 2");
        Ok(())
    }

    #[test]
    fn loaded_chunks_must_hold_exactly_the_requested_heights_in_order()
    -> Result<(), Box<dyn std::error::Error>> {
        let plan = plan_at_fence(sequence_digest(16)?);

        let reason = fence_mismatch_reason(validate_loaded_chunk(
            heights(1, 2),
            vec![Some(linked_replay(2, 1)), Some(linked_replay(1, 0))],
            &mut BuildProgressState::new(&plan),
        ))?;
        assert_eq!(reason, "canonical block height 2 != expected 1");

        let reason = fence_mismatch_reason(validate_loaded_chunk(
            heights(1, 2),
            vec![Some(linked_replay(1, 0)), None],
            &mut BuildProgressState::new(&plan),
        ))?;
        assert_eq!(
            reason,
            "canonical snapshot is missing block facts at height 2"
        );

        let reason = fence_mismatch_reason(validate_loaded_chunk(
            heights(1, 3),
            vec![Some(linked_replay(1, 0)), Some(linked_replay(2, 1))],
            &mut BuildProgressState::new(&plan),
        ))?;
        assert_eq!(
            reason,
            "canonical batch returned 2 blocks for 3 requested heights"
        );
        Ok(())
    }

    #[test]
    fn the_fence_digest_must_match_the_full_visible_tip() -> Result<(), Box<dyn std::error::Error>>
    {
        let full_digest = sequence_digest(16)?;
        let plan = plan_at_fence(full_digest);
        let mut progress = BuildProgressState::new(&plan);
        for _ in 0..16 {
            progress.record_replayed_block();
        }

        let mut ready = progress.base_evidence.clone();
        ready.source_position = WalletProjectionSourcePosition::new(
            plan.epoch.id,
            plan.event_fence.visible_tip(),
            plan.event_fence.chain_event_sequence(),
        );
        ready.source_sequence_digest = full_digest;
        ready.settled_tip = plan.settled_tip;
        verify_final_ready_evidence(&plan, &ready)?;

        // A fence that carries only a sealed prefix (or wrong block count) is refused.
        let sealed_prefix_plan = plan_at_fence(sequence_digest(12)?);
        assert!(verify_final_ready_evidence(&sealed_prefix_plan, &ready).is_err());
        Ok(())
    }
}
