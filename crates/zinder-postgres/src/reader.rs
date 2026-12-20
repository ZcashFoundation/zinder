//! PostgreSQL canonical store reader (`PostgresCanonicalReader`, `PostgresCanonicalSnapshot`).

use std::collections::{BTreeMap, HashMap};
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use lru::LruCache;
use parking_lot::Mutex;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Row, Transaction};
use zinder_canonical_facts::{
    BlockSpentOutputValues, BlockSpentOutputs, BlockSpentOutputsWithinBudget, CanonicalBlockFacts,
    CanonicalBlockFactsSequenceDigest,
};
use zinder_core::{
    ArtifactSchemaVersion, BlockBlobArtifact, BlockCommitmentBatchInput,
    BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange,
    BlockId, CanonicalHistoryBounds, ChainEpoch, ChainEpochId, ChainTipMetadata,
    CommitmentTreeAccumulator, CommitmentTreeCheckpoint, CompactBlock, ConsensusBranchId,
    DisplacedBlockArchiveCoverage, FinalNoteCommitmentRoot, Network, NetworkUpgradeActivations,
    ShieldedProtocol, StandardFee, SubtreeRootArtifact, SubtreeRootHash, SubtreeRootIndex,
    SubtreeRootRange, TransactionBlobArtifact, TransactionId, TransactionLocation,
    UnixTimestampMillis,
};
use zinder_proto::compat::lightwalletd::EncodedBlock;
use zinder_segment_store::{SegmentBlobKey, SegmentBlobStore};
use zinder_segments::ShieldedRangeByteBudget;
use zinder_store::{
    ArtifactFamily, BlockHashLookup, CanonicalActivationSchedule, CanonicalEventFence,
    ChainEventEnvelope, ChainEventStreamFamily, ChainEventStreamResume, ChainEventsResumePoint,
    CompactBlockSpliceSelection, DisplacedBlockCursor, DisplacedBlockSummaryPage,
    DisplacedFinalRootPage, DisplacedRootCursor, EncodedCompactBlockRange,
    EncodedCompactBlockRangeRequest, EventStreamStartPosition, HeightOrder,
    MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS, RawBlobRetention, ServedTreeState,
    StreamCursorTokenV1, TREE_STATE_CHECKPOINT_STRIDE, TreeStateLookup, TreeStateReplay,
    TreeStateReplayOutcome, decode_compact_block_artifact,
};

use crate::canonical_admission::{
    self, ReaderAdmission, RetainedAdmission, needs_confirmed_snapshot,
};
use crate::connection::{
    PgTxnFuture, PostgresClientPool, PostgresPoolConfig, PostgresProbePool,
    check_read_cancellation, txn_body,
};
use crate::encoding::{
    PersistedActivationJournal, decode_block_header_bytes, decode_canonical_replay_for_block,
    decode_chain_tip_metadata_bytes, decode_frontiers_bytes, decode_raw_blob_retention,
    decode_sequence_digest_parts, decode_served_tree_state, expected_block_count_through,
    i64_to_u32, i64_to_u64, protocol_to_i16, slice_to_array32, slice_to_opt_array32, u32_to_i32,
    u64_to_i64, validate_admitted_sequence_digest_counts,
};
use crate::mempool::PostgresMempoolReader;
use crate::range_continuity::{RangeContinuity, compact_block_link, leading_height};
use crate::reader_archive::{
    ArchiveReadIdentity, DisplacedRootPageQuery, WalletChainEventHistoryQuery,
    read_displaced_block_archive_coverage, read_displaced_block_by_hash,
    read_displaced_block_count, read_displaced_block_summary_page,
    read_retained_visible_events_after_txn, read_wallet_chain_event_history_txn,
    read_wallet_chain_event_resume_point_txn, resolve_wallet_chain_event_stream_start_txn,
    search_displaced_roots_page,
};
use crate::reader_segments::{
    DEFAULT_SETTLED_RANGE_CACHE_BYTES, EncodedRangeAccumulator, PlannedEncodedSection, RangeTier,
    RawBlockReadTarget, RawBlockSegmentDescriptor, ReplayBlockCommitments, SegmentIndexCache,
    SegmentReadTarget, SettledSegmentDescriptor, count_range_blocks_loaded,
    encode_live_compact_block, read_settled_block_blob, read_settled_commitments,
    read_settled_compact_blocks_bounded, read_settled_compact_blocks_section,
    read_settled_encoded_compact_block, read_settled_replay_facts_section,
    read_settled_tx_blobs_for_segment,
};
use crate::reorg_halt::{ObservedReorgHalt, PostgresWriterReorgHalt, read_observed_reorg_halt};
use crate::schema::{CANONICAL_SCHEMA_FORMAT_VERSION_U16, validate_schema_name};
use crate::spent_outputs::{ReadRecord, ScriptChunkRead, chunk_at, read_complete_records};
use crate::tree_state_verification::{
    ObservedVerification, read_checkpoint_rows_in_txn, verified_final_roots_blocking,
};
use crate::writer_freshness::{
    ObservedTipRegression, PostgresWriterTipRegression, RawWriterFreshness,
    decode_observed_tip_regression, read_raw_writer_freshness,
};
use crate::{
    PostgresSnapshotInvalidation, PostgresStoreError, verify_required_tables_present_in_txn,
};
use zinder_store::schema_admission::AdmittedSchema;

mod light_client_proofs;

const DEFAULT_SEGMENT_INDEX_CACHE_ENTRIES: usize = 4_096;
/// Default coalescing window (`100 ms`) for pinned `validate_pin()` checks on
/// historical settled ranges.
pub const DEFAULT_PIN_VALIDATION_COALESCE_WINDOW: Duration = Duration::from_millis(100);
const MAX_COALESCED_PIN_ENTRIES: usize = 64;

/// Controls how compact-block range reads verify a snapshot's pinned tip before
/// serving immutable historical settled segments.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PinCheckPolicy {
    /// Unpinned read against the reader's current published snapshot.
    ///
    /// Ranges completely covered by `self.catalog.historical_plan(range)` skip
    /// per-chunk SQL `validate_pin()` checks because settled historical
    /// segments are immutable and content-addressed.
    CurrentSnapshot,
    /// Explicitly epoch-pinned read.
    ///
    /// Verifies that the pinned epoch remains canonical, coalescing concurrent
    /// checks across a bounded singleflight window while failing closed on
    /// retired or unseen epochs.
    PinnedEpoch,
}

/// Configuration for opening [`PostgresCanonicalReader`].
#[derive(Clone, Debug)]
pub struct PostgresReaderConfig {
    /// Read pool configuration pointing at PostgreSQL primary, replica, or TLS `PgBouncer`.
    pub pool: PostgresPoolConfig,
    /// Shared object store (`S3`/`R2`, `HttpRange`, or `Fs`) holding settled `.zseg` blobs.
    pub blob_store: Arc<dyn SegmentBlobStore>,
    /// Required blockchain network admitted from `store_metadata`.
    pub expected_network: Network,
    /// Fail closed if store metadata reports `RawBlobRetention::None`.
    pub require_raw_blobs: bool,
    /// Smallest canonical reorg window the store may hold at admission.
    ///
    /// [`PostgresCanonicalReader::open_with_reorg_policy`] also requires an
    /// exact window.
    pub min_reorg_window_blocks: u32,
    /// Refuses a store whose block history starts above this height, as one
    /// built from a checkpoint does.
    pub required_history_from: Option<BlockHeight>,
    /// Refuses a store that lacks completed subtree roots from index zero.
    ///
    /// The writer stores the roots its retained history completes, so a
    /// store built from a checkpoint after a pool completed its first
    /// subtree lacks them.
    pub require_complete_subtree_root_prefix: bool,
    /// Maximum entry ceiling per segment kind, in addition to the reader's byte budget.
    ///
    /// Defaults to `4_096` entries per kind. A value of zero retains one entry per kind.
    pub index_cache_entries: usize,
    /// Byte budget for the `1 MiB` page-aligned settled segment cache.
    ///
    /// Defaults to [`DEFAULT_SETTLED_RANGE_CACHE_BYTES`] (`256 MiB`).
    pub settled_range_cache_bytes: usize,
    /// Bounded coalescing window for pinned `validate_pin()` checks on
    /// historical settled ranges.
    ///
    /// Defaults to [`DEFAULT_PIN_VALIDATION_COALESCE_WINDOW`] (`100 ms`).
    pub pin_validation_coalesce_window: Duration,
}

impl PostgresReaderConfig {
    /// Constructs default reader configuration for `pool`, `blob_store`, and `expected_network`.
    #[must_use]
    pub fn new(
        pool: PostgresPoolConfig,
        blob_store: Arc<dyn SegmentBlobStore>,
        expected_network: Network,
    ) -> Self {
        Self {
            pool,
            blob_store,
            expected_network,
            require_raw_blobs: false,
            min_reorg_window_blocks: 1,
            required_history_from: None,
            require_complete_subtree_root_prefix: false,
            index_cache_entries: DEFAULT_SEGMENT_INDEX_CACHE_ENTRIES,
            settled_range_cache_bytes: DEFAULT_SETTLED_RANGE_CACHE_BYTES,
            pin_validation_coalesce_window: DEFAULT_PIN_VALIDATION_COALESCE_WINDOW,
        }
    }
}

/// Canonical writer fence and chain-epoch status observed from PostgreSQL `clock_timestamp()`.
#[derive(Clone, Debug)]
pub struct PostgresWriterFenceStatus {
    /// Chain epoch published by the store when status was read.
    pub epoch: ChainEpoch,
    /// Canonical event fence pairing epoch and event sequence.
    pub fence: CanonicalEventFence,
    /// Writer owner identifier recorded in `canonical_writer_fence`, if present.
    pub owner_id: Option<String>,
    /// Writer lease term recorded in `canonical_writer_fence`.
    pub lease_term: Option<u64>,
    /// Whether `lease_expires_at > clock_timestamp()`.
    pub lease_active: bool,
    /// Signed milliseconds remaining until `lease_expires_at` (`<= 0` when expired).
    pub lease_expires_in_ms: i64,
    /// Milliseconds elapsed since `store_metadata.updated_at`.
    pub metadata_updated_age_ms: u64,
    /// Writer-admitted activation schedule, when present.
    pub activation_schedule: Option<CanonicalActivationSchedule>,
    /// The first block the canonical writer's build cannot decode, as the
    /// writer last recorded it, whatever lease term recorded it.
    pub upgrade_not_decodable: Option<PostgresWriterUpgradePark>,
    /// Damage the tree-state verification pass recorded in the store, which
    /// readers refuse traffic over until a pass finds the damaged row intact.
    pub canonical_store_damaged: Option<zinder_store::CanonicalStoreDamage>,
    /// The canonical writer's halt on a node fork deeper than its reorg
    /// window, whatever lease term recorded it. It stays set until a writer
    /// whose node confirms the stored tip clears it.
    ///
    /// A reader keeps reporting a halt it has seen until it reads a newer
    /// record that clears it, so an endpoint that has not replayed the clear
    /// cannot end it.
    pub reorg_window_exceeded: Option<PostgresWriterReorgHalt>,
    /// The canonical writer's observation that the upstream node tip regressed
    /// below the store's visible tip without a replacement branch, read
    /// across lease terms from `writer_freshness`.
    pub upstream_tip_regressed: Option<PostgresWriterTipRegression>,
}

/// The first block a PostgreSQL canonical writer's build cannot decode.
///
/// The writer commits no block at or above `height` and checks its node
/// again on a cadence. The record ends only when a writer commits a block at
/// or above `height` or finds that no upgrade table activates an undecodable
/// branch at or below it, so it outlives the lease term that recorded it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresWriterUpgradePark {
    /// Height of the first block the writer cannot decode.
    pub height: BlockHeight,
    /// Consensus branch the upgrade schedule activates at `height`.
    pub consensus_branch_id: ConsensusBranchId,
    /// Transaction version the decoder refused, when it refused a version
    /// rather than a consensus branch.
    pub transaction_version: Option<u32>,
    /// Whether the writer's node abandoned the store's visible tip for a
    /// branch that forks at or above `height`, which the writer cannot
    /// follow. Readers then refuse every call with `canonical_tip_unconfirmed`.
    pub tip_unconfirmed: bool,
}

impl PostgresWriterUpgradePark {
    /// Returns the readiness detail a reader publishes for this hold.
    #[must_use]
    pub const fn readiness_detail(self) -> zinder_proto::v1::ops::UpgradeNotDecodableDetail {
        zinder_proto::v1::ops::UpgradeNotDecodableDetail {
            height: self.height.value(),
            consensus_branch_id: self.consensus_branch_id.value(),
            transaction_version: self.transaction_version,
        }
    }
}

/// Probes whether `pool_config`'s schema exists and holds a READY baseline for `expected_network`.
///
/// Each query runs under the pool's read deadline. A schema or metadata row
/// the writer has not created yet reads as not ready, and a store built for
/// another network or schema version is refused.
pub async fn probe_ready_store(
    pool_config: &PostgresPoolConfig,
    expected_network: Network,
) -> Result<bool, PostgresStoreError> {
    let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
    probe_ready_store_with_pool(&pool, expected_network).await
}

impl PostgresProbePool {
    /// Probes whether this pool's canonical schema exists and holds a READY
    /// baseline for `expected_network`, reusing pooled connections.
    pub async fn probe_ready_store(
        &self,
        expected_network: Network,
    ) -> Result<bool, PostgresStoreError> {
        probe_ready_store_with_pool(self.inner(), expected_network).await
    }
}

async fn probe_ready_store_with_pool(
    pool: &PostgresClientPool,
    expected_network: Network,
) -> Result<bool, PostgresStoreError> {
    let schema = validate_schema_name(pool.schema_name())?.to_owned();
    let expected_net = zinder_core::wire::encode_zinder_native_chain_name(expected_network);
    // One transaction decides admission and reads the flag, under the header
    // lock, so no owner step can commit between them.
    pool.with_read_transaction("probing store_metadata ready flag", move |txn| {
        Box::pin(async move {
            if !canonical_admission::probe_reader_in_txn(&txn, &schema, expected_network).await? {
                return Ok((txn, false));
            }
            verify_required_tables_present_in_txn(&txn, &schema).await?;
            let sql = format!("SELECT network, ready FROM {schema}.store_metadata WHERE id = 1");
            let row = txn.query_typed_opt(&sql, &[]).await.map_err(|err| {
                PostgresStoreError::sql("probing store_metadata ready flag", &err)
            })?;
            let Some(row) = row else {
                return Ok((txn, false));
            };
            let stored_net: &str = row.get(0);
            if stored_net != expected_net {
                return Err(PostgresStoreError::admission(format!(
                    "postgres store network '{stored_net}' != expected '{expected_net}'"
                )));
            }
            Ok((txn, row.get(1)))
        })
    })
    .await
}

/// Reads a READY writer admission summary without opening the segment blob store.
pub async fn probe_ready_store_summary(
    pool_config: &PostgresPoolConfig,
    expected_network: Network,
    configured_reorg: zinder_store::CanonicalReorgPolicy,
) -> Result<Option<zinder_store::CanonicalReadyStoreSummary>, PostgresStoreError> {
    let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
    if !probe_ready_store_with_pool(&pool, expected_network).await? {
        return Ok(None);
    }
    let state = load_admitted_state_at_epoch(
        &pool,
        pool.schema_name(),
        expected_network,
        CatalogRead::Skip,
        (None, ReaderAdmission::Open),
    )
    .await?;
    if !state.ready {
        return Ok(None);
    }
    if configured_reorg.reorg_window_blocks() < state.reorg_window_blocks {
        return Err(PostgresStoreError::admission(format!(
            "configured reorg window {} < stored {}",
            configured_reorg.reorg_window_blocks(),
            state.reorg_window_blocks,
        )));
    }
    let schedule = state
        .fence_status
        .activation_schedule
        .as_ref()
        .ok_or_else(|| {
            PostgresStoreError::admission("READY store has no admitted activation schedule")
        })?;
    Ok(Some(
        zinder_store::CanonicalReadyStoreSummary::from_admitted_epoch(
            state.fence_status.epoch,
            state.history_bounds.first_available_height(),
            configured_reorg,
            schedule,
        ),
    ))
}

#[derive(Clone)]
struct SettledSegmentCatalog {
    epoch_id: u64,
    sealed_tip: i64,
    cache_id: u64,
    descriptors: Arc<[SettledSegmentDescriptor]>,
}

impl Default for SettledSegmentCatalog {
    fn default() -> Self {
        Self {
            epoch_id: 0,
            sealed_tip: -1,
            cache_id: NEXT_TAIL_CACHE_STORE_ID.fetch_add(1, Ordering::Relaxed),
            descriptors: Arc::default(),
        }
    }
}

impl SettledSegmentCatalog {
    fn historical_plan(&self, range: BlockHeightRange) -> Option<CompactReadPlan> {
        let newest = self.descriptors.last()?;
        if range.end >= newest.start_height {
            return None;
        }
        let first = self
            .descriptors
            .partition_point(|desc| desc.end_height < range.start);
        let end = self
            .descriptors
            .partition_point(|desc| desc.start_height <= range.end);
        Some((
            newest.end_height,
            self.descriptors[first..end].to_vec(),
            Vec::new(),
        ))
    }
}

type PinValidationKey = (u64, BlockId);
type PinFlightMap =
    Arc<parking_lot::Mutex<HashMap<PinValidationKey, Arc<tokio::sync::OnceCell<()>>>>>;

struct PinFlightGuard {
    flights: PinFlightMap,
    key: PinValidationKey,
}

impl Drop for PinFlightGuard {
    fn drop(&mut self) {
        let mut flights = self.flights.lock();
        if flights
            .get(&self.key)
            .is_some_and(|cell| Arc::strong_count(cell) == 1)
        {
            let _ = flights.remove(&self.key);
        }
    }
}

struct PinValidationCoalescer {
    window: Duration,
    verified_at: parking_lot::Mutex<HashMap<PinValidationKey, tokio::time::Instant>>,
    flights: PinFlightMap,
}

impl PinValidationCoalescer {
    fn new(window: Duration) -> Self {
        Self {
            window,
            verified_at: parking_lot::Mutex::new(HashMap::new()),
            flights: Arc::default(),
        }
    }

    fn is_fresh(&self, key: PinValidationKey) -> bool {
        if self.window.is_zero() {
            return false;
        }
        self.verified_at
            .lock()
            .get(&key)
            .is_some_and(|verified| verified.elapsed() < self.window)
    }

    fn record_valid(&self, key: PinValidationKey) {
        if self.window.is_zero() {
            return;
        }
        let now = tokio::time::Instant::now();
        let mut verified = self.verified_at.lock();
        if verified.len() >= MAX_COALESCED_PIN_ENTRIES && !verified.contains_key(&key) {
            verified.retain(|_, ts| ts.elapsed() < self.window);
            if verified.len() >= MAX_COALESCED_PIN_ENTRIES {
                verified.clear();
            }
        }
        let _ = verified.insert(key, now);
    }

    fn invalidate(&self, key: PinValidationKey) {
        let _ = self.verified_at.lock().remove(&key);
    }

    async fn check<F>(
        &self,
        key: PinValidationKey,
        probe: impl FnOnce() -> F,
    ) -> Result<(), PostgresStoreError>
    where
        F: Future<Output = Result<(), PostgresStoreError>>,
    {
        if self.is_fresh(key) {
            return Ok(());
        }
        let _guard = PinFlightGuard {
            flights: Arc::clone(&self.flights),
            key,
        };
        let cell = Arc::clone(self.flights.lock().entry(key).or_default());
        let outcome = cell
            .get_or_try_init(|| async {
                if self.is_fresh(key) {
                    return Ok(());
                }
                match probe().await {
                    Ok(()) => {
                        self.record_valid(key);
                        Ok(())
                    }
                    Err(err) => {
                        self.invalidate(key);
                        Err(err)
                    }
                }
            })
            .await;
        outcome.copied()
    }
}

struct PostgresCanonicalShared {
    pool: PostgresClientPool,
    blob_store: Arc<dyn SegmentBlobStore>,
    index_cache: Arc<SegmentIndexCache>,
    pin_coalescer: PinValidationCoalescer,
    warmed_segment: Arc<tokio::sync::Mutex<Option<(u64, i64)>>>,
    catalog: tokio::sync::Mutex<Arc<SettledSegmentCatalog>>,
    network: Network,
    require_raw_blobs: bool,
    cursor_auth_key: [u8; 32],
    admission: Arc<StoreAdmission>,
    /// Newest tree-state verification record this reader has observed.
    verification: parking_lot::Mutex<ObservedVerification>,
    /// Newest writer reorg halt record this reader has observed.
    reorg_halt: parking_lot::Mutex<ObservedReorgHalt>,
    /// Newest writer tip regression observation this reader has seen.
    tip_regression: parking_lot::Mutex<ObservedTipRegression>,
    /// The header admission this reader serves on, readmitted in every
    /// refresh's snapshot and replaced only after that snapshot is served.
    header_admission: parking_lot::Mutex<AdmittedSchema>,
    /// Last non-historical visible tip observed by this reader, used to
    /// preserve `LiveTailCache` entries across append-only tip advances and
    /// invalidate unsettled entries on reorgs.
    last_live_tail_tip: parking_lot::Mutex<Option<BlockId>>,
}

/// Admitted PostgreSQL + object-storage canonical reader issuing pinned [`PostgresCanonicalSnapshot`]s.
pub struct PostgresCanonicalReader {
    shared: Arc<PostgresCanonicalShared>,
}

fn require_reader_window(
    stored: u32,
    minimum: u32,
    policy: Option<zinder_store::CanonicalReorgPolicy>,
) -> Result<(), PostgresStoreError> {
    if stored < minimum {
        return Err(PostgresStoreError::admission(format!(
            "store reorg_window_blocks {stored} < required {minimum}"
        )));
    }
    if let Some(expected) = policy.map(zinder_store::CanonicalReorgPolicy::reorg_window_blocks)
        && stored != expected
    {
        return Err(PostgresStoreError::admission(format!(
            "store reorg_window_blocks {stored} != configured {expected}"
        )));
    }
    Ok(())
}

impl PostgresCanonicalReader {
    /// Validates reader pool and TLS settings without opening network connections.
    pub fn validate_config(config: &PostgresReaderConfig) -> Result<(), PostgresStoreError> {
        let _pool = PostgresClientPool::new(config.pool.clone())?;
        Ok(())
    }

    /// Opens the pool, admits the store's header and READY state, and captures an initial snapshot.
    ///
    /// The admission is decided in the snapshot that captures the state it
    /// admits, before that snapshot reads any layout-specific row.
    ///
    /// The reader adopts the reorg window the store holds at open, which must
    /// be at least `config.min_reorg_window_blocks`. A refresh that finds a
    /// raised window fails with [`PostgresStoreError::AdmissionRefused`], and
    /// so does every later call until a new reader opens.
    pub async fn open(
        config: PostgresReaderConfig,
    ) -> Result<(Self, PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresStoreError>
    {
        Self::open_admitting(config, None, None).await
    }

    /// Opens like [`Self::open`], but admits only a store whose reorg window
    /// equals `reorg_policy`'s.
    ///
    /// Serving roles use this so they never serve a store whose window
    /// differs from the one they are configured with.
    pub async fn open_with_reorg_policy(
        config: PostgresReaderConfig,
        reorg_policy: zinder_store::CanonicalReorgPolicy,
    ) -> Result<(Self, PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresStoreError>
    {
        Self::open_admitting(config, Some(reorg_policy), None).await
    }

    /// Opens the pool, verifies schema identity and READY admission, and captures
    /// the pinned historical canonical snapshot at `epoch_id`.
    ///
    /// Fails with [`PostgresStoreError::StoreNotReady`] when `epoch_id` is
    /// ahead of `store_metadata.visible_epoch_id`, and with
    /// [`PostgresStoreError::SnapshotInvalidated`] when the epoch row is
    /// absent or a reorg replaced its tip.
    pub async fn open_at_epoch(
        config: PostgresReaderConfig,
        epoch_id: ChainEpochId,
    ) -> Result<(Self, PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresStoreError>
    {
        Self::open_admitting(config, None, Some(epoch_id)).await
    }

    /// Opens like [`Self::open_at_epoch`], admitting only a store whose reorg
    /// window equals `reorg_policy`'s.
    pub async fn open_at_epoch_with_reorg_policy(
        config: PostgresReaderConfig,
        reorg_policy: zinder_store::CanonicalReorgPolicy,
        epoch_id: ChainEpochId,
    ) -> Result<(Self, PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresStoreError>
    {
        Self::open_admitting(config, Some(reorg_policy), Some(epoch_id)).await
    }

    async fn open_admitting(
        config: PostgresReaderConfig,
        reorg_policy: Option<zinder_store::CanonicalReorgPolicy>,
        target_epoch: Option<ChainEpochId>,
    ) -> Result<(Self, PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresStoreError>
    {
        let pool = PostgresClientPool::new_async(config.pool).await?;
        let schema = validate_schema_name(pool.schema_name())?.to_owned();
        let init = load_admitted_state_at_epoch(
            &pool,
            &schema,
            config.expected_network,
            CatalogRead::Open,
            (target_epoch, ReaderAdmission::Open),
        )
        .await?;
        if !init.ready {
            return Err(PostgresStoreError::StoreNotReady { schema });
        }
        if config.require_raw_blobs && init.raw_blob_retention == RawBlobRetention::None {
            return Err(PostgresStoreError::admission(
                "raw block retention is disabled in store_metadata while require_raw_blobs is set",
            ));
        }
        require_reader_window(
            init.reorg_window_blocks,
            config.min_reorg_window_blocks,
            reorg_policy,
        )?;
        require_stored_history(
            (
                config.required_history_from,
                config.require_complete_subtree_root_prefix,
            ),
            init.history_bounds,
            init.history_predecessor.tip_metadata(),
        )?;

        let opening_tip = BlockId::new(
            init.fence_status.epoch.visible_tip_height,
            init.fence_status.epoch.visible_tip_hash,
        );
        let shared = Arc::new(PostgresCanonicalShared {
            pool,
            blob_store: config.blob_store,
            index_cache: Arc::new(SegmentIndexCache::new(
                config.index_cache_entries,
                config.settled_range_cache_bytes,
            )),
            pin_coalescer: PinValidationCoalescer::new(config.pin_validation_coalesce_window),
            warmed_segment: Arc::default(),
            catalog: tokio::sync::Mutex::new(Arc::clone(&init.catalog)),
            network: config.expected_network,
            require_raw_blobs: config.require_raw_blobs,
            cursor_auth_key: init.cursor_auth_key,
            admission: init.admission.ok_or_else(|| {
                PostgresStoreError::admission("READY store has no admission state")
            })?,
            verification: parking_lot::Mutex::new(init.verification),
            reorg_halt: parking_lot::Mutex::new(init.reorg_halt),
            tip_regression: parking_lot::Mutex::new(init.tip_regression),
            header_admission: parking_lot::Mutex::new(init.header_admission),
            last_live_tail_tip: parking_lot::Mutex::new(Some(opening_tip)),
        });
        LIVE_TAIL_CACHE
            .lock()
            .follow_epoch(init.catalog.cache_id, &init.fence_status.epoch, false);
        let snapshot = PostgresCanonicalSnapshot {
            catalog: init.catalog,
            history_predecessor_digest: init.history_predecessor_digest,
            history_predecessor: Arc::new(init.history_predecessor),
            history_bounds: init.history_bounds,
            raw_blob_retention: init.raw_blob_retention,
            reorg_window_blocks: init.reorg_window_blocks,
            light_client_proofs: init.light_client_proofs,
            shared: Arc::clone(&shared),
            chain_epoch: init.fence_status.epoch,
            event_fence: init.fence_status.fence,
            oldest_retained_event_sequence: init.oldest_retained_event_sequence,
            activation_schedule: init.fence_status.activation_schedule.clone(),
            header_admission: init.header_admission,
            historical_pin: false,
        };
        snapshot.prewarm_segment_indexes(init.sealed_tip);
        Ok((Self { shared }, snapshot, init.fence_status))
    }

    /// Captures the latest committed canonical epoch and writer fence status from PostgreSQL.
    ///
    /// A ready replacement store requires a new admission. A standby that
    /// has yet to confirm replay past the opening snapshot remains retryable.
    pub async fn refresh_snapshot(
        &self,
    ) -> Result<(PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresStoreError> {
        let outcome = self.refresh_admitted_snapshot_at_epoch(None).await;
        if let Err(error) = &outcome {
            self.shared.pool.latch_admission_refusal(error);
        }
        outcome
    }

    /// Captures the historical canonical epoch `epoch_id` and writer fence
    /// status from PostgreSQL.
    ///
    /// Fails with [`PostgresStoreError::StoreNotReady`] when `epoch_id` is
    /// ahead of `store_metadata.visible_epoch_id`, and with
    /// [`PostgresStoreError::SnapshotInvalidated`] when the epoch row is
    /// absent or a reorg replaced its tip.
    pub async fn snapshot_at_epoch(
        &self,
        epoch_id: ChainEpochId,
    ) -> Result<(PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresStoreError> {
        let outcome = self
            .refresh_admitted_snapshot_at_epoch(Some(epoch_id))
            .await;
        if let Err(error) = &outcome {
            self.shared.pool.latch_admission_refusal(error);
        }
        outcome
    }

    async fn refresh_admitted_snapshot_at_epoch(
        &self,
        target_epoch: Option<ChainEpochId>,
    ) -> Result<(PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresStoreError> {
        self.shared.pool.check_admission()?;
        let schema = self.shared.pool.schema_name().to_owned();
        // The catalog lock serializes refreshes, so each one readmits the
        // header the previous one stored.
        let mut catalog = self.shared.catalog.lock().await;
        let held = *self.shared.header_admission.lock();
        let prev_tip = if target_epoch.is_none() {
            *self.shared.last_live_tail_tip.lock()
        } else {
            None
        };
        let mut state = load_admitted_state_at_epoch(
            &self.shared.pool,
            &schema,
            self.shared.network,
            CatalogRead::Refresh(
                Arc::clone(&catalog),
                Arc::clone(&self.shared.admission),
                prev_tip,
            ),
            (target_epoch, ReaderAdmission::Serving(held)),
        )
        .await?;
        if !state.ready {
            return Err(PostgresStoreError::StoreNotReady { schema });
        }
        let damage = {
            let mut newest = self.shared.verification.lock();
            *newest = newest.newer(state.verification);
            newest.damage_with(state.verification)
        };
        state.fence_status.canonical_store_damaged = damage;
        state.fence_status.reorg_window_exceeded = {
            let mut newest = self.shared.reorg_halt.lock();
            *newest = newest.newer(state.reorg_halt);
            newest.reported_with(state.reorg_halt)
        };
        state.fence_status.upstream_tip_regressed = {
            let mut newest = self.shared.tip_regression.lock();
            *newest = newest.newer(state.tip_regression);
            newest.reported_with(state.tip_regression)
        };
        if self.shared.require_raw_blobs && state.raw_blob_retention == RawBlobRetention::None {
            return Err(PostgresStoreError::admission(
                "raw block retention is disabled in store_metadata while require_raw_blobs is set",
            ));
        }
        if state.cursor_auth_key != self.shared.cursor_auth_key {
            return Err(PostgresStoreError::admission(
                "store cursor authentication key changed while the reader was open",
            ));
        }
        // The snapshot never admits an older header than the held one.
        *self.shared.header_admission.lock() = state.header_admission;
        if target_epoch.is_none() || state.sealed_tip > catalog.sealed_tip {
            *catalog = Arc::clone(&state.catalog);
        }
        if target_epoch.is_none() {
            self.record_live_tail_refresh(&state);
        }
        drop(catalog);
        let snapshot = PostgresCanonicalSnapshot {
            catalog: state.catalog,
            history_predecessor_digest: state.history_predecessor_digest,
            history_predecessor: Arc::new(state.history_predecessor),
            history_bounds: state.history_bounds,
            raw_blob_retention: state.raw_blob_retention,
            reorg_window_blocks: state.reorg_window_blocks,
            light_client_proofs: state.light_client_proofs,
            shared: Arc::clone(&self.shared),
            chain_epoch: state.fence_status.epoch,
            event_fence: state.fence_status.fence,
            oldest_retained_event_sequence: state.oldest_retained_event_sequence,
            activation_schedule: state.fence_status.activation_schedule.clone(),
            header_admission: state.header_admission,
            historical_pin: target_epoch.is_some(),
        };
        snapshot.prewarm_segment_indexes(state.sealed_tip);
        Ok((snapshot, state.fence_status))
    }

    fn record_live_tail_refresh(&self, state: &AdmittedStoreState) {
        let new_tip = BlockId::new(
            state.fence_status.epoch.visible_tip_height,
            state.fence_status.epoch.visible_tip_hash,
        );
        LIVE_TAIL_CACHE.lock().follow_epoch(
            state.catalog.cache_id,
            &state.fence_status.epoch,
            !state.lineage_preserved,
        );
        *self.shared.last_live_tail_tip.lock() = Some(new_tip);
    }

    /// Creates a [`PostgresMempoolReader`] bound to the same admitted store.
    ///
    /// Create one handle per serving reader and clone it for concurrent calls
    /// so they share certification observations.
    #[must_use]
    pub fn mempool_reader(&self) -> PostgresMempoolReader {
        PostgresMempoolReader::from_admitted(
            self.shared.pool.clone(),
            self.shared.network,
            self.shared.cursor_auth_key,
            Arc::clone(&self.shared.admission.generation),
        )
    }
}

/// Point-in-time pinned canonical reader snapshot backed by PostgreSQL and immutable `.zseg` blobs.
#[derive(Clone)]
pub struct PostgresCanonicalSnapshot {
    shared: Arc<PostgresCanonicalShared>,
    catalog: Arc<SettledSegmentCatalog>,
    raw_blob_retention: RawBlobRetention,
    reorg_window_blocks: u32,
    light_client_proofs: bool,
    history_bounds: CanonicalHistoryBounds,
    history_predecessor: Arc<CommitmentTreeCheckpoint>,
    history_predecessor_digest: [u8; 32],
    chain_epoch: ChainEpoch,
    event_fence: CanonicalEventFence,
    oldest_retained_event_sequence: u64,
    activation_schedule: Option<CanonicalActivationSchedule>,
    /// The header admission this snapshot was issued on, which every read of
    /// its versioned state proves still holds.
    header_admission: AdmittedSchema,
    /// `true` when this snapshot was explicitly pinned at a historical epoch
    /// via [`PostgresCanonicalReader::snapshot_at_epoch`].
    historical_pin: bool,
}

impl PostgresCanonicalSnapshot {
    /// Returns the blockchain network configured for this store.
    #[must_use]
    pub fn network(&self) -> Network {
        self.shared.network
    }

    /// Returns the writer-admitted network upgrade schedule captured in this snapshot.
    #[must_use]
    pub fn network_upgrade_schedule(&self) -> Option<&CanonicalActivationSchedule> {
        self.activation_schedule.as_ref()
    }

    /// Returns the retained raw-blob storage policy.
    #[must_use]
    pub fn raw_blob_retention(&self) -> RawBlobRetention {
        self.raw_blob_retention
    }

    /// Returns the replacement depth the writer admitted when this snapshot
    /// was captured.
    #[must_use]
    pub const fn reorg_window_blocks(&self) -> u32 {
        self.reorg_window_blocks
    }

    /// Returns whether the store keeps consensus headers and ZIP 221 history proofs.
    ///
    /// The store records this at construction and writes a history row with
    /// every block from then on, so it holds for every height in this snapshot.
    #[must_use]
    pub fn light_client_proofs(&self) -> bool {
        self.light_client_proofs
    }

    /// Returns the immutable canonical event fence captured with this snapshot.
    #[must_use]
    pub fn event_fence(&self) -> CanonicalEventFence {
        self.event_fence
    }

    /// Returns the pinned canonical chain epoch of this snapshot.
    #[must_use]
    pub fn chain_epoch(&self) -> ChainEpoch {
        self.chain_epoch
    }

    /// Returns the oldest canonical event sequence the store retained when
    /// this snapshot was admitted.
    #[must_use]
    pub fn oldest_retained_event_sequence(&self) -> u64 {
        self.oldest_retained_event_sequence
    }

    /// Returns the last block of the highest catalogued settled segment that
    /// ends at or below `height`, or `None` when none does.
    ///
    /// The catalog was read in the same transaction as the snapshot's epoch,
    /// so it reflects the segments sealed at that admission.
    #[must_use]
    pub fn sealed_tip_at_or_below(&self, height: BlockHeight) -> Option<BlockId> {
        let descriptors = &self.catalog.descriptors;
        let ending_at_or_below =
            descriptors.partition_point(|descriptor| descriptor.end_height <= height);
        descriptors
            .get(..ending_at_or_below)?
            .last()
            .map(|descriptor| BlockId::new(descriptor.end_height, descriptor.end_hash))
    }

    /// Reads the fee for this pinned tip while its publishing writer's lease
    /// is live.
    pub async fn published_standard_fee(&self) -> Result<Option<StandardFee>, PostgresStoreError> {
        let schema = self.shared.pool.schema_name();
        let epoch = self.chain_epoch;
        let sql = format!(
            "SELECT fee.standard_fee_zatoshis, fee.estimator_version
             FROM (VALUES (1::smallint)) AS singleton(id)
             LEFT JOIN (
                 SELECT s.id, s.standard_fee_zatoshis, s.estimator_version
                 FROM {schema}.canonical_standard_fee s
                 JOIN {schema}.store_metadata m USING (id)
                 JOIN {schema}.canonical_writer_fence f USING (id)
                 WHERE m.ready AND m.canonical_identity = $4
                   AND s.epoch_id = m.visible_epoch_id AND s.epoch_id = $1
                   AND s.tip_height = m.visible_tip_height AND s.tip_height = $2
                   AND s.tip_hash = m.visible_tip_hash AND s.tip_hash = $3
                   AND s.lease_term = f.lease_term AND f.lease_expires_at > statement_timestamp()
                   AND s.observed_at > statement_timestamp() - INTERVAL '30 seconds'
             ) fee USING (id)"
        );
        let rows = self
            .read_typed_admitted(
                "reading postgres standard fee",
                &sql,
                &[
                    (&u64_to_i64(epoch.id.value(), "epoch_id")?, Type::INT8),
                    (&i64::from(epoch.visible_tip_height.value()), Type::INT8),
                    (&epoch.visible_tip_hash.as_bytes().as_slice(), Type::BYTEA),
                    (&self.shared.admission.generation.as_ref(), Type::TEXT),
                ],
                None,
            )
            .await?;
        Ok(rows.first().and_then(|row| {
            let fee = u64::try_from(row.try_get::<_, Option<i64>>(0).ok()??).ok()?;
            let version = u32::try_from(row.try_get::<_, Option<i64>>(1).ok()??).ok()?;
            StandardFee::new(fee, version)
        }))
    }

    /// Returns retained canonical height bounds.
    #[must_use]
    pub fn history_bounds(&self) -> CanonicalHistoryBounds {
        self.history_bounds
    }

    /// Returns the history predecessor sequence digest when present.
    #[must_use]
    pub fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
        Some(self.history_predecessor_digest)
    }

    /// Returns the authenticator of opaque tokens this store issues, keyed by
    /// its cursor key.
    #[must_use]
    pub fn stream_token_authenticator(&self) -> zinder_store::StreamTokenAuthenticator {
        zinder_store::StreamTokenAuthenticator::new(self.shared.cursor_auth_key)
    }

    /// Reads a retained [`ChainEpoch`] by `epoch_id`, answering `None` for an
    /// epoch above this snapshot's pinned epoch.
    pub async fn chain_epoch_at(
        &self,
        epoch_id: ChainEpochId,
    ) -> Result<Option<ChainEpoch>, PostgresStoreError> {
        if epoch_id > self.chain_epoch.id {
            self.validate_pin().await?;
            return Ok(None);
        }
        let schema = self.schema();
        let eid = u64_to_i64(epoch_id.value(), "epoch_id")?;
        let sql = format!(
            "SELECT epoch_id, visible_tip_height, visible_tip_hash,
                    settled_tip_height, settled_tip_hash, created_at_ms, visible_tip_frontiers
             FROM {schema}.chain_epoch WHERE epoch_id = $3"
        );
        let rows = self
            .read_pinned(
                "reading postgres chain_epoch_at",
                &sql,
                &[(&eid, Type::INT8)],
            )
            .await?;
        let row = &rows[0];
        let Some(parsed_id) = row.get::<_, Option<i64>>(0) else {
            return Ok(None);
        };
        let parsed_id = i64_to_u64(parsed_id, ArtifactFamily::BlockHeader, "epoch_id")?;
        let tip_h = BlockHeight::new(i64_to_u32(
            row.get(1),
            ArtifactFamily::BlockHeader,
            "visible_tip_height",
        )?);
        let tip_hash = BlockHash::from_bytes(slice_to_array32(
            row.get(2),
            ArtifactFamily::BlockHeader,
            "visible_tip_hash",
        )?);
        let settled_h = BlockHeight::new(i64_to_u32(
            row.get(3),
            ArtifactFamily::BlockHeader,
            "settled_tip_height",
        )?);
        let settled_hash = BlockHash::from_bytes(slice_to_array32(
            row.get(4),
            ArtifactFamily::BlockHeader,
            "settled_tip_hash",
        )?);
        let created_ms = i64_to_u64(row.get(5), ArtifactFamily::BlockHeader, "created_at_ms")?;
        let frontiers_raw: &[u8] = row.get(6);
        let frontiers = decode_frontiers_bytes(frontiers_raw, ArtifactFamily::TreeState)?;
        Ok(Some(ChainEpoch {
            id: ChainEpochId::new(parsed_id),
            network: self.shared.network,
            visible_tip_height: tip_h,
            visible_tip_hash: tip_hash,
            settled_tip_height: settled_h,
            settled_tip_hash: settled_hash,
            artifact_schema_version: self.chain_epoch.artifact_schema_version,
            tip_metadata: frontiers.tip_metadata(),
            created_at: UnixTimestampMillis::new(created_ms),
        }))
    }

    /// Checks that the store generation still matches and the opening tip is still canonical.
    ///
    /// An endpoint in the same generation that has yet to replay the pinned epoch
    /// returns [`PostgresStoreError::StoreNotReady`]. The same pin can be retried.
    pub async fn validate_pin(&self) -> Result<(), PostgresStoreError> {
        self.read_pinned("validating canonical snapshot pin", "SELECT 1", &[])
            .await?;
        Ok(())
    }

    /// Reads canonical block headers for `heights` in request order.
    pub async fn block_headers_at(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockHeaderArtifact>>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if heights.is_empty() {
            return Ok(Vec::new());
        }
        if let [height] = heights {
            let cached =
                LIVE_TAIL_CACHE
                    .lock()
                    .get(self.catalog.cache_id, *height, self.tail_cache_scope());
            if let Some(cached) = cached {
                if self.needs_pin_validation_for_cached_height(*height) {
                    self.validate_pin().await?;
                }
                return Ok(vec![Some(decode_block_header_bytes(&cached.header)?)]);
            }
        }
        let query_heights: Vec<i64> = heights
            .iter()
            .copied()
            .filter(|&height| self.height_in_retained_window(height))
            .map(|height| i64::from(height.value()))
            .collect();
        let mut by_h = HashMap::new();
        if !query_heights.is_empty() {
            let sql = format!(
                "SELECT height, header_bytes FROM {}.block_header WHERE height = ANY($3)",
                self.schema()
            );
            let rows = self
                .read_pinned(
                    "reading block_header rows",
                    &sql,
                    &[(&query_heights, Type::INT8_ARRAY)],
                )
                .await?;
            for row in rows {
                if let Some(height) = row.get::<_, Option<i64>>(0) {
                    let height = BlockHeight::new(i64_to_u32(
                        height,
                        ArtifactFamily::BlockHeader,
                        "height",
                    )?);
                    let _ = by_h.insert(height, decode_block_header_bytes(row.get(1))?);
                }
            }
        }
        Ok(heights.iter().map(|h| by_h.get(h).cloned()).collect())
    }

    /// Reads canonical block hashes across an inclusive height range.
    pub async fn block_hashes_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<BlockHash>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if range.start > range.end {
            return Ok(Vec::new());
        }
        let heights: Vec<BlockHeight> = range.into_iter().collect();
        let headers = self.block_headers_at(&heights).await?;
        headers
            .into_iter()
            .zip(heights)
            .map(|(opt, h)| {
                opt.map(|hdr| hdr.block_hash)
                    .ok_or(PostgresStoreError::ArtifactUnavailable {
                        family: ArtifactFamily::BlockHeader,
                        height: h,
                    })
            })
            .collect()
    }

    /// Resolves a block hash against visible `block_header` or `displaced_block`.
    pub async fn block_hash_lookup(
        &self,
        block_hash: BlockHash,
    ) -> Result<BlockHashLookup, PostgresStoreError> {
        let schema = self.schema();
        let max_seq = u64_to_i64(self.event_fence.chain_event_sequence(), "event_sequence")?;
        let hash_bytes = block_hash.as_bytes();
        let sql = format!(
            "SELECT (SELECT height FROM {schema}.block_header WHERE block_hash = $3 AND height <= $1),
                    EXISTS (SELECT 1 FROM {schema}.displaced_block
                            WHERE block_hash = $3 AND displacement_event_sequence <= $4)"
        );
        let rows = self
            .read_pinned(
                "looking up block_hash",
                &sql,
                &[
                    (&hash_bytes.as_slice(), Type::BYTEA),
                    (&max_seq, Type::INT8),
                ],
            )
            .await?;
        let row = &rows[0];
        if let Some(height) = row.get::<_, Option<i64>>(0) {
            let height =
                BlockHeight::new(i64_to_u32(height, ArtifactFamily::BlockHeader, "height")?);
            return Ok(BlockHashLookup::Resolved(BlockId::new(height, block_hash)));
        }
        Ok(if row.get(1) {
            BlockHashLookup::NotInBestChain
        } else {
            BlockHashLookup::NotIndexed
        })
    }

    /// Reads the canonical header for a visible best-chain block hash.
    pub async fn block_header_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<BlockHeaderArtifact>, PostgresStoreError> {
        let sql = format!(
            "SELECT header_bytes FROM {}.block_header WHERE block_hash = $3 AND height <= $1",
            self.schema()
        );
        let rows = self
            .read_pinned(
                "reading block_header_by_hash",
                &sql,
                &[(&block_hash.as_bytes().as_slice(), Type::BYTEA)],
            )
            .await?;
        rows[0]
            .get::<_, Option<&[u8]>>(0)
            .map(decode_block_header_bytes)
            .transpose()
    }

    /// Reads one lossless `CompactBlock` at `height`.
    pub async fn compact_block_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CompactBlock>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if !self.height_in_retained_window(height) {
            return Ok(None);
        }
        self.read_compact_point(CompactReadTarget::Height(height))
            .await?
            .into_lossless(&self.shared, false)
            .await
    }

    /// Reads one lossless compact block for a visible best-chain hash.
    pub async fn compact_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<CompactBlock>, PostgresStoreError> {
        self.read_compact_point(CompactReadTarget::Hash(block_hash))
            .await?
            .into_lossless(&self.shared, true)
            .await
    }

    /// Reads all lossless `CompactBlock` rows in `range`.
    ///
    /// A range outside retained history fails as
    /// [`Self::compact_blocks_in_range_up_to`] describes, and so does a
    /// height missing inside it.
    pub async fn compact_blocks_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<CompactBlock>, PostgresStoreError> {
        self.compact_blocks_in_range_up_to(range, HeightOrder::Ascending, usize::MAX)
            .await
    }

    /// Reads lossless `CompactBlock` rows in `range` in `order` bounded by `max_bytes`.
    ///
    /// The page fills in request order and returns linked blocks in ascending
    /// order. An unretained height fails with [`PostgresStoreError::ArtifactUnavailable`].
    /// Within the page, a missing live row fails with [`PostgresStoreError::PublicationRefused`].
    /// A hole in the settled catalog or a broken link fails with [`PostgresStoreError::ArtifactCorrupt`].
    pub async fn compact_blocks_in_range_up_to(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlock>, PostgresStoreError> {
        self.compact_blocks_in_range_up_to_with_policy(
            range,
            order,
            max_bytes,
            PinCheckPolicy::PinnedEpoch,
        )
        .await
    }

    /// Reads lossless `CompactBlock` rows in `range` in `order` bounded by
    /// `max_bytes`, applying `pin_policy` when a chunk lies completely within
    /// immutable historical settled segments.
    pub async fn compact_blocks_in_range_up_to_with_policy(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
        pin_policy: PinCheckPolicy,
    ) -> Result<Vec<CompactBlock>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if range.start > range.end {
            return Ok(Vec::new());
        }
        self.require_retained_compact_blocks(range)?;
        let mut page = BoundedCompactPage::new(range, order, max_bytes, BlockHeight::new(0));
        let mut remaining = Some(range);
        while let Some(range) = remaining {
            let request = CompactRangePage {
                range,
                order,
                budget: page.remaining_budget(),
                include_proto: false,
            };
            let (_, plan, _) = self
                .load_compact_read_plan(CompactReadTarget::Range(request), pin_policy)
                .await?;
            let (settled_read_end, ..) = plan;
            remaining = request.deferred_after(settled_read_end);
            if !append_decoded_blocks(&self.shared, request, plan, &mut page).await? {
                break;
            }
            if let Some(next) = remaining {
                page.continuity.require_next(next.start)?;
            }
        }
        page.into_ascending(order)
    }

    /// Fails with [`PostgresStoreError::ArtifactUnavailable`] naming the
    /// lowest height of a non-empty `range` below the first retained block or
    /// above the visible tip, the height an ascending read of the whole range
    /// finds absent first.
    fn require_retained_compact_blocks(
        &self,
        range: BlockHeightRange,
    ) -> Result<(), PostgresStoreError> {
        let visible_tip = self.chain_epoch.visible_tip_height;
        let unretained = if range.start < self.history_bounds.first_available_height()
            || range.start > visible_tip
        {
            Some(range.start)
        } else if range.end > visible_tip {
            visible_tip.next()
        } else {
            None
        };
        unretained.map_or(Ok(()), |height| {
            Err(PostgresStoreError::ArtifactUnavailable {
                family: ArtifactFamily::CompactBlock,
                height,
            })
        })
    }

    /// Reads one pre-encoded unary `EncodedBlock` at `height`.
    pub async fn encoded_compact_block_at(
        &self,
        height: BlockHeight,
        selection: CompactBlockSpliceSelection,
    ) -> Result<Option<EncodedBlock>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if !self.height_in_retained_window(height) {
            return Ok(None);
        }
        self.read_compact_point(CompactReadTarget::Height(height))
            .await?
            .into_encoded(&self.shared, selection, false)
            .await
    }

    /// Reads one pre-encoded compact block for a visible best-chain hash.
    ///
    /// `None` when no block of the visible best chain has that hash. A
    /// best-chain block whose compact block the store does not hold fails
    /// with [`PostgresStoreError::ArtifactUnavailable`] at its height.
    pub async fn encoded_compact_block_by_hash(
        &self,
        block_hash: BlockHash,
        selection: CompactBlockSpliceSelection,
    ) -> Result<Option<EncodedBlock>, PostgresStoreError> {
        self.read_compact_point(CompactReadTarget::Hash(block_hash))
            .await?
            .into_encoded(&self.shared, selection, true)
            .await
    }

    /// Reads bounded canonical wire-encoded blocks or batched frames across settled segments and live tail.
    ///
    /// Returns `Ok(None)` when `request.range` is empty. Otherwise the read
    /// checks retained history, missing heights, and linkage as
    /// [`Self::compact_blocks_in_range_up_to`] does, so it never returns a
    /// block past a missing height.
    pub async fn encoded_compact_block_range_up_to(
        &self,
        request: EncodedCompactBlockRangeRequest,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<EncodedCompactBlockRange>, PostgresStoreError> {
        self.encoded_compact_block_range_up_to_with_policy(
            request,
            PinCheckPolicy::PinnedEpoch,
            cancel,
        )
        .await
    }

    /// Reads bounded canonical wire-encoded blocks or batched frames across
    /// settled segments and live tail, applying `pin_policy` when a chunk lies
    /// completely within immutable historical settled segments.
    pub async fn encoded_compact_block_range_up_to_with_policy(
        &self,
        request: EncodedCompactBlockRangeRequest,
        pin_policy: PinCheckPolicy,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<EncodedCompactBlockRange>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(PostgresStoreError::Cancelled);
        }
        if request.range.start > request.range.end {
            return Ok(None);
        }
        let range = request.range;
        self.require_retained_compact_blocks(range)?;
        let mut acc = EncodedRangeAccumulator::new(request, BlockHeight::new(0));
        let mut remaining = Some(range);
        while let Some(range) = remaining {
            let page = CompactRangePage {
                range,
                order: request.order,
                budget: acc.segment_budget(),
                include_proto: true,
            };
            let (_, (settled_read_end, descriptors, live_rows), _) = self
                .load_compact_read_plan(CompactReadTarget::Range(page), pin_policy)
                .await?;
            acc.begin_plan(settled_read_end);
            let plan = EncodedStreamPlan {
                range,
                settled_read_end,
                descriptors: &descriptors,
                live_rows: &live_rows,
                cancel,
            };
            let stream = async {
                match request.order {
                    HeightOrder::Ascending => {
                        stream_encoded_ascending(&self.shared, &plan, &mut acc).await
                    }
                    HeightOrder::Descending => {
                        stream_encoded_descending(&self.shared, &plan, &mut acc).await
                    }
                }
            };
            let more = tokio::select! {
                read = stream => read?,
                () = wait_for_range_cancellation(cancel) => return Err(PostgresStoreError::Cancelled),
            };
            if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                return Err(PostgresStoreError::Cancelled);
            }
            if !more || acc.is_budget_spent() {
                break;
            }
            remaining = page.deferred_after(settled_read_end);
            if let Some(next) = remaining {
                acc.reaches(next)?;
            } else {
                acc.require_reached_end()?;
            }
        }
        Ok(acc.finish())
    }

    /// Reads one retained consensus raw block blob at `height`.
    pub async fn block_blob_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockBlobArtifact>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if self.raw_blob_retention == RawBlobRetention::None
            || !self.height_in_retained_window(height)
        {
            return Ok(None);
        }
        let mut blobs = self
            .block_blobs_in_range(BlockHeightRange::inclusive(height, height))
            .await?;
        Ok(blobs.pop().flatten())
    }

    /// Reads retained raw block blobs over `range` in ascending height order.
    pub async fn block_blobs_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<Option<BlockBlobArtifact>>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        let len = range.into_iter().len();
        if self.raw_blob_retention == RawBlobRetention::None || range.start > range.end {
            return Ok(vec![None; len]);
        }
        let first = self.history_bounds.first_available_height();
        let tip = self.chain_epoch.visible_tip_height;
        let overlap_start = range.start.max(first);
        let overlap_end = range.end.min(tip);
        let mut out = vec![None; len];
        if overlap_start > overlap_end {
            return Ok(out);
        }
        let overlap = BlockHeightRange::inclusive(overlap_start, overlap_end);
        let (descriptors, headers_map, live_blobs) = self.load_block_blob_sources(overlap).await?;

        for h in overlap {
            let idx = usize::try_from(h.value() - range.start.value()).unwrap_or(0);
            let Some(hdr) = headers_map.get(&h) else {
                continue;
            };
            if let Some(raw_bytes) = live_blobs.get(&h) {
                out[idx] = Some(BlockBlobArtifact {
                    height: h,
                    block_hash: hdr.block_hash,
                    parent_hash: hdr.parent_hash,
                    raw_block_bytes: raw_bytes.clone(),
                });
            } else if let Some(desc) = descriptors
                .iter()
                .find(|d| h >= d.start_height && h <= d.end_height)
            {
                let blob = read_settled_block_blob(
                    RawBlockReadTarget {
                        cache: &self.shared.index_cache,
                        blob_store: self.shared.blob_store.as_ref(),
                        network: self.shared.network,
                        desc,
                    },
                    hdr,
                )
                .await?;
                out[idx] = Some(blob);
            }
        }
        Ok(out)
    }

    async fn load_block_blob_sources(
        &self,
        overlap: BlockHeightRange,
    ) -> Result<BlockBlobSources, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        self.with_admitted_read("planning block_blobs_in_range", move |txn| {
            Box::pin(async move {
                let s_i64 = i64::from(overlap.start.value());
                let e_i64 = i64::from(overlap.end.value());
                let lt_sql = format!(
                    "SELECT height, raw_block_bytes FROM {schema}.live_tail_block \
                         WHERE height BETWEEN $1 AND $2 AND raw_block_bytes IS NOT NULL"
                );
                let ((), descriptors, hdrs, lt_rows) = tokio::try_join!(
                    verify_pinned_branch_in_txn(&txn, &schema, &pin),
                    load_raw_block_segment_descriptors(&txn, &schema, overlap),
                    load_headers_map_for_range(&txn, &schema, overlap),
                    async {
                        txn.query_typed(&lt_sql, &[(&s_i64, Type::INT8), (&e_i64, Type::INT8)])
                            .await
                            .map_err(|err| {
                                PostgresStoreError::sql(
                                    "loading live_tail_block raw_block_bytes",
                                    &err,
                                )
                            })
                    },
                )?;
                let mut live = HashMap::with_capacity(lt_rows.len());
                for row in lt_rows {
                    let h = BlockHeight::new(i64_to_u32(
                        row.get(0),
                        ArtifactFamily::BlockBlob,
                        "height",
                    )?);
                    let raw: Vec<u8> = row.get(1);
                    let _ = live.insert(h, raw);
                }
                Ok((txn, (descriptors, hdrs, live)))
            })
        })
        .await
    }

    /// Reads mined canonical locations, headers, and optional raw tx bytes for
    /// `transaction_ids`, one entry per requested ID in request order.
    ///
    /// `None` is a proven absence. A miss on a store whose retained history
    /// starts after a checkpoint fails with
    /// [`PostgresStoreError::CanonicalHistoryUnavailable`] instead.
    pub async fn mined_transactions(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<LocatedMinedTransaction>>, PostgresStoreError> {
        self.read_mined_transactions(
            transaction_ids,
            TransactionBodyRead::Include,
            TransactionMiss::RequireProvenAbsence,
        )
        .await
    }

    /// Reads mined canonical locations, headers, and optional raw tx bytes for
    /// `transaction_ids`, answering `None` for each ID that retained history
    /// does not mine.
    ///
    /// Answers as [`Self::mined_transactions`] does, except that a miss is
    /// `None` even when retained history starts after a checkpoint, where the
    /// transaction may be mined below the first retained height.
    pub async fn mined_transactions_in_retained_history(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<LocatedMinedTransaction>>, PostgresStoreError> {
        self.read_mined_transactions(
            transaction_ids,
            TransactionBodyRead::Include,
            TransactionMiss::AnswerNone,
        )
        .await
    }

    /// Reads mined canonical locations and headers for `transaction_ids`
    /// without raw transaction bytes.
    ///
    /// Answers as [`Self::mined_transactions`] does, including
    /// [`PostgresStoreError::CanonicalHistoryUnavailable`] for a miss below
    /// the history floor, except that `transaction_blob` is always `None`.
    /// Neither the live-tail block bytes nor any settled segment is read, so
    /// a body that cannot be read never fails the lookup.
    pub async fn mined_transactions_without_body(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<LocatedMinedTransaction>>, PostgresStoreError> {
        self.read_mined_transactions(
            transaction_ids,
            TransactionBodyRead::Skip,
            TransactionMiss::RequireProvenAbsence,
        )
        .await
    }

    async fn read_mined_transactions(
        &self,
        transaction_ids: &[TransactionId],
        body_read: TransactionBodyRead,
        miss: TransactionMiss,
    ) -> Result<Vec<Option<LocatedMinedTransaction>>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if transaction_ids.is_empty() {
            return Ok(Vec::new());
        }
        let body_read = match self.raw_blob_retention {
            RawBlobRetention::None => TransactionBodyRead::Skip,
            RawBlobRetention::All => body_read,
        };
        let found = self
            .load_mined_transaction_rows(transaction_ids, body_read)
            .await?;
        let requested: Vec<Option<&ResolvedTxRow>> = transaction_ids
            .iter()
            .map(|id| found.by_id.get(id))
            .collect();
        if miss == TransactionMiss::RequireProvenAbsence {
            self.refuse_unproven_absence(&requested)?;
        }
        // The read transaction has ended, so settled body reads hold no
        // pooled connection. Group settled requests by `(segment_idx, block_height)`
        // so each settled block slab is fetched, decompressed, and verified once.
        let mut results: Vec<Option<LocatedMinedTransaction>> = Vec::with_capacity(requested.len());
        let mut settled_by_segment: BTreeMap<
            usize,
            BTreeMap<BlockHeight, Vec<(usize, TransactionLocation)>>,
        > = BTreeMap::new();
        for (slot_idx, entry) in requested.into_iter().enumerate() {
            let Some(entry) = entry else {
                results.push(None);
                continue;
            };
            let transaction_blob = match body_read {
                TransactionBodyRead::Include => {
                    if let Some(live_block) = found.live_blocks.get(&entry.location.block_height) {
                        let slice = slice_live_tx(live_block, entry.raw_offset, entry.raw_len)?;
                        Some(TransactionBlobArtifact::new(entry.location, slice))
                    } else {
                        if let Some(segment_idx) = found.segments.iter().position(|d| {
                            entry.location.block_height >= d.start_height
                                && entry.location.block_height <= d.end_height
                        }) {
                            settled_by_segment
                                .entry(segment_idx)
                                .or_default()
                                .entry(entry.location.block_height)
                                .or_default()
                                .push((slot_idx, entry.location));
                        }
                        None
                    }
                }
                TransactionBodyRead::Skip => None,
            };
            results.push(Some(LocatedMinedTransaction {
                location: entry.location,
                block_header: entry.block_header.clone(),
                transaction_blob,
            }));
        }
        for (segment_idx, by_block) in settled_by_segment {
            let decoded = read_settled_tx_blobs_for_segment(
                RawBlockReadTarget {
                    cache: &self.shared.index_cache,
                    blob_store: self.shared.blob_store.as_ref(),
                    network: self.shared.network,
                    desc: &found.segments[segment_idx],
                },
                by_block,
            )
            .await?;
            for (slot_idx, artifact) in decoded {
                if let Some(Some(located)) = results.get_mut(slot_idx) {
                    located.transaction_blob = Some(artifact);
                }
            }
        }
        Ok(results)
    }

    async fn load_mined_transaction_rows(
        &self,
        transaction_ids: &[TransactionId],
        body_read: TransactionBodyRead,
    ) -> Result<MinedTransactionRows, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let lookup = TransactionLocationLookup::new(
            TransactionLocationRead::MinedTransactions,
            body_read.mined_transaction_rows_sql(&schema),
            transaction_ids,
            pin.tip.height,
        );

        self.with_admitted_read("querying mined transaction locations", move |txn| {
            Box::pin(async move {
                let ((), mut rows) = tokio::try_join!(
                    verify_pinned_branch_in_txn(&txn, &schema, &pin),
                    lookup.mined_rows(&txn, body_read),
                )?;
                if body_read == TransactionBodyRead::Include
                    && let Some(range) = rows.settled_range()
                {
                    rows.segments =
                        load_raw_block_segment_descriptors(&txn, &schema, range).await?;
                }
                Ok((txn, rows))
            })
        })
        .await
    }

    /// Fails a batch with a miss when retained history starts after a
    /// checkpoint, because the missed transaction may be mined at a height the
    /// store never retained.
    fn refuse_unproven_absence<Found>(
        &self,
        answers: &[Option<Found>],
    ) -> Result<(), PostgresStoreError> {
        // Canonical history starts at height 1 because the genesis block is
        // never indexed, so only a store that retains height 1 can turn a miss
        // into an absence.
        if self
            .history_bounds
            .intentionally_excludes(BlockHeight::new(1))
            && answers.iter().any(Option::is_none)
        {
            return Err(PostgresStoreError::CanonicalHistoryUnavailable {
                first_available_height: self.history_bounds.first_available_height(),
            });
        }
        Ok(())
    }

    /// Reads raw consensus bytes for one transaction or returns a typed unavailability error.
    pub async fn transaction_blob_by_id(
        &self,
        transaction_id: TransactionId,
    ) -> Result<TransactionBlobArtifact, PostgresStoreError> {
        let mut rows = self.mined_transactions(&[transaction_id]).await?;
        match rows.pop().flatten() {
            Some(tx) => match tx.transaction_blob {
                Some(blob) => Ok(blob),
                None => Err(PostgresStoreError::ArtifactUnavailable {
                    family: ArtifactFamily::TransactionBlob,
                    height: tx.location.block_height,
                }),
            },
            None => Err(PostgresStoreError::ArtifactUnavailable {
                family: ArtifactFamily::TransactionLocation,
                height: self.history_bounds.first_available_height(),
            }),
        }
    }

    /// Reads the newest tree-state checkpoint at or below `height`.
    pub async fn tree_state_checkpoint_at_or_before(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, PostgresStoreError> {
        self.read_checkpoint_seed(height, None)
            .await?
            .as_ref()
            .map(TreeStateSeed::serve)
            .transpose()
    }

    /// Reads a stored tree-state checkpoint at exact `height` without replaying.
    pub async fn stored_tree_state_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        let pred_h = self.history_predecessor.block_id.height;
        if height < pred_h || height > self.chain_epoch.visible_tip_height {
            return Ok(None);
        }
        let sql = format!(
            "SELECT block_hash, block_time, frontiers_bytes
             FROM {}.tree_state_checkpoint WHERE height = $3",
            self.schema()
        );
        let rows = self
            .read_pinned(
                "reading exact tree_state_checkpoint",
                &sql,
                &[(&i64::from(height.value()), Type::INT8)],
            )
            .await?;
        let row = &rows[0];
        if row.get::<_, Option<&[u8]>>("block_hash").is_some() {
            return serve_checkpoint_row(height, row).map(Some);
        }
        (height == pred_h)
            .then(|| serve_checkpoint(&self.history_predecessor))
            .transpose()
    }

    /// Looks up exact stored checkpoint or prepares a bounded replay seed from the nearest checkpoint below `height`.
    ///
    /// Checks `cancel` before reading the checkpoint and again before
    /// validating it.
    pub async fn tree_state_lookup(
        &self,
        height: BlockHeight,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<TreeStateLookup>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        check_read_cancellation(cancel)?;
        let pred_h = self.history_predecessor.block_id.height.value();
        if height.value() < pred_h || height > self.chain_epoch.visible_tip_height {
            return Ok(None);
        }
        let Some(seed) = self.read_replay_seed(height, cancel).await? else {
            return Ok(None);
        };
        if seed.height() == height {
            return seed.serve().map(TreeStateLookup::Stored).map(Some);
        }
        let cp = seed.into_checkpoint()?;
        let Some(replay) = TreeStateReplay::new(cp, height) else {
            return Ok(None);
        };
        Ok(Some(TreeStateLookup::Replay(replay)))
    }

    /// Reconstructs the replay height from the checkpoint and commitments in this snapshot.
    ///
    /// The replay may have come from another reader, so this method selects a seed
    /// from this snapshot before reconstructing. The hashing worker checks
    /// `cancel` between replayed blocks.
    pub async fn replay_tree_state(
        &self,
        replay: &TreeStateReplay,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<TreeStateReplayOutcome>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        match self
            .prepare_tree_state(replay.height(), cancel.as_deref())
            .await?
        {
            Some(PreparedTreeState::Stored(state)) => {
                Ok(Some(TreeStateReplayOutcome::Stored(state)))
            }
            Some(PreparedTreeState::Replay(prepared)) => {
                prepared.reconstruct_on_worker(cancel).await.map(Some)
            }
            None => Ok(None),
        }
    }

    /// Reads the stored state or the inputs for a replay of `height` in this snapshot.
    ///
    /// The replay uses the checkpoint selected by this lookup and fetches only
    /// the shielded compact blocks and the target header. For a sparse height,
    /// reconstruction validates the seed and hashes its new commitments on the
    /// calling thread.
    pub async fn prepare_tree_state(
        &self,
        height: BlockHeight,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<PreparedTreeState>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        check_read_cancellation(cancel)?;
        if height > self.chain_epoch.visible_tip_height {
            return Ok(None);
        }
        let Some(seed) = self.read_replay_seed(height, cancel).await? else {
            return Ok(None);
        };
        if seed.height() == height {
            return seed.serve().map(PreparedTreeState::Stored).map(Some);
        }
        let Some(schedule) = &self.activation_schedule else {
            return Err(PostgresStoreError::admission(
                "tree state replay requires an admitted activation schedule",
            ));
        };
        let Some(first_step) = seed.height().next() else {
            return Ok(None);
        };
        if !self.height_in_retained_window(first_step) {
            return Err(PostgresStoreError::ArtifactUnavailable {
                family: ArtifactFamily::CompactBlock,
                height: first_step,
            });
        }
        let span = BlockHeightRange::inclusive(first_step, height);
        let (blocks, header) = self.read_replay_commitments(span, cancel).await?;
        Ok(Some(PreparedTreeState::Replay(Box::new(
            PreparedTreeStateReplay {
                seed,
                blocks,
                activations: schedule.activations().clone(),
                header,
            },
        ))))
    }

    async fn read_replay_commitments(
        &self,
        span: BlockHeightRange,
        cancel: Option<&AtomicBool>,
    ) -> Result<(Vec<ReplayBlockCommitments>, BlockHeaderArtifact), PostgresStoreError> {
        let (_, (settled_read_end, descriptors, live_rows), header) = self
            .load_compact_read_plan(CompactReadTarget::Replay(span), PinCheckPolicy::PinnedEpoch)
            .await?;
        let header = header.ok_or_else(|| {
            PostgresStoreError::tree_state_unavailable(format!(
                "block header at height {} is absent",
                span.end.value()
            ))
        })?;
        if header.height != span.end {
            return Err(PostgresStoreError::tree_state_unavailable(
                "replay target header height disagrees with its row",
            ));
        }
        let mut blocks = Vec::new();
        for desc in &descriptors {
            check_read_cancellation(cancel)?;
            let start = span.start.max(desc.start_height);
            let end = span.end.min(settled_read_end).min(desc.end_height);
            blocks.extend(
                read_settled_commitments(
                    SegmentReadTarget {
                        cache: &self.shared.index_cache,
                        blob_store: self.shared.blob_store.as_ref(),
                        network: self.shared.network,
                        desc,
                    },
                    BlockHeightRange::inclusive(start, end),
                )
                .await?,
            );
        }
        check_read_cancellation(cancel)?;
        if !live_rows.is_empty() {
            blocks = tokio::task::spawn_blocking(move || {
                for row in live_rows {
                    blocks.push(ReplayBlockCommitments::from_shielded_payload(&row.proto)?);
                }
                Ok::<_, PostgresStoreError>(blocks)
            })
            .await
            .map_err(|err| PostgresStoreError::SegmentCodec {
                reason: format!("live note commitment decode worker failed: {err}"),
            })??;
        }
        Ok((blocks, header))
    }

    /// Reads the completed subtree roots `range` requests, ascending.
    ///
    /// The page ends at the last root the pinned tip completed. A root that
    /// completed below the retained history is
    /// [`PostgresStoreError::SubtreeRootUnavailable`]. A covered root, or its
    /// completing header, that storage lacks is
    /// [`PostgresStoreError::PublicationRefused`].
    pub async fn subtree_roots(
        &self,
        range: SubtreeRootRange,
    ) -> Result<Vec<SubtreeRootArtifact>, PostgresStoreError> {
        let proto_i16 = protocol_to_i16(range.protocol)?;
        let page = SubtreeRootPage::new(
            range,
            self.history_predecessor
                .tip_metadata()
                .completed_subtree_count(range.protocol),
            self.chain_epoch
                .tip_metadata
                .completed_subtree_count(range.protocol),
        );
        let bounds = page.sql_bounds()?;
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let tip_i64 = i64::from(pin.tip.height.value());

        self.with_admitted_read("reading postgres subtree_root range", move |txn| {
            Box::pin(async move {
                let Some((start_idx, end_idx)) = bounds else {
                    verify_pinned_branch_in_txn(&txn, &schema, &pin).await?;
                    return Ok((txn, Vec::new()));
                };
                let sql = format!(
                    "SELECT sr.subtree_index, sr.root_hash, sr.completing_height, bh.block_hash \
                     FROM {schema}.subtree_root sr \
                     LEFT JOIN {schema}.block_header bh ON bh.height = sr.completing_height \
                     WHERE sr.protocol = $1 AND sr.subtree_index >= $2 AND sr.subtree_index < $3 \
                       AND sr.completing_height <= $4 \
                     ORDER BY sr.subtree_index ASC"
                );
                let ((), rows) =
                    tokio::try_join!(verify_pinned_branch_in_txn(&txn, &schema, &pin), async {
                        txn.query_typed(
                            &sql,
                            &[
                                (&proto_i16, Type::INT2),
                                (&start_idx, Type::INT4),
                                (&end_idx, Type::INT4),
                                (&tip_i64, Type::INT8),
                            ],
                        )
                        .await
                        .map_err(|err| PostgresStoreError::sql("querying subtree_root range", &err))
                    },)?;

                let out = page.decode(rows.iter().map(|row| StoredSubtreeRoot {
                    subtree_index: row.get(0),
                    root_hash: row.get(1),
                    completing_height: row.get(2),
                    completing_block_hash: row.get(3),
                }))?;
                Ok((txn, out))
            })
        })
        .await
    }

    /// Reads canonical transaction locations for `transaction_ids`, one entry
    /// per requested ID in request order.
    ///
    /// `None` is a proven absence. A miss on a store whose retained history
    /// starts after a checkpoint fails with
    /// [`PostgresStoreError::CanonicalHistoryUnavailable`] instead.
    pub async fn transaction_locations(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, PostgresStoreError> {
        let locations = self
            .transaction_locations_in_retained_history(transaction_ids)
            .await?;
        self.refuse_unproven_absence(&locations)?;
        Ok(locations)
    }

    /// Reads canonical transaction locations for `transaction_ids`, answering
    /// `None` for each ID that retained history does not mine.
    ///
    /// Answers as [`Self::transaction_locations`] does, except that a miss is
    /// `None` even when retained history starts after a checkpoint, where the
    /// transaction may be mined below the first retained height.
    pub async fn transaction_locations_in_retained_history(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if transaction_ids.is_empty() {
            return Ok(Vec::new());
        }
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let lookup = TransactionLocationLookup::new(
            TransactionLocationRead::TransactionLocations,
            format!(
                "SELECT transaction_id, block_height, block_hash, tx_index, is_coinbase, serialized_digest \
                 FROM {schema}.transaction_location \
                 WHERE transaction_id = ANY($1) AND block_height <= $2"
            ),
            transaction_ids,
            pin.tip.height,
        );

        let located = self
            .with_admitted_read("querying transaction_locations", move |txn| {
                Box::pin(async move {
                    let ((), located) = tokio::try_join!(
                        verify_pinned_branch_in_txn(&txn, &schema, &pin),
                        lookup.locations(&txn),
                    )?;
                    Ok((txn, located))
                })
            })
            .await?;
        Ok(transaction_ids
            .iter()
            .map(|id| located.get(id).copied())
            .collect())
    }

    /// Returns the highest height whose spent outputs are recorded, or
    /// `None` when none are.
    ///
    /// The recorded heights run without a gap from the first retained block
    /// through this height, which never exceeds the visible tip.
    pub async fn spent_outputs_recorded_through(
        &self,
    ) -> Result<Option<BlockHeight>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        self.with_admitted_read("reading recorded spent-output heights", move |txn| {
            Box::pin(async move {
                let ((), recorded) = tokio::try_join!(
                    verify_pinned_branch_in_txn(&txn, &schema, &pin),
                    crate::spent_outputs::read_recorded_through(&txn, &schema, pin.tip.height),
                )?;
                Ok((txn, recorded))
            })
        })
        .await
    }

    /// Reads the recorded spent outputs of each block at `heights`, in
    /// request order.
    ///
    /// A height outside the snapshot's retained visible chain, whose spent
    /// outputs are not recorded yet, or whose block spends an output created
    /// below the retained history reads as `None`. A record that names
    /// another block than the store holds at its height fails with
    /// [`PostgresStoreError::SpentOutputRecord`].
    pub async fn block_spent_outputs_at_heights(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockSpentOutputs>>, PostgresStoreError> {
        self.read_spent_output_records(heights, ScriptChunkRead::All)
            .await?
            .into_iter()
            .map(|record| {
                record
                    .map(|(row, chunks)| {
                        row.into_spent_outputs(|index| Ok(chunk_at(&chunks, index)))
                    })
                    .transpose()
                    .map_err(PostgresStoreError::from)
            })
            .collect()
    }

    /// Reads the recorded spent outputs of the block at `height`, keeping
    /// their scripts only while they fit `max_script_bytes`.
    ///
    /// The read stops at the first script that does not fit, as
    /// [`BlockSpentOutputsWithinBudget`] describes, and reads no script chunk
    /// past it. The height reads and fails as
    /// [`block_spent_outputs_at_heights`](Self::block_spent_outputs_at_heights)
    /// reads it.
    pub async fn block_spent_outputs_within_budget(
        &self,
        height: BlockHeight,
        max_script_bytes: u64,
    ) -> Result<Option<BlockSpentOutputsWithinBudget>, PostgresStoreError> {
        let record = self
            .read_spent_output_records(&[height], ScriptChunkRead::WithinBudget(max_script_bytes))
            .await?
            .pop()
            .flatten();
        record
            .map(|(row, chunks)| {
                row.into_spent_outputs_within_budget(max_script_bytes, |index| {
                    Ok(chunk_at(&chunks, index))
                })
            })
            .transpose()
            .map_err(PostgresStoreError::from)
    }

    /// Reads the values of the outputs recorded for each block at `heights`,
    /// in request order, without reading their scripts.
    ///
    /// Heights read and fail as
    /// [`block_spent_outputs_at_heights`](Self::block_spent_outputs_at_heights)
    /// reads them.
    pub async fn block_spent_output_values_at_heights(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockSpentOutputValues>>, PostgresStoreError> {
        self.read_spent_output_records(heights, ScriptChunkRead::Values)
            .await?
            .into_iter()
            .map(|record| {
                record
                    .map(|(row, _)| row.into_values())
                    .transpose()
                    .map_err(PostgresStoreError::from)
            })
            .collect()
    }

    /// Reads the complete records at `heights` on the pinned branch, in
    /// request order, with the script chunks `scripts` asks for.
    async fn read_spent_output_records(
        &self,
        heights: &[BlockHeight],
        scripts: ScriptChunkRead,
    ) -> Result<Vec<Option<ReadRecord>>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        let retained = heights
            .iter()
            .copied()
            .filter(|height| self.height_in_retained_window(*height))
            .collect::<Vec<_>>();
        if retained.is_empty() {
            return Ok(heights.iter().map(|_| None).collect());
        }
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let records = self
            .with_admitted_read("reading spent-output records", move |txn| {
                Box::pin(async move {
                    let ((), records) = tokio::try_join!(
                        verify_pinned_branch_in_txn(&txn, &schema, &pin),
                        read_complete_records(&txn, &schema, &retained, scripts),
                    )?;
                    Ok((txn, records))
                })
            })
            .await?;
        Ok(heights
            .iter()
            .map(|height| records.get(height).cloned())
            .collect())
    }

    /// Reads canonical replay facts (`CanonicalBlockFacts`) for `heights` in request order.
    pub async fn block_replay_facts_batch(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<CanonicalBlockFacts>>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if heights.is_empty() {
            return Ok(Vec::new());
        }
        let retained_heights: Vec<BlockHeight> = heights
            .iter()
            .copied()
            .filter(|&h| self.height_in_retained_window(h))
            .collect();
        if retained_heights.is_empty() {
            return Ok(vec![None; heights.len()]);
        }
        let sources = self.load_replay_facts_sources(&retained_heights).await?;

        let mut facts_map: HashMap<BlockHeight, CanonicalBlockFacts> =
            HashMap::with_capacity(retained_heights.len());
        for (&h, raw_replay) in &sources.live {
            let _ = facts_map.insert(h, decode_canonical_replay_for_block(raw_replay)?);
        }
        if !sources.settled.is_empty() {
            read_settled_facts_into_map(
                &self.shared,
                &sources.descriptors,
                &sources.headers,
                &sources.settled,
                &mut facts_map,
            )
            .await?;
        }
        Ok(heights.iter().map(|h| facts_map.get(h).cloned()).collect())
    }

    async fn load_replay_facts_sources(
        &self,
        retained_heights: &[BlockHeight],
    ) -> Result<ReplayFactsSources, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let retained_owned = retained_heights.to_vec();
        let query_h_i64: Vec<i64> = retained_owned
            .iter()
            .map(|h| i64::from(h.value()))
            .collect();

        self.with_admitted_read("planning batch replay facts read", move |txn| {
            Box::pin(async move {
                let lt_sql = format!(
                    "SELECT height, canonical_replay_bytes FROM {schema}.live_tail_block \
                         WHERE height = ANY($1)"
                );
                let ((), sealed_tip, descriptors, lt_rows) = tokio::try_join!(
                    verify_pinned_branch_in_txn(&txn, &schema, &pin),
                    read_sealed_tip_in_txn(&txn, &schema),
                    load_segment_descriptors_holding(&txn, &schema, &query_h_i64),
                    async {
                        txn.query_typed(&lt_sql, &[(&query_h_i64, Type::INT8_ARRAY)])
                            .await
                            .map_err(|err| {
                                PostgresStoreError::sql("querying live_tail replay bytes", &err)
                            })
                    },
                )?;
                let mut live = HashMap::with_capacity(lt_rows.len());
                for row in lt_rows {
                    let h = BlockHeight::new(i64_to_u32(
                        row.get(0),
                        ArtifactFamily::CompactBlock,
                        "height",
                    )?);
                    let raw: Vec<u8> = row.get(1);
                    let _ = live.insert(h, raw);
                }
                let settled = settled_replay_heights(&retained_owned, &live, sealed_tip);
                let header_heights =
                    collect_replay_header_heights(&descriptors, &settled, sealed_tip);
                let headers = load_headers_map_for_heights(&txn, &schema, &header_heights).await?;
                Ok((
                    txn,
                    ReplayFactsSources {
                        descriptors,
                        live,
                        settled,
                        headers,
                    },
                ))
            })
        })
        .await
    }

    /// Reads the stored final note-commitment roots for each height of
    /// `range`, as the `RocksDB` canonical reader does.
    ///
    /// `range` may span at most [`MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS`]
    /// heights; a longer one fails with [`PostgresStoreError::InvalidRequest`]
    /// before anything is read or allocated. An inverted range returns
    /// `Some` of an empty vector.
    ///
    /// Returns `Ok(None)` when the store has no admitted activation schedule,
    /// or when `network_upgrade_activations` differs from it at or below
    /// `range.end`. A table that differs only above `range.end` is accepted.
    ///
    /// Otherwise the result has one slot per height. A height outside
    /// retained history or above the pinned tip, or one without a stored
    /// checkpoint row, has `None`. Each stored row is read with its canonical
    /// header in one statement and checked as the tree-state verification
    /// pass checks it: its frontiers must be well framed and derive their
    /// stored roots, it must carry exactly the pools active at its height,
    /// and it must name the canonical block at its height with that block's
    /// time. A row that fails this check fails the whole read with
    /// [`PostgresStoreError::ArtifactCorrupt`] instead of reading as absent.
    /// The check runs on a blocking thread after the read transaction ends.
    pub async fn stored_final_note_commitment_roots_in_range(
        &self,
        range: BlockHeightRange,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<Option<Vec<Option<BlockFinalNoteCommitmentRoots>>>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        let requested_heights =
            (u64::from(range.end.value()) + 1).saturating_sub(u64::from(range.start.value()));
        if requested_heights > u64::from(MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS) {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "requested final-root range has {requested_heights} blocks; maximum is {MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS}"
                ),
            });
        }
        if range.start > range.end {
            return Ok(Some(Vec::new()));
        }
        let Some(schedule) = &self.activation_schedule else {
            return Ok(None);
        };
        if !network_upgrade_activations.preserves_through(schedule.activations(), range.end) {
            return Ok(None);
        }
        let mut roots = vec![None; range.into_iter().len()];
        let overlap_start = range
            .start
            .max(self.history_bounds.first_available_height());
        let overlap_end = range.end.min(self.chain_epoch.visible_tip_height);
        if overlap_start > overlap_end {
            return Ok(Some(roots));
        }
        let overlap = BlockHeightRange::inclusive(overlap_start, overlap_end);
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let rows = self
            .with_admitted_read("reading stored final note commitment roots", move |txn| {
                Box::pin(async move {
                    let ((), rows) = tokio::try_join!(
                        verify_pinned_branch_in_txn(&txn, &schema, &pin),
                        read_checkpoint_rows_in_txn(&txn, &schema, overlap),
                    )?;
                    Ok((txn, rows))
                })
            })
            .await?;
        let verified =
            verified_final_roots_blocking(rows, network_upgrade_activations.clone()).await?;
        for block_roots in verified {
            let slot = block_roots
                .height
                .value()
                .checked_sub(range.start.value())
                .and_then(|offset| usize::try_from(offset).ok())
                .and_then(|offset| roots.get_mut(offset))
                .ok_or_else(|| {
                    PostgresStoreError::corrupt(
                        ArtifactFamily::TreeState,
                        format!(
                            "tree-state checkpoint height {} is outside the requested range",
                            block_roots.height.value()
                        ),
                    )
                })?;
            *slot = Some(block_roots);
        }
        Ok(Some(roots))
    }

    /// Reads one newest-first page of archived displaced blocks.
    pub async fn displaced_block_summary_page(
        &self,
        after: Option<DisplacedBlockCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedBlockSummaryPage, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let max_seq = self.event_fence.chain_event_sequence();
        self.with_admitted_read("reading displaced_block summary page", move |txn| {
            Box::pin(async move {
                verify_pinned_branch_in_txn(&txn, &schema, &pin).await?;
                let page =
                    read_displaced_block_summary_page(&txn, &schema, max_seq, after, limit).await?;
                Ok((txn, page))
            })
        })
        .await
    }

    /// Counts archived displaced blocks visible up to this snapshot's event sequence.
    pub async fn displaced_block_count(&self) -> Result<u64, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let max_seq = self.event_fence.chain_event_sequence();
        self.with_admitted_read("counting displaced_block archive", move |txn| {
            Box::pin(async move {
                verify_pinned_branch_in_txn(&txn, &schema, &pin).await?;
                let count = read_displaced_block_count(&txn, &schema, max_seq).await?;
                Ok((txn, count))
            })
        })
        .await
    }

    /// Returns min/max heights covered by the displaced-block archive.
    pub async fn displaced_block_archive_coverage(
        &self,
    ) -> Result<Option<DisplacedBlockArchiveCoverage>, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let max_seq = self.event_fence.chain_event_sequence();
        self.with_admitted_read("reading displaced_block coverage", move |txn| {
            Box::pin(async move {
                verify_pinned_branch_in_txn(&txn, &schema, &pin).await?;
                let cov = read_displaced_block_archive_coverage(&txn, &schema, max_seq).await?;
                Ok((txn, cov))
            })
        })
        .await
    }

    /// Reads one displaced block detail record by `block_hash`.
    pub async fn displaced_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<zinder_core::DisplacedBlock>, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let max_seq = self.event_fence.chain_event_sequence();
        self.with_admitted_read("reading displaced_block detail", move |txn| {
            Box::pin(async move {
                verify_pinned_branch_in_txn(&txn, &schema, &pin).await?;
                let block =
                    read_displaced_block_by_hash(&txn, &schema, max_seq, block_hash).await?;
                Ok((txn, block))
            })
        })
        .await
    }

    /// Searches displaced blocks matching `root` via reverse index `displaced_root`.
    pub async fn search_displaced_final_note_commitment_roots_page(
        &self,
        root: FinalNoteCommitmentRoot,
        after: Option<DisplacedRootCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedFinalRootPage, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let max_seq = self.event_fence.chain_event_sequence();
        self.with_admitted_read("searching displaced_root index", move |txn| {
            Box::pin(async move {
                verify_pinned_branch_in_txn(&txn, &schema, &pin).await?;
                let page = search_displaced_roots_page(
                    &txn,
                    &schema,
                    DisplacedRootPageQuery {
                        max_seq,
                        root,
                        after,
                        limit,
                    },
                )
                .await?;
                Ok((txn, page))
            })
        })
        .await
    }

    /// Reads up to `max_events` retained visible `chain_event` envelopes strictly
    /// after `after_event_sequence` within this snapshot's pinned fence.
    ///
    /// Fails with [`PostgresStoreError::EventCursorExpired`] when
    /// `after_event_sequence + 1` falls below `oldest_retained_event_sequence`.
    pub async fn retained_chain_events_after(
        &self,
        after_event_sequence: u64,
        max_events: NonZeroU32,
    ) -> Result<Vec<ChainEventEnvelope>, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let identity = self.archive_identity();
        self.with_admitted_read("reading retained visible chain events", move |txn| {
            Box::pin(async move {
                verify_pinned_branch_in_txn(&txn, &schema, &pin).await?;
                let events = read_retained_visible_events_after_txn(
                    &txn,
                    &schema,
                    &identity,
                    after_event_sequence,
                    max_events,
                )
                .await?;
                Ok((txn, events))
            })
        })
        .await
    }

    /// Reads retained wallet chain events strictly after `from_cursor`, synthesizing rollback events if needed.
    pub async fn wallet_chain_event_history(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
        family: ChainEventStreamFamily,
        max_events: NonZeroU32,
    ) -> Result<Vec<ChainEventEnvelope>, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let identity = self.archive_identity();
        self.with_admitted_read("reading wallet chain event history", move |txn| {
            Box::pin(async move {
                verify_pinned_branch_in_txn(&txn, &schema, &pin).await?;
                let events = read_wallet_chain_event_history_txn(
                    &txn,
                    &schema,
                    &identity,
                    WalletChainEventHistoryQuery {
                        from_cursor,
                        family,
                        max_events,
                    },
                )
                .await?;
                Ok((txn, events))
            })
        })
        .await
    }

    /// Reads this snapshot's epoch together with the cursor that resumes
    /// `family`'s chain-event stream exactly after it.
    pub async fn wallet_chain_event_resume_point(
        &self,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventsResumePoint, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let identity = self.archive_identity();
        self.with_admitted_read("reading a chain event resume point", move |txn| {
            Box::pin(async move {
                verify_pinned_branch_in_txn(&txn, &schema, &pin).await?;
                let point =
                    read_wallet_chain_event_resume_point_txn(&txn, &schema, &identity, family)
                        .await?;
                Ok((txn, point))
            })
        })
        .await
    }

    /// Resolves start cursor and effective family for a resumable wallet chain-event subscription.
    pub async fn resolve_wallet_chain_event_stream_start(
        &self,
        start: EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let identity = self.archive_identity();
        self.with_admitted_read("resolving wallet chain event stream start", move |txn| {
            Box::pin(async move {
                verify_pinned_branch_in_txn(&txn, &schema, &pin).await?;
                let res = resolve_wallet_chain_event_stream_start_txn(
                    &txn,
                    &schema,
                    &identity,
                    start,
                    requested_family,
                )
                .await?;
                Ok((txn, res))
            })
        })
        .await
    }

    async fn read_pinned(
        &self,
        operation: &'static str,
        statement: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<Vec<Row>, PostgresStoreError> {
        self.read_pinned_with_cancel(operation, statement, params, None)
            .await
    }

    async fn read_pinned_with_cancel(
        &self,
        operation: &'static str,
        statement: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
        cancel: Option<&AtomicBool>,
    ) -> Result<Vec<Row>, PostgresStoreError> {
        let schema = self.schema();
        let tip = self.pinned_tip();
        let height = i64::from(tip.height.value());
        let hash = tip.hash.as_bytes();
        let hash_bytes = hash.as_slice();
        let mut all_params: Vec<(&(dyn ToSql + Sync), Type)> =
            vec![(&height, Type::INT8), (&hash_bytes, Type::BYTEA)];
        all_params.extend_from_slice(params);
        let generation = self.shared.admission.generation.as_ref();
        all_params.push((&generation, Type::TEXT));
        let generation_param = all_params.len();
        let pin_sql = snapshot_pin_sql(schema);
        let sql = format!(
            "WITH pin AS MATERIALIZED ({pin_sql})
             SELECT payload.*, pin.*
             FROM pin
             LEFT JOIN LATERAL (
                 SELECT read_rows.* FROM ({statement}) read_rows
                 WHERE pin.observed_tip_hash = $2
                   AND pin.observed_store_generation = ${generation_param} OFFSET 0
             ) payload ON true"
        );
        let rows = self
            .read_typed_admitted(operation, &sql, &all_params, cancel)
            .await?;
        if let Err(err) = verify_observed_pin(rows.first(), &self.snapshot_pin(), schema) {
            self.shared
                .pin_coalescer
                .invalidate(self.pin_validation_key());
            return Err(err);
        }
        Ok(rows)
    }

    fn retained_admission(&self) -> RetainedAdmission {
        RetainedAdmission::new(self.schema(), self.shared.network, self.header_admission)
    }

    /// Runs `body` in a repeatable-read transaction that first proves this
    /// snapshot's header still admits it, so a step the owner recorded after
    /// the snapshot was issued is seen before `body` reads any versioned row.
    ///
    /// A changed header is readmitted by inspection before `body` runs. A
    /// refusal is reported, and latched, only after a second transaction
    /// confirms it in a snapshot that includes the position the reader
    /// opened on, see [`Self::confirm_schema_refusal`].
    async fn with_admitted_read<Output: Send + 'static>(
        &self,
        operation: &'static str,
        body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output> + Clone + Send + 'static,
    ) -> Result<Output, PostgresStoreError> {
        let admission = self.retained_admission();
        let pool = &self.shared.pool;
        let unchanged = while_unchanged(admission.clone(), body.clone());
        if let Some(output) = pool.with_read_transaction(operation, unchanged).await? {
            return Ok(output);
        }
        let first = readmitted(admission.clone(), body.clone());
        let outcome = pool.with_read_transaction_at(operation, None, first).await;
        let position = self.shared.admission.wal_lsn.as_str();
        self.confirm_schema_refusal(outcome, || {
            pool.with_read_transaction_at(operation, Some(position), readmitted(admission, body))
        })
        .await
    }

    /// Reads one statement that always returns a row, and proves in the same
    /// statement that this snapshot's header still admits it.
    ///
    /// A changed header, or a name the statement no longer resolves, reads
    /// again after inspection readmits the header, as in
    /// [`Self::with_admitted_read`]. Retry, deadline, and `cancel` apply as
    /// in [`PostgresClientPool::read_typed_with_cancel`].
    async fn read_typed_admitted(
        &self,
        operation: &'static str,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
        cancel: Option<&AtomicBool>,
    ) -> Result<Vec<Row>, PostgresStoreError> {
        let pool = &self.shared.pool;
        let admission = self.retained_admission();
        let unchanged_sql = admission.unchanged_sql();
        let checked_sql = format!(
            "SELECT payload.*, header.unchanged AS header_unchanged
             FROM (SELECT {unchanged_sql} AS unchanged) header
             LEFT JOIN LATERAL (
                 SELECT read_rows.* FROM ({sql}) read_rows WHERE header.unchanged OFFSET 0
             ) payload ON true"
        );
        let lock_sql = admission.lock_sql();
        match pool
            .read_typed_with_cancel(operation, (&checked_sql, Some(&lock_sql)), params, cancel)
            .await
        {
            Ok(rows) if header_is_unchanged(&rows) => return Ok(rows),
            Ok(_) => {}
            Err(error) if error.is_unresolved_name() => {}
            Err(error) => return Err(error),
        }
        let outcome = pool
            .read_typed_after_prelude(operation, (&admission, None), (sql, params), cancel)
            .await;
        let position = self.shared.admission.wal_lsn.as_str();
        self.confirm_schema_refusal(outcome, || {
            pool.read_typed_after_prelude(
                operation,
                (&admission, Some(position)),
                (sql, params),
                cancel,
            )
        })
        .await
    }

    /// Returns `outcome`, unless it is a refusal of the snapshot's header.
    ///
    /// A standby that has not replayed through the position the reader
    /// opened on can show an older store that the decision refuses, such as
    /// one without its header. A refusal therefore runs the read again with
    /// `confirm`, on a backend that has replayed through that position: a
    /// standby still behind returns [`PostgresStoreError::StoreNotReady`],
    /// and only a refusal that read confirms is latched.
    async fn confirm_schema_refusal<Output, Confirm>(
        &self,
        outcome: Result<Output, PostgresStoreError>,
        confirm: impl FnOnce() -> Confirm,
    ) -> Result<Output, PostgresStoreError>
    where
        Confirm: Future<Output = Result<Output, PostgresStoreError>>,
    {
        let Err(error @ PostgresStoreError::SchemaAdmissionRefused { .. }) = outcome else {
            return outcome;
        };
        tracing::debug!(
            target: "zinder::postgres",
            %error,
            "confirming a refused canonical header past the reader's opening position"
        );
        let confirmed = confirm().await;
        if let Err(error @ PostgresStoreError::SchemaAdmissionRefused { .. }) = &confirmed {
            self.shared.pool.latch_admission_refusal(error);
        }
        confirmed
    }

    const fn tail_cache_scope(&self) -> TailSnapshotScope {
        TailSnapshotScope {
            epoch_id: self.chain_epoch.id,
            settled_tip_height: self.chain_epoch.settled_tip_height,
        }
    }

    fn needs_pin_validation_for_cached_height(&self, height: BlockHeight) -> bool {
        needs_pin_validation_for_cached_height(
            self.historical_pin,
            height,
            self.chain_epoch.settled_tip_height,
            self.chain_epoch.visible_tip_height,
        )
    }

    async fn read_compact_point(
        &self,
        target: CompactReadTarget,
    ) -> Result<CompactPoint, PostgresStoreError> {
        if let CompactReadTarget::Height(height) = target {
            self.shared.pool.check_admission()?;
            let cached =
                LIVE_TAIL_CACHE
                    .lock()
                    .get(self.catalog.cache_id, height, self.tail_cache_scope());
            if let Some(cached) = cached {
                if self.needs_pin_validation_for_cached_height(height) {
                    self.validate_pin().await?;
                }
                return Ok(CompactPoint::Live(cached));
            }
        }
        let (height, (settled_read_end, descriptors, live_rows), _) = self
            .load_compact_read_plan(target, PinCheckPolicy::PinnedEpoch)
            .await?;
        let Some(height) = height else {
            return Ok(CompactPoint::Absent);
        };
        if !self.height_in_retained_window(height) {
            return Ok(CompactPoint::Missing(height));
        }
        if height <= settled_read_end {
            return Ok(descriptors
                .into_iter()
                .next()
                .map_or(CompactPoint::Missing(height), |desc| {
                    CompactPoint::Settled(height, Box::new(desc))
                }));
        }
        let Some(LiveTailCompactRow {
            compact: Some(compact),
            proto,
            header,
            ..
        }) = live_rows.into_iter().next()
        else {
            return Ok(CompactPoint::Missing(height));
        };
        let row = Arc::new(CachedTailBlock {
            compact,
            proto,
            header: header.unwrap_or_default(),
        });
        if !row.header.is_empty() {
            LIVE_TAIL_CACHE.lock().insert(
                self.catalog.cache_id,
                height,
                Arc::clone(&row),
                self.tail_cache_scope(),
            );
        }
        Ok(CompactPoint::Live(row))
    }

    fn prewarm_segment_indexes(&self, sealed_tip: i64) {
        let Ok(mut warmed) = Arc::clone(&self.shared.warmed_segment).try_lock_owned() else {
            return;
        };
        let cache_id = self.catalog.cache_id;
        if warmed.is_some_and(|(id, height)| id == cache_id && height >= sealed_tip) {
            return;
        }
        let snapshot = self.clone();
        tokio::spawn(async move {
            match snapshot.warm_segment_indexes(sealed_tip).await {
                Ok(()) => *warmed = Some((cache_id, sealed_tip)),
                Err(err) => tracing::debug!(
                    target: "zinder::postgres", error = %err, "settled index prewarm failed"
                ),
            }
        });
    }

    async fn warm_segment_indexes(&self, sealed_tip: i64) -> Result<(), PostgresStoreError> {
        let Some(desc) = self
            .catalog
            .descriptors
            .last()
            .filter(|desc| i64::from(desc.end_height.value()) == sealed_tip)
        else {
            return Ok(());
        };
        let shared = &self.shared;
        let cache = &shared.index_cache;
        let store = shared.blob_store.as_ref();
        let network = shared.network;
        tokio::try_join!(
            async { cache.shielded_index(store, network, desc).await.map(|_| ()) },
            async {
                if desc.supplement_pin(network).is_some() {
                    let _ = cache.supplement_index(store, network, desc).await?;
                }
                Ok(())
            },
        )?;
        Ok(())
    }

    const fn pin_validation_key(&self) -> PinValidationKey {
        (self.chain_epoch.id.value(), self.pinned_tip())
    }

    async fn validate_pin_coalesced(&self) -> Result<(), PostgresStoreError> {
        self.shared.pool.check_admission()?;
        self.shared
            .pin_coalescer
            .check(self.pin_validation_key(), || self.validate_pin())
            .await
    }

    async fn load_compact_read_plan(
        &self,
        target: CompactReadTarget,
        pin_policy: PinCheckPolicy,
    ) -> Result<PlannedCompactRead, PostgresStoreError> {
        // A later catalog can only extend this immutable prefix. Keep the newest
        // segment on the SQL path because it may still overlap the live tail.
        if let CompactReadTarget::Range(CompactRangePage { range, .. }) = target
            && let Some(plan) = self.catalog.historical_plan(range)
        {
            if matches!(pin_policy, PinCheckPolicy::PinnedEpoch) {
                self.validate_pin_coalesced().await?;
            }
            return Ok((Some(range.start), plan, None));
        }
        self.query_compact_read_plan(target).await
    }

    async fn query_compact_read_plan(
        &self,
        target: CompactReadTarget,
    ) -> Result<PlannedCompactRead, PostgresStoreError> {
        let (bounds, start, end, hash) = match target {
            CompactReadTarget::Range(CompactRangePage { range, .. })
            | CompactReadTarget::Replay(range) => (
                "SELECT $3 AS lo, $4 AS hi",
                i64::from(range.start.value()),
                i64::from(range.end.value()),
                None,
            ),
            CompactReadTarget::Height(height) => (
                "SELECT $3 AS lo, $4 AS hi",
                i64::from(height.value()),
                i64::from(height.value()),
                None,
            ),
            CompactReadTarget::Hash(hash) => (
                "SELECT height AS lo, height AS hi FROM block_headers
                 WHERE block_hash = $5 AND height <= $4",
                i64::from(self.history_bounds().first_available_height().value()),
                i64::from(self.pinned_tip().height.value()),
                Some(hash),
            ),
        };
        let budget = target.bounded_page().map(|page| {
            (
                i64::try_from(page.budget.max_bytes).unwrap_or(i64::MAX),
                page.budget.allow_oversized_first,
            )
        });
        let sql = compact_read_plan_sql(self.schema(), bounds, target);
        let hash = hash.map(BlockHash::as_bytes);
        let hash_bytes = hash.as_ref().map(<[u8; 32]>::as_slice);
        let mut params: Vec<(&(dyn ToSql + Sync), Type)> =
            vec![(&start, Type::INT8), (&end, Type::INT8)];
        if hash_bytes.is_some() {
            params.push((&hash_bytes, Type::BYTEA));
        }
        if let Some((bytes, allow_first)) = &budget {
            params.push((bytes, Type::INT8));
            params.push((allow_first, Type::BOOL));
        }
        let rows = self
            .read_pinned("planning compact block read", &sql, &params)
            .await?;
        let plan = parse_compact_read_plan(&rows)?;
        if matches!(target, CompactReadTarget::Range(_)) {
            let (_, (_, _, live_rows), _) = &plan;
            count_range_blocks_loaded(
                RangeTier::Live,
                live_rows.iter().filter(|row| row.compact.is_some()).count(),
            );
        }
        Ok(plan)
    }

    fn schema(&self) -> &str {
        self.shared.pool.schema_name()
    }

    fn snapshot_pin(&self) -> SnapshotPin {
        SnapshotPin {
            epoch_id: self.chain_epoch.id.value(),
            tip: self.pinned_tip(),
            generation: Arc::clone(&self.shared.admission.generation),
        }
    }

    const fn pinned_tip(&self) -> BlockId {
        BlockId::new(
            self.chain_epoch.visible_tip_height,
            self.chain_epoch.visible_tip_hash,
        )
    }

    fn height_in_retained_window(&self, height: BlockHeight) -> bool {
        height.value() >= self.history_bounds.first_available_height().value()
            && height <= self.chain_epoch.visible_tip_height
    }

    fn archive_identity(&self) -> ArchiveReadIdentity {
        ArchiveReadIdentity {
            network: self.shared.network,
            cursor_auth_key: self.shared.cursor_auth_key,
            artifact_schema_version: self.chain_epoch.artifact_schema_version,
            current_epoch: self.chain_epoch,
            visible_event_sequence: self.event_fence.chain_event_sequence(),
        }
    }

    async fn read_replay_seed(
        &self,
        height: BlockHeight,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<TreeStateSeed>, PostgresStoreError> {
        let seed = self.read_checkpoint_seed(height, cancel).await?;
        let cadence_height = height.value() - height.value() % TREE_STATE_CHECKPOINT_STRIDE;
        let required = cadence_height.max(self.history_predecessor.block_id.height.value());
        if seed
            .as_ref()
            .is_some_and(|seed| seed.height().value() < required)
        {
            return Err(PostgresStoreError::tree_state_unavailable(format!(
                "tree-state checkpoint at height {required} is absent"
            )));
        }
        Ok(seed)
    }

    async fn read_checkpoint_seed(
        &self,
        height: BlockHeight,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<TreeStateSeed>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        let predecessor = self.history_predecessor.as_ref();
        if height < predecessor.block_id.height {
            return Ok(None);
        }
        let clamp_h = height.min(self.pinned_tip().height);
        let h_i64 = i64::from(clamp_h.value());
        let sql = format!(
            "SELECT height, block_hash, block_time, frontiers_bytes
             FROM {}.tree_state_checkpoint
             WHERE height <= $3 ORDER BY height DESC LIMIT 1",
            self.schema()
        );
        let rows = self
            .read_pinned_with_cancel(
                "reading tree_state_checkpoint at or before",
                &sql,
                &[(&h_i64, Type::INT8)],
                cancel,
            )
            .await?;
        check_read_cancellation(cancel)?;
        if let Some(row) = rows.into_iter().next()
            && let Some(raw_height) = row.get::<_, Option<i64>>(0)
        {
            let height =
                BlockHeight::new(i64_to_u32(raw_height, ArtifactFamily::TreeState, "height")?);
            return Ok(Some(TreeStateSeed::Stored { height, row }));
        }
        Ok(Some(TreeStateSeed::Predecessor(Box::new(
            predecessor.clone(),
        ))))
    }
}

/// Distinct transaction IDs one `transaction_location` lookup statement binds
/// at most, so a large batch reads in bounded statements.
const TRANSACTION_LOOKUP_STATEMENT_IDS: usize = 1_000;

/// How a transaction batch read answers an ID that retained history does not
/// mine.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TransactionMiss {
    /// Fail the read unless retained history starts at height 1, where a miss
    /// proves an absence.
    RequireProvenAbsence,
    /// Answer `None`, leaving the caller to decide whether it proves an
    /// absence.
    AnswerNone,
}

/// The batch read that executes a `transaction_location` lookup statement.
#[derive(Clone, Copy)]
enum TransactionLocationRead {
    /// [`PostgresCanonicalSnapshot::transaction_locations`] and its variant in
    /// retained history.
    TransactionLocations,
    /// [`PostgresCanonicalSnapshot::mined_transactions`] and its variants
    /// without the body and in retained history.
    MinedTransactions,
}

impl TransactionLocationRead {
    /// Names the read in a SQL failure.
    const fn operation(self) -> &'static str {
        match self {
            Self::TransactionLocations => "querying transaction_locations",
            Self::MinedTransactions => "querying transaction_location batch",
        }
    }
}

/// One batch of `transaction_location` lookups inside a read transaction.
#[derive(Clone)]
struct TransactionLocationLookup {
    read: TransactionLocationRead,
    /// Selects the rows of the IDs bound to `$1` mined at or below the height
    /// bound to `$2`.
    sql: String,
    /// The requested IDs, sorted and without repeats.
    distinct_ids: Vec<[u8; 32]>,
    tip_height: i64,
}

impl TransactionLocationLookup {
    fn new(
        read: TransactionLocationRead,
        sql: String,
        transaction_ids: &[TransactionId],
        tip_height: BlockHeight,
    ) -> Self {
        let mut distinct_ids: Vec<[u8; 32]> = transaction_ids
            .iter()
            .copied()
            .map(TransactionId::as_bytes)
            .collect();
        distinct_ids.sort_unstable();
        distinct_ids.dedup();
        Self {
            read,
            sql,
            distinct_ids,
            tip_height: i64::from(tip_height.value()),
        }
    }

    async fn locations(
        &self,
        txn: &Transaction<'_>,
    ) -> Result<HashMap<TransactionId, TransactionLocation>, PostgresStoreError> {
        let mut found = HashMap::new();
        for chunk in self.distinct_ids.chunks(TRANSACTION_LOOKUP_STATEMENT_IDS) {
            for row in self.query_chunk(txn, chunk, None).await? {
                let location = parse_tx_location_row(&row)?;
                let _ = found.insert(location.transaction_id, location);
            }
        }
        Ok(found)
    }

    async fn mined_rows(
        &self,
        txn: &Transaction<'_>,
        body_read: TransactionBodyRead,
    ) -> Result<MinedTransactionRows, PostgresStoreError> {
        let mut found = MinedTransactionRows::default();
        for chunk in self.distinct_ids.chunks(TRANSACTION_LOOKUP_STATEMENT_IDS) {
            let loaded = (body_read == TransactionBodyRead::Include).then(|| {
                found
                    .live_blocks
                    .keys()
                    .map(|h| i64::from(h.value()))
                    .collect::<Vec<_>>()
            });
            for row in self.query_chunk(txn, chunk, loaded.as_deref()).await? {
                found.insert(&row)?;
            }
        }
        Ok(found)
    }

    async fn query_chunk(
        &self,
        txn: &Transaction<'_>,
        chunk: &[[u8; 32]],
        loaded: Option<&[i64]>,
    ) -> Result<Vec<Row>, PostgresStoreError> {
        let ids: Vec<&[u8]> = chunk.iter().map(AsRef::as_ref).collect();
        let mut params: Vec<(&(dyn ToSql + Sync), Type)> =
            vec![(&ids, Type::BYTEA_ARRAY), (&self.tip_height, Type::INT8)];
        if let Some(heights) = &loaded {
            params.push((heights, Type::INT8_ARRAY));
        }
        count_transaction_location_query(self.read);
        txn.query_typed(&self.sql, &params)
            .await
            .map_err(|err| PostgresStoreError::sql(self.read.operation(), &err))
    }
}

/// Counts one execution of a `transaction_location` lookup statement, so a
/// batch that degrades into one statement per ID shows in the metric.
fn count_transaction_location_query(read: TransactionLocationRead) {
    let read = match read {
        TransactionLocationRead::TransactionLocations => "transaction_locations",
        TransactionLocationRead::MinedTransactions => "mined_transactions",
    };
    metrics::counter!(
        "zinder_postgres_transaction_location_queries_total", "read" => read
    )
    .increment(1);
}

/// Whether a mined transaction read also loads the bytes needed for the body.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TransactionBodyRead {
    /// Load the live-tail block bytes and settled segment descriptors.
    Include,
    /// Load only the location row and block header.
    Skip,
}

impl TransactionBodyRead {
    /// Selects mined transaction rows from `schema`, joining the live-tail
    /// block bytes only when the body is read.
    fn mined_transaction_rows_sql(self, schema: &str) -> String {
        match self {
            // Assign one row per height to carry the block. The lookup already
            // has the bytes for heights returned by earlier chunks ($3).
            Self::Include => format!(
                "SELECT tl.transaction_id, tl.block_height, tl.block_hash, tl.tx_index, \
                        tl.is_coinbase, tl.serialized_digest, tl.raw_offset, tl.raw_len, \
                        bh.header_bytes, lt.raw_block_bytes \
                 FROM (SELECT *, row_number() OVER (PARTITION BY block_height) AS block_row \
                       FROM {schema}.transaction_location \
                       WHERE transaction_id = ANY($1) AND block_height <= $2) tl \
                 LEFT JOIN {schema}.block_header bh ON bh.height = tl.block_height \
                 LEFT JOIN {schema}.live_tail_block lt ON lt.height = tl.block_height \
                     AND tl.block_row = 1 AND NOT (tl.block_height = ANY($3))"
            ),
            Self::Skip => format!(
                "SELECT tl.transaction_id, tl.block_height, tl.block_hash, tl.tx_index, \
                        tl.is_coinbase, tl.serialized_digest, tl.raw_offset, tl.raw_len, \
                        bh.header_bytes, NULL::bytea AS raw_block_bytes \
                 FROM {schema}.transaction_location tl \
                 LEFT JOIN {schema}.block_header bh ON bh.height = tl.block_height \
                 WHERE tl.transaction_id = ANY($1) AND tl.block_height <= $2"
            ),
        }
    }
}

/// Complete mined transaction metadata returned by [`PostgresCanonicalSnapshot::mined_transactions`].
#[derive(Clone, Debug)]
pub struct LocatedMinedTransaction {
    /// Canonical transaction coordinates and digest commitment.
    pub location: TransactionLocation,
    /// Block header mining the transaction, when retained.
    pub block_header: Option<BlockHeaderArtifact>,
    /// Raw consensus transaction bytes when `raw_blob_retention == RawBlobRetention::All`.
    pub transaction_blob: Option<TransactionBlobArtifact>,
}

#[derive(Clone, Copy)]
enum CompactReadTarget {
    Height(BlockHeight),
    Hash(BlockHash),
    Range(CompactRangePage),
    Replay(BlockHeightRange),
}

impl CompactReadTarget {
    fn bounded_page(self) -> Option<CompactRangePage> {
        let Self::Range(page) = self else {
            return None;
        };
        (page.budget.max_bytes != usize::MAX).then_some(page)
    }
}

/// The byte-bounded page a compact range read fills from the end `order`
/// visits first.
#[derive(Clone, Copy)]
struct CompactRangePage {
    range: BlockHeightRange,
    order: HeightOrder,
    budget: ShieldedRangeByteBudget,
    include_proto: bool,
}

impl CompactRangePage {
    // When an ascending page starts in settled history, live_page_sql returns
    // no live rows. Replan just the suffix under the same pin if we reach it.
    // A concurrent seal or prune can move that suffix into a segment.
    fn deferred_after(self, settled_end: BlockHeight) -> Option<BlockHeightRange> {
        if self.order == HeightOrder::Ascending
            && self.budget.max_bytes != usize::MAX
            && self.range.start <= settled_end
            && settled_end < self.range.end
        {
            Some(BlockHeightRange::inclusive(
                settled_end.next()?,
                self.range.end,
            ))
        } else {
            None
        }
    }
}

enum CompactPoint {
    Absent,
    Missing(BlockHeight),
    Settled(BlockHeight, Box<SettledSegmentDescriptor>),
    Live(Arc<CachedTailBlock>),
}

impl CompactPoint {
    async fn into_lossless(
        self,
        shared: &PostgresCanonicalShared,
        require_resolved_artifact: bool,
    ) -> Result<Option<CompactBlock>, PostgresStoreError> {
        let (height, block) = match self {
            Self::Absent => return Ok(None),
            Self::Missing(height) => (height, None),
            Self::Live(row) => {
                return decode_compact_block_artifact(&row.compact)
                    .map(Some)
                    .map_err(|err| {
                        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
                    });
            }
            Self::Settled(height, desc) => {
                let mut blocks = read_settled_compact_blocks_section(
                    SegmentReadTarget {
                        cache: &shared.index_cache,
                        blob_store: shared.blob_store.as_ref(),
                        network: shared.network,
                        desc: &desc,
                    },
                    BlockHeightRange::inclusive(height, height),
                )
                .await?;
                (height, blocks.pop())
            }
        };
        if block.is_none() && require_resolved_artifact {
            return Err(PostgresStoreError::ArtifactUnavailable {
                family: ArtifactFamily::CompactBlock,
                height,
            });
        }
        Ok(block)
    }

    async fn into_encoded(
        self,
        shared: &PostgresCanonicalShared,
        selection: CompactBlockSpliceSelection,
        require_resolved_artifact: bool,
    ) -> Result<Option<EncodedBlock>, PostgresStoreError> {
        match self {
            Self::Missing(height) if require_resolved_artifact => {
                Err(PostgresStoreError::ArtifactUnavailable {
                    family: ArtifactFamily::CompactBlock,
                    height,
                })
            }
            Self::Absent | Self::Missing(_) => Ok(None),
            Self::Live(row) => {
                encode_live_unary_compact_block(&row.compact, &row.proto, selection).map(Some)
            }
            Self::Settled(height, desc) => read_settled_encoded_compact_block(
                SegmentReadTarget {
                    cache: &shared.index_cache,
                    blob_store: shared.blob_store.as_ref(),
                    network: shared.network,
                    desc: &desc,
                },
                height,
                selection,
            )
            .await
            .map(Some),
        }
    }
}

/// Whether a `LiveTailCache` hit at `height` requires an explicit SQL
/// `validate_pin()` check.
///
/// Unpinned latest-tip reads of settled/immutable blocks (`height <= settled_tip_height`
/// when the store has a live reorg window above `settled_tip_height`) skip the
/// redundant `SELECT 1`, while explicitly pinned historical snapshots and
/// unsettled live-tail reads preserve strict pin validation.
const fn needs_pin_validation_for_cached_height(
    historical_pin: bool,
    height: BlockHeight,
    settled_tip_height: BlockHeight,
    visible_tip_height: BlockHeight,
) -> bool {
    historical_pin
        || height.value() > settled_tip_height.value()
        || settled_tip_height.value() == visible_tip_height.value()
}

const LIVE_TAIL_CACHE_BYTES: usize = 8 * 1024 * 1024;
static NEXT_TAIL_CACHE_STORE_ID: AtomicU64 = AtomicU64::new(0);
static LIVE_TAIL_CACHE: LazyLock<Mutex<LiveTailCache>> =
    LazyLock::new(|| Mutex::new(LiveTailCache::new(LIVE_TAIL_CACHE_BYTES)));

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct TailCacheKey {
    store_id: u64,
    height: BlockHeight,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TailSnapshotScope {
    epoch_id: ChainEpochId,
    settled_tip_height: BlockHeight,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TailLineage {
    epoch_id: ChainEpochId,
    visible_tip: BlockId,
    settled_tip_height: BlockHeight,
    last_reorg_epoch: ChainEpochId,
}

struct CachedTailBlock {
    compact: Vec<u8>,
    proto: Vec<u8>,
    header: Vec<u8>,
}

const LIVE_TAIL_ENTRY_OVERHEAD_BYTES: usize = 256;

impl CachedTailBlock {
    fn charge(&self) -> usize {
        LIVE_TAIL_ENTRY_OVERHEAD_BYTES
            + self.compact.capacity()
            + self.proto.capacity()
            + self.header.capacity()
    }
}

struct LiveTailCache {
    budget: usize,
    used: usize,
    entries: LruCache<TailCacheKey, Arc<CachedTailBlock>>,
    lineages: HashMap<u64, TailLineage>,
}

impl LiveTailCache {
    fn new(budget: usize) -> Self {
        let max_entries = NonZeroUsize::new((budget / LIVE_TAIL_ENTRY_OVERHEAD_BYTES).max(1))
            .unwrap_or(NonZeroUsize::MIN);
        Self {
            budget,
            used: 0,
            entries: LruCache::new(max_entries),
            lineages: HashMap::new(),
        }
    }

    fn follow_epoch(&mut self, store_id: u64, epoch: &ChainEpoch, reorg_occurred: bool) {
        let visible_tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
        let keep_through = if reorg_occurred {
            epoch.settled_tip_height
        } else {
            visible_tip.height
        };
        self.follow(
            store_id,
            TailLineage {
                epoch_id: epoch.id,
                visible_tip,
                settled_tip_height: epoch.settled_tip_height,
                last_reorg_epoch: ChainEpochId::new(0),
            },
            reorg_occurred,
            keep_through,
        );
    }

    /// Reconciles cached entries for `store_id` against a new tip lineage,
    /// matching `RocksDB`'s `LiveTailShieldedCache::follow`: append-only tip
    /// advances keep all retained blocks, while a reorg invalidates only
    /// unsettled heights above `keep_through`.
    fn follow(
        &mut self,
        store_id: u64,
        mut lineage: TailLineage,
        reorg_occurred: bool,
        keep_through: BlockHeight,
    ) {
        let prev_reorg_epoch = self
            .lineages
            .get(&store_id)
            .map_or(ChainEpochId::new(0), |prev| prev.last_reorg_epoch);
        lineage.last_reorg_epoch = if reorg_occurred {
            lineage.epoch_id
        } else {
            prev_reorg_epoch
        };
        let ceiling = keep_through.min(lineage.visible_tip.height);
        if reorg_occurred {
            let stale_keys: Vec<TailCacheKey> = self
                .entries
                .iter()
                .filter_map(|(&key, _)| {
                    (key.store_id == store_id && key.height > ceiling).then_some(key)
                })
                .collect();
            for key in stale_keys {
                if let Some(removed) = self.entries.pop(&key) {
                    self.used -= removed.charge();
                }
            }
        }
        let _ = self.lineages.insert(store_id, lineage);
    }

    fn is_unsettled_lineage_valid(&self, store_id: u64, snapshot_epoch: ChainEpochId) -> bool {
        self.lineages
            .get(&store_id)
            .is_none_or(|lineage| lineage.last_reorg_epoch <= snapshot_epoch)
    }

    fn get(
        &mut self,
        store_id: u64,
        height: BlockHeight,
        scope: TailSnapshotScope,
    ) -> Option<Arc<CachedTailBlock>> {
        if height > scope.settled_tip_height
            && !self.is_unsettled_lineage_valid(store_id, scope.epoch_id)
        {
            return None;
        }
        let key = TailCacheKey { store_id, height };
        self.entries.get(&key).map(Arc::clone)
    }

    fn insert(
        &mut self,
        store_id: u64,
        height: BlockHeight,
        block: Arc<CachedTailBlock>,
        scope: TailSnapshotScope,
    ) {
        if height > scope.settled_tip_height
            && !self.is_unsettled_lineage_valid(store_id, scope.epoch_id)
        {
            return;
        }
        let charge = block.charge();
        let key = TailCacheKey { store_id, height };
        if charge > self.budget || self.entries.contains(&key) {
            return;
        }
        while self.used > self.budget - charge {
            let Some((_, evicted)) = self.entries.pop_lru() else {
                return;
            };
            self.used -= evicted.charge();
        }
        self.used += charge;
        let _ = self.entries.put(key, block);
    }
}

fn encode_live_unary_compact_block(
    cb_bytes: &[u8],
    proto_bytes: &[u8],
    selection: CompactBlockSpliceSelection,
) -> Result<EncodedBlock, PostgresStoreError> {
    let cb = decode_compact_block_artifact(cb_bytes).map_err(|err| {
        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
    })?;
    for tx in cb.transactions() {
        if let Some(fee) = tx.data.fee_zat
            && u32::try_from(fee).is_err()
        {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::CompactBlock,
                "compact transaction fee exceeds u32",
            ));
        }
    }
    let transparent = zinder_segments::supplement::transparent_supplement_from_compact(&cb);
    if transparent.is_empty() && !selection.nullifiers_only {
        encode_live_compact_block(
            &cb,
            proto_bytes,
            zinder_segments::ShieldedProjectionSelection::DEFAULT_SHIELDED,
            CompactBlockSpliceSelection::DEFAULT_SHIELDED,
            false,
        )
    } else {
        zinder_segments::splice_compact_block_wire(proto_bytes, &transparent, selection).map_err(
            |err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()),
        )
    }
}

struct StoreAdmission {
    generation: Arc<str>,
    wal_lsn: String,
    /// Reorg window the reader opened with. The writer can raise it in place
    /// without a new epoch, and a raised store needs a new reader.
    reorg_window_blocks: u32,
}

struct AdmittedStoreState {
    admission: Option<Arc<StoreAdmission>>,
    sealed_tip: i64,
    oldest_retained_event_sequence: u64,
    catalog: Arc<SettledSegmentCatalog>,
    ready: bool,
    raw_blob_retention: RawBlobRetention,
    light_client_proofs: bool,
    reorg_window_blocks: u32,
    history_bounds: CanonicalHistoryBounds,
    history_predecessor: CommitmentTreeCheckpoint,
    history_predecessor_digest: [u8; 32],
    cursor_auth_key: [u8; 32],
    fence_status: PostgresWriterFenceStatus,
    verification: ObservedVerification,
    reorg_halt: ObservedReorgHalt,
    tip_regression: ObservedTipRegression,
    /// The header admission decided in the same snapshot.
    header_admission: AdmittedSchema,
    /// Whether the previously observed visible tip remains an ancestor of this
    /// snapshot's visible tip (`true` on open or append-only advance; `false`
    /// when a reorg replaced or rolled back the previous tip).
    lineage_preserved: bool,
}

#[derive(Clone)]
enum CatalogRead {
    Skip,
    Open,
    Refresh(
        Arc<SettledSegmentCatalog>,
        Arc<StoreAdmission>,
        Option<BlockId>,
    ),
}

/// One stored subtree-root row and its completing header's hash, if present.
struct StoredSubtreeRoot<'a> {
    subtree_index: i32,
    root_hash: &'a [u8],
    completing_height: i64,
    completing_block_hash: Option<&'a [u8]>,
}

/// The subtree roots one read must return.
///
/// The page covers indices `start..end`, ending at the last root the pinned
/// tip completed. Indices below `coverage_start` completed at or before the
/// history predecessor, so the store holds no row for them.
#[derive(Clone, Copy, Debug)]
struct SubtreeRootPage {
    protocol: ShieldedProtocol,
    start: u32,
    end: u32,
    coverage_start: u32,
}

impl SubtreeRootPage {
    fn new(range: SubtreeRootRange, coverage_start: u32, completed_count: u32) -> Self {
        let start = range.start_index.value();
        let end = start
            .saturating_add(range.max_entries.get())
            .min(completed_count)
            .max(start);
        Self {
            protocol: range.protocol,
            start,
            end,
            coverage_start,
        }
    }

    /// Returns the SQL index bounds, or `None` for an empty page.
    fn sql_bounds(self) -> Result<Option<(i32, i32)>, PostgresStoreError> {
        if self.start == self.end {
            return Ok(None);
        }
        Ok(Some((
            u32_to_i32(self.start, "start_index")?,
            u32_to_i32(self.end, "end_index")?,
        )))
    }

    /// Requires one row for each index of the page, in ascending order.
    fn decode<'a>(
        self,
        rows: impl IntoIterator<Item = StoredSubtreeRoot<'a>>,
    ) -> Result<Vec<SubtreeRootArtifact>, PostgresStoreError> {
        let protocol = self.protocol;
        let mut out = Vec::new();
        let mut expected = self.start;
        for row in rows {
            if expected == self.end {
                break;
            }
            let index = u32::try_from(row.subtree_index).map_err(|_| {
                PostgresStoreError::corrupt(ArtifactFamily::SubtreeRoot, "negative subtree_index")
            })?;
            if index != expected {
                return Err(self.missing_root(expected));
            }
            let completing_height = BlockHeight::new(i64_to_u32(
                row.completing_height,
                ArtifactFamily::SubtreeRoot,
                "completing_height",
            )?);
            let Some(completing_hash) = row.completing_block_hash else {
                return Err(self.missing_header(index, completing_height));
            };
            out.push(SubtreeRootArtifact {
                protocol,
                subtree_index: SubtreeRootIndex::new(index),
                root_hash: SubtreeRootHash::from_bytes(slice_to_array32(
                    row.root_hash,
                    ArtifactFamily::SubtreeRoot,
                    "root_hash",
                )?),
                completing_block_height: completing_height,
                completing_block_hash: BlockHash::from_bytes(slice_to_array32(
                    completing_hash,
                    ArtifactFamily::SubtreeRoot,
                    "completing_block_hash",
                )?),
            });
            expected = expected.saturating_add(1);
        }
        if expected < self.end {
            return Err(self.missing_root(expected));
        }
        Ok(out)
    }

    fn missing_root(self, subtree_index: u32) -> PostgresStoreError {
        self.unavailable_or(subtree_index, || {
            format!(
                "advertised {:?} subtree root {subtree_index} is absent",
                self.protocol
            )
        })
    }

    fn missing_header(self, subtree_index: u32, height: BlockHeight) -> PostgresStoreError {
        self.unavailable_or(subtree_index, || {
            format!(
                "header at height {} completing advertised {:?} subtree root {subtree_index} is absent",
                height.value(),
                self.protocol
            )
        })
    }

    fn unavailable_or(
        self,
        subtree_index: u32,
        publication_reason: impl FnOnce() -> String,
    ) -> PostgresStoreError {
        if subtree_index < self.coverage_start {
            PostgresStoreError::SubtreeRootUnavailable {
                protocol: self.protocol,
                subtree_index,
            }
        } else {
            PostgresStoreError::publication(publication_reason())
        }
    }
}

fn admission_metadata_sql(schema: &str) -> String {
    format!(
        "SELECT canonical_identity, network, raw_blob_retention, reorg_window_blocks, \
            history_first_height, history_predecessor_height, history_predecessor_hash, \
            history_predecessor_digest, cursor_auth_key, activation_schedule_json, ready, \
            visible_epoch_id, visible_tip_height, visible_tip_hash, \
            visible_tip_commitment_sizes, visible_event_sequence, \
            settled_tip_height, settled_tip_hash, oldest_retained_event_sequence, \
            epoch_created_at_ms, \
            GREATEST(0.0, EXTRACT(EPOCH FROM (clock_timestamp() - updated_at)) * 1000.0)::FLOAT8, \
            sequence_digest_version, sequence_block_count, sequence_digest, \
            history_predecessor_timestamp, history_predecessor_seed, \
            (SELECT COALESCE(MAX(end_height), -1) FROM {schema}.settled_segment_catalog) \
                AS sealed_tip, light_client_proofs, \
            CASE WHEN pg_catalog.pg_is_in_recovery() THEN pg_catalog.pg_last_wal_replay_lsn() \
                 ELSE pg_catalog.pg_current_wal_insert_lsn() END::text AS admission_lsn, \
            pg_catalog.pg_is_in_recovery() AS on_standby, \
            (pg_catalog.pg_is_in_recovery() AND COALESCE(\
                pg_catalog.pg_last_wal_replay_lsn() < $1::text::pg_lsn, TRUE)) \
                AS standby_behind_admission, \
            visible_sequence_digest_version, visible_sequence_block_count, \
            visible_sequence_digest \
     FROM {schema}.store_metadata WHERE id = 1"
    )
}

enum RefreshAdmissionOutcome {
    Proceed,
    ConfirmStandbyReplacement,
}

async fn read_admission_metadata(
    txn: &Transaction<'_>,
    schema: &str,
    admission_lsn: Option<&str>,
) -> Result<Row, PostgresStoreError> {
    txn.query_typed_opt(
        &admission_metadata_sql(schema),
        &[(&admission_lsn, Type::TEXT)],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("reading store_metadata admission row", &err))?
    .ok_or_else(|| PostgresStoreError::StoreNotReady {
        schema: schema.to_owned(),
    })
}

async fn read_admission_rows_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    catalog_read: &CatalogRead,
) -> Result<
    (
        Row,
        (Option<String>, Option<u64>, bool, i64),
        Option<PostgresWriterUpgradePark>,
        ObservedVerification,
        ObservedReorgHalt,
        RawWriterFreshness,
    ),
    PostgresStoreError,
> {
    let admission_lsn = match catalog_read {
        CatalogRead::Refresh(_, admission, _) => Some(admission.wal_lsn.as_str()),
        CatalogRead::Skip | CatalogRead::Open => None,
    };
    let (row, fence, upgrade_park, verification, reorg_halt, raw_freshness) = tokio::try_join!(
        read_admission_metadata(txn, schema, admission_lsn),
        read_writer_fence_row(txn, schema),
        read_writer_upgrade_park_row(txn, schema),
        crate::tree_state_verification::read_observed_verification(txn, schema),
        read_observed_reorg_halt(txn, schema),
        read_raw_writer_freshness(txn, schema),
    )?;
    Ok((
        row,
        fence,
        upgrade_park,
        verification,
        reorg_halt,
        raw_freshness,
    ))
}

/// Checks a refresh's admission row against the reader's admission.
///
/// `confirmed` holds for a snapshot the backend proved includes the
/// reader's opening position, so a mismatch it shows is latched even on a
/// standby.
fn check_refresh_admission_row(
    row: &Row,
    schema: &str,
    (catalog_read, confirmed): (&CatalogRead, bool),
    admission_pool: &PostgresClientPool,
) -> Result<RefreshAdmissionOutcome, PostgresStoreError> {
    if let CatalogRead::Refresh(_, admission, _) = catalog_read {
        if !row.get::<_, bool>("ready") {
            return Err(PostgresStoreError::StoreNotReady {
                schema: schema.to_owned(),
            });
        }
        if let Some(error) = admission.mismatch(row)? {
            if !confirmed && row.get::<_, bool>("standby_behind_admission") {
                return Err(PostgresStoreError::StoreNotReady {
                    schema: schema.to_owned(),
                });
            }
            if !confirmed && row.get::<_, bool>("on_standby") {
                return Ok(RefreshAdmissionOutcome::ConfirmStandbyReplacement);
            }
            admission_pool.latch_admission_refusal(&error);
            return Err(error);
        }
    }
    Ok(RefreshAdmissionOutcome::Proceed)
}

async fn load_admitted_state_at_epoch(
    pool: &PostgresClientPool,
    schema: &str,
    expected_network: Network,
    catalog_read: CatalogRead,
    (target_epoch, header): (Option<ChainEpochId>, ReaderAdmission),
) -> Result<AdmittedStoreState, PostgresStoreError> {
    let standby_admission = match &catalog_read {
        CatalogRead::Refresh(_, admission, _) => Some(Arc::clone(admission)),
        CatalogRead::Skip | CatalogRead::Open => None,
    };
    let read = |confirmed: bool| {
        let replayed_through = standby_admission
            .as_deref()
            .filter(|_| confirmed)
            .map(|admission| admission.wal_lsn.as_str());
        pool.with_read_transaction_at(
            "reading postgres canonical admission state",
            replayed_through,
            admitted_state_body(
                (pool, schema, expected_network),
                catalog_read.clone(),
                (target_epoch, header),
                confirmed,
            ),
        )
    };
    let state = read(false).await;
    // A refresh confirms every refusal, and any replacement a standby shows,
    // in a snapshot that includes the opening position before it latches it.
    let confirms = standby_admission.is_some()
        && match &state {
            Ok(state) => state.is_none(),
            Err(error) => needs_confirmed_snapshot(error),
        };
    let state = if confirms { read(true).await } else { state };
    state?.ok_or_else(|| PostgresStoreError::StoreNotReady {
        schema: schema.to_owned(),
    })
}

/// The transaction that reads a reader's admitted state, or `None` when a
/// standby must confirm a replacement in a fresh snapshot.
///
/// `confirmed` marks a snapshot the backend proved includes the reader's
/// opening position.
fn admitted_state_body(
    (pool, schema, expected_network): (&PostgresClientPool, &str, Network),
    catalog_read: CatalogRead,
    (target_epoch, header): (Option<ChainEpochId>, ReaderAdmission),
    confirmed: bool,
) -> impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Option<AdmittedStoreState>>
+ Clone
+ Send
+ 'static {
    let schema_owned = schema.to_owned();
    let expected_net_name = zinder_core::wire::encode_zinder_native_chain_name(expected_network);
    let admission_pool = pool.clone();
    txn_body(move |txn| {
        let catalog_read = catalog_read.clone();
        Box::pin(async move {
            let admitted = admit_header_in_txn(&txn, &schema_owned, expected_network, header);
            let admitted = admitted.await?;
            let (row, fence, upgrade_park, verification, reorg_halt, raw_freshness) =
                read_admission_rows_in_txn(&txn, &schema_owned, &catalog_read).await?;
            if matches!(
                check_refresh_admission_row(
                    &row,
                    &schema_owned,
                    (&catalog_read, confirmed),
                    &admission_pool,
                )?,
                RefreshAdmissionOutcome::ConfirmStandbyReplacement
            ) {
                return Ok((txn, None));
            }
            let mut decoded =
                decode_admitted_metadata_row(&row, expected_network, expected_net_name)?;
            let tip_regression = decode_observed_tip_regression(
                raw_freshness,
                decoded.epoch.id.value(),
                decoded.epoch.visible_tip_height,
            )?;
            if let Some(target_epoch_id) = target_epoch {
                if !decoded.ready || target_epoch_id > decoded.epoch.id {
                    return Err(PostgresStoreError::StoreNotReady {
                        schema: schema_owned,
                    });
                }
                let (epoch, event_sequence, sequence_digest) = load_target_epoch_in_txn(
                    &txn,
                    &schema_owned,
                    &row,
                    expected_network,
                    (
                        target_epoch_id,
                        decoded.history_bounds.first_available_height(),
                    ),
                )
                .await?;
                decoded.epoch = epoch;
                decoded.visible_event_sequence = event_sequence;
                decoded.sequence_digest = sequence_digest;
            }
            let sealed_tip = row.get("sealed_tip");
            let mut state = build_admitted_store_state(
                decoded,
                fence,
                (upgrade_park, verification, reorg_halt, tip_regression),
                (sealed_tip, admitted),
            );
            if target_epoch.is_none()
                && state.ready
                && let CatalogRead::Refresh(_, _, Some(prev_tip)) = &catalog_read
            {
                let new_tip = BlockId::new(
                    state.fence_status.epoch.visible_tip_height,
                    state.fence_status.epoch.visible_tip_hash,
                );
                state.lineage_preserved =
                    check_lineage_preserved_in_txn(&txn, &schema_owned, *prev_tip, new_tip).await?;
            }
            load_ready_catalog(
                &txn,
                &schema_owned,
                &row,
                (catalog_read, target_epoch.is_some()),
                &mut state,
            )
            .await?;
            Ok((txn, Some(state)))
        })
    })
}

async fn check_lineage_preserved_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    prev_tip: BlockId,
    new_tip: BlockId,
) -> Result<bool, PostgresStoreError> {
    if prev_tip == new_tip {
        return Ok(true);
    }
    if new_tip.height <= prev_tip.height {
        return Ok(false);
    }
    let height = i64::from(prev_tip.height.value());
    let sql = format!("SELECT block_hash FROM {schema}.block_header WHERE height = $1");
    let Some(row) = txn
        .query_typed_opt(&sql, &[(&height, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("checking live-tail lineage continuity", &err))?
    else {
        return Ok(false);
    };
    let stored_hash: &[u8] = row.get(0);
    Ok(stored_hash == prev_tip.hash.as_bytes().as_slice())
}

async fn load_ready_catalog(
    txn: &Transaction<'_>,
    schema: &str,
    row: &Row,
    (catalog_read, historical): (CatalogRead, bool),
    state: &mut AdmittedStoreState,
) -> Result<(), PostgresStoreError> {
    let sealed_tip = state.sealed_tip;
    if state.ready && !matches!(catalog_read, CatalogRead::Skip) {
        let epoch_id = state.fence_status.epoch.id.value();
        state.catalog = if let CatalogRead::Refresh(catalog, _, _) = catalog_read {
            if historical {
                // Historical epoch snapshots read the current sealed-segment
                // catalog: sealed segments are immutable, and live-tail rows
                // below sealed_tip may have been pruned since E_w committed.
                Arc::new(SettledSegmentCatalog {
                    epoch_id,
                    sealed_tip,
                    cache_id: catalog.cache_id,
                    descriptors: read_catalog_rows(txn, schema, -1, sealed_tip).await?.into(),
                })
            } else {
                refresh_segment_catalog(txn, schema, catalog, epoch_id, sealed_tip).await?
            }
        } else {
            state.admission = Some(Arc::new(StoreAdmission {
                reorg_window_blocks: state.reorg_window_blocks,
                generation: Arc::from(ready_store_generation(row)?),
                wal_lsn: row
                    .get::<_, Option<String>>("admission_lsn")
                    .ok_or_else(|| PostgresStoreError::StoreNotReady {
                        schema: schema.to_owned(),
                    })?,
            }));
            Arc::new(SettledSegmentCatalog {
                epoch_id,
                sealed_tip,
                descriptors: read_catalog_rows(txn, schema, -1, sealed_tip).await?.into(),
                ..SettledSegmentCatalog::default()
            })
        };
    }
    Ok(())
}

pub(crate) fn ready_store_generation(row: &Row) -> Result<&str, PostgresStoreError> {
    row.get::<_, Option<&str>>("canonical_identity")
        .ok_or_else(|| {
            PostgresStoreError::corrupt(
                ArtifactFamily::BlockHeader,
                "ready store has no construction identity",
            )
        })
}

impl StoreAdmission {
    // A standby must confirm either mismatch against a fresh snapshot after
    // replay reaches the opening LSN. A raise need not change the generation.
    fn mismatch(&self, row: &Row) -> Result<Option<PostgresStoreError>, PostgresStoreError> {
        if ready_store_generation(row)? != self.generation.as_ref() {
            return Ok(Some(PostgresStoreError::admission(
                "canonical store generation changed while the reader was open",
            )));
        }
        let stored = row.get::<_, i32>("reorg_window_blocks");
        Ok((i64::from(stored) != i64::from(self.reorg_window_blocks)).then(|| {
            PostgresStoreError::admission(format!(
                "store reorg_window_blocks changed from {} to {stored} while the reader was open",
                self.reorg_window_blocks
            ))
        }))
    }
}

async fn refresh_segment_catalog(
    txn: &Transaction<'_>,
    schema: &str,
    catalog: Arc<SettledSegmentCatalog>,
    epoch_id: u64,
    sealed_tip: i64,
) -> Result<Arc<SettledSegmentCatalog>, PostgresStoreError> {
    let epoch_advancing = epoch_id >= catalog.epoch_id;
    if epoch_advancing && sealed_tip == catalog.sealed_tip {
        return if epoch_id == catalog.epoch_id {
            Ok(catalog)
        } else {
            Ok(Arc::new(SettledSegmentCatalog {
                epoch_id,
                ..(*catalog).clone()
            }))
        };
    }

    let mut refresh = SettledSegmentCatalog {
        epoch_id,
        sealed_tip,
        ..SettledSegmentCatalog::default()
    };
    if epoch_advancing && sealed_tip > catalog.sealed_tip {
        let appended = read_catalog_rows(txn, schema, catalog.sealed_tip, sealed_tip).await?;
        if let Some(first) = appended.first()
            && catalog.descriptors.last().is_none_or(|last| {
                last.end_height.value().checked_add(1) == Some(first.start_height.value())
            })
        {
            let mut descriptors = catalog.descriptors.to_vec();
            descriptors.extend(appended);
            refresh.descriptors = descriptors.into();
            refresh.cache_id = catalog.cache_id;
            return Ok(Arc::new(refresh));
        }
    }
    refresh.descriptors = read_catalog_rows(txn, schema, -1, sealed_tip).await?.into();
    Ok(Arc::new(refresh))
}

async fn read_catalog_rows(
    txn: &Transaction<'_>,
    schema: &str,
    after: i64,
    through: i64,
) -> Result<Vec<SettledSegmentDescriptor>, PostgresStoreError> {
    let sql = format!(
        "SELECT {SEGMENT_DESCRIPTOR_COLUMNS} FROM {schema}.settled_segment_catalog
         WHERE end_height > $1 AND end_height <= $2 ORDER BY start_height"
    );
    let rows = txn
        .query_typed(&sql, &[(&after, Type::INT8), (&through, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("refreshing settled segment catalog", &err))?;
    rows.iter().map(parse_segment_descriptor_row).collect()
}

struct DecodedAdmittedMetadata {
    ready: bool,
    raw_blob_retention: RawBlobRetention,
    light_client_proofs: bool,
    reorg_window_blocks: u32,
    history_bounds: CanonicalHistoryBounds,
    history_predecessor: CommitmentTreeCheckpoint,
    history_predecessor_digest: [u8; 32],
    cursor_auth_key: [u8; 32],
    metadata_updated_age_ms: u64,
    activation_schedule: Option<CanonicalActivationSchedule>,
    visible_event_sequence: u64,
    oldest_retained_event_sequence: u64,
    sequence_digest: CanonicalBlockFactsSequenceDigest,
    epoch: ChainEpoch,
}

fn decode_history_predecessor_row(
    row: &tokio_postgres::Row,
) -> Result<(CanonicalHistoryBounds, CommitmentTreeCheckpoint, [u8; 32]), PostgresStoreError> {
    let pred_h = BlockHeight::new(i64_to_u32(
        row.get(5),
        ArtifactFamily::BlockHeader,
        "history_predecessor_height",
    )?);
    let pred_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(6),
        ArtifactFamily::BlockHeader,
        "history_predecessor_hash",
    )?);
    let pred_time = i64_to_u32(
        row.get(24),
        ArtifactFamily::TreeState,
        "history_predecessor_timestamp",
    )?;
    let pred_frontiers = decode_frontiers_bytes(row.get(25), ArtifactFamily::TreeState)?;
    let pred_id = BlockId::new(pred_h, pred_hash);
    let history_bounds = if pred_h.value() == 0 {
        CanonicalHistoryBounds::complete()
    } else {
        CanonicalHistoryBounds::checkpointed(pred_id).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, err.to_string())
        })?
    };
    let history_predecessor_digest = slice_to_array32(
        row.get(7),
        ArtifactFamily::BlockHeader,
        "history_predecessor_digest",
    )?;
    Ok((
        history_bounds,
        CommitmentTreeCheckpoint::new(pred_id, pred_time, pred_frontiers),
        history_predecessor_digest,
    ))
}

fn decode_admitted_metadata_row(
    row: &tokio_postgres::Row,
    expected_network: Network,
    expected_net_name: &'static str,
) -> Result<DecodedAdmittedMetadata, PostgresStoreError> {
    let stored_net: String = row.get(1);
    if stored_net != expected_net_name {
        return Err(PostgresStoreError::admission(format!(
            "store network '{stored_net}' != expected '{expected_net_name}'"
        )));
    }
    let raw_ret_str: String = row.get(2);
    let raw_blob_retention = decode_raw_blob_retention(&raw_ret_str)?;
    let reorg_window_blocks = i64_to_u32(
        i64::from(row.get::<_, i32>(3)),
        ArtifactFamily::BlockHeader,
        "reorg_window_blocks",
    )?;
    let (history_bounds, history_predecessor, history_predecessor_digest) =
        decode_history_predecessor_row(row)?;
    let light_client_proofs: bool = row.get("light_client_proofs");
    if light_client_proofs && history_bounds.preceding_checkpoint().is_some() {
        return Err(PostgresStoreError::admission(
            "store_metadata keeps light-client proofs for a history that starts after a checkpoint",
        ));
    }
    let cursor_auth_key =
        slice_to_array32(row.get(8), ArtifactFamily::BlockHeader, "cursor_auth_key")?;
    let schedule_json: Option<String> = row.get(9);
    let activation_schedule =
        parse_activation_schedule(schedule_json.as_deref(), expected_network)?;
    let ready: bool = row.get(10);
    let epoch = decode_admitted_epoch(row, expected_network)?;
    let visible_event_sequence = i64_to_u64(
        row.get(15),
        ArtifactFamily::BlockHeader,
        "visible_event_sequence",
    )?;
    let oldest_retained_event_sequence = i64_to_u64(
        row.get(18),
        ArtifactFamily::BlockHeader,
        "oldest_retained_event_sequence",
    )?;
    let updated_age_f64: f64 = row.get(20);
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "GREATEST(0.0, ...) bounds metadata_updated_age_ms non-negative"
    )]
    let metadata_updated_age_ms = updated_age_f64.round() as u64;
    let sequence_digest = decode_admitted_sequence_digests(
        row,
        history_bounds.first_available_height(),
        epoch.visible_tip_height,
        ready,
    )?;
    Ok(DecodedAdmittedMetadata {
        ready,
        raw_blob_retention,
        light_client_proofs,
        reorg_window_blocks,
        history_bounds,
        history_predecessor,
        history_predecessor_digest,
        cursor_auth_key,
        metadata_updated_age_ms,
        activation_schedule,
        visible_event_sequence,
        oldest_retained_event_sequence,
        sequence_digest,
        epoch,
    })
}

fn decode_admitted_sequence_digests(
    row: &tokio_postgres::Row,
    first_available: BlockHeight,
    visible_tip_height: BlockHeight,
    ready: bool,
) -> Result<CanonicalBlockFactsSequenceDigest, PostgresStoreError> {
    let sealed_sequence_digest = decode_sequence_digest_cols(row, 21, 22, 23)?;
    let sequence_digest = decode_sequence_digest_parts(
        row.get("visible_sequence_digest_version"),
        row.get("visible_sequence_block_count"),
        row.get("visible_sequence_digest"),
    )?;
    if ready {
        let sealed_tip_raw: i64 = row.get("sealed_tip");
        validate_admitted_sequence_digest_counts(
            first_available,
            visible_tip_height,
            sequence_digest.block_count(),
            sealed_tip_raw,
            sealed_sequence_digest.block_count(),
        )?;
    }
    Ok(sequence_digest)
}

fn decode_admitted_epoch(
    row: &tokio_postgres::Row,
    expected_network: Network,
) -> Result<ChainEpoch, PostgresStoreError> {
    let visible_epoch_id = ChainEpochId::new(i64_to_u64(
        row.get(11),
        ArtifactFamily::BlockHeader,
        "visible_epoch_id",
    )?);
    let visible_tip_height = BlockHeight::new(i64_to_u32(
        row.get(12),
        ArtifactFamily::BlockHeader,
        "visible_tip_height",
    )?);
    let visible_tip_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(13),
        ArtifactFamily::BlockHeader,
        "visible_tip_hash",
    )?);
    let tip_metadata = decode_chain_tip_metadata_bytes(row.get(14), ArtifactFamily::BlockHeader)?;
    let settled_tip_height = BlockHeight::new(i64_to_u32(
        row.get(16),
        ArtifactFamily::BlockHeader,
        "settled_tip_height",
    )?);
    let settled_tip_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(17),
        ArtifactFamily::BlockHeader,
        "settled_tip_hash",
    )?);
    let epoch_created_at_ms = i64_to_u64(
        row.get(19),
        ArtifactFamily::BlockHeader,
        "epoch_created_at_ms",
    )?;
    Ok(ChainEpoch {
        id: visible_epoch_id,
        network: expected_network,
        visible_tip_height,
        visible_tip_hash,
        settled_tip_height,
        settled_tip_hash,
        artifact_schema_version: ArtifactSchemaVersion::new(1),
        tip_metadata,
        created_at: UnixTimestampMillis::new(epoch_created_at_ms),
    })
}

#[derive(Clone, Copy)]
struct StoredChainEpochRow<'a> {
    epoch_id: i64,
    visible_tip_height: i64,
    visible_tip_hash: &'a [u8],
    settled_tip_height: i64,
    settled_tip_hash: &'a [u8],
    event_sequence: i64,
    created_at_ms: i64,
    visible_tip_frontiers: &'a [u8],
    sequence_digest_version: i32,
    sequence_block_count: i64,
    sequence_digest: &'a [u8],
    visible_sequence_digest_version: i32,
    visible_sequence_block_count: i64,
    visible_sequence_digest: &'a [u8],
}

fn decode_historical_chain_epoch_row(
    expected_network: Network,
    expected_epoch_id: ChainEpochId,
    first_available: BlockHeight,
    stored: StoredChainEpochRow<'_>,
) -> Result<(ChainEpoch, u64, CanonicalBlockFactsSequenceDigest), PostgresStoreError> {
    let parsed_id = i64_to_u64(stored.epoch_id, ArtifactFamily::BlockHeader, "epoch_id")?;
    if parsed_id != expected_epoch_id.value() {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            format!(
                "chain_epoch row epoch_id {parsed_id} != requested {}",
                expected_epoch_id.value()
            ),
        ));
    }
    let visible_tip_height = BlockHeight::new(i64_to_u32(
        stored.visible_tip_height,
        ArtifactFamily::BlockHeader,
        "visible_tip_height",
    )?);
    let visible_tip_hash = BlockHash::from_bytes(slice_to_array32(
        stored.visible_tip_hash,
        ArtifactFamily::BlockHeader,
        "visible_tip_hash",
    )?);
    let settled_tip_height = BlockHeight::new(i64_to_u32(
        stored.settled_tip_height,
        ArtifactFamily::BlockHeader,
        "settled_tip_height",
    )?);
    let settled_tip_hash = BlockHash::from_bytes(slice_to_array32(
        stored.settled_tip_hash,
        ArtifactFamily::BlockHeader,
        "settled_tip_hash",
    )?);
    let event_sequence = i64_to_u64(
        stored.event_sequence,
        ArtifactFamily::BlockHeader,
        "event_sequence",
    )?;
    let created_ms = i64_to_u64(
        stored.created_at_ms,
        ArtifactFamily::BlockHeader,
        "created_at_ms",
    )?;
    let frontiers =
        decode_frontiers_bytes(stored.visible_tip_frontiers, ArtifactFamily::TreeState)?;
    let sealed_sequence_digest = decode_sequence_digest_parts(
        stored.sequence_digest_version,
        stored.sequence_block_count,
        stored.sequence_digest,
    )?;
    let sequence_digest = decode_sequence_digest_parts(
        stored.visible_sequence_digest_version,
        stored.visible_sequence_block_count,
        stored.visible_sequence_digest,
    )?;
    let expected_visible = expected_block_count_through(
        first_available,
        visible_tip_height,
        "visible_sequence_block_count",
    )?;
    validate_historical_epoch_digest_counts(
        first_available,
        settled_tip_height,
        expected_visible,
        sequence_digest.block_count(),
        sealed_sequence_digest.block_count(),
    )?;
    let epoch = ChainEpoch {
        id: ChainEpochId::new(parsed_id),
        network: expected_network,
        visible_tip_height,
        visible_tip_hash,
        settled_tip_height,
        settled_tip_hash,
        artifact_schema_version: ArtifactSchemaVersion::new(1),
        tip_metadata: frontiers.tip_metadata(),
        created_at: UnixTimestampMillis::new(created_ms),
    };
    Ok((epoch, event_sequence, sequence_digest))
}

fn validate_historical_epoch_digest_counts(
    first_available: BlockHeight,
    settled_tip_height: BlockHeight,
    expected_visible: u64,
    visible_block_count: u64,
    sealed_block_count: u64,
) -> Result<(), PostgresStoreError> {
    if visible_block_count != expected_visible {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            format!(
                "chain_epoch visible_sequence_block_count {visible_block_count} != expected {expected_visible}"
            ),
        ));
    }
    if sealed_block_count > visible_block_count {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            format!(
                "chain_epoch sealed sequence_block_count {sealed_block_count} exceeds visible_sequence_block_count {visible_block_count}"
            ),
        ));
    }
    let settled_span =
        expected_block_count_through(first_available, settled_tip_height, "settled_tip_height")?;
    if sealed_block_count > settled_span {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            format!(
                "chain_epoch sealed sequence_block_count {sealed_block_count} exceeds settled span {settled_span}"
            ),
        ));
    }
    Ok(())
}

async fn load_target_epoch_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    row: &Row,
    expected_network: Network,
    (target_epoch, first_available): (ChainEpochId, BlockHeight),
) -> Result<(ChainEpoch, u64, CanonicalBlockFactsSequenceDigest), PostgresStoreError> {
    let eid = u64_to_i64(target_epoch.value(), "epoch_id")?;
    let sql = format!(
        "SELECT epoch_id, visible_tip_height, visible_tip_hash,
                settled_tip_height, settled_tip_hash, event_sequence,
                created_at_ms, visible_tip_frontiers,
                sequence_digest_version, sequence_block_count, sequence_digest,
                visible_sequence_digest_version, visible_sequence_block_count,
                visible_sequence_digest
         FROM {schema}.chain_epoch WHERE epoch_id = $1"
    );
    let Some(epoch_row) = txn
        .query_typed_opt(&sql, &[(&eid, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("reading historical chain_epoch", &err))?
    else {
        return Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: target_epoch.value(),
            reason: PostgresSnapshotInvalidation::MissingEpoch,
        });
    };
    let stored = StoredChainEpochRow {
        epoch_id: epoch_row.get(0),
        visible_tip_height: epoch_row.get(1),
        visible_tip_hash: epoch_row.get(2),
        settled_tip_height: epoch_row.get(3),
        settled_tip_hash: epoch_row.get(4),
        event_sequence: epoch_row.get(5),
        created_at_ms: epoch_row.get(6),
        visible_tip_frontiers: epoch_row.get(7),
        sequence_digest_version: epoch_row.get(8),
        sequence_block_count: epoch_row.get(9),
        sequence_digest: epoch_row.get(10),
        visible_sequence_digest_version: epoch_row.get(11),
        visible_sequence_block_count: epoch_row.get(12),
        visible_sequence_digest: epoch_row.get(13),
    };
    let (epoch, event_sequence, sequence_digest) =
        decode_historical_chain_epoch_row(expected_network, target_epoch, first_available, stored)?;
    let oldest_retained_event_sequence = i64_to_u64(
        row.get("oldest_retained_event_sequence"),
        ArtifactFamily::BlockHeader,
        "oldest_retained_event_sequence",
    )?;
    if oldest_retained_event_sequence > event_sequence.saturating_add(1) {
        return Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: target_epoch.value(),
            reason: PostgresSnapshotInvalidation::EventsPruned {
                epoch_event_sequence: event_sequence,
                oldest_retained_event_sequence,
            },
        });
    }
    let generation: Arc<str> = Arc::from(ready_store_generation(row)?);
    let pin = SnapshotPin {
        epoch_id: epoch.id.value(),
        tip: BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
        generation,
    };
    verify_pinned_branch_in_txn(txn, schema, &pin).await?;
    Ok((epoch, event_sequence, sequence_digest))
}

fn decode_sequence_digest_cols(
    row: &tokio_postgres::Row,
    ver_col: usize,
    cnt_col: usize,
    bytes_col: usize,
) -> Result<CanonicalBlockFactsSequenceDigest, PostgresStoreError> {
    decode_sequence_digest_parts(row.get(ver_col), row.get(cnt_col), row.get(bytes_col))
}

async fn read_writer_fence_row(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(Option<String>, Option<u64>, bool, i64), PostgresStoreError> {
    let fence_sql = format!(
        "SELECT owner_id, lease_term, (lease_expires_at > clock_timestamp()), \
                (EXTRACT(EPOCH FROM (lease_expires_at - clock_timestamp())) * 1000.0)::FLOAT8 \
         FROM {schema}.canonical_writer_fence WHERE id = 1"
    );
    let Some(frow) = txn
        .query_typed_opt(&fence_sql, &[])
        .await
        .map_err(|err| PostgresStoreError::sql("reading canonical_writer_fence", &err))?
    else {
        return Ok((None, None, false, 0));
    };
    let term = i64_to_u64(frow.get(1), ArtifactFamily::BlockHeader, "lease_term")?;
    let active: bool = frow.get(2);
    let rem_f64: f64 = frow.get(3);
    #[allow(
        clippy::cast_possible_truncation,
        reason = "remaining ms clamped to i64 range"
    )]
    let rem_ms = rem_f64.round() as i64;
    Ok((Some(frow.get(0)), Some(term), active, rem_ms))
}

fn build_admitted_store_state(
    meta: DecodedAdmittedMetadata,
    fence_tuple: (Option<String>, Option<u64>, bool, i64),
    (upgrade_not_decodable, verification, reorg_halt, tip_regression): (
        Option<PostgresWriterUpgradePark>,
        ObservedVerification,
        ObservedReorgHalt,
        ObservedTipRegression,
    ),
    (sealed_tip, header_admission): (i64, AdmittedSchema),
) -> AdmittedStoreState {
    let (owner_id, lease_term, lease_active, lease_expires_in_ms) = fence_tuple;
    let fence = CanonicalEventFence::new(
        CANONICAL_SCHEMA_FORMAT_VERSION_U16,
        meta.epoch.id,
        meta.visible_event_sequence,
        BlockId::new(meta.epoch.visible_tip_height, meta.epoch.visible_tip_hash),
        meta.sequence_digest,
    )
    .with_replay_contract(crate::schema::CANONICAL_SCHEMA_REPLAY_CONTRACT);
    AdmittedStoreState {
        admission: None,
        sealed_tip,
        oldest_retained_event_sequence: meta.oldest_retained_event_sequence,
        catalog: Arc::default(),
        ready: meta.ready,
        raw_blob_retention: meta.raw_blob_retention,
        light_client_proofs: meta.light_client_proofs,
        reorg_window_blocks: meta.reorg_window_blocks,
        history_bounds: meta.history_bounds,
        history_predecessor: meta.history_predecessor,
        history_predecessor_digest: meta.history_predecessor_digest,
        cursor_auth_key: meta.cursor_auth_key,
        fence_status: PostgresWriterFenceStatus {
            epoch: meta.epoch,
            fence,
            owner_id,
            lease_term,
            lease_active,
            lease_expires_in_ms,
            metadata_updated_age_ms: meta.metadata_updated_age_ms,
            activation_schedule: meta.activation_schedule,
            upgrade_not_decodable,
            canonical_store_damaged: verification.damage,
            reorg_window_exceeded: reorg_halt.halt,
            upstream_tip_regressed: tip_regression.regression,
        },
        verification,
        reorg_halt,
        tip_regression,
        header_admission,
        lineage_preserved: true,
    }
}

/// Reads the writer's upgrade park row, whatever lease term recorded it.
///
/// The canonical schema requires this table. A missing table returns a SQL
/// error so a reader cannot mistake it for an absent hold.
pub(crate) async fn read_writer_upgrade_park(
    pool: &PostgresClientPool,
    schema: &str,
) -> Result<Option<PostgresWriterUpgradePark>, PostgresStoreError> {
    let schema = schema.to_owned();
    pool.with_read_transaction("reading postgres writer upgrade park", move |txn| {
        Box::pin(async move {
            let park = read_writer_upgrade_park_row(&txn, &schema).await?;
            Ok((txn, park))
        })
    })
    .await
}

async fn read_writer_upgrade_park_row(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<Option<PostgresWriterUpgradePark>, PostgresStoreError> {
    let sql = format!(
        "SELECT undecodable_height, consensus_branch_id, transaction_version, tip_unconfirmed
         FROM {schema}.canonical_writer_park WHERE id = 1"
    );
    let Some(row) = txn
        .query_typed_opt(&sql, &[])
        .await
        .map_err(|err| PostgresStoreError::sql("reading canonical_writer_park", &err))?
    else {
        return Ok(None);
    };
    let family = ArtifactFamily::BlockHeader;
    Ok(Some(PostgresWriterUpgradePark {
        height: BlockHeight::new(i64_to_u32(row.get(0), family, "undecodable_height")?),
        consensus_branch_id: ConsensusBranchId::new(i64_to_u32(
            row.get(1),
            family,
            "consensus_branch_id",
        )?),
        transaction_version: row
            .get::<_, Option<i64>>(2)
            .map(|version| i64_to_u32(version, family, "transaction_version"))
            .transpose()?,
        tip_unconfirmed: row.get(3),
    }))
}

fn parse_activation_schedule(
    raw: Option<&str>,
    network: Network,
) -> Result<Option<CanonicalActivationSchedule>, PostgresStoreError> {
    let Some(json_str) = raw else {
        return Ok(None);
    };
    let journal: PersistedActivationJournal = serde_json::from_str(json_str)
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, err.to_string()))?;
    journal.to_schedule(network)
}

#[derive(Clone)]
struct SnapshotPin {
    epoch_id: u64,
    tip: BlockId,
    generation: Arc<str>,
}

fn snapshot_pin_sql(schema: &str) -> String {
    format!(
        "SELECT (SELECT block_hash FROM {schema}.block_header WHERE height = $1)
                    AS observed_tip_hash,
                metadata.canonical_identity AS observed_store_generation,
                metadata.visible_epoch_id AS observed_epoch_id,
                visible_tip_height AS published_tip_height
         FROM (SELECT 1::smallint AS id) expected
         LEFT JOIN {schema}.store_metadata metadata ON metadata.id = expected.id AND metadata.ready"
    )
}

async fn verify_pinned_branch_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    pin: &SnapshotPin,
) -> Result<(), PostgresStoreError> {
    let tip_height = i64::from(pin.tip.height.value());
    let row = txn
        .query_typed_one(&snapshot_pin_sql(schema), &[(&tip_height, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("verifying pinned canonical snapshot", &err))?;
    verify_observed_pin(Some(&row), pin, schema)
}

fn verify_observed_pin(
    row: Option<&Row>,
    pin: &SnapshotPin,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let observed_generation =
        row.and_then(|row| row.get::<_, Option<&str>>("observed_store_generation"));
    if observed_generation != Some(pin.generation.as_ref()) {
        return Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: pin.epoch_id,
            reason: PostgresSnapshotInvalidation::StoreGenerationChanged,
        });
    }
    // A reorg can return to the same block hash under a newer epoch.
    // A lagging replica can neither confirm that epoch nor prove it displaced.
    let observed_epoch = row
        .and_then(|row| row.get::<_, Option<i64>>("observed_epoch_id"))
        .map(|epoch| i64_to_u64(epoch, ArtifactFamily::BlockHeader, "visible_epoch_id"))
        .transpose()?;
    if observed_epoch.is_some_and(|epoch| epoch < pin.epoch_id) {
        return Err(PostgresStoreError::StoreNotReady {
            schema: schema.to_owned(),
        });
    }
    let Some(observed) = row.and_then(|row| row.get("observed_tip_hash")) else {
        let pinned_height = pin.tip.height;
        let published_height =
            row.and_then(|row| row.get::<_, Option<i64>>("published_tip_height"));
        let reason = match published_height {
            Some(height) if height < i64::from(pinned_height.value()) => {
                PostgresSnapshotInvalidation::TipLowered {
                    pinned_height,
                    published_height: BlockHeight::new(i64_to_u32(
                        height,
                        ArtifactFamily::BlockHeader,
                        "published_tip_height",
                    )?),
                }
            }
            _ => PostgresSnapshotInvalidation::MissingTip { pinned_height },
        };
        return Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: pin.epoch_id,
            reason,
        });
    };
    let observed_hash = BlockHash::from_bytes(slice_to_array32(
        observed,
        ArtifactFamily::BlockHeader,
        "block_hash",
    )?);
    if observed_hash != pin.tip.hash {
        return Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: pin.epoch_id,
            reason: PostgresSnapshotInvalidation::TipReplaced {
                pinned_height: pin.tip.height,
            },
        });
    }
    Ok(())
}

type PlannedCompactRead = (
    Option<BlockHeight>,
    CompactReadPlan,
    Option<BlockHeaderArtifact>,
);

type CompactReadPlan = (
    BlockHeight,
    Vec<SettledSegmentDescriptor>,
    Vec<LiveTailCompactRow>,
);

const SEGMENT_DESCRIPTOR_COLUMNS: &str =
    "start_height, end_height, end_hash, modules_mask,
     shielded_content_sha256, shielded_file_sha256, shielded_index_sha256, shielded_byte_len,
     supplement_content_sha256, supplement_file_sha256, supplement_index_sha256, supplement_byte_len";

pub(super) const RAW_BLOCK_SEGMENT_DESCRIPTOR_COLUMNS: &str = "start_height, end_height, end_hash,
     raw_block_content_sha256, raw_block_file_sha256, raw_block_index_sha256, raw_block_byte_len";

fn compact_read_plan_sql(schema: &str, bounds: &str, target: CompactReadTarget) -> String {
    let replay_only = matches!(target, CompactReadTarget::Replay(_));
    let (compact, replay_header) = if replay_only {
        (
            "''::BYTEA",
            format!(
                "(SELECT header_bytes FROM {schema}.block_header WHERE height = $4 AND height <= $1)"
            ),
        )
    } else {
        ("live.compact_block_bytes", "NULL::BYTEA".to_owned())
    };
    let (live_page, live_rows) = compact_live_rows_sql(schema, target);
    let overlap = live_overlap_sql(schema, target);
    format!(
            "WITH block_headers AS NOT MATERIALIZED (SELECT height, block_hash FROM {schema}.block_header),
                  bounds AS ({bounds}),
                  newest_segment AS (
                      SELECT start_height, end_height FROM {schema}.settled_segment_catalog
                      ORDER BY end_height DESC LIMIT 1
                  ),{live_page}
                  catalog AS MATERIALIZED (
                      SELECT COALESCE((
                          SELECT CASE WHEN bounds.lo <= end_height AND bounds.hi >= start_height
                              AND ({overlap})
                              THEN start_height - 1 ELSE end_height END
                          FROM newest_segment
                      ), 0)::INT8 AS settled_read_end
                      FROM (SELECT 1) anchor LEFT JOIN bounds ON true
                  ),
                  tagged AS (
                      SELECT {SEGMENT_DESCRIPTOR_COLUMNS}, 1 AS tag,
                             NULL::INT8 AS live_height, NULL::BYTEA AS compact,
                             NULL::BYTEA AS proto, NULL::BYTEA AS header
                      FROM {schema}.settled_segment_catalog, bounds, catalog
                      WHERE end_height >= lo AND start_height <= LEAST(hi, catalog.settled_read_end)
                          AND lo <= catalog.settled_read_end AND lo >= $3
                      UNION ALL
                      SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                             NULL, NULL, NULL, NULL,
                             2, live.height, {compact}, {live_rows}
                  )
             SELECT tagged.*, catalog.settled_read_end, bounds.lo, {replay_header} AS replay_header
             FROM catalog LEFT JOIN bounds ON true LEFT JOIN tagged ON true"
        )
}

// A bounded walk proves coverage when it fills the page or reaches the far
// edge of the overlap. If it hits a gap first, use the immutable segment.
// An ascending walk starting below the overlap defers that choice until
// the reader has consumed the older segments and knows the remaining budget.
fn live_overlap_sql(schema: &str, target: CompactReadTarget) -> String {
    if let Some(page) = target.bounded_page() {
        return match page.order {
            HeightOrder::Ascending => {
                "bounds.lo < start_height OR EXISTS (
                    SELECT FROM live_page WHERE used >= $5 OR height = LEAST(end_height, bounds.hi)
                )"
            }
            HeightOrder::Descending => {
                "EXISTS (
                    SELECT FROM live_page WHERE used >= $5 OR height = GREATEST(start_height, bounds.lo)
                )"
            }
        }
        .to_owned();
    }
    format!(
        "(SELECT COUNT(*) FROM {schema}.live_tail_block
          WHERE height BETWEEN GREATEST(start_height, bounds.lo) AND LEAST(end_height, bounds.hi))
            = LEAST(end_height, bounds.hi) - GREATEST(start_height, bounds.lo) + 1"
    )
}

fn compact_live_rows_sql(schema: &str, target: CompactReadTarget) -> (String, String) {
    if let Some(page) = target.bounded_page() {
        return (
            live_page_sql(schema, page),
            "live.compact_block_proto, NULL::BYTEA FROM live_page live CROSS JOIN catalog
             WHERE live.height > catalog.settled_read_end"
                .to_owned(),
        );
    }
    let replay_only = matches!(target, CompactReadTarget::Replay(_));
    let proto = if matches!(target, CompactReadTarget::Range(page) if !page.include_proto) {
        "''::BYTEA"
    } else {
        "live.compact_block_proto"
    };
    (
        String::new(),
        format!(
            "{proto}, header.header_bytes
                      FROM bounds CROSS JOIN catalog
                      JOIN {schema}.live_tail_block live ON live.height > catalog.settled_read_end
                      LEFT JOIN {schema}.block_header header
                          ON NOT {replay_only} AND lo = hi AND header.height = live.height
                      WHERE live.height BETWEEN lo AND hi AND live.height BETWEEN $3 AND $1"
        ),
    )
}

/// Walks consecutive live keys from the requested end until the page fills.
///
/// The lateral limit keeps each step a single key lookup. A join can scan
/// earlier heights again on every step or scan the tail to recover payloads.
/// Only an empty page can keep an oversized first block. Return the height
/// of a block that does not fit, without transferring either payload.
/// A missing key ends the walk at the gap, which the page checks on exhaustion.
fn live_page_sql(schema: &str, page: CompactRangePage) -> String {
    let (first, step) = match page.order {
        HeightOrder::Ascending => ("$3", "+ 1"),
        HeightOrder::Descending => ("$4", "- 1"),
    };
    let proto = if page.include_proto {
        "compact_block_proto"
    } else {
        "''::BYTEA"
    };
    format!(
        "
                  live_page AS MATERIALIZED (
                      WITH RECURSIVE page(height, used, compact_block_bytes, compact_block_proto) AS (
                          SELECT height, octet_length(compact_block_bytes)::INT8,
                                 compact_block_bytes, {proto}
                          FROM {schema}.live_tail_block
                          WHERE height = {first}
                            AND height >= COALESCE((SELECT start_height FROM newest_segment), 1)
                            AND height <= $1
                          UNION ALL
                          SELECT live.height, page.used + octet_length(live.compact_block_bytes),
                                 live.compact_block_bytes, live.compact_block_proto
                          FROM page CROSS JOIN LATERAL (
                              SELECT height, compact_block_bytes, {proto} AS compact_block_proto
                              FROM {schema}.live_tail_block
                              WHERE height = page.height {step} AND height BETWEEN $3 AND $4
                                AND height >= COALESCE((SELECT start_height FROM newest_segment), 1)
                                AND height <= $1
                              LIMIT 1
                          ) live
                          WHERE page.used < $5
                      )
                      SELECT height, used,
                             CASE WHEN used <= $5 OR ($6 AND height = {first})
                                  THEN compact_block_bytes END AS compact_block_bytes,
                             CASE WHEN used <= $5 OR ($6 AND height = {first})
                                  THEN compact_block_proto ELSE ''::BYTEA END AS compact_block_proto
                      FROM page
                  ),"
    )
}

fn parse_compact_read_plan(rows: &[Row]) -> Result<PlannedCompactRead, PostgresStoreError> {
    let family = ArtifactFamily::CompactBlock;
    let settled_read_end = BlockHeight::new(i64_to_u32(
        rows[0].get("settled_read_end"),
        family,
        "settled_read_end",
    )?);
    let start = rows[0]
        .get::<_, Option<i64>>("lo")
        .map(|height| i64_to_u32(height, family, "height").map(BlockHeight::new))
        .transpose()?;
    let mut descriptors = Vec::new();
    let mut live_rows = Vec::new();
    for row in rows {
        match row.get::<_, Option<i32>>("tag") {
            Some(1) => descriptors.push(parse_segment_descriptor_row(row)?),
            Some(2) => live_rows.push(LiveTailCompactRow {
                height: BlockHeight::new(i64_to_u32(row.get("live_height"), family, "height")?),
                compact: row.get("compact"),
                proto: row.get("proto"),
                header: row.get("header"),
            }),
            None => (),
            Some(_) => {
                return Err(PostgresStoreError::corrupt(
                    family,
                    "invalid compact read plan tag",
                ));
            }
        }
    }
    descriptors.sort_unstable_by_key(|desc| desc.start_height);
    live_rows.sort_unstable_by_key(|row| row.height);
    let replay_header = rows[0]
        .get::<_, Option<&[u8]>>("replay_header")
        .map(decode_block_header_bytes)
        .transpose()?;
    Ok((
        start,
        (settled_read_end, descriptors, live_rows),
        replay_header,
    ))
}

async fn read_sealed_tip_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<BlockHeight, PostgresStoreError> {
    let sql =
        format!("SELECT COALESCE(MAX(end_height), 0)::INT8 FROM {schema}.settled_segment_catalog");
    let row = txn
        .query_typed_one(&sql, &[])
        .await
        .map_err(|err| PostgresStoreError::sql("reading sealed_tip_height", &err))?;
    Ok(BlockHeight::new(i64_to_u32(
        row.get(0),
        ArtifactFamily::CompactBlock,
        "sealed_tip_height",
    )?))
}

/// Loads the descriptors of the settled segments that hold any of
/// `heights`, in height order, without reading the segments between them.
async fn load_segment_descriptors_holding(
    txn: &Transaction<'_>,
    schema: &str,
    heights: &[i64],
) -> Result<Vec<SettledSegmentDescriptor>, PostgresStoreError> {
    let sql = format!(
        "SELECT DISTINCT ON (segment.start_height) segment.* \
         FROM unnest($1::int8[]) AS requested(height) \
         CROSS JOIN LATERAL ( \
             SELECT {SEGMENT_DESCRIPTOR_COLUMNS} \
             FROM {schema}.settled_segment_catalog \
             WHERE start_height <= requested.height \
             ORDER BY start_height DESC LIMIT 1 \
         ) AS segment \
         WHERE segment.end_height >= requested.height \
         ORDER BY segment.start_height"
    );
    let rows = txn
        .query_typed(&sql, &[(&heights, Type::INT8_ARRAY)])
        .await
        .map_err(|err| PostgresStoreError::sql("querying settled_segment_catalog", &err))?;
    rows.iter().map(parse_segment_descriptor_row).collect()
}

async fn load_raw_block_segment_descriptors(
    txn: &Transaction<'_>,
    schema: &str,
    range: BlockHeightRange,
) -> Result<Vec<RawBlockSegmentDescriptor>, PostgresStoreError> {
    let start_i64 = i64::from(range.start.value());
    let end_i64 = i64::from(range.end.value());
    let sql = format!(
        "SELECT {RAW_BLOCK_SEGMENT_DESCRIPTOR_COLUMNS}
         FROM {schema}.settled_raw_block_segment_catalog \
         WHERE end_height >= $1 AND start_height <= $2 \
         ORDER BY start_height ASC"
    );
    let rows = txn
        .query_typed(&sql, &[(&start_i64, Type::INT8), (&end_i64, Type::INT8)])
        .await
        .map_err(|err| {
            PostgresStoreError::sql("querying settled_raw_block_segment_catalog", &err)
        })?;

    let mut descriptors = Vec::with_capacity(rows.len());
    for row in rows {
        descriptors.push(parse_raw_block_segment_descriptor_row(&row)?);
    }
    Ok(descriptors)
}

pub(super) fn parse_raw_block_segment_descriptor_row(
    row: &tokio_postgres::Row,
) -> Result<RawBlockSegmentDescriptor, PostgresStoreError> {
    let fam = ArtifactFamily::BlockBlob;
    let start_height = BlockHeight::new(i64_to_u32(row.get(0), fam, "start_height")?);
    let end_height = BlockHeight::new(i64_to_u32(row.get(1), fam, "end_height")?);
    let end_hash = BlockHash::from_bytes(slice_to_array32(row.get(2), fam, "end_hash")?);
    let raw_block_content_key = SegmentBlobKey::from_sha256(slice_to_array32(
        row.get(3),
        fam,
        "raw_block_content_sha256",
    )?);
    let raw_block_file_sha256 = slice_to_array32(row.get(4), fam, "raw_block_file_sha256")?;
    let raw_block_index_sha256 = slice_to_array32(row.get(5), fam, "raw_block_index_sha256")?;
    let raw_block_byte_len = i64_to_u64(row.get(6), fam, "raw_block_byte_len")?;
    Ok(RawBlockSegmentDescriptor {
        start_height,
        end_height,
        end_hash,
        raw_block_content_key,
        raw_block_file_sha256,
        raw_block_index_sha256,
        raw_block_byte_len,
    })
}

fn parse_segment_descriptor_row(
    row: &tokio_postgres::Row,
) -> Result<SettledSegmentDescriptor, PostgresStoreError> {
    let fam = ArtifactFamily::CompactBlock;
    let start_height = BlockHeight::new(i64_to_u32(row.get(0), fam, "start_height")?);
    let end_height = BlockHeight::new(i64_to_u32(row.get(1), fam, "end_height")?);
    let end_hash = BlockHash::from_bytes(slice_to_array32(row.get(2), fam, "end_hash")?);
    let modules_mask: i32 = row.get(3);
    let shielded_content_key = SegmentBlobKey::from_sha256(slice_to_array32(
        row.get(4),
        fam,
        "shielded_content_sha256",
    )?);
    let shielded_file_sha256 = slice_to_array32(row.get(5), fam, "shielded_file_sha256")?;
    let shielded_index_sha256 = slice_to_array32(row.get(6), fam, "shielded_index_sha256")?;
    let shielded_byte_len = i64_to_u64(row.get(7), fam, "shielded_byte_len")?;

    let supplement_content_key =
        slice_to_opt_array32(row.get(8), fam, "supplement_content_sha256")?
            .map(SegmentBlobKey::from_sha256);
    let supplement_file_sha256 = slice_to_opt_array32(row.get(9), fam, "supplement_file_sha256")?;
    let supplement_index_sha256 =
        slice_to_opt_array32(row.get(10), fam, "supplement_index_sha256")?;
    let supplement_byte_len = row
        .get::<_, Option<i64>>(11)
        .map(|val| i64_to_u64(val, fam, "supplement_byte_len"))
        .transpose()?;

    Ok(SettledSegmentDescriptor {
        start_height,
        end_height,
        end_hash,
        modules_mask,
        shielded_content_key,
        shielded_file_sha256,
        shielded_index_sha256,
        shielded_byte_len,
        supplement_content_key,
        supplement_file_sha256,
        supplement_index_sha256,
        supplement_byte_len,
    })
}

struct LiveTailCompactRow {
    height: BlockHeight,
    /// Absent only for the first row that exceeds a range page's budget.
    compact: Option<Vec<u8>>,
    proto: Vec<u8>,
    header: Option<Vec<u8>>,
}

type BlockBlobSources = (
    Vec<RawBlockSegmentDescriptor>,
    HashMap<BlockHeight, BlockHeaderArtifact>,
    HashMap<BlockHeight, Vec<u8>>,
);

/// What a batch replay reads, planned in one transaction.
struct ReplayFactsSources {
    descriptors: Vec<SettledSegmentDescriptor>,
    /// Canonical replay bytes of the requested heights the live tail holds.
    live: HashMap<BlockHeight, Vec<u8>>,
    /// The sorted heights read from settled segments, which the headers
    /// cover with the sections between them.
    settled: Vec<BlockHeight>,
    headers: HashMap<BlockHeight, BlockHeaderArtifact>,
}

/// Returns the sorted `retained` heights at or below `sealed_tip` that `live`
/// does not hold, which a batch replay reads from settled segments.
fn settled_replay_heights(
    retained: &[BlockHeight],
    live: &HashMap<BlockHeight, Vec<u8>>,
    sealed_tip: BlockHeight,
) -> Vec<BlockHeight> {
    let mut settled = retained
        .iter()
        .copied()
        .filter(|height| *height <= sealed_tip && !live.contains_key(height))
        .collect::<Vec<_>>();
    settled.sort_unstable();
    settled.dedup();
    settled
}

struct EncodedStreamPlan<'a> {
    range: BlockHeightRange,
    settled_read_end: BlockHeight,
    descriptors: &'a [SettledSegmentDescriptor],
    live_rows: &'a [LiveTailCompactRow],
    cancel: Option<&'a AtomicBool>,
}

async fn load_headers_map_for_range(
    txn: &Transaction<'_>,
    schema: &str,
    range: BlockHeightRange,
) -> Result<HashMap<BlockHeight, BlockHeaderArtifact>, PostgresStoreError> {
    let heights: Vec<i64> = range.into_iter().map(|h| i64::from(h.value())).collect();
    load_headers_map_for_heights(txn, schema, &heights).await
}

/// Returns `settled_heights` and every height a settled section read
/// decodes between them.
fn collect_replay_header_heights(
    descriptors: &[SettledSegmentDescriptor],
    settled_heights: &[BlockHeight],
    settled_tip: BlockHeight,
) -> Vec<i64> {
    let mut requested = settled_heights.to_vec();
    requested.sort_unstable();
    requested.dedup();
    let mut expanded = requested.clone();
    for desc in descriptors {
        let seg_end = desc.end_height.min(settled_tip);
        let covered = requested
            .iter()
            .copied()
            .filter(|&h| h >= desc.start_height && h <= seg_end)
            .collect::<Vec<_>>();
        for section in replay_sections(&covered) {
            expanded.extend(section);
        }
    }
    expanded.sort_unstable();
    expanded.dedup();
    expanded.into_iter().map(|h| i64::from(h.value())).collect()
}

/// Splits sorted `heights` in one segment into the sections a settled read
/// decodes.
///
/// A section spans less than a supplement chunk, so heights that share
/// decoded chunks share a section, and a sparse read decodes at most a
/// chunk's length of blocks per section, however its gaps chain.
fn replay_sections(heights: &[BlockHeight]) -> Vec<BlockHeightRange> {
    let span = u32::from(zinder_segments::SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS);
    let mut sections: Vec<BlockHeightRange> = Vec::new();
    for &height in heights {
        match sections.last_mut() {
            Some(section) if height.value().saturating_sub(section.start.value()) < span => {
                section.end = height;
            }
            Some(_) | None => sections.push(BlockHeightRange::inclusive(height, height)),
        }
    }
    sections
}

async fn load_headers_map_for_heights(
    txn: &Transaction<'_>,
    schema: &str,
    heights_i64: &[i64],
) -> Result<HashMap<BlockHeight, BlockHeaderArtifact>, PostgresStoreError> {
    if heights_i64.is_empty() {
        return Ok(HashMap::new());
    }
    let hdr_sql =
        format!("SELECT height, header_bytes FROM {schema}.block_header WHERE height = ANY($1)");
    let hdr_rows = txn
        .query_typed(&hdr_sql, &[(&heights_i64, Type::INT8_ARRAY)])
        .await
        .map_err(|err| PostgresStoreError::sql("loading headers from block_header", &err))?;
    let mut hdrs = HashMap::with_capacity(hdr_rows.len());
    for row in hdr_rows {
        let h = BlockHeight::new(i64_to_u32(
            row.get(0),
            ArtifactFamily::BlockHeader,
            "height",
        )?);
        let raw: &[u8] = row.get(1);
        let header = decode_block_header_bytes(raw)?;
        if header.height != h {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::BlockHeader,
                format!("header height does not match row {}", h.value()),
            ));
        }
        let _ = hdrs.insert(h, header);
    }
    Ok(hdrs)
}

async fn append_decoded_blocks(
    shared: &Arc<PostgresCanonicalShared>,
    request: CompactRangePage,
    (settled_read_end, descriptors, live_rows): CompactReadPlan,
    page: &mut BoundedCompactPage,
) -> Result<bool, PostgresStoreError> {
    let CompactRangePage { range, order, .. } = request;
    page.continuity.settled_read_end = settled_read_end;
    if order == HeightOrder::Descending {
        page.admit_rows(live_rows.iter().rev())?;
    }
    let settled = BlockHeightRange::inclusive(range.start, range.end.min(settled_read_end));
    admit_settled_compact_sections(shared, page, (&descriptors, settled), order).await?;
    if order == HeightOrder::Ascending && !page.full {
        page.admit_rows(live_rows.iter())?;
    }
    Ok(!page.full)
}

/// Reads the settled `sections` of a page in `order` until the page closes.
///
/// The writer seals settled history into adjacent segments, so a height of
/// `settled` that the page reaches outside every segment means the catalog
/// lost one, and the page fails rather than skip it.
async fn admit_settled_compact_sections(
    shared: &Arc<PostgresCanonicalShared>,
    page: &mut BoundedCompactPage,
    (descriptors, settled): (&[SettledSegmentDescriptor], BlockHeightRange),
    order: HeightOrder,
) -> Result<(), PostgresStoreError> {
    for (desc, section) in settled_sections(descriptors, settled.start, settled.end, order) {
        // A page whose kept blocks take its whole budget never opens another
        // segment, so an unreadable segment past the page cannot fail it.
        if page.full {
            break;
        }
        page.continuity
            .require_next(leading_height(order, section))?;
        let Some(mut kept) = read_settled_compact_blocks_bounded(
            SegmentReadTarget {
                cache: &shared.index_cache,
                blob_store: shared.blob_store.as_ref(),
                network: shared.network,
                desc,
            },
            section,
            order,
            page.remaining_budget(),
        )
        .await?
        else {
            page.full = true;
            break;
        };
        if order == HeightOrder::Descending {
            kept.blocks.reverse();
        }
        count_range_blocks_loaded(RangeTier::Settled, kept.blocks.len());
        page.admit_settled(kept.range, kept.blocks)?;
        page.used = page.used.saturating_add(kept.encoded_bytes);
        if kept.range != section || page.used >= page.max_bytes {
            page.full = true;
            break;
        }
    }
    Ok(())
}

/// Whether an admitted statement's rows carry a header that still holds.
fn header_is_unchanged(rows: &[Row]) -> bool {
    rows.first()
        .is_some_and(|row| row.get::<_, Option<bool>>("header_unchanged") == Some(true))
}

/// `body`, run only while `admission` holds unchanged, or `None`.
fn while_unchanged<Output: Send + 'static>(
    admission: RetainedAdmission,
    body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output> + Clone + Send + 'static,
) -> impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Option<Output>> + Clone + Send + 'static
{
    txn_body(move |txn| {
        Box::pin(async move {
            if !admission.is_unchanged_in_txn(&txn).await? {
                return Ok((txn, None));
            }
            let (txn, output) = body(txn).await?;
            Ok((txn, Some(output)))
        })
    })
}

/// `body`, run after readmitting `admission` in the same transaction.
fn readmitted<Output: Send + 'static>(
    admission: RetainedAdmission,
    body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output> + Clone + Send + 'static,
) -> impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output> + Clone + Send + 'static {
    txn_body(move |txn| {
        Box::pin(async move {
            admission.readmit_in_txn(&txn).await?;
            body(txn).await
        })
    })
}

/// Decides header admission as the first statements of `txn`, and requires
/// the canonical inventory before any versioned read.
///
/// Inspection's first statement takes the repeatable-read snapshot that every
/// later read of `txn` shares.
async fn admit_header_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    network: Network,
    admission: ReaderAdmission,
) -> Result<AdmittedSchema, PostgresStoreError> {
    let admitted =
        canonical_admission::admit_reader_in_txn(txn, schema, network, admission).await?;
    verify_required_tables_present_in_txn(txn, schema).await?;
    Ok(admitted)
}

/// Refuses a store whose history does not start by `required_from`, or that
/// lacks a complete subtree-root prefix when `complete_prefix` requires one.
///
/// The writer stores only the subtree roots completed after `predecessor`,
/// the block before the store's history, so the prefix is complete when
/// `predecessor` completed no subtree in any pool.
fn require_stored_history(
    (required_from, complete_prefix): (Option<BlockHeight>, bool),
    history_bounds: CanonicalHistoryBounds,
    predecessor: ChainTipMetadata,
) -> Result<(), PostgresStoreError> {
    let available_from = history_bounds.first_available_height();
    if let Some(required_from) = required_from
        && required_from < available_from
    {
        return Err(PostgresStoreError::admission(format!(
            "store lacks required block history coverage (required from height {}, available from height {})",
            required_from.value(),
            available_from.value()
        )));
    }
    if complete_prefix
        && [
            ShieldedProtocol::Sapling,
            ShieldedProtocol::Orchard,
            ShieldedProtocol::Ironwood,
        ]
        .into_iter()
        .any(|protocol| predecessor.completed_subtree_count(protocol) > 0)
    {
        return Err(PostgresStoreError::admission(
            "store lacks the required complete subtree-root prefix",
        ));
    }
    Ok(())
}

/// Clips `[start, settled_end]` to each settled segment, in the order a page
/// walks them.
fn settled_sections(
    descriptors: &[SettledSegmentDescriptor],
    start: BlockHeight,
    settled_end: BlockHeight,
    order: HeightOrder,
) -> Vec<(&SettledSegmentDescriptor, BlockHeightRange)> {
    let mut sections: Vec<_> = descriptors
        .iter()
        .filter_map(|desc| {
            let section_start = start.max(desc.start_height);
            let section_end = settled_end.min(desc.end_height);
            (section_start <= section_end).then(|| {
                (
                    desc,
                    BlockHeightRange::inclusive(section_start, section_end),
                )
            })
        })
        .collect();
    if order == HeightOrder::Descending {
        sections.reverse();
    }
    sections
}

/// The blocks a byte-bounded page keeps, from the end its order names.
///
/// The first block is kept whatever its size; each later block is kept while
/// the page stays within `max_bytes`.
struct BoundedCompactPage {
    continuity: RangeContinuity,
    max_bytes: usize,
    used: usize,
    full: bool,
    kept: Vec<CompactBlock>,
}

impl BoundedCompactPage {
    const fn new(
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
        settled_read_end: BlockHeight,
    ) -> Self {
        Self {
            continuity: RangeContinuity::new(range, order, settled_read_end),
            max_bytes,
            used: 0,
            full: false,
            kept: Vec::new(),
        }
    }

    /// The same stored-byte budget applies on either side of a seal.
    const fn remaining_budget(&self) -> ShieldedRangeByteBudget {
        ShieldedRangeByteBudget {
            max_bytes: self.remaining_bytes(),
            allow_oversized_first: self.kept.is_empty(),
            enforce_wire_fee_limit: false,
        }
    }

    /// The bytes the page can still take.
    const fn remaining_bytes(&self) -> usize {
        self.max_bytes.saturating_sub(self.used)
    }

    fn admit_settled(
        &mut self,
        piece: BlockHeightRange,
        blocks: Vec<CompactBlock>,
    ) -> Result<(), PostgresStoreError> {
        if blocks.len() != piece.into_iter().len() {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::CompactBlock,
                "settled compact block count differs from the requested span",
            ));
        }
        for block in blocks {
            self.keep(block)?;
        }
        Ok(())
    }

    fn admit_rows<'a>(
        &mut self,
        rows: impl Iterator<Item = &'a LiveTailCompactRow>,
    ) -> Result<(), PostgresStoreError> {
        for row in rows {
            let Some(bytes) = &row.compact else {
                self.continuity.require_next(row.height)?;
                self.full = true;
                break;
            };
            if !self.admit_live(row.height, bytes)? {
                break;
            }
        }
        Ok(())
    }

    fn admit_live(
        &mut self,
        height: BlockHeight,
        bytes: &[u8],
    ) -> Result<bool, PostgresStoreError> {
        self.continuity.require_next(height)?;
        let used = self.used.saturating_add(bytes.len());
        if !self.kept.is_empty() && used > self.max_bytes {
            self.full = true;
            return Ok(false);
        }
        let block = decode_compact_block_artifact(bytes).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
        self.keep(block)?;
        self.used = used;
        self.full = used >= self.max_bytes;
        Ok(!self.full)
    }

    fn keep(&mut self, block: CompactBlock) -> Result<(), PostgresStoreError> {
        let link = compact_block_link(&block);
        self.continuity.push(link, link)?;
        self.kept.push(block);
        Ok(())
    }

    /// Returns the kept blocks in ascending height order.
    fn into_ascending(
        mut self,
        order: HeightOrder,
    ) -> Result<Vec<CompactBlock>, PostgresStoreError> {
        if !self.full {
            self.continuity.require_complete()?;
        }
        if order == HeightOrder::Descending {
            self.kept.reverse();
        }
        Ok(self.kept)
    }
}

async fn wait_for_range_cancellation(cancel: Option<&AtomicBool>) {
    let Some(cancel) = cancel else {
        return std::future::pending().await;
    };
    // The caller's atomic flag has no wakeup. Poll while object reads are pending.
    while !cancel.load(Ordering::Relaxed) {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

async fn stream_encoded_ascending(
    shared: &Arc<PostgresCanonicalShared>,
    plan: &EncodedStreamPlan<'_>,
    acc: &mut EncodedRangeAccumulator,
) -> Result<bool, PostgresStoreError> {
    if !Box::pin(stream_settled_sections(
        shared,
        plan,
        plan.descriptors.iter(),
        acc,
    ))
    .await?
    {
        return Ok(false);
    }
    for row in plan.live_rows {
        if plan.cancel.is_some_and(|f| f.load(Ordering::Relaxed)) {
            return Err(PostgresStoreError::Cancelled);
        }
        if !acc
            .push_live_tail_row_async(row.height, row.compact.as_deref(), &row.proto)
            .await?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn stream_encoded_descending(
    shared: &Arc<PostgresCanonicalShared>,
    plan: &EncodedStreamPlan<'_>,
    acc: &mut EncodedRangeAccumulator,
) -> Result<bool, PostgresStoreError> {
    for row in plan.live_rows.iter().rev() {
        if plan.cancel.is_some_and(|f| f.load(Ordering::Relaxed)) {
            return Err(PostgresStoreError::Cancelled);
        }
        if !acc
            .push_live_tail_row_async(row.height, row.compact.as_deref(), &row.proto)
            .await?
        {
            return Ok(false);
        }
    }
    Box::pin(stream_settled_sections(
        shared,
        plan,
        plan.descriptors.iter().rev(),
        acc,
    ))
    .await
}

fn settled_section_targets<'a, 's>(
    shared: &'s Arc<PostgresCanonicalShared>,
    range: BlockHeightRange,
    settled_read_end: BlockHeight,
    descriptors: impl Iterator<Item = &'a SettledSegmentDescriptor> + 's,
) -> impl Iterator<Item = (SegmentReadTarget<'s>, BlockHeightRange)> + 's
where
    'a: 's,
{
    let settled_end = range.end.min(settled_read_end);
    descriptors.filter_map(move |desc| {
        let start = range.start.max(desc.start_height);
        let end = settled_end.min(desc.end_height);
        (start <= end).then(|| {
            (
                SegmentReadTarget {
                    cache: &shared.index_cache,
                    blob_store: shared.blob_store.as_ref(),
                    network: shared.network,
                    desc,
                },
                BlockHeightRange::inclusive(start, end),
            )
        })
    })
}

async fn stream_settled_sections<'a>(
    shared: &Arc<PostgresCanonicalShared>,
    plan: &EncodedStreamPlan<'a>,
    descriptors: impl Iterator<Item = &'a SettledSegmentDescriptor>,
    acc: &mut EncodedRangeAccumulator,
) -> Result<bool, PostgresStoreError> {
    let request = acc.request;
    let mut sections =
        settled_section_targets(shared, plan.range, plan.settled_read_end, descriptors);
    let check_cancel = || {
        if plan.cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(PostgresStoreError::Cancelled);
        }
        Ok(())
    };
    check_cancel()?;
    let Some((target, range)) = sections.next() else {
        return Ok(true);
    };
    if !acc.reaches(range)? {
        return Ok(false);
    }
    let splice = CompactBlockSpliceSelection::range(
        request.include_transparent,
        request.include_pq_transparent,
    );
    let Some(mut section) =
        PlannedEncodedSection::load(target, range, request, acc.segment_budget(), splice).await?
    else {
        return Ok(false);
    };
    let mut prefetched = None;
    loop {
        check_cancel()?;
        let next = sections.next();
        let budget =
            next.and_then(|(_, range)| section.following_budget(acc.remaining_bytes(), range));
        let kept_blocks = section.kept_blocks();
        let append = async {
            let fetched = match prefetched.take() {
                Some(fetched) => fetched,
                None => section.fetch().await?,
            };
            check_cancel()?;
            let complete = section.append(fetched, acc).await?;
            check_cancel()?;
            Ok(complete)
        };
        let prefetch = async {
            let next_section = async {
                let (Some((target, range)), Some(budget)) = (next, budget) else {
                    return Ok(None);
                };
                let Some(planned) =
                    PlannedEncodedSection::load(target, range, request, budget, splice).await?
                else {
                    return Ok(None);
                };
                let fetched = planned.fetch().await?;
                Ok::<_, PostgresStoreError>(Some((planned, fetched)))
            };
            // Defer a speculative failure until its section is needed.
            Ok::<_, PostgresStoreError>(next_section.await)
        };
        let (complete, following) = tokio::try_join!(append, prefetch)?;
        count_range_blocks_loaded(RangeTier::Settled, kept_blocks);
        let (true, Some((_, next_range))) = (complete, next) else {
            return Ok(complete);
        };
        if !acc.reaches(next_range)? {
            return Ok(false);
        }
        let Some((planned, fetched)) = following? else {
            return Ok(false);
        };
        section = planned;
        prefetched = Some(fetched);
    }
}

async fn read_settled_facts_into_map(
    shared: &Arc<PostgresCanonicalShared>,
    descriptors: &[SettledSegmentDescriptor],
    headers_map: &HashMap<BlockHeight, BlockHeaderArtifact>,
    needed_heights: &[BlockHeight],
    out_map: &mut HashMap<BlockHeight, CanonicalBlockFacts>,
) -> Result<(), PostgresStoreError> {
    for desc in descriptors {
        let covered: Vec<BlockHeight> = needed_heights
            .iter()
            .copied()
            .filter(|&h| h >= desc.start_height && h <= desc.end_height)
            .collect();
        for sec in replay_sections(&covered) {
            let mut sec_headers = Vec::with_capacity(sec.into_iter().len());
            for h in sec {
                let hdr = headers_map.get(&h).cloned().ok_or(
                    PostgresStoreError::ArtifactUnavailable {
                        family: ArtifactFamily::BlockHeader,
                        height: h,
                    },
                )?;
                sec_headers.push(hdr);
            }
            let decoded = read_settled_replay_facts_section(
                SegmentReadTarget {
                    cache: &shared.index_cache,
                    blob_store: shared.blob_store.as_ref(),
                    network: shared.network,
                    desc,
                },
                sec,
                sec_headers,
            )
            .await?;
            for fact in decoded {
                let height = fact.block_header.height;
                if covered.binary_search(&height).is_ok() {
                    let _ = out_map.insert(height, fact);
                }
            }
        }
    }
    Ok(())
}

struct ResolvedTxRow {
    location: TransactionLocation,
    block_header: Option<BlockHeaderArtifact>,
    raw_offset: i64,
    raw_len: i64,
}

fn parse_tx_location_row(
    row: &tokio_postgres::Row,
) -> Result<TransactionLocation, PostgresStoreError> {
    let txid = TransactionId::from_bytes(slice_to_array32(
        row.get(0),
        ArtifactFamily::TransactionLocation,
        "transaction_id",
    )?);
    let h = BlockHeight::new(i64_to_u32(
        row.get(1),
        ArtifactFamily::TransactionLocation,
        "block_height",
    )?);
    let block_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(2),
        ArtifactFamily::TransactionLocation,
        "block_hash",
    )?);
    let tx_index_raw: i32 = row.get(3);
    let tx_index = u32::try_from(tx_index_raw).map_err(|_| {
        PostgresStoreError::corrupt(ArtifactFamily::TransactionLocation, "negative tx_index")
    })?;
    let _is_coinbase: bool = row.get(4);
    let digest_opt = slice_to_opt_array32(
        row.get(5),
        ArtifactFamily::TransactionLocation,
        "serialized_digest",
    )?;
    Ok(TransactionLocation {
        transaction_id: txid,
        block_height: h,
        block_hash,
        tx_index_in_block: tx_index,
        serialized_bytes_sha256: digest_opt,
    })
}

#[derive(Default)]
struct MinedTransactionRows {
    by_id: HashMap<TransactionId, ResolvedTxRow>,
    live_blocks: HashMap<BlockHeight, Vec<u8>>,
    segments: Vec<RawBlockSegmentDescriptor>,
}

impl MinedTransactionRows {
    fn insert(&mut self, row: &Row) -> Result<(), PostgresStoreError> {
        let location = parse_tx_location_row(row)?;
        let header: Option<&[u8]> = row.get(8);
        let entry = ResolvedTxRow {
            location,
            block_header: header.map(decode_block_header_bytes).transpose()?,
            raw_offset: row.get(6),
            raw_len: row.get(7),
        };
        if let Some(bytes) = row.get::<_, Option<Vec<u8>>>(9) {
            let _ = self.live_blocks.insert(location.block_height, bytes);
        }
        let _ = self.by_id.insert(location.transaction_id, entry);
        Ok(())
    }

    fn settled_range(&self) -> Option<BlockHeightRange> {
        let mut heights = self
            .by_id
            .values()
            .map(|row| row.location.block_height)
            .filter(|height| !self.live_blocks.contains_key(height));
        let first = heights.next()?;
        let (min, max) = heights.fold((first, first), |(min, max), height| {
            (min.min(height), max.max(height))
        });
        Some(BlockHeightRange::inclusive(min, max))
    }
}

fn slice_live_tx(
    raw_block: &[u8],
    raw_offset: i64,
    raw_len: i64,
) -> Result<Vec<u8>, PostgresStoreError> {
    let start = usize::try_from(raw_offset).map_err(|_| {
        PostgresStoreError::corrupt(ArtifactFamily::TransactionBlob, "negative raw_offset")
    })?;
    let len = usize::try_from(raw_len).map_err(|_| {
        PostgresStoreError::corrupt(ArtifactFamily::TransactionBlob, "negative raw_len")
    })?;
    let end = start.checked_add(len).ok_or_else(|| {
        PostgresStoreError::corrupt(
            ArtifactFamily::TransactionBlob,
            "raw tx range overflows usize",
        )
    })?;
    raw_block
        .get(start..end)
        .map(<[u8]>::to_vec)
        .ok_or_else(|| {
            PostgresStoreError::corrupt(
                ArtifactFamily::TransactionBlob,
                "raw tx slice out of live_tail_block bounds",
            )
        })
}

fn checkpoint_identity(
    height: BlockHeight,
    row: &Row,
) -> Result<(BlockId, u32), PostgresStoreError> {
    let family = ArtifactFamily::TreeState;
    let hash = BlockHash::from_bytes(slice_to_array32(
        row.get("block_hash"),
        family,
        "block_hash",
    )?);
    Ok((
        BlockId::new(height, hash),
        i64_to_u32(row.get("block_time"), family, "block_time")?,
    ))
}

fn serve_checkpoint_row(
    height: BlockHeight,
    row: &Row,
) -> Result<ServedTreeState, PostgresStoreError> {
    let (block, time) = checkpoint_identity(height, row)
        .map_err(|error| PostgresStoreError::tree_state_unavailable(error.to_string()))?;
    decode_served_tree_state(block, time, row.get("frontiers_bytes"))
        .map_err(|error| PostgresStoreError::tree_state_unavailable(error.to_string()))
}

fn serve_checkpoint(
    checkpoint: &CommitmentTreeCheckpoint,
) -> Result<ServedTreeState, PostgresStoreError> {
    ServedTreeState::from_stored_final_states(
        checkpoint.block_id,
        checkpoint.block_time_seconds,
        checkpoint
            .frontiers
            .sapling()
            .map(|f| f.final_state_bytes().to_vec()),
        checkpoint
            .frontiers
            .orchard()
            .map(|f| f.final_state_bytes().to_vec()),
        checkpoint
            .frontiers
            .ironwood()
            .map(|f| f.final_state_bytes().to_vec()),
    )
    .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::TreeState, err.to_string()))
}

// Keep stored seeds encoded until the hashing worker validates their roots.
enum TreeStateSeed {
    Predecessor(Box<CommitmentTreeCheckpoint>),
    Stored { height: BlockHeight, row: Row },
}

impl TreeStateSeed {
    const fn height(&self) -> BlockHeight {
        match self {
            Self::Predecessor(checkpoint) => checkpoint.block_id.height,
            Self::Stored { height, .. } => *height,
        }
    }

    fn serve(&self) -> Result<ServedTreeState, PostgresStoreError> {
        match self {
            Self::Predecessor(checkpoint) => serve_checkpoint(checkpoint),
            Self::Stored { height, row } => serve_checkpoint_row(*height, row),
        }
    }

    fn into_checkpoint(self) -> Result<CommitmentTreeCheckpoint, PostgresStoreError> {
        match self {
            Self::Predecessor(checkpoint) => Ok(*checkpoint),
            Self::Stored { height, row } => {
                let store_failure = |error: PostgresStoreError| {
                    PostgresStoreError::tree_state_unavailable(error.to_string())
                };
                let (block, time) = checkpoint_identity(height, &row).map_err(store_failure)?;
                let frontiers =
                    decode_frontiers_bytes(row.get("frontiers_bytes"), ArtifactFamily::TreeState)
                        .map_err(store_failure)?;
                Ok(CommitmentTreeCheckpoint::new(block, time, frontiers))
            }
        }
    }
}

/// A stored tree state or the input needed to reconstruct it without further reads.
pub enum PreparedTreeState {
    /// An exact checkpoint was found.
    Stored(ServedTreeState),
    /// A replay whose database and segment reads are complete.
    Replay(Box<PreparedTreeStateReplay>),
}

/// Loaded inputs for a single PostgreSQL tree-state reconstruction.
pub struct PreparedTreeStateReplay {
    seed: TreeStateSeed,
    blocks: Vec<ReplayBlockCommitments>,
    activations: NetworkUpgradeActivations,
    header: BlockHeaderArtifact,
}

impl PreparedTreeStateReplay {
    async fn reconstruct_on_worker(
        self: Box<Self>,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<TreeStateReplayOutcome, PostgresStoreError> {
        check_read_cancellation(cancel.as_deref())?;
        tokio::task::spawn_blocking(move || self.reconstruct(cancel.as_deref()))
            .await
            .map_err(|err| PostgresStoreError::SegmentCodec {
                reason: format!("tree state replay worker failed: {err}"),
            })?
    }

    /// Hashes the commitments on the calling thread without reading storage.
    ///
    /// # Errors
    ///
    /// Returns an error if replay was cancelled or the inputs are inconsistent.
    pub fn reconstruct(
        self,
        cancel: Option<&AtomicBool>,
    ) -> Result<TreeStateReplayOutcome, PostgresStoreError> {
        check_read_cancellation(cancel)?;
        let replay = TreeStateReplay::new(self.seed.into_checkpoint()?, self.header.height)
            .ok_or_else(|| {
                PostgresStoreError::tree_state_unavailable("invalid replay seed height")
            })?;
        let tree_state = replay_compact_blocks_sync(
            replay.seed(),
            &self.blocks,
            &self.activations,
            &self.header,
            cancel,
        )?;
        Ok(TreeStateReplayOutcome::Replayed {
            replay: Box::new(replay),
            tree_state,
        })
    }
}

fn replay_compact_blocks_sync(
    seed: &CommitmentTreeCheckpoint,
    blocks: &[ReplayBlockCommitments],
    activations: &NetworkUpgradeActivations,
    target_header: &BlockHeaderArtifact,
    cancel: Option<&AtomicBool>,
) -> Result<ServedTreeState, PostgresStoreError> {
    const REPLAY_PARALLEL_BATCH_BLOCKS: usize = 64;

    let mut acc = CommitmentTreeAccumulator::from_validated_frontiers(
        seed.block_id.height,
        &seed.frontiers,
        activations,
    )
    .map_err(|err| PostgresStoreError::tree_state_unavailable(err.to_string()))?;
    let mut expected_prev = seed.block_id.hash;
    for chunk in blocks.chunks(REPLAY_PARALLEL_BATCH_BLOCKS) {
        check_read_cancellation(cancel)?;
        for cb in chunk {
            if cb.previous_hash != expected_prev {
                return Err(PostgresStoreError::tree_state_unavailable(format!(
                    "replayed compact block {} does not link to previous block",
                    cb.block.height.value()
                )));
            }
            expected_prev = cb.block.hash;
        }
        append_replay_chunk(&mut acc, chunk)?;
    }
    if expected_prev != target_header.block_hash
        || blocks.last().map(|block| block.block.height) != Some(target_header.height)
    {
        return Err(PostgresStoreError::tree_state_unavailable(format!(
            "replayed compact blocks did not reach target block {} ({:?})",
            target_header.height.value(),
            target_header.block_hash
        )));
    }
    let frontiers = acc
        .cross_checked_frontiers()
        .map_err(|err| PostgresStoreError::tree_state_unavailable(err.to_string()))?;
    let tip_time = u32::try_from(target_header.block_time).map_err(|_| {
        PostgresStoreError::tree_state_unavailable("target header block_time exceeds u32")
    })?;
    ServedTreeState::from_stored_final_states(
        BlockId::new(target_header.height, target_header.block_hash),
        tip_time,
        frontiers.sapling().map(|f| f.final_state_bytes().to_vec()),
        frontiers.orchard().map(|f| f.final_state_bytes().to_vec()),
        frontiers.ironwood().map(|f| f.final_state_bytes().to_vec()),
    )
    .map_err(|err| PostgresStoreError::tree_state_unavailable(err.to_string()))
}

fn append_replay_chunk(
    acc: &mut CommitmentTreeAccumulator,
    chunk: &[ReplayBlockCommitments],
) -> Result<(), PostgresStoreError> {
    match chunk {
        [] => Ok(()),
        [cb] => {
            acc.append_block_commitments(cb.block.height, &cb.sapling, &cb.orchard, &cb.ironwood)
                .map_err(|err| PostgresStoreError::tree_state_unavailable(err.to_string()))?;
            if acc.tip_metadata() != cb.tree_sizes {
                return Err(PostgresStoreError::tree_state_unavailable(format!(
                    "replayed compact block at height {} does not reach its recorded tree sizes",
                    cb.block.height.value()
                )));
            }
            Ok(())
        }
        many => {
            let inputs: Vec<BlockCommitmentBatchInput<'_>> = many
                .iter()
                .map(|cb| BlockCommitmentBatchInput {
                    block_height: cb.block.height,
                    sapling_cmus: &cb.sapling,
                    orchard_cmxs: &cb.orchard,
                    ironwood_cmxs: &cb.ironwood,
                })
                .collect();
            let outcome = acc
                .append_block_batch_in_parallel(&inputs)
                .map_err(|err| PostgresStoreError::tree_state_unavailable(err.to_string()))?;
            for (cb, appended) in many.iter().zip(&outcome.blocks) {
                if appended.snapshot.tip_metadata() != cb.tree_sizes {
                    return Err(PostgresStoreError::tree_state_unavailable(format!(
                        "replayed compact block at height {} does not reach its recorded tree sizes",
                        cb.block.height.value()
                    )));
                }
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod live_page_work;

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_canonical_facts::CanonicalBlockFactsSequenceDigestVersion;

    /// Leaves in one completed subtree.
    const SUBTREE_LEAVES: u32 = 1 << 16;

    fn require_prefix(predecessor: ChainTipMetadata) -> Result<(), PostgresStoreError> {
        require_stored_history(
            (None, true),
            CanonicalHistoryBounds::complete(),
            predecessor,
        )
    }

    #[test]
    fn a_complete_subtree_root_prefix_refuses_a_checkpoint_past_a_completed_subtree()
    -> Result<(), PostgresStoreError> {
        require_prefix(ChainTipMetadata::new(
            SUBTREE_LEAVES - 1,
            SUBTREE_LEAVES - 1,
            0,
        ))?;
        require_stored_history(
            (None, false),
            CanonicalHistoryBounds::complete(),
            ChainTipMetadata::new(SUBTREE_LEAVES, 0, 0),
        )?;
        for predecessor in [
            ChainTipMetadata::new(SUBTREE_LEAVES, 0, 0),
            ChainTipMetadata::new(0, SUBTREE_LEAVES, 0),
            ChainTipMetadata::new(0, 0, SUBTREE_LEAVES),
        ] {
            assert!(
                matches!(
                    require_prefix(predecessor),
                    Err(PostgresStoreError::AdmissionRefused { ref reason })
                        if reason == "store lacks the required complete subtree-root prefix"
                ),
                "{predecessor:?} completed a subtree the store does not hold"
            );
        }
        Ok(())
    }

    fn settled_segment(start: u32, end: u32) -> SettledSegmentDescriptor {
        SettledSegmentDescriptor {
            start_height: BlockHeight::new(start),
            end_height: BlockHeight::new(end),
            end_hash: BlockHash::from_bytes([0; 32]),
            modules_mask: 0,
            shielded_content_key: SegmentBlobKey::from_sha256([0; 32]),
            shielded_file_sha256: [0; 32],
            shielded_index_sha256: [0; 32],
            shielded_byte_len: 0,
            supplement_content_key: None,
            supplement_file_sha256: None,
            supplement_index_sha256: None,
            supplement_byte_len: None,
        }
    }

    #[test]
    fn chained_short_gaps_decode_at_most_a_chunk_per_section() {
        let segments = [settled_segment(1, 256), settled_segment(257, 512)];
        let requested = (0..32)
            .map(|step| BlockHeight::new(1 + 15 * step))
            .collect::<Vec<_>>();
        let decoded = collect_replay_header_heights(&segments, &requested, BlockHeight::new(512));
        // Pairs 15 blocks apart share a 16-block section; joining every
        // 15-block gap would decode 452 blocks.
        assert_eq!(decoded.len(), 16 * 16);
        assert!(
            replay_sections(&requested)
                .iter()
                .all(|section| section.end.value() - section.start.value() < 16)
        );
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn mined_rows_transfer_a_live_block_once_across_chunks() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let pool = PostgresClientPool::new(PostgresPoolConfig::new(
            secrecy::SecretString::from(url),
            "public",
        ))?;
        pool.batch_execute(
            "setting up transaction lookup fixture",
            "CREATE TEMP VIEW transaction_location AS \
                 SELECT id::bytea AS transaction_id, height::bigint AS block_height, \
                        NULL::bytea AS block_hash, idx AS tx_index, idx = 0 AS is_coinbase, \
                        NULL::bytea AS serialized_digest, idx AS raw_offset, 1 AS raw_len \
                 FROM (VALUES ('a', 3, 0), ('b', 3, 1), ('c', 4, 0)) tx(id, height, idx); \
             CREATE TEMP VIEW block_header AS \
                 SELECT 3::bigint AS height, NULL::bytea AS header_bytes; \
             CREATE TEMP VIEW live_tail_block AS \
                 SELECT h::bigint AS height, raw::bytea AS raw_block_bytes \
                 FROM (VALUES (3, 'ab'), (4, 'c')) blocks(h, raw)",
        )
        .await?;

        let sql = TransactionBodyRead::Include.mined_transaction_rows_sql("pg_temp");
        let ids = vec![b"a".as_slice(), b"b".as_slice(), b"c".as_slice()];
        for (loaded, expected) in [(vec![], vec![3_i64, 4]), (vec![3_i64], vec![4])] {
            let rows = pool
                .read_typed(
                    "counting live blocks",
                    &sql,
                    &[
                        (&ids, Type::BYTEA_ARRAY),
                        (&4_i64, Type::INT8),
                        (&loaded, Type::INT8_ARRAY),
                    ],
                )
                .await?;
            assert_eq!(rows.len(), 3);
            let mut heights: Vec<i64> = rows
                .iter()
                .filter_map(|row| {
                    row.get::<_, Option<&[u8]>>("raw_block_bytes")
                        .map(|_| row.get("block_height"))
                })
                .collect();
            heights.sort_unstable();
            assert_eq!(heights, expected);
        }
        Ok(())
    }

    #[test]
    fn replay_cancelled_after_dispatch_stops_on_the_hashing_worker() -> eyre::Result<()> {
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let chain = zinder_testkit::ChainFixture::new(activations.network()).extend_blocks(1);
        let prepare = || {
            let header = chain.blocks()[0].block_header_artifact();
            let seed = CommitmentTreeCheckpoint::new(
                BlockId::new(BlockHeight::new(0), header.parent_hash),
                0,
                zinder_core::CommitmentTreeFrontiers::default(),
            );
            Box::new(PreparedTreeStateReplay {
                seed: TreeStateSeed::Predecessor(Box::new(seed)),
                blocks: vec![ReplayBlockCommitments {
                    block: BlockId::new(header.height, header.block_hash),
                    previous_hash: header.parent_hash,
                    tree_sizes: zinder_core::ChainTipMetadata::empty(),
                    sapling: Vec::new(),
                    orchard: Vec::new(),
                    ironwood: Vec::new(),
                }],
                activations: activations.clone(),
                header,
            })
        };
        let cancelled = Arc::new(AtomicBool::new(false));
        let on_start = Arc::clone(&cancelled);
        // Only the hashing worker starts a thread on this runtime. Its start
        // hook runs after the dispatch check and before the worker takes the job.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .on_thread_start(move || on_start.store(true, Ordering::SeqCst))
            .build()?;
        assert!(!cancelled.load(Ordering::SeqCst));
        let outcome = runtime.block_on(prepare().reconstruct_on_worker(Some(cancelled)));
        assert!(matches!(outcome, Err(PostgresStoreError::Cancelled)));
        assert!(matches!(
            runtime.block_on(prepare().reconstruct_on_worker(None))?,
            TreeStateReplayOutcome::Replayed { .. }
        ));
        Ok(())
    }

    #[test]
    fn live_tail_cache_charges_all_representations_and_evicts_by_bytes() {
        let height = BlockHeight::new(3);
        let scope = TailSnapshotScope {
            epoch_id: ChainEpochId::new(1),
            settled_tip_height: BlockHeight::new(10),
        };
        let block = Arc::new(CachedTailBlock {
            compact: vec![0; 128],
            proto: vec![1; 96],
            header: vec![2; 64],
        });
        let empty_charge = CachedTailBlock {
            compact: Vec::new(),
            proto: Vec::new(),
            header: Vec::new(),
        }
        .charge();
        let charge = block.charge();
        assert_eq!(charge - empty_charge, 128 + 96 + 64);
        let mut cache = LiveTailCache::new(charge * 2 - 1);
        cache.insert(0, height, Arc::clone(&block), scope);
        cache.insert(0, height, Arc::clone(&block), scope);
        assert_eq!(cache.used, charge);
        assert!(cache.get(1, height, scope).is_none());

        cache.insert(1, height, Arc::clone(&block), scope);
        assert!(cache.get(0, height, scope).is_none());
        assert_eq!(cache.used, charge);
        let oversized = Arc::new(CachedTailBlock {
            compact: vec![0; cache.budget],
            proto: Vec::new(),
            header: Vec::new(),
        });
        cache.insert(0, height, oversized, scope);
        assert!(cache.get(0, height, scope).is_none());
        assert!(cache.get(1, height, scope).is_some());
    }

    const ROOT: [u8; 32] = [7; 32];
    const HEADER: [u8; 32] = [9; 32];

    fn page(start: u32, max_entries: u32, coverage_start: u32, completed: u32) -> SubtreeRootPage {
        SubtreeRootPage::new(
            SubtreeRootRange::new(
                ShieldedProtocol::Orchard,
                SubtreeRootIndex::new(start),
                NonZeroU32::new(max_entries).unwrap_or(NonZeroU32::MIN),
            ),
            coverage_start,
            completed,
        )
    }

    fn stored(indices: &[i32]) -> Vec<StoredSubtreeRoot<'static>> {
        indices
            .iter()
            .map(|&subtree_index| StoredSubtreeRoot {
                subtree_index,
                root_hash: &ROOT,
                completing_height: i64::from(subtree_index) + 10,
                completing_block_hash: Some(&HEADER),
            })
            .collect()
    }

    fn served_indices(roots: &[SubtreeRootArtifact]) -> Vec<u32> {
        roots
            .iter()
            .map(|root| root.subtree_index.value())
            .collect()
    }

    fn is_publication_refused(
        decoded: &Result<Vec<SubtreeRootArtifact>, PostgresStoreError>,
    ) -> bool {
        matches!(decoded, Err(PostgresStoreError::PublicationRefused { .. }))
    }

    fn is_unavailable_at(
        decoded: &Result<Vec<SubtreeRootArtifact>, PostgresStoreError>,
        index: u32,
    ) -> bool {
        matches!(
            decoded,
            Err(PostgresStoreError::SubtreeRootUnavailable {
                protocol: ShieldedProtocol::Orchard,
                subtree_index,
            }) if *subtree_index == index
        )
    }

    #[test]
    fn subtree_root_page_serves_every_covered_root() -> Result<(), PostgresStoreError> {
        let roots = page(0, 4, 0, 4).decode(stored(&[0, 1, 2, 3]))?;
        assert_eq!(served_indices(&roots), [0, 1, 2, 3]);
        assert!(roots.iter().all(|root| {
            root.root_hash == SubtreeRootHash::from_bytes(ROOT)
                && root.completing_block_hash == BlockHash::from_bytes(HEADER)
                && root.protocol == ShieldedProtocol::Orchard
        }));
        assert_eq!(roots[1].completing_block_height, BlockHeight::new(11));
        Ok(())
    }

    #[test]
    fn subtree_root_page_ends_at_the_pinned_completed_count() -> Result<(), PostgresStoreError> {
        let bounded = page(1, 1_024, 0, 3);
        assert_eq!(bounded.sql_bounds()?, Some((1, 3)));
        // Rows past the completed count belong to a later tip.
        let roots = bounded.decode(stored(&[1, 2, 3, 4]))?;
        assert_eq!(served_indices(&roots), [1, 2]);

        let requested = page(0, 2, 0, 5);
        assert_eq!(requested.sql_bounds()?, Some((0, 2)));
        assert_eq!(
            served_indices(&requested.decode(stored(&[0, 1, 2]))?),
            [0, 1]
        );
        Ok(())
    }

    #[test]
    fn subtree_root_page_at_or_past_the_completed_count_is_empty() -> Result<(), PostgresStoreError>
    {
        for start in [3, 4, 0x8000_0000, u32::MAX] {
            let past = page(start, 1_024, 0, 3);
            assert_eq!(past.sql_bounds()?, None, "start {start}");
            assert!(past.decode(stored(&[]))?.is_empty(), "start {start}");
        }
        Ok(())
    }

    #[test]
    fn a_missing_covered_subtree_root_is_refused_publication() {
        for (case, rows) in [
            ("leading", stored(&[1, 2, 3])),
            ("middle", stored(&[0, 1, 3])),
            ("suffix", stored(&[0, 1, 2])),
        ] {
            assert!(
                is_publication_refused(&page(0, 4, 0, 4).decode(rows)),
                "{case} gap"
            );
        }
        assert!(
            is_publication_refused(&page(2, 1, 0, 4).decode(stored(&[]))),
            "sole root"
        );
    }

    #[test]
    fn a_missing_completing_header_of_a_covered_root_is_refused_publication() {
        let mut rows = stored(&[0, 1, 2]);
        rows[1].completing_block_hash = None;
        assert!(is_publication_refused(&page(0, 3, 0, 3).decode(rows)));
    }

    #[test]
    fn checkpointed_coverage_separates_uncovered_from_damaged_roots() {
        // The history predecessor completed roots 0 and 1.
        assert!(is_unavailable_at(
            &page(0, 4, 2, 4).decode(stored(&[2, 3])),
            0
        ));
        assert!(is_unavailable_at(
            &page(1, 3, 2, 4).decode(stored(&[2, 3])),
            1
        ));
        assert!(is_publication_refused(
            &page(1, 3, 2, 4).decode(stored(&[1, 3]))
        ));
        assert!(is_publication_refused(
            &page(2, 2, 2, 4).decode(stored(&[2]))
        ));

        let mut uncovered_header = stored(&[1, 2]);
        uncovered_header[0].completing_block_hash = None;
        assert!(is_unavailable_at(
            &page(1, 2, 2, 3).decode(uncovered_header),
            1
        ));
    }

    #[test]
    fn checkpointed_coverage_serves_its_covered_roots() -> Result<(), PostgresStoreError> {
        let roots = page(2, 1_024, 2, 4).decode(stored(&[2, 3]))?;
        assert_eq!(served_indices(&roots), [2, 3]);
        Ok(())
    }

    /// The admission of a store at the 1.x baseline.
    pub(super) fn baseline_admission() -> eyre::Result<AdmittedSchema> {
        use zinder_store::schema_admission::{
            AdmissionContext, AdmissionRole, Disposition, SchemaVersion, StoreContents,
            StoreHeader, StoreIdentity, StoreObservation,
        };

        let baseline = SchemaVersion::BASELINE;
        let header = StoreHeader::new(
            StoreIdentity::Canonical,
            Network::ZcashRegtest,
            baseline,
            baseline,
        )
        .ok_or_else(|| eyre::eyre!("invalid header"))?;
        let assessment =
            AdmissionContext::new(crate::canonical_schema_support(), Network::ZcashRegtest)
                .assess(StoreObservation::new(StoreContents::Header(header)));
        let Disposition::Open(admitted) = assessment.disposition(AdmissionRole::Reader) else {
            eyre::bail!("the baseline header was not admitted");
        };
        Ok(admitted)
    }

    #[test]
    fn build_admitted_store_state_stamps_postgres_schema_and_replay_contract() -> eyre::Result<()> {
        let epoch_tip = BlockId::new(BlockHeight::new(10), BlockHash::from_bytes([0xaa; 32]));
        let settled_tip = BlockId::new(BlockHeight::new(8), BlockHash::from_bytes([0xbb; 32]));
        let epoch = ChainEpoch {
            id: ChainEpochId::new(4),
            network: Network::ZcashRegtest,
            visible_tip_height: epoch_tip.height,
            visible_tip_hash: epoch_tip.hash,
            settled_tip_height: settled_tip.height,
            settled_tip_hash: settled_tip.hash,
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(1_000),
        };
        let sequence_digest = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::V1,
            10,
            [0x11; 32],
        );
        let meta = DecodedAdmittedMetadata {
            ready: true,
            raw_blob_retention: RawBlobRetention::None,
            light_client_proofs: false,
            reorg_window_blocks: 100,
            history_bounds: CanonicalHistoryBounds::complete(),
            history_predecessor: CommitmentTreeCheckpoint::new(
                BlockId::new(BlockHeight::new(0), BlockHash::from_bytes([0; 32])),
                0,
                zinder_core::CommitmentTreeFrontiers::default(),
            ),
            history_predecessor_digest: [0; 32],
            cursor_auth_key: [0x22; 32],
            metadata_updated_age_ms: 0,
            activation_schedule: None,
            visible_event_sequence: 4,
            oldest_retained_event_sequence: 1,
            sequence_digest,
            epoch,
        };
        let state = build_admitted_store_state(
            meta,
            (Some("writer".to_owned()), Some(1), true, 10_000),
            (
                None,
                ObservedVerification::default(),
                ObservedReorgHalt::default(),
                ObservedTipRegression::default(),
            ),
            (8, baseline_admission()?),
        );
        assert_eq!(
            state.fence_status.fence.schema_version(),
            CANONICAL_SCHEMA_FORMAT_VERSION_U16
        );
        let contract = state.fence_status.fence.replay_contract();
        assert_eq!(
            contract.contract_identity(),
            zinder_canonical_facts::CANONICAL_CONTRACT_IDENTITY
        );
        assert_eq!(
            contract.replay_format_version(),
            crate::schema::CANONICAL_SCHEMA_REPLAY_CONTRACT.replay_format_version()
        );
        assert_eq!(
            contract.block_digest_version(),
            crate::schema::CANONICAL_SCHEMA_REPLAY_CONTRACT.block_digest_version()
        );
        assert_eq!(
            contract.sequence_digest_version(),
            CanonicalBlockFactsSequenceDigestVersion::V1.value()
        );
        Ok(())
    }

    #[test]
    fn canonical_schema_version_pins_its_replay_contract() {
        assert_eq!(crate::schema::CANONICAL_SCHEMA_FORMAT_VERSION, 1);
        assert_eq!(crate::schema::CANONICAL_SCHEMA_FORMAT_VERSION_U16, 1);
        let contract = crate::schema::CANONICAL_SCHEMA_REPLAY_CONTRACT;
        assert_eq!(
            contract.contract_identity(),
            zinder_wallet_projection::REQUIRED_CANONICAL_CONTRACT_IDENTITY
        );
        assert_eq!(
            contract.replay_format_version(),
            zinder_wallet_projection::REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION
        );
        assert_eq!(
            contract.block_digest_version(),
            zinder_wallet_projection::REQUIRED_CANONICAL_FACTS_DIGEST_VERSION
        );
        assert_eq!(
            contract.sequence_digest_version(),
            zinder_wallet_projection::REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION
        );
    }

    #[test]
    fn decode_historical_chain_epoch_row_reconstructs_epoch_and_digest()
    -> Result<(), PostgresStoreError> {
        let visible_hash = [0xaa; 32];
        let settled_hash = [0xbb; 32];
        let sealed_digest_bytes = [0xdd; 32];
        let digest_bytes = [0xcc; 32];
        let frontiers = crate::encoding::encode_frontiers_bytes(
            &zinder_core::CommitmentTreeFrontiers::default(),
        );
        let stored = StoredChainEpochRow {
            epoch_id: 3,
            visible_tip_height: 15,
            visible_tip_hash: &visible_hash,
            settled_tip_height: 12,
            settled_tip_hash: &settled_hash,
            event_sequence: 7,
            created_at_ms: 1_700_000_003_000,
            visible_tip_frontiers: &frontiers,
            sequence_digest_version: 1,
            sequence_block_count: 12,
            sequence_digest: &sealed_digest_bytes,
            visible_sequence_digest_version: 1,
            visible_sequence_block_count: 15,
            visible_sequence_digest: &digest_bytes,
        };
        let (epoch, event_sequence, digest) = decode_historical_chain_epoch_row(
            Network::ZcashRegtest,
            ChainEpochId::new(3),
            BlockHeight::new(1),
            stored,
        )?;
        assert_eq!(epoch.id, ChainEpochId::new(3));
        assert_eq!(epoch.network, Network::ZcashRegtest);
        assert_eq!(epoch.visible_tip_height, BlockHeight::new(15));
        assert_eq!(epoch.visible_tip_hash, BlockHash::from_bytes(visible_hash));
        assert_eq!(epoch.settled_tip_height, BlockHeight::new(12));
        assert_eq!(epoch.settled_tip_hash, BlockHash::from_bytes(settled_hash));
        assert_eq!(
            epoch.created_at,
            UnixTimestampMillis::new(1_700_000_003_000)
        );
        assert_eq!(event_sequence, 7);
        assert_eq!(
            digest.version(),
            CanonicalBlockFactsSequenceDigestVersion::V1
        );
        assert_eq!(digest.block_count(), 15);
        assert_eq!(digest.as_bytes(), digest_bytes);
        Ok(())
    }

    #[test]
    fn decode_historical_chain_epoch_row_rejects_corrupt_inputs() {
        let visible_hash = [0xaa; 32];
        let settled_hash = [0xbb; 32];
        let sealed_digest_bytes = [0xdd; 32];
        let digest_bytes = [0xcc; 32];
        let frontiers = crate::encoding::encode_frontiers_bytes(
            &zinder_core::CommitmentTreeFrontiers::default(),
        );
        let base = StoredChainEpochRow {
            epoch_id: 3,
            visible_tip_height: 15,
            visible_tip_hash: &visible_hash,
            settled_tip_height: 12,
            settled_tip_hash: &settled_hash,
            event_sequence: 7,
            created_at_ms: 1_700_000_003_000,
            visible_tip_frontiers: &frontiers,
            sequence_digest_version: 1,
            sequence_block_count: 12,
            sequence_digest: &sealed_digest_bytes,
            visible_sequence_digest_version: 1,
            visible_sequence_block_count: 15,
            visible_sequence_digest: &digest_bytes,
        };
        for invalid in [
            StoredChainEpochRow {
                epoch_id: 4,
                ..base
            },
            StoredChainEpochRow {
                sequence_digest_version: 2,
                ..base
            },
            StoredChainEpochRow {
                sequence_block_count: -1,
                ..base
            },
            StoredChainEpochRow {
                sequence_digest: &[0xdd; 31],
                ..base
            },
            StoredChainEpochRow {
                visible_sequence_digest_version: 2,
                ..base
            },
            StoredChainEpochRow {
                visible_sequence_block_count: -1,
                ..base
            },
            StoredChainEpochRow {
                visible_sequence_digest: &[0xdd; 31],
                ..base
            },
            StoredChainEpochRow {
                visible_sequence_block_count: 14,
                ..base
            },
            StoredChainEpochRow {
                sequence_block_count: 13,
                ..base
            },
            StoredChainEpochRow {
                visible_tip_hash: &[0xaa; 31],
                ..base
            },
            StoredChainEpochRow {
                visible_tip_frontiers: &[0xff],
                ..base
            },
        ] {
            let outcome = decode_historical_chain_epoch_row(
                Network::ZcashRegtest,
                ChainEpochId::new(3),
                BlockHeight::new(1),
                invalid,
            );
            assert!(
                matches!(outcome, Err(PostgresStoreError::ArtifactCorrupt { .. })),
                "expected ArtifactCorrupt, got {outcome:?}"
            );
        }
    }

    #[test]
    fn validate_admitted_sequence_digest_counts_accepts_consistent_and_rejects_mismatches() {
        assert!(
            validate_admitted_sequence_digest_counts(
                BlockHeight::new(1),
                BlockHeight::new(5),
                5,
                2,
                2,
            )
            .is_ok()
        );
        assert!(
            validate_admitted_sequence_digest_counts(
                BlockHeight::new(100),
                BlockHeight::new(105),
                6,
                -1,
                0,
            )
            .is_ok()
        );
        for (first, visible, vis_cnt, sealed_raw, sealed_cnt) in [
            // visible_block_count != visible_tip - first_available + 1
            (1, 5, 4, 2, 2),
            // sealed_block_count != sealed_tip - first_available + 1
            (1, 5, 5, 2, 3),
            // unsealed (-1) with non-zero sealed_block_count
            (1, 5, 5, -1, 1),
            // sealed_block_count > visible_block_count (even if sealed_tip > visible_tip)
            (1, 5, 5, 6, 6),
            // corrupt negative sealed_tip != -1
            (1, 5, 5, -2, 0),
        ] {
            let outcome = validate_admitted_sequence_digest_counts(
                BlockHeight::new(first),
                BlockHeight::new(visible),
                vis_cnt,
                sealed_raw,
                sealed_cnt,
            );
            assert!(
                matches!(outcome, Err(PostgresStoreError::ArtifactCorrupt { .. })),
                "expected ArtifactCorrupt for ({first}, {visible}, {vis_cnt}, {sealed_raw}, {sealed_cnt}), got {outcome:?}"
            );
        }
    }

    const EMPTY_TREES: zinder_core::CompactChainMetadata = zinder_core::CompactChainMetadata {
        sapling_commitment_tree_size: 0,
        orchard_commitment_tree_size: 0,
        ironwood_commitment_tree_size: 0,
    };

    fn fixture_hash(height: u32) -> BlockHash {
        let mut bytes = [0x5c; 32];
        bytes[..4].copy_from_slice(&height.to_le_bytes());
        BlockHash::from_bytes(bytes)
    }

    /// Returns empty blocks at `heights`, each stored at its own height and
    /// linked to the block one height below.
    fn linked_blocks(heights: &[u32]) -> Vec<(BlockHeight, CompactBlock)> {
        heights
            .iter()
            .map(|&height| {
                let block = CompactBlock::empty(
                    BlockId::new(BlockHeight::new(height), fixture_hash(height)),
                    fixture_hash(height.saturating_sub(1)),
                    height,
                    EMPTY_TREES,
                );
                (BlockHeight::new(height), block)
            })
            .collect()
    }

    /// Returns the heights a decoded read of `start..=end` keeps from
    /// `stored`.
    fn kept_heights(
        stored: Vec<(BlockHeight, CompactBlock)>,
        (start, end): (u32, u32),
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<u32>, PostgresStoreError> {
        let range = BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end));
        let mut stored = stored;
        if order == HeightOrder::Descending {
            stored.reverse();
        }
        let mut page = BoundedCompactPage::new(range, order, max_bytes, BlockHeight::new(0));
        for (height, block) in stored {
            if !page.admit_live(height, &zinder_store::encode_compact_block_artifact(&block))? {
                break;
            }
        }
        Ok(page
            .into_ascending(order)?
            .iter()
            .map(|block| block.height().value())
            .collect())
    }

    fn is_absent_at(read: Result<Vec<u32>, PostgresStoreError>, height: u32) -> bool {
        matches!(
            read,
            Err(PostgresStoreError::PublicationRefused { reason })
                if reason == format!("compact block at height {height} is absent")
        )
    }

    const BOTH_ORDERS: [HeightOrder; 2] = [HeightOrder::Ascending, HeightOrder::Descending];

    #[test]
    fn contiguous_range_reads_keep_ascending_blocks_from_the_starting_end()
    -> Result<(), PostgresStoreError> {
        for order in BOTH_ORDERS {
            assert_eq!(
                kept_heights(linked_blocks(&[2, 3, 4]), (2, 4), order, usize::MAX)?,
                [2, 3, 4]
            );
        }
        let first_only = |order| kept_heights(linked_blocks(&[2, 3, 4]), (2, 4), order, 1);
        assert_eq!(first_only(HeightOrder::Ascending)?, [2]);
        assert_eq!(first_only(HeightOrder::Descending)?, [4]);
        Ok(())
    }

    #[test]
    fn a_decoded_page_stops_after_an_exact_fit_before_a_gap() -> Result<(), PostgresStoreError> {
        let stored = linked_blocks(&[2, 3]);
        let budget = stored
            .iter()
            .map(|(_, block)| zinder_store::encode_compact_block_artifact(block).len())
            .sum();
        for (order, range) in [
            (HeightOrder::Ascending, (2, 4)),
            (HeightOrder::Descending, (1, 3)),
        ] {
            assert_eq!(kept_heights(stored.clone(), range, order, budget)?, [2, 3]);
        }
        Ok(())
    }

    #[test]
    fn a_missing_height_fails_the_range_read_that_reaches_it() {
        for order in BOTH_ORDERS {
            for (stored, missing) in [(&[3, 4], 2), (&[2, 4], 3), (&[2, 3], 4)] {
                assert!(
                    is_absent_at(
                        kept_heights(linked_blocks(stored), (2, 4), order, usize::MAX),
                        missing
                    ),
                    "{order:?} read of {stored:?} must name {missing}"
                );
            }
            assert!(is_absent_at(
                kept_heights(Vec::new(), (3, 3), order, usize::MAX),
                3
            ));
        }
    }

    #[test]
    fn a_gap_past_the_spent_budget_leaves_the_earlier_page_intact() -> Result<(), PostgresStoreError>
    {
        assert_eq!(
            kept_heights(linked_blocks(&[2, 3, 5]), (2, 5), HeightOrder::Ascending, 1)?,
            [2]
        );
        assert_eq!(
            kept_heights(
                linked_blocks(&[2, 4, 5]),
                (2, 5),
                HeightOrder::Descending,
                1
            )?,
            [5]
        );
        Ok(())
    }

    #[test]
    fn a_wrong_height_or_count_in_a_settled_piece_is_corrupt() {
        let range = BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(4));
        for order in BOTH_ORDERS {
            for heights in [&[2, 4, 4][..], &[2, 2, 4], &[2, 3]] {
                let mut blocks: Vec<_> = linked_blocks(heights)
                    .into_iter()
                    .map(|(_, block)| block)
                    .collect();
                if order == HeightOrder::Descending {
                    blocks.reverse();
                }
                let mut page = BoundedCompactPage::new(range, order, usize::MAX, range.end);
                assert!(matches!(
                    page.admit_settled(range, blocks),
                    Err(PostgresStoreError::ArtifactCorrupt {
                        family: ArtifactFamily::CompactBlock,
                        ..
                    })
                ));
            }
        }
    }

    #[test]
    fn a_live_gap_or_budget_stop_precedes_decoding_the_next_block() -> Result<(), PostgresStoreError>
    {
        let range = BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(4));
        for order in BOTH_ORDERS {
            let first = leading_height(order, range);
            let block = &linked_blocks(&[first.value()])[0].1;
            let bytes = zinder_store::encode_compact_block_artifact(block);
            let mut page =
                BoundedCompactPage::new(range, order, bytes.len() + 1, BlockHeight::new(0));
            assert!(page.admit_live(first, &bytes)?);
            let far = if first == range.start {
                range.end
            } else {
                range.start
            };
            assert!(matches!(
                page.admit_live(far, &[0xff; 2]),
                Err(PostgresStoreError::PublicationRefused { reason }) if reason == "compact block at height 3 is absent"
            ));
            let mut page =
                BoundedCompactPage::new(range, order, bytes.len() + 1, BlockHeight::new(0));
            assert!(page.admit_live(first, &bytes)?);
            assert!(!page.admit_live(BlockHeight::new(3), &[0xff; 2])?);
            assert_eq!(page.into_ascending(order)?, std::slice::from_ref(block));
        }
        Ok(())
    }

    #[test]
    fn a_block_that_does_not_link_is_corrupt() {
        let mut wrong_parent = linked_blocks(&[2, 3, 4]);
        wrong_parent[1].1 = CompactBlock::empty(
            BlockId::new(BlockHeight::new(3), fixture_hash(3)),
            fixture_hash(9),
            3,
            EMPTY_TREES,
        );
        // The block stored at height 3 is block 4.
        let mut wrong_height = linked_blocks(&[2, 4, 4]);
        wrong_height[1].0 = BlockHeight::new(3);
        for stored in [wrong_parent, wrong_height] {
            for order in BOTH_ORDERS {
                assert!(matches!(
                    kept_heights(stored.clone(), (2, 4), order, usize::MAX),
                    Err(PostgresStoreError::ArtifactCorrupt {
                        family: ArtifactFamily::CompactBlock,
                        ..
                    })
                ));
            }
        }
    }

    fn dummy_tail_block(tag: u8, payload_len: usize) -> Arc<CachedTailBlock> {
        Arc::new(CachedTailBlock {
            compact: vec![tag; payload_len],
            proto: Vec::new(),
            header: vec![tag; 16],
        })
    }

    fn test_lineage(epoch: u64, tip: BlockId, settled: BlockHeight) -> TailLineage {
        TailLineage {
            epoch_id: ChainEpochId::new(epoch),
            visible_tip: tip,
            settled_tip_height: settled,
            last_reorg_epoch: ChainEpochId::new(0),
        }
    }

    #[test]
    fn live_tail_cache_survives_append_only_tip_advances_and_invalidates_on_reorg() {
        let mut cache = LiveTailCache::new(64 * 1024);
        let store_id = 77;
        let settled = BlockHeight::new(8);
        let scope = |epoch| TailSnapshotScope {
            epoch_id: ChainEpochId::new(epoch),
            settled_tip_height: settled,
        };
        let tip_10 = BlockId::new(BlockHeight::new(10), fixture_hash(10));
        cache.follow(
            store_id,
            test_lineage(10, tip_10, settled),
            false,
            tip_10.height,
        );

        for h in [8, 9, 10] {
            cache.insert(
                store_id,
                BlockHeight::new(h),
                dummy_tail_block(u8::try_from(h).unwrap_or(0), 128),
                scope(10),
            );
        }

        // Append-only tip advance to height 11 (new epoch & tip_hash): all
        // cached blocks at heights 8, 9, and 10 must remain cache hits.
        let tip_11 = BlockId::new(BlockHeight::new(11), fixture_hash(11));
        cache.follow(
            store_id,
            test_lineage(11, tip_11, settled),
            false,
            tip_11.height,
        );
        for h in [8, 9, 10] {
            assert!(
                cache
                    .get(store_id, BlockHeight::new(h), scope(11))
                    .is_some()
            );
        }

        // Reorg at epoch 12: unsettled heights > settled (9, 10) are evicted
        // and stale snapshots cannot hit unsettled entries, while settled
        // height 8 survives.
        let tip_12_fork = BlockId::new(BlockHeight::new(11), fixture_hash(99));
        cache.follow(
            store_id,
            test_lineage(12, tip_12_fork, settled),
            true,
            settled,
        );
        assert!(
            cache
                .get(store_id, BlockHeight::new(8), scope(12))
                .is_some()
        );
        assert!(
            cache
                .get(store_id, BlockHeight::new(9), scope(12))
                .is_none()
        );
        assert!(
            cache
                .get(store_id, BlockHeight::new(10), scope(12))
                .is_none()
        );
        assert!(
            cache
                .get(store_id, BlockHeight::new(9), scope(11))
                .is_none()
        );
    }

    #[test]
    fn live_tail_cache_evicts_least_recently_used_entry() {
        let block_a = dummy_tail_block(1, 512);
        let block_b = dummy_tail_block(2, 512);
        let block_c = dummy_tail_block(3, 512);
        let single_charge = block_a.charge();
        let mut cache = LiveTailCache::new(single_charge * 2);
        let store_id = 42;
        let scope = TailSnapshotScope {
            epoch_id: ChainEpochId::new(1),
            settled_tip_height: BlockHeight::new(100),
        };

        cache.insert(store_id, BlockHeight::new(10), Arc::clone(&block_a), scope);
        cache.insert(store_id, BlockHeight::new(11), Arc::clone(&block_b), scope);
        // Hit A to promote it ahead of B.
        assert!(cache.get(store_id, BlockHeight::new(10), scope).is_some());
        // Inserting C must evict B (LRU), keeping A and C.
        cache.insert(store_id, BlockHeight::new(12), Arc::clone(&block_c), scope);

        assert!(cache.get(store_id, BlockHeight::new(10), scope).is_some());
        assert!(cache.get(store_id, BlockHeight::new(11), scope).is_none());
        assert!(cache.get(store_id, BlockHeight::new(12), scope).is_some());
        assert_eq!(cache.used, single_charge * 2);
    }

    #[test]
    fn pin_validation_skipped_only_for_unpinned_settled_live_tail_hits() {
        let settled = BlockHeight::new(10);
        let visible = BlockHeight::new(15);
        // Unpinned latest-tip read of settled height skips redundant SELECT 1.
        assert!(!needs_pin_validation_for_cached_height(
            false,
            BlockHeight::new(10),
            settled,
            visible,
        ));
        // Unsettled live-tail height always validates the pin.
        assert!(needs_pin_validation_for_cached_height(
            false,
            BlockHeight::new(11),
            settled,
            visible,
        ));
        // Explicitly pinned historical snapshot always validates the pin.
        assert!(needs_pin_validation_for_cached_height(
            true,
            BlockHeight::new(10),
            settled,
            visible,
        ));
        // Zero-reorg-window store (settled == visible) preserves validation.
        assert!(needs_pin_validation_for_cached_height(
            false,
            BlockHeight::new(10),
            settled,
            settled,
        ));
    }
}

#[cfg(test)]
mod pin_policy_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use secrecy::SecretString;
    use tokio::net::TcpListener;
    use tokio::sync::Notify;
    use zinder_canonical_facts::{
        CanonicalBlockFactsDigestVersion, CanonicalBlockFactsSequenceDigestBuilder,
        CanonicalBlockFactsSequenceDigestVersion,
    };
    use zinder_core::{BlockHeaderArtifact, CompactBlock, CompactChainMetadata};
    use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobError};
    use zinder_segments::ShieldedProjectionSelection;
    use zinder_store::EncodedCompactBlockOutput;

    use super::*;
    use crate::segment_sealer::{
        SealBatchParams, SettledSegmentBlock, seal_settled_segments, upload_sealed_bundles,
    };

    #[derive(Debug)]
    struct CountingStore {
        inner: Arc<dyn SegmentBlobStore>,
        range_reads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl SegmentBlobStore for CountingStore {
        async fn put(
            &self,
            key: SegmentBlobKey,
            content: bytes::Bytes,
        ) -> Result<(), SegmentBlobError> {
            self.inner.put(key, content).await
        }

        async fn head(&self, key: SegmentBlobKey) -> Result<Option<u64>, SegmentBlobError> {
            self.inner.head(key).await
        }

        async fn read_range(
            &self,
            key: SegmentBlobKey,
            expected_len: u64,
            offset: u64,
            len: usize,
        ) -> Result<bytes::Bytes, SegmentBlobError> {
            self.range_reads.fetch_add(1, Ordering::Relaxed);
            self.inner.read_range(key, expected_len, offset, len).await
        }

        async fn verify(
            &self,
            key: SegmentBlobKey,
            expected_len: u64,
        ) -> Result<(), SegmentBlobError> {
            self.inner.verify(key, expected_len).await
        }

        async fn usage(
            &self,
        ) -> Result<Option<zinder_segment_store::SegmentBlobStoreUsage>, SegmentBlobError> {
            self.inner.usage().await
        }
    }

    fn synthetic_hash(height: u32) -> BlockHash {
        let mut bytes = [0x42; 32];
        bytes[..4].copy_from_slice(&height.to_le_bytes());
        BlockHash::from_bytes(bytes)
    }

    fn block_fixture(height: u32) -> SettledSegmentBlock {
        let block_id = BlockId::new(BlockHeight::new(height), synthetic_hash(height));
        let prev_hash = if height == 1 {
            Network::ZcashRegtest.genesis_hash()
        } else {
            synthetic_hash(height - 1)
        };
        let block_time = 1_700_000_000 + height;
        let compact_block = CompactBlock::empty(
            block_id,
            prev_hash,
            block_time,
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        );
        let header = BlockHeaderArtifact::new(
            block_id.height,
            block_id.hash,
            prev_hash,
            [0x11; 32],
            [0x22; 32],
            i64::from(block_time),
            0,
            [0x33; 32],
            0,
            0,
        );
        let facts = CanonicalBlockFacts {
            block_header: header,
            serialized_bytes_digest:
                zinder_canonical_facts::SerializedBytesDigest::from_serialized_bytes(&[1, 2]),
            transactions: vec![],
        };
        SettledSegmentBlock {
            block_digest: facts.digest(CanonicalBlockFactsDigestVersion::CURRENT),
            facts,
            compact_block,
            raw_block_bytes: None,
            raw_tx_slices: None,
        }
    }

    fn descriptor_from_bundle(
        bundle: &crate::segment_sealer::SealedSegmentBundle,
    ) -> SettledSegmentDescriptor {
        SettledSegmentDescriptor {
            start_height: bundle.start_height,
            end_height: bundle.end_block.height,
            end_hash: bundle.end_block.hash,
            modules_mask: bundle.modules_mask,
            shielded_content_key: bundle.shielded.key,
            shielded_file_sha256: bundle.shielded.file_sha256,
            shielded_index_sha256: bundle.shielded.index_sha256,
            shielded_byte_len: bundle.shielded.byte_len,
            supplement_content_key: Some(bundle.supplement.key),
            supplement_file_sha256: Some(bundle.supplement.file_sha256),
            supplement_index_sha256: Some(bundle.supplement.index_sha256),
            supplement_byte_len: Some(bundle.supplement.byte_len),
        }
    }

    fn test_pool(pg_port: u16) -> eyre::Result<PostgresClientPool> {
        let mut pool_cfg = PostgresPoolConfig::new(
            SecretString::from(format!("postgres://zinder@127.0.0.1:{pg_port}/zinder")),
            "zinder_canonical",
        );
        pool_cfg.ssl_mode = crate::PostgresSslMode::Disable;
        pool_cfg.connect_timeout = Duration::from_millis(200);
        pool_cfg.acquire_timeout = Duration::from_millis(200);
        pool_cfg.statement_timeout = Duration::from_millis(200);
        Ok(PostgresClientPool::new(pool_cfg)?)
    }

    fn build_test_snapshot(
        blob_store: Arc<dyn SegmentBlobStore>,
        descriptors: Vec<SettledSegmentDescriptor>,
        pg_port: u16,
    ) -> eyre::Result<PostgresCanonicalSnapshot> {
        let header_admission = super::tests::baseline_admission()?;
        let tip_height = BlockHeight::new(2);
        let tip_hash = synthetic_hash(2);
        let epoch = ChainEpoch {
            id: ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: tip_height,
            visible_tip_hash: tip_hash,
            settled_tip_height: tip_height,
            settled_tip_hash: tip_hash,
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(1_700_000_000_000),
        };
        let catalog = Arc::new(SettledSegmentCatalog {
            epoch_id: 1,
            sealed_tip: 2,
            cache_id: 1,
            descriptors: Arc::from(descriptors),
        });
        let shared = Arc::new(PostgresCanonicalShared {
            pool: test_pool(pg_port)?,
            blob_store,
            index_cache: Arc::new(SegmentIndexCache::new(
                64,
                DEFAULT_SETTLED_RANGE_CACHE_BYTES,
            )),
            pin_coalescer: PinValidationCoalescer::new(DEFAULT_PIN_VALIDATION_COALESCE_WINDOW),
            warmed_segment: Arc::default(),
            catalog: tokio::sync::Mutex::new(Arc::clone(&catalog)),
            network: Network::ZcashRegtest,
            require_raw_blobs: false,
            cursor_auth_key: [0x55; 32],
            admission: Arc::new(StoreAdmission {
                generation: Arc::from("test-gen"),
                wal_lsn: "0/1".to_owned(),
                reorg_window_blocks: 1,
            }),
            verification: parking_lot::Mutex::new(ObservedVerification::default()),
            reorg_halt: parking_lot::Mutex::new(ObservedReorgHalt::default()),
            tip_regression: parking_lot::Mutex::new(ObservedTipRegression::default()),
            header_admission: parking_lot::Mutex::new(header_admission),
            last_live_tail_tip: parking_lot::Mutex::new(Some(BlockId::new(tip_height, tip_hash))),
        });
        let predecessor = CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(0), Network::ZcashRegtest.genesis_hash()),
            1_700_000_000,
            zinder_core::CommitmentTreeFrontiers::default(),
        );
        Ok(PostgresCanonicalSnapshot {
            shared,
            catalog,
            raw_blob_retention: RawBlobRetention::None,
            reorg_window_blocks: 1,
            light_client_proofs: false,
            history_bounds: CanonicalHistoryBounds::complete(),
            history_predecessor: Arc::new(predecessor),
            history_predecessor_digest: [0; 32],
            chain_epoch: epoch,
            event_fence: CanonicalEventFence::new(
                CANONICAL_SCHEMA_FORMAT_VERSION_U16,
                epoch.id,
                1,
                BlockId::new(tip_height, tip_hash),
                CanonicalBlockFactsSequenceDigestBuilder::new(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                )
                .finish(),
            ),
            oldest_retained_event_sequence: 1,
            activation_schedule: None,
            header_admission,
            historical_pin: false,
        })
    }

    #[tokio::test(start_paused = true)]
    async fn pin_validation_coalescer_coalesces_concurrent_and_windowed_calls() -> eyre::Result<()>
    {
        let coalescer = PinValidationCoalescer::new(DEFAULT_PIN_VALIDATION_COALESCE_WINDOW);
        let key: PinValidationKey = (7, BlockId::new(BlockHeight::new(100), synthetic_hash(100)));
        let probes = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let (p1, e1, r1) = (
            Arc::clone(&probes),
            Arc::clone(&entered),
            Arc::clone(&release),
        );
        let first = coalescer.check(key, move || async move {
            p1.fetch_add(1, Ordering::Relaxed);
            e1.notify_one();
            r1.notified().await;
            Ok(())
        });
        let (p2, e2, r2) = (
            Arc::clone(&probes),
            Arc::clone(&entered),
            Arc::clone(&release),
        );
        let second = async {
            e2.notified().await;
            let fut = coalescer.check(key, move || async move {
                p2.fetch_add(1, Ordering::Relaxed);
                Ok(())
            });
            tokio::pin!(fut);
            let _ = tokio::time::timeout(Duration::from_millis(1), &mut fut).await;
            r2.notify_one();
            fut.await
        };
        let ((), ()) = tokio::try_join!(first, second)?;
        assert_eq!(probes.load(Ordering::Relaxed), 1);

        coalescer
            .check(key, || async {
                probes.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
            .await?;
        assert_eq!(probes.load(Ordering::Relaxed), 1);

        coalescer.invalidate(key);
        coalescer
            .check(key, || async {
                probes.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
            .await?;
        assert_eq!(probes.load(Ordering::Relaxed), 2);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn pin_validation_coalescer_fails_closed_after_window_on_retired_and_unseen_epochs()
    -> eyre::Result<()> {
        let coalescer = PinValidationCoalescer::new(DEFAULT_PIN_VALIDATION_COALESCE_WINDOW);
        let key: PinValidationKey = (7, BlockId::new(BlockHeight::new(100), synthetic_hash(100)));
        let probes = AtomicUsize::new(0);

        coalescer
            .check(key, || async {
                probes.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
            .await?;
        tokio::time::advance(DEFAULT_PIN_VALIDATION_COALESCE_WINDOW).await;

        let retired = coalescer
            .check(key, || async {
                probes.fetch_add(1, Ordering::Relaxed);
                Err(PostgresStoreError::SnapshotInvalidated {
                    epoch_id: 7,
                    reason: PostgresSnapshotInvalidation::TipReplaced {
                        pinned_height: BlockHeight::new(100),
                    },
                })
            })
            .await;
        assert!(matches!(
            retired,
            Err(PostgresStoreError::SnapshotInvalidated { .. })
        ));
        assert_eq!(probes.load(Ordering::Relaxed), 2);

        let unseen = coalescer
            .check(key, || async {
                probes.fetch_add(1, Ordering::Relaxed);
                Err(PostgresStoreError::StoreNotReady {
                    schema: "zinder_canonical".to_owned(),
                })
            })
            .await;
        assert!(matches!(
            unseen,
            Err(PostgresStoreError::StoreNotReady { .. })
        ));
        assert_eq!(probes.load(Ordering::Relaxed), 3);
        Ok(())
    }

    async fn seal_two_historical_segments(
        backing: &Arc<dyn SegmentBlobStore>,
    ) -> eyre::Result<Vec<SettledSegmentDescriptor>> {
        let initial_seq = CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::V1,
        )
        .finish();
        let (bundles, _) = seal_settled_segments(
            SealBatchParams {
                network: Network::ZcashRegtest,
                raw_blob_retention: RawBlobRetention::None,
                segment_blocks: 1,
                max_segment_bytes: 16 * 1024 * 1024,
                preceding_sequence_digest: initial_seq,
            },
            vec![block_fixture(1), block_fixture(2)],
        )
        .await?;
        assert_eq!(bundles.core_bundles.len(), 2);
        upload_sealed_bundles(backing, &bundles).await?;
        Ok(bundles
            .core_bundles
            .iter()
            .map(descriptor_from_bundle)
            .collect())
    }

    #[tokio::test]
    async fn unpinned_historical_settled_range_executes_zero_sql_statements() -> eyre::Result<()> {
        let dir = tempfile::tempdir()?;
        let backing: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(dir.path())?);
        let descriptors = seal_two_historical_segments(&backing).await?;
        let counting_blobs = Arc::new(CountingStore {
            inner: backing,
            range_reads: AtomicUsize::new(0),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let pg_port = listener.local_addr()?.port();
        let sql_attempts = Arc::new(AtomicUsize::new(0));
        let sql_attempts_bg = Arc::clone(&sql_attempts);
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                sql_attempts_bg.fetch_add(1, Ordering::Relaxed);
                drop(stream);
            }
        });

        let snapshot = build_test_snapshot(
            Arc::clone(&counting_blobs) as Arc<dyn SegmentBlobStore>,
            descriptors,
            pg_port,
        )?;
        let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(1));
        let request = EncodedCompactBlockRangeRequest {
            range,
            order: HeightOrder::Ascending,
            selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
            include_transparent: false,
            include_pq_transparent: false,
            output: EncodedCompactBlockOutput::Blocks,
            max_bytes: usize::MAX,
            enforce_wire_fee_limit: false,
        };

        let first = snapshot
            .encoded_compact_block_range_up_to_with_policy(
                request,
                PinCheckPolicy::CurrentSnapshot,
                None,
            )
            .await?
            .ok_or_else(|| eyre::eyre!("expected historical encoded range"))?;
        assert_eq!(first.block_count, 1);
        assert_eq!(sql_attempts.load(Ordering::Relaxed), 0);

        counting_blobs.range_reads.store(0, Ordering::Relaxed);
        let second = snapshot
            .encoded_compact_block_range_up_to_with_policy(
                request,
                PinCheckPolicy::CurrentSnapshot,
                None,
            )
            .await?
            .ok_or_else(|| eyre::eyre!("expected cached historical encoded range"))?;
        assert_eq!(second.block_count, 1);
        assert_eq!(sql_attempts.load(Ordering::Relaxed), 0);
        assert_eq!(counting_blobs.range_reads.load(Ordering::Relaxed), 0);

        let decoded = snapshot
            .compact_blocks_in_range_up_to_with_policy(
                range,
                HeightOrder::Ascending,
                usize::MAX,
                PinCheckPolicy::CurrentSnapshot,
            )
            .await?;
        assert_eq!(decoded.len(), 1);
        assert_eq!(sql_attempts.load(Ordering::Relaxed), 0);

        let pinned_outcome = snapshot
            .encoded_compact_block_range_up_to_with_policy(
                request,
                PinCheckPolicy::PinnedEpoch,
                None,
            )
            .await;
        assert!(pinned_outcome.is_err());
        assert!(sql_attempts.load(Ordering::Relaxed) >= 1);

        server.abort();
        Ok(())
    }
}
