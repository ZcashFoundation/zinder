//! Fresh wallet construction from one authenticated canonical replay scan.

use std::{
    ffi::OsString,
    fs,
    num::NonZeroU32,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use zinder_core::{
    BlockHeight, BlockId, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestVersion, Network, UnixTimestampMillis,
};
use zinder_rocksdb_bulk_load::{VariableValueSortDurations, VariableValueSortEvidence};
use zinder_store::{
    CanonicalReplayScan, CanonicalReplaySliceSource, CanonicalSequenceCheckpoint,
    CanonicalStoreError, CanonicalStoreReadyEvidence, ObservedCanonicalReplaySequence,
    RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_wallet_projection::{
    WalletCanonicalSourceIdentity, WalletProjectionAccumulator, WalletProjectionBuildAnchor,
    WalletProjectionBuildLease, WalletProjectionBuildLeaseRequest, WalletProjectionBuildOwner,
    WalletProjectionBuildPlan, WalletProjectionDigest, WalletProjectionFamilyRowCounts,
    WalletProjectionFencedEvidence, WalletProjectionReadyEvidence,
    WalletProjectionRetainedEventAnchor, WalletProjectionSourcePosition, WalletSettledFence,
    WalletUtxoSetSummary,
};

use crate::{
    RocksDbWalletBuildStore, RocksDbWalletError, RocksDbWalletFencedStore, RocksDbWalletStore,
    build_lock::WalletBuildLock,
    lease_renewal::{
        AppliedHeartbeat, BuildProgress, BuildSupervision, LeaseClock, LeaseRenewal,
        SystemLeaseClock, name_expired_phase,
    },
    projection_load::{
        DEFAULT_CANONICAL_SCAN_CHUNK_BLOCKS, PreparedWalletProjectionLoad, ReplayFence,
        WalletProjectionLoadConfig, verify_settled_prefix_replay,
        write_projection_ssts_from_source,
    },
    store::{
        MIN_ROWS_PER_SCAN_RANGE, PublishedWalletBuild, RocksDbWalletBuilder,
        WalletBuildPublication, WalletColdValidationConfig,
    },
};

const DEFAULT_BUILD_LEASE_DURATION_MILLIS: u64 = 60 * 60 * 1000;
const AUTOMATIC_ACCUMULATOR_HASHING_WORKERS_CEILING: u32 = 4;

/// Most accumulator hashing threads a wallet build uses.
///
/// Cold validation reads the primary output and address-transaction families
/// in at most this many key ranges each as well, so the setting also bounds
/// its threads. A build that asks for more is refused before it creates any
/// wallet state.
pub const MAX_ACCUMULATOR_HASHING_WORKERS: u32 = 64;
const BUILD_STAGE_DURATION_METRIC: &str = "zinder_wallet_projection_build_stage_duration_seconds";

/// Read-only canonical source sufficient for one fixed-tip wallet projection build.
///
/// Implementations expose only authenticated canonical replay, so projection
/// construction can use a process-local canonical secondary without access to
/// the canonical primary's mutation surface.
pub trait WalletProjectionReplaySource: Sync {
    /// Returns the immutable network admitted by this replay source.
    fn wallet_projection_network(&self) -> zinder_core::Network;

    /// Returns the authenticated canonical fence pinned before replay begins.
    fn wallet_projection_ready_evidence(&self) -> CanonicalStoreReadyEvidence;

    /// Opens the canonical replay scan used for the fixed-tip projection build.
    fn wallet_projection_scan(&self) -> Result<CanonicalReplayScan<'_>, CanonicalStoreError>;

    /// Returns a `Sync` slice source for concurrent height-chunk canonical
    /// replay scanning, or `None` to fall back to [`Self::wallet_projection_scan`].
    ///
    /// Settled-fence builds require a slice source and fail without one.
    fn wallet_projection_slice_source(&self) -> Option<CanonicalReplaySliceSource<'_>> {
        None
    }

    /// Returns the authenticated sequence checkpoint through one settled height.
    ///
    /// Implementations derive it from the canonical store's persisted settled
    /// checkpoints, never from rows the wallet has already read. This method
    /// has no default, so every implementor must provide it, including one
    /// that serves only READY builds; such an implementor may return
    /// [`CanonicalStoreError::SettledPrefixUnavailable`] for every height,
    /// which refuses settled-fence builds against it.
    fn wallet_projection_settled_prefix(
        &self,
        height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, CanonicalStoreError>;
}

/// Observable point at which a long-running fixed-tip build may renew its lease.
///
/// Most points are phase boundaries. The `InProgress` points repeat while a
/// long step runs, and only while that step records progress, so a healthy
/// step never outlasts its lease and a stalled one still does.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WalletBuildLeasePhase {
    /// The empty BUILDING store and initial lease are durable.
    Initialized,
    /// Canonical replay, sorting, and projection staging are running and
    /// making progress.
    CanonicalReplayInProgress,
    /// The authenticated canonical replay scan and staged rows are complete.
    CanonicalReplayComplete,
    /// Staged SST files are being ingested into the BUILDING store.
    ProjectionRowIngestionInProgress,
    /// Generated projection SSTs are durably ingested into the BUILDING store.
    ProjectionRowsLoaded,
    /// Cold row validation is running and making progress.
    ColdValidationInProgress,
    /// Independent cold validation has bound publishable READY or FENCED
    /// evidence.
    ColdValidationComplete,
    /// Last caller hook before the lease-guarded READY or FENCED publication.
    ///
    /// Callers that own the canonical writer should use
    /// [`validate_wallet_projection_pre_promotion_fence`] from this phase to
    /// reject a build whose pinned writer fence has advanced. The build also
    /// repeats that check after the heartbeat is durably applied.
    BeforePromotion,
}

impl WalletBuildLeasePhase {
    /// Names the build work that runs up to this point, for operator-facing errors.
    #[must_use]
    pub const fn running_phase(self) -> &'static str {
        match self {
            Self::Initialized => "store initialization",
            Self::CanonicalReplayInProgress | Self::CanonicalReplayComplete => {
                "canonical replay and projection staging"
            }
            Self::ProjectionRowIngestionInProgress | Self::ProjectionRowsLoaded => {
                "projection row ingestion"
            }
            Self::ColdValidationInProgress | Self::ColdValidationComplete => {
                "flush, cold reopen, and row validation"
            }
            Self::BeforePromotion => "publication",
        }
    }

    /// Returns whether this point repeats while a step runs, rather than
    /// marking the end of a phase.
    #[must_use]
    pub const fn is_in_progress(self) -> bool {
        matches!(
            self,
            Self::CanonicalReplayInProgress
                | Self::ProjectionRowIngestionInProgress
                | Self::ColdValidationInProgress
        )
    }
}

/// What a build asks its caller's heartbeat for at one lease point.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletBuildLeaseHeartbeatRequest {
    phase: WalletBuildLeasePhase,
    lease: WalletProjectionBuildLease,
    renewal_limit: Option<UnixTimestampMillis>,
}

impl WalletBuildLeaseHeartbeatRequest {
    /// Creates the request a build makes at a phase boundary, with no renewal
    /// limit.
    ///
    /// The build makes its own requests; a caller creates one to exercise its
    /// heartbeat callback directly, for example in a test.
    #[must_use]
    pub const fn at_boundary(
        phase: WalletBuildLeasePhase,
        lease: WalletProjectionBuildLease,
    ) -> Self {
        Self {
            phase,
            lease,
            renewal_limit: None,
        }
    }

    /// Creates the request a build makes while a step runs, limited to
    /// `renewal_limit`.
    ///
    /// The build makes its own requests; a caller creates one to exercise its
    /// heartbeat callback directly, for example in a test.
    #[must_use]
    pub const fn during_step(
        phase: WalletBuildLeasePhase,
        lease: WalletProjectionBuildLease,
        renewal_limit: UnixTimestampMillis,
    ) -> Self {
        Self {
            phase,
            lease,
            renewal_limit: Some(renewal_limit),
        }
    }

    /// Returns the build point that asks.
    #[must_use]
    pub const fn phase(self) -> WalletBuildLeasePhase {
        self.phase
    }

    /// Returns the build lease as the build holds it now.
    #[must_use]
    pub const fn lease(self) -> WalletProjectionBuildLease {
        self.lease
    }

    /// Returns the latest expiry the build accepts from this heartbeat.
    ///
    /// While a step runs, the build asks only when it owes a renewal, and the
    /// limit is one lease duration past a clock reading taken before the
    /// step's latest recorded progress. The build cuts a longer renewal back to
    /// the limit; a caller that renews leases of its own beside the build
    /// lease cuts them back the same way, with [`Self::bounded_expiry`]. A
    /// phase boundary has no limit.
    #[must_use]
    pub const fn renewal_limit(self) -> Option<UnixTimestampMillis> {
        self.renewal_limit
    }

    /// Returns `desired`, cut back to [`Self::renewal_limit`] when there is one.
    #[must_use]
    pub fn bounded_expiry(self, desired: UnixTimestampMillis) -> UnixTimestampMillis {
        self.renewal_limit
            .map_or(desired, |limit| desired.min(limit))
    }
}

/// Caller-observed clock and optional extension for a build-lease heartbeat.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletBuildLeaseHeartbeat {
    now: UnixTimestampMillis,
    renew_until: Option<UnixTimestampMillis>,
}

/// Explicit lease input for one fixed-tip build invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletProjectionBuildLeaseExecution {
    lease_request: WalletProjectionBuildLeaseRequest,
    initial_now: UnixTimestampMillis,
}

impl WalletProjectionBuildLeaseExecution {
    /// Binds the lease request and caller-observed initial clock to one build.
    #[must_use]
    pub const fn new(
        lease_request: WalletProjectionBuildLeaseRequest,
        initial_now: UnixTimestampMillis,
    ) -> Self {
        Self {
            lease_request,
            initial_now,
        }
    }

    /// Returns the initial durable ownership request.
    #[must_use]
    pub const fn lease_request(self) -> WalletProjectionBuildLeaseRequest {
        self.lease_request
    }

    /// Returns the caller-observed time used for initial acquisition.
    #[must_use]
    pub const fn initial_now(self) -> UnixTimestampMillis {
        self.initial_now
    }

    /// Returns how long the build asked its lease to last from the initial clock.
    ///
    /// While a step runs, the build checks for progress four times per
    /// duration and renews the lease to at most this duration past its last
    /// check before the progress it saw.
    pub(crate) const fn requested_lease_duration(self) -> Duration {
        Duration::from_millis(
            self.lease_request
                .expires_at()
                .value()
                .saturating_sub(self.initial_now.value()),
        )
    }
}

impl WalletBuildLeaseHeartbeat {
    /// Records the caller's current time without changing the durable expiry.
    #[must_use]
    pub const fn at(now: UnixTimestampMillis) -> Self {
        Self {
            now,
            renew_until: None,
        }
    }

    /// Records the caller's time and an explicit new expiry to persist atomically.
    #[must_use]
    pub const fn renew(now: UnixTimestampMillis, renew_until: UnixTimestampMillis) -> Self {
        Self {
            now,
            renew_until: Some(renew_until),
        }
    }

    /// Returns the caller-observed current time.
    #[must_use]
    pub const fn now(self) -> UnixTimestampMillis {
        self.now
    }

    /// Returns the optional requested durable expiry extension.
    #[must_use]
    pub const fn renew_until(self) -> Option<UnixTimestampMillis> {
        self.renew_until
    }

    /// Cuts the requested extension back to `limit`.
    pub(crate) fn bounded_to(self, limit: UnixTimestampMillis) -> Self {
        Self {
            now: self.now,
            renew_until: self.renew_until.map(|renew_until| renew_until.min(limit)),
        }
    }
}

/// Renews a lease to `lease_duration` past `now`, the duration it was acquired for.
fn default_build_lease_heartbeat(
    now: UnixTimestampMillis,
    current_expires_at: UnixTimestampMillis,
    lease_duration: Duration,
) -> WalletBuildLeaseHeartbeat {
    let desired_expires_at = now
        .value()
        .saturating_add(u64::try_from(lease_duration.as_millis()).unwrap_or(u64::MAX));
    let renew_until = UnixTimestampMillis::new(
        desired_expires_at.max(current_expires_at.value().saturating_add(1)),
    );
    if renew_until <= current_expires_at {
        WalletBuildLeaseHeartbeat::at(now)
    } else {
        WalletBuildLeaseHeartbeat::renew(now, renew_until)
    }
}

impl WalletProjectionReplaySource for RocksDbCanonicalStore {
    fn wallet_projection_network(&self) -> zinder_core::Network {
        self.network()
    }

    fn wallet_projection_ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        self.ready_evidence()
    }

    fn wallet_projection_scan(&self) -> Result<CanonicalReplayScan<'_>, CanonicalStoreError> {
        self.scan_canonical_replay()
    }

    fn wallet_projection_slice_source(&self) -> Option<CanonicalReplaySliceSource<'_>> {
        Some(self.canonical_replay_slice_source())
    }

    fn wallet_projection_settled_prefix(
        &self,
        height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, CanonicalStoreError> {
        self.settled_prefix_checkpoint(height)
    }
}

impl WalletProjectionReplaySource for RocksDbCanonicalSecondary {
    fn wallet_projection_network(&self) -> zinder_core::Network {
        self.network()
    }

    fn wallet_projection_ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        self.ready_evidence()
    }

    fn wallet_projection_scan(&self) -> Result<CanonicalReplayScan<'_>, CanonicalStoreError> {
        self.scan_canonical_replay()
    }

    fn wallet_projection_slice_source(&self) -> Option<CanonicalReplaySliceSource<'_>> {
        Some(self.canonical_replay_slice_source())
    }

    fn wallet_projection_settled_prefix(
        &self,
        height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, CanonicalStoreError> {
        self.settled_prefix_checkpoint(height)
    }
}

/// Verifies that a canonical source still matches a build lease immediately before publication.
///
/// Invoke this from the [`WalletBuildLeasePhase::BeforePromotion`] heartbeat
/// when the caller can query the canonical writer's current fence. A lease
/// pinned to a canonical source requires the source's exact READY fence. A
/// lease pinned to a settled fence requires only that the source still
/// attests that settled prefix, so a canonical tip that advanced during the
/// build passes. A mismatch rejects publication before the wallet control
/// record changes.
///
/// The check reads only `canonical_store`. When that is a pinned secondary,
/// it proves the fence against the pinned view, not the current writer.
pub fn validate_wallet_projection_pre_promotion_fence<Source>(
    canonical_store: &Source,
    lease: WalletProjectionBuildLease,
) -> Result<(), RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
{
    if canonical_store.wallet_projection_network() != lease.network() {
        return Err(RocksDbWalletError::NetworkMismatch {
            expected: lease.network(),
            observed: canonical_store.wallet_projection_network(),
        });
    }
    let ready = canonical_store.wallet_projection_ready_evidence();
    validate_canonical_schema(&ready)?;
    match lease.pinned_anchor() {
        WalletProjectionBuildAnchor::CanonicalSource { source, .. } => {
            if canonical_source_identity(&ready) != source {
                return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
                    reason: "canonical source changed before wallet READY promotion",
                });
            }
            Ok(())
        }
        WalletProjectionBuildAnchor::SettledFence(fence) => {
            validate_wallet_settled_fence(canonical_store, lease.network(), fence)
        }
        _ => Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
            reason: "unsupported projection build anchor",
        }),
    }
}

/// Explicit resource limits for one production external wallet build.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RocksDbWalletBuildOptions {
    /// Bounded resources applied to the wallet `RocksDB` instance.
    pub resource_budget: RocksDbResourceBudget,
    /// Accounted memory ceiling for the outpoint event sorter.
    pub max_outpoint_sort_memory_bytes: u64,
    /// Accounted memory ceiling applied to the address-unspent sorter and
    /// minimum floor for the address-transaction sorter (which may recycle up
    /// to half of `max_outpoint_sort_memory_bytes` once `outpoint_sorter` has
    /// flushed and freed its buffers).
    pub max_secondary_sort_memory_bytes_per_sorter: u64,
    /// Temporary-run byte ceiling applied independently to each external sorter.
    pub max_temporary_file_bytes_per_sorter: u64,
    /// Target logical key-and-value bytes per generated SST file.
    pub sst_target_logical_bytes: u64,
    /// Accounted memory ceiling for the retained reorg-undo suffix.
    pub max_accounted_reorg_undo_bytes: u64,
    /// Number of exact tip undo records retained for reorg handling.
    pub supported_reorg_depth: u32,
    /// Threads that hash wallet rows into the projection accumulator and the
    /// UTXO set commitment, scan the settled canonical replay in height chunks,
    /// and read output and address-transaction families back during cold
    /// validation.
    ///
    /// One runs all work on the build's own thread. More scan settled canonical
    /// replay chunks in parallel into sharded outpoint sorters (splitting
    /// `max_outpoint_sort_memory_bytes` across workers while sharing
    /// `max_temporary_file_bytes_per_sorter`), hash bounded batches of rows on
    /// that many threads while the build thread drains the sorters and writes
    /// SST files, and read the unspent and spent output families and the
    /// address-transaction family back in up to this many hash-prefix key
    /// ranges at once.
    /// The published rows, sequence digest, and accumulators do not change. At
    /// most [`MAX_ACCUMULATOR_HASHING_WORKERS`].
    pub accumulator_hashing_workers: NonZeroU32,
}

impl RocksDbWalletBuildOptions {
    /// Small deterministic limits for unit and deployment-smoke fixtures.
    ///
    /// They hash on two threads, so fixtures cover the parallel path.
    #[must_use]
    pub const fn for_local_tests() -> Self {
        Self {
            resource_budget: RocksDbResourceBudget::for_local_tests(),
            max_outpoint_sort_memory_bytes: 16 * 1024 * 1024,
            max_secondary_sort_memory_bytes_per_sorter: 16 * 1024 * 1024,
            max_temporary_file_bytes_per_sorter: 256 * 1024 * 1024,
            sst_target_logical_bytes: 1024 * 1024,
            max_accounted_reorg_undo_bytes: 16 * 1024 * 1024,
            supported_reorg_depth: 100,
            accumulator_hashing_workers: NonZeroU32::MIN.saturating_add(1),
        }
    }

    /// Returns one accumulator hashing thread per logical CPU this process
    /// may use, at most 4, or one thread when the count cannot be detected.
    ///
    /// Beyond about three workers the build thread, which decodes, sorts, and
    /// writes every row, limits the drains instead of hashing.
    #[must_use]
    pub fn automatic_accumulator_hashing_workers() -> NonZeroU32 {
        accumulator_hashing_workers_for(
            std::thread::available_parallelism()
                .ok()
                .and_then(|cpus| NonZeroU32::new(u32::try_from(cpus.get()).unwrap_or(u32::MAX))),
        )
    }
}

fn accumulator_hashing_workers_for(detected_logical_cpus: Option<NonZeroU32>) -> NonZeroU32 {
    let ceiling =
        NonZeroU32::new(AUTOMATIC_ACCUMULATOR_HASHING_WORKERS_CEILING).unwrap_or(NonZeroU32::MIN);
    detected_logical_cpus.map_or(NonZeroU32::MIN, |cpus| cpus.min(ceiling))
}

/// Wall-clock duration of each family scan inside cold validation.
///
/// Cold validation reads every durable row once, in stored key order. The
/// primary output, address-index, and address-transaction scans run
/// concurrently, so their three durations overlap: each is the wall time of
/// its own scan, and `concurrent_family_readback` is the wall time of all
/// three together. The primary output and address-transaction scans each read
/// their hash-prefix key ranges concurrently, and each duration covers all of
/// them. The reorg-undo scan runs after them.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WalletColdValidationPhaseDurations {
    /// Merged scan of the unspent and spent primary output families.
    pub primary_output_scan: Duration,
    /// Scan of the address-unspent index and address-balance families.
    pub address_index_and_balance_readback: Duration,
    /// Scan of the address-transaction family.
    pub address_transaction_readback: Duration,
    /// Wall time of the three concurrent family scans above, start to last join.
    pub concurrent_family_readback: Duration,
    /// Scan of the retained reorg-undo suffix.
    pub reorg_undo_readback: Duration,
}

/// Steps of [`WalletBuildPhaseDurations::secondary_row_derivation`].
///
/// The address-unspent index/balance derivation and the address-transaction
/// history derivation run sequentially when `accumulator_hashing_workers` is 1
/// and concurrently when it is above 1; [`Self::reorg_undo_write`] runs after
/// address-transaction derivation finishes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WalletSecondaryRowDerivationPhaseDurations {
    /// Final sort of the address-unspent index rows.
    pub address_index_sort: Duration,
    /// Address-unspent index and address-balance rows drained into SST files.
    pub address_index_drain: Duration,
    /// Final sort of the address-transaction rows.
    pub address_transaction_sort: Duration,
    /// Address-transaction rows deduplicated and drained into SST files.
    pub address_transaction_drain: Duration,
    /// Wall time spent sorting and draining address-index, address-balance, and
    /// address-transaction rows.
    pub concurrent_address_derivation: Duration,
    /// Retained reorg-undo rows encoded and written to SST files.
    pub reorg_undo_write: Duration,
}

/// Wall time spent inside the ordered SST writers, by the phase that drove them.
///
/// Each value covers row encoding, file rotation, and the final file close,
/// and is part of the phase named on its field.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WalletSstWriteDurations {
    /// Unspent and spent output writers, inside
    /// [`WalletBuildPhaseDurations::outpoint_merge`].
    pub primary_outputs: Duration,
    /// Address-unspent index and address-balance writers, inside
    /// [`WalletSecondaryRowDerivationPhaseDurations::address_index_drain`].
    pub address_index_and_balance: Duration,
    /// Address-transaction writer, inside
    /// [`WalletSecondaryRowDerivationPhaseDurations::address_transaction_drain`].
    pub address_transaction: Duration,
    /// Reorg-undo writer, inside
    /// [`WalletSecondaryRowDerivationPhaseDurations::reorg_undo_write`].
    pub reorg_undo: Duration,
}

/// Sequential steps of [`WalletBuildPhaseDurations::flush_and_cold_reopen`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WalletColdReopenPhaseDurations {
    /// Blocking memtable flush, WAL sync, and close of the BUILDING store.
    pub flush_and_close: Duration,
    /// Reopen of the closed store and its identity and control checks.
    pub cold_reopen: Duration,
}

/// Wall-clock duration of each observable fresh-build phase.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WalletBuildPhaseDurations {
    /// Fresh path creation and durable BUILDING publication.
    pub store_initialization: Duration,
    /// Authenticated canonical replay scan, event staging, and block-hash SST flush.
    pub canonical_scan: Duration,
    /// External run finalization and merge for outpoint events.
    pub outpoint_sort: Duration,
    /// Ordered output/spend merge and primary-family SST writes.
    pub outpoint_merge: Duration,
    /// Secondary sorting, deduplication, balances, history, and retained undo.
    pub secondary_row_derivation: Duration,
    /// Breakdown of `secondary_row_derivation` into its sequential steps.
    pub secondary_row_derivation_phases: WalletSecondaryRowDerivationPhaseDurations,
    /// SST writer time inside `outpoint_merge` and the secondary steps.
    pub sst_write: WalletSstWriteDurations,
    /// Row-count and full order-independent accumulator finalization.
    pub logical_evidence: Duration,
    /// External SST ingestion into the unpublished BUILDING store.
    pub row_load: Duration,
    /// Blocking flush, close, and cold BUILDING reopen.
    pub flush_and_cold_reopen: Duration,
    /// Breakdown of `flush_and_cold_reopen` into close and reopen.
    pub flush_and_cold_reopen_phases: WalletColdReopenPhaseDurations,
    /// Digest and row-count readback against the candidate READY evidence.
    pub cold_validation: Duration,
    /// Breakdown of `cold_validation` by scanned row family.
    pub cold_validation_phases: WalletColdValidationPhaseDurations,
    /// Synchronous READY control publication and readback.
    pub ready_publication: Duration,
    /// Complete call duration.
    pub total: Duration,
}

/// Measured evidence from one completed fixed-tip wallet build.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RocksDbWalletBuildReport {
    /// Exact canonical epoch, tip, and event sequence represented by the store.
    pub source_position: WalletProjectionSourcePosition,
    /// Authenticated digest of every canonical facts row through the source tip.
    pub source_sequence_digest: CanonicalBlockFactsSequenceDigest,
    /// Canonical settled tip that bounds the retained undo suffix.
    pub settled_tip: BlockId,
    /// Digest of all six logical wallet row families.
    pub projection_digest: WalletProjectionDigest,
    /// Full durable row accumulator from which `projection_digest` is derived.
    pub projection_accumulator: WalletProjectionAccumulator,
    /// Exact row counts published by READY.
    pub row_counts: WalletProjectionFamilyRowCounts,
    /// Exact current transparent UTXO aggregate.
    pub utxo_summary: WalletUtxoSetSummary,
    /// Canonical blocks consumed by the single replay scan.
    pub scanned_block_count: u64,
    /// Canonical transactions inspected by the replay scan.
    pub scanned_transaction_count: u64,
    /// Transparent outputs staged for the outpoint merge.
    pub staged_output_count: u64,
    /// Non-coinbase transparent spends staged for the outpoint merge.
    pub staged_spend_count: u64,
    /// Historical canonical-store prevout reads; version 1 requires zero.
    pub historical_prevout_read_count: u64,
    /// Exact bounded-work evidence for the outpoint event sorter.
    pub outpoint_sort: VariableValueSortEvidence,
    /// Exact bounded-work evidence for the address-unspent secondary sorter.
    pub address_index_sort: VariableValueSortEvidence,
    /// Exact bounded-work evidence for the address-history secondary sorter.
    pub address_transaction_sort: VariableValueSortEvidence,
    /// Run spill, final flush, and merge time of the outpoint event sorter.
    pub outpoint_sort_durations: VariableValueSortDurations,
    /// Run spill, final flush, and merge time of the address-unspent sorter.
    pub address_index_sort_durations: VariableValueSortDurations,
    /// Run spill, final flush, and merge time of the address-history sorter.
    pub address_transaction_sort_durations: VariableValueSortDurations,
    /// Highest explicitly accounted retained reorg-undo footprint.
    pub peak_accounted_reorg_undo_bytes: u64,
    /// Caller-supplied retained reorg-undo ceiling.
    pub max_accounted_reorg_undo_bytes: u64,
    /// Highest accounted cold-validation reorg-undo suffix footprint.
    pub cold_validation_peak_accounted_reorg_undo_bytes: u64,
    /// Caller-supplied cold-validation reorg-undo suffix ceiling.
    pub cold_validation_max_accounted_reorg_undo_bytes: u64,
    /// Logical durable key and value bytes emitted across all six families.
    pub logical_row_bytes: u64,
    /// Physical bytes occupied by all generated SST files before ingestion.
    pub sst_file_bytes: u64,
    /// Number of generated SST files ingested into the BUILDING store.
    pub sst_file_count: u64,
    /// Random point reads performed by cold validation.
    pub cold_validation_random_read_count: u64,
    /// Phase-level wall-clock timings.
    pub phase_durations: WalletBuildPhaseDurations,
}

/// One named, non-overlapping stage of a fresh wallet build.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletBuildStageDuration {
    /// Stable stage name, also the `stage` label of the build-stage histogram.
    pub stage: &'static str,
    /// Wall time spent in the stage.
    pub duration: Duration,
}

impl RocksDbWalletBuildReport {
    /// Returns the exact source identity required to reopen this wallet store.
    #[must_use]
    pub const fn canonical_source_identity(&self) -> WalletCanonicalSourceIdentity {
        WalletCanonicalSourceIdentity::new(
            self.source_position,
            self.source_sequence_digest,
            self.settled_tip,
        )
    }

    /// Returns the build's non-overlapping stages in execution order.
    ///
    /// Sorter run spills and SST writer time are taken out of the phase they
    /// ran inside and reported as stages of their own, so no interval counts
    /// twice and the sum never exceeds [`WalletBuildPhaseDurations::total`].
    /// The difference from the total is untimed bookkeeping between stages.
    /// The three concurrent cold-validation family scans form one stage, their
    /// combined wall time.
    #[must_use]
    pub fn stage_durations(&self) -> Vec<WalletBuildStageDuration> {
        build_stage_durations(
            &self.phase_durations,
            self.outpoint_sort_durations.initial_run_spill,
            self.address_index_sort_durations.initial_run_spill,
            self.address_transaction_sort_durations.initial_run_spill,
        )
    }
}

/// Splits sorter run spills out of the phases they ran inside, so no interval
/// counts twice.
fn build_stage_durations(
    phases: &WalletBuildPhaseDurations,
    outpoint_spill: Duration,
    address_index_spill: Duration,
    address_transaction_spill: Duration,
) -> Vec<WalletBuildStageDuration> {
    let secondary = phases.secondary_row_derivation_phases;
    let sst_write = phases.sst_write;
    let reopen = phases.flush_and_cold_reopen_phases;
    let validation = phases.cold_validation_phases;
    let outpoint_drain = phases
        .outpoint_merge
        .saturating_sub(sst_write.primary_outputs)
        .saturating_sub(address_index_spill)
        .saturating_sub(address_transaction_spill);
    [
        ("store_initialization", phases.store_initialization),
        (
            "canonical_scan",
            phases.canonical_scan.saturating_sub(outpoint_spill),
        ),
        ("outpoint_run_spill", outpoint_spill),
        ("outpoint_sort", phases.outpoint_sort),
        ("outpoint_drain", outpoint_drain),
        ("primary_sst_write", sst_write.primary_outputs),
        ("address_index_run_spill", address_index_spill),
        ("address_transaction_run_spill", address_transaction_spill),
        (
            "secondary_address_derivation",
            secondary.concurrent_address_derivation,
        ),
        ("reorg_undo_write", secondary.reorg_undo_write),
        ("logical_evidence", phases.logical_evidence),
        ("row_load", phases.row_load),
        ("flush_and_close", reopen.flush_and_close),
        ("cold_reopen", reopen.cold_reopen),
        (
            "cold_validation_family_readback",
            validation.concurrent_family_readback,
        ),
        (
            "cold_validation_reorg_undo_readback",
            validation.reorg_undo_readback,
        ),
        ("ready_publication", phases.ready_publication),
    ]
    .into_iter()
    .map(|(stage, duration)| WalletBuildStageDuration { stage, duration })
    .collect()
}

/// Records each completed build stage once in the build-stage histogram.
fn record_build_stage_durations(stages: &[WalletBuildStageDuration]) {
    for stage in stages {
        metrics::histogram!(BUILD_STAGE_DURATION_METRIC, "stage" => stage.stage)
            .record(stage.duration.as_secs_f64());
    }
}

/// Ready store and its measured fresh-build evidence.
pub struct RocksDbWalletBuildOutcome {
    /// Admitted READY wallet store, usable immediately by the caller.
    pub store: RocksDbWalletStore,
    /// Exact logical, physical, and timing evidence from construction.
    pub report: RocksDbWalletBuildReport,
}

/// Measured evidence from one completed settled-fence wallet build.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RocksDbWalletFencedBuildReport {
    /// Authenticated settled prefix the published store projects.
    pub fence: WalletSettledFence,
    /// Digest of all wallet row families.
    pub projection_digest: WalletProjectionDigest,
    /// Exact row counts published by FENCED.
    pub row_counts: WalletProjectionFamilyRowCounts,
    /// Exact current transparent UTXO aggregate.
    pub utxo_summary: WalletUtxoSetSummary,
    /// Canonical blocks consumed by the replay scan.
    pub scanned_block_count: u64,
    /// Logical durable key and value bytes emitted across all families.
    pub logical_row_bytes: u64,
    /// Phase-level wall-clock timings. `ready_publication` times the FENCED
    /// publication.
    pub phase_durations: WalletBuildPhaseDurations,
}

/// FENCED store and its measured fresh-build evidence.
pub struct RocksDbWalletFencedBuildOutcome {
    /// Published FENCED wallet store, owned by the caller for advancing.
    pub store: RocksDbWalletFencedStore,
    /// Exact logical and timing evidence from construction.
    pub report: RocksDbWalletFencedBuildReport,
}

/// Exact durable capability that must be cleared when an unpublished build fails.
///
/// The cleanup intentionally reopens through [`RocksDbWalletBuildStore`] and
/// delegates authorization to its compare-exact lease boundary. A stale owner,
/// generation, or expiry therefore cannot clear a lease acquired by another
/// build after a recovery race.
pub(crate) struct FailedWalletBuildLeaseCleanup {
    wallet_path: PathBuf,
    network: Network,
    resource_budget: RocksDbResourceBudget,
    lease: Option<WalletProjectionBuildLease>,
    now: UnixTimestampMillis,
}

impl FailedWalletBuildLeaseCleanup {
    pub(crate) fn new(
        wallet_path: &Path,
        network: Network,
        resource_budget: RocksDbResourceBudget,
        now: UnixTimestampMillis,
    ) -> Self {
        Self {
            wallet_path: wallet_path.to_path_buf(),
            network,
            resource_budget,
            lease: None,
            now,
        }
    }

    pub(crate) fn arm(&mut self, lease: WalletProjectionBuildLease, now: UnixTimestampMillis) {
        self.lease = Some(lease);
        self.now = now;
    }

    fn disarm(&mut self) {
        self.lease = None;
    }

    fn release_after_error(&mut self) -> Result<(), RocksDbWalletError> {
        let Some(lease) = self.lease.take() else {
            return Ok(());
        };
        let build_store = match RocksDbWalletBuildStore::open(
            &self.wallet_path,
            self.network,
            self.resource_budget,
        ) {
            Ok(build_store) => build_store,
            // A concurrent successful publication has already consumed the
            // lease. Never attempt a recovery mutation against READY state.
            Err(RocksDbWalletError::StoreNotReady { .. }) => return Ok(()),
            Err(error) => return Err(error),
        };
        match build_store.release_lease(lease, self.now) {
            // An expired lease no longer blocks discard/retry. The remaining
            // variants prove that a different owner or generation now owns
            // the control record, so this failed build must not clear it.
            Ok(())
            | Err(
                RocksDbWalletError::WalletProjectionBuildLeaseExpired { .. }
                | RocksDbWalletError::WalletProjectionBuildLeaseMissing
                | RocksDbWalletError::WalletProjectionBuildLeaseOwnerMismatch { .. }
                | RocksDbWalletError::WalletProjectionBuildLeaseGenerationMismatch { .. }
                | RocksDbWalletError::WalletProjectionBuildLeaseCanonicalAnchorMismatch { .. },
            ) => Ok(()),
            Err(error) => Err(error),
        }
    }
}

pub(crate) fn finish_failed_wallet_build<T>(
    cleanup: &mut FailedWalletBuildLeaseCleanup,
    build_error: RocksDbWalletError,
) -> Result<T, RocksDbWalletError> {
    match cleanup.release_after_error() {
        Ok(()) => Err(build_error),
        Err(cleanup_error) => Err(RocksDbWalletError::BuildLeaseCleanup {
            build_error: Box::new(build_error),
            cleanup_error: Box::new(cleanup_error),
        }),
    }
}

/// Builds and publishes a fresh wallet store at one canonical fence.
///
/// The target path must not exist. Staging and initialization siblings that a
/// crashed build left beside an absent target are removed first, under a
/// process-lifetime lock that refuses a concurrent build or discard of the same
/// path. Any failure leaves only a non-queryable BUILDING target; staging
/// artifacts owned by this invocation are removed on every return path.
#[allow(
    clippy::too_many_lines,
    reason = "the public orchestrator keeps phase timing and publication evidence in one order"
)]
pub fn build_wallet_from_canonical<Source>(
    canonical_store: &Source,
    wallet_path: impl AsRef<Path>,
    options: RocksDbWalletBuildOptions,
) -> Result<RocksDbWalletBuildOutcome, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
{
    let canonical_ready = canonical_store.wallet_projection_ready_evidence();
    let source_identity = canonical_source_identity(&canonical_ready);
    let now = UnixTimestampMillis::now();
    let lease_request = WalletProjectionBuildLeaseRequest::new(
        default_build_owner(now),
        source_identity,
        WalletProjectionRetainedEventAnchor::new(canonical_ready.visible_event_sequence),
        UnixTimestampMillis::new(
            now.value()
                .saturating_add(DEFAULT_BUILD_LEASE_DURATION_MILLIS),
        ),
    );
    build_wallet_from_canonical_with_lease(
        canonical_store,
        wallet_path,
        options,
        lease_request,
        now,
    )
}

/// Builds and publishes a fresh wallet store under an explicit durable lease.
///
/// The request pins the exact canonical fence the finished projection must
/// reproduce. The build refuses a stale request before any projection rows are
/// admitted, and READY publication consumes the same active lease atomically.
pub fn build_wallet_from_canonical_with_lease<Source>(
    canonical_store: &Source,
    wallet_path: impl AsRef<Path>,
    options: RocksDbWalletBuildOptions,
    lease_request: WalletProjectionBuildLeaseRequest,
    now: UnixTimestampMillis,
) -> Result<RocksDbWalletBuildOutcome, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
{
    let execution = WalletProjectionBuildLeaseExecution::new(lease_request, now);
    let mut default_heartbeat = default_heartbeat_for(execution);
    build_wallet_from_canonical_with_lease_and_heartbeat(
        canonical_store,
        wallet_path,
        options,
        execution,
        &mut default_heartbeat,
    )
}

/// Returns the heartbeat the convenience builds use: at every lease point it
/// renews to the lease duration the build requested, past the wall clock.
fn default_heartbeat_for(
    execution: WalletProjectionBuildLeaseExecution,
) -> impl FnMut(WalletBuildLeaseHeartbeatRequest) -> Result<WalletBuildLeaseHeartbeat, RocksDbWalletError>
{
    let lease_duration = execution.requested_lease_duration();
    move |request: WalletBuildLeaseHeartbeatRequest| {
        Ok(default_build_lease_heartbeat(
            UnixTimestampMillis::now(),
            request.lease().expires_at(),
            lease_duration,
        ))
    }
}

/// Builds and publishes a fresh wallet store with caller-controlled lease heartbeats.
///
/// The callback runs at every [`WalletBuildLeasePhase`] boundary, and the build
/// applies the renewal it returns there without a limit. While canonical
/// replay, SST ingestion, or cold validation runs, the build checks for
/// recorded progress four times per requested lease duration. A check that
/// owes a renewal calls the callback, and the build renews to at most one lease
/// duration past its previous check, a time before the progress it saw. When
/// the callback renews each boundary to one lease duration past its clock
/// reading, as [`build_wallet_from_canonical_with_lease`] does, a build that
/// stops making progress loses its lease no later than one lease duration
/// after the later of its last recorded progress and its last phase boundary.
/// A step that records nothing, such as the flush and cold reopen before
/// validation or the final canonical fence check, must finish within about
/// three quarters of a duration.
///
/// While a step runs, a callback that returns [`WalletBuildLeaseHeartbeat::at`]
/// declines the renewal for now, and the build asks again for as long as the
/// current lease lasts. Each next attempt waits half the time left on the
/// lease after the previous one ends, at least five seconds and at most a
/// quarter of the requested duration, so a callback that can renew again
/// before the expiry keeps the build alive. A callback error stops renewals and
/// fails the build once the running step finishes. At a phase boundary, any
/// callback error fails the build at once.
///
/// The callback supplies the time used for lease admission and publication,
/// and may extend the lease without reopening the wallet primary while the
/// build owns it. It always runs on the calling thread. After the
/// [`WalletBuildLeasePhase::BeforePromotion`] heartbeat and the final fence
/// check, the build adds the time it measured since it called that heartbeat
/// to the heartbeat's clock reading and publishes only if the persisted lease
/// is still active at that time.
pub fn build_wallet_from_canonical_with_lease_and_heartbeat<Source, Heartbeat>(
    canonical_store: &Source,
    wallet_path: impl AsRef<Path>,
    options: RocksDbWalletBuildOptions,
    execution: WalletProjectionBuildLeaseExecution,
    heartbeat: &mut Heartbeat,
) -> Result<RocksDbWalletBuildOutcome, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
    Heartbeat: FnMut(
        WalletBuildLeaseHeartbeatRequest,
    ) -> Result<WalletBuildLeaseHeartbeat, RocksDbWalletError>,
{
    build_wallet_observing_progress(
        canonical_store,
        wallet_path,
        options,
        execution,
        (
            heartbeat,
            &BuildProgress::new(),
            &SystemLeaseClock::default(),
        ),
    )
}

/// Runs [`build_wallet_from_canonical_with_lease_and_heartbeat`] with the
/// build's progress counter and lease clock supplied by the caller.
pub(crate) fn build_wallet_observing_progress<Source, Heartbeat>(
    canonical_store: &Source,
    wallet_path: impl AsRef<Path>,
    options: RocksDbWalletBuildOptions,
    execution: WalletProjectionBuildLeaseExecution,
    observers: (&mut Heartbeat, &BuildProgress, &dyn LeaseClock),
) -> Result<RocksDbWalletBuildOutcome, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
    Heartbeat: FnMut(
        WalletBuildLeaseHeartbeatRequest,
    ) -> Result<WalletBuildLeaseHeartbeat, RocksDbWalletError>,
{
    if !matches!(
        execution.lease_request().pinned_anchor(),
        WalletProjectionBuildAnchor::CanonicalSource { .. }
    ) {
        return Err(
            RocksDbWalletError::WalletProjectionBuildLeaseCanonicalAnchorMismatch {
                reason: "a READY build requires a lease pinned to the canonical source",
            },
        );
    }
    match build_fresh_wallet(
        canonical_store,
        wallet_path.as_ref(),
        options,
        execution,
        observers,
    )? {
        FreshBuildOutcome::Ready(outcome) => Ok(outcome),
        FreshBuildOutcome::Fenced(_) => Err(RocksDbWalletError::AdmissionChanged {
            reason: "a canonical-source build published FENCED state",
        }),
    }
}

/// Builds a fresh wallet store that projects one settled canonical prefix.
///
/// `fence_height` must be at or below the canonical settled tip. The canonical
/// store authenticates the prefix through that height from its persisted
/// settled checkpoints, and the build publishes a FENCED store: complete
/// through the fence but with no canonical epoch or chain event, so READY,
/// following, query, and recovery opens refuse it until
/// [`RocksDbWalletFencedStore::advance_to_ready`] records them. The target
/// path must not exist.
///
/// The build attests the fence against `canonical_store` alone, both before
/// it starts and before it publishes. A caller that passes a pinned canonical
/// secondary gets a fence attested by that pinned view, even if the
/// configured canonical store is replaced while the build runs. Admission
/// against the current canonical writer belongs to the caller, from the
/// [`WalletBuildLeasePhase::BeforePromotion`] heartbeat of
/// [`build_wallet_at_settled_fence_with_lease_and_heartbeat`]. Every later
/// [`RocksDbWalletFencedStore::open`] attests the fence again against the
/// canonical store it is given, so a fence the current store does not attest
/// is refused there.
pub fn build_wallet_at_settled_fence<Source>(
    canonical_store: &Source,
    wallet_path: impl AsRef<Path>,
    options: RocksDbWalletBuildOptions,
    fence_height: BlockHeight,
) -> Result<RocksDbWalletFencedBuildOutcome, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
{
    let fence = authenticate_settled_fence(canonical_store, fence_height)?;
    let now = UnixTimestampMillis::now();
    let lease_request = WalletProjectionBuildLeaseRequest::for_settled_fence(
        default_build_owner(now),
        fence,
        UnixTimestampMillis::new(
            now.value()
                .saturating_add(DEFAULT_BUILD_LEASE_DURATION_MILLIS),
        ),
    );
    let execution = WalletProjectionBuildLeaseExecution::new(lease_request, now);
    let mut default_heartbeat = default_heartbeat_for(execution);
    build_wallet_at_settled_fence_with_lease_and_heartbeat(
        canonical_store,
        wallet_path,
        options,
        execution,
        &mut default_heartbeat,
    )
}

/// Builds a FENCED wallet store under an explicit lease pinned to a settled fence.
///
/// The lease request must come from
/// [`WalletProjectionBuildLeaseRequest::for_settled_fence`] with a fence that
/// [`authenticate_settled_fence`] returned for this canonical store. The
/// heartbeat runs at the same lease points, renews under the same progress
/// limits, and fails the build the same way as for
/// [`build_wallet_from_canonical_with_lease_and_heartbeat`]. Before
/// publication the build checks that the canonical store still attests the
/// fence, so a canonical tip that advances while the build runs does not stop
/// it, and a changed settled prefix does. That attestation replays at most two
/// 4,096-block strides of canonical rows and records no progress, and the
/// build publishes only if the persisted lease is still active once it ends.
pub fn build_wallet_at_settled_fence_with_lease_and_heartbeat<Source, Heartbeat>(
    canonical_store: &Source,
    wallet_path: impl AsRef<Path>,
    options: RocksDbWalletBuildOptions,
    execution: WalletProjectionBuildLeaseExecution,
    heartbeat: &mut Heartbeat,
) -> Result<RocksDbWalletFencedBuildOutcome, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
    Heartbeat: FnMut(
        WalletBuildLeaseHeartbeatRequest,
    ) -> Result<WalletBuildLeaseHeartbeat, RocksDbWalletError>,
{
    build_wallet_at_settled_fence_observing_progress(
        canonical_store,
        wallet_path,
        options,
        execution,
        (
            heartbeat,
            &BuildProgress::new(),
            &SystemLeaseClock::default(),
        ),
    )
}

/// Runs [`build_wallet_at_settled_fence_with_lease_and_heartbeat`] with the
/// build's progress counter and lease clock supplied by the caller.
pub(crate) fn build_wallet_at_settled_fence_observing_progress<Source, Heartbeat>(
    canonical_store: &Source,
    wallet_path: impl AsRef<Path>,
    options: RocksDbWalletBuildOptions,
    execution: WalletProjectionBuildLeaseExecution,
    observers: (&mut Heartbeat, &BuildProgress, &dyn LeaseClock),
) -> Result<RocksDbWalletFencedBuildOutcome, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
    Heartbeat: FnMut(
        WalletBuildLeaseHeartbeatRequest,
    ) -> Result<WalletBuildLeaseHeartbeat, RocksDbWalletError>,
{
    if !matches!(
        execution.lease_request().pinned_anchor(),
        WalletProjectionBuildAnchor::SettledFence(_)
    ) {
        return Err(
            RocksDbWalletError::WalletProjectionBuildLeaseCanonicalAnchorMismatch {
                reason: "a settled-fence build requires a lease pinned to a settled fence",
            },
        );
    }
    match build_fresh_wallet(
        canonical_store,
        wallet_path.as_ref(),
        options,
        execution,
        observers,
    )? {
        FreshBuildOutcome::Fenced(outcome) => Ok(outcome),
        FreshBuildOutcome::Ready(_) => Err(RocksDbWalletError::AdmissionChanged {
            reason: "a settled-fence build published READY state",
        }),
    }
}

/// Returns the canonical store's authenticated settled prefix through `height`.
///
/// The fence names the block at `height` and the ordered digest of every
/// retained block through it. `height` must be at or below the canonical
/// settled tip.
pub fn authenticate_settled_fence<Source>(
    canonical_store: &Source,
    height: BlockHeight,
) -> Result<WalletSettledFence, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
{
    validate_canonical_schema(&canonical_store.wallet_projection_ready_evidence())?;
    let checkpoint = canonical_store
        .wallet_projection_settled_prefix(height)
        .map_err(|source| RocksDbWalletError::CanonicalReplay { source })?;
    Ok(settled_fence_from_checkpoint(checkpoint))
}

/// Verifies that a canonical store still attests one wallet settled fence.
///
/// The canonical store must be on `network`, have settled at least through
/// the fence, and derive the same block and sequence digest at the fence
/// height from its persisted settled checkpoints. A canonical tip that
/// advanced since the fence was recorded passes. A rebuilt or replaced
/// canonical history fails with [`RocksDbWalletError::SettledFenceMismatch`].
/// A canonical view that has not settled through the fence yet fails with
/// [`RocksDbWalletError::SettledFenceNotYetSettled`] and may pass after it
/// catches up.
pub fn validate_wallet_settled_fence<Source>(
    canonical_store: &Source,
    network: Network,
    fence: WalletSettledFence,
) -> Result<(), RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
{
    authenticated_settled_checkpoint(canonical_store, network, fence).map(|_| ())
}

/// Returns the canonical checkpoint that attests `fence`, or refuses it.
pub(crate) fn authenticated_settled_checkpoint<Source>(
    canonical_store: &Source,
    network: Network,
    fence: WalletSettledFence,
) -> Result<CanonicalSequenceCheckpoint, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
{
    if canonical_store.wallet_projection_network() != network {
        return Err(RocksDbWalletError::NetworkMismatch {
            expected: network,
            observed: canonical_store.wallet_projection_network(),
        });
    }
    validate_canonical_schema(&canonical_store.wallet_projection_ready_evidence())?;
    let checkpoint = match canonical_store.wallet_projection_settled_prefix(fence.through().height)
    {
        Ok(checkpoint) => checkpoint,
        Err(CanonicalStoreError::SettledPrefixUnavailable {
            first_retained_height,
            settled_tip_height,
            ..
        }) => {
            // Only a fence below the retained history proves a different
            // canonical store; a view that has not settled through it may
            // still catch up.
            return Err(if fence.through().height < first_retained_height {
                RocksDbWalletError::SettledFenceMismatch {
                    fence_height: fence.through().height.value(),
                }
            } else {
                RocksDbWalletError::SettledFenceNotYetSettled {
                    fence_height: fence.through().height.value(),
                    canonical_settled_height: settled_tip_height.value(),
                }
            });
        }
        Err(source) => return Err(RocksDbWalletError::CanonicalReplay { source }),
    };
    if settled_fence_from_checkpoint(checkpoint) != fence {
        return Err(RocksDbWalletError::SettledFenceMismatch {
            fence_height: fence.through().height.value(),
        });
    }
    Ok(checkpoint)
}

pub(crate) const fn settled_fence_from_checkpoint(
    checkpoint: CanonicalSequenceCheckpoint,
) -> WalletSettledFence {
    WalletSettledFence::new(checkpoint.through(), checkpoint.sequence_digest())
}

/// Ready or fenced store published by one fresh build.
#[allow(
    clippy::large_enum_variant,
    reason = "the outcome is moved once from the build to its public wrapper"
)]
enum FreshBuildOutcome {
    Ready(RocksDbWalletBuildOutcome),
    Fenced(RocksDbWalletFencedBuildOutcome),
}

/// Canonical fence one fresh build replays through, derived from its lease anchor.
#[derive(Clone, Copy)]
enum FreshBuildTarget {
    /// The source's READY visible fence, published as READY.
    CanonicalFence(WalletCanonicalSourceIdentity),
    /// One authenticated settled prefix, published as FENCED.
    SettledFence(CanonicalSequenceCheckpoint),
}

impl FreshBuildTarget {
    fn admit<Source>(
        canonical_store: &Source,
        canonical_ready: &CanonicalStoreReadyEvidence,
        anchor: WalletProjectionBuildAnchor,
    ) -> Result<Self, RocksDbWalletError>
    where
        Source: WalletProjectionReplaySource + ?Sized,
    {
        match anchor {
            WalletProjectionBuildAnchor::CanonicalSource { source, .. } => {
                if source != canonical_source_identity(canonical_ready) {
                    return Err(
                        RocksDbWalletError::WalletProjectionBuildLeaseCanonicalAnchorMismatch {
                            reason: "requested canonical anchor differs from the source READY fence",
                        },
                    );
                }
                Ok(Self::CanonicalFence(source))
            }
            WalletProjectionBuildAnchor::SettledFence(fence) => authenticated_settled_checkpoint(
                canonical_store,
                canonical_store.wallet_projection_network(),
                fence,
            )
            .map(Self::SettledFence),
            _ => Err(
                RocksDbWalletError::WalletProjectionBuildLeaseCanonicalAnchorMismatch {
                    reason: "unsupported projection build anchor",
                },
            ),
        }
    }

    fn plan(self) -> WalletProjectionBuildPlan {
        match self {
            Self::CanonicalFence(source) => {
                WalletProjectionBuildPlan::complete_history(source.source_position())
            }
            Self::SettledFence(checkpoint) => {
                WalletProjectionBuildPlan::settled_prefix(settled_fence_from_checkpoint(checkpoint))
            }
        }
    }

    /// Height at and below which the build retains no reorg undo.
    fn settled_tip(self) -> BlockId {
        match self {
            Self::CanonicalFence(source) => source.settled_tip(),
            Self::SettledFence(checkpoint) => checkpoint.through(),
        }
    }

    const fn replay_fence(self) -> ReplayFence {
        match self {
            Self::CanonicalFence(_) => ReplayFence::CanonicalReady,
            Self::SettledFence(checkpoint) => ReplayFence::SettledPrefix(checkpoint),
        }
    }

    fn validate_replay(
        self,
        prepared: &PreparedWalletProjectionLoad,
        canonical_ready: &CanonicalStoreReadyEvidence,
    ) -> Result<(), RocksDbWalletError> {
        match self {
            Self::CanonicalFence(_) => validate_canonical_fence(prepared, canonical_ready),
            Self::SettledFence(checkpoint) => verify_settled_prefix_replay(
                checkpoint,
                canonical_ready.first_retained_block,
                ObservedCanonicalReplaySequence {
                    first_block: prepared.first_block,
                    tip: prepared.tip,
                    block_count: prepared.counters.scanned_block_count,
                    sequence_digest: prepared.source_sequence_digest,
                },
            ),
        }
    }

    fn publication(self, prepared: &PreparedWalletProjectionLoad) -> WalletBuildPublication {
        match self {
            Self::CanonicalFence(source) => {
                WalletBuildPublication::Ready(WalletProjectionReadyEvidence {
                    source_position: source.source_position(),
                    source_sequence_digest: prepared.source_sequence_digest,
                    settled_tip: source.settled_tip(),
                    projection_digest: prepared.projection_digest,
                    projection_accumulator: prepared.projection_accumulator.clone(),
                    row_counts: prepared.row_counts,
                    utxo_summary: prepared.utxo_summary.clone(),
                })
            }
            Self::SettledFence(checkpoint) => {
                WalletBuildPublication::Fenced(WalletProjectionFencedEvidence {
                    fence: settled_fence_from_checkpoint(checkpoint),
                    projection_digest: prepared.projection_digest,
                    projection_accumulator: prepared.projection_accumulator.clone(),
                    row_counts: prepared.row_counts,
                    utxo_summary: prepared.utxo_summary.clone(),
                })
            }
        }
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "the build orchestrator keeps phase timing and publication evidence in one order"
)]
fn build_fresh_wallet<Source, Heartbeat>(
    canonical_store: &Source,
    wallet_path: &Path,
    options: RocksDbWalletBuildOptions,
    execution: WalletProjectionBuildLeaseExecution,
    (heartbeat, progress, clock): (&mut Heartbeat, &BuildProgress, &dyn LeaseClock),
) -> Result<FreshBuildOutcome, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
    Heartbeat: FnMut(
        WalletBuildLeaseHeartbeatRequest,
    ) -> Result<WalletBuildLeaseHeartbeat, RocksDbWalletError>,
{
    let lease_request = execution.lease_request();
    let supervision = BuildSupervision {
        progress,
        clock,
        lease_duration: execution.requested_lease_duration(),
    };
    let now = execution.initial_now();
    let total_started = Instant::now();
    if options.accumulator_hashing_workers.get() > MAX_ACCUMULATOR_HASHING_WORKERS {
        return Err(RocksDbWalletError::AccumulatorHashingWorkersOutOfRange {
            workers: options.accumulator_hashing_workers.get(),
            maximum: MAX_ACCUMULATOR_HASHING_WORKERS,
        });
    }
    let canonical_ready = canonical_store.wallet_projection_ready_evidence();
    validate_canonical_schema(&canonical_ready)?;
    let build_lock = WalletBuildLock::acquire(wallet_path)?;
    remove_abandoned_build_paths(wallet_path, &build_lock)?;
    let staging = FreshWalletProjectionStaging::create(projection_staging_path(wallet_path))?;
    let target = FreshBuildTarget::admit(
        canonical_store,
        &canonical_ready,
        lease_request.pinned_anchor(),
    )?;

    let network = canonical_store.wallet_projection_network();
    let phase_started = Instant::now();
    let build_store = RocksDbWalletBuildStore::create_fresh_with_plan(
        wallet_path,
        network,
        target.plan(),
        options.supported_reorg_depth,
        options.resource_budget,
    )?;
    let mut builder = RocksDbWalletBuilder::create_fresh(build_store, lease_request, now)?;
    let store_initialization = phase_started.elapsed();
    let mut lease_cleanup =
        FailedWalletBuildLeaseCleanup::new(wallet_path, network, options.resource_budget, now);
    lease_cleanup.arm(builder.lease(), now);

    let build_result = (|| -> Result<FreshBuildOutcome, RocksDbWalletError> {
        let initialized_heartbeat = heartbeat(WalletBuildLeaseHeartbeatRequest::at_boundary(
            WalletBuildLeasePhase::Initialized,
            builder.lease(),
        ))?;
        if let Err(error) = builder.heartbeat(initialized_heartbeat) {
            lease_cleanup.arm(builder.lease(), initialized_heartbeat.now());
            return Err(name_expired_phase(
                error,
                WalletBuildLeasePhase::Initialized,
            ));
        }
        lease_cleanup.arm(builder.lease(), initialized_heartbeat.now());

        let column_family_options = builder.column_family_options();
        let replay_fence = target.replay_fence();
        let mut prepared = LeaseRenewal::new(
            supervision,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            &mut *heartbeat,
            &mut lease_cleanup,
        )
        .supervise(
            builder.lease(),
            || {
                write_projection_ssts_from_source(
                    WalletProjectionLoadConfig {
                        staging_path: staging.path(),
                        options: &column_family_options,
                        network,
                        first_retained_block: canonical_ready.first_retained_block,
                        settled_tip: target.settled_tip(),
                        supported_reorg_depth: options.supported_reorg_depth,
                        max_outpoint_sort_memory_bytes: options.max_outpoint_sort_memory_bytes,
                        max_secondary_sort_memory_bytes_per_sorter: options
                            .max_secondary_sort_memory_bytes_per_sorter,
                        max_temporary_file_bytes_per_sorter: options
                            .max_temporary_file_bytes_per_sorter,
                        sst_target_logical_bytes: options.sst_target_logical_bytes,
                        max_accounted_reorg_undo_bytes: options.max_accounted_reorg_undo_bytes,
                        accumulator_hashing_workers: options.accumulator_hashing_workers,
                        scan_chunk_blocks: DEFAULT_CANONICAL_SCAN_CHUNK_BLOCKS,
                        progress: Some(progress),
                        replay_fence: &replay_fence,
                    },
                    canonical_store,
                )
            },
            |requested| {
                let outcome = builder.heartbeat(requested);
                AppliedHeartbeat {
                    lease: builder.lease(),
                    outcome,
                }
            },
        )?;
        let replay_heartbeat = heartbeat(WalletBuildLeaseHeartbeatRequest::at_boundary(
            WalletBuildLeasePhase::CanonicalReplayComplete,
            builder.lease(),
        ))?;
        if let Err(error) = builder.heartbeat(replay_heartbeat) {
            lease_cleanup.arm(builder.lease(), replay_heartbeat.now());
            return Err(name_expired_phase(
                error,
                WalletBuildLeasePhase::CanonicalReplayComplete,
            ));
        }
        lease_cleanup.arm(builder.lease(), replay_heartbeat.now());
        target.validate_replay(&prepared, &canonical_ready)?;

        let publication = target.publication(&prepared);
        let counters = prepared.counters;
        let load_durations = prepared.phase_durations;
        let outpoint_sort = prepared.outpoint_sort_evidence;
        let address_index_sort = prepared.address_index_sort_evidence;
        let address_transaction_sort = prepared.address_transaction_sort_evidence;
        let outpoint_sort_durations = prepared.outpoint_sort_durations;
        let address_index_sort_durations = prepared.address_index_sort_durations;
        let address_transaction_sort_durations = prepared.address_transaction_sort_durations;
        let logical_row_bytes = prepared.logical_row_bytes;
        let sst_file_bytes = prepared.sst_file_bytes;
        let sst_file_count = prepared.sst_file_count;

        let phase_started = Instant::now();
        builder.ingest_projection_ssts_renewing_lease(
            &mut prepared,
            Some(progress),
            LeaseRenewal::new(
                supervision,
                WalletBuildLeasePhase::ProjectionRowIngestionInProgress,
                &mut *heartbeat,
                &mut lease_cleanup,
            ),
        )?;
        let row_load = phase_started.elapsed();
        let loaded_heartbeat = heartbeat(WalletBuildLeaseHeartbeatRequest::at_boundary(
            WalletBuildLeasePhase::ProjectionRowsLoaded,
            builder.lease(),
        ))?;
        if let Err(error) = builder.heartbeat(loaded_heartbeat) {
            lease_cleanup.arm(builder.lease(), loaded_heartbeat.now());
            return Err(name_expired_phase(
                error,
                WalletBuildLeasePhase::ProjectionRowsLoaded,
            ));
        }
        lease_cleanup.arm(builder.lease(), loaded_heartbeat.now());

        let phase_started = Instant::now();
        let (cold_build, flush_and_cold_reopen_phases) = builder.reopen_for_validation()?;
        let flush_and_cold_reopen = phase_started.elapsed();

        let phase_started = Instant::now();
        let mut validated = cold_build.validate_rows_renewing_lease(
            publication,
            WalletColdValidationConfig {
                max_accounted_reorg_undo_bytes: options.max_accounted_reorg_undo_bytes,
                family_scan_ranges: options.accumulator_hashing_workers,
                min_rows_per_scan_range: MIN_ROWS_PER_SCAN_RANGE,
                progress: Some(progress),
            },
            LeaseRenewal::new(
                supervision,
                WalletBuildLeasePhase::ColdValidationInProgress,
                &mut *heartbeat,
                &mut lease_cleanup,
            ),
        )?;
        let cold_validation = phase_started.elapsed();
        let validation_evidence = validated.validation_evidence();
        let validated_heartbeat = heartbeat(WalletBuildLeaseHeartbeatRequest::at_boundary(
            WalletBuildLeasePhase::ColdValidationComplete,
            validated.lease(),
        ))?;
        if let Err(error) = validated.heartbeat(validated_heartbeat) {
            lease_cleanup.arm(validated.lease(), validated_heartbeat.now());
            return Err(name_expired_phase(
                error,
                WalletBuildLeasePhase::ColdValidationComplete,
            ));
        }
        lease_cleanup.arm(validated.lease(), validated_heartbeat.now());
        staging.remove()?;

        let phase_started = Instant::now();
        let promotion = PublicationClock::start(clock);
        let promotion_heartbeat = heartbeat(WalletBuildLeaseHeartbeatRequest::at_boundary(
            WalletBuildLeasePhase::BeforePromotion,
            validated.lease(),
        ))?;
        if let Err(error) = validated.heartbeat(promotion_heartbeat) {
            lease_cleanup.arm(validated.lease(), promotion_heartbeat.now());
            return Err(name_expired_phase(
                error,
                WalletBuildLeasePhase::BeforePromotion,
            ));
        }
        lease_cleanup.arm(validated.lease(), promotion_heartbeat.now());
        validate_wallet_projection_pre_promotion_fence(canonical_store, validated.lease())?;
        let published = validated
            .publish_at(promotion.now(promotion_heartbeat.now(), clock))
            .map_err(|error| name_expired_phase(error, WalletBuildLeasePhase::BeforePromotion))?;
        let ready_publication = phase_started.elapsed();
        let total = total_started.elapsed();
        let phase_durations = WalletBuildPhaseDurations {
            store_initialization,
            canonical_scan: load_durations.canonical_scan,
            outpoint_sort: load_durations.outpoint_sort,
            outpoint_merge: load_durations.outpoint_merge,
            secondary_row_derivation: load_durations.secondary_row_derivation,
            secondary_row_derivation_phases: load_durations.secondary_row_derivation_phases,
            sst_write: load_durations.sst_write,
            logical_evidence: load_durations.logical_evidence,
            row_load,
            flush_and_cold_reopen,
            flush_and_cold_reopen_phases,
            cold_validation,
            cold_validation_phases: validation_evidence.phase_durations,
            ready_publication,
            total,
        };
        record_build_stage_durations(&build_stage_durations(
            &phase_durations,
            outpoint_sort_durations.initial_run_spill,
            address_index_sort_durations.initial_run_spill,
            address_transaction_sort_durations.initial_run_spill,
        ));
        Ok(match published {
            PublishedWalletBuild::Ready(store) => {
                FreshBuildOutcome::Ready(RocksDbWalletBuildOutcome {
                    report: RocksDbWalletBuildReport {
                        source_position: store.ready_evidence().source_position,
                        source_sequence_digest: prepared.source_sequence_digest,
                        settled_tip: store.ready_evidence().settled_tip,
                        projection_digest: prepared.projection_digest,
                        projection_accumulator: prepared.projection_accumulator,
                        row_counts: prepared.row_counts,
                        utxo_summary: prepared.utxo_summary,
                        scanned_block_count: counters.scanned_block_count,
                        scanned_transaction_count: counters.scanned_transaction_count,
                        staged_output_count: counters.staged_output_count,
                        staged_spend_count: counters.staged_spend_count,
                        historical_prevout_read_count: counters.historical_prevout_read_count,
                        outpoint_sort,
                        address_index_sort,
                        address_transaction_sort,
                        outpoint_sort_durations,
                        address_index_sort_durations,
                        address_transaction_sort_durations,
                        peak_accounted_reorg_undo_bytes: counters.peak_accounted_reorg_undo_bytes,
                        max_accounted_reorg_undo_bytes: counters.max_accounted_reorg_undo_bytes,
                        cold_validation_peak_accounted_reorg_undo_bytes: validation_evidence
                            .peak_accounted_reorg_undo_bytes,
                        cold_validation_max_accounted_reorg_undo_bytes: validation_evidence
                            .max_accounted_reorg_undo_bytes,
                        logical_row_bytes,
                        sst_file_bytes,
                        sst_file_count,
                        cold_validation_random_read_count: validation_evidence.random_read_count,
                        phase_durations,
                    },
                    store,
                })
            }
            PublishedWalletBuild::Fenced(store) => {
                FreshBuildOutcome::Fenced(RocksDbWalletFencedBuildOutcome {
                    report: RocksDbWalletFencedBuildReport {
                        fence: store.fence(),
                        projection_digest: prepared.projection_digest,
                        row_counts: prepared.row_counts,
                        utxo_summary: prepared.utxo_summary,
                        scanned_block_count: counters.scanned_block_count,
                        logical_row_bytes,
                        phase_durations,
                    },
                    store,
                })
            }
        })
    })();

    match build_result {
        Ok(outcome) => {
            lease_cleanup.disarm();
            Ok(outcome)
        }
        Err(build_error) => finish_failed_wallet_build(&mut lease_cleanup, build_error),
    }
}

/// Caller time at which the build authorizes its publication write.
///
/// The [`WalletBuildLeasePhase::BeforePromotion`] heartbeat supplies the
/// caller's clock reading, but the callback can take that reading and then
/// stall, and the final fence check after it replays canonical rows for a
/// settled fence. The build therefore starts measuring before it calls the
/// heartbeat and adds everything measured since to the heartbeat's reading,
/// so a lease that expired at any point after that reading refuses the write.
/// Time the callback spent before its reading is counted too, which only makes
/// the check stricter.
///
/// The elapsed time is the longer of the lease clock's monotonic and wall
/// measurements. A backward wall-clock step leaves the monotonic measurement
/// whole, and a host suspend that the monotonic source does not count still
/// moves the wall clock forward. A wall measurement that went backward counts
/// as zero, so the authorized time is never earlier than the heartbeat's
/// reading. Both readings come from the [`LeaseClock`], so the controlled
/// clocks the tests drive decide the elapsed time.
struct PublicationClock {
    wall_at_start: UnixTimestampMillis,
    monotonic_at_start: Duration,
}

impl PublicationClock {
    fn start(clock: &dyn LeaseClock) -> Self {
        Self {
            wall_at_start: clock.now(),
            monotonic_at_start: clock.monotonic_reading(),
        }
    }

    /// Returns the caller time that `caller_now` stands for now.
    fn now(&self, caller_now: UnixTimestampMillis, clock: &dyn LeaseClock) -> UnixTimestampMillis {
        let wall_elapsed = clock
            .now()
            .value()
            .saturating_sub(self.wall_at_start.value());
        let monotonic_elapsed = clock
            .monotonic_reading()
            .saturating_sub(self.monotonic_at_start)
            .as_millis();
        let elapsed = wall_elapsed.max(u64::try_from(monotonic_elapsed).unwrap_or(u64::MAX));
        UnixTimestampMillis::new(caller_now.value().saturating_add(elapsed))
    }
}

pub(crate) fn canonical_source_identity(
    evidence: &CanonicalStoreReadyEvidence,
) -> WalletCanonicalSourceIdentity {
    WalletCanonicalSourceIdentity::new(
        WalletProjectionSourcePosition::new(
            evidence.visible_epoch,
            evidence.visible_tip,
            evidence.visible_event_sequence,
        ),
        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::V1,
            evidence.visible_block_count,
            evidence.visible_sequence_digest,
        ),
        evidence.sequence_checkpoint.through(),
    )
}

fn default_build_owner(now: UnixTimestampMillis) -> WalletProjectionBuildOwner {
    let mut owner = [0_u8; 16];
    owner[..8].copy_from_slice(&now.value().to_be_bytes());
    owner[8..12].copy_from_slice(&std::process::id().to_be_bytes());
    WalletProjectionBuildOwner::from_bytes(owner)
}

fn validate_canonical_schema(
    ready: &CanonicalStoreReadyEvidence,
) -> Result<(), RocksDbWalletError> {
    if ready.schema_version != zinder_wallet_projection::REQUIRED_CANONICAL_STORE_SCHEMA_VERSION {
        return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
            reason: "canonical store schema version differs from the wallet projection contract",
        });
    }
    Ok(())
}

fn validate_canonical_fence(
    prepared: &PreparedWalletProjectionLoad,
    ready: &zinder_store::CanonicalStoreReadyEvidence,
) -> Result<(), RocksDbWalletError> {
    let expected_sequence_digest =
        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            ready.sequence_digest_version,
            ready.visible_block_count,
            ready.visible_sequence_digest,
        );
    if prepared.first_block != ready.first_retained_block {
        return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
            reason: "prepared first block differs from canonical READY",
        });
    }
    if prepared.tip != ready.visible_tip {
        return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
            reason: "prepared tip differs from canonical READY",
        });
    }
    if prepared.counters.scanned_block_count != ready.visible_block_count {
        return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
            reason: "prepared block count differs from canonical READY",
        });
    }
    if prepared.source_sequence_digest != expected_sequence_digest {
        return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
            reason: "prepared sequence digest differs from canonical READY",
        });
    }
    Ok(())
}

pub(crate) fn projection_staging_path(wallet_path: &Path) -> PathBuf {
    wallet_sibling_path(wallet_path, ".projection-load-staging")
}

/// Sibling directory in which a fresh store is initialized before it is
/// renamed to the wallet path, so the wallet path never holds a store without
/// its BUILDING control record.
pub(crate) fn store_initialization_path(wallet_path: &Path) -> PathBuf {
    wallet_sibling_path(wallet_path, ".initializing")
}

fn wallet_sibling_path(wallet_path: &Path, suffix: &str) -> PathBuf {
    let file_name = wallet_path.file_name().unwrap_or(wallet_path.as_os_str());
    let mut sibling_file_name = OsString::from(file_name);
    sibling_file_name.push(suffix);
    wallet_path.with_file_name(sibling_file_name)
}

/// Removes the staging and initialization siblings a crashed build left before
/// its store reached the wallet path.
///
/// The caller holds the path's [`WalletBuildLock`], so no live build owns them.
/// Once the wallet path exists, its siblings are left to
/// [`RocksDbWalletBuildStore::discard_unpublished`], which enforces the lease.
pub(crate) fn remove_abandoned_build_paths(
    wallet_path: &Path,
    _build_lock: &WalletBuildLock,
) -> Result<(), RocksDbWalletError> {
    if wallet_path.exists() {
        return Ok(());
    }
    for abandoned in [
        projection_staging_path(wallet_path),
        store_initialization_path(wallet_path),
    ] {
        if abandoned.exists() {
            fs::remove_dir_all(&abandoned).map_err(|source| {
                RocksDbWalletError::PathUnavailable {
                    path: abandoned.clone(),
                    source,
                }
            })?;
        }
    }
    Ok(())
}

struct FreshWalletProjectionStaging {
    path: PathBuf,
    remove_on_drop: bool,
}

impl FreshWalletProjectionStaging {
    fn create(path: PathBuf) -> Result<Self, RocksDbWalletError> {
        match fs::create_dir(&path) {
            Ok(()) => Ok(Self {
                path,
                remove_on_drop: true,
            }),
            Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists => {
                Err(RocksDbWalletError::ProjectionStagingPathNotFresh { path })
            }
            Err(source) => Err(RocksDbWalletError::PathUnavailable { path, source }),
        }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn remove(mut self) -> Result<(), RocksDbWalletError> {
        fs::remove_dir_all(&self.path).map_err(|source| RocksDbWalletError::PathUnavailable {
            path: self.path.clone(),
            source,
        })?;
        self.remove_on_drop = false;
        Ok(())
    }
}

impl Drop for FreshWalletProjectionStaging {
    fn drop(&mut self) {
        if self.remove_on_drop {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_heartbeat_strictly_extends_an_equal_expiry() {
        let now = UnixTimestampMillis::new(10);
        let current_expires_at = UnixTimestampMillis::new(
            now.value()
                .saturating_add(DEFAULT_BUILD_LEASE_DURATION_MILLIS),
        );
        let expected_expires_at = UnixTimestampMillis::new(current_expires_at.value() + 1);

        assert_eq!(
            default_build_lease_heartbeat(
                now,
                current_expires_at,
                Duration::from_millis(DEFAULT_BUILD_LEASE_DURATION_MILLIS)
            ),
            WalletBuildLeaseHeartbeat::renew(now, expected_expires_at)
        );
    }

    #[test]
    fn default_heartbeat_renews_to_the_lease_duration_the_build_requested() {
        let now = UnixTimestampMillis::new(1_000);
        let current_expires_at = UnixTimestampMillis::new(1_200);

        assert_eq!(
            default_build_lease_heartbeat(now, current_expires_at, Duration::from_millis(500)),
            WalletBuildLeaseHeartbeat::renew(now, UnixTimestampMillis::new(1_500))
        );
    }

    #[test]
    fn requested_lease_duration_is_the_gap_between_the_initial_clock_and_the_expiry() {
        let identity = WalletCanonicalSourceIdentity::new(
            WalletProjectionSourcePosition::new(
                zinder_core::ChainEpochId::new(1),
                BlockId::new(
                    zinder_core::BlockHeight::new(1),
                    zinder_core::BlockHash::from_bytes([1; 32]),
                ),
                1,
            ),
            CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                1,
                [2; 32],
            ),
            BlockId::new(
                zinder_core::BlockHeight::new(1),
                zinder_core::BlockHash::from_bytes([1; 32]),
            ),
        );
        let request = WalletProjectionBuildLeaseRequest::new(
            WalletProjectionBuildOwner::from_bytes([3; 16]),
            identity,
            WalletProjectionRetainedEventAnchor::new(1),
            UnixTimestampMillis::new(4_000),
        );

        assert_eq!(
            WalletProjectionBuildLeaseExecution::new(request, UnixTimestampMillis::new(1_000))
                .requested_lease_duration(),
            Duration::from_secs(3)
        );
        assert_eq!(
            WalletProjectionBuildLeaseExecution::new(request, UnixTimestampMillis::new(9_000))
                .requested_lease_duration(),
            Duration::ZERO
        );
    }

    #[test]
    fn expiry_error_names_the_work_that_runs_up_to_each_lease_point() {
        let phases = [
            WalletBuildLeasePhase::Initialized,
            WalletBuildLeasePhase::CanonicalReplayInProgress,
            WalletBuildLeasePhase::CanonicalReplayComplete,
            WalletBuildLeasePhase::ProjectionRowIngestionInProgress,
            WalletBuildLeasePhase::ProjectionRowsLoaded,
            WalletBuildLeasePhase::ColdValidationInProgress,
            WalletBuildLeasePhase::ColdValidationComplete,
            WalletBuildLeasePhase::BeforePromotion,
        ];

        assert_eq!(
            phases.map(WalletBuildLeasePhase::running_phase),
            [
                "store initialization",
                "canonical replay and projection staging",
                "canonical replay and projection staging",
                "projection row ingestion",
                "projection row ingestion",
                "flush, cold reopen, and row validation",
                "flush, cold reopen, and row validation",
                "publication",
            ]
        );
        assert_eq!(
            phases.map(WalletBuildLeasePhase::is_in_progress),
            [false, true, false, true, false, true, false, false]
        );
    }

    /// Clock whose wall and monotonic readings a test sets apart.
    struct SplitClock {
        readings: parking_lot::Mutex<(UnixTimestampMillis, Duration)>,
    }

    impl SplitClock {
        fn set(&self, wall: u64, monotonic: Duration) {
            *self.readings.lock() = (UnixTimestampMillis::new(wall), monotonic);
        }
    }

    impl LeaseClock for SplitClock {
        fn now(&self) -> UnixTimestampMillis {
            self.readings.lock().0
        }

        fn monotonic_reading(&self) -> Duration {
            self.readings.lock().1
        }

        fn begin_step(&self) {}

        fn end_step(&self) {}

        fn wait_for_check(&self, _interval: Duration) -> bool {
            false
        }
    }

    #[test]
    fn publication_time_adds_the_longer_of_the_wall_and_monotonic_elapsed_time() {
        let caller_now = UnixTimestampMillis::new(50_000);
        let clock = SplitClock {
            readings: parking_lot::Mutex::new((
                UnixTimestampMillis::new(10_000),
                Duration::from_secs(100),
            )),
        };
        let publication = PublicationClock::start(&clock);

        // The wall clock steps back nine seconds while five pass.
        clock.set(1_000, Duration::from_secs(105));
        assert_eq!(
            publication.now(caller_now, &clock),
            UnixTimestampMillis::new(55_000)
        );

        // A host suspend moves the wall clock a minute past the start while
        // the monotonic source counts only six seconds.
        clock.set(70_000, Duration::from_secs(106));
        assert_eq!(
            publication.now(caller_now, &clock),
            UnixTimestampMillis::new(110_000)
        );
    }

    #[test]
    fn automatic_accumulator_hashing_follows_the_cpu_count_up_to_four() {
        let workers = |cpus: Option<u32>| {
            accumulator_hashing_workers_for(cpus.and_then(NonZeroU32::new)).get()
        };
        assert_eq!(workers(None), 1);
        assert_eq!(workers(Some(1)), 1);
        assert_eq!(workers(Some(2)), 2);
        assert_eq!(workers(Some(4)), 4);
        assert_eq!(workers(Some(32)), 4);
    }

    #[test]
    fn projection_staging_path_is_a_sibling_for_trailing_separators() {
        assert_eq!(
            projection_staging_path(Path::new("/var/lib/zinder/wallet/")),
            Path::new("/var/lib/zinder/wallet.projection-load-staging")
        );
    }
}
