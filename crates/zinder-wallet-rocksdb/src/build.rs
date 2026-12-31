//! Fresh wallet construction from one authenticated canonical replay scan.

use std::{
    ffi::OsString,
    fs,
    num::NonZeroU32,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use zinder_canonical_facts::{
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
};
use zinder_core::{BlockHeight, BlockHeightRange, BlockId};
use zinder_rocksdb_bulk_load::{VariableValueSortDurations, VariableValueSortEvidence};
use zinder_store::{
    CanonicalPrimaryShare, CanonicalReplaySliceSource, CanonicalSequenceCheckpoint,
    CanonicalStoreError, CanonicalStoreReadyEvidence, RocksDbCanonicalSecondary,
    RocksDbCanonicalStore, RocksDbOpenResources, RocksDbResourceBudget,
};
use zinder_wallet_projection::{
    WalletCanonicalSourceIdentity, WalletProjectionAccumulator, WalletProjectionBuildPlan,
    WalletProjectionDigest, WalletProjectionFamilyRowCounts, WalletProjectionReadyEvidence,
    WalletProjectionSourcePosition, WalletUtxoSetSummary,
};

use crate::{
    RocksDbWalletBuildStore, RocksDbWalletError, RocksDbWalletStore,
    build_lock::WalletBuildLock,
    build_progress::BuildProgress,
    projection_load::{
        DEFAULT_CANONICAL_SCAN_CHUNK_BLOCKS, PreparedWalletProjectionLoad, ReplaySliceProvider,
        WalletProjectionLoadConfig, write_projection_ssts_from_provider,
    },
    store::{
        ColdRocksDbWalletBuild, MIN_ROWS_PER_SCAN_RANGE, RocksDbWalletBuilder,
        ValidatedRocksDbWalletBuild, WalletColdValidationConfig, WalletColdValidationEvidence,
    },
};

const AUTOMATIC_ACCUMULATOR_HASHING_WORKERS_CEILING: u32 = 4;

/// Most accumulator hashing threads a wallet build uses.
///
/// Cold validation reads the primary output and address-transaction families
/// in at most this many key ranges each as well, so the setting also bounds
/// its threads. A build that asks for more is refused before it creates any
/// wallet state.
pub const MAX_ACCUMULATOR_HASHING_WORKERS: u32 = 64;
const BUILD_STAGE_DURATION_METRIC: &str = "zinder_wallet_projection_build_stage_duration_seconds";
const BUILD_PEAK_TEMPORARY_FILE_BYTES_METRIC: &str =
    "zinder_wallet_projection_build_peak_temporary_file_bytes";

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

    /// Returns the `Sync` slice source the build replays the settled prefix
    /// and the live tail through, in concurrent height chunks when it uses
    /// more than one worker.
    fn wallet_projection_slice_source(&self) -> CanonicalReplaySliceSource<'_>;

    /// Returns the authenticated sequence checkpoint through one settled height.
    ///
    /// Implementations derive it from the canonical store's persisted settled
    /// checkpoints, never from rows the wallet has already read. It is used to confirm that the prefix remains part of the refreshed source.
    fn wallet_projection_settled_prefix(
        &self,
        height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, CanonicalStoreError>;
}

impl WalletProjectionReplaySource for RocksDbCanonicalStore {
    fn wallet_projection_network(&self) -> zinder_core::Network {
        self.network()
    }

    fn wallet_projection_ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        self.ready_evidence()
    }

    fn wallet_projection_slice_source(&self) -> CanonicalReplaySliceSource<'_> {
        self.canonical_replay_slice_source()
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

    fn wallet_projection_slice_source(&self) -> CanonicalReplaySliceSource<'_> {
        self.canonical_replay_slice_source()
    }

    fn wallet_projection_settled_prefix(
        &self,
        height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, CanonicalStoreError> {
        self.settled_prefix_checkpoint(height)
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
/// and concurrently when it is above 1.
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
    /// Always zero: a fresh build bulk-loads only the settled prefix and
    /// writes its reorg-undo rows while publishing the live tail, inside
    /// [`WalletBuildPhaseDurations::ready_publication`]. Kept so build reports
    /// and the build-stage histogram keep a stable `reorg_undo_write` stage.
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
    /// Reorg-undo writer, always zero for the reason given on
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
    /// Secondary sorting, deduplication, balances, and history.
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
    /// Live-tail replay, synchronous READY publication, and control readback.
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
    /// Digest of all seven logical wallet row families.
    pub projection_digest: WalletProjectionDigest,
    /// Full durable row accumulator from which `projection_digest` is derived.
    pub projection_accumulator: WalletProjectionAccumulator,
    /// Exact row counts published by READY.
    pub row_counts: WalletProjectionFamilyRowCounts,
    /// Exact current transparent UTXO aggregate.
    pub utxo_summary: WalletUtxoSetSummary,
    /// Canonical blocks consumed by the bulk replay through the settled tip.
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
    /// Logical key and value bytes emitted to the settled-prefix SST files.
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

    /// Returns each external sorter's peak temporary-run bytes, keyed by the
    /// `sorter` label of the peak temporary-file gauge.
    #[must_use]
    pub const fn sorter_peak_temporary_file_bytes(&self) -> [(&'static str, u64); 3] {
        [
            ("outpoint", self.outpoint_sort.peak_temporary_file_bytes),
            (
                "address_index",
                self.address_index_sort.peak_temporary_file_bytes,
            ),
            (
                "address_transaction",
                self.address_transaction_sort.peak_temporary_file_bytes,
            ),
        ]
    }

    /// Returns the sum of the external sorters' peak temporary-run bytes.
    ///
    /// The sorters do not necessarily reach their peaks at the same moment, so
    /// this bounds the temporary-run bytes the build held at any one time from
    /// above. It excludes the SST files the build stages beside them.
    #[must_use]
    pub fn peak_temporary_file_bytes(&self) -> u64 {
        self.sorter_peak_temporary_file_bytes()
            .iter()
            .fold(0, |total, (_, bytes)| total.saturating_add(*bytes))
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

/// Records each external sorter's peak temporary-run bytes once per build.
fn record_build_peak_temporary_file_bytes(report: &RocksDbWalletBuildReport) {
    for (sorter, bytes) in report.sorter_peak_temporary_file_bytes() {
        metrics::gauge!(BUILD_PEAK_TEMPORARY_FILE_BYTES_METRIC, "sorter" => sorter)
            .set(u64_to_f64(bytes));
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Prometheus gauges use f64 samples; temporary-file byte counts are diagnostic magnitudes"
)]
fn u64_to_f64(sample: u64) -> f64 {
    sample as f64
}

/// Ready store and its measured fresh-build evidence.
pub struct RocksDbWalletBuildOutcome {
    /// Admitted READY wallet store, usable immediately by the caller.
    pub store: RocksDbWalletStore,
    /// Exact logical, physical, and timing evidence from construction.
    pub report: RocksDbWalletBuildReport,
}

#[cfg(test)]
pub(super) trait WalletBuildReplaySource: Sync {
    fn build_network(&self) -> zinder_core::Network;
    fn build_ready_evidence(&self) -> CanonicalStoreReadyEvidence;
    fn build_slice_provider(&self) -> ReplaySliceProvider<'_>;
    fn build_settled_prefix(
        &self,
        height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, RocksDbWalletError>;
}

#[cfg(not(test))]
trait WalletBuildReplaySource: Sync {
    fn build_network(&self) -> zinder_core::Network;
    fn build_ready_evidence(&self) -> CanonicalStoreReadyEvidence;
    fn build_slice_provider(&self) -> ReplaySliceProvider<'_>;
    fn build_settled_prefix(
        &self,
        height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, RocksDbWalletError>;
}

struct DirectReplaySource<'a, Source: ?Sized>(&'a Source);

impl<Source: WalletProjectionReplaySource + ?Sized> WalletBuildReplaySource
    for DirectReplaySource<'_, Source>
{
    fn build_network(&self) -> zinder_core::Network {
        self.0.wallet_projection_network()
    }

    fn build_ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        self.0.wallet_projection_ready_evidence()
    }

    fn build_slice_provider(&self) -> ReplaySliceProvider<'_> {
        ReplaySliceProvider::Direct(Box::new(self.0.wallet_projection_slice_source()))
    }

    fn build_settled_prefix(
        &self,
        height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, RocksDbWalletError> {
        self.0
            .wallet_projection_settled_prefix(height)
            .map_err(|source| RocksDbWalletError::CanonicalReplay { source })
    }
}

#[cfg(test)]
pub(crate) struct PrimaryShareReplaySource<'a> {
    pub(crate) share: &'a CanonicalPrimaryShare,
    pub(crate) checkpoint: CanonicalSequenceCheckpoint,
    pub(crate) ready: CanonicalStoreReadyEvidence,
}

#[cfg(not(test))]
struct PrimaryShareReplaySource<'a> {
    share: &'a CanonicalPrimaryShare,
    checkpoint: CanonicalSequenceCheckpoint,
    ready: CanonicalStoreReadyEvidence,
}

impl WalletBuildReplaySource for PrimaryShareReplaySource<'_> {
    fn build_network(&self) -> zinder_core::Network {
        self.share.network()
    }

    fn build_ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        self.ready
    }

    fn build_slice_provider(&self) -> ReplaySliceProvider<'_> {
        ReplaySliceProvider::Primary(self.share, self.checkpoint)
    }

    fn build_settled_prefix(
        &self,
        height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, RocksDbWalletError> {
        let snap = crate::projection_load::verify_primary_settled_checkpoint_with_retry(
            self.share,
            self.checkpoint,
        )?;
        snap.settled_prefix_checkpoint(height)
            .map_err(|source| RocksDbWalletError::CanonicalReplay { source })
    }
}

/// Bulk-loads the settled history, then atomically applies the live tail and
/// publishes READY at the source's authenticated canonical position.
pub fn build_wallet_from_canonical<Source>(
    canonical: &Source,
    wallet_path: impl AsRef<Path>,
    options: RocksDbWalletBuildOptions,
) -> Result<RocksDbWalletBuildOutcome, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
{
    let source = DirectReplaySource(canonical);
    prepare_settled_build(&source, wallet_path.as_ref(), options, &|| false)?
        .publish(&source, &|| false)
}

/// Builds from a pinned secondary, refreshing it before replaying the live tail.
///
/// Cancellation leaves the wallet unpublished. A subsequent projector can
/// discard the BUILDING directory once the operating-system build lock is free.
pub fn build_wallet_from_canonical_secondary(
    canonical: &mut RocksDbCanonicalSecondary,
    wallet_path: impl AsRef<Path>,
    options: RocksDbWalletBuildOptions,
    cancelled: impl Fn() -> bool + Sync,
) -> Result<RocksDbWalletBuildOutcome, RocksDbWalletError> {
    let build = {
        let source = DirectReplaySource(&*canonical);
        prepare_settled_build(&source, wallet_path.as_ref(), options, &cancelled)?
    };
    check_cancelled(&cancelled)?;
    canonical
        .try_catch_up_following()
        .map_err(|source| RocksDbWalletError::CanonicalReplay { source })?;
    let source = DirectReplaySource(&*canonical);
    build.publish(&source, &cancelled)
}

/// Builds a fresh READY wallet store directly from an in-process
/// [`CanonicalPrimaryShare`] without opening a canonical secondary or holding
/// one long-lived `RocksDB` snapshot across the entire build.
///
/// Each replay slice acquires a fresh short-lived bounded snapshot, verifies
/// that the authenticated settled prefix checkpoint is unchanged, retries
/// boundedly on transient `ReaderInvalidated` during concurrent appends, and
/// pages slices in bounded chunks below `MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS`.
pub fn build_wallet_from_canonical_primary(
    canonical: &CanonicalPrimaryShare,
    wallet_path: impl AsRef<Path>,
    options: RocksDbWalletBuildOptions,
    cancelled: impl Fn() -> bool + Sync,
) -> Result<RocksDbWalletBuildOutcome, RocksDbWalletError> {
    build_wallet_from_canonical_primary_with_resources(
        canonical,
        wallet_path,
        options.resource_budget,
        options,
        cancelled,
    )
}

/// Builds as [`build_wallet_from_canonical_primary`] does, opening the wallet
/// with explicit open resources (for example, a shared block cache in
/// single-process `zinder serve`).
///
/// `resources` replaces [`RocksDbWalletBuildOptions::resource_budget`]. The
/// returned store stays open on them.
pub fn build_wallet_from_canonical_primary_with_resources(
    canonical: &CanonicalPrimaryShare,
    wallet_path: impl AsRef<Path>,
    resources: impl Into<RocksDbOpenResources>,
    options: RocksDbWalletBuildOptions,
    cancelled: impl Fn() -> bool + Sync,
) -> Result<RocksDbWalletBuildOutcome, RocksDbWalletError> {
    let resources = resources.into();
    let initial_ready = canonical.current_snapshot().ready_evidence();
    let initial = PrimaryShareReplaySource {
        share: canonical,
        checkpoint: initial_ready.sequence_checkpoint,
        ready: initial_ready,
    };
    let build = prepare_settled_build_inner(
        &initial,
        wallet_path.as_ref(),
        resources,
        options,
        &cancelled,
    )?;
    check_cancelled(&cancelled)?;
    let refreshed_snap = crate::projection_load::verify_primary_settled_checkpoint_with_retry(
        canonical,
        build.checkpoint,
    )?;
    let refreshed = PrimaryShareReplaySource {
        share: canonical,
        checkpoint: build.checkpoint,
        ready: refreshed_snap.ready_evidence(),
    };
    build.publish(&refreshed, &cancelled)
}

#[cfg(test)]
pub(crate) struct SettledBuild {
    _lock: WalletBuildLock,
    validated: ValidatedRocksDbWalletBuild,
    report: RocksDbWalletBuildReport,
    pub(crate) checkpoint: CanonicalSequenceCheckpoint,
    started: Instant,
}

#[cfg(not(test))]
struct SettledBuild {
    _lock: WalletBuildLock,
    validated: ValidatedRocksDbWalletBuild,
    report: RocksDbWalletBuildReport,
    checkpoint: CanonicalSequenceCheckpoint,
    started: Instant,
}

impl SettledBuild {
    pub(super) fn publish(
        self,
        canonical: &impl WalletBuildReplaySource,
        cancelled: &(dyn Fn() -> bool + Sync),
    ) -> Result<RocksDbWalletBuildOutcome, RocksDbWalletError> {
        check_cancelled(cancelled)?;
        let started = Instant::now();
        let ready = canonical.build_ready_evidence();
        let through = self.checkpoint.through();
        let checkpoint = canonical.build_settled_prefix(through.height)?;
        if checkpoint != self.checkpoint {
            return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
                reason: "settled history changed during wallet construction",
            });
        }
        let target = canonical_source_identity(&ready);
        let range =
            if through == ready.visible_tip {
                BlockHeightRange::empty_at(through.height)
            } else {
                let start = through.height.next().ok_or(
                    RocksDbWalletError::CanonicalSourceFenceMismatch {
                        reason: "cold-build tail starts beyond the height domain",
                    },
                )?;
                BlockHeightRange::inclusive(start, ready.visible_tip.height)
            };
        let slice = canonical.build_slice_provider();
        let tail = if range.start <= range.end {
            Some(slice.scan_slice(range)?)
        } else {
            None
        };
        let mut tail_error: Option<RocksDbWalletError> = None;
        let tail_stream = tail.into_iter().flatten().map_while(|replay| match replay {
            Ok(row) => Some(Ok(row)),
            Err(err) => {
                tail_error = Some(err);
                None
            }
        });
        let mut report = self.report;
        let published = self.validated.publish_tail(
            target,
            (range, tail_stream),
            report.max_accounted_reorg_undo_bytes,
            cancelled,
        );
        if let Some(err) = tail_error {
            return Err(err);
        }
        let (store, undo_bytes) = published?;
        let evidence = store.ready_evidence();
        report.source_position = evidence.source_position;
        report.source_sequence_digest = evidence.source_sequence_digest;
        report.settled_tip = evidence.settled_tip;
        report.projection_digest = evidence.projection_digest;
        report.projection_accumulator = evidence.projection_accumulator.clone();
        report.row_counts = evidence.row_counts;
        report.utxo_summary = evidence.utxo_summary.clone();
        report.peak_accounted_reorg_undo_bytes = undo_bytes;
        report.phase_durations.ready_publication = started.elapsed();
        report.phase_durations.total = self.started.elapsed();
        record_build_stage_durations(&report.stage_durations());
        record_build_peak_temporary_file_bytes(&report);
        Ok(RocksDbWalletBuildOutcome { store, report })
    }
}

#[cfg(test)]
pub(super) fn prepare_settled_build(
    canonical: &impl WalletBuildReplaySource,
    wallet_path: &Path,
    options: RocksDbWalletBuildOptions,
    cancelled: &(dyn Fn() -> bool + Sync),
) -> Result<SettledBuild, RocksDbWalletError> {
    prepare_settled_build_inner(
        canonical,
        wallet_path,
        options.resource_budget.into(),
        options,
        cancelled,
    )
}

#[cfg(not(test))]
fn prepare_settled_build(
    canonical: &impl WalletBuildReplaySource,
    wallet_path: &Path,
    options: RocksDbWalletBuildOptions,
    cancelled: &(dyn Fn() -> bool + Sync),
) -> Result<SettledBuild, RocksDbWalletError> {
    prepare_settled_build_inner(
        canonical,
        wallet_path,
        options.resource_budget.into(),
        options,
        cancelled,
    )
}

fn prepare_settled_build_inner(
    canonical: &impl WalletBuildReplaySource,
    wallet_path: &Path,
    resources: RocksDbOpenResources,
    options: RocksDbWalletBuildOptions,
    cancelled: &(dyn Fn() -> bool + Sync),
) -> Result<SettledBuild, RocksDbWalletError> {
    let started = Instant::now();
    if options.accumulator_hashing_workers.get() > MAX_ACCUMULATOR_HASHING_WORKERS {
        return Err(RocksDbWalletError::AccumulatorHashingWorkersOutOfRange {
            workers: options.accumulator_hashing_workers.get(),
            maximum: MAX_ACCUMULATOR_HASHING_WORKERS,
        });
    }
    let ready = canonical.build_ready_evidence();
    validate_canonical_schema(&ready)?;
    check_cancelled(cancelled)?;
    let checkpoint = ready.sequence_checkpoint;
    let network = canonical.build_network();
    let lock = WalletBuildLock::acquire(wallet_path)?;
    remove_abandoned_build_paths(wallet_path, &lock)?;
    let staging = FreshWalletProjectionStaging::create(projection_staging_path(wallet_path))?;
    let phase_started = Instant::now();
    let build_store = RocksDbWalletBuildStore::create_fresh_with_resources(
        wallet_path,
        network,
        WalletProjectionBuildPlan::new(checkpoint.through()),
        options.supported_reorg_depth,
        resources,
    )?;
    let builder = RocksDbWalletBuilder::create_fresh(build_store)?;
    let store_initialization = phase_started.elapsed();
    let progress = BuildProgress::new(cancelled);
    let mut prepared = load_settled_ssts(
        canonical,
        &ready,
        staging.path(),
        &builder,
        (options, &progress),
    )?;
    if prepared.first_block != ready.first_retained_block {
        return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
            reason: "settled load starts at a different retained block",
        });
    }
    check_cancelled(cancelled)?;
    let phase_started = Instant::now();
    builder.ingest_projection_ssts(&mut prepared, &progress)?;
    let row_load = phase_started.elapsed();

    check_cancelled(cancelled)?;
    let phase_started = Instant::now();
    let (cold_build, flush_and_cold_reopen_phases) = builder.reopen_for_validation()?;
    let flush_and_cold_reopen = phase_started.elapsed();

    let phase_started = Instant::now();
    let source_position = canonical_source_identity(&ready).source_position();
    let validated =
        validate_settled_rows(cold_build, &prepared, source_position, options, &progress)?;
    let cold_validation = phase_started.elapsed();
    let report = settled_report(
        &prepared,
        validated.validation_evidence(),
        &WalletBuildPhaseDurations {
            store_initialization,
            row_load,
            flush_and_cold_reopen,
            flush_and_cold_reopen_phases,
            cold_validation,
            ..WalletBuildPhaseDurations::default()
        },
        source_position,
    );
    staging.remove()?;
    Ok(SettledBuild {
        _lock: lock,
        validated,
        report,
        checkpoint,
        started,
    })
}

fn validate_settled_rows(
    cold_build: ColdRocksDbWalletBuild,
    prepared: &PreparedWalletProjectionLoad,
    position: WalletProjectionSourcePosition,
    options: RocksDbWalletBuildOptions,
    progress: &BuildProgress<'_>,
) -> Result<ValidatedRocksDbWalletBuild, RocksDbWalletError> {
    let prefix = WalletProjectionReadyEvidence {
        source_position: WalletProjectionSourcePosition::new(
            position.chain_epoch_id,
            prepared.tip,
            position.event_sequence,
        ),
        source_sequence_digest: prepared.source_sequence_digest,
        settled_tip: prepared.tip,
        projection_digest: prepared.projection_digest,
        projection_accumulator: prepared.projection_accumulator.clone(),
        row_counts: prepared.row_counts,
        utxo_summary: prepared.utxo_summary.clone(),
    };
    let config = WalletColdValidationConfig {
        max_accounted_reorg_undo_bytes: options.max_accounted_reorg_undo_bytes,
        family_scan_ranges: options.accumulator_hashing_workers,
        min_rows_per_scan_range: MIN_ROWS_PER_SCAN_RANGE,
        progress: Some(progress),
    };
    cold_build.validate_rows(prefix, config)
}

fn load_settled_ssts(
    canonical: &impl WalletBuildReplaySource,
    ready: &CanonicalStoreReadyEvidence,
    staging: &Path,
    builder: &RocksDbWalletBuilder,
    (options, progress): (RocksDbWalletBuildOptions, &BuildProgress<'_>),
) -> Result<PreparedWalletProjectionLoad, RocksDbWalletError> {
    let checkpoint = ready.sequence_checkpoint;
    let network = canonical.build_network();
    write_projection_ssts_from_provider(
        WalletProjectionLoadConfig {
            staging_path: staging,
            options: &builder.column_family_options(),
            network,
            first_retained_block: ready.first_retained_block,
            settled_tip: checkpoint.through(),
            supported_reorg_depth: options.supported_reorg_depth,
            max_outpoint_sort_memory_bytes: options.max_outpoint_sort_memory_bytes,
            max_secondary_sort_memory_bytes_per_sorter: options
                .max_secondary_sort_memory_bytes_per_sorter,
            max_temporary_file_bytes_per_sorter: options.max_temporary_file_bytes_per_sorter,
            sst_target_logical_bytes: options.sst_target_logical_bytes,
            max_accounted_reorg_undo_bytes: options.max_accounted_reorg_undo_bytes,
            accumulator_hashing_workers: options.accumulator_hashing_workers,
            scan_chunk_blocks: DEFAULT_CANONICAL_SCAN_CHUNK_BLOCKS,
            progress: Some(progress),
        },
        &canonical.build_slice_provider(),
        checkpoint,
    )
}

fn settled_report(
    prepared: &PreparedWalletProjectionLoad,
    validation: WalletColdValidationEvidence,
    phases: &WalletBuildPhaseDurations,
    source_position: WalletProjectionSourcePosition,
) -> RocksDbWalletBuildReport {
    let counters = prepared.counters;
    let load = prepared.phase_durations;
    RocksDbWalletBuildReport {
        source_position,
        source_sequence_digest: prepared.source_sequence_digest,
        settled_tip: prepared.tip,
        projection_digest: prepared.projection_digest,
        projection_accumulator: prepared.projection_accumulator.clone(),
        row_counts: prepared.row_counts,
        utxo_summary: prepared.utxo_summary.clone(),
        scanned_block_count: counters.scanned_block_count,
        scanned_transaction_count: counters.scanned_transaction_count,
        staged_output_count: counters.staged_output_count,
        staged_spend_count: counters.staged_spend_count,
        historical_prevout_read_count: counters.historical_prevout_read_count,
        outpoint_sort: prepared.outpoint_sort_evidence,
        address_index_sort: prepared.address_index_sort_evidence,
        address_transaction_sort: prepared.address_transaction_sort_evidence,
        outpoint_sort_durations: prepared.outpoint_sort_durations,
        address_index_sort_durations: prepared.address_index_sort_durations,
        address_transaction_sort_durations: prepared.address_transaction_sort_durations,
        peak_accounted_reorg_undo_bytes: 0,
        max_accounted_reorg_undo_bytes: counters.max_accounted_reorg_undo_bytes,
        cold_validation_peak_accounted_reorg_undo_bytes: validation.peak_accounted_reorg_undo_bytes,
        cold_validation_max_accounted_reorg_undo_bytes: validation.max_accounted_reorg_undo_bytes,
        cold_validation_random_read_count: validation.random_read_count,
        logical_row_bytes: prepared.logical_row_bytes,
        sst_file_bytes: prepared.sst_file_bytes,
        sst_file_count: prepared.sst_file_count,
        phase_durations: WalletBuildPhaseDurations {
            canonical_scan: load.canonical_scan,
            outpoint_sort: load.outpoint_sort,
            outpoint_merge: load.outpoint_merge,
            secondary_row_derivation: load.secondary_row_derivation,
            secondary_row_derivation_phases: load.secondary_row_derivation_phases,
            sst_write: load.sst_write,
            logical_evidence: load.logical_evidence,
            cold_validation_phases: validation.phase_durations,
            ..*phases
        },
    }
}

fn check_cancelled(cancelled: &dyn Fn() -> bool) -> Result<(), RocksDbWalletError> {
    if cancelled() {
        return Err(RocksDbWalletError::ProjectionBuildCancelled);
    }
    Ok(())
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

fn validate_canonical_schema(
    ready: &CanonicalStoreReadyEvidence,
) -> Result<(), RocksDbWalletError> {
    if ready.schema_version != zinder_store::CANONICAL_STORE_SCHEMA_VERSION {
        return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
            reason: "canonical store schema version differs from the RocksDB canonical store contract",
        });
    }
    if ready.replay_contract() != zinder_wallet_projection::REQUIRED_CANONICAL_REPLAY_CONTRACT {
        return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
            reason: "canonical replay contract differs from the wallet projection contract",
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
/// [`RocksDbWalletBuildStore::discard_unpublished`], which checks the build lock.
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

    #[test]
    fn build_wallet_from_canonical_primary_serial_exceeds_4096_blocks()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations =
            zinder_testkit::network_upgrade_fixtures::sample_regtest_upgrade_activations();
        let chain = zinder_testkit::ChainFixture::new(zinder_core::Network::ZcashRegtest)
            .extend_blocks(4_100);
        let baseline = zinder_testkit::CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(4_100))
            .with_settled_tip(BlockHeight::new(4_098));
        let mut writer = zinder_testkit::CanonicalWriterFixture::publish(&baseline, &activations)?;
        let mut store = writer.take_canonical_primary()?;
        let share = store.enable_primary_publication(std::time::Duration::from_secs(30))?;

        let dir = tempfile::TempDir::new()?;
        let mut options = RocksDbWalletBuildOptions::for_local_tests();
        options.accumulator_hashing_workers = NonZeroU32::MIN;
        let outcome = build_wallet_from_canonical_primary(
            &share,
            dir.path().join("wallet-serial-4100"),
            options,
            || false,
        )?;
        assert_eq!(outcome.report.scanned_block_count, 4_098);
        assert_eq!(
            outcome.store.ready_evidence().source_position.tip.height,
            BlockHeight::new(4_100)
        );
        Ok(())
    }
}
