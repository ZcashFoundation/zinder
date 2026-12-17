//! Generation-scoped transparent-address summaries and balance ranking.
//!
//! Snapshot bootstrap writes a new generation without touching the shared
//! chain-event cursor, then activates that generation in one metadata write.
//! A snapshot built from genesis has no base rows; a store that has applied no
//! block can instead activate an empty genesis generation directly.
//! Steady-state blocks mutate only the active generation and persist complete
//! before-images by height, allowing a reorg batch to restore summaries,
//! ranking keys, aggregate statistics, and coverage atomically. The same
//! before-images let a read pinned to an earlier block answer as the generation
//! stood at that block.

use std::collections::{HashMap, HashSet};

use rust_rocksdb::WriteBatch;
use zinder_core::wire::{encode_height_key_ascending, encode_transparent_lock_hash};
use zinder_core::{BlockHash, BlockHeight, BlockId, TransparentLock, TransparentLockHash};

use crate::MaterializedViewRead;
use crate::consumer::address_value_event::{AddressValueEventKind, address_value_events};
use crate::consumer::{
    BlockCommitContext, BlockKeyedConsumer, MaterializedViewConsumerCtx,
    MaterializedViewConsumerError, MaterializedViewConsumerName, MaterializedViewConsumerSchema,
};
use crate::error::{MaterializedViewStoreColumnFamily, MaterializedViewStoreError};
use crate::store::{MaterializedViewStore, MaterializedViewStoreReadSnapshot};

/// Generation-prefixed per-address summary rows.
pub const TRANSPARENT_ADDRESS_RANKING_SUMMARY_COLUMN_FAMILY: &str =
    "transparent_address_ranking_summary";
/// Generation-prefixed `(balance descending, lock hash ascending)` rows.
pub const TRANSPARENT_ADDRESS_RANKING_INDEX_COLUMN_FAMILY: &str =
    "transparent_address_ranking_index";
/// Per-height before-image journals used by steady-state reorg rollback.
pub const TRANSPARENT_ADDRESS_RANKING_UNDO_COLUMN_FAMILY: &str = "transparent_address_ranking_undo";
/// Active-generation and in-progress snapshot-build metadata.
pub const TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY: &str =
    "transparent_address_ranking_metadata";

/// Column families owned by the ranking consumer.
pub const TRANSPARENT_ADDRESS_RANKING_COLUMN_FAMILIES: &[&str] = &[
    TRANSPARENT_ADDRESS_RANKING_SUMMARY_COLUMN_FAMILY,
    TRANSPARENT_ADDRESS_RANKING_INDEX_COLUMN_FAMILY,
    TRANSPARENT_ADDRESS_RANKING_UNDO_COLUMN_FAMILY,
    TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY,
];

/// Stable consumer identity used by materialized-view cursor persistence.
pub const TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME: MaterializedViewConsumerName =
    MaterializedViewConsumerName::from_static("transparent_address_ranking");

/// On-disk contract for transparent-address ranking.
///
/// Version 3 ranks post-quantum keys beside P2PKH and P2SH scripts and keeps
/// an aggregate total for each of the three kinds.
pub const TRANSPARENT_ADDRESS_RANKING_SCHEMA: MaterializedViewConsumerSchema =
    MaterializedViewConsumerSchema::new(
        TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME,
        3,
        TRANSPARENT_ADDRESS_RANKING_COLUMN_FAMILIES,
    );

const ACTIVE_METADATA_KEY: &[u8] = b"active";
const BUILD_METADATA_KEY: &[u8] = b"build";
const BUILD_MANIFEST_KEY: &[u8] = b"build_manifest";
const FORMAT_VERSION: u8 = 1;
const GENERATION_LEN: usize = 8;
const ADDRESS_HASH_LEN: usize = 32;
const SUMMARY_KEY_LEN: usize = GENERATION_LEN + ADDRESS_HASH_LEN;
const RANKING_KEY_LEN: usize = GENERATION_LEN + 8 + ADDRESS_HASH_LEN;
const SUMMARY_FIXED_LEN: usize = 2 + (4 * 8) + (4 * 8) + 4;
const METADATA_LEN: usize = 1 + (11 * 8) + 4 + 1 + 4 + 4 + 1;
const SCRIPT_LOCK_FLAG: u8 = 1;
const POST_QUANTUM_LOCK_FLAG: u8 = 1 << 5;
const POST_QUANTUM_LOCK_LEN: usize = 2 + 32;
const SNAPSHOT_BUILD_MANIFEST_LEN: usize = 1 + 8 + 4 + 32 + 1 + 4 + 4 + 1 + 4 + 32 + 8 + 8 + 1;
const UNDO_KEY_LEN: usize = GENERATION_LEN + 4;
const UNDO_HEADER_LEN: usize = 1 + 8 + 32 + 4 + METADATA_LEN + 4;
const ABSENT_SUMMARY_LEN: u32 = u32::MAX;
const TOP_TEN: usize = 10;
const TOP_ONE_HUNDRED: usize = 100;
/// Hard native bound for one ranking page.
pub const TRANSPARENT_ADDRESS_RANKING_MAX_PAGE_SIZE: usize = 500;
/// Most blocks one block-pinned summary read rewinds through undo journals.
///
/// The ranking normally leads a reader's chain epoch only by the blocks the
/// wallet query has not published yet, so the bound limits per-read work
/// without refusing ordinary reads.
pub const TRANSPARENT_ADDRESS_RANKING_MAX_REWIND_BLOCKS: u32 = 1_000;

/// Lifetime facts and current balance for one transparent lock hash.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressSummary {
    /// The address's lock, its script or post-quantum key, when a snapshot or
    /// received output supplied it.
    pub lock: Option<TransparentLock>,
    /// Current confirmed balance in zatoshis.
    pub balance_zat: u64,
    /// Confirmed value ever received over covered history.
    pub total_received_zat: u64,
    /// Confirmed value ever spent over covered history.
    pub total_sent_zat: u64,
    /// Distinct confirmed transactions touching this address.
    pub distinct_transaction_count: u64,
    /// Earliest covered transaction time.
    pub first_seen_unix_seconds: Option<i64>,
    /// Latest covered transaction time.
    pub last_seen_unix_seconds: Option<i64>,
    /// Snapshot-provided lower-extrema fallback retained across tail updates.
    pub snapshot_first_seen_unix_seconds: Option<i64>,
    /// Snapshot-provided upper-extrema fallback retained across tail updates.
    pub snapshot_last_seen_unix_seconds: Option<i64>,
}

impl TransparentAddressSummary {
    fn effective_first_seen_unix_seconds(&self) -> Option<i64> {
        minimum_optional(
            self.first_seen_unix_seconds,
            self.snapshot_first_seen_unix_seconds,
        )
    }

    fn effective_last_seen_unix_seconds(&self) -> Option<i64> {
        maximum_optional(
            self.last_seen_unix_seconds,
            self.snapshot_last_seen_unix_seconds,
        )
    }
}

/// One summary row supplied by an ingest-owned snapshot scan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressRankingSnapshotRow {
    /// Lock hash that keys the address in the ranking.
    pub lock_hash: TransparentLockHash,
    /// Snapshot summary to persist in the target generation.
    pub summary: TransparentAddressSummary,
}

/// Canonical boundaries and row cardinality pinned before a snapshot build.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransparentAddressRankingSnapshotPlan {
    /// New generation prefix. Generations increase monotonically.
    pub generation: u64,
    /// Settled base height represented by the initial snapshot rows.
    pub base_height: BlockHeight,
    /// Canonical block hash at `base_height`.
    pub base_block_hash: BlockHash,
    /// Visible height reached by cursor-neutral tail seeding before activation.
    pub target_height: BlockHeight,
    /// Canonical block hash at `target_height`.
    pub target_block_hash: BlockHash,
    /// Exact number of summary rows expected in the settled snapshot.
    pub expected_summary_count: u64,
    /// Completeness of the settled base rows.
    pub base_coverage: TransparentAddressRankingCoverage,
}

impl TransparentAddressRankingSnapshotPlan {
    const fn with_target_of(self, other: Self) -> Self {
        Self {
            target_height: other.target_height,
            target_block_hash: other.target_block_hash,
            ..self
        }
    }
}

/// Completeness claims attached to one active or building generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransparentAddressRankingCoverage {
    /// Height through which current balances are complete.
    pub balance_complete_through_height: BlockHeight,
    /// First height included in lifetime statistics, when known.
    pub history_complete_from_height: Option<BlockHeight>,
    /// Last contiguous height included in lifetime statistics, when known.
    pub history_complete_through_height: Option<BlockHeight>,
    /// Whether lifetime totals and extrema cover the canonical history.
    pub lifetime_statistics_complete: bool,
}

impl TransparentAddressRankingCoverage {
    /// Coverage of a generation that has applied no block above genesis.
    ///
    /// Balances are complete through height 0, and lifetime history is
    /// complete over the empty range that starts at height 1. Applying height
    /// 1 extends both, so a generation built from genesis keeps complete
    /// lifetime statistics.
    #[must_use]
    pub const fn at_genesis() -> Self {
        Self {
            balance_complete_through_height: BlockHeight::new(0),
            history_complete_from_height: Some(BlockHeight::new(1)),
            history_complete_through_height: Some(BlockHeight::new(0)),
            lifetime_statistics_complete: true,
        }
    }
}

/// Positive-address count and balance for one standard script template.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TransparentAddressScriptTypeTotals {
    /// Number of positive-balance addresses using this script template.
    pub positive_address_count: u64,
    /// Balance sum over those addresses.
    pub total_positive_balance_zat: u64,
}

/// Durable aggregate and coverage metadata for a generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransparentAddressRankingMetadata {
    /// Generation prefix used by summary and ranking keys.
    pub generation: u64,
    /// Number of positive-balance ranked summaries: standard P2PKH and P2SH
    /// scripts and post-quantum keys.
    pub positive_address_count: u64,
    /// Balance sum over those positive standard summaries.
    pub total_positive_balance_zat: u64,
    /// Balance sum over the first ten ranked summaries.
    pub top_10_balance_zat: u64,
    /// Balance sum over the first one hundred ranked summaries.
    pub top_100_balance_zat: u64,
    /// Aggregate for positive exact P2PKH scripts.
    pub p2pkh: TransparentAddressScriptTypeTotals,
    /// Aggregate for positive exact P2SH scripts.
    pub p2sh: TransparentAddressScriptTypeTotals,
    /// Aggregate for positive post-quantum keys.
    pub post_quantum: TransparentAddressScriptTypeTotals,
    /// Balance and lifetime-history completeness.
    pub coverage: TransparentAddressRankingCoverage,
}

impl TransparentAddressRankingMetadata {
    fn empty(generation: u64, coverage: TransparentAddressRankingCoverage) -> Self {
        Self {
            generation,
            positive_address_count: 0,
            total_positive_balance_zat: 0,
            top_10_balance_zat: 0,
            top_100_balance_zat: 0,
            p2pkh: TransparentAddressScriptTypeTotals::default(),
            p2sh: TransparentAddressScriptTypeTotals::default(),
            post_quantum: TransparentAddressScriptTypeTotals::default(),
            coverage,
        }
    }
}

/// One row returned by a ranking page.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressRankingEntry {
    /// One-based rank in deterministic ranking order.
    pub rank: u64,
    /// Lock hash identifying the summary.
    pub lock_hash: TransparentLockHash,
    /// Full summary associated with the rank.
    pub summary: TransparentAddressSummary,
}

/// A bounded offset page plus generation-wide aggregate metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressRankingPage {
    /// Ranked rows after the requested offset.
    pub entries: Vec<TransparentAddressRankingEntry>,
    /// Metadata for the generation read by this page.
    pub metadata: TransparentAddressRankingMetadata,
}

/// One address summary as the active generation stood at a requested block.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressSummaryAtBlock {
    /// Generation the summary was read from.
    pub generation: u64,
    /// Summary at the answered height, or `None` when the address had no
    /// covered activity by then.
    pub summary: Option<TransparentAddressSummary>,
    /// Coverage of the answered state. Balances are complete through the
    /// requested height, or through a lower height while the generation has
    /// not reached the requested block yet.
    pub coverage: TransparentAddressRankingCoverage,
    /// Last block the generation applied, when it has not reached the
    /// requested block and that block could still be replaced by a reorg.
    ///
    /// The generation may still hold a branch the requested chain no longer
    /// contains, so a caller serves the answer only after confirming this
    /// block is on the requested chain.
    pub trailing_tip: Option<BlockId>,
}

#[derive(Clone, Debug, Default)]
struct AddressBlockDelta {
    received_zat: u64,
    sent_zat: u64,
    transaction_positions: HashSet<u32>,
    lock: Option<TransparentLock>,
}

#[derive(Clone, Debug)]
struct UndoJournal {
    generation: u64,
    block_hash: BlockHash,
    metadata_before: TransparentAddressRankingMetadata,
    summaries_before: Vec<(TransparentLockHash, Option<TransparentAddressSummary>)>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SnapshotBuildManifest {
    plan: TransparentAddressRankingSnapshotPlan,
    written_summary_count: u64,
    base_rows_complete: bool,
}

struct SummaryTransition<'summary> {
    lock_hash: TransparentLockHash,
    before: Option<&'summary TransparentAddressSummary>,
    after: Option<TransparentAddressSummary>,
}

/// Materializes generation-scoped transparent-address ranking state.
#[derive(Default)]
pub struct TransparentAddressRankingConsumer {
    pending_summaries: HashMap<TransparentLockHash, Option<TransparentAddressSummary>>,
    pending_metadata: Option<TransparentAddressRankingMetadata>,
    reverted_addresses: HashSet<TransparentLockHash>,
    restored_revert_metadata: bool,
}

impl TransparentAddressRankingConsumer {
    /// Builds an empty consumer with no pending batch overlay.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns true only for exact P2PKH or P2SH `scriptPubKey` templates.
    #[must_use]
    pub fn is_standard_transparent_script(script_pub_key: &[u8]) -> bool {
        is_p2pkh_script(script_pub_key) || is_p2sh_script(script_pub_key)
    }

    /// Reads metadata for the atomically active generation.
    pub fn active_metadata(
        store: &MaterializedViewStore,
    ) -> Result<Option<TransparentAddressRankingMetadata>, MaterializedViewStoreError> {
        read_metadata(store, ACTIVE_METADATA_KEY)
    }

    /// Reads metadata for an in-progress snapshot generation.
    pub fn build_metadata(
        store: &MaterializedViewStore,
    ) -> Result<Option<TransparentAddressRankingMetadata>, MaterializedViewStoreError> {
        read_metadata(store, BUILD_METADATA_KEY)
    }

    /// Initializes or resumes one canonically pinned inactive snapshot build.
    ///
    /// A build with the same generation, base, and row count resumes under the
    /// requested target when its tail has not passed that target, so a build
    /// that follows a moving visible tip keeps its progress. A retained tail
    /// is not trusted to be canonical: every later tail block must extend the
    /// block applied below it, and activation proves the target block, so a
    /// tail left on a replaced branch fails instead of activating. Any other
    /// stale build is cleared before the new plan is persisted, so rows absent
    /// from a restarted canonical snapshot cannot survive.
    pub fn initialize_snapshot_generation(
        store: &MaterializedViewStore,
        plan: TransparentAddressRankingSnapshotPlan,
    ) -> Result<(), TransparentAddressRankingConsumerError> {
        validate_snapshot_plan(plan)?;
        if plan.generation == 0 || plan.generation == u64::MAX {
            return Err(TransparentAddressRankingConsumerError::InvalidGeneration {
                generation: plan.generation,
            });
        }
        if Self::active_metadata(store)?.is_some_and(|active| active.generation >= plan.generation)
        {
            return Err(TransparentAddressRankingConsumerError::InvalidGeneration {
                generation: plan.generation,
            });
        }
        let requested = SnapshotBuildManifest {
            plan,
            written_summary_count: 0,
            base_rows_complete: false,
        };
        let existing_build = read_snapshot_build_manifest(store)?;
        if let Some(existing) = existing_build {
            if existing.plan == plan {
                return Ok(());
            }
            if existing.plan.with_target_of(plan) == plan
                && Self::build_metadata(store)?.is_some_and(|metadata| {
                    metadata.generation == plan.generation
                        && metadata.coverage.balance_complete_through_height <= plan.target_height
                })
            {
                store.put_consumer(
                    TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY,
                    BUILD_MANIFEST_KEY,
                    &encode_snapshot_build_manifest(SnapshotBuildManifest { plan, ..existing }),
                )?;
                return Ok(());
            }
        }
        let mut batch = WriteBatch::default();
        if let Some(existing) = existing_build {
            stage_generation_clear(store, &mut batch, existing.plan.generation)?;
        }
        stage_generation_clear(store, &mut batch, plan.generation)?;
        let metadata_cf =
            store.consumer_column_family(TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY)?;
        batch.put_cf(
            &metadata_cf,
            BUILD_METADATA_KEY,
            encode_metadata(TransparentAddressRankingMetadata::empty(
                plan.generation,
                plan.base_coverage,
            )),
        );
        batch.put_cf(
            &metadata_cf,
            BUILD_MANIFEST_KEY,
            encode_snapshot_build_manifest(requested),
        );
        store.write_consumer_batch(TRANSPARENT_ADDRESS_RANKING_SCHEMA.name, &batch)?;
        Ok(())
    }

    /// Atomically writes one idempotent snapshot batch into an inactive generation.
    ///
    /// This API does not read or advance the chain-event cursor. Repeating rows
    /// replaces their previous generation-local values and updates build
    /// aggregates by checked subtraction and addition.
    pub fn write_snapshot_batch(
        store: &MaterializedViewStore,
        generation: u64,
        rows: &[TransparentAddressRankingSnapshotRow],
    ) -> Result<(), TransparentAddressRankingConsumerError> {
        let mut metadata = Self::build_metadata(store)?
            .ok_or(TransparentAddressRankingConsumerError::SnapshotBuildMissing { generation })?;
        if metadata.generation != generation {
            return Err(
                TransparentAddressRankingConsumerError::SnapshotBuildConflict {
                    requested_generation: generation,
                    existing_generation: metadata.generation,
                },
            );
        }
        let mut manifest = read_snapshot_build_manifest(store)?
            .filter(|manifest| manifest.plan.generation == generation)
            .ok_or(TransparentAddressRankingConsumerError::SnapshotBuildMissing { generation })?;
        if manifest.base_rows_complete {
            return Err(TransparentAddressRankingConsumerError::SnapshotBaseAlreadyComplete);
        }
        let mut seen = HashSet::with_capacity(rows.len());
        let mut batch = WriteBatch::default();
        let summary_cf =
            store.consumer_column_family(TRANSPARENT_ADDRESS_RANKING_SUMMARY_COLUMN_FAMILY)?;
        let ranking_cf =
            store.consumer_column_family(TRANSPARENT_ADDRESS_RANKING_INDEX_COLUMN_FAMILY)?;
        for row in rows {
            if !seen.insert(row.lock_hash) {
                return Err(TransparentAddressRankingConsumerError::DuplicateSnapshotAddress);
            }
            validate_summary(row.lock_hash, &row.summary)?;
            let key = summary_key(generation, row.lock_hash);
            let existing = store
                .get_consumer(TRANSPARENT_ADDRESS_RANKING_SUMMARY_COLUMN_FAMILY, &key)?
                .map(|payload| decode_summary(&payload))
                .transpose()?;
            if existing.is_none() {
                manifest.written_summary_count = manifest
                    .written_summary_count
                    .checked_add(1)
                    .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
            }
            if let Some(existing) = &existing {
                stage_ranking_delete(&mut batch, &ranking_cf, generation, row.lock_hash, existing);
                remove_from_aggregate(&mut metadata, existing)?;
            }
            let encoded = encode_summary(&row.summary)?;
            batch.put_cf(&summary_cf, key, encoded.as_slice());
            stage_ranking_put(
                &mut batch,
                &ranking_cf,
                generation,
                row.lock_hash,
                &row.summary,
            )?;
            add_to_aggregate(&mut metadata, &row.summary)?;
        }
        let metadata_cf =
            store.consumer_column_family(TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY)?;
        batch.put_cf(&metadata_cf, BUILD_METADATA_KEY, encode_metadata(metadata));
        batch.put_cf(
            &metadata_cf,
            BUILD_MANIFEST_KEY,
            encode_snapshot_build_manifest(manifest),
        );
        store.write_consumer_batch(TRANSPARENT_ADDRESS_RANKING_SCHEMA.name, &batch)?;
        Ok(())
    }

    /// Seals the settled snapshot rows before cursor-neutral tail seeding.
    pub fn finalize_snapshot_base(
        store: &MaterializedViewStore,
        generation: u64,
    ) -> Result<(), TransparentAddressRankingConsumerError> {
        let mut manifest = read_snapshot_build_manifest(store)?
            .filter(|manifest| manifest.plan.generation == generation)
            .ok_or(TransparentAddressRankingConsumerError::SnapshotBuildMissing { generation })?;
        if manifest.written_summary_count != manifest.plan.expected_summary_count {
            return Err(
                TransparentAddressRankingConsumerError::SnapshotRowCountMismatch {
                    expected: manifest.plan.expected_summary_count,
                    actual: manifest.written_summary_count,
                },
            );
        }
        manifest.base_rows_complete = true;
        store.put_consumer(
            TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY,
            BUILD_MANIFEST_KEY,
            &encode_snapshot_build_manifest(manifest),
        )?;
        Ok(())
    }

    /// Applies contiguous canonical blocks to an inactive settled base in one
    /// write.
    ///
    /// The write is cursor-neutral and persists the same undo journals normal
    /// live dispatch would need if a later reorg reaches these heights. Blocks
    /// at or below the build's coverage are verified against their journals
    /// instead of being applied again.
    pub fn write_snapshot_tail_blocks(
        store: &MaterializedViewStore,
        generation: u64,
        blocks: &[BlockCommitContext],
    ) -> Result<(), TransparentAddressRankingConsumerError> {
        let (manifest, metadata) = sealed_snapshot_build(store, generation)?;
        let mut batch = WriteBatch::default();
        let consumer = Self::stage_snapshot_tail(store, &manifest, metadata, blocks, &mut batch)?;
        let Some(mut updated) = consumer
            .pending_metadata
            .filter(|updated| updated.coverage != metadata.coverage)
        else {
            return Ok(());
        };
        let (top_ten_sum, top_hundred_sum) =
            top_balance_sums_with_overlay(store, generation, &consumer.pending_summaries)?;
        updated.top_10_balance_zat = top_ten_sum;
        updated.top_100_balance_zat = top_hundred_sum;
        let metadata_cf =
            store.consumer_column_family(TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY)?;
        batch.put_cf(&metadata_cf, BUILD_METADATA_KEY, encode_metadata(updated));
        store.write_consumer_batch(TRANSPARENT_ADDRESS_RANKING_SCHEMA.name, &batch)?;
        Ok(())
    }

    /// Atomically activates a built generation at one chain-event boundary.
    ///
    /// `unsettled_tail` carries the canonical blocks between the build's
    /// coverage and its target. They are applied in the same write that
    /// activates the generation and adopts `cursor_bytes`, so an interrupted
    /// activation never leaves replaceable blocks in an inactive build.
    /// Repeating an activation that already happened returns the active
    /// metadata when the active cursor matches.
    pub fn activate_snapshot_generation_at_cursor(
        store: &MaterializedViewStore,
        generation: u64,
        unsettled_tail: &[BlockCommitContext],
        cursor_bytes: &[u8],
    ) -> Result<TransparentAddressRankingMetadata, TransparentAddressRankingConsumerError> {
        let Some(metadata) = Self::build_metadata(store)? else {
            let active = Self::active_metadata(store)?
                .filter(|active| active.generation == generation)
                .ok_or(
                    TransparentAddressRankingConsumerError::SnapshotBuildMissing { generation },
                )?;
            let persisted_cursor =
                store.get_chain_event_cursor(TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME)?;
            if persisted_cursor.as_deref() != Some(cursor_bytes) {
                return Err(TransparentAddressRankingConsumerError::ActiveCursorMismatch);
            }
            return Ok(active);
        };
        if metadata.generation != generation {
            return Err(
                TransparentAddressRankingConsumerError::SnapshotBuildConflict {
                    requested_generation: generation,
                    existing_generation: metadata.generation,
                },
            );
        }
        let (manifest, metadata) = sealed_snapshot_build(store, generation)?;
        let mut batch = WriteBatch::default();
        let consumer =
            Self::stage_snapshot_tail(store, &manifest, metadata, unsettled_tail, &mut batch)?;
        let mut metadata = consumer
            .pending_metadata
            .ok_or(TransparentAddressRankingConsumerError::SnapshotTailIncomplete)?;
        let target_height = manifest.plan.target_height;
        if metadata.coverage.balance_complete_through_height != target_height
            || metadata.coverage.history_complete_through_height != Some(target_height)
        {
            return Err(TransparentAddressRankingConsumerError::SnapshotTailIncomplete);
        }
        match unsettled_tail.last() {
            Some(block) if block.height == target_height => {
                if block.block_hash != manifest.plan.target_block_hash {
                    return Err(TransparentAddressRankingConsumerError::SnapshotTargetMismatch);
                }
            }
            Some(_) | None => verify_snapshot_target(store, &manifest)?,
        }
        let (top_ten_sum, top_hundred_sum) =
            top_balance_sums_with_overlay(store, generation, &consumer.pending_summaries)?;
        metadata.top_10_balance_zat = top_ten_sum;
        metadata.top_100_balance_zat = top_hundred_sum;
        let metadata_cf =
            store.consumer_column_family(TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY)?;
        batch.put_cf(&metadata_cf, ACTIVE_METADATA_KEY, encode_metadata(metadata));
        batch.delete_cf(&metadata_cf, BUILD_METADATA_KEY);
        batch.delete_cf(&metadata_cf, BUILD_MANIFEST_KEY);
        store.stage_chain_event_cursor(
            &mut batch,
            TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME,
            cursor_bytes,
        )?;
        store.write_consumer_batch(TRANSPARENT_ADDRESS_RANKING_SCHEMA.name, &batch)?;
        Ok(metadata)
    }

    /// Activates a built generation at the block the other views last applied.
    ///
    /// The ingest replay host uses this while the other views rebuild from
    /// canonical heights without a shared chain-event cursor. The build must
    /// cover exactly `joined.height` with the block `joined` names, so the
    /// generation continues at the next height the shared replay dispatches.
    /// The generation joins without a cursor; the replay page that advances
    /// the shared cursor supplies it. Repeating a join that already happened
    /// returns the active metadata while its coverage still ends at `joined`.
    pub fn activate_snapshot_generation_at_block(
        store: &MaterializedViewStore,
        generation: u64,
        joined: BlockId,
    ) -> Result<TransparentAddressRankingMetadata, TransparentAddressRankingConsumerError> {
        if let Some(active) = Self::active_metadata(store)? {
            if active.generation == generation
                && active.coverage.balance_complete_through_height == joined.height
            {
                return Ok(active);
            }
            return Err(
                TransparentAddressRankingConsumerError::GenerationAlreadyActive {
                    generation: active.generation,
                },
            );
        }
        let (manifest, metadata) = sealed_snapshot_build(store, generation)?;
        if metadata.coverage.balance_complete_through_height != joined.height
            || metadata.coverage.history_complete_through_height != Some(joined.height)
        {
            return Err(TransparentAddressRankingConsumerError::SnapshotTailIncomplete);
        }
        if snapshot_build_tip_hash(store, &manifest, joined.height)? != joined.hash {
            return Err(TransparentAddressRankingConsumerError::SnapshotTargetMismatch);
        }
        let mut batch = WriteBatch::default();
        let metadata_cf =
            store.consumer_column_family(TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY)?;
        batch.put_cf(&metadata_cf, ACTIVE_METADATA_KEY, encode_metadata(metadata));
        batch.delete_cf(&metadata_cf, BUILD_METADATA_KEY);
        batch.delete_cf(&metadata_cf, BUILD_MANIFEST_KEY);
        store.write_consumer_batch(TRANSPARENT_ADDRESS_RANKING_SCHEMA.name, &batch)?;
        Ok(metadata)
    }

    /// Activates an empty generation that has applied no block above genesis.
    ///
    /// A view store that has not materialized any height uses this so the
    /// ranking replays canonical history from height 1 together with the other
    /// views. Any inactive build is discarded. The generation joins without a
    /// chain-event cursor, so the replay that applies height 1 supplies it.
    pub fn activate_genesis_generation(
        store: &MaterializedViewStore,
    ) -> Result<TransparentAddressRankingMetadata, TransparentAddressRankingConsumerError> {
        if let Some(active) = Self::active_metadata(store)? {
            return Err(
                TransparentAddressRankingConsumerError::GenerationAlreadyActive {
                    generation: active.generation,
                },
            );
        }
        let generation = Self::build_metadata(store)?.map_or(1, |build| build.generation);
        let metadata = TransparentAddressRankingMetadata::empty(
            generation,
            TransparentAddressRankingCoverage::at_genesis(),
        );
        let mut batch = WriteBatch::default();
        stage_generation_clear(store, &mut batch, generation)?;
        let metadata_cf =
            store.consumer_column_family(TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY)?;
        batch.delete_cf(&metadata_cf, BUILD_METADATA_KEY);
        batch.delete_cf(&metadata_cf, BUILD_MANIFEST_KEY);
        batch.put_cf(&metadata_cf, ACTIVE_METADATA_KEY, encode_metadata(metadata));
        store.write_consumer_batch(TRANSPARENT_ADDRESS_RANKING_SCHEMA.name, &batch)?;
        Ok(metadata)
    }

    /// Reads one summary from the active generation.
    pub fn summary(
        store: &MaterializedViewStore,
        lock_hash: TransparentLockHash,
    ) -> Result<Option<TransparentAddressSummary>, MaterializedViewStoreError> {
        let Some(metadata) = Self::active_metadata(store)? else {
            return Ok(None);
        };
        let key = summary_key(metadata.generation, lock_hash);
        store
            .get_consumer(TRANSPARENT_ADDRESS_RANKING_SUMMARY_COLUMN_FAMILY, &key)?
            .map(|payload| decode_summary(&payload).map_err(store_decode_error))
            .transpose()
    }

    /// Reads one summary as the active generation stood at `block`.
    ///
    /// A generation that has applied blocks above `block` answers from the
    /// before-images its undo journals keep for those heights, so a read pinned
    /// to an earlier chain epoch still succeeds after the ranking advances. A
    /// generation that has not reached `block` answers from its current rows,
    /// the returned coverage says how far they reach, and
    /// [`TransparentAddressSummaryAtBlock::trailing_tip`] names the block the
    /// caller must find on its chain before serving them. Every read goes
    /// through `snapshot`. Returns `None` when no generation is active.
    ///
    /// # Errors
    ///
    /// Returns an error for which
    /// [`TransparentAddressRankingConsumerError::is_read_block_unavailable`] is
    /// true when the generation applied a different block at `block.height`,
    /// or when reaching that height would rewind more than
    /// [`TRANSPARENT_ADDRESS_RANKING_MAX_REWIND_BLOCKS`] blocks or below the
    /// generation's snapshot base.
    pub fn summary_at_block(
        snapshot: &MaterializedViewStoreReadSnapshot<'_>,
        lock_hash: TransparentLockHash,
        block: BlockId,
    ) -> Result<Option<TransparentAddressSummaryAtBlock>, TransparentAddressRankingConsumerError>
    {
        let Some(active) = snapshot
            .get_consumer(
                TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY,
                ACTIVE_METADATA_KEY,
            )?
            .map(|payload| decode_metadata(&payload))
            .transpose()?
        else {
            return Ok(None);
        };
        let generation = active.generation;
        let current = snapshot
            .get_consumer(
                TRANSPARENT_ADDRESS_RANKING_SUMMARY_COLUMN_FAMILY,
                &summary_key(generation, lock_hash),
            )?
            .map(|payload| decode_summary(&payload))
            .transpose()?;
        let applied_through = active.coverage.balance_complete_through_height;
        if applied_through < block.height {
            let trailing_tip = read_undo_journal_header(snapshot, generation, applied_through)?
                .map(|(_, header)| BlockId::new(applied_through, header.block_hash));
            return Ok(Some(TransparentAddressSummaryAtBlock {
                generation,
                summary: current,
                coverage: active.coverage,
                trailing_tip,
            }));
        }
        verify_read_block(snapshot, generation, block)?;
        let (summary, coverage) = if applied_through == block.height {
            (current, active.coverage)
        } else {
            rewind_summary(snapshot, active, lock_hash, current, block.height)?
        };
        Ok(Some(TransparentAddressSummaryAtBlock {
            generation,
            summary,
            coverage,
            trailing_tip: None,
        }))
    }

    /// Reads a bounded page from the active generation.
    ///
    /// `limit` is intentionally trusted as the server-enforced page bound.
    /// The implementation still checks offset and rank arithmetic.
    pub fn page(
        store: &MaterializedViewStore,
        offset: u64,
        limit: usize,
    ) -> Result<Option<TransparentAddressRankingPage>, MaterializedViewStoreError> {
        let Some(metadata) = Self::active_metadata(store)? else {
            return Ok(None);
        };
        if limit > TRANSPARENT_ADDRESS_RANKING_MAX_PAGE_SIZE {
            return Err(store_decode_error(
                TransparentAddressRankingConsumerError::PageBounds,
            ));
        }
        let (start, end) = generation_range(metadata.generation);
        let rows = store.page_consumer_range(
            TRANSPARENT_ADDRESS_RANKING_INDEX_COLUMN_FAMILY,
            start.as_slice()..=end.as_slice(),
            offset,
            limit,
        )?;
        let mut entries = Vec::with_capacity(rows.len());
        for (index, (key, payload)) in rows.into_iter().enumerate() {
            let (generation, balance_zat, lock_hash) =
                decode_ranking_key(&key).map_err(store_decode_error)?;
            if generation != metadata.generation {
                return Err(store_decode_error(
                    TransparentAddressRankingConsumerError::MalformedRankingKey,
                ));
            }
            let summary = decode_summary(&payload).map_err(store_decode_error)?;
            if summary.balance_zat != balance_zat || !is_ranked_summary(&summary) {
                return Err(store_decode_error(
                    TransparentAddressRankingConsumerError::RankingSummaryMismatch,
                ));
            }
            let rank = offset
                .checked_add(u64::try_from(index).map_err(|_| {
                    store_decode_error(TransparentAddressRankingConsumerError::PageBounds)
                })?)
                .and_then(|rank| rank.checked_add(1))
                .ok_or_else(|| {
                    store_decode_error(TransparentAddressRankingConsumerError::PageBounds)
                })?;
            entries.push(TransparentAddressRankingEntry {
                rank,
                lock_hash,
                summary,
            });
        }
        Ok(Some(TransparentAddressRankingPage { entries, metadata }))
    }

    fn current_metadata(
        &self,
        store: &MaterializedViewStore,
    ) -> Result<TransparentAddressRankingMetadata, TransparentAddressRankingConsumerError> {
        if let Some(metadata) = self.pending_metadata {
            return Ok(metadata);
        }
        Self::active_metadata(store)?
            .ok_or(TransparentAddressRankingConsumerError::ActiveGenerationMissing)
    }

    fn current_summary(
        &self,
        store: &MaterializedViewStore,
        generation: u64,
        lock_hash: TransparentLockHash,
    ) -> Result<Option<TransparentAddressSummary>, TransparentAddressRankingConsumerError> {
        if let Some(summary) = self.pending_summaries.get(&lock_hash) {
            return Ok(summary.clone());
        }
        store
            .get_consumer(
                TRANSPARENT_ADDRESS_RANKING_SUMMARY_COLUMN_FAMILY,
                &summary_key(generation, lock_hash),
            )?
            .map(|payload| decode_summary(&payload))
            .transpose()
    }

    fn stage_snapshot_tail(
        store: &MaterializedViewStore,
        manifest: &SnapshotBuildManifest,
        metadata: TransparentAddressRankingMetadata,
        blocks: &[BlockCommitContext],
        batch: &mut WriteBatch,
    ) -> Result<Self, TransparentAddressRankingConsumerError> {
        let mut consumer = Self::new();
        consumer.pending_metadata = Some(metadata);
        let mut covered_through = metadata.coverage.balance_complete_through_height;
        let mut covered_tip_hash = None;
        let mut ctx = MaterializedViewConsumerCtx { store, batch };
        for block in blocks {
            if block.height > manifest.plan.target_height {
                return Err(TransparentAddressRankingConsumerError::SnapshotTailPastTarget);
            }
            if block.height > covered_through {
                let parent_hash = match covered_tip_hash {
                    Some(hash) => hash,
                    None => snapshot_build_tip_hash(store, manifest, covered_through)?,
                };
                if block.previous_block_hash != parent_hash {
                    return Err(
                        TransparentAddressRankingConsumerError::SnapshotTailDisconnected {
                            height: block.height.value(),
                        },
                    );
                }
            }
            consumer.apply_block(block, &mut ctx).map_err(|error| {
                TransparentAddressRankingConsumerError::SnapshotTail(error.to_string())
            })?;
            if block.height > covered_through {
                covered_through = block.height;
                covered_tip_hash = Some(block.block_hash);
            }
        }
        Ok(consumer)
    }

    fn stage_summary_transition(
        &mut self,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
        generation: u64,
        transition: SummaryTransition<'_>,
    ) -> Result<(), TransparentAddressRankingConsumerError> {
        let summary_cf = ctx
            .store
            .consumer_column_family(TRANSPARENT_ADDRESS_RANKING_SUMMARY_COLUMN_FAMILY)?;
        let ranking_cf = ctx
            .store
            .consumer_column_family(TRANSPARENT_ADDRESS_RANKING_INDEX_COLUMN_FAMILY)?;
        if let Some(before) = transition.before {
            stage_ranking_delete(
                ctx.batch,
                &ranking_cf,
                generation,
                transition.lock_hash,
                before,
            );
        }
        let key = summary_key(generation, transition.lock_hash);
        match &transition.after {
            Some(summary) => {
                let encoded = encode_summary(summary)?;
                ctx.batch.put_cf(&summary_cf, key, encoded.as_slice());
                stage_ranking_put(
                    ctx.batch,
                    &ranking_cf,
                    generation,
                    transition.lock_hash,
                    summary,
                )?;
            }
            None => ctx.batch.delete_cf(&summary_cf, key),
        }
        self.pending_summaries
            .insert(transition.lock_hash, transition.after);
        Ok(())
    }
}

impl BlockKeyedConsumer for TransparentAddressRankingConsumer {
    fn name(&self) -> MaterializedViewConsumerName {
        TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME
    }

    fn begin_batch(
        &mut self,
        _ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), MaterializedViewConsumerError> {
        self.pending_summaries.clear();
        self.pending_metadata = None;
        self.reverted_addresses.clear();
        self.restored_revert_metadata = false;
        Ok(())
    }

    fn apply_block(
        &mut self,
        block: &BlockCommitContext,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), MaterializedViewConsumerError> {
        let spends = block.transparent_spends();
        validate_transparent_spends(block, spends.as_deref())?;

        let mut metadata = self.current_metadata(ctx.store)?;
        if block.height <= metadata.coverage.balance_complete_through_height {
            verify_applied_block(ctx.store, metadata.generation, block)?;
            return Ok(());
        }
        let expected_height = metadata
            .coverage
            .balance_complete_through_height
            .next()
            .ok_or(TransparentAddressRankingConsumerError::CoverageOverflow)?;
        if expected_height != block.height {
            return Err(Box::new(
                TransparentAddressRankingConsumerError::NonContiguousTail {
                    expected_height: expected_height.value(),
                    actual_height: block.height.value(),
                },
            ));
        }
        let mut deltas = aggregate_block_deltas(block, spends.as_deref())?
            .into_iter()
            .collect::<Vec<_>>();
        deltas.sort_unstable_by_key(|(lock_hash, _delta)| lock_hash.as_bytes());
        let mut before_images = Vec::with_capacity(deltas.len());
        for (lock_hash, delta) in deltas {
            let before = self.current_summary(ctx.store, metadata.generation, lock_hash)?;
            before_images.push((lock_hash, before.clone()));
            let after = apply_delta(before.as_ref(), &delta, block.block_time_unix_seconds)?;
            if let Some(before) = &before {
                remove_from_aggregate(&mut metadata, before)?;
            }
            add_to_aggregate(&mut metadata, &after)?;
            self.stage_summary_transition(
                ctx,
                metadata.generation,
                SummaryTransition {
                    lock_hash,
                    before: before.as_ref(),
                    after: Some(after),
                },
            )?;
        }
        // Top-balance sums are recomputed by `finish_batch` after every
        // batch, so a pre-image carries none; a mid-batch value would make the
        // journal depend on how blocks were grouped into batches.
        let metadata_before = TransparentAddressRankingMetadata {
            top_10_balance_zat: 0,
            top_100_balance_zat: 0,
            ..self.current_metadata(ctx.store)?
        };
        let journal = UndoJournal {
            generation: metadata.generation,
            block_hash: block.block_hash,
            metadata_before,
            summaries_before: before_images,
        };
        let undo_cf = ctx
            .store
            .consumer_column_family(TRANSPARENT_ADDRESS_RANKING_UNDO_COLUMN_FAMILY)?;
        ctx.batch.put_cf(
            &undo_cf,
            undo_key(metadata.generation, block.height),
            encode_undo_journal(&journal)?,
        );
        metadata.coverage.balance_complete_through_height = block.height;
        if metadata.coverage.history_complete_through_height
            == Some(metadata_before.coverage.balance_complete_through_height)
        {
            metadata.coverage.history_complete_through_height = Some(block.height);
        }
        self.pending_metadata = Some(metadata);
        Ok(())
    }

    fn revert_block(
        &mut self,
        height: BlockHeight,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), MaterializedViewConsumerError> {
        let active = Self::active_metadata(ctx.store)?
            .ok_or(TransparentAddressRankingConsumerError::ActiveGenerationMissing)?;
        let key = undo_key(active.generation, height);
        let payload = ctx
            .store
            .get_consumer(TRANSPARENT_ADDRESS_RANKING_UNDO_COLUMN_FAMILY, &key)?
            .ok_or_else(
                || TransparentAddressRankingConsumerError::UndoJournalMissing {
                    height: height.value(),
                },
            )?;
        let journal = decode_undo_journal(&payload)?;
        if journal.generation != active.generation {
            return Err(Box::new(
                TransparentAddressRankingConsumerError::UndoGenerationMismatch {
                    height: height.value(),
                    active_generation: active.generation,
                    journal_generation: journal.generation,
                },
            ));
        }
        if !self.restored_revert_metadata {
            self.pending_metadata = Some(journal.metadata_before);
            self.restored_revert_metadata = true;
        }
        for (lock_hash, before) in journal.summaries_before {
            if !self.reverted_addresses.insert(lock_hash) {
                continue;
            }
            let current = self.current_summary(ctx.store, journal.generation, lock_hash)?;
            self.stage_summary_transition(
                ctx,
                journal.generation,
                SummaryTransition {
                    lock_hash,
                    before: current.as_ref(),
                    after: before,
                },
            )?;
        }
        let undo_cf = ctx
            .store
            .consumer_column_family(TRANSPARENT_ADDRESS_RANKING_UNDO_COLUMN_FAMILY)?;
        ctx.batch.delete_cf(&undo_cf, key);
        Ok(())
    }

    fn finish_batch(
        &mut self,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), MaterializedViewConsumerError> {
        let Some(mut metadata) = self.pending_metadata else {
            return Ok(());
        };
        let (top_ten_sum, top_hundred_sum) =
            top_balance_sums_with_overlay(ctx.store, metadata.generation, &self.pending_summaries)?;
        metadata.top_10_balance_zat = top_ten_sum;
        metadata.top_100_balance_zat = top_hundred_sum;
        let metadata_cf = ctx
            .store
            .consumer_column_family(TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY)?;
        ctx.batch
            .put_cf(&metadata_cf, ACTIVE_METADATA_KEY, encode_metadata(metadata));
        self.pending_metadata = None;
        self.pending_summaries.clear();
        self.reverted_addresses.clear();
        self.restored_revert_metadata = false;
        Ok(())
    }
}

fn validate_transparent_spends(
    block: &BlockCommitContext,
    spends: Option<&HashMap<zinder_core::TransparentOutPoint, zinder_core::TransparentSpendFact>>,
) -> Result<(), TransparentAddressRankingConsumerError> {
    for transaction in &block.transactions {
        if transaction.public_facts.is_coinbase {
            continue;
        }
        let inputs = transaction
            .transparent_inputs
            .iter()
            .chain(&transaction.post_quantum_inputs);
        for input in inputs {
            let spends = spends.ok_or_else(|| {
                TransparentAddressRankingConsumerError::TransparentSpendsUnavailable {
                    height: block.height.value(),
                }
            })?;
            if !spends.contains_key(&input.spent_outpoint) {
                return Err(
                    TransparentAddressRankingConsumerError::TransparentSpendUnresolved {
                        height: block.height.value(),
                        input_index: input.input_index,
                    },
                );
            }
        }
    }
    Ok(())
}

fn aggregate_block_deltas(
    block: &BlockCommitContext,
    spends: Option<&HashMap<zinder_core::TransparentOutPoint, zinder_core::TransparentSpendFact>>,
) -> Result<HashMap<TransparentLockHash, AddressBlockDelta>, TransparentAddressRankingConsumerError>
{
    let mut deltas = HashMap::<TransparentLockHash, AddressBlockDelta>::new();
    for event in address_value_events(block, spends) {
        let delta = deltas.entry(event.lock_hash).or_default();
        delta.transaction_positions.insert(event.in_block_position);
        match event.kind {
            AddressValueEventKind::Received => {
                delta.received_zat = delta
                    .received_zat
                    .checked_add(event.value_zat)
                    .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
            }
            AddressValueEventKind::Spent => {
                delta.sent_zat = delta
                    .sent_zat
                    .checked_add(event.value_zat)
                    .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
            }
        }
    }
    for transaction in &block.transactions {
        for output in &transaction.transparent_outputs {
            let lock_hash = output.lock_hash();
            if computed_lock_hash(&output.lock) != lock_hash {
                return Err(TransparentAddressRankingConsumerError::LockHashMismatch);
            }
            record_lock(&mut deltas.entry(lock_hash).or_default().lock, &output.lock)?;
        }
    }
    Ok(deltas)
}

/// Hashes a lock from its script or key, ignoring any hash it carries.
fn computed_lock_hash(lock: &TransparentLock) -> TransparentLockHash {
    match lock {
        TransparentLock::Script { script_pub_key, .. } => {
            TransparentLockHash::of_script_pub_key(script_pub_key)
        }
        TransparentLock::PostQuantum { .. } => lock.lock_hash(),
    }
}

/// Records the lock one address's coins carry, refusing a second lock that
/// differs under the same hash.
fn record_lock(
    slot: &mut Option<TransparentLock>,
    lock: &TransparentLock,
) -> Result<(), TransparentAddressRankingConsumerError> {
    match slot {
        Some(existing) if existing != lock => {
            Err(TransparentAddressRankingConsumerError::ConflictingScript)
        }
        Some(_) => Ok(()),
        None => {
            *slot = Some(lock.clone());
            Ok(())
        }
    }
}

fn apply_delta(
    before: Option<&TransparentAddressSummary>,
    delta: &AddressBlockDelta,
    block_time_unix_seconds: i64,
) -> Result<TransparentAddressSummary, TransparentAddressRankingConsumerError> {
    let mut summary = before.cloned().unwrap_or(TransparentAddressSummary {
        lock: None,
        balance_zat: 0,
        total_received_zat: 0,
        total_sent_zat: 0,
        distinct_transaction_count: 0,
        first_seen_unix_seconds: None,
        last_seen_unix_seconds: None,
        snapshot_first_seen_unix_seconds: None,
        snapshot_last_seen_unix_seconds: None,
    });
    if let Some(lock) = &delta.lock {
        record_lock(&mut summary.lock, lock)?;
    }
    summary.balance_zat = summary
        .balance_zat
        .checked_add(delta.received_zat)
        .and_then(|balance| balance.checked_sub(delta.sent_zat))
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    summary.total_received_zat = summary
        .total_received_zat
        .checked_add(delta.received_zat)
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    summary.total_sent_zat = summary
        .total_sent_zat
        .checked_add(delta.sent_zat)
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    summary.distinct_transaction_count = summary
        .distinct_transaction_count
        .checked_add(
            u64::try_from(delta.transaction_positions.len())
                .map_err(|_| TransparentAddressRankingConsumerError::ArithmeticOverflow)?,
        )
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    summary.first_seen_unix_seconds = Some(
        summary
            .effective_first_seen_unix_seconds()
            .map_or(block_time_unix_seconds, |first| {
                first.min(block_time_unix_seconds)
            }),
    );
    summary.last_seen_unix_seconds = Some(
        summary
            .effective_last_seen_unix_seconds()
            .map_or(block_time_unix_seconds, |last| {
                last.max(block_time_unix_seconds)
            }),
    );
    Ok(summary)
}

/// Returns whether a summary takes a rank: a positive balance behind a
/// standard P2PKH or P2SH script or a post-quantum key.
fn is_ranked_summary(summary: &TransparentAddressSummary) -> bool {
    summary.balance_zat > 0
        && summary.lock.as_ref().is_some_and(|lock| match lock {
            TransparentLock::Script { script_pub_key, .. } => {
                TransparentAddressRankingConsumer::is_standard_transparent_script(script_pub_key)
            }
            TransparentLock::PostQuantum { .. } => true,
        })
}

fn validate_summary(
    lock_hash: TransparentLockHash,
    summary: &TransparentAddressSummary,
) -> Result<(), TransparentAddressRankingConsumerError> {
    if summary
        .lock
        .as_ref()
        .is_some_and(|lock| computed_lock_hash(lock) != lock_hash)
    {
        return Err(TransparentAddressRankingConsumerError::LockHashMismatch);
    }
    Ok(())
}

fn validate_coverage(
    coverage: TransparentAddressRankingCoverage,
) -> Result<(), TransparentAddressRankingConsumerError> {
    match (
        coverage.history_complete_from_height,
        coverage.history_complete_through_height,
    ) {
        // `from == through + 1` is the empty range a generation built from
        // genesis starts with.
        (Some(from), Some(through)) if from.value() <= through.value().saturating_add(1) => {}
        (None, None) if !coverage.lifetime_statistics_complete => {}
        _ => return Err(TransparentAddressRankingConsumerError::InvalidCoverage),
    }
    if coverage
        .history_complete_through_height
        .is_some_and(|through| through > coverage.balance_complete_through_height)
    {
        return Err(TransparentAddressRankingConsumerError::InvalidCoverage);
    }
    if coverage.lifetime_statistics_complete
        && (coverage.history_complete_from_height != Some(BlockHeight::new(1))
            || coverage.history_complete_through_height
                != Some(coverage.balance_complete_through_height))
    {
        return Err(TransparentAddressRankingConsumerError::InvalidCoverage);
    }
    Ok(())
}

fn validate_metadata(
    metadata: TransparentAddressRankingMetadata,
) -> Result<(), TransparentAddressRankingConsumerError> {
    let kinds = [metadata.p2pkh, metadata.p2sh, metadata.post_quantum];
    let address_count = kinds
        .iter()
        .try_fold(0u64, |sum, kind| {
            sum.checked_add(kind.positive_address_count)
        })
        .ok_or(TransparentAddressRankingConsumerError::MalformedMetadata)?;
    let balance_zat = kinds
        .iter()
        .try_fold(0u64, |sum, kind| {
            sum.checked_add(kind.total_positive_balance_zat)
        })
        .ok_or(TransparentAddressRankingConsumerError::MalformedMetadata)?;
    if address_count != metadata.positive_address_count
        || balance_zat != metadata.total_positive_balance_zat
    {
        return Err(TransparentAddressRankingConsumerError::MalformedMetadata);
    }
    Ok(())
}

fn validate_snapshot_plan(
    plan: TransparentAddressRankingSnapshotPlan,
) -> Result<(), TransparentAddressRankingConsumerError> {
    validate_coverage(plan.base_coverage)?;
    if plan.base_coverage.balance_complete_through_height != plan.base_height
        || plan.target_height < plan.base_height
    {
        return Err(TransparentAddressRankingConsumerError::InvalidSnapshotPlan);
    }
    Ok(())
}

fn add_to_aggregate(
    metadata: &mut TransparentAddressRankingMetadata,
    summary: &TransparentAddressSummary,
) -> Result<(), TransparentAddressRankingConsumerError> {
    if !is_ranked_summary(summary) {
        return Ok(());
    }
    metadata.positive_address_count = metadata
        .positive_address_count
        .checked_add(1)
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    metadata.total_positive_balance_zat = metadata
        .total_positive_balance_zat
        .checked_add(summary.balance_zat)
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    let script_type_totals = script_type_totals_mut(metadata, summary)?;
    script_type_totals.positive_address_count = script_type_totals
        .positive_address_count
        .checked_add(1)
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    script_type_totals.total_positive_balance_zat = script_type_totals
        .total_positive_balance_zat
        .checked_add(summary.balance_zat)
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    Ok(())
}

fn remove_from_aggregate(
    metadata: &mut TransparentAddressRankingMetadata,
    summary: &TransparentAddressSummary,
) -> Result<(), TransparentAddressRankingConsumerError> {
    if !is_ranked_summary(summary) {
        return Ok(());
    }
    metadata.positive_address_count = metadata
        .positive_address_count
        .checked_sub(1)
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    metadata.total_positive_balance_zat = metadata
        .total_positive_balance_zat
        .checked_sub(summary.balance_zat)
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    let script_type_totals = script_type_totals_mut(metadata, summary)?;
    script_type_totals.positive_address_count = script_type_totals
        .positive_address_count
        .checked_sub(1)
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    script_type_totals.total_positive_balance_zat = script_type_totals
        .total_positive_balance_zat
        .checked_sub(summary.balance_zat)
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    Ok(())
}

fn script_type_totals_mut<'metadata>(
    metadata: &'metadata mut TransparentAddressRankingMetadata,
    summary: &TransparentAddressSummary,
) -> Result<&'metadata mut TransparentAddressScriptTypeTotals, TransparentAddressRankingConsumerError>
{
    match summary.lock.as_ref() {
        Some(TransparentLock::PostQuantum { .. }) => Ok(&mut metadata.post_quantum),
        Some(TransparentLock::Script { script_pub_key, .. }) if is_p2pkh_script(script_pub_key) => {
            Ok(&mut metadata.p2pkh)
        }
        Some(TransparentLock::Script { script_pub_key, .. }) if is_p2sh_script(script_pub_key) => {
            Ok(&mut metadata.p2sh)
        }
        Some(TransparentLock::Script { .. }) | None => {
            Err(TransparentAddressRankingConsumerError::MalformedSummary)
        }
    }
}

fn is_p2pkh_script(script_pub_key: &[u8]) -> bool {
    script_pub_key.len() == 25
        && script_pub_key[0..3] == [0x76, 0xa9, 0x14]
        && script_pub_key[23..25] == [0x88, 0xac]
}

fn is_p2sh_script(script_pub_key: &[u8]) -> bool {
    script_pub_key.len() == 23 && script_pub_key[0..2] == [0xa9, 0x14] && script_pub_key[22] == 0x87
}

fn summary_key(generation: u64, lock_hash: TransparentLockHash) -> [u8; SUMMARY_KEY_LEN] {
    let mut key = [0u8; SUMMARY_KEY_LEN];
    key[..GENERATION_LEN].copy_from_slice(&generation.to_be_bytes());
    key[GENERATION_LEN..].copy_from_slice(&encode_transparent_lock_hash(lock_hash));
    key
}

fn undo_key(generation: u64, height: BlockHeight) -> [u8; UNDO_KEY_LEN] {
    let mut key = [0u8; UNDO_KEY_LEN];
    key[..GENERATION_LEN].copy_from_slice(&generation.to_be_bytes());
    key[GENERATION_LEN..].copy_from_slice(&encode_height_key_ascending(height));
    key
}

fn verify_applied_block(
    store: &MaterializedViewStore,
    generation: u64,
    block: &BlockCommitContext,
) -> Result<(), TransparentAddressRankingConsumerError> {
    let payload = store
        .get_consumer(
            TRANSPARENT_ADDRESS_RANKING_UNDO_COLUMN_FAMILY,
            &undo_key(generation, block.height),
        )?
        .ok_or_else(
            || TransparentAddressRankingConsumerError::AppliedBlockJournalMissing {
                height: block.height.value(),
            },
        )?;
    let journal = decode_undo_journal(&payload)?;
    if journal.generation != generation || journal.block_hash != block.block_hash {
        return Err(
            TransparentAddressRankingConsumerError::AppliedBlockMismatch {
                height: block.height.value(),
            },
        );
    }
    Ok(())
}

/// Proves the generation applied `block` at its height.
///
/// Only genesis, a snapshot base, and heights below that base have no journal.
/// The generation keeps no block identity for genesis or its base. Both are
/// settled canonical heights, so the read accepts them, and
/// [`rewind_summary`] refuses a height below the base or a journal gap above
/// it.
fn verify_read_block(
    snapshot: &MaterializedViewStoreReadSnapshot<'_>,
    generation: u64,
    block: BlockId,
) -> Result<(), TransparentAddressRankingConsumerError> {
    match read_undo_journal_header(snapshot, generation, block.height)? {
        Some((_, header)) if header.block_hash != block.hash => {
            Err(TransparentAddressRankingConsumerError::ReadBlockMismatch {
                height: block.height.value(),
            })
        }
        Some(_) | None => Ok(()),
    }
}

/// Rewinds one address from the active generation's tip to `height`.
///
/// The first journal above `height` that touched the address holds its
/// summary at `height`; an address no journal touched still has `current`.
/// The journal at `height + 1` holds the generation's coverage at `height`.
fn rewind_summary(
    snapshot: &MaterializedViewStoreReadSnapshot<'_>,
    active: TransparentAddressRankingMetadata,
    lock_hash: TransparentLockHash,
    current: Option<TransparentAddressSummary>,
    height: BlockHeight,
) -> Result<
    (
        Option<TransparentAddressSummary>,
        TransparentAddressRankingCoverage,
    ),
    TransparentAddressRankingConsumerError,
> {
    let applied_through = active.coverage.balance_complete_through_height;
    let unavailable = TransparentAddressRankingConsumerError::ReadHeightUnavailable {
        height: height.value(),
        applied_through_height: applied_through.value(),
    };
    if applied_through.value().saturating_sub(height.value())
        > TRANSPARENT_ADDRESS_RANKING_MAX_REWIND_BLOCKS
    {
        return Err(unavailable);
    }
    let mut coverage_at_height = None;
    for raw_height in height.value().saturating_add(1)..=applied_through.value() {
        let Some((payload, header)) =
            read_undo_journal_header(snapshot, active.generation, BlockHeight::new(raw_height))?
        else {
            return Err(unavailable);
        };
        let coverage = *coverage_at_height.get_or_insert(header.metadata_before.coverage);
        if let UndoSummaryBefore::Touched(before) =
            decode_undo_summary_before(&payload, &header, lock_hash)?
        {
            return Ok((before, coverage));
        }
    }
    coverage_at_height
        .map(|coverage| (current, coverage))
        .ok_or(unavailable)
}

/// Reads one journal's encoded bytes and decoded header for a block-pinned
/// read, leaving its before-images encoded.
fn read_undo_journal_header(
    snapshot: &MaterializedViewStoreReadSnapshot<'_>,
    generation: u64,
    height: BlockHeight,
) -> Result<Option<(Vec<u8>, UndoJournalHeader)>, TransparentAddressRankingConsumerError> {
    let Some(payload) = snapshot.get_consumer(
        TRANSPARENT_ADDRESS_RANKING_UNDO_COLUMN_FAMILY,
        &undo_key(generation, height),
    )?
    else {
        return Ok(None);
    };
    let header = decode_undo_journal_header(&payload)?;
    if header.generation != generation {
        return Err(
            TransparentAddressRankingConsumerError::UndoGenerationMismatch {
                height: height.value(),
                active_generation: generation,
                journal_generation: header.generation,
            },
        );
    }
    Ok(Some((payload, header)))
}

fn sealed_snapshot_build(
    store: &MaterializedViewStore,
    generation: u64,
) -> Result<
    (SnapshotBuildManifest, TransparentAddressRankingMetadata),
    TransparentAddressRankingConsumerError,
> {
    let manifest = read_snapshot_build_manifest(store)?
        .filter(|manifest| manifest.plan.generation == generation)
        .ok_or(TransparentAddressRankingConsumerError::SnapshotBuildMissing { generation })?;
    if !manifest.base_rows_complete {
        return Err(TransparentAddressRankingConsumerError::SnapshotBaseIncomplete);
    }
    let metadata = TransparentAddressRankingConsumer::build_metadata(store)?
        .filter(|metadata| metadata.generation == generation)
        .ok_or(TransparentAddressRankingConsumerError::SnapshotBuildMissing { generation })?;
    Ok((manifest, metadata))
}

/// Returns the hash of the block an inactive build has applied at `height`.
///
/// A build retained across a target change may hold blocks from a branch a
/// reorg replaced, so the next applied block must link to this hash.
fn snapshot_build_tip_hash(
    store: &MaterializedViewStore,
    manifest: &SnapshotBuildManifest,
    height: BlockHeight,
) -> Result<BlockHash, TransparentAddressRankingConsumerError> {
    if height == manifest.plan.base_height {
        return Ok(manifest.plan.base_block_hash);
    }
    let payload = store
        .get_consumer(
            TRANSPARENT_ADDRESS_RANKING_UNDO_COLUMN_FAMILY,
            &undo_key(manifest.plan.generation, height),
        )?
        .ok_or_else(
            || TransparentAddressRankingConsumerError::AppliedBlockJournalMissing {
                height: height.value(),
            },
        )?;
    Ok(decode_undo_journal(&payload)?.block_hash)
}

fn verify_snapshot_target(
    store: &MaterializedViewStore,
    manifest: &SnapshotBuildManifest,
) -> Result<(), TransparentAddressRankingConsumerError> {
    if manifest.plan.target_height == manifest.plan.base_height {
        if manifest.plan.target_block_hash != manifest.plan.base_block_hash {
            return Err(TransparentAddressRankingConsumerError::SnapshotTargetMismatch);
        }
        return Ok(());
    }
    let payload = store
        .get_consumer(
            TRANSPARENT_ADDRESS_RANKING_UNDO_COLUMN_FAMILY,
            &undo_key(manifest.plan.generation, manifest.plan.target_height),
        )?
        .ok_or(TransparentAddressRankingConsumerError::SnapshotTargetMismatch)?;
    let journal = decode_undo_journal(&payload)?;
    if journal.generation != manifest.plan.generation
        || journal.block_hash != manifest.plan.target_block_hash
    {
        return Err(TransparentAddressRankingConsumerError::SnapshotTargetMismatch);
    }
    Ok(())
}

fn stage_generation_clear(
    store: &MaterializedViewStore,
    batch: &mut WriteBatch,
    generation: u64,
) -> Result<(), TransparentAddressRankingConsumerError> {
    let next_generation = generation
        .checked_add(1)
        .ok_or(TransparentAddressRankingConsumerError::InvalidGeneration { generation })?;
    for (column_family, suffix_len) in [
        (
            TRANSPARENT_ADDRESS_RANKING_SUMMARY_COLUMN_FAMILY,
            ADDRESS_HASH_LEN,
        ),
        (
            TRANSPARENT_ADDRESS_RANKING_INDEX_COLUMN_FAMILY,
            8 + ADDRESS_HASH_LEN,
        ),
        (TRANSPARENT_ADDRESS_RANKING_UNDO_COLUMN_FAMILY, 4),
    ] {
        let handle = store.consumer_column_family(column_family)?;
        let mut start = vec![0; GENERATION_LEN + suffix_len];
        let mut end = vec![0; GENERATION_LEN + suffix_len];
        start[..GENERATION_LEN].copy_from_slice(&generation.to_be_bytes());
        end[..GENERATION_LEN].copy_from_slice(&next_generation.to_be_bytes());
        batch.delete_range_cf(&handle, start, end);
    }
    Ok(())
}

fn ranking_key(
    generation: u64,
    balance_zat: u64,
    lock_hash: TransparentLockHash,
) -> [u8; RANKING_KEY_LEN] {
    let mut key = [0u8; RANKING_KEY_LEN];
    key[..GENERATION_LEN].copy_from_slice(&generation.to_be_bytes());
    key[GENERATION_LEN..GENERATION_LEN + 8]
        .copy_from_slice(&(u64::MAX - balance_zat).to_be_bytes());
    key[GENERATION_LEN + 8..].copy_from_slice(&encode_transparent_lock_hash(lock_hash));
    key
}

fn generation_range(generation: u64) -> ([u8; RANKING_KEY_LEN], [u8; RANKING_KEY_LEN]) {
    let mut start = [0u8; RANKING_KEY_LEN];
    let mut end = [0xff; RANKING_KEY_LEN];
    start[..GENERATION_LEN].copy_from_slice(&generation.to_be_bytes());
    end[..GENERATION_LEN].copy_from_slice(&generation.to_be_bytes());
    (start, end)
}

fn decode_ranking_key(
    key: &[u8],
) -> Result<(u64, u64, TransparentLockHash), TransparentAddressRankingConsumerError> {
    if key.len() != RANKING_KEY_LEN {
        return Err(TransparentAddressRankingConsumerError::MalformedRankingKey);
    }
    let generation = u64::from_be_bytes(
        key[..GENERATION_LEN]
            .try_into()
            .map_err(|_| TransparentAddressRankingConsumerError::MalformedRankingKey)?,
    );
    let inverted_balance = u64::from_be_bytes(
        key[GENERATION_LEN..GENERATION_LEN + 8]
            .try_into()
            .map_err(|_| TransparentAddressRankingConsumerError::MalformedRankingKey)?,
    );
    let lock_hash = TransparentLockHash::from_bytes(
        key[GENERATION_LEN + 8..]
            .try_into()
            .map_err(|_| TransparentAddressRankingConsumerError::MalformedRankingKey)?,
    );
    Ok((generation, u64::MAX - inverted_balance, lock_hash))
}

fn stage_ranking_delete(
    batch: &mut WriteBatch,
    ranking_cf: &std::sync::Arc<rust_rocksdb::BoundColumnFamily<'_>>,
    generation: u64,
    lock_hash: TransparentLockHash,
    summary: &TransparentAddressSummary,
) {
    if is_ranked_summary(summary) {
        batch.delete_cf(
            ranking_cf,
            ranking_key(generation, summary.balance_zat, lock_hash),
        );
    }
}

fn stage_ranking_put(
    batch: &mut WriteBatch,
    ranking_cf: &std::sync::Arc<rust_rocksdb::BoundColumnFamily<'_>>,
    generation: u64,
    lock_hash: TransparentLockHash,
    summary: &TransparentAddressSummary,
) -> Result<(), TransparentAddressRankingConsumerError> {
    if is_ranked_summary(summary) {
        let encoded_summary = encode_summary(summary)?;
        batch.put_cf(
            ranking_cf,
            ranking_key(generation, summary.balance_zat, lock_hash),
            encoded_summary.as_slice(),
        );
    }
    Ok(())
}

fn top_balance_sums_with_overlay(
    store: &MaterializedViewStore,
    generation: u64,
    pending_summaries: &HashMap<TransparentLockHash, Option<TransparentAddressSummary>>,
) -> Result<(u64, u64), TransparentAddressRankingConsumerError> {
    let cap = TOP_ONE_HUNDRED
        .checked_add(pending_summaries.len())
        .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
    let (start, end) = generation_range(generation);
    let persisted = store.range_iterate_consumer(
        TRANSPARENT_ADDRESS_RANKING_INDEX_COLUMN_FAMILY,
        &start,
        &end,
        cap,
    )?;
    let mut keys = Vec::with_capacity(cap);
    for (key, _) in persisted {
        let (_, _, lock_hash) = decode_ranking_key(&key)?;
        if !pending_summaries.contains_key(&lock_hash) {
            keys.push(key);
        }
    }
    for (lock_hash, summary) in pending_summaries {
        if let Some(summary) = summary
            .as_ref()
            .filter(|summary| is_ranked_summary(summary))
        {
            keys.push(ranking_key(generation, summary.balance_zat, *lock_hash).to_vec());
        }
    }
    keys.sort_unstable();
    top_balance_sums(keys.into_iter().take(TOP_ONE_HUNDRED))
}

fn top_balance_sums(
    keys: impl IntoIterator<Item = Vec<u8>>,
) -> Result<(u64, u64), TransparentAddressRankingConsumerError> {
    let mut top_ten_sum = 0u64;
    let mut top_hundred_sum = 0u64;
    for (index, key) in keys.into_iter().enumerate() {
        let (_, balance_zat, _) = decode_ranking_key(&key)?;
        top_hundred_sum = top_hundred_sum
            .checked_add(balance_zat)
            .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
        if index < TOP_TEN {
            top_ten_sum = top_ten_sum
                .checked_add(balance_zat)
                .ok_or(TransparentAddressRankingConsumerError::ArithmeticOverflow)?;
        }
    }
    Ok((top_ten_sum, top_hundred_sum))
}

fn encode_summary(
    summary: &TransparentAddressSummary,
) -> Result<Vec<u8>, TransparentAddressRankingConsumerError> {
    let post_quantum_lock;
    let (lock_flag, lock_bytes): (u8, &[u8]) = match &summary.lock {
        None => (0, &[]),
        Some(TransparentLock::Script { script_pub_key, .. }) => (SCRIPT_LOCK_FLAG, script_pub_key),
        Some(TransparentLock::PostQuantum {
            format,
            scheme,
            commitment,
        }) => {
            post_quantum_lock = encode_post_quantum_lock(*format, *scheme, commitment);
            (POST_QUANTUM_LOCK_FLAG, &post_quantum_lock)
        }
    };
    let script_len = u32::try_from(lock_bytes.len())
        .map_err(|_| TransparentAddressRankingConsumerError::SummaryTooLarge)?;
    let mut flags = lock_flag;
    flags |= u8::from(summary.first_seen_unix_seconds.is_some()) << 1;
    flags |= u8::from(summary.last_seen_unix_seconds.is_some()) << 2;
    flags |= u8::from(summary.snapshot_first_seen_unix_seconds.is_some()) << 3;
    flags |= u8::from(summary.snapshot_last_seen_unix_seconds.is_some()) << 4;
    let capacity = SUMMARY_FIXED_LEN
        .checked_add(
            usize::try_from(script_len)
                .map_err(|_| TransparentAddressRankingConsumerError::SummaryTooLarge)?,
        )
        .ok_or(TransparentAddressRankingConsumerError::SummaryTooLarge)?;
    let mut bytes = Vec::with_capacity(capacity);
    bytes.push(FORMAT_VERSION);
    bytes.push(flags);
    for statistic in [
        summary.balance_zat,
        summary.total_received_zat,
        summary.total_sent_zat,
        summary.distinct_transaction_count,
    ] {
        bytes.extend_from_slice(&statistic.to_be_bytes());
    }
    for timestamp in [
        summary.first_seen_unix_seconds,
        summary.last_seen_unix_seconds,
        summary.snapshot_first_seen_unix_seconds,
        summary.snapshot_last_seen_unix_seconds,
    ] {
        bytes.extend_from_slice(&timestamp.unwrap_or_default().to_be_bytes());
    }
    bytes.extend_from_slice(&script_len.to_be_bytes());
    bytes.extend_from_slice(lock_bytes);
    Ok(bytes)
}

fn encode_post_quantum_lock(
    format: u8,
    scheme: u8,
    commitment: &[u8; 32],
) -> [u8; POST_QUANTUM_LOCK_LEN] {
    let mut bytes = [0u8; POST_QUANTUM_LOCK_LEN];
    bytes[0] = format;
    bytes[1] = scheme;
    bytes[2..].copy_from_slice(commitment);
    bytes
}

fn decode_summary_lock(
    flags: u8,
    lock_bytes: &[u8],
) -> Result<Option<TransparentLock>, TransparentAddressRankingConsumerError> {
    match (
        flags & (SCRIPT_LOCK_FLAG | POST_QUANTUM_LOCK_FLAG),
        lock_bytes,
    ) {
        (0, []) => Ok(None),
        (SCRIPT_LOCK_FLAG, script_pub_key) => Ok(Some(TransparentLock::script(script_pub_key))),
        (POST_QUANTUM_LOCK_FLAG, [format, scheme, commitment @ ..]) => {
            let commitment = <[u8; 32]>::try_from(commitment)
                .map_err(|_| TransparentAddressRankingConsumerError::MalformedSummary)?;
            Ok(Some(TransparentLock::PostQuantum {
                format: *format,
                scheme: *scheme,
                commitment,
            }))
        }
        _ => Err(TransparentAddressRankingConsumerError::MalformedSummary),
    }
}

fn decode_summary(
    bytes: &[u8],
) -> Result<TransparentAddressSummary, TransparentAddressRankingConsumerError> {
    if bytes.len() < SUMMARY_FIXED_LEN || bytes[0] != FORMAT_VERSION || bytes[1] & !0x3f != 0 {
        return Err(TransparentAddressRankingConsumerError::MalformedSummary);
    }
    let flags = bytes[1];
    let mut offset = 2;
    let balance_zat = take_u64(bytes, &mut offset)?;
    let total_received_zat = take_u64(bytes, &mut offset)?;
    let total_sent_zat = take_u64(bytes, &mut offset)?;
    let distinct_transaction_count = take_u64(bytes, &mut offset)?;
    let first_seen = take_i64(bytes, &mut offset)?;
    let last_seen = take_i64(bytes, &mut offset)?;
    let snapshot_first_seen = take_i64(bytes, &mut offset)?;
    let snapshot_last_seen = take_i64(bytes, &mut offset)?;
    let script_len = usize::try_from(take_u32(bytes, &mut offset)?)
        .map_err(|_| TransparentAddressRankingConsumerError::MalformedSummary)?;
    if bytes.len() != offset.saturating_add(script_len) {
        return Err(TransparentAddressRankingConsumerError::MalformedSummary);
    }
    let lock = decode_summary_lock(flags, &bytes[offset..])?;
    Ok(TransparentAddressSummary {
        lock,
        balance_zat,
        total_received_zat,
        total_sent_zat,
        distinct_transaction_count,
        first_seen_unix_seconds: optional_i64(flags, 1, first_seen),
        last_seen_unix_seconds: optional_i64(flags, 2, last_seen),
        snapshot_first_seen_unix_seconds: optional_i64(flags, 3, snapshot_first_seen),
        snapshot_last_seen_unix_seconds: optional_i64(flags, 4, snapshot_last_seen),
    })
}

fn encode_metadata(metadata: TransparentAddressRankingMetadata) -> [u8; METADATA_LEN] {
    let mut bytes = [0u8; METADATA_LEN];
    let mut offset = 0;
    bytes[offset] = FORMAT_VERSION;
    offset += 1;
    for statistic in [
        metadata.generation,
        metadata.positive_address_count,
        metadata.total_positive_balance_zat,
        metadata.top_10_balance_zat,
        metadata.top_100_balance_zat,
        metadata.p2pkh.positive_address_count,
        metadata.p2pkh.total_positive_balance_zat,
        metadata.p2sh.positive_address_count,
        metadata.p2sh.total_positive_balance_zat,
        metadata.post_quantum.positive_address_count,
        metadata.post_quantum.total_positive_balance_zat,
    ] {
        bytes[offset..offset + 8].copy_from_slice(&statistic.to_be_bytes());
        offset += 8;
    }
    bytes[offset..offset + 4].copy_from_slice(
        &metadata
            .coverage
            .balance_complete_through_height
            .value()
            .to_be_bytes(),
    );
    offset += 4;
    let history_present = metadata.coverage.history_complete_from_height.is_some()
        && metadata.coverage.history_complete_through_height.is_some();
    bytes[offset] = u8::from(history_present);
    offset += 1;
    bytes[offset..offset + 4].copy_from_slice(
        &metadata
            .coverage
            .history_complete_from_height
            .map_or(0, BlockHeight::value)
            .to_be_bytes(),
    );
    offset += 4;
    bytes[offset..offset + 4].copy_from_slice(
        &metadata
            .coverage
            .history_complete_through_height
            .map_or(0, BlockHeight::value)
            .to_be_bytes(),
    );
    offset += 4;
    bytes[offset] = u8::from(metadata.coverage.lifetime_statistics_complete);
    bytes
}

fn decode_metadata(
    bytes: &[u8],
) -> Result<TransparentAddressRankingMetadata, TransparentAddressRankingConsumerError> {
    if bytes.len() != METADATA_LEN || bytes[0] != FORMAT_VERSION {
        return Err(TransparentAddressRankingConsumerError::MalformedMetadata);
    }
    let mut offset = 1;
    let generation = take_u64(bytes, &mut offset)?;
    let positive_address_count = take_u64(bytes, &mut offset)?;
    let total_positive_balance_zat = take_u64(bytes, &mut offset)?;
    let top_ten_sum = take_u64(bytes, &mut offset)?;
    let top_hundred_sum = take_u64(bytes, &mut offset)?;
    let p2pkh = TransparentAddressScriptTypeTotals {
        positive_address_count: take_u64(bytes, &mut offset)?,
        total_positive_balance_zat: take_u64(bytes, &mut offset)?,
    };
    let p2sh = TransparentAddressScriptTypeTotals {
        positive_address_count: take_u64(bytes, &mut offset)?,
        total_positive_balance_zat: take_u64(bytes, &mut offset)?,
    };
    let post_quantum = TransparentAddressScriptTypeTotals {
        positive_address_count: take_u64(bytes, &mut offset)?,
        total_positive_balance_zat: take_u64(bytes, &mut offset)?,
    };
    let balance_complete_through_height = BlockHeight::new(take_u32(bytes, &mut offset)?);
    let history_present = take_u8(bytes, &mut offset)?;
    if history_present > 1 {
        return Err(TransparentAddressRankingConsumerError::MalformedMetadata);
    }
    let history_from = BlockHeight::new(take_u32(bytes, &mut offset)?);
    let history_through = BlockHeight::new(take_u32(bytes, &mut offset)?);
    let lifetime_statistics_complete = take_u8(bytes, &mut offset)?;
    if lifetime_statistics_complete > 1 {
        return Err(TransparentAddressRankingConsumerError::MalformedMetadata);
    }
    let coverage = TransparentAddressRankingCoverage {
        balance_complete_through_height,
        history_complete_from_height: (history_present == 1).then_some(history_from),
        history_complete_through_height: (history_present == 1).then_some(history_through),
        lifetime_statistics_complete: lifetime_statistics_complete == 1,
    };
    validate_coverage(coverage)?;
    let metadata = TransparentAddressRankingMetadata {
        generation,
        positive_address_count,
        total_positive_balance_zat,
        top_10_balance_zat: top_ten_sum,
        top_100_balance_zat: top_hundred_sum,
        p2pkh,
        p2sh,
        post_quantum,
        coverage,
    };
    validate_metadata(metadata)?;
    Ok(metadata)
}

fn read_metadata(
    store: &MaterializedViewStore,
    key: &[u8],
) -> Result<Option<TransparentAddressRankingMetadata>, MaterializedViewStoreError> {
    store
        .get_consumer(TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY, key)?
        .map(|payload| decode_metadata(&payload).map_err(store_decode_error))
        .transpose()
}

fn encode_snapshot_build_manifest(
    manifest: SnapshotBuildManifest,
) -> [u8; SNAPSHOT_BUILD_MANIFEST_LEN] {
    let mut bytes = [0u8; SNAPSHOT_BUILD_MANIFEST_LEN];
    let mut offset = 0;
    bytes[offset] = FORMAT_VERSION;
    offset += 1;
    bytes[offset..offset + 8].copy_from_slice(&manifest.plan.generation.to_be_bytes());
    offset += 8;
    bytes[offset..offset + 4].copy_from_slice(&manifest.plan.base_height.value().to_be_bytes());
    offset += 4;
    bytes[offset..offset + 32].copy_from_slice(&manifest.plan.base_block_hash.as_bytes());
    offset += 32;
    let history_present = manifest
        .plan
        .base_coverage
        .history_complete_from_height
        .is_some()
        && manifest
            .plan
            .base_coverage
            .history_complete_through_height
            .is_some();
    bytes[offset] = u8::from(history_present);
    offset += 1;
    bytes[offset..offset + 4].copy_from_slice(
        &manifest
            .plan
            .base_coverage
            .history_complete_from_height
            .map_or(0, BlockHeight::value)
            .to_be_bytes(),
    );
    offset += 4;
    bytes[offset..offset + 4].copy_from_slice(
        &manifest
            .plan
            .base_coverage
            .history_complete_through_height
            .map_or(0, BlockHeight::value)
            .to_be_bytes(),
    );
    offset += 4;
    bytes[offset] = u8::from(manifest.plan.base_coverage.lifetime_statistics_complete);
    offset += 1;
    bytes[offset..offset + 4].copy_from_slice(&manifest.plan.target_height.value().to_be_bytes());
    offset += 4;
    bytes[offset..offset + 32].copy_from_slice(&manifest.plan.target_block_hash.as_bytes());
    offset += 32;
    bytes[offset..offset + 8].copy_from_slice(&manifest.plan.expected_summary_count.to_be_bytes());
    offset += 8;
    bytes[offset..offset + 8].copy_from_slice(&manifest.written_summary_count.to_be_bytes());
    offset += 8;
    bytes[offset] = u8::from(manifest.base_rows_complete);
    bytes
}

fn decode_snapshot_build_manifest(
    bytes: &[u8],
) -> Result<SnapshotBuildManifest, TransparentAddressRankingConsumerError> {
    if bytes.len() != SNAPSHOT_BUILD_MANIFEST_LEN || bytes[0] != FORMAT_VERSION {
        return Err(TransparentAddressRankingConsumerError::MalformedSnapshotBuildManifest);
    }
    let mut offset = 1;
    let generation = take_u64(bytes, &mut offset)?;
    let base_height = BlockHeight::new(take_u32(bytes, &mut offset)?);
    let base_hash_end = offset + 32;
    let base_block_hash = BlockHash::from_bytes(
        bytes[offset..base_hash_end]
            .try_into()
            .map_err(|_| TransparentAddressRankingConsumerError::MalformedSnapshotBuildManifest)?,
    );
    offset = base_hash_end;
    let history_present = take_u8(bytes, &mut offset)?;
    let history_from = BlockHeight::new(take_u32(bytes, &mut offset)?);
    let history_through = BlockHeight::new(take_u32(bytes, &mut offset)?);
    let lifetime_statistics_complete = take_u8(bytes, &mut offset)?;
    if history_present > 1 || lifetime_statistics_complete > 1 {
        return Err(TransparentAddressRankingConsumerError::MalformedSnapshotBuildManifest);
    }
    let base_coverage = TransparentAddressRankingCoverage {
        balance_complete_through_height: base_height,
        history_complete_from_height: (history_present == 1).then_some(history_from),
        history_complete_through_height: (history_present == 1).then_some(history_through),
        lifetime_statistics_complete: lifetime_statistics_complete == 1,
    };
    let target_height = BlockHeight::new(take_u32(bytes, &mut offset)?);
    let target_hash_end = offset + 32;
    let target_block_hash = BlockHash::from_bytes(
        bytes[offset..target_hash_end]
            .try_into()
            .map_err(|_| TransparentAddressRankingConsumerError::MalformedSnapshotBuildManifest)?,
    );
    offset = target_hash_end;
    let expected_summary_count = take_u64(bytes, &mut offset)?;
    let written_summary_count = take_u64(bytes, &mut offset)?;
    let base_rows_complete = take_u8(bytes, &mut offset)?;
    if base_rows_complete > 1 || offset != bytes.len() {
        return Err(TransparentAddressRankingConsumerError::MalformedSnapshotBuildManifest);
    }
    let plan = TransparentAddressRankingSnapshotPlan {
        generation,
        base_height,
        base_block_hash,
        target_height,
        target_block_hash,
        expected_summary_count,
        base_coverage,
    };
    validate_snapshot_plan(plan)?;
    if written_summary_count > expected_summary_count {
        return Err(TransparentAddressRankingConsumerError::MalformedSnapshotBuildManifest);
    }
    Ok(SnapshotBuildManifest {
        plan,
        written_summary_count,
        base_rows_complete: base_rows_complete == 1,
    })
}

fn read_snapshot_build_manifest(
    store: &MaterializedViewStore,
) -> Result<Option<SnapshotBuildManifest>, MaterializedViewStoreError> {
    let Some(payload) = store.get_consumer(
        TRANSPARENT_ADDRESS_RANKING_METADATA_COLUMN_FAMILY,
        BUILD_MANIFEST_KEY,
    )?
    else {
        return Ok(None);
    };
    decode_snapshot_build_manifest(&payload)
        .map(Some)
        .map_err(store_decode_error)
}

fn encode_undo_journal(
    journal: &UndoJournal,
) -> Result<Vec<u8>, TransparentAddressRankingConsumerError> {
    let entry_count = u32::try_from(journal.summaries_before.len())
        .map_err(|_| TransparentAddressRankingConsumerError::UndoJournalTooLarge)?;
    let mut bytes = Vec::with_capacity(UNDO_HEADER_LEN);
    bytes.push(FORMAT_VERSION);
    bytes.extend_from_slice(&journal.generation.to_be_bytes());
    bytes.extend_from_slice(&journal.block_hash.as_bytes());
    bytes.extend_from_slice(
        &u32::try_from(METADATA_LEN)
            .map_err(|_| TransparentAddressRankingConsumerError::UndoJournalTooLarge)?
            .to_be_bytes(),
    );
    bytes.extend_from_slice(&encode_metadata(journal.metadata_before));
    bytes.extend_from_slice(&entry_count.to_be_bytes());
    for (lock_hash, summary) in &journal.summaries_before {
        bytes.extend_from_slice(&encode_transparent_lock_hash(*lock_hash));
        match summary {
            Some(summary) => {
                let encoded = encode_summary(summary)?;
                bytes.extend_from_slice(
                    &u32::try_from(encoded.len())
                        .map_err(|_| TransparentAddressRankingConsumerError::UndoJournalTooLarge)?
                        .to_be_bytes(),
                );
                bytes.extend_from_slice(&encoded);
            }
            None => bytes.extend_from_slice(&ABSENT_SUMMARY_LEN.to_be_bytes()),
        }
    }
    Ok(bytes)
}

/// Fixed fields of an encoded undo journal and where its entries start.
struct UndoJournalHeader {
    generation: u64,
    block_hash: BlockHash,
    metadata_before: TransparentAddressRankingMetadata,
    entry_count: usize,
    entries_offset: usize,
}

fn decode_undo_journal_header(
    bytes: &[u8],
) -> Result<UndoJournalHeader, TransparentAddressRankingConsumerError> {
    if bytes.len() < UNDO_HEADER_LEN || bytes[0] != FORMAT_VERSION {
        return Err(TransparentAddressRankingConsumerError::MalformedUndoJournal);
    }
    let mut offset = 1;
    let generation = take_u64(bytes, &mut offset)?;
    let block_hash_end = offset
        .checked_add(32)
        .filter(|end| *end <= bytes.len())
        .ok_or(TransparentAddressRankingConsumerError::MalformedUndoJournal)?;
    let block_hash = BlockHash::from_bytes(
        bytes[offset..block_hash_end]
            .try_into()
            .map_err(|_| TransparentAddressRankingConsumerError::MalformedUndoJournal)?,
    );
    offset = block_hash_end;
    let metadata_len = usize::try_from(take_u32(bytes, &mut offset)?)
        .map_err(|_| TransparentAddressRankingConsumerError::MalformedUndoJournal)?;
    let metadata_end = offset
        .checked_add(metadata_len)
        .filter(|end| *end <= bytes.len())
        .ok_or(TransparentAddressRankingConsumerError::MalformedUndoJournal)?;
    let metadata_before = decode_metadata(&bytes[offset..metadata_end])?;
    offset = metadata_end;
    let entry_count = usize::try_from(take_u32(bytes, &mut offset)?)
        .map_err(|_| TransparentAddressRankingConsumerError::MalformedUndoJournal)?;
    if metadata_before.generation != generation {
        return Err(TransparentAddressRankingConsumerError::MalformedUndoJournal);
    }
    Ok(UndoJournalHeader {
        generation,
        block_hash,
        metadata_before,
        entry_count,
        entries_offset: offset,
    })
}

/// Takes one journal entry: its address and its still-encoded before-image,
/// or `None` when the address had no summary before the block.
fn take_undo_entry<'bytes>(
    bytes: &'bytes [u8],
    offset: &mut usize,
) -> Result<(TransparentLockHash, Option<&'bytes [u8]>), TransparentAddressRankingConsumerError> {
    let address_end = offset
        .checked_add(ADDRESS_HASH_LEN)
        .filter(|end| *end <= bytes.len())
        .ok_or(TransparentAddressRankingConsumerError::MalformedUndoJournal)?;
    let lock_hash = TransparentLockHash::from_bytes(
        bytes[*offset..address_end]
            .try_into()
            .map_err(|_| TransparentAddressRankingConsumerError::MalformedUndoJournal)?,
    );
    *offset = address_end;
    let summary_len = take_u32(bytes, offset)?;
    if summary_len == ABSENT_SUMMARY_LEN {
        return Ok((lock_hash, None));
    }
    let summary_end = offset
        .checked_add(
            usize::try_from(summary_len)
                .map_err(|_| TransparentAddressRankingConsumerError::MalformedUndoJournal)?,
        )
        .filter(|end| *end <= bytes.len())
        .ok_or(TransparentAddressRankingConsumerError::MalformedUndoJournal)?;
    let payload = &bytes[*offset..summary_end];
    *offset = summary_end;
    Ok((lock_hash, Some(payload)))
}

fn decode_undo_journal(
    bytes: &[u8],
) -> Result<UndoJournal, TransparentAddressRankingConsumerError> {
    let header = decode_undo_journal_header(bytes)?;
    let mut offset = header.entries_offset;
    let mut summaries_before = Vec::with_capacity(header.entry_count.min(64));
    for _ in 0..header.entry_count {
        let (lock_hash, payload) = take_undo_entry(bytes, &mut offset)?;
        summaries_before.push((lock_hash, payload.map(decode_summary).transpose()?));
    }
    if offset != bytes.len() {
        return Err(TransparentAddressRankingConsumerError::MalformedUndoJournal);
    }
    Ok(UndoJournal {
        generation: header.generation,
        block_hash: header.block_hash,
        metadata_before: header.metadata_before,
        summaries_before,
    })
}

/// What one undo journal records for one address.
enum UndoSummaryBefore {
    /// The journal's block did not touch the address.
    Untouched,
    /// The address's summary before the block, or `None` when it had none.
    Touched(Option<TransparentAddressSummary>),
}

/// Decodes one address's before-image without decoding the other entries.
fn decode_undo_summary_before(
    bytes: &[u8],
    header: &UndoJournalHeader,
    lock_hash: TransparentLockHash,
) -> Result<UndoSummaryBefore, TransparentAddressRankingConsumerError> {
    let mut offset = header.entries_offset;
    for _ in 0..header.entry_count {
        let (entry_address, payload) = take_undo_entry(bytes, &mut offset)?;
        if entry_address == lock_hash {
            return payload
                .map(decode_summary)
                .transpose()
                .map(UndoSummaryBefore::Touched);
        }
    }
    if offset != bytes.len() {
        return Err(TransparentAddressRankingConsumerError::MalformedUndoJournal);
    }
    Ok(UndoSummaryBefore::Untouched)
}

fn take_u8(bytes: &[u8], offset: &mut usize) -> Result<u8, TransparentAddressRankingConsumerError> {
    let decoded = bytes
        .get(*offset)
        .copied()
        .ok_or(TransparentAddressRankingConsumerError::MalformedEncoding)?;
    *offset = offset
        .checked_add(1)
        .ok_or(TransparentAddressRankingConsumerError::MalformedEncoding)?;
    Ok(decoded)
}

fn take_u32(
    bytes: &[u8],
    offset: &mut usize,
) -> Result<u32, TransparentAddressRankingConsumerError> {
    let end = offset
        .checked_add(4)
        .filter(|end| *end <= bytes.len())
        .ok_or(TransparentAddressRankingConsumerError::MalformedEncoding)?;
    let decoded = u32::from_be_bytes(
        bytes[*offset..end]
            .try_into()
            .map_err(|_| TransparentAddressRankingConsumerError::MalformedEncoding)?,
    );
    *offset = end;
    Ok(decoded)
}

fn take_u64(
    bytes: &[u8],
    offset: &mut usize,
) -> Result<u64, TransparentAddressRankingConsumerError> {
    let end = offset
        .checked_add(8)
        .filter(|end| *end <= bytes.len())
        .ok_or(TransparentAddressRankingConsumerError::MalformedEncoding)?;
    let decoded = u64::from_be_bytes(
        bytes[*offset..end]
            .try_into()
            .map_err(|_| TransparentAddressRankingConsumerError::MalformedEncoding)?,
    );
    *offset = end;
    Ok(decoded)
}

fn take_i64(
    bytes: &[u8],
    offset: &mut usize,
) -> Result<i64, TransparentAddressRankingConsumerError> {
    let end = offset
        .checked_add(8)
        .filter(|end| *end <= bytes.len())
        .ok_or(TransparentAddressRankingConsumerError::MalformedEncoding)?;
    let decoded = i64::from_be_bytes(
        bytes[*offset..end]
            .try_into()
            .map_err(|_| TransparentAddressRankingConsumerError::MalformedEncoding)?,
    );
    *offset = end;
    Ok(decoded)
}

fn optional_i64(flags: u8, bit: u8, timestamp: i64) -> Option<i64> {
    (flags & (1 << bit) != 0).then_some(timestamp)
}

fn minimum_optional(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(timestamp), None) | (None, Some(timestamp)) => Some(timestamp),
        (None, None) => None,
    }
}

fn maximum_optional(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (Some(timestamp), None) | (None, Some(timestamp)) => Some(timestamp),
        (None, None) => None,
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "the signature is used directly by Result::map_err"
)]
fn store_decode_error(error: impl ToString) -> MaterializedViewStoreError {
    MaterializedViewStoreError::Decode {
        column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
        reason: error.to_string(),
    }
}

/// Ranking materialized-view failures.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TransparentAddressRankingConsumerError {
    /// Materialized-view store access failed.
    #[error(transparent)]
    Store(#[from] MaterializedViewStoreError),
    /// No active snapshot generation exists for steady-state application.
    #[error("transparent-address ranking has no active generation")]
    ActiveGenerationMissing,
    /// Snapshot generation zero or a non-increasing generation was requested.
    #[error("transparent-address ranking generation {generation} is invalid")]
    InvalidGeneration {
        /// Rejected generation.
        generation: u64,
    },
    /// A genesis generation was requested while another generation is active.
    #[error("transparent-address ranking generation {generation} is already active")]
    GenerationAlreadyActive {
        /// Active generation.
        generation: u64,
    },
    /// Another snapshot generation is already building.
    #[error(
        "transparent-address ranking generation {requested_generation} conflicts with building generation {existing_generation}"
    )]
    SnapshotBuildConflict {
        /// Requested generation.
        requested_generation: u64,
        /// Existing build generation.
        existing_generation: u64,
    },
    /// Snapshot rows were supplied without the matching initialized build.
    #[error("transparent-address ranking generation {generation} is not building")]
    SnapshotBuildMissing {
        /// Requested generation.
        generation: u64,
    },
    /// Snapshot row writes were attempted after the settled base was sealed.
    #[error("transparent-address ranking snapshot base is already complete")]
    SnapshotBaseAlreadyComplete,
    /// Snapshot tail seeding started before the settled base was sealed.
    #[error("transparent-address ranking snapshot base is incomplete")]
    SnapshotBaseIncomplete,
    /// Snapshot base cardinality differs from its pinned plan.
    #[error("transparent-address ranking snapshot expected {expected} rows, wrote {actual}")]
    SnapshotRowCountMismatch {
        /// Exact row count pinned before the scan.
        expected: u64,
        /// Distinct rows durably written.
        actual: u64,
    },
    /// Tail seeding attempted to advance beyond the pinned visible target.
    #[error("transparent-address ranking snapshot tail exceeds its target")]
    SnapshotTailPastTarget,
    /// Tail seeding did not reach the pinned visible target.
    #[error("transparent-address ranking snapshot tail is incomplete")]
    SnapshotTailIncomplete,
    /// The target journal does not prove the pinned visible block identity.
    #[error("transparent-address ranking snapshot target does not match its journal")]
    SnapshotTargetMismatch,
    /// Cursor-neutral tail application failed.
    #[error("transparent-address ranking snapshot tail failed: {0}")]
    SnapshotTail(String),
    /// An already active generation does not own the requested event cursor.
    #[error("transparent-address ranking active generation cursor does not match startup boundary")]
    ActiveCursorMismatch,
    /// One snapshot batch repeated an address hash.
    #[error("transparent-address ranking snapshot batch contains a duplicate address")]
    DuplicateSnapshotAddress,
    /// Snapshot coverage fields are inconsistent.
    #[error("transparent-address ranking coverage is inconsistent")]
    InvalidCoverage,
    /// Snapshot plan boundaries disagree with its base coverage.
    #[error("transparent-address ranking snapshot plan is inconsistent")]
    InvalidSnapshotPlan,
    /// A raw script did not hash to the row's lock hash.
    #[error("transparent-address ranking script does not match its lock hash")]
    LockHashMismatch,
    /// Two outputs for one lock hash supplied different raw scripts.
    #[error("transparent-address ranking observed conflicting scripts for one lock hash")]
    ConflictingScript,
    /// Transparent spend hydration was disabled for a required block.
    #[error("transparent spends are unavailable at height {height}")]
    TransparentSpendsUnavailable {
        /// Block height requiring spend facts.
        height: u32,
    },
    /// A non-coinbase transparent input did not resolve.
    #[error("transparent input {input_index} at height {height} did not resolve")]
    TransparentSpendUnresolved {
        /// Block height containing the input.
        height: u32,
        /// Input index within its transaction.
        input_index: u32,
    },
    /// The steady-state tail skipped or repeated a height.
    #[error(
        "transparent-address ranking tail expected height {expected_height}, got {actual_height}"
    )]
    NonContiguousTail {
        /// Next expected height.
        expected_height: u32,
        /// Supplied height.
        actual_height: u32,
    },
    /// A snapshot tail block does not extend the block the build applied
    /// below it, as when the build holds blocks from a replaced branch.
    #[error(
        "transparent-address ranking snapshot tail block at height {height} does not extend the build"
    )]
    SnapshotTailDisconnected {
        /// Height of the block whose parent differs.
        height: u32,
    },
    /// An idempotent chunk replay had no persisted journal for its block.
    #[error("transparent-address ranking applied-block journal is missing at height {height}")]
    AppliedBlockJournalMissing {
        /// Height replayed after state had already advanced.
        height: u32,
    },
    /// An idempotent chunk replay supplied a different block at one height.
    #[error("transparent-address ranking applied block differs at height {height}")]
    AppliedBlockMismatch {
        /// Height whose canonical identity changed unexpectedly.
        height: u32,
    },
    /// A block-pinned read named a block the generation did not apply at
    /// that height, as when a reorg has reached the generation but not the
    /// reader's chain epoch, or the reverse.
    #[error("transparent-address ranking applied a different block at requested height {height}")]
    ReadBlockMismatch {
        /// Requested height.
        height: u32,
    },
    /// A block-pinned read named a height the generation cannot rewind to.
    #[error(
        "transparent-address ranking applied blocks through height {applied_through_height} and cannot rewind to requested height {height}"
    )]
    ReadHeightUnavailable {
        /// Requested height.
        height: u32,
        /// Height through which the generation has applied blocks.
        applied_through_height: u32,
    },
    /// Height successor could not be represented.
    #[error("transparent-address ranking coverage height overflowed")]
    CoverageOverflow,
    /// A checked value, count, offset, or aggregate operation failed.
    #[error("transparent-address ranking arithmetic overflowed or underflowed")]
    ArithmeticOverflow,
    /// Offset or rank arithmetic exceeded the platform or wire width.
    #[error("transparent-address ranking page bounds are invalid")]
    PageBounds,
    /// An apply record had no corresponding per-height undo journal.
    #[error("transparent-address ranking undo journal is missing at height {height}")]
    UndoJournalMissing {
        /// Height whose journal was required.
        height: u32,
    },
    /// An undo journal belongs to an inactive generation.
    #[error(
        "transparent-address ranking undo generation {journal_generation} at height {height} does not match active generation {active_generation}"
    )]
    UndoGenerationMismatch {
        /// Journal height.
        height: u32,
        /// Current active generation.
        active_generation: u64,
        /// Journal generation.
        journal_generation: u64,
    },
    /// Summary payload exceeded its length encoding.
    #[error("transparent-address ranking summary is too large")]
    SummaryTooLarge,
    /// Undo payload exceeded its length encoding.
    #[error("transparent-address ranking undo journal is too large")]
    UndoJournalTooLarge,
    /// A summary payload failed structural validation.
    #[error("transparent-address ranking summary payload is malformed")]
    MalformedSummary,
    /// A metadata payload failed structural validation.
    #[error("transparent-address ranking metadata payload is malformed")]
    MalformedMetadata,
    /// Snapshot-build manifest failed structural validation.
    #[error("transparent-address ranking snapshot-build manifest is malformed")]
    MalformedSnapshotBuildManifest,
    /// A ranking key failed structural validation.
    #[error("transparent-address ranking key is malformed")]
    MalformedRankingKey,
    /// A ranking row's key and summary disagree.
    #[error("transparent-address ranking key and summary disagree")]
    RankingSummaryMismatch,
    /// An undo payload failed structural validation.
    #[error("transparent-address ranking undo journal is malformed")]
    MalformedUndoJournal,
    /// A primitive decoder reached invalid or truncated bytes.
    #[error("transparent-address ranking encoding is malformed")]
    MalformedEncoding,
}

impl TransparentAddressRankingConsumerError {
    /// Returns true when a block-pinned read cannot answer at the requested
    /// block, so a read pinned to a newer chain epoch can succeed.
    #[must_use]
    pub const fn is_read_block_unavailable(&self) -> bool {
        matches!(
            self,
            Self::ReadBlockMismatch { .. } | Self::ReadHeightUnavailable { .. }
        )
    }
}

#[cfg(test)]
mod tests {
    use crate::MaterializedViewRead;
    use std::{collections::HashMap, error::Error, sync::Arc};
    use zinder_core::Network;

    use super::{
        AddressBlockDelta, TRANSPARENT_ADDRESS_RANKING_SCHEMA, TransparentAddressRankingConsumer,
        TransparentAddressRankingCoverage, TransparentAddressRankingMetadata,
        TransparentAddressRankingSnapshotPlan, TransparentAddressRankingSnapshotRow,
        TransparentAddressScriptTypeTotals, TransparentAddressSummary,
        TransparentAddressSummaryAtBlock, UndoJournal, UndoSummaryBefore, apply_delta,
        decode_metadata, decode_summary, decode_undo_journal, decode_undo_journal_header,
        decode_undo_summary_before, encode_metadata, encode_summary, encode_undo_journal,
        ranking_key,
    };
    use crate::consumer::{
        BlockCommitContext, BlockCommitInput, BlockKeyedConsumer, MaterializedViewConsumerCtx,
        TransparentSpendFacts,
    };
    use crate::{MaterializedViewStore, MaterializedViewStoreOptions};
    use rust_rocksdb::WriteBatch;
    use tempfile::tempdir;
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, LockTime, PrivacyShape, TransactionComponentCounts,
        TransactionFactsArtifact, TransactionId, TransactionLocation, TransactionPublicFacts,
        TransactionVersion, TransparentInputFact, TransparentLock, TransparentLockHash,
        TransparentOutPoint, TransparentOutputFact,
    };
    use zinder_store::RocksDbResourceBudget;

    type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

    fn p2pkh(seed: u8) -> Vec<u8> {
        let mut script = vec![0x76, 0xa9, 0x14];
        script.extend_from_slice(&[seed; 20]);
        script.extend_from_slice(&[0x88, 0xac]);
        script
    }

    fn p2sh(seed: u8) -> Vec<u8> {
        let mut script = vec![0xa9, 0x14];
        script.extend_from_slice(&[seed; 20]);
        script.push(0x87);
        script
    }

    fn summary(script_pub_key: Option<Vec<u8>>, balance_zat: u64) -> TransparentAddressSummary {
        TransparentAddressSummary {
            lock: script_pub_key.map(TransparentLock::script),
            balance_zat,
            total_received_zat: balance_zat,
            total_sent_zat: 0,
            distinct_transaction_count: 1,
            first_seen_unix_seconds: Some(100),
            last_seen_unix_seconds: Some(100),
            snapshot_first_seen_unix_seconds: Some(90),
            snapshot_last_seen_unix_seconds: Some(110),
        }
    }

    fn coverage(height: u32) -> TransparentAddressRankingCoverage {
        TransparentAddressRankingCoverage {
            balance_complete_through_height: BlockHeight::new(height),
            history_complete_from_height: Some(BlockHeight::new(1)),
            history_complete_through_height: Some(BlockHeight::new(height)),
            lifetime_statistics_complete: true,
        }
    }

    fn open_store() -> TestResult<(tempfile::TempDir, MaterializedViewStore)> {
        let tempdir = tempdir()?;
        let store = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                network: Network::ZcashRegtest,
                consumers: &[TRANSPARENT_ADDRESS_RANKING_SCHEMA],
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                sync_writes: false,
                reorg_policy: None,
            },
        )?;
        Ok((tempdir, store))
    }

    fn activate(
        store: &MaterializedViewStore,
        generation: u64,
    ) -> Result<
        super::TransparentAddressRankingMetadata,
        super::TransparentAddressRankingConsumerError,
    > {
        if TransparentAddressRankingConsumer::build_metadata(store)?.is_some() {
            TransparentAddressRankingConsumer::finalize_snapshot_base(store, generation)?;
        }
        TransparentAddressRankingConsumer::activate_snapshot_generation_at_cursor(
            store,
            generation,
            &[],
            &[9, 8, 7],
        )
    }

    fn initialize(
        store: &MaterializedViewStore,
        generation: u64,
        height: u32,
        expected_summary_count: u64,
    ) -> Result<(), super::TransparentAddressRankingConsumerError> {
        let block_hash = BlockHash::from_bytes([height.to_le_bytes()[0]; 32]);
        TransparentAddressRankingConsumer::initialize_snapshot_generation(
            store,
            TransparentAddressRankingSnapshotPlan {
                generation,
                base_height: BlockHeight::new(height),
                base_block_hash: block_hash,
                target_height: BlockHeight::new(height),
                target_block_hash: block_hash,
                expected_summary_count,
                base_coverage: coverage(height),
            },
        )
    }

    fn transaction_id(seed: u8) -> TransactionId {
        TransactionId::from_bytes([seed; 32])
    }

    fn public_facts(seed: u8, is_coinbase: bool) -> TransactionPublicFacts {
        TransactionPublicFacts {
            transaction_id: transaction_id(seed),
            auth_digest: None,
            wtxid: None,
            version: TransactionVersion::V5,
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: 0,
            counts: TransactionComponentCounts::EMPTY,
            privacy_shape: PrivacyShape::Unclassified,
            is_coinbase,
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            unsupported_sections: Vec::new(),
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        }
    }

    fn receive_block(height: u32, script_pub_key: Vec<u8>, value_zat: u64) -> BlockCommitContext {
        let block_height = BlockHeight::new(height);
        let block_hash = BlockHash::from_bytes([height.to_le_bytes()[0]; 32]);
        let location = TransactionLocation::new(
            transaction_id(height.to_le_bytes()[0]),
            block_height,
            block_hash,
            0,
        );
        let transaction =
            TransactionFactsArtifact::new(location, public_facts(height.to_le_bytes()[0], true))
                .with_transparent_facts(
                    Vec::new(),
                    vec![TransparentOutputFact::script(0, value_zat, script_pub_key)],
                );
        BlockCommitContext::new(
            BlockCommitInput {
                network: zinder_core::Network::ZcashRegtest,
                activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                    zinder_core::Network::ZcashRegtest,
                )),
                height: block_height,
                block_hash,
                previous_block_hash: BlockHash::from_bytes(
                    [height.saturating_sub(1).to_le_bytes()[0]; 32],
                ),
                block_time_unix_seconds: 1_700_000_000 + i64::from(height),
                block_size_bytes: 0,
                transactions: vec![transaction],
                final_note_commitment_roots: None,
            },
            TransparentSpendFacts::Offline,
        )
    }

    fn unresolved_spend_block(height: u32) -> BlockCommitContext {
        let block_height = BlockHeight::new(height);
        let block_hash = BlockHash::from_bytes([height.to_le_bytes()[0]; 32]);
        let location = TransactionLocation::new(transaction_id(9), block_height, block_hash, 0);
        let transaction = TransactionFactsArtifact::new(location, public_facts(9, false))
            .with_transparent_facts(
                vec![TransparentInputFact::new(
                    0,
                    TransparentOutPoint::new(transaction_id(8), 0),
                )],
                Vec::new(),
            );
        BlockCommitContext::new(
            BlockCommitInput {
                network: zinder_core::Network::ZcashRegtest,
                activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                    zinder_core::Network::ZcashRegtest,
                )),
                height: block_height,
                block_hash,
                previous_block_hash: BlockHash::from_bytes([0; 32]),
                block_time_unix_seconds: 1_700_000_000 + i64::from(height),
                block_size_bytes: 0,
                transactions: vec![transaction],
                final_note_commitment_roots: None,
            },
            TransparentSpendFacts::from_map(Arc::new(HashMap::new())),
        )
    }

    fn apply_and_commit(
        store: &MaterializedViewStore,
        consumer: &mut TransparentAddressRankingConsumer,
        block: &BlockCommitContext,
    ) -> TestResult {
        let mut batch = WriteBatch::default();
        let mut context = MaterializedViewConsumerCtx {
            store,
            batch: &mut batch,
        };
        consumer.begin_batch(&mut context)?;
        consumer.apply_block(block, &mut context)?;
        consumer.finish_batch(&mut context)?;
        store.write_batch(&batch)?;
        Ok(())
    }

    #[test]
    fn standard_script_predicate_accepts_only_exact_templates() {
        assert!(TransparentAddressRankingConsumer::is_standard_transparent_script(&p2pkh(1)));
        assert!(TransparentAddressRankingConsumer::is_standard_transparent_script(&p2sh(2)));
        let mut p2pkh_with_trailing_byte = p2pkh(1);
        p2pkh_with_trailing_byte.push(0);
        assert!(
            !TransparentAddressRankingConsumer::is_standard_transparent_script(
                &p2pkh_with_trailing_byte
            )
        );
        assert!(
            !TransparentAddressRankingConsumer::is_standard_transparent_script(&[0x6a, 0x01, 0x01])
        );
    }

    #[test]
    fn post_quantum_outputs_rank_under_their_key() -> TestResult {
        let script_pub_key = p2pkh(5);
        let address = TransparentLockHash::of_script_pub_key(&script_pub_key);
        let post_quantum = TransparentOutputFact::post_quantum(1, 7_000, 1, 1, [0x5a; 32]);
        let post_quantum_address = post_quantum.lock_hash();
        let mut block = receive_block(100, script_pub_key, 5_000);
        block
            .transactions
            .first_mut()
            .ok_or("the block has a transaction")?
            .transparent_outputs
            .push(post_quantum.clone());

        let deltas = super::aggregate_block_deltas(&block, None)?;
        let post_quantum_delta = deltas
            .get(&post_quantum_address)
            .ok_or("the post-quantum key has a delta")?;
        let ranked = apply_delta(None, post_quantum_delta, 1_700_000_100)?;
        let mut metadata = TransparentAddressRankingMetadata::empty(
            1,
            TransparentAddressRankingCoverage {
                balance_complete_through_height: BlockHeight::new(100),
                history_complete_from_height: None,
                history_complete_through_height: None,
                lifetime_statistics_complete: false,
            },
        );
        super::add_to_aggregate(&mut metadata, &ranked)?;

        assert_eq!(deltas.len(), 2);
        assert_eq!(
            deltas.get(&address).map(|delta| delta.received_zat),
            Some(5_000)
        );
        assert_eq!(ranked.lock, Some(post_quantum.lock));
        assert_eq!(ranked.balance_zat, 7_000);
        assert!(super::is_ranked_summary(&ranked));
        assert_eq!(metadata.positive_address_count, 1);
        assert_eq!(metadata.post_quantum.total_positive_balance_zat, 7_000);
        assert_eq!(metadata.p2pkh.positive_address_count, 0);
        assert_eq!(
            decode_metadata(&encode_metadata(metadata))?,
            metadata,
            "the metadata round-trips with its post-quantum totals"
        );
        assert_eq!(decode_summary(&encode_summary(&ranked)?)?, ranked);
        Ok(())
    }

    #[test]
    fn ranking_key_orders_balance_descending_then_hash_ascending() {
        let low_hash = TransparentLockHash::from_bytes([1; 32]);
        let high_hash = TransparentLockHash::from_bytes([2; 32]);
        assert!(ranking_key(7, 20, high_hash) < ranking_key(7, 10, low_hash));
        assert!(ranking_key(7, 20, low_hash) < ranking_key(7, 20, high_hash));
        assert!(ranking_key(7, 20, low_hash) < ranking_key(8, 20, low_hash));
    }

    #[test]
    fn summary_encoding_round_trips_optional_extrema_and_script() -> TestResult {
        let expected = summary(Some(p2pkh(4)), 50);
        assert_eq!(decode_summary(&encode_summary(&expected)?)?, expected);
        let expected_without_options = TransparentAddressSummary {
            lock: None,
            balance_zat: 0,
            total_received_zat: 0,
            total_sent_zat: 0,
            distinct_transaction_count: 0,
            first_seen_unix_seconds: None,
            last_seen_unix_seconds: None,
            snapshot_first_seen_unix_seconds: None,
            snapshot_last_seen_unix_seconds: None,
        };
        assert_eq!(
            decode_summary(&encode_summary(&expected_without_options)?)?,
            expected_without_options
        );
        Ok(())
    }

    #[test]
    fn delta_uses_checked_balance_and_snapshot_extrema_fallback() -> TestResult {
        let mut before = summary(Some(p2pkh(3)), 10);
        before.first_seen_unix_seconds = None;
        before.last_seen_unix_seconds = None;
        let mut delta = AddressBlockDelta {
            received_zat: 7,
            sent_zat: 4,
            ..AddressBlockDelta::default()
        };
        delta.transaction_positions.extend([1, 2]);
        let after = apply_delta(Some(&before), &delta, 105)?;
        assert_eq!(after.balance_zat, 13);
        assert_eq!(after.total_received_zat, 17);
        assert_eq!(after.total_sent_zat, 4);
        assert_eq!(after.distinct_transaction_count, 3);
        assert_eq!(after.first_seen_unix_seconds, Some(90));
        assert_eq!(after.last_seen_unix_seconds, Some(110));
        Ok(())
    }

    #[test]
    fn delta_rejects_balance_underflow() {
        let delta = AddressBlockDelta {
            sent_zat: 1,
            ..AddressBlockDelta::default()
        };
        assert!(apply_delta(None, &delta, 100).is_err());
    }

    #[test]
    fn snapshot_batches_are_idempotent_and_activation_is_atomic() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let script = p2pkh(1);
        let lock_hash = TransparentLockHash::of_script_pub_key(&script);
        let row = TransparentAddressRankingSnapshotRow {
            lock_hash,
            summary: summary(Some(script), 70),
        };
        initialize(&store, 1, 10, 1)?;
        TransparentAddressRankingConsumer::write_snapshot_batch(
            &store,
            1,
            std::slice::from_ref(&row),
        )?;
        initialize(&store, 1, 10, 1)?;
        TransparentAddressRankingConsumer::write_snapshot_batch(&store, 1, &[row])?;
        assert!(TransparentAddressRankingConsumer::active_metadata(&store)?.is_none());
        let activated = activate(&store, 1)?;
        assert_eq!(activated.positive_address_count, 1);
        assert_eq!(activated.total_positive_balance_zat, 70);
        assert_eq!(activated.p2pkh.positive_address_count, 1);
        assert_eq!(activated.p2pkh.total_positive_balance_zat, 70);
        assert_eq!(
            activated.p2sh,
            TransparentAddressScriptTypeTotals::default()
        );
        assert_eq!(activated.top_10_balance_zat, 70);
        assert!(TransparentAddressRankingConsumer::build_metadata(&store)?.is_none());
        assert_eq!(activate(&store, 1)?, activated);
        Ok(())
    }

    #[test]
    fn page_excludes_zero_and_nonstandard_rows_and_preserves_order() -> TestResult {
        let (_tempdir, store) = open_store()?;
        initialize(&store, 2, 20, 4)?;
        let scripts = [p2pkh(1), p2sh(2), vec![0x6a, 0x00], p2pkh(4)];
        let balances = [10, 30, 100, 0];
        let rows = scripts
            .into_iter()
            .zip(balances)
            .map(
                |(script, balance_zat)| TransparentAddressRankingSnapshotRow {
                    lock_hash: TransparentLockHash::of_script_pub_key(&script),
                    summary: summary(Some(script), balance_zat),
                },
            )
            .collect::<Vec<_>>();
        TransparentAddressRankingConsumer::write_snapshot_batch(&store, 2, &rows)?;
        activate(&store, 2)?;
        let page =
            TransparentAddressRankingConsumer::page(&store, 1, 10)?.ok_or("active page missing")?;
        assert_eq!(page.metadata.positive_address_count, 2);
        assert_eq!(page.metadata.total_positive_balance_zat, 40);
        assert_eq!(page.metadata.p2pkh.positive_address_count, 1);
        assert_eq!(page.metadata.p2pkh.total_positive_balance_zat, 10);
        assert_eq!(page.metadata.p2sh.positive_address_count, 1);
        assert_eq!(page.metadata.p2sh.total_positive_balance_zat, 30);
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].rank, 2);
        assert_eq!(page.entries[0].summary.balance_zat, 10);
        Ok(())
    }

    #[test]
    fn replacing_snapshot_row_removes_old_ranking_key_and_aggregate() -> TestResult {
        let (_tempdir, store) = open_store()?;
        initialize(&store, 3, 30, 1)?;
        let script = p2pkh(7);
        let lock_hash = TransparentLockHash::of_script_pub_key(&script);
        let row = |balance_zat| TransparentAddressRankingSnapshotRow {
            lock_hash,
            summary: summary(Some(script.clone()), balance_zat),
        };
        TransparentAddressRankingConsumer::write_snapshot_batch(&store, 3, &[row(80)])?;
        TransparentAddressRankingConsumer::write_snapshot_batch(&store, 3, &[row(25)])?;
        let metadata = activate(&store, 3)?;
        assert_eq!(metadata.positive_address_count, 1);
        assert_eq!(metadata.total_positive_balance_zat, 25);
        let page =
            TransparentAddressRankingConsumer::page(&store, 0, 10)?.ok_or("active page missing")?;
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].summary.balance_zat, 25);
        Ok(())
    }

    #[test]
    fn steady_state_apply_updates_summary_ranking_statistics_and_coverage() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let script = p2pkh(8);
        let lock_hash = TransparentLockHash::of_script_pub_key(&script);
        initialize(&store, 4, 9, 1)?;
        TransparentAddressRankingConsumer::write_snapshot_batch(
            &store,
            4,
            &[TransparentAddressRankingSnapshotRow {
                lock_hash,
                summary: summary(Some(script.clone()), 100),
            }],
        )?;
        activate(&store, 4)?;
        let mut consumer = TransparentAddressRankingConsumer::new();
        apply_and_commit(&store, &mut consumer, &receive_block(10, script, 20))?;

        let updated = TransparentAddressRankingConsumer::summary(&store, lock_hash)?
            .ok_or("updated summary missing")?;
        assert_eq!(updated.balance_zat, 120);
        assert_eq!(updated.total_received_zat, 120);
        assert_eq!(updated.distinct_transaction_count, 2);
        let metadata = TransparentAddressRankingConsumer::active_metadata(&store)?
            .ok_or("active metadata missing")?;
        assert_eq!(metadata.total_positive_balance_zat, 120);
        assert_eq!(metadata.p2pkh.positive_address_count, 1);
        assert_eq!(metadata.p2pkh.total_positive_balance_zat, 120);
        assert_eq!(metadata.top_10_balance_zat, 120);
        assert_eq!(
            metadata.coverage.balance_complete_through_height,
            BlockHeight::new(10)
        );
        assert_eq!(
            metadata.coverage.history_complete_through_height,
            Some(BlockHeight::new(10))
        );
        Ok(())
    }

    #[test]
    fn interrupted_snapshot_cannot_activate_before_exact_row_count() -> TestResult {
        let (_tempdir, store) = open_store()?;
        initialize(&store, 7, 9, 2)?;
        let script = p2pkh(7);
        TransparentAddressRankingConsumer::write_snapshot_batch(
            &store,
            7,
            &[TransparentAddressRankingSnapshotRow {
                lock_hash: TransparentLockHash::of_script_pub_key(&script),
                summary: summary(Some(script), 10),
            }],
        )?;

        assert!(matches!(
            TransparentAddressRankingConsumer::finalize_snapshot_base(&store, 7),
            Err(
                super::TransparentAddressRankingConsumerError::SnapshotRowCountMismatch {
                    expected: 2,
                    actual: 1,
                }
            )
        ));
        assert!(TransparentAddressRankingConsumer::active_metadata(&store)?.is_none());
        Ok(())
    }

    #[test]
    fn snapshot_tail_is_cursor_neutral_reorg_ready_and_idempotent() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let script = p2pkh(10);
        let lock_hash = TransparentLockHash::of_script_pub_key(&script);
        let block = receive_block(10, script.clone(), 20);
        TransparentAddressRankingConsumer::initialize_snapshot_generation(
            &store,
            TransparentAddressRankingSnapshotPlan {
                generation: 8,
                base_height: BlockHeight::new(9),
                base_block_hash: BlockHash::from_bytes([9; 32]),
                target_height: BlockHeight::new(10),
                target_block_hash: block.block_hash,
                expected_summary_count: 1,
                base_coverage: coverage(9),
            },
        )?;
        TransparentAddressRankingConsumer::write_snapshot_batch(
            &store,
            8,
            &[TransparentAddressRankingSnapshotRow {
                lock_hash,
                summary: summary(Some(script), 100),
            }],
        )?;
        TransparentAddressRankingConsumer::finalize_snapshot_base(&store, 8)?;
        TransparentAddressRankingConsumer::write_snapshot_tail_blocks(
            &store,
            8,
            std::slice::from_ref(&block),
        )?;
        TransparentAddressRankingConsumer::write_snapshot_tail_blocks(
            &store,
            8,
            std::slice::from_ref(&block),
        )?;
        assert!(
            store
                .get_chain_event_cursor(super::TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME)?
                .is_none()
        );
        TransparentAddressRankingConsumer::activate_snapshot_generation_at_cursor(
            &store,
            8,
            &[],
            &[4, 5, 6],
        )?;
        let mut consumer = TransparentAddressRankingConsumer::new();
        apply_and_commit(&store, &mut consumer, &block)?;
        let unchanged = TransparentAddressRankingConsumer::summary(&store, lock_hash)?
            .ok_or("summary missing after idempotent replay")?;
        assert_eq!(unchanged.balance_zat, 120);
        assert_eq!(unchanged.total_received_zat, 120);

        let mut batch = WriteBatch::default();
        let mut context = MaterializedViewConsumerCtx {
            store: &store,
            batch: &mut batch,
        };
        consumer.begin_batch(&mut context)?;
        consumer.revert_block(BlockHeight::new(10), &mut context)?;
        consumer.finish_batch(&mut context)?;
        store.write_batch(&batch)?;
        let restored = TransparentAddressRankingConsumer::summary(&store, lock_hash)?
            .ok_or("summary missing after snapshot-tail revert")?;
        assert_eq!(restored.balance_zat, 100);
        Ok(())
    }

    #[test]
    fn page_and_complete_coverage_are_bounded() -> TestResult {
        let (_tempdir, store) = open_store()?;
        initialize(&store, 9, 9, 0)?;
        activate(&store, 9)?;
        assert!(
            TransparentAddressRankingConsumer::page(
                &store,
                0,
                super::TRANSPARENT_ADDRESS_RANKING_MAX_PAGE_SIZE + 1,
            )
            .is_err()
        );

        let invalid = TransparentAddressRankingSnapshotPlan {
            generation: 10,
            base_height: BlockHeight::new(9),
            base_block_hash: BlockHash::from_bytes([9; 32]),
            target_height: BlockHeight::new(9),
            target_block_hash: BlockHash::from_bytes([9; 32]),
            expected_summary_count: 0,
            base_coverage: TransparentAddressRankingCoverage {
                balance_complete_through_height: BlockHeight::new(9),
                history_complete_from_height: Some(BlockHeight::new(2)),
                history_complete_through_height: Some(BlockHeight::new(9)),
                lifetime_statistics_complete: true,
            },
        };
        assert!(matches!(
            TransparentAddressRankingConsumer::initialize_snapshot_generation(&store, invalid),
            Err(super::TransparentAddressRankingConsumerError::InvalidCoverage)
        ));
        Ok(())
    }

    #[test]
    fn ascending_multi_height_revert_restores_earliest_before_image() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let script = p2pkh(9);
        let lock_hash = TransparentLockHash::of_script_pub_key(&script);
        initialize(&store, 5, 9, 1)?;
        TransparentAddressRankingConsumer::write_snapshot_batch(
            &store,
            5,
            &[TransparentAddressRankingSnapshotRow {
                lock_hash,
                summary: summary(Some(script.clone()), 100),
            }],
        )?;
        activate(&store, 5)?;
        let mut consumer = TransparentAddressRankingConsumer::new();
        apply_and_commit(
            &store,
            &mut consumer,
            &receive_block(10, script.clone(), 20),
        )?;
        apply_and_commit(&store, &mut consumer, &receive_block(11, script, 30))?;

        let mut batch = WriteBatch::default();
        let mut context = MaterializedViewConsumerCtx {
            store: &store,
            batch: &mut batch,
        };
        consumer.begin_batch(&mut context)?;
        consumer.revert_block(BlockHeight::new(10), &mut context)?;
        consumer.revert_block(BlockHeight::new(11), &mut context)?;
        consumer.finish_batch(&mut context)?;
        store.write_batch(&batch)?;

        let restored = TransparentAddressRankingConsumer::summary(&store, lock_hash)?
            .ok_or("restored summary missing")?;
        assert_eq!(restored.balance_zat, 100);
        assert_eq!(restored.total_received_zat, 100);
        assert_eq!(restored.distinct_transaction_count, 1);
        let metadata = TransparentAddressRankingConsumer::active_metadata(&store)?
            .ok_or("active metadata missing")?;
        assert_eq!(metadata.total_positive_balance_zat, 100);
        assert_eq!(metadata.top_100_balance_zat, 100);
        assert_eq!(
            metadata.coverage.balance_complete_through_height,
            BlockHeight::new(9)
        );
        Ok(())
    }

    #[test]
    fn non_coinbase_input_requires_a_resolved_spend() -> TestResult {
        let (_tempdir, store) = open_store()?;
        initialize(&store, 6, 9, 0)?;
        activate(&store, 6)?;
        let mut consumer = TransparentAddressRankingConsumer::new();
        let block = unresolved_spend_block(10);
        let mut batch = WriteBatch::default();
        let mut context = MaterializedViewConsumerCtx {
            store: &store,
            batch: &mut batch,
        };
        consumer.begin_batch(&mut context)?;
        assert!(consumer.apply_block(&block, &mut context).is_err());
        assert!(
            TransparentAddressRankingConsumer::summary(
                &store,
                TransparentLockHash::from_bytes([0; 32])
            )?
            .is_none()
        );
        Ok(())
    }

    fn genesis_plan(
        generation: u64,
        target: &BlockCommitContext,
    ) -> TransparentAddressRankingSnapshotPlan {
        TransparentAddressRankingSnapshotPlan {
            generation,
            base_height: BlockHeight::new(0),
            base_block_hash: BlockHash::from_bytes([0; 32]),
            target_height: target.height,
            target_block_hash: target.block_hash,
            expected_summary_count: 0,
            base_coverage: TransparentAddressRankingCoverage::at_genesis(),
        }
    }

    fn build_coverage_height(store: &MaterializedViewStore) -> TestResult<BlockHeight> {
        Ok(TransparentAddressRankingConsumer::build_metadata(store)?
            .ok_or("build metadata missing")?
            .coverage
            .balance_complete_through_height)
    }

    #[test]
    fn genesis_generation_applies_height_one_with_complete_lifetime_coverage() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let script = p2pkh(11);
        let lock_hash = TransparentLockHash::of_script_pub_key(&script);
        let activated = TransparentAddressRankingConsumer::activate_genesis_generation(&store)?;
        assert_eq!(activated.generation, 1);
        assert_eq!(
            activated.coverage,
            TransparentAddressRankingCoverage::at_genesis()
        );
        assert_eq!(
            TransparentAddressRankingConsumer::active_metadata(&store)?,
            Some(activated)
        );
        assert!(
            store
                .get_chain_event_cursor(super::TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME)?
                .is_none()
        );

        let mut consumer = TransparentAddressRankingConsumer::new();
        apply_and_commit(&store, &mut consumer, &receive_block(1, script, 40))?;

        let metadata = TransparentAddressRankingConsumer::active_metadata(&store)?
            .ok_or("active metadata missing")?;
        assert_eq!(metadata.coverage, coverage(1));
        assert_eq!(metadata.total_positive_balance_zat, 40);
        let summary = TransparentAddressRankingConsumer::summary(&store, lock_hash)?
            .ok_or("summary missing")?;
        assert_eq!(summary.balance_zat, 40);
        assert_eq!(summary.distinct_transaction_count, 1);
        assert!(matches!(
            TransparentAddressRankingConsumer::activate_genesis_generation(&store),
            Err(
                super::TransparentAddressRankingConsumerError::GenerationAlreadyActive {
                    generation: 1
                }
            )
        ));
        Ok(())
    }

    #[test]
    fn genesis_generation_discards_an_inactive_build() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let script = p2pkh(12);
        let lock_hash = TransparentLockHash::of_script_pub_key(&script);
        initialize(&store, 3, 9, 1)?;
        TransparentAddressRankingConsumer::write_snapshot_batch(
            &store,
            3,
            &[TransparentAddressRankingSnapshotRow {
                lock_hash,
                summary: summary(Some(script), 50),
            }],
        )?;

        let activated = TransparentAddressRankingConsumer::activate_genesis_generation(&store)?;

        assert_eq!(activated.generation, 3);
        assert_eq!(activated.positive_address_count, 0);
        assert!(TransparentAddressRankingConsumer::build_metadata(&store)?.is_none());
        assert!(TransparentAddressRankingConsumer::summary(&store, lock_hash)?.is_none());
        Ok(())
    }

    #[test]
    fn genesis_build_keeps_its_tail_while_the_target_advances() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let script = p2sh(13);
        let lock_hash = TransparentLockHash::of_script_pub_key(&script);
        let blocks = (1..=4)
            .map(|height| receive_block(height, script.clone(), u64::from(height)))
            .collect::<Vec<_>>();
        TransparentAddressRankingConsumer::initialize_snapshot_generation(
            &store,
            genesis_plan(1, &blocks[1]),
        )?;
        TransparentAddressRankingConsumer::finalize_snapshot_base(&store, 1)?;
        TransparentAddressRankingConsumer::write_snapshot_tail_blocks(&store, 1, &blocks[..2])?;
        assert_eq!(build_coverage_height(&store)?, BlockHeight::new(2));

        TransparentAddressRankingConsumer::initialize_snapshot_generation(
            &store,
            genesis_plan(1, &blocks[3]),
        )?;
        assert_eq!(build_coverage_height(&store)?, BlockHeight::new(2));
        TransparentAddressRankingConsumer::write_snapshot_tail_blocks(&store, 1, &blocks[2..3])?;
        assert!(TransparentAddressRankingConsumer::active_metadata(&store)?.is_none());

        let activated = TransparentAddressRankingConsumer::activate_snapshot_generation_at_cursor(
            &store,
            1,
            &blocks[3..],
            &[1, 2, 3],
        )?;
        assert_eq!(activated.coverage, coverage(4));
        assert_eq!(activated.total_positive_balance_zat, 10);
        assert_eq!(activated.p2sh.total_positive_balance_zat, 10);
        assert_eq!(activated.top_10_balance_zat, 10);
        assert!(TransparentAddressRankingConsumer::build_metadata(&store)?.is_none());
        assert_eq!(
            store
                .get_chain_event_cursor(super::TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME)?
                .as_deref(),
            Some([1, 2, 3].as_slice())
        );
        let summary = TransparentAddressRankingConsumer::summary(&store, lock_hash)?
            .ok_or("summary missing")?;
        assert_eq!(summary.balance_zat, 10);
        assert_eq!(summary.distinct_transaction_count, 4);

        let mut batch = WriteBatch::default();
        let mut context = MaterializedViewConsumerCtx {
            store: &store,
            batch: &mut batch,
        };
        let mut consumer = TransparentAddressRankingConsumer::new();
        consumer.begin_batch(&mut context)?;
        consumer.revert_block(BlockHeight::new(4), &mut context)?;
        consumer.finish_batch(&mut context)?;
        store.write_batch(&batch)?;
        let reverted = TransparentAddressRankingConsumer::summary(&store, lock_hash)?
            .ok_or("summary missing after reverting the activation tail")?;
        assert_eq!(reverted.balance_zat, 6);
        Ok(())
    }

    #[test]
    fn genesis_build_restarts_when_the_target_falls_below_its_tail() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let blocks = (1..=2)
            .map(|height| receive_block(height, p2pkh(14), 5))
            .collect::<Vec<_>>();
        TransparentAddressRankingConsumer::initialize_snapshot_generation(
            &store,
            genesis_plan(1, &blocks[1]),
        )?;
        TransparentAddressRankingConsumer::finalize_snapshot_base(&store, 1)?;
        TransparentAddressRankingConsumer::write_snapshot_tail_blocks(&store, 1, &blocks)?;

        TransparentAddressRankingConsumer::initialize_snapshot_generation(
            &store,
            genesis_plan(1, &blocks[0]),
        )?;

        assert_eq!(build_coverage_height(&store)?, BlockHeight::new(0));
        let build = TransparentAddressRankingConsumer::build_metadata(&store)?
            .ok_or("build metadata missing")?;
        assert_eq!(build.positive_address_count, 0);
        Ok(())
    }

    #[test]
    fn activation_refuses_a_tail_that_ends_on_another_block() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let target = receive_block(1, p2pkh(15), 5);
        let replacement = BlockCommitContext::new(
            BlockCommitInput {
                network: zinder_core::Network::ZcashRegtest,
                activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                    zinder_core::Network::ZcashRegtest,
                )),
                height: target.height,
                block_hash: BlockHash::from_bytes([0xee; 32]),
                previous_block_hash: target.previous_block_hash,
                block_time_unix_seconds: target.block_time_unix_seconds,
                block_size_bytes: 0,
                transactions: target.transactions.clone(),
                final_note_commitment_roots: None,
            },
            TransparentSpendFacts::Offline,
        );
        TransparentAddressRankingConsumer::initialize_snapshot_generation(
            &store,
            genesis_plan(1, &target),
        )?;
        TransparentAddressRankingConsumer::finalize_snapshot_base(&store, 1)?;

        assert!(matches!(
            TransparentAddressRankingConsumer::activate_snapshot_generation_at_cursor(
                &store,
                1,
                std::slice::from_ref(&replacement),
                &[1],
            ),
            Err(super::TransparentAddressRankingConsumerError::SnapshotTargetMismatch)
        ));
        assert!(TransparentAddressRankingConsumer::active_metadata(&store)?.is_none());
        assert_eq!(build_coverage_height(&store)?, BlockHeight::new(0));
        Ok(())
    }

    #[test]
    fn a_build_joins_at_the_block_it_covers_and_continues_with_the_next_height() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let script = p2pkh(17);
        let lock_hash = TransparentLockHash::of_script_pub_key(&script);
        let built = (1..=2)
            .map(|height| receive_block(height, script.clone(), 5))
            .collect::<Vec<_>>();
        let target = receive_block(4, script.clone(), 5);
        TransparentAddressRankingConsumer::initialize_snapshot_generation(
            &store,
            genesis_plan(1, &target),
        )?;
        TransparentAddressRankingConsumer::finalize_snapshot_base(&store, 1)?;
        TransparentAddressRankingConsumer::write_snapshot_tail_blocks(&store, 1, &built)?;

        assert!(matches!(
            TransparentAddressRankingConsumer::activate_snapshot_generation_at_block(
                &store,
                1,
                BlockId::new(BlockHeight::new(1), built[0].block_hash),
            ),
            Err(super::TransparentAddressRankingConsumerError::SnapshotTailIncomplete)
        ));
        assert!(matches!(
            TransparentAddressRankingConsumer::activate_snapshot_generation_at_block(
                &store,
                1,
                BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([0xee; 32])),
            ),
            Err(super::TransparentAddressRankingConsumerError::SnapshotTargetMismatch)
        ));
        assert!(TransparentAddressRankingConsumer::active_metadata(&store)?.is_none());

        let joined = BlockId::new(BlockHeight::new(2), built[1].block_hash);
        let activated = TransparentAddressRankingConsumer::activate_snapshot_generation_at_block(
            &store, 1, joined,
        )?;
        assert_eq!(activated.coverage, coverage(2));
        assert!(TransparentAddressRankingConsumer::build_metadata(&store)?.is_none());
        assert!(
            store
                .get_chain_event_cursor(super::TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME)?
                .is_none(),
            "the shared replay supplies the cursor after the join"
        );
        assert_eq!(
            TransparentAddressRankingConsumer::activate_snapshot_generation_at_block(
                &store, 1, joined,
            )?,
            activated
        );

        let mut consumer = TransparentAddressRankingConsumer::new();
        apply_and_commit(&store, &mut consumer, &built[1])?;
        apply_and_commit(&store, &mut consumer, &receive_block(3, script, 5))?;
        let summary = TransparentAddressRankingConsumer::summary(&store, lock_hash)?
            .ok_or("summary missing after the joined generation applied height 3")?;
        assert_eq!(summary.balance_zat, 15);
        assert_eq!(
            TransparentAddressRankingConsumer::active_metadata(&store)?
                .map(|active| active.coverage),
            Some(coverage(3))
        );
        Ok(())
    }

    #[test]
    fn retargeted_build_refuses_a_tail_from_a_replaced_branch() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let script = p2pkh(16);
        let replaced = (1..=2)
            .map(|height| receive_block(height, script.clone(), 5))
            .collect::<Vec<_>>();
        let template = receive_block(3, script, 7);
        let replacement = BlockCommitContext::new(
            BlockCommitInput {
                network: zinder_core::Network::ZcashRegtest,
                activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                    zinder_core::Network::ZcashRegtest,
                )),
                height: template.height,
                block_hash: template.block_hash,
                previous_block_hash: BlockHash::from_bytes([0xd2; 32]),
                block_time_unix_seconds: template.block_time_unix_seconds,
                block_size_bytes: 0,
                transactions: template.transactions,
                final_note_commitment_roots: None,
            },
            TransparentSpendFacts::Offline,
        );
        TransparentAddressRankingConsumer::initialize_snapshot_generation(
            &store,
            genesis_plan(1, &replaced[1]),
        )?;
        TransparentAddressRankingConsumer::finalize_snapshot_base(&store, 1)?;
        TransparentAddressRankingConsumer::write_snapshot_tail_blocks(&store, 1, &replaced)?;
        TransparentAddressRankingConsumer::initialize_snapshot_generation(
            &store,
            genesis_plan(1, &replacement),
        )?;

        assert!(matches!(
            TransparentAddressRankingConsumer::write_snapshot_tail_blocks(
                &store,
                1,
                std::slice::from_ref(&replacement),
            ),
            Err(
                super::TransparentAddressRankingConsumerError::SnapshotTailDisconnected {
                    height: 3
                }
            )
        ));
        assert!(matches!(
            TransparentAddressRankingConsumer::activate_snapshot_generation_at_cursor(
                &store,
                1,
                std::slice::from_ref(&replacement),
                &[3],
            ),
            Err(
                super::TransparentAddressRankingConsumerError::SnapshotTailDisconnected {
                    height: 3
                }
            )
        ));
        assert!(TransparentAddressRankingConsumer::active_metadata(&store)?.is_none());
        assert_eq!(build_coverage_height(&store)?, BlockHeight::new(2));
        Ok(())
    }

    #[test]
    fn coverage_admits_only_the_empty_range_that_starts_after_the_balance() {
        assert!(super::validate_coverage(TransparentAddressRankingCoverage::at_genesis()).is_ok());
        assert!(
            super::validate_coverage(TransparentAddressRankingCoverage {
                balance_complete_through_height: BlockHeight::new(4),
                history_complete_from_height: Some(BlockHeight::new(6)),
                history_complete_through_height: Some(BlockHeight::new(4)),
                lifetime_statistics_complete: false,
            })
            .is_err()
        );
    }

    fn read_point(height: u32) -> BlockId {
        BlockId::new(
            BlockHeight::new(height),
            BlockHash::from_bytes([height.to_le_bytes()[0]; 32]),
        )
    }

    fn summary_at(
        store: &MaterializedViewStore,
        lock_hash: TransparentLockHash,
        block: BlockId,
    ) -> Result<
        Option<TransparentAddressSummaryAtBlock>,
        super::TransparentAddressRankingConsumerError,
    > {
        TransparentAddressRankingConsumer::summary_at_block(
            &store.read_snapshot(),
            lock_hash,
            block,
        )
    }

    fn empty_block(height: u32) -> BlockCommitContext {
        BlockCommitContext::new(
            BlockCommitInput {
                network: zinder_core::Network::ZcashRegtest,
                activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                    zinder_core::Network::ZcashRegtest,
                )),
                height: BlockHeight::new(height),
                block_hash: BlockHash::from_bytes([height.to_le_bytes()[0]; 32]),
                previous_block_hash: BlockHash::from_bytes(
                    [height.saturating_sub(1).to_le_bytes()[0]; 32],
                ),
                block_time_unix_seconds: 1_700_000_000 + i64::from(height),
                block_size_bytes: 0,
                transactions: Vec::new(),
                final_note_commitment_roots: None,
            },
            TransparentSpendFacts::Offline,
        )
    }

    #[test]
    fn summary_at_block_rewinds_a_generation_that_advanced_past_the_block() -> TestResult {
        let (_tempdir, store) = open_store()?;
        TransparentAddressRankingConsumer::activate_genesis_generation(&store)?;
        let mut consumer = TransparentAddressRankingConsumer::new();
        let first = TransparentLockHash::of_script_pub_key(&p2pkh(1));
        let second = TransparentLockHash::of_script_pub_key(&p2sh(2));
        let untouched = TransparentLockHash::of_script_pub_key(&p2pkh(3));
        apply_and_commit(&store, &mut consumer, &receive_block(1, p2pkh(1), 100))?;
        apply_and_commit(&store, &mut consumer, &receive_block(2, p2sh(2), 50))?;
        let first_at_two = TransparentAddressRankingConsumer::summary(&store, first)?;
        let second_at_two = TransparentAddressRankingConsumer::summary(&store, second)?;
        let metadata_at_two = TransparentAddressRankingConsumer::active_metadata(&store)?
            .ok_or("ranking generation is not active")?;
        apply_and_commit(&store, &mut consumer, &receive_block(3, p2pkh(1), 400))?;
        apply_and_commit(&store, &mut consumer, &receive_block(4, p2sh(2), 25))?;

        let first_read =
            summary_at(&store, first, read_point(2))?.ok_or("ranking generation is not active")?;
        let second_read =
            summary_at(&store, second, read_point(2))?.ok_or("ranking generation is not active")?;
        let untouched_read = summary_at(&store, untouched, read_point(2))?
            .ok_or("ranking generation is not active")?;

        assert_eq!(first_read.summary, first_at_two);
        assert_eq!(second_read.summary, second_at_two);
        assert_eq!(untouched_read.summary, None);
        for read in [&first_read, &second_read, &untouched_read] {
            assert_eq!(read.generation, metadata_at_two.generation);
            assert_eq!(read.coverage, metadata_at_two.coverage);
            assert_eq!(read.trailing_tip, None);
        }
        let first_at_three =
            summary_at(&store, first, read_point(3))?.ok_or("ranking generation is not active")?;
        assert_eq!(
            first_at_three.summary,
            TransparentAddressRankingConsumer::summary(&store, first)?
        );
        assert_eq!(
            first_at_three.coverage.balance_complete_through_height,
            BlockHeight::new(3)
        );
        Ok(())
    }

    #[test]
    fn summary_at_block_refuses_a_block_the_generation_did_not_apply() -> TestResult {
        let (_tempdir, store) = open_store()?;
        TransparentAddressRankingConsumer::activate_genesis_generation(&store)?;
        let mut consumer = TransparentAddressRankingConsumer::new();
        apply_and_commit(&store, &mut consumer, &receive_block(1, p2pkh(1), 100))?;
        apply_and_commit(&store, &mut consumer, &receive_block(2, p2pkh(1), 200))?;
        let address = TransparentLockHash::of_script_pub_key(&p2pkh(1));

        for height in [1, 2] {
            let replaced =
                BlockId::new(BlockHeight::new(height), BlockHash::from_bytes([0xEE; 32]));
            let outcome = summary_at(&store, address, replaced);
            assert!(matches!(
                outcome,
                Err(ref error @ super::TransparentAddressRankingConsumerError::ReadBlockMismatch {
                    height: mismatched,
                }) if mismatched == height && error.is_read_block_unavailable()
            ));
        }
        Ok(())
    }

    #[test]
    fn summary_at_block_answers_from_current_rows_while_the_generation_trails() -> TestResult {
        let (_tempdir, store) = open_store()?;
        TransparentAddressRankingConsumer::activate_genesis_generation(&store)?;
        let mut consumer = TransparentAddressRankingConsumer::new();
        apply_and_commit(&store, &mut consumer, &receive_block(1, p2pkh(1), 100))?;
        let address = TransparentLockHash::of_script_pub_key(&p2pkh(1));

        let read = summary_at(&store, address, read_point(9))?
            .ok_or("ranking generation is not active")?;

        assert_eq!(
            read.summary,
            TransparentAddressRankingConsumer::summary(&store, address)?
        );
        assert_eq!(
            read.coverage.balance_complete_through_height,
            BlockHeight::new(1)
        );
        assert_eq!(read.trailing_tip, Some(read_point(1)));
        Ok(())
    }

    #[test]
    fn summary_at_block_names_no_trailing_tip_for_a_settled_generation_tip() -> TestResult {
        let (_tempdir, store) = open_store()?;
        TransparentAddressRankingConsumer::activate_genesis_generation(&store)?;
        let address = TransparentLockHash::of_script_pub_key(&p2pkh(1));

        let read = summary_at(&store, address, read_point(9))?
            .ok_or("ranking generation is not active")?;

        assert_eq!(read.summary, None);
        assert_eq!(read.trailing_tip, None);
        Ok(())
    }

    #[test]
    fn summary_at_block_without_an_active_generation_is_absent() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let address = TransparentLockHash::of_script_pub_key(&p2pkh(1));

        assert_eq!(summary_at(&store, address, read_point(1))?, None);
        Ok(())
    }

    #[test]
    fn summary_at_block_rewinds_at_most_the_bounded_number_of_blocks() -> TestResult {
        let (_tempdir, store) = open_store()?;
        TransparentAddressRankingConsumer::activate_genesis_generation(&store)?;
        let mut consumer = TransparentAddressRankingConsumer::new();
        let tip = super::TRANSPARENT_ADDRESS_RANKING_MAX_REWIND_BLOCKS + 1;
        let mut batch = WriteBatch::default();
        let mut context = MaterializedViewConsumerCtx {
            store: &store,
            batch: &mut batch,
        };
        consumer.begin_batch(&mut context)?;
        for height in 1..=tip {
            consumer.apply_block(&empty_block(height), &mut context)?;
        }
        consumer.finish_batch(&mut context)?;
        store.write_batch(&batch)?;
        let address = TransparentLockHash::of_script_pub_key(&p2pkh(1));

        let deepest = summary_at(&store, address, read_point(1))?
            .ok_or("ranking generation is not active")?;
        assert_eq!(
            deepest.coverage.balance_complete_through_height,
            BlockHeight::new(1)
        );
        assert!(matches!(
            summary_at(&store, address, read_point(0)),
            Err(ref error @ super::TransparentAddressRankingConsumerError::ReadHeightUnavailable {
                height: 0,
                applied_through_height,
            }) if applied_through_height == tip && error.is_read_block_unavailable()
        ));
        Ok(())
    }

    #[test]
    fn summary_at_block_cannot_rewind_below_a_snapshot_base() -> TestResult {
        let (_tempdir, store) = open_store()?;
        initialize(&store, 1, 5, 0)?;
        activate(&store, 1)?;
        let mut consumer = TransparentAddressRankingConsumer::new();
        apply_and_commit(&store, &mut consumer, &receive_block(6, p2pkh(1), 100))?;
        let address = TransparentLockHash::of_script_pub_key(&p2pkh(1));

        let at_base = summary_at(&store, address, read_point(5))?
            .ok_or("ranking generation is not active")?;
        assert_eq!(at_base.summary, None);
        assert_eq!(at_base.coverage, coverage(5));
        assert!(matches!(
            summary_at(&store, address, read_point(4)),
            Err(
                super::TransparentAddressRankingConsumerError::ReadHeightUnavailable {
                    height: 4,
                    applied_through_height: 6,
                }
            )
        ));
        Ok(())
    }
    #[test]
    fn undo_summary_lookup_matches_the_full_journal_decode() -> TestResult {
        let touched = TransparentLockHash::of_script_pub_key(&p2pkh(1));
        let created = TransparentLockHash::of_script_pub_key(&p2sh(2));
        let untouched = TransparentLockHash::of_script_pub_key(&p2pkh(3));
        let before = TransparentAddressSummary {
            lock: Some(TransparentLock::script(p2pkh(1))),
            balance_zat: 70,
            total_received_zat: 100,
            total_sent_zat: 30,
            distinct_transaction_count: 2,
            first_seen_unix_seconds: Some(10),
            last_seen_unix_seconds: Some(20),
            snapshot_first_seen_unix_seconds: None,
            snapshot_last_seen_unix_seconds: None,
        };
        let journal = UndoJournal {
            generation: 3,
            block_hash: BlockHash::from_bytes([0x33; 32]),
            metadata_before: super::TransparentAddressRankingMetadata::empty(3, coverage(4)),
            summaries_before: vec![(created, None), (touched, Some(before.clone()))],
        };
        let bytes = encode_undo_journal(&journal)?;
        let header = decode_undo_journal_header(&bytes)?;

        assert_eq!(
            decode_undo_journal(&bytes)?.summaries_before,
            journal.summaries_before
        );
        assert_eq!(header.block_hash, journal.block_hash);
        assert_eq!(header.metadata_before, journal.metadata_before);
        assert!(matches!(
            decode_undo_summary_before(&bytes, &header, touched)?,
            UndoSummaryBefore::Touched(Some(ref summary)) if *summary == before
        ));
        assert!(matches!(
            decode_undo_summary_before(&bytes, &header, created)?,
            UndoSummaryBefore::Touched(None)
        ));
        assert!(matches!(
            decode_undo_summary_before(&bytes, &header, untouched)?,
            UndoSummaryBefore::Untouched
        ));
        Ok(())
    }
}
